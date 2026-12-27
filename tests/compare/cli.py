#!/usr/bin/env python3
"""Run the Rust lb and the Blood lb on the same command lines; compare stdout, stderr and exit code.

  LB_BUILD=4371ce4 ./build.sh && LB_REF=PATH_TO_THE_RUST_LB tests/compare/cli.py [--parse] [--fuzz N] [--seed N]

Commands that would change something (init, restart, serve, setup-agents, colab, doctor) only get lines
that can't parse. The rest talk to 127.0.0.1:17821, where nothing listens, from a HOME in /tmp.
--parse: skip lines the original accepts (for a build without the commands)."""
import argparse, atexit, shutil, concurrent.futures as cf, itertools, os, pty, random, select, subprocess, sys, tempfile

REF = os.environ.get("LB_REF", os.path.expanduser("~/src/loadbearer/target/release/lb"))
NEW = os.environ.get("LB_NEW", os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../lb"))
HOME = tempfile.mkdtemp(prefix="lbcmp-", dir="/tmp")
atexit.register(shutil.rmtree, HOME, True)
BASE = {"HOME": HOME, "PATH": "/usr/bin:/bin", "LB_URL": "http://127.0.0.1:17821",
        "LB_CONFIG": HOME + "/none.toml", "LANG": "C.UTF-8"}

SAFE = ["run", "batch", "shard", "each", "status", "hosts", "fetch", "logs", "cancel", "drain", "enable"]
PLAIN = ["guide", "agent-help", "completions", "man"]
UNSAFE = ["init", "serve", "restart", "doctor", "setup-agents"]
COLAB = ["setup", "secret", "notebook"]
CMDS = SAFE + PLAIN + UNSAFE + ["colab"]

def env(**kw):
    e = dict(BASE)
    for k, v in kw.items():
        if v is None: e.pop(k, None)
        else: e[k] = v
    return e

def run(exe, args, e, inp=b""):
    try: p = subprocess.run([exe] + args, env=e, input=inp, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5, cwd=HOME)
    except subprocess.TimeoutExpired: return "timeout", b"", b""
    return p.returncode, p.stdout, p.stderr

def run_pty(exe, args, e):
    """stdout and stderr on a terminal, as one stream."""
    pid, fd = pty.fork()
    if pid == 0:
        os.chdir(HOME)
        os.execve(exe, [exe] + args, e)
    out = b""
    while True:
        try: b = os.read(fd, 65536)
        except OSError: break
        if not b: break
        out += b
    os.close(fd)
    return os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), out, b""

def fixed():
    c = [[], ["--help"], ["-h"], ["--version"], ["-V"], ["help"], ["help", "help"], ["help", "help", "x"], ["help", "--help"],
         ["help", "-h"], ["help", "nope"], ["help", "run", "x"], ["help", "colab", "nope"], ["help", "colab", "help"],
         ["colab"], ["colab", "--json"], ["colab", "help"], ["colab", "help", "setup"], ["colab", "help", "help"], ["colab", "nope"],
         ["colab", "stup"], ["--json"], ["--json=1"], ["--config", "x", "--token", "y", "--json=1"], ["-x"], ["--"], ["--", "run"], ["-"], ["", "run"],
         ["-hV"], ["-Vh"], ["-h=x"], ["--help=x"], ["--version=1"], ["-V", "run"], ["--verson"], ["--detach", "run", "a"], ["--nam", "x", "each"],
         ["--sharsd", "x", "shard"], ["--dir", "man"], ["--port", "colab"], ["--=x"], ["--json", "--json"], ["--url"], ["--url="], ["--config="], ["--config", ""],
         ["--url", "a", "--url", "b"], ["--url", "a", "hosts", "--url", "b", "--url", "c"]]
    for s in CMDS:
        c += [["help", s], [s, "--help"], [s, "-h"], [s, "--json", "--help"], [s, "--version"], [s, "-V"], [s, "--bogus"], [s, "-Z"], [s, "--json=yes"],
              [s, "--jsn"], [s, "--json", "--json", "--bogus"], [s, "--config"], [s, "--token"], [s, "a", "b", "--bogus"], [s, "--help", "--bogus"],
              [s, "--bogus", "--help"], [s, "help", "--bogus"], [s, "--", "--help", "x", "y"] if s not in UNSAFE + ["man", "colab"] else [s, "--", "--help"]]
    for s in COLAB:
        c += [["help", "colab", s], ["colab", "help", s], ["colab", s, "--help"], ["colab", s, "-h"], ["colab", s, "--bogus"], ["colab", s, "x", "--bogus"],
              ["colab", s, "--nam", "x"], ["colab", "--json", s, "--json", "--bogus"], ["colab", s, "--url"]]
    J = ["run", "batch", "shard", "each"]
    for s in J:
        tail = ["x"] if s == "batch" else ["--", "x"]
        n = ["-n", "2"] if s == "shard" else []
        for bad in ("--cpus", "--retries"):
            for v in ["", "x", "-1", "-", "+", "+5x", "1.5", "4294967296", "99999999999999999999", "-99999999999999999999", " 1", "0x1", "9223372036854775807", "9223372036854775808", "99999999999999999999x"]:
                c.append([s, bad + "=" + v] + n + tail)
        for v in ["", "x", "1.5", "-1", "0.0001", "0.0009999", "inf", "nan", "1e5", "1025", "0x1", ".", "1_0", "a\"b", "é", "\t", "a\\b", "\x1b", "\x7f", "\u0085", "\x1b[31mred", "\x01b", "a\nb\rc"]:
            c.append([s, "--gpus=" + v] + n + tail)
        for v in ["", "4", "x", "G", "B", "0G", "-1G", "1.5X", "1..5G", "1e", "1eG", "infG", "IB", " ", "4 g b"]:
            c.append([s, "--mem=" + v] + n + tail); c.append([s, "--gpu-mem", v] + n + tail)
        for v in ["", "0", "0s", "-5", "x", "10y", "s", "1.5h", " ", "99999999999999999999", "5 5", "1é"]:
            c.append([s, "--timeout=" + v] + n + tail); c.append([s, "--queue-timeout", v] + n + tail)
        for v in ["", "A", "=x", "a b"]:
            c.append([s, "--env", v] + n + tail)
        for v in ["", "NOPE_X", "a\"b"]:
            c.append([s, "--secret", v] + n + tail)
        for v in ["", "hi", "HIGH", "lo", "nrmal", "a b", "nomrla"]:
            c.append([s, "--priority=" + v] + n + tail)
        c += [[s, "--priority"], [s, "--here", "--repo", "x"] + n + tail, [s, "--repo", "x", "--here", "--json"] + n + tail, [s, "--rev", "x"] + n + tail,
              [s, "--out-dir", "x"] + n + tail, [s, "--rev", "x", "--out-dir", "y"] + n + tail, [s, "--rev", "x", "--here"] + n + tail, [s, "--name"], [s, "--name", "--json"], [s, "--name", "--bogus"],
              [s, "--name", "a", "--name", "b"] + n + tail, [s, "--here", "--here"] + n + tail, [s, "--here=1"] + n + tail, [s, "--name", "a", "--here", "--json=1"] + n + tail,
              [s, "--cpus", "1", "--name", "a", "--quiet=1"] + n + tail, [s, "-q", "-q"] + n + tail, [s, "-qq"] + n + tail, [s, "-qx"] + n + tail, [s, "-q=1"] + n + tail, [s, "--here"] + n,
              [s, "--name", "--"], [s, "--name", "--", "x"], [s, "--out-dir="] + n + tail, [s, "--out=", "--requires=,"] + n + tail, [s, "--name", "x", "--url"]]
    c += [["shard", "x"], ["shard", "--auto", "-n", "1", "x"], ["shard", "-n", "1", "--auto", "--json", "x"], ["shard", "-n5q", "--auto"], ["shard", "-nq5", "--auto"], ["shard", "-n=5x"],
          ["shard", "-n"], ["shard", "-n", "-1", "x"], ["shard", "-n", "1", "-n", "2", "x"], ["shard", "--auto=1"], ["shard", "--auto"], ["shard", "-n5"], ["shard", "--rev", "x"],
          ["init", "--no-local", "--local-name", "a"], ["init", "--keep-config", "--force"], ["init", "--yes", "--no-local", "--local-name", "a", "--keep-config", "--host", "b"],
          ["init", "--host", ""], ["init", "--host", "a b"], ["init", "--host", "-x"], ["init", "--host=.a=b"], ["init", "--host", "a/=b"], ["init", "--host", "a:linux:windows", "--force", "--force"],
          ["init", "--host", "ü=x"], ["init", "--host", "a=" , "--yes"], ["init", "-yy"], ["init", "-y", "--yes"], ["init", "-y", "--host", "a", "--force", "--json=1"], ["init", "--yes=1"], ["init", "x"], ["init", "--local-name", "a", "--local-name", "b"],
          ["status", "a", "b"], ["status", "a", "--all", "--json=1"], ["status", "--al"], ["status", "-a"], ["status", "a", "-x"], ["status", "--", "-x", "y"], ["logs"], ["logs", "a", "b"], ["logs", "-f"], ["logs", "-ff", "a"], ["logs", "a", "-f", "--json=1"],
          ["logs", "a", "--flow"], ["fetch"], ["fetch", "a", "--out-dir="], ["fetch", "--out-dir", "x"], ["fetch", "a", "--out-dir", "b", "--json=1"], ["cancel"], ["cancel", "a", "-x"], ["cancel", "--json"], ["drain"], ["drain", "a", "b"], ["enable"], ["enable", "a", "b"],
          ["hosts", "x"], ["hosts", "hosts"], ["completions"], ["completions", "x"], ["completions", "bsh"], ["completions", ""], ["completions", "bash", "zsh"], ["completions", "Bash"], ["man", "--dir"], ["man", "--dir="], ["man", "x"], ["man", "--dir", "a", "--dir", "b"],
          ["guide", "x"], ["agent-help", "x"], ["setup-agents", "--target"], ["setup-agents", "--dry-run", "--list", "--json=1"], ["setup-agents", "--target", "a", "--list=1"],
          ["colab", "setup", "--port", "65536"], ["colab", "setup", "--port", "x"], ["colab", "setup", "--port=-1"], ["colab", "setup", "--name", "a", "--port", "1", "--json=1"], ["colab", "notebook", "-o"], ["colab", "notebook", "-o="], ["colab", "notebook", "-o", "a", "--output", "b"], ["colab", "notebook", "-oa", "-ob"], ["colab", "notebook", "--name", "a", "--name", "b"],
          ["rnu"], ["statu", "hosts"], ["agent"], ["guid"], ["ru"], ["comp"], ["hel"], ["hepl", "run"], ["Run"], ["run"], ["run", "--json"], ["run", "--"], ["run", "--detach=1", "x"], ["batch"], ["each"], ["each", "-q"]]
    out = [(a, BASE) for a in c]
    for e in [env(LB_URL=None, LB_CONFIG=None), env(LB_CONFIG=""), env(LB_URL=""), env(LB_TOKEN="s3cret"), env(LB_TOKEN="", LB_URL=None, LB_CONFIG=None)]:
        for a in [[], ["--help"], ["colab"], ["--json"], ["run"], ["run", "--help"], ["hosts", "x"], ["shard", "x"], ["init", "--keep-config", "--force"], ["status", "--al"], ["colab", "setup", "-h"], ["man", "--dir"], ["--config", "x", "hosts", "y"], ["run", "--out-dir", "x", "y"]]:
            out.append((a, e))
    return out

WORDS = ["--json", "--config", "--config=c", "--url", "--url=u", "--token", "--token=t", "-h", "--help", "-V", "--version", "--", "-", "x", "y z", "help", "--requires", "--requires=a,b", "--cpus", "--cpus=2", "--gpus=0.5", "--gpus", "--mem", "--mem=4G",
         "--gpu-mem=1g", "--timeout=10m", "--timeout", "--queue-timeout=1h", "--repo", "--repo=r", "--here", "--out", "--out=g", "--out-dir", "--out-dir=d", "--rev=r", "--rev", "--cache-key=k", "--env=A=b", "--env", "--secret=A=b", "--name", "--name=n", "--retries=1",
         "--priority=low", "--priority", "--detach", "-q", "--quiet", "-n", "-n3", "--shards=2", "--auto", "--all", "-f", "--follow", "-y", "--yes", "--force", "--keep-config", "--no-local", "--local-name=l", "--host=h", "--host", "--no-service", "--target=t", "--dry-run", "--list",
         "--dir=d", "--port=1", "--connect=c", "--user=u", "--authorized-keys=k", "-o", "-of", "--output=o", "bash", "5", "low", "2G", "--jso", "--nam=x", "--time", "-qn4", "-nq", "-fq", "--here=1", "--bogus", "é", "--é", "-é", "-qé", "=", "--=", "-="]

def fuzz(n, seed):
    r = random.Random(seed)
    own = {"init": ["-y", "--yes", "--force", "--keep-config", "--no-local", "--local-name=l", "--host=h", "--host", "--no-service"], "logs": ["-f", "--follow", "x"], "status": ["--all", "x"],
           "shard": ["-n", "-n3", "--auto", "-q", "x"], "colab": COLAB + ["--name=n", "--port=1", "-o", "-of"], "setup-agents": ["--target=t", "--dry-run", "--list"], "man": ["--bogus"]}
    out = []
    for _ in range(n):
        s = r.choice(CMDS)
        pick = lambda: r.choice(own[s]) if s in own and r.random() < .5 else r.choice(WORDS)
        a = [r.choice(WORDS[:10]) for _ in range(r.choice([0, 0, 0, 1, 2]))] + [s] + [pick() for _ in range(r.randint(0, 6))]
        # A line that parses must not do anything, wherever the command name ended up.
        if any(w in UNSAFE + ["colab", "man"] for w in a): a.append("--bogus")
        # These two wait a minute for a daemon to come back.
        if any(w in ("fetch", "logs") for w in a): a += ["--bogus", "--bogus"]
        out.append((a, r.choice([BASE, BASE, env(LB_URL=None), env(LB_CONFIG=None, LB_URL=None), env(LB_TOKEN="t")]) if a[-1] == "--bogus" else BASE))
    return out

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--parse", action="store_true"); p.add_argument("--fuzz", type=int, default=1500); p.add_argument("--seed", type=int, default=1); p.add_argument("--show", type=int, default=12)
    o = p.parse_args()
    cases = [("pipe", a, e) for a, e in fixed()] + [("pipe", a, e) for a, e in fuzz(o.fuzz, o.seed)]
    colour = [[], ["--help"], ["run", "--help"], ["--version"], ["rnu"], ["statu"], ["comp"], ["status", "--al"], ["status", "-x"], ["run"], ["shard", "-n", "1", "--auto", "x"], ["shard", "-n", "x"], ["run", "--priority=hi", "x"], ["init", "--no-local", "--local-name", "a", "--keep-config"],
              ["colab", "--json"], ["--", "run"], ["run", "--out-dir", "x", "y"], ["status", "--all", "a", "--json=1"], ["man", "--dir"], ["help", "help"], ["help", "x"], ["--detach", "run"], ["run", "--name", "a", "--name", "b", "x"], ["completions", "--help"], ["colab"], ["run", "--cpus="]]
    for e in [env(TERM="xterm"), env(TERM="dumb"), env(TERM=None), env(TERM="xterm", NO_COLOR="1"), env(TERM="xterm", NO_COLOR=""), env(TERM="xterm", CLICOLOR="0"), env(TERM="dumb", CLICOLOR="1"), env(TERM=None, CI="1")]:
        cases += [("pty", a, e) for a in (colour if e.get("TERM") == "xterm" and len(e) == len(BASE) + 1 else colour[:6])]
    for e in [env(CLICOLOR_FORCE="1"), env(CLICOLOR_FORCE="0"), env(CLICOLOR_FORCE="1", NO_COLOR="1"), env(CLICOLOR_FORCE="")]:
        cases += [("pipe", a, e) for a in colour]
    def one(case):
        kind, a, e = case
        f = run_pty if kind == "pty" else run
        return case, f(REF, a, e), f(NEW, a, e)
    same = skipped = 0; bad = []
    piped = [c for c in cases if c[0] == "pipe"]
    with cf.ThreadPoolExecutor(8) as ex:
        results = list(ex.map(one, piped)) + [one(c) for c in cases if c[0] == "pty"]
    usage = sum(1 for _, r, _ in results if r[0] == 2)
    for case, r, n in results:
        if r == n: same += 1
        elif o.parse and (r[0] != 2 or r[2].startswith(b"lb: ")) and n[0] == 0 and n[2].startswith(b"["): skipped += 1
        else: bad.append((case, r, n))
    for (kind, a, e), r, n in bad[:o.show]:
        print("=" * 20, kind, a, {k: v for k, v in e.items() if BASE.get(k) != v}, "\n--- rust", r[0]); print((r[1] + r[2]).decode(errors="replace")[:1500]); print("--- blood", n[0]); print((n[1] + n[2]).decode(errors="replace")[:1500])
    print(f"{len(results)} command lines ({usage} usage errors): {same} the same, {len(bad)} different" + (f", {skipped} skipped" if o.parse else ""))
    sys.exit(bool(bad))
main()
