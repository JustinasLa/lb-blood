#!/usr/bin/env python3
"""Runs two `lb` binaries through the same doctor, setup-agents, init, colab and restart commands and
compares stdout, stderr, exit codes and every file left behind, byte for byte.

    tests/compare/admin.py ORIGINAL_LB OTHER_LB [-v] [--slow]

Each run gets a fresh fake HOME at the same path. systemctl, loginctl, ssh, ssh-keygen, ssh-keyscan
and hostname are stand-ins on PATH. The original serves one real daemon (LB_TEST_PORT + 1, 17832 by
default); a scripted one (LB_TEST_PORT + 2) gives `lb restart` every kind of answer.
"""
import difflib
import http.server
import json
import os
import pty
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

ORIG, OTHER = (os.path.abspath(p) for p in sys.argv[1:3])
REPO = Path(__file__).resolve().parent.parent.parent
PORT = int(os.environ.get("LB_TEST_PORT", "17831"))
REAL, FAKE, NONE = (f"http://127.0.0.1:{p}" for p in (PORT + 1, PORT + 2, PORT + 3))

BIN = {
    "systemctl": """echo "$*" >> "$HOME/../systemctl.log"
[ -n "$NO_SYSTEMD" ] && exit 1
case "$*" in
  *show-environment*) exit 0;;
  *is-active*) [ -f "$HOME/../started" ] && [ -z "$NEVER_UP" ] && exit 0; exit 3;;
  *" show "*) echo "${MAINPID:-0}";;
  *start*) [ -n "$START_FAILS" ] && { echo " Job failed: é " >&2; exit 5; }; touch "$HOME/../started";;
esac
exit 0
""",
    "loginctl": '[ -n "$LINGER" ] && { echo "$LINGER"; exit 0; }\nexit 1\n',
    "ssh": """[ "$1" = -V ] && exit 0
for a; do last=$host; host=$a; done
case "$last" in
  winbox) echo 'Windows_NT $env:OS; uname -s';;
  linbox) echo '%OS% :OS'; echo Linux;;
  *) exit 255;;
esac
""",
    "ssh-keygen": """[ -n "$NO_KEYGEN" ] && { echo "keygen says no" >&2; exit 1; }
while [ $# -gt 0 ]; do case "$1" in -f) f=$2; shift;; -C) c=$2; shift;; esac; shift; done
printf 'PRIVATE %s\\n' "$c" > "$f"; chmod 600 "$f"; printf 'ssh-ed25519 AAAA%s %s\\n' "$c" "$c" > "$f.pub"
""",
    "ssh-keyscan": '[ -n "$NO_SSHD" ] && exit 1\necho "# $*"\necho "$6 ssh-ed25519 AAAAhost"\necho\necho "$6 ssh-rsa AAAArsa"\n',
    "hostname": 'echo "${IPS-127.0.0.1 10.1.2.3 172.20.0.1 100.70.1.1 169.254.3.3 fe80::1 198.51.100.7 203.0.113.9 }"\n',
}


def fresh(d):
    shutil.rmtree(d, ignore_errors=True)
    (d / "home/.ssh").mkdir(parents=True)
    (d / "bin").mkdir()
    for n, body in BIN.items():
        (d / "bin" / n).write_text("#!/bin/sh\n" + body)
        (d / "bin" / n).chmod(0o755)


def tree(d):
    out = {}
    for p in sorted(d.rglob("*")):
        rel = str(p.relative_to(d))
        if rel.startswith("bin"):
            continue
        st = p.lstat()
        body = os.readlink(p) if p.is_symlink() else p.read_bytes().decode("utf-8", "replace") if p.is_file() else "dir"
        out[rel] = f"{st.st_mode & 0o7777:o} {body}"
    return out


def run_tty(argv, env, cwd, typed):
    """Both ends of the prompt on a terminal."""
    master, slave = pty.openpty()
    p = subprocess.Popen(argv, env=env, cwd=cwd, stdin=slave, stdout=slave, stderr=slave)
    os.close(slave)
    os.write(master, typed.encode())
    out = b""
    while True:
        try:
            chunk = os.read(master, 65536)
        except OSError:
            break
        if not chunk:
            break
        out += chunk
    code = p.wait(timeout=60)
    os.close(master)
    # Where the echo of the typed text lands depends on timing.
    text = out.decode("utf-8", "replace")
    for line in typed.splitlines():
        text = text.replace(line + "\r\n", "", 1)
    return code, text, ""


def run_case(binary, d, prepare, steps):
    fresh(d)
    shutil.copy2(binary, d / "bin/lb")
    prepare(d)
    seen = []
    for args, env, typed in steps:
        e = {"HOME": str(d / "home"), "PATH": f"{d}/bin:/usr/bin:/bin", "USER": "dev", **env}
        for k in [k for k, v in e.items() if v is None]:
            del e[k]
        argv = [str(d / "bin/lb"), *args]
        if typed is not None:
            r = run_tty(argv, e, d / "home", typed)
        else:
            p = subprocess.run(argv, env=e, cwd=d / "home", stdin=subprocess.DEVNULL, capture_output=True, timeout=90)
            r = p.returncode, p.stdout.decode("utf-8", "replace"), p.stderr.decode("utf-8", "replace")
        seen.append({"args": args, "code": r[0], "stdout": r[1], "stderr": r[2], "tree": tree(d)})
    return seen


def write(path, text, mode=0o644):
    def go(d):
        p = d / path
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)
        p.chmod(mode)
    return go


def both(*fs):
    return lambda d: [f(d) for f in fs]


def step(*args, typed=None, **env):
    return list(args), env, typed


nothing = lambda d: None
CFG = "home/.config/loadbearer/config.toml"
UNIT = "home/.config/systemd/user/loadbearer.service"
unit_text = (REPO / "deploy/loadbearer.service").read_text()
ssh_config = write("home/.ssh/config", "Host winbox\nHost linbox asleep \"quo'ted\"\nInclude more/*.conf\nHost *.lan\n")
more = write("home/.ssh/more/a.conf", "Host=extra\n")
AT = ("--url", NONE)
colab_cfg = write(CFG, 'listen = "127.0.0.1:%d"\n[[host]]\nname = "box"' % (PORT + 3))

CASES = {
    # doctor
    "doctor, nothing set up": (nothing, [step(*AT, "doctor"), step(*AT, "--json", "doctor")]),
    "doctor, broken config": (write(CFG, "listen = 5\n"), [step("doctor"), step("--json", "doctor")]),
    "doctor, open files": (both(write(CFG, 'token = "x"\n', 0o644), write(UNIT, unit_text.replace("KillMode=process", "KillMode=mixed"))),
                           [step(*AT, "doctor"), step(*AT, "--json", "doctor")]),
    "doctor, real daemon": (write(UNIT, unit_text), [step("--url", REAL, "doctor"), step("--url", REAL, "--json", "doctor")]),
    "doctor, scripted daemon": (nothing, [step("--url", FAKE, "doctor"), step("--url", FAKE, "--json", "doctor"),
                                         step("--url", FAKE, "--token", "bad", "doctor")]),
    "doctor, tools": (write(CFG, 'tools = ["cargo", "go", "nim", "zig"]\n'), [step("--url", FAKE, "doctor"), step("--url", FAKE, "--json", "doctor")]),
    "doctor, unreachable, with a config and a unit": (both(colab_cfg, write(UNIT, "old")), [step("doctor"), step("doctor", PATH="/usr/bin:/bin")]),
    # setup-agents
    "setup-agents, no agents": (nothing, [step("setup-agents", "--list"), step("--json", "setup-agents", "--list"),
                                          step("setup-agents"), step("--json", "setup-agents")]),
    "setup-agents, some agents": (
        both(write("home/.claude/CLAUDE.md", "# mine\n\ntext"), write("home/.codex/AGENTS.md", "a\n<!-- loadbearer:start -->\nold\n<!-- loadbearer:end -->\nb\n"),
             write("home/.gemini/settings.json", "{}")),
        [step("setup-agents", "--dry-run"), step("--json", "setup-agents", "--dry-run"), step("setup-agents", "--target", "claude"),
         step("--json", "setup-agents"), step("setup-agents"), step("setup-agents", "--target", "nope")]),
    # init
    "init, flags": (ssh_config, [
        step(*AT, "init", "--yes", "--local-name", "here", "--host", "pc=winbox", "--host", "linbox", "--host", "l=asleep", "--host", "box=other:windows"),
        step(*AT, "init", "--yes"),
        step(*AT, "init", "--keep-config", LINGER="yes"),
        step(*AT, "--json", "init", "--yes", "--force", "--no-local", "--host", "linbox", LINGER="no"),
        step(*AT, "init", "--force", "--yes", "--host", "linbox", LINGER="no", USER=None),
        step(*AT, "--json", "init", "--keep-config", LINGER="no", USER=None, LOGNAME="log")]),
    "init, odd aliases": (nothing, [step(*AT, "--json", "init", "--yes", "--no-service", "--local-name", "m", "--host", "a=x\"y:linux",
                                         "--host", "b=x'y:linux", "--host", "c=x\\y:linux", "--host", "d=x\"'y:linux", "--host", "e=x\\'y:linux",
                                         "--host", "f=x'''\"\\y:linux", "--host", "g=\x01\x7f\x1bé:linux", "--host", "h='''\"\"\"z:windows", "--host", "me@bö.x:linux")]),
    "init, own hostname": (nothing, [step(*AT, "init", "--yes", "--no-service"), step(*AT, "init", "--yes", "--force", "--no-local", "--no-service")]),
    "init, old unit": (write(UNIT, "old\n"), [step(*AT, "init", "--yes", "--local-name", "m"), step(*AT, "--json", "init", "--keep-config")]),
    "init, other config": (nothing, [step(*AT, "--config", "sub/../100% $x.toml", "init", "--yes", "--local-name", "m"),
                                     step(*AT, "--config", "./c.toml", "init", "--yes", "--local-name", "m", NO_SYSTEMD="1")]),
    "init, no systemd": (nothing, [step(*AT, "init", "--yes", "--local-name", "m", NO_SYSTEMD="1"), step(*AT, "--json", "init", "--keep-config", NO_SYSTEMD="1")]),
    "init, unit does not start": (nothing, [step(*AT, "init", "--yes", "--local-name", "m", NEVER_UP="1"), step(*AT, "--json", "init", "--keep-config", START_FAILS="1", NEVER_UP="1")]),
    "init, waits for the daemon": (write(CFG, f'listen = "127.0.0.1:{PORT + 1}"\n'), [step("init", "--keep-config"), step("--json", "init", "--keep-config")]),
    "init, bad names": (nothing, [step("init", "--yes", "--local-name", "a \"b"), step("init", "--yes", "--local-name", "pc", "--host", "pc=winbox")]),
    "init, config dir is a file": (write("home/f", ""), [step("--config", "f/x.toml", "init", "--yes", "--local-name", "m")]),
    "init, prompt": (both(ssh_config, more), [
        step(*AT, "init", "--no-service", "--local-name", "m", typed="9\n0\n-x\n+1, 2 quo'ted extra 1\n"),
        step(*AT, "init", "--no-service", "--local-name", "m", "--force", typed="\n")]),
    "init, prompt without machines": (nothing, [step(*AT, "init", "--no-service", "--local-name", "m", typed="")]),
    # colab
    "colab": (colab_cfg, [
        step("colab", "secret"), step("colab", "setup"), step("--json", "colab", "setup"), step("colab", "setup", "--name", "c2", "--connect", "box.example:2222", "--user", "u"),
        step("--json", "colab", "setup", "--name", "a1", "--port", "30000"), step("colab", "secret"), step("--json", "colab", "secret"),
        step("colab", "secret", NO_SSHD="1"), step("colab", "notebook", "--name", "x_y", "-o", "n.ipynb"),
        step("colab", "setup", "--port", "23000"), step("colab", "setup", "--name", "box"), step("colab", "setup", "--name", "n", "--port", "30000"),
        step("colab", "setup", "--name", "n", "--port", "80")]),
    "colab, first run fails": (nothing, [
        step("colab", "setup", IPS=""), step("colab", "setup", IPS="10.0.0.1 1.2.3"), step("colab", "setup", USER=None), step("colab", "setup", USER="a b"),
        step("colab", "setup", "--name", "a b"), step("colab", "setup", "--connect", "a b"), step("colab", "setup", "--connect", "h:x"),
        step("colab", "setup", "--connect", "h:99999x"), step("colab", "setup", "--connect", "h:"),
        step("colab", "setup", NO_KEYGEN="1"), step("colab", "setup", NO_SSHD="1"), step("colab", "setup", "--authorized-keys", "bare"),
        step("colab", "setup", "--authorized-keys", "~/new/dir/keys", "--connect", "[2001:db8::1]:22")]),
    "colab, other keys": (both(write("home/.ssh/authorized_keys", "ssh-rsa A me\r\nx loadbearer-colab-tunnel \nlast"), write(CFG, "broken")),
                          [step("colab", "setup"), step("--config", "c.toml", "colab", "setup")]),
    # restart
    "restart, no daemon": (nothing, [step(*AT, "restart"), step(*AT, "--json", "restart")]),
    "restart, no daemon but a unit": (write(UNIT, unit_text), [step(*AT, "restart")]),
    "restart, manual": (write(UNIT, unit_text), [step("--url", FAKE, "restart"), step("--url", FAKE, "--json", "restart"), step("--url", FAKE, "restart", MAINPID="5")]),
    "restart, old unit": (write(UNIT, unit_text.replace("KillMode=process", "KillMode=mixed")), [step("--url", FAKE, "restart", MAINPID="42")]),
    "restart, systemctl fails": (write(UNIT, unit_text), [step("--url", FAKE, "restart", MAINPID="42", START_FAILS="1")]),
    "restart, every answer": (write(UNIT, unit_text), [step("--url", FAKE, "restart", MAINPID="42"), step("--url", FAKE, "--json", "restart", MAINPID="42")]),
}
if "--slow" in sys.argv:  # 30 s and 10 s per binary
    CASES["init, the daemon never answers"] = (colab_cfg, [step("init", "--keep-config")])
    CASES["restart, a job still pending"] = (write(UNIT, unit_text), [step("--url", FAKE, "--token", "slow", "restart", MAINPID="42")])


def host(name, **more):
    return {"name": name, "ssh": None, "os": "linux", "status": "online", "enabled": True, "suspect": False, "cores": 8, "slots": 8,
            "reserve": 0, "used": 0, "running_jobs": 0, "external": 0, "free": 7, "busy": 0.5, "mem_free_mb": 1000, "load1": 0.5,
            "uname": "Linux", "tags": [], "tools": ["cargo"], "last_error": None, "last_probe_secs_ago": 1, **more}


HOSTS = [
    host("ok", disk_free_mb=2_500_000, tools=["cargo", "go"]), host("low", disk_free_mb=512), host("full", disk_free_mb=90000, disk_low=True),
    host("drained", enabled=False, ssh="d"), host("shaky", suspect=True, ssh="s"),
    host("new", status="unknown", cores=None), host("gone", status="offline", ssh="g", last_error="timed out"),
    host("quiet", status="offline", ssh="q"), host("here", status="offline"), host("win", status="offline", os="windows", ssh="w"),
    host("gpu", status="offline", colab=True), host("gpu2", colab=True),
]


class Scripted(http.server.BaseHTTPRequestHandler):
    """A daemon of another build; its `started_ms` is new on every call, as after a restart."""
    n = 0

    def do_GET(self):
        Scripted.n += 1
        jobs = [{"id": f"j{i}", "host": h, "state": s} for i, (h, s) in enumerate(
            [("a", "picked_up"), (None, "rerun"), ("b", "lost"), ("b", "lost"), ("c", "unreachable")])]
        job = lambda i, err: {"id": i, "spec": {"command": "x"}, "state": "error", "host": "b", "attempts": 1, "exit_code": None,
                              "error": err, "submitted_at": 1, "started_at": None, "finished_at": 2}
        body = {
            "/health": {"ok": True, "version": "0.0.9", "build": "abc", "pid": 42, "started_ms": Scripted.n,
                        "state_dir": "/s", "state_dir_free_mb": 700, "secret_store": "unavailable"},
            "/hosts": HOSTS, "/recovery": {"started_ms": 1, "jobs": jobs}, "/jobs/j2": job("j2", "host went away"), "/jobs/j3": job("j3", None),
        }.get(self.path)
        token = self.headers.get("authorization", "")
        if token == "Bearer slow" and self.path == "/recovery":
            body["jobs"].append({"id": "j9", "host": "d", "state": "pending"})
        code = 200 if body is not None else 404
        if token == "Bearer bad" and self.path == "/hosts":
            code, body = 401, {"error": "bad token", "code": "unauthorized"}
        data = json.dumps(body if body is not None else {"error": "no such thing", "code": "not_found"}).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *_):
        pass


def diff(name, a, b):
    return "".join(difflib.unified_diff(a.splitlines(True), b.splitlines(True), f"original {name}", f"other {name}", n=1))


def main():
    root = Path(tempfile.mkdtemp(prefix="lb-compare-"))
    serve = root / "serve"
    (serve / "home").mkdir(parents=True)
    (serve / "c.toml").write_text(
        f'listen = "127.0.0.1:{PORT + 1}"\nstate_dir = "{serve}/state"\n[[host]]\nname = "h"\nshell = "bash -s"\nbase_dir = "{serve}/h"\n')
    daemon = subprocess.Popen([ORIG, "serve", "--config", str(serve / "c.toml")], stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env={"HOME": str(serve / "home"), "PATH": "/usr/bin:/bin"})
    fake = http.server.ThreadingHTTPServer(("127.0.0.1", PORT + 2), Scripted)
    threading.Thread(target=fake.serve_forever, daemon=True).start()
    bad = steps = 0
    try:
        for _ in range(100):
            try:
                hosts = json.load(urllib.request.urlopen(REAL + "/hosts", timeout=5))
                if all(h["cores"] is not None for h in hosts):
                    break
            except OSError:
                pass
            time.sleep(0.1)
        for name, (prepare, todo) in CASES.items():
            want = run_case(ORIG, root / "run", prepare, todo)
            got = run_case(OTHER, root / "run", prepare, todo)
            out = ""
            for w, g in zip(want, got):
                steps += 1
                d = "" if w["code"] == g["code"] else f"exit code {w['code']}, other {g['code']}\n"
                d += diff("stdout", w["stdout"], g["stdout"]) + diff("stderr", w["stderr"], g["stderr"])
                for f in sorted(w["tree"].keys() | g["tree"].keys()):
                    d += diff(f, w["tree"].get(f, "missing"), g["tree"].get(f, "missing"))
                if d:
                    out += f"  $ lb {' '.join(w['args'])!r}\n{d}\n"
            print("same" if not out else "DIFF", name)
            if out:
                bad += 1
                print(out[:3000])
            if "-v" in sys.argv:
                for w in want:
                    print("  $ lb", *w["args"], "->", w["code"], "\n" + w["stdout"] + w["stderr"])
    finally:
        fake.shutdown()
        daemon.terminate()
        daemon.wait()
        shutil.rmtree(root, ignore_errors=True)
    print(f"compare: {len(CASES) - bad} of {len(CASES)} cases the same ({steps} commands)")
    return bad > 0


sys.exit(main())
