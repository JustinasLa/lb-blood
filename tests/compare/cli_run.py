#!/usr/bin/env python3
"""Run the Rust lb and the Blood lb against a made-up daemon on 127.0.0.1:17821; compare stdout, stderr,
exit code, the requests they made and the files they wrote.

  LB_BUILD=4371ce4 ./build.sh && LB_REF=PATH_TO_THE_RUST_LB tests/compare/cli_run.py [-k TEXT] [--show]

Each run talks to its own copy of the daemon, under its own URL prefix."""
import argparse, base64, concurrent.futures as cf, http.server, io, json, os, pty, re, shutil, signal, subprocess
import tarfile, tempfile, threading, time, urllib.parse as up

REF = os.environ.get("LB_REF", os.path.expanduser("~/src/loadbearer/target/release/lb"))
NEW = os.environ.get("LB_NEW", os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../lb"))
TOP = tempfile.mkdtemp(prefix="lbrun-", dir="/tmp")
NOW = int(time.time() * 1000)
T0 = 1_700_000_000_000

def host(name, **kw):
    h = dict(name=name, ssh=None, colab=False, opt_in=[], os="linux", status="online", enabled=True, suspect=False, cores=8, slots=8,
             reserve=0, used=0, running_jobs=0, external=0, free=8, busy=0.5, mem_free_mb=12000, disk_free_mb=123456, disk_total_mb=500000,
             disk_low=False, mem_total_mb=16000, mem_reserved_mb=1000, load1=0.25, cpu_pressure=None, overloaded=False, fallback=False,
             uname="Linux x", tags=[name, "linux"], tools=["git", "cargo"], gpus=[], gpus_free=0, last_error=None, last_probe_secs_ago=3,
             idle_workers=0, session_mode=None)
    h.update(kw)
    return h

def gpu(i, name, vendor="nvidia", mem=8192, state="free", **kw):
    return dict(index=i, vendor=vendor, name=name, mem_mb=mem, mem_used_mb=100, util=0, state=state, shared_jobs=0, share_used=0.0, mem_room_mb=None) | kw

HOSTS = [
    host("pc", gpus=[gpu(0, "NVIDIA GeForce RTX 2070 SUPER")], gpus_free=1, tags=["pc", "linux", "gpu"]),
    host("box", reserve=3, used=6, external=1, free=2, busy=7.25, load1=17.04, cpu_pressure=93.6, overloaded=True, fallback=True, tools=[]),
    host("amd", gpus=[gpu(0, "AMD Radeon RX 7900 XTX", "amd", 24576, "shared", shared_jobs=2, share_used=0.75, mem_room_mb=5000), gpu(1, "AMD Instinct MI210", "amd", 65536, "busy")], external=2),
    host("off", status="offline", cores=None, slots=None, busy=None, mem_free_mb=None, mem_total_mb=None, disk_free_mb=None, last_error="ssh: connect to host off port 22:\nConnection timed out " + "x" * 60),
    host("drained", enabled=False, suspect=True, session_mode="per-job", disk_low=True, disk_free_mb=512, mem_total_mb=None),
    host("colab", colab=True, status="unknown", opt_in=["colab", "t4"], tags=["colab", "t4", "linux"]),
    host("away", waiting_jobs=[dict(id="a1", until=NOW + 3_630_500), dict(id="a2")], left_behind=["a1", "a0"]),
    host("one", waiting_jobs=[dict(id="a3")], gpus=[gpu(0, "GPU", "unknown", state="shared", shared_jobs=1, share_used=0.005), gpu(1, "NVIDIA A100")], external=1),
]

def job(id, cmd="echo hi", state="succeeded", exit=0, host="pc", **kw):
    spec = {"command": cmd} | kw.pop("spec", {})
    done = state not in ("queued", "running")
    return dict(id=id, spec=spec, state=state, host=host, attempts=1, hosts_tried=[host] if host else [], exit_code=exit if done else None,
                error=None, error_kind=None, submitted_at=T0, started_at=T0 + 1000 if host else None, finished_at=T0 + 3500 if done else None) | kw

OLD = [
    job("k1", "make -j8 " + "long " * 20, submitted_at=NOW - 7_230_000, finished_at=T0 + 726_000),
    job("k2", "a\nb", "failed", 3, submitted_at=NOW - 90_500, spec=dict(name="náme", priority="high", repo="https://x/y", rev="v1", secrets={"A": "***", "B": "***"}), hosts_tried=["pc", "box"], attempts=2, restart_reruns=1),
    job("k3", "sleep 9", "running", host="away", submitted_at=NOW - 600_500, reconnecting_since=NOW - 65_500, reconnecting_until=NOW + 1_830_500, spec=dict(repo="r", priority="low")),
    job("k4", "x", "error", None, None, error="no host can run it", error_kind="no_eligible_host", attempts=0, submitted_at=NOW - 500_000_000, shard=None),
    job("k5", "x", "queued", None, None, submitted_at=NOW - 200_000_500, gpu_ids=[]),
    job("k6", "x", "timed_out", None, submitted_at=NOW - 200_000_500, error="timed out after 5s", spec=dict(shard=0, shards=2, group="g", env={"A": "1"}, gpus=0.5, out=["o"]), gpu_ids=[0], gpu_vendor="nvidia", out_bytes=None),
    job("k7", "x", "cancelled", None, submitted_at=NOW - 4_000_500, spec=dict(gpus=2, mem_mb=5)),
]
OLD = [{k: v for k, v in j.items() if not (k in ("shard", "out_bytes") and v is None)} for j in OLD]
MORE = [job("n%02d" % i, "echo %d" % i, submitted_at=NOW - 10_000_500) for i in range(40)]

def tar(files):
    f = io.BytesIO()
    with tarfile.open(fileobj=f, mode="w", format=tarfile.GNU_FORMAT) as t:
        for name, data in files:
            i = tarfile.TarInfo(name)
            if data is None: i.type, i.linkname = tarfile.SYMTYPE, "/etc/passwd"
            else: i.size = len(data)
            t.addfile(i, io.BytesIO(data or b""))
    return f.getvalue()

class World:
    """One daemon. A job's command says what it does: words like `fail3`, `err`, `out`, `hang`."""
    def __init__(self, flags): self.jobs, self.logs, self.reqs, self.flags, self.lock = {}, {}, [], flags, threading.Lock()
    def find(self, id):
        if id in self.jobs: return self.jobs[id]
        for j in OLD + MORE:
            if j["id"] == id: return j
    def add(self, spec):
        n = len(self.jobs)
        id = "job%d" % (n + 1)
        want = [t for t in spec.get("requires", []) if any(h["name"] == t for h in HOSTS)]
        j = dict(id=id, spec=spec, state="queued", host=None, attempts=1, hosts_tried=[], exit_code=None, error=None, error_kind=None,
                 submitted_at=T0, started_at=None, finished_at=None, _host=want[-1] if want else ["pc", "box", "amd"][n % 3], _polls=0)
        if spec.get("secrets"): spec["secrets"] = {k: "***" for k in sorted(spec["secrets"])}
        cmd = spec["command"]
        out = ("hello from %d\n" % n).encode()
        if "big" in cmd: out = b"".join(b"line %07d\n" % i for i in range(30000))
        if "bin" in cmd: out = b"a\xff\xfe\xe2\x82\nno newline \xc3\xa9"
        if "quiet" in cmd: out = b""
        self.logs[id] = out
        self.jobs[id] = j
        return j
    def step(self, j):
        """What happens between two polls of a job: queued, running with half the output, done."""
        cmd = j["spec"]["command"]
        j["_polls"] += 1
        if j["_polls"] == 1: return
        if j["_polls"] == 2 or ("hang" in cmd and j["state"] != "cancelled" and "_cancel" not in j):
            j.update(state="running", host=j["_host"], hosts_tried=[j["_host"]], started_at=T0 + 1000)
            return
        if j["state"] not in ("queued", "running"): return
        m = re.search(r"fail(\d+)", cmd)
        j.update(state="failed" if m else "succeeded", exit_code=int(m.group(1)) if m else 0, finished_at=T0 + 1000 + 61_250 * (len(self.logs[j["id"]]) % 7 + 1))
        if "_cancel" in j: j.update(state="cancelled", exit_code=None)
        if "timeout" in cmd: j.update(state="timed_out", exit_code=None, error="timed out after 5s")
        if "err" in cmd: j.update(state="error", exit_code=None, error="lost it", error_kind="transport")
        if "nohost" in cmd: j.update(state="error", exit_code=None, host=None, error="no host", error_kind="no_eligible_host")
        if j["spec"].get("out") and "noout" not in cmd and j["exit_code"] is not None: j["out_bytes"] = 10240
    def visible(self, j):
        n = len(self.logs[j["id"]])
        return {"queued": 0, "running": n // 2}.get(j["state"], n)

def clean(j): return {k: v for k, v in j.items() if not k.startswith("_")}
WORLDS = {"": World([])}

class H(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def handle(self):
        try: super().handle()
        except OSError: pass  # Ctrl-C ends a request early
    def log_message(self, *a): pass
    def reply(self, status, body=b"", ctype="application/json", **hdr):
        if not isinstance(body, bytes): body = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("content-type", ctype); self.send_header("content-length", str(len(body)))
        self.send_header("x-lb-version", "0.1.0"); self.send_header("x-lb-build", "4371ce4")
        for k, v in hdr.items(): self.send_header(k.replace("_", "-"), v)
        self.end_headers(); self.wfile.write(body)
    def err(self, status, code, msg): self.reply(status, {"error": msg, "code": code})
    def handle_any(self):
        body = self.rfile.read(int(self.headers.get("content-length") or 0))
        u = up.urlsplit(self.path)
        # Runs that take the URL from a config file have no prefix.
        world, path = u.path[1:].split("/", 1) if u.path.count("/") > 1 else ("", u.path[1:])
        w, q = WORLDS[world], dict(up.parse_qsl(u.query))
        with w.lock:
            r = self.route(w, self.command, path, q, body)
        if r: time.sleep(r)
    def route(self, w, m, path, q, body):
        # Repeated polls are left out: how many there are depends on timing.
        if not (path == "watch" or path.endswith("/log")):
            shown = body.decode("latin1") if len(body) < 5000 else "%d bytes" % len(body)
            w.reqs.append((m, path, tuple(sorted(q.items())), self.headers.get("authorization"), self.headers.get("content-type"),
                           "pack" if path.startswith("snapshots") else re.sub(r'"shard-\d+"', '"G"', shown)))
        p = path.split("/")
        if "500" in w.flags: return self.reply(500, b"boom " * 100, "text/plain")
        if "401" in w.flags: return self.err(401, "unauthorized", "bad or missing token")
        if path == "health": return self.reply(200, {"ok": True, "state_dir": "/var/x", "state_dir_free_mb": 20480} if "nodir" not in w.flags else {"ok": True})
        if path == "hosts": return self.reply(200, [h for h in HOSTS if h["name"] in ("off", "drained")] if "nohosts" in w.flags else HOSTS)
        if p[0] == "hosts":
            h = [h for h in HOSTS if h["name"] == p[1]]
            return self.reply(200, h[0] | {"enabled": p[2] == "enable"}) if h else self.err(404, "unknown_host", "no host " + p[1])
        if path == "jobs" and m == "POST":
            if "refuse" in w.flags: return self.err(422, "no_eligible_host", "no host has tag x")
            return self.reply(200, clean(w.add(json.loads(body))))
        if path == "jobs/batch": return self.reply(200, [clean(w.add(s)) for s in json.loads(body)])
        if path == "jobs":
            js = [] if "nojobs" in w.flags else OLD + MORE if "more" in w.flags else OLD
            return self.reply(200, js[-int(q["last"]):] if "last" in q and "old" not in w.flags else js)
        if path == "watch":
            ups = []
            for x in json.loads(body)["jobs"]:
                j = w.jobs[x["id"]]
                w.step(j)
                data = w.logs[x["id"]][x["offset"]:w.visible(j)]
                done = j["state"] not in ("queued", "running")
                if data or done: ups.append(dict(id=x["id"], data=base64.b64encode(data).decode(), next_offset=x["offset"] + len(data), done=done, job=clean(j)))
            self.reply(200, {"updates": ups})
            return
        if p[0] == "snapshots":
            if m == "GET":
                if "have" in w.flags: return self.reply(200)
                return self.reply(404, {"error": "no", "code": "not_found"}, **({"x_lb_base": w.base} if getattr(w, "base", None) else {}))
            if "base" in q and "stale" in w.flags: return self.err(409, "no_base", "gone")
            return self.reply(200, {})
        j = w.find(p[1])
        if not j: return self.err(404, "not_found", "no job " + p[1])
        if len(p) == 2: return self.reply(200, clean(j))
        if p[2] == "cancel":
            if "nocancel" in w.flags: return self.err(500, "internal", "can't")
            if p[1] in w.jobs and "stubborn" not in w.flags: j["_cancel"] = 1
            return self.reply(200, clean(j))
        if p[2] == "out":
            if m == "DELETE": return self.reply(200, {})
            if "gone" in w.flags: return self.err(404, "not_found", "gone")
            if "badtar" in w.flags: return self.reply(200, b"x" * 700, "application/x-tar")
            return self.reply(200, tar([("o/a.txt", p[1].encode()), ("o/b.bin", b"\0" * 3000), ("../evil", b"x"), ("ln", None)]), "application/x-tar")
        if p[2] == "log":
            off = int(q["offset"])
            if p[1] in w.jobs:
                if q["wait_ms"] != "0": w.step(j)
                data = w.logs[p[1]][off:w.visible(j)][:65536]
            else: data = (b"old log\nof " + p[1].encode() + b"\n")[off:]
            over = j["state"] not in ("queued", "running")
            h = {"x_lb_next_offset": str(off + len(data)), "x_lb_done": "true" if over and not (p[1] in w.jobs and off + len(data) < len(w.logs[p[1]])) else "false", "x_lb_state": j["state"]}
            if j["host"]: h["x_lb_host"] = j["host"]
            self.reply(200, data, "application/octet-stream", **h)
            return 0.02
    do_GET = do_POST = do_PUT = do_DELETE = handle_any

CASES = []
def case(args, flags="", inp=b"", tty=False, sigs=(), repo=False, files={}, env={}):
    CASES.append(dict(args=args, flags=flags.split(), inp=inp, tty=tty, sigs=sigs, repo=repo, files=files, env=env))

def cases():
    for j in ([], ["--json"]):
        run = lambda *a, **k: case(j + list(a), **k)
        for f in ("", "nojobs", "more", "more old", "500", "401"):
            run("status", flags=f); run("hosts", flags=f)
        run("status", "--all", flags="more"); run("hosts", flags="nodir"); run("hosts", flags="nohosts")
        for i in range(1, 8): run("status", "k%d" % i)
        for i in ("k1", "k3", "nope"): run("logs", i)
        run("status", "nope"); run("logs", "-f", "k1"); run("logs", "-f", "nope")
        run("cancel", "k1"); run("cancel", "k3", "k5"); run("cancel", "k1", "nope")
        run("drain", "pc"); run("enable", "pc"); run("drain", "nope")
        run("fetch", "k1"); run("fetch", "k6"); run("fetch", "nope")
        for c in ("echo", "fail3", "fail300", "timeout", "err", "nohost", "bin", "big", "quiet"): run("run", c)
        run("run", "--detach", "x"); run("run", "echo", "a  b", "-n"); run("run", "x", flags="refuse"); run("run", "x", flags="401"); run("run", "x", flags="500")
        run("run", "--name", "n", "--cpus", "2", "--gpus", "0.5", "--mem", "4G", "--gpu-mem", "1.5G", "--requires", "linux,gpu", "--requires", "pc", "--env", "Z=1", "--env", "A=b=c",
            "--env", "Z=2", "--secret", "S=v", "--secret", "FROM_ENV", "--out", "a", "--out", "b/*", "--out-dir", "o1", "--timeout", "5m", "--queue-timeout", "1h", "--retries", "3",
            "--cache-key", "ck", "--priority", "high", "--repo", "https://r", "--rev", "main", "x", env={"FROM_ENV": "é"})
        run("run", "--gpus", "2", "--detach", "x"); run("run", "--gpus", "0", "--detach", "x"); run("run", "--token", "tok", "--detach", "x")
        for f in ("", "gone", "badtar"):
            for c in ("x", "fail3", "noout", "err"): run("run", "--out", "o", c, flags=f)
            run("batch", "--out", "o", "--out-dir", "d", "-", inp=b"x\nfail2\nnoout\nquiet\n", flags=f)
            run("shard", "-n", "2", "--out", "o", "x", flags=f); run("each", "--out", "o", "--out-dir", "/tmp/../" + TOP[1:] + "/abs/", "x", flags=f)
        run("batch", "f.txt", files={"f.txt": b"# c\n\n  one  \r\nbig\n fail4 " + b"w" * 80 + b"\nerr\nbin\n"}); run("batch", "-q", "-", inp=b"a\nb\nnohost")
        run("batch", "f.txt", files={"f.txt": b"#\n"}); run("batch", "f.txt", files={"f.txt": b"\xff\n"}); run("batch", "-", inp=b"\xff"); run("batch", "none.txt"); run("batch", ".")
        run("batch", "-", inp=b"a\nb", flags="401")
        run("shard", "-n", "3", "x"); run("shard", "-n", "0", "x"); run("shard", "--auto", "x"); run("shard", "--auto", "-q", "--mem", "3G", "x"); run("shard", "--auto", "--cpus", "3", "x")
        run("shard", "--auto", "--gpus", "1", "x"); run("shard", "--auto", "--gpus", "0.2", "x"); run("shard", "--auto", "--gpu-mem", "2G", "x"); run("shard", "--auto", "x", flags="nohosts")
        run("shard", "--auto", "--requires", "colab", "x"); run("shard", "--auto", "--gpus", "9", "x")
        run("each", "x"); run("each", "-q", "--requires", "gpu", "fail1"); run("each", "x", flags="nohosts"); run("each", "--requires", "nope", "x")
        for f in ("", "have", "base", "base stale"):
            run("run", "--here", "x", flags=f, repo=True); run("batch", "--here", "--cache-key", "k", "-", inp=b"a\nb", flags=f, repo=True)
        run("run", "--here", "x")
        # Ctrl-C: once, twice, and when cancelling fails.
        run("run", "hang", sigs=(1.0,)); run("run", "hang", sigs=(1.0, 0.7), flags="stubborn"); run("run", "hang", sigs=(1.0,), flags="nocancel")
        run("batch", "-", inp=b"hang\nx\nhang", sigs=(1.0,)); run("each", "hang", sigs=(1.0, 0.1)); run("logs", "-f", "k3", sigs=(1.0,))
        run("man", "--dir", "m/n"); run("man", "--dir", "/proc/x"); run("man", "--dir", "f.txt/x", files={"f.txt": b""})
        run("colab", "notebook", "--name", "a b"); run("colab", "notebook", "--output", "nb.ipynb"); run("colab", "notebook", "--name", "c2", "--output", "no/nb"); run("colab", "secret")
        run("colab", "setup", "--name", "a b"); run("serve"); run("serve", files={"c.toml": b"listen = 5\n"}); run("status", files={"c.toml": b"x = [\n"})
        run("setup-agents", "--list"); run("setup-agents", "--dry-run"); run("restart", flags="401")
    for a in (["status"], ["hosts"], ["run", "x"], ["batch", "f.txt"], ["guide"], ["man"], ["status", "nope"]): case(a, tty=True, files={"f.txt": b"x\nfail1\n"})
    for sh in ("bash", "zsh", "fish", "elvish", "powershell"): case(["completions", sh])
    # Without LB_URL, the config says where the daemon is.
    for l in (b"0.0.0.0:17821", b"127.0.0.1:17821", b"[::]:17821", b"[::1]:17821", b"127.0.0.1:17822"):
        case(["hosts"], files={"c.toml": b'listen = "' + l + b'"\ntoken = "t"\n[[host]]\nname = "a"\n'}, env={"LB_URL": None})

def snapshot(d):
    out = {}
    for r, ds, fs in os.walk(d):
        if ".git" in ds: ds.remove(".git")
        for f in fs + [x for x in ds if os.path.islink(os.path.join(r, x))]:
            p = os.path.join(r, f)
            out[os.path.relpath(p, d)] = os.readlink(p) if os.path.islink(p) else open(p, "rb").read()
    return out

def one(exe, tag, n, c):
    home = os.path.join(TOP, "wo%s%drld" % (tag, n)); work = home + "/w"
    os.makedirs(work)
    for k, v in c["files"].items(): open(work + "/" + k, "wb").write(v)
    world = "wo%s%drld" % (tag, n)
    w = WORLDS[world] = World(c["flags"])
    env = {"HOME": home, "PATH": "/usr/bin:/bin", "LB_URL": "http://127.0.0.1:17821/" + world, "LB_CONFIG": work + "/c.toml", "LANG": "C.UTF-8", "TMPDIR": home}
    env = {k: v for k, v in (env | c["env"]).items() if v is not None}
    if c["repo"]:
        g = lambda *a: subprocess.run(["git", "-C", work, "-c", "user.name=t", "-c", "user.email=t@t", *a], check=True, capture_output=True, env=env | {"GIT_AUTHOR_DATE": "@1 +0000", "GIT_COMMITTER_DATE": "@1 +0000"}).stdout.decode().strip()
        g("init", "-q"); open(work + "/f", "w").write("1"); os.mkdir(work + "/sub"); open(work + "/sub/g", "w").write("2" * 3000)
        g("add", "."); g("commit", "-qm", "x"); open(work + "/f", "w").write("changed")
        if "base" in c["flags"]: w.base = g("rev-parse", "HEAD")
        work += "/sub"
    if c["tty"]:
        pid, fd = pty.fork()
        if pid == 0: os.chdir(work); os.execve(exe, [exe] + c["args"], env)
        out = b""
        while True:
            try: b = os.read(fd, 65536)
            except OSError: break
            if not b: break
            out += b
        os.close(fd); code, err = os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), b""
    else:
        p = subprocess.Popen([exe] + c["args"], env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, cwd=work)
        def send():
            for s in c["sigs"]: time.sleep(s); p.send_signal(signal.SIGINT)
        t = threading.Thread(target=send); t.start()
        try: out, err = p.communicate(c["inp"], timeout=20); code = p.returncode
        except subprocess.TimeoutExpired: p.kill(); out, err = p.communicate(); code = "timeout"
        t.join()
    # Each run has its own directory and URL; snapshots of it get a scope of their own.
    same = lambda b: re.sub(rb"here-[\w.-]+", b"here-K", b.replace(world.encode(), b"W").replace(exe.encode(), b"LB")) if b.count(b"\0") < 1 else b
    files = {k: same(v) if isinstance(v, bytes) else v for k, v in snapshot(home).items()}
    reqs = json.loads(same(json.dumps(w.reqs).encode()))
    # How often a client polls depends on timing.
    reqs = [r for i, r in enumerate(reqs) if i == 0 or r != reqs[i - 1]]
    # Several jobs' --out files are fetched at once, in no fixed order.
    many = c["args"][:1] == ["--json"] and c["args"][1] or c["args"][0]
    if "--out" in c["args"] and many in ("batch", "shard", "each"): reqs.sort(key=str); err = b"\n".join(sorted(err.split(b"\n")))
    # The original asks for hosts and health at once; the port one by one, and not for health once hosts failed.
    if many == "hosts": reqs.sort(key=str)
    if {"401", "500"} & set(c["flags"]): reqs = [r for r in reqs if r[1] != "health"]
    return dict(code=code, stdout=same(out), stderr=same(err), requests=reqs, files=files)

def main():
    a = argparse.ArgumentParser(); a.add_argument("-k", default=""); a.add_argument("--show", action="store_true"); a = a.parse_args()
    cases()
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 17821), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    todo = [(n, c) for n, c in enumerate(CASES) if a.k in " ".join(c["args"]) + " | " + " ".join(c["flags"])]
    bad = 0
    with cf.ThreadPoolExecutor(6) as ex:
        got = [(c, ex.submit(one, REF, "r", n, c), ex.submit(one, NEW, "n", n, c)) for n, c in todo]
        for c, r, m in got:
            r, m = r.result(), m.result()
            if a.show: print("==", c["args"], c["flags"], r["code"], "\n" + (r["stdout"] + b"--\n" + r["stderr"]).decode("utf8", "replace")[:3000])
            diff = [k for k in r if r[k] != m[k]]
            if not diff: continue
            bad += 1
            print("DIFF", c["args"], c["flags"], "pty" if c["tty"] else "", {k: v for k, v in c["files"].items()} or "")
            for k in diff:
                x, y = r[k], m[k]
                if isinstance(x, dict): keys = [f for f in {**x, **y} if x.get(f) != y.get(f)]; x, y = {f: x.get(f) for f in keys}, {f: y.get(f) for f in keys}
                x, y = repr(x), repr(y)
                at = max(0, next((i for i, (p, q) in enumerate(zip(x, y)) if p != q), 0) - 100)
                print("  %s\n    rust:  %s\n    blood: %s" % (k, x[at:at + 500], y[at:at + 500]))
    print("%d runs: %d the same, %d different" % (len(todo), len(todo) - bad, bad))
    shutil.rmtree(TOP)
    raise SystemExit(bad > 0)
main()
