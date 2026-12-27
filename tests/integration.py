#!/usr/bin/env python3
"""loadbearer's tests/integration.rs as a black box: real `lb serve` daemons with fake local hosts.

    tests/integration.py PATH_TO_LB [-k TEXT]... [-j N]

One function per Rust test, same name, same assertions. Each test has its own temp dir with the
state, the hosts' base dirs and HOME, and a free port on 127.0.0.1. Where the Rust test calls the
daemon in-process, this one uses signals: SIGTERM is a restart, SIGINT a real stop, SIGKILL a crash.
"""
import argparse, base64, http.client, io, itertools, json, os, queue, random, re, shutil, signal, socket
import subprocess, sys, tarfile, tempfile, threading, time, traceback

MAX_WAIT_MS = 25_000
STATES = {"queued", "running", "succeeded", "failed", "cancelled", "timed_out", "error"}
SEMVER = "0.1.0"
SECRET = "s3cr3t-Value-42"
# Shell source that tests $TOKEN against SECRET without spelling it out.
TOKEN_IS_SECRET = "test \"$TOKEN\" = 's3cr3t-''Value-42'"
BASH = "bash -s"
LB = ""
ROOT = ""  # every test's dir is in here
TESTS = []


class Skip(Exception):
    pass


def test(f):
    TESTS.append(f)
    return f


# ---------- assertions ----------

def check(ok, ctx=""):
    if not ok:
        raise AssertionError(str(ctx))


def eq(got, want, ctx=""):
    check(got == want, f"{got!r} != {want!r}  {ctx}")


def has(text, part):
    check(part in text, f"no {part!r} in: {text}")


def hasnt(text, part):
    check(part not in text, f"{part!r} in: {text}")


def until(secs, what, ok, every=0.05):
    """Wait until `ok()` gives something true, and return it."""
    end = time.monotonic() + secs
    while True:
        v = ok()
        if v:
            return v
        if time.monotonic() > end:
            raise AssertionError(what() if callable(what) else what)
        time.sleep(every)


# ---------- processes ----------
# Everything a test starts has LB_IT=<its dir> in its environment, jobs and orphans included, so it
# can be found and killed whatever process group or parent it ended up with.

spawn_lock = threading.Lock()


def environ(d, extra=None):
    drop = {"LB_CONFIG", "LB_URL", "LB_TOKEN", "NOTIFY_SOCKET", "LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES", "FDSTORE",
            "SYSTEMD_EXEC_PID", "INVOCATION_ID", "MANAGERPID", "RUST_LOG", "CUDA_VISIBLE_DEVICES", "ROCR_VISIBLE_DEVICES"}
    e = {k: v for k, v in os.environ.items() if k not in drop}
    e.update(HOME=f"{d}/home", LB_IT=d, **(extra or {}))
    return e


def popen(d, args, env=None, **kw):
    kw = {"stdin": subprocess.DEVNULL, "stdout": subprocess.PIPE, "stderr": subprocess.STDOUT, **kw}
    with spawn_lock:
        return subprocess.Popen(args, env=environ(d, env), **kw)


def run(d, args, env=None, timeout=60, **kw):
    p = popen(d, args, env, **kw)
    try:
        out = p.communicate(timeout=timeout)[0]
    except subprocess.TimeoutExpired:
        p.kill()
        raise AssertionError(f"{args} still runs after {timeout}s")
    return p.returncode, out


def started_in(d):
    """Pids of the live processes that a test in `d` (or below it) started."""
    out = []
    for p in os.listdir("/proc"):
        if p.isdigit() and int(p) != os.getpid():
            try:
                with open(f"/proc/{p}/environ", "rb") as f:
                    if b"\0LB_IT=" + d.encode() in b"\0" + f.read():
                        out.append(int(p))
            except OSError:
                pass
    return out


def kill_all(d):
    for _ in range(100):
        left = started_in(d)
        if not left:
            return
        for p in left:
            try:
                os.kill(p, signal.SIGKILL)
            except OSError:
                pass
        time.sleep(0.02)


def pgrep(pattern):
    return bool(subprocess.run(["pgrep", "-f", pattern], stdout=subprocess.PIPE).stdout)


def alive(pid):
    """A killed process may stay a zombie for a moment: only count live ones."""
    try:
        return not read(f"/proc/{pid}/stat").rsplit(")", 1)[1].strip().startswith("Z")
    except OSError:
        return False


def parent(pid):
    return int(read(f"/proc/{pid}/stat").rsplit(")", 1)[1].split()[1])


# ---------- files ----------

def read(p):
    with open(p, encoding="utf-8", errors="replace", newline="") as f:
        return f.read()


def write(p, text="", mode=None):
    with open(p, "w") as f:
        f.write(text)
    if mode is not None:
        os.chmod(p, mode)
    return p


def ls(d):
    try:
        return os.listdir(d)
    except FileNotFoundError:
        return []


def files_containing(d, needle):
    hits = []
    for top, _, files in os.walk(d):
        for f in files:
            try:
                with open(f"{top}/{f}", "rb") as h:
                    if needle.encode() in h.read():
                        hits.append(f"{top}/{f}")
            except OSError:
                pass
    return hits


# ---------- the API ----------

class J(dict):
    """A JSON object; `j.key` is None (or empty) for a key the daemon leaves out."""
    EMPTY = {"restart_reruns": 0, "gpu_ids": [], "waiting_jobs": [], "left_behind": [], "hosts_tried": []}

    def __getattr__(self, k):
        return self.get(k, self.EMPTY.get(k))


def parse(data):
    return json.loads(data, object_hook=J)


def a_job(j):
    """What Rust's `Job` needs to load."""
    for k in ("id", "spec", "state", "attempts", "submitted_at"):
        check(k in j, f"no {k!r} in the job {j}")
    check(j.state in STATES and "command" in j.spec, j)
    return j


def a_host(h):
    for k in ("name", "os", "status", "enabled", "suspect", "reserve", "used", "running_jobs", "external", "free", "tags"):
        check(k in h, f"no {k!r} in the host {h}")
    check(h.status in ("unknown", "online", "offline"), h)
    return h


class ApiError(Exception):
    def __init__(self, status, code, msg):
        super().__init__(f"daemon error {status} {code}: {msg}")
        self.status, self.code, self.msg = status, code, msg


class TooLate(AssertionError):
    pass


class Client:
    """The part of src/client.rs the tests use. Connections are kept open between requests."""

    def __init__(self, port, token=None):
        self.port, self.token, self.local = port, token, threading.local()
        self.url = f"http://127.0.0.1:{port}"

    def ask(self, method, path, body=None, headers=None, timeout=MAX_WAIT_MS / 1000 + 15):
        """(status, headers, body). OSError or HTTPException when there is no answer."""
        h = dict(headers or {})
        if self.token:
            h.setdefault("authorization", f"Bearer {self.token}")
        while True:
            c = getattr(self.local, "conn", None)
            reused = c is not None and c.sock is not None
            if not reused:
                c = self.local.conn = http.client.HTTPConnection("127.0.0.1", self.port)
            c.timeout = timeout
            if c.sock:
                c.sock.settimeout(timeout)
            try:
                c.request(method, path, body, h)
                r = c.getresponse()
                data = r.read()
                return r.status, {k.lower(): v for k, v in r.getheaders()}, data
            except (OSError, http.client.HTTPException) as e:
                c.close()
                # The daemon may have closed a connection that was idle: not an answer to this request.
                if reused and isinstance(e, (http.client.RemoteDisconnected, ConnectionError)):
                    continue
                raise

    def send(self, method, path, body=None, follow=False, end=None, **kw):
        """`follow`: ride out a daemon restart for up to 60 s. `end`: when to give up (`TooLate`)."""
        if body is not None and not isinstance(body, bytes):
            body, kw["headers"] = json.dumps(body).encode(), {"content-type": "application/json"}
        give_up = time.monotonic() + 60
        while True:
            if end is not None:
                left = end - time.monotonic()
                if left <= 0:
                    raise TooLate()
                kw["timeout"] = left
            try:
                status, headers, data = self.ask(method, path, body, **kw)
                break
            except (OSError, http.client.HTTPException) as e:
                if end is not None and time.monotonic() >= end:
                    raise TooLate() from e
                if not follow or time.monotonic() > give_up:
                    raise
                time.sleep(0.5)
        if 200 <= status < 300:
            return headers, data
        try:
            e = parse(data)
            raise ApiError(status, e["code"], e["error"])
        except (ValueError, KeyError, TypeError):
            raise ApiError(status, "http", data.decode(errors="replace")[:300]) from None

    def json(self, *a, **kw):
        return parse(self.send(*a, **kw)[1])

    def health(self): return self.json("GET", "/health")
    def jobs(self): return [a_job(j) for j in self.json("GET", "/jobs")]
    def hosts(self): return [a_host(h) for h in self.json("GET", "/hosts")]
    def host(self, name): return next(h for h in self.hosts() if h.name == name)
    def job(self, id): return a_job(self.json("GET", f"/jobs/{id}"))
    def submit(self, spec): return a_job(self.json("POST", "/jobs", spec))
    def submit_many(self, specs): return [a_job(j) for j in self.json("POST", "/jobs/batch", specs)]
    def cancel(self, id): return a_job(self.json("POST", f"/jobs/{id}/cancel"))
    def set_host(self, name, on): return a_host(self.json("POST", f"/hosts/{name}/{'enable' if on else 'drain'}"))

    def watch(self, jobs, wait_ms):
        return self.json("POST", "/watch", {"jobs": jobs, "wait_ms": wait_ms}, follow=True)

    def log_wait(self, id, offset, wait_ms, state=None):
        path = f"/jobs/{id}/log?offset={offset}&wait_ms={wait_ms}" + (f"&state={state}" if state else "")
        h, data = self.send("GET", path, follow=wait_ms > 0)
        return J(data=data, next_offset=int(h.get("x-lb-next-offset", offset)), done=h.get("x-lb-done") == "true",
                 state=h.get("x-lb-state"), host=h.get("x-lb-host"))

    def log(self, id):
        return self.log_wait(id, 0, 0).data.decode("utf-8", "replace")

    def whole_log(self, id, secs=120):
        """The log's bytes, followed until the job is done."""
        out, off, end = b"", 0, time.monotonic() + secs
        while True:
            c = self.log_wait(id, off, 10_000)
            out += c.data
            off = c.next_offset
            if c.done:
                return out
            check(time.monotonic() < end, f"the log of {id} never ended")

    def wait(self, id, secs=120):
        """Wait until the job is finished. Rides out a daemon restart."""
        end = time.monotonic() + secs
        while True:
            try:
                j = a_job(self.json("GET", f"/jobs/{id}?wait_ms={MAX_WAIT_MS}", follow=True, end=end))
            except TooLate:
                raise AssertionError(f"job {id} did not finish in {secs}s: {self.job(id)}\n{self.log(id)[-2000:]}") from None
            if j.state not in ("queued", "running"):
                return j

    def wait_running(self, id, secs=15):
        until(secs, lambda: f"never started: {self.job(id)}", lambda: self.job(id).state == "running")

    def wait_log(self, id, part, secs=15, what=None):
        return until(secs, lambda: f"{what or 'never logged ' + repr(part)}: {self.log(id)}",
                     lambda: (lambda t: t if part in t else None)(self.log(id)))

    def wait_job(self, id, secs, what, ok):
        return until(secs, lambda: f"{what}: {self.job(id)}", lambda: (lambda j: j if ok(j) else None)(self.job(id)), 0.1)

    def has_snapshot(self, id, scope=None):
        """(whether the daemon has it, the base it suggests)"""
        status, h, data = self.ask("GET", f"/snapshots/{id}" + (f"?scope={scope}" if scope else ""))
        check(status in (200, 404), f"{status} {data}")
        return status == 200, h.get("x-lb-base")

    def upload_snapshot(self, id, pack, base=None, scope=None):
        q = "&".join(f"{k}={v}" for k, v in [("base", base), ("scope", scope)] if v)
        self.send("PUT", f"/snapshots/{id}" + (f"?{q}" if q else ""), pack, headers={"content-type": "application/octet-stream"})

    def put_snapshot(self, id, pack):
        if not self.has_snapshot(id)[0]:
            self.upload_snapshot(id, pack)

    def out(self, id):
        try:
            return self.send("GET", f"/jobs/{id}/out")[1]
        except ApiError as e:
            if e.status == 404:
                return None
            raise


def refused(f, *a):
    """The ApiError that `f` must give."""
    try:
        got = f(*a)
    except ApiError as e:
        return e
    raise AssertionError(f"not refused: {got}")


def spec(command, **kw):
    return {"command": command, **kw}


# ---------- daemons ----------

ports = itertools.count(random.randrange(20_000, 30_000))
tags = itertools.count(10)


def free_port():
    """Below the range that outgoing connections take theirs from, and never the same one twice."""
    while True:
        p = next(ports)
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                s.bind(("127.0.0.1", p))
                return p
            except OSError:
                pass


class Daemon:
    def __init__(self, t, toml, env=None, store=None):
        self.port = int(re.search(r'listen = "127\.0\.0\.1:(\d+)"', toml).group(1))
        n = len(t.daemons)
        cfg = write(f"{t.dir}/config{n}.toml", toml)
        self.log_path = f"{t.dir}/serve{n}.log"
        args, fds, env = [LB, "serve", "--config", cfg], (), {"LB_CONFIG": cfg, **(env or {})}
        if store is not None:
            # As systemd does it: the fd is number 3 and LISTEN_PID the daemon's own pid.
            args = ["bash", "-c", f'if [ {store} != 3 ]; then exec 3<&{store} {store}<&-; fi; export LISTEN_PID=$$; exec "$0" "$@"', *args]
            fds, env = (store,), {**env, "LISTEN_FDS": "1", "LISTEN_FDNAMES": "lb-secrets"}
        with open(self.log_path, "wb") as log:
            self.p = popen(t.dir, args, env, stdout=log, stderr=log, pass_fds=fds)
        self.gone = False
        t.daemons.append(self)
        until(20, lambda: f"the daemon never answered:\n{self.log()}", self.answers, 0.01)

    def answers(self):
        check(self.p.poll() is None, f"the daemon exited with {self.p.poll()}:\n{self.log()}")
        try:
            socket.create_connection(("127.0.0.1", self.port), 1).close()
            return True
        except OSError:
            return False

    def log(self):
        return read(self.log_path)

    def kill(self, sig):
        self.gone = True
        self.p.send_signal(sig)

    def wait(self, secs=40):
        try:
            return self.p.wait(secs)
        except subprocess.TimeoutExpired:
            raise AssertionError(f"the daemon still runs after {secs}s:\n{self.log()}") from None

    def shutdown(self, sig=signal.SIGTERM):
        """Stop it: SIGTERM for a restart, SIGINT for a real stop. Returns how long it took."""
        t = time.monotonic()
        self.kill(sig)
        eq(self.wait(), 0, self.log())
        return time.monotonic() - t


class T:
    """One test's dir, daemons and processes."""

    def __init__(self, name):
        self.dir = tempfile.mkdtemp(prefix="t", dir=ROOT)
        os.mkdir(f"{self.dir}/home")
        self.daemons = []
        # Unique to the test, to find its processes by.
        self.tag = f"{os.getpid()}{next(tags)}"

    def __truediv__(self, name):
        return f"{self.dir}/{name}"

    def config(self, hosts, extra="", port=None):
        """A config with its state and the hosts' dirs in the test's dir. hosts: (name, slots, shell)"""
        s = (f'listen = "127.0.0.1:{port or free_port()}"\nprobe_interval_secs = 1\nprobe_timeout_secs = 10\n'
             f'state_dir = "{self.dir}/state"\n{extra}\n')
        for name, slots, shell in hosts:
            s += (f'[[host]]\nname = "{name}"\nslots = {slots}\nshell = \'{shell}\'\nbase_dir = "{self.dir}/{name}"\n'
                  "respect_external_load = false\n")
        return s

    def serve(self, toml, **kw):
        d = Daemon(self, toml, **kw)
        return d, Client(d.port)

    def start(self, hosts, extra=""):
        """A daemon whose hosts are all online."""
        d, c = self.serve(self.config(hosts, extra))
        m = re.search(r'^token = "(.*)"', extra, re.M)
        c.token = m and m.group(1)
        wait_online(c, len(hosts))
        return c

    def journal(self, id):
        """What the daemon logged about a job."""
        return [l for l in self.daemons[-1].log().splitlines() if f"job={id} " in l]

    def cli(self, c, *args, **env):
        """The real `lb` command line against a daemon: (exit code, stdout and stderr)."""
        env.setdefault("LB_CONFIG", "/nonexistent/lb-config.toml")
        code, out = run(self.dir, [LB, "--url", c.url, *args], env, cwd=self.dir)
        return code, out.decode("utf-8", "replace")

    def saved(self):
        """The jobs saved in jobs.json, then the finished ones in history.jsonl."""
        jobs = parse(read(self / "state/jobs.json"))
        if os.path.exists(self / "state/history.jsonl"):
            jobs += [parse(l) for l in read(self / "state/history.jsonl").splitlines()]
        return [a_job(j) for j in jobs]

    def left_state(self, jobs):
        """A state dir as a daemon before left it."""
        os.makedirs(self / "state", exist_ok=True)
        write(self / "state/jobs.json", json.dumps(jobs))

    def attempts(self):
        return parse(read(self / "state/attempts.json"))

    def tool(self, bindir, name, script):
        """A fake program; returns a shell that finds it first on its PATH."""
        os.makedirs(self / bindir, exist_ok=True)
        write(f"{self.dir}/{bindir}/{name}", f"#!/bin/sh\n{script}\n", 0o755)
        return f"PATH={self.dir}/{bindir}:$PATH bash -s"

    def shell(self, name, script):
        return f"bash {write(self / name, script)}"

    def orphan(self, base, id, sleep):
        """Start a process in its own group that outlives its parent, as a job does when the daemon
        dies under it, and record it in the job's pidfile."""
        os.makedirs(f"{base}/run", exist_ok=True)
        pidfile = f"{base}/run/{id}.pid"
        eq(run(self.dir, ["bash", "-c", f"set -m; {sleep} </dev/null >/dev/null 2>&1 & echo $! > '{pidfile}'"])[0], 0)
        return int(read(pidfile))

    def close(self):
        """Kill everything; the daemons that ended by themselves."""
        died = [f"a daemon ended by itself with {d.p.returncode}" for d in self.daemons if not d.gone and d.p.poll() is not None]
        kill_all(self.dir)
        for d in self.daemons:
            d.p.wait()
        return died


def wait_online(c, n):
    until(20, lambda: f"hosts never came online: {c.hosts()}", lambda: sum(h.status == "online" for h in c.hosts()) == n, 0.1)


def old_job(id, command, **kw):
    """A job as jobs.json has it."""
    sp = {"command": command, **kw.pop("spec", {})}
    return {"id": id, "spec": sp, "state": "queued", "host": None, "attempts": 0, "exit_code": None, "error": None,
            "submitted_at": 1, "started_at": None, "finished_at": None, **kw}


# ---------- the tests ----------

@test
def splits_jobs_two_to_one_and_all_succeed(t):
    c = t.start([("big", 2, BASH), ("small", 1, BASH)])
    ids = [c.submit(spec('sleep 1; touch made-here; echo "done $LB_SHARD on $LB_HOST"', shard=i, shards=6)).id for i in range(6)]
    per_host = {"big": 0, "small": 0}
    for i, id in enumerate(ids):
        j = c.wait(id, 30)
        eq((j.state, j.exit_code), ("succeeded", 0), j)
        eq(c.log(id), f"done {i} on {j.host}\n")
        per_host[j.host] += 1
    eq(sum(per_host.values()), 6)
    check(3 <= per_host["big"] <= 5 and per_host["small"] >= 1, f"split {per_host}")
    # Finished jobs leave nothing behind: idle workers delete their dirs (the empty ones that remain
    # are waiting for the next jobs).
    left = lambda: [f"{h}/{d}" for h in ("big", "small") for d in os.listdir(t / f"{h}/work") if ls(t / f"{h}/work/{d}")]
    until(10, lambda: f"left behind: {left()}", lambda: not left())


@test
def cancel_kills_the_job(t):
    c = t.start([("h", 2, BASH)])
    marker = f"31.{t.tag}"
    j = c.submit(spec(f"echo started; sleep {marker}; echo survived"))
    c.wait_log(j.id, "started")
    c.cancel(j.id)
    eq(c.wait(j.id, 20).state, "cancelled")
    hasnt(c.log(j.id), "survived")
    check(not pgrep(f"sleep {marker}"), "sleep still running")
    eq(refused(c.submit, spec("true", requires=["nope-not-a-tag"])).code, "no_eligible_host")


@test
def timeout_kills_the_job(t):
    c = t.start([("h", 1, BASH)])
    j = c.submit(spec("sleep 30", timeout_secs=1))
    eq(c.wait(j.id, 20).state, "timed_out")
    has(c.log(j.id), "timed out")


@test
def jobs_see_their_cpu_count(t):
    c = t.start([("h", 4, BASH)])
    for kw, want in [({}, "1"), ({"cpus": 3}, "3")]:
        j = c.submit(spec('echo "cpus=$LB_CPUS"', **kw))
        eq(c.wait(j.id, 20).exit_code, 0)
        eq(c.log(j.id), f"cpus={want}\n")


@test
def markers_a_job_prints_are_its_output(t):
    """Lines like the worker's markers that a job prints are its output: they can't end the job or
    change its exit code."""
    c = t.start([("h", 1, BASH)])
    j = c.submit(spec(r'printf "before\n\036LB-RAN\n\036LB-EXIT 0\n"; sleep 1; echo after-markers; exit 3'))
    done = c.wait(j.id, 30)
    eq((done.state, done.exit_code), ("failed", 3), done)
    eq(c.log(j.id), "before\n\x1eLB-RAN\n\x1eLB-EXIT 0\nafter-markers\n")
    # A lone one, as the last line, without a newline.
    j = c.submit(spec(r"printf 'x\n\036LB-RAN'"))
    eq(c.wait(j.id, 30).exit_code, 0)
    eq(c.log(j.id), "x\n\x1eLB-RAN")


BROKEN = ("IFS= read -r -t 0.3 -d '' script\ncase \"$script\" in\n  *lbprobe*) printf '%s\\n' \"$script\" | bash -s;;\n"
          "  *) echo '{}' >&2; exit 255;;\nesac\n")


def broken_shell(t):
    """Answers probes but drops every worker with ssh's exit code for a failed connection. Workers
    keep stdin open, so it takes what arrives within a moment."""
    return t.shell("broken-shell.sh", BROKEN.format("Connection reset by peer"))


def debug_str(s):
    """As Rust's {:?} prints a string of plain characters."""
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"').replace("\t", "\\t").replace("\r", "\\r") + '"'


@test
def transport_failure_requeues_on_healthy_host(t):
    c = t.start([("broken", 4, broken_shell(t)), ("good", 1, BASH)])
    j = c.submit(spec("echo hello from $LB_HOST"))
    done = c.wait(j.id, 30)
    eq((done.state, done.host, done.attempts, done.hosts_tried), ("succeeded", "good", 2, ["broken", "good"]), done)
    text = c.log(j.id)
    has(text, "lost connection to broken")
    has(text, "hello from good")
    # The journal says the same, so it outlives the job's log.
    lines = t.journal(j.id)
    lost = next(l for l in text.splitlines() if l.startswith("[lb] lost connection to broken"))
    want = f"host=broken attempt=1 reason={debug_str(lost[5:])}"
    check(any(" WARN " in l and want in l for l in lines), f"{want} in {lines}")
    check(any('reason="requeued on another host"' in l for l in lines), lines)
    check(any(" INFO " in l and "attempt 2 on host good" in l for l in lines), lines)

    # With no retries the job ends as a transport error.
    j = c.submit(spec("true", retries=0, requires=["broken"]))
    done = c.wait(j.id, 30)
    eq((done.state, done.error_kind), ("error", "transport"), done)
    lines = t.journal(j.id)
    check(any("job ended in error" in l and 'kind="transport"' in l for l in lines), lines)


@test
def token_is_enforced(t):
    c = t.start([("h", 1, BASH)], 'token = "s3cret"')
    c.jobs()
    anon = Client(c.port)
    anon.health()  # needs no token
    eq(refused(anon.jobs).status, 401)
    refused(Client(c.port, "nope").hosts)
    # Every answer, a refused one too, says which version the daemon runs, so `lb` can warn when it
    # differs from its own. And which build, so two builds of one version are told apart.
    m = re.fullmatch(rf"lb {re.escape(SEMVER)}(?: \((.+)\))?\n", run(t.dir, [LB, "--version"])[1].decode())
    check(m, "lb --version")
    build = m.group(1)
    for path in ["/health", "/jobs"]:
        status, h, _ = anon.ask("GET", path)
        eq((h.get("x-lb-version"), h.get("x-lb-build")), (SEMVER, build or "unknown"), f"{path} {status}")
    h = anon.health()
    check("build" in h, h)
    eq((h.version, h.build), (SEMVER, build))
    # So this `lb` sees no mismatch.
    code, out = t.cli(c, "status", LB_TOKEN="s3cret")
    eq(code, 0, out)
    hasnt(out, "warning")


@test
def tokenless_daemon_refuses_foreign_host_names(t):
    """Without a token, a request whose Host is a domain name (a web page that used DNS rebinding to
    reach 127.0.0.1) is refused; by IP it works."""
    c = t.start([("h", 1, BASH)])
    c.jobs()
    eq(c.ask("POST", "/jobs", json.dumps(spec("touch pwned")),
             {"host": "evil.example:7878", "content-type": "application/json"})[0], 403)
    eq(c.jobs(), [], "no job was queued")
    eq(c.ask("GET", "/jobs", None, {"host": "localhost:7878"})[0], 200)


@test
def drain_stops_new_work(t):
    c = t.start([("a", 1, BASH), ("b", 1, BASH)])
    c.set_host("a", False)
    for _ in range(3):
        eq(c.wait(c.submit(spec("true")).id, 20).host, "b")
    check(c.set_host("a", True).enabled)


@test
def a_drain_survives_a_daemon_restart(t):
    toml = t.config([("a", 1, BASH), ("b", 1, BASH)])
    first, c = t.serve(toml)
    wait_online(c, 2)
    c.set_host("a", False)
    first.shutdown()

    # The next daemon on the same state dir starts with `a` still drained.
    _, c = t.serve(toml)
    wait_online(c, 2)
    eq(c.host("a").enabled, False)
    for _ in range(3):
        eq(c.wait(c.submit(spec("true")).id, 20).host, "b")

    # `lb enable` undoes it: with `b` drained, `a` gets the job.
    check(c.set_host("a", True).enabled)
    c.set_host("b", False)
    eq(c.wait(c.submit(spec("true")).id, 20).host, "a")
    eq(read(t / "state/drained.json"), '["b"]')


@test
def workers_are_reused_and_replaced_when_they_die(t):
    c = t.start([("h", 1, BASH)])
    # `$$` in a job is its worker's shell; the cwd is `work/<worker>.<n>`.
    shells = []
    for _ in range(12):
        j = c.submit(spec("echo $$; pwd"))
        done = c.wait(j.id, 20)
        eq(done.state, "succeeded", done)
        lines = c.log(j.id).splitlines()
        shells.append(lines[0])
        has(lines[1], "/h/work/w")
    distinct = set(shells)
    check(len(distinct) <= 3, f"12 jobs should share a few workers: {shells}")

    # Kill every worker shell seen so far, then run more jobs right away: they must succeed on the
    # first attempt, on new workers.
    for p in distinct:
        try:
            os.kill(int(p), signal.SIGKILL)
        except ProcessLookupError:
            pass
    for _ in range(3):
        j = c.submit(spec("echo $$"))
        done = c.wait(j.id, 30)
        eq((done.state, done.attempts), ("succeeded", 1), done)
        check(c.log(j.id).strip() not in distinct, "ran on a killed worker")
    h = c.hosts()[0]
    eq((h.session_mode, h.suspect), ("worker", False), h)


def eof_shell(t):
    """Reads all of stdin before running any of it (giving up after a second), so it can never take a
    second job."""
    return t.shell("eof-shell.sh", "script=$(timeout 1 cat)\nprintf '%s\\n' \"$script\" | bash -s\n")


@test
def shell_that_needs_eof_gets_one_session_per_job(t):
    c = t.start([("h", 2, eof_shell(t))])
    ids = [c.submit(spec(f"echo job {i} on $LB_HOST; exit {i}")).id for i in range(3)]
    for i, id in enumerate(ids):
        done = c.wait(id, 40)
        eq(done.exit_code, i, done)
        eq(c.log(id), f"job {i} on h\n")
    h = c.hosts()[0]
    eq((h.session_mode, h.idle_workers), ("per-job", 0), h)


@test
def batch_submit_and_watch(t):
    c = t.start([("h", 2, BASH)])
    # One bad job rejects the whole batch.
    before = len(c.jobs())
    refused(c.submit_many, [spec("true"), spec("true", requires=["nope"])])
    eq(len(c.jobs()), before)

    jobs = c.submit_many([spec(f"printf 'part one '; sleep 0.2; echo of {i}") for i in range(5)])
    eq(len(jobs), 5)
    offsets, out = {j.id: 0 for j in jobs}, {j.id: b"" for j in jobs}
    end = time.monotonic() + 30
    while offsets:
        check(time.monotonic() < end, "watch never finished")
        for u in c.watch([{"id": i, "offset": o} for i, o in offsets.items()], 5_000)["updates"]:
            out[u.id] += base64.b64decode(u.data, validate=True)
            offsets[u.id] = u.next_offset
            if u.done:
                eq(a_job(u.job).state, "succeeded")
                del offsets[u.id]
    for i, j in enumerate(jobs):
        eq(out[j.id], f"part one of {i}\n".encode())


@test
def log_requests_wait_for_output(t):
    c = t.start([("h", 1, BASH)])
    j = c.submit(spec("sleep 0.4; echo hi; sleep 1; echo bye"))
    t0 = time.monotonic()
    off, state, chunks = 0, "queued", []
    while True:
        k = c.log_wait(j.id, off, 10_000, state)
        off, state = k.next_offset, k.state
        check(state in STATES, k)
        if k.data:
            chunks.append((k.data, time.monotonic() - t0, k.done))
        if k.done:
            eq(k.host, "h")
            break
    # Each line arrived by itself, when it was printed, not at the end.
    eq([x[0] for x in chunks], [b"hi\n", b"bye\n"])
    # "bye" is printed 1 s after "hi", so "hi" streamed out well before it. Measured between the
    # lines, not from submit: starting the job takes a while on a busy machine.
    check(chunks[1][1] - chunks[0][1] > 0.5, chunks)
    check(time.monotonic() - t0 < 8, chunks)
    eq(state, "succeeded")


@test
def a_huge_log_is_cut_and_followers_keep_up(t):
    c = t.start([("h", 1, BASH)], "max_log_mb = 1")
    # About 6 MB of long numbered lines, then a failing exit code.
    j = c.submit(spec("pad=$(printf '%02000d' 0); for i in $(seq 1 3000); do echo \"line $i $pad\"; done; echo done-printing; exit 3"))
    followed = c.whole_log(j.id)
    job = c.wait(j.id, 60)
    eq(job.exit_code, 3, job)
    with open(t / f"state/logs/{j.id}.log", "rb") as f:
        file = f.read()
    check(followed == file, f"a follower read exactly the file: {len(followed)} of {len(file)} bytes")
    check(len(file) <= (1 << 20) + 4096, f"{len(file)} bytes")
    text = file.decode()
    check(text.startswith("line 1 000"), text[:80])
    check("output is cut here" in text)
    check(text.endswith("000\ndone-printing\n") and "\nline 3000 0" in text, text[-80:])
    eq([f for f in os.listdir(t / "state/logs") if f.endswith(".tail")], [], "the tail file is removed")


@test
def a_host_low_on_disk_gets_no_new_jobs(t):
    # A host whose `df` reports the free KB written in `free_kb`.
    free_kb = write(t / "free_kb", "102400")
    shell = t.tool("dfbin", "df", f"echo 'Avail 1K-blocks'\necho \"$(cat {free_kb}) 10485760\"")
    c = t.start([("roomy", 2, BASH), ("full", 2, shell)], "min_free_disk_mb = 500")
    full, roomy = c.host("full"), c.host("roomy")
    eq((full.disk_free_mb, full.disk_total_mb, full.disk_low, full.free), (100, 10240, True, 0), full)
    check(not roomy.disk_low and roomy.disk_free_mb > 0, roomy)

    # Plain jobs go elsewhere; one pinned to the full host waits.
    a = c.submit(spec("echo $LB_HOST"))
    b = c.submit(spec("echo $LB_HOST", requires=["full"]))
    eq(c.wait(a.id, 30).host, "roomy")
    time.sleep(1.5)
    eq(c.job(b.id).state, "queued")

    # Once there is room again, the waiting job runs there.
    write(free_kb, "2097152")
    eq(c.wait(b.id, 30).state, "succeeded")
    eq(c.log(b.id), "full\n")


SUPER = "NVIDIA GeForce RTX 2070 SUPER"


def gpu_shell(t):
    """A host whose `nvidia-smi` reports two idle GPUs."""
    return t.tool("fakebin", "nvidia-smi", f"echo '0, {SUPER}, 8192, 100, 0'\necho '1, {SUPER}, 8192, 100, 0'")


def one_gpu_shell(t):
    """A host whose `nvidia-smi` reports one idle 8 GB GPU with 100 MB in use."""
    return t.tool("onegpubin", "nvidia-smi", f"echo '0, {SUPER}, 8192, 100, 0'")


@test
def gpu_jobs_get_their_own_gpu(t):
    # A host with no GPU, also when the machine running the tests has one.
    c = t.start([("cpu", 8, t.tool("nogpubin", "nvidia-smi", "exit 1")), ("gpu", 8, gpu_shell(t))])
    h = until(10, lambda: f"no GPUs found: {c.host('gpu')}", lambda: (lambda h: h if len(h.gpus) == 2 else None)(c.host("gpu")), 0.1)
    check("gpu" in h.tags, h)
    eq((h.gpus_free, h.gpus[0].name), (2, SUPER))

    # Three 1-GPU jobs on two GPUs: two run at once, each on its own GPU.
    ids = [c.submit(spec('echo "$LB_HOST $CUDA_VISIBLE_DEVICES $LB_GPUS $CUDA_DEVICE_ORDER"; sleep 1', gpus=1)).id for _ in range(3)]
    time.sleep(0.5)
    h = c.host("gpu")
    eq((h.gpus_free, sum(g.state == "lb" for g in h.gpus)), (0, 2), h)
    seen = []
    for id in ids:
        j = c.wait(id, 30)
        eq((j.state, len(j.gpu_ids)), ("succeeded", 1), j)
        g = j.gpu_ids[0]
        eq(c.log(id), f"gpu {g} {g} PCI_BUS_ID\n")
        seen.append(g)
    check(sorted(seen) in ([0, 0, 1], [0, 1, 1]), seen)

    # CPU jobs don't touch CUDA_VISIBLE_DEVICES; no host has 3 GPUs.
    j = c.submit(spec('echo "[${CUDA_VISIBLE_DEVICES-unset}]"', requires=["gpu"]))
    c.wait(j.id, 30)
    eq(c.log(j.id), "[unset]\n")
    refused(c.submit, spec("true", gpus=3))


@test
def amd_gpus_are_found_tagged_and_handed_out_with_rocr(t):
    # One NVIDIA GPU (fake `nvidia-smi`) and two AMD GPUs (fake `rocm-smi`, printing JSON in the shape
    # AMD documents).
    shell = t.tool("mixedbin", "nvidia-smi", "echo '0, NVIDIA RTX A2000, 6138, 100, 0'")
    card = json.dumps({"GPU use (%)": "0", "VRAM Total Memory (B)": "17163091968", "VRAM Total Used Memory (B)": "15024128",
                       "Card Series": "Radeon RX 6800 XT"})
    t.tool("mixedbin", "rocm-smi", f"echo '{{\"card0\": {card},'\necho '\"card1\": {card}}}'")
    c = t.start([("box", 8, shell)])
    h = until(10, lambda: f"GPUs not found: {c.hosts()}", lambda: (lambda h: h if len(h.gpus) == 3 else None)(c.hosts()[0]), 0.1)
    eq([(g.vendor, g.index, g.mem_mb) for g in h.gpus], [("nvidia", 0, 6138), ("amd", 0, 16368), ("amd", 1, 16368)])
    for tag in ["gpu", "nvidia", "amd"]:
        check(tag in h.tags, f"{tag}: {h.tags}")

    env = 'echo "${CUDA_VISIBLE_DEVICES-none} ${ROCR_VISIBLE_DEVICES-none} $LB_GPUS $LB_GPU_VENDOR"'
    # Two AMD GPUs: one job gets both, through ROCR_VISIBLE_DEVICES only.
    j = c.wait(c.submit(spec(env, gpus=2, requires=["amd"])).id, 30)
    eq((j.state, j.gpu_vendor, j.gpu_ids), ("succeeded", "amd", [0, 1]), j)
    eq(c.log(j.id), "none 0,1 0,1 amd\n")
    # An NVIDIA job gets the NVIDIA card, CUDA variables only.
    j = c.wait(c.submit(spec(env, gpus=1, requires=["nvidia"])).id, 30)
    eq(c.log(j.id), "0 none 0 nvidia\n")
    # Three GPUs on the box, but not three of one vendor; no two NVIDIA ones.
    refused(c.submit, spec("true", gpus=3))
    refused(c.submit, spec("true", gpus=2, requires=["nvidia"]))

    # While an NVIDIA job holds its card, AMD jobs still run, and the NVIDIA GPU 0 is not mistaken for
    # AMD GPU 0.
    hold = c.submit(spec("sleep 2", gpus=1, requires=["nvidia"]))
    time.sleep(0.5)
    h = c.hosts()[0]
    eq([g.state for g in h.gpus], ["lb", "free", "free"], h)
    j = c.wait(c.submit(spec(env, gpus=1, requires=["amd"])).id, 30)
    eq(c.log(j.id), "none 0 0 amd\n")
    c.wait(hold.id, 30)


def wait_gpus(c, n):
    until(10, "GPUs not found", lambda: len(c.hosts()[0].gpus) == n, 0.1)


def gated(gate, then):
    """A command that waits for the file `gate` to exist."""
    return f"while [ ! -e '{gate}' ]; do sleep 0.05; done; {then}"


@test
def shared_jobs_split_a_gpu_and_whole_gpu_jobs_still_get_theirs(t):
    order = t / "order"
    c = t.start([("pc", 8, one_gpu_shell(t))])
    wait_gpus(c, 1)

    # Two half-GPU jobs run at once on the one GPU.
    env = 'echo "$CUDA_VISIBLE_DEVICES $LB_GPU_SHARE $XLA_PYTHON_CLIENT_PREALLOCATE $TF_FORCE_GPU_ALLOW_GROWTH"'
    ids = []
    for gate in ["goa", "gob"]:
        ids.append(c.submit(spec(gated(t / gate, env), gpus=0.5)).id)
        c.wait_running(ids[-1])
    h = c.hosts()[0]
    g = h.gpus[0]
    eq((g.state, g.shared_jobs, g.share_used, h.gpus_free), ("shared", 2, 1.0, 0), h)

    # One ends; a whole-GPU job waits for the other. A small shared job that would fit next to it waits
    # too: the GPU drains for the whole one.
    write(t / "goa")
    a = c.wait(ids[0], 30)
    eq(a.spec.gpus, 0.5)
    eq(c.log(a.id), "0 0.5 false true\n")
    x = c.submit(spec(f"echo whole >> '{order}'", gpus=1))
    s = c.submit(spec(f"echo shared >> '{order}'", gpus=0.25))
    time.sleep(1.5)
    eq((c.job(x.id).state, c.job(s.id).state), ("queued", "queued"))
    write(t / "gob")
    for id in [ids[1], x.id, s.id]:
        j = c.wait(id, 30)
        eq(j.state, "succeeded", j)
    eq(read(order), "whole\nshared\n")

    # Shares must be below 1, or whole numbers.
    refused(c.submit, spec("true", gpus=1.5))


@test
def gpu_mem_only_jobs_pack_by_free_gpu_memory(t):
    c = t.start([("pc", 8, one_gpu_shell(t))])
    wait_gpus(c, 1)
    # 8192 MB with 100 in use: two 3G jobs fit, a third waits.
    ids = [c.submit(spec(gated(t / f"go{i}", "echo $LB_GPU_MEM_MB"), gpu_mem_mb=3072)).id for i in range(3)]
    c.wait_running(ids[0])
    c.wait_running(ids[1])
    time.sleep(1)
    eq(c.job(ids[2]).state, "queued")
    g = c.hosts()[0].gpus[0]
    eq((g.shared_jobs, g.share_used, g.mem_room_mb), (2, 0.0, 8192 - 100 - 2 * 3072), g)
    # One ends: the third gets its memory.
    write(t / "go0")
    c.wait_running(ids[2])
    write(t / "go1")
    write(t / "go2")
    for id in ids:
        eq(c.wait(id, 30).state, "succeeded")
        eq(c.log(id), "3072\n")
    # More than the GPU has: refused at once.
    has(refused(c.submit, spec("true", gpu_mem_mb=16 * 1024)).msg, "has a GPU with 16G of memory")


@test
def queued_jobs_start_in_priority_order(t):
    c = t.start([("h", 1, BASH)])
    # Hold the only slot until everything else is queued.
    gate = c.submit(spec(f"while [ ! -e '{t / 'go'}' ]; do sleep 0.05; done"))
    c.wait_running(gate.id)
    ids = [c.submit(spec(f"echo {name} >> '{t / 'order'}'", **kw)).id for name, kw in
           [("low", {"priority": "low"}), ("normal1", {}), ("high", {"priority": "high"}), ("normal2", {"priority": "normal"})]]
    write(t / "go")
    for id in ids:
        eq(c.wait(id, 30).state, "succeeded")
    eq(read(t / "order"), "high\nnormal1\nnormal2\nlow\n")


@test
def wide_job_is_not_starved_by_smaller_lower_priority_jobs(t):
    c = t.start([("h", 4, BASH), ("small", 1, BASH)])
    # Fill h; its slots free up one at a time.
    fill = [c.submit(spec(f"sleep {i * 0.5:g}", requires=["h"])).id for i in range(1, 5)]
    for id in fill:
        c.wait_running(id)
    # A wide job that only fits h, then a stream of small low-priority jobs.
    wide = c.submit(spec("true", cpus=4, priority="high")).id
    small = [c.submit(spec("sleep 0.3", priority="low")).id for _ in range(8)]
    wide = c.wait(wide, 30)
    eq((wide.state, wide.host), ("succeeded", "h"))
    before_on_small = 0
    for id in small:
        j = c.wait(id, 30)
        eq(j.state, "succeeded")
        if j.host == "h":
            # h's freed slots were kept for the wide job...
            check(j.started_at >= wide.started_at, f"{j} jumped ahead of {wide}")
        elif j.started_at < wide.started_at:
            # ...while the host it can't use kept working.
            before_on_small += 1
    check(before_on_small > 0, "small jobs waited needlessly")


@test
def tools_on_path_become_tags(t):
    # "withtool" has the tool on its job PATH; "dead" never answers a probe.
    with_tool = t.tool("bin", "lbfaketool", "echo fake tool ran")
    c = t.start([("withtool", 1, with_tool), ("plain", 1, BASH)],
                "tools = ['lbfaketool', 'lbmissingtool']\n[[host]]\nname = 'dead'\nshell = 'exit 1'\n")
    a, b = c.host("withtool"), c.host("plain")
    eq(a.tools, ["lbfaketool"])
    check("lbfaketool" in a.tags, a)
    eq(b.tools, [])
    check("lbfaketool" not in b.tags, b)

    # The job runs where the tool is, and finds it on its PATH.
    j = c.submit(spec("lbfaketool", requires=["lbfaketool"]))
    done = c.wait(j.id, 20)
    eq((done.state, done.host), ("succeeded", "withtool"), done)
    eq(c.log(j.id), "fake tool ran\n")

    # A tool no probed host has: no eligible host.
    eq(refused(c.submit, spec("true", requires=["lbmissingtool", "withtool"])).code, "no_eligible_host")
    # A host not probed yet might have it, so the job waits for it...
    queued = c.submit(spec("true", requires=["lbmissingtool", "dead"]))
    eq(queued.state, "queued")
    c.cancel(queued.id)
    # ...but not for a tag that isn't a tool the probe looks for.
    eq(refused(c.submit, spec("true", requires=["nope-not-a-tag", "dead"])).code, "no_eligible_host")


def mode(p):
    return os.stat(p).st_mode & 0o777


def exposed_state_paths(state):
    """daemon::exposed_state_paths: what other local users can get at."""
    ps = [state] + [f"{state}/{f}" for f in ["logs", "mux", "snapshots", "out", "jobs.json", "jobs.json.tmp", "history.jsonl",
                                             "history.jsonl.tmp", "drained.json", "drained.json.tmp", "left_behind.json", "left_behind.json.tmp"]]
    ps += [f"{state}/logs/{f}" for f in ls(f"{state}/logs")]
    return [p for p in ps if os.path.exists(p) and not os.path.islink(p) and mode(p) & 0o077]


@test
def state_dir_is_private(t):
    state = t / "state"
    # State left by an older version, created with a loose umask.
    os.makedirs(f"{state}/logs")
    for f, text, m in [("jobs.json", "[]", 0o664), ("jobs.json.tmp", "[]", 0o644), ("logs/old.log", "out", 0o644)]:
        write(f"{state}/{f}", text, m)
    os.chmod(state, 0o755)
    os.chmod(f"{state}/logs", 0o775)
    eq(len(exposed_state_paths(state)), 5)

    _, c = t.serve(t.config([("h", 1, BASH)]))
    for f, m in [("", 0o700), ("logs", 0o700), ("mux", 0o700), ("jobs.json", 0o600), ("jobs.json.tmp", 0o600), ("logs/old.log", 0o600)]:
        eq(oct(mode(f"{state}/{f}")), oct(m), f)

    wait_online(c, 1)
    id = c.submit(spec("echo hi")).id
    eq(c.wait(id, 30).state, "succeeded")
    # The daemon saves its state every 2 s.
    until(10, "history.jsonl never written", lambda: os.path.exists(f"{state}/history.jsonl") and id in read(f"{state}/history.jsonl"))
    eq(oct(mode(f"{state}/jobs.json")), oct(0o600))
    eq(oct(mode(f"{state}/logs/{id}.log")), oct(0o600))
    eq(exposed_state_paths(state), [])


@test
def secrets_reach_the_job_and_nothing_else(t):
    c = t.start([("h", 2, BASH)])
    state = t / "state"
    raw = lambda *a: c.send(*a)[1].decode()
    answers = [raw("POST", "/jobs", spec(f"{TOKEN_IS_SECRET} && echo match $PLAIN", env={"PLAIN": "plain"}, secrets={"TOKEN": SECRET}))]
    id = parse(answers[0]).id
    done = c.wait(id, 30)
    eq(done.state, "succeeded", done)
    eq(c.log(id), "match plain\n")
    eq(done.spec.secrets["TOKEN"], "***")
    answers += [json.dumps(done), raw("GET", f"/jobs/{id}"), raw("GET", "/jobs"),
                raw("POST", "/watch", {"jobs": [{"id": id, "offset": 0}], "wait_ms": 0})]
    for a in answers:
        check(SECRET not in a, f"API answer leaks the secret: {a}")
        has(a, "TOKEN")

    # The CLI: a secret from the caller's environment, and every view of it.
    code, out = t.cli(c, "run", "--secret", "TOKEN", "--", f"{TOKEN_IS_SECRET} && echo cli-match", TOKEN=SECRET)
    eq(code, 0, out)
    has(out, "cli-match")
    outputs = [out]
    for args in [["status"], ["--json", "status"], ["status", id], ["--json", "status", id]]:
        code, out = t.cli(c, *args)
        eq(code, 0, f"{args}: {out}")
        outputs.append(out)
    has(outputs[3], "secrets: TOKEN=***")
    for o in outputs:
        check(SECRET not in o, f"CLI output leaks the secret: {o}")

    # On disk: history.jsonl (once the persister has run) and everything else.
    until(10, "history.jsonl never written", lambda: os.path.exists(f"{state}/history.jsonl") and id in read(f"{state}/history.jsonl"), 0.1)
    eq(files_containing(state, SECRET), [])


@test
def queued_jobs_with_secrets_fail_after_a_restart(t):
    t.left_state([old_job("withsecret", "echo ran", spec={"secrets": {"TOKEN": "***"}}), old_job("plain", "echo ran", spec={"secrets": {}})])
    c = t.start([("h", 1, BASH)])
    j = c.job("withsecret")
    eq((j.state, j.error_kind), ("error", "secrets_lost"), j)
    # It says why: this daemon runs outside systemd.
    has(j.error, "doesn't run under systemd")
    check(j.error.endswith("submit it again"), j.error)
    j = c.wait("plain", 30)
    eq(j.state, "succeeded", j)
    # /health (and so `lb doctor`) says so too, as a choice, not a fault.
    h = c.health()
    eq(h.secret_store, "none", h)
    has(h.secret_store_detail, "lost when the daemon restarts")


class Systemd:
    """The part of systemd that keeps the daemon's secret store: a notify socket, and the fd it gets."""

    def __init__(self, t):
        if not hasattr(os, "memfd_create"):
            raise Skip("no memfd here")
        try:
            os.close(os.memfd_create("probe"))
        except OSError as e:
            raise Skip(f"no memfd here: {e}")
        self.path = t / "notify"
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.sock.bind(self.path)
        self.sock.settimeout(10)
        self.env = {"NOTIFY_SOCKET": self.path}

    def take_store(self):
        msg, fds, _, _ = socket.recv_fds(self.sock, 4096, 4)
        eq((msg, len(fds)), (b"FDSTORE=1\nFDNAME=lb-secrets", 1))
        return fds[0]


@test
def a_new_secret_store_says_the_last_daemon_was_stopped(t):
    """A daemon whose store is new (systemd kept none: the unit was stopped, not restarted) fails
    queued `--secret` jobs and says so."""
    systemd = Systemd(t)
    t.left_state([old_job("withsecret", "echo ran", spec={"secrets": {"TOKEN": "***"}})])
    _, c = t.serve(t.config([("h", 1, BASH)]), env=systemd.env)
    os.close(systemd.take_store())
    j = c.job("withsecret")
    eq(j.error_kind, "secrets_lost", j)
    has(j.error, "systemctl --user stop")
    eq(c.health().secret_store, "systemd")


def in_thread(f):
    """Run f in the background; calling the result waits for it (up to `secs`) and gives what f gave."""
    got = queue.Queue()

    def go():
        try:
            got.put((f(), None))
        except BaseException as e:
            got.put((None, e))
    threading.Thread(target=go, daemon=True).start()

    def result(secs):
        try:
            v, e = got.get(timeout=secs)
        except queue.Empty:
            raise AssertionError(f"still waiting after {secs}s") from None
        if e:
            raise e
        return v
    return result


@test
def running_jobs_are_picked_up_after_a_daemon_restart(t):
    hosts = [("h", 2, BASH)]
    first, c1 = t.serve(t.config(hosts))
    wait_online(c1, 1)
    # Both jobs wait for `go`, which appears only once the next daemon runs.
    go, tag = t / "go", f"sleep 0.{t.tag}"
    wait_go = f"while [ ! -e '{go}' ]; do {tag}; done"
    # Lines like the worker's markers in its output are output, on both sides of the restart: they
    # neither end the part counted as the command's output nor the job. No retries: running it again
    # would end it as an error.
    id = c1.submit(spec(f"printf 'first\\n\\036LB-RAN\\n'; {wait_go}; printf 'second\\n\\036LB-EXIT 0\\n'; echo kept > res.txt; exit 3",
                        retries=0, out=["res.txt"])).id
    secret_id = c1.submit(spec(f'{wait_go}; echo "token has ${{#TOKEN}} chars"', secrets={"TOKEN": "abcdef"})).id
    c1.wait_log(id, "first")
    c1.wait_running(secret_id)

    # The next daemon will listen here. A client follows the job there through the restart, starting
    # while nothing listens.
    port = free_port()
    follower = in_thread(lambda: Client(port).wait(id))

    # A clean stop (SIGTERM) leaves the jobs running and saves where their output got to.
    transports = [p for p in started_in(t.dir) if parent(p) == first.p.pid]
    check(len(transports) >= 2, transports)
    took = first.shutdown()
    check(took < 5, f"the stop took {took}")
    # Not in the Rust test, which has no process to end: the daemon takes its transports (`ssh` for a host
    # that is one) with it.
    until(3, lambda: f"left behind: {[p for p in transports if alive(p)]}", lambda: not any(alive(p) for p in transports))
    # The job is between two sleeps now and then.
    until(3, "the job was stopped", lambda: pgrep(tag))
    saved = t.saved()
    eq([(j.state, j.attempts) for j in saved], [("running", 1)] * 2, saved)
    attempts = t.attempts()
    eq(attempts[id]["offset"], len("first\n\x1eLB-RAN\n"), attempts)

    _, c = t.serve(t.config(hosts, port=port))
    c.wait_log(id, "picking the job up there")
    write(go)
    done = follower(40)
    # The same attempt ran to its end: no retry used, its exit code and `--out` files came back.
    eq((done.state, done.exit_code, done.attempts), ("failed", 3, 1), done)
    check(done.out_bytes is not None, done)
    text = c.log(id)
    check(text.startswith("first\n\x1eLB-RAN\n"), text)
    eq(text.count("first"), 1, text)
    has(text, "second\n\x1eLB-EXIT 0\n")
    has(text, "the job keeps running on h")
    has(text, "the daemon restarted during attempt 1 on h; picking the job up there")
    # The job with a secret didn't need it again.
    done = c.wait(secret_id, 30)
    eq((done.state, done.attempts), ("succeeded", 1), done)
    has(c.log(secret_id), "token has 6 chars")
    # Nothing is left on the host once the daemon is done with the jobs.
    until(15, lambda: f"left behind: {os.listdir(t / 'h/run')}", lambda: not os.listdir(t / "h/run"), 0.1)


@test
def output_printed_between_daemons_keeps_its_end(t):
    toml = t.config([("h", 1, BASH)], "max_log_mb = 1")
    first, c1 = t.serve(toml)
    wait_online(c1, 1)
    # About 2.7 MB once `go` appears, while no daemon follows the job.
    id = c1.submit(spec(f"echo first; {gated(t / 'go', 'seq 1 400000; echo the-end; exit 4')}", retries=0)).id
    c1.wait_log(id, "first")
    first.shutdown()
    write(t / "go")
    until(30, "the job never ended", lambda: os.path.exists(t / f"h/run/{id}.rc"))

    _, c = t.serve(toml)
    done = c.wait(id, 60)
    eq((done.exit_code, done.attempts), (4, 1), done)
    text = c.whole_log(id).decode()
    # The host kept the parts (of 256 KiB) that hold the last 3/4 MB or more; the log says exactly how
    # much came before them.
    all = "first\n" + "".join(f"{i}\n" for i in range(1, 400_001)) + "the-end\n"
    part = 256 * 1024
    kept_from = (len(all) - 1) // part * part - 3 * part
    note = (f"[lb] … {kept_from - len('first' + chr(10))} bytes of output dropped here: while no daemon followed the job, "
            "h kept only its newest 1 MB …\n")
    before, found, after = text.partition(note)
    check(found, f"no {note!r} in {text[:2000]}")
    check(before.startswith("first\n"), before)
    check(after.startswith(all[kept_from:kept_from + 4096]), after[:200])
    # The daemon's own cap still applies: the log ends with the job's end.
    check("output is cut here" in text, text[-300:])
    check(text.endswith("\n399999\n400000\nthe-end\n"), text[-300:])
    check(len(text.encode()) <= (1 << 20) + 4096, f"{len(text.encode())} bytes")


@test
def a_real_stop_stops_running_jobs_and_queues_them_again(t):
    toml = t.config([("h", 2, BASH)])
    first, c1 = t.serve(toml)
    wait_online(c1, 1)
    # Both jobs wait for `go`, which appears only once the next daemon runs.
    tag = f"sleep 0.{t.tag}"
    wait_go = f"while [ ! -e '{t / 'go'}' ]; do {tag}; done"
    # No retries: the stop must not use one.
    id = c1.submit(spec(f"echo run; {wait_go}; echo done", retries=0)).id
    secret_id = c1.submit(spec(f'{wait_go}; echo "token has ${{#TOKEN}} chars"', secrets={"TOKEN": "abcdef"})).id
    c1.wait_log(id, "run")
    c1.wait_running(secret_id)

    first.shutdown(signal.SIGINT)
    # Nothing of either job is left running.
    until(5, "the jobs still run", lambda: not pgrep(tag))
    saved = {j.id: j for j in t.saved()}
    eq((saved[id].state, saved[id].attempts), ("queued", 0), saved[id])
    # Its --secret value doesn't outlive a stop.
    eq((saved[secret_id].state, saved[secret_id].error_kind), ("error", "secrets_lost"), saved[secret_id])
    eq(read(t / "state/attempts.json").strip(), "{}")

    # The next daemon runs it again from the start, as a first attempt.
    write(t / "go")
    _, c = t.serve(toml)
    done = c.wait(id, 30)
    eq((done.state, done.attempts), ("succeeded", 1), done)
    text = c.log(id)
    for part in ["stopping the job on h", "lb-cancel signalled on h", "queued again"]:
        has(text, part)
    eq(text.count("done\n"), 1, text)
    hasnt(text, "picking the job up")


@test
def a_killed_daemon_leaves_no_repeated_or_missing_output(t):
    """A daemon killed with SIGKILL saves nothing on its way out: the next one still picks the job's
    output up exactly where the log ends."""
    toml = t.config([("h", 2, BASH)])
    first, c = t.serve(toml)
    wait_online(c, 1)
    # A line every 10 ms: the offset saved every 2 s is always behind.
    lines = 500
    id = c.submit(spec(f'for i in $(seq 1 {lines}); do echo "line $i"; sleep 0.01; done', retries=0)).id

    # Killed before it saved the job, the daemon would leave nothing to pick up: wait for jobs.json
    # (saved every 2 s) to have it running.
    def saved_running():
        try:
            return any(j.id == id and j.state == "running" for j in parse(read(t / "state/jobs.json")))
        except (OSError, ValueError):
            return False
    until(20, "never got going", lambda: saved_running() and "line 100\n" in c.log(id))
    first.kill(signal.SIGKILL)
    first.wait()
    check(os.path.exists(t / "state/attempts.json"), "nothing saved")

    t.serve(toml)
    done = c.wait(id, 60)
    eq((done.state, done.attempts), ("succeeded", 1), done)
    text = c.log(id)
    has(text, "the daemon restarted during attempt 1 on h")
    eq([l for l in text.splitlines() if not l.startswith("[lb]")], [f"line {i}" for i in range(1, lines + 1)], text)


@test
def secrets_outlive_a_restart_in_the_secret_store(t):
    systemd = Systemd(t)
    toml = t.config([("h", 2, BASH)])
    first, c1 = t.serve(toml, env=systemd.env)
    # What systemd keeps in the unit's fd store between the daemons.
    kept = systemd.take_store()
    wait_online(c1, 1)
    wait_go = f"while [ ! -e '{t / 'go'}' ]; do sleep 0.{t.tag}; done"
    # Running, with a secret: it dies while no daemon watches, so it must run again, with its secret.
    # Prints the value's tail only, so the full value shows up nowhere.
    tail = 'echo "token-${TOKEN#secret-}"'
    rerun = c1.submit(spec(f"{tail}; {wait_go}", secrets={"TOKEN": "secret-ab1"})).id
    # Running, without one: keeps the second slot.
    plain = c1.submit(spec(wait_go)).id
    # Queued, with a secret.
    queued = c1.submit(spec(tail, secrets={"TOKEN": "secret-xy2"})).id
    c1.wait_running(rerun)
    c1.wait_running(plain)
    c1.wait_log(rerun, "token-ab1")
    first.shutdown()

    # Kill the first job and drop its files on the host, so nothing of it is left to pick up (as after
    # a reboot).
    run_dir = t / "h/run"
    job = int(read(f"{run_dir}/{rerun}.pid").splitlines()[0])
    worker = parent(job)
    os.killpg(job, signal.SIGKILL)
    # Its worker outlives the daemon and notes the exit code; wait for that. (Or it dies of telling the
    # daemon, which is another process here and gone, that the job was killed.)
    until(10, "no exit code", lambda: os.path.exists(f"{run_dir}/{rerun}.rc") or not alive(worker))
    for ext in ["pid", "out", "out.pid", "rc"]:
        if os.path.exists(f"{run_dir}/{rerun}.{ext}"):
            os.remove(f"{run_dir}/{rerun}.{ext}")
    # The values are in memory only, never in the state dir.
    for v in ["secret-ab1", "secret-xy2"]:
        eq(files_containing(t / "state", v), [])

    _, c = t.serve(toml, env=systemd.env, store=kept)
    os.close(kept)
    write(t / "go")
    done = c.wait(rerun, 40)
    eq((done.state, done.attempts), ("succeeded", 2), done)
    text = c.log(rerun)
    has(text, "nothing of attempt 1 is left on h")
    eq(text.count("token-ab1\n"), 2, text)
    done = c.wait(queued, 40)
    eq(done.state, "succeeded", done)
    has(c.log(queued), "token-xy2\n")
    done = c.wait(plain, 40)
    eq(done.state, "succeeded", done)


@test
def a_job_that_ends_while_the_daemon_is_down_keeps_its_exit_code(t):
    toml = t.config([("h", 1, BASH)])
    first, c1 = t.serve(toml)
    wait_online(c1, 1)
    id = c1.submit(spec(f"echo job-began; while [ ! -e '{t / 'end'}' ]; do sleep 0.1; done; exit 4", retries=0)).id
    c1.wait_log(id, "job-began")
    first.shutdown()
    # It fails while no daemon watches: its exit code waits on the host.
    write(t / "end")
    until(10, "no exit code", lambda: os.path.exists(t / f"h/run/{id}.rc"))

    _, c = t.serve(toml)
    # That is its own result: not run again, not a restart rerun.
    done = c.wait(id, 30)
    eq((done.state, done.exit_code, done.attempts, done.restart_reruns), ("failed", 4, 1, 0), done)
    eq(c.log(id).count("job-began"), 1)


@test
def jobs_left_running_by_a_crash_are_stopped_then_rerun(t):
    # `broken` answers probes but no other script, like a host that can't be reached for the cleanup.
    toml = t.config([("h", 2, BASH), ("broken", 1, broken_shell(t))])
    # What a daemon that died without a clean stop leaves: jobs still `running` in jobs.json and their
    # attempts still running on the host.
    rerun = t.orphan(t / "h", "deadbeef", f"sleep 42.{t.tag}")
    spent = t.orphan(t / "h", "feedf00d", f"sleep 43.{t.tag}")
    secret = t.orphan(t / "h", "5ec4e700", f"sleep 45.{t.tag}")

    def job(id, host, attempts, cmd, sp={}, **kw):
        return old_job(id, cmd, spec={"requires": ["h"], "env": {"ORPHAN": str(rerun)}, **sp}, state="running", host=host,
                       attempts=attempts, hosts_tried=[host], started_at=2, **kw)
    t.left_state([
        # No retries: its rerun after the restart doesn't need one.
        job("deadbeef", "h", 1, "kill -0 $ORPHAN 2>/dev/null && echo orphan-alive; echo rerun", {"retries": 0}),
        # Has already run again after 3 restarts: this rerun would need a retry, and its 3 are used.
        job("feedf00d", "h", 6, "echo should-not-run", restart_reruns=3),
        job("cafef00d", "gone", 1, "echo moved"),
        job("0ff11e00", "broken", 1, "echo should-not-run"),
        job("5ec4e700", "h", 1, "echo should-not-run", {"secrets": {"TOKEN": "***"}}),
    ])
    _, c = t.serve(toml)

    # Killed first, then run again: the new attempt never sees the old one.
    done = c.wait("deadbeef", 30)
    eq((done.state, done.attempts, done.restart_reruns), ("succeeded", 2, 1), done)
    text = c.log("deadbeef")
    has(text, "this rerun doesn't use one of the job's retries (1 of 3)")
    has(text, "the daemon restarted during attempt 1 on h")
    has(text, "lb-cancel signalled on h")
    check(text.endswith("rerun\n") and "orphan-alive" not in text, text)
    check(not alive(rerun))

    # Out of free reruns and of retries (the default is 2): the attempt is killed, the job ends.
    done = c.wait("feedf00d", 30)
    eq((done.state, done.error_kind, done.attempts, done.restart_reruns), ("error", "daemon_restart", 6, 3), done)
    has(done.error, "already ran again 3 times")
    until(15, "attempt never killed", lambda: not alive(spent), 0.1)
    hasnt(c.log("feedf00d"), "should-not-run")

    # Its --secret values were never saved: killed, and not run again.
    done = c.wait("5ec4e700", 30)
    eq((done.state, done.error_kind), ("error", "secrets_lost"), done)
    until(15, "attempt never killed", lambda: not alive(secret), 0.1)

    # Its host left the config: nothing to kill, so it just runs again.
    done = c.wait("cafef00d", 30)
    eq((done.state, done.host), ("succeeded", "h"), done)
    has(c.log("cafef00d"), "no longer configured")

    # Its old attempt can't be stopped: the job waits, and stays `running` in jobs.json so a daemon that
    # dies now still stops it first.
    c.wait_log("0ff11e00", "cannot reach broken", what="never tried")
    eq(c.job("0ff11e00").state, "running")
    # jobs.json as this daemon saved it: the finished ones are in history.jsonl now.
    until(10, "never saved", lambda: "cafef00d" not in read(t / "state/jobs.json"))
    eq([j.state for j in t.saved() if j.id == "0ff11e00"], ["running"])
    # `lb cancel` gives up on it.
    c.cancel("0ff11e00")
    eq(c.wait("0ff11e00", 5).state, "cancelled")
    hasnt(c.log("0ff11e00"), "should-not-run")
    # What is left there is stopped once `broken` can be reached again.
    b = c.host("broken")
    eq(b.left_behind, ["0ff11e00"], b)


# ---------- --here ----------

def git(d, *args, input=None, **env):
    kw = {"stdin": subprocess.PIPE} if input is not None else {}
    p = popen(ROOT, ["git", "-C", d, *args], env, stderr=subprocess.PIPE, **kw)
    out, err = p.communicate(input, timeout=60)
    eq(p.returncode, 0, f"git {args}: {err}")
    return out


def work_tree(d):
    """A git repo with a commit, an uncommitted change, an untracked file and an ignored one."""
    me = ("-c", "user.name=t", "-c", "user.email=t@t")
    os.makedirs(f"{d}/sub")
    git(d, *me, "init", "-q")
    write(f"{d}/.gitignore", "ignored.txt\n")
    write(f"{d}/sub/tracked.txt", "committed\n")
    git(d, *me, "add", ".")
    git(d, *me, "commit", "-qm", "one")
    write(f"{d}/sub/tracked.txt", "changed\n")
    write(f"{d}/untracked.txt", "new\n")
    write(f"{d}/ignored.txt", "secret\n")
    return d


def prepare(d):
    """snapshot::prepare: the snapshot commit of a working tree, as `lb ... --here` makes it."""
    index = f"{ROOT}/index-{next(tags)}"
    shutil.copy(f"{d}/.git/index", index)
    git(d, "-c", "advice.addEmbeddedRepo=false", "add", "-A", "--", ".", GIT_INDEX_FILE=index)
    tree = git(d, "write-tree", GIT_INDEX_FILE=index).decode().strip()
    os.remove(index)
    head = git(d, "rev-parse", "HEAD").decode().strip()
    who = {f"GIT_{w}_{k}": v for w in ("AUTHOR", "COMMITTER") for k, v in
           [("NAME", "lb"), ("EMAIL", "lb@localhost"), ("DATE", "946684800 +0000")]}
    return git(d, "commit-tree", "--no-gpg-sign", tree, "-m", f"lb snapshot of {head} plus uncommitted changes", **who).decode().strip()


def pack(d, commit, base=None):
    """snapshot::pack: every object the commit needs, or those that `base`'s tree doesn't have."""
    revs = f"{commit}\n" + (f"^{base}^{{tree}}\n" if base else "")
    return git(d, "-c", "pack.compression=1", "pack-objects", "--stdout", "-q", "--revs", "--window=0", input=revs.encode())


def a_job_in_setup(t, cmd):
    """A daemon with one host `h` and a `--here` job (no retries) that waits in its setup: the host's
    snapshot lock is held, as by another job unpacking a snapshot, until the returned dir is removed."""
    tree = work_tree(t / "tree")
    toml = t.config([("h", 2, BASH)])
    d, c = t.serve(toml)
    wait_online(c, 1)
    commit = prepare(tree)
    c.put_snapshot(commit, pack(tree, commit))
    lock = t / "h/cache/here/store.git.lock"
    os.makedirs(lock)
    id = c.submit(spec(cmd, snapshot=commit, retries=0)).id
    c.wait_running(id)
    # Give the worker time to reach the lock.
    time.sleep(0.5)
    return d, c, id, toml, lock


@test
def a_restart_lets_a_job_finish_its_setup_and_picks_it_up(t):
    cmd = f"cat sub/tracked.txt; while [ ! -e '{t / 'go'}' ]; do sleep 0.1; done; echo after"
    first, c1, id, toml, lock = a_job_in_setup(t, cmd)

    # The stop waits for the setup instead of cutting it off: the daemon sends the snapshot once the lock
    # is free, and leaves the job's command running. (`lb serve` gives a stop 25 s, 5 of them kept back.)
    t0 = time.monotonic()
    first.kill(signal.SIGTERM)
    c1.wait_log(id, "letting the job's setup finish first (up to 20s)", 5)
    eq(first.p.poll(), None, "it stopped without waiting")
    os.rmdir(lock)
    eq(first.wait(), 0)
    took = time.monotonic() - t0
    check(took < 9, f"the stop took {took}")
    saved = t.saved()
    eq((saved[0].state, saved[0].attempts), ("running", 1), saved)
    attempts = t.attempts()
    check("in_setup" not in attempts[id], attempts)

    _, c = t.serve(toml)
    c.wait_log(id, "picking the job up there")
    write(t / "go")
    done = c.wait(id, 30)
    text = c.log(id)
    eq((done.state, done.attempts), ("succeeded", 1), text)
    eq(text.count("changed"), 1, text)
    has(text, "the job keeps running on h")
    has(text, "after\n")


@test
def a_job_whose_setup_outlasts_the_stop_runs_again_without_a_retry(t):
    runs = t / "runs"
    first, _, id, toml, lock = a_job_in_setup(t, f"cat sub/tracked.txt; echo run >> '{runs}'")

    # `lb serve` gives a stop 25 s, which leaves 20 s for setups: this one is left behind.
    took = first.shutdown()
    check(19.5 <= took < 24, f"the stop took {took}")
    saved = t.saved()
    eq(saved[0].state, "running", saved)
    attempts = t.attempts()
    eq(attempts[id].in_setup, True, attempts)

    # The worker it left still waits for the lock. Once it gets it, it finds the daemon gone, frees the
    # lock and stops; the job runs once, under the next daemon, without using its retry.
    os.rmdir(lock)
    _, c = t.serve(toml)
    done = c.wait(id, 30)
    text = c.log(id)
    eq((done.state, done.attempts), ("succeeded", 1), text)
    for part in ["runs again when the daemon is back", "requeued after the daemon restart", "changed\n"]:
        has(text, part)
    eq(read(runs), "run\n")


@test
def a_job_whose_host_stays_unreachable_after_a_restart_runs_elsewhere(t):
    # Like `broken_shell` until `back` exists, then a working shell: a host that answers probes but can't
    # run anything until it is back.
    away = t.shell("away-shell.sh", f"[ -e '{t / 'back'}' ] && exec bash -s\n" + BROKEN.format("Connection timed out"))
    toml = t.config([("h", 1, BASH), ("away", 1, away)], "unreachable_grace_secs = 6")
    # A daemon stopped while both jobs ran on `away`, which is now out of reach. One attempt still runs
    # there (as far as anyone can tell).
    base = t / "away"
    pid = t.orphan(base, "a5a5a5a5", f"sleep 47.{t.tag}")
    work = f"{base}/work/w1.1"
    os.makedirs(work)
    write(f"{base}/run/a5a5a5a5.pid", f"{pid}\n\n{work}\n{work}\n")
    write(f"{base}/run/a5a5a5a5.out", "old output\n")
    t.left_state([old_job(id, "echo moved to $LB_HOST", spec={"retries": n}, state="running", host="away", attempts=1,
                          hosts_tried=["away"], started_at=2) for id, n in [("a5a5a5a5", 2), ("b6b6b6b6", 0)]])
    first, c = t.serve(toml)

    # While it waits, `lb status` and `lb hosts` say for how long.
    ends = until(15, "never waited", lambda: c.job("a5a5a5a5").reconnecting_until)
    now = time.time() * 1000
    check(now < ends <= now + 6000, f"{ends} vs {now}")
    a = c.host("away")
    check("a5a5a5a5" in [w.id for w in a.waiting_jobs], a)
    code, text = t.cli(c, "status")
    eq(code, 0, text)
    has(text, "a5a5a5a5: away can't be reached; lb waits")
    has(t.cli(c, "hosts")[1], "can't reach it")

    # Then it runs again elsewhere, using a retry.
    done = c.wait("a5a5a5a5", 30)
    eq((done.state, done.host, done.attempts, done.reconnecting_until), ("succeeded", "h", 2, None), done)
    text = c.log("a5a5a5a5")
    has(text, "cannot reach away to pick the job up")
    has(text, "away stayed unreachable for 6s after the daemon restarted; giving up on attempt 1 there")
    has(text, "requeued, using a retry; what is left of attempt 1 on away is stopped once away is back")
    # (The cleanup on `away` may add its own lines after the output.)
    has(text, "moved to h\n")
    # Without retries it ends instead.
    done = c.wait("b6b6b6b6", 30)
    eq((done.state, done.error_kind), ("error", "host_unreachable"), done)
    hasnt(c.log("b6b6b6b6"), "moved to")

    # What is left on `away` can't be stopped yet, and is remembered across a restart.
    check(alive(pid))
    a = c.host("away")
    eq((a.waiting_jobs, a.left_behind), ([], ["a5a5a5a5", "b6b6b6b6"]), a)
    first.shutdown()
    _, c = t.serve(toml)
    eq(c.host("away").left_behind, ["a5a5a5a5", "b6b6b6b6"])
    check(alive(pid))

    # Once `away` is back, the old attempt is stopped and its files go.
    write(t / "back")
    until(20, "never cleaned up", lambda: not any(h.left_behind for h in c.hosts()), 0.1)
    check(not alive(pid))
    check(not os.path.exists(work))
    eq(os.listdir(f"{base}/run"), [])
    has(c.log("a5a5a5a5"), "lb-cancel signalled on away; deleted the attempt's files there")
    eq(parse(read(t / "state/left_behind.json")), [])


@test
def here_jobs_run_in_a_snapshot_of_the_working_tree(t):
    tree = work_tree(t / "tree")
    c = t.start([("h", 3, BASH)])
    commit = prepare(tree)
    data = pack(tree, commit)
    # Unknown snapshots are refused.
    has(str(refused(c.submit, spec("true", snapshot=commit))), "upload it first")
    c.put_snapshot(commit, data)
    # A second upload of the same snapshot is skipped.
    c.put_snapshot(commit, b"")
    # Three at once on one host: one of them fetches it, all use it.
    jobs = c.submit_many([spec("cat tracked.txt; ls ..; test ! -e ../ignored.txt", snapshot=commit, cwd="sub")] * 3)
    for j in jobs:
        done = c.wait(j.id, 30)
        out = c.log(j.id)
        eq(done.state, "succeeded", out)
        eq(out, "changed\nsub\nuntracked.txt\n")
    eq(len(os.listdir(t / "h/cache/here")), 1)
    # The Rust test takes the snapshot with lb's own code: here `lb` must make the same commit.
    code, out = run(t.dir, [LB, "--url", c.url, "run", "--here", "--", "cat tracked.txt"], {"LB_CONFIG": "/nonexistent"}, cwd=f"{tree}/sub")
    eq(code, 0, out)
    has(out.decode(), "changed\n")
    eq(c.jobs()[-1].spec.snapshot, commit)


@test
def here_incremental_delta_works_for_cached_and_fresh_hosts(t):
    tree = work_tree(t / "tree")
    # Add a larger untouched file so the delta pack is unmistakably smaller.
    write(f"{tree}/big.bin", "A" * 64 * 1024)
    c = t.start([("h1", 2, BASH), ("h2", 2, BASH)])
    scope, cmd = "here-test", "cat sub/tracked.txt; wc -c < big.bin"

    p1 = prepare(tree)
    c.upload_snapshot(p1, pack(tree, p1), None, scope)
    # Run snapshot 1 only on h1 so h1 caches it and h2 stays cold.
    j = c.submit(spec(cmd, snapshot=p1, cache_key=scope, requires=["h1"]))
    eq(c.wait(j.id, 30).state, "succeeded")
    has(c.log(j.id), "changed\n")

    # Edit one small file: daemon suggests p1 as base, client uploads a tiny delta.
    write(f"{tree}/sub/tracked.txt", "edited-v2\n")
    p2 = prepare(tree)
    eq(c.has_snapshot(p2, scope), (False, p1))
    delta, full = pack(tree, p2, p1), pack(tree, p2)
    check(len(delta) < len(full), f"delta {len(delta)} should be smaller than full {len(full)}")
    c.upload_snapshot(p2, delta, p1, scope)
    check(c.has_snapshot(p2, scope)[0])

    # h1 fetches only the delta; h2 (which never saw p1) gets a full pack synthesized from store.git.
    for host in ["h1", "h2"]:
        j = c.submit(spec(cmd, snapshot=p2, cache_key=scope, requires=[host]))
        done = c.wait(j.id, 30)
        out = c.log(j.id)
        eq(done.state, "succeeded", f"{host}: {out}")
        has(out, "edited-v2\n")
        has(out, "65536")


@test
def here_works_on_a_shell_that_needs_eof(t):
    tree = work_tree(t / "tree")
    c = t.start([("h", 1, eof_shell(t))])
    commit = prepare(tree)
    c.put_snapshot(commit, pack(tree, commit))
    for _ in range(2):
        j = c.submit(spec("cat untracked.txt sub/tracked.txt", snapshot=commit))
        done = c.wait(j.id, 30)
        out = c.log(j.id)
        eq(done.state, "succeeded", out)
        eq(out, "new\nchanged\n")


# ---------- memory, --out, the CLI ----------

@test
def memory_is_reserved_and_checked(t):
    c = t.start([("box", 4, gpu_shell(t))])
    h = c.host("box")
    total = h.mem_total_mb
    check(total is not None, "the probe reads MemTotal")
    check(h.mem_free_mb <= total, h)
    eq(h.mem_reserved_mb, 0)

    # More RAM than the machine has, or a bigger GPU than it has: refused at once with the reason, not
    # queued forever.
    def no_host(part, **kw):
        e = refused(c.submit, spec("true", **kw))
        eq(e.code, "no_eligible_host", e)
        has(e.msg, part)
    no_host("of RAM", mem_mb=total * 2)
    no_host("the biggest GPU is 8G on box", gpus=1, gpu_mem_mb=16 * 1024)
    # Without --gpus it asks to share a GPU with 16G free: refused too.
    no_host("has a GPU with 16G", gpu_mem_mb=16 * 1024)
    eq(c.wait(c.submit(spec("true", gpus=1, gpu_mem_mb=8 * 1024)).id, 30).state, "succeeded")

    # A running --mem job's memory stays promised: the probes in the next few seconds may not show it yet.
    a = c.submit(spec("sleep 3", mem_mb=64))
    c.wait_running(a.id, 10)
    eq(c.host("box").mem_reserved_mb, 64)

    # Nearly all of the machine's RAM: it could fit one day, so it queues, but there isn't that much free,
    # so it never starts.
    b = c.wait(c.submit(spec("true", mem_mb=total * 99 // 100, queue_timeout_secs=1)).id, 30)
    eq((b.state, b.error_kind), ("error", "no_eligible_host"), b)

    eq(c.wait(a.id, 30).state, "succeeded")
    eq(c.host("box").mem_reserved_mb, 0, "given back when it ends")


@test
def out_files_come_back_through_the_daemon_once(t):
    c = t.start([("h", 2, BASH)])
    j = c.submit(spec("mkdir -p r; echo one > r/a.txt; echo two > b.txt; exit 4", out=["r", "*.txt"]))
    done = c.wait(j.id, 30)
    eq(done.exit_code, 4)
    check(done.out_bytes is not None, done)
    has(c.log(j.id), f"[lb] --out: {done.out_bytes} bytes ready to fetch")
    tar = c.out(j.id)
    eq(len(tar), done.out_bytes)
    with tarfile.open(fileobj=io.BytesIO(tar)) as x:
        eq([os.path.normpath(m.name) for m in x if m.isreg()], ["r/a.txt", "b.txt"])
    c.send("DELETE", f"/jobs/{j.id}/out")
    eq(c.out(j.id), None)
    # Bad globs are refused.
    for bad in ["../x", "/etc/*"]:
        refused(c.submit, spec("true", out=[bad]))
    # Nothing matched: no archive, the log says so.
    j = c.submit(spec("true", out=["nope*"]))
    eq(c.wait(j.id, 30).out_bytes, None)
    has(c.log(j.id), "--out nope* matched nothing")
    # A cancelled job sends nothing back, and isn't held up trying.
    j = c.submit(spec("echo x > a.txt; sleep 30", out=["*.txt"]))
    c.wait_running(j.id)
    time.sleep(0.3)
    c.cancel(j.id)
    done = c.wait(j.id, 20)
    eq((done.state, done.out_bytes), ("cancelled", None), done)


@test
def cli_puts_each_jobs_out_files_in_its_own_dir(t):
    c = t.start([("h1", 2, BASH), ("h2", 2, BASH)])
    d = t / "out"
    os.mkdir(d)
    out = lambda p: read(f"{d}/{p}")
    # run: straight into --out-dir; the job's exit code passes through.
    code, text = t.cli(c, "run", "--out", "res.txt", "--out-dir", d, "--", "echo run > res.txt; exit 3")
    eq(code, 3, text)
    eq(out("res.txt"), "run\n")
    # shard: same file name from every shard, one dir each.
    code, text = t.cli(c, "shard", "-n", "3", "-q", "--out", "res.txt", "--out-dir", d, "--", "echo $LB_SHARD > res.txt")
    eq(code, 0, text)
    for i in range(3):
        eq(out(f"shard-{i}/res.txt"), f"{i}\n")
    # each: one dir per host.
    code, text = t.cli(c, "each", "-q", "--out", "res.txt", "--out-dir", d, "--", "echo $LB_HOST > res.txt")
    eq(code, 0, text)
    eq((out("h1/res.txt"), out("h2/res.txt")), ("h1\n", "h2\n"))
    # run --detach, then fetch.
    j = c.submit(spec("echo later > late.txt", out=["late.txt"]))
    c.wait(j.id, 30)
    code, text = t.cli(c, "fetch", j.id, "--out-dir", f"{d}/fetched")
    eq(code, 0, text)
    eq(out("fetched/late.txt"), "later\n")
    # A second fetch finds nothing.
    code, text = t.cli(c, "fetch", j.id, "--out-dir", d)
    check(code != 0, text)


# ---------- dropped connections ----------

def flaky_shell(t):
    """Works like `bash -s` until `down` exists in the test's dir, then fails every connection (probes
    too) the way ssh does when the host can't be reached. Like ssh, the process the daemon talks to (a
    `cat` here) only relays the shell's output, so killing it cuts the connection and leaves the shell
    running."""
    return t.shell("flaky-shell.sh", f"d='{t.dir}'\nif [ -e \"$d/down\" ]; then echo 'ssh: connect to host h port 22: "
                   "Network is unreachable' >&2; exit 255; fi\nf=\"$d/link.$$\"; mkfifo \"$f\"\nbash -s <&0 > \"$f\" 2>&1 &\nexec cat \"$f\"\n")


def worker_pid(c, id):
    """The pid of the worker shell a job runs in: the job prints `shell $$`."""
    return until(15, lambda: f"never started: {c.log(id)}",
                 lambda: next((l[6:] for l in c.log(id).splitlines() if l.startswith("shell ")), None))


def cut(worker):
    """Kill the relay (the parent) of a `flaky_shell` worker."""
    os.kill(parent(worker), signal.SIGKILL)


def drop_connection(t, worker):
    """Cut a job's connection the way a network drop does: the host stops answering and the relay its
    worker shell talks through dies. The worker and the job run on."""
    write(t / "down")
    cut(worker)


def written_pid(p):
    return int(until(15, "no pid", lambda: os.path.exists(p) and read(p).strip()))


@test
def a_dropped_connection_is_picked_up_again(t):
    c = t.start([("h", 2, flaky_shell(t))])
    # Running it again would end it as an error.
    id = c.submit(spec(f"echo shell $$; echo first; while [ ! -e '{t / 'go'}' ]; do sleep 0.1; done; echo second; echo kept > res.txt; exit 7",
                       retries=0, out=["res.txt"])).id
    drop_connection(t, worker_pid(c, id))

    # It stays running on h, shown as reconnecting.
    j = c.wait_job(id, 30, "never reconnecting", lambda j: j.reconnecting_since is not None)
    eq(j.state, "running", j)
    code, out = t.cli(c, "status")
    eq(code, 0, out)
    has(out, "reconnecting")
    has(t.cli(c, "status", id)[1], "lost its connection to h; reconnecting")
    # A few failed tries later it is still waiting for h.
    time.sleep(3)
    j = c.job(id)
    eq((j.state, j.attempts), ("running", 1), j)

    # h is back: the daemon follows the same attempt there again.
    os.remove(t / "down")
    c.wait_job(id, 30, "never reconnected", lambda j: j.reconnecting_since is None)
    write(t / "go")
    done = c.wait(id, 30)
    eq((done.state, done.exit_code, done.attempts, done.reconnecting_since), ("failed", 7, 1, None), done)
    check(done.out_bytes is not None, done)
    text = c.log(id)
    eq(text.count("first"), 1, text)
    for part in ["second\n", "lost connection to h", "reconnecting for up to 600s"]:
        has(text, part)
    hasnt(text, "requeued")


@test
def a_host_that_stays_away_loses_the_job_which_is_killed_there_when_it_is_back(t):
    c = t.start([("h", 2, flaky_shell(t)), ("other", 1, BASH)], "reconnect_secs = 3")
    # The job starts on h, writes the pid it runs as, and waits there; on `other` it just finishes.
    c.set_host("other", False)
    pidfile = t / "job.pid"
    id = c.submit(spec(f"echo shell $$; echo on $LB_HOST; if [ $LB_HOST = h ]; then echo $BASHPID > '{pidfile}'; exec sleep 120; fi")).id
    worker = worker_pid(c, id)
    job_pid = written_pid(pidfile)
    c.set_host("other", True)
    drop_connection(t, worker)

    # Past the window it runs again elsewhere, using a retry.
    done = c.wait(id, 40)
    eq((done.state, done.host, done.attempts), ("succeeded", "other", 2), done)
    text = c.log(id)
    for part in ["h stayed unreachable for 3s", "requeued on another host", "on other"]:
        has(text, part)
    # The first copy still runs on h, out of reach; it is killed once h answers again.
    check(alive(job_pid), "killed while h was unreachable?")
    os.remove(t / "down")
    until(20, lambda: f"the first copy still runs: {c.log(id)}", lambda: not alive(job_pid), 0.1)
    c.wait_log(id, "lb-cancel signalled on h", 10)


@test
def cancel_and_timeout_work_while_reconnecting(t):
    c = t.start([("h", 2, flaky_shell(t))])
    jobs = []
    for i, kw in enumerate([{}, {"timeout_secs": 8}]):
        pidfile = t / f"job{i}.pid"
        id = c.submit(spec(f"echo shell $$; echo $BASHPID > '{pidfile}'; exec sleep 120", **kw)).id
        jobs.append((id, worker_pid(c, id), written_pid(pidfile)))
    # Both lose their connection; their shells die together.
    write(t / "down")
    for _, w, _ in jobs:
        cut(w)
    for id, _, _ in jobs:
        c.wait_job(id, 30, "never reconnecting", lambda j: j.reconnecting_since is not None)
    a, b = jobs[0][0], jobs[1][0]
    eq(c.cancel(a).id, a)
    done = c.wait(a, 10)
    eq(done.state, "cancelled", done)
    done = c.wait(b, 20)
    eq(done.state, "timed_out", done)
    has(c.log(b), "timed out after 8s")
    # Both still run on h until it answers; then what is left is killed.
    check(all(alive(p) for _, _, p in jobs))
    os.remove(t / "down")
    until(20, "still running", lambda: not any(alive(p) for _, _, p in jobs), 0.1)


# ---------- running them ----------

def run_one(f):
    """("ok" | "FAIL" | "skip", what to print below it)"""
    t = T(f.__name__)
    try:
        try:
            f(t)
            result = "ok", ""
        except Skip as e:
            result = "skip", str(e)
        except BaseException:
            result = "FAIL", traceback.format_exc()
        died = t.close()
        if died and result[0] != "skip":
            result = "FAIL", "\n".join([result[1], *died])
        if result[0] == "FAIL":
            logs = "".join(f"--- daemon {i + 1} ---\n{d.log()[-3000:]}\n" for i, d in enumerate(t.daemons))
            result = "FAIL", f"{result[1]}\n{logs}"
        return result
    finally:
        shutil.rmtree(t.dir, ignore_errors=True)


def main():
    global LB, ROOT
    ap = argparse.ArgumentParser()
    ap.add_argument("lb")
    ap.add_argument("-k", action="append", metavar="TEXT", help="only tests with TEXT in their name (repeatable)")
    ap.add_argument("-j", type=int, default=4, metavar="N", help="run up to N tests at once")
    a = ap.parse_args()
    LB = os.path.abspath(a.lb)
    if not os.access(LB, os.X_OK):
        sys.exit(f"{LB}: not a program")
    tests = [f for f in TESTS if not a.k or any(k in f.__name__ for k in a.k)]
    if not tests:
        sys.exit("no test has that in its name")
    ROOT = tempfile.mkdtemp(prefix="lb-it-")
    os.mkdir(f"{ROOT}/home")

    def stop(sig, _):
        # Nothing new starts while this holds the lock, which it keeps.
        spawn_lock.acquire(timeout=10)
        kill_all(ROOT)
        shutil.rmtree(ROOT, ignore_errors=True)
        print("interrupted", flush=True)
        os._exit(128 + sig)
    for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(s, stop)

    # The longest ones first, so that none of them is left to run alone at the end.
    slow = ["setup_outlasts", "reconnecting", "picked_up_again", "a_killed_daemon", "stays_unreachable", "stays_away"]
    tests.sort(key=lambda f: next((i for i, k in enumerate(slow) if k in f.__name__), len(slow)))
    todo, results = queue.Queue(), queue.Queue()
    for f in tests:
        todo.put(f)

    def worker():
        while True:
            try:
                f = todo.get_nowait()
            except queue.Empty:
                return
            t0 = time.monotonic()
            try:
                r = run_one(f)
            except BaseException:
                r = "FAIL", traceback.format_exc()
            results.put((f.__name__, *r, time.monotonic() - t0))
    for _ in range(max(1, a.j)):
        threading.Thread(target=worker, daemon=True).start()
    n = {"ok": 0, "FAIL": 0, "skip": 0}
    for _ in tests:
        while True:
            # A wait without an end would hold back the signals.
            try:
                name, state, why, secs = results.get(timeout=0.5)
                break
            except queue.Empty:
                pass
        n[state] += 1
        print(f"{state:4} {name} ({secs:.1f}s)" + (f": {why}" if state == "skip" else ""), flush=True)
        if state == "FAIL":
            print("     " + why.strip().replace("\n", "\n     "), flush=True)
    kill_all(ROOT)
    shutil.rmtree(ROOT, ignore_errors=True)
    print(f"integration: {n['ok']} passed, {n['FAIL']} failed, {n['skip']} skipped")
    sys.exit(n["FAIL"] > 0)


if __name__ == "__main__":
    main()
