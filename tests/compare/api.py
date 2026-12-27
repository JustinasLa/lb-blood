#!/usr/bin/env python3
"""Send the same requests to two daemons and compare the answers.

    tests/compare/api.py 'ORIGINAL serve --config {}' 'OTHER serve --config {}' [-v]

Each command starts a daemon with a config of its own (`{}`), its own state and base dirs and a free
port. The jobs run on this machine, in those dirs only.
"""
import http.client, json, os, re, shlex, shutil, signal, socket, subprocess, sys, tempfile, time

VERBOSE = "-v" in sys.argv
CMDS = [a for a in sys.argv[1:] if a != "-v"]


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Daemon:
    def __init__(self, cmd, token=""):
        self.dir = tempfile.mkdtemp(prefix="lb-http-")
        self.port = free_port()
        cfg = f"{self.dir}/config.toml"
        with open(cfg, "w") as f:
            f.write(f'listen = "127.0.0.1:{self.port}"\nstate_dir = "{self.dir}/state"\n')
            if token:
                f.write(f'token = "{token}"\n')
            f.write(f'[[host]]\nname = "here"\nslots = 2\nrespect_external_load = false\nbase_dir = "{self.dir}/base"\n')
        self.log = open(f"{self.dir}/log", "w+")
        self.p = subprocess.Popen([a.replace("{}", cfg) for a in shlex.split(cmd)], stdout=self.log, stderr=self.log)
        for _ in range(100):
            try:
                socket.create_connection(("127.0.0.1", self.port), 1).close()
                break
            except OSError:
                if self.p.poll() is not None:
                    sys.exit(f"{cmd}: exited {self.p.returncode}\n{open(self.log.name).read()}")
                time.sleep(0.05)

    def ask(self, method, path, body=None, headers={}, timeout=8):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        c.putrequest(method, path, skip_host="Host" in headers, skip_accept_encoding=True)
        if isinstance(body, str):
            body = body.encode()
        if body is not None and "Transfer-Encoding" not in headers:
            c.putheader("Content-Length", str(len(body)))
        for k, v in headers.items():
            c.putheader(k, v)
        c.endheaders()
        try:
            if body is not None:
                c.send(body)
        except OSError:
            pass
        r = c.getresponse()
        data = r.read()
        c.close()
        return r.status, {k.lower(): v for k, v in r.getheaders()}, data

    def close(self):
        self.p.send_signal(signal.SIGTERM)
        code = self.p.wait(40)
        out = open(self.log.name).read()
        shutil.rmtree(self.dir, ignore_errors=True)
        return code, out


def plain(d, status, headers, data, ids):
    """An answer without what always differs."""
    h = {k: v for k, v in headers.items() if k not in ("date", "x-lb-build", "content-length", "connection")}
    text = data.decode("utf-8", "replace").replace(d.dir, "DIR").replace(str(d.port), "PORT")
    for i, name in enumerate(ids):
        text = text.replace(name, f"JOB{i}")
        h = {k: v.replace(name, f"JOB{i}") for k, v in h.items()}
    text = re.sub(r'("(?:\w+_ms|pid|build|mem_\w+_mb|state_dir_\w+_mb|load1|cores|external|disk_free_mb|probe_age_secs|started|finished|tools|gpus|tags|last_seen_ms|age_ms|cpu_pressure|busy|last_probe_secs_ago|\w+_at)":)("[^"]*"|-?[\d.]+|null|\[[^\]]*\])', r"\1~", text)
    return status, h, text


SPEC = {"content-type": "application/json"}
J = lambda v: json.dumps(v)
same = differ = known = 0
# Both refuse these, in other words: the JSON parsers word their errors differently, and the http
# package itself refuses a malformed Host.
KNOWN = ["POST /jobs", "batch object", "Host: [::1]x", "Host: a", "Host: "]


def compare(name, ds, ids, *req, **kw):
    global same, differ, known
    got = [plain(d, *d.ask(*[a.format(*i) if isinstance(a, str) and "{0}" in a else a for a in req], **kw), i) for d, i in zip(ds, ids)]
    if got[0] == got[1]:
        same += 1
        if VERBOSE:
            print(f"same    {name}: {got[0][0]} {got[0][2][:300]!r}")
    elif any(k in name for k in KNOWN) and 400 <= got[0][0] < 500 and 400 <= got[1][0] < 500:
        known += 1
        if VERBOSE:
            print(f"known   {name}\n  original {got[0]}\n  other    {got[1]}")
    else:
        differ += 1
        print(f"DIFFERS {name}\n  original {got[0]}\n  other    {got[1]}")


def submit(ds, ids, spec):
    out = []
    for d, i in zip(ds, ids):
        i.append(json.loads(d.ask("POST", "/jobs", J(spec), SPEC)[2])["id"])


def main():
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
    ds = [Daemon(c) for c in CMDS]
    ids = [[], []]
    try:
        # The first probe has to be done, so both know the host.
        for d in ds:
            for _ in range(100):
                if json.loads(d.ask("GET", "/hosts")[2])[0]["status"] == "online":
                    break
                time.sleep(0.1)
        c = lambda name, *req, **kw: compare(name, ds, ids, *req, **kw)
        for path in ["/health", "/hosts", "/recovery", "/jobs", "/jobs?last=1"]:
            c(f"GET {path}", "GET", path)
            c(f"HEAD {path}", "HEAD", path)
        for path in ["/", "/nope", "/jobs/", "/jobs/x/", "/jobs/x/y", "/snapshots", "/hosts/here", "/health/", "/jobs/x/log/y", "//health"]:
            c(f"no route {path}", "GET", path)
        for method, path in [("DELETE", "/jobs"), ("GET", "/jobs/batch"), ("POST", "/health"), ("PUT", "/jobs/x"), ("GET", "/watch"),
                             ("POST", "/jobs/x/log"), ("GET", "/jobs/x/cancel"), ("PUT", "/jobs/x/out"), ("DELETE", "/snapshots/x"),
                             ("GET", "/hosts/here/drain"), ("PATCH", "/recovery"), ("OPTIONS", "/jobs")]:
            c(f"wrong method {method} {path}", method, path)
        for path in ["/jobs/nope", "/jobs/nope/log", "/jobs/nope/out", "/jobs/n%20o", "/jobs/%ff", "/jobs/a%2Fb", "/snapshots/nope",
                     "/snapshots/" + "a" * 40, "/snapshots/" + "a" * 40 + "?scope=x"]:
            c(f"unknown {path}", "GET", path)
        c("cancel unknown", "POST", "/jobs/nope/cancel")
        c("drain unknown", "POST", "/hosts/nope/drain")
        for q in ["last=", "last=x", "last=-1", "last=%2B1", "last=99999999999999999999999", "last=1&last=2", "other=1", "last=1.5"]:
            c(f"/jobs?{q}", "GET", f"/jobs?{q}")
        for q in ["wait_ms=x", "wait_ms="]:
            c(f"/jobs/x?{q}", "GET", f"/jobs/x?{q}")
        c("log offset=x", "GET", "/jobs/x/log?offset=x")
        # Bodies.
        c("no content type", "POST", "/jobs", "{}")
        c("wrong content type", "POST", "/jobs", "{}", {"content-type": "text/plain"})
        for body in ["", "{", "{}", "[]", "null", '{"command":1}', '{"command":""}', '{"command":"x","nope":1}', '{"command":"x","cpus":-1}',
                     '{"command":"x","shard":3,"shards":2}', '{"command":"x"} x', '{"command":"x","requires":["zzz"]}', '{"command":"x","gpus":1.5}',
                     '{"command":"x","env":{"a b":"1"}}', '{"command":"x","out":["../x"]}', '{"command":"x","priority":"top"}']:
            c(f"POST /jobs {body}", "POST", "/jobs", body, SPEC)
        c("batch of none", "POST", "/jobs/batch", "[]", SPEC)
        c("batch object", "POST", "/jobs/batch", "{}", SPEC)
        c("+json", "POST", "/jobs/batch", "[]", {"content-type": "application/x+json; charset=utf-8"})
        c("too large", "POST", "/jobs", b" " * 2_097_153, SPEC)
        c("chunked", "POST", "/jobs/batch", b"1\r\n[\r\n1\r\n]\r\n0\r\n\r\n", {**SPEC, "Transfer-Encoding": "chunked"})
        c("expect", "POST", "/jobs/batch", b"[]", {**SPEC, "Expect": "100-continue"})
        c("watch nothing", "POST", "/watch", '{"jobs":[]}', SPEC)
        c("watch unknown", "POST", "/watch", '{"jobs":[{"id":"x","offset":0}]}', SPEC)
        c("not a pack", "PUT", "/snapshots/" + "a" * 40, b"hello")
        c("empty pack", "PUT", "/snapshots/" + "a" * 40, b"")
        c("bad pack", "PUT", "/snapshots/" + "a" * 40, b"PACK....")
        c("bad snapshot id", "PUT", "/snapshots/xyz", b"PACK....")
        # Hosts that are not this machine.
        for h in ["evil.example", "localhost", "[::1]:1", "[::1]x", "127.0.0.1.nip.io", "10.0.0.1", "", 'a"b']:
            c(f"Host: {h}", "GET", "/recovery", None, {"Host": h})
        # Real jobs.
        submit(ds, ids, {"command": "echo hi; echo err >&2; exit 3", "name": "one"})
        submit(ds, ids, {"command": "mkdir -p o; echo data > o/f; printf 'no newline'", "out": ["o"]})
        submit(ds, ids, {"command": "echo $A $LB_JOB_ID; sleep 30", "env": {"A": "b"}})
        for i in range(2):
            got = []
            for d, x in zip(ds, ids):
                d.ask("GET", f"/jobs/{x[i]}?wait_ms=5000")
                got.append([plain(d, *d.ask("GET", p.replace("ID", x[i])), x) for p in
                            ["/jobs/ID", "/jobs/ID/log", "/jobs/ID/log?offset=3", "/jobs/ID/log?offset=100000", "/jobs/ID/log?wait_ms=500&offset=100000"]])
            check(f"job {i} and its log", got)
        got = []
        for d, x in zip(ds, ids):
            r = [d.ask("GET", f"/jobs/{x[1]}/out"), d.ask("HEAD", f"/jobs/{x[1]}/out"), d.ask("GET", f"/jobs/{x[0]}/out"),
                 d.ask("DELETE", f"/jobs/{x[1]}/out"), d.ask("GET", f"/jobs/{x[1]}/out")]
            tar = subprocess.run(["tar", "-xO"], input=r[0][2], capture_output=True).stdout
            r[0] = (r[0][0], r[0][1], tar)
            got.append([plain(d, *a, x) for a in r])
        check("--out files", got)
        got = []
        for d, x in zip(ds, ids):
            w = d.ask("POST", "/watch", J({"jobs": [{"id": x[0], "offset": 0}, {"id": x[1], "offset": 4}], "wait_ms": 100}), SPEC)
            got.append(plain(d, *w, x))
        check("watch", got)
        got = []
        for d, x in zip(ds, ids):
            for _ in range(100):
                if json.loads(d.ask("GET", f"/jobs/{x[2]}")[2])["state"] == "running":
                    break
                time.sleep(0.1)
            time.sleep(0.5)
            a = [d.ask("POST", f"/jobs/{x[2]}/cancel"), d.ask("GET", f"/jobs/{x[2]}?wait_ms=5000"), d.ask("GET", f"/jobs/{x[2]}/log"),
                 d.ask("POST", f"/jobs/{x[2]}/cancel"), d.ask("GET", "/jobs?last=2"), d.ask("POST", "/hosts/here/drain"),
                 d.ask("POST", "/hosts/here/enable")]
            got.append([plain(d, *r, x) for r in a])
        check("cancel", got)
    finally:
        ends = [d.close() for d in ds]
    print("exit codes", [e[0] for e in ends])
    if VERBOSE:
        for e in ends:
            print(e[1])
    ds = [Daemon(c, "s3cret") for c in CMDS]
    try:
        for name, h in [("none", {}), ("wrong", {"Authorization": "Bearer x"}), ("right", {"Authorization": "Bearer s3cret"}),
                        ("basic", {"Authorization": "Basic s3cret"}), ("lower", {"Authorization": "bearer s3cret"})]:
            compare(f"token {name}", ds, ids, "GET", "/recovery", None, h)
            compare(f"token {name}, no route", ds, ids, "GET", "/nope", None, h)
            compare(f"token {name}, health", ds, ids, "GET", "/health", None, {**h, "Host": "evil.example"})
        compare("a large body without the token", ds, ids, "POST", "/jobs", b" " * 5_000_000, SPEC)
    finally:
        for d in ds:
            d.close()
    print(f"{same} same, {known} refused in other words, {differ} differ")
    sys.exit(differ > 0)


def check(name, got):
    global same, differ, known
    if got[0] == got[1]:
        same += 1
        if VERBOSE:
            print(f"same    {name}: {got[0]}")
        return
    differ += 1
    print(f"DIFFERS {name}")
    a, b = ([g] if isinstance(g, tuple) else g for g in got)
    for x, y in zip(a, b):
        if x != y:
            print(f"  original {x}\n  other    {y}")


main()
