#!/usr/bin/env python3
"""`lb restart` end to end: a real `lb serve` in a fake HOME, run by a stand-in `systemctl` on PATH
that stops and starts it the way systemd would. The real user manager and its loadbearer service are
never touched.

    tests/restart.py PATH_TO_LB [PATH_TO_THE_LB_THAT_SERVES]

The daemon listens on LB_TEST_PORT (17831 by default).
"""
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

LB = os.path.abspath(sys.argv[1])
SERVE = os.path.abspath(sys.argv[2]) if len(sys.argv) > 2 else LB
UNIT = Path(__file__).resolve().parent.parent / "deploy/loadbearer.service"
PORT = int(os.environ.get("LB_TEST_PORT", "17831"))
URL = f"http://127.0.0.1:{PORT}"


def script(path, body):
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(0o755)


def api(path, body=None):
    req = urllib.request.Request(URL + path, headers={"content-type": "application/json"},
                                 data=None if body is None else json.dumps(body).encode())
    with urllib.request.urlopen(req, timeout=10) as r:
        return r.read()


def wait_for(what, secs, ok):
    end = time.monotonic() + secs
    while True:
        try:
            if ok():
                return
        except OSError:
            pass
        assert time.monotonic() < end, what
        time.sleep(0.1)


def eq(got, want, ctx=""):
    assert got == want, f"{got!r} != {want!r}\n{ctx}"


def has(text, part):
    assert part in text, f"no {part!r} in:\n{text}"


def env(d, **more):
    e = {k: v for k, v in os.environ.items() if k not in ("LB_CONFIG", "LB_URL", "LB_TOKEN")}
    e.update(HOME=str(d / "home"), **more)
    return e


def restart(d, *flags):
    r = subprocess.run([LB, *flags, "restart"], capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=90,
                       env=env(d, PATH=f"{d}/bin:{os.environ.get('PATH', '')}", LB_CONFIG=str(d / "config.toml")))
    return r.returncode, r.stdout + r.stderr


def restarts(d):
    return sum("restart" in l for l in (d / "systemctl.log").read_text().splitlines())


def setup(d):
    (d / "config.toml").write_text(
        f'listen = "127.0.0.1:{PORT}"\nprobe_interval_secs = 1\nprobe_timeout_secs = 10\nstate_dir = "{d}/state"\n'
        f"[[host]]\nname = \"h\"\nslots = 4\nshell = 'bash -s'\nbase_dir = \"{d}/h\"\nrespect_external_load = false\n")
    (d / "bin").mkdir()
    unit = d / "home/.config/systemd/user/loadbearer.service"
    unit.parent.mkdir(parents=True)
    unit.write_text(UNIT.read_text())
    # `start` and `restart` run `lb serve` in the background, `show` gives its pid as the unit's
    # MainPID. `hook`, if there, runs while no daemon does.
    script(d / "bin/systemctl",
           f"D='{d}'\n" 'echo "$*" >> "$D/systemctl.log"\ncase "$*" in\n'
           '  *show*) cat "$D/mainpid" 2>/dev/null || cat "$D/pid";;\n  *restart*|*start*)\n'
           '    p=$(cat "$D/pid" 2>/dev/null)\n'
           '    if [ -n "$p" ]; then kill "$p"; while kill -0 "$p" 2>/dev/null; do sleep 0.05; done; fi\n'
           '    [ -x "$D/hook" ] && "$D/hook"\n'
           f"    '{SERVE}' serve --config \"$D/config.toml\" >> \"$D/serve.log\" 2>&1 < /dev/null &\n"
           '    echo $! > "$D/pid";;\nesac\nexit 0\n')
    return unit


def pid(d):
    p = d / "pid"
    return p.read_text().strip() if p.exists() else ""


def restart_keeps_running_jobs_and_says_which_it_picked_up(d):
    unit_path = setup(d)
    subprocess.run([d / "bin/systemctl", "--user", "start", "loadbearer"], env=env(d), check=True)
    wait_for("the daemon never answered", 20,
             lambda: all(h["cores"] is not None for h in json.loads(api("/hosts"))))

    # Both jobs wait for `go`. The hook takes `lost` off its host while no daemon runs, so only
    # `kept` is there to pick up.
    wait_go = f"while [ ! -e '{d}/go' ]; do sleep 0.1; done"
    submit = lambda cmd: json.loads(api("/jobs", {"command": cmd}))["id"]
    kept = submit(f"echo before; {wait_go}; echo after")
    lost = submit(f"echo started; {wait_go}")
    for i in (kept, lost):
        wait_for("the job never started", 20, lambda: api(f"/jobs/{i}/log?offset=0"))
    script(d / "hook",
           f"f='{d}/h/run/{lost}.pid'\n"
           'read -r p < "$f" && { kill -9 -- -"$p" || kill -9 "$p"; } 2>/dev/null\nrm -f "$f"\n')

    old_pid = pid(d)
    code, out = restart(d, "--json")
    eq(code, 0, out)
    assert pid(d) != old_pid
    eq(restarts(d), 1)
    v = json.loads(out)
    eq((v["restarted"], v["via"], v["version"]), (True, "systemd", "0.1.0"), out)
    eq({j["id"]: j["state"] for j in v["jobs"]}, {kept: "picked_up", lost: "rerun"}, out)

    # The job that was picked up ends as one attempt.
    (d / "go").touch()
    job = lambda i: json.loads(api(f"/jobs/{i}"))
    done = lambda i: job(i)["finished_at"] is not None
    wait_for("the job never finished", 40, lambda: done(kept))
    eq((job(kept)["state"], job(kept)["attempts"]), ("succeeded", 1))
    log = api(f"/jobs/{kept}/log?offset=0").decode()
    eq(log.count("before"), 1, log)
    has(log, "after")

    # The job that ran again ends too; with nothing running, a restart says so.
    wait_for("the rerun never finished", 40, lambda: done(lost))
    eq((job(lost)["state"], job(lost)["attempts"]), ("succeeded", 2))
    code, out = restart(d)
    eq(code, 0, out)
    has(out, "restarted; no jobs were running")
    eq(restarts(d), 2)

    # A unit from an older lb would kill jobs here: refused, nothing restarted.
    unit = unit_path.read_text()
    unit_path.write_text(unit.replace("KillMode=process", "KillMode=mixed"))
    code, out = restart(d, "--json")
    eq(code, 78, out)
    has(out, "lb init --keep-config")
    unit_path.write_text(unit)

    # A daemon the unit doesn't run (say `lb serve` in a terminal) is left alone, with what to do
    # instead.
    (d / "mainpid").write_text("1\n")
    code, out = restart(d, "--json")
    eq(code, 1, out)
    v = json.loads(out)
    eq((v["restarted"], v["via"]), (False, "manual"), out)
    has(v["fix"], "lb serve")
    eq(restarts(d), 2, "the refused restarts never reached systemctl")


failed = 0
with tempfile.TemporaryDirectory() as t:
    d = Path(t).resolve()
    test = restart_keeps_running_jobs_and_says_which_it_picked_up
    try:
        test(d)
        print("ok  ", test.__name__)
    except Exception as e:
        failed = 1
        print("FAIL", test.__name__, type(e).__name__, e)
        if (d / "serve.log").exists():
            print((d / "serve.log").read_text()[-2000:])
    finally:
        # Let the jobs end, then stop the daemon and wait until it is gone.
        (d / "go").touch()
        if pid(d):
            subprocess.run(["kill", pid(d)], stderr=subprocess.DEVNULL)
            for _ in range(100):
                if subprocess.run(["kill", "-0", pid(d)], stderr=subprocess.DEVNULL).returncode:
                    break
                time.sleep(0.1)
print(f"restart: {1 - failed} passed, {failed} failed")
sys.exit(failed)
