#!/usr/bin/env python3
"""`lb init` end to end, in a fake HOME. `systemctl`, `loginctl` and `ssh` are stand-ins on PATH, so
the real user manager and its loadbearer service are never touched.

    tests/init.py PATH_TO_LB
"""
import json
import os
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

LB = os.path.abspath(sys.argv[1])


def script(d, name, body):
    p = d / name
    p.write_text("#!/bin/sh\n" + body)
    p.chmod(0o755)


def setup(d, systemd):
    """A fake HOME with an ssh config, and a bin dir of stand-ins. `systemd` says whether the fake
    systemctl reaches a user manager."""
    home, bin_ = d / "home", d / "bin"
    (home / ".ssh").mkdir(parents=True)
    bin_.mkdir()
    (home / ".ssh/config").write_text("Host winbox\n  HostName 10.0.0.2\nHost linbox asleep\n")
    log, started = d / "systemctl.log", d / "started"
    script(bin_, "systemctl",
           f"echo \"$*\" >> '{log}'\ncase \"$*\" in\n  *show-environment*) exit {0 if systemd else 1};;\n"
           f"  *is-active*) [ -f '{started}' ] && exit 0; exit 3;;\n  *start*) touch '{started}';;\nesac\nexit 0\n")
    script(bin_, "loginctl", "echo no\n")
    # The OS probe: Windows answers through cmd, Linux through bash.
    script(bin_, "ssh",
           "[ \"$1\" = -V ] && exit 0\nfor a; do last=$host; host=$a; done\ncase \"$last\" in\n"
           "  winbox) echo 'Windows_NT $env:OS; uname -s';;\n  linbox) echo '%OS% :OS'; echo Linux;;\n"
           "  *) exit 255;;\nesac\n")


def lb(d, *args):
    env = {k: v for k, v in os.environ.items() if k not in ("LB_CONFIG", "LB_URL", "LB_TOKEN")}
    env.update(HOME=str(d / "home"), PATH=f"{d}/bin:{env.get('PATH', '')}")
    # Nothing listens on port 9, so the checks never reach a real daemon.
    r = subprocess.run([LB, "--url", "http://127.0.0.1:9", *args], env=env, capture_output=True,
                       text=True, stdin=subprocess.DEVNULL, timeout=60)
    return r.returncode, r.stdout + r.stderr


def eq(got, want, ctx=""):
    assert got == want, f"{got!r} != {want!r}\n{ctx}"


def has(text, part):
    assert part in text, f"no {part!r} in:\n{text}"


def init_writes_config_installs_the_service_and_refuses_to_overwrite(d):
    setup(d, True)
    code, out = lb(d, "--json", "init", "--yes", "--local-name", "here", "--host", "pc=winbox",
                   "--host", "linbox", "--host", "laptop=asleep", "--host", "box=other:windows")
    eq(code, 0, out)
    v = json.loads(out)
    eq([(h["name"], h["os"], h["os_source"]) for h in v["hosts"]], [
        ("here", "linux", "local"),
        ("pc", "windows", "probed"),
        ("linbox", "linux", "probed"),
        ("laptop", "linux", "assumed"),
        ("box", "windows", "flag"),
    ])
    warnings = json.dumps(v["warnings"])
    has(warnings, "could not reach laptop")
    has(warnings, "enable-linger")

    cfg_path = d / "home/.config/loadbearer/config.toml"
    eq(len(tomllib.loads(cfg_path.read_text())["host"]), 5)
    eq(cfg_path.stat().st_mode & 0o777, 0o600)

    unit = (d / "home/.config/systemd/user/loadbearer.service").read_text()
    has(unit, f"\nExecStart={os.path.realpath(LB)} serve\n")
    log = d / "systemctl.log"
    for c in ["--user daemon-reload", "--user enable loadbearer", "--user start loadbearer"]:
        has(log.read_text(), c)
    eq(v["service"]["running"], True)
    eq(v["doctor"]["ok"], False, "the daemon is not really there")

    # A second run keeps the config unless told otherwise.
    before = cfg_path.read_text()
    code, out = lb(d, "init", "--yes")
    eq(code, 78, out)
    has(out, "--force")
    eq(cfg_path.read_text(), before)

    # --keep-config only redoes the service: nothing changed, so no restart.
    code, out = lb(d, "init", "--keep-config")
    eq(code, 0, out)
    has(out, "Kept ")
    assert "restart" not in log.read_text(), log.read_text()
    eq(cfg_path.read_text(), before)

    # --force replaces the config and restarts the running service.
    code, out = lb(d, "init", "--yes", "--force", "--no-local", "--host", "linbox")
    eq(code, 0, out)
    eq(len(tomllib.loads(cfg_path.read_text())["host"]), 1)
    has(log.read_text(), "--user restart loadbearer")
    has(out, "Checks (lb doctor):")


def init_without_systemd_writes_the_config_and_says_how_to_run_the_daemon(d):
    setup(d, False)
    code, out = lb(d, "init", "--yes", "--local-name", "mac")
    eq(code, 0, out)
    has(out, "lb serve")
    assert (d / "home/.config/loadbearer/config.toml").exists()
    assert not (d / "home/.config/systemd").exists()
    calls = (d / "systemctl.log").read_text()
    assert "enable" not in calls, calls


def init_rejects_clashing_names(d):
    setup(d, True)
    code, out = lb(d, "init", "--yes", "--local-name", "pc", "--host", "pc=winbox", "--no-service")
    eq(code, 2, out)
    has(out, 'two hosts are called "pc"')
    assert not (d / "home/.config/loadbearer/config.toml").exists()


failed = 0
for test in [init_writes_config_installs_the_service_and_refuses_to_overwrite,
             init_without_systemd_writes_the_config_and_says_how_to_run_the_daemon,
             init_rejects_clashing_names]:
    with tempfile.TemporaryDirectory() as t:
        try:
            test(Path(t).resolve())
            print("ok  ", test.__name__)
        except Exception as e:
            failed += 1
            print("FAIL", test.__name__, type(e).__name__, e)
print(f"init: {3 - failed} passed, {failed} failed")
sys.exit(failed > 0)
