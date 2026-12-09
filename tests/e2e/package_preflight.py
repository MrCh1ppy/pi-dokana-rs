#!/usr/bin/env python3
"""Record package smoke's version/install/RPC launches without executing any Pi."""

import json
import os
from pathlib import Path
import sys
import tempfile
from unittest.mock import patch

import package_smoke as smoke


class ReachedRPC(Exception):
    pass


def main():
    with tempfile.TemporaryDirectory(dir="/tmp") as temp:
        fixture = Path(temp)
        launcher = fixture / "bin/pi"
        cli = fixture / "install/releases/1.8.0/node_modules/.bin/pi"
        for path in (launcher, cli):
            path.parent.mkdir(parents=True)
            path.touch(mode=0o700)
        (fixture / "install/current-version").write_text("1.8.0\n")
        inherited = dict.fromkeys((
            "PI_MANAGED_INSTALL_ROOT", "DOKANA_TOKEN", "DOKANA_SOCKET", "DOKANA_WORKER_ID",
            "DOKANA_GENERATION", "OPENAI_API_KEY", "PI_CONFIG_FILE",
        ), str(fixture / "not-for-pi"))
        calls = []

        def record(argv, *, cwd, env, **kwargs):
            cwd = Path(cwd)
            assert Path(argv[0]) == cli and not (env.keys() & inherited.keys())
            assert cwd.name == "cwd" and cwd.parent.parent == Path("/tmp") and cwd.is_dir()
            for key in ("HOME", "TMPDIR", "PI_CODING_AGENT_DIR", "PI_CODING_AGENT_SESSION_DIR"):
                path = Path(env[key])
                assert path.parent == cwd.parent and path.is_dir()
            assert Path(env["DOKANA_PI"]) == (Path(env["PATH"].split(":")[0]) / "pi").resolve() == cli
            calls.append((argv[1], cwd, dict(env)))
            if argv[1] == "--version":
                return "1.8.0\n"
            if argv[1] == "install":
                settings = cwd / ".pi/settings.json"
                settings.parent.mkdir()
                settings.write_text(json.dumps({"packages": [str(argv[-1])]}))
                return
            assert argv[1] == "--mode"
            raise ReachedRPC

        with (
            patch.dict(os.environ, {**inherited, "PATH": f"{launcher.parent}:{os.environ['PATH']}"}),
            patch.object(sys, "argv", ["package_smoke.py"]),
            patch.object(smoke, "build", return_value=fixture / "package"),
            patch.object(smoke.subprocess, "check_output", side_effect=record),
            patch.object(smoke.subprocess, "run", side_effect=record),
            patch.object(smoke.subprocess, "Popen", side_effect=record),
        ):
            try:
                smoke.main()
            except ReachedRPC:
                pass
        assert [cmd for cmd, _, _ in calls] == ["--version", "install", "--mode"]
        assert all(call[1:] == calls[0][1:] for call in calls)
    print("PASS isolated version/install/RPC: same temporary paths and allowlisted environment; launcher bypassed")


if __name__ == "__main__":
    main()
