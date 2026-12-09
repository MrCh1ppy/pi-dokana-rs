#!/usr/bin/env python3
"""Build committed HEAD outside the checkout, then test both real Pi package entries."""

import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile

import run as e2e


def build(root):
    src = root / "src"
    src.mkdir()
    rev = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=e2e.REPO, text=True
    ).strip()
    source = root / "source.tar"
    subprocess.run(["git", "archive", "-o", source, rev], check=True, cwd=e2e.REPO)
    with tarfile.open(source) as archive:
        archive.extractall(src, filter="data")
    stage = root / "tmp"
    stage.mkdir(mode=0o700)
    home = root / "build-home"
    home.mkdir(mode=0o700)
    env = {
        "PATH": os.environ["PATH"],
        "HOME": str(home),
        "CARGO_HOME": os.environ.get("CARGO_HOME", str(Path.home() / ".cargo")),
        "RUSTUP_HOME": os.environ.get("RUSTUP_HOME", str(Path.home() / ".rustup")),
        "npm_config_cache": os.environ.get(
            "npm_config_cache", str(Path.home() / ".npm")
        ),
        "TMPDIR": str(stage),
        "CARGO_NET_OFFLINE": "true",
        "npm_config_offline": "true",
    }
    subprocess.run(["bash", "packaging/pack-linux.sh"], check=True, cwd=src, env=env)
    (archive,) = (src / "target/pi-package").glob("*.tgz")
    with tarfile.open(archive) as tar:
        tar.extractall(root, filter="data")
    pkg = root / "package"
    print(
        f"HEAD={rev}\narchive={archive}\nsha256={hashlib.sha256(archive.read_bytes()).hexdigest()}",
        flush=True,
    )
    assert os.access(pkg / "bin/dokana-engine", os.X_OK)
    assert (pkg / "bin/dokana-engine").read_bytes() == (
        src / "target/x86_64-unknown-linux-gnu/release/dokana-engine"
    ).read_bytes()
    assert json.loads((pkg / "package.json").read_text()) == json.loads(
        (src / "packaging/package.json").read_text()
    )
    assert json.loads((pkg / "package.json").read_text())["pi"]["extensions"] == [
        "./extensions/plugin.ts"
    ]
    assert {p.stem for p in (pkg / "extensions").glob("*.ts")} == set(
        "plugin frontend frontend-tasks frontend-live worker-bridge worker-lifecycle shared live-receipt task-result model-config workspace-tools".split()
    )
    assert {p.stem for p in (pkg / "prompts").glob("*.md")} == {
        "alfred",
        *e2e.SPECIALISTS,
    }
    assert (pkg / "node_modules/smol-toml/package.json").is_file()
    return pkg


def ordinary(binary, pkg, engine):
    gate = e2e.Gate("e2e-job-installed-explorer")

    def reply(request, pid):
        messages, users, tools = e2e.split_messages(request)
        if users[0] == gate.job:
            return gate.reply(request, pid)
        return e2e.frontend_reply(messages, users, tools)

    with e2e.launch(binary, reply, [], engine, plugin=True, package=pkg) as pi:
        try:
            task = pi.submit(gate.job)
            gate.started(pi)
            with e2e.observe(pi) as (rpc, daemon):
                assert Path(f"/proc/{daemon}/exe").resolve() == engine
                e2e.until(
                    "installed worker accepting messages",
                    lambda: rpc("task_status", task_id=task)["accepting_messages"] is True or None,
                    pi.diagnostics,
                )
                gate.release.set()
                pi.delivery(gate.marker, task)
                pi.assistant("e2e foreground consumed result")
                e2e.until(
                    "installed result ACK",
                    lambda: rpc("poll").get("empty") or None,
                    pi.diagnostics,
                )
                assert rpc("task_status", task_id=task)["accepting_messages"] is False
        finally:
            gate.release.set()
    print(
        "PASS installed manifest: ordinary model, thinking, prompt, selected tools, explorer delivery and ACK"
    )


def direct_inspection(binary, pkg, engine):
    def reply(request, pid):
        messages, users, _ = e2e.split_messages(request)
        if messages[-1]["role"] == "tool":
            return "inspection complete"
        name = users[-1]
        if name == "bash":
            params = next(
                t["function"]["parameters"]
                for t in request["tools"]
                if t["function"]["name"] == name
            )
            assert set(params["properties"]) == {"command", "timeout"} and params[
                "required"
            ] == ["command"]
            return e2e.tool("inspect_bash", name, command="cat fixture", timeout=5)
        assert name == "read"
        return e2e.tool("inspect_read", name, path="fixture")

    with e2e.launch(
        binary, reply, [pkg / "extensions/frontend.ts"], engine, package=pkg
    ) as pi:
        (pi.cwd / "fixture").write_text("package evidence")
        for name in ("read", "bash"):
            start = pi.prompt(name)
            event = pi.wait(
                name,
                lambda e: (
                    e.get("type") == "tool_execution_end" and e["toolName"] == name
                ),
                start,
            )
            assert not event["isError"] and "package evidence" in e2e.text(
                event["result"]
            ), event
            pi.settled(start)
    print("PASS packaged Alfred prompt, read and native bash")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--pi",
        default="pi",
        help="Pi 1.8.0 executable (default: resolve pi on PATH without running it)",
    )
    parser.add_argument(
        "--keep", action="store_true", help="retain isolated build and tarball"
    )
    args = parser.parse_args()
    binary = e2e.resolve_pi(args.pi)
    if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "PR_SET_CHILD_SUBREAPER failed")
    root = Path(tempfile.mkdtemp(prefix="dokana-m11-pkg.", dir="/tmp"))
    try:
        pkg = build(root)
        engine = pkg / "bin/dokana-engine"
        ordinary(binary, pkg, engine)
        direct_inspection(binary, pkg, engine)
        e2e.steer_follow_up(binary, engine, package=pkg)
    finally:
        e2e.reap_descendants()
        if not args.keep:
            shutil.rmtree(root)


if __name__ == "__main__":
    main()
