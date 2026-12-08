#!/usr/bin/env python3
"""Kill a real Dokana daemon after a worker wait event is claimed, before delivery."""

import hashlib
import ctypes
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import struct
import sys
from threading import Event, Thread
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run


def scope(cwd, session):
    digest = hashlib.sha256()
    for part in (str(Path(cwd).resolve()).encode(), session.encode()):
        digest.update(struct.pack(">Q", len(part)))
        digest.update(part)
    return digest.hexdigest()


class ClaimWindowProxy:
    """Transparent test-only UDS proxy which kills daemon on a claimed wait reply."""
    def __init__(self, endpoint, database):
        self.path = Path(endpoint["socket"])
        self.backend = Path("/tmp") / f"dkw-{os.getpid()}-{time.time_ns() % 100000000}.sock"
        self.path.rename(self.backend)
        self.database = database
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listener.bind(str(self.path))
        os.chmod(self.path, 0o600)
        self.listener.listen()
        self.stopped = Event()
        self.captured = Event()
        self.failure = None
        self.evidence = None
        self.pid = None
        thread = Thread(target=self.accept, daemon=True)
        thread.start()
        self.thread = thread

    def accept(self):
        while not self.stopped.is_set():
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            Thread(target=self.relay, args=(client,), daemon=True).start()

    def relay(self, client):
        backend = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            backend.connect(str(self.backend))
            peer = struct.Struct("3i")
            self.pid = peer.unpack(backend.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, peer.size))[0]
            methods = {}
            client_file = client.makefile("rb")

            def to_backend():
                try:
                    for line in client_file:
                        try:
                            request = json.loads(line)
                            methods[request.get("id")] = request.get("method")
                        except (ValueError, TypeError):
                            pass
                        backend.sendall(line)
                except OSError:
                    pass

            Thread(target=to_backend, daemon=True).start()
            backend_file_r = backend.makefile("rb")
            for line in backend_file_r:
                try:
                    reply = json.loads(line)
                    result = reply.get("result", {})
                    if methods.get(reply.get("id")) == "wait" and isinstance(result.get("event"), dict):
                        event = result["event"]
                        with sqlite3.connect(self.database, timeout=3) as db:
                            row = db.execute(
                                "SELECT id,task_id,status,result,acked,claimed_by FROM events WHERE id=?",
                                (event["event_id"],),
                            ).fetchone()
                        assert row and row[1] == event["task_id"] and row[2] == event["status"], (row, event)
                        assert row[4] == 0 and row[5], f"not in unacknowledged claimed window: {row}"
                        self.evidence = {
                            "event_id": row[0], "task_id": row[1], "status": row[2],
                            "result": json.loads(row[3]), "acked": bool(row[4]), "claimed_by": row[5],
                        }
                        os.kill(self.pid, signal.SIGKILL)
                        self.captured.set()
                        # Deliberately discard the result frame. SIGKILL has happened
                        # after the database claim and before worker response delivery.
                        return
                except BaseException as exc:
                    self.failure = repr(exc)
                    self.captured.set()
                    return
                client.sendall(line)
        except OSError as exc:
            if not self.stopped.is_set() and not self.captured.is_set():
                self.failure = repr(exc)
        finally:
            client.close()
            backend.close()

    def close(self):
        self.stopped.set()
        self.listener.close()
        try:
            self.path.unlink()
        except FileNotFoundError:
            pass
        try:
            self.backend.unlink()
        except FileNotFoundError:
            pass


def main():
    if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "PR_SET_CHILD_SUBREAPER failed")
    binary = os.environ.get("PI_CLI", "pi")
    engine = Path(os.environ.get("DOKANA_ENGINE", run.REPO / "target/debug/dokana-engine")).resolve()
    binary = str(Path(run.shutil.which(binary) or binary).resolve())
    version = run.subprocess.check_output([binary, "--version"], text=True, timeout=10).strip()
    assert version.startswith("1.8."), version
    if not engine.is_file():
        raise SystemExit(f"engine not found: {engine}")

    parent = "e2e-claim-parent"
    child = run.Gate("e2e-claim-child", "oracle")
    receipt = {}
    parent_pids = []

    def reply(request, pid):
        messages, users, tools = run.split_messages(request)
        if users[0] == child.job:
            return child.reply(request, pid)
        if users[0] != parent:
            return run.frontend_reply(messages, users, tools)
        assert request["model"] == run.role_model("alfred"), request["model"]
        parent_pids.append(pid)
        if len(parent_pids) == 1:
            return run.tool("claim-child", "delegate", role=child.role, prompt=child.job)
        last = messages[-1]
        if len(parent_pids) == 2:
            assert parent_pids[1] == parent_pids[0], parent_pids
            assert "wait" in tools and last.get("tool_call_id") == "claim-child", request
            receipt.update(json.loads(run.text(last)))
            return run.tool("claim-pending", "wait", request_id=receipt["request_id"])
        if len(parent_pids) == 3:
            assert parent_pids[2] == parent_pids[0], parent_pids
            assert child.release.is_set() and "wait" in tools, request
            return run.tool("claim-result", "wait", request_id=receipt["request_id"])
        raise AssertionError(f"unexpected parent model turn {len(parent_pids)}")

    proxy = None
    try:
        with run.launch(binary, reply, [run.FRONTEND], engine) as pi:
            # Install the relay before any worker starts so the worker's persistent
            # authenticated UDS connection necessarily crosses our response barrier.
            with run.observe(pi) as (rpc, _):
                endpoint_text = run.subprocess.check_output(
                    [pi.env["DOKANA_ENGINE"], "serve", "--cwd", str(pi.cwd), "--session", pi.session_id],
                    cwd=pi.cwd, env=pi.env, text=True, timeout=10,
                )
                endpoint = json.loads(endpoint_text)
                db_path = Path(pi.env["XDG_STATE_HOME"]) / "dokana" / scope(pi.cwd, pi.session_id) / "journal.sqlite"
            proxy = ClaimWindowProxy(endpoint, db_path)
            try:
                task = pi.submit(parent)
            except Exception as exc:
                raise AssertionError(f"frontend failed through relay: {exc}; relay={proxy.failure}; {pi.diagnostics()}") from exc
            child.started(pi)
            # Wait for the actual durable parent waiting state and agent_settled.
            def parent_waiting():
                with sqlite3.connect(db_path) as db:
                    row=db.execute("SELECT status FROM tasks WHERE id=?",(task,)).fetchone()
                return row if row and row[0]=="waiting" else None
            run.until("parent worker persisted pending wait", parent_waiting, pi.diagnostics)
            child.release.set()
            assert proxy.captured.wait(2 * run.TIMEOUT), f"claim response window not reached; {proxy.failure}"
            assert proxy.failure is None, proxy.failure
            assert proxy.evidence and proxy.evidence["acked"] is False, proxy.evidence
            proxy_pid = proxy.pid
            proxy_evidence = proxy.evidence
            assert proxy_pid, "proxy did not identify daemon PID"
            pidfd=os.pidfd_open(proxy_pid)
            try:
                assert run.exited(pidfd, 2), "daemon SIGKILL was not observed"
            finally:
                os.close(pidfd)
            parent_fd=os.pidfd_open(parent_pids[0])
            try:
                assert run.exited(parent_fd, 2), "claimed-result parent Pi survived daemon death"
            finally:
                os.close(parent_fd)
            proxy.close()
            proxy = None

            # Reconnect starts a fresh daemon; recovery fences rather than resumes
            # the old Pi generation and leaves the claimed child event queryable.
            with run.observe(pi) as (rpc, new_pid):
                assert new_pid != proxy_pid, (new_pid, proxy_pid)
                parent_row = rpc("task_status", task_id=task)
                assert parent_row["status"] == "needs_review", parent_row
                with sqlite3.connect(f"file:{db_path}?mode=ro", uri=True) as db:
                    generation = db.execute("SELECT generation FROM tasks WHERE id=?", (task,)).fetchone()[0]
                    (payload,) = db.execute("SELECT result FROM events WHERE task_id=? ORDER BY id DESC LIMIT 1", (task,)).fetchone()
                assert generation >= 2, generation
                diagnostic = json.loads(payload)
                matches = [event for event in diagnostic.get("unacknowledged_events", [])
                           if event.get("event_id") == proxy_evidence["event_id"]]
                assert matches, (proxy_evidence, diagnostic)
                event = rpc("poll", anchor=0)["event"]
                assert event["event_id"] == proxy_evidence["event_id"] and event["task_id"] == proxy_evidence["task_id"], event
                assert event["status"] == "completed" and proxy_evidence["result"] in (event["result"], json.loads(json.dumps(event["result"]))), event
                assert matches[0]["claimed_by"] == proxy_evidence["claimed_by"] and matches[0]["acked"] is False
                with sqlite3.connect(db_path) as db:
                    persisted = db.execute("SELECT acked,claimed_by FROM events WHERE id=?", (proxy_evidence["event_id"],)).fetchone()
                assert persisted == (0, proxy_evidence["claimed_by"]), persisted
                assert len(parent_pids) == 3, f"old parent was replayed: {parent_pids}"
    finally:
        if proxy:
            proxy.close()
        child.release.set()
        run.reap_descendants()
    print(f"PASS kill in claimed/unacked wait response window: event {proxy_evidence['event_id']} for task {proxy_evidence['task_id']} retained; interrupted parent is needs_review, not replayed")


if __name__ == "__main__":
    main()
