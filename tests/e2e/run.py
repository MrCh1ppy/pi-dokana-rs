#!/usr/bin/env python3
"""Real Pi 1.8 against a deterministic OpenAI-compatible loopback model (Linux)."""

import argparse
from contextlib import closing, contextmanager
import ctypes
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import select
import shutil
import signal
import socket
import sqlite3
import struct
import subprocess
import tempfile
from threading import Event, Thread
import time


HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
PROVIDER, MODEL = "e2e-local", "scripted"
TIMEOUT = 20
FRONTEND = REPO / "extensions/frontend.ts"
BRIDGE = REPO / "extensions/worker-bridge.ts"
PROC_RACE = (FileNotFoundError, ProcessLookupError, PermissionError)


def until(label, predicate, diagnostics=lambda: "", timeout=TIMEOUT):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = predicate()
        if result is not None:
            return result
        time.sleep(0.02)
    raise AssertionError(f"timed out: {label}\n{diagnostics()}")


def children(pid):
    result = set()
    try:
        for task in Path(f"/proc/{pid}/task").iterdir():
            try:
                result.update(map(int, (task / "children").read_text().split()))
            except PROC_RACE:
                pass
    except PROC_RACE:
        pass
    return result


def descendants():
    pending = list(children(os.getpid()))
    seen = set()
    while pending:
        pid = pending.pop()
        if pid not in seen:
            seen.add(pid)
            pending.extend(children(pid))
            yield pid


def reap_descendants():
    # As a Linux child subreaper, even detached engine/worker descendants are
    # adopted here once their own parent exits. Never kill by process name.
    end = time.monotonic() + 5
    while remaining := children(os.getpid()):
        for pid in remaining:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        while True:
            try:
                if os.waitpid(-1, os.WNOHANG)[0] == 0:
                    break
            except ChildProcessError:
                break
        if time.monotonic() > end:
            raise AssertionError(f"could not clean test descendants: {remaining}")
        time.sleep(0.02)


def text(message):
    content = message.get("content") or ""
    return content if isinstance(content, str) else "".join(p.get("text", "") for p in content)


def model_pid(port):
    # Both ends of the real model request are on loopback. Match the client's
    # socket inode only against descendants of this driver, not other Pi runs.
    sockets = {f"socket:[{fields[9]}]" for line in Path("/proc/net/tcp").read_text().splitlines()[1:]
               if (fields := line.split())[1] == f"0100007F:{port:04X}" and fields[3] == "01"}
    def owner():
        for pid in descendants():
            try:
                for fd in Path(f"/proc/{pid}/fd").iterdir():
                    try:
                        if os.readlink(fd) in sockets:
                            return pid
                    except PROC_RACE:
                        pass
            except PROC_RACE:
                pass
    return until(f"model TCP client port {port} owned by an E2E descendant", owner, timeout=2)


def tool(call_id, name, **args):
    return {"tool_calls": [{"index": 0, "id": call_id, "type": "function",
                             "function": {"name": name, "arguments": json.dumps(args)}}]}


class ProviderError:
    def __init__(self, message):
        self.message = message


@contextmanager
def model_server(reply):
    errors = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            try:
                assert self.path == "/v1/chat/completions", self.path
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                assert request["model"] == MODEL, request["model"]
                answer = reply(request, self.client_address[1])
                if isinstance(answer, ProviderError):
                    body = json.dumps({"error": {"message": answer.message, "type": "invalid_request_error"}}).encode()
                    self.send_response(400)  # Non-retryable provider failure, not a broken test handler.
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if isinstance(answer, list):
                    deltas = [{"role": "assistant"}, *answer]
                else:
                    delta = {"content": answer} if isinstance(answer, str) else answer
                    deltas = [{"role": "assistant", **delta}]
                finish = "tool_calls" if any("tool_calls" in delta for delta in deltas) else "stop"
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                for chunk, reason in [*((d, None) for d in deltas), ({}, finish)]:
                    data = {"id": "completion-e2e", "object": "chat.completion.chunk", "created": 1,
                            "model": MODEL, "choices": [{"index": 0, "delta": chunk, "finish_reason": reason}]}
                    self.wfile.write(f"data: {json.dumps(data)}\n\n".encode())
                self.wfile.write(b"data: [DONE]\n\n")
            except (BrokenPipeError, ConnectionResetError):
                pass  # Expected when a gated request is cancelled or its Pi exits.
            except Exception as exc:
                errors.append(f"{type(exc).__name__}: {exc}")
                self.send_error(500, "loopback script failed")

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/v1", errors
            assert not errors, errors
        finally:
            server.shutdown()
            thread.join()


class Pi:
    def __init__(self, binary, cwd, env, errors, extensions):
        self.errors = errors
        self.events, self.stderr = [], []
        self.seq = 0
        self.proc = subprocess.Popen([
            binary, "--mode", "rpc", "--offline", "--no-extensions", "--no-skills",
            "--no-context-files", "--no-prompt-templates", "--no-themes", "--no-mcp",
            "--no-approve", "--no-builtin-tools", "--model", f"{PROVIDER}/{MODEL}", "--thinking", "off",
            *[arg for ext in extensions for arg in ("-e", ext)],
        ], cwd=cwd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        for stream, consume in [(self.proc.stdout, self.on_line), (self.proc.stderr, self.stderr.append)]:
            Thread(target=self.read_lines, args=(stream, consume), daemon=True).start()

    @staticmethod
    def read_lines(stream, consume):
        with stream:
            for line in stream:
                consume(line)

    def on_line(self, line):
        try:
            self.events.append(json.loads(line))
        except json.JSONDecodeError:
            self.stderr.append(f"non-NDJSON stdout: {line}")

    def diagnostics(self):
        return (f"Pi exit={self.proc.poll()}\n{''.join(self.stderr[-30:])}"
                f"\nmodel errors: {self.errors}\nlast Pi events: {json.dumps(self.events[-8:])}")

    def wait(self, label, match, start=0, timeout=TIMEOUT):
        def scan():
            for event in self.events[start:]:
                if match(event):
                    return event
            assert not self.errors and self.proc.poll() is None, self.diagnostics()
        return until(label, scan, self.diagnostics, timeout)

    def rpc(self, command, **params):
        self.seq += 1
        request_id = str(self.seq)
        start = len(self.events)
        self.proc.stdin.write(json.dumps({"id": request_id, "type": command, **params}) + "\n")
        self.proc.stdin.flush()
        event = self.wait(command, lambda e: e.get("type") == "response" and e.get("id") == request_id, start)
        assert event["success"], event
        return event.get("data")

    def assistant(self, expected, start=0):
        return self.wait(expected, lambda e: e.get("type") == "message_end" and
                         e["message"].get("role") == "assistant" and text(e["message"]) == expected, start)

    def settled(self, start):
        self.wait("agent settled", lambda e: e.get("type") == "agent_settled", start)

    def prompt(self, message):
        start = len(self.events)
        self.rpc("prompt", message=message)
        return start

    def navigate(self, entry_id):
        assert entry_id
        self.rpc("prompt", message=f"/e2e-navigate {entry_id}")
        snapshot = self.rpc("get_entries")
        parents = {entry["id"]: entry["parentId"] for entry in snapshot["entries"] if "id" in entry}
        leaf = snapshot["leafId"]
        while leaf and leaf != entry_id:
            leaf = parents[leaf]
        assert leaf == entry_id, snapshot

    def leaf(self):
        return self.rpc("get_entries")["leafId"]

    def submit(self, job):
        start = self.prompt(f"e2e-submit {job}")
        event = self.wait(f"delegate receipt for {job}", lambda e: e.get("type") == "tool_execution_end"
                          and e.get("toolName") == "delegate", start)
        assert not event["isError"], event
        self.settled(start)
        return event["result"]["details"]["task_id"]

    def delivery(self, marker, task_id, start=0):
        return self.wait(f"delivery {marker}", lambda e: e.get("type") == "message_end"
                         and e["message"].get("customType") == "dokana:result"
                         and e["message"].get("details", {}).get("task_id") == task_id
                         and marker in text(e["message"]), start)

    def close(self):
        try:
            try:
                self.proc.stdin.close()
            except BrokenPipeError:
                pass
            self.proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=2)
        finally:
            reap_descendants()


@contextmanager
def launch(binary, reply, extensions, engine=None):
    # A long temp path can put a session's hashed UDS path over sun_path's limit.
    with tempfile.TemporaryDirectory(prefix="dk-", dir="/tmp") as temp, model_server(reply) as (url, errors):
        root = Path(temp)
        for d in ("home", "agent", "sessions", "cwd", "tmp", "bin", "r", "s"):
            (root / d).mkdir(mode=0o700)
        (root / "bin/pi").symlink_to(binary)
        env = {"PATH": f"{root / 'bin'}:{os.environ['PATH']}", "HOME": str(root / "home"),
               "TMPDIR": str(root / "tmp"), "XDG_RUNTIME_DIR": str(root / "r"), "XDG_STATE_HOME": str(root / "s"),
               "PI_CODING_AGENT_DIR": str(root / "agent"), "PI_CODING_AGENT_SESSION_DIR": str(root / "sessions"),
               "PI_OFFLINE": "1", "JITI_FS_CACHE": "0", "NO_PROXY": "127.0.0.1,localhost"}
        if engine:
            env["DOKANA_ENGINE"] = str(engine)
            env["DOKANA_PI"] = binary
            env["DOKANA_MODEL"] = f"{PROVIDER}/{MODEL}"
        (root / "agent/models.json").write_text(json.dumps({"providers": {PROVIDER: {
            "baseUrl": url, "api": "openai-completions", "apiKey": "local-placeholder",
            "models": [{"id": MODEL, "name": MODEL, "reasoning": False, "contextWindow": 64000, "maxTokens": 1024}],
        }}}))
        child = Pi(binary, root / "cwd", env, errors, extensions)
        child.cwd, child.env = root / "cwd", env
        try:
            state = child.rpc("get_state")
            assert state["model"]["baseUrl"] == url, state
            assert Path(state["sessionFile"]).is_relative_to(root), state
            child.session_id = state["sessionId"]
            yield child
            assert not child.errors and not any("failed to load extension" in line.lower() or
                                                "extension error" in line.lower() for line in child.stderr), child.diagnostics()
        finally:
            child.close()


def smoke(binary):
    def reply(request, port):
        messages = request["messages"]
        assert text(next(m for m in messages if m["role"] == "user")) == "e2e smoke"
        assert "e2e_echo" in {t["function"]["name"] for t in request["tools"]}
        assert model_pid(port) == pi.proc.pid
        if text(messages[-1]) in ("smoke left", "smoke right"):
            return "answered " + text(messages[-1])
        if messages[-1]["role"] != "tool":
            return tool("smoke_echo", "e2e_echo", value="loopback tool executed")
        assert messages[-1]["tool_call_id"] == "smoke_echo", messages[-1]
        assert text(messages[-1]) == "loopback tool executed", messages[-1]
        return "loopback smoke passed"

    with launch(binary, reply, [HERE / "probe.ts"]) as pi:
        start = pi.prompt("e2e smoke")
        pi.assistant("loopback smoke passed", start)
        pi.settled(start)
        seed = pi.leaf()
        start = pi.prompt("smoke left")
        pi.assistant("answered smoke left", start)
        pi.settled(start)
        left = pi.leaf()
        pi.navigate(seed)
        start = pi.prompt("smoke right")
        pi.assistant("answered smoke right", start)
        pi.settled(start)
        assert pi.leaf() != left
        pi.navigate(left)
        messages = [text(m) for m in pi.rpc("get_messages")["messages"]]
        assert "answered smoke left" in messages and "answered smoke right" not in messages, messages
    print("PASS Pi 1.8 RPC + loopback SSE + real extension tool round trip + same-session navigation")


@contextmanager
def observe(pi):
    # `serve` discovers the original frontend scope, restarting it if necessary.
    out = subprocess.check_output([pi.env["DOKANA_ENGINE"], "serve", "--cwd", pi.cwd,
                                   "--session", pi.session_id], cwd=pi.cwd, env=pi.env, text=True, timeout=10)
    endpoint = json.loads(out)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(4)
        sock.connect(endpoint["socket"])
        peer = struct.Struct("3i")
        daemon_pid, _, _ = peer.unpack(sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, peer.size))
        with sock.makefile("rwb") as stream:
            seq = 0

            def rpc(method, *, error=None, **params):
                nonlocal seq
                seq += 1
                if method == "task_status" and "task_id" in params and "anchors" not in params:
                    with journal(pi) as db:
                        row = db.execute("SELECT anchor FROM tasks WHERE id=?", (params["task_id"],)).fetchone()
                    params["anchors"] = [row[0]] if row and row[0] else []
                stream.write(json.dumps({"jsonrpc": "2.0", "id": seq, "method": method, "params": params}).encode() + b"\n")
                stream.flush()
                envelope = json.loads(stream.readline())
                assert envelope.get("jsonrpc") == "2.0" and envelope.get("id") == seq, envelope
                if error is not None:
                    assert "result" not in envelope and envelope.get("error") == {"code": -32000, "message": error}, envelope
                    return envelope["error"]
                assert "result" in envelope and "error" not in envelope, envelope
                return envelope["result"]

            assert rpc("hello", role="frontend", token=endpoint["token"])["ok"] is True
            yield rpc, daemon_pid


class Gate:
    def __init__(self, job):
        self.job = job
        self.marker = f"e2e-result-{job}"
        self.pid = None
        self.release = Event()

    def reply(self, port):
        assert self.pid is None, f"duplicate worker prompt: {self.job}"
        self.pid = model_pid(port)
        assert self.release.wait(2 * TIMEOUT), f"gate not released: {self.job}"
        return self.marker

    def started(self, pi):
        pi.wait(f"worker {self.job} on model socket", lambda _: self.pid is not None)
        assert self.pid != pi.proc.pid, f"job {self.job} ran inside frontend Pi"
        return self.pid


def split_messages(request):
    messages = request["messages"]
    users = [text(m) for m in messages if m["role"] == "user"]
    tools = {t["function"]["name"] for t in request.get("tools", [])}
    assert users, messages
    return messages, users, tools


def frontend_reply(messages, users, tools):
    latest = users[-1]
    if messages[-1]["role"] == "tool":
        return "e2e frontend tool finished"
    if latest.startswith("e2e-submit "):
        assert "delegate" in tools, tools
        job = latest.split()[1]
        return tool(f"e2e_{job}", "delegate", prompt=job)
    if latest.startswith("e2e-control "):
        return f"answered {latest}"
    if "e2e-result-" in latest:
        return "e2e foreground consumed result"
    raise AssertionError(f"unexpected foreground prompt: {latest}")


def journal(pi):
    (path,) = Path(pi.env["XDG_STATE_HOME"]).glob("dokana/*/journal.sqlite")
    return closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True))


def completed(pi, rpc, task, marker):
    def check():
        with journal(pi) as db:
            status, anchor = db.execute("SELECT status,anchor FROM tasks WHERE id=?", (task,)).fetchone()
        if status in ("queued", "running", "waiting", "waiting_child", "resuming"):
            assert not pi.errors, pi.diagnostics()
            return None
        assert status == "completed", status
        if anchor:
            row = rpc("task_status", task_id=task)
            assert row["task_id"] == task and row["status"] == "completed", row
            assert row["created_at"] > 0 and row["elapsed_secs"] >= 0, row
            assert row["active_children"] == 0 and row["waiting_on"] is None, row
        with journal(pi) as db:
            (payload,) = db.execute("SELECT result FROM events WHERE task_id=?", (task,)).fetchone()
        assert json.loads(payload) == marker, payload
        return {"task_id": task, "status": status}
    return until(f"task {task} completed with {marker}", check, pi.diagnostics)


def result_frames(binary, engine):
    expected = "Final report: check A passed.\nCheck B passed."
    rejected = "E2E provider rejected the worker prompt"
    replies = {
        "e2e-job-frame-text": [{"content": part} for part in expected.splitlines(keepends=True)],
        "e2e-job-frame-error": ProviderError(rejected),
        "e2e-job-frame-empty": [],  # Role + stop + [DONE], no text deltas at all.
    }
    worker_pids = {}

    def reply(request, port):
        messages, users, tools = split_messages(request)
        if users[0] in replies:
            job = users[0]
            assert job not in worker_pids, f"unexpected extra model request for {job}"
            worker_pids[job] = model_pid(port)
            assert worker_pids[job] != pi.proc.pid
            return replies[job]
        if users[-1].startswith("Task ") and messages[-1]["role"] == "user":
            return "e2e foreground saw terminal delivery"
        return frontend_reply(messages, users, tools)

    def last_worker_message(pi, job):
        for path in Path(pi.env["PI_CODING_AGENT_SESSION_DIR"]).rglob("*.jsonl"):
            try:
                messages = [json.loads(line).get("message", {}) for line in path.read_text().splitlines()]
            except json.JSONDecodeError:
                continue  # A Pi process can still be appending a line.
            if any(msg.get("role") == "user" and text(msg) == job for msg in messages):
                return next((msg for msg in reversed(messages) if msg.get("role") == "assistant"), None)

    violations = []
    with launch(binary, reply, [FRONTEND], engine) as pi:
        for job in replies:
            start = len(pi.events)
            task = pi.submit(job)
            with observe(pi) as (rpc, _):
                message = pi.wait(f"terminal delivery for {job}", lambda e: e.get("type") == "message_end"
                                  and e["message"].get("customType") == "dokana:result"
                                  and e["message"].get("details", {}).get("task_id") == task, start)["message"]
                row = rpc("task_status", task_id=task)
                if job.endswith("-text"):
                    error = rpc("task_status", task_id=task, include_result=True,
                                error="task_status does not support include_result")
                    print(f"task_status RPC include_result=true: {error}")
                until(f"foreground acked {job}", lambda: True if rpc("poll") == {"empty": True} else None,
                      pi.diagnostics)
            worker = until(f"persisted Pi assistant message for {job}", lambda: last_worker_message(pi, job),
                           pi.diagnostics)
            details = message["details"]
            header, _, body = text(message).partition("\n")
            print(f"{job}: Pi stopReason={worker.get('stopReason')!r} content={worker.get('content')!r} "
                  f"errorMessage={worker.get('errorMessage')!r}; task_status={row!r}; "
                  f"foreground body={body!r}", flush=True)
            try:
                assert not {"result", "anchor", "generation", "unawaited"} & row.keys(), row
                assert details["task_id"] == task and isinstance(details["event_id"], int), details
                assert header == f"Task {task} {details['status']}:", message
                if job.endswith("-text"):
                    assert worker["stopReason"] == "stop" and any(p["type"] == "text" for p in worker["content"]), worker
                    assert text(worker) == expected, worker
                    assert row["task_id"] == task and row["status"] == "completed", row
                    assert row["created_at"] > 0 and row["elapsed_secs"] >= 0, row
                    assert row["active_children"] == 0 and row["waiting_on"] is None, row
                    assert details["status"] == "completed" and details["result"] == expected, details
                    assert body == expected, f"foreground did not show the final text verbatim: {body!r}"
                else:
                    assert worker["content"] == [], worker
                    assert row["task_id"] == task and row["status"] == "needs_review", row
                    diagnostic = row["diagnostic"]
                    assert diagnostic["reason"] == "Task needs review; see the terminal event for details", row
                    assert set(diagnostic) <= {"reason", "unacknowledged_events", "more_unacknowledged_events"}, row
                    for event in diagnostic.get("unacknowledged_events", []):
                        assert set(event) == {"event_id", "status", "acked"} and event["acked"] is False, event
                    assert details["status"] == "needs_review", details
                    full = details["result"]
                    assert json.loads(body) == full, message
                    assert full["task_id"] == task and full["worker_pid"] == worker_pids[job], full
                    assert full["generation"] == 1 and full["process_exit_code"] == 0, full
                    assert full["stop_reason"] == worker["stopReason"] and full["content_types"] == [], full
                    if job.endswith("-error"):
                        assert worker["stopReason"] == "error" and rejected in worker["errorMessage"], worker
                        assert full["reason"] == "Pi reported a provider/model error", full
                        assert full["error"] == worker["errorMessage"], full
                    else:
                        assert worker["stopReason"] == "stop" and not worker.get("errorMessage"), worker
                        assert full["reason"] == "Pi settled without final assistant text" and full["error"] is None, full
            except (AssertionError, ValueError) as exc:
                violations.append(f"{job}: {exc}")
    assert not violations, "\n".join(["result-frame regression:", *violations])
    print("PASS real Pi final text and full error delivery checked independently of lightweight task_status")


def concurrent(binary, engine):
    a, b = Gate("e2e-job-a"), Gate("e2e-job-b")

    def reply(request, port):
        messages, users, tools = split_messages(request)
        for gate in (a, b):
            if users[0] == gate.job:
                return gate.reply(port)
        return frontend_reply(messages, users, tools)

    with launch(binary, reply, [FRONTEND], engine) as pi:
        try:
            a_id = pi.submit(a.job)
            a_pid = a.started(pi)
            b_id = pi.submit(b.job)
            b_pid = b.started(pi)  # A cannot finish until B enters the model independently.
            assert a_id != b_id and a_pid != b_pid, (a_id, b_id, a_pid, b_pid)
            with observe(pi) as (rpc, _):
                b.release.set()
                completed(pi, rpc, b_id, b.marker)
                assert rpc("task_status", task_id=a_id)["status"] == "running"
                a.release.set()
                completed(pi, rpc, a_id, a.marker)
        finally:
            a.release.set()
            b.release.set()
    print(f"PASS concurrent real workers ({a_pid} and {b_pid}); B completed while A blocked")


def hot_wait(binary, engine):
    parent = "e2e-job-parent"
    child = Gate("e2e-job-child AWS_SECRET_ACCESS_KEY=viewer-env-secret Authorization: Bearer viewer-secret https://user:pass@example.test/?api_key=viewer-url-secret")
    parent_result = "e2e-result-parent"
    parent_pids = []
    receipt = {}
    viewer_endpoint = {}
    viewer_grant = {}

    def reply(request, port):
        messages, users, tools = split_messages(request)
        if users[0] == child.job:
            return child.reply(port)
        if users[0] != parent:
            return frontend_reply(messages, users, tools)
        pid = model_pid(port)
        parent_pids.append(pid)
        if len(parent_pids) == 1:
            assert users == [parent] and "delegate" in tools, request
            with journal(pi) as db:
                row = db.execute("SELECT anchor FROM tasks WHERE prompt=? ORDER BY rowid DESC LIMIT 1", (parent,)).fetchone()
            assert row and row[0], "parent branch anchor missing before its first worker prompt"
            anchor = row[0]
            viewer_endpoint.update(json.loads(subprocess.check_output(
                [pi.env["DOKANA_ENGINE"], "serve", "--cwd", pi.cwd, "--session", pi.session_id],
                cwd=pi.cwd, env=pi.env, text=True, timeout=10)))
            with observe(pi) as (rpc, _):
                viewer_grant.update(rpc("viewer_scope", anchors=[anchor]))
                viewer_grant["anchor"] = anchor
            return tool("e2e_child", "delegate", prompt=child.job)
        assert pid == parent_pids[0], f"parent did not stay hot: {parent_pids}"
        last = messages[-1]
        if len(parent_pids) == 2:
            assert users == [parent] and "wait" in tools, request
            assert last.get("tool_call_id") == "e2e_child", last
            receipt.update(json.loads(text(last)))
            assert receipt["task_id"] and receipt["request_id"], receipt
            return tool("e2e_wait_pending", "wait", request_id=receipt["request_id"])
        assert child.release.is_set(), "parent resumed before the child was released"
        if len(parent_pids) == 3:
            assert len(users) > 1 and last["role"] == "user", ("expected a new Pi prompt to wake parent", messages)
            return tool("e2e_wait_ready", "wait", request_id=receipt["request_id"])
        assert len(parent_pids) == 4 and last.get("tool_call_id") == "e2e_wait_ready", last
        event = json.loads(text(last))
        assert event["task_id"] == receipt["task_id"] and event["status"] == "completed", event
        assert event["result"] == child.marker, event
        return parent_result

    def pending_wait(pi):
        # Observe the real worker transcript before opening the child's gate. A
        # model request for `wait` alone doesn't prove that Pi executed it.
        for file in Path(pi.env["PI_CODING_AGENT_SESSION_DIR"]).rglob("*.jsonl"):
            for line in file.read_text().splitlines():
                try:
                    msg = json.loads(line).get("message", {})
                except json.JSONDecodeError:
                    continue  # Pi may still be appending the last line.
                if msg.get("role") == "toolResult" and msg.get("toolCallId") == "e2e_wait_pending":
                    assert msg.get("toolName") == "wait" and not msg.get("isError"), msg
                    body = json.loads(text(msg))
                    assert body.get("waiting") is True and body.get("terminate") is True, msg
                    return msg

    with launch(binary, reply, [FRONTEND], engine) as pi:
        try:
            parent_id = pi.submit(parent)
            child_pid = child.started(pi)
            until("worker wait returned waiting + terminate", lambda: pending_wait(pi), pi.diagnostics)
            assert len(parent_pids) == 2 and parent_pids[0] not in (child_pid, pi.proc.pid), parent_pids
            assert Path(f"/proc/{parent_pids[0]}").exists(), "parent exited while waiting for child"
            with observe(pi) as (rpc, _):
                waiting_row = rpc("task_status", task_id=parent_id)
                assert waiting_row["status"] == "waiting" and waiting_row["active_children"] == 1, waiting_row
                assert waiting_row["created_at"] > 0 and waiting_row["elapsed_secs"] >= 0, waiting_row
                assert waiting_row["waiting_on"] == receipt["request_id"], waiting_row
                assert viewer_grant["expires_in"] == 600 and viewer_grant["token"], viewer_grant
                viewer = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                viewer.settimeout(5)
                viewer.connect(viewer_endpoint["socket"])
                peer = viewer.makefile("rwb")
                peer.write(json.dumps({"jsonrpc":"2.0","id":1,"method":"hello",
                                       "params":{"role":"viewer","token":viewer_grant["token"]}}).encode()+b"\n")
                peer.flush()
                assert json.loads(peer.readline())["result"]["ok"] is True
                with tempfile.TemporaryDirectory(prefix="dokana-viewer-e2e-") as credential_dir:
                    os.chmod(credential_dir, 0o700)
                    credential_file = Path(credential_dir) / "scope"
                    credential_file.write_text(viewer_grant["token"])
                    credential_file.chmod(0o600)
                    watch_env = {key: value for key, value in pi.env.items()
                                 if key not in ("DOKANA_TOKEN", "DOKANA_SOCKET")}
                    watch = subprocess.Popen(
                        [pi.env["DOKANA_ENGINE"], "watch", "--cwd", pi.cwd, "--session", pi.session_id,
                         "--viewer-credential-file", str(credential_file)],
                        cwd=pi.cwd, env=watch_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                    until("watch consumes its short-lived credential file", lambda: True if not credential_file.exists() else None)
                    command_line = Path(f"/proc/{watch.pid}/cmdline").read_bytes()
                    environment = Path(f"/proc/{watch.pid}/environ").read_bytes()
                    assert viewer_grant["token"].encode() not in command_line + environment
                    displayed = ""
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline and "delegated" not in displayed:
                        ready, _, _ = select.select([watch.stdout], [], [], 0.2)
                        if ready:
                            displayed += os.read(watch.stdout.fileno(), 4096).decode(errors="replace")
                    print("watch credential-file display:", displayed.strip())
                    assert "delegated" in displayed and "子任务已委派" in displayed, displayed
                    assert "Authorization" not in displayed and "viewer-secret" not in displayed, displayed
                    assert "viewer-env-secret" not in displayed and "viewer-url-secret" not in displayed, displayed
                peer.write(json.dumps({"jsonrpc":"2.0","id":2,"method":"observe",
                                       "params":{"cursor":0,"anchors":["forged-sibling"]}}).encode()+b"\n")
                peer.flush()
                initial_page = json.loads(peer.readline())["result"]
                assert initial_page["snapshot"] is not None
                cursor = initial_page["next_cursor"]
                peer.write(json.dumps({"jsonrpc":"2.0","id":3,"method":"viewer_wait",
                                       "params":{"cursor":cursor,"token":viewer_grant["token"],"timeout_ms":10000}}).encode()+b"\n")
                peer.flush()
                child.release.set()
                completed(pi, rpc, parent_id, parent_result)
                completed_row = rpc("task_status", task_id=parent_id)
                assert completed_row["active_children"] == 0 and completed_row["waiting_on"] is None, completed_row
                notification = json.loads(peer.readline())
                assert notification.get("result", {}).get("changed") is True, notification
                peer.write(json.dumps({"jsonrpc":"2.0","id":4,"method":"observe",
                                       "params":{"cursor":cursor}}).encode()+b"\n")
                peer.flush()
                events = json.loads(peer.readline())["result"]["events"]
                all_events = initial_page["events"] + events
                kinds = [event["type"] for event in all_events]
                assert "delegated" in kinds and "running" in kinds and "waiting" in kinds and "resumed" in kinds and "terminal" in kinds, events
                assert all(event["root_id"] == parent_id for event in all_events), all_events
                child_events = [event for event in all_events if event["task_id"] != parent_id]
                assert any(event["type"] == "delegated" for event in child_events), events
                assert any(event["type"] == "running" for event in child_events), events
                tool_starts = [event for event in all_events if event["type"] == "tool_started"]
                tool_ends = [event for event in all_events if event["type"] in ("tool_finished", "tool_failed")]
                assert tool_starts and tool_ends, events
                matched_calls = {event["call_id"] for event in tool_starts} & {event["call_id"] for event in tool_ends}
                assert matched_calls, events
                assert all(event["duration_ms"] is not None and event["duration_ms"] >= 0 for event in tool_ends), events
                assert all(event["payload"] in ("读取文件", "写入文件", "编辑文件", "执行命令", "搜索工作区", "等待子任务", "查询任务状态", "取消任务", "接收任务事件", "确认任务事件", "其他工具") for event in tool_starts + tool_ends), events
                assert any(event["type"] == "delegated" and event["payload"] == child.job for event in child_events), child_events
                assert any(event["type"] == "waiting" and event["wait_target"] == receipt["task_id"] for event in all_events), all_events
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline and "terminal" not in displayed:
                    ready, _, _ = select.select([watch.stdout], [], [], 0.2)
                    if ready:
                        displayed += os.read(watch.stdout.fileno(), 4096).decode(errors="replace")
                assert "resumed" in displayed and "terminal" in displayed, displayed
                assert "tool_started" in displayed and "tool_finished" in displayed, displayed
                assert "Authorization" not in displayed and "viewer-secret" not in displayed, displayed
                assert "viewer-env-secret" not in displayed and "viewer-url-secret" not in displayed, displayed
                watch.kill()
                watch.wait(timeout=5)
                print("watch lifecycle display tail:", displayed.strip().splitlines()[-4:])
                peer.write(json.dumps({"jsonrpc":"2.0","id":5,"method":"delegate",
                                       "params":{"request_id":"viewer-write","prompt":"no","anchor":viewer_grant["anchor"]}}).encode()+b"\n")
                peer.flush()
                rejected = json.loads(peer.readline())
                assert "error" in rejected, rejected
                replacement = rpc("viewer_scope", anchors=["sibling-branch"])
                replacement_viewer = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                replacement_viewer.settimeout(5)
                replacement_viewer.connect(viewer_endpoint["socket"])
                replacement_peer = replacement_viewer.makefile("rwb")
                replacement_peer.write(json.dumps({"jsonrpc":"2.0","id":1,"method":"hello",
                                                    "params":{"role":"viewer","token":replacement["token"]}}).encode()+b"\n")
                replacement_peer.flush()
                assert json.loads(replacement_peer.readline())["result"]["ok"] is True
                replacement_peer.write(json.dumps({"jsonrpc":"2.0","id":2,"method":"observe",
                                                   "params":{"cursor":0,"anchors":[viewer_grant["anchor"]]}}).encode()+b"\n")
                replacement_peer.flush()
                replacement_page = json.loads(replacement_peer.readline())["result"]
                assert replacement_page["events"] == [] and replacement_page["snapshot"] == [], replacement_page
                peer.write(json.dumps({"jsonrpc":"2.0","id":5,"method":"observe",
                                       "params":{"cursor":0}}).encode()+b"\n")
                peer.flush()
                assert "error" in json.loads(peer.readline()), "branch replacement did not revoke the old viewer"
                cleared = rpc("viewer_scope", anchors=[])
                assert cleared["token"] != replacement["token"]
                replacement_peer.close(); replacement_viewer.close()
                peer.close(); viewer.close()
            assert len(parent_pids) == 4, parent_pids
        finally:
            child.release.set()
    with tempfile.TemporaryDirectory(prefix="dokana-no-daemon-e2e-") as isolated_cwd:
        with tempfile.TemporaryDirectory(prefix="dokana-no-daemon-credential-") as credential_dir:
            os.chmod(credential_dir, 0o700)
            credential_file = Path(credential_dir) / "scope"
            credential_file.write_text("one-time-invalid-token")
            credential_file.chmod(0o600)
            result = subprocess.run(
                [str(engine), "watch", "--cwd", isolated_cwd, "--session", "no-daemon",
                 "--viewer-credential-file", str(credential_file)],
                text=True, capture_output=True, timeout=5)
            assert result.returncode != 0 and "engine is not running" in result.stderr, result
            assert not credential_file.exists(), "watch must consume its short-lived credential file"
    print(f"PASS synchronous delegation: child {child_pid} result woke hot parent {parent_pids[0]} with a new prompt")


def two_child_wait(binary, engine):
    parent, result = "e2e-job-two-child-parent", "e2e-result-two-child-parent"
    a, b = Gate("e2e-job-two-child-a"), Gate("e2e-job-two-child-b")
    can_wait_a, can_receive_b = Event(), Event()
    receipts, received, wake, parent_pids = {}, {}, [], []

    def take(last, call_id):
        assert last.get("role") == "tool" and last.get("tool_call_id") == call_id, last
        return json.loads(text(last))

    def take_event(last, call_id, child):
        event = take(last, call_id)
        assert event["task_id"] == receipts[child]["task_id"] and event["status"] == "completed", event
        assert event["result"] == child.marker, event
        received[child] = event["event_id"]

    def reply(request, port):
        messages, users, tools = split_messages(request)
        if users[0] in (a.job, b.job):
            return (a if users[0] == a.job else b).reply(port)
        if users[0] != parent:
            return frontend_reply(messages, users, tools)
        pid = model_pid(port)
        parent_pids.append(pid)
        step, last = len(parent_pids), messages[-1]
        assert pid == parent_pids[0] and {"delegate", "task_status", "wait"} <= tools, (parent_pids, tools)
        if step <= 5:
            assert users == [parent], (step, users)
        if step == 1:
            return tool("two_delegate_a", "delegate", prompt=a.job)
        if step == 2:
            receipts[a] = take(last, "two_delegate_a")
            return tool("two_status_direct", "task_status")
        if step == 3:
            assert last.get("tool_call_id") == "two_status_direct", last
            status = json.loads(text(last))
            assert status["running_count"] == 1 and status["pending_events"] == 0, status
            assert len(status["tasks"]) == 1, status
            row = status["tasks"][0]
            assert row["task_id"] == receipts[a]["task_id"] and row["status"] == "running", row
            assert row["created_at"] > 0 and row["elapsed_secs"] >= 0, row
            return tool("two_delegate_b", "delegate", prompt=b.job)
        if step == 4:
            receipts[b] = take(last, "two_delegate_b")
            assert can_wait_a.wait(2 * TIMEOUT), "A was not observed completed before the first wait"
            return tool("two_wait_a", "wait", request_id=receipts[a]["request_id"])
        if step == 5:
            take_event(last, "two_wait_a", a)
            return tool("two_wait_b_pending", "wait", request_id=receipts[b]["request_id"])
        if step == 6:
            assert b.release.is_set(), "parent woke while B was still gated"
            assert last["role"] == "user" and users == [parent, text(last)] and users[-1] != parent, messages
            wake.append(users[-1])
            assert can_receive_b.wait(2 * TIMEOUT), "B claim was not observed before the resumed wait"
            return tool("two_wait_b_ready", "wait", request_id=receipts[b]["request_id"])
        assert step == 7 and users == [parent, *wake], (step, users)
        take_event(last, "two_wait_b_ready", b)
        return result

    def pending_b(pi):
        for file in Path(pi.env["PI_CODING_AGENT_SESSION_DIR"]).rglob("*.jsonl"):
            for line in file.read_text().splitlines():
                try:
                    msg = json.loads(line).get("message", {})
                except json.JSONDecodeError:
                    continue  # Pi may be appending the last line.
                if msg.get("toolCallId") == "two_wait_b_pending" and msg.get("role") == "toolResult":
                    assert msg.get("toolName") == "wait" and not msg.get("isError"), msg
                    assert json.loads(text(msg)) == {"waiting": True, "terminate": True}, msg
                    return msg

    with launch(binary, reply, [FRONTEND], engine) as pi:
        try:
            parent_id = pi.submit(parent)
            a_pid, b_pid = a.started(pi), b.started(pi)
            pi.wait("both independent delegate receipts", lambda _: b in receipts)
            a_id, b_id = (receipts[child]["task_id"] for child in (a, b))
            a_req, b_req = (receipts[child]["request_id"] for child in (a, b))
            assert len({a_id, b_id, parent_id}) == 3 and a_req != b_req, receipts
            assert len({pi.proc.pid, parent_pids[0], a_pid, b_pid}) == 4, (parent_pids, a_pid, b_pid)
            with observe(pi) as (rpc, _):
                with journal(pi) as db:
                    assert set(db.execute("SELECT id,request_id FROM tasks WHERE owner_worker_id=?", (parent_id,))) == {
                        (a_id, a_req), (b_id, b_req),
                    }, receipts

                    def events():
                        return db.execute("SELECT id,task_id,status,anchor,claimed_by,acked FROM events "
                                          "WHERE task_id IN (?,?) ORDER BY id", (a_id, b_id)).fetchall()

                    a.release.set()
                    completed(pi, rpc, a_id, a.marker)
                    assert db.execute("SELECT status FROM tasks WHERE id=?", (b_id,)).fetchone() == ("running",)
                    (a_row,) = events()
                    assert a_row[1:] == (a_id, "completed", None, None, 0), a_row
                    a_done = (a_row[0], a_id, "completed", None, parent_id, 1)
                    can_wait_a.set()
                    until("B wait tool result persisted as waiting/terminate", lambda: pending_b(pi), pi.diagnostics)
                    until("parent settled waiting for B", lambda: True if db.execute(
                        "SELECT status,wait_request_id,settled FROM tasks WHERE id=?", (parent_id,)
                    ).fetchone() == ("waiting", b_req, 1) else None, pi.diagnostics)
                    assert received == {a: a_row[0]} and len(parent_pids) == 5 and not wake, (received, wake, parent_pids)
                    assert events() == [a_done], events()

                    start = len(pi.events)
                    b.release.set()
                    completed(pi, rpc, b_id, b.marker)
                    pi.wait("new model prompt for B on the original parent", lambda _: bool(wake))
                    saved_a, b_row = events()
                    assert saved_a == a_done and b_row[1:] == (b_id, "completed", None, parent_id, 0), (saved_a, b_row)
                    can_receive_b.set()
                    completed(pi, rpc, parent_id, result)
                    assert events() == [a_done, (*b_row[:-1], 1)], events()
                    assert received == {a: a_row[0], b: b_row[0]}, received
                    pi.delivery(result, parent_id, start)
                    until("all events acked", lambda: True if rpc("poll") == {"empty": True} else None,
                          pi.diagnostics)
                    no_worker_processes(pi)
                    assert len(parent_pids) == 7 and len(wake) == 1, (parent_pids, wake)
        finally:
            a.release.set()
            b.release.set()
            can_wait_a.set()
            can_receive_b.set()
    print(f"PASS two-child wait: parent PID {parent_pids[0]}, A event {a_row[0]} ACK before B wake, "
          f"B event {b_row[0]} ACK after wake; exactly one of each")
    print(f"Observed wake prompt: {wake[0]}")


def branch(binary, engine):
    owner = Gate("e2e-job-branch-owner")
    sibling = Gate("e2e-job-branch-sibling")
    busy_started, busy_release = Event(), Event()

    def reply(request, port):
        messages, users, tools = split_messages(request)
        if users[-1] == "e2e-branch-busy":
            busy_started.set()
            assert busy_release.wait(TIMEOUT), "foreground busy turn was not released"
            return "e2e branch busy turn finished"
        for gate in (owner, sibling):
            if users[0] == gate.job:
                return gate.reply(port)
            if gate.marker in users[-1]:
                assert f"e2e-submit {gate.job}" in users, ("result escaped its branch", users)
        latest = users[-1].split()
        if latest[0] == "e2e-branch-tool" and messages[-1]["role"] != "tool":
            name, args = latest[1], json.loads(" ".join(latest[2:]))
            assert tools == {"delegate", "task_status", "cancel"}, tools
            return tool("e2e_branch_check", name, **args)
        return frontend_reply(messages, users, tools)

    with launch(binary, reply, [FRONTEND, HERE / "probe.ts"], engine) as pi:
        def branch_tool(name, **args):
            start = pi.prompt(f"e2e-branch-tool {name} {json.dumps(args)}")
            event = pi.wait(name, lambda e: e.get("type") == "tool_execution_end" and e.get("toolName") == name, start)
            pi.settled(start)
            return event

        try:
            start = pi.prompt("e2e-control seed")
            pi.assistant("answered e2e-control seed", start)
            pi.settled(start)
            seed = pi.leaf()
            owner_id = pi.submit(owner.job)
            owner.started(pi)
            owner_leaf = pi.leaf()
            pi.navigate(seed)
            sibling_id = pi.submit(sibling.job)
            sibling.started(pi)
            for args in ({"task_id": sibling_id}, {}):
                event = branch_tool("task_status", **args)
                assert not event["isError"], event
                observed = event["result"]["details"]
                if args:
                    assert observed["task_id"] == sibling_id and observed["status"] == "running", observed
                    assert observed["created_at"] > 0 and observed["elapsed_secs"] >= 0, observed
                else:
                    assert observed["running_count"] == 1 and observed["pending_events"] == 0, observed
                    assert len(observed["tasks"]) == 1, observed
                    row = observed["tasks"][0]
                    assert row["task_id"] == sibling_id and row["status"] == "running", row
                    assert row["created_at"] > 0 and row["elapsed_secs"] >= 0, row
                assert json.loads(text(event["result"])) == observed, event
                print(f"task_status frontend {args or 'list'}: {observed}")
            for name in ("task_status", "cancel"):
                event = branch_tool(name, task_id=owner_id)
                assert event["isError"] and "task is not on this branch" in text(event["result"]), event
                print(f"{name} frontend sibling denial: {text(event['result'])}")
            with observe(pi) as (rpc, _):
                start = len(pi.events)
                busy_start = pi.prompt("e2e-branch-busy")
                until("foreground busy model request", lambda: True if busy_started.is_set() else None,
                      pi.diagnostics)
                owner.release.set()
                completed(pi, rpc, owner_id, owner.marker)
                sibling.release.set()
                completed(pi, rpc, sibling_id, sibling.marker)
                with journal(pi) as db:
                    (sibling_anchor,) = db.execute("SELECT anchor FROM tasks WHERE id=?", (sibling_id,)).fetchone()
                pending = rpc("task_status", anchors=[sibling_anchor])
                assert pending["running_count"] == 0 and pending["pending_events"] == 1, pending
                assert len(pending["tasks"]) == 1, pending
                assert pending["tasks"][0]["task_id"] == sibling_id and pending["tasks"][0]["status"] == "completed", pending
                busy_release.set()
                pi.assistant("e2e branch busy turn finished", busy_start)
                pi.settled(busy_start)
                # Seeing the later sibling result proves the delivery loop ran after owner completion.
                sibling_event = pi.delivery(sibling.marker, sibling_id, start)["message"]["details"]
                pi.assistant("e2e foreground consumed result", start)
                pi.settled(start)
                def pending_cleared():
                    row = rpc("task_status", anchors=[sibling_anchor])
                    return row if row.get("pending_events") == 0 else None
                cleared = until("task_status pending event count reaches zero after ACK", pending_cleared,
                               pi.diagnostics)
                assert cleared["running_count"] == 0 and cleared["pending_events"] == 0, cleared
                assert len(cleared["tasks"]) == 1, cleared
                assert cleared["tasks"][0]["task_id"] == sibling_id and cleared["tasks"][0]["status"] == "completed", cleared
                assert all(owner.marker not in text(e.get("message", {})) for e in pi.events[start:]), pi.diagnostics()
                owner_event = rpc("poll")["event"]
                assert owner_event["task_id"] == owner_id, "owner event must remain pending on sibling branch"
                assert owner_event["anchor"] and sibling_event["anchor"] and owner_event["anchor"] != sibling_event["anchor"]
                sibling_leaf = pi.leaf()
                start = len(pi.events)
                pi.navigate(owner_leaf)
                pi.delivery(owner.marker, owner_id, start)
                pi.assistant("e2e foreground consumed result", start)
                pi.settled(start)
                until("frontend acked owner event", lambda: True if rpc("poll").get("empty") else None,
                      pi.diagnostics)
                messages = [text(m) for m in pi.rpc("get_messages")["messages"]]
                assert sum(owner.marker in m for m in messages) == 1, messages
                assert all(sibling.marker not in m for m in messages), messages
                pi.navigate(sibling_leaf)
                messages = [text(m) for m in pi.rpc("get_messages")["messages"]]
                assert all(owner.marker not in m for m in messages), messages
        finally:
            owner.release.set()
            sibling.release.set()
    print("PASS same-session branches: sibling got its own result; owner result withheld, delivered and acknowledged on return")


@contextmanager
def watch_process(pid):
    fd = os.pidfd_open(pid)
    try:
        yield fd
    finally:
        os.close(fd)


def exited(fd, timeout=0):
    poll = select.poll()
    poll.register(fd, select.POLLIN)
    return bool(poll.poll(timeout * 1000))


def no_worker_processes(pi):
    def workers():
        result = []
        for pid in descendants():
            try:
                args = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
                if os.fsencode(BRIDGE) in args:
                    result.append(pid)
            except PROC_RACE:
                pass
        return result

    until("no worker Pi processes before harness cleanup", lambda: True if not workers() else None,
          lambda: f"remaining worker PIDs: {workers()}\n{pi.diagnostics()}")


@contextmanager
def interrupted_worker(binary, engine, name):
    blocked = Gate(f"e2e-job-{name}")
    fresh = "e2e-job-after-restart"

    def reply(request, port):
        messages, users, tools = split_messages(request)
        if users[0] == blocked.job:
            return blocked.reply(port)  # Any second invocation, even after restart, is an error.
        if users[0] == fresh:
            assert model_pid(port) != pi.proc.pid
            return "e2e-result-after-restart"
        latest = users[-1]
        if latest.startswith("e2e-cancel ") and messages[-1]["role"] != "tool":
            assert "cancel" in tools, tools
            return tool("e2e_cancel_active", "cancel", task_id=latest.split()[1])
        if latest.startswith("Task ") and latest.split("\n", 1)[0].split()[-1] in (
                "needs_review:", "cancelled:"):
            return "e2e foreground saw interruption"
        return frontend_reply(messages, users, tools)

    with launch(binary, reply, [FRONTEND], engine) as pi:
        try:
            task = pi.submit(blocked.job)
            worker_pid = blocked.started(pi)
            with watch_process(worker_pid) as fd:
                assert not exited(fd), f"worker {worker_pid} exited before interruption"
                yield pi, task, fd, fresh
        finally:
            blocked.release.set()


def cancel(binary, engine):
    with interrupted_worker(binary, engine, "cancel") as (pi, task, worker, _):
        with observe(pi) as (rpc, _):
            assert rpc("task_status", task_id=task)["status"] == "running"
            start = pi.prompt(f"e2e-cancel {task}")
            receipt = pi.wait("cancel tool result", lambda e: e.get("type") == "tool_execution_end"
                              and e.get("toolName") == "cancel", start)
            assert not receipt["isError"], receipt
            assert exited(worker, TIMEOUT), f"cancel left an active worker Pi\n{pi.diagnostics()}"

            def cancelled():
                row = rpc("task_status", task_id=task)
                if row["status"] == "running":
                    return None  # The daemon can reap Pi before committing its terminal state.
                assert row["status"] in ("cancelled", "needs_review"), row
                return row
            until("cancelled task became terminal", cancelled, pi.diagnostics)
            no_worker_processes(pi)
    print("PASS cancelling a running task through the frontend stopped its worker without a model result")


def recovery(binary, engine):
    with interrupted_worker(binary, engine, "crash") as (pi, task, worker, fresh):
        def generation():
            with journal(pi) as db:
                return db.execute("SELECT generation FROM tasks WHERE id=?", (task,)).fetchone()[0]

        with observe(pi) as (rpc, daemon_pid):
            before = rpc("task_status", task_id=task)
            old_generation = generation()
            with journal(pi) as db:
                (anchor,) = db.execute("SELECT anchor FROM tasks WHERE id=?", (task,)).fetchone()
            old_viewer_token = rpc("viewer_scope", anchors=[anchor])["token"]
            assert before["task_id"] == task and before["status"] == "running" and old_generation > 0, before
            assert before["created_at"] > 0 and before["elapsed_secs"] >= 0, before
            assert daemon_pid != pi.proc.pid and daemon_pid in descendants(), daemon_pid
            with watch_process(daemon_pid) as daemon:
                signal.pidfd_send_signal(daemon, signal.SIGKILL)
                assert exited(daemon, TIMEOUT), f"SIGKILL did not stop daemon {daemon_pid}"
            try:
                os.waitpid(daemon_pid, os.WNOHANG)  # Reap only this daemon if adopted by our subreaper.
            except ChildProcessError:
                pass
        with observe(pi) as (rpc, new_pid):
            assert new_pid != daemon_pid, "reconnect did not find a new daemon"
            endpoint = json.loads(subprocess.check_output(
                [pi.env["DOKANA_ENGINE"], "serve", "--cwd", pi.cwd, "--session", pi.session_id],
                cwd=pi.cwd, env=pi.env, text=True, timeout=10))
            viewer = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            viewer.settimeout(5)
            viewer.connect(endpoint["socket"])
            with viewer.makefile("rwb") as peer:
                peer.write(json.dumps({"jsonrpc":"2.0","id":1,"method":"hello",
                                       "params":{"role":"viewer","token":old_viewer_token}}).encode()+b"\n")
                peer.flush()
                assert "error" in json.loads(peer.readline()), "daemon restart retained the old viewer token"
            viewer.close()
            row = rpc("task_status", task_id=task)
            fenced_generation = old_generation + 1  # Startup invalidates the old worker capability.
            assert row["task_id"] == task and row["status"] == "needs_review", row
            assert row["diagnostic"]["reason"] == "Task needs review; see the terminal event for details", row
            assert set(row["diagnostic"]) <= {"reason", "unacknowledged_events", "more_unacknowledged_events"}, row
            assert generation() == fenced_generation, (before, row)
            assert exited(worker, TIMEOUT), f"daemon crash left an active worker Pi\n{pi.diagnostics()}"
            no_worker_processes(pi)
            # A new job exercises the original frontend's reconnected engine and gives any
            # wrongly replayed job a chance to reach the model before the final checks.
            until("foreground idle after reconnect", lambda: True if not pi.rpc("get_state")["isStreaming"] else None,
                  pi.diagnostics)
            completed(pi, rpc, pi.submit(fresh), "e2e-result-after-restart")
            no_worker_processes(pi)
            after = rpc("task_status", task_id=task)
            assert after["status"] == "needs_review" and generation() == fenced_generation, (row, after)
    print("PASS daemon SIGKILL: original scope recovered as needs_review without replay or a surviving worker")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    scenarios = {"concurrent": concurrent, "hot-wait": hot_wait, "two-child-wait": two_child_wait, "branch": branch,
                 "result-frames": result_frames,
                 "cancel": cancel, "recovery": recovery}
    parser.add_argument("scenario", choices=["smoke", *scenarios, "all"])
    parser.add_argument("--pi", default=os.environ.get("PI_CLI", "pi"))
    parser.add_argument("--engine", type=Path, default=REPO / "target/debug/dokana-engine")
    args = parser.parse_args()
    binary = shutil.which(args.pi)
    if not binary:
        parser.error(f"Pi executable not found: {args.pi}")
    binary = str(Path(binary).resolve())
    version = subprocess.check_output([binary, "--version"], text=True, timeout=10).strip()
    if not version.startswith("1.8."):
        parser.error(f"expected Pi 1.8.x, found {version!r}")
    if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER
        raise OSError(ctypes.get_errno(), "PR_SET_CHILD_SUBREAPER failed")

    def stop(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    if args.scenario in ("smoke", "all"):
        smoke(binary)
    if args.scenario != "smoke":
        engine = args.engine.resolve()
        for path in (engine, FRONTEND, BRIDGE):
            if not path.is_file():
                parser.error(f"integration prerequisite missing: {path}")
        if not os.access(engine, os.X_OK):
            parser.error(f"engine is not executable: {engine}")
        for scenario in (scenarios.values() if args.scenario == "all" else [scenarios[args.scenario]]):
            scenario(binary, engine)


if __name__ == "__main__":
    main()
