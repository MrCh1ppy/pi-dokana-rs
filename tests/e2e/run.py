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
READ_ONLY = ("explorer", "oracle")
WRITABLE = ("low-worker", "medium-worker", "deep-worker", "frontend-worker")
SPECIALISTS = (*READ_ONLY, *WRITABLE)
THINKING = {"alfred": "medium", **dict.fromkeys(READ_ONLY, "low"),
            **dict.fromkeys(WRITABLE, "high")}
READ_TOOLS = {"read", "grep", "find", "ls"}
FRONTEND_TOOLS = {"delegate", "session_status", "task_status", "cancel", "send", "ls", "find_exact", "read", "bash"}
ROLE_TOOLS = {"alfred": {"delegate", "session_status", "wait", "send"},
              **dict.fromkeys(READ_ONLY, READ_TOOLS | {"send"}),
              **dict.fromkeys(WRITABLE, READ_TOOLS | {"bash", "edit", "write", "send"})}
TIMEOUT = 20
FRONTEND = REPO / "extensions/frontend.ts"
PLUGIN = REPO / "extensions/plugin.ts"
BRIDGE = REPO / "extensions/worker-bridge.ts"
PLUGIN_TOOLS = {"read", "bash", "edit", "write", "ls", "e2e_echo", "delegate", "task_status", "cancel"}
PLUGIN_PROMPT = "E2E ordinary Pi system prompt"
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


def process_env(pid):
    return dict(item.split("=", 1) for item in os.fsdecode(Path(f"/proc/{pid}/environ").read_bytes()).split("\0")
                if "=" in item)


def role_model(role):
    return f"{MODEL}-{role}"


def spec(identity):
    return {"identity": identity, "model": f"{PROVIDER}/{role_model(identity)}", "thinking": THINKING[identity]}


def check_role(request, role, *, frontend):
    assert role in THINKING, f"unexpected DOKANA_IDENTITY: {role!r}"
    assert request["model"] == role_model(role), (role, request["model"])
    assert request.get("reasoning_effort") == THINKING[role], (role, request.get("reasoning_effort"))
    tools = {t["function"]["name"] for t in request.get("tools", [])}
    assert tools == (FRONTEND_TOOLS if frontend else ROLE_TOOLS[role]), (role, frontend, tools)


def tool(call_id, name, /, **args):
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
                            "model": request["model"], "choices": [{"index": 0, "delta": chunk, "finish_reason": reason}]}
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
    def __init__(self, binary, cwd, env, errors, extensions, *, plugin=False, discover=False):
        self.errors = errors
        self.events, self.stderr = [], []
        self.seq = 0
        self.proc = subprocess.Popen([
            binary, "--mode", "rpc", "--offline", *([] if discover else ["--no-extensions"]), "--no-skills",
            "--no-context-files", "--no-prompt-templates", "--no-themes", "--no-mcp",
            "--approve" if discover else "--no-approve", "--model", f"{PROVIDER}/{MODEL}",
            *(["--tools", "+read,+ls,-bash,-edit,-write" if discover else "+ls", "--system-prompt", PLUGIN_PROMPT, "--thinking", "high"]
              if plugin else ["--no-builtin-tools", "--thinking", "off"]),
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

    def submit(self, job, task_id=None, *, role="explorer", error=None):
        start = self.prompt(f"e2e-submit {role} {job}" + (f" {task_id}" if task_id else ""))
        event = self.wait(f"delegate receipt for {job}", lambda e: e.get("type") == "tool_execution_end"
                          and e.get("toolName") == "delegate", start)
        self.settled(start)
        if error is not None:
            assert event["isError"] and error in text(event["result"]), event
            return
        assert not event["isError"], event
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


def resolve_pi(executable):
    """Resolve without running Pi; bypass the managed shell launcher's root export."""
    found = shutil.which(str(executable))
    if not found:
        raise FileNotFoundError(f"Pi executable not found: {executable}")
    binary = Path(found).resolve(strict=True)
    install = binary.parent.parent / "install"
    if binary.name == "pi" and (install / "current-version").is_file():
        version = (install / "current-version").read_text().strip()
        if not version or Path(version).name != version or version in (".", ".."):
            raise ValueError("invalid managed Pi version")
        binary = (install / "releases" / version / "node_modules/.bin/pi").resolve(strict=True)
    return str(binary)


@contextmanager
def launch(binary, reply, extensions, engine=None, *, plugin=False, bridge=None, package=None, role_check=check_role):
    def checked_reply(request, port):
        pid = model_pid(port)
        if plugin and pid == child.proc.pid:
            assert request["model"] == MODEL and request.get("reasoning_effort") == "high", request
            assert any(m["role"] in ("system", "developer") and PLUGIN_PROMPT in text(m)
                       for m in request["messages"]), request
            actual = {t["function"]["name"] for t in request["tools"]}
            assert actual == ({"read", "ls", "delegate", "cancel", "task_status"} if package else PLUGIN_TOOLS), actual
        elif engine:
            frontend = pid == child.proc.pid
            role = "alfred" if frontend else process_env(pid).get("DOKANA_IDENTITY")
            role_check(request, role, frontend=frontend)
            if package:
                prompt = (package / 'prompts' / f'{role}.md').read_text().strip()
                assert any(prompt in text(m) for m in request['messages'] if m['role'] in ('system', 'developer')), role
        else:
            assert request["model"] == MODEL, request["model"]
        return reply(request, pid)

    # A long temp path can put a session's hashed UDS path over sun_path's limit.
    with tempfile.TemporaryDirectory(prefix="dk-", dir="/tmp") as temp, model_server(checked_reply) as (url, errors):
        root = Path(temp)
        for d in ("home", "agent", "sessions", "cwd", "tmp", "bin", "r", "s"):
            (root / d).mkdir(mode=0o700)
        (root / "bin/pi").symlink_to(binary)
        env = {"PATH": f"{root / 'bin'}:{os.environ['PATH']}", "HOME": str(root / "home"),
               "TMPDIR": str(root / "tmp"), "XDG_RUNTIME_DIR": str(root / "r"), "XDG_STATE_HOME": str(root / "s"),
               "PI_CODING_AGENT_DIR": str(root / "agent"), "PI_CODING_AGENT_SESSION_DIR": str(root / "sessions"),
               "PI_OFFLINE": "1", "JITI_FS_CACHE": "0", "NO_PROXY": "127.0.0.1,localhost"}
        models = [(MODEL, plugin)]
        if bridge:
            env['DOKANA_WORKER_EXTENSION'] = str(bridge)
        if engine:
            env["DOKANA_ENGINE"] = str(engine)
            env["DOKANA_PI"] = binary
            config = root / "home/.pi/agent/pi-dokana.toml"
            config.parent.mkdir(mode=0o700, parents=True)
            config.write_text("\n".join(f'[agents.{role}]\nmodel = "{PROVIDER}/{role_model(role)}"\n'
                                        f'thinking = "{thinking}"\n' for role, thinking in THINKING.items()
                                        if not (plugin and role == "alfred")))
            models.extend((role_model(role), True) for role in THINKING)
        (root / "agent/models.json").write_text(json.dumps({"providers": {PROVIDER: {
            "baseUrl": url, "api": "openai-completions", "apiKey": "local-placeholder",
            "models": [{"id": model, "name": model, "reasoning": reasoning, "contextWindow": 64000, "maxTokens": 1024}
                       for model, reasoning in models],
        }}}))
        if package:
            assert engine == package / 'bin/dokana-engine'
            env['DOKANA_WORKER_EXTENSION'] = str(package / 'extensions/worker-bridge.ts')
        # Even --version performs managed-install cleanup and opens settings in Pi 1.8.
        version = subprocess.check_output([binary, '--version'], cwd=root/'cwd', env=env,
                                          text=True, timeout=10).strip()
        assert version == '1.8.0' if package else version.startswith('1.8.'), version
        if package:
            settings = root / 'cwd/.pi/settings.json'
            subprocess.run([binary, 'install', '-l', '--approve', package], cwd=root/'cwd', env=env, check=True, timeout=20)
            sources = json.loads(settings.read_text())['packages']
            assert len(sources) == 1 and (settings.parent / sources[0]).resolve() == package, sources
            print(f'Installed {package} via {settings}')
        child = Pi(binary, root / "cwd", env, errors, extensions, plugin=plugin, discover=bool(package and plugin))
        child.cwd, child.env = root / "cwd", env
        try:
            state = child.rpc("get_state")
            assert state["model"]["baseUrl"] == url, state
            if engine:
                assert (state["model"]["provider"], state["model"]["id"], state["thinkingLevel"]) == (
                    (PROVIDER, MODEL, "high") if plugin else (PROVIDER, role_model("alfred"), THINKING["alfred"])
                ), (state, child.diagnostics())
            assert Path(state["sessionFile"]).is_relative_to(root), state
            child.session_id = state["sessionId"]
            yield child
            assert not child.errors and not any("failed to load extension" in line.lower() or
                                                "extension error" in line.lower() for line in child.stderr), child.diagnostics()
        finally:
            child.close()


def smoke(binary):
    def reply(request, pid):
        messages = request["messages"]
        assert text(next(m for m in messages if m["role"] == "user")) == "e2e smoke"
        assert "e2e_echo" in {t["function"]["name"] for t in request["tools"]}
        assert pid == pi.proc.pid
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
def observe(pi, worker=None):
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

            def rpc(method, *, error=None, delivery_status='not_sent', **params):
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
                    expected = {"code": -32000, "message": error}
                    if method in ('steer', 'follow_up'):
                        data = envelope['error']['data']
                        if delivery_status == 'refused':
                            assert data['rpc_id'].startswith('dokana-input-'), envelope
                            expected['data'] = {'delivery_status':'refused', 'task_id': params['task_id'], 'rpc_id':data['rpc_id']}
                        else:
                            expected['data'] = {'delivery_status':'not_sent', 'task_id': params['task_id']}
                    assert "result" not in envelope and envelope.get("error") == expected, envelope
                    return envelope["error"]
                assert "result" in envelope and "error" not in envelope, envelope
                return envelope["result"]

            if worker is None:
                hello = {"kind": "frontend", "token": endpoint["token"]}
            else:
                env = process_env(worker)  # Only an engine-launched worker belonging to this test.
                assert env["DOKANA_SOCKET"] == endpoint["socket"]
                hello = {"kind": "worker", **{key: env[f"DOKANA_{key.upper()}"]
                                             for key in ("token", "worker_id", "generation")}}
            assert rpc("hello", **hello)["ok"] is True
            yield rpc, daemon_pid


def submit_alfred(rpc, job, task_id=None, *, anchors=()):
    # Only legacy worker tests seed Alfred over RPC. The frontend tool must reject this role.
    anchor = f"rpc-{job}"
    reply = rpc("delegate", request_id=anchor, spec=spec("alfred"), prompt=job, anchor=anchor,
                anchors=[*anchors, anchor], **({"task_id": task_id} if task_id else {}))
    return reply["task_id"], anchor


class Gate:
    def __init__(self, job, role="explorer"):
        self.job = job
        self.role = role
        self.marker = f"e2e-result-{job}"
        self.pid = None
        self.release = Event()

    def reply(self, request, pid):
        assert self.pid is None, f"duplicate worker prompt: {self.job}"
        assert request["model"] == role_model(self.role), (self.job, request["model"])
        self.pid = pid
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
        _, role, job, *prior = latest.split()
        return tool(f"e2e_{job}", "delegate", role=role, prompt=job,
                    **({"task_id": prior[0]} if prior else {}))
    if latest.startswith("e2e-control "):
        return f"answered {latest}"
    if "e2e-result-" in latest:
        return "e2e foreground consumed result"
    raise AssertionError(f"unexpected foreground prompt: {latest}")


def journal_path(pi):
    (path,) = Path(pi.env["XDG_STATE_HOME"]).glob("dokana/*/journal.sqlite")
    return path


def journal(pi):
    return closing(sqlite3.connect(f"{journal_path(pi).as_uri()}?mode=ro", uri=True))


def node_path(pi, session_key):
    return journal_path(pi).with_name("nodes") / f"{session_key}.jsonl"


def saved_messages(path):
    entries = map(json.loads, path.read_text().splitlines())
    return [entry["message"] for entry in entries if entry["type"] == "message"]


def completed(pi, rpc, task, marker):
    def check():
        with journal(pi) as db:
            status, anchor, terminal = db.execute("SELECT status,anchor,result FROM tasks WHERE id=?", (task,)).fetchone()
        if status in ("queued", "running", "waiting", "waiting_child", "resuming"):
            assert not pi.errors, pi.diagnostics()
            return None
        assert status == "completed", (task, status, terminal)
        if anchor:
            row = rpc("task_status", task_id=task)
            assert row == {"task_id": task, "status": "completed", "accepting_messages": False}, row
        with journal(pi) as db:
            (payload,) = db.execute("SELECT result FROM events WHERE task_id=?", (task,)).fetchone()
        assert json.loads(payload) == marker, payload
        return {"task_id": task, "status": status}
    return until(f"task {task} completed with {marker}", check, pi.diagnostics)


def saved_tool_result(pi, call_id):
    for path in journal_path(pi).with_name("nodes").glob("*.jsonl"):
        try:
            messages = saved_messages(path)
        except json.JSONDecodeError:
            continue  # Pi may still be appending the last line.
        for msg in messages:
            if msg.get("role") == "toolResult" and msg.get("toolCallId") == call_id:
                return msg


def roles(binary, engine):
    prompts = {f"e2e-assignment-{role}": role for role in SPECIALISTS}
    authorization_error = "method not authorized for this connection or generation"
    tasks = {}
    denied = {
        "self": ("delegate", {"role": "alfred", "prompt": "forbidden recursion"}),
        "removed": ("delegate", {"role": "jester", "prompt": "removed role"}),
        "missing-role": ("delegate", {"prompt": "forbidden role-less assignment"}),
        "wait": ("wait", {}),
    }

    def check_result(last, call_id, *, denied=False):
        assert last.get("tool_call_id") == call_id, last
        msg = until(f"saved Pi tool result {call_id}", lambda: saved_tool_result(pi, call_id), pi.diagnostics)
        assert msg["isError"] is denied, msg

    def reply(request, pid):
        messages, users, tools = split_messages(request)
        last = messages[-1]
        call_id = last.get("tool_call_id")
        if pid == pi.proc.pid:
            assert any(m["role"] == "system" and "# Alfred" in text(m) for m in messages), messages
            if last["role"] == "user" and users[-1].startswith("e2e-deny "):
                case = users[-1].split()[1]
                name, args = denied[case]
                return tool(f"denied_{case}", name, **args)
            return frontend_reply(messages, users, tools)

        role = prompts[users[0]]
        assert request["model"] == role_model(role), (role, request["model"])
        if role == "explorer":
            if call_id is None:
                with observe(pi, worker=pid) as (rpc, _):
                    rpc("wait", task_id=process_env(pid)["DOKANA_WORKER_ID"], error=authorization_error)
                return tool("explorer_write", "write", path=str(denied_file), content="must not be written")
            if call_id == "explorer_write":
                check_result(last, call_id, denied=True)
                return tool("explorer_delegate", "delegate", role="oracle", prompt="forbidden nested assignment")
            if call_id == "explorer_delegate":
                check_result(last, call_id, denied=True)
                return tool("explorer_read", "read", path=str(read_file))
            check_result(last, "explorer_read")
            assert "e2e-readable-fixture" in text(last), last
        if role == "low-worker":
            if call_id is None:
                return tool("low_write", "write", path=str(written_file), content="e2e-writable-fixture\n")
            check_result(last, "low_write")
        return f"e2e-result-{role}"

    with launch(binary, reply, [FRONTEND], engine) as pi:
        read_file, denied_file, written_file = (pi.cwd / name for name in ("read.txt", "denied.txt", "written.txt"))
        read_file.write_text("e2e-readable-fixture\n")
        start = pi.prompt("e2e-control chat")
        pi.assistant("answered e2e-control chat", start)
        pi.settled(start)
        assert not list(Path(pi.env["XDG_STATE_HOME"]).glob("dokana/*")), "chat started the engine"
        for case, (name, _) in denied.items():
            start = pi.prompt(f"e2e-deny {case}")
            event = pi.wait(case, lambda e: e.get("type") == "tool_execution_end" and e.get("toolName") == name,
                            start)
            assert event["isError"], event
            pi.settled(start)
        with observe(pi) as (rpc, _):
            rpc("wait", error=authorization_error)
            for job, role in prompts.items():
                start = len(pi.events)
                tasks[role] = pi.submit(job, role=role)
                event = pi.delivery(f"e2e-result-{role}", tasks[role], start)
                pi.assistant("e2e foreground consumed result", start)
                pi.settled(pi.events.index(event))
            until("role results ACKed", lambda: True if rpc("poll") == {"empty": True} else None, pi.diagnostics)
        assert not denied_file.exists(), denied_file
        assert written_file.read_text() == "e2e-writable-fixture\n"
        with journal(pi) as db:
            actual = {(id_, json.loads(raw)["identity"], owner, status) for id_, raw, owner, status in
                      db.execute("SELECT id,spec,owner_worker_id,status FROM tasks")}
        assert actual == {(task, role, None, "completed") for role, task in tasks.items()}, actual
    print("PASS direct Alfred chat and delegation to six specialists: models, tools, denials, root ownership and delivery")


def workspace_tools(binary, engine):
    def reply(request, pid):
        messages, users, tools = split_messages(request)
        assert pid == pi.proc.pid and tools == FRONTEND_TOOLS, (pid, tools)
        if messages[-1]["role"] != "tool":
            name, args = json.loads(users[-1])
            return tool(f"workspace_call_{len(users)}", name, **args)
        return "workspace check complete"

    with launch(binary, reply, [FRONTEND, HERE / "probe.ts"], engine) as pi:
        def call(tool_name, error=None, **args):
            start = pi.prompt(json.dumps([tool_name, args]))
            event = pi.wait(tool_name, lambda e: e.get("type") == "tool_execution_end" and e.get("toolName") == tool_name, start)
            pi.settled(start)
            assert event["isError"] == (error is not None), event
            if error is not None:
                assert error in text(event["result"]), event
            else:
                return json.loads(text(event["result"]))

        call("e2e_echo", error="Tool e2e_echo not found", value="not allowed")
        for directory in ("a", "a/sub", "b", "Token.txt", "large"):
            (pi.cwd / directory).mkdir()
        for relative in ("root.txt", "a/Token.txt", "b/Token.txt", "a/token.txt", "a/Unique.txt", "b/文件.txt"):
            (pi.cwd / relative).touch()
        os.mkfifo(pi.cwd / "pipe")
        outside = pi.cwd.parent / "outside"
        outside.mkdir()
        (outside / "Outside.txt").touch()
        (pi.cwd / "out-dir").symlink_to(outside, target_is_directory=True)
        (pi.cwd / "out-file.txt").symlink_to(outside / "Outside.txt")
        (pi.cwd / "in-dir").symlink_to(pi.cwd / "a", target_is_directory=True)
        (pi.cwd / "a/nested-link").symlink_to(outside, target_is_directory=True)

        listing = call("ls")
        assert set(listing) == {"file", "dir", "link", "other", "truncated"} and listing["truncated"] is False, listing
        assert listing["file"] == ["root.txt"] and set(listing["dir"]) == {"a", "b", "large", "Token.txt"}, listing
        assert set(listing["link"]) == {"in-dir", "out-dir", "out-file.txt"} and listing["other"] == ["pipe"], listing
        listing = call("ls", path="./a/")
        assert set(listing) == {"file", "dir", "link", "truncated"} and listing["truncated"] is False, listing
        assert set(listing["file"]) == {"a/Token.txt", "a/token.txt", "a/Unique.txt"}, listing
        assert listing["dir"] == ["a/sub"] and listing["link"] == ["a/nested-link"], listing
        assert call("ls", path="a/sub") == {"file": [], "dir": [], "truncated": False}
        assert call("find_exact", name="Token.txt") == {"paths": ["a/Token.txt", "b/Token.txt"], "truncated": False, "limits": []}
        assert call("find_exact", name="token.txt")["paths"] == ["a/token.txt"]
        assert call("find_exact", name="Unique.txt")["paths"] == ["a/Unique.txt"]
        assert call("find_exact", name="文件.txt")["paths"] == ["b/文件.txt"]
        for name in ("TOKEN.txt", "Outside.txt", "out-file.txt", "large"):
            call("find_exact", error="no file with exact basename", name=name)
        for name in ("a/Token.txt", "..", "../Outside.txt", "*.txt", "[T]oken.txt", r"a\Token.txt"):
            call("find_exact", error="basename", name=name)
        for path in ("../outside", "a/../../outside", str(outside), r"a\..\out-dir"):
            call("ls", error="workspace-relative", path=path)
        for path in ("out-dir", "out-dir/missing", "a/nested-link", "in-dir", "out-file.txt"):
            call("ls", error="symlinks are not followed", path=path)
        (pi.cwd / "root.txt").write_bytes(b"one\r\ntwo\n")
        (pi.cwd / "b/文件.txt").write_text("你好\n", encoding="utf-8")
        assert call("read", path="root.txt") == {"path": "root.txt", "text": "one\r\ntwo\n", "truncated": False}
        assert call("read", path="./b/文件.txt") == {"path": "b/文件.txt", "text": "你好\n", "truncated": False}
        assert call("read", path="a/Unique.txt") == {"path": "a/Unique.txt", "text": "", "truncated": False}
        for path in ("../outside/Outside.txt", "a/../root.txt", str(pi.cwd / "root.txt"),
                     r"a\Token.txt", "C:/Token.txt", ".", "root.txt/", "a/\0bad"):
            call("read", error="workspace-relative", path=path)
        for path in ("out-dir/Outside.txt", "a/nested-link/Outside.txt", "in-dir/Unique.txt", "out-file.txt"):
            call("read", error="symlinks are not followed", path=path)
        (pi.cwd / "in-file").symlink_to("root.txt")
        call("read", error="symlinks are not followed", path="in-file")
        for path in ("a", "pipe"):
            call("read", error="not a regular workspace file", path=path)
        call("read", error="cannot open workspace file", path="a/missing")

        binary_file = pi.cwd / "binary"
        for data in (b"a\x00b", b"a\xffb", b"a\xe6"):
            binary_file.write_bytes(data)
            call("read", error="not UTF-8 text", path="binary")
        limit = 16 * 1024
        for data, expected, truncated in ((b"x" * limit, "x" * limit, False),
                                          (b"x" * (limit - 1) + "界".encode() + b"tail", "x" * (limit - 1), True)):
            (pi.cwd / "large/prefix").write_bytes(data)
            assert call("read", path="large/prefix") == {"path": "large/prefix", "text": expected, "truncated": truncated}
        (pi.cwd / "large/prefix").unlink()

        for i in range(101):
            directory = pi.cwd / "large" / str(i)
            directory.mkdir()
            (directory / "Many.txt").touch()
        (pi.cwd / "large/extra.txt").touch()
        listing = call("ls", path="large")
        assert len(listing["file"]) + len(listing["dir"]) == 100 and listing["truncated"], listing
        assert listing["limits"] == ["output limit"], listing
        matches = call("find_exact", name="Many.txt")
        assert len(matches["paths"]) == 100 and matches["truncated"] and matches["limits"] == ["output limit"], matches
        byte_limit = pi.cwd / "byte-limit"
        byte_limit.mkdir()
        for i in range(80):
            (byte_limit / ("x" * 240 + str(i))).touch()
        listing = call("ls", path="byte-limit")
        assert 0 < len(listing["file"]) < 80 and listing["dir"] == [] and listing["truncated"], listing
        assert listing["limits"] == ["output limit"], listing
        assert sum(len(json.dumps(path).encode()) + 1 for path in listing["file"]) <= 16 * 1024, listing
        deep = pi.cwd.joinpath(*(["depth"] * 65))
        deep.mkdir(parents=True)
        (deep / "TooDeep.txt").touch()
        call("find_exact", error="partial search (depth limit)", name="TooDeep.txt")
        call("read", error="path exceeds 64 directory levels", path=(deep / "TooDeep.txt").relative_to(pi.cwd).as_posix())
        assert not list(Path(pi.env["XDG_STATE_HOME"]).glob("dokana/*")), "workspace tools started the engine"
    print("PASS real frontend workspace tools: whitelist, exact results, bounded UTF-8 reads and confinement")


def workspace_bash(binary, engine):
    def reply(request, pid):
        messages, users, tools = split_messages(request)
        assert pid == pi.proc.pid and tools == FRONTEND_TOOLS, (pid, tools)
        definition = next(t["function"] for t in request["tools"] if t["function"]["name"] == "bash")
        params = definition["parameters"]
        assert set(params["properties"]) == {"command", "timeout"}, params
        assert set(params["required"]) == {"command"}, params
        if messages[-1]["role"] != "tool":
            return tool(f"workspace_bash_{len(users)}", "bash", **json.loads(users[-1]))
        return "workspace bash check complete"

    def call(error=None, **args):
        start = pi.prompt(json.dumps(args))
        event = pi.wait("workspace bash", lambda e: e.get("type") == "tool_execution_end" and e.get("toolName") == "bash", start)
        pi.settled(start)
        assert event["isError"] == (error is not None), event
        output = text(event["result"])
        if error is not None:
            assert error in output, event
        else:
            return output

    with launch(binary, reply, [FRONTEND], engine) as pi:
        cwd = pi.cwd
        (cwd / "fixture.txt").write_text("hello\n")
        before = set(cwd.rglob("*"))

        # Pi 1.8's native bash tool: standard command/timeout input and real shell semantics.
        assert call(command="printf 'hello'") == "hello"
        assert call(command="printf '%s:%s' \"$(basename fixture.txt)\" \"$(wc -l < fixture.txt)\"") == "fixture.txt:1"
        assert call(command="pwd") == f"{cwd}\n"
        call(error="timed out", command="sleep 5", timeout=0.1)
        # The removed read-only op form is not part of the native schema.
        call(error="Validation failed for tool", op="stat", path="fixture.txt")
        call(error="Validation failed for tool", op="grep_literal", path="fixture.txt", needle="hello")
        assert set(cwd.rglob("*")) == before, "bash changed workspace entries"
        assert (cwd / "fixture.txt").read_text() == "hello\n"
        assert not list(Path(pi.env["XDG_STATE_HOME"]).glob("dokana/*")), "bash started the engine"
    print("PASS real frontend bash: native command/timeout contract, printf, and no legacy op schema")


def result_frames(binary, engine):
    expected = "Final report: check A passed.\nCheck B passed."
    rejected = "E2E provider rejected the worker prompt"
    replies = {
        "e2e-job-frame-text": [{"content": part} for part in expected.splitlines(keepends=True)],
        "e2e-job-frame-error": ProviderError(rejected),
        "e2e-job-frame-empty": [],  # Role + stop + [DONE], no text deltas at all.
    }
    worker_pids = {}

    def reply(request, pid):
        messages, users, tools = split_messages(request)
        if users[0] in replies:
            job = users[0]
            assert job not in worker_pids, f"unexpected extra model request for {job}"
            worker_pids[job] = pid
            assert pid != pi.proc.pid and request["model"] == role_model("explorer")
            return replies[job]
        if users[-1].startswith("Task ") and messages[-1]["role"] == "user":
            return "e2e foreground saw terminal delivery"
        return frontend_reply(messages, users, tools)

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
            messages = saved_messages(node_path(pi, task))
            assert any(msg["role"] == "user" and text(msg) == job for msg in messages), messages
            worker = next(msg for msg in reversed(messages) if msg["role"] == "assistant")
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
                    assert row == {"task_id": task, "status": "completed", "accepting_messages": False}, row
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

    def reply(request, pid):
        messages, users, tools = split_messages(request)
        for gate in (a, b):
            if users[0] == gate.job:
                return gate.reply(request, pid)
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


def fence_race(binary, engine):
    from concurrent.futures import ThreadPoolExecutor
    first, finish_first, second, finish_second = (Event() for _ in range(4))
    pids = set()
    job, follow, correction = 'e2e-fence-job', 'delayed follow-up', 'new activation correction'
    def reply(request, pid):
        messages, users, tools = split_messages(request)
        if users[0] != job:
            return frontend_reply(messages, users, tools)
        pids.add(pid)
        if users == [job]:
            first.set()
            assert finish_first.wait(TIMEOUT)
            return 'original done'
        if users == [job, follow]:
            second.set()
            assert finish_second.wait(TIMEOUT)
            return 'follow-up done'
        assert users == [job, follow, correction], users
        return 'e2e-result-fence-confirmed'
    with launch(binary, reply, [FRONTEND], engine, bridge=HERE/'fence-bridge.ts') as pi:
        os.mkfifo(pi.cwd/'release-input')
        task = pi.submit(job)
        assert first.wait(TIMEOUT)
        with journal(pi) as db:
            anchor, = db.execute('SELECT anchor FROM tasks WHERE id=?',(task,)).fetchone()
        def send(method, message, **kw):
            with observe(pi) as (rpc, _):
                return rpc(method, task_id=task, message=message, anchors=[anchor], **kw)
        assert send('follow_up','handled once')['disposition']=='handled'
        send('steer','/m1-fixture-command',delivery_status='refused',error='Pi rejected steer: extension commands cannot be queued')
        with ThreadPoolExecutor(1) as pool:
            delayed=pool.submit(send,'follow_up',follow)
            until('real Pi input handler entered',lambda:True if (pi.cwd/'input-started').exists() else None, pi.diagnostics)
            finish_first.set()
            until('Rust reached first fence',lambda:True if (pi.cwd/'sealed-1').exists() else None, pi.diagnostics)
            assert not delayed.done() and not (pi.cwd/'ack-1').exists()
            send('steer','must not be forwarded',error='message not sent: worker is not accepting messages (starting, settling or exited)')
            with os.fdopen(os.open(pi.cwd/'release-input',os.O_WRONLY|os.O_NONBLOCK),'w') as fifo:
                fifo.write('release')
            assert delayed.result()['disposition']=='queued'
        assert second.wait(TIMEOUT) and (pi.cwd/'ack-1').exists()
        assert send('steer',correction)['disposition']=='queued'
        finish_second.set()
        event = pi.delivery('e2e-result-fence-confirmed',task)['message']
        assert event['details']['result'] == {'prior_responses':['original done','follow-up done'], 'final':'e2e-result-fence-confirmed'}, event
        assert text(event).split('\n', 1)[1] == 'original done\n\nfollow-up done\n\ne2e-result-fence-confirmed'
        assert (pi.cwd/'ack-2').exists() and len(pids)==1
        assert [text(m) for m in saved_messages(node_path(pi,task)) if m['role']=='user']==[job,follow,correction]
        with journal(pi) as db:
            assert db.execute('SELECT status FROM events WHERE task_id=?',(task,)).fetchall()==[('completed',)]
    print('PASS in-flight Pi input held across BeforeIdle, sealed gate, distinct reopened activation and final fence')


def lost_receipt(binary, engine):
    # Drop the engine socket after reading the message. Test the real tool/client
    # path, not just the supervisor's separate Pi-response timeout.
    from socketserver import ThreadingUnixStreamServer, StreamRequestHandler
    seen = []
    class DropReply(StreamRequestHandler):
        def handle(self):
            owned = set()
            for line in self.rfile:
                req = json.loads(line)
                method = req['method']
                if method in ('send', 'steer', 'follow_up'):
                    p = req['params']
                    seen.append((method, p.get('mode'), p['task_id'], p['message'], p['task_id'] in owned))
                    return
                if method == 'delegate':
                    # Each lost reply closes the creating connection, so delegate
                    # a fresh job before faulting the next independent send.
                    task = req['params']['prompt']
                    owned.add(task)
                    result = {'task_id': task, 'session_id': task, 'request_id': req['params']['request_id']}
                else:
                    result = {'hello': {'ok': True}, 'poll': {'empty': True},
                              'frontend_live_poll': {'messages': []}}[method]
                self.wfile.write((json.dumps({'jsonrpc':'2.0','id':req['id'],'result':result})+'\n').encode())
    def reply(request, pid):
        messages, users, tools = split_messages(request)
        if users[-1] in ('steer', 'follow_up') and messages[-1]['role'] != 'tool':
            return tool('lost_'+users[-1], 'send', mode=users[-1], task_id='live-'+users[-1], message='do not replay')
        return frontend_reply(messages, users, tools)
    with tempfile.TemporaryDirectory(prefix='dk-lost-', dir='/tmp') as d:
        sock = str(Path(d)/'engine.sock')
        executable = Path(d)/'discover'
        executable.write_text('#!/bin/sh\necho \'%s\'\n' % json.dumps({'socket':sock,'token':'test'}))
        executable.chmod(0o700)
        with ThreadingUnixStreamServer(sock, DropReply) as server:
            server.daemon_threads = True
            thread = Thread(target=server.serve_forever)
            thread.start()
            try:
                with launch(binary, reply, [FRONTEND], executable) as pi:
                    for mode in ('steer', 'follow_up'):
                        task = 'live-'+mode
                        assert pi.submit(task) == task
                        start = pi.prompt(mode)
                        event = pi.wait(mode, lambda e: e.get('type') == 'tool_execution_end' and e.get('toolName') == 'send', start)
                        assert event['isError'] and 'delivery status unknown; do not retry' in text(event['result']), event
                        assert event['result']['details'] == {'delivery_status':'unknown', 'task_id':task}, event
                        pi.settled(start)
                    assert seen == [('send', m, 'live-'+m, 'do not replay', True) for m in ('steer', 'follow_up')], seen
            finally:
                server.shutdown()
                thread.join()
    print('PASS lost frontend receipts are unknown, with one socket write and no replay per tool')


def steer_follow_up(binary, engine, *, package=None):
    jobs = {"one": "e2e-job-message-one", "two": "e2e-job-message-two"}
    steer = {"one": "e2e-steer: prefer the narrow file", "two": "e2e-steer: keep the second check"}
    follow = {"one": "e2e-follow-up: include the final check", "two": "e2e-follow-up: report both checks"}
    initial = {"one": "e2e-initial-result-one", "two": "e2e-initial-result-two"}
    steered = {"one": "e2e-steered-result-one", "two": "e2e-steered-result-two"}
    marker = {"one": "e2e-result-message-one", "two": "e2e-result-message-two"}
    gates = {key: Event() for key in jobs}
    requests = {key: [] for key in jobs}
    worker_pids = {key: set() for key in jobs}
    tasks = {}

    stages = {"one": [steered['one'], marker['one']], "two": [initial['two'], steered['two'], marker['two']]}
    model_deliveries = {}

    def check_delivery(key, event):
        expected = stages[key]
        message = event['message']
        assert message['details']['result'] == {'prior_responses': expected[:-1], 'final': expected[-1]}, message
        body = text(message)
        assert all(body.count(stage) == 1 for stage in expected), body
        assert sorted(expected, key=body.index) == expected, body
        assert model_deliveries[key] == [body], model_deliveries

    def worker_reply(key, users, pid, messages):
        assert users[0] == jobs[key], users
        requests[key].append(users[:])
        worker_pids[key].add(pid)
        if key == "one":
            if len(requests[key]) == 1:
                return tool("active_command", "bash", command="touch command-started; read -r line < release-command && echo command-finished", timeout=30)
            if len(requests[key]) == 2:
                assert users == [jobs[key], steer[key]], users
                assert any(m['role'] == 'tool' and 'command-finished' in text(m) for m in messages), messages
                return tool("changed_action", "read", path="narrow.txt")
            if len(requests[key]) == 3:
                assert users == [jobs[key], steer[key]] and "narrow evidence" in text(messages[-1]), messages
                return steered[key]
            assert users == [jobs[key], steer[key], follow[key]] and any(text(m) == steered[key] for m in messages), messages
            return marker[key]
        if len(requests[key]) == 1:
            assert users == [jobs[key]], users
            assert gates[key].wait(2 * TIMEOUT), f"worker {key} was not released"
            return initial[key]
        if len(requests[key]) == 2:
            assert users == [jobs[key], steer[key]], users
            return steered[key]
        assert users == [jobs[key], steer[key], follow[key]], users
        return marker[key]

    def reply(request, pid):
        messages, users, tools = split_messages(request)
        if users[0] in jobs.values():
            key = next(key for key, job in jobs.items() if job == users[0])
            return worker_reply(key, users, pid, messages)
        latest = users[-1]
        if messages[-1]["role"] != "tool":
            for key in jobs:
                if marker[key] in latest:
                    model_deliveries.setdefault(key, []).append(latest)
                if latest.startswith(f"e2e-message-{key}-steer "):
                    return tool(f"message_{key}_steer", "send", mode="steer", task_id=latest.split()[1], message=steer[key])
                if latest.startswith(f"e2e-message-{key}-follow "):
                    return tool(f"message_{key}_follow", "send", mode="follow_up", task_id=latest.split()[1], message=follow[key])
        return frontend_reply(messages, users, tools)

    frontend = package / 'extensions/frontend.ts' if package else FRONTEND
    with launch(binary, reply, [frontend], engine, package=package) as pi:
        def invoke(key, mode, task_id, *, error=None):
            start = pi.prompt(f"e2e-message-{key}-{'steer' if mode == 'steer' else 'follow'} {task_id}")
            event = pi.wait(mode, lambda e: e.get("type") == "tool_execution_end" and e.get("toolName") == "send",
                            start)
            pi.settled(start)
            if error is not None:
                assert event["isError"] and error in text(event["result"]), event
                assert event['result']['details'] == {'delivery_status':'not_sent','task_id':task_id}, event
                return
            assert not event["isError"], event
            details = event["result"]["details"]
            assert json.loads(text(event["result"])) == details, event
            assert set(details) == {"task_id", "rpc_id", "disposition"}, details
            assert details["task_id"] == task_id and details["disposition"] == "queued", details
            assert isinstance(details["rpc_id"], str) and details["rpc_id"].startswith("dokana-input-"), details
            return details

        def deliver_through_engine(kind, task_id, message, anchor):
            with observe(pi) as (rpc, _):
                return rpc(kind, task_id=task_id, message=message, request_id=f"m1-concurrent-{kind}",
                           anchors=[anchor])

        # A frontend Alfred tool call reaches the running worker and returns only after Pi accepts it.
        os.mkfifo(pi.cwd / 'release-command')
        (pi.cwd / 'narrow.txt').write_text('narrow evidence')
        tasks["one"] = pi.submit(jobs["one"], role='low-worker')
        until('worker running real bash tool', lambda: True if (pi.cwd / 'command-started').exists() else None, pi.diagnostics)
        first_steer = invoke("one", "steer", tasks["one"])
        first_follow = invoke("one", "follow_up", tasks["one"])
        assert first_steer["rpc_id"] != first_follow["rpc_id"], (first_steer, first_follow)
        start = len(pi.events)
        # Nonblocking open also proves steer did not stop the command holding the read end.
        with os.fdopen(os.open(pi.cwd / 'release-command', os.O_NONBLOCK | os.O_WRONLY), 'w') as fifo:
            fifo.write('finish\n')
        delivery = pi.delivery(marker["one"], tasks["one"], start)
        assert delivery["message"]["details"]["status"] == "completed", delivery
        pi.assistant("e2e foreground consumed result", start)
        pi.settled(start)
        check_delivery('one', delivery)
        assert requests["one"] == [[jobs["one"]], [jobs["one"], steer["one"]], [jobs["one"], steer["one"]],
                                   [jobs["one"], steer["one"], follow["one"]]], requests["one"]
        assert len(worker_pids["one"]) == 1 and pi.proc.pid not in worker_pids["one"], worker_pids["one"]
        saved = saved_messages(node_path(pi, tasks["one"]))
        assert [text(m) for m in saved if m["role"] == "user"] == [jobs["one"], steer["one"], follow["one"]]
        assert [text(m) for m in saved if m["role"] == "assistant"] == ['', '', steered["one"], marker["one"]]

        # Two concurrent frontend RPC deliveries correlate to their own requests and are each written once.
        tasks["two"] = pi.submit(jobs["two"])
        until("second worker on model socket", lambda: requests["two"] or None, pi.diagnostics)
        with journal(pi) as db:
            anchor = db.execute("SELECT anchor FROM tasks WHERE id=?", (tasks["two"],)).fetchone()[0]
        with observe(pi, worker=next(iter(worker_pids["two"]))) as (rpc, _):
            rpc("steer", task_id=tasks["two"], message="worker cannot target itself", request_id="m1-worker-self",
                error="message not sent: method not authorized for this connection or generation")
        results, failures = {}, []

        def concurrent(kind):
            try:
                results[kind] = deliver_through_engine(kind, tasks["two"], steer["two"] if kind == "steer" else follow["two"], anchor)
            except BaseException as exc:
                failures.append(f"{kind}: {exc}")

        threads = [Thread(target=concurrent, args=(kind,)) for kind in ("follow_up", "steer")]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert not failures, failures
        assert set(results) == {"steer", "follow_up"}, results
        assert len({results["steer"]["rpc_id"], results["follow_up"]["rpc_id"]}) == 2, results
        for kind, result in results.items():
            assert set(result) == {"task_id", "rpc_id", "disposition"}, result
            assert result["task_id"] == tasks["two"] and result["disposition"] == "queued", result
        start = len(pi.events)
        gates["two"].set()
        delivery = pi.delivery(marker["two"], tasks["two"], start)
        assert delivery["message"]["details"]["status"] == "completed", delivery
        pi.assistant("e2e foreground consumed result", start)
        pi.settled(start)
        check_delivery('two', delivery)
        assert requests["two"] == [[jobs["two"]], [jobs["two"], steer["two"]],
                                   [jobs["two"], steer["two"], follow["two"]]], requests["two"]
        assert len(worker_pids["two"]) == 1 and pi.proc.pid not in worker_pids["two"], worker_pids["two"]
        saved = saved_messages(node_path(pi, tasks["two"]))
        assert [text(m) for m in saved if m["role"] == "user"] == [jobs["two"], steer["two"], follow["two"]]
        assert [text(m) for m in saved if m["role"] == "assistant"] == [initial["two"], steered["two"], marker["two"]]

        with observe(pi) as (rpc, _):
            until("message results acknowledged", lambda: True if rpc("poll") == {"empty": True} else None,
                  pi.diagnostics)
            # Simulate loss of the durable ACK after Pi saved this multi-stage event.
            event_id = delivery['message']['details']['event_id']
            with closing(sqlite3.connect(journal_path(pi))) as db:
                assert db.execute('UPDATE events SET acked=0 WHERE id=? AND acked=1', (event_id,)).rowcount == 1
                db.commit()
            until('saved multi-stage event acknowledged again', lambda: True if rpc('poll') == {'empty': True} else None, pi.diagnostics)
            entries = pi.rpc('get_entries')['entries']
            assert sum(e.get('customType') == 'dokana:result' and e['details']['event_id'] == event_id for e in entries) == 1
            rpc("steer", task_id=tasks["two"], message="must not cross branches", request_id="m1-branch",
                anchors=[], error="message not sent: task is not on this branch")
            rpc("steer", task_id=tasks["two"], message="   ", request_id="m1-blank", anchors=[anchor],
                error="message not sent: message required")
            rpc("follow_up", task_id=tasks["two"], message="too late", request_id="m1-completed", anchors=[anchor],
                error="message not sent: target task is completed, not running")
            rpc("steer", task_id="0" * 64, message="missing", request_id="m1-missing", anchors=[anchor],
                error="message not sent: target task not found")
        # Unlike legacy follow_up above, unified send checks the physical
        # creator address first. The completed task no longer has one.
        invoke("two", "follow_up", tasks["two"], error="Dokana: message not sent: task belongs to another foreground connection")
        with journal(pi) as db:
            assert db.execute("SELECT status FROM tasks WHERE id IN (?,?)", (tasks["one"], tasks["two"])).fetchall() == [
                ("completed",), ("completed",)
            ]
    print("PASS frontend steer/follow_up: queued once in order, per-request correlation, completion and branch permissions")


def hot_wait(binary, engine):
    parent = "e2e-job-parent"
    child = Gate("e2e-job-child", "explorer")
    parent_result = "e2e-result-parent"
    pre_wait = "parent response before wait"
    after_stage = "now delegate and wait"
    parent_ready, parent_release = Event(), Event()
    parent_pids = []
    receipt = {}

    def reply(request, pid):
        messages, users, tools = split_messages(request)
        if users[0] == child.job:
            if child.pid is None:
                child.reply(request, pid)
                return 'child first answer'
            assert child.pid == pid and users[-1] == 'fixture second stage', messages
            return child.marker
        if users[0] != parent:
            return frontend_reply(messages, users, tools)
        assert request["model"] == role_model("alfred"), request["model"]
        last = messages[-1]
        if users == [parent]:
            parent_ready.set()
            assert parent_release.wait(TIMEOUT)
            return pre_wait
        if not parent_pids:
            if last["role"] == "user":
                with observe(pi, worker=pid) as (rpc, _):
                    rpc("poll", error="method not authorized for this connection or generation")
                return tool("alfred_recurse", "delegate", role="alfred", prompt="forbidden recursion")
            assert last.get("tool_call_id") == "alfred_recurse", last
            denied = until("saved Alfred recursion denial", lambda: saved_tool_result(pi, "alfred_recurse"), pi.diagnostics)
            assert denied["isError"], denied
        parent_pids.append(pid)
        if len(parent_pids) == 1:
            assert users == [parent, after_stage] and "delegate" in tools, request
            return tool("e2e_child", "delegate", role=child.role, prompt=child.job)
        assert pid == parent_pids[0], f"parent did not stay hot: {parent_pids}"
        if len(parent_pids) == 2:
            assert users == [parent, after_stage] and "wait" in tools, request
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
        assert event['result'] == f'child first answer\n\n{child.marker}', event
        recorded = saved_tool_result(pi, 'e2e_wait_ready')['details']
        assert recorded['result'] == {'prior_responses': ['child first answer'], 'final': child.marker}, recorded
        assert recorded['event_id'] == event['event_id'] and recorded['worker_id'] == parent_id
        return parent_result

    def pending_wait(pi):
        # Observe the real worker transcript before opening the child's gate. A
        # model request for `wait` alone doesn't prove that Pi executed it.
        msg = saved_tool_result(pi, "e2e_wait_pending")
        if msg:
            assert msg.get("toolName") == "wait" and not msg.get("isError"), msg
            body = json.loads(text(msg))
            assert body.get("waiting") is True and body.get("terminate") is True, msg
        return msg

    with launch(binary, reply, [FRONTEND], engine, bridge=HERE/'staged-child.ts') as pi:
        try:
            with observe(pi) as (rpc, _):
                parent_id, anchor = submit_alfred(rpc, parent)
                assert parent_ready.wait(TIMEOUT)
                assert rpc('task_status', task_id=parent_id)['accepting_messages'] is True
                assert rpc('follow_up', task_id=parent_id, anchors=[anchor], message=after_stage)['disposition'] == 'queued'
                parent_release.set()
            child_pid = child.started(pi)
            until("worker wait returned waiting + terminate", lambda: pending_wait(pi), pi.diagnostics)
            with observe(pi) as (rpc, _):
                assert rpc('task_status', task_id=parent_id)['accepting_messages'] is False
            assert len(parent_pids) == 2 and parent_pids[0] not in (child_pid, pi.proc.pid), parent_pids
            assert Path(f"/proc/{parent_pids[0]}").exists(), "parent exited while waiting for child"
            with observe(pi) as (rpc, _):
                child.release.set()
                completed(pi, rpc, parent_id, {'prior_responses': [pre_wait], 'final': parent_result})
            assert len(parent_pids) == 4, parent_pids
        finally:
            child.release.set()
    print(f"PASS synchronous delegation: child {child_pid} result woke hot parent {parent_pids[0]} with a new prompt")


def two_child_wait(binary, engine):
    parent, result = "e2e-job-two-child-parent", "e2e-result-two-child-parent"
    a, b = Gate("e2e-job-two-child-a", "explorer"), Gate("e2e-job-two-child-b", "low-worker")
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

    def reply(request, pid):
        messages, users, tools = split_messages(request)
        if users[0] in (a.job, b.job):
            return (a if users[0] == a.job else b).reply(request, pid)
        if users[0] != parent:
            return frontend_reply(messages, users, tools)
        assert request["model"] == role_model("alfred"), request["model"]
        parent_pids.append(pid)
        step, last = len(parent_pids), messages[-1]
        assert pid == parent_pids[0], parent_pids
        if step <= 4:
            assert users == [parent], (step, users)
        if step == 1:
            return tool("two_delegate_a", "delegate", role=a.role, prompt=a.job)
        if step == 2:
            receipts[a] = take(last, "two_delegate_a")
            # Alfred has no task_status tool; observe the same scoped summary via its engine peer.
            a.started(pi)
            with observe(pi, worker=pid) as (rpc, _):
                status = rpc("task_status")
            assert status == {"running_count": 1, "pending_events": 0,
                              "tasks": [{"task_id": receipts[a]["task_id"], "status": "running", "accepting_messages": True}]}, status
            return tool("two_delegate_b", "delegate", role=b.role, prompt=b.job)
        if step == 3:
            receipts[b] = take(last, "two_delegate_b")
            assert can_wait_a.wait(2 * TIMEOUT), "A was not observed completed before the first wait"
            return tool("two_wait_a", "wait", request_id=receipts[a]["request_id"])
        if step == 4:
            take_event(last, "two_wait_a", a)
            return tool("two_wait_b_pending", "wait", request_id=receipts[b]["request_id"])
        if step == 5:
            assert b.release.is_set(), "parent woke while B was still gated"
            assert last["role"] == "user" and users == [parent, text(last)] and users[-1] != parent, messages
            wake.append(users[-1])
            assert can_receive_b.wait(2 * TIMEOUT), "B claim was not observed before the resumed wait"
            return tool("two_wait_b_ready", "wait", request_id=receipts[b]["request_id"])
        assert step == 6 and users == [parent, *wake], (step, users)
        take_event(last, "two_wait_b_ready", b)
        return result

    def pending_b(pi):
        msg = saved_tool_result(pi, "two_wait_b_pending")
        if msg:
            assert msg.get("toolName") == "wait" and not msg.get("isError"), msg
            assert json.loads(text(msg)) == {"waiting": True, "terminate": True}, msg
        return msg

    with launch(binary, reply, [FRONTEND], engine) as pi:
        try:
            with observe(pi) as (rpc, _):
                parent_id, _ = submit_alfred(rpc, parent)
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
                    assert received == {a: a_row[0]} and len(parent_pids) == 4 and not wake, (received, wake, parent_pids)
                    assert events() == [a_done], events()

                    b.release.set()
                    completed(pi, rpc, b_id, b.marker)
                    pi.wait("new model prompt for B on the original parent", lambda _: bool(wake))
                    saved_a, b_row = events()
                    assert saved_a == a_done and b_row[1:] == (b_id, "completed", None, parent_id, 0), (saved_a, b_row)
                    can_receive_b.set()
                    completed(pi, rpc, parent_id, result)
                    assert events() == [a_done, (*b_row[:-1], 1)], events()
                    assert received == {a: a_row[0], b: b_row[0]}, received
                    parent_event = rpc("poll")["event"]
                    assert (parent_event["task_id"], parent_event["result"]) == (parent_id, result), parent_event
                    rpc("ack", event_id=parent_event["event_id"])
                    until("all events acked", lambda: True if rpc("poll") == {"empty": True} else None,
                          pi.diagnostics)
                    no_worker_processes(pi)
                    assert len(parent_pids) == 6 and len(wake) == 1, (parent_pids, wake)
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
    follow_up, follow_result = "e2e-branch-follow-up", "e2e-result-branch-follow-up"
    continued_pids = []

    def reply(request, pid):
        messages, users, tools = split_messages(request)
        if users[-1] == follow_up and pid != pi.proc.pid:
            assert users == [owner.job, follow_up], users
            assert any(m["role"] == "assistant" and text(m) == owner.marker for m in messages), messages
            continued_pids.append(pid)
            return follow_result
        if users[-1] == "e2e-branch-busy":
            busy_started.set()
            assert busy_release.wait(TIMEOUT), "foreground busy turn was not released"
            return "e2e branch busy turn finished"
        for gate in (owner, sibling):
            if users[0] == gate.job:
                return gate.reply(request, pid)
            if gate.marker in users[-1]:
                assert f"e2e-submit {gate.role} {gate.job}" in users, ("result escaped its branch", users)
        latest = users[-1].split()
        if latest[0] == "e2e-branch-tool" and messages[-1]["role"] != "tool":
            name, args = latest[1], json.loads(" ".join(latest[2:]))
            assert tools == FRONTEND_TOOLS, tools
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
            own = {"task_id": sibling_id, "status": "running", "accepting_messages": True}
            for args, expected in [({"task_id": sibling_id}, own), ({}, {
                    "running_count": 1, "pending_events": 0, "tasks": [own]})]:
                event = branch_tool("task_status", **args)
                assert not event["isError"] and event["result"]["details"] == expected, event
                assert json.loads(text(event["result"])) == expected, event
                print(f"task_status frontend {args or 'list'}: {expected}")
            for name, mode in [("task_status", None), ("cancel", None), ("send", "steer"), ("send", "follow_up")]:
                args = {"task_id": owner_id}
                if mode:
                    args.update(mode=mode, message="must not reach the sibling branch")
                event = branch_tool(name, **args)
                assert event["isError"] and "task is not on this branch" in text(event["result"]), event
                if name == "send":
                    assert event['result']['details'] == {'delivery_status':'not_sent','task_id':owner_id}, event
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
                assert pending == {"running_count": 0, "pending_events": 1,
                                   "tasks": [{"task_id": sibling_id, "status": "completed", "accepting_messages": False}]}, pending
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
                assert cleared == {"running_count": 0, "pending_events": 0,
                                   "tasks": [{"task_id": sibling_id, "status": "completed", "accepting_messages": False}]}, cleared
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
                pi.submit(follow_up, owner_id, error="task is not on this branch")
                pi.navigate(owner_leaf)
                prior = node_path(pi, owner_id).read_bytes()
                continued = pi.submit(follow_up, owner_id)
                delivery = pi.delivery(follow_result, continued)
                pi.settled(pi.events.index(delivery))
                assert continued != owner_id and len(continued_pids) == 1 and continued_pids[0] != owner.pid
                with journal(pi) as db:
                    assert db.execute("SELECT session_key,resumed_from,owner_worker_id FROM tasks WHERE id=?",
                                      (continued,)).fetchone() == (owner_id, owner_id, None)
                assert node_path(pi, owner_id).read_bytes().startswith(prior) and not node_path(pi, continued).exists()
        finally:
            owner.release.set()
            sibling.release.set()
    print("PASS same-session branches: scoped delivery/status/cancel; direct specialist continuation only on owner branch")


def history(binary, engine):
    parents = ["e2e-history-alfred-first", "e2e-history-alfred-second"]
    children_ = ["e2e-history-explorer-first", "e2e-history-explorer-second"]
    parent_results = [f"e2e-result-{job}" for job in parents]
    child_results = [f"e2e-result-{job}" for job in children_]
    outsider = "e2e-history-outsider"
    child_receipts, parent_pids, child_pids = {}, {}, {}
    second_started, second_release = Event(), Event()

    def reject(rpc, name, identity, task_id, reason, **branch_args):
        rpc("delegate", spec=spec(identity), request_id=f"history-denied-{name}",
            prompt=f"must not run: {name}", task_id=task_id, error=reason, **branch_args)

    def reply(request, pid):
        messages, users, tools = split_messages(request)
        last = messages[-1]
        if pid == pi.proc.pid:
            if users[-1].startswith("Task ") and "needs_review:" in users[-1]:
                return "e2e foreground saw history failure"
            return frontend_reply(messages, users, tools)
        if users == [outsider]:
            # A fresh Alfred has the same identity but a different parent session.
            assert request["model"] == role_model("alfred"), request["model"]
            with observe(pi, worker=pid) as (rpc, _):
                reject(rpc, "parent", "explorer", child_receipts[1]["task_id"], "source task is not visible to this owner")
            return ProviderError("deliberate failure for non-completed history test")
        if users[0] == children_[0]:
            assert request["model"] == role_model("explorer"), request["model"]
            round_ = children_.index(users[-1])
            assert users == children_[:round_ + 1], users
            assert round_ not in child_pids, users
            child_pids[round_] = pid
            if round_:
                assert any(m["role"] == "assistant" and text(m) == child_results[0] for m in messages[:-1]), messages
            return child_results[round_]

        assert request["model"] == role_model("alfred") and users[-1] in parents, users
        round_ = parents.index(users[-1])
        assert users == parents[:round_ + 1], users
        delegate_id, wait_id = f"history_delegate_{round_}", f"history_wait_{round_}"
        if last["role"] == "user":
            assert round_ not in parent_pids, messages
            parent_pids[round_] = pid
            args = {"role": "explorer", "prompt": children_[round_]}
            if round_:
                assert any(m["role"] == "assistant" and text(m) == parent_results[0] for m in messages[:-1]), messages
                assert any(m.get("tool_call_id") == "history_wait_0" and child_results[0] in text(m)
                           for m in messages[:-1]), messages
                prior_child = child_receipts[0]["task_id"]
                with observe(pi, worker=pid) as (rpc, _):
                    reject(rpc, "identity", "oracle", prior_child, "source task has a different identity")
                args["task_id"] = prior_child
                second_started.set()
                assert second_release.wait(2 * TIMEOUT), "second Alfred round not released"
            return tool(delegate_id, "delegate", **args)
        if last.get("tool_call_id") == delegate_id:
            receipt = child_receipts[round_] = json.loads(text(last))
            completed(pi, None, receipt["task_id"], child_results[round_])
            return tool(wait_id, "wait", request_id=receipt["request_id"])
        assert pid == parent_pids[round_] and last.get("tool_call_id") == wait_id, last
        event = json.loads(text(last))
        assert (event["task_id"], event["status"], event["result"]) == (
            child_receipts[round_]["task_id"], "completed", child_results[round_]), event
        return parent_results[round_]

    with launch(binary, reply, [FRONTEND], engine) as pi, observe(pi) as (rpc, _):
        def delivery(round_, task):
            completed(pi, rpc, task, parent_results[round_])
            event = rpc("poll")["event"]
            assert event["task_id"] == task, event
            rpc("ack", event_id=event["event_id"])
            return event["anchor"]

        def branch_args(*anchors):
            return {"anchor": "rpc-history-denied", "anchors": list(anchors)}

        first, anchor1 = submit_alfred(rpc, parents[0])
        assert delivery(0, first) == anchor1
        child1 = child_receipts[0]["task_id"]
        first_transcripts = {key: node_path(pi, key).read_bytes() for key in (first, child1)}
        try:
            second, anchor2 = submit_alfred(rpc, parents[1], first, anchors=(anchor1,))
            pi.wait("second Alfred round loaded its previous transcript", lambda _: second_started.is_set())
            with journal(pi) as db:
                assert db.execute("SELECT anchor,status FROM tasks WHERE id=?", (second,)).fetchone() == (anchor2, "running")
            reject(rpc, "busy", "alfred", second, "source task is not completed: running",
                   **branch_args(anchor1, anchor2))
            reject(rpc, "busy-predecessor", "alfred", first, "source task is not the session head",
                   **branch_args(anchor1, anchor2))
        finally:
            second_release.set()
        assert delivery(1, second) == anchor2 and anchor1 != anchor2
        child2 = child_receipts[1]["task_id"]
        assert len({first, second, child1, child2}) == 4
        assert len({*parent_pids.values(), *child_pids.values()}) == 4, (parent_pids, child_pids)

        with journal(pi) as db:
            rows = db.execute("SELECT id,session_key,owner_worker_id,owner_session_key,resumed_from,status FROM tasks")
            assert set(rows) == {
                (first, first, None, None, None, "completed"), (second, first, None, None, first, "completed"),
                (child1, child1, first, first, None, "completed"), (child2, child1, second, first, child1, "completed"),
            }
        for key, turns, results in ((first, parents, parent_results), (child1, children_, child_results)):
            path = node_path(pi, key)
            assert path.read_bytes().startswith(first_transcripts[key]), f"first round was rewritten: {path}"
            messages = saved_messages(path)
            assert [text(m) for m in messages if m["role"] == "user"] == turns, messages
            assert [text(m) for m in messages if m["role"] == "assistant" and text(m)] == results, messages
        assert {p.stem for p in node_path(pi, first).parent.glob("*.jsonl")} == {first, child1}

        reject(rpc, "stale-head", "alfred", first, "source task is not the session head",
               **branch_args(anchor1, anchor2))
        # A sibling would have the first anchor but not the continuation's new anchor.
        reject(rpc, "branch", "alfred", second, "source task is not visible on this branch", **branch_args(anchor1))

        failed, failed_anchor = submit_alfred(rpc, outsider)
        # Unlike the busy case, no task is active in this failed session.
        def failed_event():
            return rpc("poll").get("event")
        event = until("failed Alfred result", failed_event, pi.diagnostics)
        assert (event["task_id"], event["status"], event["anchor"]) == (failed, "needs_review", failed_anchor), event
        assert node_path(pi, failed).is_file(), failed
        reject(rpc, "not-completed", "alfred", failed, "source task is not completed: needs_review",
               **branch_args(anchor1, anchor2, failed_anchor))

        missing = node_path(pi, first)
        missing.unlink()
        reject(rpc, "missing-history", "alfred", second,
               f"invalid Pi history {missing}: open existing session file: No such file or directory (os error 2)",
               **branch_args(anchor1, anchor2, failed_anchor))
        with journal(pi) as db:
            assert {row[0] for row in db.execute("SELECT id FROM tasks")} == {first, second, child1, child2, failed}
        assert {p.stem for p in node_path(pi, first).parent.glob("*.jsonl")} == {child1, failed}
        no_worker_processes(pi)
    print("PASS RPC-seeded Alfred worker history: real Pi requests and node JSONL continued at both levels; "
          "identity, parent, busy, branch, incomplete, and missing-file rejections")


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

    def reply(request, pid):
        messages, users, tools = split_messages(request)
        if users[0] == blocked.job:
            return blocked.reply(request, pid)  # Any second invocation, even after restart, is an error.
        if users[0] == fresh:
            assert pid != pi.proc.pid and request["model"] == role_model(blocked.role)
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
            assert before == {"task_id": task, "status": "running", "accepting_messages": True} and old_generation > 0, before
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


def plugin(binary, engine):
    returning = Gate("e2e-job-plugin-return")
    cancelled = Gate("e2e-job-plugin-cancel")

    def reply(request, pid):
        messages, users, tools = split_messages(request)
        for gate in (returning, cancelled):
            if users[0] == gate.job:
                return gate.reply(request, pid)
        last = users[-1]
        if last == "e2e-plugin-ls" and messages[-1]["role"] != "tool":
            return tool("e2e_plugin_ls", "ls", path=".", limit=10)
        if last.startswith("e2e-plugin-tool ") and messages[-1]["role"] != "tool":
            _, name, task_id = last.split()
            return tool(f"e2e_plugin_{name}", name, task_id=task_id)
        if last.startswith("Task ") and "cancelled by caller" in last:
            return "e2e foreground saw cancellation"
        return frontend_reply(messages, users, tools)

    with launch(binary, reply, [PLUGIN, HERE / "probe.ts"], engine, plugin=True) as pi:
        def invoke(name, **params):
            prompt = "e2e-plugin-ls" if name == "ls" else f"e2e-plugin-tool {name} {params['task_id']}"
            start = pi.prompt(prompt)
            receipt = pi.wait(name, lambda e: e.get("type") == "tool_execution_end" and e.get("toolName") == name,
                              start)
            pi.settled(start)
            return receipt

        try:
            (pi.cwd / "native-ls-fixture").mkdir()
            receipt = invoke("ls")
            assert not receipt["isError"] and text(receipt["result"]).strip() == "native-ls-fixture/", receipt
            assert not list(Path(pi.env["XDG_STATE_HOME"]).glob("dokana/*")), "engine started for native ls"

            session_file = pi.rpc("get_state")["sessionFile"]
            task = pi.submit(returning.job)
            returning.started(pi)
            status = invoke("task_status", task_id=task)
            assert not status["isError"] and status["result"]["details"] == {
                "task_id": task, "status": "running", "accepting_messages": True}, status

            with observe(pi) as (rpc, _):
                assert pi.rpc("new_session")["cancelled"] is False
                assert pi.rpc("get_state")["sessionId"] != pi.session_id
                returning.release.set()
                completed(pi, rpc, task, returning.marker)
                denied = invoke("task_status", task_id=task)
                assert denied["isError"] and "task is not on this branch" in text(denied["result"]), denied
                assert rpc("poll")["event"]["task_id"] == task
                assert all(returning.marker not in text(m) for m in pi.rpc("get_messages")["messages"])

                start = len(pi.events)
                assert pi.rpc("switch_session", sessionPath=session_file)["cancelled"] is False
                assert pi.rpc("get_state")["sessionId"] == pi.session_id
                pi.delivery(returning.marker, task, start)
                pi.assistant("e2e foreground consumed result", start)
                pi.settled(start)
                until("ordinary Pi acknowledged result after return", lambda: rpc("poll").get("empty") or None,
                      pi.diagnostics)
                assert sum(returning.marker in text(m) for m in pi.rpc("get_messages")["messages"]) == 1

                start = len(pi.events)
                other = pi.submit(cancelled.job)
                with watch_process(cancelled.started(pi)) as worker:
                    receipt = invoke("cancel", task_id=other)
                    assert not receipt["isError"] and receipt["result"]["details"]["cancelled"], receipt
                    assert exited(worker, TIMEOUT), pi.diagnostics()
                pi.delivery("cancelled by caller", other, start)
                until("ordinary Pi acknowledged cancellation", lambda: rpc("poll").get("empty") or None,
                      pi.diagnostics)
        finally:
            returning.release.set()
            cancelled.release.set()
    print("PASS ordinary Pi kept its model, thinking, prompt and tools; delegated, switched back, received and cancelled")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    scenarios = {"plugin": plugin, "roles": roles, "steer-follow-up": steer_follow_up, "lost-receipt": lost_receipt, "fence-race": fence_race, "concurrent": concurrent,
                 "hot-wait": hot_wait, "two-child-wait": two_child_wait, "branch": branch, "history": history,
                 "workspace-tools": workspace_tools, "workspace-bash": workspace_bash, "result-frames": result_frames,
                 "cancel": cancel, "recovery": recovery}
    parser.add_argument("scenario", choices=["smoke", *scenarios, "all"])
    parser.add_argument("--pi", default=os.environ.get("PI_CLI", "pi"))
    parser.add_argument("--engine", type=Path, default=REPO / "target/debug/dokana-engine")
    args = parser.parse_args()
    binary = resolve_pi(args.pi)
    if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER
        raise OSError(ctypes.get_errno(), "PR_SET_CHILD_SUBREAPER failed")

    def stop(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    if args.scenario in ("smoke", "all"):
        smoke(binary)
    if args.scenario != "smoke":
        engine = args.engine.resolve()
        for path in (engine, FRONTEND, PLUGIN, BRIDGE):
            if not path.is_file():
                parser.error(f"integration prerequisite missing: {path}")
        if not os.access(engine, os.X_OK):
            parser.error(f"engine is not executable: {engine}")
        for scenario in (scenarios.values() if args.scenario == "all" else [scenarios[args.scenario]]):
            scenario(binary, engine)


if __name__ == "__main__":
    main()
