#!/usr/bin/env python3
"""Adversarial Pi pipe peer: real engine, UDS authorization, subprocesses and JSONL.
Run python3 tests/e2e/live_transport.py after cargo build. No Pi installation required.
"""

import json
import os
import select
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time


class Wire:
    def __init__(self, sock):
        self.sock = sock
        sock.settimeout(10)
        self.file = sock.makefile("rb")

    def send(self, **record):
        self.sock.sendall(json.dumps(record).encode() + b"\n")

    def recv(self):
        return json.loads(self.file.readline())

    def request(self, id, method, **params):
        self.send(jsonrpc="2.0", id=id, method=method, params=params)

    def call(self, method, **params):
        self.request(method, method, **params)
        reply = self.recv()
        assert reply["id"] == method and "result" in reply, reply
        return reply["result"]


def connect(path):
    sock = socket.socket(socket.AF_UNIX)
    sock.connect(str(path))
    return Wire(sock)


def fake_pi():
    env = os.environ
    startup = json.loads(input())

    def output(**record):
        print(json.dumps(record), flush=True)

    output(
        type="response",
        command="get_state",
        id=startup["id"],
        success=True,
        data={
            "model": {"provider": "p", "id": "m"},
            "thinkingLevel": "off",
            "sessionId": "fixture-session",
            "isStreaming": False,
            "isCompacting": False,
            "pendingMessageCount": 0,
            "sessionFile": sys.argv[sys.argv.index("--session") + 1],
        },
    )
    prompt = json.loads(input())
    control = connect(env["PIPE_TEST_SOCKET"])
    if prompt["message"] == "slow-preflight":
        output(type="compaction_start", reason="threshold")
        control.send(task=env["DOKANA_WORKER_ID"])
        assert control.recv() == {"release": True}
        output(
            type="compaction_end", reason="threshold", aborted=False, willRetry=False
        )
    output(
        type="response",
        command="prompt",
        id=prompt["id"],
        success=True,
        data={"disposition": "started"},
    )
    peer = connect(env["DOKANA_SOCKET"])
    peer.call(
        "hello",
        kind="worker",
        token=env["DOKANA_TOKEN"],
        worker_id=env["DOKANA_WORKER_ID"],
        generation=env["DOKANA_GENERATION"],
    )
    sequence = 1
    if prompt["message"] != "missing-hook":
        activation = peer.call("input_open", version=1, sequence=sequence)["activation"]
        if prompt["message"] != "silent-native-start":
            output(type="agent_start")
    if prompt["message"] != "slow-preflight":
        control.send(task=env["DOKANA_WORKER_ID"])
    else:
        control.send(started=True)
    # One input source per thread so buffered JSONL never depends on select/readline timing.
    from threading import Thread

    def forward():
        if prompt["message"] == "pressure":
            assert os.read(sys.stdin.fileno(), 1) == b"{"
            control.send(partial=True)
            return  # Leave the pipe open without consuming another byte.
        for line in sys.stdin:
            control.send(**json.loads(line))
        os._exit(19 if prompt["message"] in ("exit-failure", "stage-error-exit") else 0)

    Thread(target=forward, daemon=True).start()
    while True:
        record = control.recv()
        if "exit" in record:
            os._exit(1)
        if "open" in record:
            sequence += 1
            opened = peer.call("input_open", version=1, sequence=sequence)
            activation = opened["activation"]
            output(type="agent_start")
            control.send(opened=opened)
        elif "fence" in record:
            sequence += 1
            peer.request(
                "fence",
                "input_fence",
                version=1,
                sequence=sequence,
                activation=activation,
            )
            if record.get("witness"):
                peer.request("witness", "input_open", version=1, sequence=0)
                reply = peer.recv()
                assert reply["id"] == "witness" and "error" in reply, reply
            control.send(fence_sent=True)
            Thread(
                target=lambda: control.send(fence_reply=peer.recv()), daemon=True
            ).start()
        else:
            output(**record)


def exercise(root, listener, token, path):
    client = connect(path)
    client.request(0, "steer", task_id="t", message="secret-canary")
    assert client.recv()["error"]["data"] == {
        "delivery_status": "not_sent",
        "task_id": "t",
    }
    client.call("hello", kind="frontend", token=token)

    def start(anchor):
        task = client.call(
            "delegate",
            request_id=anchor,
            anchor=anchor,
            anchors=[anchor],
            prompt=anchor,
            spec={"identity": "opaque", "model": "p/m", "thinking": "off"},
        )["task_id"]
        pi = Wire(listener.accept()[0])
        assert pi.recv() == {"task": task}
        return pi, task

    def snapshot(task, anchor, accepting, status="running"):
        # Wait on the observed state, not on cross-stream ordering of hook/stdout.
        deadline = time.monotonic() + 5
        while True:
            row = client.call("task_status", task_id=task, anchors=[anchor])
            if row["accepting_messages"] is accepting and row["status"] == status:
                break
            assert time.monotonic() < deadline, row
        assert client.call("task_status", anchors=[anchor])["tasks"] == [row]

    def send(n, op, task, anchor):
        client.request(n, op, task_id=task, message=str(n), anchors=[anchor])

    a, ta = start("a")
    b, tb = start("b")
    private = "private message canary"
    client.request(1, "steer", task_id=ta, message=private, anchors=["a"])
    send(2, "steer", ta, "a")
    send(3, "follow_up", tb, "b")
    one, two, three = a.recv(), a.recv(), b.recv()
    assert [x["message"] for x in [one, two, three]] == [private, "2", "3"]
    assert len({x["id"] for x in [one, two, three]}) == 3

    def answer(pi, cmd, disposition):
        pi.send(
            type="response",
            command=cmd["type"],
            id=cmd["id"],
            success=True,
            data={"disposition": disposition},
        )

    def receipt(n, cmd, task, disposition):
        assert client.recv() == {
            "jsonrpc": "2.0",
            "id": n,
            "result": {
                "rpc_id": cmd["id"],
                "task_id": task,
                "disposition": disposition,
            },
        }

    def turn(peer, body="final", stop="stop"):
        message = {
            "role": "assistant",
            "stopReason": stop,
            "content": [{"type": "text", "text": body}],
        }
        if stop == "error":
            message["errorMessage"] = "fixture provider error"
        peer.send(type="turn_start")
        peer.send(
            type="message_start",
            message={**message, "content": [], "stopReason": "pending"},
        )
        peer.send(type="message_end", message=message)
        peer.send(type="turn_end", message=message, toolResults=[])
        return message

    def end_run(peer):
        peer.send(type="agent_end", messages=[turn(peer)])

    end_run(a)
    a.send(fence=True, witness=True)
    assert a.recv() == {"fence_sent": True}
    answer(a, two, "handled")
    receipt(2, two, ta, "handled")
    # Wrong worker's stdout must not satisfy an outstanding ID even when the command matches.
    answer(b, one, "queued")
    answer(b, three, "queued")
    receipt(3, three, tb, "queued")

    def settle(peer):
        peer.send(type="agent_settled", aborted=False)

    def probe(peer, task, cmd=None, **overrides):
        cmd = cmd or peer.recv()
        assert cmd["type"] == "get_state", cmd
        file = (
            next(root.glob("dokana/*/journal.sqlite")).parent
            / "nodes"
            / f"{task}.jsonl"
        )
        return dict(
            type="response",
            command="get_state",
            id=cmd["id"],
            success=True,
            data=dict(
                sessionId="fixture-session",
                sessionFile=str(file),
                isStreaming=False,
                isCompacting=False,
                pendingMessageCount=0,
            )
            | overrides,
        )

    # Stdout settlement may precede the final native receipt. No second settlement.
    settle(a)
    a.send(
        type="response",
        command="steer",
        id=one["id"],
        success=False,
        error=f"{private} {token} private-prompt-canary",
    )
    rejected = client.recv()
    assert rejected["id"] == 1 and rejected["error"] == {
        "code": -32000,
        "message": "Pi rejected steer: input refused",
        "data": {"delivery_status": "refused", "task_id": ta, "rpc_id": one["id"]},
    }
    pair = [a.recv(), a.recv()]
    assert any(
        item.get("fence_reply", {}).get("result") == {"ok": True} for item in pair
    ), pair
    final_probe = next(item for item in pair if item.get("type") == "get_state")
    send(4, "steer", ta, "a")
    assert client.recv()["error"]["data"] == {
        "delivery_status": "not_sent",
        "task_id": ta,
    }
    a.send(**probe(a, ta, cmd=final_probe))
    send(5, "follow_up", tb, "b")
    cmd = b.recv()
    assert cmd["message"] == "5"
    # Pi saw the frame but produces no response. No retransmission, even after deadline.
    unknown = client.recv()
    assert unknown["id"] == 5 and "status unknown" in unknown["error"]["message"], (
        unknown
    )
    assert unknown["error"]["data"] == {
        "delivery_status": "unknown",
        "task_id": tb,
        "rpc_id": cmd["id"],
    }
    # The receipt timed out, but an accepted follow-up could still be in flight.
    # A boundary after that deadline must survive and wait for the late Pi reply.
    b.send(fence=True)
    assert b.recv() == {"fence_sent": True}
    answer(b, cmd, "queued")
    assert b.recv()["fence_reply"]["result"] == {"ok": True}
    b.send(open=True)
    assert b.recv()["opened"] == {"ok": True, "activation": 2}
    # Hook ACK and stdout use separate channels. Only the frame on Pi's pipe
    # proves admission; an early, definitely-not-sent call has no such frame.
    deadline = time.monotonic() + 5
    request_id = 6
    while True:
        send(request_id, "steer", tb, "b")
        ready, _, _ = select.select(
            [b.sock, client.sock], [], [], max(0, deadline - time.monotonic())
        )
        if b.sock in ready:
            assert b.recv()["message"] == str(request_id)
            break
        assert client.sock in ready, "reopened native activation never admitted a frame"
        rejection = client.recv()
        assert (
            rejection["id"] == request_id
            and "message not sent: worker is not accepting"
            in rejection["error"]["message"]
        ), rejection
        request_id += 1000
    client.request(7, "cancel", task_id=tb)
    replies = {r["id"]: r for r in [client.recv(), client.recv()]}
    assert (
        replies[7]["result"]["cancelled"]
        and "status unknown" in replies[request_id]["error"]["message"]
    ), replies
    c, tc = start("c")
    send(8, "follow_up", tc, "c")
    c_frame = c.recv()
    assert c_frame["message"] == "8"
    c.send(exit=True)
    closed = client.recv()
    assert closed["id"] == 8 and "status unknown" in closed["error"]["message"], closed
    assert closed["error"]["data"] == {
        "delivery_status": "unknown",
        "task_id": tc,
        "rpc_id": c_frame["id"],
    }
    d, td = start("d")
    end_run(d)
    d.send(fence=True)
    assert d.recv()["fence_sent"] and d.recv()["fence_reply"]["result"]["ok"]
    settle(d)
    client.request(9, "cancel", task_id=td)
    assert client.recv()["id"] == 9
    db = sqlite3.connect(next(root.glob("dokana/*/journal.sqlite")))
    pi, pressure = start("pressure")
    client.request(
        100,
        "steer",
        task_id=pressure,
        message="x" * (1024 * 1024),
        anchors=["pressure"],
    )
    assert pi.recv()["partial"]
    for i in range(101, 201):
        send(i, "follow_up", pressure, "pressure")
    client.request(201, "cancel", task_id=pressure)
    receipts = {r["id"]: r for r in (client.recv() for _ in range(102))}
    assert (
        receipts[201]["result"]["cancelled"]
        and "status unknown" in receipts[100]["error"]["message"]
    )
    assert receipts[100]["error"]["data"]["delivery_status"] == "unknown"
    assert receipts[100]["error"]["data"]["rpc_id"].startswith("dokana-input-")
    assert all(
        receipts[i]["error"]["data"]
        == {"delivery_status": "not_sent", "task_id": pressure}
        for i in range(101, 201)
    )
    assert any("full" in receipts[i]["error"]["message"] for i in range(101, 201))
    # A fresh authenticated activation supersedes a read-only probe. Even a
    # malformed late reply to that obsolete ID must not settle/poison the new run.
    pi, reopened = start("obsolete-probe")

    def fenced(pi):
        end_run(pi)
        pi.send(fence=True)
        assert pi.recv()["fence_sent"] and pi.recv()["fence_reply"]["result"]["ok"]

    # Hold prompt preparation across a full protocol timeout, using the other
    # worker's missing-witness transaction as the release barrier (not a sleep).
    preparing, prepared = start("slow-preflight")
    snapshot(prepared, "slow-preflight", False)
    silent, missing_start = start("silent-native-start")
    deadline = time.monotonic() + 9
    while not (
        row := db.execute(
            "SELECT status,result FROM tasks WHERE id=? AND status='needs_review'",
            (missing_start,),
        ).fetchone()
    ):
        assert time.monotonic() < deadline, (
            "Active without native start never failed closed"
        )
        time.sleep(0.01)
    assert "activation start witness deadline" in row[1], row
    preparing.send(release=True)
    assert preparing.recv()["started"]
    snapshot(prepared, "slow-preflight", True)
    fenced(preparing)
    snapshot(prepared, "slow-preflight", False)
    send(710, "steer", prepared, "slow-preflight")
    assert client.recv()["error"]["data"] == {"delivery_status":"not_sent", "task_id":prepared}
    preparing.send(open=True)
    assert preparing.recv()["opened"]["activation"] == 2
    snapshot(prepared, "slow-preflight", True)
    fenced(preparing)
    settle(preparing)
    preparing.send(**probe(preparing, prepared))
    snapshot(prepared, "slow-preflight", False, "completed")

    fenced(pi)
    settle(pi)
    old = probe(pi, reopened)
    pi.send(open=True)
    assert pi.recv()["opened"]["ok"]
    pi.send(**(old | {"command": "wrong"}))
    fenced(pi)
    settle(pi)
    pi.send(**probe(pi, reopened))
    extra = [pressure, missing_start]
    partials = {}
    compound = {}
    pi, early = start("stage-error-before-settlement")
    extra.append(early)
    snapshot(early, "stage-error-before-settlement", True)
    send(711, "steer", early, "stage-error-before-settlement")
    cmd = pi.recv()
    turn(pi, "A")
    turn(pi, "never expose failed B", "error")
    # Same stdout stream: the correlated reply cannot be consumed before B.
    answer(pi, cmd, "handled")
    receipt(711, cmd, early, "handled")
    pi.send(exit=True)  # no agent_settled, fence or final probe
    partials[early] = (["A"], "Pi worker supervisor failed")
    compound[early] = ("stdout closed", "lifecycle connection lost")
    for case in (
        "stage-error",
        "stage-error-probe",
        "stage-error-exit",
        "stage-abort",
        "missing-final",
        "exit-failure",
        "disconnect-after-stage",
        "queued-idle",
        "wrong-session",
        "wrong-file",
        "bad-probe",
        "probe-refused",
        "probe-lost",
        "busy-without-activity",
        "missing-hook",
        "missing-fence",
        "invalid-input",
        "wrong-command",
        "fence-lost-input",
    ):
        pi, task = start(case)
        extra.append(task)
        if case in ("invalid-input", "wrong-command", "fence-lost-input"):
            send(20, "steer", task, case)
            cmd = pi.recv()
            pi.send(fence=True, witness=True)
            assert pi.recv()["fence_sent"]
            if case != "fence-lost-input":
                pi.send(
                    type="response",
                    command="steer" if case == "invalid-input" else "follow_up",
                    id=cmd["id"],
                    success=True,
                    data={"disposition": "invalid"},
                )
            assert client.recv()["error"]["data"] == {
                "delivery_status": "unknown",
                "task_id": task,
                "rpc_id": cmd["id"],
            }
            continue
        if case.startswith("stage-error") or case in ("stage-abort", "missing-final"):
            turn(pi, "A")
            if case == "missing-final":
                pi.send(type="turn_start")
            else:
                turn(
                    pi,
                    "never expose failed B",
                    "error" if case.startswith("stage-error") else "aborted",
                )
            pi.send(type="agent_end", messages=[])
            partials[task] = (
                ["A"],
                {
                    "stage-error": "fixture provider error",
                    "stage-error-probe": "identity changed",
                    "stage-error-exit": "status Some(19)",
                    "stage-abort": "aborted",
                    "missing-final": "without a final assistant",
                }[case],
            )
            if case in ("stage-error-probe", "stage-error-exit"):
                compound[task] = (partials[task][1],)
        elif case != "missing-hook":
            end_run(pi)
        if case in ("exit-failure", "wrong-session"):
            partials[task] = (
                ["final"],
                "status Some(19)" if case == "exit-failure" else "identity changed",
            )
        # A native abort may skip BeforeIdle entirely. It must not fall back to A.
        if case not in ("missing-hook", "missing-fence", "stage-abort"):
            pi.send(fence=True)
            assert pi.recv()["fence_sent"] and pi.recv()["fence_reply"]["result"]["ok"]
        if case == "disconnect-after-stage":
            # Receiving the probe proves Rust consumed the completed response.
            settle(pi)
            assert pi.recv()["type"] == "get_state"
            pi.send(exit=True)
            partials[task] = (["final"], "Pi worker supervisor failed")
            continue
        pi.send(type="agent_settled", aborted=case == "stage-abort")
        if case in ("missing-hook", "missing-fence", "stage-abort"):
            continue
        frame = probe(
            pi,
            task,
            **{
                "queued-idle": {"pendingMessageCount": 1},
                "wrong-session": {"sessionId": "other"},
                "stage-error-probe": {"sessionId": "other"},
                "wrong-file": {"sessionFile": "other"},
                "bad-probe": {"isStreaming": 0},
                "busy-without-activity": {"isCompacting": True},
            }.get(case, {}),
        )
        if case == "probe-refused":
            frame.update(success=False, error="unavailable")
        if case != "probe-lost":
            pi.send(**frame)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        rows = dict(db.execute("SELECT task_id,status FROM events"))
        if len(rows) == 6 + len(extra):
            break
        time.sleep(0.01)
    for task, (expected, reason) in partials.items():
        (payload,) = db.execute(
            "SELECT result FROM events WHERE task_id=?", (task,)
        ).fetchone()
        assert (
            json.loads(payload)["partial_responses"] == expected and reason in payload
        ), payload
        assert "never expose failed B" not in payload, payload
        if task in compound:
            report = json.loads(payload)
            assert (
                any(cause in report["error"] for cause in compound[task])
                and report["reason"] == "Pi worker supervisor failed"
            ), report
            tail = report.get("assistant_diagnostic", {})
            assert (
                tail.get("stop_reason") == "error"
                and tail.get("error") == "fixture provider error"
            ), report
            assert "partial_responses" not in tail and "content" not in tail, report
    for task in extra:
        assert rows.pop(task) == "needs_review"
    assert rows.pop(prepared) == "completed"
    assert rows.pop(reopened) == "completed"
    assert rows.pop(td) in ("completed", "needs_review"), rows
    assert rows == {ta: "completed", tb: "needs_review", tc: "needs_review"}, rows
    assert db.execute("SELECT COUNT(*) FROM events").fetchone() == (6 + len(extra),)
    print(
        "PASS reverse IDs, isolated pipes, handled/queued, Pi rejection, pre-settle fence, late input, timeout, cancel, partial responses on failed settlement/transport/exit and one event per task"
    )


def main():
    with (
        tempfile.TemporaryDirectory(prefix="dk-live-") as td,
        socket.socket(socket.AF_UNIX) as listener,
    ):
        root = Path(td)
        control = root / "control"
        listener.bind(str(control))
        listener.listen()
        listener.settimeout(10)
        worker = root / "pi"
        worker.write_text(
            '#!/bin/sh\nexec "$PIPE_TEST_PYTHON" "$PIPE_TEST_SCRIPT" "$@"\n'
        )
        worker.chmod(0o700)
        env = {
            **os.environ,
            "XDG_STATE_HOME": td,
            "XDG_RUNTIME_DIR": td,
            "DOKANA_PI": str(worker),
            "DOKANA_DAEMON": "1",
            "PIPE_TEST_PYTHON": sys.executable,
            "PIPE_TEST_SCRIPT": str(Path(__file__).resolve()),
            "PIPE_TEST_SOCKET": str(control),
        }
        engine = Path(__file__).resolve().parents[2] / "target/debug/dokana-engine"
        daemon = subprocess.Popen(
            [engine, "serve", "--cwd", td, "--session", "test"], env=env
        )
        try:
            deadline = time.monotonic() + 10
            while not list(root.glob("dokana-*.sock")):
                assert daemon.poll() is None and time.monotonic() < deadline
                time.sleep(0.01)
            exercise(
                root,
                listener,
                next(root.glob("dokana/*/token")).read_text().strip(),
                next(root.glob("dokana-*.sock")),
            )
        finally:
            daemon.terminate()
            daemon.wait(timeout=10)


if __name__ == "__main__":
    fake_pi() if "--mode" in sys.argv else main()
