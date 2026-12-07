# Dokana Engine

Dokana Engine is a local Rust daemon that journals delegated Pi work and runs each task in a real Pi RPC worker process. It scopes state to a canonical working directory plus Pi session ID; it does not coordinate across machines.

## Build and test

Requires Rust/Cargo and a Pi 1.8.x executable on `PATH` (or `DOKANA_PI`).

```sh
cargo build --release
cargo test
```

The Rust tests cover idempotent delegation, worker wait/resume races, single-event claims, generation/role authorization, cancellation fencing, early completion with outstanding children, and restart recovery. End-to-end Pi tests are separate; see `tests/e2e/README.md`.

## Connect the Pi extensions

From the repository root, with a model already configured in Pi:

```sh
cargo build --offline --locked  # Requires dependencies to be cached
# To override the worker model for a new daemon: export DOKANA_MODEL=provider/model
DOKANA_ENGINE="$PWD/target/debug/dokana-engine" pi --no-extensions -e "$PWD/extensions/frontend.ts"
```

This opens the interactive foreground using Pi's configured model. For a credential-free loopback run, use `tests/e2e/run.py all` instead. The extension launches `dokana-engine serve --cwd PATH --session SESSION_ID` as needed. That short-lived invocation starts or locates the detached per-scope daemon and prints one JSON line:

```json
{"socket":"/run/user/1000/dokana-….sock","token":"…"}
```

The daemon keeps its SQLite WAL journal and private token under `$XDG_STATE_HOME/dokana/<scope>/` (or `~/.local/state/dokana/<scope>/`). The socket is mode `0600`; the daemon token is for frontend connections. Every request is newline-delimited JSON-RPC 2.0. Connections must start with `hello`. Worker processes receive a distinct HMAC-derived capability for their worker ID and generation; a worker capability cannot authenticate as the frontend or another worker.

The frontend uses `delegate` (`request_id`, `prompt`, optional `anchor`), `task_status`, `cancel`, `poll`, and `ack`. `task_status` with no `task_id` returns `{running_count,pending_events,tasks:[{task_id,status,...}]}` for top-level tasks whose anchors are on the current Pi branch; the frontend extension derives and supplies those anchors from Pi history, not from model tool arguments. With `task_id`, it returns that same lightweight item only if it is visible on the branch. A worker's authenticated hello binds its worker ID to the connection; status queries without `task_id` list only that worker's direct children, while an individual query is likewise restricted to direct children. Neither status form contains task results, anchors, or generations; result delivery remains through `poll`/`wait`. Workers use `delegate`, `task_status`, `cancel`, `wait`, `ack`, and the extension's `settled` lifecycle notification. A worker may call `wait` with its delegated task's `request_id` (recommended: it is the stable replay key), with a `task_id`, or without either to retrieve/wait on its earliest unacknowledged child task. A pending wait returns `{waiting:true,terminate:true}` immediately so Pi can settle; it does not block the daemon RPC connection. Repeating wait with the same `request_id` returns the same durable terminal event, including after a lost synchronous response.

Worker capability variables are `DOKANA_SOCKET`, `DOKANA_TOKEN`, `DOKANA_WORKER_ID`, and `DOKANA_GENERATION`. Pi runs with extension auto-loading and built-in tools disabled; the explicitly loaded worker bridge registers only the allowed workspace and Dokana tools. The bridge defaults to the repository's `extensions/worker-bridge.ts`; set `DOKANA_WORKER_EXTENSION` when deploying it elsewhere.

The daemon passes `DOKANA_MODEL` from its startup environment to each worker as `--model`. If unset, it passes `kimi-coding/kimi-for-coding`. Workers do not use Pi's configured default model or inherit the foreground session's model, and there is no per-role model setting. Use a `provider/model` identifier, not credentials. Reconnecting to an existing daemon does not change its environment. To inspect model resolution without a provider request, start Pi in RPC mode with the same `--model` and send only `get_state`.

The supervisor classifies the authoritative Pi 1.8 `message_end.message` at `agent_settled`: only `stopReason: "stop"` with nonempty `content` text blocks is success. It joins text blocks and excludes thinking/tool-call blocks. Provider errors, aborted runs, empty output and non-final stop reasons become `needs_review`, with task ID, generation, worker PID/exit, provider/model, stop reason, content block types and sanitized error/stderr diagnostics. API key/token/authorization values are redacted; prompts, thinking, and raw non-text message blocks are not copied into task diagnostics. A pending `wait` run is still only settled into its wait state; it is not treated as the task's final result.

## State and failure semantics

- SQLite is accessed by one blocking actor thread per daemon. There is no fixed worker pool; each accepted task gets its own Pi process.
- A task is claimed by one generation. Terminal state plus its event are committed together; retries of the same `request_id` do not create another task.
- `cancel` fences the generation, commits a `needs_review` event and kills a live worker process. Cancellation is not a promise that external side effects already performed by tools are undone.
- On Linux, the Pi child uses `PR_SET_PDEATHSIG` (`SIGKILL`) and checks its parent PID in the pre-exec hook to close the parent-death race. This protects the direct Pi worker; it is not a general process-tree/cgroup supervisor for arbitrary grandchildren.
- On daemon startup, every persisted `queued`, `running`, or `waiting` task is marked `needs_review` and gets a durable event before the socket accepts clients. No uncertain prompt is replayed automatically. A child that finishes after its parent has settled is represented in the parent's `completed_with_unawaited` result/status; the parent is not silently restarted.
- Event delivery is at-least-once until `ack`; stable task request IDs let workers retry a wait response. A worker crash after observing a result but before acknowledgement can observe that result again. Tool side effects themselves are not exactly-once.
- If the daemon dies after a worker has transactionally claimed an event but before the wait response reaches Pi, restart does not release the claim for an unsafe automatic replay. The affected active task becomes `needs_review`; its result contains the interrupted status/generation, wait request (when recorded), and each associated unacknowledged event's `event_id`, task ID, status, result, `claimed_by`, and acknowledgement state. The durable event remains available to frontend `poll` for reconciliation. Run the test-only exact-window proof with `python3 tests/e2e/claim_window.py`; it interposes a UDS relay, confirms the SQLite claim and `acked=0`, then SIGKILLs the real daemon before forwarding the wait response.
- The engine currently depends on Unix-domain sockets, Linux process-death signaling for guaranteed direct-child cleanup, and the installed Pi RPC protocol matching the tested Pi 1.8.x format. It is intended for a trusted local user account, not as a network-facing multi-tenant service.
