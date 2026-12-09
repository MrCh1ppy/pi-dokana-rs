# Offline Pi CLI acceptance

Run from the repository root on Linux with Python 3.9+ and the real Node-based Pi 1.8.x on `PATH`. Use `--pi /absolute/path/to/pi` (or `PI_CLI`) if needed. No Python packages, real credentials, or remote model are needed.

```sh
tests/e2e/run.py smoke                # Only Pi + loopback model; no Rust build or Dokana extensions

cargo build --offline --locked        # Requires Cargo dependencies to be cached locally
npm ci --prefix extensions            # Install the extensions' TOML parser
tests/e2e/run.py plugin                # Ordinary Pi entry: native tools, background delivery, resume, cancel
tests/e2e/run.py roles                 # Direct Alfred interaction, specialist routing, and tool permissions
tests/e2e/run.py two-child-wait        # Worker Alfred: immediate A, deferred B
tests/e2e/run.py branch                # Direct specialist result delivery and continuation on the owning branch
tests/e2e/run.py history               # Continue RPC-seeded Alfred and Explorer worker sessions
tests/e2e/run.py result-frames         # Final text, provider rejection, and a successful stream with no text
tests/e2e/run.py cancel               # Run alone when iterating on cancellation
tests/e2e/run.py recovery             # Run alone when iterating on crash recovery
tests/e2e/run.py all                   # All scenarios in run.py; uses target/debug/dokana-engine
python3 tests/e2e/claim_window.py       # Separate crash test; uses PI_CLI / DOKANA_ENGINE overrides
```

| Scenario | What must happen |
| --- | --- |
| `smoke` | Real Pi RPC selects the loopback model, executes a tool from `probe.ts`, feeds its result back to the model, and navigates between sibling branches in one session. |
| `plugin` | Ordinary Pi keeps its own model, thinking level, system prompt, native tools (including a real `ls` call), and another extension's tool. A specialist task can be queried and completes while another Pi session is open; it remains pending until Pi switches back, then arrives once and is ACKed. A second task is cancelled through the frontend and produces a terminal delivery. The test config deliberately omits `[agents.alfred]`. |
| `roles` | Frontend Alfred answers a chat turn without starting the engine and delegates directly to all six specialists. The test checks each role's model, thinking level and exact tools. Explorer reads a fixture but cannot write or delegate; Low Worker writes a fixture. The frontend rejects self-delegation, the removed role, role-less calls, `wait`, and model `bash`. Results are delivered to Alfred and only the six expected top-level tasks are persisted. |
| `workspace-tools` | Real frontend Alfred exposes only the expected five tools. `ls` lists one workspace directory; `find_exact` checks case, single and multiple matches, and no matches. Both reject escapes and report truncation without starting the engine. |
| `concurrent` | Two direct delegations reach the gated model in distinct specialist Pi processes. B completes via the real engine while A is still blocked. |
| `hot-wait` | RPC-seeded Alfred cannot delegate to itself or call the frontend-only `poll` RPC. It delegates to Explorer and receives `waiting`/`terminate` from `wait`. Explorer completes; a fresh Pi prompt wakes Alfred on the **same PID**, which consumes the terminal event and finishes the parent task. |
| `two-child-wait` | Alfred delegates A and B to Explorer and Low Worker. A completes before the first `wait` and is returned and ACKed without a wake. B stays blocked until Pi records `waiting`/`terminate` and Alfred has settled waiting for B's request ID. B then triggers exactly one new prompt on the same Alfred PID. The test matches the generic wake to B via the recorded wait target and B's claim, then checks that the resumed `wait` returns B's event. The journal contains one event per child, both ACKed, with no events left pending. Alfred's direct-child `task_status` summary is checked through the authenticated worker RPC, not a Pi tool. |
| `branch` | Both branches have live jobs in one session. Each branch receives only its own result and can only query, cancel, or continue its own tasks. Returning to the owner delivers and acknowledges its pending event. Alfred then continues the same specialist via `task_id`: a new process and task ID reuse its prior messages and append to the original transcript. |
| `history` | RPC continues a worker Alfred, and Alfred's real `delegate` tool continues its Explorer. Fresh worker processes send their prior user and assistant messages to the loopback model; Alfred also sends its prior `wait` result. Each round gets a new task ID, and both rounds append to `nodes/<first-task-id>.jsonl` under the same scope. RPC rejects crossing identities or parent sessions, continuing a busy session or a `needs_review` task, continuing without the latest anchor, and continuing after deletion of a history file. Rejections create no tasks or replacement transcripts. |
| `result-frames` | Real Pi receives two text deltas, a non-retryable HTTP 400 provider error, and a role/stop-only stream in three directly delegated specialist tasks. It checks saved Pi assistant frames and lightweight `task_status` separately from the full `dokana:result` delivery. Success displays the exact final prose, not a JSON dump of Pi blocks. Error and empty final frames become `needs_review` with full diagnostics in the delivery. |
| `cancel` | A real frontend tool call cancels a worker blocked in an active model request. The worker exits before test cleanup and the task becomes terminal (`cancelled` or `needs_review`). |
| `recovery` | `SIGKILL` hits only the daemon identified by the original test scope's socket peer. Reconnecting to the same `cwd` and session finds the interrupted task at `needs_review`. Recovery increments the generation once to invalidate the old worker capability; no model request is replayed. The original worker exits without harness cleanup, and the same frontend can submit new work. |
| `claim_window.py` | Alfred delegates to Oracle. The test kills the daemon after Alfred's `wait` claims Oracle's result but before the reply reaches Alfred. Recovery fences Alfred without replay and retains the claimed, unacknowledged event for inspection. |

Run a single scenario with `tests/e2e/run.py <scenario>`; `--engine PATH` overrides the debug binary. The integration cases use the real frontend (`plugin.ts` for `plugin`, `frontend.ts` otherwise) and engine-launched `worker-bridge.ts`, with a separate authenticated NDJSON client for observations. The wait, worker history, and claim-window cases also submit Alfred worker tasks through that client: `hello({kind: "frontend", ...})` followed by `delegate({spec: {identity, model, thinking}, request_id, prompt, task_id?, anchor, anchors})`. This exercises the retained worker mode without adding it to the model-facing `delegate({role, prompt, task_id?})` allowlist. The test-only extension supplies the smoke tool and calls Pi's own tree navigation API.

Each integration case writes `[agents.<role>]` model and thinking settings to `$HOME/.pi/agent/pi-dokana.toml` under a fresh temporary `HOME`. Pi settings, sessions, workspace files and engine state are also isolated; no user configuration is modified. Frontend Alfred starts with a different CLI model (the smoke model) so the test detects a missing TOML override. The loopback provider checks the model ID and `reasoning_effort` on the wire, and the driver checks `DOKANA_IDENTITY` in each engine-launched Pi process that makes a model request. The driver cleans up its own child processes, including detached engine processes, before deleting scratch state.

`cancel`, `recovery`, and `claim_window.py` use Linux pidfds (kernel 5.3+) to observe exact processes.

The earlier success-path scripts always supplied a nonempty marker. Marker searches in serialized task results and foreground messages detect a missing marker, but do not distinguish plain prose from JSON-encoded blocks and never exercise a provider-produced `content: []`. `result-frames` prints all three observations before failing against an older engine/extension that reports empty results as `completed` or displays JSON blocks instead of prose.
