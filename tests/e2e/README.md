# Offline Pi CLI acceptance

Run from the repository root on Linux with Python 3.9+ and the real Node-based Pi 1.8.x on `PATH`. Use `--pi /absolute/path/to/pi` (or `PI_CLI`) if needed. No Python packages, real credentials, or remote model are needed.

```sh
tests/e2e/run.py smoke                # Only Pi + loopback model; no Rust build or Dokana extensions

cargo build --offline --locked        # Requires Cargo dependencies to be cached locally
npm ci --prefix extensions            # Install the extensions' TOML parser
tests/e2e/run.py roles                 # Three-layer routing, model selection, and tool permissions
tests/e2e/run.py two-child-wait        # One parent, two independent delegations: immediate A, deferred B
tests/e2e/run.py history               # Continue real Alfred and Explorer sessions across task rounds
tests/e2e/run.py result-frames         # Final text, provider rejection, and a successful stream with no text
tests/e2e/run.py cancel               # Run alone when iterating on cancellation
tests/e2e/run.py recovery             # Run alone when iterating on crash recovery
tests/e2e/run.py all                   # All scenarios in run.py; uses target/debug/dokana-engine
python3 tests/e2e/claim_window.py       # Separate crash test; uses PI_CLI / DOKANA_ENGINE overrides
```

| Scenario | What must happen |
| --- | --- |
| `smoke` | Real Pi RPC selects the loopback model, executes a tool from `probe.ts`, feeds its result back to the model, and navigates between sibling branches in one session. |
| `roles` | Jester delegates to Alfred, and Alfred delegates to all six specialists with `delegate({role, prompt})`. The test checks each role's model, thinking level and exact advertised tools. Explorer reads a fixture but cannot write or delegate; Low Worker writes a fixture. Pi rejects direct Jester-to-specialist calls, role-less calls, and Alfred recursion. RPC separately enforces frontend/worker method and task ownership boundaries; the role rules are enforced by the extensions. Only the expected tasks and parent links are persisted. |
| `concurrent` | Two Jester delegations reach the gated model in two distinct Alfred Pi processes. B completes via the real engine while A is still blocked. |
| `hot-wait` | Alfred delegates to Explorer and receives `waiting`/`terminate` from `wait`. Explorer completes; a fresh Pi prompt wakes Alfred on the **same PID**, which consumes the terminal event through `wait` and finishes the parent task. |
| `two-child-wait` | Alfred delegates A and B to Explorer and Low Worker. A completes before the first `wait` and is returned and ACKed without a wake. B stays blocked until Pi records `waiting`/`terminate` and Alfred has settled waiting for B's request ID. B then triggers exactly one new prompt on the same Alfred PID. The test matches the generic wake to B via the recorded wait target and B's claim, then checks that the resumed `wait` returns B's event. The journal contains one event per child, both ACKed, with no events left pending. Alfred's direct-child `task_status` summary is checked through the authenticated worker RPC, not a Pi tool. |
| `branch` | Both branches have live jobs in one session. The owner completes first, but its event stays pending while the sibling receives its own event. Returning to the owner delivers and acknowledges the owner event without exposing it to the sibling. |
| `history` | The real Jester and Alfred tools pass `task_id` to continue Alfred and Explorer, respectively. Fresh worker processes send their prior user and assistant messages to the loopback model; Alfred also sends its prior `wait` result. Each round gets a new task ID, and both rounds append to `nodes/<first-task-id>.jsonl` under the same scope. RPC rejects crossing identities or parent sessions, continuing a busy session or a `needs_review` task, continuing from a branch that lacks the latest anchor, and continuing after deletion of a history file. Rejections create no tasks or replacement transcripts. |
| `result-frames` | Real Pi receives two text deltas, a non-retryable HTTP 400 provider error, and a role/stop-only stream in three Alfred tasks. It checks saved Pi assistant frames and lightweight `task_status` separately from the full `dokana:result` delivery. Success displays the exact final prose, not a JSON dump of Pi blocks. Error and empty final frames become `needs_review` with full diagnostics in the delivery. |
| `cancel` | A real frontend tool call cancels a worker blocked in an active model request. The worker exits before test cleanup and the task becomes terminal (`cancelled` or `needs_review`). |
| `recovery` | `SIGKILL` hits only the daemon identified by the original test scope's socket peer. Reconnecting to the same `cwd` and session finds the interrupted task at `needs_review`. Recovery increments the generation once to invalidate the old worker capability; no model request is replayed. The original worker exits without harness cleanup, and the same frontend can submit new work. |
| `claim_window.py` | Alfred delegates to Oracle. The test kills the daemon after Alfred's `wait` claims Oracle's result but before the reply reaches Alfred. Recovery fences Alfred without replay and retains the claimed, unacknowledged event for inspection. |

Run a single scenario with `tests/e2e/run.py <scenario>`; `--engine PATH` overrides the debug binary. The integration cases use the real `frontend.ts` and engine-launched `worker-bridge.ts`, with a separate authenticated NDJSON client for observations. That client uses `hello({kind: "frontend" | "worker", ...})` and `delegate({spec: {identity, model, thinking}, request_id, prompt, task_id?})`, with `anchor` and `anchors` on frontend delegation. The model-facing tool still takes `delegate({role, prompt, task_id?})`. The test-only extension only supplies the smoke tool and calls Pi's own tree navigation API.

Each integration case writes `[agents.<role>]` model and thinking settings to `$HOME/.pi/agent/pi-dokana.toml` under a fresh temporary `HOME`. Pi settings, sessions, workspace files and engine state are also isolated; no user configuration is modified. Jester starts with a different CLI model (the smoke model) so the test detects a missing TOML override. The loopback provider checks the model ID and `reasoning_effort` on the wire, and the driver checks `DOKANA_IDENTITY` in each engine-launched Pi process that makes a model request. The driver cleans up its own child processes, including detached engine processes, before deleting scratch state.

`cancel`, `recovery`, and `claim_window.py` use Linux pidfds (kernel 5.3+) to observe exact processes.

The earlier success-path scripts always supplied a nonempty marker. Marker searches in serialized task results and foreground messages detect a missing marker, but do not distinguish plain prose from JSON-encoded blocks and never exercise a provider-produced `content: []`. `result-frames` prints all three observations before failing against an older engine/extension that reports empty results as `completed` or displays JSON blocks instead of prose.
