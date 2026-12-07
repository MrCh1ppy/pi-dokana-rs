# Offline Pi CLI acceptance

Run from the repository root on Linux with Python 3.9+ and the real Node-based Pi 1.8.x on `PATH`. Use `--pi /absolute/path/to/pi` (or `PI_CLI`) if needed. No Python packages, real credentials, or remote model are needed.

```sh
tests/e2e/run.py smoke                # Only Pi + loopback model; no Rust build or Dokana extensions

# Once the engine and both extensions are integrated:
cargo build --offline --locked        # Requires Cargo dependencies to be cached locally
tests/e2e/run.py two-child-wait        # One parent, two independent delegations: immediate A, deferred B
tests/e2e/run.py result-frames         # Final text, provider rejection, and a successful stream with no text
tests/e2e/run.py cancel               # Run alone when iterating on cancellation
tests/e2e/run.py recovery             # Run alone when iterating on crash recovery
tests/e2e/run.py all                  # Uses target/debug/dokana-engine by default
```

| Scenario | What must happen |
| --- | --- |
| `smoke` | Real Pi RPC selects the loopback model, executes a tool from `probe.ts`, feeds its result back to the model, and navigates between sibling branches in one session. |
| `concurrent` | Two foreground delegations reach the gated model in two distinct Pi worker processes. B completes via the real engine while A is still blocked. |
| `hot-wait` | The worker delegates a child and receives `waiting`/`terminate` from `wait`. The child completes; a fresh Pi prompt wakes the **same PID**, which consumes the terminal event through `wait` and finishes the parent task. |
| `two-child-wait` | The same worker delegates A and B separately. A completes before the first `wait` and is returned and ACKed without a wake. B stays blocked until Pi records `waiting`/`terminate` and the parent has settled waiting for B's request ID. B then triggers exactly one new prompt on the same parent PID. The wake text is generic: the test matches it to B via the recorded wait target and B's claim, then checks that the resumed `wait` returns B's event. The journal contains one event per child, both ACKed, with no events left pending. |
| `branch` | Both branches have live jobs in one session. The owner completes first, but its event stays pending while the sibling receives its own event. Returning to the owner delivers and acknowledges the owner event without exposing it to the sibling. |
| `result-frames` | Real Pi receives two text deltas, a non-retryable HTTP 400 provider error, and a role/stop-only stream in three worker tasks. It checks the actual saved Pi assistant frames, the engine's `task_status.result`, and the body of the frontend's `[dokana:result]` message. A successful task displays the exact final prose, not a JSON dump of Pi blocks. Error and empty final frames must produce a non-success status and a nonempty diagnostic matching the delivered body. |
| `cancel` | A real frontend tool call cancels a worker blocked in an active model request. The worker exits before test cleanup and the task becomes terminal (`cancelled` or `needs_review`). |
| `recovery` | `SIGKILL` hits only the daemon identified by the original test scope's socket peer. Reconnecting to the same `cwd` and session finds the interrupted task at `needs_review`. Recovery increments the generation once to invalidate the old worker capability; no model request is replayed. The original worker exits without harness cleanup, and the same frontend can submit new work. |

Run a single scenario with `tests/e2e/run.py <scenario>`; `--engine PATH` overrides the debug binary. The integration cases use the real `frontend.ts` and engine-launched `worker-bridge.ts`, with a separate authenticated NDJSON client for observations. The test-only extension only supplies the smoke tool and calls Pi's own tree navigation API. Each scenario keeps Pi settings, sessions and Rust state in a fresh private directory. The fixture sets `DOKANA_MODEL=e2e-local/scripted` for workers; the model only listens on loopback. The driver cleans up its own child processes, including detached engine processes, before deleting scratch state.

`cancel` and `recovery` use Linux pidfds (kernel 5.3+) to watch the exact processes and avoid signaling a reused PID.

The earlier success-path scripts always supplied a nonempty marker. Marker searches in serialized task results and foreground messages detect a missing marker, but do not distinguish plain prose from JSON-encoded blocks and never exercise a provider-produced `content: []`. `result-frames` prints all three observations before failing against an older engine/extension that reports empty results as `completed` or displays JSON blocks instead of prose.
