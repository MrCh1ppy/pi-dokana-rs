# Offline Pi CLI acceptance

Run from the repository root on Linux with Python 3.9+ and the real Node-based Pi 1.8.x on `PATH`. Use `--pi /absolute/path/to/pi` (or `PI_CLI`) if needed. No Python packages, real credentials, or remote model are needed.

```sh
tests/e2e/run.py smoke                # Only Pi + loopback model; no Rust build or Dokana extensions

cargo build --offline --locked        # Requires Cargo dependencies to be cached locally
npm ci --prefix extensions            # Install the extensions' TOML parser
tests/e2e/run.py plugin                # Ordinary Pi entry: native tools, background delivery, resume, cancel
tests/e2e/run.py roles                 # Direct Alfred interaction, specialist routing, and tool permissions
tests/e2e/run.py steer-follow-up       # Steer during real bash, changed tool action, then follow_up
tests/e2e/run.py fence-race            # Actual Pi input handler held across BeforeIdle; two proven activations
tests/e2e/run.py lost-receipt          # Real frontend loses replies from a fault-injected engine
python3 tests/e2e/live_transport.py    # Real engine and controlled Pi pipes: reverse replies, fences and faults
tests/e2e/run.py workspace-bash        # Alfred's native bash: command/timeout contract, printf, no legacy op
tests/e2e/run.py workspace-tools       # Existing ls, find_exact and read contract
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
| `roles` | Frontend Alfred answers a chat turn without starting the engine and delegates directly to all six specialists. The test checks each role's model, thinking level and exact tools. Explorer reads a fixture but cannot write or delegate; Low Worker writes a fixture. The frontend rejects self-delegation, the removed role, role-less calls, and `wait`. Results are delivered to Alfred and only the six expected top-level tasks are persisted. |
| `steer-follow-up` | Frontend Alfred sends `steer` and `follow_up` to a Low Worker whose real bash tool is blocked on a FIFO. After release the command completes, steering changes the next tool to a narrow file read, and the final follow-up runs on the same PID and managed transcript. Each tool receipt matches the request, task and a distinct Pi response ID. The worker receives each message once, in steering-before-follow-up order, across separate model requests, and both the custom event and Alfred's next provider request contain all complete responses in order, once. Reopening the saved event's ACK verifies that history dedup does not append the body twice. A second task receives concurrent frontend RPC deliveries from separate connections; both correlate to that task and are written once. The test also rejects non-branch, blank, missing and already-completed targets with the engine's `message not sent` errors. |
| `workspace-bash` | Real frontend Alfred registers Pi 1.8's native `bash` tool. The test checks the standard `command`/`timeout` schema, runs `printf` and `pwd`, exercises the timeout error, and confirms that the removed `{op, path}` form fails schema validation without changing workspace fixtures or starting the engine. |
| `workspace-tools` | Real frontend Alfred exposes only the expected nine tools. `ls` lists one workspace directory; `find_exact` checks exact basenames; `read` reads bounded UTF-8 text from one regular file. Checks traversal and symlink rejection, non-regular files, and truncation without starting the engine. |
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

### M2 acceptance (separate from `run.py all`)

Run from the repo root with the M2 extensions in the working tree, the extensions' dependencies already present, and a matching engine. No install of a Pi package is involved. The driver uses the same isolated environment, loopback provider and real Pi executable as `run.py` and accepts `--pi` and `--engine` overrides.

```sh
cargo build --offline --locked
python3 tests/e2e/m2.py direct
python3 tests/e2e/m2.py sessions
python3 tests/e2e/m2.py backend
python3 tests/e2e/m2.py abort-steer
python3 tests/e2e/m2.py abort-follow-up
```

- `direct`: Alfred delegates to Explorer and sends a steer and a follow-up while Explorer's first model response is held. The steer includes the returned task ID; Explorer uses that ID in its own `send`. A second gate prevents completion until an explicit foreground probe sees the attributed progress once. The driver also checks for an unsolicited idle model request across a bounded 1.25 s window. The final foreground probe must contain two separate messages (progress and terminal), and only the terminal payload may appear in the task's durable event row. These checks inspect the provider's actual request bodies, not just Pi's event display.
- `sessions`: Direct Alfred creates Explorer S1/T1, queries `session_status`, continues via `delegate({session_id,prompt})`, then creates an independent Explorer S2. Checks IDs from model-visible tool replies, status, fresh processes, prior history on T2, and no inherited conversation on S2.
- `backend`: an authenticated RPC seeds a worker Alfred using `spec.identity`; after that, the real parent and child call `send` with the **child** task ID in both directions. Gates hold the recipient active until its sender has a receipt. The child's report must reach the parent's next request, not be injected into the child. After the parent parks in `wait`, the child's second uplink must be `not_sent`; normal terminal wait/wake must still finish the parent.

- `abort-steer` and `abort-follow-up`: abort the busy foreground after a queued uplink receipt, try to navigate before another inference, then check real sibling provider requests and persisted entries for leaks.

Pi 1.8.0 loopback observations with the M2 extensions (all five cases passed):

| Case | Tasks and receipts | Before completion | Separate terminal observation |
|---|---|---|---|
| Backend worker pair | Alfred `53b17940df8efe0c597e4c003daeb04fb9993dd46effeec60f16c43d83feb681`, Explorer `da09e4bd0f612d0a1ed0dc06520a3bd1e3d8329c50dbac7e571229f81300326c`; down `dokana-input-5`, up `dokana-input-6` | Parent provider context contained `sector note 381` attributed to the child. Later `send` to the parked parent returned `not_sent`. | Parent's terminal `wait` result for the child ended with `sector finished`. |
| Direct frontend | Explorer `12ff94b9f1812390aace1cf63df069bce87d8f633c30e1f34ac7773b2f8e3148`; down `dokana-input-3` and `dokana-input-4`, up `dokana-live-1` (no native `rpc_id`) | Explicit probe saw `sample-714 halfway` exactly once while the child was held, with no unsolicited foreground turn. | Separate completed task result contained `initial response`, `adjustment complete`, and `final verdict 927` in order. |

### M1.1 phase 2 receipts

`node --test extensions/tests/live-receipts.test.ts` exercises both registered tools through `engineClient` and a controlled Unix socket (only Pi's host schema constructors are stubbed). It checks `isError` plus `details`, frame counts, rejected hello/no connection, actual reply timeout, lost connection, malformed errors, late and reversed replies, and absence of payload/credential canaries. `live_transport.py` compares the real engine's `error.data` to the actual native IDs on the worker pipe. `lost-receipt` drops the frontend socket after the user frame and checks real Pi retains `details: {delivery_status:"unknown",task_id}` without inventing an ID. `steer-follow-up` still asserts the exact three-field success receipts; `branch` checks `not_sent`, and `plugin` checks ordinary Pi's unchanged tool selection.

### M1.1 P0 verification

At `1900dfe` the strengthened `tests/e2e/run.py steer-follow-up` failed as intended: the delivered `details.result` was just `"e2e-result-message-one"`, missing `e2e-steered-result-one`. The assertion compares the exact event result and the provider-visible body, not merely the worker history. `hot-wait` now also checks a two-stage child wait receipt (raw details versus rendered content) and a parent response from before it parked. `history` checks a continued task returns only its own response despite the earlier answer being visible in the model context.

P0 validation on installed Pi 1.8.0 with isolated sessions and a loopback provider:

| Command | Result |
|---|---|
| `cargo fmt --check`; `cargo build --offline --locked` | Pass |
| `cargo test --offline --locked` | 33 passed |
| `node --test extensions/tests/{model-config,task-result}.test.ts` | 5 passed |
| `PYTHONUNBUFFERED=1 tests/e2e/run.py all` | All 16 passed |
| `python3 tests/e2e/live_transport.py`; `python3 tests/e2e/claim_window.py` | Both passed |
| `ruff check tests/e2e/{run,live_transport}.py`; `git diff --check`; `bash -n packaging/pack-linux.sh` | Pass |

Run `cargo test --offline --locked completion::` for the pure settlement transition tests. They advance an injected instant (no sleeps) through prompt evidence in either order, fence/settlement/drain ordering, missing proof, obsolete epochs, one-shot idle, and compaction before/after a busy probe. `cargo test --offline --locked invalidation_finishes_only` checks actual partial-frame retirement with a one-byte pipe. Keep the real-Pi hot-wait, cancellation and transport suites too: the pure tests do not launch, resume or finish a worker generation.

`live_transport.py` checks the same task's single/list acceptance snapshots through held startup, paired open, confirmed closed fence, new activation and terminal publication. A true observation followed by closure does not permit a send. Real-Pi branch and hot-wait scenarios cover visibility and parked parents; Rust tests cover generation mismatch and non-running rows even with a live endpoint.

The partial-response failure matrix uses controlled native streams, not a remote provider. Its early-exit case emits A (stop), B (error), then a correlated native input reply on the same stdout stream. Only after receiving the successful receipt does it release the worker to exit, without `agent_settled` or a final probe. The sole review event must retain A, the sanitized B diagnostic and the runtime cause, never B's content. It checks a provider error followed by either a mismatched session probe or process exit 19: each sole `needs_review` event retains the supervisor cause, the sanitized `assistant_diagnostic`, and one top-level `partial_responses` list.

### Isolated release package

Run `python3 tests/e2e/package_smoke.py` (Python with tarfile's `data` extraction filter, Node, cached Cargo/npm dependencies, Linux x86-64 glibc). `--pi` can specify the actual Pi 1.8.0 CLI executable. The driver resolves Pi without launching it and bypasses the standard managed shell launcher (which exports the real managed install root). Even `--version` runs inside each session’s temporary project with the same allowlisted environment as install and RPC. Run `python3 tests/e2e/package_preflight.py` to check those subprocess boundaries without executing Pi. `--keep` retains the isolated source, build and tarball for inspection. The helper prints the source commit, archive path and SHA-256. It builds **committed HEAD**, not working-tree changes, by running the real pack script inside `/tmp/dokana-m11-pkg.*/src`.

Each launch installs the unpacked directory with `pi install -l --approve` in a fresh temporary project. The ordinary session trusts that project, auto-loads its manifest (no `-e`), and exercises a selected builtin set plus ordinary Dokana tools, a gated Explorer result, status and ACK. Direct Alfred disables automatic extensions and builtins, loads the packaged frontend, checks read/native bash and reuses `steer-follow-up` against the release engine and packaged worker bridge. Both use local model responses, temporary HOME, separate agent config and session directories, private runtime/state and descendant-only cleanup. No installation in the source project or real agent settings.

The earlier success-path scripts always supplied a nonempty marker. Marker searches in serialized task results and foreground messages detect a missing marker, but do not distinguish plain prose from JSON-encoded blocks and never exercise a provider-produced `content: []`. `result-frames` prints all three observations before failing against an older engine/extension that reports empty results as `completed` or displays JSON blocks instead of prose.
