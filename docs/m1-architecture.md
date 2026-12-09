# M1: live task messages

A message is an operation on one active task, not a job, continuation or durable command. There is no replay key: each explicit call is a new operation. Terminal delivery and SQLite recovery are unchanged.

| Module | Responsibility |
|---|---|
| `store` / `db_actor` | Authorize from the authenticated connection, recorded owner, branch anchor, running state and generation. Invalidate admission when a target waits or is cancelled. Only internal supervisor operations can publish a terminal event; the status transition and event insert use the claimed generation in one transaction. |
| `activation` | Version/sequence and connection checks, native start witness, and gate state: parked → awaiting active → open → closing → proven. A new run invalidates proof before another message can start. |
| `live` | Ephemeral `(task, generation, activation)` endpoints, bounded delivery inboxes, revocable write permission, typed message kind and receipt outcome. No role names or native RPC decoding. |
| `pi` / `pi_rpc` | Encode commands and decode stdout lines into typed events or correlated replies. Check the expected ID, command, success and payload (including state snapshot field types) before retiring a ticket. Raw native JSON and final assistant parsing stay inside the adapter. |
| `worker_io` | Own at most one partial JSONL frame. Drive cancellable writes for prompts, inputs and probes and attach typed actor metadata to correlated commands. Never join a second frame onto a truncated one. |
| `worker` | One actor per process owns stdin, stdout, control and the settlement proof. Lifecycle and cancel have a separate mailbox from the bounded data inbox. No sleeps decide quiescence. |
| `protocol` | Bind lifecycle requests to authenticated self, not caller-supplied identities. Enqueue in order, resolve asynchronous replies without blocking the connection reader. |
| TypeScript | Frontend tools build engine requests and render receipts. Branch anchors come from the runtime's current Pi branch, not model arguments. Worker hooks report versioned activity/fence events and await acknowledgements; they neither inspect queues nor decide completion. |

## M1.1 P0: task-scoped responses

A task generation owns one in-memory Pi `Messages` collector from claim through exit (including the supervisor error path). A new delegation starts empty even when Pi opens an existing transcript. A wait/resume prompt or `agent_start` resets only the current observation. Nothing queries Pi history, persists intermediate stages, counts input receipts, or emits intermediate terminal events.

On the ordered stdout stream a `message_start` opens an occurrence. Only the authoritative assistant `message_end` closes it and contributes text. Matching repeated ends do nothing; a conflicting end fails closed. A new turn can contribute identical text with the same timestamp. `turn_end` and `agent_end` echoes never contribute. A stage must be an assistant `stop` with nonblank concatenated text and no `toolCall` block. Text block order and whitespace are unchanged; thinking, signatures, tool output, and failed attempts are not answers. No prose-based progress detection is attempted.

An authoritative assistant `message_end` with `stopReason: "error"` retains the sanitized assistant diagnostic immediately. If the worker exits before `agent_settled`, the supervisor can report that evidence alongside its own cause and prior complete answers. This is neither a settlement candidate nor a failed-text stage; a later valid answer clears the failed tail. There is no history scan or persistence of this evidence.

The latest observation, not the last successful stage, determines whether the final response qualifies. The existing fence, probe, generation and exit checks still determine whether the task can complete. One successful answer remains a JSON string. Several become `{"prior_responses":["A", "B"],"final":"C"}`. On failure the existing diagnostic can carry `partial_responses` containing only observed complete answers. Cancel and daemon-crash transactions do not depend on recovering in-memory stages. No schema change or replay.

Frontend `poll` and worker `wait` share `extensions/task-result.ts`: successful stages appear in order, partial answers are labelled separately from the diagnostic, and the `completed_with_unawaited` wrapper retains its child list. The original event and result remain available as Pi message/tool details; the wait content retains its JSON receipt envelope. History dedup and ACK still use the event ID, never answer text.

## M1.1 phase 2: delivery receipts (not terminal results)

Successful `steer` and `follow_up` still return exactly `{task_id,rpc_id,disposition:"queued"|"handled"}`. For errors, JSON-RPC `error.code` remains `-32000`. Read `error.data.delivery_status` on the wire or, for Pi tools, `result.details.delivery_status` when `isError` is true. Both carry the same allowlisted shape: `{delivery_status:"not_sent"|"refused"|"unknown",task_id?:string,rpc_id?:string}`. `task_id` identifies the requested target when available as a bounded identifier. `rpc_id` is the native input ticket, **not** the JSON-RPC envelope ID or Pi tool-call ID. It is omitted when not known. Neither failure details nor successful dispositions indicate task completion.

| Evidence | Status |
|---|---|
| Admission failed or no native byte was written before withdrawal | `not_sent` (can have an allocated `rpc_id`) |
| Same worker returned a validated negative response for this ticket and command | `refused` (has `rpc_id`) |
| A write may have occurred and no trustworthy disposition came back | `unknown`; do not resend, check task result/status first |

`live` shares write progress and the optional opaque native ID between the worker and caller. Allocation and withdrawal use the same lock; Pi framing stays in the adapter. Losing a caller does not retire written requests. `protocol` projects typed failures to `error.data`; other methods retain their old error envelope. The frontend tracks each *user request* separately from the connection's `hello`. Failure to connect/authenticate is definitely before the user write. After a possible user write, a lost reply or an old/malformed response defaults to `unknown` even if the native ID never reached the frontend. Neither method retries. The extension returns an error **result**, not a thrown exception. The display string is not the classification API. Native refusal prose is untrusted and may echo inputs: only fixed descriptions are published, never raw frames or command arguments.

**Status snapshot.** In the serialized DB actor, `task_status` selects only authorized rows under its existing owner/attested-branch filter. Each internal row carries its persisted generation. For one task or a list item, `accepting_messages` is true only for `running` with a receiving `Registry` endpoint of that generation. The actor never enumerates endpoints to discover tasks. No copied activation flag, SQLite migration, Pi polling, or exposed generation. The endpoint can close, be superseded or be full by the time a send is checked. This snapshot neither authorizes nor reserves delivery.

## M1.1 phase 3: per-worker completion proof

The single worker actor passes accepted observations and an explicit `Instant` to `CompletionProof<C>` (`src/completion.rs`). `observe` records evidence, `advance` may request a probe, and `probe_reply` may hand back `Verified<C>` once. Facts are sampled for one transition rather than maintained as a second admission gate or ticket count. The outcome `C` is opaque: `pi.rs` still classifies the assistant tail and owns both successful stages and failed-tail diagnostics. No process, stream, SQL, native payload or clock read enters the proof.

`Watching` has no candidate. A matching `Activation::settled_epoch` permits `Candidate {epoch,outcome}`; lagging settlement does not. `Activation` alone authenticates boundaries, pairs native start and attests the fence. Rejected callbacks do not affect proof. The actor seals admission, drains native inputs and successfully sends the fence ACK **before** confirming the fence. Probe issuance requires the prompt receipt, matching fenced epoch, drained inputs and a free writer. These last two facts differ: `Requests` may need to finish an obsolete partial probe frame without splicing a second JSON line into it.

`advance` enters `Probing` **before** returning `IssueProbe(epoch)`: there is neither a probe without a candidate nor a second issue on repeated advance. A new accepted Active drops old proof; `Requests` separately retires the ticket. The adapter validates the matching response and session. Idle consumes the candidate once; busy discards it and enters `AwaitingActivity` (no outcome, auto-poll or synthetic prompt). `Verified` is not terminal: the actor still checks wait/resume or closes stdin, validates shutdown and successful process exit, and asks Store to finish the captured generation. Cancellation and stale generations remain Store decisions.

`next_deadline` and `expired(now)` cover five logical obligations, using the existing five-second window:

| Obligation | Arm | Clear or defer |
| --- | --- | --- |
| Start witness | `started` or accepted Active still awaiting paired start; lagging settlement | paired start or matching settlement; compaction cannot extend it |
| Prompt ACK | accepted Active missing the prompt receipt | correlated `started`; silent preflight has no deadline |
| Reconciliation | BeforeIdle, or settlement with native inputs outstanding | fence confirmation after successful ACK and drain; caller timeout does not clear tickets |
| Probe | candidate issues probe | matching state reply or superseding activation |
| Busy to activity | busy reply outside observed compaction | new activity/settlement; compaction start suspends and end re-arms, including compaction begun before busy |

Expiry fails closed. There is no ordinary model/tool runtime limit. The actor schedules the wake. Frame writes (`worker_io`), caller receipt/authorization (`live`), lifecycle ACK (`protocol`), startup/shutdown (`worker`), and frontend socket timeout retain their own clocks:

| Owner | Arm / window | Clear | Expiry |
| --- | --- | --- | --- |
| `live` | submission, 5 s shared by authorization, receipt and input write | rejection or correlated reply releases caller; written ticket survives caller loss | `not_sent` before write, otherwise `unknown` |
| `worker_io` | stage prompt/probe, 5 s; input inherits submit deadline | frame fully written or unwritten input withdrawn | partial-frame failure closes transport; never splice/replay |
| `protocol` | send lifecycle boundary to worker, 10 s | worker ACK/error | hook fails; no successful fence proof |
| `worker` | startup state handshake / stdin closed on exit, 10 s each | validated state / drained stdout and reaped process | supervisor failure, no fallback success |
| TS frontend discovery | spawn `serve`, 10 s | discovery line, close or error | terminate discovery child; no user request sent |
| TS `engineClient` | pending JSON-RPC request, 10 s default | response, abort or connection close | close connection; for live messages classify by possible user write, no replay |

## M1 protocol

**Trust.** A frontend token identifies the trusted branch-attesting client for this daemon scope; Rust compares its attested anchor set to the persisted target anchor. Rust does not independently reconstruct the Pi branch graph. Worker credentials bind a process to its own task and generation. Transport IDs are not credentials.

**Run protocol.** Prompt sent → closed, awaiting positive `Active` v1 and its native stdout `agent_start` → open a fresh activation → `BeforeIdle` for that activation seals the gate → reconcile all already-written commands → ACK the fence and retain its proof. The hook returns nothing; Pi now rechecks its queues. Another authenticated `Active` advances the activation and invalidates the previous proof and settlement candidate. The bridge increments a callback `sequence` for each notification on this connection, across waits/resumes. This is not an activation ID: Rust allocates the next per-process activation in the `Active` ACK; `BeforeIdle` must echo it with the next sequence. A stale sequence, wrong activation or wrong connection cannot seal the gate. The inbox is never reused. Cancel and first-byte write contend on the same Rust gate; partial JSONL failure invalidates the stream. No callback can set a durable status.

**Settlement.** `agent_end` is not terminal. `agent_settled` plus accepted prompt, final successful fence and resolved inputs allows a correlated `get_state` on the same process. Require the original session ID and path, false streaming/compaction and zero pending messages. A new activity invalidates the probe; only the latest candidate can finish. Only after successful process exit can a valid, non-aborted final assistant result complete. Waiting parents use the existing internal wait/resume transaction instead. Broken/missing proof, stranded input, invalid response or expired reconciliation goes to review without manufacturing a prompt. Never use abort/clear_queue/prompt to drain native input.

**Deadlines.** Before the first write, failure is definitely not sent. After possible write, lack of a trustworthy reply is unknown; never retry. `queued`/`handled` report command handling only; explicit refusal includes a safe description when the reason is recognized. Losing the caller's receipt is not evidence the native command drained: retain correlation until an authoritative response, transport failure, or bounded final reconciliation. Prompt frame writes are bounded, but Pi 1.8 prepares the prompt (including model-backed compaction and extension hooks) *before* reporting `started`. Until there is positive start evidence, silence is indistinguishable from slow preparation: admission stays closed, and explicit cancellation remains available. `started` starts a bounded wait for the authenticated/native start pair. An authenticated `Active` also arms that wait independently and bounds any still-missing prompt receipt. Its ACK never substitutes for native `agent_start`. Once paired, ordinary tool/model execution has no deadline. A busy post-settlement probe invalidates the candidate; observed native `compaction_start`/`compaction_end` defer its activity-transition timeout while compaction runs, not the timeout for an already required start witness. A final fence gets its own bounded reconciliation window, independent of a caller’s earlier deadline. A superseded read-only probe is not a live input: forget its ID when a new authenticated activation invalidates the candidate.
