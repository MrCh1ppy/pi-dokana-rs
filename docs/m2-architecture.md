# M2.0: stable sessions, delegation, and live model messages

**Status:** M2.0 is implemented in Rust through commit 9d02817 and in the TypeScript extension through the same commit. The five M2 acceptance cases (`direct`, `sessions`, `backend`, `abort-steer`, `abort-follow-up`) passed with real Pi 1.8.0 and a local loopback provider. See the [extensions guide](../extensions/README.md), [M2 acceptance results](../tests/e2e/README.md#m2-acceptance-separate-from-runpy-all), and [verification boundaries](m2-verification.md). The statements below are the intended contract; the verification note records exactly which boundaries were exercised. Behavior is verified against Pi 1.8.0 only, not other Pi versions.

**Relationship to M1:** [M1](m1-architecture.md) remains authoritative for delivery fencing, task generations, completion proof, recovery, and task events. M2.0 adds a stable session identity around that machinery and a bidirectional model-message path. Where this document is silent, M1 behavior is unchanged.

**Relationship to baseline testing:** this document is not the test plan; cases, environments, and pass/fail criteria live in `tests/e2e/`. It cites acceptance results only to identify which behavior was exercised. If testing exposes a conflict, the safety invariants below take precedence and the M2.0 surface should be refined.

## Status labels

- **Design (normative):** intended M2.0 contract. “Must” and “must not” are design requirements.
- **Implemented:** present in the Rust engine and/or TypeScript extension through the cited commit.
- **Verified (Pi 1.8.0):** exercised by the cited acceptance cases with real Pi 1.8.0 and a local loopback provider. Other Pi versions are not implied.
- **Limitation:** an accepted boundary of the design, not a temporary bug claim.

The current tree contains related internals such as `session_key`, owner and branch checks, and task-scoped delivery. Their presence alone is not evidence; the status and verification note record what the acceptance cases actually exercised.

## Implementation status

| Surface | Status in this document |
| --- | --- |
| Session Rust: stable `session_id`, delegate continuation/replay, `session_status`, hidden-head `can_resume`, completion fingerprint/migration | **Rust session baseline through commit 3418aae.** The shapes, ownership rules, and completion-history checks in §§1–3 are the implemented contract. This is not a test report. |
| Rust live wire: `send` authorization/routing, exact parent activation, downlink and foreground receipt shapes, `frontend_live_poll`/`frontend_live_ack` | **Rust live-wire baseline through commit dd87c7a.** §4 routing and §5 receipt shapes are implemented in the engine; this is not a test report. |
| TS tool names, schemas, frontend injection, and display wiring | **Implemented through 9d02817 and verified with Pi 1.8.0 loopback.** Custom-message injection, idle/busy handling, epoch fencing, and display are exercised by the M2 acceptance cases; exact rendering is verified against Pi 1.8.0 only. |
| M1 delivery receipts | **Existing M1 behavior, extended in M2.** Reused vocabulary; TS delivery/ack wiring is implemented through 9d02817. |

## 1. Scheme B: stable session identity

**Design (normative).** Scheme B separates the durable conversation identity from one delegated turn and from Pi process details.

- The engine allocates an opaque, stable `session_id`. In M2.0, `session_id` is the engine's `session_key`; the two names refer to the same identity.
- A `task_id` identifies one turn within a session. A session may have many turns; at most one turn is active at a time.
- `session_id` is not a Pi session ID, not a Pi session-file path, not a worker ID, not a process ID, not a generation, and not a connection token.
- Pi session IDs and paths are adapter-level observations used to verify the managed history. Worker IDs and generations are process/activation details. None of them may be used as the public continuation key.
- The newest turn is determined by engine order, not by model-supplied data, timestamps, filenames, or Pi history scanning.

**Rationale.** Pi can reopen, rename, compact, or re-identify its own session state, and a continuation runs in a new worker process. Exposing those details would make continuation depend on adapter internals. Scheme B keeps the durable key under the engine's control while still allowing the engine to verify that the managed history is the expected one.

**Limitation.** `session_id` is an identifier, not a credential. Authorization still comes from the authenticated connection, ownership, and branch/parent scope. Knowing a `session_id` alone does not grant access.

## 2. Delegation and continuation

**Rust session baseline through commit 3418aae.** The model-facing operation is a delegation: a new session carries an explicit role, while a `session_id` continuation recovers the recorded role. The first call without a session creates a session; a later call with the same `session_id` may append one new turn.

Request shape (Rust Session baseline):

```text
delegate({ role, prompt, session_id? | task_id? })
```

`session_id` and the legacy `task_id` are mutually exclusive selectors. Supplying both is an error.

### 2.1 First delegation

- Without `session_id` and without the legacy `task_id`, the engine creates a new session, its first task, and its managed history mapping.
- The public delegate success payload carries `session_id`, `task_id`, and `request_id` only.

  ```json
  { "session_id": "…", "task_id": "…", "request_id": "…" }
  ```
- The internal `created` flag is consumed by the daemon to bind or spawn the new task and is removed before the reply. It is not part of the public success shape.
- A new session must not inherit a worker, a Pi process, a Pi path, or an ambient history.
- The selected role must be one of the roles allowed by the calling model. Role validation remains a frontend/extension policy; the engine continues to treat `spec.identity` as opaque.

### 2.2 Repeating a session

A request with an existing `session_id` creates a new turn only if all of the following hold:

1. The caller is authenticated and owns the session under the branch/session scope rules in §2.4.
2. The requested role matches the session's recorded role.
3. The newest turn in the session is `completed`.
4. The managed history is valid for continuation: the engine has the expected mapping, the prior turn exited successfully, and the current managed-history file passes validation. For a `completed` turn, the engine records the SHA-256 digest of that validated file only when the file header matches the worker's verified native session ID; continuation requires the stored digest to equal the current file's digest, and the launch path rechecks it immediately before starting Pi. A missing or mismatched witness blocks continuation.
   - Upgrading an older database adds the `completion_sha256` column and marks tasks already `completed` at migration time as `legacy`. `legacy` bypasses only the digest comparison; the history file must still validate. A task completed after migration with no valid witness, or a task that was not `completed` at migration time, has no compatibility bypass. An absent, unreadable, ambiguous, or unverified history is not valid.
5. No other turn is active or pending in that session.

The new turn gets a new `task_id`, a new request ID, and a new worker process. The `session_id` stays unchanged. The previous turn record remains unchanged.

### 2.3 No stale turn and no hidden fallback

- Only the newest turn of a session is a continuation candidate. An older `task_id` is stale even if it was once completed; it must not be revived, silently mapped to the newest turn, or used to append history.
- A non-`completed` newest turn, including `queued`, `running`, `waiting`, `waiting_child`, `resuming`, `needs_review`, or a cancelled turn, blocks a new turn. The caller receives an explicit error; there is no automatic wait, resume, wake, or background retry.
- Missing or invalid history is an error. M2.0 must not substitute empty history, a sibling's history, a Pi session-file path from a different session, or a newly created session.
- If the role, owner, branch, or parent scope does not match, the request fails. There is no “most recent task”, “same role anywhere”, or administrator fallback.
- A continuation is not a retry of an older prompt. A failed or uncertain delivery is never converted into a new turn.
- For an address by `session_id`, the engine resolves the newest record and then applies caller visibility. If the global successor is hidden from the caller, continuation fails with an explicit "session not visible" error; it must not fall back to an older visible turn. `session_status` is different: it may return the newest visible snapshot with `can_resume:false`.

### 2.4 Ownership and compatibility

**Rust session baseline through commit 3418aae.**

- A frontend caller may continue a session only when the session is visible on the caller's current Pi branch.
- Worker continuation and `session_status` scope is the authenticated **current parent session**: the target session's `owner_session_key` must match the calling worker's current `session_key`. A grandchild, sibling, or another branch remains outside that scope.
- The exact **creating parent task** still owns delegate receipt replay and the original live task window. A later turn in the same parent session may have session-level continuation/status scope, but it does not inherit the previous parent task's request-ID replay ownership or its live input window.
- The legacy surface `delegate({ role, task_id, prompt })` remains accepted for compatibility. The supplied `task_id` is resolved to its session and newest-turn relationship, and the same role, status, history, ownership, and exclusivity checks apply.
- Legacy requests do not create a second, looser path. Old task records without a usable session mapping remain readable as history but are not continuable.
- Compatibility must not migrate a hidden session, copy history between branches, or infer an owner from model-provided text.

### 2.5 Idempotency and active exclusivity

**Rust session baseline through commit 3418aae.**

- A delegation is idempotent for the same authenticated request: the same connection identity and request ID return the already allocated result **before** new role, head, completion, history, or exclusivity checks are run.
- Replay must not create a second task and must not fail merely because the session head moved after the original allocation. For example, if the original request created turn N and later turn N+1 was created by another request, replaying the original request still returns turn N.
- For a worker, request-ID replay is owned by the exact creating parent task, not merely by the parent session. A later turn in that session cannot reuse the earlier parent task's delegate receipt.
- A frontend replay must still prove that the original branch anchor is visible on the authenticated branch. It does not need to prove that the newest turn is visible; a hidden successor does not invalidate an otherwise valid replay.
- Reuse of the same request key by another authenticated owner is rejected. Conflicting reuse that claims a different selector, prompt, source, role/spec, or anchor must not be treated as the same request.
- Post-M2 receipts bind the selector mode (`session_id`, `task_id`, or first delegation) and prompt. Pre-M2 receipts with no recorded selector retain their original prompt-insensitive replay behavior.
- The “newest completed and history valid” check, the insert of the next turn, and the active-exclusivity decision are serialized in the engine's database actor/transaction. Concurrent continuations cannot create two active turns for one session.
- Active exclusivity is per session within one daemon scope. It does not coordinate separate scopes or independent daemons.

**Not normative.** Exact response field order and the deprecation window for the legacy selector are not part of the contract. The TypeScript frontend maps a legacy `task_id` selector to a session continuation; callers must not depend on that internal mapping point.

## 3. `session_status`

**Rust session baseline through commit 3418aae.** `session_status` takes `session_id`, not `task_id`, and is read-only: it does not reserve a turn, wake a worker, or reserve delivery capacity. Omitting `session_id` lists visible sessions; supplying it returns one session or fails with "session not visible".

Single-session result:

```json
{
  "session_id": "…",
  "identity": "explorer",
  "last_task_id": "…",
  "active_task_id": null,
  "status": "completed",
  "can_resume": true
}
```

List result:

```json
{ "sessions": [ /* same per-session objects */ ] }
```

- `last_task_id` is the newest **visible** task record in that session. `identity` is that record's recorded role/identity.
- `active_task_id` is the same task ID when its status is `queued`, `running`, or `waiting`; otherwise it is `null`. It is nullable, not an empty string.
- `status` is the newest visible record's task status.
- `can_resume` is true only when the visible record is also the global head (no hidden successor), its status is `completed`, no task in the session is `queued`/`running`/`waiting`, the recorded identity is nonblank, and managed-history validation succeeds, including the recorded completion fingerprint described in §2.2.

**Hidden head (Rust baseline).** `session_status` chooses the newest visible snapshot per session by engine row order. A newer hidden record does not change `last_task_id`/`status`/`identity`, even when that hidden record is currently active; it forces `can_resume:false`. Hidden fields — the hidden turn ID, session, identity, status, or anchors — must not be exposed in the response. This is not a fallback to a resumable older turn; it is an explicitly non-resumable visible snapshot.

**Authorization.** “Direct branch/parent ownership” is required:

- A frontend caller sees only sessions whose visible records are rooted on the caller's authenticated Pi branch anchors; sessions owned by a worker are excluded.
- A worker caller's continuation and status scope is the authenticated **current parent session**: target sessions with `owner_session_key` equal to the caller's current `session_key`. This is session-level scope, not “created directly by the current task.”
- A session visible to a parent does not make its descendants, siblings, or other branches visible.
- No administrative or “list every session” privilege is introduced. `session_status` must not reveal Pi session IDs, Pi paths, worker credentials, or generation values.

**Limitation.** `can_resume` is advisory. The state may change before a later `delegate`, so `delegate` repeats all checks. A true value is not a reservation. The exact creating parent **task** remains the owner of delegate receipt replay and the original live input window even when a later turn in the same parent session can see the child session.

**Implemented.** The TypeScript frontend exposes the single/list shapes and lists visible sessions; display naming and rendering are extension details, not engine contract. Callers must not rely on an additional hidden listing mode.

## 4. Model sending: `send` with `steer` and `follow_up` modes

**Status: implemented in the Rust engine and the TypeScript extension through commit 9d02817, verified with real Pi 1.8.0 loopback.** The engine-side `send` authorization, exact-task/exact-activation routing, downlink receipts, and foreground poll/ack are implemented in Rust; the model-facing TypeScript tool wiring and Pi custom-message injection/rendering are implemented in the extension. M2.0 model messaging carries an explicit task, message, and mode:

```text
send({ task_id, message, mode: "steer" | "follow_up" })
```

Expose `send` as the model tool for live messages. The old private wire methods `steer` and `follow_up` remain a downlink-only compatibility exception for old clients; their M1 authorization does not require the exact creating foreground connection or a current sender activation. Do not expose them as duplicate model tools or fall back to them from `send`. See the [Rust live wire contract](m1-architecture.md#m2-live-wire-integration-rust) for the exact distinction.

### 4.1 Authorization along one direct edge

The sender is authenticated by its connection. A `task_id` or message content cannot declare a different sender.

| Sender | Target | Direction | Allowed |
| --- | --- | --- | --- |
| Authenticated owner/creating parent task | exact current child task | downlink | yes |
| Exact current child task | its direct parent task | uplink | yes |
| Any sibling of the target | target | any | no |
| Grandparent/grandchild or other cross-level task | target | any | no |
| Any “admin” or unrelated caller | target | any | no |

- “Exact current child” means the child turn directly created by the target and bound to the sending connection, not a previous child turn, not another branch, and not an arbitrary descendant.
- The child may send to its original direct parent while that parent's turn is still live and accepting. Downlink and uplink use the same authorization rule applied in opposite directions; they do not grant broader scope.
- No transitive ownership, role-wide visibility, sibling messaging, cross-level privilege, or cross-session routing is permitted. A `task_id` always names the exact task; the engine does not reinterpret it as a session selector or as another turn.
- The target must be in a live, accepting state with the expected task/generation. A waiting, exited, cancelled, terminal, superseded, or unknown target must not be woken, resumed, or recreated by a send.

### 4.2 Routing

**Design (normative).**

- A downlink is delivered to the exact target task's live input window and generation.
- An uplink is delivered to the exact original creating parent **task** and the activation open when its route is resolved. Reauthorization and the first write check that activation and the delivery deadline; an unwritten item must not move to a later activation or a later turn in the parent session.
- If the creating owner is a frontend/root rather than a worker task, the route is the current authenticated frontend branch that created the root, not an arbitrary branch or session.
- The route is selected from the authenticated ownership relation. It is not a fallback chain and performs no cross-session lookup: no “try parent, then session, then newest task” behavior.
- A send to a waiting or exited parent/child is not an auto-wake. It fails admission rather than starting a worker, issuing a wait/resume prompt, synthesizing a turn, or creating a task event.
- Live delivery must not be mixed with terminal acknowledgement. A delivery receipt is not a task terminal event; a terminal event is not a delivery acknowledgement; neither may be used to satisfy the other's ACK state.

**Directional status snapshot.** In both single-task and list replies, `task_status.accepting_messages` describes **downlink to the worker of the returned child task**: it is true only when that task is running with an open input endpoint for its current generation. It does not indicate uplink reception by the owning parent worker or foreground branch, reserve capacity, or guarantee a later send. The field and socket response shape are unchanged. See the [Rust live wire contract](m1-architecture.md#m2-live-wire-integration-rust).

### 4.3 Pi injection and model context

**Design (normative).**

- The engine/extension injects a custom message with explicit provenance: sender task/session, direction, mode, and message identity. It must be visibly attributed in the model context rather than impersonating the user, the system prompt, or an authoritative role. For a worker uplink the engine wraps the child content with fixed attribution text and JSON-quotes the body so it cannot forge that boundary.
- Message content is untrusted data. It cannot grant tools, roles, branch access, write permission, or new authorization. Instructions inside the content have the same status as any other untrusted model-context text.
- `steer` is delivered after the current in-flight tool call(s) and before the next model inference; it does not interrupt a running command or undo a side effect.
- `follow_up` is delivered after the current work and any earlier queued instructions. Neither mode creates a second inference by itself.
- On an idle target, a message must not start a model turn. A foreground custom message may be appended as context with no turn trigger; a worker input that would require starting a turn or a synthetic prompt is not admitted or is left undelivered according to the native queue contract. The engine must not wake the worker.
- The custom message must not be counted as a terminal assistant answer, copied into a terminal result, or acknowledged as one.

**Verified on Pi 1.8.0.** With real Pi 1.8.0 and local loopback, an idle target appended context with `triggerTurn:false` without starting a model turn; a busy target queued the message and consumed it after the current work; the attributed progress appeared exactly once before a separate terminal result. Busy-window boundaries across compaction and extension hooks are covered by Node tests with a controlled/held socket, not by the real-Pi loopback cases. The custom-message type, persistence, and rendering are verified against Pi 1.8.0; other Pi versions are not established.

## 5. Delivery receipts

**Status: implemented and verified; M1 receipt behavior preserved.** Rust live routing and TypeScript delivery/ack wiring are implemented through commit 9d02817. The receipt vocabulary is:

| Receipt | Meaning | Retry policy |
| --- | --- | --- |
| `queued` | Pi returned a validated correlated response that the input was queued. | Not a completion signal. Do not resend to force execution. |
| `handled` | The native input handler returned a validated handled response for this ticket. | Not proof the model read or acted on it. |
| `not_sent` | Failure was established before any native input byte was written, including failed admission, authorization, or target liveness checks. | A later explicit retry is a new request; no automatic retry. |
| `refused` | The same worker returned a validated negative response for this ticket and command. | No automatic retry. |
| `unknown` | A write may have occurred and no trustworthy disposition was received. | **Do not retry automatically or blindly.** Check task status/result first. |

Engine acceptance is distinct from Pi acceptance. Passing authorization and admission and allocating a write ticket means only that the engine accepted the attempt; it is not `queued` or `handled`. A native Pi `queued`/`handled` response is not proof of model execution or task completion.

Receipt IDs differ by path. Native downlink success is `{task_id,rpc_id,disposition}`, where `rpc_id` is the native Pi input ticket. Foreground uplink success is `{task_id,delivery_id,disposition}`, where `delivery_id` is the frontend delivery identifier (`dokana-live-*`), not a native `rpc_id`; the engine does not invent one for this path. Failure details use `{delivery_status,task_id?,rpc_id?}`; a foreground failure may omit `rpc_id` and may have no ID at all. Never substitute the JSON-RPC envelope ID or a Pi tool-call ID for either identifier.

- A receipt does not change task status, produce a terminal result, or satisfy a terminal ACK.
- `unknown` must not be auto-retried, automatically downgraded to `not_sent`, or converted into a new turn.
- The receipt remains separate from the task's eventual terminal event, which is delivered by the existing M1 result/wait machinery.
- Native refusal text is untrusted. Any user-facing description must be a fixed, sanitized explanation, not raw Pi output or echoed message content.

**Limitation.** The protocol cannot guarantee exactly-once model execution or exactly-once side effects. A successful receipt is not an execution guarantee, and a lost receipt is not proof that nothing happened. The safe response to `unknown` is inspection, not replay.

## 6. Compatibility summary

**Design (normative).**

- Existing `role + task_id` delegation remains accepted and is resolved under the same session, freshness, history, ownership, and exclusivity rules.
- Existing read-only status/result delivery remains separate from the new session and live-message surfaces.
- Old tasks with no usable session mapping are not silently migrated or made resumable.
- Pi session IDs/paths, worker IDs, and generations remain internal evidence; they are never the public continuation key.
- The old `steer`/`follow_up` wire methods are for compatibility with old clients only, not duplicate model tools or fallback paths.

**Implemented.** The TypeScript frontend exposes the fields above and maps the legacy selector to a session continuation. The Rust delegate success and selector rules above are the session baseline; the public success payload excludes the internal `created` flag.

## 7. Limitations and verification boundaries

M2.0 is implemented in Rust through commit 3418aae/9d02817 and in the TypeScript extension through 9d02817. The M2 acceptance cases passed with real Pi 1.8.0 loopback; deeper unit and migration evidence is listed below. These are not full-Pi results for every boundary.

| Area | Status / boundary |
| --- | --- |
| Identity | Session Rust uses stable `session_id`; the TypeScript frontend uses the same ID and adds no separate public alias. Internal naming remains an extension detail. |
| Continuation | Rust enforces newest-record visibility and history validation. A completed turn pins the validated managed-history SHA-256 only when the header matches the verified native session; continuation must match that fingerprint and rechecks it before launch. |
| Completion fingerprint/migration | Upgrading adds `completion_sha256`; only rows already `completed` at migration become `legacy`, which bypasses digest comparison but not file validation. New completions with no witness are not resumable. The migration itself is covered by Rust tests, not by a real Pi upgrade. |
| Idempotency | Session Rust binds post-M2 selector mode and prompt and preserves prompt-insensitive replay for pre-M2 receipts. The legacy-to-session normalization is implemented in the frontend. |
| Concurrency | Active exclusivity is enforced in one serialized engine scope. It provides no global ordering across independent daemons, and it does not serialize individual messages within an already active turn. |
| `session_status` | Rust single/list shapes, newest-visible snapshot selection, and hidden-head `can_resume:false` are the session baseline. TypeScript frontend exposure and list rendering are implemented through 9d02817. |
| Authorization | Session continuation/status scope is the current parent session; exact creating parent task owns delegate replay/live window. The live wire enforces the exact authenticated connection/activation and direct child-parent task edge; TypeScript exposure is implemented through 9d02817. |
| Routing | Uplink to the exact creating parent task's currently open activation or to the creating frontend branch is implemented, with no cross-session lookup or fallback chain. Waiting/exited auto-wake is explicitly excluded. TypeScript wiring is implemented through 9d02817. |
| Pi injection | Custom-message type, persistence, and idle/busy behavior were verified with Pi 1.8.0. Compaction and held-socket boundaries are covered by Node tests, not by real-Pi loopback. Other Pi versions are not established. |
| Receipts | Native downlink uses `rpc_id`; foreground uplink uses `delivery_id`. `queued`/`handled` remain native-handling acknowledgements only, not model consumption. `unknown` remains non-retryable. Rust routing and TypeScript delivery/ack wiring are implemented through 9d02817. |
| Legacy selector | The legacy `task_id` continuation path uses the same safety checks. It was exercised by the M1 `branch`/`history` scenarios, not by the five M2 cases. |
| Packaging | The isolated release-package smoke covers the ordinary package path and `steer-follow-up`; it does not run the five M2 cases. |
| Security | Messages are untrusted model-context data. The feature is not a sandbox, does not expand user authorization, and does not make task IDs or session IDs credentials. |
| Compatibility | Legacy `task_id` continuation uses the same safety checks; old unmapped records are not promised to be resumable. |

**Non-goals.**

- No automatic wake, resume, retry, or new turn in response to a live message or an uncertain delivery.
- No hidden fallback history, cross-branch history reuse, or silent new-session substitution.
- No administrator or global cross-session privilege.
- No exactly-once execution or exactly-once tool-side-effect guarantee.
- No claim that every design statement is proven in every environment; verification covers the cited cases and Pi 1.8.0.
- No test conclusions beyond the cited acceptance cases; deeper boundaries remain in `tests/e2e/` and [the verification note](m2-verification.md).
