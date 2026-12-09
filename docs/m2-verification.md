# M2 verification note

Scope: real Pi 1.8.0 with a local loopback provider, run from the source tree with the M2 extensions present, an isolated `HOME`, session directory, workspace, engine state, and no remote model or credentials. This is not a release-tarball run.

## M2 acceptance cases

All five cases passed:

```sh
python3 tests/e2e/m2.py direct
python3 tests/e2e/m2.py sessions
python3 tests/e2e/m2.py backend
python3 tests/e2e/m2.py abort-steer
python3 tests/e2e/m2.py abort-follow-up
```

| Case | Observation |
| --- | --- |
| `direct` | Foreground uplink `dokana-live-1` carried no native `rpc_id`; downlinks were `dokana-input-3`/`dokana-input-4`. The rendered Alfred model probe contained exactly one `sample-714 halfway` before a separate `final verdict 927`. Idle progress did not trigger a model turn. |
| `sessions` | Session S1 `6921510e…` created initial T1 and then T2 `d5de992b…` with the same history prefix; T2 retained `examine violet` and `violet evidence 314`. Independent S2/T3 `6d8e2711…` remained isolated. |
| `backend` | Worker parent and child both addressed the child task `da09e4bd…`, with receipts `dokana-input-5` (downlink) and `dokana-input-6` (uplink). `sector note 381` appeared preterminal, attributed to the child; a send to the parked parent returned `not_sent`; the terminal result ended with `sector finished`. |
| `abort-steer` / `abort-follow-up` | After a queued uplink receipt, aborting the busy foreground and attempting in-place navigation did not leak the message into sibling provider requests or persisted entries. |

## Supporting checks

| Check | Result |
| --- | --- |
| `cargo test` | 53 passed |
| Node extension tests | 28 passed |
| Original `tests/e2e/run.py all` | All 16 passed (Deep Worker pass) |
| `tests/e2e/live_transport.py` | Passed |
| `tests/e2e/package_preflight.py` | Passed |
| `tests/e2e/package_smoke.py` | Passed, building committed `9d0281765e99ff4f7ffc6bdaa8b17408baba5da6d7569bd9e346afe1aaf1ce41` |
| `tests/e2e/claim_window.py` | Passed with the debug engine after `env -u DOKANA_ENGINE`; earlier failures came from a stale release `DOKANA_ENGINE`, not the test logic |

## Evidence boundaries

- Pi exposes no per-message discard receipt. If busy pending progress cannot be proven removed, in-place same-session navigation is conservatively blocked until that entry is consumed or the session is replaced. Unrelated queues are never cleared on Dokana's behalf.
- Idle acknowledgement after entering a custom branch was verified. Busy `steer`/`follow_up` messages remain queued and are not consumed early. `unknown` outcomes are never retried.
- No full M2 acceptance case was run through the installed tarball. The packaging smoke covers the ordinary package path and `steer-follow-up`, not the five M2 cases.
- Held-socket and compaction boundaries are covered by Node tests, not by the real-Pi loopback cases.
- The legacy `task_id` selector was exercised by the M1 `branch`/`history` scenarios, not by the five M2 cases.
- Older-database `completion_sha256` migration is covered by Rust tests, not by a real Pi upgrade.
- Results are specific to Pi 1.8.0. Other Pi versions are not covered.
