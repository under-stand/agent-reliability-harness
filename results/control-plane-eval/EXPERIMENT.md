# Agent Control-Plane 24-Task Reliability & Crash-Replay Evaluation

Date: 2026-12-19

This report records the deterministic evaluation of `ReliableCommandBus` paired
with `BrowserBridgeAdapter` on `corpus/control_plane_tasks.json`, followed by a
simulated process crash and journal recovery from `events.jsonl`.

## Reproduction Command

```bash
python3 -m agent_harness.corpus_eval \
  --corpus corpus/control_plane_tasks.json \
  --output-dir results/control-plane-eval
```

## Key Invariants Verified

| Metric | Value | Requirement |
| --- | ---: | --- |
| Total corpus tasks | 24 | Navigation, screenshot, input, click, approval, cancel, reconnect |
| Completed commands | 17 | Includes 15 direct/retried completions + 2 post-commit uncertain reconciliations |
| Dead-lettered commands | 5 | Stale page generation, stale lease, missing approval, blocked `ftp://` scheme, exhausted outage |
| Cancelled commands | 2 | Pre-dispatch user abort |
| Transient retry recoveries | 4 | 3 WebSocket relay timeouts + 1 pre-commit uncertain EOF retried after negative probe |
| Post-commit uncertain ACK drops reconciled | 2 | `#confirm-order` & `appr-export` confirmed via read-only probe without re-running side effects |
| **Duplicate side effects** | **0** | **Hard zero** |
| **Causal event ordering violations** | **0** | **Hard zero (`verify_event_ordering`)** |
| **Post-restart replay idempotency hits** | **17 / 17** | **100% terminal state reconstruction (`0` mismatches)** |
| Handler dispatch latency (`p50` / `p95`) | `0.008 ms` / `0.025 ms` | Pure control-plane state-machine overhead |

## Why `uncertain` Is Not `retryable`

In `cmd-006` (`#confirm-order`, human-approved state mutation) and `cmd-019`
(`appr-export`), the remote target executed the mutation before the relay connection
dropped the ACK (`UncertainDeliveryError`). Treating that socket timeout as an
ordinary `RetryableError` would double-submit the action. Instead, the outbox
transitions to `uncertain`, rejects blind `execute()` calls, runs `adapter.probe()`,
records `reconciled_completed`, and preserves `duplicate_side_effects == 0`.
