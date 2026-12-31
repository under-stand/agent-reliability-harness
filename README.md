# Agent Reliability Harness

A zero-dependency Python control-plane reliability harness for tool-using agents.

It models and tests the exact failure boundaries that break real browser/mobile agent bridges and multi-branch LLM serving runtimes in production:

* **Durable Command Outbox & Idempotency**: stable `command_id` identity, payload-collision rejection, and zero duplicate side effects across retries and process restarts.
* **Explicit `uncertain` Delivery State & Reconciliation**: post-dispatch network timeouts enter an explicit `uncertain` state that **blocks blind re-execution** until a read-only state probe reconciles whether the remote side effect landed.
* **Page-Generation & Device-Lease Fencing (`BrowserBridgeAdapter`)**: prevents stale UI clicks after navigation (`expected_generation != page_generation`) and rejects expired relay leases (`lease_id` fencing).
* **Retryable vs. Permanent Failures, Cancellation & Dead-Letters**: exponential backoff scheduling with full event visibility.
* **Auditable JSONL Event Journal & Crash-Restart Recovery**: `recover_from_journal()` reconstructs full outbox state after a simulated process crash and verifies causal state-machine invariants (`verify_event_ordering()`).
* **Contiguous Prefix Watermark Sync & Anti-Double-Fault Load Shedding (`watermark_and_shedding.py`)**: prevents silent item loss under out-of-order batch failures via contiguous timestamp-group watermarks + pre-fetch digest deduplication + binary blob fast-loading, and isolates telemetry observer faults on RPC queue-timeout shedding paths.
* **Multi-Branch Agentic KV/State Lease Fencing & Tiered-KV Promotion Saga (`branch_kv_saga.py`)**: prevents zombie parallel tool/reasoning branches from overwriting compacted shared prefix KV / recurrent `Gated-DeltaNet` states via `(lease_id, snapshot_epoch)` fencing, and reconciles `uncertain` tiered KV DMA promotions (`SSD/DRAM -> HBM`) via read-only HBM digest probes with zero VRAM block leaks or double-allocations.
* **Cross-PID-Namespace SHM Fencing, `V ⊂ VA` Tool Capability Gate & Compute-First Prefetch (`shm_pidns_and_tool_gate.py`)**: encodes `/proc/self/ns/pid` inodes to stop `--ipc=host` cross-container SHM sweeps from unlinking live engines, enforces deterministic tool/schema/approval containment before dispatch, and models overlapped host-to-device prefetch (`+0.00 µs` exposed stall when hidden).

## Repository Structure

```text
agent-reliability-harness/
  agent_harness/
    core.py          # ReliableCommandBus, UncertainDeliveryError, reconcile(), recover_from_journal(), causal ordering audit
    adapters.py      # Sanitized BrowserBridgeAdapter with page-generation fencing, lease rotation, approval gates & probe()
    corpus_eval.py   # 24-task multi-scenario evaluator + crash-restart replay benchmark
    watermark_and_shedding.py # Contiguous prefix watermark syncer + anti-double-fault queue load shedder
    branch_kv_saga.py # Multi-branch KV/state (lease_id, snapshot_epoch) fencing & tiered-KV DMA promotion saga
    shm_pidns_and_tool_gate.py # Cross-PID-namespace SHM orphan guard, V⊂VA tool gate & Compute-First prefetch model
    demo.py          # Minimal 20-task synthetic command bus demo
  corpus/
    control_plane_tasks.json    # Fixed 24-task corpus (navigate, click, screenshot, approval, cancel, reconnect, uncertain ACK drop)
  results/
    control-plane-eval/         # Persisted events.jsonl, summary.json, and EXPERIMENT.md
  tests/
    test_bus.py                 # Unit & corpus invariant tests
    test_watermark_and_shedding.py # Contiguous watermark & observer fault-isolation tests
    test_branch_kv_saga.py      # Multi-branch snapshot-epoch lease fencing & uncertain DMA saga tests
    test_shm_pidns_and_tool_gate.py # Cross-PID-namespace SHM guard, V⊂VA tool gate & prefetch overlap tests
```

## Quick Start

```bash
# 1. Run full unit test suite (zero third-party dependencies)
python3 -m unittest discover -s tests -v

# 2. Run the 24-task browser/relay control-plane corpus + crash-restart replay evaluation
python3 -m agent_harness.corpus_eval \
  --corpus corpus/control_plane_tasks.json \
  --output-dir results/control-plane-eval

# 3. Run contiguous watermark recovery & anti-double-fault queue load-shedding verification
python3 -m agent_harness.watermark_and_shedding

# 4. Run multi-branch KV/state lease fencing & tiered-KV DMA promotion saga verification
python3 -m agent_harness.branch_kv_saga

# 5. Run cross-PID-namespace SHM guard, V⊂VA tool gate & Compute-First prefetch check
python3 -m agent_harness.shm_pidns_and_tool_gate

# 6. Optional minimal synthetic demo
python3 -m agent_harness.demo --tasks 20 --journal results/demo_events.jsonl
```

## Fixed 24-Task Control-Plane Evaluation Summary

See [`results/control-plane-eval/EXPERIMENT.md`](results/control-plane-eval/EXPERIMENT.md) and [`results/control-plane-eval/summary.json`](results/control-plane-eval/summary.json) for full persisted outputs:

* **Total tasks**: `24` (`17` completed, `5` deterministic dead-letters caught by safety/fencing gates, `2` user-cancelled before dispatch)
* **Transient transport recoveries**: `4` (including `1` pre-commit uncertain socket EOF safely retried after negative probe)
* **Post-commit uncertain ACK drops reconciled without re-execution**: `2` (`#confirm-order` and `appr-export` confirmed via read-only probe)
* **Safety & fencing catches (dead-lettered)**: stale page generation (`1`), stale device lease after reconnect (`1`), missing human approval (`1`), blocked `ftp://` scheme (`1`), exhausted upstream outage budget (`1`)
* **Duplicate side effects**: **`0`**
* **Causal event ordering violations**: **`0`**
* **Post-crash journal recovery idempotency hits**: **`17 / 17`** (`0` state mismatches)
