from __future__ import annotations

import argparse
import json
import math
import os
from collections import Counter
from typing import Any, Dict, List, Optional

from .adapters import BrowserBridgeAdapter
from .core import ReliableCommandBus, verify_event_ordering


def _percentile(sorted_vals: List[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(math.ceil((pct / 100.0) * len(sorted_vals))) - 1))
    return round(sorted_vals[idx], 4)


def run_corpus_evaluation(corpus_path: str, output_dir: str) -> Dict[str, Any]:
    with open(corpus_path, "r", encoding="utf-8") as handle:
        tasks: List[Dict[str, Any]] = json.load(handle)

    bus = ReliableCommandBus(backoff_base_ms=10)
    adapter = BrowserBridgeAdapter()
    latencies_ms: List[float] = []
    reconciled_post_commit = 0
    reconciled_pre_commit = 0

    # Phase 1: Enqueue and execute fixed control-plane corpus
    for spec in tasks:
        cid = bus.submit(spec["name"], spec["payload"], spec["command_id"])
        if spec.get("pre_action") == "cancel":
            bus.cancel(cid, reason="user aborted queued tool action")
            continue

        res = bus.execute(cid, adapter.handle, max_attempts=3)
        latencies_ms.append(res.duration_ms)

        if res.state == "uncertain":
            rec = bus.reconcile(cid, adapter.probe)
            if rec.state == "completed":
                reconciled_post_commit += 1
            else:
                reconciled_pre_commit += 1
                res2 = bus.execute(cid, adapter.handle, max_attempts=3)
                latencies_ms.append(res2.duration_ms)

    # Persist journal to disk
    os.makedirs(output_dir, exist_ok=True)
    journal_path = os.path.join(output_dir, "events.jsonl")
    bus.write_journal(journal_path)

    # Phase 2: Simulate process crash & restart from persisted JSONL journal,
    # then re-submit / replay completed commands to prove durable idempotency!
    recovered_bus = ReliableCommandBus.recover_from_journal(journal_path, backoff_base_ms=10)
    post_restart_idempotency_hits = 0
    for spec in tasks:
        cid = spec["command_id"]
        if recovered_bus.states.get(cid) == "completed":
            replay_res = recovered_bus.execute(cid, adapter.handle, max_attempts=3)
            if replay_res.idempotency_hit:
                post_restart_idempotency_hits += 1

    # Verify side-effect uniqueness and causal event ordering
    side_effect_counts = Counter(item["command_id"] for item in adapter.state.side_effect_log)
    duplicate_side_effects = sum(max(0, count - 1) for count in side_effect_counts.values())
    ordering_violations = verify_event_ordering(bus.events)
    replayed_states = ReliableCommandBus.replay_journal(journal_path)
    state_mismatch_after_replay = sum(
        1 for spec in tasks if replayed_states.get(spec["command_id"]) != bus.states.get(spec["command_id"])
    )

    sorted_lat = sorted(latencies_ms)
    state_distribution = Counter(bus.states.values())

    summary: Dict[str, Any] = {
        "corpus_path": corpus_path,
        "journal_path": journal_path,
        "total_tasks": len(tasks),
        "completed": state_distribution.get("completed", 0),
        "dead_letters": state_distribution.get("dead_letter", 0),
        "cancelled": state_distribution.get("cancelled", 0),
        "transient_retry_recoveries": sum(
            1
            for cid, res in bus.results.items()
            if res.state == "completed" and res.attempts > 1
        ),
        "uncertain_reconciled_post_commit": reconciled_post_commit,
        "uncertain_reconciled_pre_commit_retried": reconciled_pre_commit,
        "total_side_effects_applied": len(adapter.state.side_effect_log),
        "duplicate_side_effects": duplicate_side_effects,
        "ordering_violations": len(ordering_violations),
        "state_mismatch_after_replay": state_mismatch_after_replay,
        "post_restart_idempotency_hits": post_restart_idempotency_hits,
        "latency_ms": {
            "p50": _percentile(sorted_lat, 50.0),
            "p95": _percentile(sorted_lat, 95.0),
            "max": round(sorted_lat[-1], 4) if sorted_lat else 0.0,
        },
        "event_counts": bus.event_counts(),
    }

    summary_path = os.path.join(output_dir, "summary.json")
    with open(summary_path, "w", encoding="utf-8") as handle:
        json.dump(summary, handle, ensure_ascii=True, indent=2)
    return summary


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run fixed control-plane task corpus with browser/relay adapter and crash-replay audit"
    )
    parser.add_argument("--corpus", default="corpus/control_plane_tasks.json")
    parser.add_argument("--output-dir", default="results/control-plane-eval")
    args = parser.parse_args(argv)
    summary = run_corpus_evaluation(args.corpus, args.output_dir)
    print(json.dumps(summary, ensure_ascii=True, indent=2))
    if summary["duplicate_side_effects"] != 0 or summary["ordering_violations"] != 0:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
