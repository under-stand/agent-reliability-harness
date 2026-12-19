from __future__ import annotations

import argparse
import json
import os
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

from .core import PermanentError, ReliableCommandBus, RetryableError


def run_demo(task_count: int) -> Tuple[Dict[str, Any], ReliableCommandBus]:
    bus = ReliableCommandBus(backoff_base_ms=10)
    invocations: Dict[str, int] = defaultdict(int)
    side_effects: Dict[str, int] = defaultdict(int)
    command_ids: List[str] = []
    for index in range(task_count):
        command_ids.append(bus.submit("tool.call", {"task_index": index}, "task-%03d" % index))

    def handler(command: Any) -> Dict[str, Any]:
        invocations[command.command_id] += 1
        index = int(command.payload["task_index"])
        if index % 11 == 0:
            raise PermanentError("invalid target")
        if index % 4 == 0 and command.attempt == 1:
            raise RetryableError("temporary relay disconnect")
        side_effects[command.command_id] += 1
        return {"ok": True, "task_index": index}

    results = [bus.execute(command_id, handler, max_attempts=3) for command_id in command_ids]
    for result in results:
        if result.state == "completed":
            bus.execute(result.command_id, handler, max_attempts=3)
    succeeded = [item for item in results if item.state == "completed"]
    recovered = [item for item in succeeded if item.attempts > 1]
    dead_letters = [item for item in results if item.state == "dead_letter"]
    extra_invocations = sum(max(0, count - 1) for count in invocations.values())
    duplicate_side_effects = sum(max(0, count - 1) for count in side_effects.values())
    return {
        "tasks": task_count,
        "succeeded": len(succeeded),
        "dead_letters": len(dead_letters),
        "success_rate": round(len(succeeded) / float(task_count), 4) if task_count else 0.0,
        "retry_recovery_rate": round(len(recovered) / float(task_count), 4) if task_count else 0.0,
        "handler_invocations": sum(invocations.values()),
        "extra_handler_invocations": extra_invocations,
        "duplicate_side_effects": duplicate_side_effects,
        "idempotency_hits": bus.event_counts().get("idempotency_hit", 0),
        "event_counts": bus.event_counts(),
        "results": [item.__dict__ for item in results],
        "journal_states": {item: bus.states[item] for item in command_ids},
    }, bus


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Run deterministic Agent reliability evaluation")
    parser.add_argument("--tasks", type=int, default=20)
    parser.add_argument("--journal", default="")
    args = parser.parse_args(argv)
    if args.tasks < 0:
        parser.error("tasks must be non-negative")
    report, bus = run_demo(args.tasks)
    if args.journal:
        output_dir = os.path.dirname(args.journal)
        if output_dir:
            os.makedirs(output_dir, exist_ok=True)
        bus.write_journal(args.journal)
        report["journal"] = args.journal
    print(json.dumps(report, ensure_ascii=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
