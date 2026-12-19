from __future__ import annotations

import json
import time
import uuid
from dataclasses import asdict, dataclass, replace
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple


class RetryableError(Exception):
    """A transport or dependency failure that is safe to retry immediately/with backoff."""


class PermanentError(Exception):
    """A deterministic validation/fencing failure that must go straight to dead-letter."""


class UncertainDeliveryError(Exception):
    """Transport timed out or disconnected after dispatch; side-effect outcome is unknown.

    Critical invariant: an uncertain delivery must NEVER be silently treated as either
    completed or safe to blindly re-execute without first reconciling remote state.
    """


@dataclass(frozen=True)
class Command:
    command_id: str
    name: str
    payload: Dict[str, Any]
    attempt: int = 0


@dataclass
class ExecutionResult:
    command_id: str
    state: str
    attempts: int
    result: Any = None
    error: Optional[str] = None
    idempotency_hit: bool = False
    duration_ms: float = 0.0


@dataclass
class Event:
    event_id: str
    event_type: str
    command_id: str
    timestamp_ms: int
    data: Dict[str, Any]

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


def verify_event_ordering(events: Iterable[Event]) -> List[str]:
    """Audit causal state-machine invariants across an event stream.

    Invariants checked per command:
    1. First non-duplicate event must be ``outbox_enqueued`` (or recovered state).
    2. ``dispatch`` attempt numbers must strictly increment starting at >=1.
    3. No ``dispatch`` may occur after a terminal state (``completed``, ``dead_letter``, ``cancelled``).
    4. While in ``uncertain`` state, no new ``dispatch`` may occur before ``reconciled_completed``
       or ``reconciled_not_applied``.
    """
    violations: List[str] = []
    terminal_types = {"completed", "dead_letter", "cancelled"}
    per_cmd_enqueued: Dict[str, bool] = {}
    per_cmd_terminal: Dict[str, str] = {}
    per_cmd_uncertain: Dict[str, bool] = {}
    per_cmd_last_attempt: Dict[str, int] = {}

    for idx, ev in enumerate(events):
        cid = ev.command_id
        etype = ev.event_type
        if etype == "outbox_enqueued":
            per_cmd_enqueued[cid] = True
            continue
        if not per_cmd_enqueued.get(cid, False):
            violations.append("event[%d] %s for %s before outbox_enqueued" % (idx, etype, cid))

        if etype == "dispatch":
            if cid in per_cmd_terminal:
                violations.append(
                    "event[%d] dispatch for %s after terminal state %s"
                    % (idx, cid, per_cmd_terminal[cid])
                )
            if per_cmd_uncertain.get(cid, False):
                violations.append(
                    "event[%d] blind dispatch for %s while delivery state is uncertain" % (idx, cid)
                )
            attempt = int(ev.data.get("attempt", 0))
            prev = per_cmd_last_attempt.get(cid, 0)
            if attempt <= prev:
                violations.append(
                    "event[%d] non-monotonic attempt %d <= %d for %s" % (idx, attempt, prev, cid)
                )
            per_cmd_last_attempt[cid] = attempt
        elif etype == "uncertain_delivery":
            per_cmd_uncertain[cid] = True
        elif etype == "reconciled_completed":
            per_cmd_uncertain[cid] = False
            per_cmd_terminal[cid] = "completed"
        elif etype == "reconciled_not_applied":
            per_cmd_uncertain[cid] = False
        elif etype in terminal_types:
            per_cmd_uncertain[cid] = False
            per_cmd_terminal[cid] = etype

    return violations


class ReliableCommandBus:
    """A deterministic command outbox with explicit journaled state transitions and replay."""

    TERMINAL_STATES = {"completed", "dead_letter", "cancelled"}

    def __init__(self, backoff_base_ms: int = 0):
        self.backoff_base_ms = max(0, backoff_base_ms)
        self.commands: Dict[str, Command] = {}
        self.states: Dict[str, str] = {}
        self.results: Dict[str, ExecutionResult] = {}
        self.attempts_made: Dict[str, int] = {}
        self.events: List[Event] = []

    def _record(self, event_type: str, command_id: str, **data: Any) -> None:
        self.events.append(
            Event(
                event_id=str(uuid.uuid4()),
                event_type=event_type,
                command_id=command_id,
                timestamp_ms=int(time.time() * 1000),
                data=data,
            )
        )

    def submit(self, name: str, payload: Dict[str, Any], command_id: Optional[str] = None) -> str:
        command_id = command_id or str(uuid.uuid4())
        existing = self.commands.get(command_id)
        if existing is not None:
            if existing.name != name or existing.payload != payload:
                raise ValueError("command id reused with a different payload: " + command_id)
            self._record("outbox_duplicate", command_id, name=name)
            return command_id
        copied_payload = dict(payload)
        self.commands[command_id] = Command(command_id, name, copied_payload)
        self.states[command_id] = "pending"
        self.attempts_made[command_id] = 0
        self._record("outbox_enqueued", command_id, name=name, payload=copied_payload)
        return command_id

    def cancel(self, command_id: str, reason: str = "cancelled by caller") -> ExecutionResult:
        if command_id not in self.commands:
            raise KeyError("unknown command: " + command_id)
        current_state = self.states.get(command_id, "pending")
        if current_state in self.TERMINAL_STATES:
            return self.results[command_id]
        if current_state == "uncertain":
            raise RuntimeError("cannot cancel uncertain command before reconciliation: " + command_id)
        attempts = self.attempts_made.get(command_id, 0)
        res = ExecutionResult(command_id, "cancelled", attempts, error=reason)
        self.states[command_id] = "cancelled"
        self.results[command_id] = res
        self._record("cancelled", command_id, attempts=attempts, reason=reason)
        return res

    def reconcile(
        self,
        command_id: str,
        probe: Callable[[Command], Tuple[bool, Any]],
    ) -> ExecutionResult:
        """Resolve an ``uncertain`` command using a read-only state probe.

        ``probe(command)`` returns ``(applied, observed_result)``:
        * If ``applied`` is True, marks the command ``completed`` without re-running the side effect.
        * If ``applied`` is False, transitions back to ``pending`` so ``execute`` can safely retry.
        """
        if command_id not in self.commands:
            raise KeyError("unknown command: " + command_id)
        if self.states.get(command_id) != "uncertain":
            raise RuntimeError("command is not in uncertain state: " + command_id)
        command = self.commands[command_id]
        attempts = self.attempts_made.get(command_id, 1)
        applied, observed = probe(command)
        if applied:
            completed = ExecutionResult(command_id, "completed", attempts, result=observed)
            self.states[command_id] = "completed"
            self.results[command_id] = completed
            self._record("reconciled_completed", command_id, attempts=attempts, result=observed)
            return completed
        self.states[command_id] = "pending"
        self._record("reconciled_not_applied", command_id, attempts=attempts)
        return ExecutionResult(command_id, "pending", attempts)

    def execute(
        self,
        command_id: str,
        handler: Callable[[Command], Any],
        max_attempts: int = 3,
    ) -> ExecutionResult:
        if command_id not in self.commands:
            raise KeyError("unknown command: " + command_id)
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")

        state = self.states.get(command_id)
        cached = self.results.get(command_id)
        if cached is not None and state == "completed":
            self._record("idempotency_hit", command_id, attempts=cached.attempts)
            return replace(cached, idempotency_hit=True, duration_ms=0.0)
        if state in ("dead_letter", "cancelled"):
            return self.results[command_id]
        if state == "uncertain":
            raise RuntimeError(
                "command %s is in uncertain state; call reconcile() before re-executing" % command_id
            )

        command = self.commands[command_id]
        attempts = self.attempts_made.get(command_id, 0)
        start_ns = time.perf_counter_ns()

        while attempts < max_attempts:
            attempts += 1
            self.attempts_made[command_id] = attempts
            attempt_command = replace(command, attempt=attempts)
            self.states[command_id] = "in_flight"
            self._record("dispatch", command_id, attempt=attempts, name=command.name)
            try:
                result = handler(attempt_command)
            except UncertainDeliveryError as exc:
                duration_ms = (time.perf_counter_ns() - start_ns) / 1e6
                uncertain_res = ExecutionResult(
                    command_id, "uncertain", attempts, error=str(exc), duration_ms=duration_ms
                )
                self.states[command_id] = "uncertain"
                self.results[command_id] = uncertain_res
                self._record(
                    "uncertain_delivery",
                    command_id,
                    attempt=attempts,
                    error=str(exc),
                    duration_ms=round(duration_ms, 4),
                )
                return uncertain_res
            except RetryableError as exc:
                self._record("retryable_failure", command_id, attempt=attempts, error=str(exc))
                if attempts >= max_attempts:
                    duration_ms = (time.perf_counter_ns() - start_ns) / 1e6
                    return self._dead_letter(command_id, attempts, str(exc), duration_ms)
                delay_ms = self.backoff_base_ms * (2 ** (attempts - 1))
                self._record("retry_scheduled", command_id, attempt=attempts, delay_ms=delay_ms)
                continue
            except Exception as exc:
                duration_ms = (time.perf_counter_ns() - start_ns) / 1e6
                return self._dead_letter(command_id, attempts, str(exc), duration_ms)

            duration_ms = (time.perf_counter_ns() - start_ns) / 1e6
            completed = ExecutionResult(
                command_id, "completed", attempts, result=result, duration_ms=duration_ms
            )
            self.states[command_id] = "completed"
            self.results[command_id] = completed
            self._record(
                "completed",
                command_id,
                attempts=attempts,
                result=result,
                duration_ms=round(duration_ms, 4),
            )
            return completed

        duration_ms = (time.perf_counter_ns() - start_ns) / 1e6
        return self._dead_letter(command_id, attempts, "attempt budget exhausted", duration_ms)

    def _dead_letter(
        self, command_id: str, attempts: int, error: str, duration_ms: float = 0.0
    ) -> ExecutionResult:
        result = ExecutionResult(
            command_id, "dead_letter", attempts, error=error, duration_ms=duration_ms
        )
        self.states[command_id] = "dead_letter"
        self.results[command_id] = result
        self._record(
            "dead_letter",
            command_id,
            attempts=attempts,
            error=error,
            duration_ms=round(duration_ms, 4),
        )
        return result

    def event_counts(self) -> Dict[str, int]:
        counts: Dict[str, int] = {}
        for event in self.events:
            counts[event.event_type] = counts.get(event.event_type, 0) + 1
        return counts

    def write_journal(self, path: str) -> None:
        with open(path, "w", encoding="utf-8") as handle:
            for event in self.events:
                handle.write(json.dumps(event.as_dict(), ensure_ascii=True) + "\n")

    @staticmethod
    def replay_journal(path: str) -> Dict[str, str]:
        """Rebuild the last observed state per command from a JSONL journal."""
        states: Dict[str, str] = {}
        terminal = {
            "completed": "completed",
            "reconciled_completed": "completed",
            "dead_letter": "dead_letter",
            "cancelled": "cancelled",
        }
        with open(path, "r", encoding="utf-8") as handle:
            for line in handle:
                if not line.strip():
                    continue
                event = json.loads(line)
                cid = event["command_id"]
                event_type = event["event_type"]
                if event_type in terminal:
                    states[cid] = terminal[event_type]
                elif event_type == "uncertain_delivery":
                    states[cid] = "uncertain"
                elif event_type == "reconciled_not_applied":
                    states[cid] = "pending"
                elif event_type == "dispatch":
                    if states.get(cid) not in ("completed", "dead_letter", "cancelled", "uncertain"):
                        states[cid] = "in_flight"
                elif event_type == "outbox_enqueued":
                    states.setdefault(cid, "pending")
        return states

    @classmethod
    def recover_from_journal(cls, path: str, backoff_base_ms: int = 0) -> "ReliableCommandBus":
        """Reconstruct a full ReliableCommandBus instance after a simulated process restart."""
        bus = cls(backoff_base_ms=backoff_base_ms)
        with open(path, "r", encoding="utf-8") as handle:
            for line in handle:
                if not line.strip():
                    continue
                raw = json.loads(line)
                ev = Event(
                    event_id=raw["event_id"],
                    event_type=raw["event_type"],
                    command_id=raw["command_id"],
                    timestamp_ms=int(raw["timestamp_ms"]),
                    data=dict(raw.get("data") or {}),
                )
                bus.events.append(ev)
                cid = ev.command_id
                etype = ev.event_type
                data = ev.data

                if etype == "outbox_enqueued":
                    bus.commands[cid] = Command(
                        command_id=cid,
                        name=str(data.get("name", "unknown")),
                        payload=dict(data.get("payload") or {}),
                    )
                    bus.states[cid] = "pending"
                    bus.attempts_made[cid] = 0
                elif etype == "dispatch":
                    bus.attempts_made[cid] = max(
                        bus.attempts_made.get(cid, 0), int(data.get("attempt", 1))
                    )
                    # An interrupted in-flight dispatch with no completion becomes uncertain on crash recovery!
                    bus.states[cid] = "uncertain"
                    bus.results[cid] = ExecutionResult(
                        cid, "uncertain", bus.attempts_made[cid], error="interrupted in_flight on crash"
                    )
                elif etype == "retry_scheduled":
                    bus.states[cid] = "pending"
                elif etype == "uncertain_delivery":
                    attempts = int(data.get("attempt", bus.attempts_made.get(cid, 1)))
                    bus.states[cid] = "uncertain"
                    bus.results[cid] = ExecutionResult(
                        cid, "uncertain", attempts, error=str(data.get("error", "uncertain"))
                    )
                elif etype == "reconciled_not_applied":
                    bus.states[cid] = "pending"
                elif etype in ("completed", "reconciled_completed"):
                    attempts = int(data.get("attempts", bus.attempts_made.get(cid, 1)))
                    res = ExecutionResult(
                        cid,
                        "completed",
                        attempts,
                        result=data.get("result"),
                        duration_ms=float(data.get("duration_ms", 0.0)),
                    )
                    bus.states[cid] = "completed"
                    bus.results[cid] = res
                elif etype == "dead_letter":
                    attempts = int(data.get("attempts", bus.attempts_made.get(cid, 1)))
                    res = ExecutionResult(
                        cid,
                        "dead_letter",
                        attempts,
                        error=str(data.get("error", "dead_letter")),
                        duration_ms=float(data.get("duration_ms", 0.0)),
                    )
                    bus.states[cid] = "dead_letter"
                    bus.results[cid] = res
                elif etype == "cancelled":
                    attempts = int(data.get("attempts", bus.attempts_made.get(cid, 0)))
                    res = ExecutionResult(
                        cid,
                        "cancelled",
                        attempts,
                        error=str(data.get("reason", "cancelled")),
                    )
                    bus.states[cid] = "cancelled"
                    bus.results[cid] = res
        return bus
