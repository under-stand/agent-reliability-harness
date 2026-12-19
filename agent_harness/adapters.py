from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Set, Tuple

from .core import Command, PermanentError, RetryableError, UncertainDeliveryError


@dataclass
class SimulatedBrowserState:
    """Deterministic, sanitized model of a remote browser + approval relay session.

    Models key production boundaries from real phone/browser control bridges:
    * ``lease_id`` fencing: rejects commands carrying an expired device lease.
    * ``page_generation`` fencing: increments on every navigation so stale UI clicks
      targeting a previous page fail deterministically instead of clicking wrong elements.
    * ``applied_commands`` ledger: allows read-only state probes to reconcile uncertain
      post-commit timeouts without triggering duplicate side effects.
    """

    lease_id: str = "lease-gen-1"
    connected: bool = True
    current_url: str = "about:blank"
    page_generation: int = 0
    screenshots_taken: int = 0
    approvals_granted: Set[str] = field(default_factory=set)
    side_effect_log: List[Dict[str, Any]] = field(default_factory=list)
    applied_results: Dict[str, Dict[str, Any]] = field(default_factory=dict)


class BrowserBridgeAdapter:
    """Injected command handler + state probe for control-plane corpus evaluation."""

    def __init__(self, state: SimulatedBrowserState | None = None):
        self.state = state or SimulatedBrowserState()
        self.invocations: Dict[str, int] = {}

    def _record_side_effect(self, command: Command, detail: Dict[str, Any]) -> Dict[str, Any]:
        entry = {"command_id": command.command_id, "name": command.name, **detail}
        self.state.side_effect_log.append(entry)
        self.state.applied_results[command.command_id] = detail
        return detail

    def probe(self, command: Command) -> Tuple[bool, Any]:
        """Read-only reconciliation probe checking whether remote side effect took place."""
        if command.command_id in self.state.applied_results:
            return True, self.state.applied_results[command.command_id]
        return False, None

    def handle(self, command: Command) -> Dict[str, Any]:
        self.invocations[command.command_id] = self.invocations.get(command.command_id, 0) + 1
        payload = command.payload
        fault = payload.get("fault_injection")

        # 1. Deterministic fault injection for transport / uncertain timeout evaluation
        if fault == "transient_disconnect_once" and command.attempt == 1:
            raise RetryableError("websocket relay frame timeout before remote execution")
        if fault == "transient_always":
            raise RetryableError("persistent upstream relay outage")
        if fault == "uncertain_pre_commit_once" and command.attempt == 1:
            raise UncertainDeliveryError("socket EOF before remote ACK (not yet applied)")

        # 2. Session reconnect works even when disconnected or rotating lease
        if command.name == "session.reconnect":
            new_lease = str(payload.get("new_lease_id", "lease-gen-2"))
            self.state.connected = True
            self.state.lease_id = new_lease
            out = self._record_side_effect(
                command, {"reconnected": True, "lease_id": new_lease, "generation": self.state.page_generation}
            )
            return out

        if not self.state.connected:
            raise RetryableError("bridge disconnected; awaiting reconnect")

        # 3. Device lease fencing
        expected_lease = payload.get("lease_id", self.state.lease_id)
        if expected_lease != self.state.lease_id:
            raise PermanentError(
                "stale device lease: got %s, active %s" % (expected_lease, self.state.lease_id)
            )

        # 4. Command-specific execution
        if command.name == "browser.navigate":
            url = str(payload.get("url", ""))
            if not (url.startswith("https://") or url.startswith("http://127.0.0.1")):
                raise PermanentError("blocked navigation scheme or non-loopback HTTP: " + url)
            self.state.current_url = url
            self.state.page_generation += 1
            out = self._record_side_effect(
                command, {"url": url, "page_generation": self.state.page_generation}
            )
        elif command.name in ("browser.click", "browser.type"):
            expected_gen = payload.get("expected_generation")
            if expected_gen is not None and int(expected_gen) != self.state.page_generation:
                raise PermanentError(
                    "stale page generation: expected %s, current %d"
                    % (expected_gen, self.state.page_generation)
                )
            approval_id = payload.get("requires_approval")
            if approval_id and approval_id not in self.state.approvals_granted:
                raise PermanentError("missing required human approval: " + str(approval_id))
            out = self._record_side_effect(
                command,
                {
                    "action": command.name,
                    "selector": payload.get("selector"),
                    "page_generation": self.state.page_generation,
                },
            )
        elif command.name == "browser.screenshot":
            self.state.screenshots_taken += 1
            out = self._record_side_effect(
                command,
                {
                    "screenshot_index": self.state.screenshots_taken,
                    "url": self.state.current_url,
                    "page_generation": self.state.page_generation,
                },
            )
        elif command.name == "approval.grant":
            approval_id = str(payload["approval_id"])
            self.state.approvals_granted.add(approval_id)
            out = self._record_side_effect(command, {"approval_id": approval_id, "granted": True})
        else:
            raise PermanentError("unsupported command type: " + command.name)

        # Post-commit uncertain timeout: side effect DID execute on remote target,
        # but the ACK was lost over the network! Reconciliation must detect this and avoid re-running.
        if fault == "uncertain_post_commit_once" and command.attempt == 1:
            raise UncertainDeliveryError("remote applied side effect, but ACK dropped on relay")

        return out
