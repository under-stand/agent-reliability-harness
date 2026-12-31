"""Cross-PID-Namespace SHM Orphan Fencing, `V ⊂ VA` Tool Capability Gate & Compute-First Prefetch.

Zero-dependency reliability primitives capturing three production runtime invariants:

1. **Cross-PID-Namespace SHM Orphan-Sweep Guard** (`LMCache#7864` pattern):
   - When a serving server and worker share `/dev/shm` (`--ipc=host`) across isolated PID namespaces
     (no `--pid=host`), `os.kill(pid, 0)` raises `ProcessLookupError` and `/proc/<pid>/maps` hides
     the peer container's live mapping. Encoding the creator's `/proc/self/ns/pid` inode in hex inside
     the segment name (`/lmcache_kv_<pidns_hex>_<pid>_<counter>`) and skipping foreign or untagged
     segments guarantees **0 live-segment unlinks** across containers.
2. **Deterministic Tool Capability Containment Gate (`V ⊂ VA`)**:
   - Verifies that every agent-emitted tool invocation lies strictly inside the authorized capability
     manifest `V` (tool name, allowed argument keys, types, and policy predicates) before side effects.
3. **Compute-First Async Host-Prefetch Overlap Model**:
   - Models overlapped host-to-device DMA prefetch (`Engram` / tiered KV) vs synchronous stall, proving
     `+0.00 µs` stall when `prefetch_us <= compute_us` and exact residual stall otherwise.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import re
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

SHM_PREFIX = "/lmcache_kv_"
_TAGGED_RE = re.compile(r"^/?lmcache_kv_([0-9a-f]+)_(\d+)_\d+$")
_LEGACY_RE = re.compile(r"^/?lmcache_kv_(\d+)_\d+$")


def format_pidns_shm_name(pid: int, counter: int, pidns_hex: Optional[str]) -> str:
    if pid <= 0 or counter < 0:
        raise ValueError("pid must be > 0 and counter must be >= 0")
    if pidns_hex:
        return f"{SHM_PREFIX}{pidns_hex}_{pid}_{counter}"
    return f"{SHM_PREFIX}{pid}_{counter}"


def parse_pidns_shm_owner(shm_name: str) -> Tuple[Optional[str], Optional[int]]:
    m = _TAGGED_RE.match(shm_name)
    if m:
        return m.group(1), int(m.group(2))
    m_leg = _LEGACY_RE.match(shm_name)
    if m_leg:
        return None, int(m_leg.group(1))
    return None, None


class ShmOwnershipGuard:
    """Namespace-aware orphan SHM sweep policy."""

    def __init__(self, local_pidns_hex: Optional[str]) -> None:
        self.local_pidns_hex = local_pidns_hex

    def can_unlink(
        self,
        shm_name: str,
        pid_alive: Callable[[int], bool],
        other_process_maps: Callable[[str], bool],
    ) -> bool:
        seg_pidns, creator_pid = parse_pidns_shm_owner(shm_name)
        if creator_pid is None:
            return False
        if self.local_pidns_hex is not None:
            if seg_pidns is None or seg_pidns != self.local_pidns_hex:
                return False
        elif seg_pidns is not None:
            return False
        if pid_alive(creator_pid):
            return False
        if other_process_maps(shm_name):
            return False
        return True

    def sweep(
        self,
        candidates: Iterable[str],
        pid_alive: Callable[[int], bool],
        other_process_maps: Callable[[str], bool],
    ) -> Tuple[List[str], List[str]]:
        unlinked, kept = [], []
        for name in candidates:
            if self.can_unlink(name, pid_alive, other_process_maps):
                unlinked.append(name)
            else:
                kept.append(name)
        return unlinked, kept


@dataclass(frozen=True)
class ToolSpec:
    name: str
    required_keys: Set[str]
    optional_keys: Set[str]
    arg_types: Dict[str, type]
    requires_approval: bool = False


@dataclass(frozen=True)
class GateDecision:
    allowed: bool
    reason: str


class ToolCapabilityGate:
    """Deterministic `V ⊂ VA` authorization and schema-containment gate."""

    def __init__(self, authorized_specs: Iterable[ToolSpec]) -> None:
        self.specs: Dict[str, ToolSpec] = {s.name: s for s in authorized_specs}

    def check(self, tool_name: str, args: Dict[str, Any], *, human_approved: bool = False) -> GateDecision:
        spec = self.specs.get(tool_name)
        if spec is None:
            return GateDecision(False, f"unauthorized_tool:{tool_name}")
        allowed_keys = spec.required_keys | spec.optional_keys
        unknown = sorted(set(args.keys()) - allowed_keys)
        if unknown:
            return GateDecision(False, f"unexpected_arg_keys:{','.join(unknown)}")
        missing = sorted(spec.required_keys - set(args.keys()))
        if missing:
            return GateDecision(False, f"missing_required_keys:{','.join(missing)}")
        for k, v in args.items():
            expected_t = spec.arg_types.get(k)
            if expected_t is not None and not isinstance(v, expected_t):
                return GateDecision(False, f"type_mismatch:{k}")
        if spec.requires_approval and not human_approved:
            return GateDecision(False, "missing_human_approval")
        return GateDecision(True, "ok")


def evaluate_compute_first_prefetch(
    compute_us: float,
    prefetch_us: float,
    launch_overhead_us: float = 0.0,
) -> Dict[str, float]:
    """Compare synchronous host read vs Compute-First overlapped async prefetch."""
    if compute_us < 0 or prefetch_us < 0 or launch_overhead_us < 0:
        raise ValueError("timings must be >= 0")
    sync_total = compute_us + prefetch_us
    async_total = max(compute_us, prefetch_us) + launch_overhead_us
    stall_us = max(0.0, async_total - compute_us)
    return {
        "sync_total_us": round(sync_total, 3),
        "async_total_us": round(async_total, 3),
        "exposed_stall_us": round(stall_us, 3),
        "speedup_x": round(sync_total / async_total, 3) if async_total > 0 else 1.0,
    }


def main() -> None:
    guard = ShmOwnershipGuard(local_pidns_hex="f0000002")
    unlinked, kept = guard.sweep(
        [
            format_pidns_shm_name(245, 0, "f0000001"),  # live peer container worker
            format_pidns_shm_name(3, 0, None),          # untagged legacy segment
            format_pidns_shm_name(99, 1, "f0000002"),   # dead local orphan
        ],
        pid_alive=lambda _pid: False,
        other_process_maps=lambda _n: False,
    )
    gate = ToolCapabilityGate([
        ToolSpec("read_status", {"service"}, set(), {"service": str}),
        ToolSpec("restart_service", {"service"}, {"force"}, {"service": str, "force": bool}, requires_approval=True),
    ])
    summary = {
        "shm_sweep": {"unlinked": unlinked, "kept": kept},
        "tool_gate_allowed": gate.check("read_status", {"service": "vllm"}).allowed,
        "tool_gate_blocked_extra_arg": gate.check("read_status", {"service": "vllm", "cmd": "rm"}).reason,
        "compute_first_hidden_prefetch": evaluate_compute_first_prefetch(compute_us=420.0, prefetch_us=360.0),
    }
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
