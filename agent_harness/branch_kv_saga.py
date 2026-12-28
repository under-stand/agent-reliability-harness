"""Multi-Branch Agentic KV/State Lease Fencing & Crash-Consistent BraidKV Tier-Promotion Saga.

Models two production failure modes in tree-search / parallel-tool-calling LLM agents:
1. **Zombie Branch State Corruption (`SnapshotEpoch` & `BranchLease` Fencing)**:
   - An orchestrator forks `B` parallel reasoning/tool branches from shared prefix epoch `E_0`.
   - Branch `b_1` finishes fast and commits its winning trajectory, advancing the shared KV / recurrent
     Gated-DeltaNet prefix pool to epoch `E_1 = E_0 + 1` and compacting cache slots.
   - If slow/timed-out Branch `b_2` resumes late with stale `expected_epoch = E_0` or an expired `lease_id`,
     `commit_branch_mutation()` deterministically rejects it with `StaleSnapshotEpochError` / `ExpiredBranchLeaseError`,
     guaranteeing **0 zombie KV overwrites**.
2. **Uncertain Tiered-KV DMA Promotion Saga (`SSD -> DRAM -> HBM`)**:
   - When promoting a parked agent branch's KV blocks back into GPU HBM, an RPC/DMA timeout leaves the HBM slot
     reservation in an explicit `uncertain` state.
   - Blindly retrying allocates duplicate HBM blocks (leaking VRAM); blindly aborting frees blocks an active DMA
     may still write into. `reconcile_kv_promotion()` uses a read-only `probe_hbm_digest()` check to either
     idempotently finalize or safely release the reservation with **0 leaked HBM blocks and 0 double-allocations**.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
from typing import Dict, List, Optional


class StaleSnapshotEpochError(RuntimeError):
    """Raised when a late agent branch attempts to mutate a shared prefix pool after another branch committed."""


class ExpiredBranchLeaseError(RuntimeError):
    """Raised when an agent branch attempts to mutate KV/recurrent state with a revoked or expired lease."""


class UncertainKVPromotionError(RuntimeError):
    """Raised when a tiered KV DMA transfer times out with unknown remote HBM completion status."""


@dataclass
class KVPromotionRecord:
    transfer_id: str
    branch_id: str
    block_count: int
    payload_digest: str
    status: str  # "in_flight_uncertain", "committed", "aborted_released"
    reserved_hbm_blocks: int


class MultiBranchKVControlPlane:
    """Deterministic epoch-fenced branch state coordinator and tiered-KV promotion saga."""

    def __init__(self, total_hbm_blocks: int = 128) -> None:
        self.total_hbm_blocks = total_hbm_blocks
        self.used_hbm_blocks = 0
        self.snapshot_epoch = 0
        self.committed_history: List[str] = []
        self.active_leases: Dict[str, tuple[str, int]] = {}  # branch_id -> (lease_id, forked_epoch)
        self.promotions: Dict[str, KVPromotionRecord] = {}
        self.remote_hbm_digests: Dict[str, str] = {}         # transfer_id -> landed digest in HBM
        self.zombie_writes_blocked = 0
        self.duplicate_hbm_allocations = 0
        self._lease_seq = 0

    @property
    def free_hbm_blocks(self) -> int:
        return self.total_hbm_blocks - self.used_hbm_blocks

    def fork_branch(self, branch_id: str) -> tuple[str, int]:
        """Issue a fenced `(lease_id, snapshot_epoch)` for a new parallel reasoning/tool branch."""
        self._lease_seq += 1
        lease_id = f"lease-{branch_id}-{self._lease_seq}"
        self.active_leases[branch_id] = (lease_id, self.snapshot_epoch)
        return lease_id, self.snapshot_epoch

    def rotate_lease(self, branch_id: str) -> str:
        """Rotate lease on worker reconnect, invalidating stale in-flight workers for `branch_id`."""
        if branch_id not in self.active_leases:
            raise KeyError(f"Unknown branch_id={branch_id}")
        _, ep = self.active_leases[branch_id]
        self._lease_seq += 1
        new_lease = f"lease-{branch_id}-{self._lease_seq}"
        self.active_leases[branch_id] = (new_lease, ep)
        return new_lease

    def commit_branch_mutation(
        self,
        branch_id: str,
        lease_id: str,
        expected_epoch: int,
        emitted_tokens_tag: str,
    ) -> int:
        """Atomically fence `(lease_id, expected_epoch)` before committing winning branch state."""
        cur = self.active_leases.get(branch_id)
        if cur is None or cur[0] != lease_id:
            self.zombie_writes_blocked += 1
            raise ExpiredBranchLeaseError(f"Branch {branch_id} presented revoked/expired lease {lease_id}")
        if expected_epoch != self.snapshot_epoch:
            self.zombie_writes_blocked += 1
            raise StaleSnapshotEpochError(
                f"Branch {branch_id} expected snapshot_epoch={expected_epoch}, current={self.snapshot_epoch}"
            )
        self.snapshot_epoch += 1
        self.committed_history.append(f"{branch_id}:{emitted_tokens_tag}@e{self.snapshot_epoch}")
        return self.snapshot_epoch

    def promote_parked_kv_to_hbm(
        self,
        transfer_id: str,
        branch_id: str,
        block_count: int,
        payload_digest: str,
        simulate_mode: str = "ok",
    ) -> KVPromotionRecord:
        """Promote `DRAM/SSD` KV blocks to `HBM` with strict `uncertain` reservation fencing.

        `simulate_mode`:
          - `"ok"`: DMA succeeds and ACK arrives cleanly.
          - `"ack_drop_after_dma"`: DMA lands in HBM, but ACK times out -> enters `in_flight_uncertain`.
          - `"dma_aborted_before_write"`: timeout before DMA writes HBM -> enters `in_flight_uncertain`.
        """
        existing = self.promotions.get(transfer_id)
        if existing is not None:
            if existing.status == "in_flight_uncertain":
                raise UncertainKVPromotionError(
                    f"Transfer {transfer_id} is uncertain; call reconcile_kv_promotion() before retrying"
                )
            if existing.status == "committed":
                return existing

        if block_count > self.free_hbm_blocks:
            raise MemoryError(f"Insufficient free HBM blocks: need {block_count}, free {self.free_hbm_blocks}")

        # Reserve blocks up-front so concurrent promotions cannot alias the target HBM physical pages
        self.used_hbm_blocks += block_count
        rec = KVPromotionRecord(
            transfer_id=transfer_id,
            branch_id=branch_id,
            block_count=block_count,
            payload_digest=payload_digest,
            status="in_flight_uncertain",
            reserved_hbm_blocks=block_count,
        )
        self.promotions[transfer_id] = rec

        if simulate_mode == "ok":
            self.remote_hbm_digests[transfer_id] = payload_digest
            rec.status = "committed"
            return rec
        if simulate_mode == "ack_drop_after_dma":
            self.remote_hbm_digests[transfer_id] = payload_digest
            raise UncertainKVPromotionError(f"ACK timeout on {transfer_id} (DMA status unknown)")
        if simulate_mode == "dma_aborted_before_write":
            raise UncertainKVPromotionError(f"Channel timeout on {transfer_id} before DMA completion")
        raise ValueError(f"Unsupported simulate_mode={simulate_mode}")

    def probe_hbm_digest(self, transfer_id: str) -> Optional[str]:
        """Read-only HBM page-header CRC/digest probe."""
        return self.remote_hbm_digests.get(transfer_id)

    def reconcile_kv_promotion(self, transfer_id: str) -> KVPromotionRecord:
        """Deterministically resolve an `in_flight_uncertain` KV promotion via read-only HBM digest probe."""
        rec = self.promotions[transfer_id]
        if rec.status != "in_flight_uncertain":
            return rec
        landed = self.probe_hbm_digest(transfer_id)
        if landed == rec.payload_digest:
            # DMA actually succeeded! Finalize in place with 0 extra HBM block allocation.
            rec.status = "committed"
        else:
            # DMA did not land; safely release the reserved HBM blocks back to the pool.
            self.used_hbm_blocks -= rec.reserved_hbm_blocks
            rec.reserved_hbm_blocks = 0
            rec.status = "aborted_released"
        return rec


def run_demo_evaluation() -> Dict[str, object]:
    cp = MultiBranchKVControlPlane(total_hbm_blocks=64)
    l1, e1 = cp.fork_branch("branch-sql")
    l2, e2 = cp.fork_branch("branch-python")

    # Branch 1 commits winning path -> epoch advances 0 -> 1
    cp.commit_branch_mutation("branch-sql", l1, e1, "SELECT_median")
    # Late Branch 2 tries to overwrite shared prefix at stale epoch 0 -> deterministically blocked!
    blocked_stale = False
    try:
        cp.commit_branch_mutation("branch-python", l2, e2, "stale_overwrite")
    except StaleSnapshotEpochError:
        blocked_stale = True

    # Tiered KV promotion with post-DMA ACK drop -> reconciled without leaking or double-allocating 16 HBM blocks!
    try:
        cp.promote_parked_kv_to_hbm("xfer-1", "branch-sql", 16, "sha256:abc123", simulate_mode="ack_drop_after_dma")
    except UncertainKVPromotionError:
        pass
    rec1 = cp.reconcile_kv_promotion("xfer-1")

    # Pre-write DMA timeout -> reconciled and 20 HBM blocks cleanly returned to free pool!
    try:
        cp.promote_parked_kv_to_hbm("xfer-2", "branch-python", 20, "sha256:def456", simulate_mode="dma_aborted_before_write")
    except UncertainKVPromotionError:
        pass
    rec2 = cp.reconcile_kv_promotion("xfer-2")

    return {
        "snapshot_epoch": cp.snapshot_epoch,
        "blocked_stale_branch": blocked_stale,
        "zombie_writes_blocked": cp.zombie_writes_blocked,
        "used_hbm_blocks": cp.used_hbm_blocks,
        "free_hbm_blocks": cp.free_hbm_blocks,
        "xfer1": asdict(rec1),
        "xfer2": asdict(rec2),
    }


if __name__ == "__main__":
    print(json.dumps(run_demo_evaluation(), indent=2))
