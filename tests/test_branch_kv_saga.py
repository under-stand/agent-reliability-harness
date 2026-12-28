from __future__ import annotations

import unittest

from agent_harness.branch_kv_saga import (
    ExpiredBranchLeaseError,
    MultiBranchKVControlPlane,
    StaleSnapshotEpochError,
    UncertainKVPromotionError,
)


class BranchKVSagaTests(unittest.TestCase):
    def test_epoch_and_lease_fencing_blocks_zombie_branch_kv_corruption(self) -> None:
        cp = MultiBranchKVControlPlane(total_hbm_blocks=64)
        l_fast, ep0 = cp.fork_branch("b-fast")
        l_slow, ep_slow = cp.fork_branch("b-slow")

        new_ep = cp.commit_branch_mutation("b-fast", l_fast, ep0, "accepted_3_toks")
        self.assertEqual(new_ep, 1)

        with self.assertRaises(StaleSnapshotEpochError):
            cp.commit_branch_mutation("b-slow", l_slow, ep_slow, "late_zombie_commit")

        l_next, ep1 = cp.fork_branch("b-reconnect")
        _ = cp.rotate_lease("b-reconnect")
        with self.assertRaises(ExpiredBranchLeaseError):
            cp.commit_branch_mutation("b-reconnect", l_next, ep1, "old_worker_commit")
        self.assertEqual(cp.zombie_writes_blocked, 2)
        self.assertEqual(len(cp.committed_history), 1)

    def test_uncertain_tiered_kv_promotion_reconciles_with_zero_hbm_leak_or_double_alloc(self) -> None:
        cp = MultiBranchKVControlPlane(total_hbm_blocks=64)

        # Case 1: DMA landed in HBM, ACK dropped
        with self.assertRaises(UncertainKVPromotionError):
            cp.promote_parked_kv_to_hbm("tx-landed", "b1", 16, "crc:111", simulate_mode="ack_drop_after_dma")
        self.assertEqual(cp.used_hbm_blocks, 16)

        # Blind retry while uncertain must be blocked!
        with self.assertRaises(UncertainKVPromotionError):
            cp.promote_parked_kv_to_hbm("tx-landed", "b1", 16, "crc:111", simulate_mode="ok")
        self.assertEqual(cp.used_hbm_blocks, 16)

        rec_ok = cp.reconcile_kv_promotion("tx-landed")
        self.assertEqual(rec_ok.status, "committed")
        self.assertEqual(cp.used_hbm_blocks, 16)
        # Idempotent replay after commit allocates 0 extra blocks
        cp.promote_parked_kv_to_hbm("tx-landed", "b1", 16, "crc:111", simulate_mode="ok")
        self.assertEqual(cp.used_hbm_blocks, 16)

        # Case 2: Timeout occurred before DMA write -> reconciliation frees all 24 reserved HBM blocks!
        with self.assertRaises(UncertainKVPromotionError):
            cp.promote_parked_kv_to_hbm("tx-aborted", "b2", 24, "crc:222", simulate_mode="dma_aborted_before_write")
        self.assertEqual(cp.used_hbm_blocks, 40)

        rec_aborted = cp.reconcile_kv_promotion("tx-aborted")
        self.assertEqual(rec_aborted.status, "aborted_released")
        self.assertEqual(cp.used_hbm_blocks, 16)
        self.assertEqual(cp.free_hbm_blocks, 48)


if __name__ == "__main__":
    unittest.main()
