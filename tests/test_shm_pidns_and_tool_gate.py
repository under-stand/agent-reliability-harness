from __future__ import annotations

import unittest

from agent_harness.shm_pidns_and_tool_gate import (
    ShmOwnershipGuard,
    ToolCapabilityGate,
    ToolSpec,
    evaluate_compute_first_prefetch,
    format_pidns_shm_name,
    parse_pidns_shm_owner,
)


class ShmPidnsAndToolGateTests(unittest.TestCase):
    def test_peer_namespace_and_legacy_segments_are_never_unlinked_on_linux(self) -> None:
        peer_seg = format_pidns_shm_name(245, 0, "f0000001")
        local_orphan = format_pidns_shm_name(88, 2, "f0000002")
        legacy_seg = format_pidns_shm_name(3, 0, None)
        self.assertEqual(parse_pidns_shm_owner(peer_seg), ("f0000001", 245))

        guard = ShmOwnershipGuard(local_pidns_hex="f0000002")
        unlinked, kept = guard.sweep(
            [peer_seg, legacy_seg, local_orphan, "/unrelated_1_0"],
            pid_alive=lambda _pid: False,
            other_process_maps=lambda _n: False,
        )
        self.assertEqual(unlinked, [local_orphan])
        self.assertEqual(kept, [peer_seg, legacy_seg, "/unrelated_1_0"])

    def test_macos_fallback_keeps_tagged_segments_and_reaps_dead_legacy(self) -> None:
        guard = ShmOwnershipGuard(local_pidns_hex=None)
        tagged = format_pidns_shm_name(12, 0, "abcd1234")
        legacy = format_pidns_shm_name(12, 0, None)
        unlinked, kept = guard.sweep(
            [tagged, legacy],
            pid_alive=lambda _pid: False,
            other_process_maps=lambda _n: False,
        )
        self.assertEqual(unlinked, [legacy])
        self.assertEqual(kept, [tagged])

    def test_live_or_mapped_same_namespace_segment_is_preserved(self) -> None:
        guard = ShmOwnershipGuard(local_pidns_hex="f0000001")
        seg = format_pidns_shm_name(10, 0, "f0000001")
        self.assertFalse(guard.can_unlink(seg, lambda _p: True, lambda _n: False))
        self.assertFalse(guard.can_unlink(seg, lambda _p: False, lambda _n: True))

    def test_tool_capability_gate_enforces_containment_and_approval(self) -> None:
        gate = ToolCapabilityGate([
            ToolSpec("probe", {"id"}, {"timeout_s"}, {"id": str, "timeout_s": int}),
            ToolSpec("deploy", {"tag"}, set(), {"tag": str}, requires_approval=True),
        ])
        self.assertTrue(gate.check("probe", {"id": "svc-1", "timeout_s": 5}).allowed)
        self.assertEqual(gate.check("rm_all", {}).reason, "unauthorized_tool:rm_all")
        self.assertEqual(gate.check("probe", {"id": "svc-1", "shell": "sh"}).reason, "unexpected_arg_keys:shell")
        self.assertEqual(gate.check("probe", {}).reason, "missing_required_keys:id")
        self.assertEqual(gate.check("probe", {"id": 123}).reason, "type_mismatch:id")
        self.assertEqual(gate.check("deploy", {"tag": "v1"}).reason, "missing_human_approval")
        self.assertTrue(gate.check("deploy", {"tag": "v1"}, human_approved=True).allowed)

    def test_compute_first_prefetch_achieves_zero_stall_when_hidden(self) -> None:
        hidden = evaluate_compute_first_prefetch(compute_us=420.0, prefetch_us=360.0)
        self.assertEqual(hidden["exposed_stall_us"], 0.0)
        self.assertGreater(hidden["speedup_x"], 1.8)

        partial = evaluate_compute_first_prefetch(compute_us=300.0, prefetch_us=450.0)
        self.assertEqual(partial["exposed_stall_us"], 150.0)

    def test_invalid_inputs_rejected(self) -> None:
        with self.assertRaises(ValueError):
            format_pidns_shm_name(0, 0, None)
        with self.assertRaises(ValueError):
            evaluate_compute_first_prefetch(-1.0, 10.0)


if __name__ == "__main__":
    unittest.main()
