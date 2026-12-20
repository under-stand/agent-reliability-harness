import unittest

from agent_harness.watermark_and_shedding import (
    IncrementalFeatureSyncer,
    LoadSheddingDispatcher,
    StructuredTimeoutError,
    SyncRow,
    pack_f32_le,
    run_verification_demo,
)


class TestWatermarkAndShedding(unittest.TestCase):
    def test_contiguous_watermark_recovers_partial_failure_without_duplicate_downloads(self) -> None:
        rows = [
            SyncRow(1, "dig_100_blob", 100, precomputed_blob=pack_f32_le((1.0, 0.0, -1.0, 0.5))),
            SyncRow(2, "dig_101_ok", 101),
            SyncRow(3, "dig_102_a_ok", 102),
            SyncRow(4, "dig_102_b_flaky", 102),
            SyncRow(5, "dig_103_ok", 103),
        ]

        def make_fetcher():
            calls = {}

            def fetch(row: SyncRow):
                calls[row.digest] = calls.get(row.digest, 0) + 1
                if row.digest == "dig_102_b_flaky" and calls[row.digest] == 1:
                    raise TimeoutError("transient HTTP 503")
                return (0.1, 0.2, 0.3, float(row.row_id))

            return fetch, calls

        # 1) Naive max watermark permanently loses dig_102_b_flaky!
        naive_fetch, _ = make_fetcher()
        naive = IncrementalFeatureSyncer(dim=4, fetcher=naive_fetch, strategy="naive_max")
        naive.poll_once(rows)
        self.assertEqual(naive.watermark, 104)
        naive.poll_once(rows)
        self.assertNotIn("dig_102_b_flaky", naive.state.active_vectors)

        # 2) Contiguous prefix watermark parks at 102, retries cleanly, and does NOT
        # re-download dig_102_a_ok or dig_103_ok thanks to pre-fetch digest dedup!
        contig_fetch, contig_calls = make_fetcher()
        contig = IncrementalFeatureSyncer(dim=4, fetcher=contig_fetch, strategy="contiguous")
        first = contig.poll_once(rows)
        self.assertEqual(first["watermark"], 102)
        self.assertEqual(contig.state.blob_fastpath_loads, 1)

        second = contig.poll_once(rows)
        self.assertEqual(second["watermark"], 104)
        self.assertEqual(len(contig.state.active_vectors), 5)
        self.assertNotIn("dig_100_blob", contig_calls)
        self.assertEqual(contig_calls["dig_102_a_ok"], 1)
        self.assertEqual(contig_calls["dig_103_ok"], 1)
        self.assertEqual(contig_calls["dig_102_b_flaky"], 2)

    def test_malformed_blob_gracefully_falls_back_and_soft_delete_resurrects(self) -> None:
        calls = []

        def fetch(row: SyncRow):
            calls.append(row.digest)
            return (0.25, 0.75)

        syncer = IncrementalFeatureSyncer(dim=2, fetcher=fetch, strategy="contiguous")
        # Bad byte length (3 bytes instead of 8) falls back cleanly to fetcher
        rows_v1 = [SyncRow(1, "dig_x", 10, precomputed_blob=b"bad")]
        syncer.poll_once(rows_v1)
        self.assertIn("dig_x", syncer.state.active_vectors)
        self.assertEqual(calls, ["dig_x"])

        # Soft delete marks deleted; later re-add resurrects in O(1) without re-downloading!
        syncer.poll_once([SyncRow(2, "dig_x", 11, is_deleted=True)])
        self.assertIn("dig_x", syncer.state.deleted_digests)

        syncer.poll_once([SyncRow(3, "dig_x", 12, is_deleted=False)])
        self.assertNotIn("dig_x", syncer.state.deleted_digests)
        self.assertEqual(calls, ["dig_x"])

    def test_observer_double_fault_isolated_from_structured_timeout(self) -> None:
        def buggy_observer(_wait_ms: float) -> None:
            raise RuntimeError("PriorityThreadManager.pendingTaskCountMax throws IllegalStateException")

        disp = LoadSheddingDispatcher(
            max_queue_wait_ms=25.0,
            on_timeout_observer=buggy_observer,
        )
        ok_res = disp.dispatch(100.0, 112.0, lambda: {"status": "ok"})
        self.assertEqual(ok_res["status"], "ok")

        with self.assertRaises(StructuredTimeoutError) as ctx:
            disp.dispatch(100.0, 140.0, lambda: {"status": "should_not_run"})
        self.assertEqual(ctx.exception.code, "QUEUE_TIMEOUT")
        self.assertAlmostEqual(ctx.exception.queue_wait_ms, 40.0)
        self.assertEqual(disp.metrics.timeout_shed_count, 1)
        self.assertEqual(disp.metrics.observer_fault_count, 1)
        self.assertEqual(disp.metrics.dequeued_ok, 1)

    def test_demo_summary_invariants(self) -> None:
        report = run_verification_demo()
        self.assertTrue(report["naive_max_missing_flaky"])
        self.assertTrue(report["contiguous_all_present"])
        self.assertEqual(report["timeout_contract_code"], "QUEUE_TIMEOUT")
        self.assertEqual(report["isolated_observer_faults"], 1)


if __name__ == "__main__":
    unittest.main()
