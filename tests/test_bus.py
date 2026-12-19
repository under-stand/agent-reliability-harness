import os
import tempfile
import unittest

from agent_harness.adapters import BrowserBridgeAdapter
from agent_harness.corpus_eval import run_corpus_evaluation
from agent_harness.core import (
    PermanentError,
    ReliableCommandBus,
    RetryableError,
    UncertainDeliveryError,
    verify_event_ordering,
)


class BusAndAdapterTest(unittest.TestCase):
    def test_retry_then_idempotent_completion(self):
        bus = ReliableCommandBus(backoff_base_ms=10)
        command_id = bus.submit("browser.click", {"selector": "#submit"}, "cmd-1")
        calls = []

        def handler(command):
            calls.append(command.attempt)
            if command.attempt == 1:
                raise RetryableError("temporary")
            return {"clicked": True}

        result = bus.execute(command_id, handler, max_attempts=3)
        self.assertEqual(result.state, "completed")
        self.assertEqual(result.attempts, 2)
        cached = bus.execute(command_id, handler, max_attempts=3)
        self.assertTrue(cached.idempotency_hit)
        self.assertEqual(calls, [1, 2])
        self.assertEqual(bus.event_counts()["idempotency_hit"], 1)
        self.assertEqual(verify_event_ordering(bus.events), [])

    def test_permanent_error_dead_letters(self):
        bus = ReliableCommandBus()
        command_id = bus.submit("browser.navigate", {"url": "bad"}, "cmd-2")

        def handler(command):
            raise PermanentError("invalid url")

        result = bus.execute(command_id, handler)
        self.assertEqual(result.state, "dead_letter")
        self.assertEqual(result.attempts, 1)
        self.assertEqual(bus.states[command_id], "dead_letter")

    def test_uncertain_delivery_blocks_blind_retry_and_reconciles_safely(self):
        bus = ReliableCommandBus()
        adapter = BrowserBridgeAdapter()
        nav_id = bus.submit(
            "browser.navigate",
            {"url": "https://example.org", "lease_id": "lease-gen-1"},
            "nav-1",
        )
        bus.execute(nav_id, adapter.handle)

        # Post-commit ACK loss: side effect happened, delivery is uncertain
        click_id = bus.submit(
            "browser.click",
            {
                "selector": "#pay",
                "expected_generation": 1,
                "lease_id": "lease-gen-1",
                "fault_injection": "uncertain_post_commit_once",
            },
            "pay-1",
        )
        uncertain = bus.execute(click_id, adapter.handle)
        self.assertEqual(uncertain.state, "uncertain")

        # Blind execute MUST be rejected before reconciliation!
        with self.assertRaises(RuntimeError):
            bus.execute(click_id, adapter.handle)

        rec = bus.reconcile(click_id, adapter.probe)
        self.assertEqual(rec.state, "completed")
        # Confirm side effect ran ONLY ONCE
        pay_effects = [e for e in adapter.state.side_effect_log if e["command_id"] == "pay-1"]
        self.assertEqual(len(pay_effects), 1)
        self.assertEqual(verify_event_ordering(bus.events), [])

    def test_page_generation_and_lease_fencing(self):
        bus = ReliableCommandBus()
        adapter = BrowserBridgeAdapter()
        bus.execute(
            bus.submit("browser.navigate", {"url": "https://a.example.org"}, "n1"),
            adapter.handle,
        )
        bus.execute(
            bus.submit("browser.navigate", {"url": "https://b.example.org"}, "n2"),
            adapter.handle,
        )
        # Stale click targeting page generation 1 after navigation moved to generation 2
        stale_id = bus.submit(
            "browser.click", {"selector": "#btn", "expected_generation": 1}, "stale-click"
        )
        res = bus.execute(stale_id, adapter.handle)
        self.assertEqual(res.state, "dead_letter")
        self.assertIn("stale page generation", res.error or "")

    def test_journal_crash_recovery_preserves_idempotency(self):
        bus = ReliableCommandBus()
        cid = bus.submit("noop", {"x": 1}, "cmd-3")
        bus.execute(cid, lambda command: {"done": True})
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "events.jsonl")
            bus.write_journal(path)
            self.assertEqual(ReliableCommandBus.replay_journal(path)[cid], "completed")

            recovered = ReliableCommandBus.recover_from_journal(path)
            calls = []
            replay = recovered.execute(cid, lambda command: calls.append(1))
            self.assertTrue(replay.idempotency_hit)
            self.assertEqual(calls, [])

    def test_full_24_task_corpus_zero_duplicates_zero_ordering_violations(self):
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        corpus_path = os.path.join(repo_root, "corpus", "control_plane_tasks.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            summary = run_corpus_evaluation(corpus_path, tmpdir)
            self.assertEqual(summary["total_tasks"], 24)
            self.assertEqual(summary["duplicate_side_effects"], 0)
            self.assertEqual(summary["ordering_violations"], 0)
            self.assertEqual(summary["state_mismatch_after_replay"], 0)
            self.assertEqual(summary["cancelled"], 2)
            self.assertEqual(summary["uncertain_reconciled_post_commit"], 2)
            self.assertEqual(summary["uncertain_reconciled_pre_commit_retried"], 1)
            self.assertEqual(summary["post_restart_idempotency_hits"], summary["completed"])


if __name__ == "__main__":
    unittest.main()
