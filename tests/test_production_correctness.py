"""Runs with pytest or standard-library unittest discovery."""
from pathlib import Path
import tempfile
import unittest

from labs.production.correctness_lab import Change, InjectedCrash, VersionedSink, run_demo


class CorrectnessTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="pipeline-sink-test-")
        self.path = Path(self.directory.name) / "test.sqlite"
        self.sink = VersionedSink(self.path)
        self.initial = [Change("A", 1, "upsert", 100), Change("B", 1, "upsert", 50)]

    def tearDown(self):
        self.sink.close()
        self.directory.cleanup()

    def reopen(self):
        self.sink.close()
        self.sink = VersionedSink(self.path)

    def test_before_commit_rolls_back_data_and_marker(self):
        with self.assertRaises(InjectedCrash):
            self.sink.apply_batch("p", "1", self.initial, crash="before_commit")
        self.reopen()
        self.assertEqual(self.sink.active_total(), 0)
        self.assertEqual(self.sink.apply_batch("p", "1", self.initial), "committed")
        self.assertEqual(self.sink.active_total(), 150)

    def test_after_commit_retry_is_durable_noop(self):
        with self.assertRaises(InjectedCrash):
            self.sink.apply_batch("p", "1", self.initial, crash="after_commit")
        self.reopen()
        self.assertEqual(self.sink.active_total(), 150)
        self.assertEqual(self.sink.apply_batch("p", "1", self.initial), "already_committed")
        self.assertEqual(self.sink.active_total(), 150)

    def test_correction_replaces_instead_of_adds(self):
        self.sink.apply_batch("p", "1", self.initial)
        self.sink.apply_batch("p", "2", [Change("A", 2, "upsert", 120)])
        self.assertEqual(self.sink.active_total(), 170)

    def test_delete_tombstone_blocks_stale_resurrection(self):
        self.sink.apply_batch("p", "1", [Change("A", 3, "delete", 0)])
        self.reopen()
        self.sink.apply_batch("p", "2", [Change("A", 2, "upsert", 100)])
        self.assertEqual(self.sink.active_total(), 0)
        self.assertEqual(self.sink.db.execute("SELECT version, deleted FROM orders").fetchone(), (3, 1))

    def test_newer_version_can_recreate_deleted_order(self):
        self.sink.apply_batch("p", "1", [Change("A", 3, "delete", 0)])
        self.sink.apply_batch("p", "2", [Change("A", 4, "upsert", 200)])
        self.assertEqual(self.sink.active_total(), 200)

    def test_conflicting_version_rolls_back_whole_batch(self):
        self.sink.apply_batch("p", "1", self.initial)
        with self.assertRaisesRegex(ValueError, "conflicting payload"):
            self.sink.apply_batch("p", "2", [Change("C", 1, "upsert", 90),
                                               Change("A", 1, "upsert", 999)])
        self.assertEqual(self.sink.active_total(), 150)
        self.assertEqual(self.sink.db.execute("SELECT COUNT(*) FROM committed_batches").fetchone()[0], 1)

    def test_reused_batch_id_with_changed_input_is_rejected(self):
        self.sink.apply_batch("p", "1", self.initial)
        with self.assertRaisesRegex(ValueError, "identity reused"):
            self.sink.apply_batch("p", "1", [Change("A", 2, "upsert", 200)])
        self.assertEqual(self.sink.active_total(), 150)

    def test_identical_version_in_different_batch_is_noop(self):
        self.sink.apply_batch("p", "1", self.initial)
        self.sink.apply_batch("p", "2", self.initial)
        self.assertEqual(self.sink.active_total(), 150)

    def test_batch_namespace_is_pipeline_specific(self):
        self.sink.apply_batch("p", "1", self.initial)
        self.assertEqual(self.sink.apply_batch("q", "1", [Change("A", 2, "upsert", 200)]), "committed")
        self.assertEqual(self.sink.active_total(), 250)

    def test_bad_input_and_crash_options_do_not_write(self):
        invalid = [Change("", 1, "upsert", 1), Change("A", True, "upsert", 1),
                   Change("A", 0, "upsert", 1), Change("A", 1, "upsert", -1),
                   Change("A", 1, "delete", 1), Change("A", 1, "upsert", 2**63),
                   Change("A", 1, "unknown", 0), Change("A", 1, "upsert", True)]
        for change in invalid:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.sink.apply_batch("p", "1", [change])
        with self.assertRaises(ValueError):
            self.sink.apply_batch("p", "1", self.initial, crash="typo")
        self.assertEqual(self.sink.active_total(), 0)

    def test_demo_expected_results(self):
        report = run_demo()
        self.assertTrue(report["checks_passed"])
        self.assertEqual(report["naive_additive_retry_cents"], 30000)
        self.assertEqual(report["before_commit"]["before_retry_cents"], 0)
        self.assertEqual(report["after_commit"]["before_retry_cents"], 15000)
        self.assertEqual(report["after_commit"]["after_cdc_cents"], 7000)


if __name__ == "__main__":
    unittest.main()
