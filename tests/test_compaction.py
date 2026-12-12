import os
import threading
import unittest

from tests import winsim
from tests.helpers import FakeClock, StoreTestCase

# These two tests need a filesystem that refuses to delete open files: real Windows, or Linux with the
# tests/winsim.py emulation (needs /proc). macOS has neither, so they are skipped there.
needs_open_file_locking = unittest.skipUnless(
    os.name == "nt" or os.path.isdir("/proc/self/fd"),
    "needs Windows, or Linux (/proc) for the open-file emulation")
from minikv import MiniKV, Options
from minikv.record import encode_record
from minikv.store import MANIFEST


class CompactionTests(StoreTestCase):
    def _churn(self, db, keys=200, rounds=5):
        for r in range(rounds):
            for i in range(keys):
                db.put(f"k{i:03d}", f"round{r}-{i}-" + "x" * 50)
        for i in range(0, keys, 4):
            db.delete(f"k{i:03d}")

    def test_data_identical_and_disk_reduced(self):
        db = self.open(max_segment_bytes=4096)
        self._churn(db)
        before_rows = db.scan("")
        before = db.stats()
        result = db.compact()
        after = db.stats()
        self.assertEqual(db.scan(""), before_rows)
        self.assertLess(after["disk_bytes"], before["disk_bytes"] / 3)
        self.assertLess(after["garbage_ratio"], 0.05 + 0.5 * before["garbage_ratio"])
        self.assertEqual(result.reclaimed_bytes, result.bytes_before - result.bytes_after)
        self.assertGreater(result.reclaimed_bytes, 0)
        self.assertEqual(db.verify(), [])
        # deleted keys stay deleted, also after a restart (tombstones were dropped by compaction)
        db.close()
        db2 = self.open(max_segment_bytes=4096)
        self.assertEqual(db2.scan(""), before_rows)
        self.assertIsNone(db2.get("k000"))
        self.assertEqual(len([n for n in os.listdir(self.dir) if n.endswith(".merge")]), 0)

    def test_compaction_is_idempotent_and_handles_empty_store(self):
        db = self.open()
        self.assertIsNone(db.compact())
        db.put("a", "1")
        db.delete("a")
        db.compact()
        self.assertEqual(len(db), 0)
        db.put("b", "2")
        db.compact()
        db.compact()
        self.assertEqual(db.get("b"), b"2")

    def test_expired_keys_are_dropped_by_compaction(self):
        clock = FakeClock()
        db = self.open(clock_ms=clock, max_segment_bytes=1024)
        for i in range(50):
            db.put(f"t{i}", "v" * 30, ttl=1)
        db.put("keep", "v")
        clock.advance(5000)
        db.compact()
        self.assertEqual(db.scan(""), [(b"keep", b"v")])
        self.assertLess(db.stats()["disk_bytes"], 200)

    def test_reads_and_writes_during_compaction_stay_correct(self):
        db = self.open(max_segment_bytes=2048)
        stable = {f"stable{i:04d}": f"S{i}-" + "y" * 40 for i in range(400)}
        for k, v in stable.items():
            db.put(k, v)
        self._churn(db, keys=100, rounds=6)   # lots of garbage so compaction has work to do
        errors, stop = [], threading.Event()
        last_written = {}

        def reader():
            try:
                while not stop.is_set():
                    for k, v in stable.items():
                        got = db.get(k)
                        if got != v.encode():
                            errors.append((k, got))
                            return
            except Exception as exc:  # noqa
                errors.append(repr(exc))

        def writer():
            n = 0
            try:
                while not stop.is_set():
                    db.put(f"live{n % 50}", f"gen{n}")
                    last_written[f"live{n % 50}"] = f"gen{n}"
                    n += 1
                    stop.wait(0.001)   # realistic pace; an unthrottled writer would create thousands of tiny segments
            except Exception as exc:  # noqa
                errors.append(repr(exc))

        threads = [threading.Thread(target=reader) for _ in range(3)] + [threading.Thread(target=writer)]
        for t in threads:
            t.start()
        try:
            for _ in range(5):
                db.compact()
                for i in range(100):
                    db.put(f"k{i:03d}", f"again-{i}")   # create new garbage between compactions
        finally:
            stop.set()
            for t in threads:
                t.join()
        self.assertEqual(errors, [])
        for k, v in stable.items():
            self.assertEqual(db.get(k), v.encode())
        for k, v in last_written.items():
            self.assertEqual(db.get(k), v.encode())
        self.assertEqual(db.verify(), [])
        db.close()
        db2 = self.open(max_segment_bytes=2048)
        for k, v in stable.items():
            self.assertEqual(db2.get(k), v.encode())

    def test_writes_that_race_with_compaction_win(self):
        """A key overwritten after compaction snapshotted it must keep its newer value."""
        db = self.open(max_segment_bytes=2048)
        for i in range(300):
            db.put(f"k{i}", "old")
        hit = {"done": False}
        orig_apply = db._install_outputs

        def apply_then_write(manifest):
            orig_apply(manifest)
            if not hit["done"]:
                hit["done"] = True
                db.put("k7", "NEWER")      # lands between the copy phase and the index swap
                db.delete("k8")
        db._install_outputs = apply_then_write
        db.compact()
        self.assertEqual(db.get("k7"), b"NEWER")
        self.assertIsNone(db.get("k8"))
        self.assertEqual(db.get("k9"), b"old")
        db.close()
        db2 = self.open(max_segment_bytes=2048)
        self.assertEqual(db2.get("k7"), b"NEWER")
        self.assertIsNone(db2.get("k8"))

    @needs_open_file_locking
    def test_open_snapshot_pins_old_files_on_windows_like_filesystems(self):
        """Windows cannot delete an open file. Compaction must still work, keep the manifest until
        the leftovers are gone, and recovery must never resurrect deleted keys."""
        with winsim.windows_semantics():
            db = self.open(max_segment_bytes=1024)
            for i in range(100):
                db.put(f"k{i:03d}", "v" * 30)
            for i in range(0, 100, 2):
                db.delete(f"k{i:03d}")
            expected = db.scan("")
            snap = db.snapshot()                       # pins every old segment's descriptor
            db.compact()
            self.assertEqual(db.scan(""), expected)
            self.assertTrue(os.path.exists(self.path(MANIFEST)))           # leftovers still pending
            self.assertEqual(list(snap)[0], expected[0])
            snap.close()                               # last reader leaves: files get deleted
            db.compact()                               # settles the manifest
            self.assertFalse(os.path.exists(self.path(MANIFEST)))
            db.close()
            db2 = self.open(max_segment_bytes=1024)
            self.assertEqual(db2.scan(""), expected)

    @needs_open_file_locking
    def test_crash_while_old_files_are_pinned_does_not_resurrect_deleted_keys(self):
        with winsim.windows_semantics():
            db = self.open(max_segment_bytes=1024)
            for i in range(100):
                db.put(f"k{i:03d}", "v" * 30)
            for i in range(0, 100, 2):
                db.delete(f"k{i:03d}")
            expected = db.scan("")
            snap = db.snapshot()
            db.compact()
            db._simulate_crash()                       # old files + manifest still on disk
            snap.close()
            self.assertTrue(os.path.exists(self.path(MANIFEST)))
            db2 = self.open(max_segment_bytes=1024)
            self.assertEqual(db2.scan(""), expected)
            self.assertTrue(db2.recovery_report.finished_interrupted_merge)

    def test_background_auto_compaction(self):
        import time
        db = self.open(max_segment_bytes=2048, auto_compact_interval_s=0.05,
                       auto_compact_garbage_ratio=0.5, auto_compact_min_bytes=1000)
        self._churn(db, keys=100, rounds=6)
        deadline = time.time() + 5
        while time.time() < deadline and db.stats()["compactions"] == 0:
            time.sleep(0.05)
        self.assertGreaterEqual(db.stats()["compactions"], 1)
        self.assertEqual(len(db), 75)

    def _prepare_interrupted(self, mode):
        """Make compaction die right after its manifest commit point.
        mode 'none': before installing outputs; 'partial': after installing, before deleting obsolete."""
        db = self.open(max_segment_bytes=2048)
        for i in range(200):
            db.put(f"k{i:03d}", "v" * 20)
        for i in range(0, 200, 2):
            db.delete(f"k{i:03d}")
        expected = db.scan("")
        real = db._install_outputs

        def die(manifest):
            if mode == "partial":
                real(manifest)
            raise RuntimeError("simulated crash")
        db._install_outputs = die
        with self.assertRaises(RuntimeError):
            db.compact()
        db._simulate_crash()
        return expected

    def test_crash_right_after_manifest_commit_is_completed_on_open(self):
        expected = self._prepare_interrupted("none")
        self.assertTrue(os.path.exists(self.path(MANIFEST)))
        db = self.open(max_segment_bytes=2048)
        self.assertTrue(db.recovery_report.finished_interrupted_merge)
        self.assertEqual(db.scan(""), expected)
        self.assertFalse(os.path.exists(self.path(MANIFEST)))

    def test_crash_halfway_through_swap_is_completed_on_open(self):
        expected = self._prepare_interrupted("partial")
        db = self.open(max_segment_bytes=2048)
        self.assertTrue(db.recovery_report.finished_interrupted_merge)
        self.assertEqual(db.scan(""), expected)     # deleted keys did not resurrect
        self.assertEqual(db.verify(), [])

    def test_leftover_merge_files_without_manifest_are_discarded(self):
        db = self.open()
        db.put("a", "1")
        db.close()
        with open(self.path("00000001.data.merge"), "wb") as f:
            f.write(encode_record(b"a", b"WRONG", 1))
        with open(self.path("00000009.hint.merge"), "wb") as f:
            f.write(b"junk")
        db2 = self.open()
        self.assertEqual(db2.get("a"), b"1")
        self.assertEqual([n for n in os.listdir(self.dir) if n.endswith(".merge")], [])


if __name__ == "__main__":
    unittest.main()
