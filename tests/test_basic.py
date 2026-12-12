import os
import unittest

from tests.helpers import FakeClock, StoreTestCase
from minikv import ClosedError, MiniKV, Options, StoreLockedError


class BasicTests(StoreTestCase):
    def test_put_get_overwrite_delete(self):
        db = self.open()
        self.assertIsNone(db.get("a"))
        db.put("a", "1")
        self.assertEqual(db.get("a"), b"1")
        db.put("a", "2")
        self.assertEqual(db.get(b"a"), b"2")
        self.assertTrue(db.delete("a"))
        self.assertIsNone(db.get("a"))
        self.assertFalse(db.delete("a"))
        self.assertFalse(db.contains_key("a"))
        self.assertEqual(len(db), 0)

    def test_binary_and_empty_values(self):
        db = self.open()
        blob = bytes(range(256)) * 10
        db.put(b"\x00key\xff", blob)
        db.put("empty", b"")
        self.assertEqual(db.get(b"\x00key\xff"), blob)
        self.assertEqual(db.get("empty"), b"")
        self.assertTrue(db.contains_key("empty"))

    def test_validation(self):
        db = self.open()
        with self.assertRaises(ValueError):
            db.put(b"", b"x")
        with self.assertRaises(TypeError):
            db.put(123, b"x")
        with self.assertRaises(ValueError):
            db.put("k", "v", ttl=0)

    def test_contains_and_len(self):
        db = self.open()
        db.put("x", "1")
        self.assertIn("x", db)
        self.assertNotIn("y", db)
        self.assertEqual(len(db), 1)

    def test_prefix_scan(self):
        db = self.open()
        for k in ["user:2", "user:1", "user:10", "order:1", "usa"]:
            db.put(k, k.upper())
        self.assertEqual([k for k, _ in db.scan("user:")], [b"user:1", b"user:10", b"user:2"])
        self.assertEqual(db.scan("user:")[0], (b"user:1", b"USER:1"))
        self.assertEqual(len(db.scan("")), 5)
        self.assertEqual(len(db.scan("us", limit=2)), 2)
        self.assertEqual(db.scan("nope"), [])
        db.delete("user:10")
        self.assertEqual([k for k, _ in db.scan("user:")], [b"user:1", b"user:2"])

    def test_ttl_expiry_with_fake_clock(self):
        clock = FakeClock()
        db = self.open(clock_ms=clock)
        db.put("short", "v", ttl=1.0)
        db.put("long", "v", ttl=100)
        db.put("forever", "v")
        self.assertEqual(db.ttl_ms("short"), 1000)
        self.assertEqual(db.ttl_ms("forever"), -1)
        self.assertIsNone(db.ttl_ms("missing"))
        clock.advance(999)
        self.assertEqual(db.get("short"), b"v")
        clock.advance(2)
        self.assertIsNone(db.get("short"))            # lazy expiry
        self.assertFalse(db.contains_key("short"))
        self.assertEqual(db.get("long"), b"v")
        self.assertEqual([k for k, _ in db.scan("")], [b"forever", b"long"])

    def test_ttl_sweep_removes_expired_keys(self):
        clock = FakeClock()
        db = self.open(clock_ms=clock)
        for i in range(10):
            db.put(f"t{i}", "v", ttl=1)
        db.put("keep", "v")
        self.assertEqual(db.stats()["keys_with_ttl"], 10)
        clock.advance(2000)
        self.assertEqual(db.sweep_expired(), 10)
        self.assertEqual(db.stats()["keys"], 1)
        self.assertEqual(db.stats()["keys_with_ttl"], 0)

    def test_ttl_expiry_real_clock_and_background_sweeper(self):
        import time
        db = self.open(ttl_sweep_interval_s=0.05)
        db.put("k", "v", ttl=0.1)
        self.assertEqual(db.get("k"), b"v")
        time.sleep(0.4)
        self.assertEqual(db.stats()["keys"], 0)  # removed by the sweeper, not by a read
        self.assertIsNone(db.get("k"))

    def test_expired_value_does_not_resurrect_older_value_after_restart(self):
        clock = FakeClock()
        db = self.open(clock_ms=clock)
        db.put("k", "old")
        db.put("k", "new", ttl=1)
        db.close()
        clock.advance(5000)
        db2 = MiniKV(self.dir, Options(ttl_sweep_interval_s=0), clock_ms=clock)
        self._stores.append(db2)
        self.assertIsNone(db2.get("k"))

    def test_batch_is_atomic_and_ordered(self):
        db = self.open()
        db.put("gone", "x")
        with db.batch() as b:
            b.put("a", "1").put("b", "2").put("a", "3").delete("gone")
        self.assertEqual(db.get("a"), b"3")
        self.assertEqual(db.get("b"), b"2")
        self.assertIsNone(db.get("gone"))
        try:
            with db.batch() as b:
                b.put("never", "x")
                raise RuntimeError("abort")
        except RuntimeError:
            pass
        self.assertIsNone(db.get("never"))
        db.close()
        db2 = self.open()
        self.assertEqual(db2.get("a"), b"3")
        self.assertIsNone(db2.get("gone"))

    def test_snapshot_is_point_in_time(self):
        db = self.open(max_segment_bytes=512)
        for i in range(50):
            db.put(f"k{i:02d}", f"v{i}")
        snap = db.snapshot()
        for i in range(50):
            db.put(f"k{i:02d}", "CHANGED")
        db.delete("k00")
        db.put("zzz", "new")
        db.compact()  # snapshot must survive even segment replacement
        rows = list(snap)
        snap.close()
        self.assertEqual(len(rows), 50)
        self.assertEqual(rows[0], (b"k00", b"v0"))
        self.assertTrue(all(v != b"CHANGED" for _, v in rows))
        self.assertEqual(db.get("k01"), b"CHANGED")

    def test_closed_store_rejects_operations(self):
        db = self.open()
        db.put("a", "1")
        db.close()
        db.close()  # idempotent
        with self.assertRaises(ClosedError):
            db.get("a")
        with self.assertRaises(ClosedError):
            db.put("a", "2")

    def test_directory_lock_prevents_double_open(self):
        db = self.open()
        with self.assertRaises(StoreLockedError):
            MiniKV(self.dir)
        db.close()
        self.open().close()  # fine after close

    def test_stats(self):
        db = self.open()
        db.put("a", "1")
        s = db.stats()
        self.assertEqual(s["keys"], 1)
        self.assertEqual(s["puts"], 1)
        self.assertGreater(s["disk_bytes"], 0)


class PersistenceTests(StoreTestCase):
    def test_persistence_across_close_and_reopen(self):
        db = self.open(max_segment_bytes=1024)
        expected = {}
        for i in range(300):
            k, v = f"key{i}", f"value-{i}" * 3
            db.put(k, v)
            expected[k.encode()] = v.encode()
        for i in range(0, 300, 7):
            db.delete(f"key{i}")
            expected.pop(f"key{i}".encode())
        db.put("key1", "overwritten")
        expected[b"key1"] = b"overwritten"
        db.close()
        db2 = self.open(max_segment_bytes=1024)
        self.assertEqual(len(db2), len(expected))
        for k, v in expected.items():
            self.assertEqual(db2.get(k), v)
        self.assertGreater(len(self.segment_files()), 3)

    def test_reopen_uses_hint_files_and_matches_scan(self):
        db = self.open(max_segment_bytes=2048)
        for i in range(400):
            db.put(f"k{i}", f"v{i}")
        db.delete("k5")
        db.close()
        with_hints = self.open(max_segment_bytes=2048)
        self.assertGreater(with_hints.recovery_report.hints_used, 0)
        self.assertEqual(with_hints.recovery_report.segments_scanned, 0)
        snapshot_a = with_hints.scan("")
        with_hints.close()
        for n in self.segment_files(".hint"):
            os.unlink(self.path(n))
        scanned = self.open(max_segment_bytes=2048)
        self.assertEqual(scanned.recovery_report.hints_used, 0)
        self.assertGreater(scanned.recovery_report.segments_scanned, 0)
        self.assertEqual(scanned.scan(""), snapshot_a)

    def test_stale_or_corrupt_hint_is_ignored(self):
        db = self.open()
        for i in range(20):
            db.put(f"k{i}", f"v{i}")
        db.close()
        hints = self.segment_files(".hint")
        self.assertTrue(hints)
        with open(self.path(hints[0]), "r+b") as f:
            f.seek(10)
            f.write(b"\xff\xff\xff")
        db2 = self.open()
        self.assertEqual(db2.recovery_report.hints_used, 0)
        self.assertEqual(len(db2), 20)
        self.assertEqual(db2.get("k7"), b"v7")

    def test_empty_active_segment_is_not_left_behind(self):
        self.open().close()
        self.assertEqual(self.segment_files(), [])


if __name__ == "__main__":
    unittest.main()
