import os
import random
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest

from tests.helpers import StoreTestCase
from minikv import CorruptionError, FsyncPolicy, MiniKV, Options, RecoveryMode
from minikv.record import HEADER_SIZE, record_size

SRC = os.path.join(os.path.dirname(__file__), "..", "src")


def last_segment(directory):
    names = sorted(n for n in os.listdir(directory) if n.endswith(".data"))
    return os.path.join(directory, names[-1])


class CrashSimulationTests(StoreTestCase):
    N = 30

    def _write_and_crash(self, **kw):
        db = self.open(**kw)
        ends, pos = {}, 0
        for i in range(self.N):
            k, v = f"key-{i:03d}".encode(), (f"value-{i}-" * (i % 5 + 1)).encode()
            db.put(k, v)
            pos += record_size(len(k), len(v))
            ends[k] = (pos, v)
        db._simulate_crash()
        return ends, pos

    def test_every_tail_truncation_keeps_all_complete_records(self):
        ends, total = self._write_and_crash()
        template = tempfile.mkdtemp()
        shutil.rmtree(template)
        shutil.copytree(self.dir, template)
        try:
            for cut in range(1, 90):
                shutil.rmtree(self.dir)
                shutil.copytree(template, self.dir)
                seg = last_segment(self.dir)
                os.truncate(seg, total - cut)
                db = MiniKV(self.dir, Options(ttl_sweep_interval_s=0, fsync_policy=FsyncPolicy.OS))
                try:
                    expected = {k: v for k, (end, v) in ends.items() if end <= total - cut}
                    self.assertEqual(dict(db.scan("")), expected, f"cut={cut}")
                    self.assertEqual(db.recovery_report.truncated_bytes, (total - cut) - max(
                        [end for end, _ in ends.values() if end <= total - cut] or [0]))
                    db.put("after-crash", "ok")  # store is writable and consistent afterwards
                finally:
                    db.close()
                db = MiniKV(self.dir, Options(ttl_sweep_interval_s=0))
                try:
                    self.assertEqual(db.get("after-crash"), b"ok")
                    self.assertEqual(len(db), len(expected) + 1)
                finally:
                    db.close()
        finally:
            shutil.rmtree(template, ignore_errors=True)

    def test_random_garbage_appended_is_discarded(self):
        ends, total = self._write_and_crash()
        rng = random.Random(1234)
        garbage = bytes(rng.randrange(256) for _ in range(173))
        seg = last_segment(self.dir)
        with open(seg, "ab") as f:
            f.write(garbage)
        db = self.open()
        self.assertEqual(len(db), self.N)
        for k, (_, v) in ends.items():
            self.assertEqual(db.get(k), v)
        self.assertEqual(db.recovery_report.truncated_bytes, len(garbage))
        self.assertEqual(os.path.getsize(seg), total)
        self.assertEqual(db.verify(), [])

    def test_garbage_with_plausible_header_is_discarded(self):
        ends, total = self._write_and_crash()
        with open(last_segment(self.dir), "ab") as f:
            f.write(b"\x00" * (HEADER_SIZE + 10))  # all-zero header: CRC cannot match
        db = self.open()
        self.assertEqual(len(db), self.N)

    def test_multi_segment_crash_recovers_a_prefix(self):
        db = self.open(max_segment_bytes=700)
        keys = [f"k{i:04d}".encode() for i in range(200)]
        for k in keys:
            db.put(k, b"v" * 40)
        db._simulate_crash()
        self.assertGreater(len(self.segment_files()), 3)
        seg = last_segment(self.dir)
        os.truncate(seg, os.path.getsize(seg) - 25)
        db = self.open(max_segment_bytes=700)
        recovered = [k for k in keys if db.get(k) is not None]
        self.assertEqual(recovered, keys[:len(recovered)])   # a prefix of the write order
        self.assertEqual(len(recovered), len(keys) - 1)       # only the torn record is lost
        self.assertEqual(db.verify(), [])

    def test_torn_batch_is_all_or_nothing(self):
        for cut, survives in ((0, True), (1, False), (40, False)):
            shutil.rmtree(self.dir, ignore_errors=True)
            os.makedirs(self.dir)
            db = self.open()
            db.put("before", "1")
            with db.batch() as b:
                for i in range(10):
                    b.put(f"batch{i}", "x" * 10)
            db._simulate_crash()
            seg = last_segment(self.dir)
            os.truncate(seg, os.path.getsize(seg) - cut)
            db = self.open()
            present = [db.get(f"batch{i}") is not None for i in range(10)]
            self.assertEqual(all(present), survives, f"cut={cut}")
            self.assertEqual(any(present), survives, f"cut={cut}")
            self.assertEqual(db.get("before"), b"1")
            db.close()

    def test_sigkill_of_writer_process_loses_no_acknowledged_write(self):
        script = textwrap.dedent(f"""
            import sys
            sys.path.insert(0, {os.path.abspath(SRC)!r})
            from minikv import MiniKV, Options, FsyncPolicy
            db = MiniKV({self.dir!r}, Options(fsync_policy=FsyncPolicy.ALWAYS, max_segment_bytes=4096,
                                              ttl_sweep_interval_s=0))
            i = 0
            while True:
                db.put("k%d" % i, "v%d" % i)
                print(i, flush=True)   # acknowledged only after put() returned
                i += 1
        """)
        proc = subprocess.Popen([sys.executable, "-c", script], stdout=subprocess.PIPE)
        acked = -1
        try:
            while acked < 300:
                line = proc.stdout.readline()
                if not line:
                    self.fail("writer exited early")
                acked = int(line)
        finally:
            proc.kill()   # SIGKILL on POSIX, TerminateProcess on Windows
            tail = proc.stdout.read()
            proc.stdout.close()
            proc.wait()
        if tail.strip():
            acked = max(acked, int(tail.split()[-1]))
        db = self.open(max_segment_bytes=4096)
        for i in range(acked + 1):
            self.assertEqual(db.get(f"k{i}"), f"v{i}".encode(), f"acknowledged key k{i} lost")
        self.assertEqual(db.verify(), [])


class CorruptionTests(StoreTestCase):
    def _populate(self):
        db = self.open(max_segment_bytes=1000)
        for i in range(120):
            db.put(f"key{i:03d}", f"value-{i:03d}-padding")
        db.close()
        return sorted(self.segment_files())

    def _flip(self, seg_name, offset):
        with open(self.path(seg_name), "r+b") as f:
            f.seek(offset)
            b = f.read(1)
            f.seek(offset)
            f.write(bytes([b[0] ^ 0xFF]))

    def test_flipped_byte_detected_on_read_when_hint_is_trusted(self):
        segs = self._populate()
        first = segs[0]
        self._flip(first, HEADER_SIZE + len("key000") + 2)  # inside the first record's value
        db = self.open(max_segment_bytes=1000)  # hints make startup trust the file...
        with self.assertRaises(CorruptionError):
            db.get("key000")                      # ...but every read verifies the CRC
        self.assertEqual(db.get("key119"), b"value-119-padding")
        problems = db.verify()
        self.assertEqual(len(problems), 1)
        self.assertIn("CRC", problems[0])

    def test_flipped_byte_detected_on_startup_scan_in_strict_mode(self):
        segs = self._populate()
        self._flip(segs[0], HEADER_SIZE + len("key000") + 2)
        for n in self.segment_files(".hint"):
            os.unlink(self.path(n))
        with self.assertRaises(CorruptionError):
            self.open(max_segment_bytes=1000)

    def test_salvage_mode_keeps_readable_prefix(self):
        segs = self._populate()
        size_of_first_two = 2 * record_size(len("key000"), len("value-000-padding"))
        self._flip(segs[0], size_of_first_two + HEADER_SIZE + 3)  # damage the third record
        for n in self.segment_files(".hint"):
            os.unlink(self.path(n))
        db = self.open(max_segment_bytes=1000, recovery_mode=RecoveryMode.SALVAGE)
        self.assertEqual(db.get("key000"), b"value-000-padding")
        self.assertEqual(db.get("key001"), b"value-001-padding")
        self.assertIsNone(db.get("key002"))
        self.assertTrue(any("salvage" in w for w in db.recovery_report.warnings))
        self.assertEqual(db.get("key119"), b"value-119-padding")  # later segments unaffected

    def test_compaction_refuses_to_copy_corrupt_records(self):
        segs = self._populate()
        self._flip(segs[1], HEADER_SIZE + 9)
        db = self.open(max_segment_bytes=1000)
        before = db.stats()["disk_bytes"]
        with self.assertRaises(CorruptionError):
            db.compact()
        self.assertEqual(db.stats()["disk_bytes"], before)       # nothing was swapped
        self.assertEqual([n for n in os.listdir(self.dir) if n.endswith(".merge")], [])


if __name__ == "__main__":
    unittest.main()
