import os
import random
import shutil
import threading
import unittest

from tests.helpers import FakeClock, StoreTestCase
from minikv import FsyncPolicy, MiniKV, Options
from minikv.rwlock import RWLock


class ConcurrencyTests(StoreTestCase):
    def test_many_threads_mixed_reads_and_writes_match_reference_model(self):
        """Each thread owns a disjoint key range (so it has an exact local model) and also
        reads a shared, never-modified key set. A compaction thread runs throughout."""
        db = self.open(max_segment_bytes=8192, fsync_policy=FsyncPolicy.INTERVAL, fsync_interval_ms=20)
        shared = {f"shared{i}": f"S{i}" for i in range(50)}
        for k, v in shared.items():
            db.put(k, v)
        n_threads, ops = 8, 1500
        models = [dict() for _ in range(n_threads)]
        errors = []
        stop_compactor = threading.Event()

        def worker(tid):
            rng = random.Random(tid)
            model = models[tid]
            try:
                for _ in range(ops):
                    key = f"t{tid}-k{rng.randrange(60)}"
                    r = rng.random()
                    if r < 0.40:
                        val = f"v{rng.randrange(10**6)}"
                        db.put(key, val)
                        model[key] = val
                    elif r < 0.50:
                        self_deleted = db.delete(key)
                        if self_deleted != (key in model):
                            errors.append(("delete-result", key))
                        model.pop(key, None)
                    elif r < 0.55:
                        with db.batch() as b:
                            b.put(key, "B").put(key + "x", "BX")
                        model[key] = "B"
                        model[key + "x"] = "BX"
                    elif r < 0.60:
                        got = dict(db.scan(f"t{tid}-k1"))
                        want = {k.encode(): v.encode() for k, v in model.items() if k.startswith(f"t{tid}-k1")}
                        if got != want:
                            errors.append(("scan", tid))
                    elif r < 0.85:
                        got = db.get(key)
                        want = model.get(key)
                        if got != (want.encode() if want is not None else None):
                            errors.append(("get", key, got, want))
                    else:
                        sk = f"shared{rng.randrange(50)}"
                        if db.get(sk) != shared[sk].encode():
                            errors.append(("shared", sk))
            except Exception as exc:  # noqa
                errors.append(repr(exc))

        def compactor():
            while not stop_compactor.is_set():
                db.compact()
                stop_compactor.wait(0.02)

        ct = threading.Thread(target=compactor)
        ct.start()
        threads = [threading.Thread(target=worker, args=(i,)) for i in range(n_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        stop_compactor.set()
        ct.join()
        self.assertEqual(errors, [])

        expected = {}
        for m in models:
            expected.update({k.encode(): v.encode() for k, v in m.items()})
        expected.update({k.encode(): v.encode() for k, v in shared.items()})
        self.assertEqual(dict(db.scan("")), expected)
        self.assertEqual(db.verify(), [])
        db.close()
        db2 = self.open(max_segment_bytes=8192)       # and the same state survives a restart
        self.assertEqual(dict(db2.scan("")), expected)

    def test_concurrent_writers_to_same_key_leave_one_of_the_written_values(self):
        db = self.open(max_segment_bytes=1024)
        values = {f"w{i}-{j}" for i in range(6) for j in range(200)}

        def w(i):
            for j in range(200):
                db.put("hot", f"w{i}-{j}")
        ts = [threading.Thread(target=w, args=(i,)) for i in range(6)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        self.assertIn(db.get("hot").decode(), values)
        db.close()
        self.assertIn(self.open().get("hot").decode(), values)


class RWLockTests(unittest.TestCase):
    def test_readers_share_writers_exclude(self):
        lock = RWLock()
        lock.acquire_read()
        lock.acquire_read()
        got = []
        t = threading.Thread(target=lambda: (lock.acquire_write(), got.append(1), lock.release_write()))
        t.start()
        t.join(0.1)
        self.assertEqual(got, [])      # blocked by readers
        lock.release_read()
        lock.release_read()
        t.join(2)
        self.assertEqual(got, [1])


class ModelBasedTests(StoreTestCase):
    """Random operations against a plain dict (with expiry) as the oracle."""

    def _run(self, seed, n_ops):
        rng = random.Random(seed)
        clock = FakeClock()
        opts = dict(max_segment_bytes=2048, clock_ms=clock)
        db = self.open(**opts)
        model = {}      # key -> (value, expire_ms or 0)
        keys = [f"key{i}" for i in range(40)] + [f"pre:{i}" for i in range(15)]

        def live(k):
            e = model.get(k)
            return e is not None and not (e[1] and e[1] <= clock.now)

        def check_all():
            want = sorted((k.encode(), v.encode()) for k, (v, e) in model.items() if live(k))
            self.assertEqual(db.scan(""), want)

        for step in range(n_ops):
            r = rng.random()
            k = rng.choice(keys)
            if r < 0.30:
                v = f"v{rng.randrange(10**9)}" * rng.randrange(1, 6)
                ttl = rng.choice([None, None, None, 0.5, 2.0])
                db.put(k, v, ttl=ttl)
                model[k] = (v, clock.now + max(1, int(ttl * 1000)) if ttl else 0)
            elif r < 0.40:
                existed = live(k)
                self.assertEqual(db.delete(k), existed)
                model.pop(k, None)
            elif r < 0.45:
                batch = db.batch()
                for _ in range(rng.randrange(1, 6)):
                    bk = rng.choice(keys)
                    if rng.random() < 0.7:
                        bv = f"b{rng.randrange(1000)}"
                        batch.put(bk, bv)
                        model[bk] = (bv, 0)
                    else:
                        batch.delete(bk)
                        model.pop(bk, None)
                db.write(batch)
            elif r < 0.80:
                want = model[k][0].encode() if live(k) else None
                self.assertEqual(db.get(k), want, f"seed={seed} step={step} key={k}")
                self.assertEqual(db.contains_key(k), live(k))
            elif r < 0.85:
                p = rng.choice(["key1", "pre:", "key", "zzz"])
                want = sorted((kk.encode(), v.encode()) for kk, (v, e) in model.items()
                              if kk.startswith(p) and live(kk))
                self.assertEqual(db.scan(p), want)
            elif r < 0.90:
                clock.advance(rng.choice([100, 600, 2500]))
            elif r < 0.93:
                db.compact()
            elif r < 0.95:
                db.sweep_expired()
            elif r < 0.965:
                db.close()
                db = self.open(**opts)       # clean restart
            elif r < 0.975:
                db._simulate_crash()
                db = self.open(**opts)       # crash restart (no hint for the active segment)
            if step % 500 == 499:
                check_all()
        check_all()
        self.assertEqual(db.verify(), [])
        db.close()
        shutil.rmtree(self.dir)          # fresh directory for the next seed
        os.makedirs(self.dir)
        return n_ops

    def test_random_operations_match_dict_model(self):
        total = sum(self._run(seed, 4000) for seed in (11, 22, 33))
        self.assertEqual(total, 12000)


if __name__ == "__main__":
    unittest.main()
