import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from minikv import FsyncPolicy, MiniKV, Options  # noqa: E402

if os.environ.get("MINIKV_TEST_WINDOWS_SEMANTICS"):
    from tests import winsim
    winsim.enable_globally()


class StoreTestCase(unittest.TestCase):
    """Gives each test a fresh temp directory and tracks stores for cleanup."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="minikv-test-")
        self._stores = []

    def tearDown(self):
        for s in self._stores:
            try:
                s.close()
            except Exception:
                pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def open(self, **kw):
        clock = kw.pop("clock_ms", None)
        kw.setdefault("fsync_policy", FsyncPolicy.OS)
        kw.setdefault("ttl_sweep_interval_s", 0)
        store = MiniKV(self.dir, Options(**kw), clock_ms=clock)
        self._stores.append(store)
        return store

    def segment_files(self, suffix=".data"):
        return sorted(n for n in os.listdir(self.dir) if n.endswith(suffix))

    def path(self, name):
        return os.path.join(self.dir, name)


class FakeClock:
    def __init__(self, start=1_000_000):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, ms):
        self.now += ms
