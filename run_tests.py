"""Cross-platform test runner (works on Windows, macOS, Linux; no make, no env vars needed).

    python run_tests.py            # verbose
    python run_tests.py -q         # quiet
"""
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, ROOT)

if __name__ == "__main__":
    verbosity = 1 if "-q" in sys.argv else 2
    suite = unittest.defaultTestLoader.discover(os.path.join(ROOT, "tests"), top_level_dir=ROOT)
    result = unittest.TextTestRunner(verbosity=verbosity).run(suite)
    print(f"\n{result.testsRun} tests, {len(result.failures)} failures, {len(result.errors)} errors, "
          f"{len(result.skipped)} skipped")
    raise SystemExit(0 if result.wasSuccessful() else 1)
