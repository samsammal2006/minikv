"""Interactive shell launcher:  python minikv_cli.py --dir data"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
from minikv.cli import main  # noqa: E402

raise SystemExit(main())
