"""TCP server launcher:  python minikv_server.py --dir data --port 6399"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
from minikv.server import main  # noqa: E402

raise SystemExit(main())
