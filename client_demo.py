"""Talks to a running server (start minikv_server.py first):  python client_demo.py"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
from minikv.client import MiniKVClient  # noqa: E402

with MiniKVClient("127.0.0.1", 6399) as c:
    print("PING  ->", c.ping())
    print("SET   ->", c.set("k", "v", ex=60))
    print("GET   ->", c.get("k"))
    print("TTL   ->", c.ttl("k"))
    print("DEL   ->", c.delete("k"))
    print("GET   ->", c.get("k"))
