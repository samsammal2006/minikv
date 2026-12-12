"""Quick end-to-end demo. Run:  python demo.py"""
import os
import shutil
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
from minikv import FsyncPolicy, MiniKV, Options  # noqa: E402

DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "demo-data")
shutil.rmtree(DATA, ignore_errors=True)

with MiniKV(DATA, Options(fsync_policy=FsyncPolicy.ALWAYS, max_segment_bytes=1024)) as db:
    db.put("name", "Ada")
    db.put("token", "abc", ttl=30)
    with db.batch() as b:
        b.put("a", "1").put("b", "2")
    for i in range(200):
        db.put(f"counter:{i % 10}", str(i))          # lots of overwrites -> garbage to compact
    db.delete("a")
    print("get name        :", db.get("name"))
    print("ttl(token) ms   :", db.ttl_ms("token"))
    print("scan counter:   :", db.scan("counter:")[:3], "...")
    before = db.stats()
    result = db.compact()
    after = db.stats()
    print(f"compaction      : {before['segments']} -> {after['segments']} segments, "
          f"{before['disk_bytes']} -> {after['disk_bytes']} bytes")

with MiniKV(DATA) as db:                              # reopen: everything must still be there
    print("after reopen    :", db.get("name"), db.get("b"), db.get("a"), db.get("counter:9"))
    print("recovery report :", db.recovery_report)
    print("verify          :", db.verify() or "all records pass CRC")

shutil.rmtree(DATA, ignore_errors=True)
print("OK")
