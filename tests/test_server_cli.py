import io
import socket
import threading
import time
import unittest

from tests.helpers import StoreTestCase
from minikv import CorruptionError, MiniKV, Options
from minikv.cli import run_command
from minikv.client import MiniKVClient, MiniKVClientError
from minikv.hint import read_hint, write_hint
from minikv.protocol import (ErrorReply, SimpleString, encode_command, encode_reply, read_reply,
                             read_request)
from minikv.record import (FLAG_BATCH, HEADER_SIZE, decode_record, encode_batch, encode_record,
                           iter_batch, record_size)
from minikv.server import MiniKVServer


class RecordTests(unittest.TestCase):
    def test_roundtrip_and_size(self):
        raw = encode_record(b"key", b"value", 123, 456)
        self.assertEqual(len(raw), record_size(3, 5))
        rec, n = decode_record(raw)
        self.assertEqual((rec.key, rec.value, rec.timestamp, rec.expire, n), (b"key", b"value", 123, 456, len(raw)))

    def test_every_single_bit_flip_is_detected(self):
        raw = bytearray(encode_record(b"key", b"value", 1))
        for i in range(len(raw)):
            for bit in range(8):
                bad = bytearray(raw)
                bad[i] ^= 1 << bit
                with self.assertRaises(CorruptionError, msg=f"byte {i} bit {bit}"):
                    decode_record(bytes(bad))

    def test_truncation_detected(self):
        raw = encode_record(b"k", b"v" * 10, 1)
        for cut in range(1, len(raw)):
            with self.assertRaises(CorruptionError):
                decode_record(raw[:-cut])

    def test_batch_container(self):
        inner = [encode_record(b"a", b"1", 1), encode_record(b"b", b"2", 1)]
        container = encode_batch(inner, 1)
        rec, n = decode_record(container)
        self.assertTrue(rec.flags & FLAG_BATCH)
        items = list(iter_batch(rec.value))
        self.assertEqual([r.key for _, _, r in items], [b"a", b"b"])
        self.assertEqual(items[1][0], len(inner[0]))


class HintTests(StoreTestCase):
    def test_roundtrip_and_stale_detection(self):
        entries = [(b"a", 0, 30, 0, 0), (b"bb", 30, 31, 99, 0), (b"a", 61, 30, 0, 1)]
        p = self.path("x.hint")
        write_hint(p, entries, 91)
        self.assertEqual(read_hint(p, 91), entries)
        self.assertIsNone(read_hint(p, 92))                 # data file size changed => stale
        self.assertIsNone(read_hint(self.path("missing.hint"), 1))
        with open(p, "rb") as f:
            raw = bytearray(f.read())
        raw[7] ^= 1
        with open(p, "wb") as f:
            f.write(bytes(raw))
        self.assertIsNone(read_hint(p, 91))                 # CRC failure


class ProtocolTests(unittest.TestCase):
    def test_request_roundtrip_binary_safe(self):
        cmd = encode_command("SET", b"k\r\n", b"\x00\xffbin")
        self.assertEqual(read_request(io.BytesIO(cmd)), [b"SET", b"k\r\n", b"\x00\xffbin"])

    def test_inline_request(self):
        self.assertEqual(read_request(io.BytesIO(b"GET  foo\r\n")), [b"GET", b"foo"])
        self.assertEqual(read_request(io.BytesIO(b"\r\n")), [])
        self.assertIsNone(read_request(io.BytesIO(b"")))

    def test_reply_roundtrip(self):
        for r in (SimpleString("OK"), ErrorReply("ERR x"), 42, -2, b"data", None, b""):
            self.assertEqual(read_reply(io.BytesIO(encode_reply(r))), r)

    def test_bad_requests(self):
        from minikv import ProtocolError
        for bad in (b"*x\r\n", b"*1\r\nfoo\r\n", b"*1\r\n$-5\r\n", b"*99999\r\n"):
            with self.assertRaises(ProtocolError):
                read_request(io.BytesIO(bad))


class ServerTests(StoreTestCase):
    def setUp(self):
        super().setUp()
        self.db = self.open()
        self.server = MiniKVServer(self.db, port=0, workers=8).start()
        self.addCleanup(self.server.stop)

    def client(self):
        c = MiniKVClient(port=self.server.port)
        self.addCleanup(c.close)
        return c

    def test_ping_set_get_del_ttl(self):
        c = self.client()
        self.assertEqual(c.ping(), "PONG")
        self.assertEqual(c.ping("hi"), b"hi")
        self.assertTrue(c.set("k", "v"))
        self.assertEqual(c.get("k"), b"v")
        self.assertIsNone(c.get("nope"))
        self.assertEqual(c.ttl("k"), -1)
        self.assertEqual(c.ttl("nope"), -2)
        self.assertTrue(c.set("e", "v", ex=100))
        self.assertIn(c.ttl("e"), (99, 100))
        self.assertTrue(c.set("p", "v", px=1500))
        self.assertIn(c.ttl("p"), (1, 2))
        self.assertEqual(c.exists("k", "e", "nope"), 2)
        self.assertEqual(c.delete("k", "nope"), 1)
        self.assertIsNone(c.get("k"))
        self.assertEqual(self.db.get("e"), b"v")             # server writes go to the real store

    def test_binary_values_and_spaces(self):
        c = self.client()
        blob = bytes(range(256)) + b"\r\n$5\r\n"
        c.set(b"bin key", blob)
        self.assertEqual(c.get(b"bin key"), blob)

    def test_errors_do_not_kill_the_connection(self):
        c = self.client()
        with self.assertRaises(MiniKVClientError):
            c._call("BOGUS")
        with self.assertRaises(MiniKVClientError):
            c._call("GET")
        with self.assertRaises(MiniKVClientError):
            c._call("SET", "k", "v", "EX", "abc")
        with self.assertRaises(MiniKVClientError):
            c._call("SET", "", "v")
        self.assertEqual(c.ping(), "PONG")

    def test_inline_protocol_over_raw_socket(self):
        with socket.create_connection(("127.0.0.1", self.server.port), timeout=3) as s:
            f = s.makefile("rb")
            s.sendall(b"PING\r\nSET a 1\r\nGET a\r\nTTL a\r\nDEL a\r\n")
            self.assertEqual([read_reply(f) for _ in range(5)],
                             [SimpleString("PONG"), SimpleString("OK"), b"1", -1, 1])

    def test_malformed_input_gets_error_and_close(self):
        with socket.create_connection(("127.0.0.1", self.server.port), timeout=3) as s:
            s.sendall(b"*abc\r\n")
            reply = read_reply(s.makefile("rb"))
            self.assertIsInstance(reply, ErrorReply)

    def test_many_concurrent_clients(self):
        errors = []

        def run(i):
            try:
                with MiniKVClient(port=self.server.port) as c:
                    for j in range(100):
                        c.set(f"c{i}-{j}", f"v{i}-{j}")
                        if c.get(f"c{i}-{j}") != f"v{i}-{j}".encode():
                            errors.append((i, j))
            except Exception as exc:  # noqa
                errors.append(repr(exc))
        ts = [threading.Thread(target=run, args=(i,)) for i in range(20)]   # more clients than workers
        for t in ts:
            t.start()
        for t in ts:
            t.join(30)
        self.assertEqual(errors, [])
        self.assertEqual(len(self.db), 2000)

    def test_ttl_expires_over_the_wire(self):
        c = self.client()
        c.set("short", "v", px=100)
        time.sleep(0.25)
        self.assertIsNone(c.get("short"))
        self.assertEqual(c.ttl("short"), -2)


class CliTests(StoreTestCase):
    def run_cmds(self, db, *lines):
        out = io.StringIO()
        for line in lines:
            if not run_command(db, line, out):
                break
        return out.getvalue().splitlines()

    def test_session(self):
        db = self.open()
        out = self.run_cmds(db, 'SET name "Ada Lovelace"', "GET name", "SET a:1 x", "SET a:2 y",
                            "SCAN a:", "DEL a:1", "DEL a:1", "GET a:1", "GET missing", "TTL name")
        self.assertEqual(out, ["OK", "Ada Lovelace", "OK", "OK", "a:1 => x", "a:2 => y", "(2 entries)",
                               "1", "0", "(nil)", "(nil)", "-1"])

    def test_ttl_stats_compact_help_exit_and_errors(self):
        db = self.open()
        out = self.run_cmds(db, "SET k v EX 50", "TTL k", "STATS", "COMPACT", "HELP", "FOO", "SET onlykey",
                            "SET 'unterminated", "EXIT", "GET k")
        self.assertEqual(out[0:2], ["OK", "50"])
        self.assertTrue(any('"keys": 1' in l for l in out))
        self.assertTrue(any(l.startswith("compacted") or l == "nothing to compact" for l in out))
        self.assertTrue(any("unknown command" in l for l in out))
        self.assertTrue(any("usage: SET" in l for l in out))
        self.assertTrue(any(l.startswith("(error)") and "quotation" in l for l in out))
        self.assertFalse(any(l == "(nil)" for l in out))       # EXIT stopped the session


if __name__ == "__main__":
    unittest.main()
