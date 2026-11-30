"""Behavioral direct-file receive + worker-only import tests (Main runs).

Covers exact bytes, interrupted PUT recovery, lost-ACK replay,
offset conflicts, path/symlink/auth/disk bounds, growing partial JSONL, capture
replacement, legacy OTLP overlap dedup with exact nanoseconds,
invalid-source isolation, and crash replay. No live data, no services.
"""

import base64
import concurrent.futures
import http.client
import hashlib
import json
import os
import tempfile
import sys
import time
import threading
import types
import urllib.parse
import unittest
from http.server import HTTPServer
from unittest.mock import patch
from decimal import Decimal
from pathlib import Path

from scripts.ingest.can import can_files
from scripts.ingest.can.can_files import (
    FileImporter, FileStore, _parse_capture,
    _parse_chunk,
)
from scripts.ingest.can.can_receiver import Archive, DownstreamError, Greptime, Receiver, Worker
from tests.test_can_receiver import SQLSink, synthetic_decoder

class _DirtyFailureSink(SQLSink):
    def do_POST(self):
        payload = self.rfile.read(int(self.headers["Content-Length"]))
        sql = urllib.parse.parse_qs(payload.decode("ascii"))["sql"][0]
        failed = self.server.mode == "outage" or (
            self.server.mode == "dirty_failure" and "vehicle_signal_dirty" in sql)
        body = (b"failure" if failed else
                json.dumps({"code": 0, "output": [
                    {"affectedrows": sql.count("),(") + 1}]}).encode())
        self.send_response(503 if failed else 200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


AUTH = "fixture-user:fixture-password"
AUTH_HEADER = "Basic " + base64.b64encode(AUTH.encode()).decode()
IDENT = {"X-CAN-Vehicle": "synthetic", "X-CAN-Collector": "fixture"}
STARTED_UTC = "2026-10-04T07:24:48.015510123Z"
STARTED_NS = 1791098688015510123


def _capture(started_utc=STARTED_UTC, firmware="synthetic", raw_hash=None, extra=None):
    doc = {"schema_version": 1, "started_utc": started_utc,
           "vehicle_firmware": firmware}
    if raw_hash is not None:
        doc["raw_file_sha256"] = raw_hash
    doc.update(extra or {})
    return json.dumps(doc).encode()


def _line(seq, stamp, phase="capture", payload=b"t12320200\r"):
    return (b'{"seq":%d,"t_s":%s,"phase":"%s","data_b64":"%s"}\n'
            % (seq, stamp, phase.encode(),
               base64.b64encode(payload)))


class _Fixture:
    def __init__(self, test):
        self.test = test
        self.tmp = tempfile.TemporaryDirectory()
        test.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.archive = Archive(root / "raw.sqlite", disk_reserve_bytes=0)
        decoder = synthetic_decoder(self.tmp.name)
        self.archive.register_epoch(decoder)
        self.decoder = decoder
        self.store = FileStore(self.archive, "synthetic", "fixture")

    def put(self, filename, body, offset=0, session="s1"):
        return self.store.put(session, filename, offset, body)


SERIAL_FILE = "serial_chunks.jsonl"


def _drain(importer):
    for _ in range(100):
        if not importer.import_once():
            return
    raise AssertionError("bounded fixture did not reach importer idle")


class StrictParsing(unittest.TestCase):
    def test_exact_decimal_ns_and_order(self):
        chunk, stamp = _parse_chunk(
            _line(0, b"0.000000007")[:-1], 0, None, STARTED_NS)
        self.assertEqual((chunk["offset_ns"], stamp), (7, Decimal("0.000000007")))
        chunk, stamp = _parse_chunk(
            _line(1, b"0.000000007")[:-1], 1, stamp, STARTED_NS)
        self.assertEqual(chunk["offset_ns"], 7)
        with self.assertRaises(Exception):
            _parse_chunk(_line(1, b"0.000000006")[:-1], 1, stamp, STARTED_NS)
        with self.assertRaises(Exception):
            _parse_chunk(_line(1, b"1e400")[:-1], 1, stamp, STARTED_NS)

    def test_sub_nanosecond_digits_truncate(self):
        chunk, _ = _parse_chunk(
            _line(0, b"0.0000000079")[:-1], 0, None, STARTED_NS)
        self.assertEqual(chunk["offset_ns"], 7)

    def test_extreme_exponents_stay_bounded(self):
        for stamp in (b"1e-100000000", b"0e100000000", b"1.5e-100000000",
                      b"0.00000000000000000000000001"):
            chunk, _ = _parse_chunk(
                _line(0, stamp)[:-1], 0, None, STARTED_NS)
            self.assertEqual(chunk["offset_ns"], 0)
        chunk, _ = _parse_chunk(
            _line(0, b"9223372036.854775806")[:-1], 0, None, 1)
        self.assertEqual(chunk["offset_ns"], 9223372036854775806)
        with self.assertRaises(Exception):
            _parse_chunk(_line(0, b"9223372036.854775807")[:-1], 0, None, 1)

    def test_start_ns_boundary_rejects_overflow_fraction(self):
        with self.assertRaises(Exception):
            _parse_capture(b'{"schema_version":1,'
                           b'"started_utc":"2262-04-11T23:47:16.854775808Z"}')
        capture = _parse_capture(b'{"schema_version":1,'
                                 b'"started_utc":"2262-04-11T23:47:16.854775807Z"}')
        self.assertEqual(capture["started_ns"], 2 ** 63 - 1)

    def test_escaped_backslash_not_surrogate(self):
        # A literal backslash before uXXXX is valid JSON text, not an
        # escape; probe through _parse_capture which accepts extra keys.
        with self.assertRaises(Exception):
            _parse_capture(b'{"schema_version":1,"started_utc":"2026-10-04T07:24:48Z",'
                           b'"vehicle_firmware":"bad\\ud800"}')
        ok = _parse_capture(b'{"schema_version":1,"started_utc":"2026-10-04T07:24:48Z",'
                            b'"vehicle_firmware":"a\\\\ud800b"}')
        self.assertTrue(ok["ready"])

    def test_unicode_metadata_and_nested_surrogate(self):
        capture = _parse_capture(_capture(firmware="v2 한글", extra={"note": ["확인"]}))
        self.assertEqual(capture["firmware"], "v2 한글")
        bad = (b'{"schema_version":1,"started_utc":"2026-10-04T07:24:48Z",'
               b'"note":{"nested":"\\ud800"}}')
        with self.assertRaises(Exception):
            _parse_capture(bad)

class FileStoreBehavior(unittest.TestCase):
    def test_configured_chunk_limit_and_recovery_after_lowering(self):
        fix = _Fixture(self)
        limit = 4 * 1024 * 1024 + 1
        store = FileStore(fix.archive, "synthetic", "fixture", max_chunk_bytes=limit)
        body = b"x" * limit
        ack = store.put("large", SERIAL_FILE, 1, body)
        expected = {"version": 3, "session_id": "large", "file": SERIAL_FILE,
                    "offset": 0, "ranges": [{"offset": 1, "length": limit}]}
        self.assertEqual({key: ack[key] for key in expected}, expected)
        path = store.path("large", SERIAL_FILE)
        self.assertEqual(path.read_bytes(), b"\0" + body)

        with self.assertRaises(can_files.FileRejection) as rejected:
            store.put("large", SERIAL_FILE, limit + 1, b"y" * (limit + 1))
        self.assertEqual(rejected.exception.status, 413)
        self.assertEqual(store.status("large", SERIAL_FILE), expected)
        self.assertEqual(path.read_bytes(), b"\0" + body)

        restarted = FileStore(fix.archive, "synthetic", "fixture", max_chunk_bytes=1)
        self.assertEqual(restarted.status("large", SERIAL_FILE), expected)
        completed = restarted.put("large", SERIAL_FILE, 0, b"a")
        self.assertEqual((completed["offset"], completed["ranges"]), (limit + 1, []))
        self.assertEqual(path.read_bytes(), b"a" + body)

    def test_nonpositive_chunk_limit_is_invalid(self):
        fix = _Fixture(self)
        for limit in (0, -1):
            with self.subTest(limit=limit):
                with self.assertRaises(can_files.FileConfigurationError):
                    FileStore(fix.archive, "synthetic", "fixture", max_chunk_bytes=limit)

    def test_exact_bytes_and_status(self):
        fix = _Fixture(self)
        self.assertEqual(fix.store.status("new", "serial_chunks.jsonl"),
                         {"version": 3, "session_id": "new",
                          "file": "serial_chunks.jsonl", "offset": 0, "ranges": []})
        body = _line(0, b"0.000000007")
        ack = fix.put("serial_chunks.jsonl", body)
        self.assertEqual(ack["offset"], len(body))
        self.assertEqual(fix.store.path("s1", "serial_chunks.jsonl").read_bytes(), body)


    def test_interrupted_put_recovers_to_committed(self):
        fix = _Fixture(self)
        body = _line(0, b"0.000000007")
        fix.put("serial_chunks.jsonl", body)
        data = fix.store.path("s1", "serial_chunks.jsonl")
        with open(data, "ab") as handle:
            handle.write(b"uncommitted-tail")
        ack = fix.store.status("s1", "serial_chunks.jsonl")
        self.assertEqual(ack["offset"], len(body))
        self.assertEqual(data.read_bytes()[:len(body)], body)

    def test_lost_ack_replay_and_offset_conflicts(self):
        fix = _Fixture(self)
        body = _line(0, b"0.000000007")
        first = fix.put("serial_chunks.jsonl", body)
        try:
            replay = fix.put("serial_chunks.jsonl", body, offset=0)
        except can_files.FileRejection as exc:
            self.assertEqual(exc.status, 409)
            self.assertEqual(fix.store.status("s1", SERIAL_FILE)["offset"], len(body))
        else:
            self.assertEqual(replay, first)
        for offset, conflicting in ((0, b"z"), (0, body + b"x"),
                                    (1, _line(9, b"9"))):
            with self.assertRaises(Exception) as ctx:
                fix.put("serial_chunks.jsonl", conflicting, offset=offset)
            self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(fix.store.path("s1", SERIAL_FILE).read_bytes(), body)

    def test_concurrent_distinct_files(self):
        fix = _Fixture(self)
        names = ["events.jsonl", SERIAL_FILE]
        barrier = threading.Barrier(2)
        receipts = {}

        def upload(name):
            barrier.wait()
            receipts[name] = fix.put(name, name.encode())

        threads = [threading.Thread(target=upload, args=(name,)) for name in names]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        for name in names:
            self.assertEqual(receipts[name], {"version": 3, "session_id": "s1",
                                              "file": name, "offset": len(name), "ranges": [],
                                              "accepted_offset": 0, "accepted_length": len(name)})
            self.assertEqual(fix.store.path("s1", name).read_bytes(), name.encode())


    def test_bounds_paths_symlinks_and_auth_surface(self):
        fix = _Fixture(self)
        for session, name in [("../x", "serial_chunks.jsonl"),
                              ("s1", "nope.json"), ("s1", "x/../y")]:
            with self.assertRaises(Exception) as ctx:
                fix.store.status(session, name)
            self.assertEqual(ctx.exception.status, 404)
        with self.assertRaises(Exception) as ctx:
            fix.put("serial_chunks.jsonl", b"x" * (4 * 1024 * 1024 + 1))
        self.assertEqual(ctx.exception.status, 413)
        directory = fix.store.root / "synthetic" / "fixture" / "evil"
        directory.mkdir(parents=True, mode=0o700, exist_ok=True)
        (directory / "serial_chunks.jsonl").symlink_to("/etc/hostname")
        with self.assertRaises(Exception) as ctx:
            fix.store.status("evil", "serial_chunks.jsonl")
        self.assertEqual(ctx.exception.status, 404)
        original = _line(0, b"1")
        fix.put("serial_chunks.jsonl", original, session="safe")
        saved = fix.store.path("safe", "serial_chunks.jsonl")
        committed = saved.with_name(saved.name + ".committed")
        committed.unlink()
        zero = saved.parent / "zero"
        zero.write_bytes(b"0")
        committed.symlink_to(zero)
        with self.assertRaises(Exception) as ctx:
            fix.store.status("safe", "serial_chunks.jsonl")
        self.assertEqual(ctx.exception.status, 404)
        self.assertEqual(saved.read_bytes(), original)

    def test_disk_reserve_maps_to_507(self):
        fix = _Fixture(self)
        fix.archive.disk_reserve_bytes = 1 << 62
        with self.assertRaises(Exception) as ctx:
            fix.put("serial_chunks.jsonl", _line(0, b"1"))
        self.assertEqual(ctx.exception.status, 507)

    def test_capture_replace_without_snapshot_history(self):
        fix = _Fixture(self)
        first = _capture()
        ack = fix.put("capture.json", first)
        self.assertEqual(ack["offset"], len(first))
        second = _capture(firmware="v2")
        ack = fix.put("capture.json", second)
        self.assertEqual(ack["offset"], len(second))
        self.assertEqual(fix.store.path("s1", "capture.json").read_bytes(), second)
        snapshots = list((fix.store.root / "synthetic" / "fixture"
                          / "s1" / "snapshots").glob("*.json"))
        self.assertEqual(snapshots, [])
        with self.assertRaises(Exception) as ctx:
            fix.store.put("s1", "capture.json", 3, second)
        self.assertEqual(ctx.exception.status, 409)


class LiveFileHttp(unittest.TestCase):
    def test_blocked_commit_is_session_scoped(self):
        fix = _Fixture(self)
        server = Receiver(("127.0.0.1", 0), fix.archive, "synthetic", "fixture",
                          "fixture-user", "fixture-password", timeout=3)
        serving = threading.Thread(target=server.serve_forever, daemon=True)
        serving.start()
        entered, release = threading.Event(), threading.Event()
        fix.put(SERIAL_FILE, b"old", session="a")
        inode = fix.store.path("a", SERIAL_FILE).stat().st_ino
        real_fsync = os.fsync

        def held_fsync(fd):
            if os.fstat(fd).st_ino == inode and not entered.is_set():
                entered.set()
                if not release.wait(10):
                    raise TimeoutError("commit not released")
            return real_fsync(fd)

        def request(method, session, body=None, offset=0):
            conn = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
            try:
                headers = {"Authorization": AUTH_HEADER, **IDENT}
                if method == "PUT":
                    headers.update({"Content-Type": "application/octet-stream",
                                    "X-CAN-Offset": str(offset)})
                    body += hashlib.sha256(body).digest()
                conn.request(method, f"/v1/files/{session}/{SERIAL_FILE}", body, headers)
                response = conn.getresponse()
                payload = response.read()
                return response.status, json.loads(payload)
            finally:
                conn.close()

        pool = concurrent.futures.ThreadPoolExecutor(max_workers=4)
        try:
            with patch.object(os, "fsync", side_effect=held_fsync):
                first = pool.submit(request, "PUT", "a", b"one", 3)
                self.assertTrue(entered.wait(5))
                rival = pool.submit(request, "PUT", "a", b"two", 6)
                other_get = pool.submit(request, "GET", "b")
                other_put = pool.submit(request, "PUT", "b", b"other")
                self.assertEqual(other_get.result(timeout=3)[0], 200)
                self.assertEqual(other_put.result(timeout=3), (200, {
                    "version": 3, "session_id": "b", "file": SERIAL_FILE, "offset": 5,
                    "ranges": [], "accepted_offset": 0, "accepted_length": 5}))
                self.assertFalse(first.done())
                release.set()
                self.assertEqual(first.result(timeout=5)[1]["offset"], 6)
                self.assertEqual(rival.result(timeout=5)[1]["offset"], 9)
            self.assertEqual(fix.store.path("a", SERIAL_FILE).read_bytes(), b"oldonetwo")
            self.assertEqual(fix.store.path("b", SERIAL_FILE).read_bytes(), b"other")
        finally:
            release.set()
            pool.shutdown(wait=True)
            server.shutdown()
            server.server_close()
            serving.join(5)

    def test_overlapping_writes_respect_disk_reservations(self):
        fix = _Fixture(self)
        fix.put(SERIAL_FILE, b"old", session="a")
        fix.put(SERIAL_FILE, b"kept", session="b")
        inode = fix.store.path("a", SERIAL_FILE).stat().st_ino
        entered, release = threading.Event(), threading.Event()
        real_fsync = os.fsync

        def held_fsync(fd):
            if os.fstat(fd).st_ino == inode and not entered.is_set():
                entered.set()
                if not release.wait(10):
                    raise TimeoutError("commit not released")
            return real_fsync(fd)

        def put(session, offset, body):
            try:
                return fix.put(SERIAL_FILE, body, offset, session), None
            except can_files.FileRejection as exc:
                return None, exc.status

        pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)
        try:
            with patch("scripts.ingest.can.can_receiver.shutil.disk_usage",
                       return_value=types.SimpleNamespace(free=7)), \
                    patch.object(os, "fsync", side_effect=held_fsync):
                first = pool.submit(put, "a", 3, b"1234")
                self.assertTrue(entered.wait(5))
                second = pool.submit(put, "b", 4, b"5678")
                self.assertEqual(second.result(timeout=3), (None, 507))
                self.assertEqual(fix.store.path("b", SERIAL_FILE).read_bytes(), b"kept")
                release.set()
                self.assertEqual(first.result(timeout=5)[0]["offset"], 7)
                self.assertEqual(put("b", 4, b"5678")[0]["offset"], 8)
            self.assertEqual(fix.store.path("a", SERIAL_FILE).read_bytes(), b"old1234")
            self.assertEqual(fix.store.path("b", SERIAL_FILE).read_bytes(), b"kept5678")
        finally:
            release.set()
            pool.shutdown(wait=True)

    def test_get_put_roundtrip_over_http(self):
        with tempfile.TemporaryDirectory() as directory:
            archive = Archive(Path(directory) / "raw.sqlite", disk_reserve_bytes=0)
            archive.register_epoch(synthetic_decoder(directory))
            server = Receiver(("127.0.0.1", 0), archive, "synthetic", "fixture",
                              "fixture-user", "fixture-password", timeout=5)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                import http.client
                conn = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)

                def call(method, target, body=None, extra=None):
                    headers = {"Authorization": AUTH_HEADER, **IDENT}
                    if extra:
                        headers.update(extra)
                    conn.request(method, target, body=body, headers=headers)
                    response = conn.getresponse()
                    payload = response.read()
                    return response.status, payload

                status, payload = call(
                    "GET", "/v1/files/s1/serial_chunks.jsonl")
                self.assertEqual((status, json.loads(payload)["offset"]), (200, 0))
                status, _ = call("GET", "/v1/files/s1/nope.json")
                self.assertEqual(status, 404)
                status, _ = call("GET", "/v1/files/s1/serial_chunks.jsonl",
                                 extra={"X-CAN-Vehicle": "other"})
                self.assertEqual(status, 403)
                # Route regression: exactly one separator; queries,
                # traversal, and nesting refuse without touching bytes.
                for bad in ("/v1/files/s1", "/v1/files/s1/",
                            "/v1/files/a/b/c", "/v1/files/s1/x?y=1",
                            "/v1/files/../s1/serial_chunks.jsonl"):
                    status, _ = call("GET", bad)
                    self.assertEqual(status, 404, bad)
                # Capture Content-Length caps at 64KiB before any read.
                import socket
                raw = socket.create_connection(("127.0.0.1", server.server_port), timeout=5)
                try:
                    raw.sendall(
                        b"PUT /v1/files/s1/capture.json HTTP/1.1\r\nHost: x\r\n"
                        b"Authorization: " + AUTH_HEADER.encode() + b"\r\n"
                        b"Content-Type: application/octet-stream\r\n"
                        b"Content-Length: 70000\r\n"
                        b"X-CAN-Vehicle: synthetic\r\nX-CAN-Collector: fixture\r\n"
                        b"X-CAN-Offset: 0\r\nConnection: close\r\n\r\n")
                    reply = b""
                    while b"\r\n\r\n" not in reply:
                        chunk = raw.recv(4096)
                        if not chunk:
                            break
                        reply += chunk
                finally:
                    raw.close()
                self.assertIn(b" 413 ", reply.split(b"\r\n", 1)[0])
                status, _ = call("PUT", "/v1/files/s1/serial_chunks.jsonl",
                                 body=b"x" + hashlib.sha256(b"x").digest(),
                                 extra={"Content-Type": "application/octet-stream",
                                        "X-CAN-Offset": "0"})
                self.assertEqual(status, 200)
                status, payload = call("GET", "/v1/files/s1/serial_chunks.jsonl")
                ack = json.loads(payload)
                self.assertEqual((status, ack), (200, {
                    "version": 3, "session_id": "s1",
                    "file": SERIAL_FILE, "offset": 1, "ranges": []}))
                # Four persistent uploader connections must leave capacity for
                # a separate status request.
                held = []
                try:
                    for index in range(4):
                        peer = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
                        held.append(peer)
                        peer.request("PUT", f"/v1/files/parallel{index}/{SERIAL_FILE}",
                                     body=b"x" + hashlib.sha256(b"x").digest(),
                                     headers={"Authorization": AUTH_HEADER, **IDENT,
                                                         "Content-Type": "application/octet-stream",
                                                         "X-CAN-Offset": "0"})
                        response = peer.getresponse()
                        self.assertEqual(response.status, 200)
                        self.assertEqual(json.loads(response.read())["offset"], 1)
                    status, payload = call("GET", "/v1/files/s1/serial_chunks.jsonl")
                    self.assertEqual((status, json.loads(payload)["offset"]), (200, 1))
                finally:
                    for peer in held:
                        peer.close()
            finally:
                conn.close()
                server.shutdown()
                server.server_close()
                thread.join(3)
class ParallelFileRegression(unittest.TestCase):
    def test_http_out_of_order_digest_and_restart(self):
        fix = _Fixture(self)
        server = Receiver(("127.0.0.1", 0), fix.archive, "synthetic", "fixture",
                          "fixture-user", "fixture-password", timeout=5)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        url = "/v1/files/s1/" + SERIAL_FILE
        headers = {"Authorization": AUTH_HEADER, **IDENT,
                   "Content-Type": "application/octet-stream"}
        slow = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
        fast = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)

        def call(method, body=None, offset=0):
            fast.request(method, url, body=body,
                         headers={**headers, "X-CAN-Offset": str(offset)})
            response = fast.getresponse()
            return response.status, json.loads(response.read())

        try:
            first, second = b"first-", b"second"
            wire = first + hashlib.sha256(first).digest()
            slow.putrequest("PUT", url)
            for key, value in {**headers, "X-CAN-Offset": "0",
                               "Content-Length": str(len(wire))}.items():
                slow.putheader(key, value)
            slow.endheaders()
            slow.send(wire[:1])
            status, ack = call("PUT", second + hashlib.sha256(second).digest(), len(first))
            self.assertEqual(status, 200)
            self.assertEqual((ack["offset"], ack["ranges"], ack["accepted_offset"],
                              ack["accepted_length"]),
                             (0, [{"offset": len(first), "length": len(second)}],
                              len(first), len(second)))
            status, _ = call("PUT", b"bad" + bytes(32), 0)
            self.assertGreaterEqual(status, 400)
            restarted = FileStore(fix.archive, "synthetic", "fixture")
            self.assertEqual(restarted.status("s1", SERIAL_FILE)["ranges"], ack["ranges"])
            self.assertEqual(restarted.status("s1", SERIAL_FILE)["offset"], 0)
            slow.send(wire[1:])
            response = slow.getresponse()
            self.assertEqual(response.status, 200)
            completed = json.loads(response.read())
            self.assertEqual((completed["offset"], completed["ranges"]),
                             (len(first + second), []))
            self.assertEqual(fix.store.path("s1", SERIAL_FILE).read_bytes(), first + second)
        finally:
            slow.close()
            fast.close()
            server.shutdown()
            server.server_close()
            thread.join(5)

    def test_legacy_prefix_hole_and_import_boundary(self):
        fix = _Fixture(self)
        directory = fix.store.root / "synthetic" / "fixture" / "legacy"
        directory.mkdir(mode=0o700)
        legacy = b"\0" * 4096 + b"historical"
        path = directory / SERIAL_FILE
        path.write_bytes(legacy)
        (directory / (SERIAL_FILE + ".committed")).write_bytes(str(len(legacy)).encode())
        status = fix.store.status("legacy", SERIAL_FILE)
        self.assertEqual((status["offset"], status["ranges"]), (len(legacy), []))
        fix.store.put("legacy", SERIAL_FILE, len(legacy) + 3, b"tail")
        restarted = FileStore(fix.archive, "synthetic", "fixture")
        self.assertEqual(restarted.status("legacy", SERIAL_FILE)["offset"], len(legacy))
        restarted.put("legacy", SERIAL_FILE, len(legacy), b"gap")
        self.assertEqual(path.read_bytes(), legacy + b"gaptail")

        fix.put("capture.json", _capture(), session="import")
        first, second = _line(0, b"0"), _line(1, b"1")
        fix.put(SERIAL_FILE, second, offset=len(first), session="import")
        importer = FileImporter(fix.archive)
        _drain(importer)
        with fix.archive.connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM raw_chunks").fetchone()[0], 0)
        fix.put(SERIAL_FILE, first, session="import")
        _drain(FileImporter(fix.archive))
        with fix.archive.connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM raw_chunks").fetchone()[0], 2)




class FileImporterBehavior(unittest.TestCase):
    def _session(self, fix, session, lines, capture=None):
        directory = fix.store.root / "synthetic" / "fixture" / session
        directory.mkdir(parents=True, mode=0o700, exist_ok=True)
        body = b"".join(lines)
        default = _capture(raw_hash=hashlib.sha256(body).hexdigest(),
                           extra={"chunks": len(lines), "complete": True})
        (directory / "capture.json").write_bytes(
            capture if capture is not None else default)
        (directory / "serial_chunks.jsonl").write_bytes(body)
        (directory / "serial_chunks.jsonl.committed").write_bytes(str(len(body)).encode())
        return body

    def test_absent_and_unready_capture_do_not_open_import_connection(self):
        fix = _Fixture(self)
        importer = FileImporter(fix.archive)
        directory = fix.store.root / "synthetic" / "fixture" / "s1"
        directory.mkdir()
        with patch.object(importer, "_connect", side_effect=AssertionError("unexpected connection")):
            self.assertFalse(importer._import_session("synthetic", "fixture", "s1"))
            (directory / "capture.json").write_bytes(b'{"schema_version":1}')
            self.assertFalse(importer._import_session("synthetic", "fixture", "s1"))
        self._session(fix, "s1", [_line(0, b"0")], capture=_capture())
        self.assertTrue(importer._import_session("synthetic", "fixture", "s1"))

    def test_idle_preflight_and_capture_error_recovery(self):
        fix = _Fixture(self)
        first = _line(0, b"0")
        self._session(fix, "s1", [first], capture=_capture())
        importer = FileImporter(fix.archive)
        self.assertTrue(importer.import_once())
        self.assertFalse(importer.import_once())

        directory = fix.store.root / "synthetic" / "fixture" / "s1"
        (directory / "capture.json").write_bytes(b"invalid")
        self.assertFalse(importer.import_once())
        self.assertEqual(importer.errors()[0]["file"], "capture.json")
        second = _line(1, b"1")
        (directory / SERIAL_FILE).write_bytes(first + second)
        (directory / (SERIAL_FILE + ".committed")).write_bytes(
            str(len(first + second)).encode())
        (directory / "capture.json").write_bytes(_capture())
        self.assertTrue(importer.import_once())
        self.assertEqual(importer.errors(), [])
        with fix.archive.connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM raw_chunks").fetchone()[0], 2)

    def test_idle_importer_reopens_a_session_when_its_commit_advances(self):
        fix = _Fixture(self)
        first, second = _line(0, b"0"), _line(1, b"1")
        fix.put("capture.json", _capture())
        fix.put(SERIAL_FILE, first)
        importer = FileImporter(fix.archive)
        _drain(importer)
        # The same session can get more data even after an idle pass.
        fix.put(SERIAL_FILE, second, len(first))
        _drain(importer)
        with fix.archive.connect() as conn:
            self.assertEqual([row[0] for row in conn.execute("SELECT seq FROM raw_chunks ORDER BY seq")], [0, 1])
            self.assertEqual(conn.execute("SELECT file_offset FROM file_import_state").fetchone()[0],
                             len(first) + len(second))

    def test_bounded_reads_discovery_fairness_and_restart(self):
        fix = _Fixture(self)
        lines = [_line(i, b"0") for i in range(1200)]
        self._session(fix, "a", lines, capture=_capture())
        path = fix.store.root / "synthetic" / "fixture" / "a" / SERIAL_FILE
        serial_inode = path.stat().st_ino
        pread = os.pread
        serial_reads = []

        def counted(fd, size, offset):
            data = pread(fd, size, offset)
            if os.fstat(fd).st_ino == serial_inode:
                serial_reads.append(len(data))
            return data

        importer = FileImporter(fix.archive, max_lines=32)
        with patch.object(can_files.os, "pread", side_effect=counted):
            self.assertTrue(importer.import_once())
        self.assertLessEqual(sum(serial_reads), 4096)
        self._session(fix, "b", [_line(0, b"0")], capture=_capture())
        for _ in range(17):
            self.assertTrue(importer.import_once())
        with fix.archive.connect() as conn:
            rows = conn.execute(
                "SELECT session_id,next_seq FROM file_import_state ORDER BY session_id"
            ).fetchall()
        self.assertEqual(rows[1]["session_id"], "b")
        self.assertEqual(rows[1]["next_seq"], 1)
        restarted = FileImporter(fix.archive, max_lines=32)
        _drain(restarted)
        with fix.archive.connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM raw_chunks").fetchone()[0], 1201)

    def test_cached_session_revalidates_replaced_directory(self):
        fix = _Fixture(self)
        self._session(fix, "a", [_line(0, b"0"), _line(1, b"0")], capture=_capture())
        importer = FileImporter(fix.archive, max_lines=1)
        self.assertTrue(importer.import_once())
        directory = fix.store.root / "synthetic" / "fixture" / "a"
        moved = Path(fix.tmp.name) / "relocated"
        directory.rename(moved)
        directory.symlink_to(moved, target_is_directory=True)
        self.assertFalse(importer.import_once())
        with fix.archive.connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM raw_chunks").fetchone()[0], 1)

    def test_growing_partial_prefix_and_bounded_drain(self):
        fix = _Fixture(self)
        lines = [_line(0, b"0.000000007"), _line(1, b"0.000000008")]
        body = self._session(fix, "s1", lines)
        importer = FileImporter(fix.archive, max_lines=1)
        self.assertTrue(importer.import_once())
        self.assertTrue(importer.import_once())
        self.assertFalse(importer.import_once())
        with fix.archive.connect() as conn:
            rows = conn.execute("SELECT seq,offset_ns FROM raw_chunks ORDER BY seq").fetchall()
        self.assertEqual([(r[0], r[1]) for r in rows], [(0, 7), (1, 8)])
        partial = body[:len(lines[0]) + 3]
        directory = fix.store.root / "synthetic" / "fixture" / "s2"
        directory.mkdir(parents=True, mode=0o700, exist_ok=True)
        (directory / "capture.json").write_bytes(_capture())
        (directory / "serial_chunks.jsonl").write_bytes(partial)
        (directory / "serial_chunks.jsonl.committed").write_bytes(str(len(partial)).encode())
        importer = FileImporter(fix.archive)
        for _ in range(10):
            if not importer.import_once():
                break
        self.assertEqual(fix.archive.status()["raw_chunks"], 3)
        self.assertEqual(importer.errors(), [])
        full = b"".join(lines)
        (directory / "serial_chunks.jsonl").write_bytes(full)
        (directory / "serial_chunks.jsonl.committed").write_bytes(str(len(full)).encode())
        for _ in range(10):
            if not importer.import_once():
                break
        self.assertEqual(fix.archive.status()["raw_chunks"], 4)
        self.assertEqual(importer.errors(), [])

    def test_large_prefix_restart_and_partial_tail(self):
        fix = _Fixture(self)
        lines = [_line(i, b"0") for i in range(2050)]
        partial = b"".join(lines[:-1]) + lines[-1][:-2]
        self._session(fix, "large", [partial], capture=_capture())
        importer = FileImporter(fix.archive)
        self.assertTrue(importer.import_once())
        _drain(FileImporter(fix.archive))
        with fix.archive.connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM raw_chunks").fetchone()[0], 2049)
        directory = fix.store.root / "synthetic" / "fixture" / "large"
        complete = b"".join(lines)
        (directory / SERIAL_FILE).write_bytes(complete)
        (directory / (SERIAL_FILE + ".committed")).write_bytes(str(len(complete)).encode())
        _drain(FileImporter(fix.archive))
        with fix.archive.connect() as conn:
            seqs = [row[0] for row in conn.execute("SELECT seq FROM raw_chunks ORDER BY seq")]
            offset = conn.execute("SELECT file_offset FROM file_import_state").fetchone()[0]
        self.assertEqual(seqs, list(range(2050)))
        self.assertEqual(offset, len(complete))

    def test_import_cursor_failure_rolls_back_raw_and_pending(self):
        fix = _Fixture(self)
        self._session(fix, "s1", [_line(0, b"0")])
        importer = FileImporter(fix.archive)
        store_cursor = importer._store_cursor

        def fail_after_cursor(*args):
            store_cursor(*args)
            raise RuntimeError("injected failure")

        with patch.object(importer, "_store_cursor", side_effect=fail_after_cursor):
            with self.assertRaisesRegex(RuntimeError, "injected failure"):
                importer.import_once()
        with fix.archive.connect() as conn:
            for table in ("sessions", "raw_chunks", "file_import_state", "decode_pending"):
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM " + table).fetchone()[0], 0)
        restarted = FileImporter(fix.archive)
        self.assertTrue(restarted.import_once())
        with fix.archive.connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM raw_chunks").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT next_seq FROM file_import_state").fetchone()[0], 1)

    def test_legacy_otlp_overlap_dedups_exact_ns(self):
        fix = _Fixture(self)
        lines = [_line(0, b"0.000000007"), _line(1, b"0.000000009")]
        self._session(fix, "s1", lines)
        meta = {"schema_version": 1, "vehicle": "synthetic", "collector_id": "fixture",
                "session_id": "s1", "started_ns": STARTED_NS, "vehicle_firmware": "synthetic"}
        fix.archive.accept(meta, [{"seq": 0, "offset_ns": 7, "phase": "capture",
                                   "data": b"t12320200\r"}])
        importer = FileImporter(fix.archive)
        _drain(importer)
        self.assertEqual(fix.archive.status()["raw_chunks"], 2)

    def test_invalid_source_isolated_and_replay_harmless(self):
        fix = _Fixture(self)
        bad = b'{"seq":0,"t_s":"nope","phase":"capture","data_b64":"eA=="}\n'
        good = [_line(0, b"0.000000007")]
        self._session(fix, "bad", [bad])
        self._session(fix, "good", good)
        importer = FileImporter(fix.archive)
        _drain(importer)
        self.assertEqual(fix.archive.status()["raw_chunks"], 1)
        errors = {(e["session_id"], e["file"]): e["error"] for e in importer.errors()}
        self.assertEqual(errors[("bad", "serial_chunks.jsonl")], "invalid_chunk")
        self.assertFalse(importer.import_once())

    def test_restart_resumes_cursor(self):
        fix = _Fixture(self)
        lines = [_line(0, b"0.000000007"), _line(1, b"0.000000008")]
        body = self._session(fix, "s1", lines)
        first = FileImporter(fix.archive, max_lines=1)
        self.assertTrue(first.import_once())
        second = FileImporter(fix.archive)
        self.assertTrue(second.import_once())
        self.assertFalse(second.import_once())
        self.assertEqual(fix.archive.status()["raw_chunks"], 2)

    def test_legacy_hash_mismatch_does_not_block_import(self):
        fix = _Fixture(self)
        self._session(fix, "s1", [_line(0, b"0")],
                      capture=_capture(raw_hash="legacy-unchecked"))
        importer = FileImporter(fix.archive)
        with fix.archive.connect() as conn:
            conn.execute("INSERT INTO file_import_errors VALUES(?,?,?,?,?,?,?,?)",
                         ("synthetic", "fixture", "s1", SERIAL_FILE,
                          "hash_mismatch", 1, 0, 0))
            conn.commit()
        self.assertTrue(importer.import_once())
        self.assertEqual(importer.errors(), [])
        self.assertEqual(fix.archive.status()["raw_chunks"], 1)

    def test_metadata_crash_boundaries(self):
        fix = _Fixture(self)
        first = _capture(extra={"note": "v1"})
        fix.put("capture.json", first)
        data = fix.store.path("s1", "capture.json")
        second = _capture(extra={"note": "v2-longer-body"})
        data.write_bytes(second)
        (data.parent / "capture.json.tmp").write_bytes(b"stale-tmp")
        ack = fix.store.status("s1", "capture.json")
        self.assertEqual((ack["offset"], data.read_bytes()), (len(second), second))
        stale = fix.store.root / "synthetic" / "fixture" / "s1" / "snapshots" \
            / (hashlib.sha256(second).hexdigest() + ".json")
        stale.parent.mkdir(exist_ok=True)
        stale.write_bytes(b"torn")
        third = _capture(extra={"note": "v3"})
        fix.put("capture.json", third)
        self.assertEqual(stale.read_bytes(), b"torn")
        self.assertEqual(data.read_bytes(), third)
        self.assertEqual(list(stale.parent.glob("*.json")), [stale])
        fix.put("capture.json", second)
        self.assertEqual(stale.read_bytes(), b"torn")
        self.assertEqual(data.read_bytes(), second)
        self.assertEqual(list(stale.parent.glob("*.json")), [stale])

    def test_partial_tail_waits_and_oversized_rejects(self):
        fix = _Fixture(self)
        tiny = _line(0, b"0.000000007")
        partial = tiny[:len(tiny) - 2]
        directory = fix.store.root / "synthetic" / "fixture" / "wait"
        directory.mkdir(parents=True, mode=0o700, exist_ok=True)
        (directory / "capture.json").write_bytes(_capture())
        (directory / "serial_chunks.jsonl").write_bytes(partial)
        (directory / "serial_chunks.jsonl.committed").write_bytes(str(len(partial)).encode())
        importer = FileImporter(fix.archive)
        self.assertFalse(importer.import_once())
        self.assertEqual(importer.errors(), [])
        huge = b'{"seq":0,"t_s":0,"phase":"capture","data_b64":"' + b"A" * 200000
        (directory / "serial_chunks.jsonl").write_bytes(huge)
        (directory / "serial_chunks.jsonl.committed").write_bytes(str(len(huge)).encode())
        self.assertFalse(importer.import_once())
        self.assertEqual(importer.errors()[0]["error"], "line_too_long")

    def test_final_gating_metadata_first_and_late_metadata(self):
        fix = _Fixture(self)
        lines = [_line(i, b"%d" % (7 + i)) for i in range(4)]
        body = b"".join(lines)
        early = _capture(extra={"chunks": 4, "complete": True,
                                "raw_file_sha256": hashlib.sha256(body).hexdigest()})
        directory = fix.store.root / "synthetic" / "fixture" / "big"
        directory.mkdir(parents=True, mode=0o700, exist_ok=True)
        (directory / "capture.json").write_bytes(early)
        (directory / "serial_chunks.jsonl").write_bytes(body[:len(lines[0])])
        (directory / "serial_chunks.jsonl.committed").write_bytes(
            str(len(lines[0])).encode())
        importer = FileImporter(fix.archive, max_lines=1, max_bytes=10 ** 9)
        self.assertTrue(importer.import_once())
        # Only the first prefix consumed: no premature final verdict.
        self.assertEqual(importer.errors(), [])
        (directory / "serial_chunks.jsonl").write_bytes(body)
        (directory / "serial_chunks.jsonl.committed").write_bytes(str(len(body)).encode())
        _drain(importer)
        self.assertEqual(fix.archive.status()["raw_chunks"], 4)
        # Late final metadata does not trigger a whole-file rehash.
        late_dir = fix.store.root / "synthetic" / "fixture" / "late"
        late_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
        (late_dir / "capture.json").write_bytes(_capture())
        (late_dir / "serial_chunks.jsonl").write_bytes(body)
        (late_dir / "serial_chunks.jsonl.committed").write_bytes(str(len(body)).encode())
        late = FileImporter(fix.archive)
        _drain(late)
        (late_dir / "capture.json").write_bytes(
            _capture(raw_hash=hashlib.sha256(body).hexdigest(),
                     extra={"chunks": 4, "complete": True}))
        _drain(late)
        self.assertEqual(late.errors(), [])
        (late_dir / "capture.json").write_bytes(
            _capture(raw_hash="0" * 64, extra={"chunks": 4, "complete": True}))
        _drain(late)
        self.assertEqual(late.errors(), [])


class WorkerParallelBehavior(unittest.TestCase):
    def test_blocked_file_import_does_not_block_decode_and_ack(self):
        fix = _Fixture(self)
        fix.put("capture.json", _capture(), session="ready")
        fix.put(SERIAL_FILE, _line(0, b"0"), session="ready")
        importer = FileImporter(fix.archive)
        _drain(importer)
        self.assertEqual(fix.archive.status()["raw_chunks"], 1)
        entered, release, acked = threading.Event(), threading.Event(), threading.Event()

        class HeldImporter:
            def import_once(self):
                entered.set()
                if not release.wait(10):
                    raise TimeoutError("import not released")
                return importer.import_once()

            def reclaim_once(self):
                return False

        sink = HTTPServer(("127.0.0.1", 0), SQLSink)
        sink.mode = "ok"
        serving = threading.Thread(target=sink.serve_forever, daemon=True)
        serving.start()
        greptime = Greptime(f"http://127.0.0.1:{sink.server_port}", "synthetic", "test", "test")
        flush = fix.archive.flush_once

        def observe_flush(*args, **kwargs):
            count = flush(*args, **kwargs)
            if count:
                acked.set()
            return count

        worker = Worker(fix.archive, fix.decoder, greptime, interval=0.02,
                        importer=HeldImporter())
        try:
            with patch.object(fix.archive, "flush_once", side_effect=observe_flush):
                worker.start()
                self.assertTrue(entered.wait(5))
                self.assertTrue(acked.wait(5), "already-imported session was not ACKed")
                state = fix.archive.status()
                self.assertEqual(state["pending_rows"], 0)
                self.assertEqual(state["counters"]["acked_rows_total"], 1)
                self.assertFalse(release.is_set())
        finally:
            worker.stop_event.set()
            release.set()
            worker.join(5)
            sink.shutdown()
            sink.server_close()
            serving.join(5)
        self.assertFalse(worker.is_alive())


    def test_import_stays_paused_between_watermarks(self):
        from scripts.ingest.can import can_receiver

        fix = _Fixture(self)
        entered, release, high_seen = threading.Event(), threading.Event(), threading.Event()
        middle, sampled_middle, imported = threading.Event(), threading.Event(), threading.Event()
        importer = FileImporter(fix.archive)

        class HeldImporter:
            def __init__(self):
                self.first = True

            def import_once(self):
                if self.first:
                    self.first = False
                    entered.set()
                    if not release.wait(10):
                        raise TimeoutError("import not released")
                    return False
                result = importer.import_once()
                if result:
                    imported.set()
                return result

            def reclaim_once(self):
                return False

        class Outage:
            def send_body(self, body):
                raise DownstreamError("greptime_failure")

        sink = HTTPServer(("127.0.0.1", 0), SQLSink)
        sink.mode = "ok"
        serving = threading.Thread(target=sink.serve_forever, daemon=True)
        serving.start()
        greptime = Greptime(f"http://127.0.0.1:{sink.server_port}", "synthetic", "test", "test")
        worker = Worker(fix.archive, fix.decoder, Outage(), interval=0.02, retry_interval=0.05,
                        high_rows=3, low_rows=1, high_bytes=10000000, low_bytes=1000000,
                        importer=HeldImporter())
        gate = can_receiver.decode_paused

        def observe_gate(*args, **kwargs):
            result = gate(*args, **kwargs)
            if threading.current_thread() is worker and result and args[-1]:
                high_seen.set()
            elif middle.is_set() and threading.current_thread() is not worker:
                sampled_middle.set()
            return result

        try:
            with patch.object(can_receiver, "decode_paused", side_effect=observe_gate):
                worker.start()
                self.assertTrue(entered.wait(5))
                fix.put("capture.json", _capture(), session="later")
                fix.put(SERIAL_FILE, _line(0, b"0"), session="later")
                meta = {"schema_version": 1, "vehicle": "synthetic", "collector_id": "fixture",
                        "session_id": "ready", "started_ns": STARTED_NS,
                        "vehicle_firmware": "synthetic"}
                fix.archive.accept(meta, [
                    {"seq": n, "offset_ns": n, "phase": "capture", "data": b"t12320200\r"}
                    for n in range(3)])
                self.assertTrue(high_seen.wait(5))
                self.assertEqual(fix.archive.status()["pending_rows"], 3)
                self.assertEqual(fix.archive.flush_once(greptime, limit=1), 1)
                self.assertEqual(fix.archive.status()["pending_rows"], 2)
                middle.set()
                release.set()
                self.assertTrue(sampled_middle.wait(5))
                self.assertFalse(imported.wait(0.3), "import resumed above the low watermark")
                self.assertEqual(fix.archive.status()["raw_chunks"], 3)
                self.assertEqual(fix.archive.flush_once(greptime, limit=1), 1)
                worker.notify_decode()
                self.assertTrue(imported.wait(5), "import did not resume at the low watermark")
                self.assertEqual(fix.archive.status()["raw_chunks"], 4)
        finally:
            release.set()
            worker.stop_event.set()
            worker.join(5)
            sink.shutdown()
            sink.server_close()
            serving.join(5)
        self.assertFalse(worker.is_alive())


@unittest.skipUnless(sys.platform.startswith("linux"), "Linux hole punching required")
class FileReclaimBehavior(unittest.TestCase):
    def _reclaim(self, importer):
        # A session can require several bounded passes, including an ACK barrier.
        for _ in range(30):
            importer.reclaim_once()

    def _sink(self, handler=SQLSink):
        sink = HTTPServer(("127.0.0.1", 0), handler)
        sink.mode = "outage"
        thread = threading.Thread(target=sink.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 3)
        self.addCleanup(sink.server_close)
        self.addCleanup(sink.shutdown)
        return sink, Greptime(f"http://127.0.0.1:{sink.server_port}", "synthetic", "test", "test")

    def test_only_imported_decoded_and_acked_prefix_is_reclaimed(self):
        fix = _Fixture(self)
        first = _line(0, b"0").rstrip(b"\n") + b" " * 100000 + b"\n"
        second = _line(1, b"1").rstrip(b"\n") + b" " * 100000 + b"\n"
        tail = _line(2, b"2")[:-5]
        fix.put("capture.json", _capture())
        fix.put(SERIAL_FILE, first + second + tail)
        path = fix.store.path("s1", SERIAL_FILE)
        original = path.read_bytes()
        blocks = path.stat().st_blocks
        importer = FileImporter(fix.archive, max_lines=1)
        sink, greptime = self._sink(_DirtyFailureSink)

        self._reclaim(importer)  # Nothing imported.
        self.assertEqual(path.read_bytes(), original)
        self.assertTrue(importer.import_once())
        self._reclaim(importer)  # Imported but not decoded.
        self.assertEqual(path.read_bytes(), original)
        self.assertTrue(fix.archive.decode_once(fix.decoder))
        self._reclaim(importer)  # Decoded but not ACKed.
        self.assertEqual(path.read_bytes(), original)
        with self.assertRaises(DownstreamError):
            fix.archive.flush_once(greptime)
        self._reclaim(importer)  # Failed upload must not authorize reclaim.
        self.assertEqual(path.read_bytes(), original)
        sink.mode = "dirty_failure"
        with self.assertRaisesRegex(DownstreamError, "dirty_notify_failure"):
            fix.archive.flush_once(greptime)
        self._reclaim(importer)
        self.assertEqual(path.read_bytes(), original)

        sink.mode = "ok"
        self.assertGreater(fix.archive.flush_once(greptime), 0)
        self._reclaim(importer)
        after = path.read_bytes()
        self.assertEqual(len(after), len(original))
        self.assertEqual(after[len(first):], second + tail)
        self.assertNotEqual(after[:len(first)], first)
        self.assertLess(path.stat().st_blocks, blocks)
        with path.open("rb") as f:
            self.assertLess(os.lseek(f.fileno(), 0, os.SEEK_HOLE), len(first))
        self.assertEqual(fix.store.status("s1", SERIAL_FILE)["offset"], len(original))
        with self.assertRaises(can_files.FileRejection) as conflict:
            fix.put(SERIAL_FILE, first)
        self.assertEqual(conflict.exception.status, 409)

        # Restart and complete the unimported record and incomplete tail.
        importer = FileImporter(fix.archive, max_lines=1)
        remainder = _line(2, b"2")[-5:]
        self.assertEqual(fix.put(SERIAL_FILE, remainder, len(original))["offset"],
                         len(original) + len(remainder))
        _drain(importer)
        self.assertEqual(fix.archive.status()["raw_chunks"], 3)
        self.assertEqual(path.read_bytes()[len(first):], second + tail + remainder)

    def test_worker_reclaims_after_ack_and_restart(self):
        fix = _Fixture(self)
        body = _line(0, b"0").rstrip(b"\n") + b" " * 100000 + b"\n"
        fix.put("capture.json", _capture())
        fix.put(SERIAL_FILE, body)
        path = fix.store.path("s1", SERIAL_FILE)
        blocks = path.stat().st_blocks
        sink, greptime = self._sink()
        worker = Worker(fix.archive, fix.decoder, greptime, interval=0.02,
                        importer=FileImporter(fix.archive))
        worker.start()
        try:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and fix.archive.status()["pending_rows"] == 0:
                time.sleep(0.02)
            self.assertGreater(fix.archive.status()["pending_rows"], 0)
            self.assertEqual(path.read_bytes(), body)
            sink.mode = "ok"
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and path.stat().st_blocks >= blocks:
                time.sleep(0.02)
            self.assertLess(path.stat().st_blocks, blocks)
            self.assertEqual(fix.store.status("s1", SERIAL_FILE)["offset"], len(body))
        finally:
            worker.stop_event.set()
            worker.join(5)
            self.assertFalse(worker.is_alive())
        restarted = FileImporter(fix.archive)
        _drain(restarted)
        self._reclaim(restarted)
        self.assertEqual(fix.archive.status()["raw_chunks"], 1)
        # A session whose first prefix was completely reclaimed can grow again.
        tail = _line(1, b"1").rstrip(b"\n") + b" " * 100000 + b"\n"
        fix.put(SERIAL_FILE, tail, len(body))
        _drain(restarted)
        self._reclaim(restarted)
        self.assertEqual(path.read_bytes()[len(body):], tail)
        self.assertTrue(fix.archive.decode_once(fix.decoder))
        self.assertEqual(fix.archive.flush_once(greptime), 1)
        self._reclaim(restarted)
        self.assertEqual(path.read_bytes()[len(body):], bytes(len(tail)))
        self.assertEqual(fix.store.status("s1", SERIAL_FILE)["offset"], len(body) + len(tail))

    def test_acked_session_reclaims_while_another_outbox_is_pending(self):
        fix = _Fixture(self)
        first = _line(0, b"0").rstrip(b"\n") + b" " * 100000 + b"\n"
        second = _line(0, b"0").rstrip(b"\n") + b" " * 100000 + b"\n"
        for session in ("a", "b"):
            fix.put("capture.json", _capture(), session=session)
        fix.put(SERIAL_FILE, first, session="a")
        importer = FileImporter(fix.archive)
        _drain(importer)
        self.assertTrue(fix.archive.decode_once(fix.decoder))
        self._reclaim(importer)
        sink, greptime = self._sink()
        sink.mode = "ok"
        self.assertGreater(fix.archive.flush_once(greptime), 0)
        fix.put(SERIAL_FILE, second, session="b")
        _drain(importer)
        self.assertTrue(fix.archive.decode_once(fix.decoder))
        self.assertGreater(fix.archive.status()["pending_rows"], 0)
        path_a = fix.store.path("a", SERIAL_FILE)
        path_b = fix.store.path("b", SERIAL_FILE)
        blocks = path_a.stat().st_blocks
        self._reclaim(importer)
        self.assertGreater(fix.archive.status()["pending_rows"], 0)
        self.assertLess(path_a.stat().st_blocks, blocks)
        self.assertEqual(path_b.read_bytes(), second)

    def test_sqlite_writer_does_not_block_file_receipt_or_abort_reclaim(self):
        fix = _Fixture(self)
        fix.archive = Archive(Path(fix.tmp.name) / "raw.sqlite", disk_reserve_bytes=0,
                              max_database_bytes=256 * 1024 * 1024)
        fix.store = FileStore(fix.archive, "synthetic", "fixture")
        body = _line(0, b"0").rstrip(b"\n") + b" " * 100000 + b"\n"
        fix.put("capture.json", _capture())
        fix.put(SERIAL_FILE, body)
        importer = FileImporter(fix.archive)
        _drain(importer)
        self.assertTrue(fix.archive.decode_once(fix.decoder))
        sink, greptime = self._sink()
        sink.mode = "ok"
        self.assertGreater(fix.archive.flush_once(greptime), 0)
        self.assertTrue(importer.reclaim_once())
        self.assertTrue(importer.reclaim_once())
        path = fix.store.path("s1", SERIAL_FILE)
        blocks = path.stat().st_blocks
        errors, offsets = [], []
        entered, received = threading.Event(), threading.Event()

        def reclaim():
            entered.set()
            try:
                importer.reclaim_once()
            except Exception as exc:
                errors.append(exc)

        def status():
            try:
                offsets.append(fix.store.status("s1", SERIAL_FILE)["offset"])
            finally:
                received.set()

        with fix.archive.connect() as writer:
            writer.execute("BEGIN IMMEDIATE")
            reclaimer = threading.Thread(target=reclaim)
            reclaimer.start()
            self.assertTrue(entered.wait(1))
            reclaimer.join(0.2)
            try:
                self.assertTrue(reclaimer.is_alive())
                receiver = threading.Thread(target=status)
                receiver.start()
                self.assertTrue(received.wait(1))
                self.assertEqual(offsets, [len(body)])
            finally:
                writer.rollback()
                reclaimer.join(5)
                if "receiver" in locals():
                    receiver.join(5)
        self.assertFalse(reclaimer.is_alive())
        self.assertEqual(errors, [])
        self.assertLess(path.stat().st_blocks, blocks)

    def test_interrupted_punch_resumes_after_restart(self):
        fix = _Fixture(self)
        body = _line(0, b"0").rstrip(b"\n") + b" " * 100000 + b"\n"
        fix.put("capture.json", _capture())
        fix.put(SERIAL_FILE, body)
        importer = FileImporter(fix.archive)
        _drain(importer)
        self.assertTrue(fix.archive.decode_once(fix.decoder))
        sink, greptime = self._sink()
        sink.mode = "ok"
        self.assertGreater(fix.archive.flush_once(greptime), 0)
        self.assertTrue(importer.reclaim_once())
        self.assertTrue(importer.reclaim_once())
        path = fix.store.path("s1", SERIAL_FILE)
        blocks = path.stat().st_blocks
        with patch.object(can_files.os, "fsync", side_effect=OSError("interrupted")):
            self.assertFalse(importer.reclaim_once())
        self.assertLess(path.stat().st_blocks, blocks)
        with self.assertRaises(can_files.FileRejection) as conflict:
            fix.put(SERIAL_FILE, body)
        self.assertEqual(conflict.exception.status, 409)
        restarted = FileImporter(fix.archive)
        self._reclaim(restarted)
        self.assertEqual(fix.store.status("s1", SERIAL_FILE)["offset"], len(body))
        self.assertEqual(restarted.errors(), [])

    def test_replaced_inode_is_not_punched(self):
        fix = _Fixture(self)
        body = _line(0, b"0").rstrip(b"\n") + b" " * 100000 + b"\n"
        fix.put("capture.json", _capture())
        fix.put(SERIAL_FILE, body)
        importer = FileImporter(fix.archive)
        _drain(importer)
        self.assertTrue(fix.archive.decode_once(fix.decoder))
        self._reclaim(importer)
        sink, greptime = self._sink()
        sink.mode = "ok"
        self.assertGreater(fix.archive.flush_once(greptime), 0)
        path = fix.store.path("s1", SERIAL_FILE)
        replacement = path.with_name("replacement")
        replacement.write_bytes(body)
        os.replace(replacement, path)
        self._reclaim(importer)
        self.assertEqual(path.read_bytes(), body)
    def test_all_registered_epochs_must_finish_before_reclaim(self):
        fix = _Fixture(self)
        body = _line(0, b"0").rstrip(b"\n") + b" " * 100000 + b"\n"
        fix.put("capture.json", _capture())
        fix.put(SERIAL_FILE, body)
        importer = FileImporter(fix.archive)
        _drain(importer)
        replay = synthetic_decoder(fix.tmp.name, revision="synthetic-v2")
        fix.archive.register_epoch(replay, explicit=True)
        self.assertTrue(fix.archive.decode_once(fix.decoder))
        self._reclaim(importer)
        sink, greptime = self._sink()
        sink.mode = "ok"
        self.assertGreater(fix.archive.flush_once(greptime), 0)
        path = fix.store.path("s1", SERIAL_FILE)
        blocks = path.stat().st_blocks
        self._reclaim(importer)
        self.assertEqual(path.read_bytes(), body)
        self.assertTrue(fix.archive.decode_once(replay))
        self._reclaim(importer)
        self.assertEqual(path.read_bytes(), body)
        self.assertGreater(fix.archive.flush_once(greptime), 0)
        self._reclaim(importer)
        self.assertLess(path.stat().st_blocks, blocks)


    def test_historical_intent_blocks_replay(self):
        fix = _Fixture(self)
        body = _line(0, b"0")
        fix.put("capture.json", _capture(raw_hash=hashlib.sha256(body).hexdigest(),
                                         extra={"chunks": 1, "complete": True}))
        fix.put(SERIAL_FILE, body)
        importer = FileImporter(fix.archive)
        with fix.archive.connect() as conn:
            conn.execute("INSERT INTO file_reclaim_state "
                         "(vehicle,collector_id,session_id,reclaimed,intent_end) "
                         "VALUES(?,?,?,?,?)", ("synthetic", "fixture", "s1", 0, len(body)))
            conn.commit()
        _drain(importer)
        self._reclaim(importer)
        with self.assertRaises(can_files.FileRejection) as conflict:
            fix.put(SERIAL_FILE, body)
        self.assertEqual((conflict.exception.status, conflict.exception.reason), (409, "offset_conflict"))
        self.assertEqual(fix.store.path("s1", SERIAL_FILE).read_bytes(), body)

if __name__ == "__main__":
    unittest.main()
