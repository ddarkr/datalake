"""Direct Pi file regressions using a real decoder, file store and HTTP SQL client."""
import base64
import gzip
import hashlib
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from unittest.mock import patch
from urllib.parse import parse_qs

from scripts.ingest.can.can_decoder import Decoder
from scripts.ingest.can.can_direct import CheckpointError, read_checkpoint, step
from scripts.ingest.can.can_direct_runner import file_status, run_files
from scripts.ingest.can.can_files import CAPTURE_FILE, SERIAL_FILE, FileStore
from scripts.ingest.can.can_receiver import (
    Archive, COLUMNS, DEFAULT_MAX_BODY_BYTES, DownstreamError, Greptime, Receiver,
    render_insert,
)
from scripts.ingest.can.can_otlp_wire import encode_batch
from tests.test_can_files import STARTED_NS, _capture, _line
from tests.test_can_receiver import SQLSink, synthetic_decoder, wait_for


FRAME = b"t12320200\r"
INGEST_TIME = COLUMNS.index("ingest_time")


def _is_dirty(sql):
    return sql.startswith('INSERT INTO "vehicle_signal_dirty" ')


def _stable_rows(sql):
    # None of the fixture literals contain commas. Decode time may change after restart.
    cells = sql.split(" VALUES ", 1)[1][1:-1].split("),(")
    return [cols[:INGEST_TIME] + cols[INGEST_TIME + 1:]
            for cols in (cell.split(",") for cell in cells)]


class _ControlledSink(SQLSink):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        sql = parse_qs(body.decode("ascii"))["sql"][0]
        self.server.statements.append(sql)
        dirty = _is_dirty(sql)
        failed = dirty and self.server.fail_dirty
        if not dirty and self.server.signal_barrier is not None:
            try:
                self.server.signal_barrier.wait(timeout=5)
            except threading.BrokenBarrierError:
                failed = True
        body = json.dumps({"code": 0, "output": [{"affectedrows": sql.count("),(") + 1}]}).encode()
        self.send_response(503 if failed else 200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class DirectFiles(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.dbc = root / "synthetic.dbc"
        self.definitions = root / "synthetic.json"
        self.decoder = synthetic_decoder(root)
        archive = Archive(root / "raw.sqlite", disk_reserve_bytes=0)
        self.store = FileStore(archive, "synthetic", "fixture")

        self.sink = ThreadingHTTPServer(("127.0.0.1", 0), _ControlledSink)
        self.sink.statements = []
        self.sink.fail_dirty = False
        self.sink.signal_barrier = None
        server = threading.Thread(target=self.sink.serve_forever,
                                  kwargs={"poll_interval": 0.02}, daemon=True)
        server.start()
        self.addCleanup(server.join, 2)
        self.addCleanup(self.sink.server_close)
        self.addCleanup(self.sink.shutdown)
        self.connection = (f"http://127.0.0.1:{self.sink.server_port}", "synthetic",
                           "test", "test", 6, DEFAULT_MAX_BODY_BYTES)
        self.greptime = Greptime(*self.connection)
        self.addCleanup(self.greptime.close)

    def _session(self, name="session"):
        self.store.put(name, CAPTURE_FILE, 0, _capture())
        return self.store.path(name, SERIAL_FILE), ("synthetic", "fixture", name)

    def _step(self, path, key, *, reclaim=False):
        return step(path.parent, key, self.decoder, self.greptime, reclaim=reclaim)

    def _drain(self, path, key, *, reclaim=False):
        for _ in range(12):
            if not self._step(path, key, reclaim=reclaim):
                return
        self.fail("direct fixture did not reach idle")

    def _submitted(self):
        return [row for sql in self.sink.statements if not _is_dirty(sql)
                for row in _stable_rows(sql)]

    def _expected(self, name, chunks):
        meta = {"schema_version": 1, "vehicle": "synthetic", "collector_id": "fixture",
                "session_id": name, "started_ns": STARTED_NS, "vehicle_firmware": "synthetic"}
        rows, state = [], None
        for seq, (offset_ns, data) in enumerate(chunks):
            batch, state, _ = self.decoder.decode(
                meta, {"seq": seq, "offset_ns": offset_ns, "data": data, "phase": "capture"}, state)
            self.assertTrue(all(row["event_time"] == STARTED_NS + offset_ns for row in batch))
            rows.extend(batch)
        return _stable_rows(render_insert(rows))

    def test_capture_only_session_has_complete_status(self):
        self._session()
        status = file_status(self.store.root)
        self.assertTrue(status["complete"])
        self.assertEqual((status["sessions"], status["unknown_sessions"],
                          status["committed_bytes"], status["decoded_chunks"]), (1, 0, 0, 0))

    def test_signal_ack_pins_capture_identity_before_checkpoint_advances(self):
        path, key = self._session()
        name = key[-1]
        self.store.put(name, SERIAL_FILE, 0, _line(0, b"0.000000007"))
        send = self.greptime.send_body

        def replace_capture_after_signal(body):
            affected = send(body)
            if len(self.sink.statements) == 1:
                self.store.put(name, CAPTURE_FILE, 0, _capture(started_utc="2026-10-04T07:24:49Z"))
            return affected

        with patch.object(self.greptime, "send_body", side_effect=replace_capture_after_signal):
            with self.assertRaisesRegex(CheckpointError, "^identity_conflict$"):
                self._step(path, key)
        self.assertEqual(self._submitted(), self._expected(name, [(7, FRAME)]))
        self.assertTrue(_is_dirty(self.sink.statements[-1]))
        saved = read_checkpoint(path.parent)
        self.assertEqual(saved["meta"]["started_ns"], STARTED_NS)
        self.assertEqual((saved["offset"], saved["next_seq"], saved["rows"]), (0, 0, 0))

        self.sink.statements.clear()
        self.decoder = Decoder(self.dbc, self.definitions)
        with self.assertRaisesRegex(CheckpointError, "^identity_conflict$"):
            self._step(path, key)
        self.assertEqual(self.sink.statements, [])
        self.assertEqual(read_checkpoint(path.parent), saved)

    def test_only_complete_records_in_the_contiguous_prefix_decode(self):
        path, key = self._session()
        name = key[-1]
        payloads = [FRAME + b"t1232", b"0400\r", FRAME]
        records = [_line(seq, stamp, payload=payload) for seq, (stamp, payload) in enumerate(
            zip((b"0.000000007", b"0.000000019", b"0.000000029"), payloads))]
        prefix = records[0] + records[1][:-5]
        third_offset = len(records[0]) + len(records[1])
        self.store.put(name, SERIAL_FILE, 0, prefix)
        ack = self.store.put(name, SERIAL_FILE, third_offset, records[2])
        self.assertEqual(ack["offset"], len(prefix))
        self.assertEqual(ack["ranges"], [{"offset": third_offset, "length": len(records[2])}])
        self._drain(path, key)
        saved = read_checkpoint(path.parent)
        self.assertEqual((saved["offset"], saved["next_seq"]), (len(records[0]), 1))
        self.assertEqual(self._submitted(), self._expected(name, [(7, payloads[0])]))

        ack = self.store.put(name, SERIAL_FILE, len(prefix), records[1][-5:])
        self.assertEqual((ack["offset"], ack["ranges"]), (sum(map(len, records)), []))
        self.decoder = Decoder(self.dbc, self.definitions)
        self._drain(path, key)
        self.assertEqual(self._submitted(), self._expected(name, list(zip((7, 19, 29), payloads))))
        self.assertEqual(read_checkpoint(path.parent)["next_seq"], 3)
        self.assertEqual(path.read_bytes(), b"".join(records))

    def test_dirty_failure_restarts_dense_decode_with_identical_event_keys(self):
        path, key = self._session()
        name = key[-1]
        first = _line(0, b"0.000000007")
        self.store.put(name, SERIAL_FILE, 0, first)
        self._drain(path, key)
        saved = read_checkpoint(path.parent)
        self.assertEqual((saved["offset"], saved["next_seq"], saved["rows"]), (len(first), 1, 1))

        dense = FRAME * 2500
        record = _line(1, b"0.000000019", payload=dense)
        self.store.put(name, SERIAL_FILE, len(first), record)
        self.sink.statements.clear()
        self.sink.fail_dirty = True
        with self.assertRaises(DownstreamError):
            self._step(path, key)
        self.assertTrue(_is_dirty(self.sink.statements[-1]))
        attempted = self._submitted()
        self.assertTrue(attempted)
        self.assertEqual(read_checkpoint(path.parent), saved)
        self.assertEqual(path.read_bytes(), first + record)

        self.sink.statements.clear()
        self.sink.fail_dirty = False
        self.decoder = Decoder(self.dbc, self.definitions)
        self._drain(path, key)
        self.assertGreater(sum(not _is_dirty(sql) for sql in self.sink.statements), 1)
        submitted = self._submitted()
        self.assertEqual(submitted[:len(attempted)], attempted)
        self.assertEqual(submitted, self._expected(name, [(7, FRAME), (19, dense)])[1:])
        complete = read_checkpoint(path.parent)
        self.assertEqual((complete["offset"], complete["next_seq"], complete["rows"]),
                         (len(first + record), 2, 2501))

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux hole punching required")
    def test_reclaim_waits_for_both_acks_and_checkpoint_then_preserves_append(self):
        path, key = self._session()
        name = key[-1]
        first = _line(0, b"0.000000007")[:-1] + b" " * 100000 + b"\n"
        second = _line(1, b"0.000000019")
        original = first + second[:-5]
        self.store.put(name, SERIAL_FILE, 0, original)
        blocks = path.stat().st_blocks
        self.sink.fail_dirty = True
        with self.assertRaises(DownstreamError):
            self._step(path, key, reclaim=True)
        saved = read_checkpoint(path.parent)
        if saved is not None:
            self.assertEqual((saved["offset"], saved["next_seq"], saved["reclaimed"]), (0, 0, 0))
        self.assertEqual(path.read_bytes(), original)
        self.assertEqual(path.stat().st_blocks, blocks)

        self.sink.fail_dirty = False
        self.sink.statements.clear()
        with patch("scripts.ingest.can.can_direct._punch", side_effect=OSError):
            with self.assertRaisesRegex(CheckpointError, "^reclaim_failed$"):
                self._drain(path, key, reclaim=True)
        saved = read_checkpoint(path.parent)
        self.assertEqual((saved["offset"], saved["next_seq"], saved["reclaimed"]), (len(first), 1, 0))
        self.assertEqual(path.read_bytes(), original)
        self.assertEqual(self._submitted(), self._expected(name, [(7, FRAME)]))

        self.sink.statements.clear()
        self.decoder = Decoder(self.dbc, self.definitions)
        self._drain(path, key, reclaim=True)
        self.assertEqual(self.sink.statements, [])
        self.assertEqual(read_checkpoint(path.parent)["reclaimed"], len(first))
        self.assertLess(path.stat().st_blocks, blocks)
        self.assertEqual(path.stat().st_size, len(original))
        with path.open("rb") as source:
            self.assertLess(os.lseek(source.fileno(), 0, os.SEEK_HOLE), len(first))
            source.seek(len(first))
            self.assertEqual(source.read(), second[:-5])
        self.assertEqual(self.store.status(name, SERIAL_FILE)["offset"], len(original))

        ack = self.store.put(name, SERIAL_FILE, len(original), second[-5:])
        self.assertEqual(ack["offset"], len(first + second))
        self._drain(path, key, reclaim=True)
        self.assertEqual(self._submitted(), self._expected(name, [(7, FRAME), (19, FRAME)])[1:])
        self.assertEqual(read_checkpoint(path.parent)["offset"], len(first + second))

    def test_two_distinct_sessions_reach_downstream_concurrently(self):
        for name in ("alpha", "beta"):
            self._session(name)
            self.store.put(name, SERIAL_FILE, 0, _line(0, b"0.000000007"))
        self.sink.signal_barrier = threading.Barrier(2)
        stop = threading.Event()
        errors = []

        def run():
            try:
                run_files(self.store.root, self.dbc, self.definitions, self.connection, 2, 0.02, stop)
            except Exception as error:
                errors.append(error)

        runner = threading.Thread(target=run, daemon=True)
        runner.start()
        try:
            wait_for(lambda: file_status(self.store.root)["decoded_chunks"] == 2)
        finally:
            stop.set()
            runner.join(8)
            self.assertFalse(runner.is_alive())
        self.assertEqual(errors, [])
        self.assertFalse(self.sink.signal_barrier.broken)
        self.assertCountEqual(self._submitted(), self._expected("alpha", [(7, FRAME)])
                              + self._expected("beta", [(7, FRAME)]))
        self.assertEqual(sum(_is_dirty(sql) for sql in self.sink.statements), 2)
        self.assertEqual(file_status(self.store.root)["acked_rows"], 2)


class IsolationHttp(unittest.TestCase):
    def test_receiver_rejects_only_new_uploads_for_the_isolated_session(self):
        with tempfile.TemporaryDirectory() as tmp:
            archive = Archive(Path(tmp) / "raw.sqlite3", disk_reserve_bytes=0)
            store = FileStore(archive, "synthetic", "fixture")
            original = _line(0, b"0")
            store.put("held", SERIAL_FILE, 0, original)
            key = ("synthetic", "fixture", "held")
            (Path(tmp) / ".can-file-mode.json").write_text(json.dumps(
                {"version": 2, "epoch": "synthetic-v1", "isolated": list(key)}))
            with patch.dict(os.environ, {"CAN_FILE_ISOLATE": ""}), \
                    Receiver(("127.0.0.1", 0), archive, *key[:2], "user", "password") as server:
                thread = threading.Thread(target=server.serve_forever,
                                          kwargs={"poll_interval": 0.01})
                thread.start()
                auth = "Basic " + base64.b64encode(b"user:password").decode()

                def request(method, path, data=None, **headers):
                    conn = HTTPConnection("127.0.0.1", server.server_port, timeout=3)
                    try:
                        conn.request(method, path, data, dict(headers, Authorization=auth))
                        response = conn.getresponse()
                        return response.status, response.read()
                    finally:
                        conn.close()

                try:
                    file_headers = {"X-CAN-Vehicle": key[0], "X-CAN-Collector": key[1]}
                    url = f"/v1/files/held/{SERIAL_FILE}"
                    code, body = request("GET", url, **file_headers)
                    self.assertEqual((code, json.loads(body)["offset"]), (200, len(original)))
                    extra = _line(1, b"1")
                    payload = extra + hashlib.sha256(extra).digest()
                    put_headers = {**file_headers, "X-CAN-Offset": str(len(original)),
                                   "Content-Type": "application/octet-stream"}
                    code, body = request("PUT", url, payload, **put_headers)
                    self.assertEqual((code, json.loads(body)), (409, {"error": "session_isolated"}))
                    meta = dict(schema_version=1, vehicle=key[0], collector_id=key[1],
                                session_id=key[2], started_ns=STARTED_NS,
                                vehicle_firmware="synthetic")
                    chunks = [dict(seq=0, offset_ns=0, phase="capture", data=FRAME)]
                    code, body = request("POST", "/v1/logs", gzip.compress(encode_batch(meta, chunks)),
                                         **{"Content-Type": "application/x-protobuf", "Content-Encoding": "gzip"})
                    self.assertEqual((code, json.loads(body)), (409, {"error": "session_isolated"}))
                    put_headers["X-CAN-Offset"] = "0"
                    self.assertEqual(request("PUT", f"/v1/files/other/{SERIAL_FILE}",
                                             payload, **put_headers)[0], 200)
                    self.assertEqual(archive.status()["raw_chunks"], 0)
                    self.assertEqual(store.path("held", SERIAL_FILE).read_bytes(), original)
                    self.assertEqual(store.path("other", SERIAL_FILE).read_bytes(), extra)
                finally:
                    server.shutdown()
                    thread.join(3)


if __name__ == "__main__":
    unittest.main()
