"""A drained hybrid session stays untouched while its namesake still decodes."""
from http.server import ThreadingHTTPServer
from pathlib import Path
import threading
import unittest

from scripts.ingest.can.can_direct_migrate import prepare_file_mode, read_file_mode
from scripts.ingest.can.can_direct_runner import file_status, run_files
from scripts.ingest.can.can_files import CAPTURE_FILE, SERIAL_FILE, FileImporter, FileStore
from scripts.ingest.can.can_receiver import ConfigurationError, DEFAULT_MAX_BODY_BYTES, Greptime
from tests.test_can_direct import _ControlledSink, _is_dirty
from tests.test_can_files import STARTED_NS, _capture, _drain, _Fixture, _line
from tests.test_can_receiver import wait_for


class FileIsolation(unittest.TestCase):
    def test_migrated_isolation_skips_files_and_greptime_for_exact_key(self):
        fix = _Fixture(self)
        sink = ThreadingHTTPServer(("127.0.0.1", 0), _ControlledSink)
        sink.statements, sink.fail_dirty, sink.signal_barrier = [], False, None
        server = threading.Thread(target=sink.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        server.start()
        self.addCleanup(server.join, 2)
        self.addCleanup(sink.server_close)
        self.addCleanup(sink.shutdown)
        connection = (f"http://127.0.0.1:{sink.server_port}", "synthetic", "test", "test",
                      6, DEFAULT_MAX_BODY_BYTES)
        greptime = Greptime(*connection)
        self.addCleanup(greptime.close)

        serial = _line(0, b"0.000000007")
        fix.put(CAPTURE_FILE, _capture())
        fix.put(SERIAL_FILE, serial)
        _drain(FileImporter(fix.archive))
        key = ("synthetic", "fixture", "s1")
        meta = dict(zip(("vehicle", "collector_id", "session_id"), key), schema_version=1,
                    started_ns=STARTED_NS, vehicle_firmware="synthetic")
        fix.archive.accept(meta, [{"seq": 1, "offset_ns": 9, "phase": "capture",
                                   "data": b"t12320200\r"}])
        while fix.archive.decode_once(fix.decoder):
            pass
        self.assertEqual(fix.archive.flush_once(greptime), 2)
        self.assertEqual(fix.archive.status()["pending_rows"], 0)
        sink.statements.clear()
        original = fix.store.path("s1", SERIAL_FILE).parent
        before = {path.name: path.read_bytes() for path in original.iterdir()}

        with self.assertRaisesRegex(ConfigurationError, "^file_mode_legacy_cursor_diverged$"):
            prepare_file_mode(fix.archive, fix.decoder)
        prepare_file_mode(fix.archive, fix.decoder, isolated=key)
        isolated = tuple(read_file_mode(fix.archive.path)["isolated"])
        self.assertEqual(isolated, key)

        live = FileStore(fix.archive, "synthetic", "fixture-live")
        live.put("s1", CAPTURE_FILE, 0, _capture())
        live.put("s1", SERIAL_FILE, 0, serial)
        definitions = Path(fix.tmp.name)
        stop = threading.Event()
        errors = []

        def run():
            try:
                run_files(live.root, definitions / "synthetic.dbc", definitions / "synthetic.json",
                          connection, 2, 0.02, stop, isolated=isolated)
            except Exception as error:
                errors.append(error)

        runner = threading.Thread(target=run, daemon=True)
        runner.start()
        try:
            wait_for(lambda: file_status(live.root, isolated=isolated)["decoded_chunks"] == 1)
        finally:
            stop.set()
            runner.join(8)
            self.assertFalse(runner.is_alive())

        self.assertEqual(errors, [])
        self.assertEqual(len(sink.statements), 2)
        signal, dirty = sink.statements
        self.assertIn("'fixture-live'", signal)
        self.assertTrue(_is_dirty(dirty))
        self.assertEqual({path.name: path.read_bytes() for path in original.iterdir()}, before)
        status = file_status(live.root, isolated=isolated)
        self.assertTrue(status["complete"])
        self.assertEqual((status["sessions"], status["isolated_sessions"], status["acked_rows"],
                          status["committed_bytes"]), (1, 1, 1, len(serial)))


if __name__ == "__main__":
    unittest.main()
