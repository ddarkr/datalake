"""Receiver and reclaimer share session locks across processes on Linux."""
import base64
import json
import multiprocessing
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from http.server import HTTPServer

from scripts.ingest.can.can_files import FileImporter, FileStore
from scripts.ingest.can.can_receiver import Archive, Greptime
from tests.test_can_receiver import SQLSink, synthetic_decoder


def _reclaim(database, inode, entered, release, result):
    import scripts.ingest.can.can_files as files

    archive = Archive(database, disk_reserve_bytes=0)
    importer = FileImporter(archive)
    fsync = files.os.fsync

    def pause_serial(fd):
        if os.fstat(fd).st_ino == inode:
            entered.set()
            if not release.wait(10):
                raise RuntimeError("reclaimer release deadline")
        fsync(fd)

    files.os.fsync = pause_serial
    try:
        result.put(("ok", importer.reclaim_once()))
    except BaseException as exc:
        result.put(("error", type(exc).__name__))


@unittest.skipUnless(sys.platform.startswith("linux"), "Linux hole punching required")
class CrossProcessSessionReclaim(unittest.TestCase):
    def test_reclaim_blocks_only_its_own_session(self):
        ctx = multiprocessing.get_context("spawn")
        with tempfile.TemporaryDirectory(prefix="can-cross-process-") as tmp:
            archive = Archive(Path(tmp) / "raw.sqlite", disk_reserve_bytes=0)
            decoder = synthetic_decoder(tmp)
            archive.register_epoch(decoder)
            store = FileStore(archive, "synthetic", "fixture")
            capture = json.dumps({"schema_version": 1, "started_utc": "2026-10-04T07:24:48Z",
                                  "vehicle_firmware": "synthetic"}).encode()
            for session in ("a", "b"):
                store.put(session, "capture.json", 0, capture)
            encoded = base64.b64encode(b"t12320200\r")
            body = (b'{"seq":0,"t_s":0,"phase":"capture","data_b64":"' + encoded +
                    b'"}' + b" " * 100000 + b"\n")
            store.put("a", "serial_chunks.jsonl", 0, body)
            importer = FileImporter(archive)
            while importer.import_once():
                pass
            self.assertTrue(archive.decode_once(decoder))
            sink = HTTPServer(("127.0.0.1", 0), SQLSink)
            sink.mode = "ok"
            sink_thread = threading.Thread(target=sink.serve_forever, daemon=True)
            sink_thread.start()
            try:
                greptime = Greptime("http://127.0.0.1:" + str(sink.server_port),
                                    "synthetic", "test", "test")
                self.assertGreater(archive.flush_once(greptime), 0)
                self.assertTrue(importer.reclaim_once())
                self.assertTrue(importer.reclaim_once())
                path = store.path("a", "serial_chunks.jsonl")
                suffix = b"pending-after-gap"
                store.put("a", "serial_chunks.jsonl", len(body) + 3, suffix)
                blocks = path.stat().st_blocks
                entered, release = ctx.Event(), ctx.Event()
                result = ctx.Queue()
                process = ctx.Process(target=_reclaim, args=(str(archive.path), path.stat().st_ino,
                                                             entered, release, result))
                same_started, same_done, other_done = threading.Event(), threading.Event(), threading.Event()
                observations = {}

                def same():
                    same_started.set()
                    observations["same"] = store.status("a", "serial_chunks.jsonl")["offset"]
                    same_done.set()

                def other():
                    observations["other"] = store.put("b", "serial_chunks.jsonl", 0, body)["offset"]
                    other_done.set()

                first = threading.Thread(target=same, daemon=True)
                second = threading.Thread(target=other, daemon=True)
                process.start()
                try:
                    self.assertTrue(entered.wait(10), "reclaimer did not reach source fsync")
                    first.start()
                    self.assertTrue(same_started.wait(5))
                    second.start()
                    self.assertTrue(other_done.wait(10), "other session blocked by reclaim")
                    self.assertFalse(same_done.wait(0.2), "same session bypassed reclaim lock")
                    self.assertEqual(observations["other"], len(body))
                    self.assertEqual(store.path("b", "serial_chunks.jsonl").read_bytes(), body)
                    release.set()
                    self.assertTrue(same_done.wait(10), "same session failed to resume")
                    process.join(10)
                    self.assertEqual(process.exitcode, 0)
                    self.assertEqual(result.get(timeout=2), ("ok", True))
                    self.assertEqual(observations["same"], len(body))
                    status = store.status("a", "serial_chunks.jsonl")
                    self.assertEqual(status["offset"], len(body))
                    self.assertEqual(status["ranges"], [
                        {"offset": len(body) + 3, "length": len(suffix)}])
                    ack = store.put("a", "serial_chunks.jsonl", len(body), b"gap")
                    self.assertEqual(ack["offset"], len(body) + 3 + len(suffix))
                    self.assertEqual(path.read_bytes()[len(body):], b"gap" + suffix)
                    self.assertLess(path.stat().st_blocks, blocks)
                finally:
                    release.set()
                    process.join(10)
                    if process.is_alive():
                        process.terminate()
                        process.join(5)
                    if first.ident is not None:
                        first.join(5)
                    if second.ident is not None:
                        second.join(5)
                    result.close()
            finally:
                sink.shutdown()
                sink.server_close()
                sink_thread.join(5)


if __name__ == "__main__":
    unittest.main()
