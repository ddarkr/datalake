"""The original file path is adopted only after provable legacy ACK and cursor agreement."""

from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scripts.ingest.can import can_direct, can_direct_migrate as migrate
from scripts.ingest.can.can_direct import CHECKPOINT, read_checkpoint
from scripts.ingest.can.can_files import CAPTURE_FILE, SERIAL_FILE, FileImporter
from scripts.ingest.can.can_receiver import Archive, ConfigurationError
from tests import test_can_files as fixture


class FileMigration(unittest.TestCase):
    def _import(self, fix, *, payload=b"Z\r", sessions=("s1",)):
        for session in sessions:
            fix.put(CAPTURE_FILE, fixture._capture(), session=session)
            fix.put(SERIAL_FILE, fixture._line(0, b"0.000000007", payload=payload), session=session)
        importer = FileImporter(fix.archive)
        fixture._drain(importer)
        while fix.archive.decode_once(fix.decoder):
            pass
        return importer

    def _append_legacy(self, fix, session, *, payload=b"Z\r"):
        meta = {"schema_version": 1, "vehicle": "synthetic", "collector_id": "fixture",
                "session_id": session, "started_ns": fixture.STARTED_NS,
                "vehicle_firmware": "synthetic"}
        self.assertEqual(fix.archive.accept(meta, [
            {"seq": 1, "offset_ns": 9, "phase": "capture", "data": payload},
        ]), 1)

    def test_fresh_archive_has_no_legacy_file_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            archive = Archive(Path(directory) / "archive.sqlite3", disk_reserve_bytes=0)
            decoder = fixture.synthetic_decoder(directory)
            self.assertIsNone(migrate.file_mode_epoch(archive.path))
            with self.assertRaisesRegex(ConfigurationError, "^file_mode_isolation_not_applicable$"):
                migrate.prepare_file_mode(archive, decoder, ("synthetic", "fixture", "missing"))
            self.assertEqual(migrate.prepare_file_mode(archive, decoder), decoder.epoch)
            self.assertEqual(migrate.file_mode_epoch(archive.path), decoder.epoch)
            self.assertEqual(migrate.read_file_mode(archive.path),
                             {"version": 1, "epoch": decoder.epoch})
            with self.assertRaisesRegex(ConfigurationError, "^file_mode_isolation_conflict$"):
                migrate.prepare_file_mode(SimpleNamespace(path=archive.path), decoder,
                                          ("synthetic", "fixture", "s1"))
            with archive.connect() as conn:
                self.assertEqual(conn.execute(
                    "SELECT name FROM sqlite_master WHERE name LIKE 'file_%'").fetchall(), [])
                self.assertEqual(conn.execute("SELECT epoch FROM epochs").fetchall(), [])

    def test_unfinished_outbox_blocks_every_seed(self):
        fix = fixture._Fixture(self)
        self._import(fix, payload=b"t12320200\r", sessions=("a", "z"))
        self._append_legacy(fix, "z")
        while fix.archive.decode_once(fix.decoder):
            pass
        with fix.archive.connect() as conn:
            self.assertGreater(conn.execute("SELECT count(*) FROM outbox").fetchone()[0], 0)
        for isolated in (None, ("synthetic", "fixture", "z")):
            with self.assertRaisesRegex(ConfigurationError, "^file_mode_legacy_outbox_pending$"):
                migrate.prepare_file_mode(fix.archive, fix.decoder, isolated)
        self.assertIsNone(migrate.file_mode_epoch(fix.archive.path))
        for session in ("a", "z"):
            path = fix.store.path(session, SERIAL_FILE)
            self.assertFalse((path.parent / CHECKPOINT).exists())
            self.assertEqual(path.read_bytes(), fixture._line(0, b"0.000000007"))

    def test_legacy_diagnostic_chunk_count_does_not_replace_cursor(self):
        fix = fixture._Fixture(self)
        self._import(fix)
        with fix.archive.connect() as conn:
            conn.execute("UPDATE decode_states SET counts_json=json_set(counts_json,'$.chunks',0)")
            conn.commit()
        self.assertEqual(migrate.prepare_file_mode(fix.archive, fix.decoder), fix.decoder.epoch)
        checkpoint = read_checkpoint(fix.store.path("s1", SERIAL_FILE).parent)
        self.assertEqual(checkpoint["next_seq"], 1)
        self.assertEqual(checkpoint["state"]["next_seq"], 1)
        self.assertEqual(checkpoint["offset"], len(fixture._line(0, b"0.000000007", payload=b"Z\r")))

    def test_diverged_last_session_publishes_no_seed(self):
        fix = fixture._Fixture(self)
        self._import(fix, sessions=("a", "z"))
        with fix.archive.connect() as conn:
            conn.execute("UPDATE sessions SET next_seq=2 WHERE session_id='z'")
            conn.commit()
        for isolated in (None, ("synthetic", "fixture", "z")):
            with self.assertRaisesRegex(ConfigurationError, "^file_mode_legacy_cursor_diverged$"):
                migrate.prepare_file_mode(fix.archive, fix.decoder, isolated)
        self.assertIsNone(migrate.file_mode_epoch(fix.archive.path))
        self.assertFalse((fix.store.path("a", SERIAL_FILE).parent / CHECKPOINT).exists())

    def test_only_exact_drained_divergence_isolated_and_marker_immutable(self):
        fix = fixture._Fixture(self)
        self._import(fix, sessions=("a", "z"))
        key = migrate.parse_isolated("synthetic/fixture/z")
        self._append_legacy(fix, "z", payload=b"t12320200\r")
        while fix.archive.decode_once(fix.decoder):
            pass
        sink, greptime = fixture.FileReclaimBehavior._sink(self)
        self.addCleanup(greptime.close)
        sink.mode = "ok"
        self.assertEqual(fix.archive.flush_once(greptime), 1)

        serial = fix.store.path("z", SERIAL_FILE)
        lock = serial.parent / ".lock"
        lock.unlink()
        original = {path.name: path.read_bytes() for path in serial.parent.iterdir()}
        with fix.archive.connect() as conn:
            snapshot = list(conn.iterdump())
        with self.assertRaisesRegex(ConfigurationError, "^file_mode_legacy_cursor_diverged$"):
            migrate.prepare_file_mode(fix.archive, fix.decoder)
        with self.assertRaisesRegex(ConfigurationError, "^file_mode_isolation_not_applicable$"):
            migrate.prepare_file_mode(fix.archive, fix.decoder, ("synthetic", "fixture", "a"))
        self.assertIsNone(migrate.read_file_mode(fix.archive.path))
        other = fix.store.path("a", SERIAL_FILE).parent
        self.assertIsNone(read_checkpoint(other))

        self.assertEqual(migrate.prepare_file_mode(fix.archive, fix.decoder, key), fix.decoder.epoch)
        self.assertEqual(read_checkpoint(other)["next_seq"], 1)
        self.assertEqual(migrate.read_file_mode(fix.archive.path), {
            "version": 2, "epoch": fix.decoder.epoch, "isolated": list(key),
        })
        marker = Path(fix.archive.path).parent / ".can-file-mode.json"
        marker_bytes = marker.read_bytes()
        marker_inode = marker.stat().st_ino
        restarted = SimpleNamespace(path=fix.archive.path)
        self.assertEqual(migrate.prepare_file_mode(restarted, fix.decoder), fix.decoder.epoch)
        self.assertEqual(migrate.prepare_file_mode(restarted, fix.decoder, key), fix.decoder.epoch)
        with self.assertRaisesRegex(ConfigurationError, "^file_mode_isolation_conflict$"):
            migrate.prepare_file_mode(restarted, fix.decoder, ("synthetic", "fixture", "a"))
        self.assertEqual((marker.read_bytes(), marker.stat().st_ino), (marker_bytes, marker_inode))
        self.assertFalse(lock.exists())
        self.assertEqual({path.name: path.read_bytes() for path in serial.parent.iterdir()}, original)
        self.assertIsNone(read_checkpoint(serial.parent))
        with fix.archive.connect() as conn:
            self.assertEqual(list(conn.iterdump()), snapshot)

    def test_isolation_never_skips_a_second_diverged_session(self):
        fix = fixture._Fixture(self)
        self._import(fix, sessions=("a", "z"))
        for session in ("a", "z"):
            self._append_legacy(fix, session)
        while fix.archive.decode_once(fix.decoder):
            pass
        with self.assertRaisesRegex(ConfigurationError, "^file_mode_legacy_cursor_diverged$"):
            migrate.prepare_file_mode(fix.archive, fix.decoder, ("synthetic", "fixture", "a"))
        self.assertIsNone(migrate.read_file_mode(fix.archive.path))
        for session in ("a", "z"):
            self.assertIsNone(read_checkpoint(fix.store.path(session, SERIAL_FILE).parent))

    def test_isolation_refuses_durable_pending_or_partial_decode(self):
        fix = fixture._Fixture(self)
        self._import(fix)
        self._append_legacy(fix, "s1")
        while fix.archive.decode_once(fix.decoder):
            pass
        for table, columns, values in (
            ("decode_pending", "(session,epoch)", "session,epoch"),
            ("decode_partial", "", "session,epoch,next_seq,state_json,counts_json,0"),
        ):
            with self.subTest(table=table):
                with fix.archive.connect() as conn:
                    conn.execute(f"INSERT INTO {table}{columns} SELECT {values} FROM decode_states")
                    conn.commit()
                with self.assertRaisesRegex(ConfigurationError, "^file_mode_legacy_cursor_diverged$"):
                    migrate.prepare_file_mode(fix.archive, fix.decoder, ("synthetic", "fixture", "s1"))
                self.assertIsNone(migrate.read_file_mode(fix.archive.path))
                with fix.archive.connect() as conn:
                    conn.execute(f"DELETE FROM {table}")
                    conn.commit()

    def test_isolation_parser_rejects_multiple_or_noncanonical_keys(self):
        self.assertIsNone(migrate.parse_isolated(""))
        for raw in ("synthetic/fixture", "synthetic/./s1", "synthetic//s1",
                    "synthetic/fixture/s1,synthetic/fixture/s2", " synthetic/fixture/s1"):
            with self.subTest(raw=raw), self.assertRaisesRegex(
                    ConfigurationError, "^file_mode_invalid_isolate$"):
                migrate.parse_isolated(raw)

    def test_unfinished_legacy_punch_blocks_migration(self):
        fix = fixture._Fixture(self)
        importer = self._import(fix)
        self.assertTrue(importer.reclaim_once())  # Save proof.
        self.assertTrue(importer.reclaim_once())  # Establish the ACK barrier.
        with patch("scripts.ingest.can.can_files.ctypes.CDLL", side_effect=OSError("interrupted punch")):
            self.assertFalse(importer.reclaim_once())  # The intent was committed before the interruption.
        with self.assertRaisesRegex(ConfigurationError, "^file_mode_legacy_reclaim_unfinished$"):
            migrate.prepare_file_mode(fix.archive, fix.decoder)
        self.assertIsNone(migrate.file_mode_epoch(fix.archive.path))
        self.assertIsNone(read_checkpoint(fix.store.path("s1", SERIAL_FILE).parent))
        self._append_legacy(fix, "s1")
        while fix.archive.decode_once(fix.decoder):
            pass
        with self.assertRaisesRegex(ConfigurationError, "^file_mode_legacy_reclaim_unfinished$"):
            migrate.prepare_file_mode(fix.archive, fix.decoder, ("synthetic", "fixture", "s1"))

    def test_partial_seed_publication_retries_without_rewind(self):
        fix = fixture._Fixture(self)
        self._import(fix, sessions=("a", "z"))
        write = can_direct.write_checkpoint

        def fail_second(directory, checkpoint):
            if directory.name == "z":
                raise OSError("interrupted checkpoint publication")
            write(directory, checkpoint)

        with patch.object(can_direct, "write_checkpoint", side_effect=fail_second):
            with self.assertRaisesRegex(ConfigurationError, "^file_mode_publish_failed$"):
                migrate.prepare_file_mode(fix.archive, fix.decoder)
        self.assertIsNone(migrate.file_mode_epoch(fix.archive.path))
        prior = read_checkpoint(fix.store.path("a", SERIAL_FILE).parent)
        self.assertEqual(prior["next_seq"], 1)
        self.assertIsNone(read_checkpoint(fix.store.path("z", SERIAL_FILE).parent))
        self.assertEqual(migrate.prepare_file_mode(fix.archive, fix.decoder), fix.decoder.epoch)
        self.assertEqual(read_checkpoint(fix.store.path("a", SERIAL_FILE).parent), prior)
        self.assertEqual(read_checkpoint(fix.store.path("z", SERIAL_FILE).parent)["next_seq"], 1)

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux hole punching required")
    def test_adopts_punched_prefix_and_restart_never_reads_legacy_tables(self):
        fix = fixture._Fixture(self)
        first = fixture._line(0, b"0.000000007", payload=b"t12320200\rt1232").rstrip(b"\n")
        first += b" " * 100000 + b"\n"
        fix.put(CAPTURE_FILE, fixture._capture())
        fix.put(SERIAL_FILE, first)
        importer = FileImporter(fix.archive)
        fixture._drain(importer)
        self.assertTrue(fix.archive.decode_once(fix.decoder))
        sink, greptime = fixture.FileReclaimBehavior._sink(self)
        self.addCleanup(greptime.close)
        sink.mode = "ok"
        self.assertGreater(fix.archive.flush_once(greptime), 0)
        fixture.FileReclaimBehavior._reclaim(self, importer)
        serial = fix.store.path("s1", SERIAL_FILE)
        self.assertEqual(serial.read_bytes(), b"\x00" * len(first))
        tail = fixture._line(1, b"1", payload=b"0200\r")
        fix.put(SERIAL_FILE, tail, offset=len(first))
        original = serial.read_bytes()
        with fix.archive.connect() as conn:
            snapshot = list(conn.iterdump())
        self.assertEqual(migrate.prepare_file_mode(fix.archive, fix.decoder), fix.decoder.epoch)
        seed = read_checkpoint(serial.parent)
        self.assertEqual((seed["offset"], seed["reclaimed"], seed["next_seq"], seed["rows"]),
                         (len(first), len(first), 1, 1))
        self.assertEqual((seed["last_t"], seed["state"]["tail_hex"]), ("7E-9", b"t1232".hex()))
        self.assertEqual(serial.read_bytes(), original)
        with fix.archive.connect() as conn:
            self.assertEqual(list(conn.iterdump()), snapshot)
        # No connect method: a durable marker must make legacy reads unreachable.
        restarted = SimpleNamespace(path=fix.archive.path)
        self.assertEqual(migrate.prepare_file_mode(restarted, fix.decoder), fix.decoder.epoch)
        self.assertEqual(read_checkpoint(serial.parent), seed)
        wrong = SimpleNamespace(epoch="wrong")
        with self.assertRaisesRegex(ConfigurationError, "^file_mode_epoch_conflict$"):
            migrate.prepare_file_mode(restarted, wrong)


if __name__ == "__main__":
    unittest.main()
