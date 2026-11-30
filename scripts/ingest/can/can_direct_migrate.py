"""One-time, read-only preflight of the old Pi-file SQLite path."""

from contextlib import nullcontext
from decimal import Decimal, InvalidOperation
import os
from pathlib import Path
import re
import sqlite3
import stat

from scripts.ingest.can.can_files import (
    CAPTURE_FILE, INT64_MAX, MAX_CAPTURE_BYTES, MAX_LINE_BYTES, MAX_RECLAIM_BYTES,
    SERIAL_FILE, FileRejection,
    FileStore, _decimal_nanos, _file_lock, _fsync_dir, _IDENTITY, _open_nofollow,
    _parse_capture, _SourceInvalid, _strict_loads,
)
from scripts.ingest.can.can_receiver import ConfigurationError, _json


_MARKER = ".can-file-mode.json"
_KEY_FIELDS = ("vehicle", "collector_id", "session_id")
_KEY = ",".join(_KEY_FIELDS)
_FILE_TABLES = frozenset({"file_import_state", "file_import_errors", "file_reclaim_state",
                         "file_reclaim_proof"})


def read_file_mode(database):
    """Return the durable epoch and isolation policy without opening SQLite."""
    path = Path(database).parent / _MARKER
    try:
        if not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError()
        mode = _strict_loads(FileStore._read_exact(path, 1024))
        if type(mode) is not dict or type(mode.get("version")) is not int:
            raise ValueError()
        if mode["version"] == 1 and mode.keys() == {"version", "epoch"}:
            pass
        elif mode["version"] == 2 and mode.keys() == {"version", "epoch", "isolated"}:
            if type(mode["isolated"]) is not list or not _valid_key(mode["isolated"]):
                raise ValueError()
        else:
            raise ValueError()
        if not _valid_epoch(mode["epoch"]):
            raise ValueError()
        return mode
    except FileNotFoundError:
        return None
    except (InvalidOperation, OSError, FileRejection, ValueError):
        raise ConfigurationError("file_mode_invalid_marker") from None


def file_mode_epoch(database):
    """Return the published epoch without querying the legacy database."""
    mode = read_file_mode(database)
    return None if mode is None else mode["epoch"]


def _valid_epoch(epoch):
    return type(epoch) is str and _IDENTITY.fullmatch(epoch) is not None


def _valid_key(key):
    return len(key) == len(_KEY_FIELDS) and all(map(_valid_epoch, key))


def parse_isolated(value):
    """Parse one exact vehicle/collector/session key, or an empty opt-in."""
    if type(value) is str:
        if not value:
            return None
        key = tuple(value.split("/", 3))
        if _valid_key(key):
            return key
    raise ConfigurationError("file_mode_invalid_isolate")


def _legacy_json(raw):
    if type(raw) is not str:
        raise ValueError()
    return _strict_loads(raw.encode("utf-8"))


def _legacy_reclaimed(old, proof, info, offset, seq, acked):
    if ((old is not None and old["intent_end"] != old["reclaimed"])
            or (proof is not None and proof["stage"] == "intent")):
        raise ConfigurationError("file_mode_legacy_reclaim_unfinished")
    inode = info.st_dev, info.st_ino
    reclaimed = 0
    if old is not None:
        reclaimed = old["reclaimed"]
        if ((old["dev"], old["ino"]) != inode
                or any(type(old[key]) is not int for key in
                       ("dev", "ino", "reclaimed", "intent_end", "covered", "size",
                        "covered_seq", "intent_seq"))
                or not 0 <= reclaimed <= old["covered"] <= min(offset, old["size"])
                or old["size"] > info.st_size
                or not 0 <= old["intent_seq"] <= old["covered_seq"] <= seq):
            raise ValueError()
    if proof is not None:
        stage = proof["stage"]
        epochs = _legacy_json(proof["epochs"])
        if (stage not in ("waiting", "ready", "done")
                or (proof["dev"], proof["ino"]) != inode
                or any(type(proof[key]) is not int for key in
                       ("dev", "ino", "start", "end", "size", "next_seq", "ack_target"))
                or not 0 <= proof["start"] < proof["end"] <= min(offset, proof["size"])
                or proof["end"] - proof["start"] > MAX_RECLAIM_BYTES
                or proof["size"] > info.st_size or not 0 < proof["next_seq"] <= seq
                or proof["ack_target"] < 0
                or type(proof["digest"]) is not str
                or not re.fullmatch(r"[0-9a-f]{64}", proof["digest"])
                or type(epochs) is not list or not all(map(_valid_epoch, epochs))
                or len(epochs) != len(set(epochs))
                or (stage != "waiting" and not epochs)):
            raise ValueError()
        if stage == "done":
            if (old is None or reclaimed != proof["end"]
                    or old["intent_seq"] != proof["next_seq"] or proof["ack_target"] > acked):
                raise ValueError()
        elif reclaimed != proof["start"]:
            raise ValueError()
    return reclaimed


def _seed(conn, root, row, epochs, active, acked, *, isolate=False):
    from scripts.ingest.can.can_direct import (
        _check_directory, _validate_checkpoint, _validate_decoder_state, read_checkpoint,
    )

    key = tuple(row[name] for name in _KEY_FIELDS)
    if not _valid_key(key):
        raise ValueError()
    seq, offset, last_t = row["next_seq"], row["file_offset"], row["last_t"]
    if (type(seq) is not int or type(offset) is not int
            or not 0 < seq <= offset <= seq * (MAX_LINE_BYTES + 1)
            or type(last_t) is not str or not re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", last_t)):
        raise ValueError()
    stamp = Decimal(last_t)
    offset_ns = _decimal_nanos(stamp)
    sid = row["archive_session"]
    accepted, accepted_ns = row["accepted_seq"], row["last_offset_ns"]
    if (sid is None or type(accepted) is not int or type(accepted_ns) is not int
            or accepted < seq or accepted_ns < offset_ns
            or (accepted == seq and accepted_ns != offset_ns)
            or (not isolate and accepted != seq)
            or conn.execute("SELECT 1 FROM decode_partial WHERE session=?", (sid,)).fetchone()
            or (isolate and conn.execute("SELECT 1 FROM decode_pending WHERE session=?", (sid,)).fetchone())):
        raise ConfigurationError("file_mode_legacy_cursor_diverged")
    if isolate and accepted == seq:
        raise ConfigurationError("file_mode_isolation_not_applicable")
    pruned = conn.execute("SELECT next_seq FROM raw_pruned WHERE session=?", (sid,)).fetchone()
    if pruned is not None and (type(pruned[0]) is not int or not 0 <= pruned[0] <= accepted):
        raise ValueError()

    directory = root.joinpath(*key)
    _check_directory(directory, key)
    # Isolation is read-only during offline cutover; old uploads may have no lock file.
    with (nullcontext() if isolate else _file_lock(directory)):
        capture = _parse_capture(FileStore._read_exact(directory / CAPTURE_FILE, MAX_CAPTURE_BYTES))
        if not capture["ready"]:
            raise ValueError()
        meta = dict(zip(_KEY_FIELDS, key), schema_version=1,
                    started_ns=capture["started_ns"], vehicle_firmware=capture["firmware"])
        if accepted_ns > INT64_MAX - meta["started_ns"]:
            raise ValueError()
        for raw in (row["meta_json"], row["accepted_meta"]):
            prior = _legacy_json(raw)
            if (type(prior) is not dict or prior != meta
                    or type(prior["schema_version"]) is not int or type(prior["started_ns"]) is not int):
                raise ConfigurationError("file_mode_legacy_metadata_conflict")

        states = conn.execute("SELECT epoch,next_seq,state_json,counts_json,rows "
                              "FROM decode_states WHERE session=?", (sid,)).fetchall()
        if {state["epoch"] for state in states} != epochs:
            raise ConfigurationError("file_mode_legacy_cursor_diverged")
        for state in states:
            if type(state["next_seq"]) is not int or state["next_seq"] != accepted:
                raise ConfigurationError("file_mode_legacy_cursor_diverged")
            parser, counts, rows = (_legacy_json(state["state_json"]),
                                    _legacy_json(state["counts_json"]), state["rows"])
            if (type(rows) is not int or rows < 0 or type(counts) is not dict
                    or any(type(n) is not int or n < 0 for n in counts.values())
                    or counts.get("rows", rows) != rows):
                raise ValueError()
            # Legacy chunks is a diagnostic counter; the parser and cursor prove the prefix.
            _validate_decoder_state(parser, meta, state["epoch"], accepted, accepted_ns)
            if state["epoch"] == active:
                active_parser, active_rows = parser, rows

        serial = directory / SERIAL_FILE
        try:
            committed = FileStore._read_exact(serial.with_name(SERIAL_FILE + ".committed"), 32)
            fd = _open_nofollow(serial)
        except FileRejection:
            raise ConfigurationError("file_mode_legacy_prefix_missing") from None
        try:
            info = os.fstat(fd)
            if not re.fullmatch(rb"[0-9]{1,19}", committed) or not offset <= int(committed) <= info.st_size:
                raise ConfigurationError("file_mode_legacy_prefix_missing")
            where = " WHERE vehicle=? AND collector_id=? AND session_id=?"
            old = conn.execute("SELECT * FROM file_reclaim_state" + where, key).fetchone()
            proof = conn.execute("SELECT * FROM file_reclaim_proof" + where, key).fetchone()
            reclaimed = _legacy_reclaimed(old, proof, info, offset, seq, acked)
            if reclaimed < offset and os.pread(fd, 1, offset - 1) != b"\n":
                raise ConfigurationError("file_mode_legacy_prefix_missing")
        finally:
            os.close(fd)

        existing = read_checkpoint(directory)
        if isolate:
            if existing is not None:
                raise ConfigurationError("file_mode_seed_conflict")
            # The SQLite decode cursor has no corresponding byte offset in the file.
            return None

        checkpoint = {"version": 1, "epoch": active, "meta": meta, "dev": info.st_dev,
                      "ino": info.st_ino, "offset": offset, "next_seq": seq,
                      "last_t": str(stamp), "state": active_parser, "rows": active_rows,
                      "reclaimed": reclaimed}
        _validate_checkpoint(checkpoint)
        if existing is not None and existing != checkpoint:
            raise ConfigurationError("file_mode_seed_conflict")
        return directory, checkpoint


def _preflight(conn, root, decoder, isolated=None):
    conn.execute("BEGIN")
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")} & _FILE_TABLES
    imports = ("file_import_state" in tables and
               conn.execute("SELECT 1 FROM file_import_state LIMIT 1").fetchone() is not None)
    registered = dict(conn.execute("SELECT epoch,mapping_revision FROM epochs"))
    selected = conn.execute("SELECT value FROM archive_meta WHERE key='active_epoch'").fetchone()
    if (not _valid_epoch(decoder.epoch) or (registered or selected is not None or imports)
            and (selected is None or selected[0] != decoder.epoch
                 or registered.get(decoder.epoch) != decoder.mapping_revision)):
        raise ConfigurationError("file_mode_epoch_conflict")

    if not imports:
        for table in ("file_reclaim_state", "file_reclaim_proof"):
            if table in tables and conn.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone():
                raise ValueError()
        if isolated is not None:
            raise ConfigurationError("file_mode_isolation_not_applicable")
        return []
    if tables != _FILE_TABLES:
        raise ValueError()
    if conn.execute("SELECT 1 FROM outbox LIMIT 1").fetchone():
        raise ConfigurationError("file_mode_legacy_outbox_pending")
    for table in ("file_reclaim_state", "file_reclaim_proof"):
        if conn.execute(f"SELECT 1 FROM {table} LEFT JOIN file_import_state f USING ({_KEY}) "
                        "WHERE f.session_id IS NULL LIMIT 1").fetchone():
            raise ValueError()
    acked = conn.execute("SELECT value FROM archive_meta WHERE key='acked_rows_total'").fetchone()
    acked = 0 if acked is None else acked[0]
    if type(acked) is not int or acked < 0:
        raise ValueError()
    seeds = []
    matched = False
    for row in conn.execute(
            "SELECT f.*,s.id AS archive_session,s.next_seq AS accepted_seq,"
            "s.meta_json AS accepted_meta,s.last_offset_ns FROM file_import_state f "
            f"LEFT JOIN sessions s USING ({_KEY}) ORDER BY f.vehicle,f.collector_id,f.session_id"):
        isolate = isolated is not None and tuple(row[name] for name in _KEY_FIELDS) == isolated
        seed = _seed(conn, root, row, registered.keys(), decoder.epoch, acked, isolate=isolate)
        if seed is None:
            matched = True
        else:
            seeds.append(seed)
    if isolated is not None and not matched:
        raise ConfigurationError("file_mode_isolation_not_applicable")
    return seeds


def prepare_file_mode(archive, decoder, isolated=None):
    """With the worker lifetime lock held, validate every seed before publishing any."""
    if isolated is not None and (type(isolated) is not tuple or not _valid_key(isolated)):
        raise ConfigurationError("file_mode_invalid_isolate")
    parent = Path(archive.path).parent
    marker = parent / _MARKER
    mode = read_file_mode(archive.path)
    if mode is not None:
        if mode["epoch"] != decoder.epoch:
            raise ConfigurationError("file_mode_epoch_conflict")
        if isolated is not None and tuple(mode.get("isolated", ())) != isolated:
            raise ConfigurationError("file_mode_isolation_conflict")
        try:
            # Finish publication if the last process died after rename but before dirsync.
            _fsync_dir(parent)
        except (OSError, FileRejection):
            raise ConfigurationError("file_mode_publish_failed") from None
        return mode["epoch"]
    from scripts.ingest.can.can_direct import CheckpointError, write_checkpoint

    try:
        with archive.connect() as conn:
            seeds = _preflight(conn, parent / "files", decoder, isolated)
    except ConfigurationError:
        raise
    except (IndexError, InvalidOperation, OSError, FileRejection, _SourceInvalid, sqlite3.Error, ValueError):
        raise ConfigurationError("file_mode_legacy_archive_invalid") from None
    try:
        for directory, checkpoint in seeds:
            with _file_lock(directory):
                write_checkpoint(directory, checkpoint)
        mode = {"version": 1, "epoch": decoder.epoch}
        if isolated is not None:
            mode.update(version=2, isolated=list(isolated))
        FileStore._write_atomic(parent, marker, _json(mode).encode("ascii"))
    except (CheckpointError, OSError, FileRejection):
        raise ConfigurationError("file_mode_publish_failed") from None
    return decoder.epoch
