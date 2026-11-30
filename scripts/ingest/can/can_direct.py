"""Worker-only decode, Greptime ACK, checkpoint and reclaim for Pi v3 files."""

from decimal import Decimal, DecimalException
import ctypes
import os
from pathlib import Path
import re
import secrets
import stat
import sys
import time

from scripts.ingest.can.can_decoder import BUFFER_LIMIT
from scripts.ingest.can.can_files import (
    CAPTURE_FILE, INT64_MAX, MAX_CAPTURE_BYTES, MAX_LINE_BYTES, MAX_RECLAIM_BYTES,
    SERIAL_FILE, FileRejection, FileStore, _IDENTITY, _SourceInvalid, _decimal_nanos,
    _file_lock, _firmware_ok, _fsync_dir, _open_nofollow, _parse_capture, _parse_chunk,
    _strict_loads,
)
from scripts.ingest.can.can_receiver import (
    DECODE_ROW_BUDGET, DEFAULT_MAX_BODY_BYTES, DownstreamError, _COMMA_ENCODED,
    _FORM_PREFIX_BYTES, _encode_text, _hour_floor, _json, _ns_timestamp, _render_cell,
    _sql_string,
)

CHECKPOINT = ".decode.json"
_COMMITTED = SERIAL_FILE + ".committed"
_MAX_CHECKPOINT = MAX_LINE_BYTES + BUFFER_LIMIT * 2 + 8192
_MAX_BYTES = 1024 * 1024
_MAX_LINES = 2048
_META_KEYS = ("vehicle", "collector_id", "session_id")
_ID_KEYS = (*_META_KEYS, "started_ns")
_HEX = re.compile(r"[0-9a-f]*\Z")
_DIRTY_PREFIX = b"sql=" + _encode_text(
    'INSERT INTO "vehicle_signal_dirty" '
    '("window_start","vehicle","source","decode_epoch","generation","received_at") VALUES '
)


class CheckpointError(ValueError):
    """Only fixed reason codes are exposed to worker diagnostics."""


def _bounded_int(value, low=0, high=INT64_MAX):
    return type(value) is int and low <= value <= high


def _identifier(value):
    return type(value) is str and _IDENTITY.fullmatch(value) is not None


def _validate_decoder_state(state, meta, epoch, seq, offset_ns):
    if (type(state) is not dict or state.keys() != {
            *_ID_KEYS, "version", "epoch", "next_seq", "last_offset_ns", "next_frame",
            "tail_hex", "discarding"}
            or not _bounded_int(state["version"], 1, 1)
            or state["epoch"] != epoch
            or any(type(state[k]) is not type(meta[k]) or state[k] != meta[k] for k in _ID_KEYS)
            or not _bounded_int(state["next_seq"], seq, seq)
            or not _bounded_int(state["last_offset_ns"], offset_ns, offset_ns)
            or not _bounded_int(state["next_frame"])
            or type(state["tail_hex"]) is not str
            or len(state["tail_hex"]) > 2 * BUFFER_LIMIT or len(state["tail_hex"]) % 2
            or _HEX.fullmatch(state["tail_hex"]) is None
            or type(state["discarding"]) is not bool
            or (state["discarding"] and state["tail_hex"])):
        raise CheckpointError("invalid_checkpoint")


def _validate_checkpoint(state):
    if (type(state) is not dict or state.keys() != {
            "version", "epoch", "meta", "dev", "ino", "offset", "next_seq", "last_t",
            "state", "rows", "reclaimed"}
            or not _bounded_int(state["version"], 1, 1) or not _identifier(state["epoch"])
            or not _bounded_int(state["dev"], 0, 2**64 - 1)
            or not _bounded_int(state["ino"], 1, 2**64 - 1)
            or not all(_bounded_int(state[key]) for key in ("offset", "next_seq", "rows", "reclaimed"))
            or not state["reclaimed"] <= state["offset"]
            or not state["next_seq"] <= state["offset"] <= state["next_seq"] * (MAX_LINE_BYTES + 1)
            or type(state["last_t"]) is not str or len(state["last_t"]) > MAX_LINE_BYTES):
        raise CheckpointError("invalid_checkpoint")
    meta = state["meta"]
    if (type(meta) is not dict or meta.keys() != {*_ID_KEYS, "schema_version", "vehicle_firmware"}
            or not _bounded_int(meta["schema_version"], 1, 1)
            or not _bounded_int(meta["started_ns"], 1)
            or not all(_identifier(meta[key]) for key in _META_KEYS)
            or not _firmware_ok(meta["vehicle_firmware"])):
        raise CheckpointError("invalid_checkpoint")
    if state["next_seq"] == 0:
        if state["last_t"] != "0" or state["rows"] or state["state"] is not None:
            raise CheckpointError("invalid_checkpoint")
        return
    try:
        stamp = Decimal(state["last_t"])
        if not stamp.is_finite() or str(stamp) != state["last_t"]:
            raise ValueError()
        offset_ns = _decimal_nanos(stamp)
        if offset_ns > INT64_MAX - meta["started_ns"]:
            raise ValueError()
    except (ValueError, DecimalException):
        raise CheckpointError("invalid_checkpoint") from None
    _validate_decoder_state(state["state"], meta, state["epoch"], state["next_seq"], offset_ns)


def _read_optional(path, limit):
    try:
        return FileStore._read_exact(path, limit)
    except FileRejection as exc:
        if exc.status == 404:
            try:
                path.lstat()
            except FileNotFoundError:
                return None
        raise


def read_checkpoint(directory):
    """Read a complete validated checkpoint; only an absent path means None."""
    try:
        raw = _read_optional(Path(directory) / CHECKPOINT, _MAX_CHECKPOINT)
        if raw is None:
            return None
        state = _strict_loads(raw)
    except (ValueError, DecimalException, FileRejection, OSError):
        raise CheckpointError("invalid_checkpoint") from None
    _validate_checkpoint(state)
    return state


def write_checkpoint(directory, state):
    """Durably publish one completed state. Caller owns the receiver session lock."""
    directory = Path(directory)
    _validate_checkpoint(state)
    try:
        FileStore._write_atomic(directory, directory / CHECKPOINT, _json(state).encode("ascii"))
    except (FileRejection, OSError):
        raise CheckpointError("checkpoint_write_failed") from None


def _check_directory(directory, key):
    if len(key) != 3 or not all(map(_identifier, key)) or directory.parts[-3:] != tuple(key):
        raise CheckpointError("archive_changed")
    for path in (directory.parents[2], directory.parents[1], directory.parent, directory):
        info = path.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise CheckpointError("archive_changed")


def _serial_identity(info):
    return (info.st_dev, info.st_ino)


def _source(directory, key, checkpoint):
    try:
        raw = _read_optional(directory / CAPTURE_FILE, MAX_CAPTURE_BYTES)
    except FileRejection as exc:
        if exc.status == 413:
            raise CheckpointError("invalid_capture") from None
        raise
    capture = _parse_capture(raw) if raw is not None else None
    if capture is None or not capture["ready"]:
        if checkpoint is not None:
            raise CheckpointError("identity_conflict")
        return None
    meta = dict(zip(_META_KEYS, key), schema_version=1, started_ns=capture["started_ns"],
                vehicle_firmware=capture["firmware"])
    if checkpoint is not None and meta != checkpoint["meta"]:
        raise CheckpointError("identity_conflict")
    committed = FileStore._read_committed(directory / _COMMITTED)
    try:
        info = (directory / SERIAL_FILE).lstat()
    except FileNotFoundError:
        if checkpoint is None and committed == 0:
            return None
        raise CheckpointError("archive_truncated") from None
    if not stat.S_ISREG(info.st_mode):
        raise CheckpointError("archive_changed")
    if not 0 <= committed <= min(info.st_size, INT64_MAX):
        raise CheckpointError("archive_truncated")
    if checkpoint is not None:
        if _serial_identity(info) != (checkpoint["dev"], checkpoint["ino"]):
            raise CheckpointError("archive_changed")
        if checkpoint["offset"] > committed:
            raise CheckpointError("archive_truncated")
    return meta, committed, info


def _punch(fd, start, end):
    if sys.platform != "linux":
        raise OSError("hole punching requires Linux")
    fallocate = ctypes.CDLL(None, use_errno=True).fallocate
    fallocate.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_longlong, ctypes.c_longlong)
    fallocate.restype = ctypes.c_int
    if fallocate(fd, 0x01 | 0x02, start, end - start):  # KEEP_SIZE | PUNCH_HOLE
        raise OSError(ctypes.get_errno(), "hole punching failed")


def _reclaim(directory, checkpoint, committed, *, durable):
    start = checkpoint["reclaimed"]
    end = min(checkpoint["offset"], start + MAX_RECLAIM_BYTES)
    if start == end:
        return
    try:
        if not durable:
            # The last rename could be visible after a failed directory fsync.
            _fsync_dir(directory)
        fd = _open_nofollow(directory / SERIAL_FILE, write=True)
        try:
            info = os.fstat(fd)
            if (_serial_identity(info) != (checkpoint["dev"], checkpoint["ino"])
                    or not end <= committed <= info.st_size):
                raise CheckpointError("archive_changed")
            _punch(fd, start, end)
            os.fsync(fd)
        finally:
            os.close(fd)
    except (FileRejection, OSError, AttributeError):
        raise CheckpointError("reclaim_failed") from None
    write_checkpoint(directory, dict(checkpoint, reclaimed=end))


def _post_cells(greptime, prefix, cells, *, dirty=False):
    budget = getattr(greptime, "max_body_bytes", DEFAULT_MAX_BODY_BYTES)
    failure = "dirty_notify_failure" if dirty else "greptime_partial_ack"

    def send(payload, count):
        try:
            affected = greptime.send_body(bytes(payload))
        except DownstreamError as exc:
            code = str(exc)
            raise DownstreamError(failure if dirty else (
                code if code in ("greptime_failure", "greptime_timeout") else "greptime_failure"
            )) from None
        if type(affected) is not int or affected != count:
            raise DownstreamError(failure)
        return affected

    payload = bytearray(prefix)
    count = affected = 0
    for cell in cells:
        if len(prefix) + len(cell) > budget:
            raise DownstreamError(failure if dirty else "greptime_row_too_large")
        if len(payload) + len(_COMMA_ENCODED) + len(cell) > budget and count:
            affected += send(payload, count)
            del payload[len(prefix):]
            count = 0
        if count:
            payload.extend(_COMMA_ENCODED)
        payload.extend(cell)
        count += 1
    if count:
        affected += send(payload, count)
    return affected


def _publish(greptime, rows):
    buckets = set()

    def signal_cells():
        for row in rows:
            try:
                cell = _encode_text(_render_cell(row))
            except (TypeError, ValueError, OverflowError):
                raise CheckpointError("canonical_serialize_failure") from None
            buckets.add((_hour_floor(row["event_time"]), row["vehicle"], row["source"], row["decode_epoch"]))
            yield cell

    affected = _post_cells(greptime, _FORM_PREFIX_BYTES, signal_cells())
    received_at = _ns_timestamp(time.time_ns())

    def dirty_cells():
        for window, vehicle, source, epoch in sorted(buckets):
            # A retry must invalidate any rollup that saw an intervening publication.
            fields = (_ns_timestamp(window)[:19], vehicle, source, epoch, secrets.token_hex(32), received_at)
            yield _encode_text("(" + ",".join(map(_sql_string, fields)) + ")")

    _post_cells(greptime, _DIRTY_PREFIX, dirty_cells(), dirty=True)
    return affected


def _decode(window, checkpoint, decoder, greptime):
    meta, seq, state = (checkpoint[name] for name in ("meta", "next_seq", "state"))
    previous = Decimal(checkpoint["last_t"]) if seq else None
    consumed = emitted = affected = 0
    pending = []
    for _ in range(_MAX_LINES):
        end = window.find(b"\n", consumed, consumed + MAX_LINE_BYTES + 1)
        if end < 0:
            if len(window) - consumed > MAX_LINE_BYTES:
                raise CheckpointError("line_too_long")
            break
        try:
            chunk, previous = _parse_chunk(window[consumed:end], seq, previous, meta["started_ns"])
        except DecimalException:
            raise CheckpointError("invalid_chunk") from None
        while True:
            try:
                rows, state, _, done = decoder.decode_some(meta, chunk, state, DECODE_ROW_BUDGET - len(pending))
                if (type(done) is not bool or not (done or rows)
                        or any(row["vehicle"] != meta["vehicle"] or row["collector_id"] != meta["collector_id"]
                               or row["decode_epoch"] != checkpoint["epoch"] for row in rows)):
                    raise ValueError()
            except (KeyError, TypeError, ValueError, OverflowError):
                raise CheckpointError("decode_failure") from None
            pending.extend(rows)
            emitted += len(rows)
            if len(pending) >= DECODE_ROW_BUDGET or not done:
                affected += _publish(greptime, pending)
                pending.clear()
            if done:
                break
        consumed, seq = end + 1, seq + 1
        if emitted >= DECODE_ROW_BUDGET:
            break
    if not consumed:
        return None
    if pending:
        affected += _publish(greptime, pending)
    return dict(checkpoint, offset=checkpoint["offset"] + consumed, next_seq=seq,
                last_t=str(previous), state=state, rows=checkpoint["rows"] + affected)


def _step(directory, key, decoder, greptime, reclaim):
    _check_directory(directory, key)
    with _file_lock(directory):
        prior = read_checkpoint(directory)
        if prior is not None and prior["epoch"] != decoder.epoch:
            raise CheckpointError("epoch_conflict")
        source = _source(directory, key, prior)
        if source is None:
            return False
        meta, committed, info = source
        dev, ino = _serial_identity(info)
        if prior is None:
            if committed == 0:
                return False
            prior = dict(version=1, epoch=decoder.epoch, meta=meta, dev=dev, ino=ino,
                         offset=0, next_seq=0, last_t="0", state=None, rows=0, reclaimed=0)
            # Pin identity before publishing any rows, even if the first batch fails.
            write_checkpoint(directory, prior)
        elif prior["offset"] == 0 and committed:
            # A rename can be visible even when publishing it durably failed.
            _fsync_dir(directory)
        if reclaim and prior["reclaimed"] < prior["offset"]:
            _reclaim(directory, prior, committed, durable=False)
            return True
        if prior["offset"] == committed:
            return False
        fd = _open_nofollow(directory / SERIAL_FILE)
    try:
        if _serial_identity(os.fstat(fd)) != (dev, ino):
            raise CheckpointError("archive_changed")
        size = min(committed - prior["offset"], _MAX_BYTES)
        window = os.pread(fd, size, prior["offset"])
        if len(window) != size:
            raise CheckpointError("archive_truncated")
    finally:
        os.close(fd)
    advanced = _decode(window, prior, decoder, greptime)
    if advanced is None:
        return False
    _check_directory(directory, key)
    with _file_lock(directory):
        if read_checkpoint(directory) != prior:
            raise CheckpointError("checkpoint_changed")
        _, current_committed, _ = _source(directory, key, advanced)
        if current_committed < committed:
            raise CheckpointError("archive_truncated")
        write_checkpoint(directory, advanced)
        if reclaim:
            _reclaim(directory, advanced, current_committed, durable=True)
    return True


def step(directory, key, decoder, greptime, *, reclaim=True):
    """Advance a bounded ACKed prefix or reclaim range; scheduler owns session ordering."""
    try:
        return _step(Path(directory), key, decoder, greptime, reclaim)
    except _SourceInvalid as exc:
        raise CheckpointError(str(exc)) from None
    except (FileRejection, OSError):
        raise CheckpointError("archive_unavailable") from None
