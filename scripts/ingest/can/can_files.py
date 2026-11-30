"""Durable original-file receive store and worker-only file importer.

Serve role stores exact Pi original bytes (capture.json snapshot plus
serial_chunks.jsonl / events.jsonl append streams) with offset ACKs.
The receive path never parses JSON, base64, protobuf, or gzip: it only
appends bytes at the committed offset and fsyncs payload, offset state, and
directories before acknowledging.

Worker-only FileImporter derives the same files root from the archive path,
parses complete serial JSONL lines with the old Go uploader's strictness
(exact decimals, contiguous seq, bounded base64), and feeds Archive.accept
with the same meta/session/seq identifiers so historical OTLP chunks dedup.
Importer cursors advance only after Archive.accept succeeds; replays are
harmless. Never construct FileImporter in the serve role.
"""

from __future__ import annotations

import base64
import calendar
import datetime
import contextlib
import ctypes
import hashlib
import errno
import fcntl
import json
import os
import re
import stat
import threading
import time
import unicodedata
from collections import deque
from decimal import Decimal
from pathlib import Path

FILES = ("capture.json", "serial_chunks.jsonl", "events.jsonl")
CAPTURE_FILE = "capture.json"
SERIAL_FILE = "serial_chunks.jsonl"
MAX_FILE_RANGE = 4 * 1024 * 1024
MAX_RECLAIM_BYTES = 8 * 1024 * 1024
MAX_CAPTURE_BYTES = 64 * 1024
MAX_LINE_BYTES = 128 * 1024
MAX_CHUNK_BYTES = 65536
MAX_ENCODED_BYTES = 4 * ((MAX_CHUNK_BYTES + 2) // 3)
INT64_MAX = 2 ** 63 - 1
MAX_OFFSET_DEC = Decimal("9223372036.854775807")
_IDENTITY = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
_UTC = re.compile(
    r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})"
    r"(?:\.(\d{1,9}))?(Z|\+00:00)\Z"
)

_FILE_SCHEMA = """
CREATE TABLE IF NOT EXISTS file_import_state(
 vehicle TEXT NOT NULL, collector_id TEXT NOT NULL, session_id TEXT NOT NULL,
 meta_json TEXT NOT NULL, next_seq INTEGER NOT NULL, last_t TEXT NOT NULL,
 file_offset INTEGER NOT NULL, updated_ns INTEGER NOT NULL,
 PRIMARY KEY(vehicle,collector_id,session_id));
CREATE TABLE IF NOT EXISTS file_import_errors(
 vehicle TEXT NOT NULL, collector_id TEXT NOT NULL, session_id TEXT NOT NULL,
 file TEXT NOT NULL, error TEXT NOT NULL, count INTEGER NOT NULL,
 last_ns INTEGER NOT NULL, fail_offset INTEGER NOT NULL,
 PRIMARY KEY(vehicle,collector_id,session_id,file));
CREATE TABLE IF NOT EXISTS file_reclaim_state(
 vehicle TEXT NOT NULL, collector_id TEXT NOT NULL, session_id TEXT NOT NULL,
 reclaimed INTEGER NOT NULL DEFAULT 0, intent_end INTEGER NOT NULL DEFAULT 0,
 dev INTEGER NOT NULL DEFAULT 0, ino INTEGER NOT NULL DEFAULT 0,
 size INTEGER NOT NULL DEFAULT 0, covered INTEGER NOT NULL DEFAULT 0,
 covered_seq INTEGER NOT NULL DEFAULT 0, intent_seq INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(vehicle,collector_id,session_id));
CREATE TABLE IF NOT EXISTS file_reclaim_proof(
 vehicle TEXT NOT NULL, collector_id TEXT NOT NULL, session_id TEXT NOT NULL,
 start INTEGER NOT NULL, end INTEGER NOT NULL, next_seq INTEGER NOT NULL,
 dev INTEGER NOT NULL, ino INTEGER NOT NULL, size INTEGER NOT NULL,
 digest TEXT NOT NULL, ack_target INTEGER NOT NULL, epochs TEXT NOT NULL, stage TEXT NOT NULL,
 PRIMARY KEY(vehicle,collector_id,session_id));
"""

# Deterministic failures: same cursor offset can never succeed, so later
# turns skip the session without re-reading it (bytes are retained).
# archive_truncated is transient (a resumed upload may still grow the file).
_DETERMINISTIC_ERRORS = frozenset({
    "invalid_capture", "invalid_chunk", "line_too_long",
    "identity_conflict", "archive_conflict",
})


class FileRejection(Exception):
    def __init__(self, status, reason):
        self.status, self.reason = status, reason
        super().__init__(reason)


class FileConfigurationError(ValueError):
    """Static config codes; the receiver entry point translates these."""


class _SourceInvalid(ValueError):
    """One sanitized importer failure code; bytes are always retained."""


def _no_dup(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate key")
        obj[key] = value
    return obj


def _no_const(value):
    raise ValueError("non-finite constant")


def _check_strings(value):
    """Reject lone surrogates in decoded strings (old Go uploader rule).

    Scans decoded str objects instead of raw backslash escapes, so an
    escaped literal backslash (for example the valid JSON "\\\\ud800")
    is never mistaken for a surrogate escape.
    """
    stack = [(value, 0)]
    while stack:
        item, depth = stack.pop()
        if depth > 256:
            raise ValueError("excessive nesting")
        if type(item) is str and not item.isascii():
            for char in item:
                if 0xD800 <= ord(char) <= 0xDFFF:
                    raise ValueError("lone surrogate")
        elif type(item) is dict:
            for key, entry in item.items():
                stack.append((key, depth + 1))
                stack.append((entry, depth + 1))
        elif type(item) is list:
            for entry in item:
                stack.append((entry, depth + 1))


def _strict_loads(data):
    """Strict JSON: UTF-8, duplicate keys, depth, exact int/Decimal numbers."""
    if type(data) is not bytes or not data:
        raise ValueError("empty document")
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("invalid encoding") from None
    try:
        parsed = json.loads(data, object_pairs_hook=_no_dup,
                            parse_int=int, parse_float=Decimal,
                            parse_constant=_no_const)
    except RecursionError:
        raise ValueError("excessive nesting") from None
    _check_strings(parsed)
    return parsed

def _decimal_value(value):
    if type(value) is bool:
        raise ValueError("non-numeric timestamp")
    if type(value) is int:
        return Decimal(value)
    if type(value) is Decimal:
        return value
    raise ValueError("non-numeric timestamp")


def _decimal_nanos(value):
    """Truncate an exact JSON decimal toward zero to integer nanoseconds.

    Digit slicing only: hostile exponents (1e-100000000) never allocate.
    Only the first 19 integer digits can affect the bounded result; a
    decimal position at or below zero (or a zero coefficient) is exactly
    zero nanoseconds, preserving the old Go negative-zero acceptance.
    """
    number = _decimal_value(value)
    if number.is_signed() and number != 0:
        raise ValueError("negative timestamp")
    if number.copy_abs() > MAX_OFFSET_DEC:
        raise ValueError("timestamp out of range")
    if type(value) is int:
        return value * 1_000_000_000
    tup = number.as_tuple()
    digits = "".join(map(str, tup.digits)).lstrip("0")
    if not digits:
        return 0
    position = len(digits) + tup.exponent + 9
    if position <= 0:
        return 0
    if position > 19:
        raise ValueError("timestamp out of range")
    head = digits[:position]
    return int(head + "0" * (position - len(head)))


def _parse_started_utc(value):
    """Exact RFC3339 nanoseconds; datetime alone loses digits 7-9."""
    if type(value) is not str:
        raise ValueError("invalid start timestamp")
    match = _UTC.fullmatch(value)
    if not match:
        raise ValueError("invalid start timestamp")
    year, mon, day, hour, minute, sec = (int(match.group(i)) for i in range(1, 7))
    try:
        datetime.datetime(year, mon, day, hour, minute, sec)
    except ValueError:
        raise ValueError("invalid start timestamp") from None
    seconds = calendar.timegm((year, mon, day, hour, minute, sec, 0, 0, 0))
    fraction = match.group(7) or ""
    nanos = seconds * 1_000_000_000 + int((fraction + "0" * 9)[:9])
    if seconds < 0 or seconds > INT64_MAX // 1_000_000_000 or nanos <= 0 or nanos > INT64_MAX:
        raise ValueError("invalid start timestamp")
    return nanos


def _firmware_ok(value):
    """Go metadata rule: printable runes, only ASCII space may separate."""
    if type(value) is not str or len(value) > 160:
        return False
    for char in value:
        if char == " ":
            continue
        if unicodedata.category(char).startswith("Z") or not char.isprintable():
            return False
    return True


def _parse_capture(data):
    """Split capture.json into importer meta; null/absent start is not-ready."""
    if type(data) is not bytes or len(data) > MAX_CAPTURE_BYTES:
        raise _SourceInvalid("invalid_capture")
    try:
        capture = _strict_loads(data)
    except ValueError:
        raise _SourceInvalid("invalid_capture") from None
    if type(capture) is not dict or type(capture.get("schema_version")) is not int \
            or capture["schema_version"] != 1:
        raise _SourceInvalid("invalid_capture")
    if "started_utc" not in capture or capture["started_utc"] is None:
        return {"ready": False}
    try:
        started_ns = _parse_started_utc(capture["started_utc"])
    except ValueError:
        raise _SourceInvalid("invalid_capture") from None
    if "vehicle_firmware" not in capture:
        firmware = ""
    elif not _firmware_ok(capture["vehicle_firmware"]):
        raise _SourceInvalid("invalid_capture")
    else:
        firmware = capture["vehicle_firmware"]
    return {"ready": True, "started_ns": started_ns, "firmware": firmware}


def _parse_chunk(line, seq, previous, started_ns):
    """Strict serial line matching the old Go uploader; exact decimal first."""
    if len(line) > MAX_LINE_BYTES:
        raise _SourceInvalid("line_too_long")
    try:
        record = _strict_loads(line)
    except ValueError:
        raise _SourceInvalid("invalid_chunk") from None
    if type(record) is not dict \
            or set(record) != {"seq", "t_s", "phase", "data_b64"}:
        raise _SourceInvalid("invalid_chunk")
    if type(record["seq"]) is not int or record["seq"] != seq \
            or seq < 0 or seq == INT64_MAX:
        raise _SourceInvalid("invalid_chunk")
    try:
        stamp = _decimal_value(record["t_s"])
        if previous is not None and stamp < previous:
            raise _SourceInvalid("invalid_chunk")
        offset_ns = _decimal_nanos(record["t_s"])
    except ValueError:
        raise _SourceInvalid("invalid_chunk") from None
    if started_ns > INT64_MAX - offset_ns:
        raise _SourceInvalid("invalid_chunk")
    if record["phase"] not in ("capture", "close_drain"):
        raise _SourceInvalid("invalid_chunk")
    encoded = record["data_b64"]
    if type(encoded) is not str or len(encoded) > MAX_ENCODED_BYTES \
            or "\r" in encoded or "\n" in encoded:
        raise _SourceInvalid("invalid_chunk")
    try:
        data = base64.b64decode(encoded.encode("ascii"), validate=True)
    except (UnicodeEncodeError, ValueError):
        raise _SourceInvalid("invalid_chunk") from None
    if len(data) > MAX_CHUNK_BYTES:
        raise _SourceInvalid("invalid_chunk")
    return {"seq": seq, "offset_ns": offset_ns,
            "phase": record["phase"], "data": data}, stamp


def _check_names(session_id, filename):
    if type(session_id) is not str or not _IDENTITY.fullmatch(session_id):
        raise FileRejection(404, "not_found")
    if filename not in FILES:
        raise FileRejection(404, "not_found")


def _ack(session_id, filename, offset, ranges=()):
    return {"version": 3, "session_id": session_id, "file": filename,
            "offset": offset, "ranges": [
                {"offset": start, "length": end - start} for start, end in ranges]}


def _fsync_dir(path):
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        raise FileRejection(503, "archive_unavailable") from None
    try:
        os.fsync(fd)
    except OSError:
        raise FileRejection(503, "archive_unavailable") from None
    finally:
        os.close(fd)


def _private_dir(path, config_time):
    """Create private directories and durably publish their parent entries."""
    try:
        if path.is_symlink() or path.parent.is_symlink():
            raise FileRejection(404, "not_found")
        path.mkdir(mode=0o700, exist_ok=True)
        info = path.stat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise FileRejection(503, "archive_unavailable")
        _fsync_dir(path.parent)
    except (OSError, FileRejection) as exc:
        if config_time:
            raise FileConfigurationError("archive_directory_requires_private_0700_and_ownership") from None
        if isinstance(exc, FileRejection):
            raise
        raise FileRejection(503, "archive_unavailable") from None


def _open_nofollow(path, write=False, create=False):
    flags = (os.O_WRONLY if write else os.O_RDONLY) | os.O_NOFOLLOW | os.O_NONBLOCK
    if create:
        flags |= os.O_CREAT
    try:
        fd = os.open(str(path), flags, 0o600)
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            os.close(fd)
            raise FileRejection(404, "not_found")
        return fd
    except FileNotFoundError:
        raise FileRejection(503 if write else 404,
                            "archive_unavailable" if write else "not_found") from None
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise FileRejection(404, "not_found") from None
        raise FileRejection(503, "archive_unavailable") from None


def _open_session_lock(directory):
    fd = _open_nofollow(directory / ".lock", write=True, create=True)
    info = os.fstat(fd)
    if info.st_uid != os.getuid() or info.st_mode & 0o077:
        os.close(fd)
        raise FileRejection(503, "archive_unavailable")
    return fd


@contextlib.contextmanager
def _file_lock(directory):
    fd = _open_session_lock(directory)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)




class FileStore:
    """Receive-side exact-byte store; available as ``receiver.files``."""

    def __init__(self, archive, vehicle, collector_id, max_chunk_bytes=MAX_FILE_RANGE):
        if (type(vehicle) is not str or not _IDENTITY.fullmatch(vehicle)
                or type(collector_id) is not str
                or not _IDENTITY.fullmatch(collector_id)):
            raise FileConfigurationError("invalid_configured_identity")
        if type(max_chunk_bytes) is not int or max_chunk_bytes < 1:
            raise FileConfigurationError("invalid_max_chunk_bytes")
        self.max_chunk_bytes = max_chunk_bytes
        self._archive = archive
        self.vehicle, self.collector_id = vehicle, collector_id
        self.root = Path(archive.path).parent / "files"
        self._reserve_lock = threading.Lock()
        self._reserved = 0
        _private_dir(self.root, True)
        _private_dir(self.root / vehicle, True)
        _private_dir(self.root / vehicle / collector_id, True)

    def _namespace(self, session_id, create):
        base = self.root / self.vehicle / self.collector_id / session_id
        for level in (self.root, base.parent.parent, base.parent, base):
            if level.is_symlink():
                raise FileRejection(404, "not_found")
        if create:
            _private_dir(base, False)
        elif not base.is_dir():
            return None
        return base

    def path(self, session_id, filename):
        """Exact on-disk path for integration/tests; validated, never created."""
        _check_names(session_id, filename)
        return self.root / self.vehicle / self.collector_id / session_id / filename

    @staticmethod
    def _read_exact(path, limit):
        """Bounded O_NOFOLLOW read; symlinks refuse as 404, never followed."""
        fd = _open_nofollow(path)
        try:
            parts, total = [], 0
            while True:
                piece = os.read(fd, min(65536, limit + 1 - total))
                if not piece:
                    break
                parts.append(piece)
                total += len(piece)
                if total > limit:
                    raise FileRejection(413, "request_too_large")
            return b"".join(parts)
        finally:
            os.close(fd)

    @staticmethod
    def _read_committed(sidecar):
        if sidecar.is_symlink():
            raise FileRejection(404, "not_found")
        try:
            raw = FileStore._read_exact(sidecar, 32)
        except FileRejection as exc:
            if exc.status == 404:
                return 0
            raise
        if not re.fullmatch(rb"[0-9]{1,19}", raw):
            raise FileRejection(503, "archive_unavailable")
        return int(raw)


    def _recover(self, data, sidecar):
        """Recover the durable extent ledger, migrating legacy prefixes."""
        ledger = sidecar.with_name(sidecar.name + ".ranges")
        committed = self._read_committed(sidecar)
        try:
            raw = self._read_exact(ledger, INT64_MAX)
        except FileRejection as exc:
            if exc.status != 404 or ledger.is_symlink():
                raise
            prefix, ranges = committed, []
        else:
            try:
                state = _strict_loads(raw)
                prefix, ranges = state["offset"], state["ranges"]
                if (type(prefix) is not int or prefix < committed or prefix > INT64_MAX
                        or type(ranges) is not list):
                    raise ValueError()
                last = prefix
                for pair in ranges:
                    if (type(pair) is not list or len(pair) != 2
                            or any(type(n) is not int for n in pair)
                            or pair[0] <= last or pair[1] <= pair[0]
                            or pair[1] > INT64_MAX):
                        raise ValueError()
                    last = pair[1]
            except (ValueError, KeyError, TypeError):
                raise FileRejection(503, "archive_unavailable") from None
        if data.is_symlink():
            raise FileRejection(404, "not_found")
        try:
            fd = _open_nofollow(data)
        except FileRejection as exc:
            if exc.status == 404 and prefix == 0 and not ranges and not data.exists():
                return prefix, ranges
            raise
        try:
            if os.fstat(fd).st_size < (ranges[-1][1] if ranges else prefix):
                raise FileRejection(503, "archive_unavailable")
        finally:
            os.close(fd)
        if prefix != committed:
            self._write_atomic(data.parent, sidecar, str(prefix).encode("ascii"))
        return prefix, ranges


    def _reserve(self, additional):
        try:
            self._archive.reserve(additional)
        except Exception as exc:
            if getattr(exc, "status", None) == 503 \
                    and getattr(exc, "reason", None) == "archive_disk_reserve":
                raise FileRejection(507, "archive_disk_reserve") from None
            raise FileRejection(503, "archive_unavailable") from None

    @contextlib.contextmanager
    def _reservation(self, additional):
        with self._reserve_lock:
            self._reserve(self._reserved + additional)
            self._reserved += additional
        try:
            yield
        finally:
            with self._reserve_lock:
                self._reserved -= additional

    def _status_capture(self, session_id, directory, data, preflight=False):
        # The renamed capture file is the sole commit: no offset sidecar,
        # so a crash can never pair a newer larger body with an older size.
        if data.is_symlink():
            raise FileRejection(404, "not_found")
        try:
            body = self._read_exact(data, MAX_CAPTURE_BYTES)
        except FileRejection as exc:
            if exc.status == 404:
                return _ack(session_id, CAPTURE_FILE, 0)
            raise
        return _ack(session_id, CAPTURE_FILE, len(body))

    def status(self, session_id, filename):
        return self._status(session_id, filename, preflight=False)


    def preflight(self, session_id, filename):
        self._status(session_id, filename, preflight=True)

    def _status(self, session_id, filename, preflight):
        _check_names(session_id, filename)
        directory = self._namespace(session_id, False)
        if directory is None:
            return _ack(session_id, filename, 0)
        with _file_lock(directory):
            data = directory / filename
            if filename == CAPTURE_FILE:
                return self._status_capture(session_id, directory, data, preflight)
            committed, ranges = self._recover(data, directory / (filename + ".committed"))
            return _ack(session_id, filename, committed, ranges)

    def put(self, session_id, filename, offset, body):
        _check_names(session_id, filename)
        if type(body) is not bytes:
            raise FileRejection(400, "invalid_file_body")
        if type(offset) is not int or offset < 0 or offset + len(body) > INT64_MAX:
            raise FileRejection(400, "invalid_file_offset")
        if len(body) > (MAX_CAPTURE_BYTES if filename == CAPTURE_FILE else self.max_chunk_bytes):
            raise FileRejection(413, "request_too_large")
        directory = self._namespace(session_id, True)
        with _file_lock(directory):
            data = directory / filename
            if filename == CAPTURE_FILE:
                ack = self._put_capture(session_id, directory, data, offset, body)
                ack.update(accepted_offset=offset, accepted_length=len(body))
                return ack
            sidecar = directory / (filename + ".committed")
            committed, ranges = self._recover(data, sidecar)
            end = offset + len(body)
            if offset < committed or any(offset < stop and end > start for start, stop in ranges):
                raise FileRejection(409, "offset_conflict")
            if not body and offset != committed:
                raise FileRejection(409, "offset_conflict")
            with self._reservation(len(body)):
                fd = _open_nofollow(data, write=True, create=True)
                try:
                    os.fchmod(fd, 0o600)
                    view = memoryview(body)
                    position = offset
                    while view:
                        written = os.pwrite(fd, view, position)
                        if written <= 0:
                            raise OSError("short write")
                        position += written
                        view = view[written:]
                    os.fsync(fd)
                except OSError:
                    raise FileRejection(503, "archive_unavailable") from None
                finally:
                    os.close(fd)
                if body:
                    merged = []
                    for start, stop in sorted([*ranges, [offset, end]]):
                        if merged and start == merged[-1][1]:
                            merged[-1][1] = stop
                        else:
                            merged.append([start, stop])
                    if merged and merged[0][0] == committed:
                        committed = merged.pop(0)[1]
                    ranges = merged
                ledger = sidecar.with_name(sidecar.name + ".ranges")
                state = json.dumps({"offset": committed, "ranges": ranges},
                                   separators=(",", ":")).encode("ascii")
                self._write_atomic(directory, ledger, state)
                self._write_atomic(directory, sidecar, str(committed).encode("ascii"))
                ack = _ack(session_id, filename, committed, ranges)
                ack.update(accepted_offset=offset, accepted_length=len(body))
                return ack

    @staticmethod
    def _write_atomic(directory, target, body):
        """Stage + fsync + rename + dirsync; torn files are never committed."""
        if target.is_symlink():
            raise FileRejection(404, "not_found")
        tmp = target.with_name(target.name + ".tmp")
        try:
            fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC
                         | os.O_NOFOLLOW, 0o600)
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise FileRejection(404, "not_found") from None
            raise FileRejection(503, "archive_unavailable") from None
        try:
            os.fchmod(fd, 0o600)
            view = memoryview(body)
            while view:
                written = os.write(fd, view)
                view = view[written:]
            os.fsync(fd)
        except OSError:
            raise FileRejection(503, "archive_unavailable") from None
        finally:
            os.close(fd)
        try:
            os.rename(str(tmp), str(target))
        except OSError:
            raise FileRejection(503, "archive_unavailable") from None
        _fsync_dir(target.parent)

    def _put_capture(self, session_id, directory, data, offset, body):
        if offset != 0:
            raise FileRejection(409, "offset_conflict")
        with self._reservation(len(body)):
            self._write_atomic(directory, data, body)
            return _ack(session_id, CAPTURE_FILE, len(body))


class FileImporter:
    """Worker-only original-file importer; construct only in the work role."""

    def __init__(self, archive, max_lines=2048, max_bytes=1048576):
        for value in (max_lines, max_bytes):
            if type(value) is bool or not isinstance(value, int) or value < 1:
                raise ValueError("invalid importer bounds")
        self._archive = archive
        self.root = Path(archive.path).parent / "files"
        self._max_lines, self._max_bytes = max_lines, max_bytes
        self._lock = threading.Lock()
        self._last = None
        self._reclaim_last = ("", "", "")
        self._reclaim_hot = None
        self._reclaim_burst = 0
        self.reclaim_scan_complete = False
        self._active = deque()
        self._idle = {}
        self._since_scan = 16
        with archive.connect() as conn:
            conn.executescript(_FILE_SCHEMA)
            conn.commit()

    def _scan(self):
        if not self.root.is_dir() or self.root.is_symlink():
            return []

        def directories(parent):
            try:
                with os.scandir(parent) as entries:
                    return sorted(e.name for e in entries if _IDENTITY.fullmatch(e.name)
                                  and e.is_dir(follow_symlinks=False))
            except OSError:
                return []

        return [(vehicle, collector, session)
                for vehicle in directories(self.root)
                for collector in directories(self.root / vehicle)
                for session in directories(self.root / vehicle / collector)]

    def errors(self):
        with self._archive.connect() as conn:
            return [dict(row) for row in conn.execute(
                "SELECT vehicle,collector_id,session_id,file,error,count,"
                "last_ns,fail_offset FROM file_import_errors ORDER BY "
                "vehicle,collector_id,session_id,file")]

    def import_once(self):
        """Import one bounded batch; True means archived bytes were consumed."""
        with self._lock:
            # ponytail: at most 16 batches between discovery scans; lower the
            # interval if new sessions need tighter latency under sustained load.
            if self._active and self._since_scan < 16:
                while self._active:
                    key = self._active.popleft()
                    paths = (self.root, self.root / key[0],
                             self.root / key[0] / key[1], self.root.joinpath(*key))
                    if any(path.is_symlink() or not path.is_dir() for path in paths):
                        continue
                    try:
                        progressed = self._import_session(*key)
                    except _SourceInvalid:
                        progressed = False
                    if progressed:
                        self._active.append(key)
                        self._since_scan += 1
                        return True
            self._since_scan = 0
            sessions = self._scan()
            self._idle = {key: self._idle[key] for key in sessions if key in self._idle}
            if not sessions:
                return False
            start = sessions.index(self._last) + 1 if self._last in sessions else 0
            ordered = sessions[start:] + sessions[:start]
            for key in ordered:
                try:
                    progressed = self._import_session(*key)
                except _SourceInvalid:
                    progressed = False
                self._last = key
                if progressed:
                    if key not in self._active:
                        if len(self._active) == 64:
                            self._active.popleft()
                        self._active.append(key)
                    return True
            return False


    def reclaim_once(self):
        """Advance one session without waiting for the receiver's file lock."""
        self.reclaim_scan_complete = False
        if self._reclaim_hot is not None and self._reclaim_burst < 12:
            key = self._reclaim_hot
        else:
            self._reclaim_hot = None
            self._reclaim_burst = 0
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT f.vehicle,f.collector_id,f.session_id FROM file_import_state f "
                    "LEFT JOIN file_reclaim_state r USING(vehicle,collector_id,session_id) "
                    "LEFT JOIN file_reclaim_proof p USING(vehicle,collector_id,session_id) "
                    "WHERE (f.vehicle,f.collector_id,f.session_id)>(?,?,?) "
                    "AND (r.reclaimed IS NULL OR f.file_offset<>r.reclaimed OR r.intent_end<>r.reclaimed "
                    "OR p.stage<>'done' OR p.end<>r.reclaimed) "
                    "ORDER BY f.vehicle,f.collector_id,f.session_id LIMIT 1", self._reclaim_last).fetchone()
            if row is None:
                self._reclaim_last = ("", "", "")
                self.reclaim_scan_complete = True
                return False
            key = tuple(row)
            self._reclaim_last = key
        try:
            progressed = self._reclaim_session(key)
            if progressed:
                self._reclaim_hot = key
                self._reclaim_burst += 1
            else:
                self._reclaim_hot = None
                self._reclaim_burst = 0
            return progressed
        except (OSError, FileRejection, _SourceInvalid) as exc:
            self._reclaim_hot = None
            self._reclaim_burst = 0
            self._archive.record_error("file_reclaim_failure")
            try:
                self._fail(*key, SERIAL_FILE + ".reclaim",
                           str(exc) if isinstance(exc, _SourceInvalid) else "reclaim_failed", 0)
            except _SourceInvalid:
                pass
            return False

    def _reclaim_session(self, key):
        directory = self.root.joinpath(*key)
        if any(p.is_symlink() or not p.is_dir() for p in
               (self.root, self.root / key[0], self.root / key[0] / key[1], directory)):
            raise _SourceInvalid("archive_changed")
        path = directory / SERIAL_FILE
        fd = os.open(str(path), os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            with self._connect() as conn:
                conn.execute("BEGIN")
                state = conn.execute("SELECT * FROM file_reclaim_state WHERE vehicle=? AND collector_id=? AND session_id=?", key).fetchone()
                proof = conn.execute("SELECT * FROM file_reclaim_proof WHERE vehicle=? AND collector_id=? AND session_id=?", key).fetchone()
                if proof:
                    if proof["stage"] not in ("waiting", "ready", "intent", "done"):
                        raise _SourceInvalid("archive_changed")
                    if proof["start"] < 0 or proof["end"] <= proof["start"]:
                        raise _SourceInvalid("archive_changed")
                    if state is None:
                        if proof["stage"] not in ("waiting", "ready") or proof["start"] != 0:
                            raise _SourceInvalid("archive_changed")
                    elif ((state["dev"], state["ino"]) != (proof["dev"], proof["ino"])
                          or state["reclaimed"] != (proof["end"] if proof["stage"] == "done" else proof["start"])
                          or (proof["stage"] in ("intent", "done") and state["intent_end"] != proof["end"])
                          or (proof["stage"] in ("waiting", "ready") and state["intent_end"] not in (proof["start"], proof["end"]))):
                        raise _SourceInvalid("archive_changed")
                row = conn.execute(
                    "SELECT f.file_offset,f.next_seq,f.meta_json,s.id,s.next_seq AS accepted "
                    "FROM file_import_state f JOIN sessions s USING(vehicle,collector_id,session_id) "
                    "WHERE f.vehicle=? AND f.collector_id=? AND f.session_id=?", key).fetchone()
                if row is None or row["accepted"] < row["next_seq"]:
                    raise _SourceInvalid("archive_changed")
                if conn.execute(
                    "SELECT 1 FROM file_import_errors WHERE vehicle=? AND collector_id=? AND session_id=? AND file IN (?,?)",
                    (*key, CAPTURE_FILE, SERIAL_FILE)).fetchone():
                    return False
                epochs = conn.execute(
                    "SELECT e.epoch,d.next_seq FROM epochs e LEFT JOIN decode_states d "
                    "ON d.epoch=e.epoch AND d.session=? ORDER BY e.epoch", (row["id"],)).fetchall()
                if not epochs:
                    return False
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode):
                    raise _SourceInvalid("archive_changed")
                if proof and (proof["dev"], proof["ino"]) != (info.st_dev, info.st_ino):
                    raise _SourceInvalid("archive_changed")
                if state and ((state["dev"], state["ino"]) != (info.st_dev, info.st_ino)
                              or state["reclaimed"] < 0 or state["intent_end"] < state["reclaimed"]
                              or state["size"] > info.st_size or state["covered"] < state["intent_end"]
                              or state["covered"] > row["file_offset"]
                              or state["covered_seq"] > row["next_seq"]
                              or state["intent_seq"] > row["next_seq"]):
                    raise _SourceInvalid("archive_changed")
                if proof and proof["stage"] == "waiting":
                    if any(e[1] is None or e[1] < proof["next_seq"] for e in epochs):
                        return False
                    conn.commit()
                    with self._connect() as barrier:
                        barrier.execute("BEGIN IMMEDIATE")
                        current_epochs = barrier.execute(
                            "SELECT e.epoch,d.next_seq FROM epochs e LEFT JOIN decode_states d "
                            "ON d.epoch=e.epoch AND d.session=? ORDER BY e.epoch", (row["id"],)).fetchall()
                        if not current_epochs or any(e[1] is None or e[1] < proof["next_seq"] for e in current_epochs):
                            return False
                        ack = barrier.execute("SELECT value FROM archive_meta WHERE key='acked_rows_total'").fetchone()
                        if ack is None:
                            return False
                        target = ack[0] + barrier.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
                        barrier.execute(
                            "UPDATE file_reclaim_proof SET ack_target=?,epochs=?,stage='ready' "
                            "WHERE vehicle=? AND collector_id=? AND session_id=? AND stage='waiting'",
                            (target, json.dumps([e[0] for e in current_epochs]), *key))
                        barrier.commit()
                    return True
                if proof and proof["stage"] != "done":
                    conn.commit()
                    return self._finish_reclaim(key, fd, proof)
                start = proof["end"] if proof else (state["reclaimed"] if state else 0)
                seq = row["next_seq"]
                if start > row["file_offset"]:
                    raise _SourceInvalid("archive_changed")
                end = (state["intent_end"] if state and state["intent_end"] > start
                       else min(row["file_offset"], start + MAX_RECLAIM_BYTES))
                if end <= start:
                    return False
                if end - start > MAX_RECLAIM_BYTES:
                    raise _SourceInvalid("archive_changed")
                conn.commit()
                committed_raw = self._read_at(directory / (SERIAL_FILE + ".committed"), 0, 33)
                path_info = os.stat(path, follow_symlinks=False)
                snapshot = os.fstat(fd)
                if (info.st_size, info.st_mtime_ns, info.st_ctime_ns) != (
                        snapshot.st_size, snapshot.st_mtime_ns, snapshot.st_ctime_ns):
                    return False
                if (not re.fullmatch(rb"[0-9]{1,19}", committed_raw)
                        or int(committed_raw) > info.st_size or row["file_offset"] > int(committed_raw)
                        or (path_info.st_dev, path_info.st_ino) != (info.st_dev, info.st_ino)):
                    raise _SourceInvalid("archive_changed")
                data = os.pread(fd, end - start, start)
                after = os.fstat(fd)
                if len(data) != end - start:
                    raise _SourceInvalid("archive_changed")
                if (info.st_size, info.st_mtime_ns, info.st_ctime_ns) != (after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                    return False
                digest = hashlib.sha256(data).hexdigest()
            with self._connect() as conn:
                conn.execute(
                    "INSERT INTO file_reclaim_proof VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) "
                    "ON CONFLICT(vehicle,collector_id,session_id) DO UPDATE SET "
                    "start=excluded.start,end=excluded.end,next_seq=excluded.next_seq,dev=excluded.dev,"
                    "ino=excluded.ino,size=excluded.size,digest=excluded.digest,ack_target=excluded.ack_target,"
                    "epochs=excluded.epochs,stage=excluded.stage",
                    (*key, start, end, seq, info.st_dev, info.st_ino, info.st_size, digest, 0, "[]", "waiting"))
                conn.commit()
            return True
        finally:
            os.close(fd)

    def _finish_reclaim(self, key, fd, proof):
        start, end, seq = proof["start"], proof["end"], proof["next_seq"]
        # Read/hash outside the receiver lock; fstat under the lock detects changes.
        before = os.fstat(fd)
        if proof["stage"] == "ready":
            data = os.pread(fd, end - start, start)
            if hashlib.sha256(data).hexdigest() != proof["digest"]:
                raise _SourceInvalid("archive_changed")
        after = os.fstat(fd)
        directory = self.root.joinpath(*key)
        capture_path = directory / CAPTURE_FILE
        capture_fd = _open_nofollow(capture_path)
        try:
            capture_before = os.fstat(capture_fd)
            capture_data = os.read(capture_fd, MAX_CAPTURE_BYTES + 1)
            capture_after = os.fstat(capture_fd)
        finally:
            os.close(capture_fd)
        if (len(capture_data) > MAX_CAPTURE_BYTES or
                (capture_before.st_size, capture_before.st_mtime_ns, capture_before.st_ctime_ns) !=
                (capture_after.st_size, capture_after.st_mtime_ns, capture_after.st_ctime_ns)):
            return False
        capture = _parse_capture(capture_data)
        if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (after.st_size, after.st_mtime_ns, after.st_ctime_ns):
            return False
        with self._connect() as conn:
            # Wait for SQLite without holding the receiver lock. The latter is
            # nonblocking, so a receiver already holding it cannot deadlock us.
            conn.execute("BEGIN IMMEDIATE")
            lock = _open_session_lock(directory)
            try:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return False
                directory = self.root.joinpath(*key)
                if any(p.is_symlink() or not p.is_dir() for p in
                       (self.root, self.root / key[0], self.root / key[0] / key[1], directory)):
                    raise _SourceInvalid("archive_changed")
                capture_now = os.stat(capture_path, follow_symlinks=False)
                if (capture_now.st_dev, capture_now.st_ino, capture_now.st_size, capture_now.st_mtime_ns, capture_now.st_ctime_ns) != (
                        capture_after.st_dev, capture_after.st_ino, capture_after.st_size, capture_after.st_mtime_ns, capture_after.st_ctime_ns):
                    return False
                current = os.fstat(fd)
                path_stat = os.stat(directory / SERIAL_FILE, follow_symlinks=False)
                raw = self._read_at(directory / (SERIAL_FILE + ".committed"), 0, 33)
                if (not re.fullmatch(rb"[0-9]{1,19}", raw) or int(raw) > current.st_size
                        or end > int(raw) or current.st_size < proof["size"] or end > current.st_size
                        or (current.st_dev, current.st_ino) != (path_stat.st_dev, path_stat.st_ino)
                        or (current.st_dev, current.st_ino) != (proof["dev"], proof["ino"])):
                    raise _SourceInvalid("archive_changed")
                if (current.st_size, current.st_mtime_ns, current.st_ctime_ns) != (after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                    return False
                row = conn.execute(
                    "SELECT f.file_offset,f.next_seq,f.meta_json,s.id FROM file_import_state f "
                    "JOIN sessions s USING(vehicle,collector_id,session_id) "
                    "WHERE f.vehicle=? AND f.collector_id=? AND f.session_id=?", key).fetchone()
                meta = json.loads(row["meta_json"]) if row is not None else {}
                if (not capture["ready"] or capture["started_ns"] != meta.get("started_ns")
                        or capture["firmware"] != meta.get("vehicle_firmware")):
                    raise _SourceInvalid("identity_conflict")
                current_epochs = [r[0] for r in conn.execute("SELECT epoch FROM epochs ORDER BY epoch")]
                if current_epochs != json.loads(proof["epochs"]):
                    if proof["stage"] == "intent":
                        raise _SourceInvalid("archive_changed")
                    conn.execute("UPDATE file_reclaim_proof SET stage='waiting' WHERE vehicle=? AND collector_id=? AND session_id=?", key)
                    conn.commit()
                    return True
                if (row is None or row["file_offset"] < end or row["next_seq"] < seq
                        or not conn.execute("SELECT 1 FROM epochs LIMIT 1").fetchone()
                        or conn.execute("SELECT 1 FROM epochs e LEFT JOIN decode_states d ON d.epoch=e.epoch AND d.session=? WHERE d.next_seq IS NULL OR d.next_seq<? LIMIT 1", (row["id"], seq)).fetchone()
                        or conn.execute("SELECT 1 FROM file_import_errors WHERE vehicle=? AND collector_id=? AND session_id=? AND file IN (?,?)", (*key, CAPTURE_FILE, SERIAL_FILE)).fetchone()):
                    return False
                ack = conn.execute("SELECT value FROM archive_meta WHERE key='acked_rows_total'").fetchone()
                if ack is None or ack[0] < proof["ack_target"]:
                    return False
                if proof["stage"] == "ready":
                    conn.execute("UPDATE file_reclaim_proof SET stage='intent' WHERE vehicle=? AND collector_id=? AND session_id=?", key)
                    conn.execute(
                        "INSERT INTO file_reclaim_state VALUES(?,?,?,?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(vehicle,collector_id,session_id) DO UPDATE SET intent_end=excluded.intent_end,"
                        "dev=excluded.dev,ino=excluded.ino,size=excluded.size,covered=excluded.covered,"
                        "covered_seq=excluded.covered_seq,intent_seq=excluded.intent_seq",
                        (*key, start, end, current.st_dev, current.st_ino, current.st_size, end, seq, seq))
                conn.commit()
                libc = ctypes.CDLL(None, use_errno=True)
                try:
                    fallocate = libc.fallocate
                except AttributeError:
                    raise OSError(errno.ENOTSUP, "hole punching unavailable") from None
                fallocate.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_longlong, ctypes.c_longlong)
                fallocate.restype = ctypes.c_int
                if fallocate(fd, 3, start, end-start):
                    error = ctypes.get_errno()
                    raise OSError(error, os.strerror(error))
                os.fsync(fd)
            finally:
                os.close(lock)
        with self._connect() as conn:
            conn.execute("UPDATE file_reclaim_state SET reclaimed=?,intent_end=? WHERE vehicle=? AND collector_id=? AND session_id=?", (end, end, *key))
            conn.execute("UPDATE file_reclaim_proof SET stage='done' WHERE vehicle=? AND collector_id=? AND session_id=?", key)
            conn.commit()
        self._clear_error(*key, SERIAL_FILE + ".reclaim")
        return True

    def _connect(self):
        return self._archive.connect()

    def _fail(self, vehicle, collector, session, filename, code, fail_offset):
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO file_import_errors VALUES(?,?,?,?,?,?,?,?) "
                "ON CONFLICT(vehicle,collector_id,session_id,file) DO UPDATE SET "
                "error=excluded.error,count=count+1,last_ns=excluded.last_ns,"
                "fail_offset=excluded.fail_offset",
                (vehicle, collector, session, filename, code,
                 1, time.time_ns(), fail_offset))
            conn.commit()
        raise _SourceInvalid(code)

    def _cursor(self, conn, vehicle, collector, session):
        row = conn.execute(
            "SELECT meta_json,next_seq,last_t,file_offset FROM file_import_state "
            "WHERE vehicle=? AND collector_id=? AND session_id=?",
            (vehicle, collector, session)).fetchone()
        if row is None:
            return {"meta": None, "next_seq": 0, "last_t": None, "file_offset": 0}
        return {"meta": json.loads(row["meta_json"]), "next_seq": row["next_seq"],
                "last_t": Decimal(row["last_t"]) if row["last_t"] else None,
                "file_offset": row["file_offset"]}

    def _clear_error(self, vehicle, collector, session, filename):
        with self._connect() as conn:
            conn.execute("DELETE FROM file_import_errors WHERE vehicle=? "
                         "AND collector_id=? AND session_id=? AND file=?",
                         (vehicle, collector, session, filename))
            conn.commit()

    def _store_cursor(self, conn, vehicle, collector, session, meta, next_seq, last_t, file_offset, filename=SERIAL_FILE):
        conn.execute(
            "INSERT INTO file_import_state VALUES(?,?,?,?,?,?,?,?) "
            "ON CONFLICT(vehicle,collector_id,session_id) DO UPDATE SET "
            "meta_json=excluded.meta_json,next_seq=excluded.next_seq,"
            "last_t=excluded.last_t,file_offset=excluded.file_offset,"
            "updated_ns=excluded.updated_ns",
            (vehicle, collector, session, json.dumps(meta, sort_keys=True),
             next_seq, last_t, file_offset, time.time_ns()))
        conn.execute("DELETE FROM file_import_errors WHERE vehicle=? "
                     "AND collector_id=? AND session_id=? AND file=?",
                     (vehicle, collector, session, filename))

    def _read_at(self, path, offset, size, max_lines=None):
        """Bounded nofollow pread; short reads end the window, never an error."""
        if size <= 0:
            return b""
        fd = _open_nofollow(path)
        try:
            parts, total, lines = [], 0, 0
            while total < size:
                try:
                    piece = os.pread(fd, min(4096 if max_lines else 65536,
                                             size - total), offset + total)
                except OSError:
                    raise _SourceInvalid("unreadable_offset")
                if not piece:
                    break
                parts.append(piece)
                total += len(piece)
                if max_lines is not None:
                    lines += piece.count(b"\n")
                    if lines >= max_lines:
                        break
            return b"".join(parts)
        finally:
            os.close(fd)

    def _import_session(self, vehicle, collector, session):
        try:
            return self._import_session_inner(vehicle, collector, session)
        except FileRejection:
            self._fail(vehicle, collector, session, SERIAL_FILE,
                       "unreadable_offset", 0)
        except OSError:
            self._fail(vehicle, collector, session, SERIAL_FILE,
                       "unreadable_offset", 0)

    def _import_session_inner(self, vehicle, collector, session):
        directory = self.root / vehicle / collector / session
        capture_path = directory / CAPTURE_FILE
        serial_path = directory / SERIAL_FILE
        key = (vehicle, collector, session)
        stamps = []
        for i, path in enumerate((capture_path, serial_path, directory / (SERIAL_FILE + ".committed"))):
            try:
                st = path.lstat()
            except FileNotFoundError:
                stamps.append(None)
            else:
                if i < 2 and stat.S_ISLNK(st.st_mode):
                    self._fail(vehicle, collector, session, SERIAL_FILE, "unexpected_symlink", 0)
                stamps.append((st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns))
        stamp = tuple(stamps)
        if stamp == self._idle.get(key):
            return False
        self._idle.pop(key, None)
        try:
            fd = _open_nofollow(capture_path)
        except FileRejection as exc:
            if exc.status == 404:
                return False
            raise
        try:
            parts, total = [], 0
            while True:
                piece = os.read(fd, 65536)
                if not piece:
                    break
                parts.append(piece)
                total += len(piece)
                if total > MAX_CAPTURE_BYTES:
                    raise _SourceInvalid("invalid_capture")
            capture_bytes = b"".join(parts)
        except OSError:
            raise _SourceInvalid("unreadable_offset")
        finally:
            os.close(fd)
        try:
            capture = _parse_capture(capture_bytes)
        except _SourceInvalid as exc:
            self._fail(vehicle, collector, session, CAPTURE_FILE,
                       str(exc), 0)
        if not capture["ready"]:
            return False
        meta = {"schema_version": 1, "vehicle": vehicle,
                "collector_id": collector, "session_id": session,
                "started_ns": capture["started_ns"],
                "vehicle_firmware": capture["firmware"]}
        with self._connect() as conn:
            return self._import_ready_session(
                vehicle, collector, session, directory, serial_path, meta, conn, stamp)

    def _import_ready_session(self, vehicle, collector, session, directory,
                              serial_path, meta, conn, stamp):
        cursor = self._cursor(conn, vehicle, collector, session)
        errors = {row["file"]: row for row in conn.execute(
            "SELECT file,error,fail_offset FROM file_import_errors WHERE vehicle=? "
            "AND collector_id=? AND session_id=? AND file IN (?,?)",
            (vehicle, collector, session, CAPTURE_FILE, SERIAL_FILE))}
        if CAPTURE_FILE in errors:
            conn.execute("DELETE FROM file_import_errors WHERE vehicle=? "
                         "AND collector_id=? AND session_id=? AND file=?",
                         (vehicle, collector, session, CAPTURE_FILE))
            conn.commit()
        known = errors.get(SERIAL_FILE)
        prior = cursor["meta"]
        if prior is not None and (
                not isinstance(prior, dict)
                or prior.get("started_ns") != meta["started_ns"]
                or prior.get("vehicle_firmware") != meta["vehicle_firmware"]):
            self._fail(vehicle, collector, session, CAPTURE_FILE,
                       "identity_conflict", cursor["file_offset"])
        try:
            sidecar_raw = self._read_at(
                directory / (SERIAL_FILE + ".committed"), 0, 33)
        except _SourceInvalid:
            sidecar_raw = None
        if not sidecar_raw:
            committed = 0
        elif not re.fullmatch(rb"[0-9]{1,19}", sidecar_raw):
            self._fail(vehicle, collector, session, SERIAL_FILE,
                       "unreadable_offset", cursor["file_offset"])
            committed = 0
        else:
            committed = int(sidecar_raw)
        try:
            if serial_path.is_symlink():
                raise OSError("symlink")
            size = serial_path.stat().st_size
        except OSError:
            if committed == 0:
                size = 0
            else:
                self._fail(vehicle, collector, session, SERIAL_FILE,
                           "archive_truncated", cursor["file_offset"])
                size = 0
        if size < committed or cursor["file_offset"] > committed:
            self._fail(vehicle, collector, session, SERIAL_FILE,
                       "archive_truncated", cursor["file_offset"])
        if known is not None and known["error"] == "hash_mismatch":
            self._clear_error(vehicle, collector, session, SERIAL_FILE)
        if known is not None and known["error"] in _DETERMINISTIC_ERRORS \
                and known["fail_offset"] == cursor["file_offset"]:
            return False
        if cursor["file_offset"] == committed and not errors:
            # Only cache a clean EOF. A new ledger, capture or serial file
            # invalidates it, even if a replacement has the same length.
            if sidecar_raw or stamp[2] is None:
                self._idle[vehicle, collector, session] = stamp
            return False
        # Import only complete records up to the committed offset.
        end = min(committed, cursor["file_offset"] + self._max_bytes)
        try:
            window = self._read_at(serial_path, cursor["file_offset"],
                                   end - cursor["file_offset"], self._max_lines)
            end = cursor["file_offset"] + len(window)
        except _SourceInvalid:
            self._fail(vehicle, collector, session, SERIAL_FILE,
                       "unreadable_offset", cursor["file_offset"])
            window = b""
        if not window:
            return False
        if window.endswith(b"\n"):
            complete, complete_end = window, end
        else:
            cut = window.rfind(b"\n")
            if cut < 0:
                if end < committed:
                    return False
                # EOF tail with no newline: wait while it can still be a
                # growing line; reject only a proven oversized line.
                if len(window) > MAX_LINE_BYTES:
                    self._fail(vehicle, collector, session, SERIAL_FILE,
                               "line_too_long", cursor["file_offset"])
                return False
            complete, complete_end = window[:cut + 1], cursor["file_offset"] + cut + 1
        lines = complete.split(b"\n")[:-1]
        if len(lines) > self._max_lines:
            lines = lines[:self._max_lines]
            complete_end = cursor["file_offset"] + sum(len(line) + 1 for line in lines)
        chunks, seq, previous = [], cursor["next_seq"], cursor["last_t"]
        last_stamp = previous
        try:
            for line in lines:
                chunk, last_stamp = _parse_chunk(
                    line, seq, previous, meta["started_ns"])
                chunks.append(chunk)
                seq, previous = seq + 1, last_stamp
        except _SourceInvalid as exc:
            self._fail(vehicle, collector, session, SERIAL_FILE,
                       str(exc), cursor["file_offset"])
        if not chunks:
            return False
        last_t = (str(last_stamp) if type(last_stamp) is int
                  else format(last_stamp, "f"))
        try:
            self._archive.accept(
                meta, chunks,
                transaction=lambda conn: self._store_cursor(
                    conn, vehicle, collector, session, meta, seq, last_t, complete_end))
        except Exception as exc:
            if getattr(exc, "status", None) == 409:
                self._fail(vehicle, collector, session, SERIAL_FILE,
                           "archive_conflict", cursor["file_offset"])
            raise
        return True
