"""Schedule bounded, independent CAN file sessions without opening SQLite."""

from collections import deque
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
import math
import multiprocessing
from multiprocessing.util import Finalize
import os
from pathlib import Path
import signal
import stat
import time

from scripts.ingest.can.can_direct import CheckpointError, read_checkpoint, step
from scripts.ingest.can.can_files import CAPTURE_FILE, INT64_MAX, SERIAL_FILE, _IDENTITY


_COMMITTED = SERIAL_FILE + ".committed"
_INPUTS = (CAPTURE_FILE, _COMMITTED, SERIAL_FILE)
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_process = None


def _sessions(root, on_error, *, isolated=None):
    """Stream the three namespace levels, skipping the isolated leaf and symlinks."""
    isolated_parent = root.joinpath(*isolated[:2]) if isolated is not None else None

    def descend(path, depth, parent_fd=None):
        try:
            fd = os.open(path if parent_fd is None else path.name, _DIRECTORY, dir_fd=parent_fd)
        except FileNotFoundError:
            if depth:
                on_error()
            return
        except OSError:
            on_error()
            return
        try:
            isolated_name = isolated[2] if path == isolated_parent else None
            with os.scandir(fd) as entries:
                for entry in entries:
                    if entry.name == isolated_name or not _IDENTITY.fullmatch(entry.name):
                        continue
                    try:
                        is_directory = entry.is_dir(follow_symlinks=False)
                    except OSError:
                        on_error()
                        continue
                    if is_directory:
                        child = path / entry.name
                        if depth == 2:
                            yield child
                        else:
                            yield from descend(child, depth + 1, fd)
        except OSError:
            on_error()
        finally:
            os.close(fd)

    yield from descend(root, 0)


def _stamp(directory):
    stamps = []
    for name in _INPUTS:
        try:
            info = (directory / name).lstat()
        except FileNotFoundError:
            stamps.append(None)
        else:
            stamps.append((info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns))
    return tuple(stamps)


def _init_process(dbc, definitions, connection):
    # Only the parent handles shutdown. A submitted step must finish or leave a
    # retryable durable boundary, even when the entire process group is signaled.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    global _process
    try:
        from scripts.ingest.can.can_decoder import Decoder
        from scripts.ingest.can.can_receiver import DownstreamError, Greptime

        decoder = Decoder(dbc, definitions)
        greptime = Greptime(*connection)
        Finalize(None, greptime.close, exitpriority=0)
        _process = decoder, greptime, DownstreamError
    except Exception:
        # An initializer exception would be printed by the executor with a traceback.
        _process = None


def _run_one(directory):
    if _process is None:
        return "file_worker_initialization_failure", None
    decoder, greptime, downstream_error = _process
    try:
        # Never cache a post-work stamp: an upload can commit between EOF and here.
        stamp = _stamp(directory)
        return bool(step(directory, directory.parts[-3:], decoder, greptime)), stamp
    except downstream_error:
        return "file_downstream_failure", None
    except CheckpointError:
        return "file_checkpoint_failure", None
    except Exception:
        return "file_session_failure", None


def run_files(root, dbc, definitions, connection, workers, interval, stop_event, *, isolated=None):
    """Keep at most one bounded step per session and drain on stop."""
    if type(workers) is not int or workers < 1 or not math.isfinite(interval) or interval <= 0:
        raise ValueError("invalid_file_worker_limits")
    root = Path(root)
    ready = deque()
    scheduled = set()  # Queued or in flight; busy sessions return to the tail.
    pending = {}
    idle = {}
    retry_after = {}
    next_log = {}
    next_scan = 0.0
    fatal_codes = {"file_worker_pool_failure", "file_worker_initialization_failure"}
    failure = None

    def warn(reason):
        now = time.monotonic()
        if now >= next_log.get(reason, 0):
            print(f'{{"error":"{reason}"}}', flush=True)
            next_log[reason] = now + max(interval, 60)

    def outcome(future):
        try:
            result, stamp = future.result()
        except Exception:
            return "file_worker_pool_failure", None
        if type(result) is not bool and result not in fatal_codes:
            warn(result)
        return result, stamp

    with ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context("spawn"),
                             initializer=_init_process, initargs=(dbc, definitions, connection)) as pool:
        while not stop_event.is_set() and failure is None:
            now = time.monotonic()
            if now >= next_scan:
                seen = set()
                for directory in _sessions(root, lambda: warn("file_scan_failure"), isolated=isolated):
                    if stop_event.is_set():
                        break
                    seen.add(directory)
                    if directory in scheduled or retry_after.get(directory, 0) > now:
                        continue
                    try:
                        if directory in idle and idle[directory] == _stamp(directory):
                            continue
                    except OSError:
                        warn("file_session_failure")
                        retry_after[directory] = time.monotonic() + interval
                        continue
                    idle.pop(directory, None)
                    retry_after.pop(directory, None)
                    ready.append(directory)
                    scheduled.add(directory)
                idle = {key: stamp for key, stamp in idle.items() if key in seen}
                retry_after = {key: until for key, until in retry_after.items() if key in seen}
                next_scan = time.monotonic() + interval

            while ready and len(pending) < workers and not stop_event.is_set():
                directory = ready.popleft()
                try:
                    pending[pool.submit(_run_one, directory)] = directory
                except Exception:
                    failure = "file_worker_pool_failure"
                    break
            if failure is not None or stop_event.is_set():
                break
            delay = max(0, next_scan - time.monotonic())
            if not pending:
                stop_event.wait(delay)
                continue
            done, _ = wait(pending, timeout=min(delay, 0.25), return_when=FIRST_COMPLETED)
            for future in done:
                directory = pending.pop(future)
                result, stamp = outcome(future)
                if result in fatal_codes:
                    failure = failure or result
                elif result is True:
                    ready.append(directory)
                else:
                    scheduled.remove(directory)
                    if result is False:
                        idle[directory] = stamp
                    else:
                        retry_after[directory] = time.monotonic() + interval

        # No more work is submitted, but every submitted step's outcome is observed.
        for future in pending:
            result, _ = outcome(future)
            if result in fatal_codes:
                failure = failure or result
    if failure is not None:
        raise RuntimeError(failure)


def _published_prefix(directory, checkpoint):
    """Read only the published contiguous extent, never the sparse payload."""
    try:
        fd = os.open(directory / _COMMITTED, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        prefix = 0
    else:
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise ValueError
            raw = os.read(fd, 20)
        finally:
            os.close(fd)
        if not raw.isdigit() or len(raw) > 19:
            raise ValueError
        prefix = int(raw)
    acked = checkpoint["offset"] if checkpoint is not None else 0
    if not acked <= prefix <= INT64_MAX:
        raise ValueError
    if prefix:
        info = (directory / SERIAL_FILE).lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_size < prefix or
                acked and (info.st_dev, info.st_ino) != (checkpoint["dev"], checkpoint["ino"])):
            raise ValueError
    return prefix


def file_status(root, *, isolated=None):
    """Stream checkpoint and ledger subtotals; errors make the snapshot incomplete."""
    totals = dict.fromkeys(("sessions", "unknown_sessions", "checkpoint_errors", "ledger_errors",
                           "scan_errors", "decoded_chunks", "acked_rows", "acked_bytes",
                           "reclaimed_bytes", "committed_bytes", "decode_backlog_bytes",
                           "reclaim_backlog_bytes"), 0)
    totals["isolated_sessions"] = int(isolated is not None)

    def scan_error():
        totals["scan_errors"] += 1

    for directory in _sessions(Path(root), scan_error, isolated=isolated):
        totals["sessions"] += 1
        checkpoint_ok = True
        try:
            checkpoint = read_checkpoint(directory)
        except (CheckpointError, OSError):
            totals["checkpoint_errors"] += 1
            checkpoint_ok = False
            checkpoint = None
        if checkpoint is not None:
            totals["decoded_chunks"] += checkpoint["next_seq"]
            totals["acked_rows"] += checkpoint["rows"]
            totals["acked_bytes"] += checkpoint["offset"]
            totals["reclaimed_bytes"] += checkpoint["reclaimed"]
            totals["reclaim_backlog_bytes"] += checkpoint["offset"] - checkpoint["reclaimed"]
        try:
            prefix = _published_prefix(directory, checkpoint)
        except (ValueError, OSError):
            totals["ledger_errors"] += 1
        else:
            totals["committed_bytes"] += prefix
            if checkpoint is not None:
                totals["decode_backlog_bytes"] += prefix - checkpoint["offset"]
            elif checkpoint_ok and prefix > 0:
                # A nonempty session could be new or missing prior ACK evidence.
                totals["unknown_sessions"] += 1
    totals["complete"] = not any(totals[name] for name in (
        "unknown_sessions", "checkpoint_errors", "ledger_errors", "scan_errors"))
    return totals
