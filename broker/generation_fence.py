"""Experimental owner-start fence; not wired into Hermes or admission recovery.

All launchers for a runtime must use the same lock and state file. This is not
yet qualified against untrusted edits, alternate launchers, or power loss.
"""
import ctypes
import contextlib
import json
import os
import sys
import uuid
from ctypes import wintypes
from pathlib import Path

from admission import process_lock
from named_job import NamedJob, _validate, current_creation_filetime, job_exists, new_name

OWNER_START_TIMEOUT = 3600


def session_id():
    if sys.platform != "win32":
        raise RuntimeError("owner fencing requires Windows")
    api = ctypes.WinDLL("kernel32", use_last_error=True)
    api.ProcessIdToSessionId.argtypes = [wintypes.DWORD, ctypes.POINTER(wintypes.DWORD)]
    api.ProcessIdToSessionId.restype = wintypes.BOOL
    result = wintypes.DWORD()
    if not api.ProcessIdToSessionId(os.getpid(), ctypes.byref(result)):
        raise ctypes.WinError(ctypes.get_last_error())
    return int(result.value)


class GenerationFence:
    def __init__(self, lock_path, state_path, admission_lock):
        self.lock_path, self.state_path, self.admission_lock = map(Path, (lock_path, state_path, admission_lock))
        if not all(p.is_absolute() for p in (self.lock_path, self.state_path, self.admission_lock)):
            raise ValueError("absolute paths required")
        if self.lock_path == self.admission_lock:
            raise ValueError("owner and admission locks must be distinct")

    @contextlib.contextmanager
    def _startup_lock(self):
        # Global admission before owner: participating starts and reservations
        # wait for a lease. An already-running owner can still crash or exit.
        # These locks are not reentrant; callers must not hold either lock.
        with process_lock(self.admission_lock, OWNER_START_TIMEOUT):
            with process_lock(self.lock_path, OWNER_START_TIMEOUT):
                yield

    def _read(self):
        try:
            data = json.loads(self.state_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        if not isinstance(data, dict) or data.get("schema") != 2 or data.get("phase") not in ("reserved", "active"):
            raise ValueError("invalid generation state")
        _validate(data.get("job"))
        if type(data.get("session")) is not int or data["session"] != session_id():
            raise ValueError("generation belongs to another session")
        if data["phase"] == "active" and (type(data.get("owner_pid")) is not int or data["owner_pid"] <= 0
                or type(data.get("owner_created")) is not int or data["owner_created"] <= 0):
            raise ValueError("active generation lacks an owner identity")
        return data

    def _write(self, name, phase):
        data = {"schema": 2, "phase": phase, "job": name, "session": session_id()}
        if phase == "active":
            data.update(owner_pid=os.getpid(), owner_created=current_creation_filetime())
        temp = self.state_path.with_name(self.state_path.name + "." + uuid.uuid4().hex + ".tmp")
        try:
            with temp.open("x", encoding="utf-8") as stream:
                json.dump(data, stream, separators=(",", ":"))
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temp, self.state_path)
        finally:
            temp.unlink(missing_ok=True)

    def reserve(self, *, expected_job=None):
        """Fence an earlier owner; callers with a prior marker must supply its job."""
        if expected_job is not None:
            _validate(expected_job)
        with self._startup_lock():
            old = self._read()
            if expected_job is not None and (old is None or old["job"] != expected_job):
                raise RuntimeError("expected generation state is missing or changed")
            if old is not None and job_exists(old["job"]):
                raise RuntimeError("previous owner job is still alive")
            name = new_name()
            self._write(name, "reserved")
            return name

    def claim_current(self, name):
        """Dedicated owner joins its job before releasing the startup lock."""
        _validate(name)
        with self._startup_lock():
            data = self._read()
            if data is None or data["job"] != name or data["phase"] != "reserved":
                raise RuntimeError("owner generation has been superseded")
            job = NamedJob(name)
            try:
                job.attach_current()
            except BaseException:
                job.close()
                raise
            try:
                self._write(name, "active")
            except BaseException:
                # Another process may hold a job handle; closing ours alone would
                # not kill this owner. A dedicated claimant must exit immediately.
                os._exit(70)
            return job
