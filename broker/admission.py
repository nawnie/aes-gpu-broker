"""Experimental, fail-closed residency admission. Not installed in Hermes.

All participating request paths must hold the lease until backend work finishes.
An out-of-band client can bypass this contract; callers must prevent such access.
"""
from __future__ import annotations

import contextlib
import json
import math
import os
import time
import urllib.error
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

if os.name == "nt":
    import msvcrt
else:
    import fcntl


class AdmissionError(RuntimeError):
    pass


class RuntimeTransition(RuntimeError):
    """Backend reported a known loading or unloading transition."""


def system_uptime_ms() -> int | None:
    """Windows' monotonic time since boot; None means recovery must stay manual."""
    if os.name != "nt":
        return None
    try:
        import ctypes
        fn = ctypes.WinDLL("kernel32", use_last_error=True).GetTickCount64
        fn.argtypes = []
        fn.restype = ctypes.c_ulonglong
        return int(fn())
    except (AttributeError, OSError):
        return None


def system_kernel_identity() -> int | None:
    try:
        from kernel_identity import kernel_identity
        return kernel_identity()
    except (ImportError, OSError, ValueError):
        return None


@dataclass(frozen=True)
class Snapshot:
    residents: frozenset[str]
    busy: bool


class Runtime(Protocol):
    name: str

    def snapshot(self) -> Snapshot: ...
    def unload(self, model: str) -> None: ...


@contextlib.contextmanager
def process_lock(path: Path, timeout: float):
    """Use one persistent byte-range lock; process exit releases the OS handle."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        if os.fstat(fd).st_size == 0:
            os.write(fd, b"0")
        deadline = time.monotonic() + timeout
        while True:
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                if os.name == "nt":
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except (BlockingIOError, OSError) as exc:
                if time.monotonic() >= deadline:
                    raise AdmissionError("admission lock unavailable") from exc
                time.sleep(min(.05, max(0, deadline - time.monotonic())))
        try:
            yield
        finally:
            os.lseek(fd, 0, os.SEEK_SET)
            if os.name == "nt":
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


class Coordinator:
    def __init__(self, lock_path: Path, runtimes: list[Runtime], *, settle_timeout: float = 15,
                 uptime=system_uptime_ms, generations=None, generation_alive=None,
                 kernel_identity=system_kernel_identity, no_eviction_capacity=None):
        if no_eviction_capacity is not None and not callable(no_eviction_capacity):
            raise ValueError("capacity policy must be callable")
        self.no_eviction_capacity = no_eviction_capacity
        self.lock_path = lock_path
        self.settle_timeout = settle_timeout
        self.uptime = uptime
        self.kernel_start = kernel_identity()
        self.generations = generations
        self.generation_alive = generation_alive
        self.runtimes = {runtime.name: runtime for runtime in runtimes}
        if len(self.runtimes) != len(runtimes) or not runtimes:
            raise ValueError("runtime names must be nonempty and unique")

    @property
    def uncertain_path(self) -> Path:
        return self.lock_path.with_name(self.lock_path.name + ".uncertain")

    def readiness(self) -> dict:
        """Report a point-in-time state without clearing holds or starting work."""
        try:
            with process_lock(self.lock_path, 0):
                if self.uncertain_path.exists():
                    return {"ready": False, "state": "hold", "reason": "previous request has an unresolved outcome"}
                self._snapshots()
        except (AdmissionError, RuntimeTransition) as exc:
            return {"ready": False, "state": "unavailable", "reason": str(exc)}
        except OSError:
            return {"ready": False, "state": "unavailable", "reason": "coordination state unavailable"}
        return {"ready": True, "state": "idle", "reason": None}

    def _check_uncertain(self) -> None:
        if self.uncertain_path.exists():
            marker = None
            try:
                marker = json.loads(self.uncertain_path.read_text(encoding="utf-8"))
                old_kernel = (marker.get("kernel_start") if isinstance(marker, dict)
                              and marker.get("schema") == 1 else None)
                reboot_proven = (type(old_kernel) is int and old_kernel > 0
                                 and type(self.kernel_start) is int and self.kernel_start > 0
                                 and old_kernel != self.kernel_start)
            except (OSError, ValueError, TypeError):
                reboot_proven = False
            if not reboot_proven and not self._restarted_generations(marker):
                raise AdmissionError("previous request has an unresolved outcome")
            # Different validated kernel identities provide restart evidence;
            # current backends must still all be reachable and idle.
            self._stable_snapshots()
            self.uncertain_path.unlink()

    def _valid_generations(self, value) -> bool:
        def identity(v):
            return (isinstance(v, dict) and type(v.get("pid")) is int and v["pid"] > 0
                    and type(v.get("created")) in (int, float) and math.isfinite(v["created"])
                    and v["created"] > 0)
        return (isinstance(value, dict) and set(value) == set(self.runtimes)
                and all(identity(v) and isinstance(v.get("children", []), list)
                        and all(identity(child) for child in v.get("children", [])) for v in value.values()))

    def _restarted_generations(self, marker) -> bool:
        """Only a qualified provider may attest all owners were replaced and contained."""
        if (not self.generations or not self.generation_alive or not isinstance(marker, dict)
                or marker.get("schema") != 1):
            return False
        old = marker.get("generations")
        if not self._valid_generations(old):
            return False
        try:
            if any(self.generation_alive(identity) is not False for identity in old.values()):
                return False
            current = self.generations()
            return (self._valid_generations(current)
                    and all(current[name] != old[name] for name in self.runtimes))
        except Exception:
            return False

    def _mark_uncertain(self) -> None:
        try:
            fd = os.open(self.uncertain_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                marker = {"schema": 1, "uptime_ms": self.uptime()}
                if type(self.kernel_start) is int and self.kernel_start > 0:
                    marker["kernel_start"] = self.kernel_start
                if self.generations:
                    try:
                        identities = self.generations()
                        if self._valid_generations(identities):
                            marker["generations"] = identities
                    except Exception:
                        pass  # no owner proof: quarantine remains until a provable reboot
                os.write(fd, json.dumps(marker, separators=(",", ":")).encode("utf-8"))
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError as exc:
            raise AdmissionError("could not record request ownership") from exc

    def _snapshots(self) -> dict[str, Snapshot]:
        states = {}
        for name, runtime in self.runtimes.items():
            try:
                state = runtime.snapshot()
                if not isinstance(state, Snapshot):
                    raise ValueError("invalid snapshot")
                states[name] = state
            except RuntimeTransition:
                raise
            except urllib.error.HTTPError as exc:
                raise AdmissionError(f"cannot establish {name} state (HTTP {exc.code})") from exc
            except Exception as exc:
                raise AdmissionError(f"cannot establish {name} state ({type(exc).__name__})") from exc
        if any(state.busy for state in states.values()):
            raise AdmissionError("a runtime has active or queued work")
        return states

    def _stable_snapshots(self, timeout: float | None = None) -> dict[str, Snapshot]:
        deadline = time.monotonic() + (self.settle_timeout if timeout is None else timeout)
        while True:
            try:
                return self._snapshots()
            except RuntimeTransition as exc:
                if time.monotonic() >= deadline:
                    raise AdmissionError("runtime transition did not finish") from exc
                time.sleep(.1)
            except AdmissionError as exc:
                cause = exc.__cause__
                transient = isinstance(cause, TimeoutError) or (
                    isinstance(cause, urllib.error.URLError) and isinstance(cause.reason, TimeoutError))
                transient |= isinstance(cause, urllib.error.HTTPError) and cause.code in (500, 502, 503, 504)
                if not transient or time.monotonic() >= deadline:
                    raise
                time.sleep(.1)

    @contextlib.contextmanager
    def request_no_eviction(self, runtime_name: str, model: str, capacity_check, timeout: float = 30, *, require_resident=False):
        """Hold the existing cross-process coordinator lock without unloading any model.

        capacity_check receives the stable runtime snapshots while the lock is held
        and must return exactly True after checking trusted, fresh incremental memory
        estimates. This lock protects only participating clients. Other GPU owners
        remain outside its scope. Uncertain request outcomes remain quarantined.
        """
        if runtime_name not in self.runtimes or not isinstance(model, str) or not model:
            raise AdmissionError("unknown runtime or model")
        if not callable(capacity_check):
            raise AdmissionError("capacity check required")
        with process_lock(self.lock_path, timeout):
            self._check_uncertain()
            states = self._stable_snapshots()
            try:
                admitted = capacity_check(runtime_name, model, states)
            except Exception as exc:
                raise AdmissionError("cannot establish GPU capacity") from exc
            if admitted is not True:
                raise AdmissionError("GPU capacity could not be established")
            # Record ownership before the caller can submit any GPU work.
            self._mark_uncertain()
            yield
            # A backend may still be processing after the caller returns. Keep the
            # hold unless every participating runtime is known idle again.
            end_states = self._stable_snapshots()
            if require_resident and model not in end_states[runtime_name].residents:
                raise AdmissionError("requested model did not become resident")
            self.uncertain_path.unlink()

    @contextlib.contextmanager
    def maintenance(self, runtime_name: str, timeout: float = 30, *, unloaded_model: str | None = None):
        """Serialize explicit unload and preset reload without evicting other runtimes."""
        if runtime_name not in self.runtimes:
            raise AdmissionError("unknown runtime")
        with process_lock(self.lock_path, timeout):
            self._check_uncertain()
            self._stable_snapshots()
            self._mark_uncertain()
            yield
            deadline = time.monotonic() + self.settle_timeout
            while True:
                states = self._stable_snapshots(max(0, deadline - time.monotonic()))
                if unloaded_model is None or unloaded_model not in states[runtime_name].residents:
                    break
                if time.monotonic() >= deadline:
                    raise AdmissionError("requested model is still resident")
                time.sleep(.1)
            self.uncertain_path.unlink()

    @contextlib.contextmanager
    def request(self, runtime_name: str, model: str, timeout: float = 30, *, require_resident=False):
        if self.no_eviction_capacity is not None:
            with self.request_no_eviction(runtime_name, model, self.no_eviction_capacity, timeout, require_resident=require_resident):
                yield
            return
        if runtime_name not in self.runtimes or not model:
            raise AdmissionError("unknown runtime or model")
        with process_lock(self.lock_path, timeout):
            self._check_uncertain()
            states = self._stable_snapshots()
            # An unload may continue after a timeout or a broker crash. Journal before the
            # first such side effect, not only before forwarding the incoming request.
            self._mark_uncertain()
            for name, state in states.items():
                for resident in state.residents:
                    if name == runtime_name and resident == model:
                        continue
                    try:
                        self.runtimes[name].unload(resident)
                    except Exception as exc:
                        raise AdmissionError(f"could not unload {name}/{resident}") from exc
            deadline = time.monotonic() + self.settle_timeout
            while True:
                states = self._stable_snapshots(max(0, deadline - time.monotonic()))
                if not any(state.residents - ({model} if name == runtime_name else set())
                           for name, state in states.items()):
                    break
                if time.monotonic() >= deadline:
                    raise AdmissionError("conflicting residency remains")
                time.sleep(.1)
            yield
            deadline = time.monotonic() + self.settle_timeout
            while True:
                states = self._stable_snapshots(max(0, deadline - time.monotonic()))
                if not require_resident or model in states[runtime_name].residents:
                    break
                if time.monotonic() >= deadline:
                    raise AdmissionError("requested model did not become resident")
                time.sleep(.1)
            self.uncertain_path.unlink()
