"""Experimental named Windows job primitive; not enabled for Hermes recovery.

Job absence alone is not authorization to clear a hold. Callers must prove the
recorded generation, namespace, complete membership, and serialized lifecycle.
"""
import ctypes
import re
import sys
import threading
import uuid
from ctypes import wintypes

_NAME = re.compile(r"Local\\HermesCoordination-[0-9a-f]{32}\Z")


def new_name():
    return "Local\\HermesCoordination-" + uuid.uuid4().hex


def _api():
    if sys.platform != "win32":
        raise RuntimeError("named jobs require Windows")
    api = ctypes.WinDLL("kernel32", use_last_error=True)
    for name, args, result in (
        ("CreateJobObjectW", [ctypes.c_void_p, wintypes.LPCWSTR], wintypes.HANDLE),
        ("OpenJobObjectW", [wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR], wintypes.HANDLE),
        ("SetInformationJobObject", [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD], wintypes.BOOL),
        ("QueryInformationJobObject", [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(wintypes.DWORD)], wintypes.BOOL),
        ("AssignProcessToJobObject", [wintypes.HANDLE, wintypes.HANDLE], wintypes.BOOL),
        ("GetCurrentProcess", [], wintypes.HANDLE),
        ("GetProcessTimes", [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4, wintypes.BOOL),
        ("OpenProcess", [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD], wintypes.HANDLE),
        ("IsProcessInJob", [wintypes.HANDLE, wintypes.HANDLE, ctypes.POINTER(wintypes.BOOL)], wintypes.BOOL),
        ("WaitForSingleObject", [wintypes.HANDLE, wintypes.DWORD], wintypes.DWORD),
        ("TerminateProcess", [wintypes.HANDLE, wintypes.UINT], wintypes.BOOL),
        ("CloseHandle", [wintypes.HANDLE], wintypes.BOOL),
    ):
        function = getattr(api, name)
        function.argtypes, function.restype = args, result
    return api


def _validate(name):
    if not isinstance(name, str) or not _NAME.fullmatch(name):
        raise ValueError("invalid job identity")


def job_exists(name):
    """Probe briefly; anything other than ERROR_FILE_NOT_FOUND is an error."""
    _validate(name)
    api = _api()
    handle = api.OpenJobObjectW(0x0004, False, name)  # JOB_OBJECT_QUERY
    if not handle:
        error = ctypes.get_last_error()
        if error == 2:
            return False
        raise ctypes.WinError(error)
    if not api.CloseHandle(handle):
        raise ctypes.WinError(ctypes.get_last_error())
    return True


def job_process_ids(name):
    """Return the complete current membership of an existing named job.

    An unavailable or oversized job is unknown, never an empty job. Callers
    must separately fence process launches and verify exact process identities.
    """
    _validate(name)
    api=_api()
    handle=api.OpenJobObjectW(0x0004,False,name)
    if not handle:raise ctypes.WinError(ctypes.get_last_error())
    try:
        size=32
        while size<=4096:
            class ProcessList(ctypes.Structure):
                _fields_=[('assigned',wintypes.DWORD),('count',wintypes.DWORD),('ids',ctypes.c_size_t*size)]
            values=ProcessList();returned=wintypes.DWORD()
            if api.QueryInformationJobObject(handle,3,ctypes.byref(values),ctypes.sizeof(values),ctypes.byref(returned)):
                if values.count<=size and values.assigned==values.count:
                    return frozenset(int(values.ids[i]) for i in range(values.count))
            else:
                error=ctypes.get_last_error()
                if error!=234:raise ctypes.WinError(error)  # ERROR_MORE_DATA
            size*=2
        raise RuntimeError('Complete job membership is unavailable')
    finally:
        if not api.CloseHandle(handle):raise ctypes.WinError(ctypes.get_last_error())


def _creation_filetime(api, process):
    times = [wintypes.FILETIME() for _ in range(4)]
    if not api.GetProcessTimes(process, *(ctypes.byref(value) for value in times)):
        raise ctypes.WinError(ctypes.get_last_error())
    return (times[0].dwHighDateTime << 32) | times[0].dwLowDateTime


def current_creation_filetime():
    api = _api()
    return _creation_filetime(api, api.GetCurrentProcess())


def owner_in_job(name, pid, created):
    """Check one exact live process and its membership; errors fail closed."""
    _validate(name)
    if type(pid) is not int or pid <= 0 or type(created) is not int or created <= 0:
        raise ValueError("invalid owner identity")
    api = _api()
    process = api.OpenProcess(0x00100000 | 0x1000, False, pid)  # SYNCHRONIZE | QUERY_LIMITED_INFORMATION
    if not process:
        error = ctypes.get_last_error()
        if error == 87:  # invalid PID; all other errors remain unknown
            return False
        raise ctypes.WinError(error)
    job = None
    try:
        if _creation_filetime(api, process) != created:
            return False
        if api.WaitForSingleObject(process, 0) != 258:  # WAIT_TIMEOUT means still running
            return False
        job = api.OpenJobObjectW(0x0004, False, name)
        if not job:
            error = ctypes.get_last_error()
            if error == 2:
                return False
            raise ctypes.WinError(error)
        member = wintypes.BOOL()
        if not api.IsProcessInJob(process, job, ctypes.byref(member)):
            raise ctypes.WinError(ctypes.get_last_error())
        return bool(member.value) and api.WaitForSingleObject(process, 0) == 258
    finally:
        try:
            if job and not api.CloseHandle(job):
                raise ctypes.WinError(ctypes.get_last_error())
        finally:
            if not api.CloseHandle(process):
                raise ctypes.WinError(ctypes.get_last_error())


def terminate_verified_owner(name,pid,created):
    """Terminate only the exact process generation proven inside this job.

    The caller must first fence new requests and verify the runtime is empty.
    A process handle pins the generation between verification and termination.
    """
    _validate(name)
    if type(pid) is not int or pid<=0 or type(created) is not int or created<=0:
        raise ValueError('invalid owner identity')
    api=_api()
    process=api.OpenProcess(0x0001 | 0x00100000 | 0x1000,False,pid)
    if not process:raise ctypes.WinError(ctypes.get_last_error())
    job=None
    try:
        if _creation_filetime(api,process)!=created or api.WaitForSingleObject(process,0)!=258:
            raise RuntimeError('owner process generation changed')
        job=api.OpenJobObjectW(0x0004,False,name)
        if not job:raise ctypes.WinError(ctypes.get_last_error())
        member=wintypes.BOOL()
        if not api.IsProcessInJob(process,job,ctypes.byref(member)):
            raise ctypes.WinError(ctypes.get_last_error())
        if not member.value:raise RuntimeError('owner process does not belong to the expected job')
        if not api.TerminateProcess(process,0):raise ctypes.WinError(ctypes.get_last_error())
    finally:
        try:
            if job and not api.CloseHandle(job):raise ctypes.WinError(ctypes.get_last_error())
        finally:
            if not api.CloseHandle(process):raise ctypes.WinError(ctypes.get_last_error())


class _BasicLimits(ctypes.Structure):
    _fields_=[('PerProcessUserTimeLimit',ctypes.c_longlong),('PerJobUserTimeLimit',ctypes.c_longlong),
              ('LimitFlags',wintypes.DWORD),('MinimumWorkingSetSize',ctypes.c_size_t),
              ('MaximumWorkingSetSize',ctypes.c_size_t),('ActiveProcessLimit',wintypes.DWORD),
              ('Affinity',ctypes.c_size_t),('PriorityClass',wintypes.DWORD),('SchedulingClass',wintypes.DWORD)]


class _IoCounters(ctypes.Structure):
    _fields_=[(name,ctypes.c_ulonglong) for name in ('ReadOperationCount','WriteOperationCount','OtherOperationCount',
               'ReadTransferCount','WriteTransferCount','OtherTransferCount')]


class _ExtendedLimits(ctypes.Structure):
    _fields_=[('BasicLimitInformation',_BasicLimits),('IoInfo',_IoCounters),
              ('ProcessMemoryLimit',ctypes.c_size_t),('JobMemoryLimit',ctypes.c_size_t),
              ('PeakProcessMemoryUsed',ctypes.c_size_t),('PeakJobMemoryUsed',ctypes.c_size_t)]


class NamedJob:
    def __init__(self, name):

        _validate(name)
        self.name = name
        self._api, self._lock = _api(), threading.Lock()
        ctypes.set_last_error(0)
        self._handle = self._api.CreateJobObjectW(None, name)
        if not self._handle:
            raise ctypes.WinError(ctypes.get_last_error())
        if ctypes.get_last_error() == 183:  # ERROR_ALREADY_EXISTS: never adopt another job
            self.close()
            raise FileExistsError("job identity already exists")
        try:
            limits = _ExtendedLimits()
            limits.BasicLimitInformation.LimitFlags = 0x2000  # KILL_ON_JOB_CLOSE, no breakaway flags
            if not self._api.SetInformationJobObject(self._handle, 9, ctypes.byref(limits), ctypes.sizeof(limits)):
                raise ctypes.WinError(ctypes.get_last_error())
        except BaseException:
            self.close()
            raise

    def attach_current(self):
        """A dedicated owner joins before it can create any runtime children.

        Closing the last handle while this owner is still in the job terminates
        the owner as well; normal owner shutdown should let the OS close it.
        """
        if not self._api.AssignProcessToJobObject(self._handle, self._api.GetCurrentProcess()):
            raise ctypes.WinError(ctypes.get_last_error())

    def close(self):
        with self._lock:
            if self._handle is not None:
                if not self._api.CloseHandle(self._handle):
                    raise ctypes.WinError(ctypes.get_last_error())
                self._handle = None
