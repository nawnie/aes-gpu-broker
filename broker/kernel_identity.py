"""Conservative Windows kernel-generation evidence; unsupported APIs fail closed.

The System process (PID 4) belongs to the kernel lifetime, including sleep and
hibernation. Its creation FILETIME is used only after cross-checking the same
process-information layout against GetProcessTimes for this process. A changed
identity is evidence of a new kernel, not evidence that replacement backends are
idle. NtQuerySystemInformation is version-sensitive; failures yield no evidence.
"""
from __future__ import annotations

import ctypes
import os
import sys
from ctypes import wintypes


class _UnicodeString(ctypes.Structure):
    _fields_ = [("length", ctypes.c_uint16), ("maximum", ctypes.c_uint16),
                ("buffer", ctypes.c_void_p)]


class _ProcessInfo(ctypes.Structure):
    _fields_ = [("next", ctypes.c_uint32), ("threads", ctypes.c_uint32),
                ("private", ctypes.c_int64), ("faults", ctypes.c_uint32),
                ("high", ctypes.c_uint32), ("cycle", ctypes.c_uint64),
                ("created", ctypes.c_int64), ("user", ctypes.c_int64),
                ("kernel", ctypes.c_int64), ("name", _UnicodeString),
                ("priority", ctypes.c_int32), ("pid", ctypes.c_void_p),
                ("parent", ctypes.c_void_p)]


def kernel_identity() -> int | None:
    if sys.platform != "win32":
        return None
    try:
        ntdll = ctypes.WinDLL("ntdll", use_last_error=True)
        query = ntdll.NtQuerySystemInformation
        query.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32,
                          ctypes.POINTER(ctypes.c_uint32)]
        query.restype = ctypes.c_long
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.GetCurrentProcess.restype = wintypes.HANDLE
        kernel.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4
        kernel.GetProcessTimes.restype = wintypes.BOOL
        times = [wintypes.FILETIME() for _ in range(4)]
        if not kernel.GetProcessTimes(kernel.GetCurrentProcess(), *(ctypes.byref(x) for x in times)):
            return None
        own_creation = (times[0].dwHighDateTime << 32) | times[0].dwLowDateTime
        size = 1024 * 1024
        while size <= 32 * 1024 * 1024:
            buffer = ctypes.create_string_buffer(size)
            returned = ctypes.c_uint32()
            status = query(5, buffer, size, ctypes.byref(returned))
            if status == 0:
                break
            if status & 0xffffffff != 0xc0000004:
                return None
            size = max(size * 2, returned.value + 65536)
        else:
            return None
        length = returned.value
        if not 0 < length <= size:
            return None
        base = ctypes.addressof(buffer)
        pos, own_seen, system_created = 0, False, None
        while pos + ctypes.sizeof(_ProcessInfo) <= length:
            item = _ProcessInfo.from_buffer(buffer, pos)
            if item.pid == os.getpid():
                own_seen = item.created == own_creation
            if item.pid == 4 and not item.parent and item.created > 0:
                ptr, n = item.name.buffer, item.name.length
                if ptr and n == 12 and base <= ptr and ptr + n <= base + length:
                    if ctypes.wstring_at(ptr, n // 2) == "System":
                        system_created = item.created
            if not item.next:
                break
            if item.next < ctypes.sizeof(_ProcessInfo) or pos + item.next >= length:
                return None
            pos += item.next
        return system_created if own_seen else None
    except (AttributeError, OSError, ValueError, OverflowError):
        return None
