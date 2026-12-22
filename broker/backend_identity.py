"""Verify a loopback llama router belongs to a named owned Windows job.

The TCP owner API is queried in its listener-only mode. Some Windows builds
observed here return undocumented state values for that table, so no decision
is based on the row's state field. We additionally check both address families,
the executable and arguments, stable process generation/job membership, and
that the backend accepts only its own credential. This protects cooperative
local routing; it is not isolation from a hostile process under the same user.
"""
import ctypes
from ctypes import wintypes
import socket
import sys
from pathlib import Path
import urllib.error
import urllib.request

import psutil
from named_job import job_process_ids


class _Row4(ctypes.Structure):
    _fields_=[(name,wintypes.DWORD) for name in ('state','address','port','remote_address','remote_port','pid')]


class _Row6(ctypes.Structure):
    _fields_=[('address',ctypes.c_ubyte*16),('scope',wintypes.DWORD),('port',wintypes.DWORD),
              ('remote_address',ctypes.c_ubyte*16),('remote_scope',wintypes.DWORD),
              ('remote_port',wintypes.DWORD),('state',wintypes.DWORD),('pid',wintypes.DWORD)]


def listener_rows(family, port):
    """Return (address, PID) for all listener-only rows on one TCP port."""
    if sys.platform!='win32' or family not in (socket.AF_INET,socket.AF_INET6):
        raise RuntimeError('Windows TCP owner tables are required')
    if type(port) is not int or not 1<=port<=65535:raise ValueError('Invalid port')
    api=ctypes.WinDLL('iphlpapi',use_last_error=True).GetExtendedTcpTable
    api.argtypes=[ctypes.c_void_p,ctypes.POINTER(wintypes.DWORD),wintypes.BOOL,wintypes.ULONG,ctypes.c_int,wintypes.ULONG]
    api.restype=wintypes.DWORD
    size=wintypes.DWORD()
    status=api(None,ctypes.byref(size),False,family,3,0)
    if status not in (0,122) or size.value<4:raise OSError('TCP listener table sizing failed')
    for _ in range(4):
        buffer=ctypes.create_string_buffer(size.value)
        status=api(buffer,ctypes.byref(size),False,family,3,0)
        if status==122:continue
        if status:raise OSError('TCP listener table query failed')
        row_type=_Row4 if family==socket.AF_INET else _Row6
        count=wintypes.DWORD.from_buffer(buffer).value
        if count>(len(buffer)-4)//ctypes.sizeof(row_type):raise RuntimeError('Incomplete TCP listener table')
        rows=(row_type*count).from_buffer(buffer,4)
        result=[]
        for row in rows:
            if socket.ntohs(row.port&0xffff)!=port:continue
            address=(socket.inet_ntop(socket.AF_INET,bytes(row.address.to_bytes(4,'little')))
                     if family==socket.AF_INET else socket.inet_ntop(socket.AF_INET6,bytes(row.address)))
            result.append((address,int(row.pid)))
        return tuple(sorted(result))
    raise RuntimeError('TCP listener table changed repeatedly')


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None


_OPENER=urllib.request.build_opener(urllib.request.ProxyHandler({}),_NoRedirect())


def _status(port,key):
    request=urllib.request.Request(f'http://127.0.0.1:{port}/models',headers={'Authorization':'Bearer '+key})
    try:
        with _OPENER.open(request,timeout=2) as response:
            response.read(1)
            return response.status
    except urllib.error.HTTPError as exc:
        status=exc.code;exc.close();return status


def verify_owned_backend(job, port, executable, backend_key, public_key):
    """Return True only for one stable job-owned IPv4 backend listener."""
    if not isinstance(backend_key,str) or not isinstance(public_key,str) or not backend_key or not public_key or backend_key==public_key:
        return False
    try:
        expected=Path(executable).resolve(strict=True)
        members=job_process_ids(job)
        matches=[]
        for pid in members:
            process=psutil.Process(pid)
            if Path(process.exe()).resolve()!=expected:continue
            args=process.cmdline()
            if args.count('--port')!=1 or args.index('--port')+1>=len(args) or args[args.index('--port')+1]!=str(port):continue
            if args.count('--host')!=1 or args.index('--host')+1>=len(args) or args[args.index('--host')+1]!='127.0.0.1':continue
            matches.append((pid,process.create_time()))
        if len(matches)!=1:return False
        pid,created=matches[0]
        ipv4=listener_rows(socket.AF_INET,port);ipv6=listener_rows(socket.AF_INET6,port)
        if ipv4!=(('127.0.0.1',pid),) or ipv6:return False
        if _status(port,backend_key)!=200 or _status(port,public_key) not in (401,403):return False
        return (job_process_ids(job)==members and psutil.Process(pid).create_time()==created
                and listener_rows(socket.AF_INET,port)==ipv4 and listener_rows(socket.AF_INET6,port)==ipv6)
    except (OSError,ValueError,RuntimeError,psutil.Error,IndexError):
        return False
