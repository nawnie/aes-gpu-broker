"""Bounded command admission; does not terminate or evict unrelated processes."""
import ctypes
import importlib.util
import json
import os
import threading
import time
import urllib.request
import re
from contextlib import contextmanager
from pathlib import Path
from .settings import settings, preferences, data_dir

LOCK = threading.Lock()
CACHE = (0, {})


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def request(url, body=None, headers=None):
    from urllib.parse import urlsplit
    parts = urlsplit(url)
    if parts.scheme != 'http' or parts.hostname != '127.0.0.1' or parts.username or parts.password:
        raise ValueError('Only the verified local ComfyUI listener is allowed')
    req = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None,
                                 headers={'Content-Type': 'application/json', **(headers or {})})
    with urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect()).open(req, timeout=2) as response:
        raw = response.read(1_000_001)
    if len(raw) > 1_000_000:
        raise ValueError('Response exceeded limit')
    return json.loads(raw) if raw else {}


def gpu():
    if os.name != 'nt':
        return {'available': False, 'reason': 'Windows NVML is required'}
    try:
        dll = ctypes.WinDLL(str(Path(os.environ['SystemRoot']) / 'System32' / 'nvml.dll'))
        if dll.nvmlInit_v2() != 0:
            raise OSError('NVML unavailable')
        try:
            count = ctypes.c_uint()
            if dll.nvmlDeviceGetCount_v2(ctypes.byref(count)) != 0 or count.value != 1:
                return {'available': False, 'reason': 'GPU selection cannot be verified on this multi-GPU or unknown device configuration'}
            handle = ctypes.c_void_p()
            if dll.nvmlDeviceGetHandleByIndex_v2(0, ctypes.byref(handle)) != 0:
                raise OSError('GPU unavailable')
            class Memory(ctypes.Structure):
                _fields_ = [('total', ctypes.c_ulonglong), ('free', ctypes.c_ulonglong), ('used', ctypes.c_ulonglong)]
            mem = Memory()
            if dll.nvmlDeviceGetMemoryInfo(handle, ctypes.byref(mem)) != 0:
                raise OSError('Memory unavailable')
            return {'available': True, 'free_mib': mem.free//1048576, 'used_mib': mem.used//1048576, 'total_mib': mem.total//1048576}
        finally:
            dll.nvmlShutdown()
    except (OSError, KeyError, AttributeError) as exc:
        return {'available': False, 'reason': type(exc).__name__}


def comfy():
    try:
        path = Path(settings()['comfy_adapter'])
        spec = importlib.util.spec_from_file_location('gpu_runtime_comfy_endpoint', path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        endpoint = module.endpoint()
        if not endpoint.get('listener_verified'):
            return {'available': False, 'idle': False, 'reason': 'No verified ComfyUI listener'}
        queue = request(endpoint['origin'] + '/queue')
        if not isinstance(queue.get('queue_running'), list) or not isinstance(queue.get('queue_pending'), list):
            raise ValueError('Unrecognized ComfyUI queue')
        processes = comfy_processes({endpoint['pid'], *endpoint.get('listener_pids',[])})
        return {'available': True, 'idle': not queue['queue_running'] and not queue['queue_pending'],
                'running': len(queue['queue_running']), 'pending': len(queue['queue_pending']), 'origin': endpoint['origin'],
                'pid':endpoint['pid'],'listener_pids':endpoint.get('listener_pids',[]),
                'other_processes': processes['other_processes'], 'process_inventory_complete':processes['complete'],
                'recognized_processes_clear':processes['complete'] and not processes['other_processes']}
    except (OSError, ValueError, AttributeError) as exc:
        return {'available': False, 'idle': False, 'reason': type(exc).__name__}


def gpu_process_ids():
    """Return the PIDs the NVIDIA driver says are using the GPU, or None if unknown.

    This is the tie-breaker for processes we are not allowed to inspect (Windows
    services, protected system processes). A process that is not on this list
    holds no VRAM, so it cannot be a competing ComfyUI server. None means the
    driver could not answer, and callers must keep treating the unknown process
    as a possible competitor.
    """
    if os.name != 'nt':
        return None
    try:
        dll = ctypes.WinDLL(str(Path(os.environ['SystemRoot']) / 'System32' / 'nvml.dll'))
        if dll.nvmlInit_v2() != 0:
            return None
        try:
            count = ctypes.c_uint()
            if dll.nvmlDeviceGetCount_v2(ctypes.byref(count)) != 0 or count.value != 1:
                return None
            handle = ctypes.c_void_p()
            if dll.nvmlDeviceGetHandleByIndex_v2(0, ctypes.byref(handle)) != 0:
                return None
            # One driver record per process on the card (pid + memory + instance ids).
            class ProcessInfo(ctypes.Structure):
                _fields_ = [('pid', ctypes.c_uint), ('used', ctypes.c_ulonglong),
                            ('gpu_instance', ctypes.c_uint), ('compute_instance', ctypes.c_uint)]
            pids = set()
            # On Windows most apps are listed as "graphics" users and CUDA apps as
            # "compute" users, so both lists are needed for a complete answer.
            for kind in ('Compute', 'Graphics'):
                query = getattr(dll, f'nvmlDeviceGet{kind}RunningProcesses_v3', None)
                if query is None:
                    return None
                # Ask for the size first, then read; retry if a process started in between.
                for _ in range(3):
                    needed = ctypes.c_uint(0)
                    status = query(handle, ctypes.byref(needed), None)
                    if status == 0 and needed.value == 0:
                        break
                    if status not in (0, 7):  # 7 = NVML_ERROR_INSUFFICIENT_SIZE
                        return None
                    size = needed.value + 16
                    rows = (ProcessInfo * size)()
                    filled = ctypes.c_uint(size)
                    status = query(handle, ctypes.byref(filled), rows)
                    if status == 0:
                        pids.update(int(rows[i].pid) for i in range(filled.value))
                        break
                    if status != 7:
                        return None
                else:
                    return None
            return frozenset(pids)
        finally:
            dll.nvmlShutdown()
    except (OSError, KeyError, AttributeError):
        return None


def _venv_launcher_of(proc, owned):
    """True when proc is only the virtual-environment launcher of an owned server.

    On Windows a venv's `Scripts\\python.exe` is a small stub that starts the real
    interpreter as its child and waits. It shows the same command line as the
    ComfyUI server but never loads a model. It is recognised by two facts that
    must both hold: it is the direct parent of an owned server process, and its
    venv's recorded base interpreter folder is where that child's executable is.
    """
    import psutil
    try:
        launcher_exe = Path(proc.exe())
        config = launcher_exe.parent.parent / 'pyvenv.cfg'
        if not config.is_file():
            return False
        home = None
        for line in config.read_text(encoding='utf-8', errors='replace').splitlines():
            key, _, value = line.partition('=')
            if key.strip().casefold() == 'home':
                home = Path(value.strip())
                break
        if home is None:
            return False
        for pid in owned:
            child = psutil.Process(pid)
            if (child.ppid() == proc.pid and child.create_time() >= proc.create_time()
                    and Path(child.exe()).parent.resolve() == home.resolve()):
                return True
    except (psutil.Error, OSError, ValueError):
        return False
    return False


def comfy_processes(owned):
    """Find other Python ComfyUI servers without exposing their command lines."""
    try:
        import psutil
        other=[];complete=True
        # Looked up at most once, and only if some process could not be inspected.
        gpu_lookup=[]
        def off_gpu(pid):
            if not gpu_lookup:gpu_lookup.append(gpu_process_ids())
            return gpu_lookup[0] is not None and pid not in gpu_lookup[0]
        for proc in psutil.process_iter(['pid','name']):
            name=(proc.info.get('name') or '').lower()
            if not name:
                # A process Windows will not even name (for example "Secure System").
                # It only matters if the driver says it is on the GPU.
                if not off_gpu(proc.pid):complete=False
                continue
            if re.fullmatch(r'comfyui(?:[-_a-z0-9]*)?\.exe',name):
                if proc.pid not in owned:other.append(proc.pid)
                continue
            if not re.fullmatch(r'(?:pythonw?|pypy)(?:\d+(?:\.\d+)*)?\.exe',name):
                continue
            try:
                args=proc.cmdline()
                matched=any(re.search(r'(?:^|/)comfyui/(?:comfyui/)?main\.py$',str(arg).replace('\\','/'),re.I) for arg in args)
                if not matched:
                    for arg in args:
                        script=Path(str(arg))
                        if script.name.casefold()=='main.py' and len(script.parts)>1:
                            if not script.is_absolute():script=Path(proc.cwd())/script
                            matched=(script.parent/'execution.py').is_file() and (script.parent/'server.py').is_file()
                            if matched:break
                relative=any(str(arg).replace('\\','/').casefold() in ('main.py','./main.py') for arg in args)
                module_candidate=any(str(args[i]).casefold()=='-m' and str(args[i+1]).casefold() in ('main','comfyui.main') for i in range(len(args)-1))
                relative |= module_candidate
                if not matched and relative:
                    cwd=Path(proc.cwd())
                    matched=(cwd/'execution.py').is_file() and (cwd/'server.py').is_file()
                    # Import search paths may resolve a module outside cwd.
                    # Do not represent that unresolved case as complete.
                    if module_candidate and not matched:complete=False
                if matched and proc.pid not in owned and not _venv_launcher_of(proc,owned):
                    other.append(proc.pid)
            except (psutil.AccessDenied,psutil.ZombieProcess):
                # A Python process we may not read (a Windows service, another user).
                # It cannot be a competing GPU server unless it is on the GPU.
                if not off_gpu(proc.pid):complete=False
            except psutil.NoSuchProcess:
                continue
        return {'other_processes':sorted(other),'complete':complete}
    except (ImportError, OSError):
        return {'other_processes':[],'complete':False}


def snapshot(force=False):
    global CACHE
    with LOCK:
        if not force and time.monotonic()-CACHE[0] < 5:
            return CACHE[1]
        result = {'gpu': gpu(), 'comfy': comfy(), 'preferences': preferences(), 'sampled_at': time.time(),
                  'scope': 'Admission controls this extension’s command model. Other runtimes remain independently managed.'}
        CACHE = (time.monotonic(), result)
        return result


def reservation_client(facts, *, recovery=False, purpose='monitor'):
    from .comfy_client import local_client
    expected=facts['comfy']
    path=Path(settings()['comfy_adapter'])
    spec=importlib.util.spec_from_file_location('gpu_runtime_comfy_reservation_endpoint',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    def verify():
        actual=module.endpoint()
        return (actual.get('listener_verified') and actual.get('origin')==expected.get('origin')
                and actual.get('pid')==expected.get('pid') and actual.get('listener_pids')==expected.get('listener_pids'))
    def safety_check():
        inventory=comfy_processes({expected['pid'],*expected.get('listener_pids',[])})
        return inventory['complete'] and not inventory['other_processes']
    return local_client(facts,data_dir(),request,verify,recovery=recovery,safety_check=safety_check,purpose=purpose)


def decide(facts, prefs, required_mib):
    if prefs['device'] == 'cpu':
        return 'cpu', 'CPU selected in settings.'
    g, c = facts['gpu'], facts['comfy']
    if g.get('available') and c.get('available') and c.get('idle') and c.get('recognized_processes_clear') and g['free_mib'] >= required_mib + prefs['headroom_mib']:
        return 'gpu', 'ComfyUI is idle and measured VRAM has sufficient headroom.'
    if prefs['allow_cpu']:
        return 'cpu', 'GPU headroom or ComfyUI process/queue checks did not pass; using CPU.'
    return None, 'GPU admission did not pass and CPU fallback is disabled.'


@contextmanager
def command_lease():
    # A kernel file lock expires on crash; no stale PID cleanup or process killing.
    import msvcrt
    with (data_dir() / 'command-model.lock').open('a+b') as stream:
        if stream.seek(0, 2) == 0:
            stream.write(b'0'); stream.flush()
        stream.seek(0)
        try:
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError as exc:
            raise RuntimeError('Another GPU runtime command is running. Try again when it finishes.') from exc
        try:
            yield
        finally:
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)


