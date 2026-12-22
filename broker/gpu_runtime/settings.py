import json
import os
import threading
import tempfile
from contextlib import contextmanager
from pathlib import Path

PACKAGE = Path(__file__).resolve().parents[1]
LOCK = threading.RLock()


def settings():
    override = os.environ.get('AES_GPU_SETTINGS_PATH')
    path = Path(override) if override else PACKAGE / 'local.json'
    if override and not path.is_absolute():
        raise ValueError('AES GPU settings path must be absolute')
    return json.loads(path.read_text(encoding='utf-8'))


def data_dir():
    path = Path(settings()['data_dir'])
    path.mkdir(parents=True, exist_ok=True)
    return path


DEFAULTS = {'device': 'auto', 'allow_cpu': True, 'release_idle_comfy': False,
            'headroom_mib': 2048, 'command_model': True}


@contextmanager
def settings_lock(path):
    # A kernel lock covers independent profile/backend processes as well as threads.
    with path.open('a+b') as stream:
        if stream.seek(0,2)==0:
            stream.write(b'0');stream.flush()
        stream.seek(0)
        if os.name=='nt':
            import msvcrt
            msvcrt.locking(stream.fileno(),msvcrt.LK_LOCK,1)
        else:
            import fcntl
            fcntl.flock(stream,fcntl.LOCK_EX)
        try:
            yield
        finally:
            stream.seek(0)
            if os.name=='nt':msvcrt.locking(stream.fileno(),msvcrt.LK_UNLCK,1)
            else:fcntl.flock(stream,fcntl.LOCK_UN)


def preferences(changes=None):
    with LOCK:
        path = data_dir() / 'preferences.json'
        with settings_lock(path.with_suffix('.lock')):
            return _preferences_locked(path,changes)


def _preferences_locked(path,changes):
    result = dict(DEFAULTS)
    if path.exists():
        result.update(json.loads(path.read_text(encoding='utf-8')))
    if changes is not None:
        if not isinstance(changes, dict) or set(changes) - set(DEFAULTS):
            raise ValueError('Unknown setting')
        for k, v in changes.items():
            if k == 'device' and v not in ('auto', 'cpu'):
                raise ValueError('Device must be auto or cpu')
            if k in ('allow_cpu', 'release_idle_comfy', 'command_model') and type(v) is not bool:
                raise ValueError('Expected a true/false setting')
            if k == 'headroom_mib' and (type(v) is not int or not 1024 <= v <= 8192):
                raise ValueError('Headroom must be 1024–8192 MiB')
        result.update(changes)
        with tempfile.NamedTemporaryFile('w',encoding='utf-8',dir=path.parent,prefix='preferences-',suffix='.tmp',delete=False) as stream:
            temp=Path(stream.name)
            stream.write(json.dumps(result,indent=2))
        try:
            os.replace(temp, path)
        finally:
            if temp.exists(): temp.unlink()
    return result
