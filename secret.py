"""Windows-user protected secret shared by the two same-user local runtimes."""
import os
import secrets
import tempfile
from pathlib import Path


def load_or_create(path):
    import win32crypt
    path=Path(path)
    path.parent.mkdir(parents=True,exist_ok=True)
    if not path.exists():
        encrypted=win32crypt.CryptProtectData(secrets.token_hex(32).encode(),'Shawn resource bridge',None,None,None,0)
        with tempfile.NamedTemporaryFile('wb',dir=path.parent,prefix='resource-key-',delete=False) as stream:
            temp=Path(stream.name)
            stream.write(encrypted);stream.flush();os.fsync(stream.fileno())
        try:
            try:os.link(temp,path)
            except FileExistsError:pass
        finally:
            temp.unlink()
    _,raw=win32crypt.CryptUnprotectData(path.read_bytes(),None,None,None,0)
    secret=raw.decode('ascii')
    if len(secret)!=64 or any(c not in '0123456789abcdef' for c in secret):
        raise ValueError('Invalid protected bridge secret')
    return secret
