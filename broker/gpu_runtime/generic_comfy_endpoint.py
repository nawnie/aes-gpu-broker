"""Discover one configured local ComfyUI server without a machine-specific launcher."""
from pathlib import Path
import socket
from urllib.parse import urlsplit

import psutil
from gpu_runtime.settings import settings


def listener_rows(family,port):
    from backend_identity import listener_rows as query
    return query(family,port)


def discover_origin(main):
    """Work out the port of the one running ComfyUI started from `main`.

    Comfy Desktop does not always use the same port (8188 on some launches,
    8189 on others), so a fixed port in the settings file goes stale. Each
    server states its own port on its command line (`--port N`, 8188 when
    absent). Every process started from the configured main.py must agree on
    one port; the caller then proves which process really listens there.
    """
    ports=set()
    for process in psutil.process_iter(['name']):
        if (process.info.get('name') or '').casefold() not in ('python.exe','pythonw.exe'):continue
        try:
            args=process.cmdline()
            uses_main=False
            for arg in args:
                candidate=Path(arg)
                if candidate.name.casefold()!='main.py':continue
                if not candidate.is_absolute():candidate=Path(process.cwd())/candidate
                if candidate.resolve()==main:uses_main=True;break
            if not uses_main:continue
            if args.count('--port')>1:raise RuntimeError('ComfyUI port is ambiguous')
            port=int(args[args.index('--port')+1]) if '--port' in args else 8188
        except (psutil.NoSuchProcess,psutil.AccessDenied,psutil.ZombieProcess):continue
        if not 1<=port<=65535:raise ValueError('Invalid ComfyUI port')
        ports.add(port)
    if len(ports)!=1:raise RuntimeError('No single running ComfyUI server was found')
    return f'http://127.0.0.1:{ports.pop()}'


def endpoint():
    try:
        config=settings()
        main=Path(config['comfy_main'])
        if not main.is_absolute() or main.name.casefold()!='main.py':raise ValueError('Invalid ComfyUI main path')
        main=main.resolve(strict=True)
        if not (main.parent/'execution.py').is_file() or not (main.parent/'server.py').is_file():
            raise ValueError('ComfyUI source files are unavailable')
        # "auto" follows whichever port the configured ComfyUI is using right now;
        # a full URL still pins one port for setups that want it fixed.
        origin=config['comfy_origin']
        if origin=='auto':origin=discover_origin(main)
        parts=urlsplit(origin)
        if (parts.scheme!='http' or parts.hostname!='127.0.0.1' or not parts.port or parts.username
                or parts.password or parts.path not in ('','/') or parts.query or parts.fragment):
            raise ValueError('ComfyUI origin must be IPv4 loopback')
        rows=listener_rows(socket.AF_INET,parts.port)
        loopback=[pid for address,pid in rows if address=='127.0.0.1']
        if len(loopback)!=1 or any(pid!=loopback[0] for _,pid in rows) or listener_rows(socket.AF_INET6,parts.port):
            raise RuntimeError('ComfyUI listener is ambiguous')
        pid=loopback[0];process=psutil.Process(pid);created=process.create_time()
        if Path(process.exe()).name.casefold() not in ('python.exe','pythonw.exe'):
            raise RuntimeError('ComfyUI listener executable is unexpected')
        args=process.cmdline()
        if '--disable-all-custom-nodes' in args:
            bridge_name=config.get('comfy_bridge_name','AES_Hermes_Resource_Broker')
            if not isinstance(bridge_name,str) or not bridge_name or args.count('--whitelist-custom-nodes')!=1:
                raise RuntimeError('ComfyUI custom nodes are disabled')
            start=args.index('--whitelist-custom-nodes')+1
            whitelist=[]
            for value in args[start:]:
                if value.startswith('--'):break
                whitelist.append(value)
            if bridge_name not in whitelist:raise RuntimeError('The resource bridge is not whitelisted')
        def is_main(arg):
            candidate=Path(arg)
            if candidate.name.casefold()!='main.py':return False
            if not candidate.is_absolute():candidate=Path(process.cwd())/candidate
            return candidate.resolve()==main
        if not any(is_main(arg) for arg in args):raise RuntimeError('ComfyUI listener does not use the configured installation')
        if (not process.is_running() or psutil.Process(pid).create_time()!=created
                or listener_rows(socket.AF_INET,parts.port)!=rows or listener_rows(socket.AF_INET6,parts.port)):
            raise RuntimeError('ComfyUI listener changed')
        return {'origin':f'http://127.0.0.1:{parts.port}','port':parts.port,'pid':pid,
                'live':True,'listener_verified':True,'listener_pids':[pid]}
    except (ImportError,KeyError,OSError,ValueError,RuntimeError,psutil.Error):
        return {'origin':None,'port':None,'pid':None,'live':False,'listener_verified':False,'listener_pids':[]}
