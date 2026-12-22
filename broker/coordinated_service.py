"""Launch owned llama routers behind the ComfyUI-aware AES GPU broker.

The supplied configuration is local and trusted. It names existing model
presets and private/public key files; this program does not create or change
them and never adopts an already-running backend.
"""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import socket
import sys
from urllib.parse import urlsplit

from admission import AdmissionError, process_lock
from backend_identity import verify_owned_backend
from generation_fence import GenerationFence
from runtime_lifecycle import FencedRuntimeController
import service


def validate_local_ports(_core, entries):
    """Probe all public IPv4 loopback ports; the service later binds exclusively."""
    if _core is not None:raise ValueError('Local port validation does not use a Core configuration')
    ports=[entry[1] for entry in entries]
    if len(ports)!=len(set(ports)) or any(type(port) is not int or not 1<=port<=65535 for port in ports):
        raise ValueError('Public ports must be unique and valid')
    with ExitStack() as stack:
        for port in ports:
            listener=stack.enter_context(socket.socket(socket.AF_INET,socket.SOCK_STREAM))
            if hasattr(socket,'SO_EXCLUSIVEADDRUSE'):
                listener.setsockopt(socket.SOL_SOCKET,socket.SO_EXCLUSIVEADDRUSE,1)
            listener.bind(('127.0.0.1',port))


def _exact_argument(command,flag,expected):
    return (command.count(flag)==1 and command.index(flag)+1<len(command)
            and command[command.index(flag)+1]==expected)


def validate_legacy_credentials(config, endpoints):
    """Reject a broker key still accepted by a configured legacy server."""
    public={endpoint[3] for endpoint in endpoints.values()}
    for row in config['runtimes']:
        legacy=row.get('legacy_key_file')
        if legacy is None:continue
        path=Path(legacy)
        if not path.is_absolute() or not path.is_file():raise ValueError('Legacy key file must be an existing absolute file')
        value=path.read_text(encoding='utf-8-sig').strip()
        if not value:raise ValueError('Legacy credential is empty')
        if value in public:
            raise ValueError('Broker public credential must differ from the legacy server credential')


def build_owned_controller(config, coordinator, endpoints):
    common=Path(config['owner_admission_lock'])
    if not common.is_absolute():raise ValueError('Owner admission lock must be absolute')
    coordinator_lock=Path(config['lock_file'])
    used_paths={common.resolve(),coordinator_lock.resolve()}
    if len(used_paths)!=2:raise ValueError('Coordinator and owner admission locks must differ')
    specs={}
    for row in config['runtimes']:
        name=row['name'];launch=row.get('launch')
        if row.get('kind')!='llama' or not isinstance(launch,dict):
            raise ValueError('Each managed runtime must specify a llama launch')
        command=launch.get('command')
        if not isinstance(command,list) or not command or not all(isinstance(x,str) and x for x in command):
            raise ValueError('Runtime command must be a nonempty argument list')
        executable=Path(command[0]);cwd=Path(launch.get('cwd',''))
        if not executable.is_absolute() or not executable.is_file() or not cwd.is_absolute() or not cwd.is_dir():
            raise ValueError('Runtime executable and working directory must exist')
        backend_port=urlsplit(row['base_url']).port
        if (not _exact_argument(command,'--host','127.0.0.1')
                or not _exact_argument(command,'--port',str(backend_port))
                or not _exact_argument(command,'--api-key-file',row['key_file'])
                or '--api-key' in command or '--metrics' not in command or '--slots' not in command):
            raise ValueError('Runtime launch arguments do not match its private authenticated endpoint')
        owner_lock=Path(launch['owner_lock']);state=Path(launch['state_file'])
        if not owner_lock.is_absolute() or not state.is_absolute():raise ValueError('Owner paths must be absolute')
        owned_paths={owner_lock.resolve(),state.resolve()}
        if len(owned_paths)!=2 or used_paths.intersection(owned_paths):raise ValueError('Owner paths must be unique')
        used_paths.update(owned_paths)
        fence=GenerationFence(owner_lock,state,common)
        prefixes=launch.get('path_prefixes',[])
        if not isinstance(prefixes,list) or any(not isinstance(p,str) or not Path(p).is_absolute() or not Path(p).is_dir() for p in prefixes):
            raise ValueError('Runtime path prefixes must be existing absolute directories')
        env=os.environ.copy()
        if prefixes:env['PATH']=os.pathsep.join([*prefixes,env.get('PATH','')])
        runtime=coordinator.runtimes[name]
        def empty(runtime=runtime):
            snap=runtime.snapshot();return not snap.busy and not snap.residents
        backend_key,public_key=endpoints[name][2:4]
        def verify(job,state,port=backend_port,executable=executable,backend_key=backend_key,public_key=public_key):
            return verify_owned_backend(job,port,executable,backend_key,public_key)
        specs[name]={'fence':fence,'command':command,'ready':empty,'runtime_empty':empty,
                     'verify_backend':verify,'timeout':launch.get('timeout',30),'env':env,'cwd':str(cwd)}
    return FencedRuntimeController(specs)


def run(config):
    # runtime_settings_file is the current key; activity_settings_file is the old Qu-era name, still accepted
    settings_file=config.get('runtime_settings_file',config.get('activity_settings_file'))
    previous=os.environ.get('AES_GPU_SETTINGS_PATH')
    try:
        if settings_file is not None:
            settings_file=Path(settings_file)
            if not settings_file.is_absolute() or not settings_file.is_file():
                raise ValueError('Runtime settings must name an existing absolute file')
            os.environ['AES_GPU_SETTINGS_PATH']=str(settings_file.resolve(strict=True))
        return _run(config)
    finally:
        if previous is None:os.environ.pop('AES_GPU_SETTINGS_PATH',None)
        else:os.environ['AES_GPU_SETTINGS_PATH']=previous


def _run(config):
    if config.get("no_eviction") is not None:
        raise ValueError("no_eviction is not supported by the ComfyUI coordinated service")
    bridge_source=Path(config['bridge_source'])
    if not bridge_source.is_absolute() or not (bridge_source/'comfy_bridge'/'proxy_adapter.py').is_file():
        raise ValueError('Bridge source must name an installed broker package')
    sys.path.insert(0,str(bridge_source))
    from comfy_bridge.capacity import ExclusiveCapacity
    from comfy_bridge.proxy_adapter import serve_owned_coordinated
    from gpu_runtime import resources
    coordinator,endpoints,ports=service.build_public(config)
    if any(len(endpoint)!=4 for endpoint in endpoints.values()):
        raise ValueError('Public and private backend credentials are required')
    if {endpoint[2] for endpoint in endpoints.values()} & {endpoint[3] for endpoint in endpoints.values()}:
        raise ValueError('Public credentials must differ from all backend credentials')
    validate_legacy_credentials(config,endpoints)
    controller=build_owned_controller(config,coordinator,endpoints)
    def measure():
        gpu=resources.gpu()
        return gpu.get('free_mib') if gpu.get('available') else None
    policy=ExclusiveCapacity(measure,minimum_free_mib=config.get('minimum_free_mib',512))
    def client_factory():return resources.reservation_client(resources.snapshot(force=True),purpose='broker')
    bridge_status=client_factory().action('status')
    if bridge_status.get('worker')!='running' or bridge_status.get('state') not in ('free','reserved'):
        raise RuntimeError('ComfyUI bridge is unavailable or requires recovery')
    def boundary():
        with controller.owner_fence():return controller.verify_backends_under_fence()
    if config.get('core_config_file') is None:
        validate_ports=validate_local_ports
    else:
        from core_port_client import validate_ports
    core_value=config.get('core_config_file')
    core=Path(core_value) if core_value is not None else None
    if core is not None and not core.is_absolute():raise ValueError('Core registration path must be absolute')
    reservations={row['name']:row.get('public_reservation') for row in config['runtimes']}
    validate_ports(core,[(f'Hermes coordination {name}',port,reservations[name]) for name,port in ports.items()])
    started=[]
    try:
        for name in sorted(controller.runtime_names):
            controller.start(name);started.append(name)
        return serve_owned_coordinated(config,runtime_controller=controller,owner_service=service,
            process_lock=process_lock,validate_ports=validate_ports,client_factory=client_factory,
            ensure_capacity=policy,verify_proxy_boundary=boundary,admission_error=AdmissionError)
    finally:
        for name in reversed(started):
            try:controller.stop(name)
            except Exception as exc:
                print('Owned runtime cleanup requires recovery: '+type(exc).__name__,file=sys.stderr)


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--config',required=True)
    args=parser.parse_args();path=Path(args.config).resolve(strict=True)
    config=json.loads(path.read_text(encoding='utf-8-sig'))
    run(config)


if __name__=='__main__':main()
