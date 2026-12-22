"""Prepare a private, one-router AES broker configuration on Windows.

This creates configuration and credentials only. It does not change Hermes,
launch a model, or enable a startup service.
"""
import argparse
import json
import os
from pathlib import Path
import secrets
import sys


def _private_directory(path):
    import ntsecuritycon
    import pywintypes
    import win32api
    import win32con
    import win32file
    import win32security

    token = win32security.OpenProcessToken(win32api.GetCurrentProcess(), win32con.TOKEN_QUERY)
    user = win32security.GetTokenInformation(token, win32security.TokenUser)[0]
    system = win32security.CreateWellKnownSid(win32security.WinLocalSystemSid, None)
    admins = win32security.CreateWellKnownSid(win32security.WinBuiltinAdministratorsSid, None)
    acl = win32security.ACL()
    flags = win32security.OBJECT_INHERIT_ACE | win32security.CONTAINER_INHERIT_ACE
    for sid in (user, system, admins):
        acl.AddAccessAllowedAceEx(win32security.ACL_REVISION, flags, ntsecuritycon.FILE_ALL_ACCESS, sid)
    descriptor = win32security.SECURITY_DESCRIPTOR()
    descriptor.SetSecurityDescriptorDacl(1, acl, 0)
    descriptor.SetSecurityDescriptorControl(win32security.SE_DACL_PROTECTED, win32security.SE_DACL_PROTECTED)
    attributes = pywintypes.SECURITY_ATTRIBUTES()
    attributes.SECURITY_DESCRIPTOR = descriptor
    win32file.CreateDirectory(str(path), attributes)


def _existing_file(value, label):
    path = Path(value)
    if not path.is_absolute() or not path.is_file():
        raise ValueError(label + ' must be an existing absolute file')
    return path.resolve(strict=True)


def prepare(*, state_dir, comfy_main, llama_server, model_preset, public_port, backend_port,
            comfy_port=8188, python=None):
    if os.name != 'nt':
        raise RuntimeError('This candidate currently supports Windows only')
    ports = (public_port, backend_port, comfy_port)
    if any(type(port) is not int or not 1 <= port <= 65535 for port in ports) or len(set(ports)) != 3:
        raise ValueError('ComfyUI, public, and backend ports must be distinct valid ports')
    state_dir = Path(state_dir)
    if (not state_dir.is_absolute() or not state_dir.parent.is_dir() or state_dir.exists()
            or state_dir.is_symlink() or state_dir.parent.resolve(strict=True) != state_dir.parent.absolute()):
        raise ValueError('State directory must be a new absolute path with an existing non-reparse parent')
    main = _existing_file(comfy_main, 'ComfyUI main.py')
    if main.name.casefold() != 'main.py' or not (main.parent / 'execution.py').is_file():
        raise ValueError('Select the ComfyUI main.py')
    binary = _existing_file(llama_server, 'llama-server')
    preset = _existing_file(model_preset, 'llama model preset')
    interpreter = _existing_file(python or sys.executable, 'Python')
    package = Path(__file__).resolve().parent
    if not (package / 'fenced_owner.py').is_file():
        raise RuntimeError('Broker runtime package is incomplete')
    local = Path(os.environ['LOCALAPPDATA'])
    if not local.is_absolute():
        raise ValueError('LOCALAPPDATA must be absolute')

    _private_directory(state_dir)
    # These files are never silently replaced. If setup fails, preserve the
    # new directory and its contents for the user to inspect.
    backend_key = state_dir / 'backend.key'
    public_key = state_dir / 'public.key'
    for key in (backend_key, public_key):
        with key.open('x', encoding='ascii') as out:
            out.write(secrets.token_hex(32))
    activity = state_dir / 'runtime-settings.json'
    activity_data = {'comfy_origin': f'http://127.0.0.1:{comfy_port}', 'comfy_main': str(main),
                     'comfy_adapter': str(package / 'gpu_runtime' / 'generic_comfy_endpoint.py'),
                     'comfy_bridge_name': package.parent.name,
                     'data_dir': str(local / 'hermes' / 'plugin-data' / 'aes-gpu-queue')}
    with activity.open('x', encoding='utf-8') as out:
        json.dump(activity_data, out, indent=2)
    command = [str(binary), '--host', '127.0.0.1', '--port', str(backend_port),
               '--models-preset', str(preset), '--models-max', '1', '--models-autoload',
               '--metrics', '--slots', '--api-key-file', str(backend_key), '--no-ui']
    config = {'host': '127.0.0.1', 'mode': 'comfy_owned', 'bridge_source': str(package),
              'broker_python': str(interpreter), 'runtime_settings_file': str(activity),
              'lock_file': str(state_dir / 'broker.lock'), 'owner_admission_lock': str(state_dir / 'admission.lock'),
              'minimum_free_mib': 512, 'runtimes': [
                  {'name': 'local', 'kind': 'llama', 'public_port': public_port,
                   'base_url': f'http://127.0.0.1:{backend_port}', 'key_file': str(backend_key),
                   'public_key_file': str(public_key), 'launch': {
                       'command': command, 'cwd': str(binary.parent), 'owner_lock': str(state_dir / 'owner.lock'),
                       'state_file': str(state_dir / 'owner.json'), 'timeout': 30, 'path_prefixes': []}}]}
    path = state_dir / 'coordination.json'
    with path.open('x', encoding='utf-8') as out:
        json.dump(config, out, indent=2)
    return {'config': str(path), 'public_key_file': str(public_key),
            'broker_url': f'http://127.0.0.1:{public_port}/v1'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('state-dir', 'comfy-main', 'llama-server', 'model-preset'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--public-port', type=int, required=True)
    parser.add_argument('--backend-port', type=int, required=True)
    parser.add_argument('--comfy-port', type=int, default=8188)
    parser.add_argument('--python')
    print(json.dumps(prepare(**vars(parser.parse_args())), indent=2))


if __name__ == '__main__':
    main()
