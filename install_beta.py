"""Stage an isolated Windows test installation without starting any services."""
import argparse
import json
import os
from pathlib import Path
import shutil
import sys
from broker.setup_local import prepare

ROOT = Path(__file__).resolve().parent
FILES = ('__init__.py','queue_view.py','reservation.py','secret.py','service.py',
         'shared_order.py','wire.py','web/queue.js','LICENSE')

def install(**params):
    main = Path(params['comfy_main']).resolve(strict=True)
    nodes = main.parent / 'custom_nodes'
    if not nodes.is_dir() or nodes.resolve() != nodes or not nodes.is_relative_to(main.parent):
        raise ValueError('Use a dedicated ComfyUI tree with a local custom_nodes directory.')
    existing = Path(os.environ['LOCALAPPDATA'])/'hermes'/'plugin-data'/'aes-gpu-queue'
    if existing.exists() or existing.is_symlink():
        raise FileExistsError('Existing broker state. Use a clean test account.')
    managed = ROOT.parent == nodes
    if ROOT.parent.name.casefold() == 'custom_nodes' and not managed:
        raise ValueError('Select the ComfyUI installation that owns this extension.')
    target = ROOT if managed else nodes / 'AES_GPU_Broker'
    for sibling in nodes.iterdir():
        if sibling.name.casefold().replace('-', '_') == 'aes_gpu_broker' and sibling != ROOT:
            raise FileExistsError(sibling)
    if any(not (ROOT / name).is_file() for name in FILES):
        raise FileNotFoundError('Incomplete extension package')
    result = prepare(**params)
    state = Path(result['config']).parent
    activity = state / 'runtime-settings.json'
    settings = json.loads(activity.read_text(encoding='utf-8'))
    settings['comfy_bridge_name'] = target.name
    activity.write_text(json.dumps(settings, indent=2), encoding='utf-8')
    if managed:
        return dict(result, extension=str(target))
    # Stage outside custom_nodes on the same volume. Windows rename refuses replacement.
    stage = main.parent / ('.aes-stage-' + os.urandom(8).hex())
    stage.mkdir()
    for name in FILES:
        dst = stage / name
        dst.parent.mkdir(exist_ok=True)
        shutil.copyfile(ROOT / name, dst)
    stage.rename(target)
    return dict(result, extension=str(target))

if __name__ == '__main__':
    if os.name != 'nt' or sys.version_info[:2] != (3,12):
        raise SystemExit('Requires Windows and Python 3.12')
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('state-dir','comfy-main','llama-server','model-preset'):
        parser.add_argument('--'+name, required=True)
    for name, default in [('public-port',18080),('backend-port',18081),('comfy-port',8188)]:
        parser.add_argument('--'+name, type=int, default=default)
    print(json.dumps(install(**vars(parser.parse_args())), indent=2))

