import json
import sys
from pathlib import Path
import pytest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from install_beta import install, FILES

pytestmark = pytest.mark.skipif(sys.platform!='win32', reason='Windows installer')

@pytest.fixture
def args(tmp_path,monkeypatch):
    monkeypatch.setenv('LOCALAPPDATA',str(tmp_path))
    (tmp_path/'custom_nodes').mkdir()
    for name in ['main.py','execution.py','llama-server.exe','models.ini']:
        (tmp_path/name).touch()
    return dict(state_dir=tmp_path/'state',comfy_main=tmp_path/'main.py',
                llama_server=tmp_path/'llama-server.exe',model_preset=tmp_path/'models.ini',
                public_port=18080,backend_port=18081)

def test_clean_install(args):
    result = install(**args)
    target = Path(result['extension'])
    assert all((target/name).is_file() for name in FILES)
    state = args['state_dir']
    assert (state/'public.key').read_bytes() != (state/'backend.key').read_bytes()
    assert json.loads((state/'runtime-settings.json').read_text())['comfy_bridge_name']==target.name
    assert json.loads(Path(result['config']).read_text())['host']=='127.0.0.1'
    with pytest.raises(FileExistsError):
        install(**args)

def test_existing_profile(args,tmp_path):
    (tmp_path/'hermes/plugin-data/aes-gpu-queue').mkdir(parents=True)
    with pytest.raises(FileExistsError):
        install(**args)
    assert not args['state_dir'].exists()

def test_duplicate_port(args):
    args['backend_port']=args['public_port']
    with pytest.raises(ValueError):
        install(**args)
    assert not args['state_dir'].exists()


def test_configuration_accepted_by_runtime(args):
    import subprocess
    result = install(**args)
    check = """
import json, sys
from pathlib import Path
import coordinated_service as cs
config=json.loads(Path(sys.argv[1]).read_text())
coordinator,endpoints,ports=cs.service.build_public(config)
cs.validate_legacy_credentials(config,endpoints)
cs.build_owned_controller(config,coordinator,endpoints)
assert ports=={'local':18080}
"""
    subprocess.run([sys.executable,'-B','-c',check,result['config']],
                   cwd=Path(__file__).resolve().parents[1]/'broker',check=True)

def test_registry_folder_is_reused(args, monkeypatch, tmp_path):
    import install_beta
    target = tmp_path / 'custom_nodes' / 'aes-gpu-broker'
    for name in FILES:
        path = target / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'original')
    monkeypatch.setattr(install_beta, 'ROOT', target)
    result = install(**args)
    assert Path(result['extension']) == target
    assert list(target.parent.iterdir()) == [target]
    assert all((target / name).read_bytes() == b'original' for name in FILES)
    settings = json.loads((args['state_dir'] / 'runtime-settings.json').read_text())
    assert settings['comfy_bridge_name'] == target.name


def test_registry_conflict_blocks_zip(args, tmp_path):
    (tmp_path / 'custom_nodes' / 'aes-gpu-broker').mkdir()
    with pytest.raises(FileExistsError):
        install(**args)
    assert not args['state_dir'].exists()


def test_registry_wrong_host(args, tmp_path, monkeypatch):
    import install_beta
    monkeypatch.setattr(install_beta, 'ROOT', tmp_path / 'other' / 'custom_nodes' / 'aes-gpu-broker')
    with pytest.raises(ValueError, match='owns this extension'):
        install(**args)
    assert not args['state_dir'].exists()
