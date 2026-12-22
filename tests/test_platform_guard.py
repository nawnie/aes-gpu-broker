import runpy
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize('entry', ['__init__.py', 'broker/comfy_bridge/node_entry.py'])
def test_unsupported_host_is_inert(entry, monkeypatch):
    monkeypatch.setattr(sys, 'platform', 'linux')
    monkeypatch.delenv('LOCALAPPDATA', raising=False)
    module = runpy.run_path(str(Path(__file__).resolve().parents[1] / entry))
    assert module['BRIDGE'] is None
    assert 'WEB_DIRECTORY' not in module
