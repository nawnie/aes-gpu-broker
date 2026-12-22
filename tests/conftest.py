"""Shared test setup for the AES GPU Broker.

The tests were written while the broker still lived inside the Qu activity
monitor. This file maps the names they import onto the standalone layout so
the tests themselves stay unchanged apart from the old `monitor` package name.
"""
import importlib.util
import sys
from pathlib import Path

# --- where things live in the standalone project ---------------------------
PROJECT = Path(__file__).resolve().parents[1]
BROKER = PROJECT / 'broker'          # broker service + its comfy_bridge copy
HERMES_PLUGIN = PROJECT / 'hermes'   # the Hermes status middleware

# The broker modules import each other as top-level names (admission, proxy,
# comfy_bridge, gpu_runtime), exactly as they do when the service is launched
# with the broker folder as its working directory.
for entry in (str(BROKER), str(PROJECT / 'clients'), str(Path(__file__).resolve().parent)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

# The Hermes plugin folder is called `hermes` in this project, but the tests
# import it as `hermes_queue_plugin` (its old folder name inside Qu). Load it
# under that name rather than renaming the folder Hermes installs from.
if 'hermes_queue_plugin' not in sys.modules:
    spec = importlib.util.spec_from_file_location(
        'hermes_queue_plugin', HERMES_PLUGIN / '__init__.py')
    module = importlib.util.module_from_spec(spec)
    sys.modules['hermes_queue_plugin'] = module
    spec.loader.exec_module(module)

# These two files test Qu's own installer and Qu's command-model path. Neither
# ships with the broker, so they are not collected here. They are kept in
# tests/_qu_only for reference until Qu grows its own copies.
collect_ignore_glob = ['_qu_only/*']
