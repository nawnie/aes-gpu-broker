"""How the broker recognises the one live ComfyUI server.

These cover the three things that stopped the broker from starting against
the real Comfy Desktop: its venv launcher stub looked like a second server,
system processes we may not read made the inventory "incomplete", and the
port in the settings file went stale when Desktop picked another one.
No real process, GPU or ComfyUI is touched; everything is a stand-in.
"""
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import psutil

from gpu_runtime import generic_comfy_endpoint, resources


class FakeProcess:
    """Just enough of psutil.Process for the inventory code."""
    def __init__(self, pid, name, args=None, *, exe='', ppid=0, created=1.0, cwd='C:\\', denied=False):
        self.pid = pid
        self.info = {'pid': pid, 'name': name}
        self._args, self._exe, self._ppid, self._created, self._cwd = args or [], exe, ppid, created, cwd
        self._denied = denied

    def cmdline(self):
        if self._denied:
            raise psutil.AccessDenied(self.pid)
        return list(self._args)

    def exe(self): return self._exe
    def ppid(self): return self._ppid
    def create_time(self): return self._created
    def cwd(self): return self._cwd


class InventoryTests(unittest.TestCase):
    # --- processes we are not allowed to inspect -----------------------------
    def inventory(self, processes, gpu_pids):
        with patch.object(psutil, 'process_iter', return_value=processes), \
                patch.object(resources, 'gpu_process_ids', return_value=gpu_pids):
            return resources.comfy_processes({100})

    def test_unreadable_python_off_the_gpu_does_not_block(self):
        service = FakeProcess(9652, 'python.exe', denied=True)
        self.assertEqual(self.inventory([service], frozenset({100})),
                         {'other_processes': [], 'complete': True})

    def test_unreadable_python_on_the_gpu_keeps_inventory_incomplete(self):
        service = FakeProcess(9652, 'python.exe', denied=True)
        self.assertFalse(self.inventory([service], frozenset({100, 9652}))['complete'])

    def test_unreadable_python_stays_blocking_when_gpu_list_is_unknown(self):
        service = FakeProcess(9652, 'python.exe', denied=True)
        self.assertFalse(self.inventory([service], None)['complete'])

    def test_nameless_system_process_off_the_gpu_does_not_block(self):
        self.assertTrue(self.inventory([FakeProcess(288, '')], frozenset({100}))['complete'])

    def test_nameless_process_on_the_gpu_keeps_inventory_incomplete(self):
        self.assertFalse(self.inventory([FakeProcess(288, '')], frozenset({288}))['complete'])

    def test_gpu_list_is_not_queried_when_everything_is_readable(self):
        with patch.object(psutil, 'process_iter', return_value=[FakeProcess(5, 'notepad.exe')]), \
                patch.object(resources, 'gpu_process_ids', side_effect=AssertionError('not needed')):
            self.assertTrue(resources.comfy_processes({100})['complete'])

    # --- the venv launcher stub ----------------------------------------------
    def test_second_real_comfyui_is_still_reported(self):
        with tempfile.TemporaryDirectory() as root:
            other = Path(root) / 'ComfyUI'
            other.mkdir()
            for name in ('main.py', 'execution.py', 'server.py'):
                (other / name).write_text('')
            rival = FakeProcess(200, 'python.exe', ['python', str(other / 'main.py')], exe=str(Path(root) / 'python.exe'))
            self.assertEqual(self.inventory([rival], frozenset())['other_processes'], [200])

    def launcher_case(self, *, home, parent_pid, child_created=2.0):
        """A venv whose pyvenv.cfg names `home`, a launcher in it, and server pid 100."""
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            base = root / 'base'
            base.mkdir()
            scripts = root / 'venv' / 'Scripts'
            scripts.mkdir(parents=True)
            (root / 'venv' / 'pyvenv.cfg').write_text(f'home = {root / home}\nversion_info = 3.12.10\n')
            launcher = FakeProcess(40364, 'python.exe', exe=str(scripts / 'python.exe'), created=1.0)
            server = FakeProcess(100, 'python.exe', exe=str(base / 'python.exe'), ppid=parent_pid, created=child_created)
            with patch.object(psutil, 'Process', return_value=server):
                return resources._venv_launcher_of(launcher, {100})

    def test_launcher_stub_of_the_owned_server_is_recognised(self):
        self.assertTrue(self.launcher_case(home='base', parent_pid=40364))

    def test_same_venv_but_not_the_parent_is_not_a_launcher(self):
        self.assertFalse(self.launcher_case(home='base', parent_pid=1))

    def test_parent_from_a_different_interpreter_is_not_a_launcher(self):
        self.assertFalse(self.launcher_case(home='elsewhere', parent_pid=40364))

    def test_parent_younger_than_the_server_is_not_a_launcher(self):
        # A reused PID could make an unrelated newer process look like the parent.
        self.assertFalse(self.launcher_case(home='base', parent_pid=40364, child_created=0.5))

    def test_process_outside_any_venv_is_not_a_launcher(self):
        with tempfile.TemporaryDirectory() as root:
            plain = FakeProcess(7, 'python.exe', exe=str(Path(root) / 'bin' / 'python.exe'))
            self.assertFalse(resources._venv_launcher_of(plain, {100}))


class PortDiscoveryTests(unittest.TestCase):
    def discover(self, command_lines):
        with tempfile.TemporaryDirectory() as root:
            main = (Path(root) / 'ComfyUI' / 'main.py')
            main.parent.mkdir()
            main.write_text('')
            main = main.resolve()
            processes = [FakeProcess(index + 1, 'python.exe', [part.replace('MAIN', str(main)) for part in line], cwd=root)
                         for index, line in enumerate(command_lines)]
            with patch.object(psutil, 'process_iter', return_value=processes):
                return generic_comfy_endpoint.discover_origin(main)

    def test_port_is_read_from_the_server_command_line(self):
        self.assertEqual(self.discover([['python', 'MAIN', '--port', '8189']]), 'http://127.0.0.1:8189')

    def test_default_port_applies_when_none_is_given(self):
        self.assertEqual(self.discover([['python', 'MAIN']]), 'http://127.0.0.1:8188')

    def test_launcher_and_server_sharing_one_command_line_agree(self):
        line = ['python', 'ComfyUI\\main.py', '--port', '8189']
        self.assertEqual(self.discover([line, line]), 'http://127.0.0.1:8189')

    def test_two_servers_on_different_ports_are_refused(self):
        with self.assertRaises(RuntimeError):
            self.discover([['python', 'MAIN', '--port', '8188'], ['python', 'MAIN', '--port', '8189']])

    def test_no_running_server_is_refused(self):
        with self.assertRaises(RuntimeError):
            self.discover([['python', 'something_else.py']])

    def test_other_installations_are_ignored(self):
        self.assertEqual(self.discover([['python', 'C:\\other\\main.py', '--port', '9000'],
                                        ['python', 'MAIN', '--port', '8189']]), 'http://127.0.0.1:8189')


if __name__ == '__main__':
    unittest.main()
