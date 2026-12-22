"""Start one configured broker without console windows or duplicate instances."""
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from admission import AdmissionError, process_lock
from service import build_public, config_digest


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_HEALTH_OPENER=urllib.request.build_opener(urllib.request.ProxyHandler({}),_NoRedirect())


class StartupUncertain(AdmissionError):
    """A launched broker is still alive but did not report healthy in time."""


def healthy(endpoints, ports, digest):
    for name, port in ports.items():
        endpoint=endpoints[name]
        secret = endpoint[3] if len(endpoint)==4 else endpoint[2]
        request = urllib.request.Request(f"http://127.0.0.1:{port}/__hermes_coordination/status",
                                         headers={"Authorization": "Bearer " + secret})
        try:
            with _HEALTH_OPENER.open(request, timeout=.5) as response:
                value = json.load(response)
            if value != {"service": "hermes-coordination", "schema": 1, "runtime": name,
                         "config_digest": digest}:
                return False
        except urllib.error.HTTPError as exc:
            exc.close()
            return False
        except (OSError, ValueError, urllib.error.URLError):
            return False
    return True


def start(config_path: Path, timeout: float = 12):
    config_path = config_path.resolve(strict=True)
    config = json.loads(config_path.read_text(encoding="utf-8-sig"))
    mode=config.get('mode','standalone')
    if mode not in ('standalone','comfy_owned'):
        raise ValueError('Unknown broker mode')
    interpreter=Path(config.get('broker_python',sys.executable))
    if not interpreter.is_absolute() or not interpreter.is_file():
        raise ValueError('Broker Python must be an existing absolute executable')
    coordinator, endpoints, ports = build_public(config)
    digest = config_digest(config)
    startup_lock = coordinator.lock_path.with_name(coordinator.lock_path.name + ".startup")
    with process_lock(startup_lock, timeout):
        if healthy(endpoints, ports, digest):
            return "already running", None
        log_path = coordinator.lock_path.with_name("broker.log")
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with log_path.open("ab", buffering=0) as log:
            program='coordinated_service.py' if mode=='comfy_owned' else 'service.py'
            child = subprocess.Popen([str(interpreter), str(Path(__file__).with_name(program)),
                                      "--config", str(config_path)], stdin=subprocess.DEVNULL,
                                     stdout=log, stderr=subprocess.STDOUT,
                                     creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        try:
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                if child.poll() is not None:
                    raise AdmissionError("broker failed to start; inspect broker.log")
                if healthy(endpoints, ports, digest):
                    return "started", child
                time.sleep(.1)
            raise AdmissionError("broker startup did not become healthy")
        except BaseException as exc:
            if mode=='comfy_owned' and child.poll() is None:
                raise StartupUncertain(f'coordinated startup outcome is uncertain; process {child.pid} remains running; inspect broker.log') from exc
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=5)
            raise


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: broker_launcher.py CONFIG")
    status, child = start(Path(sys.argv[1]),timeout=120)
    print(json.dumps({"status": status, "pid": child.pid if child else None}))
