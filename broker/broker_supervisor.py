"""Keep the configured broker available without adopting foreign processes.

The supervisor is opt-in and uses its own process lock. A failed, exited
startup can be retried; a still-running startup with an uncertain outcome
requires manual inspection and is never retried automatically.
"""
import argparse
import json
import sys
import time
from pathlib import Path

from admission import AdmissionError, process_lock
from broker_launcher import StartupUncertain, start
from service import build_public


def supervise(config_path, interval=15, *, sleep=time.sleep, launch=start):
    config_path = Path(config_path).resolve(strict=True)
    config = json.loads(config_path.read_text(encoding="utf-8-sig"))
    if config.get("mode") != "comfy_owned":
        raise ValueError("Supervisor requires comfy_owned mode")
    if interval < 1:
        raise ValueError("Retry interval must be at least one second")
    coordinator, _, _ = build_public(config)
    lock = coordinator.lock_path.with_name(coordinator.lock_path.name + ".supervisor")
    with process_lock(lock, 0):
        last_error = None
        while True:
            try:
                status, _ = launch(config_path, timeout=120)
                if last_error is not None:
                    print("AES GPU broker " + status, flush=True)
                    last_error = None
            except StartupUncertain:
                print("Broker startup is uncertain; manual inspection required", file=sys.stderr, flush=True)
                raise
            except AdmissionError as exc:
                # start() only reports this after the child exited, except for
                # StartupUncertain which is handled separately above.
                message = str(exc)
                if message != last_error:
                    print("Broker unavailable: " + message, file=sys.stderr, flush=True)
                    last_error = message
            sleep(interval)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    args = parser.parse_args()
    supervise(args.config)


if __name__ == "__main__":
    main()
