"""Call the currently configured Shawn Core stdio adapter for exact port checks."""
from __future__ import annotations

import json
import os
import subprocess
import tomllib
from pathlib import Path


def validate_ports(codex_config: Path, requests: list[tuple[str, int, str | None]]) -> None:
    config = tomllib.loads(codex_config.read_text(encoding="utf-8-sig"))
    entry = config["mcp_servers"]["shawn-core"]
    if entry.get("enabled", True) is False:
        raise RuntimeError("Shawn Core is disabled")
    command = entry.get("command")
    args = entry.get("args", [])
    if not isinstance(command, str) or not command or not isinstance(args, list) or not all(isinstance(a, str) for a in args):
        raise RuntimeError("invalid Shawn Core registration")
    env = os.environ.copy()
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV"):
        env.pop(key, None)
    configured_env = entry.get("env", {})
    if not isinstance(configured_env, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in configured_env.items()):
        raise RuntimeError("invalid Shawn Core environment")
    env.update(configured_env)
    messages = [{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}]
    for index, (name, port, reservation) in enumerate(requests, start=2):
        if not isinstance(name, str) or not name or type(port) is not int or not 1024 <= port <= 65535:
            raise ValueError("invalid port validation request")
        arguments = {"service_name": name, "preferred_port": port, "range_start": port,
                     "range_end": port, "bind": "loopback"}
        if reservation:
            arguments["reservation_name"] = reservation
        messages.append({"jsonrpc": "2.0", "id": index, "method": "tools/call",
                         "params": {"name": "shawn_core_port_validate", "arguments": arguments}})
    data = "".join(json.dumps(message, separators=(",", ":")) + "\n" for message in messages)
    flags = 0 if Path(command).name.lower() == "pythonw.exe" else getattr(subprocess, "CREATE_NO_WINDOW", 0)
    try:
        process = subprocess.run([command, *args], input=data, capture_output=True, text=True,
                                 encoding="utf-8", env=env, cwd=entry.get("cwd"),
                                 timeout=30, creationflags=flags)
        if process.returncode:
            raise RuntimeError("Shawn Core port validation process failed")
        replies = {item.get("id"): item for item in (json.loads(line) for line in process.stdout.splitlines())
                   if isinstance(item, dict)}
        if not isinstance(replies.get(1, {}).get("result", {}).get("serverInfo"), dict):
            raise RuntimeError("Shawn Core initialization failed")
        for index, (_, port, _) in enumerate(requests, start=2):
            reply = replies.get(index, {}).get("result", {})
            data = reply.get("structuredContent", {}) if isinstance(reply, dict) else {}
            if (reply.get("isError") is not False or data.get("schema") != "shawn-core.port-validation.v1"
                    or data.get("assigned_port") != port or data.get("bind") != "loopback"):
                raise RuntimeError(f"Shawn Core rejected port {port}")
    except (OSError, ValueError, subprocess.SubprocessError, KeyError, TypeError) as exc:
        raise RuntimeError("Shawn Core port validation unavailable") from exc
