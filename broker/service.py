"""Standalone candidate broker. Configuration and lifecycle are supplied by the owner."""
from __future__ import annotations

import argparse
import hashlib
import json
import socket
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from admission import Coordinator, process_lock
from adapters import HttpTransport, LlamaRuntime, StrataRuntime
from proxy import handler_class


class ExclusiveLoopbackServer(ThreadingHTTPServer):
    allow_reuse_address = False

    def server_bind(self):
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


def build(config):
    if config.get("host") != "127.0.0.1":
        raise ValueError("broker must bind to IPv4 loopback")
    port = config.get("port")
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("a validated broker port is required")
    lock = Path(config["lock_file"])
    if not lock.is_absolute():
        raise ValueError("lock file must be absolute")
    rows = config.get("runtimes")
    if not isinstance(rows, list) or not rows:
        raise ValueError("runtime configuration is required")
    runtimes, endpoints = [], {}
    for row in rows:
        name, kind, base, keyfile = (row.get(k) for k in ("name", "kind", "base_url", "key_file"))
        if (not isinstance(name, str) or not name or not name.isascii()
                or not name.replace("-", "").replace("_", "").isalnum() or name in endpoints):
            raise ValueError("invalid or duplicate runtime name")
        if kind not in ("llama", "strata"):
            raise ValueError("unknown runtime kind")
        parsed = urlsplit(base)
        if (parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or not parsed.port
                or parsed.path or parsed.query or parsed.fragment or parsed.username or parsed.password):
            raise ValueError("backends must be direct IPv4 loopback origins")
        if parsed.port == port:
            raise ValueError("broker cannot forward to itself")
        keypath = Path(keyfile)
        if not keypath.is_absolute():
            raise ValueError("key file must be absolute")
        secret = keypath.read_text(encoding="utf-8-sig").strip()
        if not secret or "\n" in secret or "\r" in secret:
            raise ValueError("invalid runtime secret")
        transport = HttpTransport(base, secret)
        runtime = LlamaRuntime(name, transport) if kind == "llama" else StrataRuntime(name, transport)
        runtimes.append(runtime)
        public_keyfile=row.get('public_key_file')
        if public_keyfile is None:
            endpoints[name] = (name, base, secret)
        else:
            public_path=Path(public_keyfile)
            if not public_path.is_absolute():raise ValueError('public key file must be absolute')
            public_secret=public_path.read_text(encoding='utf-8-sig').strip()
            if not public_secret or '\n' in public_secret or '\r' in public_secret:
                raise ValueError('invalid public runtime secret')
            if public_secret == secret:raise ValueError('public and backend keys must differ')
            endpoints[name] = (name, base, secret, public_secret)
    # Owner receipts do not prove that model workers spawned after the receipt
    # have exited.  Do not let configuration enable same-boot recovery until a
    # persistent job-level proof covers the entire old runtime process tree.
    if any(row.get("owner") is not None for row in rows):
        raise ValueError("same-boot owner recovery is not qualified")
    no_eviction = config.get("no_eviction")
    capacity_policy = None
    if no_eviction is not None:
        from no_eviction_policy import configured_policy
        from gpu_runtime import resources
        def measured_free():
            gpu = resources.gpu()
            return gpu.get("free_mib") if gpu.get("available") is True else None
        capacity_policy = configured_policy(no_eviction, measured_free)
    coordinator = Coordinator(lock, runtimes, no_eviction_capacity=capacity_policy)
    return port, coordinator, endpoints


def build_public(config):
    """Validate one stable public port per runtime and one shared coordinator."""
    rows = config.get("runtimes")
    if not isinstance(rows, list) or not rows:
        raise ValueError("runtime configuration is required")
    ports = [row.get("public_port") for row in rows]
    if any(type(p) is not int or not 1 <= p <= 65535 for p in ports) or len(set(ports)) != len(ports):
        raise ValueError("runtime public ports must be valid and unique")
    _, coordinator, endpoints = build({**config, "port": ports[0]})
    backend_ports = {urlsplit(row["base_url"]).port for row in rows}
    if len(backend_ports) != len(rows) or backend_ports.intersection(ports):
        raise ValueError("public and backend ports must be distinct")
    return coordinator, endpoints, {row["name"]: row["public_port"] for row in rows}


def config_digest(config):
    encoded = json.dumps(config, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def serve_public(config):
    coordinator, endpoints, ports = build_public(config)
    instance_path = coordinator.lock_path.with_name(coordinator.lock_path.name + ".instance")
    with process_lock(instance_path, 0):
        from core_port_client import validate_ports
        core_config = Path(config["core_config_file"])
        if not core_config.is_absolute():
            raise ValueError("Shawn Core registration path must be absolute")
        reservations = {row["name"]: row.get("public_reservation") for row in config["runtimes"]}
        validate_ports(core_config, [(f"Hermes coordination {name}", port, reservations[name])
                                    for name, port in ports.items()])
        _serve_public(coordinator, endpoints, ports, config_digest(config))


def _serve_public(coordinator, endpoints, ports, digest):
    servers = []
    threads = []
    stopped = threading.Event()
    def run(server):
        try:
            server.serve_forever()
        finally:
            stopped.set()
    try:
        # Bind every public endpoint before serving any; a collision prevents partial cutover.
        for name, port in ports.items():
            servers.append(ExclusiveLoopbackServer(("127.0.0.1", port),
                handler_class(coordinator, endpoints, fixed_endpoint=name, config_digest=digest)))
        for server in servers:
            thread = threading.Thread(target=run, args=(server,), daemon=True)
            thread.start()
            threads.append(thread)
        stopped.wait()
    finally:
        for server, thread in zip(servers, threads):
            if thread.is_alive():
                server.shutdown()
        for server in servers:
            server.server_close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    args = parser.parse_args()
    config = json.loads(Path(args.config).read_text(encoding="utf-8-sig"))
    serve_public(config)


if __name__ == "__main__":
    main()
