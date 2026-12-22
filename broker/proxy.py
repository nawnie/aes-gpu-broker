"""Experimental authenticated loopback proxy; no automatic installation or startup."""
from __future__ import annotations

import hmac
import http.client
import json
import re
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler
from urllib.parse import urlsplit

from admission import AdmissionError
from request_gate import execute

MAX_BODY = 64 * 1024 * 1024
MAX_MANAGEMENT_RESPONSE = 1024 * 1024
CLIENT_WRITE_TIMEOUT = 30
FORWARDED_HEADERS = frozenset({"content-type", "accept", "accept-encoding", "user-agent", "origin"})


class _NoBackendRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_BACKEND_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoBackendRedirects())


def open_backend(request, timeout):
    """Do not send backend credentials to redirects or environment proxies."""
    return _BACKEND_OPENER.open(request, timeout=timeout)


def relay_body(upstream, output, *, chunked=False):
    """Drain the upstream even if the downstream goes away, keeping the lease held."""
    downstream_open = output is not None
    while True:
        chunk = upstream.read1(65536) if hasattr(upstream, "read1") else upstream.read(65536)
        if not chunk:
            remaining = getattr(upstream, "length", None)
            if remaining is not None and remaining > 0:
                raise http.client.IncompleteRead(b"", remaining)
            if downstream_open and chunked:
                try:
                    output.write(b"0\r\n\r\n")
                    output.flush()
                except OSError:
                    pass
            return
        if downstream_open:
            try:
                output.write((f"{len(chunk):X}\r\n".encode() + chunk + b"\r\n") if chunked else chunk)
                output.flush()
            except OSError:
                downstream_open = False


def handler_class(coordinator, endpoints, *, fixed_endpoint=None, config_digest=None):
    """endpoints maps path prefixes to (runtime name, backend URL, secret key)."""
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format, *args):
            return  # no request bodies or credentials in logs

        def reject(self, status, message):
            self.close_connection = True
            data = json.dumps({"error": {"message": message}}).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self.handle_request()

        def do_POST(self):
            self.handle_request()

        def handle_request(self):
            parsed = urlsplit(self.path)
            hosts = self.headers.get_all("Host", [])
            expected_hosts = {f"127.0.0.1:{self.server.server_port}", f"localhost:{self.server.server_port}"}
            if len(hosts) != 1 or hosts[0].lower() not in expected_hosts:
                return self.reject(400, "invalid host")
            parts = parsed.path.split("/", 2)
            prefix = fixed_endpoint if fixed_endpoint is not None else (parts[1] if len(parts) > 1 else "")
            if parsed.scheme or parsed.netloc or prefix not in endpoints:
                return self.reject(404, "unknown runtime")
            endpoint=endpoints[prefix]
            runtime,base,secret=endpoint[:3]
            public_secret=endpoint[3] if len(endpoint)==4 else secret
            supplied = self.headers.get("Authorization", "")
            path = parsed.path if fixed_endpoint is not None else "/" + (parts[2] if len(parts) > 2 else "")
            unauthenticated_health = self.command == "GET" and path == "/health" and not parsed.query
            if not secret or not public_secret or (not unauthenticated_health and not hmac.compare_digest(supplied, "Bearer " + public_secret)):
                return self.reject(401, "unauthorized")
            if self.command == "GET" and path == "/__hermes_coordination/status" and not parsed.query:
                if not config_digest:
                    return self.reject(404, "not found")
                data = json.dumps({"service": "hermes-coordination", "schema": 1,
                                   "runtime": runtime, "config_digest": config_digest}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            if self.command == "GET" and path == "/__hermes_coordination/readiness" and not parsed.query:
                data = json.dumps(coordinator.readiness()).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            lifecycle_paths={'/__hermes_coordination/runtime/start':'start_runtime',
                             '/__hermes_coordination/runtime/stop':'stop_runtime'}
            if path in lifecycle_paths and not parsed.query:
                if self.command!='POST' or not getattr(coordinator,'lifecycle_available',False):
                    return self.reject(404,'runtime control unavailable')
                if self.headers.get('Transfer-Encoding') or self.headers.get_all('Content-Length',[]) not in ([],['0']):
                    return self.reject(400,'runtime control requires an empty body')
                operation=getattr(coordinator,lifecycle_paths[path],None)
                if not callable(operation):return self.reject(404,'runtime control unavailable')
                try:
                    result=operation(runtime)
                    expected='running' if lifecycle_paths[path]=='start_runtime' else 'stopped'
                    if not isinstance(result,dict) or result.get('runtime')!=runtime or result.get('state')!=expected:
                        raise RuntimeError('Invalid runtime control result')
                except Exception:
                    return self.reject(409,'runtime control failed or its outcome is uncertain')
                data=json.dumps(result).encode()
                self.send_response(200);self.send_header('Content-Type','application/json')
                self.send_header('Content-Length',str(len(data)));self.send_header('Connection','close')
                self.end_headers();self.wfile.write(data);self.close_connection=True
                return
            if self.command=='GET' and path=='/__hermes_coordination/queue' and not parsed.query:
                snapshot=getattr(coordinator,'queue_snapshot',None)
                detail=getattr(coordinator,'queue_ticket',None)
                if not callable(snapshot) or not callable(detail):return self.reject(404,'queue control unavailable')
                current=snapshot()
                entries=[detail(ticket) for ticket in current['pending']]
                running=current['running']
                if running and running not in current['pending']:entries.insert(0,detail(running))
                data=json.dumps({'entries':[entry for entry in entries if entry is not None]}).encode()
                self.send_response(200);self.send_header('Content-Type','application/json')
                self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
                return
            queue_prefix='/__hermes_coordination/queue/'
            if path.startswith(queue_prefix) and not parsed.query:
                ticket=path[len(queue_prefix):]
                if not re.fullmatch(r'[0-9a-f]{32}',ticket):
                    return self.reject(400,'invalid queue ticket')
                if self.command=='GET' and callable(getattr(coordinator,'queue_ticket',None)):
                    state=coordinator.queue_ticket(ticket)
                    if state is None:return self.reject(404,'queue ticket not found')
                    data=json.dumps(state).encode()
                    self.send_response(200)
                    self.send_header('Content-Type','application/json')
                    self.send_header('Content-Length',str(len(data)))
                    self.end_headers();self.wfile.write(data)
                    return
                if self.command=='POST' and callable(getattr(coordinator,'cancel_queued',None)):
                    cancelled=coordinator.cancel_queued(ticket)
                    data=json.dumps({'cancelled':cancelled}).encode()
                    self.send_response(200)
                    self.send_header('Content-Type','application/json')
                    self.send_header('Content-Length',str(len(data)))
                    self.end_headers();self.wfile.write(data)
                    self.close_connection=True
                    return
                return self.reject(404,'queue control unavailable')
            if parsed.query:
                path += "?" + parsed.query
            if self.headers.get("Transfer-Encoding"):
                return self.reject(400, "chunked request bodies are unsupported")
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length < 0 or length > MAX_BODY:
                    raise ValueError()
            except ValueError:
                return self.reject(413, "invalid or oversized request body")
            body = self.rfile.read(length) if length else b""
            ticket_headers=self.headers.get_all('X-AES-Queue-Ticket',[])
            if len(ticket_headers)>1 or (ticket_headers and not re.fullmatch(r'[0-9a-f]{32}',ticket_headers[0])):
                return self.reject(400,'invalid queue ticket')
            queue_ticket=ticket_headers[0] if ticket_headers else None
            started = False
            request_target = urlsplit(path)
            deferred = ((self.command == "POST" and request_target.path in
                         ("/models/load", "/v1/load", "/models/unload", "/v1/unload", "/v1/vram"))
                        or (self.command == "GET" and request_target.path == "/models"
                            and request_target.query == "reload=1"))

            def forward():
                nonlocal started
                headers = {key: value for key, value in self.headers.items()
                           if key.lower() in FORWARDED_HEADERS}
                # Strata checks browser Origin against Host. Preserve the validated
                # public Host, rather than silently removing its origin boundary.
                headers["Host"] = hosts[0]
                headers["Authorization"] = "Bearer " + secret
                request = urllib.request.Request(base.rstrip("/") + path,
                    data=body if self.command == "POST" else None,
                    headers=headers, method=self.command)
                try:
                    response = open_backend(request, timeout=3600)
                except urllib.error.HTTPError as exc:
                    if 300 <= exc.code < 400:
                        exc.close()
                        raise urllib.error.URLError('Backend redirects are not allowed') from exc
                    response = exc
                with response:
                    if deferred:
                        data = response.read(MAX_MANAGEMENT_RESPONSE + 1)
                        remaining = getattr(response, "length", None)
                        if remaining is not None and remaining > 0 and len(data) <= MAX_MANAGEMENT_RESPONSE:
                            raise http.client.IncompleteRead(data, remaining)
                        if len(data) > MAX_MANAGEMENT_RESPONSE:
                            raise AdmissionError("management response exceeds limit")
                        return response.status, list(response.headers.items()), data
                    started = True
                    response_length = getattr(response, "length", None)
                    chunked = response_length is None
                    try:
                        self.connection.settimeout(CLIENT_WRITE_TIMEOUT)
                        output = self.wfile
                        try:
                            self.send_response(response.status)
                            for key, value in response.headers.items():
                                if key.lower() not in ("connection", "transfer-encoding", "content-length"):
                                    self.send_header(key, value)
                            if chunked:
                                self.send_header("Transfer-Encoding", "chunked")
                            else:
                                self.send_header("Content-Length", str(response_length))
                            self.send_header("Connection", "close")
                            self.end_headers()
                        except OSError:
                            output = None
                        relay_body(response, output, chunked=chunked)
                    finally:
                        self.close_connection = True

            try:
                if queue_ticket is None:
                    result = execute(coordinator, runtime, self.command, path, body, forward)
                else:
                    result = execute(coordinator, runtime, self.command, path, body, forward,queue_ticket=queue_ticket)
                if deferred:
                    status, headers, data = result
                    started = True
                    self.connection.settimeout(CLIENT_WRITE_TIMEOUT)
                    self.send_response(status)
                    for key, value in headers:
                        if key.lower() not in ("connection", "transfer-encoding", "content-length"):
                            self.send_header(key, value)
                    self.send_header("Content-Length", str(len(data)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(data)
                    self.close_connection = True
            except AdmissionError as exc:
                if not started:
                    self.reject(409, str(exc))
            except (OSError, urllib.error.URLError, http.client.HTTPException):
                if not started:
                    self.reject(502, "runtime unavailable")
                self.close_connection = True

    return Handler
