"""Experimental request admission; downstream streaming stays inside the lease."""
from __future__ import annotations

import json
from urllib.parse import parse_qs, urlsplit

from admission import AdmissionError


SAFE_GET = frozenset({"/health", "/v1/models", "/models", "/v1/status"})
INSPECTION_GET = frozenset({"/props", "/slots", "/metrics"})
MODEL_POST = frozenset({"/v1/chat/completions", "/chat/completions", "/v1/completions",
                        "/completion", "/completions", "/v1/responses", "/v1/messages",
                        "/v1/embeddings", "/embedding", "/embeddings", "/models/load",
                        "/v1/load", "/apply-template", "/tokenize", "/detokenize"})


def execute(coordinator, runtime, method, path, body, forward, *, queue_ticket=None):
    """Call forward synchronously; it must drain the backend even on client disconnect.

    Unknown routes are refused until explicitly assessed for autoload and streaming behavior.
    The caller must authenticate before invoking this function.
    """
    parsed = urlsplit(path)
    if parsed.scheme or parsed.netloc or parsed.fragment:
        raise AdmissionError("invalid request target")
    if method == "GET" and parsed.path == "/models" and parsed.query == "reload=1":
        with coordinator.maintenance(runtime):
            return forward()
    if method == "GET" and parsed.path in SAFE_GET:
        if parsed.query:
            raise AdmissionError("query parameters on metadata routes are not admitted")
        return forward()
    if method == "GET" and parsed.path in INSPECTION_GET:
        query = parse_qs(parsed.query, keep_blank_values=True)
        if query.get("autoload") != ["false"]:
            raise AdmissionError("inspection requires autoload=false")
        return forward()
    if method == "POST" and parsed.path in MODEL_POST:
        try:
            request = json.loads(body)
        except (ValueError, TypeError, UnicodeDecodeError) as exc:
            raise AdmissionError("invalid request body") from exc
        if not isinstance(request, dict) or not isinstance(request.get("model"), str) or not request["model"]:
            raise AdmissionError("model must be specified")
        options={'require_resident':parsed.path in ("/models/load", "/v1/load")}
        if queue_ticket is not None:
            if not callable(getattr(coordinator,'queue_ticket',None)):
                raise AdmissionError('queue ticket support is unavailable')
            options['ticket']=queue_ticket
        with coordinator.request(runtime, request["model"], **options):
            return forward()
    if method == "POST" and parsed.path in ("/models/unload", "/v1/unload"):
        try:
            request = json.loads(body)
        except (ValueError, TypeError, UnicodeDecodeError) as exc:
            raise AdmissionError("invalid request body") from exc
        if not isinstance(request, dict) or not isinstance(request.get("model"), str) or not request["model"]:
            raise AdmissionError("model must be specified")
        with coordinator.maintenance(runtime, unloaded_model=request["model"]):
            return forward()
    if method == "POST" and parsed.path == "/v1/vram" and not parsed.query:
        try:
            request = json.loads(body)
        except (ValueError, TypeError, UnicodeDecodeError) as exc:
            raise AdmissionError("invalid request body") from exc
        if not isinstance(request, dict):
            raise AdmissionError("invalid request body")
        with coordinator.maintenance(runtime):
            return forward()
    raise AdmissionError("route is not admitted")
