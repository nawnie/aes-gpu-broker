"""Strict runtime state adapters for the experimental admission coordinator."""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request

from admission import RuntimeTransition, Snapshot


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,req,fp,code,msg,headers,newurl):return None


_OPENER=urllib.request.build_opener(urllib.request.ProxyHandler({}),_NoRedirect())


class HttpTransport:
    def __init__(self, base_url: str, key: str, timeout: float = 5):
        self.base_url = base_url.rstrip("/")
        self.key = key
        self.timeout = timeout

    def __call__(self, path: str, body=None, *, raw=False):
        headers = {"Authorization": "Bearer " + self.key,
                   "Origin": self.base_url, "Content-Type": "application/json"}
        data = None if body is None else json.dumps(body).encode("utf-8")
        request = urllib.request.Request(self.base_url + path, data=data, headers=headers)
        try:
            response = _OPENER.open(request, timeout=self.timeout if body is None else 120)
        except urllib.error.HTTPError as exc:
            # A router may still list a just-unloaded model as loaded while
            # its child has already exited. The exact activity-query error is
            # a transition, never evidence that the GPU is free. Coordinator
            # retries within its existing bounded settle window.
            transition = False
            parts = urllib.parse.urlsplit(path)
            query = urllib.parse.parse_qs(parts.query)
            models = query.get("model", [])
            try:
                if (exc.code == 400 and body is None
                        and parts.path in ("/slots", "/metrics")
                        and query.get("autoload") == ["false"]
                        and len(models) == 1 and models[0]):
                    payload = json.loads(exc.read(4097))
                    error = payload.get("error", {})
                    transition = (error.get("code") == 400
                                  and error.get("type") == "invalid_request_error"
                                  and error.get("message") == f"model name={models[0]} is not running")
            except (OSError, ValueError, AttributeError, TypeError):
                pass
            finally:
                exc.close()
            if transition:
                raise RuntimeTransition("model activity is transitioning") from exc
            raise
        with response:
            return response.read().decode("utf-8") if raw else json.load(response)


class LlamaRuntime:
    def __init__(self, name, request):
        self.name, self.request = name, request

    def snapshot(self):
        data = self.request("/models")
        rows = data["data"]
        if not isinstance(rows, list):
            raise ValueError("invalid model list")
        residents = set()
        busy = False
        for row in rows:
            model, status = row["id"], row["status"]["value"]
            if not isinstance(model, str) or not model:
                raise ValueError("invalid model id")
            if status == "unloaded":
                continue
            if status in ("loading", "unloading"):
                raise RuntimeTransition(f"{self.name} is {status}")
            if status not in ("loaded", "ready"):
                raise ValueError("model state is unknown")
            residents.add(model)
            query = urllib.parse.urlencode({"model": model, "autoload": "false"})
            slots = self.request("/slots?" + query)
            if not isinstance(slots, list) or not slots:
                raise ValueError("invalid slot list")
            for slot in slots:
                if type(slot.get("is_processing")) is not bool:
                    raise ValueError("slot activity is unknown")
                busy |= slot["is_processing"]
            metrics = self.request("/metrics?" + query, raw=True)
            counters = {}
            for line in metrics.splitlines():
                fields = line.split()
                if len(fields) == 2 and fields[0] in (
                    "llamacpp:requests_processing", "llamacpp:requests_deferred"
                ):
                    counters[fields[0]] = float(fields[1])
            if set(counters) != {"llamacpp:requests_processing", "llamacpp:requests_deferred"}:
                raise ValueError("request activity metrics are unavailable")
            if any(value != 0 for value in counters.values()):
                busy = True
        return Snapshot(frozenset(residents), busy)

    def unload(self, model):
        self.request("/models/unload", {"model": model})
        # The router's unload acknowledgement precedes a registry update.
        # Do not query child activity while the registry is stale: even a
        # successful unload can temporarily report "loaded" with no child.
        # The coordinator still checks complete snapshots and owner exit.
        deadline = time.monotonic() + 15
        while True:
            rows = self.request("/models")["data"]
            if not isinstance(rows, list):
                raise ValueError("invalid model list after unload")
            matches = [row for row in rows if row["id"] == model]
            if len(matches) != 1:
                raise ValueError("unloaded model registry identity is unavailable")
            status = matches[0]["status"]["value"]
            if status == "unloaded":
                return
            if status not in ("loaded", "ready", "unloading"):
                raise ValueError("unexpected model status after unload")
            if time.monotonic() >= deadline:
                raise RuntimeTransition("model unload did not settle")
            time.sleep(.1)


class StrataRuntime:
    def __init__(self, name, request):
        self.name, self.request = name, request

    def snapshot(self):
        status = self.request("/v1/status")
        model, loaded = status["model"], status["loaded"]
        in_flight = status["activity"]["in_flight"]
        if not isinstance(model, str) or not model or type(loaded) is not bool:
            raise ValueError("invalid Strata model state")
        if type(in_flight) is not int or in_flight < 0:
            raise ValueError("invalid Strata activity")
        return Snapshot(frozenset({model} if loaded else ()), in_flight > 0)

    def unload(self, model):
        self.request("/v1/unload", {"model": model})
