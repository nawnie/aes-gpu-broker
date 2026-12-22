"""aes_gpu: use the AES GPU queue from any agent, harness or script.

One file, Python standard library only, so it can be copied next to any tool.
It speaks to the broker's public loopback ports with the public key, exactly
as an OpenAI-compatible client would, and adds the queue features on top:

    python aes_gpu.py endpoints              where the queued endpoints are
    python aes_gpu.py status                 is the broker up, who is waiting
    python aes_gpu.py chat -m MODEL "hi"     one chat call that reports its wait
    python aes_gpu.py cancel TICKET          give up a place in the queue

Where the endpoints come from (the same contract as the Hermes plugin):
  1. AES_GPU_BROKER_URL and AES_GPU_BROKER_KEY_FILE, each one value or a JSON
     array in matching order; or, when those are not set,
  2. the route plan the broker setup wrote:
     %LOCALAPPDATA%\\hermes\\plugin-data\\aes-gpu-queue\\hermes-route-plan.json

ComfyUI needs no client: every workflow submitted to ComfyUI, from its own
window, its API or an MCP tool, already passes through the same queue.
"""
import argparse
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from urllib.parse import urlsplit

ROUTE_PLAN = Path(os.environ.get('LOCALAPPDATA', '')) / 'hermes' / 'plugin-data' / 'aes-gpu-queue' / 'hermes-route-plan.json'
COMFY_PORTS = (8188, 8189)      # Comfy Desktop uses either, depending on the launch


# --- finding the endpoints ----------------------------------------------------
def _origin(value):
    """Reduce a base URL (with or without /v1) to its loopback origin, or None."""
    if not isinstance(value, str):
        return None
    parts = urlsplit(value.rstrip('/'))
    if (parts.scheme != 'http' or parts.hostname not in ('127.0.0.1', 'localhost') or not parts.port
            or parts.username or parts.password or parts.query or parts.fragment or parts.path not in ('', '/v1')):
        return None
    return f'http://{parts.hostname}:{parts.port}'


def _listed(value):
    """An environment value may be one item or a JSON array of items."""
    return json.loads(value) if value.lstrip().startswith('[') else [value]


def endpoints():
    """Return [(origin, key_file)] for every queued endpoint this machine has."""
    urls, files = os.environ.get('AES_GPU_BROKER_URL', ''), os.environ.get('AES_GPU_BROKER_KEY_FILE', '')
    if urls and files:
        urls, files = _listed(urls), _listed(files)
    elif ROUTE_PLAN.is_file():
        plan = json.loads(ROUTE_PLAN.read_text(encoding='utf-8-sig'))
        urls, files = plan.get('broker_urls', []), plan.get('broker_key_files', [])
    else:
        raise SystemExit('No broker endpoints configured: set AES_GPU_BROKER_URL and AES_GPU_BROKER_KEY_FILE.')
    origins = [_origin(url) for url in urls]
    if len(urls) != len(files) or not urls or None in origins:
        raise SystemExit('Broker endpoint configuration is invalid (loopback http URLs and one key file each).')
    return list(zip(origins, files))


# --- talking to the broker ----------------------------------------------------
class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


# Never through a system proxy and never following a redirect: the key must only
# ever be sent to the loopback address it was configured for.
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())


def call(origin, key_file, path, body=None, *, method=None, ticket=None, timeout=5):
    """One authenticated request. Returns (HTTP status, parsed JSON or None)."""
    headers = {'Authorization': 'Bearer ' + Path(key_file).read_text(encoding='utf-8-sig').strip()}
    data = None
    if body is not None:
        data = json.dumps(body).encode('utf-8')
        headers['Content-Type'] = 'application/json'
    if ticket:
        headers['X-AES-Queue-Ticket'] = ticket
    request = urllib.request.Request(origin + path, data=data, headers=headers,
                                     method=method or ('POST' if data is not None else 'GET'))
    try:
        with _OPENER.open(request, timeout=timeout) as response:
            raw, status = response.read(), response.status
    except urllib.error.HTTPError as exc:
        raw, status = exc.read(), exc.code
        exc.close()
    try:
        return status, json.loads(raw) if raw else None
    except ValueError:
        return status, None


def broker_state(origin, key_file):
    """Summarise one endpoint: down, or its readiness and its queue."""
    try:
        _, ready = call(origin, key_file, '/__hermes_coordination/readiness')
        _, queue = call(origin, key_file, '/__hermes_coordination/queue')
    except (OSError, urllib.error.URLError):
        return {'endpoint': origin + '/v1', 'running': False}
    return {'endpoint': origin + '/v1', 'running': True, 'readiness': ready,
            'queue': (queue or {}).get('entries', [])}


def comfy_queue(origin=None):
    """The combined ComfyUI + LLM queue as ComfyUI's own queue panel shows it."""
    for candidate in ([origin] if origin else [f'http://127.0.0.1:{port}' for port in COMFY_PORTS]):
        try:
            with _OPENER.open(urllib.request.Request(candidate + '/aes-gpu/queue'), timeout=2) as response:
                return {'comfyui': candidate, 'running': True, **json.loads(response.read())}
        except (OSError, ValueError, urllib.error.URLError):
            continue
    return {'comfyui': origin, 'running': False}


# --- waiting politely -----------------------------------------------------------
def should_keep_waiting(position, eta_seconds, waited_seconds, max_wait_seconds):
    """Decide whether a queued call keeps its place or gives it up.

    TODO(human): this is the policy knob. Today it is the simplest rule: wait
    until --max-wait runs out. The broker itself drops a ticket after one hour.
    Things you may want instead: give up early when the ETA alone is longer
    than the budget, or never give up when position is 1.

    position       place in line (1 = next), or None if not known yet
    eta_seconds    the broker's estimate from recent ComfyUI runs, or None
    waited_seconds how long this call has been queued so far
    """
    return waited_seconds < max_wait_seconds


def describe_wait(state):
    """Turn one queue-ticket answer into the sentence shown to the person."""
    where = 'ComfyUI to finish' if state.get('reason') == 'comfyui' else 'the GPU queue'
    eta = state.get('eta_seconds')
    tail = f', about {eta}s left' if type(eta) is int and eta > 0 else ''
    return f'waiting on {where}, position {state.get("position")}{tail}'


def queued_chat(origin, key_file, payload, *, max_wait=3600, notify=None, poll=.5):
    """Send one chat completion through the queue and report the wait.

    Returns (HTTP status, JSON). If the wait policy gives up, the ticket is
    cancelled and (None, {'cancelled': True}) is returned instead.
    """
    ticket = uuid.uuid4().hex
    result = []

    # The HTTP call blocks until the GPU is ours and the answer is back, so it
    # runs beside the loop that watches our place in line.
    def send():
        try:
            result.append(call(origin, key_file, '/v1/chat/completions', payload, ticket=ticket, timeout=7200))
        except (OSError, urllib.error.URLError) as exc:
            result.append((None, {'error': {'message': f'broker unreachable: {type(exc).__name__}'}}))

    worker = threading.Thread(target=send, daemon=True)
    worker.start()
    started, last = time.monotonic(), None
    # this loop follows the ticket until the answer arrives or the policy gives up
    while worker.is_alive():
        worker.join(poll)
        if not worker.is_alive():
            break
        try:
            status, state = call(origin, key_file, '/__hermes_coordination/queue/' + ticket)
        except (OSError, urllib.error.URLError):
            continue
        if status != 200 or not isinstance(state, dict) or state.get('state') != 'waiting':
            continue        # not registered yet, or already running
        message = describe_wait(state)
        if notify and message != last:
            notify(message)
            last = message
        if not should_keep_waiting(state.get('position'), state.get('eta_seconds'),
                                   time.monotonic() - started, max_wait):
            _, answer = call(origin, key_file, '/__hermes_coordination/queue/' + ticket, method='POST')
            if (answer or {}).get('cancelled'):
                worker.join(10)
                return None, {'cancelled': True, 'ticket': ticket}
    return result[0]


# --- command line ---------------------------------------------------------------
def main(argv=None):
    parser = argparse.ArgumentParser(prog='aes_gpu', description='Use the shared AES GPU queue.')
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('endpoints', help='list queued OpenAI-compatible endpoints and their key files')
    status = commands.add_parser('status', help='show broker readiness and everything waiting')
    status.add_argument('--comfy', help='ComfyUI address, default: try 127.0.0.1:8188 then :8189')
    chat = commands.add_parser('chat', help='send one prompt through the queue')
    chat.add_argument('prompt')
    chat.add_argument('-m', '--model', required=True)
    chat.add_argument('-e', '--endpoint', type=int, default=0, help='which endpoint from "endpoints" (0 = first)')
    chat.add_argument('--max-wait', type=float, default=3600, help='seconds to stay queued before giving up')
    cancel = commands.add_parser('cancel', help='give up a waiting ticket')
    cancel.add_argument('ticket')
    args = parser.parse_args(argv)

    known = endpoints()
    if args.command == 'endpoints':
        # Key file paths are printed, never the keys themselves.
        print(json.dumps([{'index': index, 'base_url': origin + '/v1', 'api_key_file': key_file}
                          for index, (origin, key_file) in enumerate(known)], indent=2))
        return 0
    if args.command == 'status':
        print(json.dumps({'llm': [broker_state(*entry) for entry in known],
                          'comfyui': comfy_queue(args.comfy)}, indent=2))
        return 0
    if args.command == 'cancel':
        # A ticket lives on whichever endpoint it was sent to, so ask each one.
        for origin, key_file in known:
            try:
                _, answer = call(origin, key_file, '/__hermes_coordination/queue/' + args.ticket, method='POST')
            except (OSError, urllib.error.URLError):
                continue
            if (answer or {}).get('cancelled'):
                print('cancelled')
                return 0
        print('not waiting (already running, finished, or unknown)')
        return 1
    origin, key_file = known[args.endpoint]
    payload = {'model': args.model, 'messages': [{'role': 'user', 'content': args.prompt}]}
    status_code, answer = queued_chat(origin, key_file, payload, max_wait=args.max_wait,
                                      notify=lambda text: print('[gpu queue] ' + text, file=sys.stderr))
    if status_code == 200:
        print(answer['choices'][0]['message']['content'])
        return 0
    print(json.dumps(answer), file=sys.stderr)
    return 2 if status_code is None else 1


if __name__ == '__main__':
    raise SystemExit(main())
