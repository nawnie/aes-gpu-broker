"""What an ordinary client sees: requests queue for the GPU, they are not refused.

This is the user-level promise of the broker. The clients here are plain HTTP
callers with only the public key, the way Claude Code, Codex, AES Chat or a
script would call an OpenAI-compatible endpoint. They do not use the Hermes
plugin and send no queue-ticket header.

Real parts: the broker's public HTTP proxy, its request gate, the waiting
queue and the ComfyUI-aware broker logic. Stand-ins: the llama backend (a tiny
HTTP server that counts how many requests it is running at once) and the
ComfyUI reservation client. No GPU, model or ComfyUI is touched.
"""
import json
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import admission
import proxy
from comfy_bridge.proxy_adapter import bind_coordinator
from test_hermes_broker import Client, Coordinator

PUBLIC_KEY = 'public-fixture-key'
BACKEND_KEY = 'backend-fixture-key'


class StandInBackend:
    """Pretends to be a llama-server that takes a moment to answer each chat."""
    def __init__(self, seconds):
        self.seconds = seconds
        self.lock = threading.Lock()
        self.active = 0          # requests being answered right now
        self.peak = 0            # the most that were ever answered at once
        self.served = []         # the order prompts were answered in
        backend = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args): pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                if self.headers.get('Authorization') != 'Bearer ' + BACKEND_KEY:
                    self.send_response(401); self.send_header('Content-Length', '0'); self.end_headers(); return
                with backend.lock:
                    backend.active += 1
                    backend.peak = max(backend.peak, backend.active)
                time.sleep(backend.seconds)
                with backend.lock:
                    backend.active -= 1
                    backend.served.append(body['messages'][0]['content'])
                data = json.dumps({'choices': [{'message': {'content': 'ok'}}]}).encode()
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.url = f'http://127.0.0.1:{self.server.server_port}'
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown(); self.server.server_close()


class AnyClientQueuesTests(unittest.TestCase):
    def setUp(self):
        # --- stand-in backend and ComfyUI reservation ---
        self.backend = StandInBackend(seconds=.3)
        self.comfy = Client()                       # ComfyUI side: .queued = workflows waiting there
        # --- the real broker stack in front of them ---
        self.adapter = bind_coordinator(Coordinator(), lambda: self.comfy, ensure_capacity=lambda *_: None,
                                        admission_error=admission.AdmissionError,
                                        verify_runtime_exit=lambda: True, poll_seconds=.01)
        endpoints = {'llm': ('llm', self.backend.url, BACKEND_KEY, PUBLIC_KEY)}
        self.public = ThreadingHTTPServer(('127.0.0.1', 0),
                                          proxy.handler_class(self.adapter, endpoints, fixed_endpoint='llm'))
        self.origin = f'http://127.0.0.1:{self.public.server_port}'
        threading.Thread(target=self.public.serve_forever, daemon=True).start()

    def tearDown(self):
        self.comfy.queued = 0
        self.public.shutdown(); self.public.server_close()
        self.adapter.close()
        self.backend.close()

    # --- what a client does ---------------------------------------------------
    def chat(self, prompt, results):
        """One plain OpenAI-style call; records (prompt, HTTP status)."""
        body = json.dumps({'model': 'any-model', 'messages': [{'role': 'user', 'content': prompt}]}).encode()
        request = urllib.request.Request(self.origin + '/v1/chat/completions', data=body, headers={
            'Authorization': 'Bearer ' + PUBLIC_KEY, 'Content-Type': 'application/json'})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open(request, timeout=10) as response:
                response.read(); results.append((prompt, response.status))
        except urllib.error.HTTPError as exc:
            results.append((prompt, exc.code)); exc.close()

    def queue(self):
        request = urllib.request.Request(self.origin + '/__hermes_coordination/queue',
                                         headers={'Authorization': 'Bearer ' + PUBLIC_KEY})
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=5) as response:
            return json.loads(response.read())['entries']

    def wait_for(self, condition, seconds=3):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if condition(): return True
            time.sleep(.01)
        return False

    # --- the promises -----------------------------------------------------------
    def test_three_clients_at_once_all_succeed_one_at_a_time(self):
        results = []
        threads = [threading.Thread(target=self.chat, args=(f'client-{n}', results)) for n in range(3)]
        for thread in threads:
            thread.start(); time.sleep(.03)     # stagger so arrival order is known
        for thread in threads:
            thread.join(10)
        # Nobody was turned away, the backend never ran two at once, and the
        # order served is the order they arrived in.
        self.assertEqual(sorted(results), [('client-0', 200), ('client-1', 200), ('client-2', 200)])
        self.assertEqual(self.backend.peak, 1)
        self.assertEqual(self.backend.served, ['client-0', 'client-1', 'client-2'])

    def test_waiting_client_is_visible_in_the_queue(self):
        results = []
        first = threading.Thread(target=self.chat, args=('first', results)); first.start()
        self.assertTrue(self.wait_for(lambda: self.backend.active == 1))
        second = threading.Thread(target=self.chat, args=('second', results)); second.start()
        self.assertTrue(self.wait_for(lambda: any(entry['state'] == 'waiting' for entry in self.queue())))
        first.join(10); second.join(10)
        self.assertEqual(sorted(results), [('first', 200), ('second', 200)])
        self.assertEqual(self.queue(), [])

    def test_client_waits_while_comfyui_has_work_then_runs(self):
        self.comfy.queued = 1                      # a workflow is queued in ComfyUI
        results = []
        caller = threading.Thread(target=self.chat, args=('after-comfy', results)); caller.start()
        self.assertTrue(self.wait_for(lambda: [entry.get('reason') for entry in self.queue()] == ['comfyui']))
        self.assertEqual(self.backend.served, [])  # nothing reached the model yet
        self.assertFalse(self.comfy.acquired)      # and the GPU was not taken from ComfyUI
        self.comfy.queued = 0                      # the workflow finishes
        caller.join(10)
        self.assertEqual(results, [('after-comfy', 200)])

    def test_wrong_key_is_refused_not_queued(self):
        body = json.dumps({'model': 'm', 'messages': [{'role': 'user', 'content': 'x'}]}).encode()
        request = urllib.request.Request(self.origin + '/v1/chat/completions', data=body,
                                         headers={'Authorization': 'Bearer nope'})
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=5)
        self.assertEqual(caught.exception.code, 401); caught.exception.close()
        self.assertEqual(self.backend.served, [])


class StandaloneClientTests(AnyClientQueuesTests):
    """The same promises, reached through clients/aes_gpu.py as a harness would."""
    def setUp(self):
        super().setUp()
        import tempfile
        from pathlib import Path
        import aes_gpu
        self.aes_gpu = aes_gpu
        self.folder = tempfile.TemporaryDirectory()
        self.key_file = str(Path(self.folder.name) / 'public.key')
        Path(self.key_file).write_text(PUBLIC_KEY + '\n', encoding='utf-8')

    def tearDown(self):
        super().tearDown()
        self.folder.cleanup()

    def payload(self, prompt):
        return {'model': 'any-model', 'messages': [{'role': 'user', 'content': prompt}]}

    def test_queued_chat_reports_its_wait_then_answers(self):
        notices, results = [], []
        first = threading.Thread(target=self.chat, args=('first', results)); first.start()
        self.assertTrue(self.wait_for(lambda: self.backend.active == 1))
        status, answer = self.aes_gpu.queued_chat(self.origin, self.key_file, self.payload('second'),
                                                  notify=notices.append, poll=.02)
        first.join(10)
        self.assertEqual(status, 200)
        self.assertEqual(answer['choices'][0]['message']['content'], 'ok')
        self.assertTrue(notices and notices[0].startswith('waiting on the GPU queue, position 1'), notices)
        self.assertEqual(self.backend.peak, 1)

    def test_giving_up_cancels_the_ticket_and_never_reaches_the_model(self):
        self.comfy.queued = 1                      # ComfyUI stays busy for this whole test
        status, answer = self.aes_gpu.queued_chat(self.origin, self.key_file, self.payload('impatient'),
                                                  max_wait=.1, poll=.02)
        self.assertIsNone(status)
        self.assertTrue(answer['cancelled'])
        self.assertEqual(self.backend.served, [])
        self.assertTrue(self.wait_for(lambda: self.queue() == []))

    def test_status_shows_the_endpoint_running_and_idle(self):
        state = self.aes_gpu.broker_state(self.origin, self.key_file)
        self.assertTrue(state['running'])
        self.assertEqual(state['queue'], [])

    def test_status_reports_a_stopped_broker_instead_of_failing(self):
        state = self.aes_gpu.broker_state('http://127.0.0.1:9', self.key_file)
        self.assertEqual(state, {'endpoint': 'http://127.0.0.1:9/v1', 'running': False})

    def test_endpoints_come_from_the_shared_environment_contract(self):
        from unittest.mock import patch
        with patch.dict('os.environ', {'AES_GPU_BROKER_URL': json.dumps([self.origin + '/v1']),
                                       'AES_GPU_BROKER_KEY_FILE': json.dumps([self.key_file])}):
            self.assertEqual(self.aes_gpu.endpoints(), [(self.origin, self.key_file)])


if __name__ == '__main__':
    unittest.main()
