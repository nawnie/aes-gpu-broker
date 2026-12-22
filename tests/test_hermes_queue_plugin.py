import os
import json
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch
import hermes_queue_plugin as plugin


class Context:
    def register_middleware(self,kind,callback):self.callback=callback
    def post_message(self,text):self.messages.append(text);return self
    def edit(self,text):self.messages.append(text)


class QueuePluginTests(unittest.TestCase):
    def test_multiple_local_runtime_origins_use_their_own_key(self):
        with tempfile.TemporaryDirectory() as root:
            one=Path(root)/'one';two=Path(root)/'two';one.write_text('key-one');two.write_text('key-two')
            env={'AES_GPU_BROKER_URL':json.dumps(['http://127.0.0.1:12000/v1','http://127.0.0.1:12001/v1']),
                 'AES_GPU_BROKER_KEY_FILE':json.dumps([str(one),str(two)])}
            with patch.dict(os.environ,env):
                self.assertEqual(plugin._configuration('http://127.0.0.1:12000/v1'),('http://127.0.0.1:12000','key-one'))
                self.assertEqual(plugin._configuration('http://127.0.0.1:12001/v1'),('http://127.0.0.1:12001','key-two'))
                self.assertIsNone(plugin._configuration('http://127.0.0.1:12002/v1'))
                with patch.dict(os.environ,{'AES_GPU_BROKER_URL':json.dumps(['http://127.0.0.1:12000','http://127.0.0.1:12000/v1'])}):
                    self.assertIsNone(plugin._configuration('http://127.0.0.1:12000/v1'))
    def test_request_ticket_only_sent_to_exact_loopback_proxy(self):
        with tempfile.TemporaryDirectory() as root:
            keyfile=Path(root)/'key';keyfile.write_text('fixture-key')
            env={'AES_GPU_BROKER_URL':'http://127.0.0.1:12000/v1',
                 'AES_GPU_BROKER_KEY_FILE':str(keyfile)}
            ctx=Context();plugin.register(ctx);seen=[]
            with patch.dict(os.environ,env),patch.object(plugin,'_monitor',return_value=None):
                self.assertEqual(ctx.callback({'model':'x'},lambda payload:seen.append(payload) or 'ok',
                                              base_url=env['AES_GPU_BROKER_URL']),'ok')
                self.assertEqual(len(seen[0]['extra_headers']['X-AES-Queue-Ticket']),32)
                self.assertEqual(seen[0]['timeout'],7200.0)
                self.assertEqual(plugin._configuration(env['AES_GPU_BROKER_URL'])[0],'http://127.0.0.1:12000')
                ctx.callback({'model':'x','timeout':45},lambda payload:seen.append(payload),base_url=env['AES_GPU_BROKER_URL'])
                self.assertEqual(seen[-1]['timeout'],45)
                ctx.callback({'model':'x'},lambda payload:seen.append(payload),base_url='https://example.com')
                self.assertNotIn('extra_headers',seen[-1])
                self.assertNotIn('timeout',seen[-1])

    def test_wait_message_and_running_update(self):
        class Stop:
            def __init__(self):self.calls=0
            def wait(self,_):self.calls+=1;return self.calls>2
            def is_set(self):return False
        states=iter([{'ticket':'a','state':'waiting','reason':'comfyui','position':2},
                     {'ticket':'a','state':'running'}])
        ctx=Context();ctx.messages=[]
        plugin._monitor(ctx,Stop(),'http://127.0.0.1:1','key','a',fetch=lambda *_:next(states))
        self.assertEqual(ctx.messages,['Waiting on ComfyUI to finish. Queue position: 2. ETA unavailable.',
                                       'GPU available. Your request is starting.'])

    def test_configuration_rejects_nonlocal_proxy(self):
        with patch.dict(os.environ,{'AES_GPU_BROKER_URL':'http://example.com:80','AES_GPU_BROKER_KEY_FILE':'x'}):
            self.assertIsNone(plugin._configuration('http://example.com:80'))

    def test_wait_message_explains_estimate_basis(self):
        class Stop:
            def __init__(self):self.calls=0
            def wait(self,_):self.calls+=1;return self.calls>1
            def is_set(self):return False
        ctx=Context();ctx.messages=[]
        plugin._monitor(ctx,Stop(),'http://127.0.0.1:1','key','a',fetch=lambda *_:
                        {'state':'waiting','reason':'comfyui','position':2,'eta_seconds':40})
        self.assertEqual(ctx.messages,['Waiting on ComfyUI to finish. Queue position: 2. Estimated wait: about 40 seconds, based on recent ComfyUI runs.'])
