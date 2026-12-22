"""Exercise the plugin with Hermes' installed OpenAI-compatible SDK."""
import json
import os
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

import hermes_queue_plugin as plugin

try:
    from openai import OpenAI
except ImportError:
    OpenAI=None


@unittest.skipIf(OpenAI is None,'Hermes OpenAI SDK is unavailable in this interpreter')
class HermesSDKQueueTest(unittest.TestCase):
    def test_real_sdk_forwards_ticket_and_wait_message(self):
        seen=[];messages=[]
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def reply(self,value):
                data=json.dumps(value).encode();self.send_response(200)
                self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(data)))
                self.end_headers();self.wfile.write(data)
            def do_GET(self):
                ticket=self.path.rsplit('/',1)[-1]
                self.reply({'ticket':ticket,'state':'waiting','position':1,'reason':'comfyui','eta_seconds':15})
            def do_POST(self):
                seen.append(self.headers.get('X-AES-Queue-Ticket'))
                self.rfile.read(int(self.headers['Content-Length']))
                time.sleep(.8)
                self.reply({'id':'fixture','object':'chat.completion','created':1,'model':'fixture',
                            'choices':[{'index':0,'message':{'role':'assistant','content':'ok'},'finish_reason':'stop'}]})
        class Context:
            def register_middleware(self,kind,callback):self.callback=callback
            def post_message(self,text):messages.append(text);return self
            def edit(self,text):messages.append(text)
        server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            base=f'http://127.0.0.1:{server.server_port}/v1'
            with tempfile.TemporaryDirectory() as root:
                key=Path(root)/'key';key.write_text('fixture-key')
                ctx=Context();plugin.register(ctx)
                with patch.dict(os.environ,{'AES_GPU_BROKER_URL':base,'AES_GPU_BROKER_KEY_FILE':str(key)}):
                    client=OpenAI(base_url=base,api_key='fixture-key',max_retries=0)
                    response=ctx.callback({'model':'fixture','messages':[{'role':'user','content':'hello'}]},
                                          lambda payload:client.chat.completions.create(**payload),base_url=base)
                self.assertEqual(response.choices[0].message.content,'ok')
                self.assertEqual(len(seen),1);self.assertEqual(len(seen[0]),32)
                self.assertTrue(any('Waiting on ComfyUI' in text and '15 seconds' in text for text in messages))
        finally:
            server.shutdown();server.server_close();thread.join(3)
