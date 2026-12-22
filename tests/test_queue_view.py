import unittest
from types import SimpleNamespace

from aiohttp import ClientSession, web
from aiohttp.test_utils import TestServer

from comfy_bridge.queue_view import register


class QueueViewTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_is_local_origin_checked_and_targeted(self):
        calls=[]
        gate=SimpleNamespace(public_queue=lambda:{'running':[],'pending':[]},
                             cancel_public_queued=lambda kind,ident:calls.append((kind,ident)) or {'cancelled':True})
        app=web.Application();routes=web.RouteTableDef()
        register(SimpleNamespace(routes=routes),gate);app.add_routes(routes)
        server=TestServer(app);await server.start_server()
        try:
            async with ClientSession() as client:
                url=server.make_url('/aes-gpu/queue/cancel')
                async with client.post(url,json={'kind':'comfy','id':'x'},headers={'Origin':'https://attacker.example'}) as response:
                    self.assertEqual(response.status,403)
                self.assertEqual(calls,[])
                async with client.post(url,json={'kind':'comfy','id':'x'},headers={'Host':'attacker.example','Origin':'http://attacker.example'}) as response:
                    self.assertEqual(response.status,403)
                async with client.post(url,json={'kind':'comfy','id':'x'}) as response:
                    self.assertEqual(response.status,200)
                    self.assertEqual(await response.json(),{'cancelled':True})
                self.assertEqual(calls,[('comfy','x')])
        finally:await server.close()
