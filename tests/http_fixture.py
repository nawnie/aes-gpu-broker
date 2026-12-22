"""Isolated loopback test; caller must validate the provided port immediately before launch."""
import asyncio
import json
import os
import socket
import sys
import tempfile
import threading
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError
from aiohttp import web
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from comfy_bridge.secret import load_or_create
from comfy_bridge.service import Bridge,register_routes
from gpu_runtime.comfy_client import local_client
from gpu_runtime.resources import request
from test_comfy_reservation import actual_comfy_queue,fake_worker_waiting


def main(port):
    with tempfile.TemporaryDirectory() as folder:
        root=Path(folder);secret=load_or_create(root/'comfy-resource-key.dpapi')
        cls=actual_comfy_queue();queue=cls(SimpleNamespace(queue_updated=lambda:None))
        bridge=Bridge(queue,SimpleNamespace(unload_all_models=lambda:None),cls,root/'journal',secret);bridge.install(cold_start=True)
        routes=web.RouteTableDef();register_routes(SimpleNamespace(routes=routes),bridge)
        ready=threading.Event();stop=threading.Event();errors=[]
        def server():
            async def run():
                app=web.Application();app.add_routes(routes);runner=web.AppRunner(app);await runner.setup()
                sock=socket.socket(socket.AF_INET,socket.SOCK_STREAM)
                sock.setsockopt(socket.SOL_SOCKET,socket.SO_EXCLUSIVEADDRUSE,1)
                try:
                    sock.bind(('127.0.0.1',port));sock.listen()
                    site=web.SockSite(runner,sock);await site.start();ready.set()
                    while not stop.is_set():await asyncio.sleep(.02)
                finally:
                    await runner.cleanup();sock.close()
            try:asyncio.run(run())
            except Exception as exc:errors.append(repr(exc));ready.set()
        thread=threading.Thread(target=server,daemon=True);thread.start()
        try:
            if not ready.wait(5) or errors:raise RuntimeError('fixture did not start: '+str(errors))
            origin=f'http://127.0.0.1:{port}'
            try:request(origin+'/shawn-resource/challenge',{'nonce':'a'*64,'proof':'0'*64})
            except HTTPError as exc:assert exc.code==401
            else:raise AssertionError('unauthenticated request was admitted')
            facts={'comfy':{'available':True,'recognized_processes_clear':True,'origin':origin,'pid':os.getpid(),'listener_pids':[os.getpid()]}}
            client=local_client(facts,root,request,lambda:True)
            assert client.action('status')['state']=='free'
            client.acquire();queue.put((1,'fixture-job'));assert queue.get(timeout=0) is None
            # This sequential fixture has no worker loop to re-enter get after
            # the zero-timeout call; represent that established wait state.
            fake_worker_waiting(bridge.gate)
            client.release(model_tree_exited=True);assert queue.get(timeout=0)==((1,'fixture-job'),0)
            assert not client.record_store.path.exists()
            print(json.dumps({'loopback_port':port,'unauthenticated_status':401,'encrypted_acquire':True,'queued_job_blocked_and_released':True,'record_cleared':True}))
        finally:
            stop.set();thread.join(5)
            if thread.is_alive():raise RuntimeError('fixture did not stop')


if __name__=='__main__':main(int(sys.argv[1]))
