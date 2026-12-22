"""Queue bridge staged for a ComfyUI custom-node host; not installed by import."""
import ipaddress
import re
import os
import secrets
import threading
import time
import hmac
from . import wire
from .reservation import FileJournal, ReservationGate


class Bridge:
    def __init__(self, queue, model_management, queue_class, journal_path, secret, *, require_worker_started=False, worker_check=None):
        if (type(queue) is not queue_class or getattr(queue.get,'__func__',None) is not queue_class.get
                or getattr(queue.get_flags,'__func__',None) is not queue_class.get_flags
                or getattr(queue.task_done,'__func__',None) is not queue_class.task_done):
            raise RuntimeError('ComfyUI queue does not match the verified integration')
        if not isinstance(secret,str) or len(secret)<40:
            raise ValueError('Bridge secret is missing')
        self.queue=queue
        self.models=model_management
        self.secret=secret
        self.gate=ReservationGate(queue,journal=FileJournal(journal_path),require_worker_started=require_worker_started,worker_check=worker_check)
        self.original_get=queue.get
        self.original_get_flags=queue.get_flags
        self.original_task_done=queue.task_done
        self.original_unload=model_management.unload_all_models
        self.installed=False
        self.tracked_unload=None
        self.tracked_flags=None
        self.tracked_task_done=None
        self.challenges={}
        self.challenge_nonces={}
        self.challenge_lock=threading.Lock()

    def install(self, *, cold_start=False):
        if self.installed: raise RuntimeError('Bridge already installed')
        if cold_start is not True:
            raise RuntimeError('Reservation hooks must be installed before the ComfyUI worker starts')
        gate=self.gate
        original=self.original_unload
        def tracked_unload(*args,**kwargs):
            try:
                result=original(*args,**kwargs)
            except BaseException:
                gate.unload_finished(False)
                raise
            gate.unload_finished(True)
            return result
        def tracked_flags(reset=True):
            with self.queue.not_empty:
                flags=self.original_get_flags(reset=reset)
                if reset:gate.flags_consumed(flags)
                return flags
        def tracked_task_done(*args,**kwargs):
            with self.queue.not_empty:
                gate.worker_tail=True
                return self.original_task_done(*args,**kwargs)
        self.queue.get=gate.get
        try:
            self.queue.get_flags=tracked_flags
            self.queue.task_done=tracked_task_done
            self.models.unload_all_models=tracked_unload
        except Exception:
            self.queue.get=self.original_get
            self.queue.get_flags=self.original_get_flags
            self.queue.task_done=self.original_task_done
            raise
        self.tracked_unload=tracked_unload
        self.tracked_flags=tracked_flags
        self.tracked_task_done=tracked_task_done
        self.installed=True

    def authorize(self, peer, origin):
        try:
            loopback=bool(peer) and ipaddress.ip_address(peer[0]).is_loopback
        except (ValueError,TypeError,IndexError):
            loopback=False
        return loopback and not origin

    def challenge(self, nonce, proof):
        if (not isinstance(nonce,str) or not re.fullmatch(r'[a-f0-9]{64}',nonce)
                or not isinstance(proof,str) or not hmac.compare_digest(proof,wire.challenge_proof(self.secret,nonce))):
            raise ValueError('Challenge authentication failed')
        with self.challenge_lock:
            now=time.monotonic()
            self.challenges={key:at for key,at in self.challenges.items() if now-at<15}
            self.challenge_nonces={key:at for key,at in self.challenge_nonces.items() if now-at<15}
            if nonce in self.challenge_nonces:raise ValueError('Challenge nonce already used')
            if len(self.challenges)>=128 or len(self.challenge_nonces)>=1024:raise RuntimeError('Resource bridge is busy')
            value=secrets.token_hex(32)
            self.challenges[value]=now
            self.challenge_nonces[nonce]=now
            return value

    def process(self, envelope):
        if not isinstance(envelope,dict) or not isinstance(envelope.get('challenge'),str):
            raise ValueError('Invalid challenge')
        challenge=envelope['challenge']
        with self.challenge_lock:
            created=self.challenges.pop(challenge,None)
        if created is None or time.monotonic()-created>=15:
            raise ValueError('Challenge expired or was already used')
        body=wire.open_message(self.secret,challenge,envelope,'request')
        try:
            result={'ok':True,'data':self.action(body)}
        except (ValueError,RuntimeError) as exc:
            result={'ok':False,'code':400 if isinstance(exc,ValueError) else 409,'error':str(exc)}
        return wire.seal(self.secret,challenge,result,'response')

    def action(self, body):
        if (not self.installed or getattr(self.queue.get,'__self__',None) is not self.gate
                or getattr(self.queue.get,'__func__',None) is not ReservationGate.get
                or self.queue.get_flags is not self.tracked_flags
                or self.queue.task_done is not self.tracked_task_done
                or self.models.unload_all_models is not self.tracked_unload):
            raise RuntimeError('ComfyUI reservation hooks are unavailable')
        if not isinstance(body,dict) or set(body)-{'action','token','owner','ticket'}:
            raise ValueError('Invalid reservation request')
        action=body.get('action');token=body.get('token');owner=body.get('owner')
        if action=='status':return {**self.gate.status(),'protocol':1,'server_pid':os.getpid()}
        if not isinstance(token,str) or not re.fullmatch(r'[a-f0-9]{64}',token):
            raise ValueError('Invalid token')
        if action in ('acquire','resume','enqueue') and (not isinstance(owner,str) or not re.fullmatch(r'[A-Za-z0-9_.-]{1,100}',owner)):
            raise ValueError('Invalid owner')
        if action=='enqueue':
            ticket=body.get('ticket')
            if not isinstance(ticket,str) or not re.fullmatch(r'[a-f0-9]{32}',ticket):raise ValueError('Invalid queue ticket')
            return self.gate.enqueue_wait(token,owner,ticket)
        if action=='renew_wait':return self.gate.renew_wait(token)
        if action=='cancel_wait':return self.gate.cancel_wait(token)
        if action=='acquire':return self.gate.acquire(token,owner)
        if action=='resume':return self.gate.resume(token,owner)
        if action=='renew':return self.gate.renew(token)
        if action=='release_receipt':return {'released':self.gate.release_receipt(token)}
        if action=='unload':self.gate.request_unload(token);return self.gate.status()
        if action=='cancel_unload':self.gate.cancel_unload(token);return self.gate.status()
        if action=='release':return self.gate.release(token)
        raise ValueError('Unknown reservation action')


def register_routes(server, bridge):
    from aiohttp import web
    @server.routes.post('/shawn-resource/challenge')
    async def challenge(request):
        peer=request.transport.get_extra_info('peername') if request.transport else None
        if not bridge.authorize(peer,request.headers.get('Origin')):raise web.HTTPUnauthorized()
        if request.content_length is None or request.content_length>1024:raise web.HTTPUnauthorized()
        try:
            body=await request.json()
            if not isinstance(body,dict) or set(body)!={'nonce','proof'}:raise ValueError('Invalid challenge')
            return web.json_response({'challenge':bridge.challenge(body['nonce'],body['proof'])})
        except RuntimeError:raise web.HTTPServiceUnavailable()
        except Exception:raise web.HTTPUnauthorized()

    @server.routes.post('/shawn-resource/reservation')
    async def reservation(request):
        peer=request.transport.get_extra_info('peername') if request.transport else None
        if not bridge.authorize(peer,request.headers.get('Origin')):
            raise web.HTTPUnauthorized()
        if request.content_length is None or request.content_length>4096:
            raise web.HTTPRequestEntityTooLarge(max_size=4096,actual_size=request.content_length or 0)
        try:
            body=await request.json()
            return web.json_response(bridge.process(body))
        except Exception:
            raise web.HTTPUnauthorized()
