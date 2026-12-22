"""Hermes status integration for the staged AES GPU queue proxy."""
import contextvars
import json
import os
from pathlib import Path
import threading
from urllib.parse import urlsplit
import urllib.error
import urllib.request
import uuid


def _origin(value):
    if not isinstance(value,str):return None
    parsed=urlsplit(value.rstrip('/'))
    if (parsed.scheme!='http' or parsed.hostname not in ('127.0.0.1','localhost','::1')
            or parsed.username is not None or parsed.password is not None or parsed.query or parsed.fragment
            or parsed.path not in ('','/v1') or not parsed.port):return None
    return f'{parsed.scheme}://{parsed.netloc}'


def _configuration(base_url):
    origin=_origin(base_url)
    if origin is None:return None
    urls=os.environ.get('AES_GPU_BROKER_URL','')
    paths=os.environ.get('AES_GPU_BROKER_KEY_FILE','')
    urls=json.loads(urls) if urls.lstrip().startswith('[') else [urls]
    paths=json.loads(paths) if paths.lstrip().startswith('[') else [paths]
    if not isinstance(urls,list) or not isinstance(paths,list) or not urls or len(urls)!=len(paths) or len(urls)>32:
        return None
    origins=[_origin(value) for value in urls]
    if None in origins or len(set(origins))!=len(origins) or origin not in origins:return None
    keyfile=paths[origins.index(origin)]
    if not isinstance(keyfile,str) or not keyfile or not Path(keyfile).is_absolute():return None
    key=Path(keyfile).read_text(encoding='utf-8').strip()
    # OpenAI SDK base URLs commonly end in /v1, while our authenticated
    # coordination endpoints live at the proxy origin, outside /v1.
    return (origin,key) if key else None


def _fetch(base, key, ticket):
    request=urllib.request.Request(base+'/__hermes_coordination/queue/'+ticket,
                                   headers={'Authorization':'Bearer '+key})
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),_NoRedirect())
    try:
        with opener.open(request,timeout=1) as response:
            if response.status!=200:return None
            data=response.read(4097)
    except urllib.error.HTTPError as exc:
        code=exc.code;exc.close()
        if code==404:return None  # The proxy may not have registered the ticket yet.
        raise
    if len(data)>4096:return None
    result=json.loads(data)
    return result if isinstance(result,dict) and result.get('ticket')==ticket else None


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,req,fp,code,msg,headers,newurl):return None


def _monitor(ctx, stop, base, key, ticket, fetch=_fetch):
    handle=None;last=None
    while not stop.wait(.5):
        try:state=fetch(base,key,ticket)
        except (OSError,ValueError,urllib.error.URLError):continue
        if stop.is_set() or not state:continue
        if state.get('state')=='waiting':
            position=state.get('position')
            if type(position) is not int or position<1:continue
            reason=state.get('reason')
            message=('Waiting on ComfyUI to finish.' if reason=='comfyui' else 'Waiting for the GPU queue.')
            estimate=state.get('eta_seconds')
            message+=f' Queue position: {position}.'
            if type(estimate) is int and estimate>0:
                message+=f' Estimated wait: about {estimate} seconds, based on recent ComfyUI runs.'
            else:message+=' ETA unavailable.'
        elif state.get('state')=='running' and handle is not None:
            message='GPU available. Your request is starting.'
        else:continue
        if message==last:continue
        if stop.is_set():break
        if handle is None:handle=ctx.post_message(message)
        else:handle.edit(message)
        last=message


def register(ctx):
    def on_llm_execution(request, next_call, base_url='', **kwargs):
        try:config=_configuration(base_url)
        except (OSError,ValueError):config=None
        if config is None:return next_call(request)
        ticket=uuid.uuid4().hex
        payload=dict(request)
        # The broker allows an hour in its queue. OpenAI-compatible clients
        # otherwise often time out before a long ComfyUI workflow completes.
        # Preserve an explicit per-request timeout supplied by the caller.
        payload.setdefault('timeout',7200.0)
        headers=dict(payload.get('extra_headers') or {})
        headers['X-AES-Queue-Ticket']=ticket
        payload['extra_headers']=headers
        stop=threading.Event()
        copied=contextvars.copy_context()
        worker=threading.Thread(target=lambda:copied.run(_monitor,ctx,stop,*config,ticket),
                                name='aes-gpu-queue-status',daemon=True)
        worker.start()
        try:return next_call(payload)
        finally:
            stop.set()
            worker.join(timeout=2)
    ctx.register_middleware('llm_execution',on_llm_execution)
