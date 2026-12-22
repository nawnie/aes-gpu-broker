"""Expose the broker's public queue to the local ComfyUI interface."""
import ipaddress
import json
from urllib.parse import urlsplit


def register(server, gate):
    from aiohttp import web

    def authorize(request):
        try:
            peer=request.transport.get_extra_info('peername') if request.transport else None
            if not peer or not ipaddress.ip_address(peer[0]).is_loopback:raise web.HTTPForbidden()
            host=urlsplit('http://'+request.host)
            if host.hostname not in ('localhost','127.0.0.1','::1') or host.username or host.password:
                raise web.HTTPForbidden()
            origin=request.headers.get('Origin')
            if origin and origin not in (f'http://{request.host}',f'https://{request.host}'):
                raise web.HTTPForbidden()
        except ValueError:raise web.HTTPForbidden()

    @server.routes.get('/aes-gpu/queue')
    async def queue(request):
        authorize(request)
        try:return web.json_response(gate.public_queue())
        except (ValueError,RuntimeError):raise web.HTTPServiceUnavailable(text='GPU queue is unavailable')

    @server.routes.post('/aes-gpu/queue/cancel')
    async def cancel(request):
        authorize(request)
        if request.content_type!='application/json':raise web.HTTPUnsupportedMediaType()
        raw=await request.content.read(1025)
        if len(raw)>1024:raise web.HTTPRequestEntityTooLarge(max_size=1024,actual_size=len(raw))
        try:
            value=json.loads(raw)
            if not isinstance(value,dict) or set(value)!={'kind','id'}:raise ValueError('Invalid request')
            return web.json_response(gate.cancel_public_queued(value['kind'],value['id']))
        except (ValueError,TypeError):raise web.HTTPBadRequest(text='Invalid queue identity')
