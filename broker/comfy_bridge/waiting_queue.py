"""FIFO waiting for staged Hermes admission. No GPU ownership is inferred here."""
from collections import deque
from contextlib import contextmanager
import math
import threading
import time
import uuid

from .capacity import ComfyBusy, SafeRefusal


class QueueCancelled(SafeRefusal):
    """A request was cancelled before it entered the backend."""


class WaitingQueue:
    def __init__(self, broker, *, poll_seconds=1, shared_order=False):
        if type(poll_seconds) not in (int,float) or not math.isfinite(poll_seconds) or not 0<poll_seconds<=threading.TIMEOUT_MAX:
            raise ValueError('Invalid queue polling interval')
        self.broker=broker
        self.shared_order=shared_order
        # Waiting tickets expire on the Comfy side. Renew well before the
        # default 30-second deadline even if the broker's idle poll is slower.
        self.poll_seconds=min(poll_seconds,5) if shared_order else poll_seconds
        self.condition=threading.Condition()
        self.registration_lock=threading.Lock()
        self.pending=deque()
        self.running=None
        self.reasons={}
        self.positions={}
        self.estimates={}
        self.closed=False

    def snapshot(self):
        with self.condition:
            return {'running':self.running, 'pending':list(self.pending)}

    def cancel(self, ticket):
        with self.condition:
            if ticket not in self.pending:return False
            self.pending.remove(ticket)
            self.condition.notify_all()
            return True

    def describe(self, ticket):
        with self.condition:
            if ticket==self.running and ticket not in self.pending:
                return {'ticket':ticket,'state':'running','position':0,'eta_seconds':None}
            if ticket in self.pending:
                return {'ticket':ticket,'state':'waiting','position':self.positions.get(ticket,list(self.pending).index(ticket)+1),
                        'reason':self.reasons.get(ticket,'queue'),'eta_seconds':self.estimates.get(ticket)}
            return None

    def close(self):
        with self.condition:
            self.closed=True
            self.pending.clear()
            self.condition.notify_all()

    @contextmanager
    def request(self, runtime, model, timeout=30, *, require_resident=False, on_wait=None, ticket=None):
        self.broker._validate_timeout(timeout)
        deadline=time.monotonic()+timeout
        if ticket is None:ticket=uuid.uuid4().hex
        if not isinstance(ticket,str) or len(ticket)!=32 or any(c not in '0123456789abcdef' for c in ticket):
            raise ValueError('Invalid queue ticket')
        entered=False
        context=None
        queued_client=None
        registered=False
        try:
            # Register in the same order in both queues. A network delay must
            # not allow a later local request to take the earlier shared slot.
            with self.registration_lock:
                with self.condition:
                    if self.closed:raise SafeRefusal('Queue is closed')
                    if ticket in self.pending or ticket==self.running:raise SafeRefusal('Queue ticket already in use')
                    self.pending.append(ticket)
                    registered=True
                    self.reasons[ticket]='queue'
                    self.condition.notify_all()
                if self.shared_order:
                    queued_client=self.broker.client_factory()
                    queued_client.enqueue_wait(ticket)
            while True:
                with self.condition:
                    if self.closed or ticket not in self.pending:
                        raise QueueCancelled('Queued request was cancelled')
                    remaining=deadline-time.monotonic()
                    if remaining<=0:raise SafeRefusal('Queue wait timed out')
                    position=list(self.pending).index(ticket)+1
                    turn=position==1 and self.running is None
                    if turn:
                        # Claim admission before dropping the lock. No other
                        # waiter may race this ticket while it enters broker.
                        self.running=ticket
                if queued_client is not None:
                    try:shared=queued_client.renew_wait()
                    except Exception as exc:
                        if getattr(exc,'code',None)==409 and str(exc)=='Waiting ticket is no longer present':
                            raise QueueCancelled('Queued request was cancelled or expired') from exc
                        raise
                    if shared.get('state')!='waiting':
                        raise SafeRefusal('Shared queue ticket is no longer present')
                    with self.condition:
                        self.positions[ticket]=shared.get('position')
                        self.estimates[ticket]=shared.get('eta_seconds')
                    if not shared.get('ready'):
                        reason=shared.get('reason') if shared.get('reason') in ('queue','comfyui') else 'queue'
                        with self.condition:
                            if self.running==ticket:self.running=None
                            self.reasons[ticket]=reason
                            self.condition.notify_all()
                        if on_wait:on_wait({'ticket':ticket,'position':shared.get('position'),'reason':reason,'eta_seconds':shared.get('eta_seconds')})
                        with self.condition:self.condition.wait(timeout=min(self.poll_seconds,max(0,deadline-time.monotonic())))
                        continue
                if not turn:
                    if on_wait:on_wait({'ticket':ticket,'position':position,'reason':'queue','eta_seconds':None})
                    with self.condition:self.condition.wait(timeout=min(self.poll_seconds,max(0,deadline-time.monotonic())))
                    continue
                try:
                    options={'require_resident':require_resident}
                    if queued_client is not None:options['queued_client']=queued_client
                    context=self.broker.request(runtime,model,timeout=max(0,deadline-time.monotonic()),**options)
                    context.__enter__()
                    entered=True
                except ComfyBusy:
                    with self.condition:
                        self.running=None
                        if ticket in self.pending:self.reasons[ticket]='comfyui'
                        self.condition.notify_all()
                    if on_wait:on_wait({'ticket':ticket,'position':position,'reason':'comfyui','eta_seconds':None})
                    with self.condition:self.condition.wait(timeout=min(self.poll_seconds,max(0,deadline-time.monotonic())))
                    continue
                with self.condition:
                    if self.closed or ticket not in self.pending:
                        # Cancel raced with admission. Exit the broker context
                        # without forwarding any request before reporting it.
                        raise QueueCancelled('Queued request was cancelled')
                    self.pending.remove(ticket)
                break
            try:
                yield ticket
            except BaseException as exc:
                if not context.__exit__(type(exc),exc,exc.__traceback__):raise
            else:
                context.__exit__(None,None,None)
            finally:
                entered=False
        finally:
            try:
                if entered:
                    context.__exit__(None,None,None)
            finally:
                if queued_client is not None:
                    try:queued_client.cancel_wait()
                    except Exception:pass  # Only an unowned waiting ticket expires; a lease never does.
                with self.condition:
                    if registered:
                        if ticket in self.pending:self.pending.remove(ticket)
                        if self.running==ticket:self.running=None
                        self.reasons.pop(ticket,None)
                        self.positions.pop(ticket,None)
                        self.estimates.pop(ticket,None)
                    self.condition.notify_all()
