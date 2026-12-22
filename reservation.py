"""ComfyUI queue-side reservation primitive, staged for integration testing.

The queue's own mutex protects both admission and dequeue.  A missed heartbeat
quarantines the reservation; it never silently releases a potentially live model.
"""
import copy
import hashlib
import heapq
import hmac
import json
import os
import time
import threading
import tempfile
import statistics
from pathlib import Path
from .shared_order import SharedOrder


class FileJournal:
    """A surviving marker forces quarantine after a ComfyUI restart."""
    def __init__(self, path):
        self.path=Path(path)

    def exists(self):
        # An unresolved symlink is still a journal entry and must quarantine.
        return os.path.lexists(self.path)

    def begin(self, token, owner):
        self.path.parent.mkdir(parents=True,exist_ok=True)
        temp=None
        try:
            with tempfile.NamedTemporaryFile('wb',dir=self.path.parent,prefix='comfy-journal-',delete=False) as stream:
                temp=Path(stream.name)
                stream.write(json.dumps({'version':1,'token_hash':hashlib.sha256(token.encode()).hexdigest(),'owner':owner}).encode())
                stream.flush();os.fsync(stream.fileno())
            os.link(temp,self.path)
        finally:
            if temp is not None:temp.unlink(missing_ok=True)

    def clear(self, token, owner):
        data=json.loads(self.path.read_text(encoding='utf-8'))
        if data != {'version':1,'token_hash':hashlib.sha256(token.encode()).hexdigest(),'owner':owner}:
            raise RuntimeError('Reservation journal does not match')
        self.path.unlink()

    def matches(self, token, owner):
        try:
            data=json.loads(self.path.read_text(encoding='utf-8'))
            return data == {'version':1,'token_hash':hashlib.sha256(token.encode()).hexdigest(),'owner':owner}
        except (OSError,ValueError,TypeError):
            return False


class ReservationGate:
    def __init__(self, queue, *, clock=time.monotonic, timeout=30, journal=None, require_worker_started=False, worker_check=None):
        self.queue = queue
        self.clock = clock
        self.timeout = timeout
        self.journal = journal
        self.lease = ({'token':None,'owner':'previous server instance','heartbeat':0,'quarantined':True,'maintenance':'unknown'}
                      if journal is not None and journal.exists() else None)
        self.worker_thread = None
        self.worker_object = None
        self.require_worker_started = require_worker_started
        self.worker_check = worker_check
        self.maintenance_inflight = False
        self.worker_tail = False
        # Bounded, process-local receipts permit reconciliation after a lost
        # response. Eviction or server restart makes an older outcome unknown.
        self.released_token_hashes = []
        self.order=SharedOrder(clock=clock,timeout=timeout)

    def _forget_receipt(self, token):
        digest=hashlib.sha256(token.encode('ascii')).digest()
        self.released_token_hashes=[old for old in self.released_token_hashes if not hmac.compare_digest(old,digest)]

    def acquire(self, token, owner):
        if not isinstance(token,str) or len(token)<32 or not token.isascii() or not isinstance(owner,str) or not owner:
            raise ValueError('Invalid reservation identity')
        q=self.queue
        with q.not_empty:
            self.status_locked()
            if self.require_worker_started and self.worker_object is None:
                raise RuntimeError('ComfyUI worker has not started')
            if self.worker_object is not None and not self.worker_object.is_alive():
                raise RuntimeError('ComfyUI worker stopped; restart is required')
            if self.lease:
                if self.lease['token'] is not None and hmac.compare_digest(self.lease['token'],token) and self.lease['owner']==owner:
                    return self.status_locked()
                raise RuntimeError('Another reservation is active or quarantined')
            self.order._expire()
            ordered=bool(self.order.waiters)
            if ordered and not self.order.ready(token,q.queue):
                raise RuntimeError('Another queued job is ahead of this reservation')
            if ordered and self.order.waiters[0].owner!=owner:
                raise RuntimeError('Waiting reservation owner does not match')
            if (q.queue and not ordered) or q.currently_running or q.flags or self.maintenance_inflight or self.worker_tail:
                raise RuntimeError('ComfyUI has queued work, running work, or pending maintenance')
            # A delayed release from a prior acquisition must not release a
            # newer owner using the same identity. Keep the receipt intact.
            digest=hashlib.sha256(token.encode('ascii')).digest()
            if any(hmac.compare_digest(old,digest) for old in self.released_token_hashes):
                raise RuntimeError('Completed reservation identity cannot be reused')
            if self.journal is not None:
                self.journal.begin(token,owner)
            public_ticket=self.order.waiters[0].public_id if ordered else None
            self.lease={'token':token,'owner':owner,'heartbeat':self.clock(),'quarantined':False,'maintenance':'none','ticket':public_ticket}
            if ordered:self.order.cancel(token)
            q.not_empty.notify_all()
            return self.status_locked()

    def enqueue_wait(self,token,owner,public_id):
        with self.queue.not_empty:
            digest=hashlib.sha256(token.encode('ascii')).digest()
            if any(hmac.compare_digest(old,digest) for old in self.released_token_hashes):
                raise RuntimeError('Completed reservation identity cannot be reused')
            if self.lease and self.lease.get('token') and hmac.compare_digest(self.lease['token'],token):
                raise RuntimeError('Active reservation cannot also be queued')
            self.order.enqueue(token,owner,public_id,self.queue.queue)
            self.queue.not_empty.notify_all()
            return self.wait_status_locked(token)

    def renew_wait(self,token):
        with self.queue.not_empty:
            self.order.renew(token)
            self.queue.not_empty.notify_all()
            return self.wait_status_locked(token)

    def cancel_wait(self,token):
        with self.queue.not_empty:
            cancelled=self.order.cancel(token)
            self.queue.not_empty.notify_all()
            return {'cancelled':cancelled}

    def wait_status_locked(self,token):
        self.order.public_waiting()
        for position,entry in enumerate(self.order.waiters,1):
            if hmac.compare_digest(entry.token,token):
                public=self.order.public_order(self.queue.queue)
                position=next(i for i,item in enumerate(public,1) if item['kind']=='hermes' and item['id']==entry.public_id)
                ahead=public[:position-1]
                eta=self._estimate_wait_locked(ahead)
                reason='comfyui' if self.queue.currently_running or any(item['kind']=='comfy' for item in ahead) else 'queue'
                return {'state':'waiting','position':position,'ready':self.order.ready(token,self.queue.queue)
                        and not self.queue.currently_running and not self.queue.flags and self.lease is None
                        and not self.worker_tail and not self.maintenance_inflight,'ticket':entry.public_id,'eta_seconds':eta,'reason':reason}
        return {'state':'missing'}

    def _estimate_wait_locked(self,ahead):
        # A recent-run median is only a rough estimate; never invent one for
        # unknown Hermes work or when the Comfy history has too few samples.
        if self.lease or any(item['kind']!='comfy' for item in ahead):return None
        count=len(ahead)+len(self.queue.currently_running)
        if not count:return None
        history=getattr(self.queue,'history',{})
        if not isinstance(history,dict):return None
        durations=[]
        for item in list(history.values())[-20:]:
            if not isinstance(item,dict):continue
            status=item.get('status') or {}
            if not isinstance(status,dict) or not status.get('completed') or status.get('status_str')!='success':continue
            times={}
            messages=status.get('messages')
            if not isinstance(messages,(list,tuple)):continue
            for message in messages:
                if (isinstance(message,(list,tuple)) and len(message)==2 and isinstance(message[1],dict)
                        and message[0] in ('execution_start','execution_success')):
                    times[message[0]]=message[1].get('timestamp')
            start,end=times.get('execution_start'),times.get('execution_success')
            if type(start) in (int,float) and type(end) in (int,float) and 0<end-start<86400000:
                durations.append((end-start)/1000)
        if len(durations)<3:return None
        return max(1,round(statistics.median(durations)*count))

    def status_locked(self):
        worker=('not-started' if self.worker_object is None else
                'running' if self.worker_object.is_alive() else 'stopped')
        if self.lease is None and self.journal is not None and self.journal.exists():
            self.lease={'token':None,'owner':'previous server instance','heartbeat':0,'quarantined':True,'maintenance':'unknown'}
        if not self.lease:
            return {'state':'free','worker':worker,'queued':len(self.queue.queue),'running':len(self.queue.currently_running),
                    'waiting':len(self.order.public_waiting())}
        if self.clock()-self.lease['heartbeat']>self.timeout:
            self.lease['quarantined']=True
        return {'state':'quarantined' if self.lease['quarantined'] else 'reserved',
                'owner':self.lease['owner'],'maintenance':self.lease['maintenance'],'worker':worker,
                'queued':len(self.queue.queue),'running':len(self.queue.currently_running),
                'waiting':len(self.order.public_waiting())}

    def request_unload(self, token):
        q=self.queue
        with q.not_empty:
            if self.status_locked()['state']!='reserved' or not hmac.compare_digest(self.lease['token'],token):
                raise RuntimeError('Reservation is not active')
            if self.lease['maintenance']!='none' or q.flags or self.maintenance_inflight or self.worker_tail:
                raise RuntimeError('Maintenance is already pending')
            self.lease['maintenance']='requested'
            marker=object()
            self.lease['maintenance_marker']=marker
            q.flags['unload_models']=marker
            q.flags['free_memory']=marker
            q.not_empty.notify_all()

    def cancel_unload(self, token):
        """Cancel only while our exact flags are still unconsumed in the queue."""
        q=self.queue
        with q.not_empty:
            if self.status_locked()['state']!='reserved' or not hmac.compare_digest(self.lease['token'],token):
                raise RuntimeError('Reservation is not active')
            marker=self.lease.get('maintenance_marker')
            if (self.lease['maintenance']!='requested' or marker is None
                    or q.flags.get('unload_models') is not marker or q.flags.get('free_memory') is not marker):
                raise RuntimeError('Maintenance may have started; cancellation is unsafe')
            del q.flags['unload_models'];del q.flags['free_memory']
            self.lease['maintenance']='none'
            self.lease.pop('maintenance_marker',None)
            q.not_empty.notify_all()

    def unload_finished(self, succeeded):
        with self.queue.not_empty:
            if self.lease and self.lease['maintenance']=='requested' and threading.get_ident()==self.worker_thread:
                self.lease['maintenance']='unloaded' if succeeded else 'failed'

    def flags_consumed(self, flags):
        # Called under the queue mutex by the worker's wrapped get_flags.
        if flags and threading.get_ident()==self.worker_thread:
            self.maintenance_inflight=True

    def status(self):
        with self.queue.not_empty:
            return self.status_locked()

    def public_queue(self):
        with self.queue.not_empty:
            pending=self.order.public_order(self.queue.queue)
            running=[{'kind':'comfy','id':item[1]} for item in self.queue.currently_running.values()]
            if self.lease and self.lease.get('ticket'):
                running.append({'kind':'hermes','id':self.lease['ticket']})
            return {'running':running,'pending':pending}

    def cancel_public_queued(self,kind,public_id):
        if kind not in ('comfy','hermes') or not isinstance(public_id,str) or not 0<len(public_id)<=128:
            raise ValueError('Invalid queue identity')
        with self.queue.not_empty:
            if kind=='hermes':
                cancelled=self.order.cancel_public(public_id)
            else:
                cancelled=bool(self.queue.delete_queue_item(lambda item:item[1]==public_id))
            self.queue.not_empty.notify_all()
            return {'cancelled':cancelled}

    def renew(self, token):
        with self.queue.not_empty:
            state=self.status_locked()
            if self.require_worker_started and self.worker_object is None:
                raise RuntimeError('ComfyUI worker has not started')
            if self.worker_object is not None and not self.worker_object.is_alive():
                raise RuntimeError('ComfyUI worker stopped; restart is required')
            if state['state']!='reserved' or not hmac.compare_digest(self.lease['token'],token):
                raise RuntimeError('Reservation is not renewable')
            self.lease['heartbeat']=self.clock()
            return self.status_locked()

    def resume(self, token, owner):
        """Reclaim quarantine, never release it; only the original owner has its token."""
        q=self.queue
        with q.not_empty:
            if self.status_locked()['state']!='quarantined':
                raise RuntimeError('No quarantined reservation')
            if self.require_worker_started and self.worker_object is None:
                raise RuntimeError('ComfyUI worker has not started')
            if self.worker_object is not None and not self.worker_object.is_alive():
                raise RuntimeError('ComfyUI worker stopped; restart is required')
            if not self.journal or not self.journal.matches(token,owner):
                raise RuntimeError('Reservation journal does not match')
            if q.currently_running or q.flags or self.maintenance_inflight or self.worker_tail:
                raise RuntimeError('ComfyUI state is not clear')
            restarted=self.lease['token'] is None
            if not restarted and (not hmac.compare_digest(self.lease['token'],token) or self.lease['owner']!=owner):
                raise RuntimeError('Reservation owner does not match')
            self._forget_receipt(token)
            self.lease.update(token=token,owner=owner,heartbeat=self.clock(),quarantined=False)
            if restarted:
                self.lease['maintenance']='none'
            return self.status_locked()

    def release(self, token):
        q=self.queue
        with q.not_empty:
            if not self.lease or self.lease['token'] is None or not hmac.compare_digest(self.lease['token'],token):
                raise RuntimeError('Reservation token does not match')
            if self.status_locked()['state']=='quarantined':
                raise RuntimeError('Reservation outcome is uncertain; recovery requires owner verification')
            if self.queue.flags or self.maintenance_inflight or self.worker_tail:
                raise RuntimeError('ComfyUI worker has not finished maintenance or cleanup')
            if self.lease['maintenance'] not in ('none','complete','failed'):
                raise RuntimeError('Maintenance has not safely completed')
            if self.journal is not None:
                self.journal.clear(token,self.lease['owner'])
            self.lease=None
            self._forget_receipt(token)
            self.released_token_hashes.append(hashlib.sha256(token.encode('ascii')).digest())
            del self.released_token_hashes[:-128]
            q.not_empty.notify_all()
            return self.status_locked()

    def release_receipt(self, token):
        with self.queue.not_empty:
            digest=hashlib.sha256(token.encode('ascii')).digest()
            return any(hmac.compare_digest(old,digest) for old in self.released_token_hashes)

    def get(self, timeout=None):
        """Match PromptQueue.get while ensuring a lease and dequeue cannot cross."""
        q=self.queue
        end=None if timeout is None else self.clock()+max(0,timeout)
        with q.not_empty:
            current=threading.get_ident();thread=threading.current_thread()
            if self.worker_check is not None and not self.worker_check(thread):
                raise RuntimeError('ComfyUI queue caller is not the configured worker')
            if self.worker_object is not None and self.worker_object is not thread:
                raise RuntimeError('ComfyUI queue is owned by another worker')
            self.worker_thread=current;self.worker_object=thread
            self.maintenance_inflight=False
            self.worker_tail=False
            if self.lease and self.lease['maintenance']=='unloaded':
                # Returning to get means the worker passed its unload/reset/GC block.
                self.lease['maintenance']='complete'
                q.not_empty.notify_all()
            while True:
                # A failed acquire may have created the durable marker before
                # raising. Reconcile it before deciding that dequeue is free.
                self.status_locked()
                if self.lease:
                    # Let the normal worker process /free maintenance flags, but
                    # do not dequeue a prompt until the lease is released.
                    if q.flags:
                        self.worker_tail=True
                        return None
                elif q.queue and (index:=self.order.next_comfy_index(q.queue)) is not None:
                    item=q.queue[index]
                    q.queue[index]=q.queue[-1];q.queue.pop()
                    if index<len(q.queue):heapq.heapify(q.queue)
                    item_id=q.task_counter
                    q.currently_running[item_id]=copy.deepcopy(item)
                    q.task_counter+=1
                    q.server.queue_updated()
                    return item,item_id
                elif q.flags:
                    self.worker_tail=True
                    return None
                remaining=None if end is None else end-self.clock()
                if remaining is not None and remaining<=0:
                    # The real worker may run deferred GC after an empty
                    # timeout; it is not idle until it enters get again.
                    self.worker_tail=True
                    return None
                # Waiting tickets expire without owning the GPU. Wake to
                # re-evaluate even if a disconnected client sends no signal.
                if self.order.waiters:
                    remaining=self.order.timeout if remaining is None else min(remaining,self.order.timeout)
                q.not_empty.wait(timeout=remaining)
