"""Order Comfy prompts and Hermes tickets under the Comfy queue mutex.

Waiting tickets do not own VRAM. Only the existing reservation gate can grant
ownership; a vanished waiting client may therefore be removed after its TTL.
"""
from dataclasses import dataclass
import hmac
import time


@dataclass
class Waiting:
    token: str
    owner: str
    public_id: str
    ahead: frozenset
    renewed: float


class SharedOrder:
    def __init__(self, *, clock=time.monotonic, timeout=30):
        self.clock=clock
        self.timeout=timeout
        self.waiters=[]

    @staticmethod
    def _ids(items):
        ids=[item[1] for item in items]
        if any(not isinstance(item,str) or not item for item in ids) or len(set(ids))!=len(ids):
            raise RuntimeError('ComfyUI queue contains invalid or duplicate prompt identities')
        return set(ids)

    def _expire(self):
        now=self.clock()
        self.waiters[:]=[entry for entry in self.waiters if now-entry.renewed<=self.timeout]

    def enqueue(self, token, owner, public_id, pending):
        self._expire()
        if not all(isinstance(x,str) and x for x in (token,owner,public_id)):
            raise ValueError('Invalid waiting identity')
        for entry in self.waiters:
            if hmac.compare_digest(entry.token,token):
                if entry.owner!=owner or entry.public_id!=public_id:
                    raise RuntimeError('Waiting identity does not match')
                entry.renewed=self.clock()
                return
            if entry.public_id==public_id:raise RuntimeError('Public ticket is already in use')
        self.waiters.append(Waiting(token,owner,public_id,frozenset(self._ids(pending)),self.clock()))

    def renew(self, token):
        self._expire()
        for entry in self.waiters:
            if hmac.compare_digest(entry.token,token):
                entry.renewed=self.clock()
                return
        raise RuntimeError('Waiting ticket is no longer present')

    def cancel(self, token):
        self._expire()
        for index,entry in enumerate(self.waiters):
            if hmac.compare_digest(entry.token,token):
                del self.waiters[index]
                return True
        return False

    def cancel_public(self, public_id):
        self._expire()
        for index,entry in enumerate(self.waiters):
            if entry.public_id==public_id:
                del self.waiters[index]
                return True
        return False

    def ready(self, token, pending):
        self._expire()
        if not self.waiters or not hmac.compare_digest(self.waiters[0].token,token):return False
        return not (self.waiters[0].ahead & self._ids(pending))

    def next_comfy_index(self, pending):
        self._expire()
        if not pending:return None
        if not self.waiters:return 0  # ComfyUI's pending queue is already a heap.
        self._ids(pending)
        allowed=self.waiters[0].ahead
        candidates=[i for i,item in enumerate(pending) if item[1] in allowed]
        return min(candidates,key=pending.__getitem__) if candidates else None

    def public_waiting(self):
        self._expire()
        return [entry.public_id for entry in self.waiters]

    def public_order(self,pending):
        self._expire()
        self._ids(pending)
        remaining=sorted(pending)
        result=[]
        for waiter in self.waiters:
            before=[item for item in remaining if item[1] in waiter.ahead]
            result.extend({'kind':'comfy','id':item[1]} for item in before)
            remaining=[item for item in remaining if item[1] not in waiter.ahead]
            result.append({'kind':'hermes','id':waiter.public_id})
        result.extend({'kind':'comfy','id':item[1]} for item in remaining)
        return result
