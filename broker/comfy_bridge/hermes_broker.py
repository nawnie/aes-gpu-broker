"""Staged adapter for the existing Hermes runtime coordinator.

Every managed runtime ingress must route through this adapter. A persistent model
keeps the ComfyUI reservation until a prompt arrives or the idle window expires.
"""
from contextlib import contextmanager
import math
import threading
import time
from .capacity import CapacityRejected,SafeRefusal,ComfyBusy


class ComfyCoordinatedBroker:
    def __init__(self, coordinator, client_factory, *, ensure_capacity, verify_runtime_exit=None, owner_fence_factory=None, idle_seconds=60, poll_seconds=1):
        if not callable(ensure_capacity):raise ValueError('A verified capacity policy is required')
        for value,allow_zero in ((idle_seconds,True),(poll_seconds,False)):
            try:valid=type(value) in (int,float) and math.isfinite(value) and (value>=0 if allow_zero else value>0)
            except OverflowError:valid=False
            if not valid:raise ValueError('Invalid broker timing setting')
        if poll_seconds>threading.TIMEOUT_MAX:raise ValueError('Invalid broker timing setting')
        self.coordinator=coordinator
        self.client_factory=client_factory
        self.ensure_capacity=ensure_capacity
        self.verify_runtime_exit=verify_runtime_exit
        if owner_fence_factory is not None and not callable(owner_fence_factory):raise ValueError('Invalid owner fence')
        self.owner_fence_factory=owner_fence_factory
        self.owner_fence=None
        self.idle_seconds=idle_seconds
        self.poll_seconds=poll_seconds
        self.lock=threading.RLock()
        self._operation_owner=None
        self.client=None
        self.completed_client=None
        self.monitor=None
        self.last_used=0
        self.error=None
        self.shutdown_event=threading.Event()

    @property
    def lock_path(self):
        return self.coordinator.lock_path

    @contextmanager
    def _exclusive_operation(self):
        if self._operation_owner is not None:
            raise RuntimeError('Reentrant broker operations are not allowed')
        self._operation_owner=threading.get_ident()
        try:yield
        finally:self._operation_owner=None

    @staticmethod
    def _validate_timeout(timeout):
        try:valid=type(timeout) in (int,float) and math.isfinite(timeout) and 0<=timeout<=threading.TIMEOUT_MAX
        except OverflowError:valid=False
        if not valid:raise ValueError('Invalid broker lock timeout')

    @staticmethod
    def _queued(state):
        value=state.get('queued')
        if type(value) is not int or value<0:raise RuntimeError('ComfyUI queue status is unavailable or invalid')
        return value

    @staticmethod
    def _waiting(state):
        value=state.get('waiting',0)
        if type(value) is not int or value<0:raise RuntimeError('Hermes queue status is invalid')
        return value

    @contextmanager
    def _bounded_lock(self, timeout):
        self._validate_timeout(timeout)
        if not self.lock.acquire(timeout=timeout):
            raise SafeRefusal('Broker is busy; try again when the active operation finishes')
        try:yield
        finally:self.lock.release()

    def readiness(self):
        # The existing Hermes proxy calls readiness outside request admission.
        # Do not block its health check behind a long-running request.
        if not self.lock.acquire(blocking=False):
            return {'ready':False,'state':'busy','reason':'A coordinated request is active'}
        try:
            if self._operation_owner is not None:
                return {'ready':False,'state':'busy','reason':'A coordinated request is active'}
            if self.shutdown_event.is_set() or self.error:
                return {'ready':False,'state':'hold','reason':self.error or 'Broker is closed'}
            if self.client is not None and (self.monitor is None or not self.monitor.is_alive()):
                return {'ready':False,'state':'hold','reason':'Reservation watcher is not running'}
            client=self.client or self.client_factory()
            if self.client is None:
                store=getattr(client,'record_store',None)
                if store is not None:
                    try:store.read()
                    except FileNotFoundError:pass
                    else:return {'ready':False,'state':'hold','reason':'A persisted reservation requires runtime-specific recovery'}
            if client.purpose!='broker' or client.lost.is_set():
                return {'ready':False,'state':'hold','reason':'Reservation state is unavailable'}
            state=client.action('status')
            if state.get('worker')!='running':
                return {'ready':False,'state':'hold','reason':'ComfyUI worker health is unavailable or not running'}
            expected='reserved' if self.client is not None else 'free'
            if state.get('state')!=expected or (self.client is not None and state.get('owner')!=client.owner):
                return {'ready':False,'state':'hold','reason':'ComfyUI reservation is not available'}
            if self._queued(state):
                return {'ready':False,'state':'busy','reason':'ComfyUI has queued work'}
            return self.coordinator.readiness()
        except Exception as exc:
            return {'ready':False,'state':'unavailable','reason':type(exc).__name__}
        finally:self.lock.release()

    def ensure_clean_start(self):
        """Refuse unreserved pre-existing work; never evict it on startup."""
        with self.lock,self._exclusive_operation():
            if self.shutdown_event.is_set() or self.error or self.client is not None:
                raise RuntimeError('Broker cannot validate a clean startup')
            if self.coordinator.readiness().get('ready') is not True:
                raise RuntimeError('Runtime coordinator is not ready for startup')
            for target in self.coordinator.runtimes.values():
                snapshot=target.snapshot()
                if snapshot.busy or snapshot.residents:
                    raise RuntimeError('Managed runtime has existing work or resident models')

    def _admit(self, runtime, model, queued_client=None):
        if self.shutdown_event.is_set():raise RuntimeError('The broker is closed')
        if self.error:raise RuntimeError('Runtime reservation requires recovery: '+self.error)
        if queued_client is not None and self.client is not None and self.client is not queued_client:
            raise ComfyBusy('Another GPU job is active')
        if self.client is None:
            self.completed_client=None
            client=queued_client or self.client_factory()
            store=getattr(client,'record_store',None)
            if store is not None:
                try:store.read()
                except FileNotFoundError:pass
                else:raise SafeRefusal('A persisted reservation requires runtime-specific recovery')
            if getattr(client,'purpose',None)!='broker':raise SafeRefusal('A broker-specific reservation record is required')
            initial=client.action('status')
            self._queued(initial)
            running=initial.get('running')
            if running is not None and (type(running) is not int or running<0):
                raise RuntimeError('ComfyUI running status is unavailable or invalid')
            if (initial['queued'] or running) and queued_client is None:
                raise ComfyBusy('ComfyUI has queued or running work')
            if initial.get('worker')!='running':
                raise SafeRefusal('ComfyUI worker stopped or worker health is unavailable')
            if initial.get('state')!='free':
                if queued_client is not None:raise ComfyBusy('Another GPU job is active')
                raise SafeRefusal('ComfyUI reservation is not available')
            if self.owner_fence_factory is not None:
                if self.owner_fence is not None:raise RuntimeError('Owner fence is already held')
                fence=self.owner_fence_factory()
                fence.__enter__()
                self.owner_fence=fence
                try:
                    if callable(self.verify_runtime_exit) and self.verify_runtime_exit() is not True:
                        raise SafeRefusal('Managed runtime ownership or empty state could not be verified')
                except BaseException:
                    self._release_owner_fence()
                    raise
                if queued_client is not None:
                    try:
                        waiting=queued_client.renew_wait()
                        if waiting.get('state')!='waiting':raise SafeRefusal('Shared queue ticket is no longer present')
                        if not waiting.get('ready'):raise ComfyBusy('Another queued job is ahead')
                    except BaseException:
                        self._release_owner_fence()
                        raise
            self.client=client
            try:
                client.acquire()
            except Exception as exc:
                if getattr(client,'known_unacquired',False):
                    self.client=None
                    self._release_owner_fence()
                    if getattr(exc,'code',None)==409 and str(exc) in ('ComfyUI has queued work, running work, or pending maintenance','Another queued job is ahead of this reservation'):
                        raise ComfyBusy(str(exc)) from exc
                    raise SafeRefusal(str(exc)) from exc
                raise
        client=self.client
        if client.lost.is_set():
            self._uncertain('reservation heartbeat lost')
            raise RuntimeError(self.error)
        state=client.action('status')
        if state.get('worker')!='running':
            raise RuntimeError('ComfyUI worker stopped or has not started; update the resource bridge if health is unavailable')
        if state.get('state')!='reserved' or state.get('owner')!=client.owner:
            raise RuntimeError('Cannot verify the broker reservation')
        if self._queued(state)>0 and queued_client is None:
            self._evict_and_release()
            raise ComfyBusy('ComfyUI has queued work; retry after it finishes')
        capacity_result=self.ensure_capacity(client,runtime,model)
        if capacity_result is False:raise CapacityRejected('Capacity policy refused admission')
        if capacity_result is not None and capacity_result is not True:
            raise RuntimeError('Capacity policy returned an invalid result')
        if client.lost.is_set():
            self._uncertain('reservation heartbeat lost during capacity preparation')
            raise RuntimeError(self.error)
        state=client.action('status')
        if (state.get('state')!='reserved' or state.get('owner')!=client.owner
                or state.get('worker')!='running'):
            raise RuntimeError('Cannot verify broker reservation after capacity preparation')
        if self._queued(state)>0 and queued_client is None:
            self._evict_and_release()
            raise ComfyBusy('ComfyUI has queued work; retry after it finishes')
        self.last_used=time.monotonic()
        if self.monitor is None or not self.monitor.is_alive():
            self.monitor=threading.Thread(target=self._watch,name='hermes-comfy-residency',daemon=True)
            self.monitor.start()

    def _release_owner_fence(self):
        if self.owner_fence is not None:
            fence=self.owner_fence
            fence.__exit__(None,None,None)
            self.owner_fence=None

    def _uncertain(self, reason):
        if self.error is None:self.error=reason
        client=self.client
        if client:client.stop.set()

    def _evict_and_release(self):
        # The coordinator owns these runtimes and verifies idle/unload outcomes.
        # A prior release can have succeeded while its response was lost. Only
        # a token-bound receipt from that same server may resolve that case.
        if getattr(self.client,'release_requested',False) or getattr(self.client,'release_confirmed',False):
            confirm=getattr(self.client,'confirm_release',None)
            if callable(confirm) and confirm() is True:
                self.completed_client=self.client
                self.client=None
                self._release_owner_fence()
                return
        state=self.client.action('status')
        if state.get('state')=='quarantined':
            state=self.client.action('resume')
        if state.get('state')!='reserved' or state.get('owner')!=self.client.owner:
            raise RuntimeError('Cannot verify the broker reservation before unloading runtimes')
        for name,target in self.coordinator.runtimes.items():
            snapshot=target.snapshot()
            if snapshot.busy:raise RuntimeError('A managed Hermes runtime is still busy')
            for model in sorted(snapshot.residents):
                unload_error=None
                with self.coordinator.maintenance(name,unloaded_model=model):
                    try:
                        if model in target.snapshot().residents:target.unload(model)
                    except BaseException as exc:
                        unload_error=exc
                        raise
                if unload_error is not None:
                    raise RuntimeError('Coordinator suppressed a runtime unload failure') from unload_error
        for target in self.coordinator.runtimes.values():
            snapshot=target.snapshot()
            if snapshot.busy or snapshot.residents:
                raise RuntimeError('A managed Hermes runtime has not fully unloaded')
        if self.coordinator.readiness().get('ready') is not True:
            raise RuntimeError('Runtime coordinator is not ready for reservation release')
        if not callable(self.verify_runtime_exit) or self.verify_runtime_exit() is not True:
            raise RuntimeError('Managed model process exit has not been verified')
        self.client.release(model_tree_exited=True)
        self.completed_client=self.client
        self.client=None
        self._release_owner_fence()

    def _watch(self):
        while not self.shutdown_event.wait(self.poll_seconds):
            with self.lock,self._exclusive_operation():
                # Close may have set shutdown while this watcher waited for
                # the request lock, including when close itself failed.
                if self.shutdown_event.is_set():return
                # An uncertain outcome belongs to explicit recovery. The
                # watcher must not release its client behind that recovery.
                if self.error is not None:continue
                # Keep the watcher alive while idle. Otherwise a new request
                # can acquire just as the previous watcher is returning, see
                # that thread as still alive, and leave its lease unwatched.
                if self.client is None:continue
                try:
                    if self.client.lost.is_set():raise RuntimeError('reservation heartbeat lost')
                    state=self.client.action('status')
                    if state.get('worker')!='running':raise RuntimeError('ComfyUI worker health is unavailable or not running')
                    if state.get('state')!='reserved' or state.get('owner')!=self.client.owner:
                        raise RuntimeError('ComfyUI reservation changed')
                    if self._queued(state)>0 or self._waiting(state)>0 or time.monotonic()-self.last_used>=self.idle_seconds:
                        self._evict_and_release()
                except BaseException as exc:
                    self._uncertain(type(exc).__name__)
                    continue

    @contextmanager
    def request(self, runtime, model, timeout=30, *, require_resident=False, queued_client=None):
        # One lock serializes managed request streams and ComfyUI preemption.
        with self._bounded_lock(timeout),self._exclusive_operation():
            forwarding=False
            try:
                try:self._admit(runtime,model,queued_client)
                except CapacityRejected:
                    # Only admission failures carry this safe cleanup meaning;
                    # a similarly typed error from the request body is unknown.
                    if self.client:
                        try:self._evict_and_release()
                        except BaseException as exc:
                            self._uncertain(type(exc).__name__)
                            raise
                    raise
                body_error=None
                with self.coordinator.request(runtime,model,timeout,require_resident=require_resident):
                    if self.shutdown_event.is_set() or self.error:
                        raise RuntimeError('Broker is closing or requires recovery')
                    if self.client.lost.is_set():
                        raise RuntimeError('Reservation heartbeat lost before runtime request')
                    state=self.client.action('status')
                    if (state.get('state')!='reserved' or state.get('owner')!=self.client.owner
                            or state.get('worker')!='running' or (queued_client is None and self._queued(state)>0)):
                        raise RuntimeError('ComfyUI reservation changed before runtime request')
                    forwarding=True
                    try:yield
                    except BaseException as exc:
                        body_error=exc
                        raise
                    if self.client.lost.is_set():
                        raise RuntimeError('Reservation heartbeat lost during runtime request; outcome requires recovery')
                if body_error is not None:
                    raise RuntimeError('Coordinator suppressed a runtime request failure') from body_error
                if self.client.lost.is_set():
                    raise RuntimeError('Reservation heartbeat lost while finishing runtime request')
                if self.shutdown_event.is_set() or self.error:
                    raise RuntimeError('Broker is closing or requires recovery')
                state=self.client.action('status')
                if (state.get('state')!='reserved' or state.get('owner')!=self.client.owner
                        or state.get('worker')!='running'):
                    raise RuntimeError('ComfyUI reservation changed while finishing runtime request')
                self.last_used=time.monotonic()
                if queued_client is not None and not require_resident:self._evict_and_release()
            except BaseException as exc:
                if self.client:
                    self._uncertain(type(exc).__name__)
                    if isinstance(exc,SafeRefusal) and not forwarding:
                        raise RuntimeError('Admission cleanup outcome is uncertain') from exc
                raise

    @contextmanager
    def maintenance(self, runtime, timeout=30, *, unloaded_model=None):
        with self._bounded_lock(timeout),self._exclusive_operation():
            if self.shutdown_event.is_set():raise RuntimeError('The broker is closed')
            if not unloaded_model:
                raise SafeRefusal('Unclassified runtime maintenance is not admitted')
            if self.error:raise RuntimeError('Runtime reservation requires recovery: '+self.error)
            if self.client is None:
                raise SafeRefusal('Runtime maintenance requires an active ComfyUI reservation')
            if self.client.lost.is_set():
                self._uncertain('Reservation heartbeat lost before runtime maintenance')
                raise RuntimeError(self.error)
            try:state=self.client.action('status')
            except BaseException as exc:
                self._uncertain(type(exc).__name__)
                if isinstance(exc,SafeRefusal):
                    raise RuntimeError('Maintenance admission outcome is uncertain') from exc
                raise
            if (state.get('state')!='reserved' or state.get('owner')!=self.client.owner
                    or state.get('worker')!='running'):
                self._uncertain('Cannot verify the reservation for runtime maintenance')
                raise RuntimeError('Cannot verify the reservation for runtime maintenance')
            forwarding=False
            body_error=None
            try:
                with self.coordinator.maintenance(runtime,timeout,unloaded_model=unloaded_model):
                    if self.shutdown_event.is_set() or self.error:
                        raise RuntimeError('Broker is closing or requires recovery')
                    if self.client.lost.is_set():
                        raise RuntimeError('Reservation heartbeat lost before runtime maintenance')
                    state=self.client.action('status')
                    if (state.get('state')!='reserved' or state.get('owner')!=self.client.owner
                            or state.get('worker')!='running'):
                        raise RuntimeError('ComfyUI reservation changed before runtime maintenance')
                    forwarding=True
                    try:yield
                    except BaseException as exc:
                        body_error=exc
                        raise
                    if self.client.lost.is_set():
                        raise RuntimeError('Reservation heartbeat lost during runtime maintenance')
                if body_error is not None:
                    raise RuntimeError('Coordinator suppressed a runtime maintenance failure') from body_error
                if self.client.lost.is_set():
                    raise RuntimeError('Reservation heartbeat lost while finishing runtime maintenance')
                if self.shutdown_event.is_set() or self.error:
                    raise RuntimeError('Broker is closing or requires recovery')
                state=self.client.action('status')
                if (state.get('state')!='reserved' or state.get('owner')!=self.client.owner
                        or state.get('worker')!='running'):
                    raise RuntimeError('ComfyUI reservation changed while finishing runtime maintenance')
                self.last_used=time.monotonic()
            except BaseException as exc:
                if self.client:
                    self._uncertain(type(exc).__name__)
                    if isinstance(exc,SafeRefusal) and not forwarding:
                        raise RuntimeError('Maintenance admission outcome is uncertain') from exc
                raise

    def close(self, timeout=30):
        self._validate_timeout(timeout)
        if self._operation_owner == threading.get_ident():
            raise RuntimeError('Reentrant broker operations are not allowed')
        self.shutdown_event.set()
        entered=False
        try:
            with self._bounded_lock(timeout),self._exclusive_operation():
                entered=True
                if self.client is not None:self._evict_and_release()
            watcher=self.monitor
            if watcher is not None and watcher is not threading.current_thread():
                watcher.join(timeout=3)
                if watcher.is_alive():raise RuntimeError('Reservation watcher did not stop')
        except BaseException as exc:
            # A request may still be using the lease while close waits for the
            # lock. Keep its heartbeat alive until that request exits; it will
            # observe shutdown and record uncertainty under the lock.
            if entered:self._uncertain(type(exc).__name__)
            raise

    def recover(self, timeout=30):
        """Explicitly reconcile a held lease; never guess an ambiguous outcome."""
        with self._bounded_lock(timeout),self._exclusive_operation():
            if self.shutdown_event.is_set():raise RuntimeError('The broker is closed')
            if self.error is None:
                if self.client is None:
                    candidate=self.client_factory()
                    store=getattr(candidate,'record_store',None)
                    if store is not None:
                        try:store.read()
                        except FileNotFoundError:pass
                        else:raise RuntimeError('A persisted reservation requires runtime-specific recovery')
                    if self.coordinator.readiness().get('ready') is not True:
                        raise RuntimeError('Runtime coordinator requires recovery')
                    return {'ok':True,'message':'No broker recovery is needed'}
                try:state=self.client.action('status')
                except BaseException as exc:
                    self._uncertain(type(exc).__name__)
                    raise
                healthy=(not self.client.lost.is_set() and not self.client.stop.is_set()
                         and self.monitor is not None and self.monitor.is_alive()
                         and state.get('state')=='reserved' and state.get('owner')==self.client.owner
                         and state.get('worker')=='running')
                if healthy:
                    if self.coordinator.readiness().get('ready') is not True:
                        raise RuntimeError('Runtime coordinator requires recovery')
                    return {'ok':True,'message':'No broker recovery is needed'}
                self._uncertain('Reservation health requires recovery')
            if self.client is None:
                completed=self.completed_client
                if (completed is not None and getattr(completed,'release_confirmed',False)
                        and completed.confirm_release() is True):
                    self.error=None
                    self.completed_client=None
                    return {'ok':True,'message':'Broker reservation safely released'}
                raise RuntimeError('Reservation ownership is missing; manual recovery is required')
            self._evict_and_release()
            self.error=None
            return {'ok':True,'message':'Broker reservation safely released'}
