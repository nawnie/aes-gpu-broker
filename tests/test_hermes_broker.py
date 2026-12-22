import threading
import time
import unittest
import importlib.util
import tempfile
from pathlib import Path
from unittest.mock import patch
from contextlib import contextmanager
from types import SimpleNamespace
from comfy_bridge.hermes_broker import ComfyCoordinatedBroker
from comfy_bridge.capacity import CapacityRejected


class Client:
    def __init__(self):
        self.purpose='broker';self.owner='broker-owner';self.lost=threading.Event();self.stop=threading.Event()
        self.acquired=False;self.released=False;self.queued=0
    def action(self,name):return {'state':'reserved' if self.acquired and not self.released else 'free','queued':self.queued,'owner':self.owner,'worker':'running'}
    def acquire(self):self.acquired=True
    def release(self,*,model_tree_exited):assert model_tree_exited;self.released=True


class Coordinator:
    def __init__(self):
        self.resident=True;self.events=[];self.lock_path=Path('fixture.lock')
        self.runtimes={'hermes':SimpleNamespace(snapshot=lambda:SimpleNamespace(residents={'model'} if self.resident else set(),busy=False),unload=self.unload)}
    def unload(self,model):self.events.append('unload');self.resident=False
    def readiness(self):return {'ready':True,'state':'idle','reason':None}
    @contextmanager
    def request(self,*args,**kwargs):self.events.append('start');yield;self.events.append('request-finished')
    @contextmanager
    def maintenance(self,*args,**kwargs):self.events.append('maintenance-start');yield;self.events.append('maintenance-verified')


class BrokerTests(unittest.TestCase):
    def broker(self,base,client,**kw):
        kw.setdefault('poll_seconds',.01)
        kw.setdefault('verify_runtime_exit',lambda:True)
        return ComfyCoordinatedBroker(base,lambda:client,ensure_capacity=lambda *_:None,**kw)
    def test_invalid_timing_settings_are_rejected(self):
        for options in ({'poll_seconds':None},{'poll_seconds':0},{'poll_seconds':-1},
                        {'poll_seconds':1e100},
                        {'idle_seconds':float('nan')},{'idle_seconds':10**1000}):
            with self.subTest(options=options),self.assertRaisesRegex(ValueError,'timing'):
                self.broker(Coordinator(),Client(),**options)

    def test_owner_launch_fence_is_held_until_model_exit_and_reservation_release(self):
        events=[];client=Client();base=Coordinator()
        @contextmanager
        def fence():
            events.append('fence-acquired')
            try:yield
            finally:events.append('fence-released')
        def verify():events.append('model-exit-verified');return True
        broker=self.broker(base,client,poll_seconds=60,owner_fence_factory=fence,verify_runtime_exit=verify)
        with broker.request('hermes','model'):self.assertEqual(events,['fence-acquired','model-exit-verified'])
        self.assertEqual(events,['fence-acquired','model-exit-verified'])
        broker.close()
        self.assertTrue(client.released)
        self.assertEqual(events,['fence-acquired','model-exit-verified','model-exit-verified','fence-released'])

    def test_owner_baseline_must_be_clear_before_comfy_reservation(self):
        from comfy_bridge.capacity import SafeRefusal
        events=[];client=Client()
        @contextmanager
        def fence():
            events.append('acquired')
            try:yield
            finally:events.append('released')
        broker=self.broker(Coordinator(),client,owner_fence_factory=fence,verify_runtime_exit=lambda:False)
        with self.assertRaisesRegex(SafeRefusal,'empty state'):
            with broker.request('hermes','model'):pass
        self.assertFalse(client.acquired);self.assertEqual(events,['acquired','released'])
        broker.close()

    def test_confirmed_rejected_acquisition_releases_owner_fence(self):
        from comfy_bridge.capacity import SafeRefusal
        events=[]
        @contextmanager
        def fence():
            events.append('acquired')
            try:yield
            finally:events.append('released')
        class Rejected(Client):
            def acquire(self):
                self.known_unacquired=True
                raise RuntimeError('not acquired')
        broker=self.broker(Coordinator(),Rejected(),owner_fence_factory=fence)
        with self.assertRaises(SafeRefusal):
            with broker.request('hermes','model'):pass
        self.assertEqual(events,['acquired','released']);broker.close()
    def test_invalid_close_timeout_has_no_lifecycle_effect(self):
        broker=self.broker(Coordinator(),Client())
        with self.assertRaises(ValueError):broker.close(timeout=-1)
        self.assertFalse(broker.shutdown_event.is_set());self.assertIsNone(broker.error)
        broker.close()
    def test_missing_or_invalid_queue_state_cannot_admit(self):
        for value in (None,-1,True,'0'):
            class BadQueue(Client):
                def action(self,name):
                    state=super().action(name)
                    if value is None:state.pop('queued')
                    else:state['queued']=value
                    return state
            c=BadQueue();broker=self.broker(Coordinator(),c)
            with self.subTest(value=value):
                with self.assertRaisesRegex(RuntimeError,'queue status'):
                    with broker.request('hermes','model'):self.fail('admitted')
                self.assertFalse(c.acquired)
            broker.close()
    def test_suppressed_unload_failure_does_not_release(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        with broker.request('hermes','model'):pass
        @contextmanager
        def suppress(*args,**kwargs):
            try:yield
            except RuntimeError:pass
        base.maintenance=suppress
        def fail_after_unload(model):base.resident=False;raise RuntimeError('unload failed')
        base.runtimes['hermes'].unload=fail_after_unload
        with self.assertRaisesRegex(RuntimeError,'suppressed a runtime unload failure'):broker.close()
        self.assertFalse(c.released);self.assertIsNotNone(broker.error)
    def test_persistent_load_holds_lease_until_comfy_job_arrives(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,idle_seconds=60)
        with broker.request('hermes','model',require_resident=True):
            self.assertTrue(c.acquired);self.assertFalse(c.released)
        self.assertFalse(c.released);self.assertTrue(base.resident)
        c.queued=1
        deadline=time.monotonic()+2
        while not c.released and time.monotonic()<deadline:time.sleep(.01)
        self.assertTrue(c.released);self.assertFalse(base.resident)
        self.assertEqual(base.events,['start','request-finished','maintenance-start','unload','maintenance-verified'])
        broker.close()
    def test_queued_explicit_load_retains_model_then_yields_to_waiting_hermes(self):
        class WaitingClient(Client):
            waiting=0
            def action(self,name):
                state=super().action(name);state['waiting']=self.waiting;return state
        client=WaitingClient();base=Coordinator();broker=self.broker(base,client,idle_seconds=60)
        with broker.request('hermes','model',require_resident=True,queued_client=client):
            self.assertTrue(client.acquired)
        self.assertFalse(client.released);self.assertTrue(base.resident)
        client.waiting=1
        deadline=time.monotonic()+2
        while not client.released and time.monotonic()<deadline:time.sleep(.01)
        self.assertTrue(client.released);self.assertFalse(base.resident)
        broker.close()
    def test_request_failure_preserves_reservation(self):
        c=Client();base=Coordinator();broker=self.broker(base,c)
        with self.assertRaises(RuntimeError):
            with broker.request('hermes','model'):raise RuntimeError('upstream outcome unknown')
        self.assertFalse(c.released);self.assertTrue(c.stop.is_set())
        broker.close()
    def test_lost_release_reply_is_reconciled_only_with_matching_receipt(self):
        class LostReply(Client):
            release_requested=False
            def release(self,*,model_tree_exited):
                assert model_tree_exited
                self.released=True;self.release_requested=True
                raise OSError('reply lost')
            def confirm_release(self):
                if not self.released:return False
                self.release_requested=False
                return True
        c=LostReply();broker=self.broker(Coordinator(),c,poll_seconds=60)
        with broker.request('hermes','model'):pass
        with self.assertRaisesRegex(OSError,'reply lost'):broker.close()
        self.assertIs(broker.client,c);broker.close();self.assertIsNone(broker.client)
    def test_free_status_without_release_receipt_keeps_uncertain_client(self):
        class Unconfirmed(Client):
            release_requested=True
            def confirm_release(self):return False
        c=Unconfirmed();c.released=True;broker=self.broker(Coordinator(),c,poll_seconds=60);broker.client=c
        with self.assertRaisesRegex(RuntimeError,'Cannot verify the broker reservation'):broker.close()
        self.assertIs(broker.client,c);self.assertIsNotNone(broker.error)
    def test_suppressed_request_failure_is_still_uncertain(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        @contextmanager
        def suppress(*args,**kwargs):
            try:yield
            except RuntimeError:pass
        base.request=suppress
        with self.assertRaisesRegex(RuntimeError,'suppressed a runtime request failure'):
            with broker.request('hermes','model'):raise RuntimeError('backend failed')
        self.assertFalse(c.released);self.assertIsNotNone(broker.error);broker.close()
    def test_explicit_recovery_verifies_exit_and_allows_later_admission(self):
        clients=[Client(),Client()];first=clients[0];base=Coordinator()
        broker=ComfyCoordinatedBroker(base,lambda:clients.pop(0),ensure_capacity=lambda *_:None,
                                      verify_runtime_exit=lambda:True,poll_seconds=60)
        with self.assertRaisesRegex(RuntimeError,'unknown outcome'):
            with broker.request('hermes','model'):raise RuntimeError('unknown outcome')
        self.assertFalse(first.released)
        self.assertTrue(broker.recover()['ok']);self.assertTrue(first.released);self.assertIsNone(broker.error)
        with broker.request('hermes','model'):pass
        broker.close()
    def test_watcher_does_not_clear_a_client_held_for_recovery(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,idle_seconds=0,poll_seconds=.01)
        with self.assertRaises(RuntimeError):
            with broker.request('hermes','model'):raise RuntimeError('unknown outcome')
        time.sleep(.05)
        self.assertIs(broker.client,c);self.assertFalse(c.released);self.assertIsNotNone(broker.error)
        self.assertTrue(broker.recover()['ok']);self.assertTrue(c.released);broker.close()
    def test_watcher_stays_available_after_recovery(self):
        class FlakyClient(Client):
            fail=False
            def action(self,name):
                if self.fail:raise RuntimeError('status unavailable')
                return super().action(name)
        first=FlakyClient();second=Client();clients=[first,second];base=Coordinator()
        broker=ComfyCoordinatedBroker(base,lambda:clients.pop(0),ensure_capacity=lambda *_:None,
                                      verify_runtime_exit=lambda:True,poll_seconds=.01,idle_seconds=60)
        try:
            with broker.request('hermes','model'):pass
            watcher=broker.monitor;first.fail=True;deadline=time.monotonic()+2
            while broker.error is None and time.monotonic()<deadline:time.sleep(.01)
            self.assertIsNotNone(broker.error);self.assertTrue(watcher.is_alive())
            first.fail=False;broker.recover();base.resident=True
            with broker.request('hermes','model'):pass
            self.assertIs(broker.monitor,watcher);self.assertTrue(watcher.is_alive())
        finally:broker.close()
    def test_explicit_recovery_retains_hold_without_exit_proof(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60,verify_runtime_exit=lambda:False)
        with self.assertRaises(RuntimeError):
            with broker.request('hermes','model'):raise RuntimeError('unknown outcome')
        with self.assertRaisesRegex(RuntimeError,'process exit has not been verified'):broker.recover()
        self.assertFalse(c.released);self.assertIsNotNone(broker.error)
        broker.verify_runtime_exit=lambda:True;broker.close()
    def test_recovery_checks_unhealthy_client_even_before_watcher_sets_error(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        with broker.request('hermes','model'):pass
        c.lost.set();self.assertIsNone(broker.error)
        self.assertTrue(broker.recover()['ok']);self.assertTrue(c.released);broker.close()
    def test_capacity_failure_retains_client_for_explicit_safe_close(self):
        c=Client();base=Coordinator()
        def fail(*args):raise RuntimeError('capacity unavailable')
        broker=ComfyCoordinatedBroker(base,lambda:c,ensure_capacity=fail,verify_runtime_exit=lambda:True)
        with self.assertRaisesRegex(RuntimeError,'capacity unavailable'):
            with broker.request('hermes','model'):pass
        self.assertIs(broker.client,c)
        self.assertFalse(c.released)
        broker.close()
        self.assertTrue(c.released)
    def test_definite_capacity_rejection_cleans_up_and_allows_later_request(self):
        clients=[Client(),Client()];first=clients[0];base=Coordinator();calls=[]
        def capacity(*_):
            calls.append(1)
            if len(calls)==1:raise CapacityRejected('insufficient headroom')
        broker=ComfyCoordinatedBroker(base,lambda:clients.pop(0),ensure_capacity=capacity,
                                      verify_runtime_exit=lambda:True,poll_seconds=60)
        with self.assertRaisesRegex(CapacityRejected,'insufficient headroom'):
            with broker.request('hermes','model'):pass
        self.assertTrue(first.released);self.assertIsNone(broker.error);self.assertIsNone(broker.client)
        with broker.request('hermes','model'):pass
        broker.close()
    def test_false_capacity_result_refuses_request(self):
        c=Client();base=Coordinator()
        broker=ComfyCoordinatedBroker(base,lambda:c,ensure_capacity=lambda *_:False,
                                      verify_runtime_exit=lambda:True,poll_seconds=60)
        with self.assertRaisesRegex(CapacityRejected,'policy refused'):
            with broker.request('hermes','model'):self.fail('request was admitted')
        self.assertNotIn('start',base.events);self.assertTrue(c.released);broker.close()
    def test_capacity_rejection_from_request_body_remains_uncertain(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        with self.assertRaises(CapacityRejected):
            with broker.request('hermes','model'):raise CapacityRejected('body outcome unknown')
        self.assertFalse(c.released);self.assertTrue(c.stop.is_set());self.assertIsNotNone(broker.error)
        broker.close()
    def test_heartbeat_lost_during_capacity_never_starts_request(self):
        c=Client();base=Coordinator()
        broker=ComfyCoordinatedBroker(base,lambda:c,ensure_capacity=lambda *_:c.lost.set(),verify_runtime_exit=lambda:True)
        with self.assertRaisesRegex(RuntimeError,'heartbeat lost'):
            with broker.request('hermes','model'):self.fail('request was admitted')
        self.assertNotIn('start',base.events)
        self.assertEqual(broker.error,'reservation heartbeat lost during capacity preparation')
        broker.close()
    def test_comfy_queue_arriving_during_capacity_preempts_request(self):
        c=Client();base=Coordinator()
        broker=ComfyCoordinatedBroker(base,lambda:c,ensure_capacity=lambda *_:setattr(c,'queued',1),
                                      verify_runtime_exit=lambda:True,poll_seconds=60)
        with self.assertRaisesRegex(RuntimeError,'queued work'):
            with broker.request('hermes','model'):self.fail('request should not start')
        self.assertNotIn('start',base.events);self.assertTrue(c.released)
        broker.close()
    def test_comfy_queue_arriving_during_coordinator_entry_never_forwards(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        @contextmanager
        def enter(*args,**kwargs):
            c.queued=1;yield
        base.request=enter
        with self.assertRaisesRegex(RuntimeError,'changed before runtime request'):
            with broker.request('hermes','model'):self.fail('request forwarded')
        self.assertFalse(c.released);self.assertTrue(c.stop.is_set())
        c.queued=0;broker.close()
    def test_heartbeat_loss_during_request_marks_outcome_uncertain(self):
        c=Client();base=Coordinator();broker=self.broker(base,c)
        with self.assertRaisesRegex(RuntimeError,'outcome requires recovery'):
            with broker.request('hermes','model'):c.lost.set()
        self.assertFalse(c.released);self.assertTrue(c.stop.is_set())
        broker.close()
    def test_heartbeat_loss_during_coordinator_exit_is_not_reported_as_success(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        @contextmanager
        def request(*args,**kwargs):
            yield
            c.lost.set()
        base.request=request
        with self.assertRaisesRegex(RuntimeError,'lost while finishing runtime request'):
            with broker.request('hermes','model'):pass
        self.assertFalse(c.released);self.assertTrue(c.stop.is_set())
        c.lost.clear();broker.close()
    def test_shutdown_during_request_is_not_reported_as_success(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        with self.assertRaisesRegex(RuntimeError,'closing or requires recovery'):
            with broker.request('hermes','model'):broker.shutdown_event.set()
        self.assertFalse(c.released);self.assertTrue(c.stop.is_set());broker.close()
    def test_ambiguous_acquire_retains_client_for_reconciliation(self):
        class AmbiguousClient(Client):
            def acquire(self):
                self.acquired=True
                raise TimeoutError('response lost')
        c=AmbiguousClient();base=Coordinator();broker=self.broker(base,c)
        with self.assertRaises(TimeoutError):
            with broker.request('hermes','model'):pass
        self.assertIs(broker.client,c)
        broker.close()
        self.assertTrue(c.released)
    def test_definite_acquire_rejection_allows_later_retry(self):
        class RejectedClient(Client):
            def acquire(self):
                self.known_unacquired=True
                raise RuntimeError('reservation rejected')
        clients=[RejectedClient(),Client()];base=Coordinator()
        broker=ComfyCoordinatedBroker(base,lambda:clients.pop(0),ensure_capacity=lambda *_:None,verify_runtime_exit=lambda:True)
        with self.assertRaisesRegex(RuntimeError,'rejected'):
            with broker.request('hermes','model'):pass
        self.assertIsNone(broker.client);self.assertIsNone(broker.error)
        with broker.request('hermes','model'):pass
        broker.close()
    def test_unload_failure_preserves_reservation(self):
        c=Client();base=Coordinator();broker=self.broker(base,c)
        def fail(_):raise RuntimeError('unload uncertain')
        base.runtimes['hermes'].unload=fail
        with broker.request('hermes','model'):pass
        with self.assertRaises(RuntimeError):broker.close()
        self.assertFalse(c.released);self.assertTrue(c.stop.is_set())
    def test_interrupted_close_retains_uncertainty(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        def interrupt(_):raise KeyboardInterrupt('interrupted')
        base.runtimes['hermes'].unload=interrupt
        with broker.request('hermes','model'):pass
        with self.assertRaises(KeyboardInterrupt):broker.close()
        self.assertTrue(c.stop.is_set());self.assertEqual(broker.error,'KeyboardInterrupt')
        self.assertFalse(c.released)
    def test_interrupted_close_while_waiting_preserves_heartbeat(self):
        class InterruptedLock:
            def acquire(self,timeout):raise KeyboardInterrupt('lock interrupted')
        c=Client();broker=self.broker(Coordinator(),c);broker.client=c;broker.lock=InterruptedLock()
        with self.assertRaises(KeyboardInterrupt):broker.close()
        self.assertFalse(c.stop.is_set());self.assertIsNone(broker.error)
        self.assertTrue(broker.shutdown_event.is_set())
    def test_request_lock_wait_has_a_bounded_timeout(self):
        broker=self.broker(Coordinator(),Client(),poll_seconds=60)
        held=threading.Event();release=threading.Event()
        def holder():
            with broker.lock:
                held.set();release.wait(3)
        thread=threading.Thread(target=holder);thread.start()
        try:
            self.assertTrue(held.wait(1));start=time.monotonic()
            with self.assertRaisesRegex(RuntimeError,'Broker is busy'):
                with broker.request('hermes','model',timeout=.05):pass
            self.assertLess(time.monotonic()-start,1)
        finally:release.set();thread.join(3)
        broker.close()
    def test_close_lock_wait_is_bounded_and_preserves_heartbeat(self):
        c=Client();c.acquired=True;broker=self.broker(Coordinator(),c,poll_seconds=60);broker.client=c
        held=threading.Event();release=threading.Event()
        def holder():
            with broker.lock:
                held.set();release.wait(3)
        thread=threading.Thread(target=holder);thread.start()
        try:
            self.assertTrue(held.wait(1));start=time.monotonic()
            with self.assertRaisesRegex(RuntimeError,'Broker is busy'):broker.close(timeout=.05)
            self.assertLess(time.monotonic()-start,1);self.assertFalse(c.stop.is_set())
            self.assertIsNone(broker.error);self.assertTrue(broker.shutdown_event.is_set())
        finally:release.set();thread.join(3)
        broker.close()
    def test_close_timeout_keeps_heartbeat_until_active_request_exits(self):
        c=Client();broker=self.broker(Coordinator(),c,poll_seconds=60)
        entered=threading.Event();release=threading.Event();errors=[]
        def run_request():
            try:
                with broker.request('hermes','model'):
                    entered.set();release.wait(3)
            except Exception as exc:errors.append(str(exc))
        thread=threading.Thread(target=run_request);thread.start()
        try:
            self.assertTrue(entered.wait(1))
            with self.assertRaisesRegex(RuntimeError,'Broker is busy'):broker.close(timeout=.05)
            self.assertFalse(c.stop.is_set());self.assertFalse(c.released)
        finally:release.set();thread.join(3)
        self.assertFalse(thread.is_alive());self.assertTrue(errors)
        self.assertTrue(c.stop.is_set());self.assertIsNotNone(broker.error)
        broker.close()
    def test_silent_unload_failure_never_releases_reservation(self):
        c=Client();base=Coordinator();broker=self.broker(base,c)
        base.runtimes['hermes'].unload=lambda model:None
        with broker.request('hermes','model'):pass
        with self.assertRaisesRegex(RuntimeError,'not fully unloaded'):broker.close()
        self.assertTrue(base.resident);self.assertFalse(c.released)
    def test_unverified_model_process_exit_never_releases_reservation(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,verify_runtime_exit=lambda:False)
        with broker.request('hermes','model'):pass
        with self.assertRaisesRegex(RuntimeError,'process exit has not been verified'):broker.close()
        self.assertFalse(base.resident);self.assertFalse(c.released)
    def test_missing_process_exit_verifier_never_releases_reservation(self):
        c=Client();base=Coordinator()
        broker=ComfyCoordinatedBroker(base,lambda:c,ensure_capacity=lambda *_:None,poll_seconds=60)
        with broker.request('hermes','model'):pass
        with self.assertRaisesRegex(RuntimeError,'process exit has not been verified'):broker.close()
        self.assertFalse(c.released)
    def test_unclassified_maintenance_is_refused(self):
        broker=self.broker(Coordinator(),Client())
        with self.assertRaisesRegex(RuntimeError,'not admitted'):
            with broker.maintenance('hermes'):pass
    def test_named_maintenance_requires_verified_reservation(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        with self.assertRaisesRegex(RuntimeError,'requires an active'):
            with broker.maintenance('hermes',unloaded_model='model'):pass
        with broker.request('hermes','model'):pass
        with broker.maintenance('hermes',unloaded_model='model'):base.unload('model')
        broker.close()
    def test_named_maintenance_is_refused_during_recovery_hold(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        with broker.request('hermes','model'):pass
        broker.error='uncertain'
        with self.assertRaisesRegex(RuntimeError,'requires recovery'):
            with broker.maintenance('hermes',unloaded_model='model'):pass
        broker.close()
    def test_lost_reservation_before_maintenance_records_hold(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        with broker.request('hermes','model'):pass
        c.lost.set()
        with self.assertRaisesRegex(RuntimeError,'heartbeat lost'):
            with broker.maintenance('hermes',unloaded_model='model'):pass
        self.assertIsNotNone(broker.error);self.assertTrue(c.stop.is_set())
        c.lost.clear();broker.close()
    def test_heartbeat_loss_during_maintenance_admission_never_forwards(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        with broker.request('hermes','model'):pass
        @contextmanager
        def lose_heartbeat(*args,**kwargs):
            c.lost.set();yield
        base.maintenance=lose_heartbeat
        with self.assertRaisesRegex(RuntimeError,'lost before runtime maintenance'):
            with broker.maintenance('hermes',unloaded_model='model'):self.fail('maintenance forwarded')
        self.assertTrue(c.stop.is_set())
        c.lost.clear();broker.close()
    def test_ownership_change_during_maintenance_admission_never_forwards(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        with broker.request('hermes','model'):pass
        original=base.maintenance
        @contextmanager
        def change(*args,**kwargs):
            c.released=True;yield
        base.maintenance=change
        with self.assertRaisesRegex(RuntimeError,'changed before runtime maintenance'):
            with broker.maintenance('hermes',unloaded_model='model'):self.fail('maintenance forwarded')
        self.assertTrue(c.stop.is_set());c.released=False;base.maintenance=original
        broker.close()
    def test_lost_ownership_prevents_runtime_unload(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,idle_seconds=60)
        with broker.request('hermes','model'):pass
        c.released=True
        with self.assertRaisesRegex(RuntimeError,'verify the broker reservation'):
            broker.close()
        self.assertTrue(base.resident)
    def test_closed_broker_refuses_new_requests(self):
        broker=self.broker(Coordinator(),Client());broker.close()
        with self.assertRaisesRegex(RuntimeError,'closed'):
            with broker.request('hermes','model'):pass
    def test_close_waits_for_watcher_to_stop(self):
        c=Client();broker=self.broker(Coordinator(),c,poll_seconds=60)
        with broker.request('hermes','model'):pass
        watcher=broker.monitor;self.assertTrue(watcher.is_alive())
        broker.close();self.assertFalse(watcher.is_alive())
    def test_reentrant_operation_cannot_evict_active_request(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        with broker.request('hermes','model'):
            with self.assertRaisesRegex(RuntimeError,'Reentrant broker operations'):
                broker.recover()
            with self.assertRaisesRegex(RuntimeError,'Reentrant broker operations'):
                with broker.request('hermes','model'):pass
            with self.assertRaisesRegex(RuntimeError,'Reentrant broker operations'):
                broker.close()
            self.assertFalse(broker.shutdown_event.is_set());self.assertIsNone(broker.error)
            self.assertFalse(c.released);self.assertTrue(base.resident)
        broker.close()
    def test_healthy_lease_recovery_requires_coordinator_readiness(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        with broker.request('hermes','model'):pass
        base.readiness=lambda:{'ready':False}
        with self.assertRaisesRegex(RuntimeError,'coordinator requires recovery'):broker.recover()
        self.assertFalse(c.released);self.assertIsNone(broker.error)
        base.readiness=lambda:{'ready':True}
        broker.close()
    def test_no_client_recovery_does_not_hide_persisted_reservation(self):
        c=Client();c.record_store=SimpleNamespace(read=lambda:{'phase':'release_requested'})
        broker=self.broker(Coordinator(),c)
        with self.assertRaisesRegex(RuntimeError,'persisted reservation requires'):
            broker.recover()
        self.assertFalse(broker.readiness()['ready'])
        self.assertIn('persisted reservation',broker.readiness()['reason'])
        with self.assertRaisesRegex(RuntimeError,'persisted reservation requires'):
            with broker.request('hermes','model'):self.fail('admitted')
        self.assertIsNone(broker.client);self.assertIsNone(broker.error)
        broker.close()
    def test_recovery_interrupted_after_release_can_finish(self):
        class ConfirmingClient(Client):
            release_confirmed=False
            def release(self,*,model_tree_exited):
                super().release(model_tree_exited=model_tree_exited);self.release_confirmed=True
            def confirm_release(self):return self.release_confirmed
        c=ConfirmingClient();c.acquired=True;broker=self.broker(Coordinator(),c,poll_seconds=60)
        broker.client=c;broker.error='earlier uncertainty';original=broker._evict_and_release
        def interrupt():original();raise KeyboardInterrupt('after release')
        with patch.object(broker,'_evict_and_release',side_effect=interrupt):
            with self.assertRaises(KeyboardInterrupt):broker.recover()
        self.assertIsNone(broker.client);self.assertIs(broker.completed_client,c)
        self.assertTrue(broker.recover()['ok']);self.assertIsNone(broker.error);broker.close()
    def test_record_creation_race_does_not_retain_fresh_client(self):
        from gpu_runtime.comfy_client import ReservationClient
        class Store:
            def read(self):raise FileNotFoundError()
            def save(self,_):raise RuntimeError('previous reservation requires recovery')
        actions=[]
        def transport(body):
            actions.append(body['action'])
            return {'state':'free','worker':'running','queued':0}
        c=ReservationClient(transport,record_store=Store(),purpose='broker')
        broker=ComfyCoordinatedBroker(Coordinator(),lambda:c,ensure_capacity=lambda *_:None,verify_runtime_exit=lambda:True)
        with self.assertRaisesRegex(RuntimeError,'previous reservation'):
            with broker.request('hermes','model'):self.fail('admitted')
        self.assertIsNone(broker.client);self.assertIsNone(broker.error);self.assertEqual(actions,['status'])
        broker.close()
    def test_watcher_rechecks_shutdown_after_waiting_for_lock(self):
        class ShutdownBetweenWaitAndLock:
            def wait(self,timeout):return False
            def is_set(self):return True
        class MustNotContact(Client):
            def action(self,name):raise AssertionError('watcher contacted client after shutdown')
        client=MustNotContact();broker=self.broker(Coordinator(),client)
        broker.client=client;broker.shutdown_event=ShutdownBetweenWaitAndLock()
        thread=threading.Thread(target=broker._watch,daemon=True);thread.start();thread.join(2)
        self.assertFalse(thread.is_alive());self.assertIsNone(broker.error)
    def test_readiness_reports_bridge_and_closed_state(self):
        c=Client();base=Coordinator();broker=self.broker(base,c)
        self.assertEqual(broker.lock_path,base.lock_path)
        self.assertTrue(broker.readiness()['ready'])
        c.queued=1
        self.assertFalse(broker.readiness()['ready'])
        broker.close()
        self.assertEqual(broker.readiness()['state'],'hold')
    def test_readiness_rejects_reservation_without_live_watcher(self):
        c=Client();c.acquired=True;broker=self.broker(Coordinator(),c,poll_seconds=60)
        broker.client=c
        status=broker.readiness()
        self.assertFalse(status['ready']);self.assertIn('watcher',status['reason'])
        broker.close()
    def test_stopped_comfy_worker_blocks_admission(self):
        class StoppedClient(Client):
            def action(self,name):return {**super().action(name),'worker':'stopped'}
        c=StoppedClient();base=Coordinator();broker=self.broker(base,c,poll_seconds=60)
        self.assertFalse(broker.readiness()['ready'])
        with self.assertRaisesRegex(RuntimeError,'worker stopped'):
            with broker.request('hermes','model'):self.fail('request was admitted')
        self.assertNotIn('start',base.events)
    def test_readiness_waits_for_comfy_worker_start(self):
        class StartingClient(Client):
            def action(self,name):return {**super().action(name),'worker':'not-started'}
        broker=self.broker(Coordinator(),StartingClient())
        self.assertFalse(broker.readiness()['ready'])
    def test_readiness_rejects_older_bridge_without_worker_health(self):
        class OlderClient(Client):
            def action(self,name):
                state=super().action(name);state.pop('worker');return state
        broker=self.broker(Coordinator(),OlderClient())
        self.assertFalse(broker.readiness()['ready'])
    def test_older_bridge_is_rejected_before_acquiring_a_reservation(self):
        class OlderClient(Client):
            def action(self,name):
                state=super().action(name);state.pop('worker');return state
        client=OlderClient();broker=self.broker(Coordinator(),client)
        with self.assertRaisesRegex(RuntimeError,'worker health is unavailable'):
            with broker.request('hermes','model'):pass
        self.assertFalse(client.acquired);self.assertIsNone(broker.client);self.assertIsNone(broker.error)
    def test_queued_comfy_work_preempts_new_request(self):
        c=Client();base=Coordinator();broker=self.broker(base,c,idle_seconds=60,poll_seconds=60)
        with broker.request('hermes','model'):pass
        c.queued=1
        with self.assertRaisesRegex(RuntimeError,'queued work'):
            with broker.request('hermes','model'):pass
        self.assertTrue(c.released);self.assertFalse(base.resident)
        broker.close()
    def test_watcher_stays_alive_between_consecutive_reservations(self):
        clients=[Client(),Client()];base=Coordinator()
        broker=ComfyCoordinatedBroker(base,lambda:clients.pop(0),ensure_capacity=lambda *_:None,verify_runtime_exit=lambda:True,poll_seconds=.01)
        try:
            with broker.request('hermes','model'):pass
            first=broker.client;first.queued=1
            deadline=time.monotonic()+2
            while broker.client is not None and time.monotonic()<deadline:time.sleep(.01)
            self.assertIsNone(broker.client)
            watcher=broker.monitor;self.assertTrue(watcher.is_alive())
            base.resident=True
            with broker.request('hermes','model'):pass
            second=broker.client;second.queued=1
            deadline=time.monotonic()+2
            while broker.client is not None and time.monotonic()<deadline:time.sleep(.01)
            self.assertTrue(second.released);self.assertIsNone(broker.client)
            self.assertIs(watcher,broker.monitor)
        finally:broker.close()
    def test_monitor_reservation_cannot_be_misidentified_as_broker(self):
        c=Client();c.purpose='monitor';broker=self.broker(Coordinator(),c)
        with self.assertRaisesRegex(RuntimeError,'broker-specific'):
            with broker.request('hermes','model'):pass
        self.assertFalse(c.acquired)


    def test_staged_adapter_with_actual_experimental_coordinator(self):
        path=Path(__file__).resolve().parents[1]/'broker'/'admission.py'
        if not path.is_file():self.skipTest('Experimental coordinator source unavailable')
        import sys
        spec=importlib.util.spec_from_file_location('candidate_admission_fixture',path)
        module=importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules,{'candidate_admission_fixture':module}):
            spec.loader.exec_module(module)
            class Runtime:
                name='hermes'
                def __init__(self):self.residents={'model'}
                def snapshot(self):return module.Snapshot(frozenset(self.residents),False)
                def unload(self,model):self.residents.remove(model)
            with tempfile.TemporaryDirectory() as folder:
                runtime=Runtime();base=module.Coordinator(Path(folder)/'admission.lock',[runtime])
                client=Client();broker=self.broker(base,client,idle_seconds=60)
                with broker.request('hermes','model',require_resident=True):pass
                client.queued=1
                deadline=time.monotonic()+3
                while not client.released and time.monotonic()<deadline:time.sleep(.01)
                self.assertTrue(client.released);self.assertFalse(runtime.residents)
                broker.close()

    def test_actual_coordinator_uncertain_record_prevents_guessed_recovery(self):
        path=Path(__file__).resolve().parents[1]/'broker'/'admission.py'
        if not path.is_file():self.skipTest('Experimental coordinator source unavailable')
        import sys
        spec=importlib.util.spec_from_file_location('candidate_uncertain_fixture',path)
        module=importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules,{'candidate_uncertain_fixture':module}):
            spec.loader.exec_module(module)
            class Runtime:
                name='hermes'
                def snapshot(self):return module.Snapshot(frozenset({'model'}),False)
                def unload(self,model):raise AssertionError('uncertain work must not be unloaded')
            with tempfile.TemporaryDirectory() as folder:
                base=module.Coordinator(Path(folder)/'admission.lock',[Runtime()])
                client=Client();broker=self.broker(base,client,poll_seconds=60)
                with self.assertRaisesRegex(RuntimeError,'unknown outcome'):
                    with broker.request('hermes','model'):raise RuntimeError('unknown outcome')
                self.assertTrue(base.uncertain_path.exists())
                with self.assertRaises(module.AdmissionError):broker.recover()
                self.assertTrue(base.uncertain_path.exists());self.assertFalse(client.released)
                with self.assertRaises(module.AdmissionError):broker.close()

    def test_empty_residents_do_not_bypass_actual_coordinator_uncertainty(self):
        path=Path(__file__).resolve().parents[1]/'broker'/'admission.py'
        if not path.is_file():self.skipTest('Experimental coordinator source unavailable')
        import sys
        spec=importlib.util.spec_from_file_location('candidate_empty_fixture',path)
        module=importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules,{'candidate_empty_fixture':module}):
            spec.loader.exec_module(module)
            class Runtime:
                name='hermes'
                def snapshot(self):return module.Snapshot(frozenset(),False)
                def unload(self,model):raise AssertionError('no resident')
            with tempfile.TemporaryDirectory() as folder:
                base=module.Coordinator(Path(folder)/'admission.lock',[Runtime()]);base._mark_uncertain()
                client=Client();client.acquired=True;broker=self.broker(base,client,poll_seconds=60)
                broker.client=client;broker.error='uncertain'
                with self.assertRaisesRegex(RuntimeError,'coordinator is not ready'):broker.recover()
                self.assertTrue(base.uncertain_path.exists());self.assertFalse(client.released)


if __name__=='__main__':unittest.main()
