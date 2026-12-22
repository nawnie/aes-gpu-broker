import heapq
import threading
import time
import unittest
import tempfile
import asyncio
import json
import os
import ast
import copy
import typing
from pathlib import Path
from types import SimpleNamespace
from comfy_bridge.reservation import ReservationGate, FileJournal
from comfy_bridge.service import Bridge, register_routes
from comfy_bridge import wire
from gpu_runtime.comfy_client import ReservationClient, LeaseRecord, recover_abandoned, local_client, RequestNotSent, BridgeRejected
from comfy_bridge.secret import load_or_create
from unittest.mock import patch
import sys
import importlib.util
import types
import urllib.error


class Queue:
    def __init__(self):
        self.mutex=threading.RLock();self.not_empty=threading.Condition(self.mutex)
        self.queue=[];self.currently_running={};self.flags={};self.task_counter=0
        self.server=SimpleNamespace(queue_updated=lambda:None)
    def put(self,item):
        with self.not_empty:
            heapq.heappush(self.queue,item);self.not_empty.notify_all()
    def get(self,timeout=None):
        raise AssertionError('original fake queue not patched')
    def get_flags(self,reset=True):
        with self.mutex:
            result=self.flags.copy()
            if reset:self.flags.clear()
            return result
    def task_done(self,item_id,*args,**kwargs):
        with self.mutex:self.currently_running.pop(item_id,None)


def actual_comfy_queue():
    path=Path(r'F:\Comfy-Desktop\ComfyUI-Installs\ComfyUI\ComfyUI\execution.py')
    if not path.is_file():raise unittest.SkipTest('Current ComfyUI source unavailable')
    tree=ast.parse(path.read_text(encoding='utf-8'))
    node=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=='PromptQueue')
    env={'threading':threading,'heapq':heapq,'copy':copy,'NamedTuple':typing.NamedTuple,'Literal':typing.Literal,'List':typing.List,'Optional':typing.Optional,'MAXIMUM_HISTORY_SIZE':10000}
    exec(compile(ast.Module(body=[node],type_ignores=[]),str(path),'exec'),env)
    return env['PromptQueue']


def fake_worker_waiting(gate):
    # Sequential zero-timeout fixtures cannot stay inside the next blocking get.
    # Model the worker having completed its loop and entered that wait; the
    # separate threaded timeout test exercises this transition without a mock.
    with gate.queue.not_empty:
        gate.worker_tail=False


class ReservationTests(unittest.TestCase):
    def setUp(self):
        self.q=Queue();self.now=10;self.gate=ReservationGate(self.q,clock=lambda:self.now)
        self.token='a'*48
    def test_admission_rejects_running_queued_and_pending_flags(self):
        for attr,value in [('queue',[(1,'x')]),('currently_running',{1:'x'}),('flags',{'free_memory':True})]:
            setattr(self.q,attr,value)
            with self.assertRaises(RuntimeError):self.gate.acquire(self.token,'monitor')
            setattr(self.q,attr,[] if attr=='queue' else {})
    def test_comfy_hermes_comfy_are_admitted_in_arrival_order(self):
        self.q.put((1,'old'))
        state=self.gate.enqueue_wait(self.token,'monitor','a'*32)
        self.assertFalse(state['ready'])
        self.q.put((2,'new'))
        self.assertEqual(self.gate.get(timeout=0),((1,'old'),0))
        self.q.task_done(0)
        self.assertIsNone(self.gate.get(timeout=0))
        fake_worker_waiting(self.gate)
        with self.assertRaisesRegex(RuntimeError,'owner does not match'):
            self.gate.acquire(self.token,'other')
        self.gate.acquire(self.token,'monitor')
        self.assertIsNone(self.gate.get(timeout=0))
        fake_worker_waiting(self.gate)
        self.gate.release(self.token)
        self.assertEqual(self.gate.get(timeout=0),((2,'new'),1))

    def test_waiting_client_uses_bridge_actions_and_cancels(self):
        with tempfile.TemporaryDirectory() as temp:
            q=Queue();models=SimpleNamespace(unload_all_models=lambda:None)
            bridge=Bridge(q,models,Queue,Path(temp)/'journal.json','s'*64)
            bridge.install(cold_start=True)
            client=ReservationClient(bridge.action,purpose='broker')
            q.put((1,'old'))
            state=client.enqueue_wait('a'*32)
            self.assertEqual(state['position'],2)
            self.assertFalse(client.renew_wait()['ready'])
            self.assertTrue(client.cancel_wait()['cancelled'])
            self.assertEqual(bridge.gate.public_queue()['pending'],[{'kind':'comfy','id':'old'}])

    def test_shared_order_with_installed_comfy_queue_class(self):
        queue_type=actual_comfy_queue()
        queue=queue_type(SimpleNamespace(queue_updated=lambda:None))
        gate=ReservationGate(queue);token='a'*64
        old=(1,'old',{}, {}, [])
        new=(2,'new',{}, {}, [])
        queue.put(old);gate.enqueue_wait(token,'broker','a'*32);queue.put(new)
        item,number=gate.get(timeout=0);self.assertEqual(item[1],'old')
        with queue.not_empty:queue.currently_running.pop(number)
        fake_worker_waiting(gate)
        self.assertTrue(gate.renew_wait(token)['ready'])
        gate.acquire(token,'broker')
        self.assertIsNone(gate.get(timeout=0));fake_worker_waiting(gate)
        gate.release(token)
        self.assertEqual(gate.get(timeout=0)[0][1],'new')

    def test_public_queue_cancellation_is_targeted_and_does_not_interrupt_running_work(self):
        queue_type=actual_comfy_queue();queue=queue_type(SimpleNamespace(queue_updated=lambda:None))
        gate=ReservationGate(queue);token='b'*64
        queue.put((1,'first',{}, {}, []));queue.put((2,'second',{}, {}, []))
        gate.enqueue_wait(token,'broker','c'*32)
        self.assertTrue(gate.cancel_public_queued('comfy','first')['cancelled'])
        self.assertFalse(gate.cancel_public_queued('comfy','first')['cancelled'])
        self.assertTrue(gate.cancel_public_queued('hermes','c'*32)['cancelled'])
        self.assertFalse(gate.cancel_public_queued('hermes','c'*32)['cancelled'])
        self.assertEqual(gate.get(timeout=0)[0][1],'second')
        self.assertFalse(gate.cancel_public_queued('comfy','second')['cancelled'])
        self.assertEqual(len(queue.currently_running),1)

    def test_cancelled_waiter_unblocks_later_comfy_prompt(self):
        self.gate.enqueue_wait(self.token,'monitor','a'*32)
        self.assertEqual(self.gate.status()['waiting'],1)
        self.q.put((1,'new'))
        self.assertIsNone(self.gate.get(timeout=0))
        self.assertTrue(self.gate.cancel_wait(self.token)['cancelled'])
        self.assertEqual(self.gate.status()['waiting'],0)
        self.assertEqual(self.gate.get(timeout=0),((1,'new'),0))

    def test_waiter_expiry_unblocks_comfy_without_releasing_active_lease(self):
        self.gate.enqueue_wait(self.token,'monitor','a'*32)
        self.q.put((1,'new'));self.now+=31
        self.assertEqual(self.gate.get(timeout=0),((1,'new'),0))

    def test_eta_uses_recent_completed_comfy_history_and_refuses_unknown_hermes_duration(self):
        def history(seconds):
            return {'status':{'status_str':'success','completed':True,'messages':[
                ['execution_start',{'timestamp':1000}],['execution_success',{'timestamp':1000+seconds*1000}]]}}
        self.q.history={str(i):history(duration) for i,duration in enumerate([10,20,30])}
        self.q.put((1,'old'))
        first=self.gate.enqueue_wait('a'*64,'first','a'*32)
        self.assertEqual(first['eta_seconds'],20)
        second=self.gate.enqueue_wait('b'*64,'second','b'*32)
        self.assertIsNone(second['eta_seconds'])
        self.q.history={'only':history(10)}
        self.assertIsNone(self.gate.renew_wait('a'*64)['eta_seconds'])
    def test_queue_can_accept_but_not_start_during_reservation(self):
        self.gate.acquire(self.token,'monitor');self.q.put((1,'work'))
        self.assertIsNone(self.gate.get(timeout=0))
        fake_worker_waiting(self.gate)
        self.gate.release(self.token)
        self.assertEqual(self.gate.get(timeout=0),((1,'work'),0))
    def test_concurrent_reservation_and_worker_never_both_admit(self):
        for i in range(100):
            q=Queue();gate=ReservationGate(q);barrier=threading.Barrier(2);result=[]
            def acquire():
                barrier.wait()
                try:gate.acquire('b'*48,'monitor');result.append('reserved')
                except RuntimeError:result.append('busy')
            t=threading.Thread(target=acquire);t.start();barrier.wait();q.put((1,i));item=gate.get(timeout=0);t.join()
            self.assertFalse(item is not None and result==['reserved'])
    def test_expiry_quarantines_instead_of_automatically_releasing(self):
        self.gate.acquire(self.token,'monitor');self.now+=31;self.q.put((1,'work'))
        self.assertEqual(self.gate.status()['state'],'quarantined')
        self.assertIsNone(self.gate.get(timeout=0))
        with self.assertRaises(RuntimeError):self.gate.release(self.token)
        with self.assertRaises(RuntimeError):self.gate.acquire('b'*48,'other')
    def test_idempotent_acquire_and_token_ownership(self):
        self.gate.acquire(self.token,'monitor');self.gate.acquire(self.token,'monitor')
        with self.assertRaises(RuntimeError):self.gate.release('b'*48)
        self.gate.renew(self.token);self.gate.release(self.token)
        self.assertEqual(self.gate.status()['state'],'free')
    def test_release_receipt_is_exact_and_survives_another_owner(self):
        self.gate.acquire(self.token,'monitor')
        self.assertFalse(self.gate.release_receipt(self.token))
        self.gate.release(self.token)
        self.assertTrue(self.gate.release_receipt(self.token))
        self.assertFalse(self.gate.release_receipt('b'*48))
        self.gate.acquire('b'*48,'other')
        self.assertTrue(self.gate.release_receipt(self.token))
        self.assertFalse(self.gate.release_receipt('b'*48))
        self.assertFalse(ReservationGate(self.q).release_receipt(self.token))
    def test_release_receipt_history_is_bounded(self):
        tokens=[f'{i:064x}' for i in range(129)]
        for token in tokens:self.gate.acquire(token,'monitor');self.gate.release(token)
        self.assertEqual(len(self.gate.released_token_hashes),128)
        self.assertFalse(self.gate.release_receipt(tokens[0]))
        self.assertTrue(self.gate.release_receipt(tokens[-1]))
    def test_completed_identity_cannot_release_a_new_owner(self):
        self.gate.acquire(self.token,'first');self.gate.release(self.token)
        with self.assertRaisesRegex(RuntimeError,'cannot be reused'):
            self.gate.acquire(self.token,'second')
        self.assertTrue(self.gate.release_receipt(self.token))
        other='b'*48
        self.gate.acquire(other,'second')
        with self.assertRaises(RuntimeError):self.gate.release(self.token)
        self.assertEqual(self.gate.status()['owner'],'second')
        self.gate.release(other)
    def test_release_returns_frozen_result_even_if_next_owner_acquires(self):
        with tempfile.TemporaryDirectory() as folder:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(folder)/'lease','a'*64)
            bridge.install(cold_start=True);bridge.action({'action':'acquire','token':'b'*64,'owner':'first'})
            release=bridge.gate.release
            def new_owner_after_release(token):
                result=release(token);bridge.gate.acquire('c'*64,'second');return result
            with patch.object(bridge.gate,'release',side_effect=new_owner_after_release):
                result=bridge.action({'action':'release','token':'b'*64})
            self.assertEqual(result['state'],'free');self.assertEqual(bridge.gate.status()['owner'],'second')
    def test_published_then_failed_acquisition_never_retains_old_receipt(self):
        with tempfile.TemporaryDirectory() as folder:
            journal=FileJournal(Path(folder)/'lease');gate=ReservationGate(self.q,journal=journal)
            gate.acquire(self.token,'monitor');gate.release(self.token)
            self.assertTrue(gate.release_receipt(self.token))
            replacement='b'*48
            begin=journal.begin
            def fail_after_publish(token,owner):
                begin(token,owner);raise OSError('publication failure')
            with patch.object(journal,'begin',side_effect=fail_after_publish):
                with self.assertRaises(OSError):gate.acquire(replacement,'monitor')
            self.assertTrue(gate.release_receipt(self.token))
            self.assertEqual(gate.resume(replacement,'monitor')['state'],'reserved')
            self.assertFalse(gate.release_receipt(replacement))
            gate.release(replacement)
    def test_non_ascii_token_is_rejected_before_reservation(self):
        with self.assertRaises(ValueError):self.gate.acquire('é'*32,'monitor')
        self.assertEqual(self.gate.status()['state'],'free')
    def test_maintenance_flag_wakes_worker_without_starting_work(self):
        self.gate.acquire(self.token,'monitor');self.q.put((1,'work'));self.q.flags['free_memory']=True
        self.assertIsNone(self.gate.get(timeout=0))
        self.assertEqual(len(self.q.queue),1)
    def test_ordinary_maintenance_without_reservation_is_not_blocked(self):
        self.q.flags['free_memory']=True
        self.assertIsNone(self.gate.get(timeout=0))
    def test_unload_receipt_waits_until_worker_reenters_queue(self):
        self.gate.acquire(self.token,'monitor')
        self.gate.request_unload(self.token)
        with self.assertRaises(RuntimeError):self.gate.release(self.token)
        self.assertIsNone(self.gate.get(timeout=0))
        self.q.flags.clear()
        self.gate.unload_finished(True)
        self.assertEqual(self.gate.status()['maintenance'],'unloaded')
        self.assertIsNone(self.gate.get(timeout=0))
        self.assertEqual(self.gate.status()['maintenance'],'complete')
        fake_worker_waiting(self.gate)
        self.gate.release(self.token)
    def test_unconsumed_unload_can_be_cancelled_but_consumed_cannot(self):
        self.gate.acquire(self.token,'monitor');self.gate.request_unload(self.token)
        self.gate.cancel_unload(self.token);self.assertFalse(self.q.flags)
        self.gate.request_unload(self.token);self.q.flags.clear()
        with self.assertRaises(RuntimeError):self.gate.cancel_unload(self.token)
    def test_failed_unload_can_release_when_no_owned_model_started(self):
        self.gate.acquire(self.token,'monitor');self.gate.request_unload(self.token)
        self.assertIsNone(self.gate.get(timeout=0));self.q.flags.clear()
        self.gate.unload_finished(False)
        self.assertEqual(self.gate.status()['maintenance'],'failed')
        with self.assertRaisesRegex(RuntimeError,'worker has not finished'):self.gate.release(self.token)
        fake_worker_waiting(self.gate)
        self.gate.release(self.token)
    def test_other_thread_cannot_forge_unload_completion(self):
        self.gate.acquire(self.token,'monitor');self.gate.request_unload(self.token)
        self.assertIsNone(self.gate.get(timeout=0))
        t=threading.Thread(target=lambda:self.gate.unload_finished(True));t.start();t.join()
        self.assertEqual(self.gate.status()['maintenance'],'requested')
    def test_restart_quarantines_unfinished_reservation(self):
        with tempfile.TemporaryDirectory() as d:
            journal=FileJournal(Path(d)/'lease.json')
            gate=ReservationGate(self.q,journal=journal);gate.acquire(self.token,'monitor')
            restarted=ReservationGate(Queue(),journal=journal)
            self.assertEqual(restarted.status()['state'],'quarantined')
            with self.assertRaises(RuntimeError):restarted.acquire('b'*48,'other')
            with self.assertRaises(RuntimeError):restarted.release(self.token)
            with self.assertRaises(RuntimeError):restarted.resume('b'*48,'monitor')
            restarted.resume(self.token,'monitor')
            restarted.release(self.token)
            self.assertFalse(journal.exists())

    def test_dangling_journal_entry_forces_quarantine(self):
        with tempfile.TemporaryDirectory() as d:
            journal=FileJournal(Path(d)/'lease.json')
            try:os.symlink(str(Path(d)/'missing'),str(journal.path))
            except (OSError,NotImplementedError):self.skipTest('Creating a symlink is unavailable')
            self.assertFalse(journal.path.exists());self.assertTrue(journal.exists())
            gate=ReservationGate(Queue(),journal=journal)
            self.assertEqual(gate.status()['state'],'quarantined')
            with self.assertRaises(RuntimeError):gate.acquire(self.token,'monitor')

    def test_failed_acquire_with_created_marker_blocks_worker_dequeue(self):
        with tempfile.TemporaryDirectory() as d:
            journal=FileJournal(Path(d)/'lease.json');gate=ReservationGate(self.q,journal=journal)
            original=journal.begin
            def fail_after_marker(token,owner):
                original(token,owner)
                raise OSError('failed after publishing reservation marker')
            with patch.object(journal,'begin',side_effect=fail_after_marker):
                with self.assertRaisesRegex(OSError,'failed after publishing'):gate.acquire(self.token,'monitor')
            self.q.put((1,'waiting'))
            self.assertIsNone(gate.get(timeout=0))
            self.assertEqual(gate.status()['state'],'quarantined')
            self.assertEqual(len(self.q.queue),1)

    def test_failed_acquire_marker_can_be_resumed_directly(self):
        with tempfile.TemporaryDirectory() as d:
            journal=FileJournal(Path(d)/'lease.json');gate=ReservationGate(self.q,journal=journal)
            original=journal.begin
            def fail_after_marker(token,owner):
                original(token,owner);raise OSError('publication cleanup failed')
            with patch.object(journal,'begin',side_effect=fail_after_marker):
                with self.assertRaises(OSError):gate.acquire(self.token,'monitor')
            self.assertIsNone(gate.lease)
            self.assertEqual(gate.resume(self.token,'monitor')['state'],'reserved')
            gate.release(self.token)

    def test_resume_waits_for_worker_maintenance_and_tail(self):
        with tempfile.TemporaryDirectory() as d:
            journal=FileJournal(Path(d)/'lease.json')
            gate=ReservationGate(self.q,journal=journal)
            gate.acquire(self.token,'monitor')
            gate.lease['quarantined']=True
            for field in ('maintenance_inflight','worker_tail'):
                setattr(gate,field,True)
                with self.assertRaisesRegex(RuntimeError,'state is not clear'):
                    gate.resume(self.token,'monitor')
                self.assertEqual(gate.status()['state'],'quarantined')
                setattr(gate,field,False)
            self.assertEqual(gate.resume(self.token,'monitor')['state'],'reserved')
            gate.release(self.token)

    def test_expired_lease_waits_until_consumed_maintenance_returns(self):
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease','k'*64)
            bridge.install(cold_start=True);gate=bridge.gate
            token='a'*64;gate.acquire(token,'monitor');gate.request_unload(token)
            self.assertIsNone(self.q.get(timeout=0));self.q.get_flags()
            self.assertTrue(gate.maintenance_inflight)
            gate.lease['quarantined']=True
            with self.assertRaisesRegex(RuntimeError,'state is not clear'):
                gate.resume(token,'monitor')
            gate.unload_finished(True)
            self.assertIsNone(self.q.get(timeout=0))
            fake_worker_waiting(gate)
            self.assertEqual(gate.resume(token,'monitor')['state'],'reserved')
            gate.release(token)

    def test_failed_maintenance_cannot_release_before_worker_cleanup(self):
        with tempfile.TemporaryDirectory() as d:
            def fail():raise RuntimeError('unload failed')
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=fail),Queue,Path(d)/'lease','k'*64)
            bridge.install(cold_start=True);gate=bridge.gate
            token='a'*64;gate.acquire(token,'monitor');gate.request_unload(token)
            self.assertIsNone(self.q.get(timeout=0));self.q.get_flags()
            with self.assertRaisesRegex(RuntimeError,'unload failed'):bridge.models.unload_all_models()
            with self.assertRaisesRegex(RuntimeError,'worker has not finished'):gate.release(token)
            self.assertIsNone(self.q.get(timeout=0));fake_worker_waiting(gate);gate.release(token)

    def test_external_maintenance_cannot_be_mistaken_for_new_unload(self):
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease','k'*64)
            bridge.install(cold_start=True);gate=bridge.gate
            token='a'*64;gate.acquire(token,'monitor')
            self.q.flags['unload_models']=True
            self.assertIsNone(self.q.get(timeout=0));self.q.get_flags()
            with self.assertRaisesRegex(RuntimeError,'already pending'):gate.request_unload(token)
            bridge.models.unload_all_models();self.assertIsNone(self.q.get(timeout=0));fake_worker_waiting(gate)
            gate.request_unload(token)
            self.assertIsNone(self.q.get(timeout=0));self.q.get_flags()
            bridge.models.unload_all_models();self.assertIsNone(self.q.get(timeout=0));fake_worker_waiting(gate)
            self.assertEqual(gate.status()['maintenance'],'complete');gate.release(token)

    def test_pending_external_maintenance_blocks_release_until_consumed(self):
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease','k'*64)
            bridge.install(cold_start=True);gate=bridge.gate
            token='a'*64;gate.acquire(token,'monitor');self.q.flags['free_memory']=True
            with self.assertRaisesRegex(RuntimeError,'worker has not finished'):gate.release(token)
            self.assertIsNone(self.q.get(timeout=0));self.q.get_flags()
            with self.assertRaisesRegex(RuntimeError,'worker has not finished'):gate.release(token)
            self.assertIsNone(self.q.get(timeout=0));fake_worker_waiting(gate);gate.release(token)

    def test_concurrent_worker_maintenance_and_foreign_dequeue(self):
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease','k'*64)
            bridge.install(cold_start=True);gate=bridge.gate;token='a'*64
            gate.acquire(token,'monitor');self.q.flags['unload_models']=True
            consumed=threading.Event();finish=threading.Event();done=threading.Event();errors=[]
            def worker():
                try:
                    self.q.get(timeout=0);self.q.get_flags();consumed.set()
                    if not finish.wait(5):raise RuntimeError('fixture timed out')
                    bridge.models.unload_all_models();self.q.get(timeout=0);fake_worker_waiting(gate)
                except BaseException as exc:errors.append(exc)
                finally:done.set()
            t=threading.Thread(target=worker);t.start()
            try:
                self.assertTrue(consumed.wait(5));self.q.put((1,'waiting'))
                with self.assertRaisesRegex(RuntimeError,'already pending'):gate.request_unload(token)
                with self.assertRaisesRegex(RuntimeError,'worker has not finished'):gate.release(token)
                with self.assertRaisesRegex(RuntimeError,'owned by another worker'):self.q.get(timeout=0)
                self.assertEqual(len(self.q.queue),1)
            finally:
                finish.set();self.assertTrue(done.wait(5));t.join()
            self.assertFalse(errors);self.assertEqual(gate.status()['maintenance'],'none')
            gate.release(token)

    def test_waiting_worker_releases_queued_prompt_after_quarantine_resume(self):
        with tempfile.TemporaryDirectory() as d:
            journal=FileJournal(Path(d)/'lease.json');gate=ReservationGate(self.q,journal=journal)
            gate.acquire(self.token,'monitor');started=threading.Event();done=threading.Event();result=[]
            def worker():
                started.set()
                try:result.append(gate.get(timeout=3))
                finally:done.set()
            thread=threading.Thread(target=worker);thread.start()
            try:
                self.assertTrue(started.wait(1));self.q.put((1,'waiting'))
                self.assertFalse(done.wait(.05))
                with self.q.not_empty:gate.lease['quarantined']=True
                self.assertEqual(gate.resume(self.token,'monitor')['state'],'reserved')
                self.assertFalse(done.wait(.05));gate.release(self.token)
                self.assertTrue(done.wait(3));self.assertEqual(result,[((1,'waiting'),0)])
            finally:
                if gate.lease is not None:
                    with self.q.not_empty:
                        gate.lease=None;self.q.not_empty.notify_all()
                thread.join(4)

    def test_worker_timeout_housekeeping_blocks_acquire_until_reentry(self):
        q=Queue();gate=ReservationGate(q);timed_out=threading.Event();finish=threading.Event();errors=[]
        def worker():
            try:
                self.assertIsNone(gate.get(timeout=.02));timed_out.set()
                if not finish.wait(3):raise RuntimeError('fixture timed out')
                gate.get(timeout=3)
            except BaseException as exc:errors.append(exc)
        thread=threading.Thread(target=worker);thread.start()
        try:
            self.assertTrue(timed_out.wait(2))
            with self.assertRaisesRegex(RuntimeError,'pending maintenance'):gate.acquire(self.token,'monitor')
            finish.set();deadline=time.monotonic()+2
            while True:
                with q.not_empty:
                    if not gate.worker_tail:break
                if time.monotonic()>deadline:self.fail('worker did not reenter queue')
                time.sleep(.005)
            self.assertEqual(gate.acquire(self.token,'monitor')['state'],'reserved')
            gate.release(self.token);q.put((1,'wake'))
        finally:
            finish.set();thread.join(4)
        self.assertFalse(thread.is_alive());self.assertFalse(errors)

    def test_cancelled_flags_still_wait_for_worker_to_return(self):
        q=Queue();gate=ReservationGate(q);gate.acquire(self.token,'monitor');gate.request_unload(self.token)
        returned=threading.Event();finish=threading.Event();errors=[]
        def worker():
            try:
                self.assertIsNone(gate.get(timeout=1));returned.set()
                if not finish.wait(3):raise RuntimeError('fixture timed out')
                self.assertEqual(q.get_flags(),{});gate.get(timeout=3)
            except BaseException as exc:errors.append(exc)
        thread=threading.Thread(target=worker);thread.start()
        try:
            self.assertTrue(returned.wait(2));gate.cancel_unload(self.token)
            with self.assertRaisesRegex(RuntimeError,'worker has not finished'):gate.release(self.token)
            finish.set();deadline=time.monotonic()+2
            while True:
                with q.not_empty:
                    if not gate.worker_tail:break
                if time.monotonic()>deadline:self.fail('worker did not reenter queue')
                time.sleep(.005)
            gate.release(self.token);q.put((1,'wake'))
        finally:
            finish.set();thread.join(4)
        self.assertFalse(thread.is_alive());self.assertFalse(errors)

    def test_dead_worker_is_reported_and_cannot_resume_or_take_new_work(self):
        with tempfile.TemporaryDirectory() as d:
            q=Queue();gate=ReservationGate(q,journal=FileJournal(Path(d)/'lease'))
            gate.acquire(self.token,'monitor');gate.request_unload(self.token)
            def worker():
                gate.get(timeout=0)
                flags=q.get_flags()
                with q.not_empty:gate.flags_consumed(flags)
                gate.unload_finished(False)
            thread=threading.Thread(target=worker);thread.start();thread.join(3)
            self.assertFalse(thread.is_alive());self.assertEqual(gate.status()['worker'],'stopped')
            with self.assertRaisesRegex(RuntimeError,'worker stopped; restart is required'):
                gate.renew(self.token)
            with q.not_empty:gate.lease['quarantined']=True
            with self.assertRaisesRegex(RuntimeError,'worker stopped; restart is required'):
                gate.resume(self.token,'monitor')
            with self.assertRaisesRegex(RuntimeError,'worker stopped; restart is required'):
                gate.acquire('b'*48,'other')
    def test_production_gate_waits_for_first_worker_dequeue(self):
        q=Queue();gate=ReservationGate(q,require_worker_started=True)
        with self.assertRaisesRegex(RuntimeError,'worker has not started'):gate.acquire(self.token,'monitor')
        thread=threading.Thread(target=lambda:gate.get(timeout=3));thread.start()
        try:
            deadline=time.monotonic()+2
            while gate.worker_object is None:
                if time.monotonic()>deadline:self.fail('worker did not enter queue')
                time.sleep(.005)
            self.assertEqual(gate.acquire(self.token,'monitor')['state'],'reserved')
            gate.release(self.token);q.put((1,'wake'))
        finally:thread.join(4)
        self.assertFalse(thread.is_alive())
    def test_configured_worker_check_rejects_unexpected_first_caller(self):
        def worker():gate.get(timeout=3)
        q=Queue();gate=ReservationGate(q,require_worker_started=True,worker_check=lambda thread:getattr(thread,'_target',None) is worker)
        with self.assertRaisesRegex(RuntimeError,'not the configured worker'):gate.get(timeout=0)
        with self.assertRaisesRegex(RuntimeError,'worker has not started'):gate.acquire(self.token,'monitor')
        thread=threading.Thread(target=worker);thread.start()
        try:
            deadline=time.monotonic()+2
            while gate.worker_object is None:
                if time.monotonic()>deadline:self.fail('worker did not enter queue')
                time.sleep(.005)
            gate.acquire(self.token,'monitor');gate.release(self.token);q.put((1,'wake'))
        finally:thread.join(4)
        self.assertFalse(thread.is_alive())
    def test_bridge_authenticates_local_non_browser_callers(self):
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease', 'k'*64)
            self.assertTrue(bridge.authorize(('127.0.0.1',1234),None))
            for peer,origin in [(('10.1.2.3',12),None),(('127.0.0.1',1),'http://localhost'),(None,None)]:
                self.assertFalse(bridge.authorize(peer,origin))
    def test_install_refuses_hot_worker_handoff(self):
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease','a'*64)
            with self.assertRaisesRegex(RuntimeError,'before the ComfyUI worker starts'):bridge.install()
            self.assertFalse(bridge.installed)
    def test_bridge_wraps_worker_and_receipts_unload(self):
        with tempfile.TemporaryDirectory() as d:
            calls=[];models=SimpleNamespace(unload_all_models=lambda:calls.append('unloaded'))
            bridge=Bridge(self.q,models,Queue,Path(d)/'lease', 'k'*64);bridge.install(cold_start=True)
            token='a'*64
            self.assertEqual(bridge.action({'action':'acquire','token':token,'owner':'monitor'})['state'],'reserved')
            bridge.action({'action':'unload','token':token})
            self.q.put((1,'task'))
            self.assertIsNone(self.q.get(timeout=0))
            self.q.get_flags();models.unload_all_models()
            self.assertEqual(bridge.action({'action':'status'})['maintenance'],'unloaded')
            self.assertIsNone(self.q.get(timeout=0))
            self.assertEqual(bridge.action({'action':'status'})['maintenance'],'complete')
            fake_worker_waiting(bridge.gate)
            bridge.action({'action':'release','token':token})
            self.assertEqual(self.q.get(timeout=0),((1,'task'),0));self.assertEqual(calls,['unloaded'])
    def test_route_rejects_remote_browser_and_bad_keys(self):
        try:
            from aiohttp import web
        except ImportError:
            self.skipTest('aiohttp is provided by ComfyUI runtime')
        class Routes:
            def __init__(self):self.handlers={}
            def post(self,path):
                def register(fn):self.handlers[path]=fn;return fn
                return register
        class Request:
            content_length=40
            def __init__(self,peer,origin,body):
                self.transport=SimpleNamespace(get_extra_info=lambda _:peer)
                self.headers={'Origin':origin};self.body=body
            async def json(self):return self.body
        with tempfile.TemporaryDirectory() as d:
            secret='a'*64
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease',secret)
            bridge.install(cold_start=True);routes=Routes();register_routes(SimpleNamespace(routes=routes),bridge)
            challenge_route=routes.handlers['/shawn-resource/challenge'];reservation=routes.handlers['/shawn-resource/reservation']
            for args in [(('10.0.0.1',1),None,{}),(('127.0.0.1',1),'https://example.org',{})]:
                with self.assertRaises(web.HTTPUnauthorized):asyncio.run(challenge_route(Request(*args)))
            nonce='b'*64;credentials={'nonce':nonce,'proof':wire.challenge_proof(secret,nonce)}
            response=asyncio.run(challenge_route(Request(('127.0.0.1',1),None,credentials)))
            challenge=json.loads(response.text)['challenge']
            with self.assertRaises(web.HTTPUnauthorized):asyncio.run(challenge_route(Request(('127.0.0.1',1),None,credentials)))
            envelope=wire.seal(secret,challenge,{'action':'status'},'request')
            response=asyncio.run(reservation(Request(('127.0.0.1',1),None,envelope)))
            result=wire.open_message(secret,challenge,json.loads(response.text),'response')
            self.assertEqual(result['data'],{'state':'free','worker':'not-started','queued':0,'running':0,'waiting':0,'protocol':1,'server_pid':os.getpid()})
            with self.assertRaises(web.HTTPUnauthorized):asyncio.run(reservation(Request(('127.0.0.1',1),None,envelope)))
    def test_wire_hides_credential_and_rejects_forgery(self):
        secret='a'*64;challenge='b'*64;token='c'*64
        request=wire.seal(secret,challenge,{'action':'acquire','token':token},'request')
        self.assertNotIn(token,json.dumps(request));self.assertNotIn(secret,json.dumps(request))
        with self.assertRaises(Exception):wire.open_message('d'*64,challenge,request,'request')
        with self.assertRaises(Exception):wire.open_message(secret,challenge,request,'response')
    def test_unauthenticated_challenges_cannot_fill_capacity(self):
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease','a'*64)
            for i in range(200):
                with self.assertRaises(ValueError):bridge.challenge(f'{i:064x}','0'*64)
            self.assertFalse(bridge.challenges);self.assertFalse(bridge.challenge_nonces)
            nonce='b'*64
            self.assertEqual(len(bridge.challenge(nonce,wire.challenge_proof('a'*64,nonce))),64)
    def test_client_and_bridge_use_authenticated_encrypted_exchange(self):
        try:import win32crypt,psutil
        except ImportError:self.skipTest('DPAPI/psutil supplied by actual runtimes')
        with tempfile.TemporaryDirectory() as d:
            path=Path(d);secret=load_or_create(path/'comfy-resource-key.dpapi')
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,path/'server-journal',secret);bridge.install(cold_start=True)
            captured=[]
            def request(url,body,headers=None):
                captured.append(json.dumps(body))
                return {'challenge':bridge.challenge(body['nonce'],body['proof'])} if url.endswith('/challenge') else bridge.process(body)
            facts={'comfy':{'available':True,'recognized_processes_clear':True,'origin':'http://127.0.0.1:1234','pid':os.getpid(),'listener_pids':[os.getpid()]}}
            client=local_client(facts,path,request,lambda:True)
            self.assertEqual(client.action('status')['state'],'free')
            client.acquire();client.release(model_tree_exited=True)
            self.assertNotIn(secret,''.join(captured));self.assertNotIn(client.token,''.join(captured))
            self.assertFalse((path/'comfy-client-lease.dpapi').exists())
    def test_listener_generation_change_during_response_is_uncertain(self):
        try:import win32crypt,psutil,cryptography
        except ImportError:self.skipTest('DPAPI, psutil and cryptography are supplied by actual runtimes')
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);secret=load_or_create(root/'comfy-resource-key.dpapi')
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,root/'journal',secret);bridge.install(cold_start=True)
            generation=[1.0]
            def request(url,body,headers=None):
                if url.endswith('/challenge'):return {'challenge':bridge.challenge(body['nonce'],body['proof'])}
                result=bridge.process(body);generation[0]=2.0;return result
            facts={'comfy':{'available':True,'recognized_processes_clear':True,'origin':'http://127.0.0.1:1234','pid':os.getpid(),'listener_pids':[os.getpid()]}}
            proc=SimpleNamespace(is_running=lambda:True,create_time=lambda:generation[0])
            with patch('psutil.Process',return_value=proc):
                client=local_client(facts,root,request,lambda:True)
                with self.assertRaisesRegex(RuntimeError,'changed while handling'):
                    client.action('status')
    def test_unauthenticated_http_rejection_cannot_clear_recovery_record(self):
        try:import win32crypt,psutil,cryptography
        except ImportError:self.skipTest('DPAPI, psutil and cryptography are supplied by actual runtimes')
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);load_or_create(root/'comfy-resource-key.dpapi')
            def request(url,body,headers=None):
                if url.endswith('/challenge'):return {'challenge':'a'*64}
                raise urllib.error.HTTPError(url,409,'untrusted server response',{},None)
            facts={'comfy':{'available':True,'recognized_processes_clear':True,'origin':'http://127.0.0.1:1234','pid':os.getpid(),'listener_pids':[os.getpid()]}}
            client=local_client(facts,root,request,lambda:True)
            with self.assertRaises(urllib.error.HTTPError):client.acquire()
            self.assertTrue(client.record_store.path.exists())
    def test_lost_release_response_can_reconcile_while_owner_lives(self):
        try:import win32crypt,psutil,cryptography
        except ImportError:self.skipTest('DPAPI, psutil and cryptography are supplied by actual runtimes')
        class Missing(Exception):pass
        class Denied(Exception):pass
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);secret=load_or_create(root/'comfy-resource-key.dpapi')
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,root/'server-journal',secret);bridge.install(cold_start=True)
            lost=[False]
            def request(url,body,headers=None):
                if url.endswith('/challenge'):return {'challenge':bridge.challenge(body['nonce'],body['proof'])}
                result=bridge.process(body)
                # Suppress one authenticated release response after the server applied it.
                if bridge.gate.lease is None and not lost[0]:lost[0]=True;raise OSError('reply lost')
                return result
            facts={'comfy':{'available':True,'recognized_processes_clear':True,'origin':'http://127.0.0.1:1234','pid':os.getpid(),'listener_pids':[os.getpid()]}}
            client=local_client(facts,root,request,lambda:True);client.acquire()
            client.mark_launching();client.mark_safe()
            with self.assertRaises(OSError):client.release(model_tree_exited=True)
            self.assertEqual(client.record_store.read()['phase'],'release_requested')
            recovery_client=local_client(facts,root,request,lambda:True,recovery=True)
            fake=SimpleNamespace(Process=lambda _:SimpleNamespace(create_time=lambda:client.record_store.read()['created'],is_running=lambda:True),process_iter=lambda _:[],NoSuchProcess=Missing,AccessDenied=Denied,ZombieProcess=Denied)
            with patch.dict(sys.modules,{'psutil':fake}):result=recover_abandoned(recovery_client,'F:/models/model.gguf')
            self.assertTrue(result['ok']);self.assertFalse(client.record_store.path.exists())
    def test_lost_release_response_has_authenticated_token_bound_receipt(self):
        try:import win32crypt,psutil,cryptography
        except ImportError:self.skipTest('DPAPI, psutil and cryptography are supplied by actual runtimes')
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);secret=load_or_create(root/'comfy-resource-key.dpapi')
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,root/'server-journal',secret);bridge.install(cold_start=True)
            lost=[False]
            def request(url,body,headers=None):
                if url.endswith('/challenge'):return {'challenge':bridge.challenge(body['nonce'],body['proof'])}
                result=bridge.process(body)
                if bridge.gate.lease is None and not lost[0]:lost[0]=True;raise OSError('reply lost')
                return result
            facts={'comfy':{'available':True,'recognized_processes_clear':True,'origin':'http://127.0.0.1:1234','pid':os.getpid(),'listener_pids':[os.getpid()]}}
            client=local_client(facts,root,request,lambda:True);client.acquire()
            with self.assertRaises(OSError):client.release(model_tree_exited=True)
            self.assertTrue(client.record_store.path.exists());self.assertTrue(client.confirm_release())
            self.assertFalse(client.record_store.path.exists())
    def test_late_unload_completion_can_be_recovered_while_owner_lives(self):
        try:import win32crypt,psutil,cryptography
        except ImportError:self.skipTest('DPAPI, psutil and cryptography are supplied by actual runtimes')
        class Missing(Exception):pass
        class Denied(Exception):pass
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);secret=load_or_create(root/'comfy-resource-key.dpapi')
            models=SimpleNamespace(unload_all_models=lambda:None)
            bridge=Bridge(self.q,models,Queue,root/'server-journal',secret);bridge.install(cold_start=True)
            def request(url,body,headers=None):
                return {'challenge':bridge.challenge(body['nonce'],body['proof'])} if url.endswith('/challenge') else bridge.process(body)
            facts={'comfy':{'available':True,'recognized_processes_clear':True,'origin':'http://127.0.0.1:1234','pid':os.getpid(),'listener_pids':[os.getpid()]}}
            client=local_client(facts,root,request,lambda:True);client.acquire()
            # Simulate the real worker consuming flags before unload finishes.
            client.action('unload');self.assertIsNone(self.q.get(timeout=0));self.q.get_flags()
            with self.assertRaises(RuntimeError):client.release(model_tree_exited=True)
            models.unload_all_models();self.assertIsNone(self.q.get(timeout=0));fake_worker_waiting(bridge.gate)
            recovery_client=local_client(facts,root,request,lambda:True,recovery=True)
            fake=SimpleNamespace(Process=lambda _:SimpleNamespace(create_time=lambda:client.record_store.read()['created'],is_running=lambda:True),process_iter=lambda _:[],NoSuchProcess=Missing,AccessDenied=Denied,ZombieProcess=Denied)
            with patch.dict(sys.modules,{'psutil':fake}):result=recover_abandoned(recovery_client,'F:/models/model.gguf')
            self.assertTrue(result['ok']);self.assertFalse(client.record_store.path.exists())
    def test_bridge_against_current_real_comfy_queue_class(self):
        cls=actual_comfy_queue();queue=cls(SimpleNamespace(queue_updated=lambda:None))
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(queue,SimpleNamespace(unload_all_models=lambda:None),cls,Path(d)/'lease','k'*64);bridge.install(cold_start=True)
            token='a'*64;bridge.action({'action':'acquire','token':token,'owner':'test'})
            queue.put((1,'job'));self.assertIsNone(queue.get(timeout=0))
            fake_worker_waiting(bridge.gate)
            bridge.action({'action':'release','token':token})
            self.assertEqual(queue.get(timeout=0),((1,'job'),0))
    def test_real_comfy_queue_wrapped_flags_and_task_done_do_not_deadlock(self):
        cls=actual_comfy_queue();queue=cls(SimpleNamespace(queue_updated=lambda:None))
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(queue,SimpleNamespace(unload_all_models=lambda:None),cls,Path(d)/'lease','k'*64)
            bridge.install(cold_start=True);consumed=threading.Event();advance=threading.Event();done=threading.Event();errors=[]
            queue.set_flag('free_memory',True)
            def worker():
                try:
                    self.assertIsNone(queue.get(timeout=1));self.assertTrue(queue.get_flags()['free_memory'])
                    consumed.set()
                    if not advance.wait(3):raise RuntimeError('fixture timed out')
                    _,uid=queue.get(timeout=2);queue.task_done(uid,{},None)
                except BaseException as exc:errors.append(exc)
                finally:done.set()
            thread=threading.Thread(target=worker,daemon=True);thread.start()
            try:
                self.assertTrue(consumed.wait(2))
                with self.assertRaises(RuntimeError):bridge.gate.acquire('a'*64,'monitor')
                queue.put((1,'job'));advance.set();self.assertTrue(done.wait(3))
            finally:advance.set();thread.join(3)
            self.assertFalse(thread.is_alive());self.assertFalse(errors)
            self.assertIn('job',queue.history);self.assertTrue(bridge.gate.worker_tail)
    def test_external_maintenance_blocks_acquisition_after_flags_consumed(self):
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease','k'*64);bridge.install(cold_start=True)
            self.assertIsNone(self.q.get(timeout=0))
            self.q.flags['free_memory']=True
            self.assertEqual(self.q.get_flags(),{'free_memory':True})
            with self.assertRaises(RuntimeError):bridge.action({'action':'acquire','token':'a'*64,'owner':'monitor'})
            self.assertIsNone(self.q.get(timeout=0))
            fake_worker_waiting(bridge.gate)
            self.assertEqual(bridge.action({'action':'acquire','token':'a'*64,'owner':'monitor'})['state'],'reserved')
    def test_worker_tail_blocks_acquisition_until_worker_reenters_queue(self):
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease','a'*64);bridge.install(cold_start=True)
            self.q.put((1,'task'));_,uid=self.q.get(timeout=0)
            self.q.task_done(uid)
            with self.assertRaises(RuntimeError):bridge.action({'action':'acquire','token':'a'*64,'owner':'monitor'})
            self.assertIsNone(self.q.get(timeout=0))
            fake_worker_waiting(bridge.gate)
            self.assertEqual(bridge.action({'action':'acquire','token':'a'*64,'owner':'monitor'})['state'],'reserved')
    def test_client_keeps_queue_reserved_until_owned_model_exit(self):
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease','k'*64);bridge.install(cold_start=True)
            client=ReservationClient(bridge.action,token='a'*64,owner='monitor',interval=.02)
            client.acquire();self.q.put((1,'job'))
            with self.assertRaises(RuntimeError):client.release(model_tree_exited=False)
            self.assertIsNone(self.q.get(timeout=0))
            fake_worker_waiting(bridge.gate)
            client.release(model_tree_exited=True)
            self.assertEqual(self.q.get(timeout=0),((1,'job'),0))
    def test_client_retries_only_explicit_worker_cleanup_rejection(self):
        calls=[]
        def transport(body):
            calls.append(body['action'])
            if len(calls)==1:raise BridgeRejected(409,'ComfyUI worker has not finished maintenance or cleanup')
            return {'state':'free'}
        client=ReservationClient(transport,token='a'*64,owner='monitor');client.active=True
        with patch('gpu_runtime.comfy_client.time.sleep'):
            self.assertEqual(client.release(model_tree_exited=True)['state'],'free')
        self.assertEqual(calls,['release','release']);self.assertFalse(client.active)
    def test_client_never_retries_ambiguous_release_failure(self):
        calls=[]
        def transport(body):calls.append(body['action']);raise OSError('connection lost')
        client=ReservationClient(transport,token='a'*64,owner='monitor');client.active=True
        with self.assertRaisesRegex(OSError,'connection lost'):client.release(model_tree_exited=True)
        self.assertEqual(calls,['release']);self.assertTrue(client.active)
    def test_lost_client_does_not_accept_free_without_receipt(self):
        def transport(body):
            if body['action']=='status':return {'state':'free'}
            if body['action']=='release_receipt':return {'released':False}
            raise AssertionError(body)
        client=ReservationClient(transport,token='a'*64,owner='monitor');client.active=True;client.lost.set()
        with self.assertRaisesRegex(RuntimeError,'Free status does not confirm'):
            client.release(model_tree_exited=True)
        self.assertTrue(client.active);self.assertTrue(client.release_requested)
    def test_malformed_resume_cannot_confirm_release(self):
        def transport(body):
            if body['action']=='status':return {'state':'quarantined'}
            if body['action']=='resume':return {'state':'free'}
            raise AssertionError(body)
        client=ReservationClient(transport,token='a'*64,owner='monitor');client.active=True;client.lost.set()
        with self.assertRaisesRegex(RuntimeError,'did not confirm reservation resume'):
            client.release(model_tree_exited=True)
        self.assertFalse(client.release_confirmed);self.assertTrue(client.active)
    def test_confirmed_release_finalization_can_be_retried_after_interruption(self):
        class Store:
            def __init__(self):self.exists=True
            def update(self,*_):pass
            def clear(self,*_):
                if self.exists:
                    self.exists=False
                    raise KeyboardInterrupt('interrupted after removal')
                raise FileNotFoundError()
        store=Store();client=ReservationClient(lambda _:{'state':'free'},record_store=store)
        client.active=True
        with self.assertRaises(KeyboardInterrupt):client.release(model_tree_exited=True)
        self.assertTrue(client.release_confirmed);self.assertTrue(client.confirm_release())
        self.assertFalse(client.active);self.assertFalse(client.release_requested)
    def test_lost_release_response_is_confirmed_by_exact_bridge_receipt(self):
        with tempfile.TemporaryDirectory() as folder:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(folder)/'lease','a'*64)
            bridge.install(cold_start=True);lost=[False]
            def transport(body):
                result=bridge.action(body)
                if body['action']=='release' and not lost[0]:
                    lost[0]=True;raise OSError('release reply lost')
                return result
            client=ReservationClient(transport,token='b'*64,owner='monitor')
            self.assertFalse(client.confirm_release())
            client.acquire()
            with self.assertRaisesRegex(OSError,'reply lost'):client.release(model_tree_exited=True)
            self.assertTrue(client.release_requested);self.assertTrue(client.confirm_release())
            self.assertFalse(client.active);self.assertFalse(client.release_requested)
            self.assertTrue(client.confirm_release())
    def test_client_reconciles_definite_expiry_before_heartbeat_notices(self):
        calls=[]
        def transport(body):
            action=body['action'];calls.append(action)
            if calls==['release']:
                raise BridgeRejected(409,'Reservation outcome is uncertain; recovery requires owner verification')
            if action=='status':return {'state':'quarantined','owner':'monitor'}
            if action=='resume':return {'state':'reserved'}
            return {'state':'free'}
        client=ReservationClient(transport,token='a'*64,owner='monitor');client.active=True
        self.assertEqual(client.release(model_tree_exited=True)['state'],'free')
        self.assertEqual(calls,['release','status','resume','release'])
        self.assertFalse(client.active)
    def test_client_does_not_resume_a_different_quarantine_owner(self):
        calls=[]
        def transport(body):
            calls.append(body['action'])
            if body['action']=='release':
                raise BridgeRejected(409,'Reservation outcome is uncertain; recovery requires owner verification')
            return {'state':'quarantined','owner':'someone-else'}
        client=ReservationClient(transport,token='a'*64,owner='monitor');client.active=True
        with self.assertRaises(BridgeRejected):client.release(model_tree_exited=True)
        self.assertEqual(calls,['release','status']);self.assertTrue(client.active)
    def test_lost_client_reconciles_expiry_during_cleanup_retry(self):
        calls=[]
        def transport(body):
            action=body['action'];calls.append(action)
            if calls==['status']:return {'state':'reserved','owner':'monitor'}
            if calls==['status','release']:
                raise BridgeRejected(409,'ComfyUI worker has not finished maintenance or cleanup')
            if calls==['status','release','release']:
                raise BridgeRejected(409,'Reservation outcome is uncertain; recovery requires owner verification')
            if action=='status':return {'state':'quarantined','owner':'monitor'}
            if action=='resume':return {'state':'reserved'}
            return {'state':'free'}
        client=ReservationClient(transport,token='a'*64,owner='monitor');client.active=True;client.lost.set()
        with patch('gpu_runtime.comfy_client.time.sleep'):
            self.assertEqual(client.release(model_tree_exited=True)['state'],'free')
        self.assertEqual(calls,['status','release','release','status','resume','release'])
        self.assertFalse(client.active)
    def test_lost_heartbeat_preserves_uncertain_reservation(self):
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease','k'*64);bridge.install(cold_start=True)
            down=[False]
            def transport(body):
                if body['action']=='renew':down[0]=True
                if down[0]:raise OSError('connection lost')
                return bridge.action(body)
            client=ReservationClient(transport,token='a'*64,owner='monitor',interval=.01)
            client.acquire();self.assertTrue(client.lost.wait(1))
            with self.assertRaises(OSError):client.release(model_tree_exited=True)
            self.assertEqual(bridge.gate.status()['state'],'reserved')
    def test_new_unmanaged_comfy_process_invalidates_heartbeat(self):
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease','k'*64);bridge.install(cold_start=True)
            client=ReservationClient(bridge.action,token='a'*64,owner='monitor',interval=.01,safety_check=lambda:False)
            client.acquire()
            self.assertTrue(client.lost.wait(1))
            client.release(model_tree_exited=True)
            self.assertEqual(bridge.gate.status()['state'],'free')
    def test_node_entry_installs_before_worker_and_registers_both_routes(self):
        try:import win32crypt,cryptography
        except ImportError:self.skipTest('DPAPI and cryptography are supplied by the ComfyUI runtime')
        class Routes:
            def __init__(self):self.items=[]
            def post(self,path):
                def register(fn):self.items.append(path);return fn
                return register
            get=post
        with tempfile.TemporaryDirectory() as d:
            cls=actual_comfy_queue();queue=cls(SimpleNamespace(queue_updated=lambda:None))
            instance=SimpleNamespace(prompt_queue=queue,routes=Routes())
            server=types.ModuleType('server');server.PromptServer=SimpleNamespace(instance=instance)
            execution=types.ModuleType('execution');execution.PromptQueue=cls
            comfy=types.ModuleType('comfy');comfy.__path__=[]
            models=types.ModuleType('comfy.model_management');models.unload_all_models=lambda:None;comfy.model_management=models
            fake_main=types.ModuleType('__main__');fake_main.prompt_worker=lambda:None
            path=Path(__file__).resolve().parents[1]/'broker'/'comfy_bridge'/'node_entry.py'
            spec=importlib.util.spec_from_file_location('comfy_bridge.node_entry_fixture',path)
            node=importlib.util.module_from_spec(spec)
            with patch.dict(os.environ,{'LOCALAPPDATA':d}),patch.dict(sys.modules,{'server':server,'execution':execution,'comfy':comfy,'comfy.model_management':models,'__main__':fake_main}):
                spec.loader.exec_module(node)
            self.assertIsNotNone(node.BRIDGE)
            self.assertEqual(set(instance.routes.items),{'/shawn-resource/challenge','/shawn-resource/reservation','/aes-gpu/queue','/aes-gpu/queue/cancel'})
            self.assertIs(queue.get.__self__,node.BRIDGE.gate)
    def test_node_entry_refuses_already_running_worker(self):
        try:import win32crypt,cryptography
        except ImportError:self.skipTest('DPAPI and cryptography are supplied by the ComfyUI runtime')
        with tempfile.TemporaryDirectory() as d:
            cls=actual_comfy_queue();queue=cls(SimpleNamespace(queue_updated=lambda:None))
            server=types.ModuleType('server');server.PromptServer=SimpleNamespace(instance=SimpleNamespace(prompt_queue=queue))
            execution=types.ModuleType('execution');execution.PromptQueue=cls
            comfy=types.ModuleType('comfy');comfy.__path__=[]
            models=types.ModuleType('comfy.model_management');models.unload_all_models=lambda:None;comfy.model_management=models
            stopped=threading.Event()
            def worker():stopped.wait(3)
            fake_main=types.ModuleType('__main__');fake_main.prompt_worker=worker
            thread=threading.Thread(target=worker,daemon=True);thread.start()
            path=Path(__file__).resolve().parents[1]/'broker'/'comfy_bridge'/'node_entry.py'
            spec=importlib.util.spec_from_file_location('comfy_bridge.node_entry_hot_fixture',path);node=importlib.util.module_from_spec(spec)
            try:
                with patch.dict(os.environ,{'LOCALAPPDATA':d}),patch.dict(sys.modules,{'server':server,'execution':execution,'comfy':comfy,'comfy.model_management':models,'__main__':fake_main}):
                    spec.loader.exec_module(node)
                self.assertIsNone(node.BRIDGE)
                self.assertIs(queue.get.__func__,cls.get)
            finally:stopped.set();thread.join(3)
    def test_node_entry_does_not_bypass_unresolved_journal_on_import_failure(self):
        with tempfile.TemporaryDirectory() as d:
            journal=Path(d)/'hermes'/'plugin-data'/'aes-gpu-queue'/'comfy-reservation.json'
            journal.parent.mkdir(parents=True);journal.write_text('unresolved')
            path=Path(__file__).resolve().parents[1]/'broker'/'comfy_bridge'/'node_entry.py'
            spec=importlib.util.spec_from_file_location('comfy_bridge.node_entry_failed_import',path);node=importlib.util.module_from_spec(spec)
            with patch.dict(os.environ,{'LOCALAPPDATA':d}),patch.dict(sys.modules,{'execution':None}):
                with self.assertRaisesRegex(SystemExit,'reservation is unresolved'):spec.loader.exec_module(node)
    def test_node_entry_does_not_bypass_dangling_journal_on_import_failure(self):
        with tempfile.TemporaryDirectory() as d:
            journal=Path(d)/'hermes'/'plugin-data'/'aes-gpu-queue'/'comfy-reservation.json'
            journal.parent.mkdir(parents=True)
            try:os.symlink(str(journal.parent/'missing'),str(journal))
            except (OSError,NotImplementedError):self.skipTest('Creating a symlink is unavailable')
            path=Path(__file__).resolve().parents[1]/'broker'/'comfy_bridge'/'node_entry.py'
            spec=importlib.util.spec_from_file_location('comfy_bridge.node_entry_dangling',path);node=importlib.util.module_from_spec(spec)
            with patch.dict(os.environ,{'LOCALAPPDATA':d}),patch.dict(sys.modules,{'execution':None}):
                with self.assertRaisesRegex(SystemExit,'reservation is unresolved'):spec.loader.exec_module(node)
    def test_node_entry_refuses_start_when_journal_directory_is_unknown(self):
        path=Path(__file__).resolve().parents[1]/'broker'/'comfy_bridge'/'node_entry.py'
        spec=importlib.util.spec_from_file_location('comfy_bridge.node_entry_missing_home',path)
        node=importlib.util.module_from_spec(spec)
        with patch.dict(os.environ,{'LOCALAPPDATA':''}):
            with self.assertRaisesRegex(SystemExit,'Cannot locate the resource journal'):
                spec.loader.exec_module(node)
    def test_local_recovery_record_is_encrypted_and_single_owner(self):
        try:import win32crypt
        except ImportError:self.skipTest('DPAPI is provided by the ComfyUI/Hermes runtimes')
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'record';store=LeaseRecord(path)
            record={'token':'a'*64,'owner':'monitor-test','pid':42}
            store.save(record);self.assertNotIn(record['token'].encode(),path.read_bytes())
            self.assertEqual(store.read(),record)
            with self.assertRaises(RuntimeError):store.save(record)
            with self.assertRaises(RuntimeError):store.clear('b'*64,'monitor-test')
            store.clear(record['token'],record['owner']);self.assertFalse(path.exists())
    def test_abandoned_recovery_requires_dead_owner_and_no_model(self):
        class NoSuch(Exception):pass
        class Denied(Exception):pass
        class Store:
            def __init__(self):self.cleared=False
            def read(self):return {'version':1,'pid':123,'created':10.,'token':'a'*64,'owner':'monitor','target':{'listener_pids':[5],'listener_generations':{'5':20.}}}
            def clear(self,token,owner):self.cleared=True
            def update(self,token,owner,phase):pass
        def dead(_):raise NoSuch()
        fake=SimpleNamespace(Process=dead,process_iter=lambda _ : [],NoSuchProcess=NoSuch,AccessDenied=Denied,ZombieProcess=Denied)
        with tempfile.TemporaryDirectory() as d:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(d)/'lease','k'*64);bridge.install(cold_start=True)
            bridge.action({'action':'acquire','token':'a'*64,'owner':'monitor'})
            bridge.gate.lease['quarantined']=True
            client=ReservationClient(bridge.action,target={'listener_pids':[5],'listener_generations':{'5':20.}});client.record_store=Store()
            with patch.dict(sys.modules,{'psutil':fake}):
                result=recover_abandoned(client,'F:/models/model.gguf')
            self.assertTrue(result['ok']);self.assertTrue(client.record_store.cleared)
            self.assertEqual(bridge.gate.status()['state'],'free')
    def test_abandoned_recovery_refuses_live_owner(self):
        class NoSuch(Exception):pass
        class Denied(Exception):pass
        fake=SimpleNamespace(Process=lambda _:SimpleNamespace(create_time=lambda:10.,is_running=lambda:True),NoSuchProcess=NoSuch,AccessDenied=Denied)
        client=SimpleNamespace(record_store=SimpleNamespace(read=lambda:{'version':1,'pid':123,'created':10.,'token':'a'*64,'owner':'monitor'}))
        with patch.dict(sys.modules,{'psutil':fake}):
            with self.assertRaisesRegex(RuntimeError,'still be running'):recover_abandoned(client,'F:/models/model.gguf')
    def test_recovery_refuses_different_listener_while_original_is_alive(self):
        class NoSuch(Exception):pass
        class Denied(Exception):pass
        def dead(_):raise NoSuch()
        fake=SimpleNamespace(Process=dead,pid_exists=lambda _:True,NoSuchProcess=NoSuch,AccessDenied=Denied)
        record={'version':1,'pid':123,'created':10.,'token':'a'*64,'owner':'monitor','target':{'listener_pids':[5],'listener_generations':{'5':20.}}}
        client=SimpleNamespace(record_store=SimpleNamespace(read=lambda:record),target={'listener_pids':[6],'listener_generations':{'6':21.}})
        with patch.dict(sys.modules,{'psutil':fake}):
            with self.assertRaisesRegex(RuntimeError,'original ComfyUI listener'):recover_abandoned(client,'F:/models/model.gguf')
    def test_atomic_journal_write_does_not_leave_marker_on_sync_failure(self):
        with tempfile.TemporaryDirectory() as d:
            journal=FileJournal(Path(d)/'lease')
            with patch('comfy_bridge.reservation.os.fsync',side_effect=OSError('disk error')):
                with self.assertRaises(OSError):journal.begin('a'*64,'monitor')
            self.assertFalse(journal.exists())
            self.assertEqual(list(Path(d).iterdir()),[])

    def test_failed_challenge_clears_unsubmitted_broker_record(self):
        try:import win32crypt,psutil
        except ImportError:self.skipTest('DPAPI and psutil are supplied by the runtime')
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);load_or_create(root/'comfy-resource-key.dpapi')
            facts={'comfy':{'available':True,'recognized_processes_clear':True,
                            'origin':'http://127.0.0.1:1','pid':os.getpid(),'listener_pids':[os.getpid()]}}
            def fail(url,body):raise ConnectionError('challenge failed')
            client=local_client(facts,root,fail,lambda:True,purpose='broker')
            with self.assertRaises(RequestNotSent):client.acquire()
            self.assertTrue(client.known_unacquired)
            self.assertFalse(client.record_store.path.exists())

    def test_known_unacquired_is_reset_for_each_attempt(self):
        calls=[]
        def transport(body):
            calls.append(body)
            if len(calls)==1:raise RequestNotSent('not sent')
            raise TimeoutError('outcome unknown')
        client=ReservationClient(transport,token='a'*64,owner='monitor')
        with self.assertRaises(RequestNotSent):client.acquire()
        self.assertTrue(client.known_unacquired)
        with self.assertRaises(TimeoutError):client.acquire()
        self.assertFalse(client.known_unacquired)
    def test_client_cannot_reuse_token_after_successful_acquisition(self):
        with tempfile.TemporaryDirectory() as folder:
            bridge=Bridge(self.q,SimpleNamespace(unload_all_models=lambda:None),Queue,Path(folder)/'lease','a'*64)
            bridge.install(cold_start=True)
            client=ReservationClient(bridge.action,token='b'*64,owner='monitor')
            client.acquire();client.release(model_tree_exited=True)
            with self.assertRaisesRegex(RuntimeError,'fresh token'):client.acquire()
            self.assertEqual(bridge.gate.status()['state'],'free')
    def test_concurrent_acquisitions_cannot_share_a_client_token(self):
        entered=threading.Event();proceed=threading.Event();errors=[]
        def transport(body):
            if body['action']=='acquire':entered.set();proceed.wait(3);return {'state':'reserved'}
            return {'state':'free'}
        client=ReservationClient(transport,token='a'*64,owner='monitor',interval=60)
        def first():
            try:client.acquire()
            except Exception as exc:errors.append(exc)
        thread=threading.Thread(target=first);thread.start()
        try:
            self.assertTrue(entered.wait(1))
            with self.assertRaisesRegex(RuntimeError,'fresh token'):client.acquire()
        finally:proceed.set();thread.join(3)
        self.assertFalse(thread.is_alive());self.assertFalse(errors)
        client.release(model_tree_exited=True)
    def test_release_waits_for_acquisition_to_finish_ready_transition(self):
        entered=threading.Event();proceed=threading.Event();released=threading.Event();errors=[]
        class Store:
            def save(self,_):pass
            def update(self,token,owner,phase):
                if phase=='ready':entered.set();proceed.wait(3)
            def clear(self,*_):pass
        def transport(body):return {'state':'reserved' if body['action']=='acquire' else 'free'}
        client=ReservationClient(transport,token='a'*64,owner='monitor',interval=60,record_store=Store())
        def acquire():
            try:client.acquire()
            except Exception as exc:errors.append(exc)
        def release():
            try:client.release(model_tree_exited=True);released.set()
            except Exception as exc:errors.append(exc)
        first=threading.Thread(target=acquire);first.start();self.assertTrue(entered.wait(1))
        second=threading.Thread(target=release);second.start()
        try:self.assertFalse(released.wait(.1))
        finally:proceed.set();first.join(3);second.join(3)
        self.assertFalse(first.is_alive());self.assertFalse(second.is_alive())
        self.assertTrue(released.is_set());self.assertFalse(client.active);self.assertFalse(errors)
    def test_invalid_heartbeat_interval_is_rejected(self):
        for interval in (0,-1,True,float('nan'),float('inf'),threading.TIMEOUT_MAX*2,10**1000):
            with self.subTest(interval=interval),self.assertRaisesRegex(ValueError,'heartbeat interval'):
                ReservationClient(lambda _:None,interval=interval)
    def test_heartbeat_wait_exception_marks_reservation_lost(self):
        client=ReservationClient(lambda _:None)
        class BadEvent:
            def wait(self,_):raise RuntimeError('wait failed')
        client.stop=BadEvent();client._heartbeat()
        self.assertTrue(client.lost.is_set())


if __name__=='__main__':unittest.main()
