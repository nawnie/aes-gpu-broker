import threading
import time
import unittest
from contextlib import contextmanager

from comfy_bridge.capacity import ComfyBusy
from comfy_bridge.waiting_queue import WaitingQueue, QueueCancelled
from comfy_bridge.hermes_broker import ComfyCoordinatedBroker


class FakeBroker:
    _validate_timeout=staticmethod(ComfyCoordinatedBroker._validate_timeout)
    def __init__(self):
        self.busy=threading.Event()
        self.entered=[]
    @contextmanager
    def request(self, runtime, model, timeout=30, *, require_resident=False):
        if self.busy.is_set():raise ComfyBusy('ComfyUI busy')
        self.entered.append(model)
        yield


def eventually(test, timeout=2):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        if test():return
        time.sleep(.005)
    raise AssertionError('condition did not become true')


class WaitingQueueTests(unittest.TestCase):
    def test_shared_wait_cancellation_removes_ticket_without_running_backend(self):
        class Client:
            def __init__(self):self.cancelled=threading.Event()
            def enqueue_wait(self,ticket):return {'state':'waiting'}
            def renew_wait(self):return {'state':'waiting','position':2,'ready':False}
            def cancel_wait(self):self.cancelled.set();return {'cancelled':True}
        client=Client();broker=FakeBroker();broker.client_factory=lambda:client
        queue=WaitingQueue(broker,poll_seconds=.01,shared_order=True);errors=[];ticket='b'*32
        def task():
            try:
                with queue.request('hermes','model',timeout=2,ticket=ticket):self.fail('cancelled request ran')
            except BaseException as exc:errors.append(exc)
        worker=threading.Thread(target=task);worker.start()
        eventually(lambda:queue.describe(ticket) is not None and queue.describe(ticket)['position']==2)
        self.assertTrue(queue.cancel(ticket));worker.join(3)
        self.assertFalse(worker.is_alive());self.assertIsInstance(errors[0],QueueCancelled)
        self.assertTrue(client.cancelled.is_set());self.assertEqual(broker.entered,[])

    def test_lost_shared_ticket_never_starts_backend(self):
        class Client:
            def __init__(self):self.cancelled=False
            def enqueue_wait(self,ticket):return {'state':'waiting'}
            def renew_wait(self):return {'state':'missing'}
            def cancel_wait(self):self.cancelled=True
        client=Client();broker=FakeBroker();broker.client_factory=lambda:client
        queue=WaitingQueue(broker,poll_seconds=.01,shared_order=True)
        with self.assertRaisesRegex(RuntimeError,'no longer present'):
            with queue.request('hermes','model',timeout=1):self.fail('lost ticket ran')
        self.assertTrue(client.cancelled);self.assertEqual(broker.entered,[])

    def test_shared_registration_preserves_local_fifo_during_network_delay(self):
        first_started=threading.Event();release=threading.Event();order=[];errors=[]
        class Client:
            def enqueue_wait(self,ticket):
                order.append(ticket)
                if ticket=='a'*32:first_started.set();release.wait(2)
            def renew_wait(self):return {'state':'waiting','position':1,'ready':False}
            def cancel_wait(self):pass
        broker=FakeBroker();broker.client_factory=Client
        queue=WaitingQueue(broker,poll_seconds=.01,shared_order=True)
        def task(ticket):
            try:
                with queue.request('hermes','model',timeout=3,ticket=ticket):pass
            except QueueCancelled:pass
            except BaseException as exc:errors.append(exc)
        one=threading.Thread(target=task,args=('a'*32,));two=threading.Thread(target=task,args=('b'*32,))
        one.start();self.assertTrue(first_started.wait(1));two.start()
        try:
            time.sleep(.03);self.assertEqual(order,['a'*32]);release.set()
            eventually(lambda:len(order)==2)
            self.assertEqual(order,['a'*32,'b'*32])
        finally:
            release.set();queue.close();one.join(3);two.join(3)
        self.assertEqual(errors,[]);self.assertFalse(one.is_alive() or two.is_alive())

    def test_shared_order_admits_hermes_between_existing_and_later_comfy_work(self):
        from test_comfy_reservation import Queue, fake_worker_waiting
        from test_hermes_broker import Coordinator
        from comfy_bridge.reservation import ReservationGate
        from gpu_runtime.comfy_client import ReservationClient, BridgeRejected
        q=Queue();gate=ReservationGate(q);gate.worker_object=threading.current_thread()
        def transport(body):
            try:
                action=body['action']; token=body.get('token')
                if action=='status':return gate.status()
                if action=='enqueue':return gate.enqueue_wait(token,body['owner'],body['ticket'])
                if action=='renew_wait':return gate.renew_wait(token)
                if action=='cancel_wait':return gate.cancel_wait(token)
                if action=='acquire':return gate.acquire(token,body['owner'])
                if action=='renew':return gate.renew(token)
                if action=='release':return gate.release(token)
                raise AssertionError(action)
            except RuntimeError as exc:raise BridgeRejected(409,str(exc)) from exc
        base=Coordinator();base.resident=False
        broker=ComfyCoordinatedBroker(base,lambda:ReservationClient(transport,purpose='broker'),
                ensure_capacity=lambda *_:True,verify_runtime_exit=lambda:True,poll_seconds=.01)
        queue=WaitingQueue(broker,poll_seconds=.01,shared_order=True)
        q.put((1,'old'));errors=[];ran=threading.Event()
        def task():
            try:
                with queue.request('hermes','model',timeout=3,ticket='a'*32):
                    self.assertEqual([x[1] for x in q.queue],['new'])
                    ran.set()
            except BaseException as exc:errors.append(exc)
        worker=threading.Thread(target=task);worker.start()
        try:
            eventually(lambda:len(gate.order.waiters)==1)
            q.put((2,'new'))
            self.assertEqual(gate.get(timeout=0),((1,'old'),0))
            q.task_done(0);fake_worker_waiting(gate)
            worker.join(4)
            self.assertFalse(worker.is_alive());self.assertEqual(errors,[]);self.assertTrue(ran.is_set())
            self.assertEqual(gate.get(timeout=0),((2,'new'),1))
        finally:
            queue.close();worker.join(4);broker.close()
    def test_explicit_ticket_is_reported_and_cannot_be_reused_while_waiting(self):
        broker=FakeBroker();broker.busy.set();queue=WaitingQueue(broker,poll_seconds=.01);ticket='a'*32;errors=[]
        def task():
            try:
                with queue.request('hermes','first',timeout=2,ticket=ticket):pass
            except BaseException as exc:errors.append(exc)
        worker=threading.Thread(target=task);worker.start()
        try:
            eventually(lambda:queue.describe(ticket) is not None)
            eventually(lambda:queue.describe(ticket)['reason']=='comfyui')
            self.assertEqual(queue.describe(ticket)['position'],1)
            with self.assertRaisesRegex(RuntimeError,'already in use'):
                with queue.request('hermes','second',timeout=1,ticket=ticket):pass
        finally:
            queue.cancel(ticket);worker.join(3)
        self.assertIsInstance(errors[0],QueueCancelled)
        self.assertIsNone(queue.describe(ticket))

    def test_waits_for_comfy_and_admits_fifo(self):
        broker=FakeBroker();broker.busy.set();queue=WaitingQueue(broker,poll_seconds=.01)
        events=[];errors=[]
        def task(name):
            try:
                with queue.request('hermes',name,timeout=2,on_wait=lambda status:events.append(status)):
                    time.sleep(.02)
            except BaseException as exc:errors.append(exc)
        first=threading.Thread(target=task,args=('first',));first.start()
        eventually(lambda:len(queue.snapshot()['pending'])==1)
        second=threading.Thread(target=task,args=('second',));second.start()
        eventually(lambda:len(queue.snapshot()['pending'])==2)
        eventually(lambda:any(x['reason']=='comfyui' for x in events))
        self.assertEqual(broker.entered,[])
        broker.busy.clear();first.join(3);second.join(3)
        self.assertFalse(first.is_alive() or second.is_alive());self.assertEqual(errors,[])
        self.assertEqual(broker.entered,['first','second'])
        self.assertEqual(queue.snapshot(),{'running':None,'pending':[]})

    def test_cancel_waiting_ticket_does_not_start_backend(self):
        broker=FakeBroker();broker.busy.set();queue=WaitingQueue(broker,poll_seconds=.01);errors=[]
        def task():
            try:
                with queue.request('hermes','first',timeout=2):self.fail('cancelled request ran')
            except BaseException as exc:errors.append(exc)
        worker=threading.Thread(target=task);worker.start()
        eventually(lambda:bool(queue.snapshot()['pending']))
        ticket=queue.snapshot()['pending'][0]
        self.assertTrue(queue.cancel(ticket));worker.join(3)
        self.assertFalse(worker.is_alive());self.assertIsInstance(errors[0],QueueCancelled)
        self.assertEqual(broker.entered,[])

    def test_unknown_backend_failure_is_not_retried(self):
        class Broken(FakeBroker):
            @contextmanager
            def request(self,*args,**kwargs):
                raise RuntimeError('unknown ownership')
                yield
        queue=WaitingQueue(Broken(),poll_seconds=.01)
        with self.assertRaisesRegex(RuntimeError,'unknown ownership'):
            with queue.request('hermes','first',timeout=1):pass
        self.assertEqual(queue.snapshot(),{'running':None,'pending':[]})

    def test_close_cancels_waiters(self):
        broker=FakeBroker();broker.busy.set();queue=WaitingQueue(broker,poll_seconds=.01);errors=[]
        def task():
            try:
                with queue.request('hermes','first',timeout=2):pass
            except BaseException as exc:errors.append(exc)
        worker=threading.Thread(target=task);worker.start()
        eventually(lambda:bool(queue.snapshot()['pending']))
        queue.close();worker.join(3)
        self.assertFalse(worker.is_alive());self.assertIsInstance(errors[0],QueueCancelled)
        self.assertEqual(broker.entered,[])
