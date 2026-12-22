import unittest
import sys
import socket
import threading
import time
from unittest.mock import patch
from contextlib import contextmanager, nullcontext
from pathlib import Path
from comfy_bridge.proxy_adapter import ProxyAdmissionAdapter,CoordinationUncertain,bind_coordinator,serve_coordinated,serve_owned_coordinated
from comfy_bridge.capacity import SafeRefusal,CapacityRejected


class AdmissionError(RuntimeError):pass


class OwnedWiringTests(unittest.TestCase):
    def test_same_owner_controls_fence_exit_proof_and_runtime_api(self):
        class Controller:
            runtime_names=frozenset({'a'})
            def owner_fence(self):return nullcontext()
            def verify_empty_under_fence(self):return True
        controller=Controller();config={'runtimes':[{'name':'a'}]}
        with patch('comfy_bridge.proxy_adapter.serve_coordinated',return_value='served') as serve:
            result=serve_owned_coordinated(config,runtime_controller=controller,owner_service=object(),
                process_lock=object(),validate_ports=object(),client_factory=object(),ensure_capacity=object(),
                verify_proxy_boundary=lambda:True,admission_error=AdmissionError)
        self.assertEqual(result,'served')
        self.assertEqual(serve.call_args.kwargs['owner_fence_factory'],controller.owner_fence)
        self.assertEqual(serve.call_args.kwargs['verify_runtime_exit'],controller.verify_empty_under_fence)
        self.assertIs(serve.call_args.kwargs['runtime_controller'],controller)

    def test_owned_wiring_rejects_missing_backend_or_unverified_baseline(self):
        class Controller:
            runtime_names=frozenset({'a'})
            def owner_fence(self):return nullcontext()
            def verify_empty_under_fence(self):return False
        kwargs={'runtime_controller':Controller(),'owner_service':object(),'process_lock':object(),
                'validate_ports':object(),'client_factory':object(),'ensure_capacity':object(),
                'verify_proxy_boundary':lambda:True,'admission_error':AdmissionError}
        with self.assertRaisesRegex(RuntimeError,'Every configured backend'):
            serve_owned_coordinated({'runtimes':[{'name':'b'}]},**kwargs)
        with self.assertRaisesRegex(RuntimeError,'not verified empty'):
            serve_owned_coordinated({'runtimes':[{'name':'a'}]},**kwargs)


class Broker:
    lock_path=Path('fixture.lock')
    def readiness(self):return {'ready':True}
    @contextmanager
    def request(self, mode):
        if mode=='entry':raise SafeRefusal('reservation unavailable')
        yield 'admitted'
        if mode=='exit':raise RuntimeError('reservation lost')
    @contextmanager
    def maintenance(self, mode):
        if mode=='entry':raise SafeRefusal('maintenance unavailable')
        yield


class ProxyAdmissionTests(unittest.TestCase):
    def test_bound_adapter_waits_until_comfy_queue_clears(self):
        from test_hermes_broker import Client,Coordinator
        client=Client();client.queued=1;events=[];errors=[]
        adapter=bind_coordinator(Coordinator(),lambda:client,ensure_capacity=lambda *_:None,
                                 admission_error=AdmissionError,verify_runtime_exit=lambda:True,poll_seconds=.01)
        def run():
            try:
                with adapter.request('hermes','model',timeout=2,on_wait=events.append):events.append('started')
            except BaseException as exc:errors.append(exc)
        thread=threading.Thread(target=run);thread.start()
        deadline=time.monotonic()+2
        while not events and time.monotonic()<deadline:time.sleep(.005)
        self.assertTrue(events);self.assertEqual(events[0]['reason'],'comfyui')
        self.assertFalse(client.acquired);self.assertEqual(len(adapter.queue_snapshot()['pending']),1)
        client.queued=0;thread.join(2)
        self.assertFalse(thread.is_alive());self.assertEqual(errors,[])
        self.assertIn('started',events);self.assertTrue(client.acquired)
        adapter.close()

    def test_admission_error_requires_single_message_constructor(self):
        with self.assertRaisesRegex(TypeError,'accept one message'):
            ProxyAdmissionAdapter(Broker(),UnicodeDecodeError)
    def test_admission_error_must_not_catch_uncertain_outcomes(self):
        class UncertainSubtype(CoordinationUncertain):pass
        for kind in (Exception,OSError,CoordinationUncertain,UncertainSubtype):
            with self.subTest(kind=kind),self.assertRaisesRegex(TypeError,'cannot include uncertain'):
                ProxyAdmissionAdapter(Broker(),kind)
    def test_entry_and_exit_errors_are_proxy_admission_errors(self):
        adapter=ProxyAdmissionAdapter(Broker(),AdmissionError)
        with self.assertRaisesRegex(AdmissionError,'reservation unavailable'):
            with adapter.request('entry'):pass
        with self.assertRaisesRegex(CoordinationUncertain,'outcome is uncertain'):
            with adapter.request('exit'):pass
        with self.assertRaisesRegex(AdmissionError,'maintenance unavailable'):
            with adapter.maintenance('entry'):pass
        self.assertEqual(adapter.readiness(),{'ready':True})

    def test_backend_body_error_is_not_reclassified(self):
        adapter=ProxyAdmissionAdapter(Broker(),AdmissionError)
        with self.assertRaisesRegex(RuntimeError,'backend failed') as caught:
            with adapter.request('ok'):raise RuntimeError('backend failed')
        self.assertNotIsInstance(caught.exception,AdmissionError)
    def test_admission_error_from_inside_body_is_uncertain(self):
        adapter=ProxyAdmissionAdapter(Broker(),AdmissionError)
        with self.assertRaises(CoordinationUncertain) as caught:
            with adapter.request('ok'):raise AdmissionError('backend response incomplete')
        self.assertIsInstance(caught.exception.__cause__,AdmissionError)
    def test_safe_refusal_type_from_inside_body_is_uncertain(self):
        adapter=ProxyAdmissionAdapter(Broker(),AdmissionError)
        with self.assertRaises(CoordinationUncertain):
            with adapter.request('ok'):raise SafeRefusal('body outcome unknown')

    def test_entry_configuration_error_is_uncertain(self):
        class Broken:
            @contextmanager
            def request(self):
                raise ValueError('invalid resource configuration')
                yield
        adapter=ProxyAdmissionAdapter(Broken(),AdmissionError)
        with self.assertRaises(CoordinationUncertain):
            with adapter.request():pass
    def test_failed_admission_cleanup_is_uncertain_not_a_clean_refusal(self):
        class HeldBroker:
            error=None
            @contextmanager
            def request(self):
                self.error='cleanup failed'
                raise RuntimeError('cleanup failed')
                yield
        adapter=ProxyAdmissionAdapter(HeldBroker(),AdmissionError)
        with self.assertRaises(CoordinationUncertain):
            with adapter.request():pass
    def test_refusal_type_from_failed_cleanup_is_not_reported_as_clean(self):
        from test_hermes_broker import Client,Coordinator
        client=Client();base=Coordinator();original=base.runtimes['hermes'].unload
        def fail(_):raise SafeRefusal('cleanup did not complete')
        def capacity(*_):raise CapacityRejected('insufficient memory')
        base.runtimes['hermes'].unload=fail
        adapter=bind_coordinator(base,lambda:client,ensure_capacity=capacity,
                                 verify_runtime_exit=lambda:True,admission_error=AdmissionError,poll_seconds=60)
        try:
            with self.assertRaises(CoordinationUncertain):
                with adapter.request('hermes','model'):pass
            self.assertFalse(client.released);self.assertIsNotNone(adapter.broker.error)
        finally:
            base.runtimes['hermes'].unload=original;adapter.close()
    def test_refusal_type_during_maintenance_entry_is_uncertain(self):
        from test_hermes_broker import Client,Coordinator
        client=Client();base=Coordinator()
        adapter=bind_coordinator(base,lambda:client,ensure_capacity=lambda *_:None,
                                 verify_runtime_exit=lambda:True,admission_error=AdmissionError,poll_seconds=60)
        try:
            with adapter.request('hermes','model'):pass
            original=base.maintenance
            @contextmanager
            def fail(*args,**kwargs):
                raise SafeRefusal('entry may have changed state')
                yield
            base.maintenance=fail
            with self.assertRaises(CoordinationUncertain):
                with adapter.maintenance('hermes',unloaded_model='model'):pass
            self.assertFalse(client.released)
        finally:
            base.maintenance=original;adapter.close()

    def test_success_passes_context_value(self):
        adapter=ProxyAdmissionAdapter(Broker(),AdmissionError)
        with adapter.request('ok') as value:self.assertEqual(value,'admitted')

    def test_actual_broker_admission_error_is_translated(self):
        from test_hermes_broker import Client,Coordinator
        client=Client();client.queued=1
        adapter=bind_coordinator(Coordinator(),lambda:client,ensure_capacity=lambda *_:None,
                                 admission_error=AdmissionError,verify_runtime_exit=lambda:True,poll_seconds=60)
        try:
            with self.assertRaisesRegex(AdmissionError,'timed out'):
                with adapter.request('hermes','model',timeout=.05):pass
        finally:adapter.close()

    def test_owner_service_is_wired_to_shared_broker_after_port_validation(self):
        from test_hermes_broker import Client,Coordinator
        base=Coordinator();base.resident=False;client=Client();events=[]
        class OwnerService:
            def build_public(self,config):return base,{'hermes':('hermes','http://127.0.0.1:1','backend-key','public-key')},{'hermes':49173}
            def config_digest(self,config):return 'fixture-digest'
            def _serve_public(self,adapter,endpoints,ports,digest):
                events.append(('serve',adapter,endpoints,ports,digest))
                self.asserted=adapter.readiness()['ready']
                return 'finished'
        owner=OwnerService()
        @contextmanager
        def lock(path,timeout):
            events.append(('lock',path,timeout));yield
        def validate(path,ports):events.append(('validate',path,ports))
        config={'core_config_file':str(Path.cwd()/'core.json'),
                'runtimes':[{'name':'hermes','public_reservation':'fixture'}]}
        result=serve_coordinated(config,owner_service=owner,process_lock=lock,validate_ports=validate,
                                 client_factory=lambda:client,ensure_capacity=lambda *_:None,
                                 verify_runtime_exit=lambda:True,verify_proxy_boundary=lambda:True,admission_error=AdmissionError,owner_fence_factory=nullcontext)
        self.assertEqual(result,'finished');self.assertTrue(owner.asserted)
        self.assertEqual([row[0] for row in events],['lock','validate','serve'])
        self.assertIsInstance(events[-1][1],ProxyAdmissionAdapter)
        self.assertTrue(events[-1][1].broker.shutdown_event.is_set())

    def test_port_validation_failure_does_not_start_proxy(self):
        from test_hermes_broker import Client,Coordinator
        class OwnerService:
            def build_public(self,config):return Coordinator(),{'hermes':('hermes','http://127.0.0.1:1','backend-key','public-key')},{'hermes':49173}
            def _serve_public(self,*args):raise AssertionError('proxy must not start')
        @contextmanager
        def lock(path,timeout):yield
        def refuse(path,ports):raise RuntimeError('port unavailable')
        config={'core_config_file':str(Path.cwd()/'core.json'),
                'runtimes':[{'name':'hermes','public_reservation':'fixture'}]}
        with self.assertRaisesRegex(RuntimeError,'port unavailable'):
            serve_coordinated(config,owner_service=OwnerService(),process_lock=lock,validate_ports=refuse,
                              client_factory=Client,ensure_capacity=lambda *_:None,verify_runtime_exit=lambda:True,verify_proxy_boundary=lambda:True,admission_error=AdmissionError,owner_fence_factory=nullcontext)

    def test_singleton_lock_covers_shutdown_and_preserves_both_errors(self):
        from test_hermes_broker import Client,Coordinator
        events=[]
        class OwnerService:
            def build_public(self,config):return Coordinator(),{'hermes':('hermes','http://127.0.0.1:1','backend-key','public-key')},{'hermes':49173}
            def config_digest(self,config):return 'digest'
            def _serve_public(self,*args):events.append('serve');raise ValueError('serve failed')
        class ClosingAdapter:
            broker=type('CleanBroker',(),{'ensure_clean_start':lambda self:None})()
            def close(self):events.append('close');raise RuntimeError('cleanup failed')
        @contextmanager
        def lock(path,timeout):
            events.append('lock-enter')
            try:yield
            finally:events.append('lock-exit')
        config={'core_config_file':str(Path.cwd()/'core.json'),
                'runtimes':[{'name':'hermes','public_reservation':'fixture'}]}
        with patch('comfy_bridge.proxy_adapter.bind_coordinator',return_value=ClosingAdapter()):
            with self.assertRaises(BaseExceptionGroup) as caught:
                serve_coordinated(config,owner_service=OwnerService(),process_lock=lock,validate_ports=lambda *_:None,
                                  client_factory=Client,ensure_capacity=lambda *_:None,verify_runtime_exit=lambda:True,verify_proxy_boundary=lambda:True,admission_error=AdmissionError,owner_fence_factory=nullcontext)
        self.assertEqual(events,['lock-enter','serve','close','lock-exit'])
        self.assertEqual([str(e) for e in caught.exception.exceptions],['serve failed','cleanup failed'])

    def test_preexisting_resident_prevents_proxy_start_without_eviction(self):
        from test_hermes_broker import Client,Coordinator
        base=Coordinator();events=[]
        class OwnerService:
            def build_public(self,config):return base,{'hermes':('hermes','http://127.0.0.1:1','backend-key','public-key')},{'hermes':49173}
            def _serve_public(self,*args):events.append('served')
        @contextmanager
        def lock(path,timeout):yield
        config={'core_config_file':str(Path.cwd()/'core.json'),
                'runtimes':[{'name':'hermes','public_reservation':'fixture'}]}
        with self.assertRaisesRegex(RuntimeError,'existing work or resident'):
            serve_coordinated(config,owner_service=OwnerService(),process_lock=lock,validate_ports=lambda *_:None,
                              client_factory=Client,ensure_capacity=lambda *_:None,verify_runtime_exit=lambda:True,
                              verify_proxy_boundary=lambda:True,admission_error=AdmissionError,owner_fence_factory=nullcontext)
        self.assertTrue(base.resident);self.assertEqual(events,[])

    def test_unverified_proxy_boundary_prevents_start(self):
        from test_hermes_broker import Client,Coordinator
        class OwnerService:
            def build_public(self,config):return Coordinator(),{'hermes':('hermes','http://127.0.0.1:1','backend-key','public-key')},{'hermes':49173}
            def _serve_public(self,*args):raise AssertionError('proxy must not start')
        config={'core_config_file':str(Path.cwd()/'core.json'),
                'runtimes':[{'name':'hermes','public_reservation':'fixture'}]}
        with self.assertRaisesRegex(RuntimeError,'boundaries are not verified'):
            serve_coordinated(config,owner_service=OwnerService(),process_lock=lambda *_:None,
                              validate_ports=lambda *_:None,client_factory=Client,ensure_capacity=lambda *_:None,
                              verify_runtime_exit=lambda:True,verify_proxy_boundary=lambda:False,admission_error=AdmissionError,owner_fence_factory=nullcontext)

    def test_service_refuses_missing_owner_start_fence(self):
        from test_hermes_broker import Client,Coordinator
        class OwnerService:
            def build_public(self,config):return Coordinator(),{'hermes':('hermes','http://127.0.0.1:1','backend-key','public-key')},{'hermes':49173}
        with self.assertRaisesRegex(RuntimeError,'fencing is required'):
            serve_coordinated({},owner_service=OwnerService(),process_lock=lambda *_:None,validate_ports=lambda *_:None,
                              client_factory=Client,ensure_capacity=lambda *_:None,verify_runtime_exit=lambda:True,
                              verify_proxy_boundary=lambda:True,admission_error=AdmissionError,owner_fence_factory=None)

    def test_coordinated_service_requires_separate_backend_credentials(self):
        from test_hermes_broker import Client,Coordinator
        class OwnerService:
            def build_public(self,config):return Coordinator(),{'hermes':('hermes','http://127.0.0.1:1','key')},{'hermes':49173}
        with self.assertRaisesRegex(RuntimeError,'Separate public and backend'):
            serve_coordinated({},owner_service=OwnerService(),process_lock=lambda *_:None,validate_ports=lambda *_:None,
                              client_factory=Client,ensure_capacity=lambda *_:None,verify_runtime_exit=lambda:True,
                              verify_proxy_boundary=lambda:True,admission_error=AdmissionError,owner_fence_factory=nullcontext)

    def test_public_credentials_cannot_unlock_another_backend(self):
        from test_hermes_broker import Client,Coordinator
        class OwnerService:
            def build_public(self,config):return Coordinator(),{
                'one':('one','http://127.0.0.1:1','private-one','public-one'),
                'two':('two','http://127.0.0.1:2','public-one','public-two')},{'one':49173,'two':49174}
        with self.assertRaisesRegex(RuntimeError,'must not match any managed backend'):
            serve_coordinated({},owner_service=OwnerService(),process_lock=lambda *_:None,validate_ports=lambda *_:None,
                              client_factory=Client,ensure_capacity=lambda *_:None,verify_runtime_exit=lambda:True,
                              verify_proxy_boundary=lambda:True,admission_error=AdmissionError,owner_fence_factory=nullcontext)

    def test_cleanup_error_replacing_body_error_is_translated(self):
        class Replacing:
            @contextmanager
            def request(self):
                try:yield
                finally:raise RuntimeError('cleanup failed')
        adapter=ProxyAdmissionAdapter(Replacing(),AdmissionError)
        with self.assertRaisesRegex(CoordinationUncertain,'outcome is uncertain') as caught:
            with adapter.request():raise OSError('body failed')
        self.assertIsInstance(caught.exception.__cause__,RuntimeError)
    def test_unexpected_post_entry_error_is_uncertain(self):
        class BrokenExit:
            @contextmanager
            def request(self):
                yield
                raise TypeError('unexpected exit failure')
        adapter=ProxyAdmissionAdapter(BrokenExit(),AdmissionError)
        with self.assertRaises(CoordinationUncertain) as caught:
            with adapter.request():pass
        self.assertIsInstance(caught.exception.__cause__,TypeError)
    def test_suppressed_body_error_is_not_lost(self):
        class Suppressing:
            @contextmanager
            def request(self):
                try:yield
                except RuntimeError:pass
        adapter=ProxyAdmissionAdapter(Suppressing(),AdmissionError)
        with self.assertRaisesRegex(RuntimeError,'backend failed'):
            with adapter.request():raise RuntimeError('backend failed')

    def test_candidate_request_gate_receives_its_own_admission_error(self):
        candidate=Path(__file__).resolve().parents[1]/'broker'
        if not (candidate/'request_gate.py').is_file():self.skipTest('Experimental coordinator unavailable')
        sys.path.insert(0,str(candidate))
        try:
            import admission,request_gate,proxy
            class RejectingBroker:
                @contextmanager
                def request(self,*args,**kwargs):
                    raise SafeRefusal('ComfyUI reservation unavailable')
                    yield
            adapter=ProxyAdmissionAdapter(RejectingBroker(),admission.AdmissionError)
            with self.assertRaisesRegex(admission.AdmissionError,'reservation unavailable'):
                request_gate.execute(adapter,'fixture','POST','/v1/chat/completions',
                                     b'{"model":"test"}',lambda:None)
            # Exercise the candidate's real HTTP handler over an unbound socket
            # pair; no port is opened and the upstream must not be contacted.
            handler=proxy.handler_class(adapter,{'fixture':('fixture','http://127.0.0.1:1','fixture-key')},fixed_endpoint='fixture')
            left,right=socket.socketpair();right.settimeout(3)
            server=type('FixtureServer',(),{'server_port':49000})()
            def serve():
                try:handler(left,('127.0.0.1',0),server)
                finally:left.close()
            thread=threading.Thread(target=serve,daemon=True)
            thread.start()
            try:
                body=b'{"model":"test"}'
                request=(b'POST /v1/chat/completions HTTP/1.1\r\nHost: 127.0.0.1:49000\r\n'
                         b'Authorization: Bearer fixture-key\r\nContent-Length: '+str(len(body)).encode()+
                         b'\r\nConnection: close\r\n\r\n'+body)
                right.sendall(request);response=b''
                while True:
                    data=right.recv(4096)
                    if not data:break
                    response+=data
                self.assertIn(b' 409 ',response.split(b'\r\n',1)[0])
                self.assertIn(b'ComfyUI reservation unavailable',response)
            finally:
                right.close();thread.join(3);left.close()
            self.assertFalse(thread.is_alive())
        finally:sys.path.remove(str(candidate))

    def test_unclassified_management_routes_fail_closed(self):
        candidate=Path(__file__).resolve().parents[1]/'broker'
        if not (candidate/'request_gate.py').is_file():self.skipTest('Experimental coordinator unavailable')
        sys.path.insert(0,str(candidate))
        try:
            import admission,request_gate
            from test_hermes_broker import Client,Coordinator
            adapter=bind_coordinator(Coordinator(),Client,ensure_capacity=lambda *_:None,
                                     verify_runtime_exit=lambda:True,admission_error=admission.AdmissionError)
            called=[]
            try:
                for method,path,body in [('GET','/models?reload=1',b''),('POST','/v1/vram',b'{}')]:
                    with self.assertRaisesRegex(admission.AdmissionError,'not admitted'):
                        request_gate.execute(adapter,'hermes',method,path,body,lambda:called.append(True))
                self.assertEqual(called,[])
            finally:adapter.close()
        finally:sys.path.remove(str(candidate))

    def test_real_proxy_routes_model_request_through_bound_broker(self):
        candidate=Path(__file__).resolve().parents[1]/'broker'
        if not (candidate/'request_gate.py').is_file():self.skipTest('Experimental coordinator unavailable')
        sys.path.insert(0,str(candidate))
        try:
            import admission,proxy
            from test_hermes_broker import Client,Coordinator
            client=Client();base=Coordinator()
            adapter=bind_coordinator(base,lambda:client,ensure_capacity=lambda *_:None,
                                     admission_error=admission.AdmissionError,verify_runtime_exit=lambda:True,poll_seconds=60)
            class Upstream:
                status=200;headers={'Content-Type':'application/json'}
                def __init__(self):self.data=b'{"ok":true}';self.length=len(self.data)
                def __enter__(self):return self
                def __exit__(self,*args):pass
                def read1(self,size):
                    result=self.data[:size];self.data=self.data[size:];self.length-=len(result);return result
            handler=proxy.handler_class(adapter,{'fixture':('hermes','http://127.0.0.1:1','fixture-key')},fixed_endpoint='fixture')
            left,right=socket.socketpair();right.settimeout(3)
            server=type('FixtureServer',(),{'server_port':49000})()
            def serve():
                try:handler(left,('127.0.0.1',0),server)
                finally:left.close()
            thread=threading.Thread(target=serve,daemon=True)
            try:
                with patch.object(proxy,'open_backend',return_value=Upstream()):
                    thread.start();body=b'{"model":"model"}'
                    right.sendall(b'POST /v1/chat/completions HTTP/1.1\r\nHost: 127.0.0.1:49000\r\n'
                                  b'Authorization: Bearer fixture-key\r\nContent-Length: '+str(len(body)).encode()+
                                  b'\r\nConnection: close\r\n\r\n'+body)
                    response=b''
                    while True:
                        data=right.recv(4096)
                        if not data:break
                        response+=data
                    thread.join(3)
                self.assertFalse(thread.is_alive());self.assertIn(b' 200 ',response.split(b'\r\n',1)[0])
                self.assertIn(b'{"ok":true}',response);self.assertTrue(client.acquired)
                self.assertFalse(client.released);self.assertTrue(base.resident)
                adapter.close();self.assertTrue(client.released);self.assertFalse(base.resident)
            finally:
                right.close();thread.join(3);adapter.close()
        finally:sys.path.remove(str(candidate))

    def test_http_ticket_waits_and_reports_through_authenticated_proxy(self):
        candidate=Path(__file__).resolve().parents[1]/'broker'
        sys.path.insert(0,str(candidate))
        try:
            import admission,proxy
            from test_hermes_broker import Client,Coordinator
            client=Client();client.queued=1;ticket='a'*32
            adapter=bind_coordinator(Coordinator(),lambda:client,ensure_capacity=lambda *_:None,
                admission_error=admission.AdmissionError,verify_runtime_exit=lambda:True,poll_seconds=.01)
            class Upstream:
                status=200;headers={'Content-Type':'application/json'}
                def __init__(self):self.data=b'{}';self.length=2
                def __enter__(self):return self
                def __exit__(self,*args):pass
                def read1(self,size):result=self.data;self.data=b'';self.length=0;return result
            handler=proxy.handler_class(adapter,{'fixture':('hermes','http://127.0.0.1:1','fixture-key')},fixed_endpoint='fixture')
            server=type('FixtureServer',(),{'server_port':49000})()
            def start(wire):
                left,right=socket.socketpair();right.settimeout(3)
                def serve():
                    try:handler(left,('127.0.0.1',0),server)
                    finally:left.close()
                thread=threading.Thread(target=serve,daemon=True);thread.start();right.sendall(wire)
                return right,thread
            body=b'{"model":"model"}'
            request=(b'POST /v1/chat/completions HTTP/1.1\r\nHost: 127.0.0.1:49000\r\nAuthorization: Bearer fixture-key\r\n'
                     b'X-AES-Queue-Ticket: '+ticket.encode()+b'\r\nContent-Length: '+str(len(body)).encode()+b'\r\nConnection: close\r\n\r\n'+body)
            with patch.object(proxy,'open_backend',return_value=Upstream()):
                conn,thread=start(request)
                try:
                    deadline=time.monotonic()+2
                    while adapter.queue_ticket(ticket) is None and time.monotonic()<deadline:time.sleep(.005)
                    self.assertEqual(adapter.queue_ticket(ticket)['state'],'waiting')
                    self.assertFalse(client.acquired)
                    query=(b'GET /__hermes_coordination/queue/'+ticket.encode()+b' HTTP/1.1\r\nHost: 127.0.0.1:49000\r\nAuthorization: Bearer fixture-key\r\nConnection: close\r\n\r\n')
                    status,status_thread=start(query);response=b''
                    while True:
                        chunk=status.recv(4096)
                        if not chunk:break
                        response+=chunk
                    status.close();status_thread.join(2)
                    self.assertIn(b'"state": "waiting"',response)
                    client.queued=0;response=b''
                    while True:
                        chunk=conn.recv(4096)
                        if not chunk:break
                        response+=chunk
                    thread.join(2);self.assertIn(b' 200 ',response.split(b'\r\n',1)[0])
                    self.assertTrue(client.acquired)
                finally:
                    client.queued=0;conn.close();thread.join(3);adapter.close()
        finally:sys.path.remove(str(candidate))

    def test_deferred_backend_effect_followed_by_exit_failure_is_not_a_409_refusal(self):
        candidate=Path(__file__).resolve().parents[1]/'broker'
        if not (candidate/'request_gate.py').is_file():self.skipTest('Experimental coordinator unavailable')
        sys.path.insert(0,str(candidate))
        try:
            import admission,proxy
            effects=[]
            class ExitFailure:
                @contextmanager
                def request(self,*args,**kwargs):
                    yield
                    raise RuntimeError('post-operation verification failed')
            class Upstream:
                status=200;headers={'Content-Type':'application/json'}
                def __init__(self):self.length=2
                def __enter__(self):effects.append('backend contacted');return self
                def __exit__(self,*args):pass
                def read(self,size):self.length=0;return b'{}'
            adapter=ProxyAdmissionAdapter(ExitFailure(),admission.AdmissionError)
            handler=proxy.handler_class(adapter,{'fixture':('fixture','http://127.0.0.1:1','fixture-key')},fixed_endpoint='fixture')
            left,right=socket.socketpair();right.settimeout(3)
            server=type('FixtureServer',(),{'server_port':49000})()
            def serve():
                try:handler(left,('127.0.0.1',0),server)
                finally:left.close()
            thread=threading.Thread(target=serve,daemon=True)
            try:
                with patch.object(proxy,'open_backend',return_value=Upstream()):
                    thread.start();body=b'{"model":"model"}'
                    right.sendall(b'POST /models/load HTTP/1.1\r\nHost: 127.0.0.1:49000\r\n'
                                  b'Authorization: Bearer fixture-key\r\nContent-Length: '+str(len(body)).encode()+
                                  b'\r\nConnection: close\r\n\r\n'+body)
                    response=b''
                    while True:
                        data=right.recv(4096)
                        if not data:break
                        response+=data
                    thread.join(3)
                self.assertEqual(effects,['backend contacted'])
                self.assertIn(b' 502 ',response.split(b'\r\n',1)[0])
            finally:right.close();thread.join(3)
        finally:sys.path.remove(str(candidate))


if __name__=='__main__':unittest.main()
