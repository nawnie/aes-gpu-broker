"""Connect a resource broker to the experimental Hermes HTTP coordinator.

The owning coordinator supplies its own admission exception.  This adapter is
not a launcher or a production cutover: all ingress and runtime lifecycle
still have to be wired through the same broker by the owner.
"""
from contextlib import contextmanager
from pathlib import Path
from .hermes_broker import ComfyCoordinatedBroker
from .capacity import SafeRefusal
from .waiting_queue import WaitingQueue


class CoordinationUncertain(OSError):
    """A clean refusal or the final coordination outcome could not be established."""


def serve_owned_coordinated(config, *, runtime_controller, owner_service, process_lock, validate_ports,
                            client_factory, ensure_capacity, verify_proxy_boundary, admission_error, **broker_options):
    """Bind the proxy lease and lifecycle controls to the same owned jobs."""
    rows=config.get('runtimes')
    if not isinstance(rows,list) or not rows or any(not isinstance(row,dict) or not isinstance(row.get('name'),str) for row in rows):
        raise ValueError('Runtime configuration is required')
    names=[row['name'] for row in rows]
    if len(set(names))!=len(names) or frozenset(names)!=runtime_controller.runtime_names:
        raise RuntimeError('Every configured backend must have an owned runtime')
    with runtime_controller.owner_fence():
        if runtime_controller.verify_empty_under_fence() is not True:
            raise RuntimeError('Owned runtimes are not verified empty')
    return serve_coordinated(config,owner_service=owner_service,process_lock=process_lock,validate_ports=validate_ports,
                             client_factory=client_factory,ensure_capacity=ensure_capacity,
                             verify_runtime_exit=runtime_controller.verify_empty_under_fence,
                             verify_proxy_boundary=verify_proxy_boundary,admission_error=admission_error,
                             owner_fence_factory=runtime_controller.owner_fence,runtime_controller=runtime_controller,
                             **broker_options)


def bind_coordinator(coordinator, client_factory, *, ensure_capacity, verify_runtime_exit, admission_error, shared_order=False, runtime_controller=None, **broker_options):
    """Wrap an owner-supplied coordinator; the caller owns shutdown and cutover."""
    if not callable(verify_runtime_exit):raise ValueError('Runtime process-exit verification is required')
    broker=ComfyCoordinatedBroker(coordinator,client_factory,ensure_capacity=ensure_capacity,
                                  verify_runtime_exit=verify_runtime_exit,**broker_options)
    return ProxyAdmissionAdapter(broker,admission_error,waiting_queue=WaitingQueue(broker,poll_seconds=broker.poll_seconds,shared_order=shared_order),runtime_controller=runtime_controller)


def serve_coordinated(config, *, owner_service, process_lock, validate_ports,
                      client_factory, ensure_capacity, verify_runtime_exit, verify_proxy_boundary,
                      admission_error, owner_fence_factory, runtime_controller=None, **broker_options):
    """Run the owner's public proxy with a shared ComfyUI-aware coordinator.

    The owner must supply verified listener discovery, capacity estimates and
    lifecycle integration. This function does not configure or activate them.
    """
    coordinator,endpoints,ports=owner_service.build_public(config)
    if not callable(verify_proxy_boundary) or verify_proxy_boundary() is not True:
        raise RuntimeError('Owner proxy redirect and request boundaries are not verified')
    if not callable(owner_fence_factory):
        raise RuntimeError('Owner-start fencing is required for coordinated service')
    if any(not isinstance(endpoint,(tuple,list)) or len(endpoint)!=4 or not endpoint[2] or not endpoint[3]
           or endpoint[2]==endpoint[3] for endpoint in endpoints.values()):
        raise RuntimeError('Separate public and backend credentials are required for coordinated service')
    if {endpoint[2] for endpoint in endpoints.values()} & {endpoint[3] for endpoint in endpoints.values()}:
        raise RuntimeError('Public credentials must not match any managed backend credential')
    core_value=config.get('core_config_file')
    core_config=Path(core_value) if core_value is not None else None
    if core_config is not None and not core_config.is_absolute():raise ValueError('Core registration path must be absolute')
    reservations={row['name']:row.get('public_reservation') for row in config['runtimes']}
    adapter=bind_coordinator(coordinator,client_factory,ensure_capacity=ensure_capacity,verify_runtime_exit=verify_runtime_exit,
                             admission_error=admission_error,shared_order=True,owner_fence_factory=owner_fence_factory,runtime_controller=runtime_controller,**broker_options)
    instance_path=coordinator.lock_path.with_name(coordinator.lock_path.name+'.instance')
    with process_lock(instance_path,0):
        try:
            validate_ports(core_config,[(f'Hermes coordination {name}',port,reservations[name])
                                        for name,port in ports.items()])
            adapter.broker.ensure_clean_start()
            result=owner_service._serve_public(adapter,endpoints,ports,owner_service.config_digest(config))
        except BaseException as primary:
            try:adapter.close()
            except BaseException as cleanup:
                raise BaseExceptionGroup('Proxy and broker cleanup both failed',[primary,cleanup]) from None
            raise
        adapter.close()
        return result


class ProxyAdmissionAdapter:
    def __init__(self, broker, admission_error, *, waiting_queue=None, runtime_controller=None):
        if not isinstance(admission_error, type) or not issubclass(admission_error, Exception):
            raise TypeError('An admission exception type is required')
        if issubclass(CoordinationUncertain,admission_error) or issubclass(admission_error,CoordinationUncertain):
            raise TypeError('Admission exception cannot include uncertain outcomes')
        try:admission_error('Admission error contract check')
        except Exception as exc:raise TypeError('Admission exception must accept one message') from exc
        self.broker=broker
        self.admission_error=admission_error
        self.waiting_queue=waiting_queue
        if runtime_controller is not None and not all(callable(getattr(runtime_controller,name,None)) for name in ('start','stop')):
            raise TypeError('Runtime controller must support start and stop')
        self.runtime_controller=runtime_controller

    @property
    def lifecycle_available(self):
        return self.runtime_controller is not None

    def start_runtime(self, runtime):
        if self.runtime_controller is None:raise RuntimeError('Runtime control is not configured')
        return self.runtime_controller.start(runtime)

    def stop_runtime(self, runtime):
        if self.runtime_controller is None:raise RuntimeError('Runtime control is not configured')
        return self.runtime_controller.stop(runtime)

    @property
    def lock_path(self):
        return self.broker.lock_path

    def readiness(self):
        return self.broker.readiness()

    def close(self):
        if self.waiting_queue:self.waiting_queue.close()
        return self.broker.close()

    def queue_snapshot(self):
        if self.waiting_queue is None:raise RuntimeError('Waiting queue is not configured')
        return self.waiting_queue.snapshot()

    def cancel_queued(self, ticket):
        if self.waiting_queue is None:raise RuntimeError('Waiting queue is not configured')
        return self.waiting_queue.cancel(ticket)

    def queue_ticket(self, ticket):
        if self.waiting_queue is None:raise RuntimeError('Waiting queue is not configured')
        return self.waiting_queue.describe(ticket)

    def recover(self):
        return self.broker.recover()

    @contextmanager
    def _translate(self, context):
        body_error=None
        entered=False
        try:
            with context as value:
                entered=True
                try:
                    yield value
                except BaseException as exc:
                    body_error=exc
                    raise
            if body_error is not None:raise body_error
        except Exception as exc:
            # A failure after entering may follow backend effects. Report an
            # uncertain outcome, never an ordinary pre-admission refusal.
            if exc is body_error:
                if isinstance(exc,(self.admission_error,SafeRefusal)):
                    raise CoordinationUncertain('Runtime coordination outcome is uncertain') from exc
                raise
            if entered:raise CoordinationUncertain('Runtime coordination outcome is uncertain') from exc
            if isinstance(exc,SafeRefusal):raise self.admission_error(str(exc)) from exc
            raise CoordinationUncertain('Runtime coordination outcome is uncertain') from exc

    def request(self, *args, **kwargs):
        if self.waiting_queue:
            kwargs.setdefault('timeout',3600)
            return self._translate(self.waiting_queue.request(*args, **kwargs))
        return self._translate(self.broker.request(*args, **kwargs))

    def maintenance(self, *args, **kwargs):
        return self._translate(self.broker.maintenance(*args, **kwargs))
