"""Targeted lifecycle operations for fenced, owned runtime processes."""
import math
from pathlib import Path
import subprocess
import sys
import threading
import time

from admission import process_lock
from job_baseline import EmptyJobBaseline
from named_job import job_exists, owner_in_job, terminate_verified_owner


class RuntimeStartError(RuntimeError):
    def __init__(self,message,*,job,process):
        super().__init__(message)
        self.job=job
        self.process=process


def start_fenced_runtime(fence,command,*,ready,runtime_empty,verify_backend,timeout=30,env=None,cwd=None):
    """Start a dedicated named-job owner and capture its model-free baseline.

    The caller must verify the backend listener is in the new job and must not
    expose it for requests until this function returns. On uncertain startup,
    the exception retains the job name and process for explicit recovery.
    """
    if type(timeout) not in (int,float) or not math.isfinite(timeout) or not 0<timeout<=300:
        raise ValueError('Invalid start timeout')
    if (not isinstance(command,(list,tuple)) or not command or not all(isinstance(x,str) and x for x in command)
            or not Path(command[0]).is_absolute() or not Path(command[0]).is_file()):
        raise ValueError('An absolute executable and argument list are required')
    if not all(callable(fn) for fn in (ready,runtime_empty,verify_backend)):
        raise ValueError('Runtime readiness and backend verification are required')
    previous=fence._read()
    name=fence.reserve(expected_job=previous['job'] if previous else None)
    args=[sys.executable,str(Path(__file__).with_name('fenced_owner.py')),
          '--lock',str(fence.lock_path),'--state',str(fence.state_path),
          '--admission',str(fence.admission_lock),'--generation',name,'--',*command]
    process=subprocess.Popen(args,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                             env=env,cwd=cwd,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
    deadline=time.monotonic()+timeout;last_error=None
    while time.monotonic()<deadline:
        if process.poll() is not None:
            raise RuntimeStartError('Runtime owner exited during startup',job=name,process=process)
        try:
            state=fence._read()
            if state and state.get('job')!=name:raise RuntimeError('Runtime generation changed during startup')
            if state and state.get('phase')=='active' and ready() is True:
                with process_lock(fence.admission_lock,max(0,deadline-time.monotonic())):
                    with process_lock(fence.lock_path,max(0,deadline-time.monotonic())):
                        current=fence._read()
                        if current!=state:raise RuntimeError('Runtime generation changed during startup')
                        if not owner_in_job(name,state['owner_pid'],state['owner_created']):
                            raise RuntimeError('Runtime owner is not in its job')
                        if verify_backend(name,state) is not True:raise RuntimeError('Backend identity is unverified')
                        baseline=EmptyJobBaseline.capture(name,state['owner_pid'],state['owner_created'],runtime_empty=runtime_empty)
                        return process,baseline
        except Exception as exc:
            last_error=type(exc).__name__+': '+str(exc)
        time.sleep(.1)
    raise RuntimeStartError('Runtime startup could not be verified'+(': '+last_error if last_error else ''),job=name,process=process)


def stop_empty_runtime(fence,baseline,*,runtime_empty,timeout=30):
    """Stop one exact owned runtime only after model and job checks succeed.

    The admission lock prevents a cooperating broker from starting work while
    the owner is stopped. A job held open by another observer is not treated
    as stopped; callers must reconcile it before starting a replacement.
    """
    if type(timeout) not in (int,float) or not math.isfinite(timeout) or not 0<timeout<=300:
        raise ValueError('Invalid stop timeout')
    deadline=time.monotonic()+timeout
    with process_lock(fence.admission_lock,timeout):
        with process_lock(fence.lock_path,max(0,deadline-time.monotonic())):
            state=fence._read()
            if (not state or state.get('phase')!='active' or state.get('job')!=baseline.name
                    or state.get('owner_pid')!=baseline.owner_pid
                    or state.get('owner_created')!=baseline.owner_created):
                raise RuntimeError('Runtime owner generation changed')
            if not baseline.verify_empty(runtime_empty=runtime_empty):
                raise RuntimeError('Runtime model or owned worker is still active')
            terminate_verified_owner(baseline.name,baseline.owner_pid,baseline.owner_created)
            while job_exists(baseline.name):
                if time.monotonic()>=deadline:raise TimeoutError('Owned runtime job has not exited')
                time.sleep(.05)


class FencedRuntimeController:
    """Start and stop only runtimes launched and verified by this controller.

    A failed or uncertain start is deliberately retained and cannot be retried
    blindly. Recovery of a pre-existing owner requires an independent proof;
    this controller does not adopt one from a PID or an HTTP health response.
    """
    def __init__(self, specs):
        if not isinstance(specs, dict) or not specs:
            raise ValueError('Runtime specifications are required')
        self._specs=dict(specs)
        fences=[Path(spec['fence'].admission_lock).resolve() for spec in specs.values()]
        if any(os_path != fences[0] for os_path in fences[1:]):
            raise ValueError('Managed runtimes must share one admission fence')
        self._admission_lock=fences[0]
        self._locks={name:threading.Lock() for name in specs}
        self._instances={}
        self._uncertain={}

    def _spec(self, name):
        if name not in self._specs:raise ValueError('Unknown managed runtime')
        return self._specs[name]

    @property
    def runtime_names(self):
        return frozenset(self._specs)

    def owner_fence(self):
        """Hold across the broker lease, including the final exit check."""
        return process_lock(self._admission_lock,3600)

    def verify_empty_under_fence(self):
        """Verify every owned job is at its empty baseline; caller holds fence.

        This intentionally does not acquire per-runtime locks: a pending
        start/stop can hold one while waiting for the caller's admission fence.
        """
        if self._uncertain or set(self._instances)!=set(self._specs):return False
        instances=dict(self._instances)
        for name,(_,baseline) in instances.items():
            if not baseline.verify_empty(runtime_empty=self._specs[name]['runtime_empty']):return False
        return self._instances==instances and not self._uncertain

    def verify_backends_under_fence(self):
        """Verify that each currently owned backend still matches its job."""
        if self._uncertain or set(self._instances)!=set(self._specs):return False
        instances=dict(self._instances)
        for name,(_,baseline) in instances.items():
            state={'job':baseline.name,'owner_pid':baseline.owner_pid,'owner_created':baseline.owner_created}
            if self._specs[name]['verify_backend'](baseline.name,state) is not True:return False
        return self._instances==instances and not self._uncertain

    def start(self, name):
        spec=self._spec(name)
        with self._locks[name]:
            if name in self._uncertain:raise RuntimeError('Runtime start requires recovery')
            if name in self._instances:raise RuntimeError('Runtime is already managed')
            try:
                process,baseline=start_fenced_runtime(**spec)
            except RuntimeStartError as exc:
                self._uncertain[name]=(exc.job,exc.process)
                raise
            self._instances[name]=(process,baseline)
            return {'runtime':name,'state':'running'}

    def stop(self, name):
        spec=self._spec(name)
        with self._locks[name]:
            if name in self._uncertain:raise RuntimeError('Runtime start requires recovery')
            if name not in self._instances:raise RuntimeError('Runtime is not owned by this controller')
            process,baseline=self._instances[name]
            stop_empty_runtime(spec['fence'],baseline,runtime_empty=spec['runtime_empty'],
                               timeout=spec.get('timeout',30))
            process.wait(timeout=5)
            del self._instances[name]
            return {'runtime':name,'state':'stopped'}
