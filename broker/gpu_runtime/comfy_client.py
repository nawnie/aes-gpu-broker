"""Staged reservation client. Uncertain ownership is never automatically released."""
import secrets
import threading
import time
import uuid
import json
import os
import tempfile
import importlib.util
import math
import ntpath
from contextlib import nullcontext
from pathlib import Path
from .settings import settings_lock


class BridgeRejected(RuntimeError):
    def __init__(self,code,message):
        super().__init__(message)
        self.code=code


class RequestNotSent(RuntimeError):
    """No reservation request was submitted to the verified listener."""


class ReservationClient:
    def __init__(self, transport, *, token=None, owner=None, interval=3, record_store=None, target=None, safety_check=None, purpose='monitor'):
        try:valid_interval=type(interval) in (int,float) and math.isfinite(interval) and 0<interval<=threading.TIMEOUT_MAX
        except OverflowError:valid_interval=False
        if not valid_interval:raise ValueError('Invalid reservation heartbeat interval')
        self.transport=transport
        self.token=token or secrets.token_hex(32)
        self.owner=owner or 'monitor-'+uuid.uuid4().hex
        self.interval=interval
        self.stop=threading.Event()
        self.lost=threading.Event()
        self.thread=None
        self.active=False
        self.known_unacquired=False
        self.release_requested=False
        self.release_confirmed=False
        self.acquisition_available=True
        self._lifecycle_lock=threading.RLock()
        self.record_store=record_store
        self.target=target or {}
        self.safety_check=safety_check
        if purpose not in ('monitor','broker'):raise ValueError('Invalid reservation purpose')
        self.purpose=purpose

    def action(self, name):
        body={'action':name}
        if name!='status':body['token']=self.token
        if name in ('acquire','resume'):body['owner']=self.owner
        return self.transport(body)

    def enqueue_wait(self, ticket):
        return self.transport({'action':'enqueue','token':self.token,'owner':self.owner,'ticket':ticket})

    def renew_wait(self):
        return self.action('renew_wait')

    def cancel_wait(self):
        return self.action('cancel_wait')

    def acquire(self):
        with self._lifecycle_lock:return self._acquire()

    def _acquire(self):
        with self._lifecycle_lock:
            if not self.acquisition_available:
                raise RuntimeError('Reservation clients require a fresh token for each acquisition')
            self.acquisition_available=False
        # A previous rejected attempt says nothing about this attempt.
        self.known_unacquired=False
        self.release_requested=False
        if self.record_store:
            import psutil
            try:
                self.record_store.save({'version':1,'purpose':self.purpose,'token':self.token,'owner':self.owner,'pid':os.getpid(),
                                        'created':psutil.Process().create_time(),'target':self.target,'phase':'acquiring'})
            except Exception:
                # No bridge request has been submitted; preserve any record
                # that was already present or published before the failure.
                self.known_unacquired=True
                raise
        try:
            state=self.action('acquire')
        except (BridgeRejected,RequestNotSent) as exc:
            if isinstance(exc,RequestNotSent) or exc.code in (400,409):
                if self.record_store:self.record_store.clear(self.token,self.owner)
                self.known_unacquired=True
                with self._lifecycle_lock:self.acquisition_available=True
            raise
        if state.get('state')!='reserved':raise RuntimeError('ComfyUI did not confirm the reservation')
        if self.record_store:self.record_store.update(self.token,self.owner,'ready')
        self.active=True
        self.thread=threading.Thread(target=self._heartbeat,name='comfy-reservation-heartbeat',daemon=True)
        self.thread.start()
        return state
    def _heartbeat(self):
        try:
            while not self.stop.wait(self.interval):
                if self.safety_check and not self.safety_check():
                    raise RuntimeError('ComfyUI process coverage changed')
                if self.action('renew').get('state')!='reserved':
                    raise RuntimeError('Reservation no longer active')
        except BaseException:
            self.lost.set()

    def unload(self, timeout=60):
        if not self.active or self.lost.is_set():raise RuntimeError('Reservation is not active')
        self.action('unload')
        deadline=time.monotonic()+timeout
        while time.monotonic()<deadline:
            if self.lost.is_set():raise RuntimeError('Reservation heartbeat was lost')
            state=self.action('status')
            if state.get('state')!='reserved':raise RuntimeError('Reservation is no longer active')
            if state.get('maintenance')=='complete':return state
            if state.get('maintenance')=='failed':raise RuntimeError('ComfyUI model unload failed')
            time.sleep(.1)
        try:
            self.action('cancel_unload')
        except Exception as exc:
            raise TimeoutError('ComfyUI unload completion is unknown; reservation retained for recovery') from exc
        raise TimeoutError('ComfyUI unload did not start and was safely cancelled')

    def release(self, *, model_tree_exited):
        with self._lifecycle_lock:return self._release(model_tree_exited=model_tree_exited)

    def _release(self, *, model_tree_exited):
        if not model_tree_exited:
            raise RuntimeError('Owned model process tree has not been verified stopped')
        self.stop.set()
        if self.thread:self.thread.join(timeout=self.interval+3)
        if self.thread and self.thread.is_alive():
            raise RuntimeError('Reservation heartbeat did not stop; ownership is uncertain')
        if self.record_store:self.record_store.update(self.token,self.owner,'release_requested')
        self.release_requested=True
        def after_worker_cleanup(action):
            # Only an authenticated, explicit busy rejection is retryable.
            # Network errors and all other outcomes remain uncertain.
            deadline=time.monotonic()+5
            while True:
                try:return self.action(action)
                except BridgeRejected as exc:
                    expected=('ComfyUI worker has not finished maintenance or cleanup'
                              if action=='release' else 'ComfyUI state is not clear')
                    if exc.code!=409 or str(exc)!=expected or time.monotonic()>=deadline:raise
                    time.sleep(.1)
        def resume():
            state=after_worker_cleanup('resume')
            if state.get('state')!='reserved':raise RuntimeError('ComfyUI did not confirm reservation resume')
            return state
        try:
            if self.lost.is_set():
                state=self.action('status')
                if state.get('state')=='quarantined':state=resume()
                if state.get('state')=='reserved':state=after_worker_cleanup('release')
                elif state.get('state')=='free':
                    if self.confirm_release():return {'state':'free'}
                    raise RuntimeError('Free status does not confirm this reservation was released')
            else:state=after_worker_cleanup('release')
        except BridgeRejected as exc:
            # Expiry can occur before heartbeat loss is observed or during a
            # cleanup retry. Reconcile only the authenticated rejection.
            if exc.code!=409 or str(exc)!='Reservation outcome is uncertain; recovery requires owner verification':raise
            state=self.action('status')
            if state.get('state')!='quarantined' or state.get('owner')!=self.owner:raise
            state=resume()
            if state.get('state')=='reserved':state=after_worker_cleanup('release')
        if state.get('state')!='free':raise RuntimeError('ComfyUI did not confirm reservation release')
        self.release_confirmed=True
        self._finish_confirmed_release()
        return state

    def _finish_confirmed_release(self):
        if not self.release_confirmed:raise RuntimeError('Release has not been confirmed')
        self.active=False
        if self.record_store:
            try:self.record_store.clear(self.token,self.owner)
            except FileNotFoundError:pass
        self.release_requested=False

    def confirm_release(self):
        """Reconcile only a release this client attempted, using its exact token."""
        with self._lifecycle_lock:return self._confirm_release()

    def _confirm_release(self):
        if self.release_confirmed:
            self._finish_confirmed_release()
            return True
        if not self.release_requested:return False
        receipt=self.action('release_receipt')
        if not isinstance(receipt,dict) or receipt.get('released') is not True:return False
        self.release_confirmed=True
        self._finish_confirmed_release()
        return True

    def mark_launching(self):
        if self.record_store:self.record_store.update(self.token,self.owner,'running')

    def mark_safe(self):
        if self.record_store:self.record_store.update(self.token,self.owner,'safe')


class LeaseRecord:
    """DPAPI-protected owner/token survives an uncertain acquire or client crash."""
    def __init__(self,path):
        self.path=Path(path)
        self.lock_path=self.path.with_suffix('.lock')

    def _encrypt(self,record):
        import win32crypt
        return win32crypt.CryptProtectData(json.dumps(record).encode(),'Shawn ComfyUI reservation',None,None,None,0)

    def _read(self):
        import win32crypt
        _,raw=win32crypt.CryptUnprotectData(self.path.read_bytes(),None,None,None,0)
        return json.loads(raw)

    def _write(self,encrypted,*,create):
        with tempfile.NamedTemporaryFile('wb',dir=self.path.parent,prefix='lease-',delete=False) as stream:
            temp=Path(stream.name);stream.write(encrypted);stream.flush();os.fsync(stream.fileno())
        try:
            if create:
                try:os.link(temp,self.path)
                except FileExistsError:raise RuntimeError('A previous ComfyUI reservation requires recovery')
            else:os.replace(temp,self.path)
        finally:temp.unlink(missing_ok=True)

    def save(self, record):
        self.path.parent.mkdir(parents=True,exist_ok=True)
        with settings_lock(self.lock_path):self._write(self._encrypt(record),create=True)

    def read(self):
        with settings_lock(self.lock_path):return self._read()

    def update(self,token,owner,phase):
        if phase not in ('ready','running','safe','release_requested'):raise ValueError('Invalid reservation phase')
        with settings_lock(self.lock_path):
            record=self._read()
            if record.get('token')!=token or record.get('owner')!=owner:raise RuntimeError('Local reservation record does not match')
            record['phase']=phase
            self._write(self._encrypt(record),create=False)

    def clear(self,token,owner):
        with settings_lock(self.lock_path):
            record=self._read()
            if record.get('token')!=token or record.get('owner')!=owner:
                raise RuntimeError('Local reservation record does not match')
            self.path.unlink()


def local_client(facts, data_path, request, verify, *, recovery=False, safety_check=None, purpose='monitor'):
    """Construct a client only for the verified, sole known Desktop listener."""
    comfy=facts.get('comfy') or {}
    if not comfy.get('available') or (not recovery and not comfy.get('recognized_processes_clear')):
        raise RuntimeError('ComfyUI process inventory or listener is not suitable for coordinated GPU use')
    key=Path(data_path)/'comfy-resource-key.dpapi'
    if not key.is_file():
        raise RuntimeError('ComfyUI resource bridge is not active')
    import win32crypt
    _,raw=win32crypt.CryptUnprotectData(key.read_bytes(),None,None,None,0)
    secret=raw.decode('ascii')
    if len(secret)!=64 or any(c not in '0123456789abcdef' for c in secret):
        raise RuntimeError('ComfyUI resource bridge key is invalid')
    origin=comfy['origin']
    import psutil
    listeners=comfy.get('listener_pids')
    if not isinstance(listeners,list) or not listeners or any(type(pid) is not int or pid<=0 for pid in listeners):
        raise RuntimeError('ComfyUI listener identities are unavailable')
    try:
        generations={pid:psutil.Process(pid).create_time() for pid in listeners}
    except (psutil.NoSuchProcess,psutil.AccessDenied,psutil.ZombieProcess) as exc:
        raise RuntimeError('ComfyUI listener generation is unavailable') from exc
    def same_generations():
        try:
            return all(psutil.Process(pid).is_running() and psutil.Process(pid).create_time()==created
                       for pid,created in generations.items())
        except (psutil.NoSuchProcess,psutil.AccessDenied,psutil.ZombieProcess):return False
    wire_path=Path(__file__).resolve().parents[1]/'comfy_bridge'/'wire.py'
    spec=importlib.util.spec_from_file_location('shawn_resource_wire_client',wire_path)
    wire=importlib.util.module_from_spec(spec);spec.loader.exec_module(wire)
    def transport(body):
        try:
            if not verify() or not same_generations():
                raise RuntimeError('The verified ComfyUI listener changed')
            nonce=secrets.token_hex(32)
            response=request(origin+'/shawn-resource/challenge',{'nonce':nonce,'proof':wire.challenge_proof(secret,nonce)})
            challenge=response.get('challenge')
            if not isinstance(challenge,str) or len(challenge)!=64 or any(c not in '0123456789abcdef' for c in challenge):
                raise RuntimeError('Invalid ComfyUI bridge challenge')
            envelope=wire.seal(secret,challenge,body,'request')
        except Exception as exc:
            raise RequestNotSent('Reservation request was not sent: '+type(exc).__name__) from exc
        encrypted=request(origin+'/shawn-resource/reservation',envelope)
        if not verify() or not same_generations():
            raise RuntimeError('The verified ComfyUI listener changed while handling the request')
        try:
            signed=wire.open_message(secret,challenge,encrypted,'response')
        except Exception as exc:
            raise RuntimeError('ComfyUI bridge response could not be authenticated') from exc
        if not isinstance(signed,dict) or type(signed.get('ok')) is not bool:
            raise RuntimeError('Invalid ComfyUI bridge response')
        if not signed['ok']:
            raise BridgeRejected(signed.get('code'),str(signed.get('error') or 'Bridge rejected request')[:300])
        result=signed.get('data')
        if not isinstance(result,dict):raise RuntimeError('Invalid ComfyUI bridge data')
        if body.get('action')=='status' and (result.get('protocol')!=1 or result.get('server_pid') not in comfy.get('listener_pids',[])):
            raise RuntimeError('The resource bridge owner or protocol does not match the verified listener')
        return result
    target={'origin':origin,'pid':comfy.get('pid'),'listener_pids':listeners,
            'listener_generations':{str(pid):created for pid,created in generations.items()}}
    return ReservationClient(transport,record_store=LeaseRecord(Path(data_path)/'comfy-client-lease.dpapi'),target=target,safety_check=safety_check,purpose=purpose)


def recover_abandoned(client, model_path):
    """Recover with the command lease held across this entire call.

    The caller must also hold the same lease around every model launch. This
    low-level function does not itself serialize phase changes with launches.
    """
    with getattr(client,'_lifecycle_lock',nullcontext()):
        return _recover_abandoned(client,model_path)


def _recover_abandoned(client, model_path):
    import psutil
    heartbeat=getattr(client,'thread',None)
    if getattr(client,'active',False) or (heartbeat is not None and heartbeat.is_alive()):
        raise RuntimeError('Recovery requires a separate inactive reservation client')
    if getattr(client,'release_confirmed',False):
        client._finish_confirmed_release()
        return {'ok':True,'message':'Recovered the confirmed reservation release.'}
    record=client.record_store.read()
    if record.get('purpose','monitor')!='monitor':
        raise RuntimeError('Broker-owned reservation requires runtime-specific recovery')
    created=record.get('created');pid=record.get('pid')
    try:valid_created=type(created) in (int,float) and math.isfinite(created) and created>0
    except OverflowError:valid_created=False
    if record.get('version')!=1 or type(pid) is not int or pid<=0 or not valid_created:
        raise RuntimeError('Local reservation record is invalid')
    owner_alive=False
    try:
        old=psutil.Process(record['pid'])
        owner_alive=abs(old.create_time()-record['created'])<.01 and old.is_running()
    except psutil.NoSuchProcess:
        pass
    except psutil.AccessDenied as exc:
        raise RuntimeError('Cannot verify the original command owner') from exc
    phase=record.get('phase','running')
    if phase not in ('acquiring','ready','running','safe','release_requested'):
        raise RuntimeError('Local reservation phase is invalid')
    if owner_alive and phase=='running':
        raise RuntimeError('The original command owner may still be running the model')
    previous=record.get('target') or {}
    old_pids=previous.get('listener_pids')
    current=client.target.get('listener_pids') if isinstance(client.target,dict) else None
    if (not isinstance(old_pids,list) or not old_pids or not isinstance(current,list) or not current
            or any(type(pid) is not int or pid<=0 for pid in old_pids+current)):
        raise RuntimeError('Original ComfyUI listener identity is unavailable')
    old_generations=previous.get('listener_generations')
    current_generations=client.target.get('listener_generations')
    if (not isinstance(old_generations,dict) or not isinstance(current_generations,dict)
            or any(str(pid) not in old_generations for pid in old_pids)
            or any(str(pid) not in current_generations for pid in current)):
        raise RuntimeError('Original ComfyUI listener generation is unavailable; manual recovery is required')
    try:
        valid=all(type(value) in (int,float) and math.isfinite(value) and value>0
                  for value in [*[old_generations[str(pid)] for pid in old_pids],
                                *[current_generations[str(pid)] for pid in current]])
    except OverflowError:valid=False
    if not valid:raise RuntimeError('ComfyUI listener generation is invalid')
    for pid in set(old_pids).intersection(current):
        before=old_generations[str(pid)];now=current_generations[str(pid)]
        if before!=now:
            raise RuntimeError('ComfyUI listener process generation changed')
    for pid in old_pids:
        if pid not in current and psutil.pid_exists(pid):
            raise RuntimeError('The original ComfyUI listener may still be running')
    model=ntpath.normcase(ntpath.normpath(os.path.realpath(str(Path(model_path)))))
    for proc in psutil.process_iter(['name']):
        name=(proc.info.get('name') or '').casefold()
        if not name:
            raise RuntimeError('Cannot verify all possible model processes')
        # Versioned Python executables are common on Windows.  Treat all of
        # them and all llama CLI variants as possible owners during recovery.
        if not (name.startswith('python') or name.startswith('pypy') or name.startswith('llama')):
            continue
        try:
            args=[str(x) for x in proc.cmdline()]
        except psutil.NoSuchProcess:
            continue
        except (psutil.AccessDenied,psutil.ZombieProcess) as exc:
            raise RuntimeError('Cannot verify all possible model processes') from exc
        possible_models=[]
        for index,arg in enumerate(args):
            lower=arg.casefold()
            if lower.startswith(('--model=','--model-path=','-m=')):
                possible_models.append(arg.split('=',1)[1])
            elif lower in ('--model','--model-path','-m') and index+1<len(args):
                possible_models.append(args[index+1])
            elif ntpath.isabs(arg):possible_models.append(arg)
        if any(x.replace('\\','/').casefold().endswith('/job_helper.py') for x in args):
            raise RuntimeError('A possible command-model process is still running')
        try:
            cwd=None
            for candidate in possible_models:
                if not ntpath.isabs(candidate):
                    if cwd is None:cwd=proc.cwd()
                    candidate=ntpath.join(cwd,candidate)
                if ntpath.normcase(ntpath.normpath(os.path.realpath(candidate)))==model:
                    raise RuntimeError('A possible command-model process is still running')
        except psutil.NoSuchProcess:
            continue
        except (psutil.AccessDenied,psutil.ZombieProcess) as exc:
            raise RuntimeError('Cannot verify all possible model processes') from exc
    client.token=record['token'];client.owner=record['owner']
    if hasattr(client,'_lifecycle_lock'):
        with client._lifecycle_lock:
            client.acquisition_available=False
            client.release_confirmed=False
            client.release_requested=False
    state=client.action('status')
    reconciled_owner=False
    if state.get('state')=='reserved' and state.get('owner')!=client.owner:
        raise RuntimeError('The active ComfyUI reservation has a different owner')
    if state.get('state')=='quarantined':state=client.action('resume')
    if state.get('state')=='reserved':
        reconciled_owner=True
        client.record_store.update(client.token,client.owner,'release_requested')
        state=client.action('release')
    if state.get('state')!='free':raise RuntimeError('ComfyUI did not confirm recovery')
    if not reconciled_owner:
        if phase=='acquiring':
            raise RuntimeError('An acquire request may still be in flight; the recovery record was retained')
        if phase!='release_requested' or client.action('release_receipt').get('released') is not True:
            raise RuntimeError('Free status does not confirm this reservation was released; recovery record retained')
    if hasattr(client,'_finish_confirmed_release'):
        client.release_confirmed=True
        client._finish_confirmed_release()
    else:client.record_store.clear(client.token,client.owner)
    return {'ok':True,'message':'Recovered the reservation after verifying model-process and listener ownership.'}
