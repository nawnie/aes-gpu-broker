"""Fail-closed process baseline for a fenced, model-free runtime job.

The caller must hold the admission fence while capturing and checking this
baseline, and must independently establish that its runtime reports no loaded
or in-flight models. A membership snapshot does not itself stop new launches.
"""
import psutil
from named_job import job_process_ids, owner_in_job


def _identities(pids):
    result={}
    for pid in pids:
        process=psutil.Process(pid)
        if not process.is_running():raise RuntimeError('Job process is not running')
        result[pid]=process.create_time()
    return result


class EmptyJobBaseline:
    def __init__(self,name,owner_pid,owner_created,identities):
        self.name=name;self.owner_pid=owner_pid;self.owner_created=owner_created
        self.identities=dict(identities)

    @classmethod
    def capture(cls,name,owner_pid,owner_created,*,runtime_empty):
        if not callable(runtime_empty) or runtime_empty() is not True:
            raise RuntimeError('Runtime is not verified empty')
        if not owner_in_job(name,owner_pid,owner_created):
            raise RuntimeError('Named job owner is unavailable')
        first=job_process_ids(name)
        if owner_pid not in first:raise RuntimeError('Named job omits its owner')
        identities=_identities(first)
        if (job_process_ids(name)!=first or not owner_in_job(name,owner_pid,owner_created)
                or runtime_empty() is not True):
            raise RuntimeError('Runtime job changed during baseline capture')
        return cls(name,owner_pid,owner_created,identities)

    def verify_empty(self,*,runtime_empty):
        if not callable(runtime_empty) or runtime_empty() is not True:return False
        if not owner_in_job(self.name,self.owner_pid,self.owner_created):return False
        members=job_process_ids(self.name)
        if members!=frozenset(self.identities):return False
        if _identities(members)!=self.identities:return False
        return (job_process_ids(self.name)==members
                and owner_in_job(self.name,self.owner_pid,self.owner_created)
                and runtime_empty() is True)
