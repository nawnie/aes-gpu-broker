"""Conservative capacity policy for a cooperating Hermes runtime broker.

The owner must provide verified per-model incremental allocation estimates and
fresh device measurements. Unknown values deny admission; this is not a global
GPU reservation and cannot control nonparticipating processes.
"""
import math


class SafeRefusal(RuntimeError):
    """A request was refused before forwarding and any cleanup is confirmed."""


class ComfyBusy(SafeRefusal):
    """A known, safely retryable ComfyUI queue or worker contention."""


class CapacityRejected(SafeRefusal):
    """A measured or configured capacity check refused admission safely."""


class ExclusiveCapacity:
    """Unload Comfy models under the lease and require measurable free VRAM.

    This is an exclusivity policy, not an estimate that a particular model
    will fit. A model larger than the remaining memory can still fail to load.
    """
    def __init__(self,measure,*,minimum_free_mib):
        if not callable(measure) or not CapacityPolicy._valid(minimum_free_mib):
            raise ValueError('Valid GPU measurement and minimum free memory are required')
        self.measure=measure;self.minimum_free_mib=minimum_free_mib

    def __call__(self,client,runtime,model):
        client.unload()
        free=self.measure()
        if not CapacityPolicy._valid(free) or free<self.minimum_free_mib:
            raise CapacityRejected('GPU memory is unavailable after ComfyUI model unload')


class CapacityPolicy:
    def __init__(self, measure, required_mib, *, headroom_mib, allow_idle_comfy_unload=False):
        if not callable(measure) or not callable(required_mib):
            raise ValueError('Measured capacity and model estimates are required')
        if not self._valid(headroom_mib):raise ValueError('Invalid GPU headroom')
        if type(allow_idle_comfy_unload) is not bool:raise ValueError('Unload setting must be boolean')
        self.measure=measure;self.required_mib=required_mib
        self.headroom_mib=headroom_mib;self.allow_unload=allow_idle_comfy_unload

    @staticmethod
    def _valid(value):
        if type(value) not in (int,float):return False
        try:return math.isfinite(value) and value>=0
        except OverflowError:return False

    def __call__(self, client, runtime, model):
        required=self.required_mib(runtime,model)
        if not self._valid(required):raise CapacityRejected('Model GPU allocation is unknown')
        free=self.measure()
        if not self._valid(free):raise CapacityRejected('GPU memory measurement is unavailable')
        if free>=required+self.headroom_mib:return
        if not self.allow_unload:raise CapacityRejected('GPU headroom is insufficient')
        client.unload()
        free=self.measure()
        if not self._valid(free) or free<required+self.headroom_mib:
            raise CapacityRejected('GPU headroom remains insufficient after ComfyUI unload')
