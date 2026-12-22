"""Opt-in, no-unload capacity policy for the standalone local coordinator.

Estimates must include incremental peak allocation and are operator-provided;
unknown models and unavailable memory measurements fail closed. This cannot
reserve VRAM from processes that bypass the coordinator.
"""
from math import isfinite


def configured_policy(config, measure):
    if not isinstance(config, dict) or set(config) != {'models', 'headroom_mib'}:
        raise ValueError('no_eviction requires models and headroom_mib')
    models, headroom = config['models'], config['headroom_mib']
    if type(headroom) is not int or headroom < 0 or not isinstance(models, dict) or not models:
        raise ValueError('invalid no_eviction capacity configuration')
    allocations = {}
    for runtime, entries in models.items():
        if not isinstance(runtime, str) or not runtime or not isinstance(entries, dict) or not entries:
            raise ValueError('invalid no_eviction runtime configuration')
        for model, amount in entries.items():
            if not isinstance(model, str) or not model or type(amount) is not int or amount <= 0:
                raise ValueError('invalid no_eviction model estimate')
            allocations[(runtime, model)] = amount
    def check(runtime, model, _states):
        required = allocations.get((runtime, model))
        if required is None:
            return False
        try:
            available = measure()
        except Exception:
            return False
        try:
            return (type(available) in (int, float) and isfinite(available) and
                    available >= required + headroom)
        except (OverflowError, ValueError):
            return False
    return check
