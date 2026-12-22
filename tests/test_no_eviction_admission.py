from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import threading
import pytest
from admission import AdmissionError, Coordinator, Snapshot


class Runtime:
    def __init__(self, name, residents):
        self.name = name
        self.residents = frozenset(residents)
        self.busy = False
        self.unloads = []
    def snapshot(self):
        return Snapshot(self.residents, self.busy)
    def unload(self, model):
        self.unloads.append(model)
        raise AssertionError('must not unload')


def test_capacity_check_under_lock_preserves_existing_models(tmp_path):
    a, b = Runtime('a', ['x']), Runtime('b', ['y'])
    coordinator = Coordinator(tmp_path / 'lease', [a, b])
    with coordinator.request_no_eviction('a', 'x', lambda _runtime, _model, state: state['b'].residents == {'y'}):
        assert coordinator.uncertain_path.exists()
        assert coordinator.readiness()['ready'] is False
    assert not coordinator.uncertain_path.exists()
    assert a.unloads == b.unloads == []


def test_refuses_unknown_capacity_before_work_without_quarantine(tmp_path):
    runtime = Runtime('a', [])
    coordinator = Coordinator(tmp_path / 'lease', [runtime])
    for result in (None, False, 1):
        with pytest.raises(AdmissionError, match='capacity'):
            with coordinator.request_no_eviction('a', 'x', lambda _runtime, _model, _state: result):
                pytest.fail('work forwarded')
    assert not coordinator.uncertain_path.exists()
    assert runtime.unloads == []


def test_ambiguous_outcome_stays_quarantined(tmp_path):
    runtime = Runtime('a', [])
    coordinator = Coordinator(tmp_path / 'lease', [runtime])
    with pytest.raises(RuntimeError, match='lost'):
        with coordinator.request_no_eviction('a', 'x', lambda _runtime, _model, _state: True):
            raise RuntimeError('lost response')
    assert coordinator.uncertain_path.exists()
    with pytest.raises(AdmissionError, match='unresolved'):
        with coordinator.request_no_eviction('a', 'x', lambda _runtime, _model, _state: True):
            pytest.fail('quarantined work forwarded')


def test_competing_requests_cannot_overlap(tmp_path):
    runtime = Runtime('a', [])
    coordinator = Coordinator(tmp_path / 'lease', [runtime])
    entered = threading.Event()
    release = threading.Event()
    def first():
        with coordinator.request_no_eviction('a', 'x', lambda _runtime, _model, _state: True):
            entered.set()
            assert release.wait(3)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(first)
        assert entered.wait(3)
        try:
            with pytest.raises(AdmissionError, match='lock unavailable'):
                with coordinator.request_no_eviction('a', 'x', lambda _runtime, _model, _state: True, timeout=0):
                    pytest.fail('overlapping work forwarded')
        finally:
            release.set()
        future.result()
from no_eviction_policy import configured_policy


def test_configured_policy_requires_known_model_and_real_headroom():
    config = {'models': {'a': {'x': 4000}}, 'headroom_mib': 1024}
    for free, expected in [(None, False), (float('nan'), False), (5023, False), (5024, True)]:
        policy = configured_policy(config, lambda: free)
        assert policy('a', 'x', {}) is expected
        assert not policy('a', 'other', {})


def test_integrated_request_preserves_foreign_residents(tmp_path):
    a, b = Runtime('a', ['x']), Runtime('b', ['y'])
    policy = configured_policy({'models': {'a': {'x': 500}}, 'headroom_mib': 100}, lambda: 1000)
    coordinator = Coordinator(tmp_path / 'lease', [a, b], no_eviction_capacity=policy)
    with coordinator.request('a', 'x', require_resident=True):
        pass
    assert not a.unloads and not b.unloads
