"""Regression from Sager llama.cpp dev build 13599 during model unload."""
import io,json,urllib.error
from unittest.mock import patch
import pytest
from admission import RuntimeTransition,Coordinator,Snapshot
from adapters import HttpTransport,LlamaRuntime

def failure(req, message="model name=trial is not running",code=400):
    payload=json.dumps({"error":{"code":code,"message":message,"type":"invalid_request_error"}}).encode()
    return urllib.error.HTTPError(req.full_url,code,"Bad Request",{},io.BytesIO(payload))

@pytest.mark.parametrize("endpoint",["/slots?model=trial&autoload=false","/metrics?model=trial&autoload=false"])
def test_unload_registry_race_is_transient(endpoint):
    transport=HttpTransport("http://127.0.0.1:1","fixture")
    with patch("adapters._OPENER.open",side_effect=lambda req,**kw: (_ for _ in ()).throw(failure(req))):
        with pytest.raises(RuntimeTransition):transport(endpoint)

@pytest.mark.parametrize("endpoint,message,code",[
    ("/slots?model=trial&autoload=false","model name=other is not running",400),
    ("/metrics?model=trial&autoload=false","invalid other argument",400),
    ("/slots?model=trial&autoload=true","model name=trial is not running",400),
    ("/models","model name=trial is not running",400),
    ("/slots?model=trial&autoload=false","model name=trial is not running",401),
])
def test_unrelated_errors_are_not_reinterpreted(endpoint,message,code):
    transport=HttpTransport("http://127.0.0.1:1","fixture")
    with patch("adapters._OPENER.open",side_effect=lambda req,**kw: (_ for _ in ()).throw(failure(req,message,code))):
        with pytest.raises(urllib.error.HTTPError):transport(endpoint)

def test_retry_requires_fresh_complete_snapshot(tmp_path):
    runtime=LlamaRuntime("runtime",lambda *a,**kw:None)
    coordinator=Coordinator(tmp_path/"lock",[runtime],settle_timeout=.5)
    with patch.object(runtime,"snapshot",side_effect=[RuntimeTransition("unloading"),Snapshot(frozenset(),False)]):
        assert coordinator._stable_snapshots()=={"runtime":Snapshot(frozenset(),False)}
    with patch.object(runtime,"snapshot",side_effect=RuntimeTransition("persistent failure")):
        from admission import AdmissionError
        with pytest.raises(AdmissionError):coordinator._stable_snapshots(timeout=.01)


def test_unload_waits_for_registry_to_confirm_child_exit():
    statuses=iter(["loaded","loaded","unloading","unloaded"])
    events=[]
    def request(path,body=None):
        events.append((path,body))
        if path=="/models/unload":return {}
        assert path=="/models"
        return {"data":[{"id":"trial","status":{"value":next(statuses)}}]}
    runtime=LlamaRuntime("runtime",request)
    with patch("time.sleep",return_value=None):
        runtime.unload("trial")
    assert events==[("/models/unload",{"model":"trial"})]+[("/models",None)]*4

@pytest.mark.parametrize("status",["loading","invalid"])
def test_unload_unknown_or_reloading_is_refused(status):
    def request(path,body=None):
        if path=="/models/unload":return {}
        return {"data":[{"id":"trial","status":{"value":status}}]}
    with pytest.raises(ValueError):LlamaRuntime("runtime",request).unload("trial")

def test_unload_never_confirms_a_still_loaded_model():
    def request(path,body=None):
        if path=="/models/unload":return {}
        return {"data":[{"id":"trial","status":{"value":"loaded"}}]}
    with patch("time.monotonic",side_effect=[0,16]):
        with pytest.raises(RuntimeTransition):LlamaRuntime("runtime",request).unload("trial")

