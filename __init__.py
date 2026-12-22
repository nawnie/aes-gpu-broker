"""ComfyUI custom-node entry, copied as __init__.py only after integration approval."""
import logging
import os
import sys
import threading
from pathlib import Path

NODE_CLASS_MAPPINGS = {}
if sys.platform == 'win32':
    WEB_DIRECTORY = './web'
BRIDGE = None


def initialize():
    global BRIDGE
    if sys.platform != 'win32':
        logging.warning('AES GPU Broker disabled: this beta requires Windows.')
        return
    if not os.environ.get('LOCALAPPDATA'):
        raise SystemExit('Cannot locate the resource journal; ComfyUI cannot safely start the queue.')
    root=Path(os.environ['LOCALAPPDATA'])/'hermes'/'plugin-data'/'aes-gpu-queue'
    journal=root/'comfy-reservation.json'
    try:
        import execution
        import server
        import comfy.model_management as models
        from .secret import load_or_create
        from .service import Bridge, register_routes
        from .queue_view import register as register_queue_view
        instance=server.PromptServer.instance
        main=sys.modules.get('__main__')
        worker=getattr(main,'prompt_worker',None)
        if (threading.current_thread() is not threading.main_thread() or not callable(worker)
                or any(getattr(t,'_target',None) is worker for t in threading.enumerate())):
            raise RuntimeError('ComfyUI worker startup order cannot be verified')
        secret=load_or_create(root/'comfy-resource-key.dpapi')
        bridge=Bridge(instance.prompt_queue,models,execution.PromptQueue,journal,secret,require_worker_started=True,
                      worker_check=lambda thread:getattr(thread,'_target',None) is worker)
        register_routes(instance,bridge)
        register_queue_view(instance,bridge.gate)
        bridge.install(cold_start=True)
        BRIDGE=bridge
    except Exception as exc:
        if os.path.lexists(journal):
            # Comfy's custom-node loader catches Exception and would otherwise
            # continue starting jobs despite an unresolved active reservation.
            raise SystemExit('Resource reservation is unresolved; ComfyUI cannot safely start the queue.') from exc
        logging.error('Resource bridge disabled: %s',type(exc).__name__)


initialize()
