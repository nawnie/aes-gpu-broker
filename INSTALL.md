# Isolated beta setup

Use a disposable Windows test account on a non-production PC, one NVIDIA
GPU, Python 3.12, a stopped, dedicated ComfyUI installation and a trusted
llama-server build with router support and an existing model preset. The
router must accept the flags in broker/setup_local.py. Keep all listeners
on loopback. Do not reuse a running installation or a synced directory.

## 1. Test the source

Choose one method. Extract a ZIP outside custom_nodes or use the Registry
folder custom_nodes/aes-gpu-broker directly. For Registry installs, stop
ComfyUI and finish setup before the first restart with the extension.
Registry version 0.1.0 represents beta.1.
Open PowerShell there. Keep this folder and the environment in place.

```powershell
py -3.12 -m venv .venv
$python = "$PWD\.venv\Scripts\python.exe"
& $python -m pip install -r requirements-test.txt
& $python -B -m pytest tests -q -p no:cacheprovider
```

Stop on any error. The automated tests use stand-ins. The ComfyUI interpreter
also needs pywin32, psutil and cryptography. Install those in the separate
test ComfyUI environment before starting it.

## 2. Stage the extension

Edit these example paths. Use three distinct unused ports. The installer
writes a new private state directory and reuses the Registry extension
or stages the ZIP extension. It refuses to
overwrite an extension or reuse existing broker state. It starts no services.

```powershell
$state = "$env:LOCALAPPDATA\AESBrokerBeta"
& $python install_beta.py --state-dir $state --comfy-main C:\Test\ComfyUI\main.py --llama-server C:\Test\llama\llama-server.exe --model-preset C:\Test\models.ini --comfy-port 8188 --public-port 18080 --backend-port 18081
```

Keep the state directory private. Never copy its keys into the repository.
Start this ComfyUI on 127.0.0.1 port 8188 with the extension enabled.
Confirm the queue sidebar loads. Then run in the same PowerShell window:

```powershell
& $python broker\coordinated_service.py --config "$state\coordination.json"
```

## 3. Check readiness from a second PowerShell in the same folder

```powershell
$env:AES_GPU_BROKER_URL = 'http://127.0.0.1:18080/v1'
$env:AES_GPU_BROKER_KEY_FILE = "$env:LOCALAPPDATA\AESBrokerBeta\public.key"
& .\.venv\Scripts\python.exe clients\aes_gpu.py status
```

Only continue if ready. Point your test client at that URL and use the
contents of public.key locally as its API key. Keep the backend port and
backend.key private. See [Hermes setup](hermes/README.md) and [beta tasks](BETA.md).

## 4. Stop and roll back

Wait for the queue and workers to drain. Stop the foreground coordinator
with Ctrl+C, then close test ComfyUI. Confirm both servers and the managed
router have stopped. If a reservation is unresolved, preserve all state and
stop testing. Do not delete locks or journals to force a restart.

After a clean shutdown, remove the Registry package through Manager.
For ZIP installs, move custom_nodes\AES_GPU_Broker outside the test
ComfyUI tree. In both cases restore your previous client settings. Keep the state,
%LOCALAPPDATA%\hermes\plugin-data\aes-gpu-queue and any incomplete
.aes-stage-* directory private until the test profile is retired. No service
or scheduled task is installed. Upgrades in place are unsupported.

