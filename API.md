# AES GPU Broker API

Development candidate. Live GPU acceptance and public release are pending.

Use the configured public broker address and its public bearer key. Backend
addresses and backend keys are private implementation details. Examples below
assume PowerShell variables `$broker`, `$publicKeyFile`, and `$model` are set to
your installation's values. Do not paste keys into logs or publish them.

```powershell
$headers = @{ Authorization = 'Bearer ' + (Get-Content -LiteralPath $publicKeyFile -Raw).Trim() }
Invoke-RestMethod "$broker/__hermes_coordination/readiness" -Headers $headers
Invoke-RestMethod "$broker/__hermes_coordination/queue" -Headers $headers
```

Cancel a waiting Hermes ticket using the `ticket` returned by queue inspection:

```powershell
Invoke-RestMethod "$broker/__hermes_coordination/queue/$ticket" -Method Post -Headers $headers
```

Check `cancelled` in the response. Cancellation does not forcibly terminate an
already running generation. Requests race with queue admission, so refresh the
queue after cancellation.

Start or stop the managed inference runtime with an empty request body:

```powershell
Invoke-RestMethod "$broker/__hermes_coordination/runtime/start" -Method Post -Headers $headers
Invoke-RestMethod "$broker/__hermes_coordination/runtime/stop" -Method Post -Headers $headers
```

Stop refuses while the runtime has active work, resident models, or an uncertain
ownership state. Unload a resident model first, then retry stop.

```powershell
$body = @{model=$model} | ConvertTo-Json -Compress
Invoke-RestMethod "$broker/models/load" -Method Post -Headers $headers -ContentType application/json -Body $body
Invoke-RestMethod "$broker/models" -Headers $headers
Invoke-RestMethod "$broker/models/unload" -Method Post -Headers $headers -ContentType application/json -Body $body
```

Explicit load retains the GPU reservation until waiting work needs it or the
idle timeout expires. Ordinary chat requests release their reservation after
completion. Reload a model by completing unload, then submitting load again;
other queued work can run between these operations. `GET /models?reload=1`
refreshes the router's model registry and is not a model unload/load operation.

The ComfyUI extension exposes the combined queue on the local ComfyUI address:

```powershell
Invoke-RestMethod "$comfy/aes-gpu/queue"
$cancel = @{kind=$kind; id=$id} | ConvertTo-Json -Compress
Invoke-RestMethod "$comfy/aes-gpu/queue/cancel" -Method Post -ContentType application/json -Body $cancel
```

Use the exact `kind` and `id` returned by queue inspection. These endpoints accept
loopback callers with a local Host header; browser requests must have the same
origin. They cancel queued work, not an active workflow. The combined view is
the **AES GPU Queue** sidebar. The stock ComfyUI queue remains its native workflow
queue.

Hermes waiting notices include an ETA when timing history supports one. An
unknown ETA is reported as unknown; it is not a completion guarantee.
