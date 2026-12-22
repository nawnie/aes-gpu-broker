# Connect a local client

Complete [setup](INSTALL.md) first. Point each participating client at the configured broker endpoint.

## Language models

Each local model runtime gets one OpenAI-compatible address. Point any client
at it and use the public key as the API key.

| What | Value |
| --- | --- |
| Base URL | one of the `base_url` values from `python clients/aes_gpu.py endpoints` |
| API key | the contents of the matching `api_key_file` |
| Model name | required in every request; the broker loads it if needed |

Rules a client must follow:

- Always send `model`. A request without one is rejected.
- Allow a long timeout. A call can wait up to an hour in the queue and the
  answer comes on the same connection. Two hours is a safe client timeout.
- Do not call the runtime's private port directly. Only requests that go
  through the broker's address are queued.

Optional, for a nicer wait:

- Send a header `X-AES-Queue-Ticket` with 32 lowercase hex characters of your
  choosing. While the call is waiting, `GET /__hermes_coordination/queue/<ticket>`
  returns your position, the reason (`queue` or `comfyui`) and an ETA when one
  is known. `POST` to the same path gives up your place.
- `clients/aes_gpu.py` does all of this already. It is one standard-library
  file; copy it or call it:

```
python clients/aes_gpu.py status
python clients/aes_gpu.py chat -m MODEL "your prompt"
python clients/aes_gpu.py cancel TICKET
```

The client finds the endpoints from `AES_GPU_BROKER_URL` and
`AES_GPU_BROKER_KEY_FILE` (the same two variables the Hermes plugin uses), or
from a separately configured legacy route plan. Use the environment variables for this beta.

## ComfyUI

After extension installation, Submit workflows the usual way: the ComfyUI window, its
HTTP API, or an MCP tool. The broker's ComfyUI extension sits on ComfyUI's own
queue, so every workflow from every source is in the same line as the language
model requests. `GET http://127.0.0.1:<comfy port>/aes-gpu/queue` shows that
combined line.

## What is not covered

- A program that loads models on the GPU without going through ComfyUI or a
  broker address (a training run, a second llama-server, AES Chat's own router
  on port 8080) is invisible to the queue. The broker only checks that some
  VRAM is free before it starts a model; it cannot make such a program wait.
- One NVIDIA GPU, Windows only.

