# AES GPU Broker

**Give image workflows and chat requests a turn on the same GPU.**

Your ComfyUI render is halfway done when your assistant requests a local model.
Instead of having the two applications compete for memory, AES GPU Broker lets
the render finish, shows where the chat request is waiting, then checks capacity
before handing over the GPU. Cancel a waiting request if you no longer need it.

**0.1.0-beta.1 • Windows • one NVIDIA GPU • source preview**

[Join the beta](BETA.md) · [Test installation](INSTALL.md) · [Client guide](HARNESSES.md) · [API](API.md) · [License](LICENSE)

## What the broker manages

| Task | Broker behavior |
| --- | --- |
| Submit work | Participating ComfyUI workflows and compatible language-model clients share a queue. |
| Wait | See the queue in ComfyUI. Hermes can show a wait estimate when timing history permits. |
| Change plans | Cancel a waiting ticket. Cancellation does not interrupt a running render. |
| Switch workloads | Coordinate model loading and unloading with reservations and available memory checks. |
| Recover | Refuse unsafe handoffs when ownership or reservation state is unresolved. |

### Why use this on one GPU?

[NVIDIA PAIR](https://docs.nvidia.com/local-ai/nvpair/getting-started/) routes
independent inference requests among compatible computers on a LAN. AES GPU
Broker addresses a different question on your workstation. **Which task gets
the GPU next, and when can the current application safely give it up?**
That matters even if you have just one GPU. Routing selected tasks to a second
machine is experimental and outside this beta. No VRAM pooling.

The broker only coordinates participating applications. A game, trainer or
unmanaged model server can still consume memory. This beta does not support
network exposure, automatic game detection, arbitrary process control or
guaranteed memory isolation.

## Try it

Start with the [isolated test guide](INSTALL.md). This is a technical preview
for testers with an existing ComfyUI and llama.cpp setup. Real mixed-workload testing passed on one NVIDIA Windows laptop; broader
compatibility, actual embedded UI, crash/reboot recovery, graceful shutdown
and uninstall qualification remain incomplete. Avoid production workstations.
See [release notes](RELEASE-NOTES.md) for the evidence and limits.

Tell us which job was running, what had to wait, and whether the next task
started cleanly. [Send a beta report](https://github.com/nawnie/aes-gpu-broker/issues/new?template=beta-feedback.yml).

## Community license

Free for personal noncommercial use and for qualifying users through **US$1 million**
in group gross revenue over the preceding 12 months. Above that, obtain a
separate commercial license. Redistribution and hosting conditions apply.
This is source-available software. See the [full terms](LICENSE).

Ai Embedded Systems · https://aiembeddedsystems.com/

