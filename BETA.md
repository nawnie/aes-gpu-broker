# GPU task management beta

The first cohort is for Windows users who can test on a separate NVIDIA
workstation with ComfyUI and a compatible llama.cpp router. No signup fee
or telemetry is required. When the beta tag is published, download its source,
check the published SHA-256, follow [INSTALL.md](INSTALL.md), and submit one
[feedback report](https://github.com/nawnie/aes-gpu-broker/issues/new?template=beta-feedback.yml)
per scenario. A failed setup is useful feedback too.

1. Start a harmless image workflow. While it runs, submit a local chat request.
   Check that the chat waits and receives a response after the image finishes.
2. Repeat, cancel the waiting chat and check that the image finishes normally.
3. Reverse the order. Submit an image while a long chat is running. Record
   queue order, wait time and whether either task reports a memory error.
4. After the queue drains, close both applications normally, restart them
   and check readiness again. Stop if a reservation is unresolved.

Describe expected versus actual results. Include beta version, Windows build,
GPU and VRAM, driver, ComfyUI and llama.cpp versions. Omit prompts, model
paths, screenshots containing personal data, keys, configuration and raw logs.
Use a private channel for security reports. See [SECURITY.md](SECURITY.md).

