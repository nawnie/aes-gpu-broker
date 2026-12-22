# 0.1.0-beta.1 — technical preview

This is a source-available, experimental Windows/Python 3.12 preview for isolated, non-production machines with one NVIDIA GPU. Do not expose the service beyond loopback.

## Tested
- Windows automated suite: 267 passed on a desktop, 261 passed and 6 skipped on a laptop; 21 subtests passed on each.
- Real RTX 4070 Laptop GPU (8 GiB), llama.cpp 1.2.0-dev build 13599, PyTorch 2.14.0+cu130: actual local chat and RealESRGAN image workloads completed in both queue directions. Seven successive chat-to-image transitions completed without a manual unload. Cancelling a waiting chat did not stop an active image. Capacity refusal and queue drain after a clean service restart passed.
- Fixed a router unload race by waiting for the exact model registry entry to become unloaded before probing activity. Missing, unknown or unexpected states still fail closed; the coordinator retains ownership and capacity checks. Added 12 focused regression tests.

## Not yet qualified
Actual embedded ComfyUI/Hermes UI and notices, crash and Windows reboot recovery, graceful coordinator termination (a trial required termination after normal stop), uninstall/reinstall and controlled performance comparison are not fully accepted. No production deployment, automatic game detection, multi-host routing or VRAM pooling is claimed. Follow the isolated [installation guide](INSTALL.md) and [beta scenarios](BETA.md). Stop on unresolved reservations; preserve state. Do not use with valuable live work.

Community license terms: [LICENSE](LICENSE). This is source-available, not OSI open source. Registry and Hermes marketplace distribution are separate and not part of this GitHub release.
