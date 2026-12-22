# AES GPU Queue for Hermes

This plugin shows the status of a request waiting for the AES GPU broker in
the current Hermes conversation. When recent ComfyUI run history is available,
the notice includes a rough estimate; otherwise it says the estimate is
unavailable. The broker and its ComfyUI integration must be installed and
running separately. This plugin alone does not control GPU access.

## Windows beta setup

Follow [the broker installation guide](https://github.com/nawnie/aes-gpu-broker/blob/main/INSTALL.md)
through its readiness check first. Use a dedicated test profile. This plugin
runs in the Hermes process to post status messages in the active conversation.

If installed through the catalog, skip copying files. For a source checkout,
copy the repository's `hermes` directory into your test profile's plugins
directory under the name `aes-gpu-queue`. Keep any existing plugin intact
and stop if the destination exists. Validate from the checkout root with
`hermes plugins validate ./hermes` and `hermes plugins doctor ./hermes --ci`.

For the guide's example ports, launch the test gateway with these environment
variables in the same PowerShell session after enabling the plugin.

~~~powershell
$env:AES_GPU_BROKER_URL = 'http://127.0.0.1:18080/v1'
$env:AES_GPU_BROKER_KEY_FILE = "$env:LOCALAPPDATA\AESBrokerBeta\public.key"
~~~

Route the Hermes model provider through the same proxy URL using the public
key as its API key. These variables alone do not reroute model traffic.
While an image is running, send a short chat request. Look for a wait notice
and a reply after the image finishes. To roll back, drain the queue, disable
the plugin, restore the previous provider settings and restart the gateway.

## Configuration
Configure `AES_GPU_BROKER_URL` to match the local model provider's proxy base
URL, using either the origin or its `/v1` path. Set
`AES_GPU_BROKER_KEY_FILE` to the absolute path of the proxy's bearer-key file.
Enable `aes-gpu-queue` in Hermes' plugin settings and restart the Hermes gateway
so it loads the plugin. The key is read locally and is not posted to chat.

For multiple local runtime proxies, set each variable to a JSON array in the
same order. For example, `AES_GPU_BROKER_URL` can contain
`["http://127.0.0.1:18435/v1", "http://127.0.0.1:18436/v1"]`, and
`AES_GPU_BROKER_KEY_FILE` contains the corresponding absolute key-file paths.
Each request uses the key for its own exact loopback origin.

Broker-routed requests default to a two-hour client timeout so long ComfyUI
workflows can finish. An explicit per-request timeout is preserved. The
broker currently allows up to one hour of queue waiting.

Queue position is based on work ahead at the time of the update. The ETA uses
the median of recent successful ComfyUI runs and can be inaccurate when
workflows differ. An estimate is omitted when there is too little history or
the duration of an earlier Hermes request is unknown.

Ai Embedded Systems · https://aiembeddedsystems.com
