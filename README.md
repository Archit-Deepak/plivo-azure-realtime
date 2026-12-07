# Plivo audio streaming + Pipecat + Azure OpenAI Realtime

```
Caller ⇄ Plivo ⇄ (bidirectional websocket, μ-law 8 kHz) ⇄ FastAPI + Pipecat ⇄ Azure gpt-realtime
```

- `server.py`: `GET/POST /answer` (Plivo XML with `<Stream>` + `statusCallbackUrl`), `WS /ws` (the agent), `POST /stream-status` (logs StartStream/DroppedStream/...), `GET/POST /hangup` (logs hangup cause), `POST /call?to=+91...` (outbound test call), `GET /health`
- Optional `X-Plivo-Signature-V3` checks on `/answer` and `/ws`: set `VALIDATE_PLIVO_SIGNATURE=true` once a call works.
- `bot.py`: Pipecat pipeline: `transport.input → user aggregator → AzureRealtimeLLMService → transport.output → assistant aggregator`, with a demo tool `get_order_status`. Falls back to OpenAI Realtime when `AZURE_REALTIME_ENDPOINT` is empty.

Tested against `pipecat-ai==1.18.0` (`PipelineWorker`, `WorkerRunner`, `Settings(...)`).

## Run

```bash
# create .env with the variables below
uv sync                         # or: pip install -r requirements.txt
uv run python server.py         # listens on 127.0.0.1:8766 (PORT in .env)
cloudflared tunnel --config /dev/null --url http://127.0.0.1:8766   # or: ngrok http 8766
```

Put the tunnel host (no `https://`) in `PUBLIC_HOST`, restart the server, then point a Plivo XML application's Answer URL at `https://PUBLIC_HOST/answer` (POST) and link your number to it.

- Inbound: call the number.
- Outbound: `curl -X POST "http://127.0.0.1:8766/call?to=+91XXXXXXXXXX"`

## .env

```
PLIVO_AUTH_ID=
PLIVO_AUTH_TOKEN=
PLIVO_PHONE_NUMBER=           # E.164, e.g. +918012345678
PUBLIC_HOST=                  # tunnel domain, no https://
AZURE_REALTIME_ENDPOINT=wss://<resource>.openai.azure.com/openai/v1/realtime
AZURE_REALTIME_API_KEY=
AZURE_REALTIME_DEPLOYMENT=    # deployment name, e.g. gpt-realtime-2
OPENAI_API_KEY=               # fallback, used only if AZURE_REALTIME_ENDPOINT is empty
PORT=8766
VALIDATE_PLIVO_SIGNATURE=false
```

## Azure gotchas

- Endpoint must be the v1 GA URL `wss://<resource>.openai.azure.com/openai/v1/realtime`, **without** `api-version=`.
- `AZURE_REALTIME_DEPLOYMENT` is the deployment name (sent as `?model=`).
- For India latency: gpt-realtime-2 deployed in South India, server hosted in Mumbai / Central India.

## Not production-ready yet

- Signature checks are off by default. Until you turn them on, anyone with the tunnel URL can use your Azure key.
- A Cloudflare quick tunnel gets a new URL on every restart: update `PUBLIC_HOST` and the Plivo app's answer/hangup URLs.
