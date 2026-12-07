"""FastAPI server: Plivo answer XML, the /ws media stream, callbacks, and an outbound-call trigger."""

import os
from xml.sax.saxutils import escape

import plivo
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request, WebSocket
from fastapi.responses import Response
from loguru import logger
from plivo.utils.signature_v3 import validate_v3_signature

from bot import run_bot

load_dotenv(override=True)

app = FastAPI()

# Off by default so it can't block the first test call. Turn on once a call works.
VALIDATE_SIGNATURE = os.getenv("VALIDATE_PLIVO_SIGNATURE", "false").lower() == "true"

XML = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    "<Response>\n"
    '  <Stream bidirectional="true" keepCallAlive="true" '
    'contentType="audio/x-mulaw;rate=8000" '
    'statusCallbackUrl="{status_url}" statusCallbackMethod="POST">{ws_url}</Stream>\n'
    "</Response>"
)


def public_host(request: Request | None = None) -> str:
    host = os.getenv("PUBLIC_HOST", "").strip()
    if host:
        return host.removeprefix("https://").removeprefix("http://").rstrip("/")
    if request is not None:
        return request.headers.get("host", "")
    raise HTTPException(500, "PUBLIC_HOST is not set")


def signature_ok(method: str, url: str, headers, params: dict | None = None) -> bool:
    """Check X-Plivo-Signature-V3 against the public URL Plivo called."""
    if not VALIDATE_SIGNATURE:
        return True
    sig = headers.get("x-plivo-signature-v3")
    nonce = headers.get("x-plivo-signature-v3-nonce")
    token = os.getenv("PLIVO_AUTH_TOKEN", "")
    if not (sig and nonce and token):
        logger.warning(f"Signature check failed (missing header or token) for {url}")
        return False
    ok = validate_v3_signature(method, url, nonce, token, sig, params or {})
    if not ok:
        logger.warning(f"Signature mismatch for {method} {url}")
    return ok


async def read_params(request: Request) -> dict:
    params = dict(request.query_params)
    if request.method == "POST":
        params.update(dict(await request.form()))
    return params


@app.api_route("/answer", methods=["GET", "POST"])
async def answer(request: Request):
    params = await read_params(request)
    host = public_host(request)
    if not signature_ok(request.method, f"https://{host}/answer", request.headers, params):
        raise HTTPException(403, "bad signature")
    logger.info(
        f"Answer URL hit: CallUUID={params.get('CallUUID')} "
        f"From={params.get('From')} To={params.get('To')} Direction={params.get('Direction')}"
    )
    xml = XML.format(
        ws_url=escape(f"wss://{host}/ws"),
        status_url=escape(f"https://{host}/stream-status"),
    )
    return Response(content=xml, media_type="application/xml")


@app.websocket("/ws")
async def ws(websocket: WebSocket):
    url = f"wss://{public_host(None) if os.getenv('PUBLIC_HOST') else websocket.headers.get('host')}/ws"
    if not signature_ok("GET", url, websocket.headers):
        await websocket.close(code=1008)
        return
    await websocket.accept()
    try:
        await run_bot(websocket)
    except Exception:
        logger.exception("Bot crashed")


@app.post("/stream-status")
async def stream_status(request: Request):
    p = await read_params(request)
    # Log the raw Event: Plivo uses both StartStream/StopStream/DroppedStream/DegradedStream
    # and started/stopped/failed in different places.
    logger.info(f"Stream status: Event={p.get('Event')} CallUUID={p.get('CallUUID')} StreamID={p.get('StreamID')} {p}")
    return Response(status_code=200)


@app.api_route("/hangup", methods=["GET", "POST"])
async def hangup(request: Request):
    p = await read_params(request)
    logger.info(
        f"Hangup: CallUUID={p.get('CallUUID')} Duration={p.get('Duration')} "
        f"Cause={p.get('HangupCauseCode')} {p.get('HangupCauseName')} Source={p.get('HangupSource')}"
    )
    return Response(status_code=200)


@app.post("/call")
async def call(to: str):
    client = plivo.RestClient(os.getenv("PLIVO_AUTH_ID"), os.getenv("PLIVO_AUTH_TOKEN"))
    host = public_host()
    resp = client.calls.create(
        from_=os.getenv("PLIVO_PHONE_NUMBER"),
        to_=to,
        answer_url=f"https://{host}/answer",
        answer_method="POST",
        hangup_url=f"https://{host}/hangup",
        hangup_method="POST",
    )
    logger.info(f"Outbound call requested to {to}: {resp}")
    return {"request_uuid": resp.request_uuid, "message": resp.message}


@app.get("/health")
async def health():
    return {"ok": True, "llm": "azure" if os.getenv("AZURE_REALTIME_ENDPOINT") else "openai-fallback"}


if __name__ == "__main__":
    # 127.0.0.1 only: the tunnel exposes it; don't expose your keys to the LAN.
    uvicorn.run(app, host="127.0.0.1", port=int(os.getenv("PORT", "8766")))
