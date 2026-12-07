"""Pipecat voice agent: Plivo audio stream <-> Azure OpenAI gpt-realtime (speech-to-speech)."""

import os
import random

from dotenv import load_dotenv
from fastapi import WebSocket
from loguru import logger

from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import ToolsSchema
from pipecat.frames.frames import LLMMessagesAppendFrame, LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.runner.utils import parse_telephony_websocket
from pipecat.serializers.plivo import PlivoFrameSerializer
from pipecat.services.llm_service import FunctionCallParams
from pipecat.services.openai.realtime import events
from pipecat.transports.websocket.fastapi import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)
from pipecat.workers.runner import WorkerRunner

load_dotenv(override=True)

SYSTEM_PROMPT = """You are a friendly phone assistant for Acme Store.
You are speaking on a phone call, so keep every reply short (one or two sentences),
natural and conversational. Never use lists, markdown or emojis.
You can look up order status with the get_order_status tool. Ask for the order ID if
the caller has not given one. Speak in the caller's language (English or Hindi)."""

GREETING = "Greet the caller: say you are Acme Store's assistant and ask how you can help."


# ---------- demo tool ----------

order_status_fn = FunctionSchema(
    name="get_order_status",
    description="Get the current delivery status of a customer's order.",
    properties={
        "order_id": {"type": "string", "description": "The order ID, e.g. 12345."},
    },
    required=["order_id"],
)


async def get_order_status(params: FunctionCallParams):
    order_id = str(params.arguments.get("order_id", ""))
    status = random.choice(["shipped", "out for delivery", "delivered", "processing"])
    logger.info(f"Tool get_order_status({order_id}) -> {status}")
    await params.result_callback(
        {"order_id": order_id, "status": status, "eta": "tomorrow by 6 PM"}
    )


# ---------- LLM ----------

def build_llm():
    session = events.SessionProperties(
        audio=events.AudioConfiguration(
            input=events.AudioInput(
                transcription=events.InputAudioTranscription(),
                turn_detection=events.SemanticTurnDetection(),
                noise_reduction=events.InputAudioNoiseReduction(type="near_field"),
            ),
            output=events.AudioOutput(voice=os.getenv("REALTIME_VOICE", "marin")),
        ),
    )

    endpoint = os.getenv("AZURE_REALTIME_ENDPOINT", "").strip()
    if endpoint:
        from pipecat.services.azure.realtime.llm import AzureRealtimeLLMService

        if "api-version" in endpoint:
            logger.warning("AZURE_REALTIME_ENDPOINT has api-version=; Pipecat >=1.18 needs the v1 GA URL without it")
        logger.info(f"Using Azure Realtime: {endpoint} deployment={os.getenv('AZURE_REALTIME_DEPLOYMENT')}")
        return AzureRealtimeLLMService(
            api_key=os.getenv("AZURE_REALTIME_API_KEY"),
            base_url=endpoint,
            settings=AzureRealtimeLLMService.Settings(
                model=os.getenv("AZURE_REALTIME_DEPLOYMENT"),
                system_instruction=SYSTEM_PROMPT,
                session_properties=session,
            ),
        )

    from pipecat.services.openai.realtime.llm import OpenAIRealtimeLLMService

    model = os.getenv("OPENAI_REALTIME_MODEL", "gpt-realtime-2")
    logger.info(f"AZURE_REALTIME_ENDPOINT empty -> falling back to OpenAI Realtime ({model})")
    return OpenAIRealtimeLLMService(
        api_key=os.getenv("OPENAI_API_KEY"),
        settings=OpenAIRealtimeLLMService.Settings(
            model=model,
            system_instruction=SYSTEM_PROMPT,
            session_properties=session,
        ),
    )


# ---------- bot ----------

async def run_bot(websocket: WebSocket):
    _, call_data = await parse_telephony_websocket(websocket)
    stream_id, call_id = call_data["stream_id"], call_data["call_id"]
    logger.info(f"Plivo stream started: call_id={call_id} stream_id={stream_id}")

    serializer = PlivoFrameSerializer(
        stream_id=stream_id,
        call_id=call_id,
        auth_id=os.getenv("PLIVO_AUTH_ID", ""),
        auth_token=os.getenv("PLIVO_AUTH_TOKEN", ""),
    )

    transport = FastAPIWebsocketTransport(
        websocket=websocket,
        params=FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            add_wav_header=False,
            serializer=serializer,
        ),
    )

    llm = build_llm()
    llm.register_function("get_order_status", get_order_status)

    context = LLMContext(tools=ToolsSchema(standard_tools=[order_status_fn]))
    aggregators = LLMContextAggregatorPair(context, realtime_service_mode=True)

    pipeline = Pipeline(
        [
            transport.input(),
            aggregators.user(),
            llm,
            transport.output(),
            aggregators.assistant(),
        ]
    )

    worker = PipelineWorker(
        pipeline,
        params=PipelineParams(
            audio_in_sample_rate=8000,
            audio_out_sample_rate=8000,
            enable_metrics=True,
        ),
    )

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        await worker.queue_frames(
            [
                LLMMessagesAppendFrame([{"role": "user", "content": GREETING}]),
                LLMRunFrame(),
            ]
        )

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info(f"Call ended: {call_id}")
        await worker.cancel()

    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(worker)
    await runner.run()
