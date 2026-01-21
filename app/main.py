import asyncio
import uuid
from aio_pika import Message, DeliveryMode
from aio_pika.abc import AbstractIncomingMessage
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from .models import NotificationEvent, NotificationPreference
from .services import PreferenceCacheService, EventProducer
from .config import *
import logging

logger = logging.getLogger(__name__)

pref_service: PreferenceCacheService = None
producer: EventProducer = None

async def on_message(message: AbstractIncomingMessage, pref_service: PreferenceCacheService, producer: EventProducer):
    corr_id = message.headers.get("correlation_id", str(uuid.uuid4()))
    retry_count = message.headers.get("retry_count", 0)
    logger.info(f"Consumed event corr_id={corr_id} retry={retry_count}")

    try:
        event = NotificationEvent.model_validate_json(message.body)
        pref = await pref_service.get_preferences(event.recipientId)

        enabled = "*" in pref.enabledTypes or event.type in pref.enabledTypes
        if not enabled:
            logger.info(f"Filtered (type not enabled) recipient={event.recipientId} type={event.type} corr_id={corr_id}")
            message.ack()
            return

        if not pref.preferredChannels:
            logger.info(f"Filtered (no channels) corr_id={corr_id}")
            message.ack()
            return

        channel = pref.preferredChannels[0]
        logger.info(f"DISPATCHED recipient={event.recipientId} type={event.type} channel={channel} message={event.message} corr_id={corr_id}")
        await message.ack()  

    except Exception as e:
        logger.error(f"Processing failed corr_id={corr_id}: {e}")
        if retry_count < RETRY_ATTEMPTS - 1:
            backoff = BACKOFF_BASE * (2 ** retry_count)
            await asyncio.sleep(backoff)
            headers = dict(message.headers or {})
            headers["retry_count"] = retry_count + 1
            new_msg = Message(
                body=message.body,
                delivery_mode=DeliveryMode.PERSISTENT,
                headers=headers,
                correlation_id=corr_id,
            )
            await producer.channel.default_exchange.publish(new_msg, routing_key=MQ_QUEUE)
            message.nack(requeue=False)
            logger.info(f"Retried (attempt {retry_count+1}) corr_id={corr_id}")
        else:
            dlq_msg = Message(
                body=message.body,
                delivery_mode=DeliveryMode.PERSISTENT,
                headers=dict(message.headers or {}),
                correlation_id=corr_id,
            )
            await producer.channel.default_exchange.publish(dlq_msg, routing_key=MQ_DLQ)
            message.nack(requeue=False)
            logger.warning(f"Sent to DLQ after {RETRY_ATTEMPTS} retries corr_id={corr_id}")

async def consume_loop(channel, pref_service, producer):
    queue = await channel.declare_queue(MQ_QUEUE, durable=True, arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": MQ_DLQ})
    await queue.consume(lambda msg: on_message(msg, pref_service, producer), no_ack=False)

@asynccontextmanager
async def lifespan(app: FastAPI):
    global pref_service, producer
    pref_service = PreferenceCacheService()
    await pref_service.connect()
    producer = EventProducer()
    await producer.connect()

    # Start consumer
    consumer_task = asyncio.create_task(consume_loop(producer.channel, pref_service, producer))
    app.state.consumer_task = consumer_task

    yield

    consumer_task.cancel()
    await producer.close()
    await pref_service.close()

app = FastAPI(title="Event-Driven Notification Service", lifespan=lifespan)

@app.exception_handler(RequestValidationError)
async def validation_handler(request: Request, exc: RequestValidationError):
    raise HTTPException(status_code=400, detail="Malformed NotificationEvent payload")

@app.post("/api/events", status_code=202)
async def post_event(event: NotificationEvent):
    corr_id = str(uuid.uuid4())
    try:
        await producer.publish_event(event, corr_id)
        return {"message": "Event accepted", "correlation_id": corr_id}
    except Exception as e:
        logger.error(f"MQ unavailable: {e}")
        raise HTTPException(status_code=503, detail="Message queue unavailable")

@app.post("/api/preferences", status_code=201)
async def post_preferences(pref: NotificationPreference):
    await pref_service.set_preferences(pref)
    return {"message": "Preferences saved"}

@app.get("/api/preferences/{recipientId}")
async def get_preferences(recipientId: str):
    pref = await pref_service.get_preferences(recipientId)
    return pref.model_dump()

@app.get("/health")
async def health():
    try:
        await pref_service.redis.ping()
        if producer.connection.is_closed:
            raise Exception("MQ closed")
        return {"status": "healthy"}
    except:
        raise HTTPException(503, "Unhealthy")