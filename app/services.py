import json
import logging
import asyncio
import uuid
from aio_pika import connect_robust, Message, DeliveryMode
from aio_pika.abc import AbstractIncomingMessage
from redis import asyncio as aioredis
from .models import NotificationEvent, NotificationPreference
from .config import *

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

class PreferenceCacheService:
    def __init__(self):
        self.redis: aioredis.Redis = None

    async def connect(self):
        self.redis = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    async def close(self):
        if self.redis:
            await self.redis.aclose()

    async def get_preferences(self, recipient_id: str) -> NotificationPreference:
        key = f"pref:{recipient_id}"
        try:
            data = await self.redis.get(key)
            if data:
                return NotificationPreference.model_validate_json(data)
            default = NotificationPreference(recipientId=recipient_id)
            await self.set_preferences(default)
            return default
        except Exception as e:
            logger.error(f"Redis unavailable for {recipient_id}: {e}")
            return NotificationPreference(recipientId=recipient_id)

    async def set_preferences(self, pref: NotificationPreference):
        try:
            key = f"pref:{pref.recipientId}"
            await self.redis.set(key, pref.model_dump_json(), ex=REDIS_TTL)
        except Exception as e:
            logger.error(f"Redis set failed: {e}")

class EventProducer:
    def __init__(self):
        self.connection = None
        self.channel = None

    async def connect(self):
        url = f"amqp://{MQ_USER}:{MQ_PASS}@{MQ_HOST}:{MQ_PORT}/"
        self.connection = await connect_robust(url)
        self.channel = await self.connection.channel()
        # Declare main queue with DLX
        await self.channel.declare_queue(
            MQ_QUEUE,
            durable=True,
            arguments={
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": MQ_DLQ,
            },
        )
        await self.channel.declare_queue(MQ_DLQ, durable=True)

    async def close(self):
        if self.connection:
            await self.connection.close()

    async def publish_event(self, event: NotificationEvent, correlation_id: str = None):
        if correlation_id is None:
            correlation_id = str(uuid.uuid4())
        body = event.model_dump_json().encode()
        msg = Message(
            body=body,
            delivery_mode=DeliveryMode.PERSISTENT,
            headers={"correlation_id": correlation_id},
        )
        await self.channel.default_exchange.publish(msg, routing_key=MQ_QUEUE)
        logger.info(f"Published event recipient={event.recipientId} corr_id={correlation_id}")