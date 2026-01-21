import os
from dotenv import load_dotenv

load_dotenv()

MQ_HOST = os.getenv("MQ_HOST", "rabbitmq")
MQ_PORT = int(os.getenv("MQ_PORT", 5672))
MQ_USER = os.getenv("MQ_USER", "guest")
MQ_PASS = os.getenv("MQ_PASS", "guest")
MQ_QUEUE = os.getenv("MQ_NOTIFICATION_QUEUE", "notification_events")
MQ_DLQ = os.getenv("MQ_DLQ", "notification_dlq")

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_TTL = int(os.getenv("REDIS_TTL", 3600))  # 60 min

RETRY_ATTEMPTS = int(os.getenv("RETRY_ATTEMPTS", 3))
BACKOFF_BASE = int(os.getenv("BACKOFF_BASE", 5))