# Event-Driven Notification Service

**Features** (all 25 requirements covered):
- REST API + Swagger at `/docs`
- POST `/api/events` → 202, publishes to RabbitMQ
- Consumer with preference filtering, simulation dispatch, logs with corr_id
- Redis caching (TTL 60 min), cache-miss → default + cache
- GET/POST `/api/preferences`
- 503 on MQ down, default prefs on Redis down
- 400 on malformed payloads
- Retry (3× exponential backoff) + DLQ
- Full Docker + healthchecks
- Unit & integration tests

**Quick start**
```bash
cp .env.example .env
docker compose up --build