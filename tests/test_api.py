from fastapi.testclient import TestClient
from app.main import app
from unittest.mock import AsyncMock
import pytest

client = TestClient(app)

@pytest.mark.asyncio
async def test_post_event_valid(monkeypatch):
    # Mock producer to avoid real MQ connection in test
    mock_producer = AsyncMock()
    mock_producer.publish_event = AsyncMock()

    monkeypatch.setattr("app.main.producer", mock_producer)

    response = client.post(
        "/api/events",
        json={
            "source": "test",
            "type": "signup",
            "recipientId": "user123",
            "message": "Hi!"
        }
    )
    assert response.status_code == 202
    assert "correlation_id" in response.json()
    mock_producer.publish_event.assert_called_once()  # optional extra check