from app.models import NotificationEvent, NotificationPreference
import pytest

def test_valid_event():
    event = NotificationEvent(
        source="user-service",
        type="signup",
        recipientId="user123",
        message="Welcome!"
    )
    assert event.source == "user-service"
    assert event.type == "signup"

def test_invalid_event_missing_field():
    with pytest.raises(Exception):
        NotificationEvent(
            type="signup",
            recipientId="user123",
            message="Welcome!"
        ) 