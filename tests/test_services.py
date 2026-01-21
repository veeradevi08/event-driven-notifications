import pytest
from unittest.mock import AsyncMock
from app.services import PreferenceCacheService
from app.models import NotificationPreference

@pytest.mark.asyncio
async def test_get_preferences_cache_hit():
    svc = PreferenceCacheService()
    svc.redis = AsyncMock()
    fake_json = '{"recipientId": "u1", "enabledTypes": ["signup"], "preferredChannels": ["push"]}'
    svc.redis.get.return_value = fake_json

    pref = await svc.get_preferences("u1")

    assert pref.enabledTypes == ["signup"]
    assert pref.preferredChannels == ["push"]
    svc.redis.get.assert_called_once_with("pref:u1")

@pytest.mark.asyncio
async def test_get_preferences_cache_miss():
    svc = PreferenceCacheService()
    svc.redis = AsyncMock()
    svc.redis.get.return_value = None
    svc.redis.set = AsyncMock()

    pref = await svc.get_preferences("u2")

    assert pref.enabledTypes == ["*"]
    assert pref.preferredChannels == ["email"]
    svc.redis.set.assert_called_once()  # default was cached