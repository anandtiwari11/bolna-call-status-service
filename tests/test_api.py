import pytest
from httpx import AsyncClient


@pytest.mark.asyncio
async def test_health_check(client: AsyncClient) -> None:
    resp = await client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "database": "connected"}


@pytest.mark.asyncio
async def test_get_call_not_found(client: AsyncClient) -> None:
    resp = await client.get("/calls/does-not-exist")
    assert resp.status_code == 404
    assert "not found" in resp.json()["detail"].lower()


@pytest.mark.asyncio
async def test_get_call_events_not_found(client: AsyncClient) -> None:
    resp = await client.get("/calls/does-not-exist/events")
    assert resp.status_code == 404
    assert "not found" in resp.json()["detail"].lower()
