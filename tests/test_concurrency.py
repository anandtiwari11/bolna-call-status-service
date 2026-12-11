import asyncio

import pytest
from httpx import AsyncClient


@pytest.mark.asyncio
async def test_concurrent_duplicate_deliveries(client: AsyncClient) -> None:
    """10 concurrent deliveries of the exact same event_id must apply once and ack all 10."""
    payload = {
        "event_id": "evt_conc_dup_1",
        "call_id": "call_conc_dup_1",
        "status": "in-progress",
        "timestamp": "2024-01-15T13:00:00Z",
        "metadata": {"attempt": "burst"},
    }

    responses = await asyncio.gather(
        *[client.post("/webhooks/call-status", json=payload) for _ in range(10)]
    )

    assert all(r.status_code == 200 for r in responses)
    bodies = [r.json() for r in responses]

    non_duplicates = [b for b in bodies if not b["duplicate"]]
    duplicates = [b for b in bodies if b["duplicate"]]

    assert len(non_duplicates) == 1
    assert non_duplicates[0]["applied"] is True
    assert len(duplicates) == 9
    assert all(not b["applied"] for b in duplicates)

    state = (await client.get("/calls/call_conc_dup_1")).json()
    assert state["status"] == "in-progress"
    assert state["event_count"] == 1


@pytest.mark.asyncio
async def test_concurrent_out_of_order_burst_with_duplicates(client: AsyncClient) -> None:
    """Concurrent burst of all lifecycle stages + duplicates must converge cleanly."""
    call_id = "call_conc_burst_1"
    unique_events = [
        {
            "event_id": "evt_burst_1",
            "call_id": call_id,
            "status": "initiated",
            "timestamp": "2024-01-15T14:00:00Z",
            "metadata": {"step": 1},
        },
        {
            "event_id": "evt_burst_2",
            "call_id": call_id,
            "status": "ringing",
            "timestamp": "2024-01-15T14:00:02Z",
            "metadata": {"step": 2},
        },
        {
            "event_id": "evt_burst_3",
            "call_id": call_id,
            "status": "in-progress",
            "timestamp": "2024-01-15T14:00:05Z",
            "metadata": {"step": 3},
        },
        {
            "event_id": "evt_burst_4",
            "call_id": call_id,
            "status": "completed",
            "timestamp": "2024-01-15T14:01:00Z",
            "metadata": {"step": 4, "duration_sec": 55},
        },
    ]

    # Send 3 copies of each event concurrently in reverse order (12 simultaneous requests)
    burst = list(reversed(unique_events)) * 3
    responses = await asyncio.gather(
        *[client.post("/webhooks/call-status", json=ev) for ev in burst]
    )

    assert all(r.status_code == 200 for r in responses)

    state = (await client.get(f"/calls/{call_id}")).json()
    assert state["status"] == "completed"
    assert state["last_event_id"] == "evt_burst_4"
    assert state["metadata"] == {"step": 4, "duration_sec": 55}
    assert state["event_count"] == 4
    assert state["is_terminal"] is True
