from itertools import permutations

import pytest
from httpx import AsyncClient


def make_event(
    event_id: str,
    call_id: str,
    status: str,
    timestamp: str,
    metadata: dict | None = None,
) -> dict:
    return {
        "event_id": event_id,
        "call_id": call_id,
        "status": status,
        "timestamp": timestamp,
        "metadata": metadata or {},
    }


@pytest.mark.asyncio
async def test_normal_lifecycle_in_order(client: AsyncClient) -> None:
    call_id = "call_normal_1"
    events = [
        make_event("evt_1", call_id, "initiated", "2024-01-15T10:00:00Z", {"step": 1}),
        make_event("evt_2", call_id, "ringing", "2024-01-15T10:00:02Z", {"step": 2}),
        make_event("evt_3", call_id, "in-progress", "2024-01-15T10:00:08Z", {"step": 3}),
        make_event(
            "evt_4",
            call_id,
            "completed",
            "2024-01-15T10:02:15Z",
            {"step": 4, "duration_sec": 127},
        ),
    ]

    for ev in events:
        resp = await client.post("/webhooks/call-status", json=ev)
        assert resp.status_code == 200
        body = resp.json()
        assert body["duplicate"] is False
        assert body["applied"] is True
        assert body["current_state"]["status"] == ev["status"]

    state_resp = await client.get(f"/calls/{call_id}")
    assert state_resp.status_code == 200
    state = state_resp.json()
    assert state["status"] == "completed"
    assert state["last_event_id"] == "evt_4"
    assert state["event_count"] == 4
    assert state["is_terminal"] is True
    assert state["metadata"] == {"step": 4, "duration_sec": 127}


@pytest.mark.asyncio
async def test_duplicate_event_is_idempotent(client: AsyncClient) -> None:
    payload = make_event(
        "evt_dup_1",
        "call_dup_1",
        "ringing",
        "2024-01-15T10:05:00Z",
        {"provider": "twilio"},
    )

    first = await client.post("/webhooks/call-status", json=payload)
    assert first.status_code == 200
    first_body = first.json()
    assert first_body["duplicate"] is False
    assert first_body["applied"] is True
    assert first_body["current_state"]["event_count"] == 1

    # Deliver the exact same event two more times
    for _ in range(2):
        dup = await client.post("/webhooks/call-status", json=payload)
        assert dup.status_code == 200
        dup_body = dup.json()
        assert dup_body["duplicate"] is True
        assert dup_body["applied"] is False
        assert dup_body["current_state"]["status"] == "ringing"
        assert dup_body["current_state"]["event_count"] == 1


@pytest.mark.asyncio
async def test_same_event_id_with_different_payload_is_flagged_as_conflict(
    client: AsyncClient,
) -> None:
    original = make_event(
        "evt_conflict_1",
        "call_conflict_1",
        "completed",
        "2024-01-15T10:40:00Z",
        {"duration_sec": 42},
    )
    tampered = make_event(
        "evt_conflict_1",
        "call_conflict_1",
        "completed",
        "2024-01-15T10:40:00Z",
        {"duration_sec": 999},
    )

    first = await client.post("/webhooks/call-status", json=original)
    assert first.json()["conflict"] is False

    # Same event_id, different content: still 200 (so the provider stops retrying),
    # but flagged, and the stored event and state are not changed.
    redelivery = await client.post("/webhooks/call-status", json=tampered)
    assert redelivery.status_code == 200
    body = redelivery.json()
    assert body["duplicate"] is True
    assert body["conflict"] is True
    assert body["current_state"]["metadata"] == {"duration_sec": 42}

    history = (await client.get("/calls/call_conflict_1/events")).json()
    assert history["total_events"] == 1


@pytest.mark.asyncio
async def test_identical_redelivery_is_not_a_conflict(client: AsyncClient) -> None:
    payload = make_event("evt_same_1", "call_same_1", "ringing", "2024-01-15T10:41:00Z")

    await client.post("/webhooks/call-status", json=payload)
    redelivery = await client.post("/webhooks/call-status", json=payload)

    assert redelivery.json()["duplicate"] is True
    assert redelivery.json()["conflict"] is False


@pytest.mark.asyncio
async def test_out_of_order_completed_before_in_progress(client: AsyncClient) -> None:
    call_id = "call_ooo_1"

    completed = make_event(
        "evt_ooo_completed",
        call_id,
        "completed",
        "2024-01-15T10:30:00Z",
        {"duration_sec": 42},
    )
    in_progress = make_event(
        "evt_ooo_in_progress",
        call_id,
        "in-progress",
        "2024-01-15T10:29:18Z",
        {"answered": True},
    )
    initiated = make_event(
        "evt_ooo_initiated",
        call_id,
        "initiated",
        "2024-01-15T10:29:10Z",
        {"from": "+15550001111"},
    )

    r1 = await client.post("/webhooks/call-status", json=completed)
    assert r1.status_code == 200
    assert r1.json()["applied"] is True
    assert r1.json()["current_state"]["status"] == "completed"

    r2 = await client.post("/webhooks/call-status", json=in_progress)
    assert r2.status_code == 200
    assert r2.json()["duplicate"] is False
    assert r2.json()["applied"] is False
    assert r2.json()["current_state"]["status"] == "completed"
    assert r2.json()["current_state"]["metadata"] == {"duration_sec": 42}

    r3 = await client.post("/webhooks/call-status", json=initiated)
    assert r3.status_code == 200
    assert r3.json()["duplicate"] is False
    assert r3.json()["applied"] is False
    assert r3.json()["current_state"]["status"] == "completed"
    assert r3.json()["current_state"]["event_count"] == 3

    # Audit log still retains all 3 events with accurate applied flags
    history = await client.get(f"/calls/{call_id}/events")
    assert history.status_code == 200
    history_body = history.json()
    assert history_body["total_events"] == 3
    assert [(e["status"], e["applied"]) for e in history_body["events"]] == [
        ("initiated", False),
        ("in-progress", False),
        ("completed", True),
    ]


@pytest.mark.asyncio
async def test_clock_skew_status_rank_beats_timestamp(client: AsyncClient) -> None:
    """Rank prevents regression even if a stale event carries a skewed later timestamp."""
    call_id = "call_skew_1"

    await client.post(
        "/webhooks/call-status",
        json=make_event("evt_skew_1", call_id, "completed", "2024-01-15T10:30:00Z"),
    )
    stale = await client.post(
        "/webhooks/call-status",
        json=make_event("evt_skew_2", call_id, "in-progress", "2024-01-15T10:30:05Z"),
    )

    assert stale.status_code == 200
    assert stale.json()["applied"] is False
    assert stale.json()["current_state"]["status"] == "completed"
    assert stale.json()["current_state"]["last_event_id"] == "evt_skew_1"


@pytest.mark.asyncio
async def test_all_lifecycle_permutations_converge_to_identical_state(
    client: AsyncClient,
) -> None:
    """Property check: all 4! = 24 arrival orders converge to the exact same final state."""
    base_events = [
        ("initiated", "2024-01-15T11:00:00Z", {"phase": "init"}),
        ("ringing", "2024-01-15T11:00:03Z", {"phase": "ring"}),
        ("in-progress", "2024-01-15T11:00:10Z", {"phase": "talk"}),
        ("completed", "2024-01-15T11:01:00Z", {"phase": "done", "duration_sec": 50}),
    ]

    for idx, perm in enumerate(permutations(base_events)):
        call_id = f"call_perm_{idx}"
        for status_val, ts, meta in perm:
            event_id = f"evt_perm_{idx}_{status_val}"
            resp = await client.post(
                "/webhooks/call-status",
                json=make_event(event_id, call_id, status_val, ts, meta),
            )
            assert resp.status_code == 200

        state = (await client.get(f"/calls/{call_id}")).json()
        assert state["status"] == "completed"
        assert state["last_event_id"] == f"evt_perm_{idx}_completed"
        assert state["metadata"] == {"phase": "done", "duration_sec": 50}
        assert state["event_count"] == 4
        assert state["is_terminal"] is True


@pytest.mark.asyncio
async def test_equal_rank_terminal_conflict_uses_timestamp_then_event_id(
    client: AsyncClient,
) -> None:
    # Case 1: different timestamps — newer timestamp wins regardless of arrival order
    for order_idx, pair in enumerate(
        [
            [
                ("evt_t1_a", "failed", "2024-01-15T12:00:00Z"),
                ("evt_t1_b", "completed", "2024-01-15T12:00:02Z"),
            ],
            [
                ("evt_t2_b", "completed", "2024-01-15T12:00:02Z"),
                ("evt_t2_a", "failed", "2024-01-15T12:00:00Z"),
            ],
        ]
    ):
        call_id = f"call_term_ts_{order_idx}"
        for event_id, status_val, ts in pair:
            resp = await client.post(
                "/webhooks/call-status",
                json=make_event(event_id, call_id, status_val, ts),
            )
            assert resp.status_code == 200
        state = (await client.get(f"/calls/{call_id}")).json()
        assert state["status"] == "completed"

    # Case 2: identical timestamps — higher event_id wins deterministically in both orders
    for order_idx, pair in enumerate(
        [
            [
                ("evt_tie_a", "completed", "2024-01-15T12:05:00Z"),
                ("evt_tie_z", "failed", "2024-01-15T12:05:00Z"),
            ],
            [
                ("evt_tie_z_2", "failed", "2024-01-15T12:05:00Z"),
                ("evt_tie_a_2", "completed", "2024-01-15T12:05:00Z"),
            ],
        ]
    ):
        call_id = f"call_term_tie_{order_idx}"
        for event_id, status_val, ts in pair:
            resp = await client.post(
                "/webhooks/call-status",
                json=make_event(event_id, call_id, status_val, ts),
            )
            assert resp.status_code == 200
        state = (await client.get(f"/calls/{call_id}")).json()
        assert state["status"] == "failed"


@pytest.mark.asyncio
async def test_validation_errors(client: AsyncClient) -> None:
    # Invalid status
    resp = await client.post(
        "/webhooks/call-status",
        json=make_event("evt_bad_1", "call_bad", "unknown-status", "2024-01-15T10:00:00Z"),
    )
    assert resp.status_code == 422

    # Naive timestamp (no timezone)
    resp = await client.post(
        "/webhooks/call-status",
        json=make_event("evt_bad_2", "call_bad", "initiated", "2024-01-15T10:00:00"),
    )
    assert resp.status_code == 422

    # Blank event_id
    resp = await client.post(
        "/webhooks/call-status",
        json=make_event("   ", "call_bad", "initiated", "2024-01-15T10:00:00Z"),
    )
    assert resp.status_code == 422
