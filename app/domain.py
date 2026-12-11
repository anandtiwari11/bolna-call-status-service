from enum import StrEnum


class CallStatus(StrEnum):
    INITIATED = "initiated"
    RINGING = "ringing"
    IN_PROGRESS = "in-progress"
    COMPLETED = "completed"
    FAILED = "failed"


# Monotonic lifecycle rank. Terminal states share the highest rank (4);
# any conflict between equal-rank events is resolved deterministically by
# (event_timestamp, event_id).
STATUS_RANK: dict[CallStatus, int] = {
    CallStatus.INITIATED: 1,
    CallStatus.RINGING: 2,
    CallStatus.IN_PROGRESS: 3,
    CallStatus.COMPLETED: 4,
    CallStatus.FAILED: 4,
}

TERMINAL_STATUSES: frozenset[CallStatus] = frozenset(
    {CallStatus.COMPLETED, CallStatus.FAILED}
)


def status_rank(status: CallStatus) -> int:
    return STATUS_RANK[status]


def is_terminal_status(status: CallStatus) -> bool:
    return status in TERMINAL_STATUSES
