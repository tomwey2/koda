"""Redis Streams key naming and stream ID validation."""

from __future__ import annotations

import re

COMMANDS_STREAM = "koda:commands"
COCKPIT_EVENTS_STREAM = "koda:events:cockpit"
DLQ_STREAM = "koda:dlq"

WORKER_GROUP = "koda-workers"
SLACK_GROUP = "koda-slack"

COMMANDS_MAXLEN = 10_000
RUN_EVENTS_MAXLEN = 2_000
COCKPIT_EVENTS_MAXLEN = 10_000

_STREAM_ID_RE = re.compile(r"^\d+-\d+$")


def run_events_stream(run_id: str) -> str:
    """Return the per-run replay stream key."""
    return f"koda:events:run:{run_id}"


def run_control_key(run_id: str) -> str:
    """Return the cooperative control key for a run (e.g., CANCEL)."""
    return f"koda:control:run:{run_id}"


def validate_stream_id(raw_id: str, *, allow_special: bool = False) -> str:
    """Validate a Redis Stream ID (`<ms>-<seq>`) before passing to XREAD.

    Raises ValueError if the format is invalid.
    """
    value = raw_id.strip()
    if allow_special and value in {"$", "0", "0-0"}:
        return "0-0" if value == "0" else value
    if _STREAM_ID_RE.fullmatch(value):
        return value
    raise ValueError(f"Invalid Redis Stream ID / Last-Event-ID: {raw_id!r}")
