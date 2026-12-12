"""Internal stream/turn terminal frame helpers.

Used by `WebSocketClient` and `DaemonSession` so leftover prior-turn
terminals cannot blank the next query. Not part of the community public API.
"""

from __future__ import annotations

from typing import Any, TypeGuard

from soothe_client.core.events import (
    CARD_CREATED,
    CARD_FINALIZED,
    CARD_REPLAY_BEGIN,
    CARD_REPLAY_END,
    CARD_UPDATED,
    PLAN_CREATED,
    STRANGE_LOOP_COMPLETED,
    STRANGE_LOOP_STEP_COMPLETED,
    STRANGE_LOOP_STEP_QUEUED,
    STRANGE_LOOP_STEP_STARTED,
    STREAM_END,
)

TURN_END_CUSTOM_TYPES = frozenset({STREAM_END, STRANGE_LOOP_COMPLETED})

# `soothe.stream.end` reasons that mean the turn was cancelled (not a clean end).
STREAM_END_CANCEL_REASONS = frozenset(
    {
        "cancelled",
        "canceled",
        "user_cancelled",
        "client_disconnect",
    }
)

# Customs that prove this turn has real work (not mere intake plan.phase).
# Intake-only phases must not unlock turn-end — prior-goal stream.end can still
# arrive after status=running (loop 3e43).
_TURN_PROGRESS_CUSTOM_TYPES = frozenset(
    {
        PLAN_CREATED,
        STRANGE_LOOP_STEP_STARTED,
        STRANGE_LOOP_STEP_QUEUED,
        STRANGE_LOOP_STEP_COMPLETED,
        CARD_CREATED,
        CARD_UPDATED,
        CARD_FINALIZED,
    }
)

# Handshake / card-replay / subscription leftovers safe to drop at turn start.
STALE_TURN_PENDING_TYPES = frozenset(
    {
        "connection_ack",
        CARD_REPLAY_BEGIN,
        CARD_REPLAY_END,
        CARD_CREATED,
        "complete",
    }
)


def is_turn_end_custom_data(data: Any) -> TypeGuard[dict[str, Any]]:
    """True when `data` is a turn-scoped terminal custom payload."""
    if not isinstance(data, dict):
        return False
    custom_type = str(data.get("type", "")).strip()
    if custom_type not in TURN_END_CUSTOM_TYPES:
        return False
    if custom_type == STREAM_END:
        scope = str(data.get("scope") or "turn").strip().lower()
        return scope in {"", "turn"}
    return True


def is_stream_end_cancel_reason(reason: str | None) -> bool:
    """True when a `stream.end` reason is a cancel/disconnect (not clean end)."""
    return str(reason or "").strip().lower() in STREAM_END_CANCEL_REASONS


def is_turn_progress_chunk(mode: str, data: Any) -> bool:
    """True when a chunk proves the active turn has non-intake progress.

    Used so late prior-goal `stream.end` cannot close a turn that has only
    seen intake lifecycle (e.g. plan.phase "Interpreting goal").
    """
    if mode in {"messages", "updates"}:
        return True
    if mode != "custom" or not isinstance(data, dict):
        return False
    if is_turn_end_custom_data(data):
        return False
    custom_type = str(data.get("type", "")).strip()
    if custom_type in _TURN_PROGRESS_CUSTOM_TYPES:
        return True
    if custom_type.startswith("soothe.cognition.strange_loop.step"):
        return True
    return False


def is_turn_terminal_frame(event: Any) -> bool:
    """True when a wire frame terminates a turn.

    Covers `status=idle|stopped` and turn-scoped terminal customs
    (`soothe.stream.end` / `soothe.cognition.strange_loop.completed`),
    including frames wrapped in a `next` envelope. Used by attach-only
    readers to recognise a finished turn before binding to its successor.
    """
    if not isinstance(event, dict):
        return False
    event_type = str(event.get("type") or "")
    if event_type == "status":
        return str(event.get("state") or "").strip().lower() in {"idle", "stopped"}
    if event_type == "event":
        return str(event.get("mode") or "") == "custom" and is_turn_end_custom_data(
            event.get("data")
        )
    if event_type == "next":
        payload = event.get("payload")
        return isinstance(payload, dict) and is_turn_terminal_frame(payload)
    return False


def stale_pending_frame_label(event: dict[str, Any]) -> str | None:
    """Return a peel label when `event` is safe to drop at turn start."""
    event_type = str(event.get("type") or "")
    if event_type in STALE_TURN_PENDING_TYPES:
        return event_type

    # Stray protocol error replies (e.g. a rejected fire-and-forget
    # notification) carry no turn correlation; a stale one must not kill
    # the next turn. Live per-turn errors arrive after `status=running`
    # binds the reader, so peeling at turn start is safe.
    if event_type == "error":
        return "error"

    # Leftover terminal status from the prior turn must not bind/kill the next
    # reader. Keep `status=running` — attach / live-query paths need it.
    if event_type == "status":
        state = str(event.get("state") or "").strip().lower()
        if state in {"idle", "stopped"}:
            return f"status.{state}"
        return None

    if event_type == "next":
        payload = event.get("payload")
        if not isinstance(payload, dict):
            return None
        stale_mode = str(payload.get("mode") or "")
        if stale_mode in STALE_TURN_PENDING_TYPES:
            return stale_mode
        inner = payload.get("data")
        if isinstance(inner, dict):
            return stale_pending_frame_label(inner)
        # Bare status nested under next.payload
        nested_type = str(payload.get("type") or "")
        if nested_type == "status":
            return stale_pending_frame_label(payload)
        return None

    if event_type == "event":
        mode = str(event.get("mode") or "")
        data = event.get("data")
        if mode == "custom" and is_turn_end_custom_data(data):
            return str(data.get("type") or "").strip()
    return None


__all__ = [
    "STALE_TURN_PENDING_TYPES",
    "STREAM_END",
    "STREAM_END_CANCEL_REASONS",
    "STRANGE_LOOP_COMPLETED",
    "TURN_END_CUSTOM_TYPES",
    "is_stream_end_cancel_reason",
    "is_turn_end_custom_data",
    "is_turn_progress_chunk",
    "is_turn_terminal_frame",
    "stale_pending_frame_label",
]
