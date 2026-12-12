"""Tests for Layer 0 loop RPC helpers and appkit DaemonSession."""

from __future__ import annotations

import asyncio
from collections import deque
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from soothe_client.appkit import DaemonSession
from soothe_client.appkit.chunk_filter import should_drop_stream_chunk_early
from soothe_client.helpers import fetch_loop_history, fetch_loop_messages


@pytest.mark.asyncio
async def test_fetch_loop_history_requires_loop_id() -> None:
    client = MagicMock()
    with pytest.raises(ValueError, match="loop_id"):
        await fetch_loop_history(client, "")


@pytest.mark.asyncio
async def test_fetch_loop_history_calls_client() -> None:
    client = MagicMock()
    client._handshake_complete = True
    client.loop_history_fetch = AsyncMock(return_value={"goals": [{"goal_id": "g1"}]})
    result = await fetch_loop_history(client, "loop-1", timeout=5.0)
    assert result["goals"][0]["goal_id"] == "g1"
    client.loop_history_fetch.assert_awaited_once_with("loop-1", timeout=5.0)


@pytest.mark.asyncio
async def test_fetch_loop_messages_empty_without_id() -> None:
    assert await fetch_loop_messages(MagicMock(), "") == []


def test_should_drop_noop_updates() -> None:
    assert should_drop_stream_chunk_early((), "updates", {"model": {}}) is True
    assert should_drop_stream_chunk_early((), "updates", {"__interrupt__": []}) is False


def test_should_drop_empty_wire_messages() -> None:
    empty = ({"type": "ai", "content": ""}, {})
    assert should_drop_stream_chunk_early((), "messages", empty) is True
    phased = ({"type": "ai", "content": "", "phase": "goal_completion"}, {})
    # phase lives on body or top-level — our wire helper checks both
    assert should_drop_stream_chunk_early((), "messages", phased) is False


@pytest.mark.asyncio
async def test_daemon_session_list_loops_uses_rpc_client(monkeypatch: pytest.MonkeyPatch) -> None:
    session = DaemonSession("ws://127.0.0.1:9")
    session._rpc_connected = True
    session._rpc_client.request = AsyncMock(return_value={"loops": []})

    result = await session.list_loops(limit=5)
    assert result == {"loops": []}
    session._rpc_client.request.assert_awaited_once_with("loop_list", {"limit": 5}, timeout=15.0)


@pytest.mark.asyncio
async def test_ensure_connected_uses_reattach_and_probe() -> None:
    session = DaemonSession("ws://127.0.0.1:9")
    session._loop_id = "loop-alive"
    session._last_turn_end_seq = 2655
    session._last_completed_turn_gen = 3
    session._expected_turn_id = "loop-alive:3"
    session._client.is_connection_alive = MagicMock(return_value=False)
    session._client.is_disconnected = MagicMock(return_value=True)
    session._client.reconnect = AsyncMock()
    session._client.reattach_and_probe = AsyncMock()
    session._rpc_connected = True
    session._rpc_client.close = AsyncMock()

    await session.ensure_connected()

    session._client.reconnect.assert_awaited_once()
    session._client.reattach_and_probe.assert_awaited_once()
    assert session._loop_id == "loop-alive"
    assert session._rpc_connected is False
    # Daemon restart / reconnect: peer seq may restart at 1.
    assert session._last_turn_end_seq == 0
    assert session._last_completed_turn_gen == 0
    assert session._expected_turn_id is None


@pytest.mark.asyncio
async def test_ensure_connected_stale_falls_back_to_bootstrap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from soothe_client.errors import StaleLoopError

    session = DaemonSession("ws://127.0.0.1:9")
    session._loop_id = "loop-stale"
    session._client.is_connection_alive = MagicMock(return_value=False)
    session._client.is_disconnected = MagicMock(return_value=True)
    session._client.reconnect = AsyncMock()
    session._client.reattach_and_probe = AsyncMock(side_effect=StaleLoopError("loop-stale"))
    boot = AsyncMock(return_value={"type": "status", "loop_id": "loop-fresh"})
    monkeypatch.setattr(session, "_bootstrap_loop", boot)

    await session.ensure_connected()

    boot.assert_awaited_once_with(resume_loop_id=None)


@pytest.mark.asyncio
async def test_daemon_session_fetch_loop_history_maps_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = DaemonSession("ws://127.0.0.1:9")
    session._rpc_connected = True
    session._rpc_client.request = AsyncMock(
        return_value={
            "goals": [{"goal_id": "g1"}],
            "live_cards": [],
            "live_goal_index": 0,
            "context_tokens": 12,
            "success": True,
        }
    )
    history = await session.fetch_loop_history("loop-abc")
    assert isinstance(history, SimpleNamespace)
    assert history.goals[0]["goal_id"] == "g1"
    assert history.context_tokens == 12
    assert history.success is True


@pytest.mark.asyncio
async def test_iter_turn_chunks_tracks_stream_seq_cursor() -> None:
    """Every accepted frame advances the per-loop stream-resume cursor."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    events = [
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1", "seq": 1},
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "seq": 5,
            "namespace": ["n"],
            "mode": "messages",
            "data": {"type": "ai", "content": "hi"},
        },
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "seq": 7,
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn", "turn_id": "L1:1"},
        },
        {"type": "status", "state": "idle", "loop_id": "L1", "turn_id": "L1:1", "seq": 8},
        None,
    ]
    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=events),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    async for _chunk in session.iter_turn_chunks():
        pass

    assert session.last_stream_seq("L1") == 8
    # Cursor survives a same-daemon reconnect (seq floor reset must not clear it).
    session._reset_turn_seq_floor()
    assert session.last_stream_seq("L1") == 8

    # Explicit reset (daemon restart rewinds the namespace).
    session.reset_stream_seq_tracking("L1")
    assert session.last_stream_seq("L1") == 0

    # Per-loop isolation.
    session._note_stream_seq("L1", 3)
    session._note_stream_seq("L2", 9)
    assert session.last_stream_seq("L1") == 3
    assert session.last_stream_seq("L2") == 9


def test_stream_seq_cursor_lru_bound() -> None:
    session = DaemonSession("ws://127.0.0.1:9")
    for i in range(40):
        session._note_stream_seq(f"loop-{i}", 1)
    assert len(session._stream_seq_by_loop) <= 32
    assert session.last_stream_seq("loop-0") == 0  # evicted
    assert session.last_stream_seq("loop-39") == 1  # retained


@pytest.mark.asyncio
async def test_iter_turn_chunks_ends_on_idle_after_payload() -> None:
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    events = [
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1"},
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "namespace": ["n"],
            "mode": "messages",
            "data": {"type": "ai", "content": "hi"},
        },
        {"type": "status", "state": "idle", "loop_id": "L1", "turn_id": "L1:1"},
        None,
    ]
    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=events),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]
    assert chunks == [(("n",), "messages", {"type": "ai", "content": "hi"})]
    assert session.last_turn_end_state == "idle"


@pytest.mark.asyncio
async def test_iter_turn_chunks_ends_on_stream_end() -> None:
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    events = [
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1"},
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "namespace": ["n"],
            "mode": "messages",
            "data": {"type": "ai", "content": "hi"},
        },
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn", "turn_id": "L1:1"},
        },
        None,
    ]
    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=events),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]
    assert len(chunks) == 2
    assert session.last_turn_end_state == "stream_end"


@pytest.mark.asyncio
async def test_iter_turn_chunks_ignores_pre_start_stream_end() -> None:
    """Stale stream.end before status=running must not blank the next query."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    events = [
        {
            "type": "event",
            "loop_id": "L1",
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn"},
        },
        {
            "type": "event",
            "loop_id": "L1",
            "namespace": ["n"],
            "mode": "custom",
            "data": {
                "type": "soothe.cognition.strange_loop.completed",
                "status": "done",
            },
        },
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1"},
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.cognition.strange_loop.step.started", "step_id": "S1"},
        },
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn", "turn_id": "L1:1"},
        },
        None,
    ]
    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=events),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]
    assert chunks == [
        (
            ("n",),
            "custom",
            {"type": "soothe.cognition.strange_loop.step.started", "step_id": "S1"},
        ),
        (
            ("n",),
            "custom",
            {"type": "soothe.stream.end", "scope": "turn", "turn_id": "L1:1"},
        ),
    ]
    assert session.last_turn_end_state == "stream_end"


@pytest.mark.asyncio
async def test_iter_turn_chunks_ignores_stream_end_after_intake_only() -> None:
    """Late prior-goal stream.end after plan.phase must not blank the turn."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    events = [
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:2"},
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:2",
            "namespace": ["n"],
            "mode": "custom",
            "data": {
                "type": "soothe.cognition.strange_loop.plan.phase",
                "label": "Interpreting goal",
            },
        },
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn", "turn_id": "L1:1"},
        },
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:2",
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.cognition.strange_loop.step.started", "step_id": "EJV-01"},
        },
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:2",
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn", "turn_id": "L1:2"},
        },
        None,
    ]
    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=events),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]
    assert [c[2].get("type") for c in chunks] == [
        "soothe.cognition.strange_loop.plan.phase",
        "soothe.cognition.strange_loop.step.started",
        "soothe.stream.end",
    ]
    assert session.last_turn_end_state == "stream_end"


@pytest.mark.asyncio
async def test_iter_turn_chunks_rejects_absent_turn_id_terminals() -> None:
    """Absent turn_id on stream.end/idle must not end a bound turn (bd6e)."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    events = [
        # Pre-admit running without turn_id must not bind.
        {"type": "status", "state": "running", "loop_id": "L1"},
        {
            "type": "event",
            "loop_id": "L1",
            "namespace": ["n"],
            "mode": "custom",
            "data": {
                "type": "soothe.cognition.strange_loop.plan.phase",
                "label": "Interpreting goal",
            },
        },
        # Prior-goal idle without turn_id (or unbound) must not close.
        {"type": "status", "state": "idle", "loop_id": "L1"},
        {
            "type": "event",
            "loop_id": "L1",
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn"},
        },
        # Authoritative admit running binds L1:2.
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:2"},
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:2",
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.cognition.strange_loop.step.started", "step_id": "DWP-01"},
        },
        # Absent turn_id after bind must be ignored.
        {
            "type": "event",
            "loop_id": "L1",
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn"},
        },
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:2",
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn", "turn_id": "L1:2"},
        },
        None,
    ]
    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=events),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]
    types = [c[2].get("type") for c in chunks]
    assert types == [
        "soothe.cognition.strange_loop.plan.phase",
        "soothe.cognition.strange_loop.step.started",
        "soothe.stream.end",
    ]
    assert session._expected_turn_id == "L1:2"
    assert session.last_turn_end_state == "stream_end"


@pytest.mark.asyncio
async def test_iter_turn_chunks_ignores_mismatched_turn_id() -> None:
    """Frames stamped with a prior turn_id must not affect the active turn."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"
    session._last_turn_end_seq = 0

    events = [
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:2", "seq": 10},
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "seq": 5,
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn", "turn_id": "L1:1"},
        },
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:2",
            "seq": 11,
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.cognition.strange_loop.step.started", "step_id": "S1"},
        },
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:2",
            "seq": 12,
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn", "turn_id": "L1:2"},
        },
        None,
    ]
    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=events),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]
    assert [c[2].get("type") for c in chunks] == [
        "soothe.cognition.strange_loop.step.started",
        "soothe.stream.end",
    ]
    assert session.last_turn_end_state == "stream_end"
    assert session._expected_turn_id == "L1:2"
    assert session._last_turn_end_seq == 12


@pytest.mark.asyncio
async def test_iter_turn_chunks_rebinds_on_newer_running_turn_id() -> None:
    """Stale/early running :1 must not lock out the admitted turn :2."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"
    session._last_turn_end_seq = 0

    events = [
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1", "seq": 1},
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:2", "seq": 2},
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:2",
            "seq": 3,
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.cognition.strange_loop.step.started", "step_id": "S1"},
        },
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:2",
            "seq": 4,
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn", "turn_id": "L1:2"},
        },
        None,
    ]
    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=events),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]
    assert [c[2].get("type") for c in chunks] == [
        "soothe.cognition.strange_loop.step.started",
        "soothe.stream.end",
    ]
    assert session._expected_turn_id == "L1:2"
    assert session.last_turn_end_state == "stream_end"


@pytest.mark.asyncio
async def test_iter_turn_chunks_drops_seq_at_or_below_prior_end() -> None:
    """Monotonic seq floor drops late frames from the prior turn."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"
    session._last_turn_end_seq = 20

    events = [
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "seq": 18,
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn"},
        },
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:2", "seq": 21},
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:2",
            "seq": 22,
            "namespace": ["n"],
            "mode": "messages",
            "data": {"type": "ai", "content": "ok"},
        },
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:2",
            "seq": 23,
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn", "turn_id": "L1:2"},
        },
        None,
    ]
    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=events),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]
    assert len(chunks) == 2
    assert session.last_turn_end_state == "stream_end"
    assert session._last_turn_end_seq == 23


@pytest.mark.asyncio
async def test_reconnect_resets_seq_floor_so_post_restart_frames_are_accepted() -> None:
    """Keep-TUI + daemon restart: seq restarts at 1; floor must not blackout the turn."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"
    session._last_turn_end_seq = 2655
    session._expected_turn_id = "L1:9"
    session._client.is_connection_alive = MagicMock(return_value=False)
    session._client.is_disconnected = MagicMock(return_value=True)
    session._client.reconnect = AsyncMock()
    session._client.reattach_and_probe = AsyncMock()
    session._rpc_connected = False

    await session.ensure_connected()
    assert session._last_turn_end_seq == 0

    events = [
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1", "seq": 1},
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "seq": 2,
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.cognition.strange_loop.step.started", "step_id": "S1"},
        },
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "seq": 3,
            "namespace": ["n"],
            "mode": "custom",
            "data": {"type": "soothe.stream.end", "scope": "turn", "turn_id": "L1:1"},
        },
        None,
    ]
    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=events),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]
    assert [c[2].get("type") for c in chunks] == [
        "soothe.cognition.strange_loop.step.started",
        "soothe.stream.end",
    ]
    assert session._expected_turn_id == "L1:1"
    assert session._last_turn_end_seq == 3


@pytest.mark.asyncio
async def test_bootstrap_loop_resets_seq_floor_on_loop_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = DaemonSession("ws://127.0.0.1:9")
    session._loop_id = "old-loop"
    session._last_turn_end_seq = 900
    session._expected_turn_id = "old-loop:4"

    async def fake_bootstrap(*_a: object, **_k: object) -> dict[str, object]:
        return {"type": "status", "loop_id": "new-loop"}

    monkeypatch.setattr(
        "soothe_client.appkit.daemon_session.bootstrap_loop_session",
        fake_bootstrap,
    )

    await session._bootstrap_loop(resume_loop_id="new-loop")

    assert session._loop_id == "new-loop"
    assert session._last_turn_end_seq == 0
    assert session._expected_turn_id is None


@pytest.mark.asyncio
async def test_bootstrap_loop_keeps_seq_floor_when_same_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = DaemonSession("ws://127.0.0.1:9")
    session._loop_id = "same-loop"
    session._last_turn_end_seq = 42
    session._expected_turn_id = "same-loop:2"

    async def fake_bootstrap(*_a: object, **_k: object) -> dict[str, object]:
        return {"type": "status", "loop_id": "same-loop"}

    monkeypatch.setattr(
        "soothe_client.appkit.daemon_session.bootstrap_loop_session",
        fake_bootstrap,
    )

    await session._bootstrap_loop(resume_loop_id="same-loop")

    assert session._loop_id == "same-loop"
    assert session._last_turn_end_seq == 42
    assert session._expected_turn_id == "same-loop:2"


@pytest.mark.asyncio
async def test_iter_turn_chunks_max_wait_raises_timeout() -> None:
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    async def never_ends() -> dict | None:
        await asyncio.sleep(0.05)
        return {"type": "status", "state": "running", "loop_id": "L1"}

    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=never_ends),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    with pytest.raises(TimeoutError, match="Turn timed out"):
        async for _ in session.iter_turn_chunks(max_wait_s=0.1):
            pass


@pytest.mark.asyncio
async def test_iter_turn_chunks_idle_timeout_raises_attach_timeout() -> None:
    """An attach-only read with no progress raises the attach-idle timeout."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    async def never_progress() -> dict | None:
        # Return running status forever but never set progress_seen.
        await asyncio.sleep(0.01)
        return {"type": "status", "state": "running", "loop_id": "L1"}

    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=never_progress),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    with pytest.raises(TimeoutError, match="attach window"):
        async for _ in session.iter_turn_chunks(idle_timeout_s=0.05):
            pass


@pytest.mark.asyncio
async def test_fetch_execution_state_maps_payload() -> None:
    session = DaemonSession("ws://127.0.0.1:9")
    session._rpc_connected = True
    session._rpc_client.request = AsyncMock(
        return_value={
            "loop_id": "loop-abc",
            "plan": {"steps": [{"id": "s1"}, {"id": "s2"}]},
            "step_index": 1,
            "iteration": 3,
            "status": "running",
            "active_runner": True,
        }
    )
    state = await session.fetch_execution_state("loop-abc")
    assert isinstance(state, SimpleNamespace)
    assert state.loop_id == "loop-abc"
    assert state.step_index == 1
    assert state.iteration == 3
    assert state.status == "running"
    assert state.active_runner is True
    assert state.plan == {"steps": [{"id": "s1"}, {"id": "s2"}]}
    session._rpc_client.request.assert_awaited_once_with(
        "loop_execution_state_fetch",
        {"loop_id": "loop-abc"},
        timeout=30.0,
    )


@pytest.mark.asyncio
async def test_fetch_execution_state_absent_active_runner_is_none() -> None:
    """Daemons predating the active_runner field yield None (not False)."""
    session = DaemonSession("ws://127.0.0.1:9")
    session._rpc_connected = True
    session._rpc_client.request = AsyncMock(
        return_value={
            "loop_id": "loop-abc",
            "plan": None,
            "step_index": 0,
            "iteration": 0,
            "status": "running",
        }
    )
    state = await session.fetch_execution_state("loop-abc")
    assert state.active_runner is None


@pytest.mark.asyncio
async def test_fetch_execution_state_empty_loop_id_returns_default() -> None:
    session = DaemonSession("ws://127.0.0.1:9")
    state = await session.fetch_execution_state("")
    assert isinstance(state, SimpleNamespace)
    assert state.step_index == 0
    assert state.iteration == 0
    assert state.status is None
    assert state.active_runner is False
    assert state.plan is None
    assert state.loop_id is None


@pytest.mark.asyncio
async def test_fetch_execution_state_rpc_error_returns_default() -> None:
    session = DaemonSession("ws://127.0.0.1:9")
    session._rpc_connected = True
    session._rpc_client.request = AsyncMock(side_effect=RuntimeError("boom"))
    state = await session.fetch_execution_state("loop-abc")
    assert isinstance(state, SimpleNamespace)
    assert state.step_index == 0
    assert state.iteration == 0
    assert state.status is None
    assert state.active_runner is False
    assert state.plan is None


@pytest.mark.asyncio
async def test_fetch_daemon_info_uses_rpc_and_falls_back_to_none() -> None:
    session = DaemonSession("ws://127.0.0.1:9")
    session._rpc_connected = True
    session._rpc_client.request = AsyncMock(
        return_value={"daemon_id": "123:t0", "pid": 123, "started_at": "t0"}
    )

    info = await session.fetch_daemon_info()
    assert info is not None
    assert info["daemon_id"] == "123:t0"
    session._rpc_client.request.assert_awaited_once_with("daemon_info", {}, timeout=5.0)

    session._rpc_client.request = AsyncMock(side_effect=RuntimeError("older daemon"))
    assert await session.fetch_daemon_info() is None


@pytest.mark.asyncio
async def test_resume_stream_uses_rpc_and_falls_back_to_none() -> None:
    session = DaemonSession("ws://127.0.0.1:9")
    session._rpc_connected = True
    session._rpc_client.request = AsyncMock(
        return_value={"frames": [{"seq": 2}], "gap": False, "oldest_seq": 2, "newest_seq": 2}
    )

    result = await session.resume_stream("loop-a", 1)
    assert result is not None
    assert [f["seq"] for f in result["frames"]] == [2]
    session._rpc_client.request.assert_awaited_once_with(
        "stream_resume", {"loop_id": "loop-a", "last_seq": 1}, timeout=10.0
    )

    # Bad input short-circuits without an RPC.
    session._rpc_client.request = AsyncMock()
    assert await session.resume_stream("", 1) is None
    assert await session.resume_stream("loop-a", -1) is None
    session._rpc_client.request.assert_not_awaited()

    # RPC failure (older daemon) degrades to None.
    session._rpc_client.request = AsyncMock(side_effect=RuntimeError("boom"))
    assert await session.resume_stream("loop-a", 1) is None


@pytest.mark.asyncio
async def test_iter_turn_chunks_refuses_stale_running_after_completed_gen() -> None:
    """Leftover prior-gen status=running must not bind or unlock terminals."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"
    session._last_completed_turn_gen = 1

    events = [
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1"},
        {"type": "status", "state": "stopped", "loop_id": "L1", "turn_id": "L1:1"},
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:2"},
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:2",
            "namespace": ["n"],
            "mode": "messages",
            "data": {"type": "ai", "content": "hi"},
        },
        {"type": "status", "state": "idle", "loop_id": "L1", "turn_id": "L1:2"},
        None,
    ]
    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=events),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]
    assert chunks == [(("n",), "messages", {"type": "ai", "content": "hi"})]
    assert session.last_turn_end_state == "idle"
    assert session._last_completed_turn_gen == 2


@pytest.mark.asyncio
async def test_iter_turn_chunks_ignores_stopped_without_progress() -> None:
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    events = [
        {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1"},
        {"type": "status", "state": "stopped", "loop_id": "L1", "turn_id": "L1:1"},
        {
            "type": "event",
            "loop_id": "L1",
            "turn_id": "L1:1",
            "namespace": ["n"],
            "mode": "messages",
            "data": {"type": "ai", "content": "hi"},
        },
        {"type": "status", "state": "stopped", "loop_id": "L1", "turn_id": "L1:1"},
        None,
    ]
    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=events),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]
    assert chunks == [(("n",), "messages", {"type": "ai", "content": "hi"})]
    assert session.last_turn_end_state == "stopped"
    assert session._last_completed_turn_gen == 1


@pytest.mark.asyncio
async def test_iter_turn_chunks_continues_on_successor_running_during_drain() -> None:
    """Successor status=running during post-idle drain rebinds instead of ending."""
    from collections import deque

    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.5)
    session._loop_id = "L1"

    pending: deque[dict] = deque()
    main_events = deque(
        [
            {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1"},
            {
                "type": "event",
                "loop_id": "L1",
                "turn_id": "L1:1",
                "namespace": ["n"],
                "mode": "messages",
                "data": {"type": "ai", "content": "a"},
            },
            {"type": "status", "state": "idle", "loop_id": "L1", "turn_id": "L1:1"},
            # Seen during drain — requeued, then consumed as successor bind.
            {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:2"},
            {
                "type": "event",
                "loop_id": "L1",
                "turn_id": "L1:2",
                "namespace": ["n"],
                "mode": "messages",
                "data": {"type": "ai", "content": "b"},
            },
            {"type": "status", "state": "idle", "loop_id": "L1", "turn_id": "L1:2"},
            None,
        ]
    )

    async def read_event() -> dict | None:
        if pending:
            return pending.popleft()
        if not main_events:
            return None
        return main_events.popleft()

    stub = SimpleNamespace(
        read_event=AsyncMock(side_effect=read_event),
        peel_stale_pending_control_events=MagicMock(return_value=[]),
        push_pending_event_front=lambda ev: pending.appendleft(ev),
        inbound_dropped=0,
        is_connection_alive=MagicMock(return_value=True),
    )
    session._client = stub  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]
    assert chunks == [
        (("n",), "messages", {"type": "ai", "content": "a"}),
        (("n",), "messages", {"type": "ai", "content": "b"}),
    ]
    assert session.last_turn_end_state == "idle"
    assert session._last_completed_turn_gen == 2


# ---------------------------------------------------------------------------
# Attach-only stale frame pruning
# ---------------------------------------------------------------------------


class _QueueClient:
    """`WebSocketClient` stand-in with a drainable inbound queue."""

    def __init__(self, queued: list[dict[str, Any] | None]) -> None:
        self._queued = list(queued)
        self._pending: deque[dict[str, Any] | None] = deque()
        self.inbound_dropped = 0

    def peel_stale_pending_control_events(self) -> list[str]:
        return []

    def drain_inbound_nowait(self) -> list[dict[str, Any] | None]:
        drained, self._queued = self._queued, []
        return drained

    def extend_pending_events(self, events: Any) -> None:  # noqa: ANN401
        self._pending.extend(events)

    def push_pending_event_front(self, event: dict[str, Any]) -> None:
        self._pending.appendleft(event)

    async def read_event(self) -> dict[str, Any] | None:
        if self._pending:
            return self._pending.popleft()
        if self._queued:
            return self._queued.pop(0)
        return None

    def is_connection_alive(self) -> bool:
        return True


@pytest.mark.asyncio
async def test_attach_prunes_finished_turn_frames_before_successor() -> None:
    """An unread finished turn must not bind or end the successor attach."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    client = _QueueClient(
        [
            {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1", "seq": 1},
            {
                "type": "event",
                "loop_id": "L1",
                "turn_id": "L1:1",
                "seq": 2,
                "namespace": [],
                "mode": "messages",
                "data": {"type": "ai", "content": "old"},
            },
            {"type": "status", "state": "idle", "loop_id": "L1", "turn_id": "L1:1", "seq": 3},
            # Stray protocol error queued behind the terminal — must be peeled
            # (an unpeeled `error` frame raises inside the reader).
            {"type": "error", "loop_id": "L1", "seq": 4, "message": "stray"},
            {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:2", "seq": 5},
            {
                "type": "event",
                "loop_id": "L1",
                "turn_id": "L1:2",
                "seq": 6,
                "namespace": [],
                "mode": "messages",
                "data": {"type": "ai", "content": "new"},
            },
            None,
        ]
    )
    session._client = client  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks(idle_timeout_s=5.0)]

    assert chunks == [((), "messages", {"type": "ai", "content": "new"})]
    # Both floors follow the dropped terminal so a late frame of the finished
    # turn cannot resurrect it.
    assert session._last_turn_end_seq == 3
    assert session._last_completed_turn_gen == 1


@pytest.mark.asyncio
async def test_attach_keeps_prefix_that_ends_on_a_terminal() -> None:
    """No successor follows the terminal — replay behavior is unchanged."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    client = _QueueClient(
        [
            {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1", "seq": 1},
            {
                "type": "event",
                "loop_id": "L1",
                "turn_id": "L1:1",
                "seq": 2,
                "namespace": [],
                "mode": "messages",
                "data": {"type": "ai", "content": "only"},
            },
            {"type": "status", "state": "idle", "loop_id": "L1", "turn_id": "L1:1", "seq": 3},
            None,
        ]
    )
    session._client = client  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks(idle_timeout_s=5.0)]

    assert chunks == [((), "messages", {"type": "ai", "content": "only"})]
    assert session.last_turn_end_state == "idle"


@pytest.mark.asyncio
async def test_attach_keeps_prefix_when_every_queued_turn_finished() -> None:
    """No live successor is queued — the finished turns still replay."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    client = _QueueClient(
        [
            {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1", "seq": 1},
            {
                "type": "event",
                "loop_id": "L1",
                "turn_id": "L1:1",
                "seq": 2,
                "namespace": [],
                "mode": "messages",
                "data": {"type": "ai", "content": "old"},
            },
            {"type": "status", "state": "idle", "loop_id": "L1", "turn_id": "L1:1", "seq": 3},
            {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:2", "seq": 4},
            {
                "type": "event",
                "loop_id": "L1",
                "turn_id": "L1:2",
                "seq": 5,
                "namespace": [],
                "mode": "messages",
                "data": {"type": "ai", "content": "new"},
            },
            {"type": "status", "state": "idle", "loop_id": "L1", "turn_id": "L1:2", "seq": 6},
            None,
        ]
    )
    session._client = client  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks(idle_timeout_s=5.0)]

    assert chunks == [
        ((), "messages", {"type": "ai", "content": "old"}),
        ((), "messages", {"type": "ai", "content": "new"}),
    ]
    assert session.last_turn_end_state == "idle"


@pytest.mark.asyncio
async def test_attach_keeps_prefix_without_terminal() -> None:
    """A live prefix has nothing to prune."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    client = _QueueClient(
        [
            {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1", "seq": 1},
            {
                "type": "event",
                "loop_id": "L1",
                "turn_id": "L1:1",
                "seq": 2,
                "namespace": [],
                "mode": "messages",
                "data": {"type": "ai", "content": "live"},
            },
            None,
        ]
    )
    session._client = client  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks(idle_timeout_s=5.0)]

    assert chunks == [((), "messages", {"type": "ai", "content": "live"})]


@pytest.mark.asyncio
async def test_non_attach_read_never_drains_the_inbound_queue() -> None:
    """Pruning is attach-only; a normal turn read must not touch the queue."""
    session = DaemonSession("ws://127.0.0.1:9", post_idle_drain_deadline=0.0)
    session._loop_id = "L1"

    client = _QueueClient(
        [
            {"type": "status", "state": "running", "loop_id": "L1", "turn_id": "L1:1", "seq": 1},
            {
                "type": "event",
                "loop_id": "L1",
                "turn_id": "L1:1",
                "seq": 2,
                "namespace": [],
                "mode": "messages",
                "data": {"type": "ai", "content": "sent"},
            },
            {"type": "status", "state": "idle", "loop_id": "L1", "turn_id": "L1:1", "seq": 3},
            None,
        ]
    )

    def _fail_drain() -> list[dict[str, Any] | None]:
        raise AssertionError("non-attach read must not drain the inbound queue")

    client.drain_inbound_nowait = _fail_drain  # type: ignore[method-assign]
    session._client = client  # type: ignore[assignment]

    chunks = [c async for c in session.iter_turn_chunks()]

    assert chunks == [((), "messages", {"type": "ai", "content": "sent"})]
