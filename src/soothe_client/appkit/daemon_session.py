"""Dual-socket daemon loop session with turn streaming.

Owns a subscribed stream WebSocket plus an RPC sidecar so metadata calls do not
starve loop events. `iter_turn_chunks` handles idle timeout, post-idle drain,
loop scoping, and connection-loss detection.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from types import SimpleNamespace
from typing import Any

from soothe_client.appkit.chunk_filter import should_drop_stream_chunk_early
from soothe_client.appkit.events import unwrap_next
from soothe_client.appkit.observability import TurnEventStats
from soothe_client.session import bootstrap_loop_session, connect_websocket_with_retries
from soothe_client.stream_terminal import (
    STREAM_END,
    is_stream_end_cancel_reason,
    is_turn_end_custom_data,
    is_turn_progress_chunk,
    is_turn_terminal_frame,
    stale_pending_frame_label,
)
from soothe_client.turn_boundary import (
    frame_seq,
    frame_turn_id,
    is_status_terminal_allowed,
    is_turn_terminal_allowed,
    parse_turn_generation,
    should_bind_running_turn,
    turn_ids_match,
)
from soothe_client.websocket import WebSocketClient

logger = logging.getLogger(__name__)

DEFAULT_POST_IDLE_DRAIN_S = 0.5
_RPC_HANDSHAKE_TIMEOUT_S = 20.0

EarlyDropFn = Callable[[tuple[Any, ...], str, Any], bool]
StatsFactory = Callable[[], Any]
StreamDeliveryResolver = Callable[[], str]


class DaemonSession:
    """One conversation with a daemon loop: connect, send turns, stream chunks.

    Owns a subscribed stream WebSocket plus an RPC sidecar so metadata calls
    do not starve loop events. Typical usage::

        session = DaemonSession("ws://127.0.0.1:8765")
        await session.connect()
        await session.send_turn("Hello")
        async for _ns, mode, data in session.iter_turn_chunks():
            ...
        await session.close()
    """

    def __init__(
        self,
        ws_url: str,
        *,
        workspace: str | None = None,
        stream_delivery: str | StreamDeliveryResolver = "adaptive",
        post_idle_drain_deadline: float = DEFAULT_POST_IDLE_DRAIN_S,
        early_drop_fn: EarlyDropFn | None = None,
        stats_factory: StatsFactory | None = None,
    ) -> None:
        self._ws_url = ws_url
        self._workspace = workspace
        self._stream_delivery = stream_delivery
        self._client = WebSocketClient(url=ws_url)
        self._rpc_client = WebSocketClient(url=ws_url)
        self._loop_id: str | None = None
        self._read_lock = asyncio.Lock()
        self._rpc_lock = asyncio.Lock()
        self._rpc_connected = False
        self._streaming = False
        self._post_idle_drain_deadline = post_idle_drain_deadline
        self._closed = False
        self._early_drop_fn = early_drop_fn or should_drop_stream_chunk_early
        self._stats_factory = stats_factory or TurnEventStats
        self.turn_event_stats = self._stats_factory()
        self.last_turn_end_state: str | None = None
        self.last_turn_cancellation_seen: bool = False
        self.last_turn_error_message: str | None = None
        self.last_turn_stream_end_reason: str | None = None
        # Last completed turn's seq floor (drop stale prior-turn frames).
        # Scoped to the current peer seq namespace: reset on reconnect / loop
        # change — daemon seq is per-process and restarts after daemon restart.
        self._last_turn_end_seq: int = 0
        # IG-DAEM-004 stream-resume cursor: highest outbound frame seq seen per
        # loop. Survives reconnects within one daemon lifetime (the daemon seq
        # namespace is continuous); reset on loop change and daemon restart.
        self._stream_seq_by_loop: dict[str, int] = {}
        # Last accepted terminal's turn generation (refuse leftover prior-gen
        # status=running binds when expected_turn_id is still unset).
        self._last_completed_turn_gen: int = 0
        self._expected_turn_id: str | None = None
        # Set by post-idle drain when a successor status=running is re-queued.
        self._drain_saw_successor_running: bool = False

    def _reset_turn_seq_floor(self) -> None:
        """Clear seq/turn filters when the peer seq namespace may have restarted."""
        self._last_turn_end_seq = 0
        self._last_completed_turn_gen = 0
        self._expected_turn_id = None

    # -- IG-DAEM-004 stream-resume cursor -------------------------------------

    def _ensure_stream_seq_attrs(self) -> None:
        """Initialize stream-cursor attrs for partially constructed sessions (tests)."""
        if not hasattr(self, "_stream_seq_by_loop"):
            self._stream_seq_by_loop = {}

    def _note_stream_seq(self, loop_id: str, seq: int) -> None:
        """Track the highest outbound seq seen for `loop_id` (stream_resume cursor)."""
        self._ensure_stream_seq_attrs()
        lid = str(loop_id or "").strip()
        if not lid or seq <= self._stream_seq_by_loop.get(lid, 0):
            return
        self._stream_seq_by_loop[lid] = seq
        # Bound the per-loop cursor map (LRU by update order).
        while len(self._stream_seq_by_loop) > 32:
            oldest = next(iter(self._stream_seq_by_loop))
            self._stream_seq_by_loop.pop(oldest, None)

    def last_stream_seq(self, loop_id: str) -> int:
        """Return the resume cursor for `loop_id` (0 = nothing seen)."""
        self._ensure_stream_seq_attrs()
        return self._stream_seq_by_loop.get(str(loop_id or "").strip(), 0)

    def reset_stream_seq_tracking(self, loop_id: str | None = None) -> None:
        """Reset resume cursors after a daemon restart rewinds the seq namespace.

        Resets all loops when `loop_id` is None, otherwise just that loop.
        """
        self._ensure_stream_seq_attrs()
        if loop_id is None:
            self._stream_seq_by_loop.clear()
        else:
            self._stream_seq_by_loop.pop(str(loop_id).strip(), None)

    def _note_completed_turn_gen(self, turn_id: str | None) -> None:
        """Raise the completed-generation floor after an accepted terminal."""
        floor = int(getattr(self, "_last_completed_turn_gen", 0) or 0)
        gen = parse_turn_generation(turn_id)
        if gen is not None and gen > floor:
            self._last_completed_turn_gen = gen

    def _ensure_turn_floor_attrs(self) -> None:
        """Initialize turn-floor attrs for partially constructed sessions (tests)."""
        if not hasattr(self, "_last_completed_turn_gen"):
            self._last_completed_turn_gen = 0
        if not hasattr(self, "_last_turn_end_seq"):
            self._last_turn_end_seq = 0
        if not hasattr(self, "_drain_saw_successor_running"):
            self._drain_saw_successor_running = False
        if not hasattr(self, "_expected_turn_id"):
            self._expected_turn_id = None

    @property
    def client(self) -> WebSocketClient:
        """Subscribed stream WebSocket (loop events)."""
        return self._client

    @property
    def rpc_client(self) -> WebSocketClient:
        """RPC sidecar WebSocket (metadata calls)."""
        return self._rpc_client

    @property
    def loop_id(self) -> str | None:
        """Active StrangeLoop id for this WebSocket session."""
        return self._loop_id

    def _resolve_stream_delivery_mode(self) -> str:
        delivery = getattr(self, "_stream_delivery", "adaptive")
        if callable(delivery):
            return str(delivery() or "adaptive")
        return str(delivery or "adaptive")

    def _should_drop(self, namespace: tuple[Any, ...], mode: str, data: Any) -> bool:
        drop_fn = getattr(self, "_early_drop_fn", None) or should_drop_stream_chunk_early
        return bool(drop_fn(namespace, mode, data))

    def _new_turn_stats(self) -> Any:
        factory = getattr(self, "_stats_factory", None) or TurnEventStats
        return factory()

    @property
    def _drain_deadline(self) -> float:
        return float(
            getattr(self, "_post_idle_drain_deadline", DEFAULT_POST_IDLE_DRAIN_S)
            or DEFAULT_POST_IDLE_DRAIN_S
        )

    async def connect(self, *, resume_loop_id: str | None = None) -> dict[str, Any]:
        """Open the stream socket and bootstrap (or resume) a loop session.

        Returns:
            Status event from the daemon (includes `loop_id` on success).
        """
        await connect_websocket_with_retries(self._client)
        return await self._bootstrap_loop(resume_loop_id=resume_loop_id)

    async def _bootstrap_loop(self, *, resume_loop_id: str | None = None) -> dict[str, Any]:
        prev_loop_id = self._loop_id
        status_event = await bootstrap_loop_session(
            self._client,
            resume_loop_id=resume_loop_id,
            stream_delivery=self._resolve_stream_delivery_mode(),
            workspace=getattr(self, "_workspace", None),
        )
        if status_event.get("type") == "error":
            raise RuntimeError(str(status_event.get("message", "daemon bootstrap failed")))
        self._loop_id = status_event.get("loop_id")
        # New/changed loop has an independent seq counter on the daemon.
        if prev_loop_id != self._loop_id:
            self._reset_turn_seq_floor()
        return status_event

    async def new_loop(self) -> dict[str, Any]:
        """Start a new StrangeLoop conversation."""
        return await self._bootstrap_loop(resume_loop_id=None)

    async def switch_loop(self, loop_id: str) -> dict[str, Any]:
        """Subscribe to an existing loop (re-bootstrap on the same connection)."""
        return await self._bootstrap_loop(resume_loop_id=loop_id)

    async def ensure_connected(self) -> None:
        """Reconnect and re-subscribe when the stream WebSocket died."""
        from soothe_client.errors import StaleLoopError

        is_disconn = getattr(self._client, "is_disconnected", None)
        disconnected = bool(is_disconn()) if callable(is_disconn) else False
        if self._client.is_connection_alive() and not disconnected:
            return

        resume_loop_id = self._loop_id
        logger.info(
            "Daemon WebSocket closed; reconnecting%s",
            f" to loop {resume_loop_id[:8]}..." if resume_loop_id else "",
        )
        if self._rpc_connected:
            await self._rpc_client.close()
            self._rpc_connected = False

        reconnect = getattr(self._client, "reconnect", None)
        if callable(reconnect):
            await reconnect()
        else:
            await self._client.close()
            await connect_websocket_with_retries(self._client)

        # Peer seq is process-local; daemon restart restarts counters at 1 while
        # this session may still hold a high floor from before the disconnect.
        self._reset_turn_seq_floor()

        if resume_loop_id:
            reattach = getattr(self._client, "reattach_and_probe", None)
            if callable(reattach):
                try:
                    await reattach(
                        resume_loop_id,
                        stream_delivery=self._resolve_stream_delivery_mode(),
                    )
                    self._loop_id = resume_loop_id
                    return
                except StaleLoopError:
                    logger.warning(
                        "Loop %s stale after reattach; bootstrapping fresh session",
                        resume_loop_id[:16],
                        exc_info=True,
                    )
                    resume_loop_id = None

        await self._bootstrap_loop(resume_loop_id=resume_loop_id)

    async def close(self, *, handshake_timeout: float = 2.0) -> None:
        """Close stream and RPC sockets. Safe to call more than once."""
        if self._closed:
            return
        self._closed = True
        await asyncio.gather(
            self._client.close(handshake_timeout=handshake_timeout),
            self._rpc_client.close(handshake_timeout=handshake_timeout),
            return_exceptions=True,
        )
        self._rpc_connected = False

    async def detach(self) -> None:
        """Notify the daemon that this client is leaving (`disconnect`)."""
        if not self._client.is_connected:
            logger.debug("Skipping detach — connection already closed")
            return
        try:
            await self._client.notify("disconnect", {})
        except ConnectionError:
            logger.debug("Daemon connection closed before detach")

    async def send_turn(
        self,
        text: str,
        *,
        preferred_subagent: str | None = None,
        model: str | None = None,
        model_params: dict[str, Any] | None = None,
        router_profile: str | None = None,
        attachments: list[dict[str, str]] | None = None,
        clarification_mode: str | None = None,
        interaction_mode: str | None = None,
        clarification_answer: bool = False,
        clarification_answers: list[str] | None = None,
        intent_hint: str | None = None,
        autopilot_rail_id: str | None = None,
    ) -> None:
        """Send a user message on the active loop (start of a turn).

        Call `iter_turn_chunks` afterward to consume the streamed reply.
        """
        if not self._loop_id:
            raise RuntimeError("No active loop session")
        await self._client.send_input(
            self._loop_id,
            text,
            preferred_subagent=preferred_subagent,
            model=model,
            model_params=model_params,
            router_profile=router_profile,
            attachments=attachments,
            clarification_mode=clarification_mode,
            interaction_mode=interaction_mode,
            clarification_answer=clarification_answer,
            clarification_answers=clarification_answers,
            intent_hint=intent_hint,
            autopilot_rail_id=autopilot_rail_id,
        )

    async def cancel_remote_query(self) -> None:
        """Ask the daemon to cancel via slash `/cancel` (CLI wire path)."""
        await self._client.notify("slash_command", {"cmd": "/cancel"})

    async def cancel_active_turn(self) -> None:
        """Cancel the in-flight query on the active loop."""
        await self.cancel_remote_query()

    async def _drain_stream_events_after_idle(
        self,
        *,
        expected_loop_id: str | None,
    ) -> AsyncIterator[tuple[tuple[Any, ...], str, Any]]:
        """Yield stream chunks that arrive just after `idle`.

        If a successor `status=running` (generation above the completed floor)
        arrives, re-queue it and set `_drain_saw_successor_running` so the
        caller can continue the reader instead of ending the turn.
        """
        self._drain_saw_successor_running = False
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._drain_deadline
        exp = expected_loop_id
        while loop.time() < deadline:
            try:
                event = await asyncio.wait_for(self._client.read_event(), timeout=0.25)
            except TimeoutError:
                break
            if not event:
                break
            raw_event = event
            event_type = event.get("type", "")
            if event_type == "next":
                event = unwrap_next(event) or event
                event_type = event.get("type", "")
            event_loop_id = event.get("loop_id")
            if exp and isinstance(event_loop_id, str) and event_loop_id and event_loop_id != exp:
                continue
            if event_type == "error":
                err_obj = event.get("error") or {}
                err_msg = str(err_obj.get("message") or event.get("message") or "daemon error")
                raise RuntimeError(err_msg)
            ev_seq = frame_seq(event)
            if ev_seq is not None:
                # IG-DAEM-004: drain-consumed frames (event and status alike)
                # advance the resume cursor.
                self._note_stream_seq(exp or "", ev_seq)
            if event_type == "status":
                loop_ev = event.get("loop_id")
                if isinstance(loop_ev, str) and loop_ev:
                    self._loop_id = loop_ev
                    exp = loop_ev
                state = str(event.get("state") or "").strip().lower()
                if state == "running":
                    status_turn = frame_turn_id(event)
                    new_gen = parse_turn_generation(status_turn)
                    if new_gen is not None and new_gen > int(
                        getattr(self, "_last_completed_turn_gen", 0) or 0
                    ):
                        push = getattr(self._client, "push_pending_event_front", None)
                        if callable(push):
                            push(raw_event)
                        else:
                            # Fallback: put unwrapped event if client lacks helper.
                            self._client._pending_events.appendleft(event)  # noqa: SLF001
                        self._drain_saw_successor_running = True
                        return
                continue
            if event_type != "event":
                continue
            data = event.get("data")
            namespace = tuple(event.get("namespace", []) or [])
            mode = str(event.get("mode", ""))
            if self._should_drop(namespace, mode, data):
                self.turn_event_stats.filtered_early += 1
                continue
            self.turn_event_stats.post_idle_drained += 1
            yield (namespace, mode, data)
            if mode == "updates" and isinstance(data, dict) and "__interrupt__" in data:
                continue

    async def list_loops(self, *, limit: int = 20) -> dict[str, Any]:
        """Return `loop_list` via the RPC sidecar."""
        async with self._rpc_lock:
            await self._ensure_rpc_connected()
            return await self._rpc_client.request("loop_list", {"limit": limit}, timeout=15.0)

    async def fetch_daemon_info(self) -> dict[str, Any] | None:
        """Fetch daemon identity for restart detection (IG-DAEM-004).

        Returns None when the RPC fails (older daemon without the method) so
        callers treat the epoch as unknown rather than as a restart.
        """
        async with self._rpc_lock:
            try:
                await self._ensure_rpc_connected()
                return await self._rpc_client.request("daemon_info", {}, timeout=5.0)
            except Exception:
                logger.debug("daemon_info RPC failed", exc_info=True)
                return None

    async def resume_stream(self, loop_id: str, last_seq: int) -> dict[str, Any] | None:
        """Replay buffered stream frames after `last_seq` (IG-DAEM-004 follow-up).

        Returns the `stream_resume` result (`frames`, `gap`, `oldest_seq`,
        `newest_seq`), or None when the RPC fails (older daemon) so callers
        fall back to the card-ledger reattach replay.
        """
        lid = str(loop_id or "").strip()
        if not lid or last_seq < 0:
            return None
        async with self._rpc_lock:
            try:
                await self._ensure_rpc_connected()
                return await self._rpc_client.request(
                    "stream_resume",
                    {"loop_id": lid, "last_seq": int(last_seq)},
                    timeout=10.0,
                )
            except Exception:
                logger.debug("stream_resume RPC failed", exc_info=True)
                return None

    def _prune_stale_attach_frames(self, loop_id: str) -> int:
        """Drop queued frames of already-finished turns before an attach-only read.

        An attach-only reader exists to observe a daemon-owned successor turn
        (follow-on confirm, plan-approve handoff). When nobody was reading, the
        frames of an already-terminated turn are still queued: replaying them
        would bind the reader to the finished generation and let that turn's
        terminal end the attach before the successor streams.

        Frames are dropped through the last terminal only when something
        follows it — a prefix that ends on a terminal has no successor to
        protect and keeps today's replay behavior.

        Returns:
            Number of dropped frames.
        """
        drain = getattr(self._client, "drain_inbound_nowait", None)
        requeue = getattr(self._client, "extend_pending_events", None)
        if not callable(drain) or not callable(requeue):
            return 0
        frames = drain()
        if not frames:
            return 0

        last_terminal = -1
        for index, frame in enumerate(frames):
            if is_turn_terminal_frame(frame):
                last_terminal = index
        # A trailing EOF sentinel (`None`) is not a successor frame: a prefix
        # that ends on a terminal has nothing newer to protect.
        has_successor = last_terminal >= 0 and any(
            isinstance(frame, dict) for frame in frames[last_terminal + 1 :]
        )
        if not has_successor:
            requeue(frames)
            return 0

        dropped = frames[: last_terminal + 1]
        kept: list[dict[str, Any] | None] = frames[last_terminal + 1 :]
        # Peel stale control leftovers queued behind the terminal (stray error
        # replies, handshake / card-replay frames) so they cannot poison the
        # successor read.
        kept = [
            frame
            for frame in kept
            if not isinstance(frame, dict) or stale_pending_frame_label(frame) is None
        ]
        # Defensive generation floor: a late frame of the finished turn must not
        # bind the reader now that its terminal is gone.
        newest_gen = max(
            (
                parse_turn_generation(frame_turn_id(frame)) or 0
                for frame in kept
                if isinstance(frame, dict)
            ),
            default=0,
        )
        if newest_gen > 0:
            kept = [
                frame
                for frame in kept
                if not isinstance(frame, dict)
                or (parse_turn_generation(frame_turn_id(frame)) or newest_gen) >= newest_gen
            ]
        requeue(kept)

        # Keep the resume cursor and both turn floors aligned with what the
        # daemon already sent, so a late frame of the finished turn (or a
        # stream_resume replay) cannot resurrect it.
        for frame in dropped:
            if not isinstance(frame, dict):
                continue
            seq = frame_seq(frame)
            if seq is not None:
                self._note_stream_seq(loop_id, seq)
        terminal = frames[last_terminal]
        if isinstance(terminal, dict):
            terminal_seq = frame_seq(terminal)
            if terminal_seq is not None:
                self._last_turn_end_seq = max(
                    int(getattr(self, "_last_turn_end_seq", 0) or 0), terminal_seq
                )
            terminal_gen = parse_turn_generation(frame_turn_id(terminal))
            if terminal_gen is not None:
                self._last_completed_turn_gen = max(
                    int(getattr(self, "_last_completed_turn_gen", 0) or 0), terminal_gen
                )

        dropped_count = len(frames) - len(kept)
        logger.debug(
            "Attach prune: dropped %d finished-turn frame(s) through terminal at %d "
            "(loop=%s, kept=%d)",
            dropped_count,
            last_terminal,
            (loop_id or "?")[:16],
            len(kept),
        )
        return dropped_count

    async def iter_turn_chunks(
        self,
        *,
        max_wait_s: float | None = None,
        idle_timeout_s: float | None = None,
    ) -> AsyncIterator[tuple[tuple[Any, ...], str, Any]]:
        """Yield `(namespace, mode, data)` stream chunks until the turn ends.

        Handles idle timeout, post-idle drain, and turn boundary filtering.
        Call after `send_turn`.

        Args:
            max_wait_s: Optional absolute deadline for the whole turn.
            idle_timeout_s: Optional cap on how long to wait for the first
                progress event before raising `TimeoutError`.
        """
        self._ensure_turn_floor_attrs()
        self.turn_event_stats = self._new_turn_stats()
        self.last_turn_end_state = None
        self.last_turn_cancellation_seen = False
        self.last_turn_error_message = None
        self.last_turn_stream_end_reason = None
        inbound_dropped_baseline = getattr(self._client, "inbound_dropped", 0)
        query_started = False
        expected_loop_id = self._loop_id
        # Bind turn_id only after this turn's status=running (do not reuse prior).
        self._expected_turn_id = None
        expected_turn_id: str | None = None
        turn_progress_seen = False
        last_end_seq = int(getattr(self, "_last_turn_end_seq", 0) or 0)
        self._last_turn_end_seq = last_end_seq
        self._streaming = True
        turn_read_started = time.monotonic()
        first_event_logged = False
        progress_seen = False
        # Wall-clock of the last *real* progress (a yielded chunk). A stale
        # `status=running` frame sets `progress_seen` but yields nothing;
        # for the attach-only idle timeout we need a signal that advances when
        # the daemon actually streams content, not when it merely re-announces
        # a (possibly stale) running status.
        last_real_progress_at = turn_read_started
        absolute_deadline = (
            time.monotonic() + max_wait_s if max_wait_s is not None and max_wait_s > 0 else None
        )
        peel = getattr(self._client, "peel_stale_pending_control_events", None)
        stale_pending = peel() if callable(peel) else []
        if stale_pending:
            logger.debug(
                "Peeled %d stale pending control frame(s) before turn (loop=%s): %s",
                len(stale_pending),
                (expected_loop_id or "?")[:16],
                ", ".join(stale_pending[:8]),
            )
        async with self._read_lock:
            if idle_timeout_s is not None:
                # Attach-only: skip the queued frames of turns that already
                # terminated so an old terminal cannot end (or bind) the
                # successor turn this reader exists to observe.
                self._prune_stale_attach_frames(expected_loop_id or "")
                last_end_seq = int(getattr(self, "_last_turn_end_seq", 0) or 0)
            try:
                while True:
                    if absolute_deadline is not None and time.monotonic() >= absolute_deadline:
                        raise TimeoutError(
                            f"Turn timed out after {max_wait_s:.0f}s "
                            f"(loop={expected_loop_id or '?'})"
                        )
                    if not progress_seen:
                        elapsed = time.monotonic() - turn_read_started
                        if elapsed > 30.0:
                            logger.warning(
                                "No daemon stream progress after %.0fs (loop=%s, "
                                "query_started=%s); check daemon sender / WebSocket reader",
                                elapsed,
                                (expected_loop_id or "?")[:16],
                                query_started,
                            )
                            turn_read_started = time.monotonic()
                    # Attach-only idle timeout: even after a stale
                    # `status=running` sets `progress_seen`, no real content
                    # may ever arrive (the runner already exited). Bound the wait
                    # for the first yielded chunk so the TUI falls back instead
                    # of spinning the thinking row for minutes.
                    if (
                        idle_timeout_s is not None
                        and idle_timeout_s > 0
                        and time.monotonic() - last_real_progress_at > idle_timeout_s
                    ):
                        raise TimeoutError(
                            f"No daemon stream progress within {idle_timeout_s:.0f}s "
                            f"attach window (loop={expected_loop_id or '?'})"
                        )
                    event = await self._client.read_event()
                    if event and not first_event_logged:
                        first_event_logged = True
                        logger.debug(
                            "First daemon event on turn: type=%s loop_id=%s turn_id=%s",
                            event.get("type"),
                            event.get("loop_id"),
                            frame_turn_id(event),
                        )
                    if not event:
                        if query_started and not self._client.is_connection_alive():
                            self.last_turn_end_state = "connection_lost"
                            raise ConnectionError("Daemon connection lost")
                        break

                    event_type = event.get("type", "")
                    if event_type == "next":
                        event = unwrap_next(event) or event
                        event_type = event.get("type", "")

                    event_loop_id = event.get("loop_id")
                    if (
                        expected_loop_id
                        and isinstance(event_loop_id, str)
                        and event_loop_id
                        and event_loop_id != expected_loop_id
                    ):
                        continue

                    # IG-616 phase 5: drop frames at or before prior turn end seq.
                    ev_seq = frame_seq(event)
                    if ev_seq is not None:
                        # IG-DAEM-004: advance the stream-resume cursor for
                        # every accepted frame (not just turn terminals) so a
                        # reconnect can replay exactly what was missed.
                        self._note_stream_seq(expected_loop_id or "", ev_seq)
                        if last_end_seq > 0 and ev_seq <= last_end_seq:
                            continue

                    # Once bound, drop absent/mismatched turn_id on event/status
                    # (except status=running, which may rebind to a newer gen;
                    # pre-admit early running can omit turn_id). Idle/stopped
                    # fall through to their gates (cancel idle may omit turn_id).
                    ev_turn_id = frame_turn_id(event)
                    status_state = str(event.get("state") or "") if event_type == "status" else ""
                    is_running_status = status_state == "running"
                    is_terminal_status = status_state in {"idle", "stopped"}
                    if (
                        expected_turn_id
                        and event_type in {"event", "status"}
                        and not is_running_status
                        and not is_terminal_status
                        and not turn_ids_match(expected_turn_id, ev_turn_id)
                    ):
                        logger.debug(
                            "Ignoring unbound/mismatched turn_id frame type=%s got=%s expected=%s",
                            event_type,
                            (ev_turn_id or "<absent>")[-24:],
                            expected_turn_id[-24:],
                        )
                        continue
                    if (
                        expected_turn_id
                        and is_terminal_status
                        and ev_turn_id
                        and not turn_ids_match(expected_turn_id, ev_turn_id)
                    ):
                        logger.debug(
                            "Ignoring mismatched terminal status=%s got=%s expected=%s",
                            status_state,
                            ev_turn_id[-24:],
                            expected_turn_id[-24:],
                        )
                        continue

                    if event_type == "error":
                        err_obj = event.get("error") or {}
                        err_msg = str(
                            err_obj.get("message") or event.get("message") or "daemon error"
                        )
                        raise RuntimeError(err_msg)

                    if event_type == "status":
                        loop_ev = event.get("loop_id")
                        if isinstance(loop_ev, str) and loop_ev:
                            self._loop_id = loop_ev
                            expected_loop_id = loop_ev
                        state = event.get("state", "")
                        if state == "running":
                            status_turn = frame_turn_id(event)
                            # Bind only from running frames that carry turn_id.
                            # Pre-admit early running omits turn_id and must not
                            # unlock terminals or poison the expected id.
                            if status_turn:
                                completed_gen = int(
                                    getattr(self, "_last_completed_turn_gen", 0) or 0
                                )
                                if not should_bind_running_turn(
                                    status_turn=status_turn,
                                    expected_turn_id=expected_turn_id,
                                    last_completed_turn_gen=completed_gen,
                                ):
                                    logger.debug(
                                        "Ignoring stale/older status=running "
                                        "(loop=%s turn=%s expected=%s completed_gen=%s)",
                                        (expected_loop_id or "?")[:16],
                                        status_turn[-24:],
                                        (expected_turn_id or "<none>")[-24:],
                                        completed_gen,
                                    )
                                    continue
                                if expected_turn_id and status_turn != expected_turn_id:
                                    # Successor turn admitted while this reader
                                    # still held a stale/early binding.
                                    turn_progress_seen = False
                                expected_turn_id = status_turn
                                self._expected_turn_id = status_turn
                                query_started = True
                                progress_seen = True
                            else:
                                # Pre-admit early running: query start, no bind.
                                query_started = True
                                progress_seen = True
                        elif query_started and state in {"stopped", "idle"}:
                            status_turn = frame_turn_id(event)
                            if not is_status_terminal_allowed(
                                expected_turn_id=expected_turn_id,
                                frame_turn_id=status_turn,
                                query_started=query_started,
                                turn_progress_seen=turn_progress_seen,
                                cancellation_seen=self.last_turn_cancellation_seen,
                            ):
                                logger.debug(
                                    "Ignoring premature %s "
                                    "(loop=%s bound=%s status_turn=%s progress=%s)",
                                    state,
                                    (expected_loop_id or "?")[:16],
                                    bool(expected_turn_id),
                                    (status_turn or "<absent>")[-24:],
                                    turn_progress_seen,
                                )
                                continue
                            self.last_turn_end_state = state
                            if ev_seq is not None:
                                self._last_turn_end_seq = max(self._last_turn_end_seq, ev_seq)
                            self._note_completed_turn_gen(expected_turn_id)
                            async for chunk in self._drain_stream_events_after_idle(
                                expected_loop_id=expected_loop_id,
                            ):
                                yield chunk
                            if self._drain_saw_successor_running:
                                # Successor turn already re-queued; continue reading.
                                turn_progress_seen = False
                                expected_turn_id = None
                                self._expected_turn_id = None
                                continue
                            break
                        continue

                    if event_type == "command_response":
                        content = str(event.get("content", ""))
                        if "Cancellation requested" in content:
                            self.last_turn_cancellation_seen = True
                        continue

                    if event_type != "event":
                        continue

                    data = event.get("data")
                    namespace = tuple(event.get("namespace", []) or [])
                    mode = str(event.get("mode", ""))
                    if self._should_drop(namespace, mode, data):
                        self.turn_event_stats.filtered_early += 1
                        continue

                    # Strict turn_id match: absent ids never unlock turn-end.
                    if mode == "custom" and is_turn_end_custom_data(data):
                        data_turn = (
                            frame_turn_id(data if isinstance(data, dict) else None) or ev_turn_id
                        )
                        turn_ok = is_turn_terminal_allowed(
                            expected_turn_id=expected_turn_id,
                            frame_turn_id=data_turn,
                            query_started=query_started,
                            turn_progress_seen=turn_progress_seen,
                        )
                        if not turn_ok:
                            logger.debug(
                                "Ignoring premature turn-end frame %s "
                                "(loop=%s query_started=%s progress=%s "
                                "bound=%s data_turn=%s)",
                                str(data.get("type", "")).strip()
                                if isinstance(data, dict)
                                else "?",
                                (expected_loop_id or "?")[:16],
                                query_started,
                                turn_progress_seen,
                                bool(expected_turn_id),
                                (data_turn or "<absent>")[-24:],
                            )
                            continue

                    progress_seen = True
                    last_real_progress_at = time.monotonic()
                    if is_turn_progress_chunk(mode, data):
                        turn_progress_seen = True
                    yield (namespace, mode, data)
                    if mode == "custom" and is_turn_end_custom_data(data):
                        custom_type = str(data.get("type", "")).strip()
                        if custom_type == STREAM_END:
                            reason = str(data.get("reason") or "").strip().lower()
                            self.last_turn_stream_end_reason = reason or None
                            if is_stream_end_cancel_reason(reason):
                                self.last_turn_cancellation_seen = True
                            self.last_turn_end_state = "stream_end"
                        else:
                            self.last_turn_end_state = "completed"
                        if ev_seq is not None:
                            self._last_turn_end_seq = max(self._last_turn_end_seq, ev_seq)
                        self._note_completed_turn_gen(expected_turn_id)
                        async for chunk in self._drain_stream_events_after_idle(
                            expected_loop_id=expected_loop_id,
                        ):
                            yield chunk
                        if self._drain_saw_successor_running:
                            turn_progress_seen = False
                            expected_turn_id = None
                            self._expected_turn_id = None
                            continue
                        break
                    if mode == "updates" and isinstance(data, dict) and "__interrupt__" in data:
                        continue
            except Exception as exc:
                self.last_turn_error_message = str(exc)
                raise
            finally:
                self._streaming = False
                self.turn_event_stats.inbound_dropped = max(
                    0,
                    getattr(self._client, "inbound_dropped", 0) - inbound_dropped_baseline,
                )

    async def list_skills(self) -> list[dict[str, Any]]:
        """Return skill rows from the daemon catalog."""
        async with self._rpc_lock:
            await self._ensure_rpc_connected()
            response = await self._rpc_client.list_skills(workspace=self._workspace, timeout=15.0)
        skills = response.get("skills", [])
        if not isinstance(skills, list):
            return []
        return [s for s in skills if isinstance(s, dict)]

    async def list_models(self) -> dict[str, Any]:
        """Return daemon `models_list` result."""
        async with self._rpc_lock:
            await self._ensure_rpc_connected()
            return await self._rpc_client.list_models(timeout=15.0)

    async def get_mcp_status(self) -> dict[str, Any]:
        """Return daemon `mcp_status` result."""
        async with self._rpc_lock:
            await self._ensure_rpc_connected()
            return await self._rpc_client.get_mcp_status(timeout=15.0)

    async def invoke_skill(
        self,
        skill: str,
        args: str = "",
        *,
        clarification_mode: str | None = None,
        interaction_mode: str | None = None,
    ) -> dict[str, Any]:
        """Invoke a skill on the **stream** socket (required for turn enqueue)."""
        async with self._read_lock:
            return await self._client.invoke_skill(
                skill,
                args,
                timeout=120.0,
                clarification_mode=clarification_mode,
                interaction_mode=interaction_mode,
            )

    async def set_clarification_mode(
        self,
        mode: str,
        *,
        interaction_mode: str | None = None,
    ) -> bool:
        """Hot-swap the agent mode on the running goal.

        Returns `True` on a live goal, `False` when none is running.
        """
        if not self._loop_id:
            return False
        params: dict[str, Any] = {"loop_id": self._loop_id, "mode": mode}
        if interaction_mode is not None:
            params["interaction_mode"] = interaction_mode
        async with self._rpc_lock:
            await self._ensure_rpc_connected()
            result = await self._rpc_client.request(
                "loop_set_clarification_mode",
                params,
                timeout=5.0,
            )
        return bool(result.get("applied", False))

    async def _ensure_rpc_connected(self) -> None:
        if self._rpc_connected:
            return
        await connect_websocket_with_retries(self._rpc_client)
        await self._rpc_client.request_connection_init()
        await self._rpc_client.wait_for_connection_ack(ack_timeout_s=_RPC_HANDSHAKE_TIMEOUT_S)
        self._rpc_connected = True

    async def send_follow_on_confirm(self, follow_on_id: str, *, as_mode: str = "agent") -> None:
        """Confirm the parked goal follow-on handoff on the active loop.

        The daemon enqueues the continuation goal turn (agent mode, or plan
        mode when ``as_mode="plan"``).
        """
        if not self._loop_id:
            raise RuntimeError("No active loop session")
        await self._client.send_follow_on_confirm(self._loop_id, follow_on_id, as_mode=as_mode)

    async def send_follow_on_dismiss(self, follow_on_id: str) -> None:
        """Dismiss the parked goal follow-on handoff on the active loop."""
        if not self._loop_id:
            raise RuntimeError("No active loop session")
        await self._client.send_follow_on_dismiss(self._loop_id, follow_on_id)

    async def fetch_loop_history(self, loop_id: str) -> SimpleNamespace:
        """Fetch goal display snapshots plus live card tail."""
        lid = str(loop_id or "").strip()
        if not lid:
            return SimpleNamespace(
                goals=[],
                live_cards=[],
                live_goal_index=None,
                context_tokens=0,
                success=False,
            )

        async with self._rpc_lock:
            await self._ensure_rpc_connected()
            try:
                resp = await self._rpc_client.request(
                    "loop_history_fetch",
                    {"loop_id": lid},
                    timeout=30.0,
                )
            except Exception:
                logger.warning("loop_history_fetch failed for loop %s", lid[:16], exc_info=True)
                return SimpleNamespace(
                    goals=[],
                    live_cards=[],
                    live_goal_index=None,
                    context_tokens=0,
                    success=False,
                )

        goals_raw = resp.get("goals")
        goals = list(goals_raw) if isinstance(goals_raw, list) else []
        live_raw = resp.get("live_cards")
        live_cards = list(live_raw) if isinstance(live_raw, list) else []
        live_goal_index = resp.get("live_goal_index")
        if live_goal_index is not None and not isinstance(live_goal_index, int):
            live_goal_index = None
        context_tokens_raw = resp.get("context_tokens")
        context_tokens = (
            context_tokens_raw
            if isinstance(context_tokens_raw, int) and context_tokens_raw >= 0
            else 0
        )
        success = bool(resp.get("success", True))
        return SimpleNamespace(
            goals=goals,
            live_cards=live_cards,
            live_goal_index=live_goal_index,
            context_tokens=context_tokens,
            success=success,
        )

    async def aget_loop_state(self, loop_id: str) -> Any:
        """Load StrangeLoop state channels from the daemon."""
        lid = str(loop_id or "").strip()
        if not lid:
            return SimpleNamespace(values={})

        async with self._rpc_lock:
            await self._ensure_rpc_connected()
            try:
                resp = await self._rpc_client.request(
                    "loop_state_get",
                    {"loop_id": lid},
                    timeout=30.0,
                )
            except Exception:
                logger.warning("loop_state_get failed for loop %s", lid[:16], exc_info=True)
                return SimpleNamespace(values={})

        raw = resp.get("values")
        values: dict[str, Any] = dict(raw) if isinstance(raw, dict) else {}
        return SimpleNamespace(values=values)

    async def aupdate_loop_state(
        self,
        loop_id: str,
        values: dict[str, Any],
        *,
        timeout: float = 10.0,
        as_node: str | None = None,
    ) -> dict[str, Any]:
        """Merge partial StrangeLoop state via daemon `loop_state_update`."""
        lid = str(loop_id or "").strip()
        if not lid or not isinstance(values, dict):
            return {}

        async with self._rpc_lock:
            await self._ensure_rpc_connected()
            try:
                return await self._rpc_client.loop_state_update(
                    lid,
                    values,
                    as_node=as_node,
                    timeout=timeout,
                )
            except Exception:
                logger.warning("loop_state_update failed for loop %s", lid[:16], exc_info=True)
                return {}

    async def fetch_execution_state(self, loop_id: str) -> SimpleNamespace:
        """Fetch execution-progress snapshot (plan, step_index, iteration, status).

        Fields degrade gracefully on RPC failure so a resume gate can still proceed.
        """
        lid = str(loop_id or "").strip()
        empty = SimpleNamespace(
            plan=None,
            step_index=0,
            iteration=0,
            status=None,
            active_runner=False,
            loop_id=lid or None,
            success=False,
        )
        if not lid:
            return empty

        async with self._rpc_lock:
            await self._ensure_rpc_connected()
            try:
                resp = await self._rpc_client.request(
                    "loop_execution_state_fetch",
                    {"loop_id": lid},
                    timeout=30.0,
                )
            except Exception:
                logger.warning(
                    "loop_execution_state_fetch failed for loop %s", lid[:16], exc_info=True
                )
                return empty

        plan = resp.get("plan")
        step_index_raw = resp.get("step_index")
        step_index = step_index_raw if isinstance(step_index_raw, int) else 0
        iteration_raw = resp.get("iteration")
        iteration = iteration_raw if isinstance(iteration_raw, int) else 0
        status_raw = resp.get("status")
        status = status_raw if isinstance(status_raw, str) else None
        # `active_runner` is absent on daemons older than this field; treat
        # absence as unknown (None) so callers can fall back to status only.
        active_runner_raw = resp.get("active_runner")
        active_runner: bool | None
        if isinstance(active_runner_raw, bool):
            active_runner = active_runner_raw
        else:
            active_runner = None
        success = bool(resp.get("success", True))
        return SimpleNamespace(
            plan=plan,
            step_index=step_index,
            iteration=iteration,
            status=status,
            active_runner=active_runner,
            loop_id=resp.get("loop_id", lid),
            success=success,
        )

    async def fetch_conversation_log(
        self,
        loop_id: str,
        *,
        limit: int = 100,
        offset: int = 0,
        include_events: bool = False,
    ) -> list[dict[str, Any]]:
        """Load persisted rows for a loop (conversation + optional events)."""
        lid = str(loop_id or "").strip()
        if not lid:
            return []

        async with self._rpc_lock:
            await self._ensure_rpc_connected()
            resp = await self._rpc_client.request(
                "loop_messages",
                {
                    "loop_id": lid,
                    "limit": limit,
                    "offset": offset,
                    "include_events": include_events,
                },
                timeout=10.0,
            )

        raw = resp.get("messages")
        if not isinstance(raw, list):
            return []
        return [m for m in raw if isinstance(m, dict)]

    async def fetch_goal_completion_text(self, loop_id: str) -> str | None:
        """Return the latest persisted `goal_completion` body for a loop, if any."""
        rows = await self.fetch_conversation_log(loop_id, limit=200, include_events=False)
        for row in reversed(rows):
            if row.get("phase") != "goal_completion":
                continue
            text = row.get("text") or row.get("content") or ""
            if isinstance(text, str) and text.strip():
                return text.strip()
        return None


__all__ = [
    "DEFAULT_POST_IDLE_DRAIN_S",
    "DaemonSession",
]
