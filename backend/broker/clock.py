"""Simulated clock and event queue (discrete-event simulation).

Nothing in the broker ever sleeps. Instead, every future happening
("node n-3 is ready", "job j-9 ends") is written down as an ``Event``
with a time. ``SimClock.run_until`` repeatedly takes the earliest event,
jumps the clock straight to its time and handles it. Empty stretches of
time are skipped entirely, which is why a week of trace replays in
seconds.

Why a binary heap (``heapq``):
    The loop needs only two operations, "add an event" and "take the
    earliest event". A heap does both in O(log n), is in the standard
    library and has no locking overhead (unlike ``queue.PriorityQueue``).

Why lazy cancellation:
    Removing an item from the middle of a heap costs O(n). Instead,
    ``cancel`` only marks the event, and ``pop`` silently drops marked
    events when they reach the top.
"""
from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass(order=True)
class Event:
    """Something that will happen at a given simulated time.

    Only ``time`` and ``seq`` take part in ordering, so the heap sorts by
    time first and, for equal times, by the order events were scheduled.

    Attributes:
        time: Simulated seconds when the event fires.
        seq: Tie-breaker counter; keeps runs deterministic.
        kind: What happens, e.g. ``"node_ready"`` or ``"job_end"``.
        payload: Extra data for the handler, e.g. ``{"job_id": "j-1"}``.
        cancelled: Set by ``SimClock.cancel``; the event will be skipped.
    """

    time: float
    seq: int
    kind: str = field(compare=False)
    payload: dict[str, Any] = field(compare=False, default_factory=dict)
    cancelled: bool = field(compare=False, default=False)


class SimClock:
    """Simulated time plus the queue of events still to happen.

    Attributes:
        now: Current simulated time in seconds.
    """

    def __init__(self, start: float = 0.0) -> None:
        """Create a clock.

        Args:
            start: Initial simulated time. After a restart this is the
                saved time, so the simulation resumes where it stopped.
        """
        self.now: float = start
        self._heap: list[Event] = []
        # Plain int (not itertools.count) so it can be saved and restored.
        self.next_seq = 0

    def schedule(self, at: float, kind: str, **payload: Any) -> Event:
        """Add an event at an absolute time.

        Args:
            at: Simulated time to fire. A time in the past is moved to
                ``now``, so the event fires next instead of being lost.
            kind: Event type the handler will dispatch on.
            **payload: Data passed to the handler.

        Returns:
            The event, so the caller can cancel it later.
        """
        ev = Event(max(at, self.now), self.next_seq, kind, payload)
        self.next_seq += 1
        heapq.heappush(self._heap, ev)
        return ev

    def restore(self, ev: Event) -> None:
        """Put back an event loaded from storage, keeping its time and seq.

        Used after a restart, so pending events fire exactly as they
        would have without the restart.
        """
        heapq.heappush(self._heap, ev)
        self.next_seq = max(self.next_seq, ev.seq + 1)

    def schedule_in(self, delay: float, kind: str, **payload: Any) -> Event:
        """Add an event ``delay`` seconds from now. See ``schedule``."""
        return self.schedule(self.now + delay, kind, **payload)

    @staticmethod
    def cancel(ev: Event) -> None:
        """Cancel an event without searching the heap (lazy delete)."""
        ev.cancelled = True

    def peek_time(self) -> float | None:
        """Time of the next live event, or None if there is none."""
        # Drop cancelled events sitting on top so the answer is accurate.
        while self._heap and self._heap[0].cancelled:
            heapq.heappop(self._heap)
        return self._heap[0].time if self._heap else None

    def pop(self) -> Event | None:
        """Remove the next live event and move ``now`` to its time.

        Returns:
            The event, or None if no live events remain.
        """
        while self._heap:
            ev = heapq.heappop(self._heap)
            if not ev.cancelled:
                self.now = ev.time
                return ev
        return None

    def run_until(self, t: float, handle: Callable[[Event], None]) -> int:
        """Handle every event with time <= ``t``, then set ``now`` to ``t``.

        ``handle`` may schedule new events; those also run in this call if
        they fall at or before ``t``. This is how chains work: a job start
        schedules its own end, a job end schedules an idle check, and so on.

        Args:
            t: Simulated time to advance to.
            handle: Called once per event, in time order.

        Returns:
            Number of events handled.
        """
        n = 0
        while True:
            nxt = self.peek_time()
            if nxt is None or nxt > t:
                break
            ev = self.pop()
            assert ev is not None  # peek_time just saw a live event
            handle(ev)
            n += 1
        # Advance even if nothing happened, so "advance the clock" in the
        # API always moves time forward.
        self.now = max(self.now, t)
        return n

    def pending(self) -> list[Event]:
        """Live events, soonest first.

        A heap is only partly ordered, so this sorts a copy. Used for
        saving state and for showing upcoming events in the UI.
        """
        return sorted(e for e in self._heap if not e.cancelled)

    def __len__(self) -> int:
        """Number of live (not cancelled) events."""
        return sum(1 for e in self._heap if not e.cancelled)
