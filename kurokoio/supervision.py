"""Supervision strategies: escalate, stop, restart with rate limiting."""

from __future__ import annotations

import time
from abc import ABC, abstractmethod
from collections import deque
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .message import ActorCrashed
    from .supervisor import SupervisorActor


class SupervisionStrategy(ABC):
    """Base class for supervision strategies.

    Subclasses implement ``handle_failure`` to define what happens
    when a child actor crashes.
    """

    @abstractmethod
    async def handle_failure(
        self,
        supervisor: SupervisorActor,
        crash: ActorCrashed,
    ) -> None:
        """Handle a child actor crash.

        Args:
            supervisor: The supervisor whose child crashed.
            crash: The crash report.
        """
        ...


class EscalateStrategy(SupervisionStrategy):
    """Escalate the failure to the supervisor's parent.

    Raises ``RuntimeError``, causing the supervisor itself
    to crash so its parent can decide what to do.
    """

    async def handle_failure(
        self,
        supervisor: SupervisorActor,
        crash: ActorCrashed,
    ) -> None:
        """Escalate the failure to the supervisor's parent."""
        supervisor.runtime.escalate(crash)


class StopStrategy(SupervisionStrategy):
    """Stop the crashed child without restarting it."""

    async def handle_failure(
        self,
        supervisor: SupervisorActor,
        crash: ActorCrashed,
    ) -> None:
        """Stop the crashed child by removing it from the runtime."""
        supervisor.runtime.stop_actor(crash.actor_id)


class RestartStrategy(SupervisionStrategy):
    """Restart the crashed child, with rate limiting.

    If restarts exceed ``max_restarts`` within ``period_sec``,
    escalate to the supervisor's parent.
    """

    def __init__(self, max_restarts: int = 3, period_sec: float = 60.0) -> None:
        """Initialize with rate-limiting parameters.

        Args:
            max_restarts: Maximum restarts allowed within ``period_sec``.
            period_sec: Sliding window for rate limiting, in seconds.
        """
        self._max_restarts = max_restarts
        self._period_sec = period_sec
        self._restart_log: deque[float] = deque()

    async def handle_failure(
        self,
        supervisor: SupervisorActor,
        crash: ActorCrashed,
    ) -> None:
        """Restart the child, escalating if the rate limit is exceeded."""
        spec = supervisor.get_child_spec(crash.actor_id)
        if spec is None:
            return

        now = time.monotonic()
        self._restart_log.append(now)
        while self._restart_log and self._restart_log[0] < now - self._period_sec:
            self._restart_log.popleft()

        if len(self._restart_log) > self._max_restarts:
            supervisor.runtime.escalate(crash)
            return

        restart_kw = {k: v for k, v in spec.kwargs.items() if k != "actor_id"}
        rt = supervisor.runtime
        new_ref = rt.restart_actor(spec.cls, crash.actor_id, **restart_kw)
        spec.update_ref(new_ref)
