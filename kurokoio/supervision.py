from __future__ import annotations

import time
from abc import ABC, abstractmethod
from collections import deque
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .message import ActorCrashed
    from .supervisor import SupervisorActor


class SupervisionStrategy(ABC):
    @abstractmethod
    async def handle_failure(
        self,
        supervisor: SupervisorActor,
        crash: ActorCrashed,
    ) -> None: ...


class EscalateStrategy(SupervisionStrategy):
    async def handle_failure(
        self,
        supervisor: SupervisorActor,
        crash: ActorCrashed,
    ) -> None:
        supervisor.runtime.escalate(crash)


class StopStrategy(SupervisionStrategy):
    async def handle_failure(
        self,
        supervisor: SupervisorActor,
        crash: ActorCrashed,
    ) -> None:
        supervisor.runtime.stop_actor(crash.actor_id)


class RestartStrategy(SupervisionStrategy):
    def __init__(self, max_restarts: int = 3, period_sec: float = 60.0) -> None:
        self._max_restarts = max_restarts
        self._period_sec = period_sec
        self._restart_log: deque[float] = deque()

    async def handle_failure(
        self,
        supervisor: SupervisorActor,
        crash: ActorCrashed,
    ) -> None:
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
