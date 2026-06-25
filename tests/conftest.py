from __future__ import annotations

import asyncio

import pytest

from kurokoio import ActorRef, ActorRuntime, SupervisorActor
from kurokoio.message import ActorCrashed, ActorMessage


def actor_ref(
    actor_id: str,
    node_id: str = "test-node",
    process_id: str = "test-proc",
) -> ActorRef:
    return ActorRef(f"kurokoio://{node_id}/{process_id}/{actor_id}")


class SpySupervisor(SupervisorActor):
    def __init__(self, runtime: ActorRuntime, **kwargs: object) -> None:
        super().__init__(runtime=runtime, **kwargs)
        self.crash_reports: list[ActorCrashed] = []
        self._crash_count = 0
        self._crash_event = asyncio.Event()

    async def handle_message(self, message: ActorMessage) -> None:
        if isinstance(message, ActorCrashed):
            self.crash_reports.append(message)
            self._crash_count += 1
            self._crash_event.set()

    async def wait_crashes(self, count: int = 1, timeout: float = 5) -> None:
        while self._crash_count < count:
            await asyncio.wait_for(self._crash_event.wait(), timeout=timeout)

    def reset_crashes(self) -> None:
        self.crash_reports.clear()
        self._crash_count = 0
        self._crash_event.clear()


@pytest.fixture
def runtime() -> ActorRuntime:
    return ActorRuntime()
