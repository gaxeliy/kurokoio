from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .actor import Actor
from .message import ActorCrashed, ActorMessage
from .supervision import EscalateStrategy

if TYPE_CHECKING:
    from .ref import ActorRef
    from .runtime import ActorRuntime
    from .supervision import SupervisionStrategy


@dataclass
class ChildSpec:
    cls: type[Actor]
    kwargs: dict[str, Any] = field(default_factory=dict)
    ref: ActorRef | None = None

    def update_ref(self, ref: ActorRef) -> None:
        self.ref = ref


class SupervisorActor(Actor):
    __slots__ = ("_child_specs", "_crashes", "_crashes_maxlen", "_strategy")

    def __init__(
        self,
        runtime: ActorRuntime,
        actor_id: str | None = None,
        supervisor: ActorRef | None = None,
        strategy: SupervisionStrategy | None = None,
        crashes_maxlen: int = 10_000,
    ) -> None:
        super().__init__(runtime=runtime, actor_id=actor_id, supervisor=supervisor)
        self._child_specs: dict[str, ChildSpec] = {}
        self._crashes: deque[ActorCrashed] = deque(maxlen=crashes_maxlen)
        self._crashes_maxlen = crashes_maxlen
        self._strategy: SupervisionStrategy = (
            strategy if strategy is not None else EscalateStrategy()
        )

    def watch(
        self,
        ref: ActorRef,
        cls: type[Actor],
        **init_kwargs: Any,
    ) -> None:
        self._child_specs[ref.actor_id] = ChildSpec(
            cls=cls,
            kwargs=init_kwargs,
            ref=ref,
        )

    def get_child_spec(self, actor_id: str) -> ChildSpec | None:
        return self._child_specs.get(actor_id)

    async def handle_error(self, error: Exception) -> None:
        pass

    async def handle_message(self, message: ActorMessage) -> None:
        if isinstance(message, ActorCrashed):
            self._crashes.append(message)
            await self._strategy.handle_failure(self, message)
