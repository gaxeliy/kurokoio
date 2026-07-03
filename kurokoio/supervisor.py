"""Supervisor actor with child management and supervision strategies."""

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
    """Specification for restarting a child actor.

    Attributes:
        cls: The actor class.
        kwargs: Init arguments for the actor.
        ref: Current ``ActorRef`` of the child.
    """

    cls: type[Actor]
    kwargs: dict[str, Any] = field(default_factory=dict)
    ref: ActorRef | None = None

    def update_ref(self, ref: ActorRef) -> None:
        """Update the child's ``ActorRef`` after restart."""
        self.ref = ref


class SupervisorActor(Actor):
    """An actor that monitors children and applies a supervision strategy.

    When a child crashes, the supervisor receives an ``ActorCrashed``
    message and delegates to its ``SupervisionStrategy`` (restart,
    stop, or escalate).
    """

    __slots__ = ("_child_specs", "_crashes", "_crashes_maxlen", "_strategy")

    def __init__(
        self,
        runtime: ActorRuntime,
        actor_id: str | None = None,
        supervisor: ActorRef | None = None,
        strategy: SupervisionStrategy | None = None,
        crashes_maxlen: int = 10_000,
    ) -> None:
        """Initialize the supervisor.

        Args:
            runtime: The runtime this actor belongs to.
            actor_id: Unique identifier.
            supervisor: Parent supervisor reference.
            strategy: Supervision strategy. Defaults to ``EscalateStrategy``.
            crashes_maxlen: Max number of crash reports to keep.
        """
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
        """Register a child actor to be supervised.

        Args:
            ref: The child's ``ActorRef``.
            cls: The child's actor class (for restart).
            **init_kwargs: Init arguments for the child.
        """
        self._child_specs[ref.actor_id] = ChildSpec(
            cls=cls,
            kwargs=init_kwargs,
            ref=ref,
        )

    def get_child_spec(self, actor_id: str) -> ChildSpec | None:
        """Return the ``ChildSpec`` for a child, or ``None`` if not watched."""
        return self._child_specs.get(actor_id)

    async def handle_error(self, error: Exception) -> None:
        """Handle supervisor errors without crashing."""

    async def handle_message(self, message: ActorMessage) -> None:
        """Process an incoming message.

        On ``ActorCrashed``, delegates to the supervision strategy.
        Other messages are silently ignored.
        """
        if isinstance(message, ActorCrashed):
            self._crashes.append(message)
            await self._strategy.handle_failure(self, message)
