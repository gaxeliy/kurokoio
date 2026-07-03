"""Actor base class with mailbox, lifecycle hooks, and error handling."""

from __future__ import annotations

import asyncio
import uuid
from collections import deque
from typing import TYPE_CHECKING, Any

from .message import ActorCrashed, ActorMessage

if TYPE_CHECKING:
    from .ref import ActorRef
    from .runtime import ActorRuntime


class Actor:
    """Base class for all actors.

    Processes messages sequentially through an asyncio mailbox.
    Subclasses must implement ``handle_message`` and may override
    ``handle_error`` for custom crash handling.
    """

    __slots__ = (
        "_actor_id",
        "_mailbox",
        "_ref",
        "_replied",
        "_runtime",
        "_supervisor",
        "_sync_queue",
        "_task",
        "_watched_by",
        "trap_exit",
    )

    def __init__(
        self,
        runtime: ActorRuntime,
        actor_id: str | None = None,
        supervisor: ActorRef | None = None,
        *,
        trap_exit: bool = False,
    ) -> None:
        """Initialize the actor.

        Args:
            runtime: The runtime this actor belongs to.
            actor_id: Unique identifier. Auto-generated if ``None``.
            supervisor: Reference to the supervisor actor, if any.
            trap_exit: If ``True``, linked actor deaths are received as
                ``ActorTerminated`` messages. If ``False``, this actor
                is killed.
        """
        self._actor_id = actor_id or uuid.uuid4().hex
        self._supervisor = supervisor
        self._runtime = runtime
        self.trap_exit = trap_exit
        self._mailbox: asyncio.Queue[Any] = asyncio.Queue()
        self._sync_queue: deque[str] = deque()
        self._task: asyncio.Task[Any] | None = None
        self._replied = False
        self._watched_by: set[ActorRef] = set()
        self._ref: ActorRef | None = None

    @property
    def actor_id(self) -> str:
        """Unique identifier of this actor."""
        return self._actor_id

    @property
    def runtime(self) -> ActorRuntime:
        """The runtime this actor belongs to."""
        return self._runtime

    @property
    def parent(self) -> ActorRef | None:
        """Reference to the supervisor actor, if any."""
        return self._supervisor

    def send(self, target: ActorRef, message: ActorMessage) -> None:
        """Send a message to another actor asynchronously."""
        self.runtime.send(target, message)

    async def send_sync(
        self,
        target: ActorRef,
        message: ActorMessage,
        timeout: float | None = None,
    ) -> Any:
        """Send a message and wait for a reply via ``reply()``.

        Args:
            target: The actor to send the message to.
            message: The message to send.
            timeout: Maximum time to wait for a reply in seconds.

        Returns:
            The response from the receiving actor's ``reply()`` call.

        Raises:
            NoReplyError: If the receiving actor does not call ``reply()``.
            TimeoutError: If the timeout expires before a reply arrives.
        """
        return await self.runtime.send_sync(target, message, timeout=timeout)

    def reply(self, response: Any) -> None:
        """Reply to a pending ``send_sync`` request.

        Must be called from ``handle_message`` for the request currently
        being processed. Cannot be called outside of a sync request.

        Raises:
            RuntimeError: If there is no pending sync request.
        """
        if not self._sync_queue:
            raise RuntimeError("No pending sync request")
        ref = self._sync_queue.popleft()
        self._runtime._resolve_sync(ref, response)
        self._replied = True

    def link(self, target: ActorRef) -> None:
        """Start watching another actor for termination.

        When the target actor dies, this actor will be notified
        via ``ActorTerminated`` (if ``trap_exit=True``) or killed.
        """
        actor = self._runtime._actors.get(target.actor_id)
        if actor is not None and self._ref is not None:
            actor._watched_by.add(self._ref)

    def unlink(self, target: ActorRef) -> None:
        """Stop watching another actor for termination."""
        actor = self._runtime._actors.get(target.actor_id)
        if actor is not None and self._ref is not None:
            actor._watched_by.discard(self._ref)

    def _deliver(self, message: Any) -> None:
        self._mailbox.put_nowait(message)

    def _restore_mailbox(self, mailbox: asyncio.Queue[Any]) -> None:
        self._mailbox = mailbox

    def _take_mailbox(self) -> asyncio.Queue[Any]:
        mailbox = self._mailbox
        self._mailbox = asyncio.Queue()
        return mailbox

    async def handle_message(self, message: ActorMessage) -> None:
        """Process an incoming message.

        Subclasses must implement this method. It is called sequentially
         -  only one message is processed at a time.

        Raises:
            NotImplementedError: If the subclass does not override this method.
        """
        raise NotImplementedError

    async def handle_error(self, error: Exception) -> None:
        """Handle a crash that occurred in ``handle_message``.

        Subclasses may override this to perform cleanup or logging.
        The supervisor is already notified before this method runs.

        Raises:
            NotImplementedError: If the subclass does not override this method.
        """
        raise NotImplementedError

    async def _loop(self) -> None:
        try:
            while True:
                message = await self._mailbox.get()
                self._replied = False
                await self.handle_message(message)
                if not self._replied:
                    self._reject_sync_future()
        except Exception as e:
            self._reject_all_sync_futures(e)
            await self._on_error(e)
            raise

    def _reject_sync_future(self) -> None:
        if not self._sync_queue:
            return
        ref = self._sync_queue.popleft()
        self._runtime._reject_sync(ref, None)

    def _reject_all_sync_futures(self, error: Exception) -> None:
        while self._sync_queue:
            ref = self._sync_queue.popleft()
            self._runtime._reject_sync(ref, error)

    async def _on_error(self, error: Exception) -> None:
        if self._supervisor is not None:
            self.runtime.send(
                self._supervisor,
                ActorCrashed(actor_id=self._actor_id),
            )
        self.runtime._notify_watchers(self)
        await self.handle_error(error)
