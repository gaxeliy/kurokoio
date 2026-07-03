"""Actor runtime: spawn, stop, restart, routing, and lifecycle management."""

from __future__ import annotations

import asyncio
import uuid
from typing import TYPE_CHECKING, Any

from .exceptions import NoReplyError
from .message import ActorCrashed, ActorMessage, ActorTerminated
from .message import deserialize_message as _deserialize
from .message import serialize_message as _serialize
from .ref import ActorRef

if TYPE_CHECKING:
    from collections.abc import Callable

    from .actor import Actor


class ActorRuntime:
    """Manages actors, message routing, and connections on a node.

    One ``ActorRuntime`` per process. Handles actor lifecycle
    (spawn, stop, restart, kill), sync/async messaging, and supervision.
    """

    def __init__(
        self,
        node_id: str | None = None,
        process_id: str | None = None,
    ) -> None:
        """Initialize the runtime.

        Args:
            node_id: Node identifier. Auto-generated if ``None``.
            process_id: Process identifier. Auto-generated if ``None``.
        """
        self._node_id = node_id or uuid.uuid4().hex
        self._process_id = process_id or uuid.uuid4().hex
        self._actors: dict[str, Actor] = {}
        self._pending_requests: dict[str, asyncio.Future[Any]] = {}
        self._message_registry: dict[str, type[ActorMessage]] = {}

    @property
    def node_id(self) -> str:
        """Globally unique identifier of this node."""
        return self._node_id

    @property
    def process_id(self) -> str:
        """Globally unique identifier of this process."""
        return self._process_id

    def register_message_type(self, msg_cls: type[ActorMessage]) -> None:
        """Register a message class for serialization/deserialization."""
        self._message_registry[msg_cls.msg_type_id()] = msg_cls

    def serialize_message(self, msg: ActorMessage) -> bytes:
        """Serialize an ActorMessage to msgpack bytes."""
        return _serialize(msg)

    def deserialize_message(self, raw: bytes) -> ActorMessage:
        """Deserialize msgpack bytes back to an ActorMessage."""
        return _deserialize(raw, self._message_registry)

    def spawn(
        self,
        actor_cls: type[Actor],
        *,
        _restore_mailbox: asyncio.Queue[Any] | None = None,
        **kwargs: Any,
    ) -> ActorRef:
        """Create and start a new actor.

        Args:
            actor_cls: The actor class to instantiate.
            **kwargs: Passed to the actor's ``__init__``.

        Returns:
            An ``ActorRef`` referencing the spawned actor.
        """
        actor = actor_cls(runtime=self, **kwargs)
        if _restore_mailbox is not None:
            actor._restore_mailbox(_restore_mailbox)
        self._actors[actor.actor_id] = actor
        ref = ActorRef(
            f"kurokoio://{self._node_id}/{self._process_id}/{actor.actor_id}",
        )
        task = asyncio.create_task(actor._loop())
        actor._task = task
        actor._ref = ref
        task.add_done_callback(self._make_done_callback(actor))
        return ref

    def restart_actor(
        self,
        actor_cls: type[Actor],
        actor_id: str,
        **kwargs: Any,
    ) -> ActorRef:
        """Stop an existing actor and spawn a fresh one with the same ``actor_id``.

        The old actor's mailbox is preserved and passed to the new one.
        All pending sync requests on the old actor are cancelled.
        """
        old = self._actors.pop(actor_id, None)
        if old is not None:
            while old._sync_queue:
                ref = old._sync_queue.popleft()
                fut = self._pending_requests.pop(ref, None)
                if fut is not None and not fut.done():
                    fut.cancel()
        mailbox = old._take_mailbox() if old is not None else None
        return self.spawn(
            actor_cls,
            actor_id=actor_id,
            _restore_mailbox=mailbox,
            **kwargs,
        )

    def stop_actor(self, actor_id: str) -> None:
        """Stop an actor: cancel its task, clean up pending sync requests."""
        actor = self._actors.pop(actor_id, None)
        if actor is None:
            return
        self._cleanup_actor(actor)

    def kill(self, actor_id: str, crash: ActorCrashed) -> None:
        """Kill an actor and notify its supervisor.

        Args:
            actor_id: The actor to kill.
            crash: The crash report sent to the actor's supervisor.
        """
        actor = self._actors.pop(actor_id, None)
        if actor is None:
            return
        self._cleanup_actor(actor)
        if actor._supervisor is not None:
            self.send(actor._supervisor, crash)

    def _cleanup_actor(self, actor: Actor) -> None:
        if actor._task is not None:
            actor._task.cancel()
        while actor._sync_queue:
            ref = actor._sync_queue.popleft()
            fut = self._pending_requests.pop(ref, None)
            if fut is not None and not fut.done():
                fut.cancel()

    def _notify_watchers(self, from_actor: Actor) -> None:
        for watcher_ref in list(from_actor._watched_by):
            watcher = self._actors.get(watcher_ref.actor_id)
            if watcher is not None and not watcher.trap_exit:
                self.kill(
                    watcher_ref.actor_id,
                    ActorCrashed(actor_id=watcher_ref.actor_id),
                )
            else:
                self.send(
                    watcher_ref,
                    ActorTerminated(actor_id=from_actor.actor_id),
                )

    def _make_done_callback(self, actor: Actor) -> Callable[[asyncio.Task[Any]], None]:
        def _on_done(_task: asyncio.Task[Any]) -> None:
            actor._task = None

        return _on_done

    def escalate(
        self,
        crash: ActorCrashed,
    ) -> None:
        """Escalate a failure  -  raise ``RuntimeError``.

        The actor's ``_on_error`` will notify its supervisor.
        """
        raise RuntimeError(
            f"Escalating failure of {crash.actor_id}",
        )

    def resolve(self, ref: ActorRef) -> Actor | None:
        """Look up an actor by its ``ActorRef``.

        Returns ``None`` if the actor is on a different node, different
        process, or not found.
        """
        if ref.node_id != self._node_id or ref.process_id != self._process_id:
            return None
        return self._actors.get(ref.actor_id)

    def send(self, target: ActorRef, message: ActorMessage) -> None:
        """Route a message to an actor.

        Raises:
            TypeError: If ``message`` is not an ``ActorMessage``.
            KeyError: If the target actor is not registered.
        """
        if not isinstance(message, ActorMessage):
            raise TypeError(
                f"Expected ActorMessage, got {type(message).__name__}",
            )
        self._route(target, message)

    async def send_sync(
        self,
        target: ActorRef,
        message: ActorMessage,
        timeout: float | None = None,
    ) -> Any:
        """Send a message and await a reply via ``Actor.reply()``.

        Args:
            target: The actor to send the message to.
            message: The message to send.
            timeout: Maximum wait time in seconds. ``None`` means no timeout.

        Returns:
            The response from the receiving actor's ``reply()`` call.

        Raises:
            TypeError: If ``message`` is not an ``ActorMessage``.
            RuntimeError: If the target actor is not running.
            NoReplyError: If the receiving actor does not call ``reply()``.
            TimeoutError: If the timeout expires before a reply arrives.
        """
        if not isinstance(message, ActorMessage):
            raise TypeError(
                f"Expected ActorMessage, got {type(message).__name__}",
            )
        ref = message.ref

        fut: asyncio.Future[Any] = asyncio.Future()
        self._pending_requests[ref] = fut
        actor = self._actors.get(target.actor_id)
        if actor is not None:
            if actor._task is not None and not actor._task.done():
                actor._sync_queue.append(ref)
            else:
                raise RuntimeError(
                    f"Actor {target.actor_id} is not running",
                )
        try:
            self._route(target, message)
            if timeout is not None:
                return await asyncio.wait_for(fut, timeout=timeout)
            return await fut
        finally:
            self._pending_requests.pop(ref, None)

    def _resolve_sync(self, ref: str, response: Any) -> None:
        fut = self._pending_requests.pop(ref, None)
        if fut is not None and not fut.done():
            fut.set_result(response)

    def _reject_sync(self, ref: str, error: Exception | None) -> None:
        fut = self._pending_requests.pop(ref, None)
        if fut is None or fut.done():
            return
        if error is not None:
            fut.set_exception(error)
        else:
            fut.set_exception(NoReplyError("Actor did not reply"))

    async def shutdown(self) -> None:
        """Gracefully stop all actors and clean up pending requests."""
        try:
            for actor in self._actors.values():
                if actor._task is not None:
                    actor._task.cancel()
            if self._actors:
                tasks = [a._task for a in self._actors.values() if a._task is not None]
                await asyncio.gather(*tasks, return_exceptions=True)
            for _req_ref, fut in list(self._pending_requests.items()):
                if not fut.done():
                    fut.cancel()
        finally:
            self._pending_requests.clear()
            self._actors.clear()

    def _route(self, ref: ActorRef, message: ActorMessage) -> None:
        if ref.node_id != self._node_id:
            raise NotImplementedError("Cross-node routing not implemented")
        if ref.process_id != self._process_id:
            raise NotImplementedError("Cross-process routing not implemented")
        actor = self._actors.get(ref.actor_id)
        if actor is None:
            raise KeyError(f"No actor registered for ref {ref.uri}")
        actor._deliver(message)
