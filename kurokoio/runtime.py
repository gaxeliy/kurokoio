from __future__ import annotations

import asyncio
import uuid
from typing import TYPE_CHECKING, Any

from .exceptions import NoReplyError
from .message import ActorCrashed, ActorMessage, ActorTerminated, DeadLetter
from .message import deserialize_message as _deserialize
from .message import serialize_message as _serialize
from .ref import ActorRef

if TYPE_CHECKING:
    from collections.abc import Callable

    from .actor import Actor


class ActorRuntime:
    def __init__(
        self,
        node_id: str | None = None,
        process_id: str | None = None,
    ) -> None:
        self._node_id = node_id or uuid.uuid4().hex
        self._process_id = process_id or uuid.uuid4().hex
        self._actors: dict[str, Actor] = {}
        self._pending_requests: dict[str, asyncio.Future[Any]] = {}
        self._message_registry: dict[str, type[ActorMessage]] = {}
        self._dead_letters: list[DeadLetter] = []

    @property
    def node_id(self) -> str:
        return self._node_id

    @property
    def process_id(self) -> str:
        return self._process_id

    def register_message_type(self, msg_cls: type[ActorMessage]) -> None:
        self._message_registry[msg_cls.msg_type_id()] = msg_cls

    def serialize_message(self, msg: ActorMessage) -> bytes:
        return _serialize(msg)

    def deserialize_message(self, raw: bytes) -> ActorMessage:
        return _deserialize(raw, self._message_registry)

    @property
    def dead_letters(self) -> list[DeadLetter]:
        return list(self._dead_letters)

    def spawn(
        self,
        actor_cls: type[Actor],
        *,
        _restore_mailbox: asyncio.Queue[Any] | None = None,
        **kwargs: Any,
    ) -> ActorRef:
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
        actor = self._actors.pop(actor_id, None)
        if actor is None:
            return
        self._cleanup_actor(actor)

    def kill(self, actor_id: str, crash: ActorCrashed) -> None:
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
        raise RuntimeError(
            f"Escalating failure of {crash.actor_id}",
        )

    def resolve(self, ref: ActorRef) -> Actor | None:
        if ref.node_id != self._node_id or ref.process_id != self._process_id:
            return None
        return self._actors.get(ref.actor_id)

    def send(self, target: ActorRef, message: ActorMessage) -> None:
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
        if not isinstance(message, ActorMessage):
            raise TypeError(
                f"Expected ActorMessage, got {type(message).__name__}",
            )
        ref = message.ref

        actor = self._actors.get(target.actor_id)
        if actor is not None:
            if actor._task is None or actor._task.done():
                raise RuntimeError(
                    f"Actor {target.actor_id} is not running",
                )
        
        fut: asyncio.Future[Any] = asyncio.Future()
        self._pending_requests[ref] = fut
        
        if actor is not None:
            actor._sync_queue.append(ref)
        
        try:
            self._route(target, message)
            if actor is None:
                raise LookupError(f"Actor {target.actor_id} not found")
            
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
            self._dead_letters.append(
                DeadLetter(target=ref, payload=message, reason="actor_not_found"),
            )
            return
        actor._deliver(message)
