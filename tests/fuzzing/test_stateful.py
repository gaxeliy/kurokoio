from __future__ import annotations

import asyncio
from dataclasses import dataclass

from hypothesis import HealthCheck, settings
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule

from kurokoio import (
    Actor,
    ActorMessage,
    ActorRef,
    ActorRuntime,
    RestartStrategy,
    SupervisorActor,
)


@dataclass(frozen=True)
class Ping(ActorMessage):
    text: str = ""


class Collector(Actor):
    def __init__(self, runtime: ActorRuntime, **kwargs: object):
        super().__init__(runtime=runtime, **kwargs)
        self.received: list[ActorMessage] = []

    async def handle_message(self, message: ActorMessage) -> None:
        self.received.append(message)


class Replier(Actor):
    async def handle_message(self, message: ActorMessage) -> None:
        if isinstance(message, Ping):
            self.reply(Ping(text=f"r-{message.text}"))


class RuntimeStateMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self._loop = asyncio.new_event_loop()
        self.rt = ActorRuntime()
        self._actor_list: list[str] = []
        self._counter = 0

    def _run(self, coro):
        asyncio.set_event_loop(self._loop)
        return self._loop.run_until_complete(coro)

    def _next_id(self) -> str:
        self._counter += 1
        return f"a{self._counter}"

    def _ref(self, actor_id: str) -> ActorRef:
        return ActorRef(f"kurokoio://{self.rt.node_id}/{self.rt.process_id}/{actor_id}")

    @rule()
    def spawn_collector(self) -> None:
        async def _do():
            aid = self._next_id()
            self.rt.spawn(Collector, actor_id=aid)
            self._actor_list.append(aid)

        self._run(_do())

    @rule()
    def spawn_replier(self) -> None:
        async def _do():
            aid = self._next_id()
            self.rt.spawn(Replier, actor_id=aid)
            self._actor_list.append(aid)

        self._run(_do())

    @rule()
    def spawn_supervisor_with_child(self) -> None:
        async def _do():
            sup_id = self._next_id()
            child_id = self._next_id()
            sup_ref = self.rt.spawn(
                SupervisorActor,
                actor_id=sup_id,
                strategy=RestartStrategy(max_restarts=5),
            )
            child_ref = self.rt.spawn(Collector, actor_id=child_id, supervisor=sup_ref)
            sup = self.rt.resolve(sup_ref)
            if sup is not None:
                sup.watch(child_ref, Collector, actor_id=child_id)
            self._actor_list.append(sup_id)
            self._actor_list.append(child_id)

        self._run(_do())

    @rule()
    def send_async_to_collector(self) -> None:
        async def _do():
            collectors = [
                aid
                for aid in self._actor_list
                if self.rt._actors.get(aid) is not None
                and isinstance(self.rt._actors[aid], Collector)
            ]
            if not collectors:
                return
            aid = collectors[len(collectors) // 2]
            self.rt.send(self._ref(aid), Ping(text="x"))

        self._run(_do())

    @rule()
    def send_sync_to_replier(self) -> None:
        async def _do():
            repliers = [
                aid
                for aid in self._actor_list
                if self.rt._actors.get(aid) is not None
                and isinstance(self.rt._actors[aid], Replier)
            ]
            if not repliers:
                return
            aid = repliers[len(repliers) // 2]
            await self.rt.send_sync(self._ref(aid), Ping(text="x"))

        self._run(_do())

    @rule()
    def stop_random_actor(self) -> None:
        async def _do():
            alive = [
                aid for aid in self._actor_list if self.rt._actors.get(aid) is not None
            ]
            if not alive:
                return
            aid = alive[len(alive) // 2]
            self.rt.stop_actor(aid)

    @rule()
    def link_two_actors(self) -> None:
        async def _do():
            alive = [
                aid for aid in self._actor_list if self.rt._actors.get(aid) is not None
            ]
            if len(alive) < 2:
                return
            watcher_id = alive[len(alive) // 2]
            target_id = alive[0]
            watcher = self.rt._actors.get(watcher_id)
            if watcher is not None:
                watcher.link(self._ref(target_id))

        self._run(_do())

    @rule()
    def unlink_two_actors(self) -> None:
        async def _do():
            alive = [
                aid for aid in self._actor_list if self.rt._actors.get(aid) is not None
            ]
            if len(alive) < 2:
                return
            watcher_id = alive[len(alive) // 2]
            target_id = alive[0]
            watcher = self.rt._actors.get(watcher_id)
            if watcher is not None:
                watcher.unlink(self._ref(target_id))

        self._run(_do())

    @invariant()
    def actor_ids_match_registry(self) -> None:
        for actor_id, actor in list(self.rt._actors.items()):
            assert actor.actor_id == actor_id, (
                f"actor_id mismatch: key={actor_id}, actor.actor_id={actor.actor_id}"
            )

    @invariant()
    def sync_queue_refs_in_pending(self) -> None:
        for actor_id, actor in list(self.rt._actors.items()):
            for ref in list(actor._sync_queue):
                assert ref in self.rt._pending_requests, (
                    f"ref in sync_queue[{actor_id}] not in _pending_requests: {ref}"
                )

    @invariant()
    def sync_queue_only_if_alive(self) -> None:
        for actor_id, actor in list(self.rt._actors.items()):
            if actor._sync_queue:
                assert actor._task is not None, (
                    f"{actor_id}: sync_queue nonempty but _task is None"
                )
                assert not actor._task.done(), (
                    f"{actor_id}: sync_queue nonempty but _task is done"
                )

    @invariant()
    def watched_by_refs_in_registry(self) -> None:
        for actor_id, actor in list(self.rt._actors.items()):
            for watcher_ref in list(actor._watched_by):
                assert self.rt._actors.get(watcher_ref.actor_id) is not None, (
                    f"{actor_id}: watched_by contains dead ref {watcher_ref}"
                )

    def teardown(self) -> None:
        try:
            self._run(self.rt.shutdown())
        finally:
            self._loop.close()


RuntimeStateMachine.TestCase.settings = settings(
    suppress_health_check=list(HealthCheck),
)

TestRuntimeSmoke = RuntimeStateMachine.TestCase
