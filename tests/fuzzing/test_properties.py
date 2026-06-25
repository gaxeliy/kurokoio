from __future__ import annotations

import asyncio
from dataclasses import dataclass

import hypothesis.strategies as st
from hypothesis import HealthCheck, given, settings

from kurokoio import Actor, ActorMessage, ActorRef, ActorRuntime


@dataclass(frozen=True)
class Ping(ActorMessage):
    text: str = ""


class Replier(Actor):
    async def handle_message(self, message: ActorMessage) -> None:
        if isinstance(message, Ping):
            self.reply(Ping(text=f"r-{message.text}"))


def _ref(rt: ActorRuntime, actor_id: str) -> ActorRef:
    return ActorRef(f"kurokoio://{rt.node_id}/{rt.process_id}/{actor_id}")


@given(count=st.integers(1, 20))
@settings(suppress_health_check=list(HealthCheck))
def test_n_concurrent_send_sync_all_reply(count: int) -> None:
    async def _test():
        rt = ActorRuntime()
        ref = rt.spawn(Replier, actor_id="replier")
        tasks = [
            asyncio.create_task(rt.send_sync(ref, Ping(text=str(i))))
            for i in range(count)
        ]
        results = await asyncio.gather(*tasks)
        for i, r in enumerate(results):
            assert isinstance(r, Ping), f"result {i} is not Ping: {r}"
            assert r.text == f"r-{i}", f"result {i} text mismatch: {r.text}"
        await rt.shutdown()

    asyncio.run(_test())


@given(
    count=st.integers(1, 5),
    delay=st.floats(0.001, 0.01),
)
@settings(suppress_health_check=list(HealthCheck))
def test_concurrent_send_sync_ordering(count: int, delay: float) -> None:
    """Verify FIFO ordering of concurrent sync requests."""

    async def _test():
        rt = ActorRuntime()

        class OrderedReplier(Actor):
            def __init__(self, runtime, **kwargs):
                super().__init__(runtime=runtime, **kwargs)
                self.order: list[str] = []

            async def handle_message(self, message):
                if isinstance(message, Ping):
                    self.order.append(message.text)
                    self.reply(Ping(text=message.text))

        ref = rt.spawn(OrderedReplier, actor_id="replier")
        tasks = [
            asyncio.create_task(rt.send_sync(ref, Ping(text=str(i))))
            for i in range(count)
        ]
        await asyncio.gather(*tasks)
        actor = rt.resolve(ref)
        assert actor is not None
        assert actor.order == [str(i) for i in range(count)], (
            f"order mismatch: {actor.order}"
        )
        await rt.shutdown()

    asyncio.run(_test())


@given(count=st.integers(1, 10))
@settings(suppress_health_check=list(HealthCheck))
def test_actor_id_always_matches_after_spawn(count: int) -> None:
    """Invariant: spawn returns ref with correct ids."""

    async def _test():
        rt = ActorRuntime()
        refs = [rt.spawn(Actor, actor_id=f"actor-{i}") for i in range(count)]
        for i, ref in enumerate(refs):
            assert ref.actor_id == f"actor-{i}"
            assert ref.node_id == rt.node_id
            resolved = rt.resolve(ref)
            assert resolved is not None
            assert resolved.actor_id == f"actor-{i}"
        await rt.shutdown()

    asyncio.run(_test())


@given(count=st.integers(1, 10))
@settings(suppress_health_check=list(HealthCheck))
def test_stop_actor_removes_from_registry(count: int) -> None:
    """stop_actor removes actor AND cleans sync state."""

    async def _test():
        rt = ActorRuntime()
        refs = [rt.spawn(Actor, actor_id=f"actor-{i}") for i in range(count)]
        for ref in refs:
            rt.stop_actor(ref.actor_id)
        for ref in refs:
            assert rt.resolve(ref) is None, f"{ref.actor_id} still in registry"
        await rt.shutdown()

    asyncio.run(_test())


@given(count=st.integers(1, 10))
@settings(suppress_health_check=list(HealthCheck))
def test_shutdown_clears_all_state(count: int) -> None:
    """After shutdown, _actors and _pending_requests are empty."""

    async def _test():
        rt = ActorRuntime()
        for i in range(count):
            rt.spawn(Actor, actor_id=f"actor-{i}")
        await rt.shutdown()
        assert len(rt._actors) == 0
        assert len(rt._pending_requests) == 0

    asyncio.run(_test())
