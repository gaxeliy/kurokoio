from __future__ import annotations

import asyncio
from dataclasses import dataclass

import pytest

from kurokoio import (
    Actor,
    ActorMessage,
    ActorRuntime,
    EscalateStrategy,
    RestartStrategy,
    StopStrategy,
    SupervisionStrategy,
    SupervisorActor,
)
from kurokoio.message import ActorCrashed
from tests.conftest import actor_ref


class TestSupervisorActor:
    def test_watch_adds_child(self) -> None:
        rt = ActorRuntime()
        sup = SupervisorActor(runtime=rt, actor_id="sup")

        class Child(Actor):
            pass

        sup.watch(actor_ref("child"), Child, actor_id="child")
        assert "child" in sup._child_specs
        assert sup._child_specs["child"].cls is Child

    def test_watch_stores_kwargs(self) -> None:
        rt = ActorRuntime()
        sup = SupervisorActor(runtime=rt, actor_id="sup")

        class Child(Actor):
            pass

        sup.watch(actor_ref("c1"), Child, actor_id="c1", supervisor=None)
        spec = sup._child_specs["c1"]
        assert spec.kwargs == {"actor_id": "c1", "supervisor": None}

    def test_handle_message_appends_crash(self) -> None:
        rt = ActorRuntime()
        sup = SupervisorActor(runtime=rt, actor_id="sup", strategy=StopStrategy())
        crash = ActorCrashed(actor_id="child-1")
        asyncio.run(sup.handle_message(crash))
        assert list(sup._crashes) == [crash]

    def test_handle_message_ignores_other_messages(self) -> None:
        rt = ActorRuntime()
        sup = SupervisorActor(runtime=rt, actor_id="sup")
        msg = ActorMessage()
        asyncio.run(sup.handle_message(msg))
        assert list(sup._crashes) == []

    @pytest.mark.asyncio
    async def test_handle_error_does_not_raise(self) -> None:
        rt = ActorRuntime()
        sup = SupervisorActor(runtime=rt, actor_id="sup")
        await sup.handle_error(RuntimeError("sup failure"))

    def test_custom_actor_id(self) -> None:
        rt = ActorRuntime()
        sup = SupervisorActor(runtime=rt, actor_id="my-supervisor")
        assert sup.actor_id == "my-supervisor"

    def test_default_strategy_is_escalate(self) -> None:
        rt = ActorRuntime()
        sup = SupervisorActor(runtime=rt)
        assert isinstance(sup._strategy, EscalateStrategy)


class TestStopStrategy:
    @pytest.mark.asyncio
    async def test_stop_strategy_silent(self) -> None:
        rt = ActorRuntime()
        sup = SupervisorActor(
            runtime=rt,
            actor_id="sup",
            strategy=StopStrategy(),
        )

        class Child(Actor):
            pass

        sup.watch(actor_ref("child"), Child, actor_id="child")
        crash = ActorCrashed(actor_id="child")
        await sup.handle_message(crash)
        assert len(sup._crashes) == 1
        assert sup._crashes[0].actor_id == "child"


class TestEscalateStrategy:
    def test_escalate_without_parent_raises(self) -> None:
        rt = ActorRuntime()
        sup = SupervisorActor(
            runtime=rt,
            actor_id="root",
            strategy=EscalateStrategy(),
        )
        crash = ActorCrashed(actor_id="child")
        with pytest.raises(RuntimeError, match="Escalating"):
            asyncio.run(sup.handle_message(crash))


class TestRestartStrategy:
    @pytest.mark.asyncio
    async def test_restart_creates_new_actor(self) -> None:
        rt = ActorRuntime()

        class Child(Actor):
            def __init__(self, runtime, **kwargs):
                super().__init__(runtime=runtime, **kwargs)
                self.received: list[ActorMessage] = []

            async def handle_message(self, message):
                self.received.append(message)

            async def handle_error(self, error):
                pass

        sup = SupervisorActor(
            runtime=rt,
            actor_id="sup",
            strategy=RestartStrategy(max_restarts=10),
        )
        child_ref = rt.spawn(Child, actor_id="child")
        sup.watch(child_ref, Child, actor_id="child")

        crash = ActorCrashed(actor_id="child")
        await sup.handle_message(crash)

        new_actor = rt.resolve(child_ref)
        assert new_actor is not None

    @pytest.mark.asyncio
    async def test_restart_preserves_mailbox(self) -> None:
        rt = ActorRuntime()
        done = asyncio.Event()

        class Child(Actor):
            def __init__(self, runtime, **kwargs):
                super().__init__(runtime=runtime, **kwargs)
                self.received: list[ActorMessage] = []

            async def handle_message(self, message):
                self.received.append(message)
                if isinstance(message, ActorCrashed):
                    raise RuntimeError("crash after appending")
                done.set()

            async def handle_error(self, error):
                pass

        sup_ref = rt.spawn(
            SupervisorActor,
            actor_id="sup",
            strategy=RestartStrategy(max_restarts=10),
        )
        sup = rt.resolve(sup_ref)
        assert sup is not None

        child_ref = rt.spawn(Child, actor_id="child", supervisor=sup_ref)
        sup.watch(child_ref, Child, actor_id="child")

        rt.send(child_ref, ActorCrashed(actor_id="msg1"))

        @dataclass(frozen=True)
        class DataMsg(ActorMessage):
            data: str = ""

        rt.send(child_ref, DataMsg(data="msg2"))
        await asyncio.wait_for(done.wait(), timeout=5)

        new_actor = rt.resolve(child_ref)
        assert new_actor is not None
        assert len(new_actor.received) == 1
        assert isinstance(new_actor.received[0], DataMsg)
        assert new_actor.received[0].data == "msg2"

    @pytest.mark.asyncio
    async def test_restart_rate_limit_escalates(self) -> None:
        rt = ActorRuntime()

        sup = SupervisorActor(
            runtime=rt,
            actor_id="sup",
            strategy=RestartStrategy(max_restarts=2, period_sec=60),
        )

        class Child(Actor):
            pass

        sup.watch(actor_ref("child"), Child, actor_id="child")

        crashes = [
            ActorCrashed(actor_id="child"),
            ActorCrashed(actor_id="child"),
            ActorCrashed(actor_id="child"),
        ]

        await sup.handle_message(crashes[0])
        await sup.handle_message(crashes[1])

        with pytest.raises(RuntimeError, match="Escalating"):
            await sup.handle_message(crashes[2])

    @pytest.mark.asyncio
    async def test_restart_unknown_child_is_noop(self) -> None:
        rt = ActorRuntime()
        sup = SupervisorActor(
            runtime=rt,
            actor_id="sup",
            strategy=RestartStrategy(max_restarts=10),
        )
        crash = ActorCrashed(actor_id="nonexistent")
        await sup.handle_message(crash)
        assert "nonexistent" not in rt._actors

    @pytest.mark.asyncio
    async def test_restart_rate_limit_escalates_to_parent(self) -> None:
        rt = ActorRuntime()

        parent_ref = rt.spawn(SupervisorActor, actor_id="parent")
        sup = SupervisorActor(
            runtime=rt,
            actor_id="sup",
            supervisor=parent_ref,
            strategy=RestartStrategy(max_restarts=1, period_sec=60),
        )

        class Child(Actor):
            pass

        sup.watch(actor_ref("child"), Child, actor_id="child")

        await sup.handle_message(ActorCrashed(actor_id="child"))

        parent = rt.resolve(parent_ref)
        assert parent is not None

        with pytest.raises(RuntimeError, match="Escalating"):
            await sup.handle_message(ActorCrashed(actor_id="child"))

    @pytest.mark.asyncio
    async def test_rate_limit_window_expires(self) -> None:
        """With period_sec=0, entries expire immediately, no escalation."""
        rt = ActorRuntime()
        sup = SupervisorActor(
            runtime=rt,
            actor_id="sup",
            strategy=RestartStrategy(max_restarts=1, period_sec=0),
        )

        class Child(Actor):
            pass

        sup.watch(actor_ref("child"), Child, actor_id="child")

        for _ in range(10):
            await sup.handle_message(ActorCrashed(actor_id="child"))
        assert len(sup._crashes) == 10


class TestCustomAsyncStrategy:
    @pytest.mark.asyncio
    async def test_async_strategy_is_awaited(self) -> None:
        handled = asyncio.Event()

        class AsyncStrategy(SupervisionStrategy):
            async def handle_failure(self, supervisor, crash):
                handled.set()

        rt = ActorRuntime()
        sup = SupervisorActor(
            runtime=rt,
            actor_id="sup",
            strategy=AsyncStrategy(),
        )
        await sup.handle_message(ActorCrashed(actor_id="child"))
        assert handled.is_set()


class TestSupervisorEdgeCases:
    @pytest.mark.asyncio
    async def test_max_restarts_zero_always_escalates(self) -> None:
        rt = ActorRuntime()
        sup = SupervisorActor(
            runtime=rt,
            actor_id="sup",
            strategy=RestartStrategy(max_restarts=0),
        )

        class Child(Actor):
            pass

        sup.watch(actor_ref("child"), Child, actor_id="child")
        with pytest.raises(RuntimeError, match="Escalating"):
            await sup.handle_message(ActorCrashed(actor_id="child"))

    @pytest.mark.asyncio
    async def test_stop_strategy_actually_stops_task(self) -> None:
        rt = ActorRuntime()

        stopped = asyncio.Event()

        class SpyStopSupervisor(SupervisorActor):
            async def handle_message(self, msg):
                if isinstance(msg, ActorCrashed):
                    stopped.set()
                await super().handle_message(msg)

        sup_ref = rt.spawn(
            SpyStopSupervisor, actor_id="sup", strategy=StopStrategy()
        )
        child_ref = rt.spawn(Actor, actor_id="child", supervisor=sup_ref)
        sup = rt.resolve(sup_ref)
        assert sup is not None
        sup.watch(child_ref, Actor, actor_id="child")

        rt.send(child_ref, ActorCrashed(actor_id="boom"))
        await asyncio.wait_for(stopped.wait(), timeout=5)
        assert rt.resolve(child_ref) is None
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_handle_failure_raises_exception_propagates(self) -> None:
        rt = ActorRuntime()

        class BoomStrategy(SupervisionStrategy):
            async def handle_failure(self, supervisor, crash):
                raise RuntimeError("strategy error")

        sup = SupervisorActor(
            runtime=rt, actor_id="sup", strategy=BoomStrategy()
        )
        with pytest.raises(RuntimeError, match="strategy error"):
            await sup.handle_message(ActorCrashed(actor_id="child"))


class TestSupervisorIntegration:
    @pytest.mark.asyncio
    async def test_message_arrives_during_restart(self) -> None:
        """Messages sent to crashing actor should survive the restart."""
        done = asyncio.Event()

        @dataclass(frozen=True)
        class Boom(ActorMessage):
            pass

        @dataclass(frozen=True)
        class DataMsg(ActorMessage):
            data: str = ""

        rt = ActorRuntime()

        class Child(Actor):
            def __init__(self, runtime, **kwargs):
                super().__init__(runtime=runtime, **kwargs)
                self.received: list[ActorMessage] = []

            async def handle_message(self, message):
                if isinstance(message, Boom):
                    raise RuntimeError("crash")
                self.received.append(message)
                done.set()

            async def handle_error(self, error):
                pass

        sup_ref = rt.spawn(
            SupervisorActor,
            actor_id="sup",
            strategy=RestartStrategy(max_restarts=10),
        )
        sup = rt.resolve(sup_ref)
        assert sup is not None

        child_ref = rt.spawn(Child, actor_id="child", supervisor=sup_ref)
        sup.watch(child_ref, Child, actor_id="child")

        rt.send(child_ref, Boom())
        rt.send(child_ref, DataMsg(data="survived"))
        await asyncio.wait_for(done.wait(), timeout=5)

        new_actor = rt.resolve(child_ref)
        assert new_actor is not None
        assert len(new_actor.received) == 1
        assert isinstance(new_actor.received[0], DataMsg)
        assert new_actor.received[0].data == "survived"

    @pytest.mark.asyncio
    async def test_multiple_children_crash_concurrently(self) -> None:
        rt = ActorRuntime()
        count = 0
        done = asyncio.Event()

        sup_ref = rt.spawn(
            SupervisorActor,
            actor_id="sup",
            strategy=RestartStrategy(max_restarts=10),
        )
        sup = rt.resolve(sup_ref)
        assert sup is not None

        class Child(Actor):
            def __init__(self, runtime, **kwargs):
                super().__init__(runtime=runtime, **kwargs)
                self.received: list[ActorMessage] = []

            async def handle_message(self, message):
                self.received.append(message)
                nonlocal count
                count += 1
                if count == 2:
                    done.set()
                raise RuntimeError("crash")

            async def handle_error(self, error):
                pass

        c1_ref = rt.spawn(Child, actor_id="child1", supervisor=sup_ref)
        c2_ref = rt.spawn(Child, actor_id="child2", supervisor=sup_ref)
        sup.watch(c1_ref, Child, actor_id="child1")
        sup.watch(c2_ref, Child, actor_id="child2")

        rt.send(c1_ref, ActorCrashed(actor_id="m1"))
        rt.send(c2_ref, ActorCrashed(actor_id="m2"))
        await asyncio.wait_for(done.wait(), timeout=5)

        c1 = rt.resolve(c1_ref)
        c2 = rt.resolve(c2_ref)
        assert c1 is not None
        assert c2 is not None
        assert len(sup._crashes) == 2


class TestActorSendSync:
    @pytest.mark.asyncio
    async def test_actor_send_sync_method(self) -> None:
        rt = ActorRuntime()

        @dataclass(frozen=True)
        class Ask(ActorMessage):
            pass

        class Replier(Actor):
            async def handle_message(self, message):
                self.reply(ActorCrashed(actor_id="response"))

        ref = rt.spawn(Replier, actor_id="replier")
        actor = rt.resolve(ref)
        assert actor is not None

        result = await asyncio.wait_for(
            actor.send_sync(ref, Ask()),
            timeout=5,
        )
        assert isinstance(result, ActorCrashed)
        assert result.actor_id == "response"
        await rt.shutdown()
