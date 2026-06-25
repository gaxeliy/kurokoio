from __future__ import annotations

import asyncio
from dataclasses import dataclass

import pytest

from kurokoio import (
    Actor,
    ActorMessage,
    ActorRuntime,
    RestartStrategy,
    StopStrategy,
    SupervisorActor,
)
from kurokoio.message import ActorCrashed
from tests.conftest import SpySupervisor


@dataclass(frozen=True)
class Greet(ActorMessage):
    name: str = ""


class Greeter(Actor):
    def __init__(self, runtime: ActorRuntime, **kwargs: object):
        super().__init__(runtime=runtime, **kwargs)
        self.greetings: list[str] = []

    async def handle_message(self, message: ActorMessage) -> None:
        if isinstance(message, Greet):
            self.greetings.append(message.name)
        else:
            raise RuntimeError("unexpected message")

    async def handle_error(self, error: Exception) -> None:
        pass


@pytest.mark.asyncio
async def test_send_to_loop_to_handle_message() -> None:
    rt = ActorRuntime()
    done = asyncio.Event()

    class SpyGreeter(Greeter):
        async def handle_message(self, message):
            await super().handle_message(message)
            done.set()

    ref = rt.spawn(SpyGreeter, actor_id="greeter")
    rt.send(ref, Greet(name="Alice"))
    await asyncio.wait_for(done.wait(), timeout=5)

    greeter = rt.resolve(ref)
    assert greeter is not None
    assert greeter.greetings == ["Alice"]
    await rt.shutdown()


@pytest.mark.asyncio
async def test_crash_notifies_supervisor() -> None:
    rt = ActorRuntime()

    sup_ref = rt.spawn(SpySupervisor, actor_id="supervisor")
    worker_ref = rt.spawn(Greeter, actor_id="worker", supervisor=sup_ref)

    rt.send(worker_ref, ActorMessage())

    sup = rt.resolve(sup_ref)
    assert sup is not None
    await asyncio.wait_for(sup.wait_crashes(), timeout=5)

    assert len(sup.crash_reports) == 1
    assert sup.crash_reports[0].actor_id == "worker"
    await rt.shutdown()


@pytest.mark.asyncio
async def test_supervisor_tree_two_children() -> None:
    rt = ActorRuntime()

    sup_ref = rt.spawn(SpySupervisor, actor_id="sup")
    c1_ref = rt.spawn(Greeter, actor_id="child1", supervisor=sup_ref)
    c2_ref = rt.spawn(Greeter, actor_id="child2", supervisor=sup_ref)

    rt.send(c1_ref, ActorMessage())
    rt.send(c2_ref, ActorMessage())

    sup = rt.resolve(sup_ref)
    assert sup is not None
    await sup.wait_crashes(count=2)

    assert len(sup.crash_reports) == 2
    assert {c.actor_id for c in sup.crash_reports} == {"child1", "child2"}
    await rt.shutdown()


@pytest.mark.asyncio
async def test_stop_strategy_removes_actor() -> None:
    rt = ActorRuntime()
    stopped = asyncio.Event()

    class SpyStopSupervisor(SupervisorActor):
        async def handle_message(self, message: ActorMessage) -> None:
            if isinstance(message, ActorCrashed):
                stopped.set()
            await super().handle_message(message)

    sup_ref = rt.spawn(
        SpyStopSupervisor,
        actor_id="sup",
        strategy=StopStrategy(),
    )
    sup = rt.resolve(sup_ref)
    assert sup is not None

    child_ref = rt.spawn(Greeter, actor_id="child", supervisor=sup_ref)
    sup.watch(child_ref, Greeter, actor_id="child", supervisor=sup_ref)

    rt.send(child_ref, ActorMessage())
    await asyncio.wait_for(stopped.wait(), timeout=5)

    actor = rt.resolve(child_ref)
    assert actor is None
    await rt.shutdown()


@pytest.mark.asyncio
async def test_depth3_supervision_tree() -> None:
    """Grandparent -> Parent -> Child. Child crashes, Parent escalates."""
    rt = ActorRuntime()

    class EscalatingSupervisor(SupervisorActor):
        async def handle_message(self, message: ActorMessage) -> None:
            if isinstance(message, ActorCrashed):
                self._crashes.append(message)
                raise RuntimeError("escalating from parent")

        async def handle_error(self, error: Exception) -> None:
            pass

    grandparent_ref = rt.spawn(SpySupervisor, actor_id="grandparent")
    parent_ref = rt.spawn(
        EscalatingSupervisor,
        actor_id="parent",
        supervisor=grandparent_ref,
    )
    greeter_ref = rt.spawn(Greeter, actor_id="child", supervisor=parent_ref)

    rt.send(greeter_ref, ActorMessage())

    gp = rt.resolve(grandparent_ref)
    assert gp is not None
    await gp.wait_crashes()

    assert len(gp.crash_reports) == 1
    assert gp.crash_reports[0].actor_id == "parent"
    await rt.shutdown()


@pytest.mark.asyncio
async def test_message_ordering_during_restart() -> None:
    """Messages sent during crash/restart cycle are preserved."""
    rt = ActorRuntime()

    @dataclass(frozen=True)
    class Boom(ActorMessage):
        pass

    @dataclass(frozen=True)
    class DataMsg(ActorMessage):
        seq: int = 0

    class Child(Actor):
        def __init__(self, runtime, **kwargs):
            super().__init__(runtime=runtime, **kwargs)
            self.received: list[ActorMessage] = []

        async def handle_message(self, message):
            if isinstance(message, Boom):
                raise RuntimeError("crash")
            self.received.append(message)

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

    rt.send(child_ref, DataMsg(seq=1))
    rt.send(child_ref, Boom())
    rt.send(child_ref, DataMsg(seq=2))
    rt.send(child_ref, DataMsg(seq=3))

    for _ in range(100):
        actor = rt.resolve(child_ref)
        if actor is not None and len(actor.received) >= 2:
            break
        await asyncio.sleep(0)

    new_actor = rt.resolve(child_ref)
    assert new_actor is not None
    assert len(new_actor.received) == 2
    await rt.shutdown()
