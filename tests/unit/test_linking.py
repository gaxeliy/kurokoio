from __future__ import annotations

import asyncio
from dataclasses import dataclass

import pytest

from kurokoio import Actor, ActorMessage, ActorRuntime
from kurokoio.message import ActorTerminated
from tests.conftest import SpySupervisor


@dataclass(frozen=True)
class Ping(ActorMessage):
    text: str = ""


class TestActorLinking:
    def test_trap_exit_default_false(self) -> None:
        rt = ActorRuntime()
        actor = Actor(runtime=rt)
        assert actor.trap_exit is False


class TestActorLinkingIntegration:
    @pytest.mark.asyncio
    async def test_link_and_trap_exit_true_receives_terminated(self) -> None:
        rt = ActorRuntime()
        terminated_event = asyncio.Event()

        class Watcher(Actor):
            def __init__(self, runtime, **kwargs):
                super().__init__(runtime=runtime, **kwargs)
                self.terminated: list[ActorTerminated] = []

            async def handle_message(self, message):
                if isinstance(message, ActorTerminated):
                    self.terminated.append(message)
                    terminated_event.set()

        watcher_ref = rt.spawn(Watcher, actor_id="watcher", trap_exit=True)

        class Crashing(Actor):
            async def handle_message(self, message):
                raise RuntimeError("boom")

            async def handle_error(self, error):
                pass

        target_ref = rt.spawn(Crashing, actor_id="target")
        target = rt.resolve(target_ref)
        assert target is not None

        watcher = rt.resolve(watcher_ref)
        assert watcher is not None
        watcher.link(target_ref)
        rt.send(target_ref, Ping(text="crash"))

        await asyncio.wait_for(terminated_event.wait(), timeout=5)

        watcher = rt.resolve(watcher_ref)
        assert watcher is not None
        assert len(watcher.terminated) == 1
        assert watcher.terminated[0].actor_id == "target"
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_trap_exit_false_kills_watcher(self) -> None:
        rt = ActorRuntime()

        watcher_ref = rt.spawn(Actor, actor_id="watcher")

        class Crashing(Actor):
            async def handle_message(self, message):
                raise RuntimeError("boom")

            async def handle_error(self, error):
                pass

        target_ref = rt.spawn(Crashing, actor_id="target")
        target = rt.resolve(target_ref)
        assert target is not None

        watcher = rt.resolve(watcher_ref)
        assert watcher is not None
        watcher.link(target_ref)
        rt.send(target_ref, Ping(text="crash"))
        await asyncio.sleep(0)

        assert rt.resolve(watcher_ref) is None
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_unlink_prevents_notification(self) -> None:
        rt = ActorRuntime()

        class Watcher(Actor):
            def __init__(self, runtime, **kwargs):
                super().__init__(runtime=runtime, **kwargs)
                self.terminated: list[ActorTerminated] = []

            async def handle_message(self, message):
                if isinstance(message, ActorTerminated):
                    self.terminated.append(message)

        watcher_ref = rt.spawn(Watcher, actor_id="watcher", trap_exit=True)
        target_ref = rt.spawn(Actor, actor_id="target")

        target = rt.resolve(target_ref)
        assert target is not None

        target.link(watcher_ref)
        target.unlink(watcher_ref)
        rt.stop_actor("target")

        watcher = rt.resolve(watcher_ref)
        assert watcher is not None
        assert len(watcher.terminated) == 0
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_watcher_crashes_cascades_to_supervisor(self) -> None:
        """When trap_exit=False watcher dies, its supervisor gets ActorCrashed."""
        rt = ActorRuntime()

        sup_ref = rt.spawn(SpySupervisor, actor_id="sup")
        watcher_ref = rt.spawn(Actor, actor_id="watcher", supervisor=sup_ref)

        class Crashing(Actor):
            async def handle_message(self, message):
                raise RuntimeError("boom")

            async def handle_error(self, error):
                pass

        target_ref = rt.spawn(Crashing, actor_id="target")
        target = rt.resolve(target_ref)
        assert target is not None

        watcher = rt.resolve(watcher_ref)
        assert watcher is not None
        watcher.link(target_ref)
        rt.send(target_ref, Ping(text="crash"))

        sup = rt.resolve(sup_ref)
        assert sup is not None
        await sup.wait_crashes()

        assert len(sup.crash_reports) == 1
        assert sup.crash_reports[0].actor_id == "watcher"
        await rt.shutdown()


class TestActorLinkingEdgeCases:
    @pytest.mark.asyncio
    async def test_link_to_dead_actor_is_noop(self) -> None:
        rt = ActorRuntime()
        ref = rt.spawn(Actor, actor_id="target")
        rt.stop_actor("target")

        watcher = rt.spawn(Actor, actor_id="watcher")
        w = rt.resolve(watcher)
        assert w is not None
        w.link(ref)
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_unlink_without_link_is_noop(self) -> None:
        rt = ActorRuntime()
        ref = rt.spawn(Actor, actor_id="target")
        watcher = rt.spawn(Actor, actor_id="watcher")
        w = rt.resolve(watcher)
        assert w is not None
        w.unlink(ref)
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_link_to_self(self) -> None:
        rt = ActorRuntime()
        ref = rt.spawn(Actor, actor_id="self")
        actor = rt.resolve(ref)
        assert actor is not None
        actor.link(ref)
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_double_link_is_idempotent(self) -> None:
        rt = ActorRuntime()
        target_ref = rt.spawn(Actor, actor_id="target")
        watcher_ref = rt.spawn(Actor, actor_id="watcher")
        w = rt.resolve(watcher_ref)
        assert w is not None
        w.link(target_ref)
        w.link(target_ref)
        assert len(rt._actors["target"]._watched_by) == 1
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_double_unlink_is_idempotent(self) -> None:
        rt = ActorRuntime()
        target_ref = rt.spawn(Actor, actor_id="target")
        watcher_ref = rt.spawn(Actor, actor_id="watcher")
        w = rt.resolve(watcher_ref)
        assert w is not None
        w.link(target_ref)
        w.unlink(target_ref)
        w.unlink(target_ref)
        assert len(rt._actors["target"]._watched_by) == 0
        await rt.shutdown()
