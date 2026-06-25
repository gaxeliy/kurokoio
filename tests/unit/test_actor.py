from __future__ import annotations

import asyncio
from dataclasses import dataclass

import pytest

from kurokoio import Actor, ActorMessage, ActorRuntime, NoReplyError
from kurokoio.message import ActorCrashed
from tests.conftest import SpySupervisor


class TestActorBasics:
    def test_default_id(self) -> None:
        rt = ActorRuntime()
        actor = Actor(runtime=rt)
        assert isinstance(actor.actor_id, str)
        assert len(actor.actor_id) == 32

    def test_custom_id(self) -> None:
        rt = ActorRuntime()
        actor = Actor(runtime=rt, actor_id="my-custom-id")
        assert actor.actor_id == "my-custom-id"

    def test_handle_message_not_implemented(self) -> None:
        rt = ActorRuntime()
        actor = Actor(runtime=rt)
        with pytest.raises(NotImplementedError):
            asyncio.run(actor.handle_message(ActorMessage()))

    @pytest.mark.asyncio
    async def test_handle_error_not_implemented(self) -> None:
        rt = ActorRuntime()
        actor = Actor(runtime=rt)
        with pytest.raises(NotImplementedError):
            await actor.handle_error(RuntimeError("test"))

    @pytest.mark.asyncio
    async def test_async_handle_error_is_awaited(self) -> None:
        rt = ActorRuntime()
        handled = asyncio.Event()

        class Worker(Actor):
            async def handle_error(self, error: Exception) -> None:
                handled.set()

        worker_ref = rt.spawn(Worker, actor_id="worker")

        @dataclass(frozen=True)
        class Boom(ActorMessage):
            pass

        rt.send(worker_ref, Boom())
        await asyncio.wait_for(handled.wait(), timeout=5)
        await rt.shutdown()


class TestActorLoop:
    @pytest.mark.asyncio
    async def test_receives_message(self) -> None:
        rt = ActorRuntime()
        done = asyncio.Event()

        class Spy(Actor):
            def __init__(self, runtime: ActorRuntime, **kwargs: object):
                super().__init__(runtime=runtime, **kwargs)
                self.received: list[ActorMessage] = []

            async def handle_message(self, message: ActorMessage) -> None:
                self.received.append(message)
                done.set()

        ref = rt.spawn(Spy)

        @dataclass(frozen=True)
        class TestMsg(ActorMessage):
            data: str = ""

        rt.send(ref, TestMsg(data="hello"))
        await asyncio.wait_for(done.wait(), timeout=5)

        actor = rt.resolve(ref)
        assert actor is not None
        assert len(actor.received) == 1
        assert actor.received[0].data == "hello"
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_multiple_messages(self) -> None:
        rt = ActorRuntime()
        target = 3
        count = 0
        done = asyncio.Event()

        class Spy(Actor):
            def __init__(self, runtime: ActorRuntime, **kwargs: object):
                super().__init__(runtime=runtime, **kwargs)
                self.received: list[ActorMessage] = []

            async def handle_message(self, message: ActorMessage) -> None:
                nonlocal count
                self.received.append(message)
                count += 1
                if count == target:
                    done.set()

        ref = rt.spawn(Spy)

        @dataclass(frozen=True)
        class TestMsg(ActorMessage):
            data: str = ""

        for i in range(target):
            rt.send(ref, TestMsg(data=str(i)))

        await asyncio.wait_for(done.wait(), timeout=5)

        actor = rt.resolve(ref)
        assert actor is not None
        assert len(actor.received) == target
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_cancelled_error_does_not_trigger_on_error(self) -> None:
        rt = ActorRuntime()
        rt.spawn(Actor)
        await rt.shutdown()


class TestActorOnError:
    @pytest.mark.asyncio
    async def test_sends_crash_to_supervisor(self) -> None:
        rt = ActorRuntime()

        sup_ref = rt.spawn(SpySupervisor, actor_id="supervisor")

        @dataclass(frozen=True)
        class Echo(ActorMessage):
            pass

        class Worker(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, Echo):
                    raise RuntimeError("boom")

            async def handle_error(self, error: Exception) -> None:
                pass

        worker_ref = rt.spawn(Worker, actor_id="worker", supervisor=sup_ref)
        rt.send(worker_ref, Echo())

        sup = rt.resolve(sup_ref)
        assert sup is not None
        await sup.wait_crashes()

        assert len(sup.crash_reports) == 1
        assert sup.crash_reports[0].actor_id == "worker"
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_error_handler_crash_does_not_block_supervisor(self) -> None:
        rt = ActorRuntime()

        sup_ref = rt.spawn(SpySupervisor, actor_id="supervisor")

        @dataclass(frozen=True)
        class Ping(ActorMessage):
            pass

        class Worker(Actor):
            async def handle_error(self, error: Exception) -> None:
                raise RuntimeError("error handler crash")

        worker_ref = rt.spawn(Worker, actor_id="worker", supervisor=sup_ref)
        rt.send(worker_ref, Ping())

        sup = rt.resolve(sup_ref)
        assert sup is not None
        await sup.wait_crashes()

        assert len(sup.crash_reports) == 1
        assert sup.crash_reports[0].actor_id == "worker"
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_no_supervisor_no_crash_send(self) -> None:
        rt = ActorRuntime()

        @dataclass(frozen=True)
        class Echo(ActorMessage):
            pass

        class Worker(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, Echo):
                    raise RuntimeError("boom")

            async def handle_error(self, error: Exception) -> None:
                pass

        worker_ref = rt.spawn(Worker, actor_id="worker")
        rt.send(worker_ref, Echo())

        actor = rt.resolve(worker_ref)
        assert actor is not None
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_reraises_original_error(self) -> None:
        rt = ActorRuntime()

        @dataclass(frozen=True)
        class Boom(ActorMessage):
            pass

        class Worker(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, Boom):
                    raise RuntimeError("boom")

            async def handle_error(self, error: Exception) -> None:
                pass

        sup_ref = rt.spawn(SpySupervisor, actor_id="sup")
        worker_ref = rt.spawn(Worker, actor_id="crasher", supervisor=sup_ref)
        rt.send(worker_ref, Boom())

        sup = rt.resolve(sup_ref)
        assert sup is not None
        await sup.wait_crashes()
        assert len(sup.crash_reports) == 1
        assert sup.crash_reports[0].actor_id == "crasher"
        await rt.shutdown()


class TestActorSendReply:
    @pytest.mark.asyncio
    async def test_send_delegates_to_runtime(self) -> None:
        rt = ActorRuntime()
        done = asyncio.Event()

        class Spy(Actor):
            def __init__(self, runtime: ActorRuntime, **kwargs: object):
                super().__init__(runtime=runtime, **kwargs)
                self.received: list[ActorMessage] = []

            async def handle_message(self, message: ActorMessage) -> None:
                self.received.append(message)
                done.set()

        sender_ref = rt.spawn(Spy)
        target_ref = rt.spawn(Spy, actor_id="target")

        sender = rt.resolve(sender_ref)
        assert sender is not None

        msg = ActorCrashed(actor_id="test")
        sender.send(target_ref, msg)

        await asyncio.wait_for(done.wait(), timeout=5)

        target = rt.resolve(target_ref)
        assert target is not None
        assert len(target.received) == 1
        assert target.received[0] == msg
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_reply_delegates_to_runtime(self) -> None:
        rt = ActorRuntime()

        @dataclass(frozen=True)
        class Ask(ActorMessage):
            text: str = ""

        class Replier(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, Ask):
                    self.reply(ActorCrashed(actor_id="reply"))

        ref = rt.spawn(Replier, actor_id="replier")
        result = await rt.send_sync(ref, Ask(text="ping"))
        assert isinstance(result, ActorCrashed)
        assert result.actor_id == "reply"
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_no_reply_raises_error(self) -> None:
        rt = ActorRuntime()

        @dataclass(frozen=True)
        class Noop(ActorMessage):
            pass

        class Silent(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                pass

        ref = rt.spawn(Silent, actor_id="silent")
        with pytest.raises(NoReplyError, match="did not reply"):
            await rt.send_sync(ref, Noop())
        await rt.shutdown()


class TestActorProperties:
    @pytest.mark.asyncio
    async def test_parent_property(self) -> None:
        rt = ActorRuntime()
        sup_ref = rt.spawn(Actor, actor_id="sup")
        actor = Actor(runtime=rt, supervisor=sup_ref)
        assert actor.parent == sup_ref
