from __future__ import annotations

import asyncio
from dataclasses import dataclass

import pytest

from kurokoio import Actor, ActorMessage, ActorRef, ActorRuntime, NoReplyError
from kurokoio.message import ActorCrashed
from tests.conftest import SpySupervisor, actor_ref


@dataclass(frozen=True)
class Ping(ActorMessage):
    text: str = ""


class TestActorRuntimeRegister:
    @pytest.mark.asyncio
    async def test_spawn_creates_ref_with_correct_parts(self) -> None:
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = rt.spawn(Actor, actor_id="echo")
        assert ref.node_id == "n1"
        assert ref.process_id == "p1"
        assert ref.actor_id == "echo"
        await rt.shutdown()

    def test_auto_generates_ids(self) -> None:
        rt1 = ActorRuntime()
        rt2 = ActorRuntime()
        assert rt1.node_id != rt2.node_id
        assert rt1.process_id != rt2.process_id

    @pytest.mark.asyncio
    async def test_spawn_registers_actor(self) -> None:
        rt = ActorRuntime()
        ref = rt.spawn(Actor, actor_id="dup")
        assert rt.resolve(ref) is not None
        await rt.shutdown()

    def test_unregister_not_public(self) -> None:
        rt = ActorRuntime()
        assert not hasattr(rt, "unregister")
        assert not hasattr(rt, "register")


class TestActorRuntimeSend:
    @pytest.mark.asyncio
    async def test_send_same_process(self) -> None:
        rt = ActorRuntime(node_id="n1", process_id="p1")
        done = asyncio.Event()

        class Spy(Actor):
            def __init__(self, runtime):
                super().__init__(runtime=runtime)
                self.received: list[ActorMessage] = []

            async def handle_message(self, message):
                self.received.append(message)
                done.set()

        ref = rt.spawn(Spy)
        msg = ActorCrashed(actor_id="test")
        rt.send(ref, msg)

        await asyncio.wait_for(done.wait(), timeout=5)
        actor = rt.resolve(ref)
        assert actor is not None
        assert len(actor.received) == 1
        assert actor.received[0] is msg

    def test_send_unregistered_actor_raises(self) -> None:
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = ActorRef("kurokoio://n1/p1/nobody")
        rt.send(ref, ActorCrashed(actor_id="test")) #проверить
        assert len(rt.dead_letters) == 1 #проверить
        assert rt.dead_letters[0].reason == "actor_not_found" #проверить

    def test_send_non_message_raises(self) -> None:
        rt = ActorRuntime()
        ref = actor_ref("unused")
        with pytest.raises(TypeError, match="Expected ActorMessage"):
            rt.send(ref, "not a message")

    def test_cross_node_raises(self) -> None:
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = ActorRef("kurokoio://n2/p1/a1")
        with pytest.raises(NotImplementedError, match="Cross-node"):
            rt.send(ref, ActorCrashed(actor_id="test"))

    def test_cross_process_raises(self) -> None:
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = ActorRef("kurokoio://n1/p2/a1")
        with pytest.raises(NotImplementedError, match="Cross-process"):
            rt.send(ref, ActorCrashed(actor_id="test"))


class TestActorRuntimeResolve:
    @pytest.mark.asyncio
    async def test_resolve_local(self) -> None:
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = rt.spawn(Actor, actor_id="local")
        resolved = rt.resolve(ref)
        assert resolved is not None
        assert resolved.actor_id == "local"
        await rt.shutdown()

    def test_resolve_remote(self) -> None:
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = ActorRef("kurokoio://n2/p1/a1")
        assert rt.resolve(ref) is None

    def test_resolve_wrong_process(self) -> None:
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = ActorRef("kurokoio://n1/p2/a1")
        assert rt.resolve(ref) is None


class TestActorRuntimeSendSync:
    @pytest.mark.asyncio
    async def test_send_sync_no_reply_raises(self) -> None:
        rt = ActorRuntime()

        class SilentActor(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                pass

        ref = rt.spawn(SilentActor, actor_id="silent")
        with pytest.raises(NoReplyError, match="did not reply"):
            await rt.send_sync(ref, Ping(text="ping"))
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_send_sync_full_roundtrip(self) -> None:
        rt = ActorRuntime()

        class Replier(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                self.reply(ActorCrashed(actor_id="pong"))

        ref = rt.spawn(Replier, actor_id="replier")
        result = await rt.send_sync(ref, Ping(text="ping"))
        assert isinstance(result, ActorCrashed)
        assert result.actor_id == "pong"
        await rt.shutdown()


class TestActorRuntimeShutdown:
    @pytest.mark.asyncio
    async def test_shutdown_clears_state(self) -> None:
        rt = ActorRuntime()
        rt.spawn(Actor, actor_id="temp")
        await rt.shutdown()
        assert len(rt._actors) == 0
        assert len(rt._pending_requests) == 0

    @pytest.mark.asyncio
    async def test_shutdown_cancels_pending_requests(self) -> None:
        rt = ActorRuntime()
        block = asyncio.Event()

        class Blocker(Actor):
            async def handle_message(self, message):
                await block.wait()

        ref = rt.spawn(Blocker, actor_id="blocker")
        task = asyncio.create_task(rt.send_sync(ref, Ping(text="ping")))

        await asyncio.sleep(0)
        await rt.shutdown()

        with pytest.raises(asyncio.CancelledError):
            await task


class TestActorRuntimeSpawn:
    @pytest.mark.asyncio
    async def test_spawn_creates_and_registers_actor(self) -> None:
        rt = ActorRuntime()
        ref = rt.spawn(Actor, actor_id="spawned")
        assert ref.actor_id == "spawned"
        assert rt.resolve(ref) is not None
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_spawn_tracks_task_in_loop_tasks(self) -> None:
        rt = ActorRuntime()
        rt.spawn(Actor)
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_duplicate_actor_id_overwrites(self) -> None:
        rt = ActorRuntime()
        ref = rt.spawn(Actor, actor_id="dup")
        rt.spawn(Actor, actor_id="dup")
        actor = rt.resolve(ref)
        assert actor is not None
        await rt.shutdown()


class TestActorRuntimeConcurrentSync:
    @pytest.mark.asyncio
    async def test_two_sequential_sync_requests(self) -> None:
        rt = ActorRuntime()

        class Worker(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, Ping):
                    self.reply(ActorCrashed(actor_id=message.text))

        ref = rt.spawn(Worker, actor_id="worker")
        r1 = await rt.send_sync(ref, Ping(text="a"))
        r2 = await rt.send_sync(ref, Ping(text="b"))

        assert isinstance(r1, ActorCrashed)
        assert isinstance(r2, ActorCrashed)
        assert r1.actor_id == "a"
        assert r2.actor_id == "b"
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_concurrent_requests_in_order(self) -> None:
        rt = ActorRuntime()

        class Worker(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, Ping):
                    self.reply(ActorCrashed(actor_id=message.text))

        ref = rt.spawn(Worker, actor_id="worker")
        t1 = asyncio.create_task(rt.send_sync(ref, Ping(text="a")))
        t2 = asyncio.create_task(rt.send_sync(ref, Ping(text="b")))

        r1, r2 = await t1, await t2

        assert isinstance(r1, ActorCrashed)
        assert isinstance(r2, ActorCrashed)
        assert r1.actor_id == "a"
        assert r2.actor_id == "b"
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_async_message_does_not_block_sync_queue(self) -> None:
        rt = ActorRuntime()
        done = asyncio.Event()

        class Worker(Actor):
            def __init__(self, runtime, **kwargs):
                super().__init__(runtime=runtime, **kwargs)
                self.async_received: list[ActorMessage] = []

            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, ActorCrashed):
                    self.async_received.append(message)
                    done.set()
                elif isinstance(message, Ping):
                    self.reply(ActorCrashed(actor_id=message.text))

        ref = rt.spawn(Worker, actor_id="worker")

        rt.send(ref, ActorCrashed(actor_id="async"))
        await asyncio.wait_for(done.wait(), timeout=5)

        result = await rt.send_sync(ref, Ping(text="sync"))
        assert result.actor_id == "sync"

        worker = rt.resolve(ref)
        assert worker is not None
        assert len(worker.async_received) == 1
        assert worker.async_received[0].actor_id == "async"
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_sync_queue_fifo_ordering(self) -> None:
        rt = ActorRuntime()

        class Worker(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, Ping):
                    self.reply(ActorCrashed(actor_id=message.text))

        ref = rt.spawn(Worker, actor_id="worker")

        # fire 3 sync requests concurrently
        t1 = asyncio.create_task(rt.send_sync(ref, Ping(text="1")))
        t2 = asyncio.create_task(rt.send_sync(ref, Ping(text="2")))
        t3 = asyncio.create_task(rt.send_sync(ref, Ping(text="3")))

        r1, r2, r3 = await t1, await t2, await t3

        assert r1.actor_id == "1"
        assert r2.actor_id == "2"
        assert r3.actor_id == "3"
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_crash_rejects_sync_request(self) -> None:
        rt = ActorRuntime()

        class CrashingWorker(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                raise RuntimeError("boom")

            async def handle_error(self, error: Exception) -> None:
                pass

        ref = rt.spawn(CrashingWorker, actor_id="worker")

        with pytest.raises(RuntimeError, match="boom"):
            await rt.send_sync(ref, Ping(text="crash"))

        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_double_reply_raises(self) -> None:
        rt = ActorRuntime()

        class Worker(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                self.reply(ActorCrashed(actor_id="first"))
                with pytest.raises(RuntimeError, match="No pending sync"):
                    self.reply(ActorCrashed(actor_id="second"))

        ref = rt.spawn(Worker, actor_id="worker")
        result = await rt.send_sync(ref, Ping(text="x"))
        assert result.actor_id == "first"
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_send_sync_to_self(self) -> None:
        rt = ActorRuntime()

        class Worker(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, Ping):
                    self.reply(ActorCrashed(actor_id=message.text))

        ref = rt.spawn(Worker, actor_id="worker")
        actor = rt.resolve(ref)
        assert actor is not None
        result = await actor.send_sync(ref, Ping(text="self"))
        assert result.actor_id == "self"
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_mutual_send_sync(self) -> None:
        rt = ActorRuntime()

        class Alice(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, Ping):
                    self.reply(ActorCrashed(actor_id=f"alice-{message.text}"))

        class Bob(Actor):
            def __init__(self, runtime, alice_ref, **kwargs):
                super().__init__(runtime=runtime, **kwargs)
                self._alice_ref = alice_ref

            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, Ping):
                    inner = await self.send_sync(
                        self._alice_ref, Ping(text=message.text)
                    )
                    self.reply(ActorCrashed(actor_id=f"bob-{inner.actor_id}"))

        alice_ref = rt.spawn(Alice, actor_id="alice")
        bob_ref = rt.spawn(Bob, actor_id="bob", alice_ref=alice_ref)

        result = await rt.send_sync(bob_ref, Ping(text="hello"))
        assert result.actor_id == "bob-alice-hello"
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_send_sync_timeout(self) -> None:
        rt = ActorRuntime()

        class SlowActor(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                await asyncio.sleep(10)

        ref = rt.spawn(SlowActor, actor_id="slow")
        with pytest.raises(asyncio.TimeoutError):
            await rt.send_sync(ref, Ping(text="x"), timeout=0.01)
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_send_sync_external_cancel(self) -> None:
        rt = ActorRuntime()

        class SlowActor(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                await asyncio.sleep(10)

        ref = rt.spawn(SlowActor, actor_id="slow")
        task = asyncio.create_task(rt.send_sync(ref, Ping(text="x")))

        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_stop_actor_rejects_pending_sync(self) -> None:
        rt = ActorRuntime()

        class SlowActor(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                await asyncio.sleep(10)

        ref = rt.spawn(SlowActor, actor_id="slow")
        task = asyncio.create_task(rt.send_sync(ref, Ping(text="x")))

        await asyncio.sleep(0)
        rt.stop_actor("slow")
        with pytest.raises(asyncio.CancelledError):
            await task
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_restart_actor_cleans_up_pending_sync(self) -> None:
        rt = ActorRuntime()

        class SlowActor(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                await asyncio.sleep(10)

        ref = rt.spawn(SlowActor, actor_id="slow")
        task = asyncio.create_task(rt.send_sync(ref, Ping(text="x")))

        await asyncio.sleep(0)
        rt.restart_actor(SlowActor, actor_id="slow")
        with pytest.raises(asyncio.CancelledError):
            await task
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_send_sync_to_stopped_actor_raises(self) -> None:
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = ActorRef("kurokoio://n1/p1/nobody")
        with pytest.raises(LookupError, match="not found"): #проверить
            await rt.send_sync(ref, Ping(text="x"))

    @pytest.mark.asyncio
    async def test_crash_rejects_all_pending_sync(self) -> None:
        rt = ActorRuntime()

        class CrashingWorker(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                raise RuntimeError("boom")

            async def handle_error(self, error: Exception) -> None:
                pass

        ref = rt.spawn(CrashingWorker, actor_id="worker")

        t1 = asyncio.create_task(rt.send_sync(ref, Ping(text="a")))
        t2 = asyncio.create_task(rt.send_sync(ref, Ping(text="b")))

        with pytest.raises(RuntimeError, match="boom"):
            await t1
        with pytest.raises(RuntimeError, match="boom"):
            await t2

        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_send_sync_non_message_raises(self) -> None:
        rt = ActorRuntime()
        ref = rt.spawn(Actor, actor_id="target")
        with pytest.raises(TypeError, match="Expected ActorMessage"):
            await rt.send_sync(ref, "not_a_message")
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_send_sync_to_dead_actor_raises(self) -> None:
        rt = ActorRuntime()

        class Crashing(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                raise RuntimeError("boom")

            async def handle_error(self, error: Exception) -> None:
                pass

        ref = rt.spawn(Crashing, actor_id="target")
        rt.send(ref, Ping(text="x"))
        await asyncio.sleep(0)
        with pytest.raises(RuntimeError, match="is not running"):
            await rt.send_sync(ref, Ping(text="x"))

    @pytest.mark.asyncio
    async def test_reject_sync_already_done(self) -> None:
        rt = ActorRuntime()

        class Replier(Actor):
            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, Ping):
                    self.reply(Ping(text="done"))

        ref = rt.spawn(Replier, actor_id="r")
        result = await rt.send_sync(ref, Ping(text="x"))
        assert isinstance(result, Ping)
        assert result.text == "done"
        await rt.shutdown()

    def test_kill_nonexistent_actor_noop(self) -> None:
        rt = ActorRuntime()
        rt.kill("nonexistent", ActorCrashed(actor_id="nonexistent"))

    @pytest.mark.asyncio
    async def test_kill_cleans_sync_queue(self) -> None:
        rt = ActorRuntime()
        ref = rt.spawn(Actor, actor_id="target")
        t = asyncio.create_task(rt.send_sync(ref, Ping(text="x")))
        await asyncio.sleep(0)
        rt.kill("target", ActorCrashed(actor_id="target"))
        t.cancel()
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_send_sync_timeout_zero(self) -> None:
        rt = ActorRuntime()

        class Slow(Actor):
            async def handle_message(self, message):
                await asyncio.sleep(10)

        ref = rt.spawn(Slow, actor_id="slow")
        with pytest.raises(asyncio.TimeoutError):
            await rt.send_sync(ref, Ping(text="x"), timeout=0)
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_stop_actor_twice_is_noop(self) -> None:
        rt = ActorRuntime()
        rt.spawn(Actor, actor_id="target")
        rt.stop_actor("target")
        rt.stop_actor("target")

    @pytest.mark.asyncio
    async def test_restart_actor_direct_call(self) -> None:
        rt = ActorRuntime()
        rt.spawn(Actor, actor_id="orig")
        rt.restart_actor(Actor, actor_id="orig")
        ref = ActorRef(f"kurokoio://{rt.node_id}/{rt.process_id}/orig")
        assert rt.resolve(ref) is not None
        await rt.shutdown()

    @pytest.mark.asyncio
    async def test_kill_notifies_supervisor(self) -> None:
        rt = ActorRuntime()
        sup_ref = rt.spawn(SpySupervisor, actor_id="sup")
        rt.spawn(Actor, actor_id="victim", supervisor=sup_ref)
        rt.kill("victim", ActorCrashed(actor_id="victim"))
        sup = rt.resolve(sup_ref)
        assert sup is not None
        await sup.wait_crashes()
        assert len(sup.crash_reports) == 1
        await rt.shutdown()
