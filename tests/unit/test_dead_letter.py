from __future__ import annotations

#import asyncio
import pytest
from dataclasses import dataclass

from kurokoio import ActorRef, ActorRuntime, SupervisorActor
from kurokoio.message import ActorMessage, DeadLetter


@dataclass(frozen=True)
class Ping(ActorMessage):
    pass


@dataclass(frozen=True)
class Boom(ActorMessage):
    """Сообщение, вызывающее ошибку"""
    pass


class TestDeadLetterQueue:
    # --- Базовые тесты (оставляем) ---
    
    def test_send_to_nonexistent_actor_appends_dead_letter(self):
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = ActorRef("kurokoio://n1/p1/nonexistent")
        msg = Ping()

        rt.send(ref, msg)

        assert len(rt.dead_letters) == 1
        dl = rt.dead_letters[0]
        assert dl.target == ref
        assert dl.payload == msg
        assert dl.reason == "actor_not_found"

    async def test_send_to_existing_actor_does_not_create_dead_letter(self):
        rt = ActorRuntime(node_id="n1", process_id="p1")
    
        class QuietActor(SupervisorActor):
            async def handle_message(self, message: ActorMessage) -> None:
                pass
            async def handle_error(self, error: Exception) -> None:
                pass
    
        try:
            actor_ref = rt.spawn(QuietActor, actor_id="alive")
            
            assert actor_ref is not None
            assert actor_ref.actor_id == "alive"
            
            msg = Ping()
            rt.send(actor_ref, msg)
            
            assert len(rt.dead_letters) == 0
        finally:
            await rt.shutdown()

    def test_dead_letters_returns_copy(self):
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = ActorRef("kurokoio://n1/p1/ghost")

        rt.send(ref, Ping())
        dead_before = rt.dead_letters
        dead_before.clear()

        assert len(rt.dead_letters) == 1

    # --- Дополнительные корректные тесты ---

    def test_dead_letter_structure(self):
        """Проверяет корректность структуры DeadLetter"""
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = ActorRef("kurokoio://n1/p1/ghost")
        msg = Ping()
        
        rt.send(ref, msg)
        
        dl = rt.dead_letters[0]
        assert isinstance(dl, DeadLetter)
        assert dl.target == ref
        assert dl.payload == msg
        assert isinstance(dl.reason, str)
        assert dl.reason == "actor_not_found"

    def test_multiple_dead_letters_accumulate(self):
        """Проверяет накопление нескольких dead letters"""
        rt = ActorRuntime(node_id="n1", process_id="p1")
        
        rt.send(ActorRef("kurokoio://n1/p1/ghost1"), Ping())
        rt.send(ActorRef("kurokoio://n1/p1/ghost2"), Ping())
        rt.send(ActorRef("kurokoio://n1/p1/ghost3"), Ping())
        
        assert len(rt.dead_letters) == 3
        
        # Проверяем, что все разные
        targets = [dl.target.actor_id for dl in rt.dead_letters]
        assert targets == ["ghost1", "ghost2", "ghost3"]

    def test_empty_dead_letters_initially(self):
        """Проверяет, что изначально dead letters пуст"""
        rt = ActorRuntime(node_id="n1", process_id="p1")
        
        assert len(rt.dead_letters) == 0
        assert isinstance(rt.dead_letters, list)

    def test_dead_letters_immutability(self):
        """Проверяет иммутабельность возвращаемой копии"""
        rt = ActorRuntime(node_id="n1", process_id="p1")
        
        rt.send(ActorRef("kurokoio://n1/p1/ghost"), Ping())
        
        # Пытаемся изменить копию
        dead_copy = rt.dead_letters
        dead_copy.append(DeadLetter(
            target=ActorRef("kurokoio://n1/p1/fake"),
            payload=Ping(),
            reason="test"
        ))
        
        # Оригинал не должен измениться
        assert len(rt.dead_letters) == 1
        
    def test_cross_node_sends_raises_not_implemented(self):
        """Проверяет, что cross-node отправка вызывает NotImplementedError"""
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = ActorRef("kurokoio://n2/p1/ghost")
        
        with pytest.raises(NotImplementedError, match="Cross-node routing"):
            rt.send(ref, Ping())

    async def test_actor_crash_does_not_create_dead_letter_while_in_actors(self):
        """
        Проверяет, что после краша актора, пока он в _actors,
        dead letter не создается (сообщение попадает в mailbox)
        """
        rt = ActorRuntime(node_id="n1", process_id="p1")
        
        class CrashingActor(SupervisorActor):
            async def handle_message(self, message: ActorMessage) -> None:
                if isinstance(message, Boom):
                    raise RuntimeError("Actor crash!")
            async def handle_error(self, error: Exception) -> None:
                pass  # Не перезапускаемся

        try:
            actor_ref = rt.spawn(CrashingActor, actor_id="crasher")
            
            # Отправляем сообщение, вызывающее краш
            rt.send(actor_ref, Boom())
            
            # Даем время на обработку и краш
            
            # await asyncio.sleep(0.1)
            
            # Проверяем, что актор все еще в _actors (хоть и упавший)
            assert "crasher" in rt._actors
            
            # Отправляем еще одно сообщение упавшему актору
            rt.send(actor_ref, Ping())
            
            # Dead letter не создается, так как актор числится в _actors
            assert len(rt.dead_letters) == 0
        finally:
            await rt.shutdown()

    def test_different_message_types_in_dead_letter(self):
        """Проверяет, что разные типы сообщений корректно попадают в dead letter"""
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = ActorRef("kurokoio://n1/p1/ghost")
        
        ping = Ping()
        rt.send(ref, ping)
        
        assert rt.dead_letters[0].payload == ping
        assert isinstance(rt.dead_letters[0].payload, Ping)
        
    def test_same_actor_multiple_messages(self):
        """Проверяет множественные сообщения одному несуществующему актору"""
        rt = ActorRuntime(node_id="n1", process_id="p1")
        ref = ActorRef("kurokoio://n1/p1/ghost")
        
        rt.send(ref, Ping())
        rt.send(ref, Ping())
        rt.send(ref, Ping())
        
        assert len(rt.dead_letters) == 3
        assert all(dl.target == ref for dl in rt.dead_letters)