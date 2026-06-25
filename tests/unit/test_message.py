from __future__ import annotations

from dataclasses import dataclass, field

import msgpack
import pytest

from kurokoio import ActorMessage, ActorRef, ActorRuntime
from kurokoio.message import ActorCrashed


@dataclass(frozen=True)
class EchoMessage(ActorMessage):
    text: str = ""
    reply_to: ActorRef | None = None


class TestActorMessageBase:
    def test_is_frozen(self) -> None:
        msg = ActorMessage()
        with pytest.raises(Exception):
            msg.__setattr__("_foo", 1)

    def test_msg_type_id_fully_qualified(self) -> None:
        assert ActorCrashed.msg_type_id() == "kurokoio.message.ActorCrashed"

    def test_msg_type_id_uses_module_and_qualname(self) -> None:
        assert EchoMessage.msg_type_id() == f"{EchoMessage.__module__}.EchoMessage"

    def test_no_global_subclasses_list(self) -> None:
        assert not hasattr(ActorMessage, "_subclasses")

    def test_message_has_auto_generated_ref(self) -> None:
        msg = ActorMessage()
        assert isinstance(msg.ref, str)
        assert len(msg.ref) == 32


class TestSerialization:
    def test_serialize_uses_msg_type_id(self) -> None:
        rt = ActorRuntime()
        rt.register_message_type(ActorCrashed)
        msg = ActorCrashed(actor_id="boom")
        raw = rt.serialize_message(msg)
        data = msgpack.unpackb(raw)
        assert data["_msg_type_id"] == "kurokoio.message.ActorCrashed"

    def test_roundtrip_actor_crashed(self) -> None:
        rt = ActorRuntime()
        rt.register_message_type(ActorCrashed)
        msg = ActorCrashed(actor_id="actor-123")
        raw = rt.serialize_message(msg)
        result = rt.deserialize_message(raw)
        assert isinstance(result, ActorCrashed)
        assert result == msg

    def test_roundtrip_with_actor_ref(self) -> None:
        rt = ActorRuntime()
        rt.register_message_type(EchoMessage)
        ref = ActorRef("kurokoio://n1/p1/a1")
        msg = EchoMessage(text="hello", reply_to=ref)
        raw = rt.serialize_message(msg)
        result = rt.deserialize_message(raw)
        assert isinstance(result, EchoMessage)
        assert result.text == "hello"
        assert result.reply_to == ref

    def test_roundtrip_no_ref(self) -> None:
        rt = ActorRuntime()
        rt.register_message_type(EchoMessage)
        msg = EchoMessage(text="world")
        raw = rt.serialize_message(msg)
        result = rt.deserialize_message(raw)
        assert result.text == "world"
        assert result.reply_to is None

    def test_deserialize_unknown_type_raises(self) -> None:
        rt = ActorRuntime()
        rt.register_message_type(EchoMessage)
        raw = rt.serialize_message(EchoMessage(text="test"))
        rt2 = ActorRuntime()
        with pytest.raises(KeyError):
            rt2.deserialize_message(raw)

    def test_deserialize_missing_optional_field_uses_default(self) -> None:
        @dataclass(frozen=True)
        class Msg(ActorMessage):
            required: str = ""
            optional: str = "default"

        rt = ActorRuntime()
        rt.register_message_type(Msg)
        raw = msgpack.packb({"_msg_type_id": Msg.msg_type_id(), "required": "hi"})
        result = rt.deserialize_message(raw)
        assert result.optional == "default"

    def test_deserialize_missing_field_uses_default(self) -> None:
        @dataclass(frozen=True)
        class Msg(ActorMessage):
            data: str = "default_value"

        rt = ActorRuntime()
        rt.register_message_type(Msg)
        raw = msgpack.packb({"_msg_type_id": Msg.msg_type_id()})
        result = rt.deserialize_message(raw)
        assert result.data == "default_value"


class TestMessageRegistry:
    def test_register_message_type(self) -> None:
        rt = ActorRuntime()
        rt.register_message_type(ActorCrashed)
        raw = rt.serialize_message(ActorCrashed(actor_id="test"))
        result = rt.deserialize_message(raw)
        assert isinstance(result, ActorCrashed)

    def test_separate_runtimes_dont_share_registries(self) -> None:
        rt1 = ActorRuntime()
        rt2 = ActorRuntime()

        @dataclass(frozen=True)
        class ExtraMsg(ActorMessage):
            pass

        rt1.register_message_type(ExtraMsg)
        raw = rt1.serialize_message(ExtraMsg())
        with pytest.raises(KeyError):
            rt2.deserialize_message(raw)

    def test_registry_starts_empty(self) -> None:
        rt = ActorRuntime()

        @dataclass(frozen=True)
        class UnknownMsg(ActorMessage):
            pass

        with pytest.raises(KeyError):
            rt.deserialize_message(rt.serialize_message(UnknownMsg()))

    def test_deserialize_with_default_factory(self) -> None:
        @dataclass(frozen=True)
        class Msg(ActorMessage):
            items: list = field(default_factory=list)

        rt = ActorRuntime()
        rt.register_message_type(Msg)
        raw = msgpack.packb({"_msg_type_id": Msg.msg_type_id()})
        result = rt.deserialize_message(raw)
        assert result.items == []

    def test_deserialize_non_dict_raises(self) -> None:
        rt = ActorRuntime()
        raw = msgpack.packb([1, 2, 3])
        with pytest.raises(TypeError, match="not a dict"):
            rt.deserialize_message(raw)
