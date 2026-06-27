from __future__ import annotations

import uuid
from dataclasses import MISSING, dataclass, field, fields
from typing import get_args, get_origin

import msgpack

from .ref import ActorRef


@dataclass(frozen=True)
class ActorMessage:
    ref: str = field(default_factory=lambda: uuid.uuid4().hex)

    @classmethod
    def msg_type_id(cls) -> str:
        return f"{cls.__module__}.{cls.__qualname__}"


@dataclass(frozen=True)
class ActorCrashed(ActorMessage):
    actor_id: str = ""


@dataclass(frozen=True)
class ActorTerminated(ActorMessage):
    actor_id: str = ""

@dataclass(frozen=True)
class DeadLetter(ActorMessage):
    target: ActorRef | None = None
    payload: ActorMessage | None = None
    reason: str = ""


def _type_contains_actor_ref(tp: type | str) -> bool:
    if isinstance(tp, str):
        return _string_annotation_contains_actor_ref(tp)
    if tp is ActorRef:
        return True
    origin = get_origin(tp)
    if origin is not None:
        return any(_type_contains_actor_ref(a) for a in get_args(tp))
    return False


def _string_annotation_contains_actor_ref(annotation: str) -> bool:
    for token in (
        annotation.replace("|", " ").replace("[", " ").replace("]", " ").split()
    ):
        if token == "ActorRef":
            return True
    return False


def serialize_message(msg: ActorMessage) -> bytes:
    data: dict = {"_msg_type_id": msg.msg_type_id()}
    for f in fields(msg):
        value = getattr(msg, f.name)
        if isinstance(value, ActorRef):
            data[f.name] = value.uri
        else:
            data[f.name] = value
    return msgpack.packb(data)


def deserialize_message(
    raw: bytes,
    registry: dict[str, type[ActorMessage]],
) -> ActorMessage:
    data = msgpack.unpackb(raw, strict_map_key=False)
    if not isinstance(data, dict):
        raise TypeError("Deserialized message is not a dict")
    type_id: str = data.pop("_msg_type_id")
    msg_cls = registry[type_id]

    kwargs: dict = {}
    for f in fields(msg_cls):
        if f.name in data:
            value = data[f.name]
            if value is not None and _type_contains_actor_ref(f.type):
                kwargs[f.name] = ActorRef(value)
            else:
                kwargs[f.name] = value
        elif f.default is not MISSING:
            kwargs[f.name] = f.default
        elif f.default_factory is not MISSING:
            kwargs[f.name] = f.default_factory()
        else:
            raise KeyError(
                f"Missing required field {f.name!r} for message type {type_id}",
            )

    return msg_cls(**kwargs)
