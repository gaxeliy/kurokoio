from __future__ import annotations

_SCHEME = "kurokoio://"


class ActorRef:
    __slots__ = ("_actor_id", "_node_id", "_process_id", "_uri")
    __match_args__ = ("node_id", "process_id", "actor_id")

    def __init__(self, uri: str) -> None:
        if not uri.startswith(_SCHEME):
            raise ValueError(
                f"Invalid ActorRef URI: must start with {_SCHEME!r}, got {uri!r}",
            )
        body = uri[len(_SCHEME) :]
        parts = body.split("/")
        if len(parts) != 3:
            raise ValueError(
                f"Invalid ActorRef URI: expected 3 path segments "
                f"(node/process/actor), got {len(parts)} in {uri!r}",
            )
        if not all(parts):
            raise ValueError(
                f"Invalid ActorRef URI: path segments must not be empty in {uri!r}",
            )
        self._uri = uri
        self._node_id = parts[0]
        self._process_id = parts[1]
        self._actor_id = parts[2]

    @property
    def node_id(self) -> str:
        return self._node_id

    @property
    def process_id(self) -> str:
        return self._process_id

    @property
    def actor_id(self) -> str:
        return self._actor_id

    @property
    def uri(self) -> str:
        return self._uri

    def __str__(self) -> str:
        return self._uri

    def __repr__(self) -> str:
        return f"ActorRef({self._uri!r})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ActorRef):
            return NotImplemented
        return self._uri == other._uri

    def __hash__(self) -> int:
        return hash(self._uri)
