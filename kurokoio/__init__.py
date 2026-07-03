"""kurokoio  -  actor framework for Python, inspired by Akka and Erlang/OTP."""

from .actor import Actor
from .exceptions import ActorError, NoReplyError
from .message import ActorMessage, ActorTerminated
from .ref import ActorRef
from .runtime import ActorRuntime
from .supervision import (
    EscalateStrategy,
    RestartStrategy,
    StopStrategy,
    SupervisionStrategy,
)
from .supervisor import SupervisorActor

__all__ = [
    "Actor",
    "ActorError",
    "ActorMessage",
    "ActorRef",
    "ActorRuntime",
    "ActorTerminated",
    "EscalateStrategy",
    "NoReplyError",
    "RestartStrategy",
    "StopStrategy",
    "SupervisionStrategy",
    "SupervisorActor",
]
