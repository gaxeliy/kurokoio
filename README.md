# kurokoio

Actor framework for Python, inspired by Akka and Erlang/OTP.

## Concepts

An **actor** is a lightweight concurrent entity that processes messages sequentially through its mailbox. Actors form a supervision tree for fault tolerance.

- **Actor** — base class with mailbox (asyncio.Queue), lifecycle hooks, and error handling.
- **ActorRef** — lightweight reference to an actor, shaped as a URI: `kurokoio://node_id/process_id/actor_id`.
- **ActorMessage** — frozen dataclass; all messages between actors must inherit from it.
- **ActorRuntime** — manages node topology, message routing, and connections (same-process by reference, cross-process via Unix sockets, cross-node via WebSockets; serialized with msgpack).
- **SupervisorActor** — monitors children, collects crash reports, applies supervision strategy.

## Quick Start

```python
import asyncio
from dataclasses import dataclass
from kurokoio import Actor, ActorMessage, ActorRuntime, SupervisorActor


@dataclass(frozen=True)
class Greet(ActorMessage):
    name: str = ""


class Greeter(Actor):
    async def handle_message(self, message: ActorMessage) -> None:
        if isinstance(message, Greet):
            print(f"Hello, {message.name}!")
```

## Installation

```bash
uv add msgpack kurokoio
```

## Status

Early development. Core abstractions in place, cross-process and cross-node routing not yet implemented.
