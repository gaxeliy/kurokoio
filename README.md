# kurokoio

Actor framework for Python, inspired by Akka and Erlang/OTP.

## Concepts

An **actor** is a lightweight concurrent entity that processes messages sequentially through its mailbox. Actors form a supervision tree for fault tolerance.

- **Actor** — base class with mailbox (asyncio.Queue), lifecycle hooks, and error handling.
- **ActorRef** — lightweight reference to an actor, shaped as a URI: `kurokoio://node_id/process_id/actor_id`.
- **ActorMessage** — frozen dataclass; all messages between actors must inherit from it.
- **ActorRuntime** — manages node topology, message routing (same-process by reference).
- **SupervisorActor** — monitors children, collects crash reports, applies supervision strategy.
- **send_sync / reply** — request-response pattern with timeout and reply guarantee.
- **Linking** — watch other actors for termination, with trap_exit flag.

## Installation

```bash
uv add git+https://github.com/gaxeliy/kurokoio
```

## Quick Start

```python
import asyncio
from dataclasses import dataclass
from kurokoio import Actor, ActorMessage, ActorRuntime


@dataclass(frozen=True)
class Greet(ActorMessage):
    name: str = ""


class Greeter(Actor):
    async def handle_message(self, message: ActorMessage) -> None:
        if isinstance(message, Greet):
            print(f"Hello, {message.name}!")

    async def handle_error(self, error: Exception) -> None:
        pass


async def main():
    rt = ActorRuntime()
    ref = rt.spawn(Greeter, actor_id="greeter")
    rt.send(ref, Greet(name="World"))
    await asyncio.sleep(0)
    await rt.shutdown()

asyncio.run(main())
```

## Status

Early development. Core abstractions in place, cross-process and cross-node routing not yet implemented.
