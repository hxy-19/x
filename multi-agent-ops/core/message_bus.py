from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from dataclasses import dataclass, field, asdict
from enum import Enum, auto
from typing import Any, Callable, Coroutine

logger = logging.getLogger(__name__)


class MessageType(Enum):
    COMMAND = auto()
    EVENT = auto()
    QUERY = auto()
    RESPONSE = auto()
    HEARTBEAT = auto()
    ERROR = auto()
    BROADCAST = auto()


@dataclass
class Message:
    msg_type: MessageType
    sender: str
    receiver: str
    action: str
    payload: dict[str, Any] = field(default_factory=dict)
    msg_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    timestamp: float = field(default_factory=time.time)
    correlation_id: str | None = None
    reply_to: str | None = None

    def to_json(self) -> str:
        d = asdict(self)
        d["msg_type"] = self.msg_type.name
        return json.dumps(d, ensure_ascii=False)

    @classmethod
    def from_json(cls, raw: str) -> Message:
        d = json.loads(raw)
        d["msg_type"] = MessageType[d["msg_type"]]
        return cls(**d)


Handler = Callable[[Message], Coroutine[Any, Any, None]]


class MessageBus:
    def __init__(self) -> None:
        self._subscribers: dict[str, list[Handler]] = {}
        self._agent_queues: dict[str, asyncio.Queue[Message]] = {}
        self._history: list[Message] = []
        self._max_history = 5000

    def register_agent(self, agent_id: str) -> asyncio.Queue[Message]:
        q: asyncio.Queue[Message] = asyncio.Queue()
        self._agent_queues[agent_id] = q
        logger.info("Bus: agent [%s] registered", agent_id)
        return q

    def unregister_agent(self, agent_id: str) -> None:
        self._agent_queues.pop(agent_id, None)
        self._subscribers.pop(agent_id, None)
        logger.info("Bus: agent [%s] unregistered", agent_id)

    def subscribe(self, topic: str, handler: Handler) -> None:
        self._subscribers.setdefault(topic, []).append(handler)

    async def publish(self, message: Message) -> None:
        self._history.append(message)
        if len(self._history) > self._max_history:
            self._history = self._history[-self._max_history:]

        if message.receiver == "*":
            for agent_id, q in self._agent_queues.items():
                if agent_id != message.sender:
                    await q.put(message)
        elif message.receiver in self._agent_queues:
            await self._agent_queues[message.receiver].put(message)
        else:
            logger.warning("Bus: receiver [%s] not found, msg dropped: %s",
                           message.receiver, message.action)

        for handler in self._subscribers.get(message.action, []):
            try:
                await handler(message)
            except Exception:
                logger.exception("Bus: handler error for topic [%s]", message.action)

    async def request(self, message: Message, timeout: float = 30.0) -> Message | None:
        reply_q: asyncio.Queue[Message] = asyncio.Queue()
        correlation_id = uuid.uuid4().hex[:12]
        message.correlation_id = correlation_id
        original_receiver = message.receiver

        temp_topic = f"_reply_{correlation_id}"

        async def _catch_reply(msg: Message) -> None:
            if msg.correlation_id == correlation_id:
                await reply_q.put(msg)

        self.subscribe(temp_topic, _catch_reply)
        message.reply_to = temp_topic
        await self.publish(message)

        try:
            return await asyncio.wait_for(reply_q.get(), timeout=timeout)
        except asyncio.TimeoutError:
            logger.warning("Bus: request timeout for [%s] -> [%s]",
                           message.sender, original_receiver)
            return None
        finally:
            handlers = self._subscribers.get(temp_topic, [])
            if _catch_reply in handlers:
                handlers.remove(_catch_reply)

    def get_history(self, limit: int = 100) -> list[dict]:
        return [json.loads(m.to_json()) for m in self._history[-limit:]]
