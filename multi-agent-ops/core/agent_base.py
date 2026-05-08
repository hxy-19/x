from __future__ import annotations

import asyncio
import logging
import time
from abc import ABC, abstractmethod
from typing import Any

from .message_bus import MessageBus, Message, MessageType
from .shared_memory import SharedMemory


class AgentBase(ABC):
    def __init__(
        self,
        agent_id: str,
        bus: MessageBus,
        memory: SharedMemory,
        description: str = "",
    ) -> None:
        self.agent_id = agent_id
        self.bus = bus
        self.memory = memory
        self.description = description
        self.logger = logging.getLogger(f"agent.{agent_id}")
        self._inbox: asyncio.Queue[Message] = bus.register_agent(agent_id)
        self._running = False
        self._task: asyncio.Task | None = None
        self._started_at: float | None = None
        self._processed_count = 0
        self._error_count = 0
        self._action_handlers: dict[str, Any] = {}

    def on(self, action: str, handler: Any) -> None:
        self._action_handlers[action] = handler

    async def start(self) -> None:
        self._running = True
        self._started_at = time.time()
        self._task = asyncio.create_task(self._run_loop())
        self.logger.info("[%s] started", self.agent_id)

    async def stop(self) -> None:
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self.bus.unregister_agent(self.agent_id)
        self.logger.info("[%s] stopped", self.agent_id)

    async def _run_loop(self) -> None:
        await self.on_start()
        while self._running:
            try:
                msg = await asyncio.wait_for(self._inbox.get(), timeout=1.0)
                await self._dispatch(msg)
                self._processed_count += 1
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                break
            except Exception:
                self._error_count += 1
                self.logger.exception("[%s] error in run loop", self.agent_id)
        await self.on_stop()

    async def _dispatch(self, msg: Message) -> None:
        if msg.msg_type == MessageType.HEARTBEAT:
            await self.send(msg.sender, "heartbeat_ack", {"agent_id": self.agent_id, "status": "alive"})
            return
        handler = self._action_handlers.get(msg.action)
        if handler:
            try:
                await handler(msg)
            except Exception as e:
                self.logger.exception("[%s] handler error for action [%s]", self.agent_id, msg.action)
                await self.send(msg.sender, "error", {
                    "original_action": msg.action, "error": str(e),
                }, msg_type=MessageType.ERROR)
        else:
            await self.handle_message(msg)

    async def send(
        self,
        receiver: str,
        action: str,
        payload: dict[str, Any] | None = None,
        msg_type: MessageType = MessageType.COMMAND,
        correlation_id: str | None = None,
    ) -> None:
        msg = Message(
            msg_type=msg_type,
            sender=self.agent_id,
            receiver=receiver,
            action=action,
            payload=payload or {},
            correlation_id=correlation_id,
        )
        await self.bus.publish(msg)

    async def broadcast(self, action: str, payload: dict[str, Any] | None = None) -> None:
        await self.send("*", action, payload, msg_type=MessageType.BROADCAST)

    async def request(
        self,
        receiver: str,
        action: str,
        payload: dict[str, Any] | None = None,
        timeout: float = 30.0,
    ) -> Message | None:
        msg = Message(
            msg_type=MessageType.QUERY,
            sender=self.agent_id,
            receiver=receiver,
            action=action,
            payload=payload or {},
        )
        return await self.bus.request(msg, timeout=timeout)

    async def report_status(self) -> None:
        await self.send("orchestrator", "agent_status", {
            "agent_id": self.agent_id,
            "status": "running" if self._running else "stopped",
            "uptime": time.time() - self._started_at if self._started_at else 0,
            "processed": self._processed_count,
            "errors": self._error_count,
            "inbox_size": self._inbox.qsize(),
        })

    @abstractmethod
    async def handle_message(self, msg: Message) -> None:
        ...

    async def on_start(self) -> None:
        pass

    async def on_stop(self) -> None:
        pass

    @property
    def stats(self) -> dict[str, Any]:
        return {
            "agent_id": self.agent_id,
            "running": self._running,
            "processed": self._processed_count,
            "errors": self._error_count,
            "uptime": time.time() - self._started_at if self._started_at else 0,
        }
