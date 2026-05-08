from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Coroutine

from core.agent_base import AgentBase
from core.message_bus import Message, MessageType

TaskHandler = Callable[[dict[str, Any]], Coroutine[Any, Any, Any]]


class TaskAgent(AgentBase):
    def __init__(
        self,
        agent_id: str,
        bus: Any,
        memory: Any,
        max_concurrent: int = 5,
        description: str = "Task execution worker",
    ) -> None:
        super().__init__(agent_id, bus, memory, description)
        self._max_concurrent = max_concurrent
        self._current_tasks: dict[str, asyncio.Task] = {}
        self._task_handlers: dict[str, TaskHandler] = {}
        self._completed = 0
        self._failed = 0

        self.on("execute_task", self._handle_execute_task)
        self.on("cancel_task", self._handle_cancel_task)

    def register_task_handler(self, task_name: str, handler: TaskHandler) -> None:
        self._task_handlers[task_name] = handler

    async def on_start(self) -> None:
        await self.send("orchestrator", "agent_register", {
            "agent_id": self.agent_id,
            "agent_type": "task_worker",
            "max_concurrent": self._max_concurrent,
        })
        asyncio.create_task(self._status_report_loop())

    async def _status_report_loop(self) -> None:
        while self._running:
            await self.report_status()
            await asyncio.sleep(8)

    async def _handle_execute_task(self, msg: Message) -> None:
        p = msg.payload
        task_id = p["task_id"]
        task_name = p.get("name", "")
        payload = p.get("payload", {})
        timeout = p.get("timeout", 300.0)

        if len(self._current_tasks) >= self._max_concurrent:
            await self.send("orchestrator", "task_result", {
                "task_id": task_id, "success": False,
                "error": f"Agent {self.agent_id} at max capacity",
            })
            return

        self._current_tasks[task_id] = asyncio.create_task(
            self._execute(task_id, task_name, payload, timeout)
        )

    async def _execute(self, task_id: str, task_name: str, payload: dict, timeout: float) -> None:
        start = time.time()
        try:
            handler = self._task_handlers.get(task_name)
            if handler:
                result = await asyncio.wait_for(handler(payload), timeout=timeout)
            else:
                result = await self._default_handler(task_name, payload, timeout)
            self._completed += 1
            await self.send("orchestrator", "task_result", {
                "task_id": task_id, "success": True,
                "result": result, "duration": time.time() - start,
            })
            self.logger.info("Task [%s] completed in %.2fs", task_id, time.time() - start)
        except asyncio.TimeoutError:
            self._failed += 1
            await self.send("orchestrator", "task_result", {
                "task_id": task_id, "success": False,
                "error": f"Timeout after {timeout}s",
            })
        except Exception as e:
            self._failed += 1
            await self.send("orchestrator", "task_result", {
                "task_id": task_id, "success": False, "error": str(e),
            })
            self.logger.exception("Task [%s] failed", task_id)
        finally:
            self._current_tasks.pop(task_id, None)

    async def _default_handler(self, task_name: str, payload: dict, timeout: float) -> Any:
        await asyncio.sleep(min(2.0, timeout / 10))
        return {"task": task_name, "status": "completed", "processed_payload_keys": list(payload.keys())}

    async def _handle_cancel_task(self, msg: Message) -> None:
        task_id = msg.payload.get("task_id")
        atask = self._current_tasks.get(task_id)
        if atask and not atask.done():
            atask.cancel()
            self.logger.info("Task [%s] cancelled", task_id)

    async def handle_message(self, msg: Message) -> None:
        self.logger.debug("TaskAgent received unhandled: %s", msg.action)
