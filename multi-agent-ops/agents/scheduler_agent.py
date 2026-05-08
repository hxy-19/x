from __future__ import annotations

import asyncio
import time
from typing import Any

from core.agent_base import AgentBase
from core.message_bus import Message


class SchedulerAgent(AgentBase):
    def __init__(
        self,
        agent_id: str,
        bus: Any,
        memory: Any,
        description: str = "Task scheduling agent",
    ) -> None:
        super().__init__(agent_id, bus, memory, description)
        self._schedules: dict[str, dict] = {}
        self._running_schedules: dict[str, asyncio.Task] = {}

        self.on("add_schedule", self._handle_add_schedule)
        self.on("remove_schedule", self._handle_remove_schedule)
        self.on("list_schedules", self._handle_list_schedules)
        self.on("pause_schedule", self._handle_pause_schedule)
        self.on("resume_schedule", self._handle_resume_schedule)

    async def on_start(self) -> None:
        await self.send("orchestrator", "agent_register", {
            "agent_id": self.agent_id,
            "agent_type": "scheduler",
        })
        asyncio.create_task(self._tick_loop())

    async def _tick_loop(self) -> None:
        while self._running:
            now = time.time()
            for sched_id, sched in list(self._schedules.items()):
                if not sched.get("enabled", True):
                    continue
                if sched.get("paused", False):
                    continue
                last_run = sched.get("last_run", 0)
                interval = sched.get("interval", 60)
                if now - last_run >= interval:
                    sched["last_run"] = now
                    sched["run_count"] = sched.get("run_count", 0) + 1
                    asyncio.create_task(self._fire_schedule(sched_id, sched))
            await asyncio.sleep(1)

    async def _fire_schedule(self, sched_id: str, sched: dict) -> None:
        self.logger.info("Firing schedule [%s] (%s), run #%d",
                         sched_id, sched.get("name"), sched.get("run_count", 0))
        task_config = sched.get("task", {})
        await self.send("orchestrator", "submit_task", {
            "name": task_config.get("name", "scheduled_task"),
            "payload": {
                **task_config.get("payload", {}),
                "schedule_id": sched_id,
                "scheduled_run": sched.get("run_count", 0),
            },
            "priority": task_config.get("priority", "MEDIUM"),
            "tags": task_config.get("tags", []) + ["scheduled"],
        })

    async def _handle_add_schedule(self, msg: Message) -> None:
        import uuid
        p = msg.payload
        sched_id = uuid.uuid4().hex[:10]
        self._schedules[sched_id] = {
            "name": p.get("name", "unnamed"),
            "interval": p.get("interval", 60),
            "task": p.get("task", {}),
            "enabled": True,
            "paused": False,
            "created_at": time.time(),
            "created_by": msg.sender,
            "last_run": 0,
            "run_count": 0,
            "cron_expr": p.get("cron_expr"),
        }
        await self.send(msg.sender, "schedule_added", {"schedule_id": sched_id})
        self.logger.info("Schedule [%s] added: %s (interval=%ds)",
                         sched_id, p.get("name"), p.get("interval", 60))

    async def _handle_remove_schedule(self, msg: Message) -> None:
        sched_id = msg.payload.get("schedule_id")
        if sched_id in self._schedules:
            del self._schedules[sched_id]
            atask = self._running_schedules.pop(sched_id, None)
            if atask:
                atask.cancel()
            await self.send(msg.sender, "schedule_removed", {"schedule_id": sched_id})

    async def _handle_list_schedules(self, msg: Message) -> None:
        schedules = []
        for sid, s in self._schedules.items():
            schedules.append({
                "schedule_id": sid, "name": s["name"],
                "interval": s["interval"], "enabled": s["enabled"],
                "paused": s.get("paused", False), "run_count": s["run_count"],
                "last_run": s["last_run"],
            })
        await self.send(msg.sender, "schedules_list", {"schedules": schedules})

    async def _handle_pause_schedule(self, msg: Message) -> None:
        sched_id = msg.payload.get("schedule_id")
        if sched_id in self._schedules:
            self._schedules[sched_id]["paused"] = True
            await self.send(msg.sender, "schedule_paused", {"schedule_id": sched_id})

    async def _handle_resume_schedule(self, msg: Message) -> None:
        sched_id = msg.payload.get("schedule_id")
        if sched_id in self._schedules:
            self._schedules[sched_id]["paused"] = False
            await self.send(msg.sender, "schedule_resumed", {"schedule_id": sched_id})

    async def handle_message(self, msg: Message) -> None:
        self.logger.debug("SchedulerAgent received unhandled: %s", msg.action)
