from __future__ import annotations

import asyncio
import time
import uuid
from typing import Any

from core.agent_base import AgentBase
from core.message_bus import Message, MessageType
from core.task import Task, TaskStatus, TaskPriority


class OrchestratorAgent(AgentBase):
    def __init__(self, agent_id: str, bus: Any, memory: Any, description: str = "Central orchestrator") -> None:
        super().__init__(agent_id, bus, memory, description)
        self._tasks: dict[str, Task] = {}
        self._agent_registry: dict[str, dict] = {}
        self._task_queue: asyncio.Queue[str] = asyncio.Queue()
        self._workflow_templates: dict[str, list[dict]] = {}

        self.on("submit_task", self._handle_submit_task)
        self.on("task_result", self._handle_task_result)
        self.on("agent_register", self._handle_agent_register)
        self.on("agent_status", self._handle_agent_status)
        self.on("list_tasks", self._handle_list_tasks)
        self.on("get_status", self._handle_get_status)
        self.on("cancel_task", self._handle_cancel_task)
        self.on("submit_workflow", self._handle_submit_workflow)

    async def on_start(self) -> None:
        await self.memory.set("system_start_time", time.time(), owner=self.agent_id)
        await self.memory.set("tasks_total", 0, owner=self.agent_id)
        await self.memory.set("tasks_success", 0, owner=self.agent_id)
        await self.memory.set("tasks_failed", 0, owner=self.agent_id)
        asyncio.create_task(self._dispatch_loop())
        asyncio.create_task(self._heartbeat_loop())
        self.logger.info("Orchestrator started, dispatch loop running")

    async def _heartbeat_loop(self) -> None:
        while self._running:
            for agent_id in list(self._agent_registry.keys()):
                info = self._agent_registry.get(agent_id, {})
                last_hb = info.get("last_heartbeat", 0)
                if time.time() - last_hb > 30:
                    self.logger.warning("Agent [%s] heartbeat timeout", agent_id)
                    info["status"] = "unreachable"
            await asyncio.sleep(10)

    async def _dispatch_loop(self) -> None:
        while self._running:
            try:
                task_id = await asyncio.wait_for(self._task_queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            task = self._tasks.get(task_id)
            if not task or task.status != TaskStatus.QUEUED:
                continue
            worker = self._select_worker(task)
            if not worker:
                await self._task_queue.put(task_id)
                await asyncio.sleep(1)
                continue
            task.mark_running(worker)
            await self.memory.set(f"task:{task_id}:status", "running", owner=self.agent_id)
            await self.send(worker, "execute_task", {
                "task_id": task.task_id,
                "name": task.name,
                "payload": task.payload,
                "timeout": task.timeout,
            })
            self.logger.info("Dispatched task [%s] to [%s]", task_id, worker)

    def _select_worker(self, task: Task) -> str | None:
        workers = [
            (aid, info) for aid, info in self._agent_registry.items()
            if info.get("agent_type") == "task_worker" and info.get("status") == "idle"
        ]
        if not workers:
            workers = [
                (aid, info) for aid, info in self._agent_registry.items()
                if info.get("agent_type") == "task_worker" and info.get("status") == "running"
            ]
        if not workers:
            return None
        workers.sort(key=lambda x: x[1].get("current_tasks", 0))
        return workers[0][0]

    async def _handle_submit_task(self, msg: Message) -> None:
        p = msg.payload
        task = Task(
            task_id=uuid.uuid4().hex[:12],
            name=p.get("name", "unnamed"),
            payload=p.get("payload", {}),
            priority=TaskPriority[p.get("priority", "MEDIUM")],
            created_by=msg.sender,
            max_retries=p.get("max_retries", 3),
            timeout=p.get("timeout", 300.0),
            dependencies=p.get("dependencies", []),
            tags=p.get("tags", []),
        )
        self._tasks[task.task_id] = task
        task.status = TaskStatus.QUEUED
        await self._task_queue.put(task.task_id)
        total = await self.memory.get("tasks_total", 0)
        await self.memory.set("tasks_total", total + 1, owner=self.agent_id)
        await self.send(msg.sender, "task_accepted", {
            "task_id": task.task_id, "status": "queued",
        })
        self.logger.info("Task [%s] submitted: %s", task.task_id, task.name)

    async def _handle_task_result(self, msg: Message) -> None:
        p = msg.payload
        task_id = p.get("task_id")
        task = self._tasks.get(task_id)
        if not task:
            return
        success = p.get("success", False)
        if success:
            task.mark_success(p.get("result"))
            success_count = await self.memory.get("tasks_success", 0)
            await self.memory.set("tasks_success", success_count + 1, owner=self.agent_id)
        else:
            task.mark_failed(p.get("error", "unknown"))
            if task.retry_count < task.max_retries:
                task.mark_retry()
                task.status = TaskStatus.QUEUED
                await self._task_queue.put(task.task_id)
                self.logger.warning("Task [%s] failed, retry %d/%d",
                                    task_id, task.retry_count, task.max_retries)
            else:
                failed_count = await self.memory.get("tasks_failed", 0)
                await self.memory.set("tasks_failed", failed_count + 1, owner=self.agent_id)
                self.logger.error("Task [%s] failed permanently: %s", task_id, task.error)
        agent_id = msg.sender
        if agent_id in self._agent_registry:
            self._agent_registry[agent_id]["current_tasks"] = max(
                0, self._agent_registry[agent_id].get("current_tasks", 1) - 1
            )
            self._agent_registry[agent_id]["status"] = "idle"

    async def _handle_agent_register(self, msg: Message) -> None:
        p = msg.payload
        agent_id = p.get("agent_id", msg.sender)
        self._agent_registry[agent_id] = {
            "agent_id": agent_id,
            "agent_type": p.get("agent_type", "unknown"),
            "status": "idle",
            "current_tasks": 0,
            "max_concurrent": p.get("max_concurrent", 5),
            "registered_at": time.time(),
            "last_heartbeat": time.time(),
        }
        await self.memory.set(f"agent:{agent_id}", self._agent_registry[agent_id], owner=self.agent_id)
        self.logger.info("Agent [%s] registered as [%s]", agent_id, p.get("agent_type"))

    async def _handle_agent_status(self, msg: Message) -> None:
        p = msg.payload
        agent_id = p.get("agent_id", msg.sender)
        if agent_id in self._agent_registry:
            self._agent_registry[agent_id].update({
                "status": p.get("status", "unknown"),
                "processed": p.get("processed", 0),
                "errors": p.get("errors", 0),
                "last_heartbeat": time.time(),
            })

    async def _handle_list_tasks(self, msg: Message) -> None:
        status_filter = msg.payload.get("status")
        tasks = []
        for t in self._tasks.values():
            if status_filter and t.status.name != status_filter:
                continue
            tasks.append({
                "task_id": t.task_id, "name": t.name, "status": t.status.name,
                "priority": t.priority.name, "assigned_to": t.assigned_to,
                "duration": t.duration, "created_by": t.created_by,
            })
        await self.send(msg.sender, "task_list", {"tasks": tasks})

    async def _handle_get_status(self, msg: Message) -> None:
        await self.send(msg.sender, "system_status", {
            "agents": dict(self._agent_registry),
            "tasks_total": len(self._tasks),
            "queue_size": self._task_queue.qsize(),
            "uptime": time.time() - (await self.memory.get("system_start_time", time.time())),
        })

    async def _handle_cancel_task(self, msg: Message) -> None:
        task_id = msg.payload.get("task_id")
        task = self._tasks.get(task_id)
        if task and not task.is_terminal:
            task.status = TaskStatus.CANCELLED
            task.finished_at = time.time()
            await self.send(msg.sender, "task_cancelled", {"task_id": task_id})
            if task.assigned_to:
                await self.send(task.assigned_to, "cancel_task", {"task_id": task_id})

    async def _handle_submit_workflow(self, msg: Message) -> None:
        steps = msg.payload.get("steps", [])
        workflow_id = uuid.uuid4().hex[:12]
        parent_task = Task(
            task_id=workflow_id,
            name=f"workflow:{msg.payload.get('name', 'unnamed')}",
            payload={"steps": steps},
            created_by=msg.sender,
        )
        parent_task.status = TaskStatus.RUNNING
        self._tasks[workflow_id] = parent_task
        subtask_ids = []
        for i, step in enumerate(steps):
            sub = Task(
                task_id=uuid.uuid4().hex[:12],
                name=step.get("name", f"step_{i}"),
                payload=step.get("payload", {}),
                priority=TaskPriority[step.get("priority", "MEDIUM")],
                created_by=self.agent_id,
                parent_task_id=workflow_id,
                dependencies=step.get("dependencies", []),
            )
            sub.status = TaskStatus.QUEUED
            self._tasks[sub.task_id] = sub
            parent_task.subtasks.append(sub.task_id)
            subtask_ids.append(sub.task_id)
            await self._task_queue.put(sub.task_id)
        await self.send(msg.sender, "workflow_accepted", {
            "workflow_id": workflow_id, "subtask_ids": subtask_ids,
        })

    async def handle_message(self, msg: Message) -> None:
        self.logger.debug("Orchestrator received unhandled: %s from %s", msg.action, msg.sender)
