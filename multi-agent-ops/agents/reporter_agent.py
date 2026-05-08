from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any

from core.agent_base import AgentBase
from core.message_bus import Message


class ReporterAgent(AgentBase):
    def __init__(
        self,
        agent_id: str,
        bus: Any,
        memory: Any,
        report_dir: str = "data/reports",
        description: str = "Reporting and analytics agent",
    ) -> None:
        super().__init__(agent_id, bus, memory, description)
        self._report_dir = report_dir
        self._report_history: list[dict] = []
        self._dashboards: dict[str, dict] = {}

        self.on("generate_report", self._handle_generate_report)
        self.on("get_dashboard", self._handle_get_dashboard)
        self.on("get_report_history", self._handle_get_report_history)

    async def on_start(self) -> None:
        Path(self._report_dir).mkdir(parents=True, exist_ok=True)
        await self.send("orchestrator", "agent_register", {
            "agent_id": self.agent_id,
            "agent_type": "reporter",
        })
        asyncio.create_task(self._auto_report_loop())

    async def _auto_report_loop(self) -> None:
        while self._running:
            await asyncio.sleep(60)
            await self._build_dashboard()

    async def _build_dashboard(self) -> None:
        metrics = await self.memory.get("system_metrics", {})
        tasks_total = await self.memory.get("tasks_total", 0)
        tasks_success = await self.memory.get("tasks_success", 0)
        tasks_failed = await self.memory.get("tasks_failed", 0)
        agents = await self.memory.keys(prefix="agent:")

        self._dashboards["main"] = {
            "timestamp": time.time(),
            "tasks": {
                "total": tasks_total,
                "success": tasks_success,
                "failed": tasks_failed,
                "success_rate": (tasks_success / tasks_total * 100) if tasks_total > 0 else 0,
            },
            "system": metrics,
            "agent_count": len(agents),
        }
        await self.memory.set("dashboard", self._dashboards["main"], owner=self.agent_id)

    async def _handle_generate_report(self, msg: Message) -> None:
        report_type = msg.payload.get("type", "summary")
        if report_type == "summary":
            report = await self._generate_summary_report()
        elif report_type == "tasks":
            report = await self._generate_task_report()
        elif report_type == "agents":
            report = await self._generate_agent_report()
        else:
            report = await self._generate_summary_report()

        report["generated_at"] = time.time()
        report["generated_by"] = self.agent_id
        report["requested_by"] = msg.sender

        filename = f"report_{report_type}_{int(time.time())}.json"
        filepath = Path(self._report_dir) / filename
        with open(filepath, "w", encoding="utf-8") as f:
            json.dump(report, f, ensure_ascii=False, indent=2)

        self._report_history.append({
            "type": report_type, "filename": filename,
            "timestamp": time.time(), "requested_by": msg.sender,
        })

        await self.send(msg.sender, "report_ready", {
            "type": report_type, "filename": filename,
            "report": report,
        })

    async def _generate_summary_report(self) -> dict[str, Any]:
        await self._build_dashboard()
        return {
            "type": "summary",
            "dashboard": self._dashboards.get("main", {}),
            "change_log": self.memory.get_change_log(limit=50),
        }

    async def _generate_task_report(self) -> dict[str, Any]:
        tasks_total = await self.memory.get("tasks_total", 0)
        tasks_success = await self.memory.get("tasks_success", 0)
        tasks_failed = await self.memory.get("tasks_failed", 0)
        return {
            "type": "tasks",
            "total": tasks_total,
            "success": tasks_success,
            "failed": tasks_failed,
            "success_rate": (tasks_success / tasks_total * 100) if tasks_total > 0 else 0,
        }

    async def _generate_agent_report(self) -> dict[str, Any]:
        agent_keys = await self.memory.keys(prefix="agent:")
        agents = {}
        for key in agent_keys:
            agents[key] = await self.memory.get(key)
        return {
            "type": "agents",
            "agent_count": len(agents),
            "agents": agents,
        }

    async def _handle_get_dashboard(self, msg: Message) -> None:
        await self._build_dashboard()
        await self.send(msg.sender, "dashboard_data", self._dashboards.get("main", {}))

    async def _handle_get_report_history(self, msg: Message) -> None:
        limit = msg.payload.get("limit", 20)
        await self.send(msg.sender, "report_history", {
            "reports": self._report_history[-limit:],
        })

    async def handle_message(self, msg: Message) -> None:
        self.logger.debug("ReporterAgent received unhandled: %s", msg.action)
