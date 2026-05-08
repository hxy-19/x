from __future__ import annotations

import asyncio
import os
import platform
import time
from typing import Any

from core.agent_base import AgentBase
from core.message_bus import Message

try:
    import psutil
    HAS_PSUTIL = True
except ImportError:
    HAS_PSUTIL = False


class MonitorAgent(AgentBase):
    def __init__(
        self,
        agent_id: str,
        bus: Any,
        memory: Any,
        check_interval: float = 15.0,
        description: str = "System monitoring agent",
    ) -> None:
        super().__init__(agent_id, bus, memory, description)
        self._check_interval = check_interval
        self._alerts: list[dict] = []
        self._thresholds = {
            "cpu_percent": 90.0,
            "memory_percent": 90.0,
            "disk_percent": 95.0,
        }
        self._metrics_history: list[dict] = []

        self.on("get_metrics", self._handle_get_metrics)
        self.on("set_threshold", self._handle_set_threshold)
        self.on("get_alerts", self._handle_get_alerts)

    async def on_start(self) -> None:
        await self.send("orchestrator", "agent_register", {
            "agent_id": self.agent_id,
            "agent_type": "monitor",
        })
        asyncio.create_task(self._monitor_loop())

    async def _monitor_loop(self) -> None:
        while self._running:
            metrics = await self._collect_metrics()
            self._metrics_history.append(metrics)
            if len(self._metrics_history) > 1000:
                self._metrics_history = self._metrics_history[-1000:]
            await self.memory.set("system_metrics", metrics, owner=self.agent_id)
            await self._check_alerts(metrics)
            await asyncio.sleep(self._check_interval)

    async def _collect_metrics(self) -> dict[str, Any]:
        metrics: dict[str, Any] = {
            "timestamp": time.time(),
            "platform": platform.system(),
        }
        if HAS_PSUTIL:
            metrics["cpu_percent"] = psutil.cpu_percent(interval=0.5)
            mem = psutil.virtual_memory()
            metrics["memory_percent"] = mem.percent
            metrics["memory_used_mb"] = mem.used / (1024 * 1024)
            metrics["memory_total_mb"] = mem.total / (1024 * 1024)
            disk = psutil.disk_usage("/")
            metrics["disk_percent"] = disk.percent
            metrics["disk_used_gb"] = disk.used / (1024 ** 3)
            metrics["disk_total_gb"] = disk.total / (1024 ** 3)
            metrics["process_count"] = len(psutil.pids())
            net = psutil.net_io_counters()
            metrics["net_sent_mb"] = net.bytes_sent / (1024 * 1024)
            metrics["net_recv_mb"] = net.bytes_recv / (1024 * 1024)
        else:
            metrics["cpu_count"] = os.cpu_count()
            metrics["load_avg"] = os.getloadavg() if hasattr(os, "getloadavg") else None
            metrics["note"] = "Install psutil for detailed metrics"
        return metrics

    async def _check_alerts(self, metrics: dict) -> None:
        for key, threshold in self._thresholds.items():
            value = metrics.get(key, 0)
            if value > threshold:
                alert = {
                    "type": key, "value": value, "threshold": threshold,
                    "timestamp": time.time(), "severity": "critical" if value > threshold * 1.1 else "warning",
                }
                self._alerts.append(alert)
                if len(self._alerts) > 500:
                    self._alerts = self._alerts[-500:]
                await self.broadcast("alert", alert)
                self.logger.warning("Alert: %s = %.1f%% (threshold: %.1f%%)", key, value, threshold)

    async def _handle_get_metrics(self, msg: Message) -> None:
        count = msg.payload.get("history_count", 10)
        current = self._metrics_history[-1] if self._metrics_history else {}
        history = self._metrics_history[-count:]
        await self.send(msg.sender, "metrics_data", {
            "current": current, "history": history, "alert_count": len(self._alerts),
        })

    async def _handle_set_threshold(self, msg: Message) -> None:
        for key, value in msg.payload.items():
            if key in self._thresholds:
                self._thresholds[key] = float(value)
                self.logger.info("Threshold updated: %s = %.1f", key, value)

    async def _handle_get_alerts(self, msg: Message) -> None:
        limit = msg.payload.get("limit", 50)
        await self.send(msg.sender, "alerts_data", {"alerts": self._alerts[-limit:]})

    async def handle_message(self, msg: Message) -> None:
        self.logger.debug("MonitorAgent received unhandled: %s", msg.action)
