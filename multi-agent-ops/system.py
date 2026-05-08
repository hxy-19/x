from __future__ import annotations

import asyncio
import logging
import signal
import sys
import time
from pathlib import Path
from typing import Any

from core.config import SystemConfig, AgentConfig
from core.message_bus import MessageBus
from core.shared_memory import SharedMemory
from agents.orchestrator import OrchestratorAgent
from agents.task_agent import TaskAgent
from agents.monitor_agent import MonitorAgent
from agents.scheduler_agent import SchedulerAgent
from agents.reporter_agent import ReporterAgent
from plugins.plugin_base import PluginManager

logger = logging.getLogger("system")


class MultiAgentSystem:
    def __init__(self, config: SystemConfig) -> None:
        self.config = config
        self.bus = MessageBus()
        self.memory = SharedMemory(persist_path=config.shared_memory_path)
        self.plugin_manager = PluginManager()
        self._agents: dict[str, Any] = {}
        self._running = False

    def _create_agent(self, ac: AgentConfig) -> Any:
        kwargs: dict[str, Any] = {
            "agent_id": ac.agent_id,
            "bus": self.bus,
            "memory": self.memory,
        }
        if ac.agent_type == "orchestrator":
            return OrchestratorAgent(**kwargs)
        elif ac.agent_type == "task_worker":
            return TaskAgent(max_concurrent=ac.max_concurrent_tasks, **kwargs)
        elif ac.agent_type == "monitor":
            return MonitorAgent(check_interval=ac.heartbeat_interval, **kwargs)
        elif ac.agent_type == "scheduler":
            return SchedulerAgent(**kwargs)
        elif ac.agent_type == "reporter":
            return ReporterAgent(**kwargs)
        else:
            logger.warning("Unknown agent type: %s, creating TaskAgent", ac.agent_type)
            return TaskAgent(**kwargs)

    async def start(self) -> None:
        self._running = True
        logger.info("=" * 60)
        logger.info("  %s v%s starting...", self.config.system_name, self.config.version)
        logger.info("=" * 60)

        for ac in self.config.agents:
            if not ac.enabled:
                logger.info("Agent [%s] disabled, skipping", ac.agent_id)
                continue
            agent = self._create_agent(ac)
            self._agents[ac.agent_id] = agent

        self.plugin_manager.set_context(
            bus=self.bus, memory=self.memory, agents=self._agents,
        )
        await self.plugin_manager.load_plugins()
        await self.plugin_manager.initialize_all()

        for agent in self._agents.values():
            await agent.start()

        logger.info("All %d agents started", len(self._agents))
        logger.info("System ready. Press Ctrl+C to stop.")

    async def stop(self) -> None:
        self._running = False
        logger.info("Shutting down system...")
        for agent_id, agent in self._agents.items():
            try:
                await agent.stop()
            except Exception:
                logger.exception("Error stopping agent [%s]", agent_id)
        await self.plugin_manager.cleanup_all()
        logger.info("System shutdown complete")

    async def run_forever(self) -> None:
        await self.start()
        try:
            while self._running:
                await asyncio.sleep(1)
        except asyncio.CancelledError:
            pass
        finally:
            await self.stop()

    def get_agent(self, agent_id: str) -> Any:
        return self._agents.get(agent_id)

    def get_status(self) -> dict[str, Any]:
        return {
            "system": self.config.system_name,
            "version": self.config.version,
            "running": self._running,
            "agent_count": len(self._agents),
            "agents": {aid: a.stats for aid, a in self._agents.items()},
            "plugins": self.plugin_manager.list_plugins(),
        }
