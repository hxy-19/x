from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class AgentConfig:
    agent_id: str
    agent_type: str
    enabled: bool = True
    max_concurrent_tasks: int = 5
    heartbeat_interval: float = 10.0
    params: dict[str, Any] = field(default_factory=dict)


@dataclass
class SystemConfig:
    system_name: str = "Multi-Agent Ops System"
    version: str = "1.0.0"
    log_level: str = "INFO"
    log_file: str = "logs/system.log"
    data_dir: str = "data"
    shared_memory_path: str = "data/shared_memory.json"
    max_message_history: int = 5000
    default_task_timeout: float = 300.0
    default_max_retries: int = 3
    web_dashboard_port: int = 8080
    enable_web_dashboard: bool = False
    agents: list[AgentConfig] = field(default_factory=list)

    @classmethod
    def from_file(cls, path: str) -> SystemConfig:
        p = Path(path)
        if not p.exists():
            logger.warning("Config file not found: %s, using defaults", path)
            return cls.default()
        try:
            with open(p, "r", encoding="utf-8") as f:
                data = json.load(f)
            agents = [AgentConfig(**a) for a in data.pop("agents", [])]
            cfg = cls(**data)
            cfg.agents = agents
            return cfg
        except Exception:
            logger.exception("Failed to load config from %s, using defaults", path)
            return cls.default()

    @classmethod
    def default(cls) -> SystemConfig:
        return cls(agents=[
            AgentConfig(agent_id="orchestrator", agent_type="orchestrator"),
            AgentConfig(agent_id="task_worker_1", agent_type="task_worker"),
            AgentConfig(agent_id="task_worker_2", agent_type="task_worker"),
            AgentConfig(agent_id="monitor", agent_type="monitor"),
            AgentConfig(agent_id="scheduler", agent_type="scheduler"),
            AgentConfig(agent_id="reporter", agent_type="reporter"),
        ])

    def save(self, path: str) -> None:
        d = {
            "system_name": self.system_name,
            "version": self.version,
            "log_level": self.log_level,
            "log_file": self.log_file,
            "data_dir": self.data_dir,
            "shared_memory_path": self.shared_memory_path,
            "max_message_history": self.max_message_history,
            "default_task_timeout": self.default_task_timeout,
            "default_max_retries": self.default_max_retries,
            "web_dashboard_port": self.web_dashboard_port,
            "enable_web_dashboard": self.enable_web_dashboard,
            "agents": [
                {
                    "agent_id": a.agent_id,
                    "agent_type": a.agent_type,
                    "enabled": a.enabled,
                    "max_concurrent_tasks": a.max_concurrent_tasks,
                    "heartbeat_interval": a.heartbeat_interval,
                    "params": a.params,
                }
                for a in self.agents
            ],
        }
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=2)
