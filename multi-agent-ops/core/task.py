from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Any


class TaskStatus(Enum):
    PENDING = auto()
    QUEUED = auto()
    RUNNING = auto()
    SUCCESS = auto()
    FAILED = auto()
    CANCELLED = auto()
    TIMEOUT = auto()
    RETRY = auto()


class TaskPriority(Enum):
    CRITICAL = 0
    HIGH = 1
    MEDIUM = 2
    LOW = 3


@dataclass
class Task:
    task_id: str
    name: str
    payload: dict[str, Any] = field(default_factory=dict)
    status: TaskStatus = TaskStatus.PENDING
    priority: TaskPriority = TaskPriority.MEDIUM
    created_at: float = field(default_factory=time.time)
    started_at: float | None = None
    finished_at: float | None = None
    assigned_to: str | None = None
    created_by: str = "system"
    result: Any = None
    error: str | None = None
    retry_count: int = 0
    max_retries: int = 3
    timeout: float = 300.0
    dependencies: list[str] = field(default_factory=list)
    tags: list[str] = field(default_factory=list)
    subtasks: list[str] = field(default_factory=list)
    parent_task_id: str | None = None

    def mark_running(self, agent_id: str) -> None:
        self.status = TaskStatus.RUNNING
        self.started_at = time.time()
        self.assigned_to = agent_id

    def mark_success(self, result: Any = None) -> None:
        self.status = TaskStatus.SUCCESS
        self.finished_at = time.time()
        self.result = result

    def mark_failed(self, error: str) -> None:
        self.status = TaskStatus.FAILED
        self.finished_at = time.time()
        self.error = error

    def mark_retry(self) -> None:
        self.retry_count += 1
        self.status = TaskStatus.RETRY

    @property
    def duration(self) -> float | None:
        if self.started_at:
            end = self.finished_at or time.time()
            return end - self.started_at
        return None

    @property
    def is_terminal(self) -> bool:
        return self.status in (
            TaskStatus.SUCCESS, TaskStatus.FAILED,
            TaskStatus.CANCELLED, TaskStatus.TIMEOUT,
        )
