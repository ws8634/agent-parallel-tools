from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum, auto
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set


class TaskStatus(Enum):
    PENDING = auto()
    RUNNING = auto()
    SUCCESS = auto()
    FAILED = auto()
    TIMEOUT = auto()
    SKIPPED = auto()


@dataclass
class TaskDefinition:
    name: str
    dependencies: List[str] = field(default_factory=list)
    timeout: Optional[float] = None
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class TaskResult:
    task_name: str
    status: TaskStatus
    result: Any = None
    error: Optional[Exception] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    duration: Optional[float] = None
    wave_number: Optional[int] = None


@dataclass
class WaveExecutionResult:
    wave_number: int
    task_names: List[str]
    start_time: datetime
    end_time: datetime
    duration: float
    results: List[TaskResult]


@dataclass
class SchedulerResult:
    success: bool
    total_tasks: int
    completed_tasks: int
    failed_tasks: int
    skipped_tasks: int
    timeout_tasks: int
    wave_results: List[WaveExecutionResult]
    task_results: Dict[str, TaskResult]
    start_time: datetime
    end_time: datetime
    total_duration: float


TaskExecutor = Callable[[str, Dict[str, Any], Dict[str, TaskResult]], Awaitable[Any]]
