from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Dict, List, Optional

from graph_scheduler.exceptions import DependencyFailedError, TaskNotFoundError
from graph_scheduler.types import (
    TaskDefinition,
    TaskExecutor,
    TaskResult,
    TaskStatus,
    WaveExecutionResult,
)


class TaskExecutorWithTimeout:
    DEFAULT_TIMEOUT = 30.0

    def __init__(self, executors: Dict[str, TaskExecutor], default_timeout: Optional[float] = None):
        self._executors = executors
        self._default_timeout = default_timeout or self.DEFAULT_TIMEOUT

    def get_executor(self, task_name: str) -> TaskExecutor:
        if task_name not in self._executors:
            raise TaskNotFoundError(task_name)
        return self._executors[task_name]

    def get_timeout(self, task: TaskDefinition) -> float:
        return task.timeout if task.timeout is not None else self._default_timeout

    async def execute_task(
        self,
        task: TaskDefinition,
        context: Dict[str, TaskResult],
        metadata: Dict[str, object],
    ) -> TaskResult:
        start_time = datetime.now()
        executor = self.get_executor(task.name)
        timeout = self.get_timeout(task)

        task_result = TaskResult(
            task_name=task.name,
            status=TaskStatus.RUNNING,
            start_time=start_time,
            wave_number=metadata.get("wave_number"),
        )

        try:
            coro = executor(task.name, task.metadata, context)
            result = await asyncio.wait_for(coro, timeout=timeout)

            end_time = datetime.now()
            task_result.status = TaskStatus.SUCCESS
            task_result.result = result
            task_result.end_time = end_time
            task_result.duration = (end_time - start_time).total_seconds()

        except asyncio.TimeoutError:
            end_time = datetime.now()
            task_result.status = TaskStatus.TIMEOUT
            task_result.error = Exception(f"Task timed out after {timeout} seconds")
            task_result.end_time = end_time
            task_result.duration = (end_time - start_time).total_seconds()

        except Exception as e:
            end_time = datetime.now()
            task_result.status = TaskStatus.FAILED
            task_result.error = e
            task_result.end_time = end_time
            task_result.duration = (end_time - start_time).total_seconds()

        return task_result

    async def execute_task_with_dependency_check(
        self,
        task: TaskDefinition,
        context: Dict[str, TaskResult],
        metadata: Dict[str, object],
    ) -> TaskResult:
        failed_deps = []
        for dep_name in task.dependencies:
            dep_result = context.get(dep_name)
            if dep_result and dep_result.status not in [TaskStatus.SUCCESS]:
                failed_deps.append(dep_name)

        if failed_deps:
            start_time = datetime.now()
            result = TaskResult(
                task_name=task.name,
                status=TaskStatus.SKIPPED,
                error=DependencyFailedError(task.name, failed_deps),
                start_time=start_time,
                end_time=start_time,
                duration=0.0,
                wave_number=metadata.get("wave_number"),
            )
            return result

        return await self.execute_task(task, context, metadata)


class WaveExecutor:
    def __init__(self, executor_with_timeout: TaskExecutorWithTimeout):
        self._executor = executor_with_timeout

    async def execute_wave(
        self,
        wave_number: int,
        task_names: List[str],
        task_definitions: Dict[str, TaskDefinition],
        context: Dict[str, TaskResult],
    ) -> WaveExecutionResult:
        start_time = datetime.now()

        tasks_to_run = []
        for task_name in task_names:
            if task_name in task_definitions:
                task = task_definitions[task_name]
                coro = self._executor.execute_task_with_dependency_check(
                    task,
                    context,
                    {"wave_number": wave_number},
                )
                tasks_to_run.append(coro)

        results = await asyncio.gather(*tasks_to_run, return_exceptions=False)

        end_time = datetime.now()

        task_results_map = {}
        for result in results:
            if isinstance(result, TaskResult):
                task_results_map[result.task_name] = result
                context[result.task_name] = result

        return WaveExecutionResult(
            wave_number=wave_number,
            task_names=task_names,
            start_time=start_time,
            end_time=end_time,
            duration=(end_time - start_time).total_seconds(),
            results=list(task_results_map.values()),
        )
