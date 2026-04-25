from __future__ import annotations

import asyncio
from typing import Callable, Dict, List, Optional, Tuple

from graph_scheduler.aggregator import ResultAggregator
from graph_scheduler.executor import TaskExecutorWithTimeout, WaveExecutor
from graph_scheduler.graph_builder import GraphBuilder
from graph_scheduler.types import SchedulerResult, TaskDefinition, TaskExecutor

OnWaveStartCallback = Callable[[int, List[str]], None]


class GraphScheduler:
    def __init__(
        self,
        default_timeout: Optional[float] = None,
        on_wave_start: Optional[OnWaveStartCallback] = None,
    ):
        self._graph_builder = GraphBuilder()
        self._executors: Dict[str, TaskExecutor] = {}
        self._default_timeout = default_timeout
        self._on_wave_start = on_wave_start

    def add_task(self, task: TaskDefinition, executor: TaskExecutor) -> GraphScheduler:
        self._graph_builder.add_task(task)
        self._executors[task.name] = executor
        return self

    def add_tasks(
        self,
        tasks: List[TaskDefinition],
        executors: Dict[str, TaskExecutor],
    ) -> GraphScheduler:
        self._graph_builder.add_tasks(tasks)
        for task_name, executor in executors.items():
            self._executors[task_name] = executor
        return self

    def validate(self) -> None:
        self._graph_builder.validate()
        
        for task_name in self._graph_builder.get_all_tasks():
            if task_name not in self._executors:
                from graph_scheduler.exceptions import TaskNotFoundError
                raise TaskNotFoundError(task_name)

    def get_waves(self) -> List[List[str]]:
        return self._graph_builder.build_waves()

    async def run(self) -> SchedulerResult:
        self.validate()

        waves = self._graph_builder.build_waves()
        task_definitions = self._graph_builder.get_all_tasks()

        executor_with_timeout = TaskExecutorWithTimeout(
            self._executors,
            self._default_timeout,
        )
        wave_executor = WaveExecutor(executor_with_timeout)
        aggregator = ResultAggregator()

        context = {}
        aggregator.start()

        for wave_index, wave_tasks in enumerate(waves, start=1):
            if self._on_wave_start:
                self._on_wave_start(wave_index, wave_tasks)
            
            wave_result = await wave_executor.execute_wave(
                wave_number=wave_index,
                task_names=wave_tasks,
                task_definitions=task_definitions,
                context=context,
            )
            aggregator.add_wave_result(wave_result)

        aggregator.end()
        return aggregator.build_final_result()

    def run_sync(self) -> SchedulerResult:
        return asyncio.run(self.run())
