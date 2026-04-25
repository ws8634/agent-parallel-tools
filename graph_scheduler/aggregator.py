from __future__ import annotations

from datetime import datetime
from typing import Dict, List

from graph_scheduler.types import (
    SchedulerResult,
    TaskResult,
    TaskStatus,
    WaveExecutionResult,
)


class ResultAggregator:
    def __init__(self):
        self._task_results: Dict[str, TaskResult] = {}
        self._wave_results: List[WaveExecutionResult] = []
        self._start_time: datetime = None
        self._end_time: datetime = None

    def start(self) -> None:
        self._start_time = datetime.now()

    def end(self) -> None:
        self._end_time = datetime.now()

    def add_wave_result(self, wave_result: WaveExecutionResult) -> None:
        self._wave_results.append(wave_result)
        for task_result in wave_result.results:
            self._task_results[task_result.task_name] = task_result

    def get_task_result(self, task_name: str) -> TaskResult:
        return self._task_results.get(task_name)

    def get_all_task_results(self) -> Dict[str, TaskResult]:
        return self._task_results.copy()

    def get_wave_results(self) -> List[WaveExecutionResult]:
        return self._wave_results.copy()

    def build_final_result(self) -> SchedulerResult:
        total_tasks = len(self._task_results)
        completed_tasks = sum(
            1 for r in self._task_results.values()
            if r.status == TaskStatus.SUCCESS
        )
        failed_tasks = sum(
            1 for r in self._task_results.values()
            if r.status == TaskStatus.FAILED
        )
        skipped_tasks = sum(
            1 for r in self._task_results.values()
            if r.status == TaskStatus.SKIPPED
        )
        timeout_tasks = sum(
            1 for r in self._task_results.values()
            if r.status == TaskStatus.TIMEOUT
        )

        success = (
            completed_tasks == total_tasks
            and total_tasks > 0
        )

        total_duration = 0.0
        if self._start_time and self._end_time:
            total_duration = (self._end_time - self._start_time).total_seconds()

        return SchedulerResult(
            success=success,
            total_tasks=total_tasks,
            completed_tasks=completed_tasks,
            failed_tasks=failed_tasks,
            skipped_tasks=skipped_tasks,
            timeout_tasks=timeout_tasks,
            wave_results=self._wave_results.copy(),
            task_results=self._task_results.copy(),
            start_time=self._start_time,
            end_time=self._end_time,
            total_duration=total_duration,
        )

    def get_summary(self) -> dict:
        final_result = self.build_final_result()
        return {
            "success": final_result.success,
            "total_tasks": final_result.total_tasks,
            "completed": final_result.completed_tasks,
            "failed": final_result.failed_tasks,
            "skipped": final_result.skipped_tasks,
            "timeout": final_result.timeout_tasks,
            "total_duration_seconds": final_result.total_duration,
            "wave_count": len(final_result.wave_results),
        }
