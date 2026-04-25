from __future__ import annotations

from typing import Dict, List, Set

from graph_scheduler.exceptions import CircularDependencyError, InvalidGraphError
from graph_scheduler.types import TaskDefinition


class GraphBuilder:
    def __init__(self):
        self._tasks: Dict[str, TaskDefinition] = {}

    def add_task(self, task: TaskDefinition) -> GraphBuilder:
        self._tasks[task.name] = task
        return self

    def add_tasks(self, tasks: List[TaskDefinition]) -> GraphBuilder:
        for task in tasks:
            self.add_task(task)
        return self

    def get_task(self, name: str) -> TaskDefinition:
        return self._tasks.get(name)

    def get_all_tasks(self) -> Dict[str, TaskDefinition]:
        return self._tasks.copy()

    def validate(self) -> None:
        for task_name, task in self._tasks.items():
            for dep in task.dependencies:
                if dep not in self._tasks:
                    raise InvalidGraphError(
                        f"Task '{task_name}' depends on non-existent task '{dep}'"
                    )

        self._detect_cycles()

    def _detect_cycles(self) -> None:
        WHITE, GRAY, BLACK = 0, 1, 2
        colors = {task_name: WHITE for task_name in self._tasks}
        path = []

        def dfs(task_name: str) -> bool:
            colors[task_name] = GRAY
            path.append(task_name)

            task = self._tasks[task_name]
            for dep in task.dependencies:
                if colors[dep] == GRAY:
                    cycle_start = path.index(dep)
                    cycle = path[cycle_start:] + [dep]
                    raise CircularDependencyError(cycle)
                if colors[dep] == WHITE:
                    if dfs(dep):
                        return True

            colors[task_name] = BLACK
            path.pop()
            return False

        for task_name in self._tasks:
            if colors[task_name] == WHITE:
                dfs(task_name)

    def build_waves(self) -> List[List[str]]:
        self.validate()

        in_degree = {task_name: len(task.dependencies) for task_name, task in self._tasks.items()}
        reverse_deps = {task_name: [] for task_name in self._tasks}
        for task_name, task in self._tasks.items():
            for dep in task.dependencies:
                reverse_deps[dep].append(task_name)

        waves = []
        remaining_tasks = set(self._tasks.keys())

        while remaining_tasks:
            current_wave = [
                task_name
                for task_name in remaining_tasks
                if in_degree[task_name] == 0
            ]

            if not current_wave:
                raise CircularDependencyError(list(remaining_tasks))

            waves.append(current_wave)

            for task_name in current_wave:
                remaining_tasks.remove(task_name)
                for dependent in reverse_deps[task_name]:
                    in_degree[dependent] -= 1

        return waves

    def get_dependencies_for(self, task_name: str) -> Set[str]:
        if task_name not in self._tasks:
            return set()
        
        task = self._tasks[task_name]
        all_deps = set(task.dependencies)
        
        for dep in task.dependencies:
            all_deps.update(self.get_dependencies_for(dep))
        
        return all_deps
