class GraphSchedulerError(Exception):
    pass


class InvalidGraphError(GraphSchedulerError):
    pass


class CircularDependencyError(InvalidGraphError):
    def __init__(self, cycle: list):
        self.cycle = cycle
        super().__init__(f"Circular dependency detected: {' -> '.join(cycle)}")


class TaskNotFoundError(GraphSchedulerError):
    def __init__(self, task_name: str):
        self.task_name = task_name
        super().__init__(f"Task not found: {task_name}")


class TimeoutError(GraphSchedulerError):
    def __init__(self, task_name: str, timeout: float):
        self.task_name = task_name
        self.timeout = timeout
        super().__init__(f"Task {task_name} timed out after {timeout} seconds")


class DependencyFailedError(GraphSchedulerError):
    def __init__(self, task_name: str, failed_dependencies: list):
        self.task_name = task_name
        self.failed_dependencies = failed_dependencies
        super().__init__(
            f"Task {task_name} cannot execute because dependencies failed: {failed_dependencies}"
        )
