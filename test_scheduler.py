import asyncio
import unittest
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, patch

from graph_scheduler import (
    CircularDependencyError,
    GraphBuilder,
    GraphScheduler,
    InvalidGraphError,
    TaskDefinition,
    TaskStatus,
)


class TestGraphBuilder(unittest.TestCase):
    def test_empty_graph(self):
        builder = GraphBuilder()
        waves = builder.build_waves()
        self.assertEqual(waves, [])

    def test_single_task(self):
        builder = GraphBuilder()
        builder.add_task(TaskDefinition(name="task1", dependencies=[]))
        waves = builder.build_waves()
        self.assertEqual(waves, [["task1"]])

    def test_independent_tasks_same_wave(self):
        builder = GraphBuilder()
        builder.add_task(TaskDefinition(name="task1", dependencies=[]))
        builder.add_task(TaskDefinition(name="task2", dependencies=[]))
        builder.add_task(TaskDefinition(name="task3", dependencies=[]))
        waves = builder.build_waves()
        
        self.assertEqual(len(waves), 1)
        self.assertCountEqual(waves[0], ["task1", "task2", "task3"])

    def test_linear_dependency(self):
        builder = GraphBuilder()
        builder.add_task(TaskDefinition(name="task1", dependencies=[]))
        builder.add_task(TaskDefinition(name="task2", dependencies=["task1"]))
        builder.add_task(TaskDefinition(name="task3", dependencies=["task2"]))
        waves = builder.build_waves()
        
        self.assertEqual(len(waves), 3)
        self.assertEqual(waves[0], ["task1"])
        self.assertEqual(waves[1], ["task2"])
        self.assertEqual(waves[2], ["task3"])

    def test_fan_in_dependency(self):
        builder = GraphBuilder()
        builder.add_task(TaskDefinition(name="task1", dependencies=[]))
        builder.add_task(TaskDefinition(name="task2", dependencies=[]))
        builder.add_task(TaskDefinition(name="task3", dependencies=["task1", "task2"]))
        waves = builder.build_waves()
        
        self.assertEqual(len(waves), 2)
        self.assertCountEqual(waves[0], ["task1", "task2"])
        self.assertEqual(waves[1], ["task3"])

    def test_fan_out_dependency(self):
        builder = GraphBuilder()
        builder.add_task(TaskDefinition(name="task1", dependencies=[]))
        builder.add_task(TaskDefinition(name="task2", dependencies=["task1"]))
        builder.add_task(TaskDefinition(name="task3", dependencies=["task1"]))
        waves = builder.build_waves()
        
        self.assertEqual(len(waves), 2)
        self.assertEqual(waves[0], ["task1"])
        self.assertCountEqual(waves[1], ["task2", "task3"])

    def test_circular_dependency_direct(self):
        builder = GraphBuilder()
        builder.add_task(TaskDefinition(name="task1", dependencies=["task2"]))
        builder.add_task(TaskDefinition(name="task2", dependencies=["task1"]))
        
        with self.assertRaises(CircularDependencyError):
            builder.build_waves()

    def test_circular_dependency_indirect(self):
        builder = GraphBuilder()
        builder.add_task(TaskDefinition(name="task1", dependencies=["task3"]))
        builder.add_task(TaskDefinition(name="task2", dependencies=["task1"]))
        builder.add_task(TaskDefinition(name="task3", dependencies=["task2"]))
        
        with self.assertRaises(CircularDependencyError):
            builder.build_waves()

    def test_nonexistent_dependency(self):
        builder = GraphBuilder()
        builder.add_task(TaskDefinition(name="task1", dependencies=["task2"]))
        
        with self.assertRaises(InvalidGraphError):
            builder.build_waves()

    def test_get_dependencies_for(self):
        builder = GraphBuilder()
        builder.add_task(TaskDefinition(name="task1", dependencies=[]))
        builder.add_task(TaskDefinition(name="task2", dependencies=["task1"]))
        builder.add_task(TaskDefinition(name="task3", dependencies=["task2"]))
        builder.add_task(TaskDefinition(name="task4", dependencies=["task1", "task3"]))
        
        deps = builder.get_dependencies_for("task4")
        self.assertEqual(deps, {"task1", "task2", "task3"})


class TestSchedulerExecution(unittest.IsolatedAsyncioTestCase):
    async def test_independent_tasks_execute_in_parallel(self):
        execution_times = {}
        
        async def track_time(name: str, metadata: dict, context: dict):
            execution_times[name] = datetime.now()
            await asyncio.sleep(0.1)
            return name

        scheduler = GraphScheduler(default_timeout=1.0)
        scheduler.add_task(TaskDefinition(name="task1", dependencies=[]), track_time)
        scheduler.add_task(TaskDefinition(name="task2", dependencies=[]), track_time)
        scheduler.add_task(TaskDefinition(name="task3", dependencies=[]), track_time)
        
        result = await scheduler.run()
        
        self.assertEqual(result.total_tasks, 3)
        self.assertEqual(result.completed_tasks, 3)
        
        for wave_result in result.wave_results:
            self.assertEqual(wave_result.wave_number, 1)
        
        t1 = execution_times["task1"]
        t2 = execution_times["task2"]
        t3 = execution_times["task3"]
        
        max_diff = max(abs((t1 - t2).total_seconds()),
                       abs((t1 - t3).total_seconds()),
                       abs((t2 - t3).total_seconds()))
        self.assertLess(max_diff, 0.15)

    async def test_dependent_task_waits_for_dependencies(self):
        execution_order = []
        
        async def record_order(name: str, metadata: dict, context: dict):
            execution_order.append(name)
            await asyncio.sleep(0.05)
            return name

        scheduler = GraphScheduler(default_timeout=1.0)
        scheduler.add_task(TaskDefinition(name="task1", dependencies=[]), record_order)
        scheduler.add_task(TaskDefinition(name="task2", dependencies=["task1"]), record_order)
        scheduler.add_task(TaskDefinition(name="task3", dependencies=["task2"]), record_order)
        
        result = await scheduler.run()
        
        self.assertEqual(result.total_tasks, 3)
        self.assertEqual(result.completed_tasks, 3)
        
        self.assertEqual(len(result.wave_results), 3)
        self.assertEqual(result.wave_results[0].wave_number, 1)
        self.assertEqual(result.wave_results[1].wave_number, 2)
        self.assertEqual(result.wave_results[2].wave_number, 3)
        
        pos1 = execution_order.index("task1")
        pos2 = execution_order.index("task2")
        pos3 = execution_order.index("task3")
        
        self.assertLess(pos1, pos2)
        self.assertLess(pos2, pos3)

    async def test_dependency_failure_skips_dependent(self):
        async def always_fails(name: str, metadata: dict, context: dict):
            raise ValueError("Intentional failure")
        
        async def normal_task(name: str, metadata: dict, context: dict):
            return f"Success: {name}"

        scheduler = GraphScheduler(default_timeout=1.0)
        scheduler.add_task(TaskDefinition(name="task1", dependencies=[]), always_fails)
        scheduler.add_task(TaskDefinition(name="task2", dependencies=["task1"]), normal_task)
        
        result = await scheduler.run()
        
        self.assertEqual(result.total_tasks, 2)
        self.assertEqual(result.failed_tasks, 1)
        self.assertEqual(result.skipped_tasks, 1)
        
        task1_result = result.task_results["task1"]
        task2_result = result.task_results["task2"]
        
        self.assertEqual(task1_result.status, TaskStatus.FAILED)
        self.assertEqual(task2_result.status, TaskStatus.SKIPPED)

    async def test_multiple_dependencies_all_must_succeed(self):
        async def always_fails(name: str, metadata: dict, context: dict):
            raise ValueError("Intentional failure")
        
        async def normal_task(name: str, metadata: dict, context: dict):
            return f"Success: {name}"

        scheduler = GraphScheduler(default_timeout=1.0)
        scheduler.add_task(TaskDefinition(name="task1", dependencies=[]), normal_task)
        scheduler.add_task(TaskDefinition(name="task2", dependencies=[]), always_fails)
        scheduler.add_task(TaskDefinition(name="task3", dependencies=["task1", "task2"]), normal_task)
        
        result = await scheduler.run()
        
        self.assertEqual(result.total_tasks, 3)
        self.assertEqual(result.completed_tasks, 1)
        self.assertEqual(result.failed_tasks, 1)
        self.assertEqual(result.skipped_tasks, 1)
        
        task3_result = result.task_results["task3"]
        self.assertEqual(task3_result.status, TaskStatus.SKIPPED)

    async def test_task_timeout(self):
        async def slow_task(name: str, metadata: dict, context: dict):
            await asyncio.sleep(2.0)
            return "Too slow"

        scheduler = GraphScheduler(default_timeout=0.1)
        scheduler.add_task(TaskDefinition(name="slow_task", dependencies=[]), slow_task)
        
        result = await scheduler.run()
        
        self.assertEqual(result.total_tasks, 1)
        self.assertEqual(result.timeout_tasks, 1)
        
        task_result = result.task_results["slow_task"]
        self.assertEqual(task_result.status, TaskStatus.TIMEOUT)

    async def test_task_context_passing(self):
        captured_context = {}
        
        async def task_a(name: str, metadata: dict, context: dict):
            return {"value": 42}
        
        async def task_b(name: str, metadata: dict, context: dict):
            captured_context["from_a"] = context.get("task_a")
            return "done"

        scheduler = GraphScheduler(default_timeout=1.0)
        scheduler.add_task(TaskDefinition(name="task_a", dependencies=[]), task_a)
        scheduler.add_task(TaskDefinition(name="task_b", dependencies=["task_a"]), task_b)
        
        result = await scheduler.run()
        
        self.assertEqual(result.total_tasks, 2)
        self.assertEqual(result.completed_tasks, 2)
        
        self.assertIsNotNone(captured_context["from_a"])
        self.assertEqual(captured_context["from_a"].result, {"value": 42})


if __name__ == "__main__":
    unittest.main()
