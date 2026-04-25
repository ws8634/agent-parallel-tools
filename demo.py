#!/usr/bin/env python3
import asyncio
import sys
from datetime import datetime

from graph_scheduler import GraphScheduler, TaskDefinition, TaskStatus


async def task_a(name: str, metadata: dict, context: dict):
    print(f"  [{datetime.now().strftime('%H:%M:%S.%f')}] {name} 开始执行 (模拟耗时 2秒)")
    await asyncio.sleep(2)
    result = {"data": "来自A的数据", "timestamp": datetime.now().isoformat()}
    print(f"  [{datetime.now().strftime('%H:%M:%S.%f')}] {name} 执行完成")
    return result


async def task_b(name: str, metadata: dict, context: dict):
    print(f"  [{datetime.now().strftime('%H:%M:%S.%f')}] {name} 开始执行 (模拟耗时 3秒)")
    await asyncio.sleep(3)
    result = {"data": "来自B的数据", "timestamp": datetime.now().isoformat()}
    print(f"  [{datetime.now().strftime('%H:%M:%S.%f')}] {name} 执行完成")
    return result


async def task_c(name: str, metadata: dict, context: dict):
    print(f"  [{datetime.now().strftime('%H:%M:%S.%f')}] {name} 开始执行 (模拟耗时 1秒)")
    
    a_result = context.get("task_a")
    b_result = context.get("task_b")
    
    print(f"    - 获取 task_a 结果: {a_result.result if a_result else '未找到'}")
    print(f"    - 获取 task_b 结果: {b_result.result if b_result else '未找到'}")
    
    await asyncio.sleep(1)
    
    combined = {
        "from_a": a_result.result if a_result else None,
        "from_b": b_result.result if b_result else None,
        "combined": "A和B的数据已合并",
        "timestamp": datetime.now().isoformat()
    }
    print(f"  [{datetime.now().strftime('%H:%M:%S.%f')}] {name} 执行完成")
    return combined


def print_wave_info(waves):
    print("\n" + "=" * 60)
    print("【图调度拓扑分析结果】")
    print("=" * 60)
    print(f"共划分 {len(waves)} 个波次执行:")
    for i, wave in enumerate(waves, 1):
        print(f"  波次 {i}: {', '.join(wave)}")
    print("-" * 60)
    print("说明: 同一波次内的任务无依赖关系，可并发执行")
    print("      后一波次的任务依赖前一波次任务的完成")
    print("=" * 60)


def print_execution_start():
    print("\n" + "=" * 60)
    print("【开始执行】")
    print("=" * 60)


def print_wave_separator(wave_num):
    print(f"\n{'─' * 60}")
    print(f">>> 进入波次 {wave_num}")
    print(f"{'─' * 60}")


def print_final_results(result):
    print("\n" + "=" * 60)
    print("【执行摘要】")
    print("=" * 60)
    print(f"  总任务数: {result.total_tasks}")
    print(f"  成功: {result.completed_tasks}")
    print(f"  失败: {result.failed_tasks}")
    print(f"  跳过: {result.skipped_tasks}")
    print(f"  超时: {result.timeout_tasks}")
    print(f"  总耗时: {result.total_duration:.2f} 秒")
    print(f"  执行波次: {len(result.wave_results)}")
    print("-" * 60)
    
    print("\n【波次详情】")
    for wave_result in result.wave_results:
        print(f"  波次 {wave_result.wave_number}:")
        print(f"    任务: {', '.join(wave_result.task_names)}")
        print(f"    耗时: {wave_result.duration:.2f} 秒")
        for task_res in wave_result.results:
            status_icon = {
                TaskStatus.SUCCESS: "✓",
                TaskStatus.FAILED: "✗",
                TaskStatus.SKIPPED: "⊘",
                TaskStatus.TIMEOUT: "⏱",
            }.get(task_res.status, "?")
            print(f"      {status_icon} {task_res.task_name}: {task_res.status.name} (耗时 {task_res.duration:.2f}秒)")
    
    print("\n" + "=" * 60)
    print("【聚合结果】")
    print("=" * 60)
    for task_name, task_result in result.task_results.items():
        print(f"\n[任务: {task_name}]")
        print(f"  状态: {task_result.status.name}")
        print(f"  波次: {task_result.wave_number}")
        print(f"  耗时: {task_result.duration:.2f} 秒" if task_result.duration else "  耗时: N/A")
        if task_result.result:
            print(f"  结果: {task_result.result}")
        if task_result.error:
            print(f"  错误: {task_result.error}")
    
    print("\n" + "=" * 60)
    if result.success:
        print("✓ 所有任务执行成功！")
    else:
        print("✗ 部分任务执行失败或被跳过")
    print("=" * 60)


async def main():
    print("=" * 60)
    print("图调度多工具异步并行调用演示")
    print("=" * 60)
    
    print("\n【任务依赖关系】")
    print("  task_a: 无依赖")
    print("  task_b: 无依赖")
    print("  task_c: 依赖 task_a 和 task_b")
    print("\n【预期执行流程】")
    print("  波次 1: task_a 和 task_b 并行执行")
    print("  波次 2: task_c 执行 (需等待 task_a 和 task_b 完成)")
    
    scheduler = GraphScheduler(default_timeout=10.0)
    
    task_a_def = TaskDefinition(
        name="task_a",
        dependencies=[],
        timeout=5.0,
        metadata={"description": "获取A数据"},
    )
    
    task_b_def = TaskDefinition(
        name="task_b",
        dependencies=[],
        timeout=5.0,
        metadata={"description": "获取B数据"},
    )
    
    task_c_def = TaskDefinition(
        name="task_c",
        dependencies=["task_a", "task_b"],
        timeout=3.0,
        metadata={"description": "合并A和B的数据"},
    )
    
    scheduler.add_task(task_a_def, task_a)
    scheduler.add_task(task_b_def, task_b)
    scheduler.add_task(task_c_def, task_c)
    
    waves = scheduler.get_waves()
    print_wave_info(waves)
    
    print_execution_start()
    
    for i, wave_tasks in enumerate(waves, 1):
        print_wave_separator(i)
    
    result = await scheduler.run()
    
    print_final_results(result)
    
    return 0 if result.success else 1


if __name__ == "__main__":
    exit_code = asyncio.run(main())
    sys.exit(exit_code)
