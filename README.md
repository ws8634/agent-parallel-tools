# 图调度多工具异步并行调用核心库

基于 Python 3.10+ 异步特性实现的图调度多工具并行调用框架，支持拓扑分波执行、超时控制、依赖失败传递和结果聚合。

## 项目结构

```
05-agent-parallel-toolcall/
├── graph_scheduler/          # 核心库
│   ├── __init__.py          # 模块导出
│   ├── types.py             # 类型定义和数据结构
│   ├── exceptions.py        # 异常类定义
│   ├── graph_builder.py     # 图构建调度模块
│   ├── executor.py          # 工具执行超时模块
│   ├── aggregator.py        # 结果聚合模块
│   └── scheduler.py         # 主调度器类
├── demo.py                   # 命令行演示程序
├── test_scheduler.py         # 单元测试
├── requirements.txt          # 依赖文件
└── README.md                 # 本文档
```

## 核心特性

### 1. 图构建调度 (Graph Builder)
- 支持任意 DAG（有向无环图）依赖关系
- 自动拓扑排序，划分执行波次
- 循环依赖检测
- 无效依赖检查

### 2. 工具执行超时 (Executor)
- 基于 `asyncio` 原生异步并发
- 任务级超时控制（可配置）
- 默认超时保护（30秒）
- 依赖失败传递：被依赖任务失败，当前任务自动标记为跳过

### 3. 结果聚合 (Aggregator)
- 内存聚合所有任务结果
- 波次执行统计
- 任务状态统计
- 详细的执行摘要

## 快速开始

### 环境要求
- Python 3.10+
- 无需额外依赖（仅使用 Python 标准库）

### 安装依赖

```bash
pip install -r requirements.txt
```

### 运行演示

在项目根目录执行：

```bash
python demo.py
```

演示程序包含三个任务：
- **task_a**: 无依赖，模拟耗时 2 秒
- **task_b**: 无依赖，模拟耗时 3 秒
- **task_c**: 依赖 task_a 和 task_b，模拟耗时 1 秒

**预期执行流程：**
```
波次 1: task_a 和 task_b 并行执行 (约 3 秒)
波次 2: task_c 执行 (需等待 task_a 和 task_b 完成，约 1 秒)
总耗时: 约 4 秒 (而非 2+3+1=6 秒)
```

### 运行测试

在项目根目录执行：

```bash
python -m pytest test_scheduler.py -v
```

或使用 Python 内置 unittest：

```bash
python -m unittest test_scheduler.py -v
```

测试覆盖：
- 无依赖任务同波执行（并行）
- 依赖顺序不被打破
- 循环依赖检测
- 依赖失败传递
- 超时控制
- 上下文数据传递

## 使用示例

### 基本用法

```python
import asyncio
from graph_scheduler import GraphScheduler, TaskDefinition

async def my_task(name: str, metadata: dict, context: dict):
    # context 包含已完成任务的结果
    return f"Task {name} completed"

async def main():
    # 创建调度器
    scheduler = GraphScheduler(default_timeout=10.0)
    
    # 定义任务和依赖关系
    # task_a 和 task_b 无依赖，可以并行
    scheduler.add_task(
        TaskDefinition(name="task_a", dependencies=[]),
        my_task
    )
    scheduler.add_task(
        TaskDefinition(name="task_b", dependencies=[]),
        my_task
    )
    # task_c 依赖 task_a 和 task_b，必须等它们完成
    scheduler.add_task(
        TaskDefinition(name="task_c", dependencies=["task_a", "task_b"]),
        my_task
    )
    
    # 执行调度
    result = await scheduler.run()
    
    # 查看结果
    print(f"总耗时: {result.total_duration:.2f}秒")
    print(f"成功任务: {result.completed_tasks}")
    
    # 访问单个任务结果
    task_a_result = result.task_results["task_a"]
    print(f"task_a 状态: {task_a_result.status}")
    print(f"task_a 结果: {task_a_result.result}")

if __name__ == "__main__":
    asyncio.run(main())
```

### 带超时配置

```python
# 任务级超时
scheduler.add_task(
    TaskDefinition(name="slow_task", dependencies=[], timeout=5.0),  # 5秒超时
    slow_executor
)
```

### 访问依赖任务结果

```python
async def dependent_task(name: str, metadata: dict, context: dict):
    # context 包含所有已完成任务的 TaskResult
    upstream_result = context.get("upstream_task")
    if upstream_result:
        data = upstream_result.result
        # 使用上游数据...
    return "done"
```

## 类型定义

### TaskDefinition
```python
@dataclass
class TaskDefinition:
    name: str                    # 任务名称（唯一标识）
    dependencies: List[str]      # 依赖的任务名称列表
    timeout: Optional[float]     # 超时时间（秒），None 则使用默认值
    metadata: Dict[str, Any]     # 任务元数据，传递给执行器
```

### TaskStatus
- `PENDING`: 待执行
- `RUNNING`: 执行中
- `SUCCESS`: 成功
- `FAILED`: 失败
- `TIMEOUT`: 超时
- `SKIPPED`: 跳过（依赖失败）

### TaskResult
```python
@dataclass
class TaskResult:
    task_name: str               # 任务名称
    status: TaskStatus           # 任务状态
    result: Any                  # 执行结果（成功时）
    error: Optional[Exception]   # 错误信息（失败/超时时）
    start_time: datetime         # 开始时间
    end_time: datetime           # 结束时间
    duration: float              # 耗时（秒）
    wave_number: int             # 所在波次
```

### SchedulerResult
```python
@dataclass
class SchedulerResult:
    success: bool                      # 所有任务是否成功
    total_tasks: int                   # 总任务数
    completed_tasks: int               # 成功数
    failed_tasks: int                  # 失败数
    skipped_tasks: int                 # 跳过数
    timeout_tasks: int                 # 超时数
    wave_results: List[WaveResult]     # 各波次执行详情
    task_results: Dict[str, TaskResult] # 各任务结果
    start_time: datetime               # 开始时间
    end_time: datetime                 # 结束时间
    total_duration: float              # 总耗时
```

## 异常处理

- `GraphSchedulerError`: 基类异常
- `InvalidGraphError`: 无效图结构
- `CircularDependencyError`: 循环依赖（含循环路径）
- `TaskNotFoundError`: 任务不存在
- `TimeoutError`: 任务超时
- `DependencyFailedError`: 依赖失败

## 设计原则

1. **拓扑分波执行**: 同一波次内的任务无依赖关系，可并发执行
2. **异步并发**: 基于 `asyncio.gather` 实现同波任务并行
3. **超时隔离**: 单任务超时不影响其他任务执行
4. **依赖传递失败**: 任一依赖失败，当前任务自动跳过，避免浪费资源
5. **内存聚合**: 所有结果在内存中聚合，便于后续处理

## 测试说明

测试文件 `test_scheduler.py` 包含以下测试用例：

### GraphBuilder 测试
- 空图处理
- 单任务调度
- 独立任务同波执行
- 线性依赖（A→B→C）
- 扇入依赖（A,B→C）
- 扇出依赖（A→B,C）
- 直接循环依赖检测
- 间接循环依赖检测
- 不存在的依赖检测
- 传递依赖获取

### 执行调度测试
- 独立任务并行执行（时间差验证）
- 依赖任务等待（执行顺序验证）
- 依赖失败传递（子任务跳过）
- 多依赖全需成功
- 任务超时控制
- 上下文数据传递

## 单条命令运行演示与测试

```bash
# 运行演示
python demo.py

# 运行测试
python -m pytest test_scheduler.py -v
```

## 许可证

MIT License
