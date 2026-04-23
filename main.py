import multiprocessing
import sys
import time
from typing import List, Dict, Optional
from dataclasses import dataclass, field

from utils import get_system_info, BenchmarkRunner, BenchmarkResult
from threading_benchmark import (
    run_threading_benchmarks,
    run_threading_mixed_benchmarks,
    run_threading_high_concurrency,
    run_threading_error_handling,
    sequential_io_bound,
    sequential_mixed_bound
)
from multiprocessing_benchmark import (
    run_multiprocessing_benchmarks,
    run_multiprocessing_mixed_benchmarks,
    run_multiprocessing_high_concurrency
)
from asyncio_benchmark import (
    run_asyncio_benchmarks,
    run_asyncio_mixed_benchmarks,
    run_asyncio_high_concurrency,
    run_asyncio_error_handling
)


@dataclass
class TestConfig:
    num_tasks: int = 10
    cpu_n: int = 5_000_000
    io_delay: float = 0.1
    mixed_cpu_n: int = 2_000_000
    high_concurrency_levels: List[int] = field(default_factory=lambda: [10, 50, 100, 200])
    high_concurrency_io_delay: float = 0.05
    error_rate: float = 0.2
    timeout_seconds: float = 0.05


def print_enhanced_comparison_report(runner: BenchmarkRunner, config: TestConfig):
    print("\n" + "="*120)
    print("增强版 Python 并发模型对比报告")
    print("="*120)
    
    print("\n【测试环境】")
    print("-"*120)
    system_info = get_system_info()
    print(f"  Python 版本: {system_info['python_version'].split()[0]}")
    print(f"  CPU 核心数: {system_info['cpu_count']}")
    print(f"  平台: {system_info['platform']}")
    print(f"  测试参数: {config.num_tasks} 任务, CPU计算量: {config.cpu_n:,}, IO延迟: {config.io_delay}秒")
    
    print("\n【一、底层原理对比】")
    print("-"*120)
    
    principle_table = """
┌──────────────┬────────────────────────────────────────────────────────────────────────────────┐
│    特性      │                              三种并发模型对比                                    │
├──────────────┼──────────────────────────┬──────────────────────────┬───────────────────────────┤
│              │       Threading          │     Multiprocessing      │         Asyncio           │
├──────────────┼──────────────────────────┼──────────────────────────┼───────────────────────────┤
│ GIL 影响     │ 受限，IO时释放          │ 无影响，独立GIL          │ 单线程，无GIL切换         │
├──────────────┼──────────────────────────┼──────────────────────────┼───────────────────────────┤
│ 调度方式     │ 内核级抢占式            │ 内核级独立调度            │ 用户态协作式              │
├──────────────┼──────────────────────────┼──────────────────────────┼───────────────────────────┤
│ 上下文切换   │ 中等开销，内核态切换     │ 高开销，地址空间切换      │ 极低开销，用户态切换       │
├──────────────┼──────────────────────────┼──────────────────────────┼───────────────────────────┤
│ 内存共享     │ 共享地址空间，需同步     │ 独立空间，需IPC           │ 单线程共享，无需同步       │
├──────────────┼──────────────────────────┼──────────────────────────┼───────────────────────────┤
│ 适用场景     │ IO密集型，中等并发       │ CPU密集型，多核利用       │ 高并发IO，事件驱动         │
└──────────────┴──────────────────────────┴──────────────────────────┴───────────────────────────┘
"""
    print(principle_table)
    
    print("\n【二、性能测试汇总】")
    print("="*120)
    
    print("\n2.1 CPU 密集型任务性能排名")
    print("-"*120)
    cpu_results = [r for r in runner.results if "CPU" in r.task_type and r.total_time > 0]
    if cpu_results:
        cpu_results_sorted = sorted(cpu_results, key=lambda x: x.total_time)
        baseline = max(r.total_time for r in cpu_results_sorted)
        
        print(f"{'排名':<6}{'并发模型':<20}{'实现方式':<20}{'耗时(秒)':<12}{'吞吐(任务/秒)':<15}{'加速比':<10}{'状态':<10}")
        print("-"*120)
        
        for i, r in enumerate(cpu_results_sorted, 1):
            speedup = baseline / r.total_time if r.total_time > 0 else 0
            status = "正常" if r.error_count == 0 else f"错误:{r.error_count}"
            print(f"{i:<6}{r.concurrency_model:<20}{r.name:<20}{r.total_time:<12.4f}"
                  f"{r.throughput:<15.2f}{speedup:<10.2f}{status:<10}")
    
    print("\n2.2 IO 密集型任务性能排名")
    print("-"*120)
    io_results = [r for r in runner.results if r.task_type == "IO密集型" and r.total_time > 0]
    if io_results:
        io_results_sorted = sorted(io_results, key=lambda x: x.total_time)
        baseline = max(r.total_time for r in io_results_sorted)
        
        print(f"{'排名':<6}{'并发模型':<20}{'实现方式':<20}{'耗时(秒)':<12}{'吞吐(任务/秒)':<15}{'加速比':<10}{'状态':<10}")
        print("-"*120)
        
        for i, r in enumerate(io_results_sorted, 1):
            speedup = baseline / r.total_time if r.total_time > 0 else 0
            status = "正常" if r.error_count == 0 else f"错误:{r.error_count}"
            print(f"{i:<6}{r.concurrency_model:<20}{r.name:<20}{r.total_time:<12.4f}"
                  f"{r.throughput:<15.2f}{speedup:<10.2f}{status:<10}")
    
    print("\n2.3 混合任务性能排名")
    print("-"*120)
    mixed_results = [r for r in runner.results if r.task_type == "混合任务" and r.total_time > 0]
    if mixed_results:
        mixed_results_sorted = sorted(mixed_results, key=lambda x: x.total_time)
        baseline = max(r.total_time for r in mixed_results_sorted)
        
        print(f"{'排名':<6}{'并发模型':<20}{'实现方式':<20}{'耗时(秒)':<12}{'吞吐(任务/秒)':<15}{'加速比':<10}{'状态':<10}")
        print("-"*120)
        
        for i, r in enumerate(mixed_results_sorted, 1):
            speedup = baseline / r.total_time if r.total_time > 0 else 0
            status = "正常" if r.error_count == 0 else f"错误:{r.error_count}"
            print(f"{i:<6}{r.concurrency_model:<20}{r.name:<20}{r.total_time:<12.4f}"
                  f"{r.throughput:<15.2f}{speedup:<10.2f}{status:<10}")
    
    print("\n2.4 高并发 IO 扩展性分析")
    print("-"*120)
    high_concurrency_results = [r for r in runner.results if r.task_type == "高并发IO" and r.total_time > 0]
    if high_concurrency_results:
        from collections import defaultdict
        grouped = defaultdict(list)
        for r in high_concurrency_results:
            grouped[r.concurrency_model].append(r)
        
        for model, results in grouped.items():
            results_sorted = sorted(results, key=lambda x: x.metadata.get("concurrency", 0))
            print(f"\n【{model}】")
            print(f"{'并发数':<10}{'耗时(秒)':<12}{'吞吐(任务/秒)':<15}{'单任务耗时(秒)':<15}")
            print("-"*55)
            for r in results_sorted:
                concurrency = r.metadata.get("concurrency", r.num_tasks)
                per_task = r.total_time / r.num_tasks if r.num_tasks > 0 else 0
                print(f"{concurrency:<10}{r.total_time:<12.4f}{r.throughput:<15.2f}{per_task:<15.6f}")
    
    print("\n【三、异常处理与超时控制测试】")
    print("-"*120)
    error_results = [r for r in runner.results if r.task_type in ["异常控制", "超时控制", "并发控制"]]
    if error_results:
        print(f"{'并发模型':<20}{'测试类型':<15}{'总任务':<10}{'成功':<10}{'错误':<10}{'超时':<10}{'耗时(秒)':<12}")
        print("-"*100)
        for r in error_results:
            print(f"{r.concurrency_model:<20}{r.task_type:<15}{r.num_tasks:<10}"
                  f"{r.success_count:<10}{r.error_count:<10}{r.timeout_count:<10}{r.total_time:<12.4f}")
    
    print("\n【四、工程化选型建议】")
    print("="*120)
    
    recommendations = """
┌────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                      选型决策树                                                      │
├────────────────────────────────────────────────────────────────────────────────────────────────────┤
│                                                                                                    │
│  任务类型?                                                                                         │
│  ├── CPU 密集型 ────────────────────────────────────────────────→ 选择 Multiprocessing          │
│  │     (科学计算、图像处理、数据处理)                                  (真正多核并行)               │
│  │                                                                                                │
│  └── IO 密集型 ────────────────────┐                                                            │
│        (网络请求、文件读写、数据库)  │                                                            │
│                                    │                                                            │
│                                    ├── 并发量级?                                                  │
│                                    ├── 低/中等 (< 500) ────────→ 选择 Threading 或 Asyncio     │
│                                    │     (代码简单，生态成熟)                                       │
│                                    │                                                            │
│                                    └── 高并发 (> 500) ──────────→ 选择 Asyncio                  │
│                                          (极低开销，高扩展性)                                      │
│                                                                                                    │
│  特殊场景:                                                                                         │
│  ├── 需要共享状态 ─────────────────────→ Threading (需同步) 或 Asyncio (天然安全)              │
│  ├── 需要隔离性 ───────────────────────→ Multiprocessing                                        │
│  ├── 已有同步代码库 ──────────────────→ Threading (ThreadPoolExecutor)                           │
│  └── 需要异步生态 (aiohttp等) ────────→ Asyncio                                                  │
│                                                                                                    │
└────────────────────────────────────────────────────────────────────────────────────────────────────┘
"""
    print(recommendations)
    
    print("\n【五、关键瓶颈与优化建议】")
    print("-"*120)
    
    bottlenecks = """
  Threading 瓶颈:
    • GIL 导致 CPU 密集型任务无法真正并行
    • 线程数量过多时上下文切换开销显著增加
    • 建议: 线程池大小控制在 CPU核心数 * 2 ~ 10 之间
    
  Multiprocessing 瓶颈:
    • 进程创建/销毁开销大
    • 进程间通信 (IPC) 开销高
    • 内存占用大 (每个进程独立空间)
    • 建议: 使用进程池复用进程，减少 IPC 频率
    
  Asyncio 瓶颈:
    • CPU 密集型代码会阻塞整个事件循环
    • 需要异步版本的库 (aiohttp 代替 requests)
    • 调试困难
    • 建议: CPU任务使用 run_in_executor，避免阻塞事件循环
"""
    print(bottlenecks)
    
    print("\n【六、混合模式最佳实践】")
    print("-"*120)
    
    best_practices = """
  推荐混合模式:
  
  1. Asyncio + ThreadPoolExecutor
     └── 场景: 高并发 IO 为主，偶尔需要调用同步阻塞库
     └── 示例: asyncio 事件循环处理网络请求，同步库调用丢给线程池
     
  2. Asyncio + ProcessPoolExecutor
     └── 场景: IO 循环中需要处理 CPU 密集型任务
     └── 示例: Web 服务器接收请求 (asyncio)，图像处理 (ProcessPool)
     
  3. Multiprocessing + Threading
     └── 场景: 每个 CPU 任务内部包含多个 IO 操作
     └── 示例: 多进程处理数据，每个进程内用线程处理文件读写
     
  4. 分层架构
     └── 入口层: FastAPI/Flask (同步或异步)
     └── 业务层: 根据任务类型选择合适的并发模型
     └── 数据层: 连接池 + 批量操作
"""
    print(best_practices)
    
    print("\n" + "="*120)
    print("对比报告结束")
    print("="*120)


def run_basic_tests(runner: BenchmarkRunner, config: TestConfig):
    print("\n" + "="*120)
    print("第一阶段：基础并发测试 (CPU密集型 + IO密集型)")
    print("="*120)
    
    run_threading_benchmarks(
        runner,
        num_tasks=config.num_tasks,
        cpu_n=config.cpu_n,
        io_delay=config.io_delay
    )
    
    run_multiprocessing_benchmarks(
        runner,
        num_tasks=config.num_tasks,
        cpu_n=config.cpu_n,
        io_delay=config.io_delay
    )
    
    run_asyncio_benchmarks(
        runner,
        num_tasks=config.num_tasks,
        cpu_n=config.cpu_n,
        io_delay=config.io_delay
    )


def run_mixed_tests(runner: BenchmarkRunner, config: TestConfig):
    print("\n" + "="*120)
    print("第二阶段：混合任务测试 (CPU + IO 组合)")
    print("="*120)
    
    print("\n--- 串行混合任务（基准）---")
    result, elapsed, _, _ = sequential_mixed_bound(
        config.num_tasks, 
        config.mixed_cpu_n, 
        config.io_delay
    )
    runner.add_result(BenchmarkResult(
        name="串行混合",
        total_time=elapsed,
        task_type="混合任务",
        concurrency_model="串行(基准)",
        num_tasks=config.num_tasks,
        success_count=config.num_tasks
    ))
    
    run_threading_mixed_benchmarks(
        runner,
        num_tasks=config.num_tasks,
        cpu_n=config.mixed_cpu_n,
        io_delay=config.io_delay
    )
    
    run_multiprocessing_mixed_benchmarks(
        runner,
        num_tasks=config.num_tasks,
        cpu_n=config.mixed_cpu_n,
        io_delay=config.io_delay
    )
    
    run_asyncio_mixed_benchmarks(
        runner,
        num_tasks=config.num_tasks,
        cpu_n=config.mixed_cpu_n,
        io_delay=config.io_delay
    )


def run_high_concurrency_tests(runner: BenchmarkRunner, config: TestConfig):
    print("\n" + "="*120)
    print("第三阶段：高并发 IO 压测 (不同并发量级)")
    print("="*120)
    
    print("\n--- 串行 IO（高并发基准）---")
    max_concurrency = max(config.high_concurrency_levels)
    result, elapsed, _, _ = sequential_io_bound(max_concurrency, config.high_concurrency_io_delay)
    runner.add_result(BenchmarkResult(
        name=f"串行IO-{max_concurrency}",
        total_time=elapsed,
        task_type="高并发IO",
        concurrency_model="串行(基准)",
        num_tasks=max_concurrency,
        success_count=max_concurrency,
        metadata={"concurrency": max_concurrency}
    ))
    
    run_threading_high_concurrency(
        runner,
        concurrency_levels=config.high_concurrency_levels,
        io_delay=config.high_concurrency_io_delay
    )
    
    process_concurrency = [min(x, 30) for x in config.high_concurrency_levels[:3]]
    run_multiprocessing_high_concurrency(
        runner,
        concurrency_levels=process_concurrency,
        io_delay=config.high_concurrency_io_delay
    )
    
    run_asyncio_high_concurrency(
        runner,
        concurrency_levels=config.high_concurrency_levels,
        io_delay=config.high_concurrency_io_delay
    )


def run_error_handling_tests(runner: BenchmarkRunner, config: TestConfig):
    print("\n" + "="*120)
    print("第四阶段：异常处理与超时控制测试")
    print("="*120)
    
    run_threading_error_handling(
        runner,
        num_tasks=20,
        io_delay=config.io_delay,
        error_rate=config.error_rate
    )
    
    run_asyncio_error_handling(
        runner,
        num_tasks=20,
        io_delay=config.io_delay,
        error_rate=config.error_rate
    )


def main():
    multiprocessing.freeze_support()
    
    config = TestConfig(
        num_tasks=10,
        cpu_n=3_000_000,
        io_delay=0.1,
        mixed_cpu_n=1_000_000,
        high_concurrency_levels=[10, 50, 100, 200],
        high_concurrency_io_delay=0.05,
        error_rate=0.2,
        timeout_seconds=0.05
    )
    
    print("\n" + "="*120)
    print("Python 并发模型深度对比测试 (增强版)")
    print("="*120)
    
    system_info = get_system_info()
    print(f"\n系统信息:")
    print(f"  Python 版本: {system_info['python_version'].split()[0]}")
    print(f"  CPU 核心数: {system_info['cpu_count']}")
    print(f"  平台: {system_info['platform']}")
    
    print(f"\n测试配置:")
    print(f"  基础任务数: {config.num_tasks}")
    print(f"  CPU 任务复杂度: {config.cpu_n:,} 次循环")
    print(f"  IO 延迟: {config.io_delay} 秒")
    print(f"  高并发级别: {config.high_concurrency_levels}")
    print(f"  错误率: {config.error_rate*100}%")
    
    runner = BenchmarkRunner()
    
    run_basic_tests(runner, config)
    run_mixed_tests(runner, config)
    run_high_concurrency_tests(runner, config)
    run_error_handling_tests(runner, config)
    
    print("\n" + "="*120)
    print("所有测试完成，正在生成报告...")
    print("="*120)
    
    runner.print_summary()
    print_enhanced_comparison_report(runner, config)


if __name__ == "__main__":
    main()
