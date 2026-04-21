"""
Python 并发模型深度对比专题

本项目提供了 threading、multiprocessing、asyncio 三种并发模型的完整对比：

1. 底层原理讲解
2. 性能对比测试
3. 工程化代码模板
4. 详细选型建议

运行方式:
    python main.py          # 运行完整对比测试
    python main.py quick    # 运行快速测试
    python main.py template # 查看工程化模板使用方法
"""

import multiprocessing
import sys
from typing import List, Optional

from core.metrics import SystemInfo
from framework.runner import ConcurrencyFramework, TestScenario
from framework.reporter import ComparisonReporter, ReportFormat


def run_quick_test():
    """快速测试 - 验证所有模型正常运行"""
    print("\n" + "="*100)
    print("快速验证测试")
    print("="*100)
    
    framework = ConcurrencyFramework()
    
    print(f"\n可用并发模型: {framework.available_models}")
    
    print(f"\n系统信息:")
    info = SystemInfo.collect()
    print(f"  Python: {info.python_version}")
    print(f"  CPU Cores: {info.cpu_count}")
    print(f"  Platform: {info.platform}")
    
    print("\n执行简单测试 (5 任务, 轻量级)...")
    
    report = framework.run_full_comparison(num_tasks=5)
    
    reporter = ComparisonReporter(report)
    reporter.print_report(ReportFormat.CONSOLE)


def run_full_comparison():
    """完整对比测试"""
    print("\n" + "="*100)
    print("Python 并发模型完整对比测试")
    print("="*100)
    
    framework = ConcurrencyFramework()
    
    print(f"\n【模型信息】")
    for model_name in framework.available_models:
        info = framework.get_model_info(model_name)
        if info:
            print(f"\n  {model_name}:")
            print(f"    描述: {info.description}")
            print(f"    GIL 影响: {info.gil_impact}")
            print(f"    上下文切换: {info.context_switch_cost}")
            print(f"    内存模型: {info.memory_model}")
            print(f"    适用场景: {', '.join(info.typical_use_cases)}")
    
    print(f"\n{'='*100}")
    print("执行性能测试...")
    print("="*100)
    
    report = framework.run_full_comparison(num_tasks=10)
    
    reporter = ComparisonReporter(report)
    reporter.print_report(ReportFormat.CONSOLE)


def run_scaling_test():
    """并发规模扩展测试"""
    print("\n" + "="*100)
    print("并发规模扩展测试")
    print("="*100)
    
    framework = ConcurrencyFramework()
    
    concurrency_levels = [10, 50, 100]
    
    print(f"\n测试不同并发规模下的性能表现: {concurrency_levels}")
    
    for level in concurrency_levels:
        print(f"\n{'='*60}")
        print(f"并发规模: {level} 任务")
        print("="*60)
        
        result = framework.run_benchmark(
            scenario=TestScenario.IO_BOUND,
            num_tasks=level,
            io_delay=0.05,
        )
        
        for bench in result.benchmark_results:
            print(f"  {bench.model_name:15} -> "
                  f"时间: {bench.performance.total_time:.4f}s, "
                  f"吞吐量: {bench.performance.throughput:.2f} 任务/s")


def show_template_usage():
    """展示工程化模板使用方法"""
    print("\n" + "="*100)
    print("工程化代码模板使用指南")
    print("="*100)
    
    print("""
本项目提供了三个可直接使用的工程化模板:

1. Web 服务模板 (templates/web_server.py)
   ┌─────────────────────────────────────────────────────────────────┐
   │ AsyncWebServerTemplate  - 基于 Asyncio 的高性能 Web 服务        │
   │ ThreadedWebServerTemplate - 基于 Threading 的传统 Web 服务     │
   └─────────────────────────────────────────────────────────────────┘
   
   使用方式:
       from templates.web_server import AsyncWebServerTemplate, Request, Response
       
       server = AsyncWebServerTemplate(host="localhost", port=8080)
       
       @server.route("/")
       async def index(request: Request) -> Response:
           return Response.json({"message": "Hello World"})
       
       import asyncio
       asyncio.run(server.start())


2. 数据处理模板 (templates/data_processing.py)
   ┌─────────────────────────────────────────────────────────────────┐
   │ ParallelDataProcessor    - 基于进程池的并行数据处理             │
   │ DistributedDataProcessor - 基于多进程队列的流水线处理           │
   └─────────────────────────────────────────────────────────────────┘
   
   使用方式:
       from templates.data_processing import ParallelDataProcessor, create_data_chunks
       
       def process_data(chunk):
           # 你的数据处理逻辑
           return [x * 2 for x in chunk]
       
       data = list(range(10000))
       chunks = list(create_data_chunks(data, chunk_size=1000))
       
       processor = ParallelDataProcessor(
           processor_func=process_data,
           num_workers=4,
       )
       
       results = processor.process(iter(chunks))


3. 定时任务模板 (templates/scheduled_tasks.py)
   ┌─────────────────────────────────────────────────────────────────┐
   │ SchedulerTemplate      - 基于 Threading 的传统定时任务调度器    │
   │ AsyncSchedulerTemplate - 基于 Asyncio 的异步定时任务调度器      │
   └─────────────────────────────────────────────────────────────────┘
   
   使用方式:
       from templates.scheduled_tasks import SchedulerTemplate
       import time
       
       def my_task(name):
           print(f"Task executed: {name}")
       
       scheduler = SchedulerTemplate(max_workers=5)
       
       # 定时执行 (每 1 秒一次, 最多 5 次)
       scheduler.add_task(
           my_task,
           interval=1.0,
           args=("Periodic Task",),
           max_runs=5,
       )
       
       # 延迟执行 (2 秒后)
       scheduler.add_task(
           my_task,
           delay=2.0,
           args=("Delayed Task",),
       )
       
       scheduler.start()
       time.sleep(10)
       scheduler.stop()


运行模板演示:
    python -m templates.web_server          # Async Web 服务器演示
    python -m templates.web_server threaded # Threaded Web 服务器演示
    python -m templates.data_processing     # 并行数据处理演示
    python -m templates.data_processing distributed # 流水线处理演示
    python -m templates.scheduled_tasks     # 定时任务演示
    python -m templates.scheduled_tasks async # 异步定时任务演示
""")


def main():
    multiprocessing.freeze_support()
    
    if len(sys.argv) > 1:
        command = sys.argv[1]
        
        if command == "quick":
            run_quick_test()
        elif command == "template":
            show_template_usage()
        elif command == "scaling":
            run_scaling_test()
        else:
            print(f"未知命令: {command}")
            print("可用命令: quick, template, scaling")
    else:
        run_full_comparison()


if __name__ == "__main__":
    main()
