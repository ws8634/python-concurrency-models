import time
import functools
from typing import Callable, Any, List
import os
import sys


def timer(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(*args, **kwargs) -> Any:
        start_time = time.perf_counter()
        result = func(*args, **kwargs)
        end_time = time.perf_counter()
        elapsed = end_time - start_time
        print(f"[{func.__name__}] 执行时间: {elapsed:.4f} 秒")
        return result, elapsed
    return wrapper


def cpu_bound_task(n: int) -> int:
    count = 0
    for i in range(n):
        count += i
    return count


def io_bound_task(io_delay: float = 0.1) -> None:
    time.sleep(io_delay)


async def async_io_bound_task(io_delay: float = 0.1) -> None:
    import asyncio
    await asyncio.sleep(io_delay)


def get_system_info() -> dict:
    return {
        "python_version": sys.version,
        "cpu_count": os.cpu_count(),
        "platform": sys.platform,
    }


class BenchmarkResult:
    def __init__(self, name: str, total_time: float, task_type: str,
                 concurrency_model: str, num_tasks: int):
        self.name = name
        self.total_time = total_time
        self.task_type = task_type
        self.concurrency_model = concurrency_model
        self.num_tasks = num_tasks
    
    def __str__(self):
        return (f"[{self.concurrency_model} - {self.task_type}] "
                f"{self.name}: {self.total_time:.4f} 秒 "
                f"({self.num_tasks} 任务)")


class BenchmarkRunner:
    def __init__(self):
        self.results: List[BenchmarkResult] = []
    
    def add_result(self, result: BenchmarkResult):
        self.results.append(result)
        print(result)
    
    def print_summary(self):
        print("\n" + "="*80)
        print("性能测试汇总")
        print("="*80)
        
        cpu_results = [r for r in self.results if r.task_type == "CPU密集型"]
        io_results = [r for r in self.results if r.task_type == "IO密集型"]
        
        if cpu_results:
            print("\n【CPU密集型任务】")
            print("-"*80)
            for r in sorted(cpu_results, key=lambda x: x.total_time):
                print(f"  {r.concurrency_model:15} -> {r.total_time:.4f} 秒")
        
        if io_results:
            print("\n【IO密集型任务】")
            print("-"*80)
            for r in sorted(io_results, key=lambda x: x.total_time):
                print(f"  {r.concurrency_model:15} -> {r.total_time:.4f} 秒")
        
        print("="*80)
