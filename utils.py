import time
import functools
from typing import Callable, Any, List, Dict, Optional
import os
import sys
import threading
import concurrent.futures
from dataclasses import dataclass, field
from enum import Enum


class TaskType(Enum):
    CPU = "CPU密集型"
    IO = "IO密集型"
    MIXED = "混合任务"
    HIGH_CONCURRENCY = "高并发IO"


@dataclass
class BenchmarkResult:
    name: str
    total_time: float
    task_type: str
    concurrency_model: str
    num_tasks: int
    success_count: int = 0
    error_count: int = 0
    timeout_count: int = 0
    avg_task_time: float = 0.0
    throughput: float = 0.0
    metadata: Dict[str, Any] = field(default_factory=dict)
    
    def __post_init__(self):
        if self.num_tasks > 0 and self.total_time > 0:
            self.throughput = self.num_tasks / self.total_time
    
    def __str__(self):
        base = (f"[{self.concurrency_model:15} - {self.task_type:10}] "
                f"{self.name:25} -> {self.total_time:.4f} 秒 "
                f"(吞吐: {self.throughput:.2f} 任务/秒)")
        
        if self.error_count > 0 or self.timeout_count > 0:
            base += f" [成功:{self.success_count}, 错误:{self.error_count}, 超时:{self.timeout_count}]"
        
        return base


class BenchmarkRunner:
    def __init__(self):
        self.results: List[BenchmarkResult] = []
        self._lock = threading.Lock()
    
    def add_result(self, result: BenchmarkResult):
        with self._lock:
            self.results.append(result)
            print(result)
    
    def get_results_by_type(self, task_type: str) -> List[BenchmarkResult]:
        return [r for r in self.results if r.task_type == task_type]
    
    def print_summary(self):
        print("\n" + "="*100)
        print("性能测试汇总")
        print("="*100)
        
        task_types = list(set(r.task_type for r in self.results))
        
        for task_type in sorted(task_types):
            results = self.get_results_by_type(task_type)
            if results:
                print(f"\n【{task_type}】")
                print("-"*100)
                print(f"{'并发模型':<20} {'实现方式':<20} {'耗时(秒)':<12} {'吞吐(任务/秒)':<18} {'状态':<15}")
                print("-"*100)
                
                for r in sorted(results, key=lambda x: x.total_time):
                    status = "正常"
                    if r.error_count > 0:
                        status = f"错误:{r.error_count}"
                    elif r.timeout_count > 0:
                        status = f"超时:{r.timeout_count}"
                    
                    print(f"{r.concurrency_model:<20} {r.name:<20} {r.total_time:<12.4f} "
                          f"{r.throughput:<18.2f} {status:<15}")
        
        print("="*100)
    
    def generate_comparison_table(self) -> str:
        lines = []
        lines.append("\n" + "="*100)
        lines.append("详细性能对比表")
        lines.append("="*100)
        
        cpu_results = [r for r in self.results if "CPU" in r.task_type or r.task_type == "混合任务"]
        io_results = [r for r in self.results if "IO" in r.task_type and r.task_type != "混合任务"]
        
        if cpu_results:
            lines.append("\n【CPU/混合任务性能排名】")
            lines.append("-"*100)
            for i, r in enumerate(sorted(cpu_results, key=lambda x: x.total_time), 1):
                speedup = cpu_results[-1].total_time / r.total_time if cpu_results else 1.0
                lines.append(f"  {i}. {r.concurrency_model:15} ({r.name:15}) -> {r.total_time:.4f}秒, 加速比: {speedup:.2f}x")
        
        if io_results:
            lines.append("\n【IO密集型任务性能排名】")
            lines.append("-"*100)
            for i, r in enumerate(sorted(io_results, key=lambda x: x.total_time), 1):
                speedup = io_results[-1].total_time / r.total_time if io_results else 1.0
                lines.append(f"  {i}. {r.concurrency_model:15} ({r.name:15}) -> {r.total_time:.4f}秒, 加速比: {speedup:.2f}x")
        
        return "\n".join(lines)


def timer(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(*args, **kwargs) -> Any:
        start_time = time.perf_counter()
        try:
            result = func(*args, **kwargs)
            end_time = time.perf_counter()
            elapsed = end_time - start_time
            print(f"[{func.__name__}] 执行时间: {elapsed:.4f} 秒")
            return result, elapsed, 0, 0
        except Exception as e:
            end_time = time.perf_counter()
            elapsed = end_time - start_time
            print(f"[{func.__name__}] 执行失败: {e}, 耗时: {elapsed:.4f} 秒")
            return None, elapsed, 1, 0
    return wrapper


def async_timer(func):
    @functools.wraps(func)
    async def wrapper(*args, **kwargs):
        start_time = time.perf_counter()
        try:
            result = await func(*args, **kwargs)
            end_time = time.perf_counter()
            elapsed = end_time - start_time
            print(f"[{func.__name__}] 执行时间: {elapsed:.4f} 秒")
            return result, elapsed, 0, 0
        except Exception as e:
            end_time = time.perf_counter()
            elapsed = end_time - start_time
            print(f"[{func.__name__}] 执行失败: {e}, 耗时: {elapsed:.4f} 秒")
            return None, elapsed, 1, 0
    return wrapper


def cpu_bound_task(n: int) -> int:
    count = 0
    for i in range(n):
        count += i
    return count


def io_bound_task(io_delay: float = 0.1) -> None:
    time.sleep(io_delay)


def mixed_task(cpu_n: int, io_delay: float) -> int:
    result = cpu_bound_task(cpu_n)
    time.sleep(io_delay)
    return result


async def async_io_bound_task(io_delay: float = 0.1) -> None:
    import asyncio
    await asyncio.sleep(io_delay)


async def async_mixed_task(cpu_n: int, io_delay: float) -> int:
    import asyncio
    result = cpu_bound_task(cpu_n)
    await asyncio.sleep(io_delay)
    return result


def get_system_info() -> dict:
    return {
        "python_version": sys.version,
        "cpu_count": os.cpu_count(),
        "platform": sys.platform,
    }


class TimeoutHelper:
    @staticmethod
    def run_with_timeout(func: Callable, timeout: float, *args, **kwargs):
        result = [None]
        exception = [None]
        completed = [False]
        
        def wrapper():
            try:
                result[0] = func(*args, **kwargs)
                completed[0] = True
            except Exception as e:
                exception[0] = e
        
        thread = threading.Thread(target=wrapper)
        thread.daemon = True
        thread.start()
        thread.join(timeout=timeout)
        
        if not completed[0]:
            return None, True
        if exception[0] is not None:
            raise exception[0]
        return result[0], False


class ErrorSimulator:
    def __init__(self, error_rate: float = 0.0, timeout_rate: float = 0.0):
        self.error_rate = error_rate
        self.timeout_rate = timeout_rate
        self._random = None
    
    def _get_random(self):
        if self._random is None:
            import random
            self._random = random.Random()
        return self._random
    
    def maybe_raise_error(self):
        r = self._get_random()
        if r.random() < self.error_rate:
            raise RuntimeError("模拟任务执行错误")
        if r.random() < self.timeout_rate:
            time.sleep(10)


def create_task_with_error_handling(base_func, error_rate: float = 0.0, timeout_rate: float = 0.0):
    simulator = ErrorSimulator(error_rate, timeout_rate)
    
    def wrapper(*args, **kwargs):
        simulator.maybe_raise_error()
        return base_func(*args, **kwargs)
    
    return wrapper
