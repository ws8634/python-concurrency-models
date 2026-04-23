import asyncio
import functools
import time
from typing import List, Tuple, Any
from concurrent.futures import ThreadPoolExecutor, as_completed
from utils import (
    cpu_bound_task, io_bound_task, mixed_task,
    async_io_bound_task, async_mixed_task,
    timer, BenchmarkResult, BenchmarkRunner
)


def run_asyncio_io_wrapper(num_tasks: int, io_delay: float):
    async def task():
        tasks = []
        success_count = 0
        error_count = 0
        
        async def wrapped_task():
            nonlocal success_count, error_count
            try:
                await async_io_bound_task(io_delay)
                success_count += 1
                return None
            except Exception:
                error_count += 1
                return None
        
        for _ in range(num_tasks):
            t = asyncio.create_task(wrapped_task())
            tasks.append(t)
        
        await asyncio.gather(*tasks)
        return success_count, error_count
    
    start = time.perf_counter()
    success, error = asyncio.run(task())
    elapsed = time.perf_counter() - start
    print(f"[run_asyncio_io] 执行时间: {elapsed:.4f} 秒")
    return (success, error), elapsed, 0, 0


def run_asyncio_cpu_wrapper(num_tasks: int, n: int):
    async def task():
        loop = asyncio.get_running_loop()
        success_count = 0
        error_count = 0
        
        async def wrapped_task():
            nonlocal success_count, error_count
            try:
                await loop.run_in_executor(None, cpu_bound_task, n)
                success_count += 1
            except Exception:
                error_count += 1
        
        tasks = [wrapped_task() for _ in range(num_tasks)]
        await asyncio.gather(*tasks)
        return success_count, error_count
    
    start = time.perf_counter()
    success, error = asyncio.run(task())
    elapsed = time.perf_counter() - start
    print(f"[run_asyncio_cpu] 执行时间: {elapsed:.4f} 秒")
    return (success, error), elapsed, 0, 0


def run_asyncio_cpu_no_executor_wrapper(num_tasks: int, n: int):
    async def task():
        success_count = 0
        error_count = 0
        
        for _ in range(num_tasks):
            try:
                cpu_bound_task(n)
                success_count += 1
            except Exception:
                error_count += 1
        
        return success_count, error_count
    
    start = time.perf_counter()
    success, error = asyncio.run(task())
    elapsed = time.perf_counter() - start
    print(f"[run_asyncio_cpu_no_executor] 执行时间: {elapsed:.4f} 秒")
    return (success, error), elapsed, 0, 0


def run_asyncio_mixed_wrapper(num_tasks: int, cpu_n: int, io_delay: float):
    async def task():
        success_count = 0
        error_count = 0
        
        async def wrapped_task():
            nonlocal success_count, error_count
            try:
                await async_mixed_task(cpu_n, io_delay)
                success_count += 1
            except Exception:
                error_count += 1
        
        tasks = [asyncio.create_task(wrapped_task()) for _ in range(num_tasks)]
        await asyncio.gather(*tasks)
        return success_count, error_count
    
    start = time.perf_counter()
    success, error = asyncio.run(task())
    elapsed = time.perf_counter() - start
    print(f"[run_asyncio_mixed] 执行时间: {elapsed:.4f} 秒")
    return (success, error), elapsed, 0, 0


def run_asyncio_mixed_executor_wrapper(num_tasks: int, cpu_n: int, io_delay: float):
    async def task():
        loop = asyncio.get_running_loop()
        success_count = 0
        error_count = 0
        
        async def wrapped_task():
            nonlocal success_count, error_count
            try:
                await loop.run_in_executor(None, cpu_bound_task, cpu_n)
                await asyncio.sleep(io_delay)
                success_count += 1
            except Exception:
                error_count += 1
        
        tasks = [wrapped_task() for _ in range(num_tasks)]
        await asyncio.gather(*tasks)
        return success_count, error_count
    
    start = time.perf_counter()
    success, error = asyncio.run(task())
    elapsed = time.perf_counter() - start
    print(f"[run_asyncio_mixed_executor] 执行时间: {elapsed:.4f} 秒")
    return (success, error), elapsed, 0, 0


def run_asyncio_high_concurrency_wrapper(num_tasks: int, io_delay: float):
    async def task():
        success_count = 0
        error_count = 0
        
        async def wrapped_task():
            nonlocal success_count, error_count
            try:
                await async_io_bound_task(io_delay)
                success_count += 1
            except Exception:
                error_count += 1
        
        tasks = [asyncio.create_task(wrapped_task()) for _ in range(num_tasks)]
        await asyncio.gather(*tasks)
        return success_count, error_count
    
    start = time.perf_counter()
    success, error = asyncio.run(task())
    elapsed = time.perf_counter() - start
    print(f"[run_asyncio_high_concurrency_{num_tasks}] 执行时间: {elapsed:.4f} 秒")
    return (success, error), elapsed, 0, 0


def run_asyncio_error_handling_wrapper(num_tasks: int, io_delay: float, error_rate: float):
    import random
    
    async def task():
        success_count = 0
        error_count = 0
        
        async def wrapped_task():
            nonlocal success_count, error_count
            try:
                if random.random() < error_rate:
                    raise RuntimeError("模拟任务错误")
                await async_io_bound_task(io_delay)
                success_count += 1
            except Exception:
                error_count += 1
        
        tasks = [asyncio.create_task(wrapped_task()) for _ in range(num_tasks)]
        await asyncio.gather(*tasks)
        return success_count, error_count
    
    start = time.perf_counter()
    success, error = asyncio.run(task())
    elapsed = time.perf_counter() - start
    print(f"[run_asyncio_error_handling] 执行时间: {elapsed:.4f} 秒")
    return (success, error), elapsed, 0, 0


def run_asyncio_timeout_wrapper(num_tasks: int, io_delay: float, timeout: float):
    async def task():
        success_count = 0
        error_count = 0
        timeout_count = 0
        
        async def wrapped_task():
            nonlocal success_count, error_count, timeout_count
            try:
                await asyncio.wait_for(async_io_bound_task(io_delay), timeout=timeout)
                success_count += 1
            except asyncio.TimeoutError:
                timeout_count += 1
            except Exception:
                error_count += 1
        
        tasks = [asyncio.create_task(wrapped_task()) for _ in range(num_tasks)]
        await asyncio.gather(*tasks)
        return success_count, error_count, timeout_count
    
    start = time.perf_counter()
    success, error, timeout_cnt = asyncio.run(task())
    elapsed = time.perf_counter() - start
    print(f"[run_asyncio_timeout] 执行时间: {elapsed:.4f} 秒")
    return (success, error, timeout_cnt), elapsed, 0, 0


def run_asyncio_semaphore_wrapper(num_tasks: int, io_delay: float, max_concurrent: int):
    async def task():
        semaphore = asyncio.Semaphore(max_concurrent)
        success_count = 0
        error_count = 0
        
        async def bounded_task():
            nonlocal success_count, error_count
            async with semaphore:
                try:
                    await async_io_bound_task(io_delay)
                    success_count += 1
                except Exception:
                    error_count += 1
        
        tasks = [asyncio.create_task(bounded_task()) for _ in range(num_tasks)]
        await asyncio.gather(*tasks)
        return success_count, error_count
    
    start = time.perf_counter()
    success, error = asyncio.run(task())
    elapsed = time.perf_counter() - start
    print(f"[run_asyncio_semaphore] 执行时间: {elapsed:.4f} 秒")
    return (success, error), elapsed, 0, 0


def run_asyncio_benchmarks(runner: BenchmarkRunner, num_tasks: int = 10,
                            cpu_n: int = 5_000_000, io_delay: float = 0.1):
    print("\n" + "="*100)
    print("Asyncio 并发模型测试")
    print("="*100)
    
    print("\n--- Asyncio IO 密集型（原生 asyncio）---")
    result_data = run_asyncio_io_wrapper(num_tasks, io_delay)
    (success, error), elapsed, _, _ = result_data
    runner.add_result(BenchmarkResult(
        name="原生AsyncioIO",
        total_time=elapsed,
        task_type="IO密集型",
        concurrency_model="Asyncio",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))
    
    print("\n--- Asyncio CPU 密集型（使用 ThreadPoolExecutor）---")
    result_data = run_asyncio_cpu_wrapper(num_tasks, cpu_n)
    (success, error), elapsed, _, _ = result_data
    runner.add_result(BenchmarkResult(
        name="Asyncio+ExecutorCPU",
        total_time=elapsed,
        task_type="CPU密集型",
        concurrency_model="Asyncio+Executor",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))
    
    print("\n--- Asyncio CPU 密集型（纯协程，无Executor）---")
    result_data = run_asyncio_cpu_no_executor_wrapper(num_tasks, cpu_n)
    (success, error), elapsed, _, _ = result_data
    runner.add_result(BenchmarkResult(
        name="纯AsyncioCPU",
        total_time=elapsed,
        task_type="CPU密集型",
        concurrency_model="Asyncio(Pure)",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))


def run_asyncio_mixed_benchmarks(runner: BenchmarkRunner, num_tasks: int = 10,
                                  cpu_n: int = 2_000_000, io_delay: float = 0.1):
    print("\n" + "="*100)
    print("Asyncio 混合任务测试")
    print("="*100)
    
    print("\n--- Asyncio 纯协程混合任务 ---")
    result_data = run_asyncio_mixed_wrapper(num_tasks, cpu_n, io_delay)
    (success, error), elapsed, _, _ = result_data
    runner.add_result(BenchmarkResult(
        name="纯协程混合",
        total_time=elapsed,
        task_type="混合任务",
        concurrency_model="Asyncio(Pure)",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))
    
    print("\n--- Asyncio 混合任务（CPU用Executor）---")
    result_data = run_asyncio_mixed_executor_wrapper(num_tasks, cpu_n, io_delay)
    (success, error), elapsed, _, _ = result_data
    runner.add_result(BenchmarkResult(
        name="混合+Executor",
        total_time=elapsed,
        task_type="混合任务",
        concurrency_model="Asyncio+Executor",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))


def run_asyncio_high_concurrency(runner: BenchmarkRunner, concurrency_levels: List[int] = None,
                                  io_delay: float = 0.05):
    if concurrency_levels is None:
        concurrency_levels = [10, 50, 100, 200, 500]
    
    print("\n" + "="*100)
    print("Asyncio 高并发 IO 压测")
    print("="*100)
    
    for num_tasks in concurrency_levels:
        print(f"\n--- 并发数: {num_tasks} ---")
        
        result_data = run_asyncio_high_concurrency_wrapper(num_tasks, io_delay)
        (success, error), elapsed, _, _ = result_data
        
        runner.add_result(BenchmarkResult(
            name=f"Asyncio-{num_tasks}",
            total_time=elapsed,
            task_type="高并发IO",
            concurrency_model="Asyncio",
            num_tasks=num_tasks,
            success_count=success,
            error_count=error,
            metadata={"concurrency": num_tasks}
        ))


def run_asyncio_error_handling(runner: BenchmarkRunner, num_tasks: int = 20,
                                io_delay: float = 0.1, error_rate: float = 0.2):
    print("\n" + "="*100)
    print("Asyncio 异常与超时控制测试")
    print("="*100)
    
    print(f"\n--- 异常处理测试 (错误率: {error_rate*100}%) ---")
    result_data = run_asyncio_error_handling_wrapper(num_tasks, io_delay, error_rate)
    (success, error), elapsed, _, _ = result_data
    
    runner.add_result(BenchmarkResult(
        name="异常处理测试",
        total_time=elapsed,
        task_type="异常控制",
        concurrency_model="Asyncio",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))
    
    print("\n--- 超时控制测试 (超时: 0.05秒, IO延迟: 0.1秒) ---")
    result_data = run_asyncio_timeout_wrapper(num_tasks, io_delay, timeout=0.05)
    (success, error, timeout), elapsed, _, _ = result_data
    
    runner.add_result(BenchmarkResult(
        name="超时控制测试",
        total_time=elapsed,
        task_type="超时控制",
        concurrency_model="Asyncio",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error,
        timeout_count=timeout
    ))
    
    print("\n--- 信号量限流测试 (100任务, 最大并发50) ---")
    result_data = run_asyncio_semaphore_wrapper(100, 0.01, max_concurrent=50)
    (success, error), elapsed, _, _ = result_data
    
    runner.add_result(BenchmarkResult(
        name="信号量限流",
        total_time=elapsed,
        task_type="并发控制",
        concurrency_model="Asyncio",
        num_tasks=100,
        success_count=success,
        error_count=error,
        metadata={"max_concurrent": 50}
    ))


if __name__ == "__main__":
    runner = BenchmarkRunner()
    run_asyncio_benchmarks(runner)
    run_asyncio_mixed_benchmarks(runner)
    run_asyncio_high_concurrency(runner)
    run_asyncio_error_handling(runner)
    runner.print_summary()
