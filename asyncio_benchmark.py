import asyncio
import functools
from typing import List
from utils import cpu_bound_task, io_bound_task, async_io_bound_task, timer, BenchmarkResult, BenchmarkRunner


def async_timer(func):
    @functools.wraps(func)
    async def wrapper(*args, **kwargs):
        import time
        start_time = time.perf_counter()
        result = await func(*args, **kwargs)
        end_time = time.perf_counter()
        elapsed = end_time - start_time
        print(f"[{func.__name__}] 执行时间: {elapsed:.4f} 秒")
        return result, elapsed
    return wrapper


@async_timer
async def asyncio_io_bound(num_tasks: int, io_delay: float) -> List[None]:
    tasks = []
    for _ in range(num_tasks):
        task = asyncio.create_task(async_io_bound_task(io_delay))
        tasks.append(task)
    
    results = await asyncio.gather(*tasks)
    return results


@async_timer
async def asyncio_cpu_bound(num_tasks: int, n: int) -> List[int]:
    loop = asyncio.get_running_loop()
    
    tasks = []
    for _ in range(num_tasks):
        task = loop.run_in_executor(None, cpu_bound_task, n)
        tasks.append(task)
    
    results = await asyncio.gather(*tasks)
    return results


@async_timer
async def asyncio_cpu_bound_no_executor(num_tasks: int, n: int) -> List[int]:
    results = []
    for _ in range(num_tasks):
        result = cpu_bound_task(n)
        results.append(result)
    return results


@timer
def run_asyncio_io(num_tasks: int, io_delay: float):
    return asyncio.run(asyncio_io_bound(num_tasks, io_delay))


@timer
def run_asyncio_cpu(num_tasks: int, n: int):
    return asyncio.run(asyncio_cpu_bound(num_tasks, n))


@timer
def run_asyncio_cpu_no_executor(num_tasks: int, n: int):
    return asyncio.run(asyncio_cpu_bound_no_executor(num_tasks, n))


def run_asyncio_benchmarks(runner: BenchmarkRunner, num_tasks: int = 10,
                            cpu_n: int = 10_000_000, io_delay: float = 0.1):
    print("\n" + "="*80)
    print("Asyncio 并发模型测试")
    print("="*80)
    
    print("\n--- Asyncio IO 密集型（原生 asyncio）---")
    _, elapsed = run_asyncio_io(num_tasks, io_delay)
    runner.add_result(BenchmarkResult(
        name="AsyncioIO",
        total_time=elapsed,
        task_type="IO密集型",
        concurrency_model="Asyncio",
        num_tasks=num_tasks
    ))
    
    print("\n--- Asyncio CPU 密集型（使用 ThreadPoolExecutor）---")
    _, elapsed = run_asyncio_cpu(num_tasks, cpu_n)
    runner.add_result(BenchmarkResult(
        name="AsyncioCPU(Executor)",
        total_time=elapsed,
        task_type="CPU密集型",
        concurrency_model="Asyncio+Executor",
        num_tasks=num_tasks
    ))
    
    print("\n--- Asyncio CPU 密集型（纯协程，无Executor）---")
    _, elapsed = run_asyncio_cpu_no_executor(num_tasks, cpu_n)
    runner.add_result(BenchmarkResult(
        name="AsyncioCPU(Pure)",
        total_time=elapsed,
        task_type="CPU密集型",
        concurrency_model="Asyncio(Pure)",
        num_tasks=num_tasks
    ))


if __name__ == "__main__":
    runner = BenchmarkRunner()
    run_asyncio_benchmarks(runner)
    runner.print_summary()
