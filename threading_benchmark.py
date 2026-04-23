import threading
from typing import List, Tuple, Any
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
from utils import (
    cpu_bound_task, io_bound_task, mixed_task,
    timer, BenchmarkResult, BenchmarkRunner,
    TimeoutHelper, ErrorSimulator, create_task_with_error_handling
)


_shared_cpu_n = 0
_shared_io_delay = 0.0
_shared_mixed_cpu_n = 0
_shared_mixed_io_delay = 0.0


def _thread_cpu_worker(_):
    return cpu_bound_task(_shared_cpu_n)


def _thread_io_worker(_):
    io_bound_task(_shared_io_delay)


def _thread_mixed_worker(_):
    return mixed_task(_shared_mixed_cpu_n, _shared_mixed_io_delay)


def _init_thread_worker(cpu_n: int = 0, io_delay: float = 0.0, 
                         mixed_cpu_n: int = 0, mixed_io_delay: float = 0.0):
    global _shared_cpu_n, _shared_io_delay, _shared_mixed_cpu_n, _shared_mixed_io_delay
    _shared_cpu_n = cpu_n
    _shared_io_delay = io_delay
    _shared_mixed_cpu_n = mixed_cpu_n
    _shared_mixed_io_delay = mixed_io_delay


@timer
def sequential_cpu_bound(num_tasks: int, n: int) -> List[int]:
    results = []
    for _ in range(num_tasks):
        results.append(cpu_bound_task(n))
    return results


@timer
def sequential_io_bound(num_tasks: int, io_delay: float) -> None:
    for _ in range(num_tasks):
        io_bound_task(io_delay)


@timer
def sequential_mixed_bound(num_tasks: int, cpu_n: int, io_delay: float) -> List[int]:
    results = []
    for _ in range(num_tasks):
        results.append(mixed_task(cpu_n, io_delay))
    return results


@timer
def threading_cpu_bound(num_tasks: int, n: int) -> Tuple[List[int], int, int]:
    results = []
    threads = []
    result_lock = threading.Lock()
    success_count = 0
    error_count = 0
    
    def worker():
        nonlocal success_count, error_count
        try:
            result = cpu_bound_task(n)
            with result_lock:
                results.append(result)
                success_count += 1
        except Exception:
            with result_lock:
                error_count += 1
    
    for _ in range(num_tasks):
        t = threading.Thread(target=worker)
        threads.append(t)
        t.start()
    
    for t in threads:
        t.join()
    
    return results, success_count, error_count


@timer
def threading_io_bound(num_tasks: int, io_delay: float) -> Tuple[None, int, int]:
    threads = []
    success_count = 0
    error_count = 0
    count_lock = threading.Lock()
    
    def worker():
        nonlocal success_count, error_count
        try:
            io_bound_task(io_delay)
            with count_lock:
                success_count += 1
        except Exception:
            with count_lock:
                error_count += 1
    
    for _ in range(num_tasks):
        t = threading.Thread(target=worker)
        threads.append(t)
        t.start()
    
    for t in threads:
        t.join()
    
    return None, success_count, error_count


@timer
def threading_mixed_bound(num_tasks: int, cpu_n: int, io_delay: float) -> Tuple[List[int], int, int]:
    results = []
    threads = []
    result_lock = threading.Lock()
    success_count = 0
    error_count = 0
    
    def worker():
        nonlocal success_count, error_count
        try:
            result = mixed_task(cpu_n, io_delay)
            with result_lock:
                results.append(result)
                success_count += 1
        except Exception:
            with result_lock:
                error_count += 1
    
    for _ in range(num_tasks):
        t = threading.Thread(target=worker)
        threads.append(t)
        t.start()
    
    for t in threads:
        t.join()
    
    return results, success_count, error_count


@timer
def threading_pool_cpu_bound(num_tasks: int, n: int) -> Tuple[List[int], int, int]:
    _init_thread_worker(cpu_n=n)
    success_count = 0
    error_count = 0
    results = []
    
    with ThreadPoolExecutor() as executor:
        futures = [executor.submit(_thread_cpu_worker, i) for i in range(num_tasks)]
        for future in as_completed(futures):
            try:
                result = future.result()
                results.append(result)
                success_count += 1
            except Exception:
                error_count += 1
    
    return results, success_count, error_count


@timer
def threading_pool_io_bound(num_tasks: int, io_delay: float) -> Tuple[List[None], int, int]:
    _init_thread_worker(io_delay=io_delay)
    success_count = 0
    error_count = 0
    results = []
    
    with ThreadPoolExecutor() as executor:
        futures = [executor.submit(_thread_io_worker, i) for i in range(num_tasks)]
        for future in as_completed(futures):
            try:
                result = future.result()
                results.append(result)
                success_count += 1
            except Exception:
                error_count += 1
    
    return results, success_count, error_count


@timer
def threading_pool_mixed_bound(num_tasks: int, cpu_n: int, io_delay: float) -> Tuple[List[int], int, int]:
    _init_thread_worker(mixed_cpu_n=cpu_n, mixed_io_delay=io_delay)
    success_count = 0
    error_count = 0
    results = []
    
    with ThreadPoolExecutor() as executor:
        futures = [executor.submit(_thread_mixed_worker, i) for i in range(num_tasks)]
        for future in as_completed(futures):
            try:
                result = future.result()
                results.append(result)
                success_count += 1
            except Exception:
                error_count += 1
    
    return results, success_count, error_count


@timer
def threading_with_timeout(num_tasks: int, io_delay: float, timeout: float) -> Tuple[None, int, int, int]:
    threads = []
    success_count = 0
    error_count = 0
    timeout_count = 0
    count_lock = threading.Lock()
    
    def worker():
        nonlocal success_count, error_count, timeout_count
        try:
            result, timed_out = TimeoutHelper.run_with_timeout(
                io_bound_task, timeout, io_delay
            )
            with count_lock:
                if timed_out:
                    timeout_count += 1
                else:
                    success_count += 1
        except Exception:
            with count_lock:
                error_count += 1
    
    for _ in range(num_tasks):
        t = threading.Thread(target=worker)
        threads.append(t)
        t.start()
    
    for t in threads:
        t.join()
    
    return None, success_count, error_count, timeout_count


@timer
def threading_with_error_simulation(num_tasks: int, io_delay: float, 
                                     error_rate: float = 0.2) -> Tuple[None, int, int]:
    threads = []
    success_count = 0
    error_count = 0
    count_lock = threading.Lock()
    
    error_task = create_task_with_error_handling(io_bound_task, error_rate=error_rate)
    
    def worker():
        nonlocal success_count, error_count
        try:
            error_task(io_delay)
            with count_lock:
                success_count += 1
        except Exception:
            with count_lock:
                error_count += 1
    
    for _ in range(num_tasks):
        t = threading.Thread(target=worker)
        threads.append(t)
        t.start()
    
    for t in threads:
        t.join()
    
    return None, success_count, error_count


def run_threading_benchmarks(runner: BenchmarkRunner, num_tasks: int = 10,
                              cpu_n: int = 5_000_000, io_delay: float = 0.1):
    print("\n" + "="*100)
    print("Threading 并发模型测试")
    print("="*100)
    
    print("\n--- 串行执行（基准）---")
    result, elapsed, _, _ = sequential_cpu_bound(num_tasks, cpu_n)
    runner.add_result(BenchmarkResult(
        name="串行CPU",
        total_time=elapsed,
        task_type="CPU密集型",
        concurrency_model="串行(基准)",
        num_tasks=num_tasks,
        success_count=num_tasks
    ))
    
    result, elapsed, _, _ = sequential_io_bound(num_tasks, io_delay)
    runner.add_result(BenchmarkResult(
        name="串行IO",
        total_time=elapsed,
        task_type="IO密集型",
        concurrency_model="串行(基准)",
        num_tasks=num_tasks,
        success_count=num_tasks
    ))
    
    print("\n--- Threading 手动创建线程 ---")
    result_data = threading_cpu_bound(num_tasks, cpu_n)
    _, elapsed, _, _ = result_data
    _, success, error = result_data[0]
    runner.add_result(BenchmarkResult(
        name="手动线程CPU",
        total_time=elapsed,
        task_type="CPU密集型",
        concurrency_model="Threading",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))
    
    result_data = threading_io_bound(num_tasks, io_delay)
    _, elapsed, _, _ = result_data
    _, success, error = result_data[0]
    runner.add_result(BenchmarkResult(
        name="手动线程IO",
        total_time=elapsed,
        task_type="IO密集型",
        concurrency_model="Threading",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))
    
    print("\n--- ThreadPoolExecutor 线程池 ---")
    result_data = threading_pool_cpu_bound(num_tasks, cpu_n)
    _, elapsed, _, _ = result_data
    _, success, error = result_data[0]
    runner.add_result(BenchmarkResult(
        name="线程池CPU",
        total_time=elapsed,
        task_type="CPU密集型",
        concurrency_model="ThreadPool",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))
    
    result_data = threading_pool_io_bound(num_tasks, io_delay)
    _, elapsed, _, _ = result_data
    _, success, error = result_data[0]
    runner.add_result(BenchmarkResult(
        name="线程池IO",
        total_time=elapsed,
        task_type="IO密集型",
        concurrency_model="ThreadPool",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))


def run_threading_mixed_benchmarks(runner: BenchmarkRunner, num_tasks: int = 10,
                                    cpu_n: int = 2_000_000, io_delay: float = 0.1):
    print("\n" + "="*100)
    print("Threading 混合任务测试")
    print("="*100)
    
    print("\n--- 串行混合任务（基准）---")
    result, elapsed, _, _ = sequential_mixed_bound(num_tasks, cpu_n, io_delay)
    runner.add_result(BenchmarkResult(
        name="串行混合",
        total_time=elapsed,
        task_type="混合任务",
        concurrency_model="串行(基准)",
        num_tasks=num_tasks,
        success_count=num_tasks
    ))
    
    print("\n--- Threading 混合任务 ---")
    result_data = threading_mixed_bound(num_tasks, cpu_n, io_delay)
    _, elapsed, _, _ = result_data
    _, success, error = result_data[0]
    runner.add_result(BenchmarkResult(
        name="手动线程混合",
        total_time=elapsed,
        task_type="混合任务",
        concurrency_model="Threading",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))
    
    print("\n--- ThreadPool 混合任务 ---")
    result_data = threading_pool_mixed_bound(num_tasks, cpu_n, io_delay)
    _, elapsed, _, _ = result_data
    _, success, error = result_data[0]
    runner.add_result(BenchmarkResult(
        name="线程池混合",
        total_time=elapsed,
        task_type="混合任务",
        concurrency_model="ThreadPool",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))


def run_threading_high_concurrency(runner: BenchmarkRunner, concurrency_levels: List[int] = None,
                                    io_delay: float = 0.05):
    if concurrency_levels is None:
        concurrency_levels = [10, 50, 100, 200]
    
    print("\n" + "="*100)
    print("Threading 高并发 IO 压测")
    print("="*100)
    
    for num_tasks in concurrency_levels:
        print(f"\n--- 并发数: {num_tasks} ---")
        
        result_data = threading_pool_io_bound(num_tasks, io_delay)
        _, elapsed, _, _ = result_data
        _, success, error = result_data[0]
        
        runner.add_result(BenchmarkResult(
            name=f"ThreadPool-{num_tasks}",
            total_time=elapsed,
            task_type="高并发IO",
            concurrency_model="ThreadPool",
            num_tasks=num_tasks,
            success_count=success,
            error_count=error,
            metadata={"concurrency": num_tasks}
        ))


def run_threading_error_handling(runner: BenchmarkRunner, num_tasks: int = 20,
                                  io_delay: float = 0.1, error_rate: float = 0.2):
    print("\n" + "="*100)
    print("Threading 异常与超时控制测试")
    print("="*100)
    
    print(f"\n--- 异常处理测试 (错误率: {error_rate*100}%) ---")
    result_data = threading_with_error_simulation(num_tasks, io_delay, error_rate)
    _, elapsed, _, _ = result_data
    _, success, error = result_data[0]
    
    runner.add_result(BenchmarkResult(
        name="异常处理测试",
        total_time=elapsed,
        task_type="异常控制",
        concurrency_model="Threading",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error
    ))
    
    print("\n--- 超时控制测试 (超时: 0.05秒, IO延迟: 0.1秒) ---")
    result_data = threading_with_timeout(num_tasks, io_delay, timeout=0.05)
    _, elapsed, _, _ = result_data
    _, success, error, timeout = result_data[0]
    
    runner.add_result(BenchmarkResult(
        name="超时控制测试",
        total_time=elapsed,
        task_type="超时控制",
        concurrency_model="Threading",
        num_tasks=num_tasks,
        success_count=success,
        error_count=error,
        timeout_count=timeout
    ))


if __name__ == "__main__":
    runner = BenchmarkRunner()
    run_threading_benchmarks(runner)
    run_threading_mixed_benchmarks(runner)
    run_threading_high_concurrency(runner)
    run_threading_error_handling(runner)
    runner.print_summary()
