import threading
from typing import List
from utils import cpu_bound_task, io_bound_task, timer, BenchmarkResult, BenchmarkRunner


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
def threading_cpu_bound(num_tasks: int, n: int) -> List[int]:
    results = []
    threads = []
    result_lock = threading.Lock()
    
    def worker():
        result = cpu_bound_task(n)
        with result_lock:
            results.append(result)
    
    for _ in range(num_tasks):
        t = threading.Thread(target=worker)
        threads.append(t)
        t.start()
    
    for t in threads:
        t.join()
    
    return results


@timer
def threading_io_bound(num_tasks: int, io_delay: float) -> None:
    threads = []
    
    def worker():
        io_bound_task(io_delay)
    
    for _ in range(num_tasks):
        t = threading.Thread(target=worker)
        threads.append(t)
        t.start()
    
    for t in threads:
        t.join()


@timer
def threading_pool_cpu_bound(num_tasks: int, n: int) -> List[int]:
    from concurrent.futures import ThreadPoolExecutor
    
    with ThreadPoolExecutor() as executor:
        results = list(executor.map(lambda _: cpu_bound_task(n), range(num_tasks)))
    
    return results


@timer
def threading_pool_io_bound(num_tasks: int, io_delay: float) -> List[None]:
    from concurrent.futures import ThreadPoolExecutor
    
    def task_wrapper(_):
        io_bound_task(io_delay)
    
    with ThreadPoolExecutor() as executor:
        results = list(executor.map(task_wrapper, range(num_tasks)))
    
    return results


def run_threading_benchmarks(runner: BenchmarkRunner, num_tasks: int = 10,
                              cpu_n: int = 10_000_000, io_delay: float = 0.1):
    print("\n" + "="*80)
    print("Threading 并发模型测试")
    print("="*80)
    
    print("\n--- 串行执行（基准）---")
    _, elapsed = sequential_cpu_bound(num_tasks, cpu_n)
    runner.add_result(BenchmarkResult(
        name="串行CPU",
        total_time=elapsed,
        task_type="CPU密集型",
        concurrency_model="串行(基准)",
        num_tasks=num_tasks
    ))
    
    _, elapsed = sequential_io_bound(num_tasks, io_delay)
    runner.add_result(BenchmarkResult(
        name="串行IO",
        total_time=elapsed,
        task_type="IO密集型",
        concurrency_model="串行(基准)",
        num_tasks=num_tasks
    ))
    
    print("\n--- Threading 手动创建线程 ---")
    _, elapsed = threading_cpu_bound(num_tasks, cpu_n)
    runner.add_result(BenchmarkResult(
        name="ThreadingCPU",
        total_time=elapsed,
        task_type="CPU密集型",
        concurrency_model="Threading",
        num_tasks=num_tasks
    ))
    
    _, elapsed = threading_io_bound(num_tasks, io_delay)
    runner.add_result(BenchmarkResult(
        name="ThreadingIO",
        total_time=elapsed,
        task_type="IO密集型",
        concurrency_model="Threading",
        num_tasks=num_tasks
    ))
    
    print("\n--- ThreadPoolExecutor 线程池 ---")
    _, elapsed = threading_pool_cpu_bound(num_tasks, cpu_n)
    runner.add_result(BenchmarkResult(
        name="ThreadPoolCPU",
        total_time=elapsed,
        task_type="CPU密集型",
        concurrency_model="ThreadPool",
        num_tasks=num_tasks
    ))
    
    _, elapsed = threading_pool_io_bound(num_tasks, io_delay)
    runner.add_result(BenchmarkResult(
        name="ThreadPoolIO",
        total_time=elapsed,
        task_type="IO密集型",
        concurrency_model="ThreadPool",
        num_tasks=num_tasks
    ))


if __name__ == "__main__":
    runner = BenchmarkRunner()
    run_threading_benchmarks(runner)
    runner.print_summary()
