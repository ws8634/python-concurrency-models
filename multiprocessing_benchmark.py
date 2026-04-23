import multiprocessing
from typing import List, Tuple
from concurrent.futures import ProcessPoolExecutor, as_completed
from utils import (
    cpu_bound_task, io_bound_task, mixed_task,
    timer, BenchmarkResult, BenchmarkRunner
)


_shared_cpu_n = 0
_shared_io_delay = 0.0
_shared_mixed_cpu_n = 0
_shared_mixed_io_delay = 0.0


def _cpu_worker(n: int, queue: multiprocessing.Queue = None):
    result = cpu_bound_task(n)
    if queue is not None:
        queue.put(result)
    return result


def _io_worker(io_delay: float):
    io_bound_task(io_delay)


def _mixed_worker(cpu_n: int, io_delay: float):
    return mixed_task(cpu_n, io_delay)


def _pool_cpu_worker(_):
    return cpu_bound_task(_shared_cpu_n)


def _pool_io_worker(_):
    io_bound_task(_shared_io_delay)


def _pool_mixed_worker(_):
    return mixed_task(_shared_mixed_cpu_n, _shared_mixed_io_delay)


def _init_worker(task_type: str, value1, value2=0.0):
    global _shared_cpu_n, _shared_io_delay, _shared_mixed_cpu_n, _shared_mixed_io_delay
    if task_type == 'cpu':
        _shared_cpu_n = value1
    elif task_type == 'io':
        _shared_io_delay = value1
    elif task_type == 'mixed':
        _shared_mixed_cpu_n = value1
        _shared_mixed_io_delay = value2


def _cpu_worker_picklable(args):
    n, queue = args
    result = cpu_bound_task(n)
    if queue is not None:
        queue.put(result)
    return result


def _io_worker_picklable(io_delay):
    io_bound_task(io_delay)


def _mixed_worker_picklable(args):
    cpu_n, io_delay = args
    return mixed_task(cpu_n, io_delay)


@timer
def multiprocessing_cpu_bound(num_tasks: int, n: int) -> Tuple[List[int], int, int]:
    results = []
    processes = []
    queue = multiprocessing.Queue()
    success_count = 0
    error_count = 0
    
    for _ in range(num_tasks):
        try:
            p = multiprocessing.Process(target=_cpu_worker, args=(n, queue))
            processes.append(p)
            p.start()
        except Exception:
            error_count += 1
    
    for p in processes:
        p.join()
        if p.exitcode == 0:
            success_count += 1
        else:
            error_count += 1
    
    while not queue.empty():
        try:
            results.append(queue.get_nowait())
        except Exception:
            break
    
    return results, success_count, error_count


@timer
def multiprocessing_io_bound(num_tasks: int, io_delay: float) -> Tuple[None, int, int]:
    processes = []
    success_count = 0
    error_count = 0
    
    for _ in range(num_tasks):
        try:
            p = multiprocessing.Process(target=_io_worker, args=(io_delay,))
            processes.append(p)
            p.start()
        except Exception:
            error_count += 1
    
    for p in processes:
        p.join()
        if p.exitcode == 0:
            success_count += 1
        else:
            error_count += 1
    
    return None, success_count, error_count


@timer
def process_pool_cpu_bound(num_tasks: int, n: int) -> Tuple[List[int], int, int]:
    success_count = 0
    error_count = 0
    results = []
    
    try:
        with ProcessPoolExecutor(initializer=_init_worker, initargs=('cpu', n)) as executor:
            futures = [executor.submit(_pool_cpu_worker, i) for i in range(num_tasks)]
            for future in as_completed(futures):
                try:
                    result = future.result()
                    results.append(result)
                    success_count += 1
                except Exception:
                    error_count += 1
    except Exception as e:
        print(f"ProcessPoolExecutor CPU 错误: {e}")
        error_count = num_tasks
    
    return results, success_count, error_count


@timer
def process_pool_io_bound(num_tasks: int, io_delay: float) -> Tuple[List[None], int, int]:
    success_count = 0
    error_count = 0
    results = []
    
    try:
        with ProcessPoolExecutor(initializer=_init_worker, initargs=('io', io_delay)) as executor:
            futures = [executor.submit(_pool_io_worker, i) for i in range(num_tasks)]
            for future in as_completed(futures):
                try:
                    result = future.result()
                    results.append(result)
                    success_count += 1
                except Exception:
                    error_count += 1
    except Exception as e:
        print(f"ProcessPoolExecutor IO 错误: {e}")
        error_count = num_tasks
    
    return results, success_count, error_count


@timer
def process_pool_mixed_bound(num_tasks: int, cpu_n: int, io_delay: float) -> Tuple[List[int], int, int]:
    success_count = 0
    error_count = 0
    results = []
    
    try:
        with ProcessPoolExecutor(initializer=_init_worker, initargs=('mixed', cpu_n, io_delay)) as executor:
            futures = [executor.submit(_pool_mixed_worker, i) for i in range(num_tasks)]
            for future in as_completed(futures):
                try:
                    result = future.result()
                    results.append(result)
                    success_count += 1
                except Exception:
                    error_count += 1
    except Exception as e:
        print(f"ProcessPoolExecutor Mixed 错误: {e}")
        error_count = num_tasks
    
    return results, success_count, error_count


@timer
def multiprocessing_pool_cpu_bound(num_tasks: int, n: int) -> Tuple[List[int], int, int]:
    success_count = 0
    error_count = 0
    results = []
    
    try:
        with multiprocessing.Pool(initializer=_init_worker, initargs=('cpu', n)) as pool:
            results = pool.map(_pool_cpu_worker, range(num_tasks))
            success_count = len(results)
    except Exception as e:
        print(f"multiprocessing.Pool CPU 错误: {e}")
        error_count = num_tasks
    
    return results, success_count, error_count


def run_multiprocessing_benchmarks(runner: BenchmarkRunner, num_tasks: int = 10,
                                    cpu_n: int = 5_000_000, io_delay: float = 0.1):
    print("\n" + "="*100)
    print("Multiprocessing 并发模型测试")
    print("="*100)
    
    print("\n--- 手动创建进程 ---")
    try:
        result_data = multiprocessing_cpu_bound(num_tasks, cpu_n)
        _, elapsed, _, _ = result_data
        _, success, error = result_data[0]
        runner.add_result(BenchmarkResult(
            name="手动进程CPU",
            total_time=elapsed,
            task_type="CPU密集型",
            concurrency_model="Multiprocessing",
            num_tasks=num_tasks,
            success_count=success,
            error_count=error
        ))
    except Exception as e:
        print(f"手动进程 CPU 测试失败: {e}")
        runner.add_result(BenchmarkResult(
            name="手动进程CPU",
            total_time=0,
            task_type="CPU密集型",
            concurrency_model="Multiprocessing",
            num_tasks=num_tasks,
            error_count=num_tasks
        ))
    
    try:
        result_data = multiprocessing_io_bound(num_tasks, io_delay)
        _, elapsed, _, _ = result_data
        _, success, error = result_data[0]
        runner.add_result(BenchmarkResult(
            name="手动进程IO",
            total_time=elapsed,
            task_type="IO密集型",
            concurrency_model="Multiprocessing",
            num_tasks=num_tasks,
            success_count=success,
            error_count=error
        ))
    except Exception as e:
        print(f"手动进程 IO 测试失败: {e}")
        runner.add_result(BenchmarkResult(
            name="手动进程IO",
            total_time=0,
            task_type="IO密集型",
            concurrency_model="Multiprocessing",
            num_tasks=num_tasks,
            error_count=num_tasks
        ))
    
    print("\n--- ProcessPoolExecutor 进程池 ---")
    try:
        result_data = process_pool_cpu_bound(num_tasks, cpu_n)
        _, elapsed, _, _ = result_data
        _, success, error = result_data[0]
        runner.add_result(BenchmarkResult(
            name="进程池CPU",
            total_time=elapsed,
            task_type="CPU密集型",
            concurrency_model="ProcessPool",
            num_tasks=num_tasks,
            success_count=success,
            error_count=error
        ))
    except Exception as e:
        print(f"ProcessPoolExecutor CPU 测试失败: {e}")
        runner.add_result(BenchmarkResult(
            name="进程池CPU",
            total_time=0,
            task_type="CPU密集型",
            concurrency_model="ProcessPool",
            num_tasks=num_tasks,
            error_count=num_tasks
        ))
    
    try:
        result_data = process_pool_io_bound(num_tasks, io_delay)
        _, elapsed, _, _ = result_data
        _, success, error = result_data[0]
        runner.add_result(BenchmarkResult(
            name="进程池IO",
            total_time=elapsed,
            task_type="IO密集型",
            concurrency_model="ProcessPool",
            num_tasks=num_tasks,
            success_count=success,
            error_count=error
        ))
    except Exception as e:
        print(f"ProcessPoolExecutor IO 测试失败: {e}")
        runner.add_result(BenchmarkResult(
            name="进程池IO",
            total_time=0,
            task_type="IO密集型",
            concurrency_model="ProcessPool",
            num_tasks=num_tasks,
            error_count=num_tasks
        ))
    
    print("\n--- multiprocessing.Pool ---")
    try:
        result_data = multiprocessing_pool_cpu_bound(num_tasks, cpu_n)
        _, elapsed, _, _ = result_data
        _, success, error = result_data[0]
        runner.add_result(BenchmarkResult(
            name="MP.PoolCPU",
            total_time=elapsed,
            task_type="CPU密集型",
            concurrency_model="MP.Pool",
            num_tasks=num_tasks,
            success_count=success,
            error_count=error
        ))
    except Exception as e:
        print(f"multiprocessing.Pool CPU 测试失败: {e}")
        runner.add_result(BenchmarkResult(
            name="MP.PoolCPU",
            total_time=0,
            task_type="CPU密集型",
            concurrency_model="MP.Pool",
            num_tasks=num_tasks,
            error_count=num_tasks
        ))


def run_multiprocessing_mixed_benchmarks(runner: BenchmarkRunner, num_tasks: int = 10,
                                          cpu_n: int = 2_000_000, io_delay: float = 0.1):
    print("\n" + "="*100)
    print("Multiprocessing 混合任务测试")
    print("="*100)
    
    print("\n--- ProcessPool 混合任务 ---")
    try:
        result_data = process_pool_mixed_bound(num_tasks, cpu_n, io_delay)
        _, elapsed, _, _ = result_data
        _, success, error = result_data[0]
        runner.add_result(BenchmarkResult(
            name="进程池混合",
            total_time=elapsed,
            task_type="混合任务",
            concurrency_model="ProcessPool",
            num_tasks=num_tasks,
            success_count=success,
            error_count=error
        ))
    except Exception as e:
        print(f"ProcessPool 混合任务测试失败: {e}")


def run_multiprocessing_high_concurrency(runner: BenchmarkRunner, concurrency_levels: List[int] = None,
                                          io_delay: float = 0.05):
    if concurrency_levels is None:
        concurrency_levels = [10, 20, 30]
    
    print("\n" + "="*100)
    print("Multiprocessing 高并发 IO 压测 (进程数有限制)")
    print("="*100)
    
    for num_tasks in concurrency_levels:
        print(f"\n--- 并发数: {num_tasks} ---")
        
        try:
            result_data = process_pool_io_bound(num_tasks, io_delay)
            _, elapsed, _, _ = result_data
            _, success, error = result_data[0]
            
            runner.add_result(BenchmarkResult(
                name=f"ProcessPool-{num_tasks}",
                total_time=elapsed,
                task_type="高并发IO",
                concurrency_model="ProcessPool",
                num_tasks=num_tasks,
                success_count=success,
                error_count=error,
                metadata={"concurrency": num_tasks}
            ))
        except Exception as e:
            print(f"ProcessPool 高并发测试失败 ({num_tasks}): {e}")


if __name__ == "__main__":
    multiprocessing.freeze_support()
    runner = BenchmarkRunner()
    run_multiprocessing_benchmarks(runner)
    run_multiprocessing_mixed_benchmarks(runner)
    run_multiprocessing_high_concurrency(runner)
    runner.print_summary()
