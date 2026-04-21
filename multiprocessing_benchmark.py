import multiprocessing
from typing import List
from utils import cpu_bound_task, io_bound_task, timer, BenchmarkResult, BenchmarkRunner


def _cpu_worker(n: int, queue: multiprocessing.Queue = None):
    result = cpu_bound_task(n)
    if queue is not None:
        queue.put(result)
    return result


def _io_worker(io_delay: float):
    io_bound_task(io_delay)


_shared_cpu_n = 0
_shared_io_delay = 0.0


def _pool_cpu_worker(_):
    return cpu_bound_task(_shared_cpu_n)


def _pool_io_worker(_):
    io_bound_task(_shared_io_delay)


@timer
def multiprocessing_cpu_bound(num_tasks: int, n: int) -> List[int]:
    results = []
    processes = []
    queue = multiprocessing.Queue()
    
    for _ in range(num_tasks):
        p = multiprocessing.Process(target=_cpu_worker, args=(n, queue))
        processes.append(p)
        p.start()
    
    for p in processes:
        p.join()
    
    while not queue.empty():
        results.append(queue.get())
    
    return results


@timer
def multiprocessing_io_bound(num_tasks: int, io_delay: float) -> None:
    processes = []
    
    for _ in range(num_tasks):
        p = multiprocessing.Process(target=_io_worker, args=(io_delay,))
        processes.append(p)
        p.start()
    
    for p in processes:
        p.join()


@timer
def process_pool_cpu_bound(num_tasks: int, n: int) -> List[int]:
    from concurrent.futures import ProcessPoolExecutor
    
    global _shared_cpu_n
    _shared_cpu_n = n
    
    with ProcessPoolExecutor(initializer=_init_worker, initargs=('cpu', n)) as executor:
        results = list(executor.map(_pool_cpu_worker, range(num_tasks)))
    
    return results


@timer
def process_pool_io_bound(num_tasks: int, io_delay: float) -> List[None]:
    from concurrent.futures import ProcessPoolExecutor
    
    with ProcessPoolExecutor(initializer=_init_worker, initargs=('io', io_delay)) as executor:
        results = list(executor.map(_pool_io_worker, range(num_tasks)))
    
    return results


@timer
def multiprocessing_pool_cpu_bound(num_tasks: int, n: int) -> List[int]:
    with multiprocessing.Pool(initializer=_init_worker, initargs=('cpu', n)) as pool:
        results = pool.map(_pool_cpu_worker, range(num_tasks))
    return results


def _init_worker(task_type: str, value):
    global _shared_cpu_n, _shared_io_delay
    if task_type == 'cpu':
        _shared_cpu_n = value
    else:
        _shared_io_delay = value


def run_multiprocessing_benchmarks(runner: BenchmarkRunner, num_tasks: int = 10,
                                    cpu_n: int = 10_000_000, io_delay: float = 0.1):
    print("\n" + "="*80)
    print("Multiprocessing 并发模型测试")
    print("="*80)
    
    print("\n--- 手动创建进程 ---")
    try:
        _, elapsed = multiprocessing_cpu_bound(num_tasks, cpu_n)
        runner.add_result(BenchmarkResult(
            name="MultiprocessingCPU",
            total_time=elapsed,
            task_type="CPU密集型",
            concurrency_model="Multiprocessing",
            num_tasks=num_tasks
        ))
    except Exception as e:
        print(f"手动进程 CPU 测试失败: {e}")
    
    try:
        _, elapsed = multiprocessing_io_bound(num_tasks, io_delay)
        runner.add_result(BenchmarkResult(
            name="MultiprocessingIO",
            total_time=elapsed,
            task_type="IO密集型",
            concurrency_model="Multiprocessing",
            num_tasks=num_tasks
        ))
    except Exception as e:
        print(f"手动进程 IO 测试失败: {e}")
    
    print("\n--- ProcessPoolExecutor 进程池 ---")
    try:
        _, elapsed = process_pool_cpu_bound(num_tasks, cpu_n)
        runner.add_result(BenchmarkResult(
            name="ProcessPoolCPU",
            total_time=elapsed,
            task_type="CPU密集型",
            concurrency_model="ProcessPool",
            num_tasks=num_tasks
        ))
    except Exception as e:
        print(f"ProcessPoolExecutor CPU 测试失败: {e}")
    
    try:
        _, elapsed = process_pool_io_bound(num_tasks, io_delay)
        runner.add_result(BenchmarkResult(
            name="ProcessPoolIO",
            total_time=elapsed,
            task_type="IO密集型",
            concurrency_model="ProcessPool",
            num_tasks=num_tasks
        ))
    except Exception as e:
        print(f"ProcessPoolExecutor IO 测试失败: {e}")
    
    print("\n--- multiprocessing.Pool ---")
    try:
        _, elapsed = multiprocessing_pool_cpu_bound(num_tasks, cpu_n)
        runner.add_result(BenchmarkResult(
            name="MPPoolCPU",
            total_time=elapsed,
            task_type="CPU密集型",
            concurrency_model="MP.Pool",
            num_tasks=num_tasks
        ))
    except Exception as e:
        print(f"multiprocessing.Pool CPU 测试失败: {e}")


if __name__ == "__main__":
    multiprocessing.freeze_support()
    runner = BenchmarkRunner()
    run_multiprocessing_benchmarks(runner)
    runner.print_summary()
