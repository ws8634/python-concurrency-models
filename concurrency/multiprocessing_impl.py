import multiprocessing
import time
from concurrent.futures import ProcessPoolExecutor
from typing import List, Optional

from .base import (
    ConcurrencyModel,
    ModelInfo,
    ModelCategory,
    ExecutionResult,
)
from core.tasks import BaseTask, TaskResult


def _process_worker(task_data: dict) -> TaskResult:
    from core.tasks import CpuBoundTask, IoBoundTask, MixedTask
    
    task_type = task_data.get("task_type")
    task_id = task_data.get("task_id", 0)
    
    if task_type == "CPU_BOUND":
        task = CpuBoundTask(
            task_id=task_id,
            iterations=task_data.get("iterations", 10_000_000),
        )
    elif task_type == "IO_BOUND":
        task = IoBoundTask(
            task_id=task_id,
            io_delay=task_data.get("io_delay", 0.1),
        )
    elif task_type == "MIXED":
        task = MixedTask(
            task_id=task_id,
            cpu_iterations=task_data.get("cpu_iterations", 2_000_000),
            io_delay=task_data.get("io_delay", 0.05),
            cycles=task_data.get("cycles", 3),
        )
    else:
        raise ValueError(f"Unknown task type: {task_type}")
    
    return task.run()


def _task_to_dict(task: BaseTask) -> dict:
    from core.tasks import CpuBoundTask, IoBoundTask, MixedTask
    
    data = {
        "task_type": task.task_type.name,
        "task_id": task.task_id,
    }
    
    if isinstance(task, CpuBoundTask):
        data["iterations"] = task.iterations
    elif isinstance(task, IoBoundTask):
        data["io_delay"] = task.io_delay
    elif isinstance(task, MixedTask):
        data["cpu_iterations"] = task.cpu_iterations
        data["io_delay"] = task.io_delay
        data["cycles"] = task.cycles
    
    return data


class MultiprocessingModel(ConcurrencyModel):
    def __init__(self):
        super().__init__("Multiprocessing")
    
    @property
    def info(self) -> ModelInfo:
        return ModelInfo(
            name="Multiprocessing",
            category=ModelCategory.MULTIPROCESSING,
            description="手动创建进程，每个进程有独立GIL",
            supports_async=False,
            gil_impact="无影响（独立GIL）",
            context_switch_cost="高（进程切换）",
            memory_model="独立地址空间，需IPC通信",
            typical_use_cases=["CPU密集型任务", "需要多核并行"],
        )
    
    def execute(self, tasks: List[BaseTask], **kwargs) -> ExecutionResult:
        import time
        
        start_time = time.perf_counter()
        processes = []
        results = []
        queue = multiprocessing.Queue()
        
        def worker(task_dict: dict, result_queue):
            try:
                result = _process_worker(task_dict)
                result_queue.put(result)
            except Exception as e:
                result_queue.put(TaskResult(
                    task_id=task_dict.get("task_id", 0),
                    success=False,
                    error=e,
                ))
        
        task_dicts = [_task_to_dict(task) for task in tasks]
        
        for td in task_dicts:
            p = multiprocessing.Process(target=worker, args=(td, queue))
            processes.append(p)
            p.start()
        
        for p in processes:
            p.join()
        
        while not queue.empty():
            try:
                result = queue.get_nowait()
                results.append(result)
            except:
                break
        
        total_time = time.perf_counter() - start_time
        
        task_type = tasks[0].task_type.name if tasks else "Unknown"
        
        return ExecutionResult(
            results=results,
            total_time=total_time,
            model_name=self.name,
            task_type=task_type,
        )


class ProcessPoolModel(ConcurrencyModel):
    def __init__(self, max_workers: Optional[int] = None):
        super().__init__("ProcessPool")
        self.max_workers = max_workers
    
    @property
    def info(self) -> ModelInfo:
        return ModelInfo(
            name="ProcessPool",
            category=ModelCategory.MULTIPROCESSING,
            description="使用ProcessPoolExecutor管理进程池",
            supports_async=False,
            gil_impact="与Multiprocessing相同",
            context_switch_cost="高，但进程复用减少创建开销",
            memory_model="与Multiprocessing相同",
            typical_use_cases=["大量CPU任务", "需要复用进程的场景"],
        )
    
    def execute(self, tasks: List[BaseTask], **kwargs) -> ExecutionResult:
        import time
        
        start_time = time.perf_counter()
        
        task_dicts = [_task_to_dict(task) for task in tasks]
        
        with ProcessPoolExecutor(max_workers=self.max_workers) as executor:
            results = list(executor.map(_process_worker, task_dicts))
        
        total_time = time.perf_counter() - start_time
        
        task_type = tasks[0].task_type.name if tasks else "Unknown"
        
        return ExecutionResult(
            results=results,
            total_time=total_time,
            model_name=self.name,
            task_type=task_type,
        )
