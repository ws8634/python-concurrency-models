import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import List, Optional

from .base import (
    ConcurrencyModel,
    ModelInfo,
    ModelCategory,
    ExecutionResult,
)
from core.tasks import BaseTask, TaskResult


class ThreadingModel(ConcurrencyModel):
    def __init__(self, max_workers: Optional[int] = None):
        super().__init__("Threading")
        self.max_workers = max_workers
    
    @property
    def info(self) -> ModelInfo:
        return ModelInfo(
            name="Threading",
            category=ModelCategory.THREADING,
            description="手动创建线程，操作系统内核级调度",
            supports_async=False,
            gil_impact="CPU密集型受限制，IO等待时释放GIL",
            context_switch_cost="中等（内核态切换）",
            memory_model="共享进程地址空间，需同步机制",
            typical_use_cases=["IO密集型任务", "需要共享状态的任务"],
        )
    
    def execute(self, tasks: List[BaseTask], **kwargs) -> ExecutionResult:
        import time
        
        start_time = time.perf_counter()
        results: List[Optional[TaskResult]] = [None] * len(tasks)
        threads = []
        result_lock = threading.Lock()
        
        def worker(index: int, task: BaseTask):
            result = task.run()
            with result_lock:
                results[index] = result
        
        for i, task in enumerate(tasks):
            t = threading.Thread(target=worker, args=(i, task))
            threads.append(t)
            t.start()
        
        for t in threads:
            t.join()
        
        total_time = time.perf_counter() - start_time
        
        task_type = tasks[0].task_type.name if tasks else "Unknown"
        valid_results = [r for r in results if r is not None]
        
        return ExecutionResult(
            results=valid_results,
            total_time=total_time,
            model_name=self.name,
            task_type=task_type,
        )


class ThreadPoolModel(ConcurrencyModel):
    def __init__(self, max_workers: Optional[int] = None):
        super().__init__("ThreadPool")
        self.max_workers = max_workers
    
    @property
    def info(self) -> ModelInfo:
        return ModelInfo(
            name="ThreadPool",
            category=ModelCategory.THREADING,
            description="使用ThreadPoolExecutor管理线程池",
            supports_async=False,
            gil_impact="与Threading相同",
            context_switch_cost="中等，但线程复用减少创建开销",
            memory_model="与Threading相同",
            typical_use_cases=["大量IO任务", "需要复用线程的场景"],
        )
    
    def execute(self, tasks: List[BaseTask], **kwargs) -> ExecutionResult:
        import time
        
        start_time = time.perf_counter()
        
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            results = list(executor.map(lambda t: t.run(), tasks))
        
        total_time = time.perf_counter() - start_time
        
        task_type = tasks[0].task_type.name if tasks else "Unknown"
        
        return ExecutionResult(
            results=results,
            total_time=total_time,
            model_name=self.name,
            task_type=task_type,
        )
