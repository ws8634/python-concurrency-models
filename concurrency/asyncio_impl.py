import asyncio
import time
from typing import List, Optional

from .base import (
    ConcurrencyModel,
    ModelInfo,
    ModelCategory,
    ExecutionResult,
)
from core.tasks import BaseTask


class AsyncioModel(ConcurrencyModel):
    def __init__(self, use_executor_for_cpu: bool = True):
        super().__init__("Asyncio")
        self.use_executor_for_cpu = use_executor_for_cpu
    
    @property
    def info(self) -> ModelInfo:
        return ModelInfo(
            name="Asyncio",
            category=ModelCategory.ASYNCIO,
            description="单线程事件循环，用户态协作式调度",
            supports_async=True,
            gil_impact="无影响（单线程）",
            context_switch_cost="极低（用户态切换）",
            memory_model="单线程共享内存，无竞争条件（纯协程）",
            typical_use_cases=["高并发IO", "Web服务器", "网络爬虫"],
        )
    
    def execute(self, tasks: List[BaseTask], **kwargs) -> ExecutionResult:
        return asyncio.run(self.execute_async(tasks, **kwargs))
    
    async def execute_async(self, tasks: List[BaseTask], **kwargs) -> ExecutionResult:
        start_time = time.perf_counter()
        
        async_tasks = []
        for task in tasks:
            if hasattr(task, 'run_async'):
                t = asyncio.create_task(task.run_async())
                async_tasks.append(t)
        
        results = await asyncio.gather(*async_tasks)
        
        total_time = time.perf_counter() - start_time
        
        task_type = tasks[0].task_type.name if tasks else "Unknown"
        
        return ExecutionResult(
            results=results,
            total_time=total_time,
            model_name=self.name,
            task_type=task_type,
        )


class AsyncioWithExecutorModel(ConcurrencyModel):
    def __init__(self, executor_type: str = "thread"):
        super().__init__("Asyncio+Executor")
        self.executor_type = executor_type
    
    @property
    def info(self) -> ModelInfo:
        return ModelInfo(
            name="Asyncio+Executor",
            category=ModelCategory.ASYNCIO,
            description="Asyncio结合线程池/进程池处理阻塞任务",
            supports_async=True,
            gil_impact="取决于Executor类型",
            context_switch_cost="混合：协程低，Executor中等/高",
            memory_model="混合模式",
            typical_use_cases=["混合IO+CPU任务", "需要调用同步库"],
        )
    
    def execute(self, tasks: List[BaseTask], **kwargs) -> ExecutionResult:
        return asyncio.run(self.execute_async(tasks, **kwargs))
    
    async def execute_async(self, tasks: List[BaseTask], **kwargs) -> ExecutionResult:
        import concurrent.futures
        
        start_time = time.perf_counter()
        loop = asyncio.get_running_loop()
        
        if self.executor_type == "process":
            executor = concurrent.futures.ProcessPoolExecutor()
        else:
            executor = concurrent.futures.ThreadPoolExecutor()
        
        async_tasks = []
        for task in tasks:
            if task.task_type.name == "CPU_BOUND" and self.executor_type == "process":
                from core.tasks import _task_to_dict, _process_worker
                task_dict = _task_to_dict(task)
                t = loop.run_in_executor(executor, _process_worker, task_dict)
            elif task.task_type.name == "CPU_BOUND":
                t = loop.run_in_executor(executor, task.run)
            elif hasattr(task, 'run_async'):
                t = asyncio.create_task(task.run_async())
            else:
                t = loop.run_in_executor(executor, task.run)
            async_tasks.append(t)
        
        results = await asyncio.gather(*async_tasks)
        executor.shutdown(wait=False)
        
        total_time = time.perf_counter() - start_time
        
        task_type = tasks[0].task_type.name if tasks else "Unknown"
        
        return ExecutionResult(
            results=results,
            total_time=total_time,
            model_name=f"{self.name}({self.executor_type})",
            task_type=task_type,
        )
