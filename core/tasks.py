from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Any, Callable, List, Optional
import time
import asyncio


class TaskType(Enum):
    CPU_BOUND = auto()
    IO_BOUND = auto()
    MIXED = auto()
    EXCEPTION = auto()


@dataclass
class TaskResult:
    task_id: int
    success: bool
    result: Any = None
    error: Optional[Exception] = None
    execution_time: float = 0.0
    start_time: float = 0.0
    end_time: float = 0.0


class BaseTask(ABC):
    def __init__(
        self,
        task_id: int,
        task_type: TaskType,
        timeout: Optional[float] = None,
    ):
        self.task_id = task_id
        self.task_type = task_type
        self.timeout = timeout
        self._result: Optional[TaskResult] = None
    
    @abstractmethod
    def execute(self) -> Any:
        pass
    
    @abstractmethod
    async def execute_async(self) -> Any:
        pass
    
    def run(self) -> TaskResult:
        start_time = time.perf_counter()
        try:
            result = self.execute()
            success = True
            error = None
        except Exception as e:
            result = None
            success = False
            error = e
        end_time = time.perf_counter()
        
        self._result = TaskResult(
            task_id=self.task_id,
            success=success,
            result=result,
            error=error,
            execution_time=end_time - start_time,
            start_time=start_time,
            end_time=end_time,
        )
        return self._result
    
    async def run_async(self) -> TaskResult:
        start_time = time.perf_counter()
        try:
            result = await self.execute_async()
            success = True
            error = None
        except Exception as e:
            result = None
            success = False
            error = e
        end_time = time.perf_counter()
        
        self._result = TaskResult(
            task_id=self.task_id,
            success=success,
            result=result,
            error=error,
            execution_time=end_time - start_time,
            start_time=start_time,
            end_time=end_time,
        )
        return self._result


class CpuBoundTask(BaseTask):
    def __init__(
        self,
        task_id: int,
        iterations: int = 10_000_000,
        timeout: Optional[float] = None,
    ):
        super().__init__(task_id, TaskType.CPU_BOUND, timeout)
        self.iterations = iterations
    
    def execute(self) -> int:
        count = 0
        for i in range(self.iterations):
            count += i
        return count
    
    async def execute_async(self) -> int:
        return self.execute()


class IoBoundTask(BaseTask):
    def __init__(
        self,
        task_id: int,
        io_delay: float = 0.1,
        timeout: Optional[float] = None,
    ):
        super().__init__(task_id, TaskType.IO_BOUND, timeout)
        self.io_delay = io_delay
    
    def execute(self) -> None:
        time.sleep(self.io_delay)
    
    async def execute_async(self) -> None:
        await asyncio.sleep(self.io_delay)


class MixedTask(BaseTask):
    def __init__(
        self,
        task_id: int,
        cpu_iterations: int = 2_000_000,
        io_delay: float = 0.05,
        cycles: int = 3,
        timeout: Optional[float] = None,
    ):
        super().__init__(task_id, TaskType.MIXED, timeout)
        self.cpu_iterations = cpu_iterations
        self.io_delay = io_delay
        self.cycles = cycles
    
    def execute(self) -> dict:
        total_cpu = 0
        for cycle in range(self.cycles):
            count = 0
            for i in range(self.cpu_iterations):
                count += i
            total_cpu += count
            time.sleep(self.io_delay)
        
        return {
            "total_cpu": total_cpu,
            "cycles": self.cycles,
        }
    
    async def execute_async(self) -> dict:
        total_cpu = 0
        for cycle in range(self.cycles):
            count = 0
            for i in range(self.cpu_iterations):
                count += i
            total_cpu += count
            await asyncio.sleep(self.io_delay)
        
        return {
            "total_cpu": total_cpu,
            "cycles": self.cycles,
        }


class ExceptionTask(BaseTask):
    def __init__(
        self,
        task_id: int,
        fail_probability: float = 0.5,
        timeout: Optional[float] = None,
    ):
        super().__init__(task_id, TaskType.EXCEPTION, timeout)
        self.fail_probability = fail_probability
    
    def execute(self) -> str:
        import random
        if random.random() < self.fail_probability:
            raise RuntimeError(f"Task {self.task_id} intentionally failed")
        return f"Task {self.task_id} completed successfully"
    
    async def execute_async(self) -> str:
        return self.execute()


def create_tasks(
    task_type: TaskType,
    num_tasks: int,
    **kwargs,
) -> List[BaseTask]:
    tasks = []
    for i in range(num_tasks):
        if task_type == TaskType.CPU_BOUND:
            task = CpuBoundTask(task_id=i, **kwargs)
        elif task_type == TaskType.IO_BOUND:
            task = IoBoundTask(task_id=i, **kwargs)
        elif task_type == TaskType.MIXED:
            task = MixedTask(task_id=i, **kwargs)
        elif task_type == TaskType.EXCEPTION:
            task = ExceptionTask(task_id=i, **kwargs)
        else:
            raise ValueError(f"Unknown task type: {task_type}")
        tasks.append(task)
    return tasks


_shared_cpu_iterations = 10_000_000
_shared_io_delay = 0.1


def _pool_cpu_worker(task_id: int) -> TaskResult:
    task = CpuBoundTask(task_id=task_id, iterations=_shared_cpu_iterations)
    return task.run()


def _pool_io_worker(task_id: int) -> TaskResult:
    task = IoBoundTask(task_id=task_id, io_delay=_shared_io_delay)
    return task.run()


def _init_worker(cpu_iterations: int = None, io_delay: float = None):
    global _shared_cpu_iterations, _shared_io_delay
    if cpu_iterations is not None:
        _shared_cpu_iterations = cpu_iterations
    if io_delay is not None:
        _shared_io_delay = io_delay
