"""
定时任务工程化模板

包含两种实现:
1. SchedulerTemplate - 基于 Threading 的传统定时任务调度器
2. AsyncSchedulerTemplate - 基于 Asyncio 的异步定时任务调度器
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum, auto
from typing import Any, Callable, Dict, List, Optional
import asyncio
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from queue import Queue


class TaskStatus(Enum):
    PENDING = auto()
    RUNNING = auto()
    COMPLETED = auto()
    FAILED = auto()
    CANCELLED = auto()


@dataclass
class ScheduledTask:
    task_id: str
    func: Callable
    args: tuple = field(default_factory=tuple)
    kwargs: Dict[str, Any] = field(default_factory=dict)
    interval: Optional[float] = None
    cron_expression: Optional[str] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    max_runs: Optional[int] = None
    run_count: int = 0
    status: TaskStatus = TaskStatus.PENDING
    last_run_time: Optional[datetime] = None
    next_run_time: Optional[datetime] = None
    error: Optional[Exception] = None
    timeout: Optional[float] = None
    retry_count: int = 0
    max_retries: int = 0


@dataclass
class TaskExecutionResult:
    task_id: str
    success: bool
    result: Any = None
    error: Optional[Exception] = None
    start_time: datetime = field(default_factory=datetime.now)
    end_time: datetime = field(default_factory=datetime.now)
    execution_time: float = 0.0


class BaseScheduler(ABC):
    def __init__(self):
        self._tasks: Dict[str, ScheduledTask] = {}
        self._running = False
        self._lock = threading.Lock()
    
    def add_task(
        self,
        func: Callable,
        interval: Optional[float] = None,
        delay: float = 0.0,
        task_id: Optional[str] = None,
        args: tuple = (),
        kwargs: Optional[Dict[str, Any]] = None,
        max_runs: Optional[int] = None,
        timeout: Optional[float] = None,
        max_retries: int = 0,
    ) -> str:
        with self._lock:
            task_id = task_id or f"task_{int(time.time() * 1000)}_{len(self._tasks)}"
            
            now = datetime.now()
            start_time = now + timedelta(seconds=delay)
            
            task = ScheduledTask(
                task_id=task_id,
                func=func,
                args=args,
                kwargs=kwargs or {},
                interval=interval,
                start_time=start_time,
                max_runs=max_runs,
                timeout=timeout,
                max_retries=max_retries,
                next_run_time=start_time,
            )
            
            self._tasks[task_id] = task
            return task_id
    
    def cancel_task(self, task_id: str) -> bool:
        with self._lock:
            if task_id in self._tasks:
                self._tasks[task_id].status = TaskStatus.CANCELLED
                return True
            return False
    
    def get_task_status(self, task_id: str) -> Optional[TaskStatus]:
        with self._lock:
            task = self._tasks.get(task_id)
            return task.status if task else None
    
    def list_tasks(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [
                {
                    "task_id": t.task_id,
                    "status": t.status.name,
                    "interval": t.interval,
                    "run_count": t.run_count,
                    "max_runs": t.max_runs,
                    "next_run_time": t.next_run_time,
                }
                for t in self._tasks.values()
            ]
    
    @abstractmethod
    def start(self):
        pass
    
    @abstractmethod
    def stop(self):
        pass


class SchedulerTemplate(BaseScheduler):
    """
    基于 Threading 的传统定时任务调度器
    
    适用场景:
    - 简单的定时任务
    - 需要使用同步阻塞库
    - 中低频率的任务调度
    
    特性:
    - 固定间隔执行
    - 延迟执行
    - 超时控制
    - 重试机制
    - 线程池执行任务
    """
    
    def __init__(self, max_workers: int = 10):
        super().__init__()
        self.max_workers = max_workers
        self._executor: Optional[ThreadPoolExecutor] = None
        self._scheduler_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
    
    def _execute_task(self, task: ScheduledTask) -> TaskExecutionResult:
        start_time = datetime.now()
        start_perf = time.perf_counter()
        
        try:
            result = task.func(*task.args, **task.kwargs)
            end_time = datetime.now()
            execution_time = time.perf_counter() - start_perf
            
            return TaskExecutionResult(
                task_id=task.task_id,
                success=True,
                result=result,
                start_time=start_time,
                end_time=end_time,
                execution_time=execution_time,
            )
            
        except Exception as e:
            end_time = datetime.now()
            execution_time = time.perf_counter() - start_perf
            
            return TaskExecutionResult(
                task_id=task.task_id,
                success=False,
                error=e,
                start_time=start_time,
                end_time=end_time,
                execution_time=execution_time,
            )
    
    def _run_task(self, task: ScheduledTask):
        with self._lock:
            if task.status == TaskStatus.CANCELLED:
                return
            
            task.status = TaskStatus.RUNNING
            task.last_run_time = datetime.now()
        
        result = self._execute_task(task)
        
        with self._lock:
            task.run_count += 1
            
            if result.success:
                task.status = TaskStatus.COMPLETED
                task.retry_count = 0
            else:
                task.error = result.error
                if task.retry_count < task.max_retries:
                    task.retry_count += 1
                    task.status = TaskStatus.PENDING
                else:
                    task.status = TaskStatus.FAILED
            
            if task.interval and task.status != TaskStatus.CANCELLED:
                if task.max_runs is None or task.run_count < task.max_runs:
                    task.next_run_time = datetime.now() + timedelta(seconds=task.interval)
    
    def _scheduler_loop(self):
        while not self._stop_event.is_set():
            now = datetime.now()
            
            with self._lock:
                tasks_to_run = [
                    t for t in self._tasks.values()
                    if t.status == TaskStatus.PENDING
                    and t.next_run_time
                    and t.next_run_time <= now
                ]
            
            for task in tasks_to_run:
                if self._executor:
                    self._executor.submit(self._run_task, task)
            
            time.sleep(0.1)
    
    def start(self):
        if self._running:
            return
        
        self._running = True
        self._stop_event.clear()
        self._executor = ThreadPoolExecutor(max_workers=self.max_workers)
        
        self._scheduler_thread = threading.Thread(target=self._scheduler_loop, daemon=True)
        self._scheduler_thread.start()
        
        print(f"Scheduler started with {self.max_workers} workers")
    
    def stop(self):
        if not self._running:
            return
        
        self._running = False
        self._stop_event.set()
        
        if self._scheduler_thread:
            self._scheduler_thread.join(timeout=2)
        
        if self._executor:
            self._executor.shutdown(wait=False)
        
        print("Scheduler stopped")


class AsyncSchedulerTemplate(BaseScheduler):
    """
    基于 Asyncio 的异步定时任务调度器
    
    适用场景:
    - 高频率定时任务
    - 需要异步 IO 操作
    - 大量定时任务
    - 精确的调度需求
    
    特性:
    - 协程任务支持
    - 精确的时间控制
    - 低开销调度
    - 异步超时控制
    """
    
    def __init__(self):
        super().__init__()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._scheduler_task: Optional[asyncio.Task] = None
        self._stop_event: Optional[asyncio.Event] = None
    
    async def _execute_task(self, task: ScheduledTask) -> TaskExecutionResult:
        start_time = datetime.now()
        start_perf = time.perf_counter()
        
        try:
            if asyncio.iscoroutinefunction(task.func):
                if task.timeout:
                    result = await asyncio.wait_for(
                        task.func(*task.args, **task.kwargs),
                        timeout=task.timeout,
                    )
                else:
                    result = await task.func(*task.args, **task.kwargs)
            else:
                loop = asyncio.get_running_loop()
                if task.timeout:
                    result = await asyncio.wait_for(
                        loop.run_in_executor(None, task.func, *task.args),
                        timeout=task.timeout,
                    )
                else:
                    result = await loop.run_in_executor(None, task.func, *task.args)
            
            end_time = datetime.now()
            execution_time = time.perf_counter() - start_perf
            
            return TaskExecutionResult(
                task_id=task.task_id,
                success=True,
                result=result,
                start_time=start_time,
                end_time=end_time,
                execution_time=execution_time,
            )
            
        except asyncio.TimeoutError as e:
            end_time = datetime.now()
            execution_time = time.perf_counter() - start_perf
            
            return TaskExecutionResult(
                task_id=task.task_id,
                success=False,
                error=TimeoutError(f"Task timed out after {task.timeout} seconds"),
                start_time=start_time,
                end_time=end_time,
                execution_time=execution_time,
            )
            
        except Exception as e:
            end_time = datetime.now()
            execution_time = time.perf_counter() - start_perf
            
            return TaskExecutionResult(
                task_id=task.task_id,
                success=False,
                error=e,
                start_time=start_time,
                end_time=end_time,
                execution_time=execution_time,
            )
    
    async def _run_task(self, task: ScheduledTask):
        with self._lock:
            if task.status == TaskStatus.CANCELLED:
                return
            
            task.status = TaskStatus.RUNNING
            task.last_run_time = datetime.now()
        
        result = await self._execute_task(task)
        
        with self._lock:
            task.run_count += 1
            
            if result.success:
                task.status = TaskStatus.COMPLETED
                task.retry_count = 0
            else:
                task.error = result.error
                if task.retry_count < task.max_retries:
                    task.retry_count += 1
                    task.status = TaskStatus.PENDING
                else:
                    task.status = TaskStatus.FAILED
            
            if task.interval and task.status != TaskStatus.CANCELLED:
                if task.max_runs is None or task.run_count < task.max_runs:
                    task.next_run_time = datetime.now() + timedelta(seconds=task.interval)
    
    async def _scheduler_loop(self):
        while not self._stop_event.is_set():
            now = datetime.now()
            
            with self._lock:
                tasks_to_run = [
                    t for t in self._tasks.values()
                    if t.status == TaskStatus.PENDING
                    and t.next_run_time
                    and t.next_run_time <= now
                ]
            
            for task in tasks_to_run:
                asyncio.create_task(self._run_task(task))
            
            await asyncio.sleep(0.1)
    
    async def start_async(self):
        if self._running:
            return
        
        self._running = True
        self._loop = asyncio.get_running_loop()
        self._stop_event = asyncio.Event()
        
        self._scheduler_task = asyncio.create_task(self._scheduler_loop())
        
        print("Async Scheduler started")
    
    def start(self):
        loop = asyncio.get_event_loop()
        if loop.is_running():
            asyncio.create_task(self.start_async())
        else:
            loop.run_until_complete(self.start_async())
    
    async def stop_async(self):
        if not self._running:
            return
        
        self._running = False
        self._stop_event.set()
        
        if self._scheduler_task:
            self._scheduler_task.cancel()
            try:
                await self._scheduler_task
            except asyncio.CancelledError:
                pass
        
        print("Async Scheduler stopped")
    
    def stop(self):
        loop = asyncio.get_event_loop()
        if loop.is_running():
            asyncio.create_task(self.stop_async())
        else:
            loop.run_until_complete(self.stop_async())


def run_scheduler_demo():
    """演示 SchedulerTemplate 的使用"""
    import random
    
    def sample_task(task_name: str):
        sleep_time = random.uniform(0.1, 0.5)
        time.sleep(sleep_time)
        print(f"[{datetime.now().strftime('%H:%M:%S.%f')[:-3]}] Task '{task_name}' executed in {sleep_time:.3f}s")
        return f"Completed: {task_name}"
    
    scheduler = SchedulerTemplate(max_workers=5)
    
    scheduler.add_task(
        sample_task,
        interval=1.0,
        task_id="periodic_task",
        args=("Periodic Task",),
        max_runs=5,
    )
    
    scheduler.add_task(
        sample_task,
        delay=2.0,
        task_id="delayed_task",
        args=("Delayed Task",),
    )
    
    scheduler.add_task(
        sample_task,
        interval=0.5,
        task_id="fast_task",
        args=("Fast Task",),
        max_runs=10,
        timeout=1.0,
    )
    
    print("\n=== Scheduler Demo ===")
    print("Starting scheduler...")
    scheduler.start()
    
    print("\nCurrent tasks:")
    for task in scheduler.list_tasks():
        print(f"  {task}")
    
    print("\nRunning for 6 seconds...")
    try:
        time.sleep(6)
    except KeyboardInterrupt:
        pass
    
    print("\nStopping scheduler...")
    scheduler.stop()
    
    print("\nFinal task status:")
    for task in scheduler.list_tasks():
        print(f"  {task}")


async def run_async_scheduler_demo():
    """演示 AsyncSchedulerTemplate 的使用"""
    import random
    
    async def async_sample_task(task_name: str):
        sleep_time = random.uniform(0.1, 0.5)
        await asyncio.sleep(sleep_time)
        print(f"[{datetime.now().strftime('%H:%M:%S.%f')[:-3]}] Async Task '{task_name}' executed in {sleep_time:.3f}s")
        return f"Async Completed: {task_name}"
    
    scheduler = AsyncSchedulerTemplate()
    
    scheduler.add_task(
        async_sample_task,
        interval=1.0,
        task_id="async_periodic",
        args=("Async Periodic",),
        max_runs=5,
    )
    
    scheduler.add_task(
        async_sample_task,
        delay=2.0,
        task_id="async_delayed",
        args=("Async Delayed",),
    )
    
    print("\n=== Async Scheduler Demo ===")
    print("Starting async scheduler...")
    await scheduler.start_async()
    
    print("\nRunning for 6 seconds...")
    try:
        await asyncio.sleep(6)
    except asyncio.CancelledError:
        pass
    
    print("\nStopping async scheduler...")
    await scheduler.stop_async()


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "async":
        asyncio.run(run_async_scheduler_demo())
    else:
        run_scheduler_demo()
