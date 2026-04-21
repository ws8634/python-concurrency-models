import time
from typing import List

from .base import (
    ConcurrencyModel,
    ModelInfo,
    ModelCategory,
    ExecutionResult,
)
from core.tasks import BaseTask


class SequentialModel(ConcurrencyModel):
    def __init__(self):
        super().__init__("Sequential")
    
    @property
    def info(self) -> ModelInfo:
        return ModelInfo(
            name="Sequential",
            category=ModelCategory.SEQUENTIAL,
            description="串行执行模型，作为性能基准",
            supports_async=False,
            gil_impact="无影响（单线程）",
            context_switch_cost="无切换开销",
            memory_model="单线程共享内存",
            typical_use_cases=["性能基准测试", "简单脚本"],
        )
    
    def execute(self, tasks: List[BaseTask], **kwargs) -> ExecutionResult:
        import time
        
        start_time = time.perf_counter()
        results = []
        
        for task in tasks:
            result = task.run()
            results.append(result)
        
        total_time = time.perf_counter() - start_time
        
        task_type = tasks[0].task_type.name if tasks else "Unknown"
        
        return ExecutionResult(
            results=results,
            total_time=total_time,
            model_name=self.name,
            task_type=task_type,
        )
