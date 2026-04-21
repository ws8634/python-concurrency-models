from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Any, Dict, List, Optional
import asyncio

from core.tasks import BaseTask, TaskResult


class ModelCategory(Enum):
    SEQUENTIAL = auto()
    THREADING = auto()
    MULTIPROCESSING = auto()
    ASYNCIO = auto()


@dataclass
class ModelInfo:
    name: str
    category: ModelCategory
    description: str
    supports_async: bool
    gil_impact: str
    context_switch_cost: str
    memory_model: str
    typical_use_cases: List[str] = field(default_factory=list)
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "category": self.category.name,
            "description": self.description,
            "supports_async": self.supports_async,
            "gil_impact": self.gil_impact,
            "context_switch_cost": self.context_switch_cost,
            "memory_model": self.memory_model,
            "typical_use_cases": self.typical_use_cases,
        }


@dataclass
class ExecutionResult:
    results: List[TaskResult]
    total_time: float
    model_name: str
    task_type: str
    
    @property
    def success_count(self) -> int:
        return sum(1 for r in self.results if r.success)
    
    @property
    def failure_count(self) -> int:
        return sum(1 for r in self.results if not r.success)
    
    @property
    def avg_execution_time(self) -> float:
        if not self.results:
            return 0.0
        return sum(r.execution_time for r in self.results) / len(self.results)
    
    @property
    def throughput(self) -> float:
        if self.total_time <= 0:
            return 0.0
        return len(self.results) / self.total_time


class ConcurrencyModel(ABC):
    def __init__(self, name: str):
        self.name = name
    
    @property
    @abstractmethod
    def info(self) -> ModelInfo:
        pass
    
    @abstractmethod
    def execute(self, tasks: List[BaseTask], **kwargs) -> ExecutionResult:
        pass
    
    async def execute_async(self, tasks: List[BaseTask], **kwargs) -> ExecutionResult:
        raise NotImplementedError(f"{self.name} does not support async execution")
    
    def __str__(self) -> str:
        return f"<ConcurrencyModel: {self.name}>"
    
    def __repr__(self) -> str:
        return self.__str__()
