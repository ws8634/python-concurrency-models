from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional
import os
import sys
import time
import tracemalloc


@dataclass
class SystemInfo:
    python_version: str
    cpu_count: int
    platform: str
    timestamp: str = field(default_factory=lambda: datetime.now().isoformat())
    
    @classmethod
    def collect(cls) -> "SystemInfo":
        return cls(
            python_version=sys.version.split()[0],
            cpu_count=os.cpu_count() or 1,
            platform=sys.platform,
        )
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "python_version": self.python_version,
            "cpu_count": self.cpu_count,
            "platform": self.platform,
            "timestamp": self.timestamp,
        }


@dataclass
class MemoryMetrics:
    peak_memory_mb: float = 0.0
    current_memory_mb: float = 0.0
    memory_increase_mb: float = 0.0
    baseline_memory_mb: float = 0.0
    
    def to_dict(self) -> Dict[str, float]:
        return {
            "peak_memory_mb": self.peak_memory_mb,
            "current_memory_mb": self.current_memory_mb,
            "memory_increase_mb": self.memory_increase_mb,
            "baseline_memory_mb": self.baseline_memory_mb,
        }


@dataclass
class PerformanceMetrics:
    total_time: float = 0.0
    avg_task_time: float = 0.0
    min_task_time: float = float("inf")
    max_task_time: float = 0.0
    success_count: int = 0
    failure_count: int = 0
    total_tasks: int = 0
    throughput: float = 0.0
    concurrency_efficiency: float = 0.0
    
    def calculate_from_results(self, results: List[Any], total_time: float):
        self.total_time = total_time
        self.total_tasks = len(results)
        
        execution_times = []
        for result in results:
            if hasattr(result, 'success'):
                if result.success:
                    self.success_count += 1
                else:
                    self.failure_count += 1
            if hasattr(result, 'execution_time'):
                execution_times.append(result.execution_time)
        
        if execution_times:
            self.avg_task_time = sum(execution_times) / len(execution_times)
            self.min_task_time = min(execution_times)
            self.max_task_time = max(execution_times)
        
        if total_time > 0:
            self.throughput = self.total_tasks / total_time
        
        if self.avg_task_time > 0 and total_time > 0:
            expected_serial_time = self.avg_task_time * self.total_tasks
            self.concurrency_efficiency = expected_serial_time / total_time if total_time > 0 else 0.0
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "total_time": self.total_time,
            "avg_task_time": self.avg_task_time,
            "min_task_time": self.min_task_time,
            "max_task_time": self.max_task_time,
            "success_count": self.success_count,
            "failure_count": self.failure_count,
            "total_tasks": self.total_tasks,
            "throughput": self.throughput,
            "concurrency_efficiency": self.concurrency_efficiency,
        }


class MetricCollector:
    def __init__(self):
        self._baseline_memory: Optional[int] = None
        self._start_time: Optional[float] = None
        self._end_time: Optional[float] = None
    
    def start(self):
        self._start_time = time.perf_counter()
        tracemalloc.start()
        self._baseline_memory = tracemalloc.get_traced_memory()[0]
    
    def stop(self) -> float:
        self._end_time = time.perf_counter()
        elapsed = self._end_time - self._start_time if self._start_time else 0.0
        tracemalloc.stop()
        return elapsed
    
    def get_memory_metrics(self) -> MemoryMetrics:
        current, peak = tracemalloc.get_traced_memory()
        
        memory = MemoryMetrics()
        memory.baseline_memory_mb = self._baseline_memory / (1024 * 1024) if self._baseline_memory else 0.0
        memory.current_memory_mb = current / (1024 * 1024)
        memory.peak_memory_mb = peak / (1024 * 1024)
        memory.memory_increase_mb = memory.peak_memory_mb - memory.baseline_memory_mb
        
        return memory
    
    def get_elapsed_time(self) -> float:
        if self._start_time and self._end_time:
            return self._end_time - self._start_time
        elif self._start_time:
            return time.perf_counter() - self._start_time
        return 0.0


@dataclass
class BenchmarkResult:
    model_name: str
    task_type: str
    num_tasks: int
    performance: PerformanceMetrics
    memory: MemoryMetrics
    system_info: SystemInfo
    timestamp: str = field(default_factory=lambda: datetime.now().isoformat())
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "model_name": self.model_name,
            "task_type": self.task_type,
            "num_tasks": self.num_tasks,
            "performance": self.performance.to_dict(),
            "memory": self.memory.to_dict(),
            "system_info": self.system_info.to_dict(),
            "timestamp": self.timestamp,
        }


@dataclass
class ComparisonReport:
    system_info: SystemInfo
    results: List[BenchmarkResult]
    generated_at: str = field(default_factory=lambda: datetime.now().isoformat())
    
    def get_summary(self) -> Dict[str, Dict[str, Any]]:
        summary = {}
        
        for result in self.results:
            key = f"{result.model_name}_{result.task_type}"
            summary[key] = {
                "model": result.model_name,
                "task_type": result.task_type,
                "total_time": result.performance.total_time,
                "throughput": result.performance.throughput,
                "efficiency": result.performance.concurrency_efficiency,
                "peak_memory_mb": result.memory.peak_memory_mb,
                "success_rate": result.performance.success_count / result.performance.total_tasks 
                    if result.performance.total_tasks > 0 else 0.0,
            }
        
        return summary
