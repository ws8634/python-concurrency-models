from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum, auto
from typing import Any, Dict, List, Optional, Callable
import multiprocessing
import sys

from core.metrics import (
    MetricCollector,
    PerformanceMetrics,
    MemoryMetrics,
    SystemInfo,
    BenchmarkResult,
    ComparisonReport,
)
from core.tasks import (
    TaskType,
    BaseTask,
    CpuBoundTask,
    IoBoundTask,
    MixedTask,
    ExceptionTask,
    create_tasks,
)
from concurrency.base import ConcurrencyModel, ExecutionResult, ModelInfo
from concurrency.sequential import SequentialModel
from concurrency.threading_impl import ThreadingModel, ThreadPoolModel
from concurrency.multiprocessing_impl import MultiprocessingModel, ProcessPoolModel
from concurrency.asyncio_impl import AsyncioModel, AsyncioWithExecutorModel


class TestScenario(Enum):
    CPU_BOUND = auto()
    IO_BOUND = auto()
    MIXED = auto()
    HIGH_CONCURRENCY_IO = auto()
    VARIABLE_CONCURRENCY = auto()
    EXCEPTION_HANDLING = auto()
    TIMEOUT_CONTROL = auto()


@dataclass
class TestConfig:
    scenario: TestScenario
    num_tasks: int = 10
    cpu_iterations: int = 5_000_000
    io_delay: float = 0.1
    concurrency_levels: List[int] = field(default_factory=lambda: [10, 50, 100, 500])
    timeout_seconds: float = 5.0
    fail_probability: float = 0.3
    description: str = ""


@dataclass 
class SuiteResult:
    scenario: TestScenario
    config: TestConfig
    benchmark_results: List[BenchmarkResult]
    system_info: SystemInfo
    timestamp: str = field(default_factory=lambda: datetime.now().isoformat())


class BenchmarkSuite:
    def __init__(self, name: str = "Default Suite"):
        self.name = name
        self.system_info = SystemInfo.collect()
        self.results: List[SuiteResult] = []
        self._models: Dict[str, ConcurrencyModel] = {}
        
        self._register_default_models()
    
    def _register_default_models(self):
        self.register_model(SequentialModel())
        self.register_model(ThreadingModel())
        self.register_model(ThreadPoolModel())
        self.register_model(MultiprocessingModel())
        self.register_model(ProcessPoolModel())
        self.register_model(AsyncioModel())
        self.register_model(AsyncioWithExecutorModel(executor_type="thread"))
    
    def register_model(self, model: ConcurrencyModel):
        self._models[model.name] = model
    
    def get_model(self, name: str) -> Optional[ConcurrencyModel]:
        return self._models.get(name)
    
    def list_models(self) -> List[str]:
        return list(self._models.keys())
    
    def get_model_info(self, name: str) -> Optional[ModelInfo]:
        model = self.get_model(name)
        return model.info if model else None
    
    def _create_tasks_for_scenario(self, config: TestConfig) -> List[BaseTask]:
        if config.scenario == TestScenario.CPU_BOUND:
            return create_tasks(
                TaskType.CPU_BOUND,
                config.num_tasks,
                iterations=config.cpu_iterations,
            )
        elif config.scenario == TestScenario.IO_BOUND:
            return create_tasks(
                TaskType.IO_BOUND,
                config.num_tasks,
                io_delay=config.io_delay,
            )
        elif config.scenario == TestScenario.MIXED:
            return create_tasks(
                TaskType.MIXED,
                config.num_tasks,
                cpu_iterations=config.cpu_iterations // 3,
                io_delay=config.io_delay / 2,
                cycles=3,
            )
        elif config.scenario == TestScenario.HIGH_CONCURRENCY_IO:
            return create_tasks(
                TaskType.IO_BOUND,
                config.num_tasks,
                io_delay=config.io_delay,
            )
        elif config.scenario == TestScenario.EXCEPTION_HANDLING:
            return create_tasks(
                TaskType.EXCEPTION,
                config.num_tasks,
                fail_probability=config.fail_probability,
            )
        else:
            return create_tasks(
                TaskType.IO_BOUND,
                config.num_tasks,
                io_delay=config.io_delay,
            )
    
    def run_with_model(
        self,
        model: ConcurrencyModel,
        tasks: List[BaseTask],
        config: TestConfig,
    ) -> BenchmarkResult:
        metric_collector = MetricCollector()
        metric_collector.start()
        
        try:
            execution_result = model.execute(tasks)
        except Exception as e:
            execution_result = ExecutionResult(
                results=[],
                total_time=0,
                model_name=model.name,
                task_type=config.scenario.name,
            )
            print(f"Error executing {model.name}: {e}")
        
        total_time = metric_collector.stop()
        memory_metrics = metric_collector.get_memory_metrics()
        
        perf_metrics = PerformanceMetrics()
        perf_metrics.calculate_from_results(
            execution_result.results,
            execution_result.total_time,
        )
        
        return BenchmarkResult(
            model_name=model.name,
            task_type=config.scenario.name,
            num_tasks=config.num_tasks,
            performance=perf_metrics,
            memory=memory_metrics,
            system_info=self.system_info,
        )
    
    def run_scenario(
        self,
        config: TestConfig,
        model_names: Optional[List[str]] = None,
    ) -> SuiteResult:
        print(f"\n{'='*80}")
        print(f"Running Scenario: {config.scenario.name}")
        print(f"{'='*80}")
        print(f"  Tasks: {config.num_tasks}")
        print(f"  Description: {config.description}")
        
        models_to_run = []
        if model_names:
            models_to_run = [self.get_model(name) for name in model_names if self.get_model(name)]
        else:
            models_to_run = list(self._models.values())
        
        tasks = self._create_tasks_for_scenario(config)
        benchmark_results = []
        
        for model in models_to_run:
            print(f"\n  Testing: {model.name}")
            try:
                result = self.run_with_model(model, tasks, config)
                benchmark_results.append(result)
                print(f"    Time: {result.performance.total_time:.4f}s")
                print(f"    Throughput: {result.performance.throughput:.2f} tasks/s")
                print(f"    Peak Memory: {result.memory.peak_memory_mb:.2f} MB")
            except Exception as e:
                print(f"    Failed: {e}")
        
        suite_result = SuiteResult(
            scenario=config.scenario,
            config=config,
            benchmark_results=benchmark_results,
            system_info=self.system_info,
        )
        self.results.append(suite_result)
        
        return suite_result
    
    def run_all_scenarios(
        self,
        model_names: Optional[List[str]] = None,
        num_tasks: int = 10,
    ) -> List[SuiteResult]:
        scenarios = [
            TestConfig(
                scenario=TestScenario.CPU_BOUND,
                num_tasks=num_tasks,
                cpu_iterations=5_000_000,
                description="CPU密集型任务测试",
            ),
            TestConfig(
                scenario=TestScenario.IO_BOUND,
                num_tasks=num_tasks,
                io_delay=0.1,
                description="IO密集型任务测试",
            ),
            TestConfig(
                scenario=TestScenario.MIXED,
                num_tasks=num_tasks,
                cpu_iterations=2_000_000,
                io_delay=0.05,
                description="CPU+IO混合任务测试",
            ),
            TestConfig(
                scenario=TestScenario.HIGH_CONCURRENCY_IO,
                num_tasks=100,
                io_delay=0.05,
                description="高并发IO压测 (100任务)",
            ),
        ]
        
        results = []
        for config in scenarios:
            result = self.run_scenario(config, model_names)
            results.append(result)
        
        return results
    
    def run_concurrency_scaling_test(
        self,
        scenario: TestScenario = TestScenario.IO_BOUND,
        concurrency_levels: List[int] = None,
        model_names: Optional[List[str]] = None,
    ) -> Dict[int, SuiteResult]:
        if concurrency_levels is None:
            concurrency_levels = [10, 50, 100, 500]
        
        results = {}
        for level in concurrency_levels:
            config = TestConfig(
                scenario=scenario,
                num_tasks=level,
                io_delay=0.05 if scenario == TestScenario.IO_BOUND else 0.1,
                description=f"并发规模测试: {level} 任务",
            )
            result = self.run_scenario(config, model_names)
            results[level] = result
        
        return results


class ConcurrencyFramework:
    def __init__(self):
        self.suite = BenchmarkSuite("Concurrency Comparison Suite")
        self.system_info = SystemInfo.collect()
    
    @property
    def available_models(self) -> List[str]:
        return self.suite.list_models()
    
    def get_model_info(self, model_name: str) -> Optional[ModelInfo]:
        return self.suite.get_model_info(model_name)
    
    def run_benchmark(
        self,
        scenario: TestScenario,
        num_tasks: int = 10,
        model_names: Optional[List[str]] = None,
        **kwargs,
    ) -> SuiteResult:
        config = TestConfig(
            scenario=scenario,
            num_tasks=num_tasks,
            **kwargs,
        )
        return self.suite.run_scenario(config, model_names)
    
    def run_full_comparison(
        self,
        num_tasks: int = 10,
        model_names: Optional[List[str]] = None,
    ) -> ComparisonReport:
        print("\n" + "="*80)
        print("Python 并发模型完整对比测试")
        print("="*80)
        print(f"\n系统信息:")
        print(f"  Python: {self.system_info.python_version}")
        print(f"  CPU Cores: {self.system_info.cpu_count}")
        print(f"  Platform: {self.system_info.platform}")
        
        suite_results = self.suite.run_all_scenarios(model_names, num_tasks)
        
        all_benchmarks = []
        for suite_result in suite_results:
            all_benchmarks.extend(suite_result.benchmark_results)
        
        return ComparisonReport(
            system_info=self.system_info,
            results=all_benchmarks,
        )
    
    def execute_with_model(
        self,
        model_name: str,
        tasks: List[BaseTask],
    ) -> ExecutionResult:
        model = self.suite.get_model(model_name)
        if not model:
            raise ValueError(f"Unknown model: {model_name}")
        return model.execute(tasks)
