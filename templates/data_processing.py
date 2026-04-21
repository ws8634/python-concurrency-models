"""
数据处理工程化模板

包含两种实现:
1. ParallelDataProcessor - 基于 Multiprocessing 的并行数据处理模板
2. DistributedDataProcessor - 基于 Multiprocessing + Queue 的分布式处理模板
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum, auto
from typing import Any, Callable, Dict, Generic, List, Optional, TypeVar, Iterator
import multiprocessing
import multiprocessing.managers
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from queue import Empty


T = TypeVar('T')
R = TypeVar('R')


class ProcessingStage(Enum):
    INPUT = auto()
    TRANSFORM = auto()
    AGGREGATE = auto()
    OUTPUT = auto()


@dataclass
class DataChunk(Generic[T]):
    chunk_id: int
    data: T
    metadata: Dict[str, Any] = field(default_factory=dict)
    timestamp: datetime = field(default_factory=datetime.now)


@dataclass
class ProcessResult(Generic[R]):
    chunk_id: int
    success: bool
    result: Optional[R] = None
    error: Optional[Exception] = None
    processing_time: float = 0.0
    worker_id: Optional[int] = None


class BaseDataProcessor(ABC, Generic[T, R]):
    def __init__(self, num_workers: Optional[int] = None):
        self.num_workers = num_workers or multiprocessing.cpu_count()
        self._results: List[ProcessResult] = []
    
    @abstractmethod
    def process_chunk(self, chunk: DataChunk[T]) -> R:
        pass
    
    @abstractmethod
    def process(self, data: Iterator[DataChunk[T]]) -> List[ProcessResult[R]]:
        pass
    
    def get_results(self) -> List[ProcessResult[R]]:
        return self._results
    
    def get_successful_results(self) -> List[R]:
        return [r.result for r in self._results if r.success and r.result is not None]
    
    def get_statistics(self) -> Dict[str, Any]:
        total = len(self._results)
        successful = sum(1 for r in self._results if r.success)
        failed = total - successful
        
        processing_times = [r.processing_time for r in self._results if r.success]
        
        return {
            "total_chunks": total,
            "successful": successful,
            "failed": failed,
            "success_rate": successful / total if total > 0 else 0.0,
            "avg_processing_time": sum(processing_times) / len(processing_times) if processing_times else 0.0,
            "min_processing_time": min(processing_times) if processing_times else 0.0,
            "max_processing_time": max(processing_times) if processing_times else 0.0,
        }


class ParallelDataProcessor(BaseDataProcessor[T, R]):
    """
    基于 ProcessPoolExecutor 的并行数据处理器
    
    适用场景:
    - CPU 密集型数据处理
    - 批量数据转换
    - 科学计算
    - 图像处理
    
    特性:
    - 自动进程池管理
    - 错误处理和重试机制
    - 进度追踪
    """
    
    def __init__(
        self,
        processor_func: Callable[[T], R],
        num_workers: Optional[int] = None,
        max_retries: int = 3,
    ):
        super().__init__(num_workers)
        self.processor_func = processor_func
        self.max_retries = max_retries
    
    def process_chunk(self, chunk: DataChunk[T]) -> R:
        return self.processor_func(chunk.data)
    
    def _process_with_retry(self, chunk: DataChunk[T]) -> ProcessResult[R]:
        start_time = time.perf_counter()
        worker_id = multiprocessing.current_process().pid
        
        for attempt in range(self.max_retries):
            try:
                result = self.process_chunk(chunk)
                processing_time = time.perf_counter() - start_time
                
                return ProcessResult(
                    chunk_id=chunk.chunk_id,
                    success=True,
                    result=result,
                    processing_time=processing_time,
                    worker_id=worker_id,
                )
            except Exception as e:
                if attempt == self.max_retries - 1:
                    processing_time = time.perf_counter() - start_time
                    return ProcessResult(
                        chunk_id=chunk.chunk_id,
                        success=False,
                        error=e,
                        processing_time=processing_time,
                        worker_id=worker_id,
                    )
        
        processing_time = time.perf_counter() - start_time
        return ProcessResult(
            chunk_id=chunk.chunk_id,
            success=False,
            error=RuntimeError("Max retries exceeded"),
            processing_time=processing_time,
            worker_id=worker_id,
        )
    
    def process(self, data: Iterator[DataChunk[T]]) -> List[ProcessResult[R]]:
        chunks = list(data)
        self._results = []
        
        print(f"Starting parallel processing with {self.num_workers} workers")
        print(f"Processing {len(chunks)} chunks...")
        
        with ProcessPoolExecutor(max_workers=self.num_workers) as executor:
            future_to_chunk = {
                executor.submit(self._process_with_retry, chunk): chunk
                for chunk in chunks
            }
            
            completed = 0
            for future in as_completed(future_to_chunk):
                try:
                    result = future.result()
                    self._results.append(result)
                    completed += 1
                    
                    if completed % max(1, len(chunks) // 10) == 0:
                        print(f"  Progress: {completed}/{len(chunks)} chunks processed")
                        
                except Exception as e:
                    chunk = future_to_chunk[future]
                    self._results.append(ProcessResult(
                        chunk_id=chunk.chunk_id,
                        success=False,
                        error=e,
                        processing_time=0.0,
                    ))
        
        stats = self.get_statistics()
        print(f"\nProcessing complete!")
        print(f"  Success rate: {stats['success_rate']:.1%}")
        print(f"  Avg processing time: {stats['avg_processing_time']:.4f}s/chunk")
        
        return self._results


class DistributedDataProcessor(BaseDataProcessor[T, R]):
    """
    基于多进程队列的分布式数据处理器
    
    适用场景:
    - 生产者-消费者模式
    - 流水线处理
    - 需要多阶段处理
    - 实时数据流处理
    
    特性:
    - 多阶段流水线
    - 动态负载均衡
    - 优雅关闭
    - 实时监控
    """
    
    def __init__(
        self,
        stages: Dict[ProcessingStage, Callable],
        num_workers_per_stage: Optional[int] = None,
        queue_maxsize: int = 1000,
    ):
        super().__init__(num_workers_per_stage)
        self.stages = stages
        self.num_workers_per_stage = num_workers_per_stage or max(1, multiprocessing.cpu_count() // 2)
        self.queue_maxsize = queue_maxsize
        self._manager: Optional[multiprocessing.managers.SyncManager] = None
        self._processes: List[multiprocessing.Process] = []
    
    def process_chunk(self, chunk: DataChunk[T]) -> R:
        current_data = chunk.data
        for stage in ProcessingStage:
            if stage in self.stages:
                current_data = self.stages[stage](current_data)
        return current_data
    
    def _worker(
        self,
        stage: ProcessingStage,
        input_queue: multiprocessing.Queue,
        output_queue: multiprocessing.Queue,
        stop_event: multiprocessing.Event,
        processor_func: Callable,
    ):
        while not stop_event.is_set():
            try:
                chunk = input_queue.get(timeout=0.1)
                
                try:
                    result_data = processor_func(chunk.data)
                    chunk.data = result_data
                    output_queue.put(chunk)
                except Exception as e:
                    chunk.metadata["error"] = str(e)
                    output_queue.put(chunk)
                    
            except Empty:
                continue
    
    def process(self, data: Iterator[DataChunk[T]]) -> List[ProcessResult[R]]:
        self._results = []
        chunks = list(data)
        
        print(f"Starting distributed pipeline processing")
        print(f"  Stages: {list(self.stages.keys())}")
        print(f"  Workers per stage: {self.num_workers_per_stage}")
        print(f"  Total chunks: {len(chunks)}")
        
        self._manager = multiprocessing.Manager()
        stop_event = self._manager.Event()
        
        queues = {}
        stages_list = list(self.stages.keys())
        
        for i, stage in enumerate(stages_list):
            if i == 0:
                queues[stage] = self._manager.Queue(maxsize=self.queue_maxsize)
            else:
                queues[stage] = self._manager.Queue(maxsize=self.queue_maxsize)
            
            if i < len(stages_list) - 1:
                next_stage = stages_list[i + 1]
                for _ in range(self.num_workers_per_stage):
                    p = multiprocessing.Process(
                        target=self._worker,
                        args=(
                            stage,
                            queues[stage],
                            queues[next_stage],
                            stop_event,
                            self.stages[stage],
                        ),
                    )
                    self._processes.append(p)
                    p.start()
        
        first_queue = queues[stages_list[0]]
        last_queue = queues[stages_list[-1]]
        
        print("Feeding input chunks...")
        for chunk in chunks:
            first_queue.put(chunk)
        
        print("Processing...")
        start_time = time.perf_counter()
        results = []
        
        while len(results) < len(chunks):
            try:
                chunk = last_queue.get(timeout=0.5)
                processing_time = time.perf_counter() - start_time
                
                is_success = "error" not in chunk.metadata
                
                results.append(ProcessResult(
                    chunk_id=chunk.chunk_id,
                    success=is_success,
                    result=chunk.data if is_success else None,
                    error=Exception(chunk.metadata.get("error")) if not is_success else None,
                    processing_time=processing_time / len(chunks),
                ))
                
                if len(results) % max(1, len(chunks) // 10) == 0:
                    print(f"  Progress: {len(results)}/{len(chunks)}")
                    
            except Empty:
                continue
        
        stop_event.set()
        
        print("Stopping workers...")
        for p in self._processes:
            p.join(timeout=2)
            if p.is_alive():
                p.terminate()
        
        if self._manager:
            self._manager.shutdown()
        
        self._results = results
        
        stats = self.get_statistics()
        print(f"\nProcessing complete!")
        print(f"  Success rate: {stats['success_rate']:.1%}")
        
        return self._results


def create_data_chunks(data: List[T], chunk_size: int) -> Iterator[DataChunk[List[T]]]:
    for i in range(0, len(data), chunk_size):
        chunk_data = data[i:i + chunk_size]
        yield DataChunk(
            chunk_id=i // chunk_size,
            data=chunk_data,
            metadata={"start_index": i, "end_index": min(i + chunk_size, len(data))},
        )


def run_parallel_processor_demo():
    """演示 ParallelDataProcessor 的使用"""
    import math
    
    def cpu_intensive_calculation(numbers: List[int]) -> List[float]:
        return [math.sqrt(n) * math.sin(n) for n in numbers]
    
    data = list(range(100000))
    chunks = list(create_data_chunks(data, chunk_size=10000))
    
    print(f"Parallel Processor Demo")
    print(f"  Total items: {len(data)}")
    print(f"  Chunks: {len(chunks)}")
    print(f"  CPU Cores: {multiprocessing.cpu_count()}")
    print()
    
    processor = ParallelDataProcessor(
        processor_func=cpu_intensive_calculation,
        num_workers=multiprocessing.cpu_count(),
        max_retries=2,
    )
    
    results = processor.process(iter(chunks))
    
    stats = processor.get_statistics()
    print(f"\nFinal Statistics:")
    for key, value in stats.items():
        print(f"  {key}: {value}")
    
    successful_results = processor.get_successful_results()
    all_values = []
    for r in successful_results:
        all_values.extend(r)
    
    print(f"\nTotal processed values: {len(all_values)}")


def run_distributed_processor_demo():
    """演示 DistributedDataProcessor 的使用"""
    
    def extract_data(chunk: List[int]) -> List[int]:
        return [n * 2 for n in chunk]
    
    def transform_data(chunk: List[int]) -> List[float]:
        import math
        return [math.sqrt(n) for n in chunk]
    
    def aggregate_data(chunk: List[float]) -> Dict[str, float]:
        return {
            "sum": sum(chunk),
            "avg": sum(chunk) / len(chunk) if chunk else 0.0,
            "count": len(chunk),
        }
    
    stages = {
        ProcessingStage.INPUT: extract_data,
        ProcessingStage.TRANSFORM: transform_data,
        ProcessingStage.AGGREGATE: aggregate_data,
    }
    
    data = list(range(1000))
    chunks = list(create_data_chunks(data, chunk_size=100))
    
    print(f"Distributed Pipeline Processor Demo")
    print(f"  Total items: {len(data)}")
    print(f"  Chunks: {len(chunks)}")
    print(f"  Pipeline stages: {list(stages.keys())}")
    print()
    
    processor = DistributedDataProcessor(
        stages=stages,
        num_workers_per_stage=2,
    )
    
    results = processor.process(iter(chunks))
    
    stats = processor.get_statistics()
    print(f"\nFinal Statistics:")
    for key, value in stats.items():
        print(f"  {key}: {value}")
    
    successful_results = processor.get_successful_results()
    total_sum = sum(r["sum"] for r in successful_results)
    total_count = sum(r["count"] for r in successful_results)
    
    print(f"\nAggregated Results:")
    print(f"  Total sum: {total_sum}")
    print(f"  Total count: {total_count}")
    print(f"  Global average: {total_sum / total_count if total_count else 0.0}")


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "distributed":
        run_distributed_processor_demo()
    else:
        run_parallel_processor_demo()
