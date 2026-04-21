import multiprocessing
import sys
from utils import get_system_info, BenchmarkRunner
from threading_benchmark import run_threading_benchmarks
from multiprocessing_benchmark import run_multiprocessing_benchmarks
from asyncio_benchmark import run_asyncio_benchmarks


def print_comparison_report():
    report = """
================================================================================
Python 并发模型对比报告
================================================================================

一、底层原理对比

1. GIL（全局解释器锁）机制
   ┌─────────────────────────────────────────────────────────────────┐
   │ threading: 受 GIL 限制，同一时间只有一个线程执行 Python 字节码    │
   │            但在 IO 等待时会释放 GIL                               │
   ├─────────────────────────────────────────────────────────────────┤
   │ multiprocessing: 每个进程有独立的 GIL，真正实现多核并行计算       │
   │                  无 GIL 竞争问题                                   │
   ├─────────────────────────────────────────────────────────────────┤
   │ asyncio: 单线程执行，事件循环在用户态调度，不涉及 GIL 切换        │
   │         完全在用户态管理并发，开销最小                              │
   └─────────────────────────────────────────────────────────────────┘

2. 调度方式
   - threading: 操作系统内核级调度，抢占式调度
   - multiprocessing: 操作系统内核级调度，进程独立调度
   - asyncio: 用户态协作式调度，由事件循环统一管理

3. 上下文切换
   ┌────────────────────────────────────────────────────────────────┐
   │ 线程切换: 中等开销，需要保存/恢复寄存器、栈指针、程序计数器        │
   │          涉及内核态和用户态切换                                    │
   ├────────────────────────────────────────────────────────────────┤
   │ 进程切换: 高开销，除了线程切换的开销外，还需要切换地址空间、页表   │
   │          以及刷新 TLB（Translation Lookaside Buffer）            │
   ├────────────────────────────────────────────────────────────────┤
   │ 协程切换: 极低开销，只需要保存/恢复少量寄存器和栈信息              │
   │          完全在用户态完成，无内核态切换                            │
   └────────────────────────────────────────────────────────────────┘

4. 内存共享模型
   - threading: 共享同一进程的地址空间，需要使用 Lock/RLock/Semaphore 等同步
   - multiprocessing: 独立地址空间，需要通过 Queue/Pipe/Manager/共享内存 通信
   - asyncio: 单线程内共享状态，无竞争条件（除非使用线程池）

================================================================================

二、性能差异分析

CPU 密集型任务预期表现：
  1. Multiprocessing (最佳) - 真正的多核并行
  2. Threading (差) - GIL 限制，串行执行 + 切换开销
  3. Asyncio (最差) - 单线程串行执行

IO 密集型任务预期表现：
  1. Asyncio (最佳) - 极低的上下文切换开销
  2. Threading (良好) - 比协程开销大，但也能有效并发
  3. Multiprocessing (一般) - 进程创建开销大，对于短 IO 任务不划算

================================================================================

三、典型瓶颈

Threading 瓶颈：
  - GIL 导致 CPU 密集型任务无法真正并行
  - 线程数量过多时，上下文切换开销显著增加
  - 默认线程栈大小（通常 8MB）限制了最大线程数

Multiprocessing 瓶颈：
  - 进程创建和销毁开销大
  - 进程间通信（IPC）开销高
  - 内存占用大（每个进程有独立的内存空间）

Asyncio 瓶颈：
  - CPU 密集型代码会阻塞整个事件循环
  - 需要异步版本的库（如 aiohttp 代替 requests）
  - 调试困难，错误堆栈不直观

================================================================================

四、适用场景与选型建议

什么时候用 Threading？
  ✓ IO 密集型任务，且已有同步代码库
  ✓ 需要在多个任务间共享状态
  ✓ 任务数量适中（几十到几百个）
  ✗ CPU 密集型任务
  ✗ 需要极高并发（几千上万连接）

什么时候用 Multiprocessing？
  ✓ CPU 密集型任务（科学计算、图像处理、数据处理）
  ✓ 需要利用多核 CPU
  ✓ 任务间相对独立，不需要频繁通信
  ✗ 高频 IO 任务（进程创建开销大）
  ✗ 需要频繁共享数据的场景

什么时候用 Asyncio？
  ✓ 高并发 IO 任务（Web 服务器、爬虫、数据库连接池）
  ✓ 需要处理数千甚至数万并发连接
  ✓ 已有成熟的异步生态库支持
  ✗ CPU 密集型任务
  ✗ 需要使用大量同步阻塞库的场景

混合模式（推荐用于复杂场景）：
  - asyncio + ThreadPoolExecutor: 用于需要调用同步阻塞库的场景
  - asyncio + ProcessPoolExecutor: 用于需要在 IO 循环中处理 CPU 任务
  - multiprocessing + threading: 每个进程内部使用多线程处理 IO

================================================================================
"""
    print(report)


def main():
    multiprocessing.freeze_support()
    
    print("\n" + "="*80)
    print("Python 并发模型对比测试")
    print("="*80)
    
    system_info = get_system_info()
    print(f"\n系统信息:")
    print(f"  Python 版本: {system_info['python_version'].split()[0]}")
    print(f"  CPU 核心数: {system_info['cpu_count']}")
    print(f"  平台: {system_info['platform']}")
    
    NUM_TASKS = 10
    CPU_N = 5_000_000
    IO_DELAY = 0.1
    
    print(f"\n测试参数:")
    print(f"  任务数量: {NUM_TASKS}")
    print(f"  CPU 任务复杂度: {CPU_N:,} 次循环")
    print(f"  IO 延迟: {IO_DELAY} 秒")
    
    runner = BenchmarkRunner()
    
    run_threading_benchmarks(
        runner,
        num_tasks=NUM_TASKS,
        cpu_n=CPU_N,
        io_delay=IO_DELAY
    )
    
    run_multiprocessing_benchmarks(
        runner,
        num_tasks=NUM_TASKS,
        cpu_n=CPU_N,
        io_delay=IO_DELAY
    )
    
    run_asyncio_benchmarks(
        runner,
        num_tasks=NUM_TASKS,
        cpu_n=CPU_N,
        io_delay=IO_DELAY
    )
    
    runner.print_summary()
    
    print_comparison_report()


if __name__ == "__main__":
    main()
