from dataclasses import dataclass
from datetime import datetime
from enum import Enum, auto
from typing import Any, Dict, List, Optional
import json

from core.metrics import ComparisonReport, BenchmarkResult
from framework.runner import SuiteResult, TestScenario


class ReportFormat(Enum):
    CONSOLE = auto()
    JSON = auto()
    MARKDOWN = auto()
    HTML = auto()


@dataclass
class ModelComparison:
    model_name: str
    total_time: float
    throughput: float
    efficiency: float
    peak_memory_mb: float
    success_rate: float
    task_type: str


class ComparisonReporter:
    def __init__(self, report: ComparisonReport):
        self.report = report
        self.system_info = report.system_info
    
    def generate_console_report(self) -> str:
        lines = []
        lines.append("="*100)
        lines.append("PYTHON 并发模型深度对比报告")
        lines.append("="*100)
        lines.append(f"")
        lines.append(f"【系统信息】")
        lines.append(f"  Python 版本: {self.system_info.python_version}")
        lines.append(f"  CPU 核心数: {self.system_info.cpu_count}")
        lines.append(f"  平台: {self.system_info.platform}")
        lines.append(f"  生成时间: {self.report.generated_at}")
        
        summary = self.report.get_summary()
        
        by_task_type: Dict[str, List[ModelComparison]] = {}
        for key, data in summary.items():
            task_type = data["task_type"]
            comparison = ModelComparison(
                model_name=data["model"],
                total_time=data["total_time"],
                throughput=data["throughput"],
                efficiency=data["efficiency"],
                peak_memory_mb=data["peak_memory_mb"],
                success_rate=data["success_rate"],
                task_type=task_type,
            )
            if task_type not in by_task_type:
                by_task_type[task_type] = []
            by_task_type[task_type].append(comparison)
        
        for task_type, comparisons in by_task_type.items():
            lines.append(f"")
            lines.append(f"{'='*100}")
            lines.append(f"【{self._format_task_type(task_type)}】")
            lines.append(f"{'='*100}")
            
            sorted_by_time = sorted(comparisons, key=lambda x: x.total_time)
            sorted_by_throughput = sorted(comparisons, key=lambda x: x.throughput, reverse=True)
            sorted_by_memory = sorted(comparisons, key=lambda x: x.peak_memory_mb)
            
            lines.append(f"")
            lines.append(f"  ┌──────────────────────────────────────────────────────────────────────────────────┐")
            lines.append(f"  │ 性能对比（按执行时间排序）                                                          │")
            lines.append(f"  ├─────────────────┬──────────┬──────────┬──────────┬──────────┬──────────┤")
            lines.append(f"  │ 模型            │ 时间(秒) │ 吞吐量   │ 效率     │ 内存(MB) │ 成功率   │")
            lines.append(f"  ├─────────────────┼──────────┼──────────┼──────────┼──────────┼──────────┤")
            
            for cmp in sorted_by_time:
                lines.append(
                    f"  │ {cmp.model_name:15} │ {cmp.total_time:8.4f} │ "
                    f"{cmp.throughput:8.2f} │ {cmp.efficiency:8.2f}x │ "
                    f"{cmp.peak_memory_mb:8.2f} │ {cmp.success_rate:8.1%} │"
                )
            
            lines.append(f"  └─────────────────┴──────────┴──────────┴──────────┴──────────┴──────────┘")
            
            lines.append(f"")
            lines.append(f"  🏆 性能排名:")
            for i, cmp in enumerate(sorted_by_time, 1):
                marker = "★" if i == 1 else "  "
                lines.append(f"    {marker} {i}. {cmp.model_name} ({cmp.total_time:.4f}秒)")
            
            lines.append(f"")
            lines.append(f"  📊 吞吐量排名:")
            for i, cmp in enumerate(sorted_by_throughput, 1):
                marker = "★" if i == 1 else "  "
                lines.append(f"    {marker} {i}. {cmp.model_name} ({cmp.throughput:.2f} 任务/秒)")
        
        lines.append(f"")
        lines.append("="*100)
        lines.append("【深度原理分析】")
        lines.append("="*100)
        lines.extend(self._get_principle_analysis())
        
        lines.append(f"")
        lines.append("="*100)
        lines.append("【工程化选型建议】")
        lines.append("="*100)
        lines.extend(self._get_recommendations())
        
        return "\n".join(lines)
    
    def _format_task_type(self, task_type: str) -> str:
        mapping = {
            "CPU_BOUND": "CPU密集型任务",
            "IO_BOUND": "IO密集型任务",
            "MIXED": "CPU+IO混合任务",
            "HIGH_CONCURRENCY_IO": "高并发IO压测",
            "VARIABLE_CONCURRENCY": "并发规模测试",
            "EXCEPTION_HANDLING": "异常处理测试",
            "TIMEOUT_CONTROL": "超时控制测试",
        }
        return mapping.get(task_type, task_type)
    
    def _get_principle_analysis(self) -> List[str]:
        return [
            "",
            "一、GIL（全局解释器锁）机制深度解析",
            "────────────────────────────────────────",
            "",
            "1. GIL 是什么？",
            "   GIL 是 CPython 解释器中的一个互斥锁，确保同一时刻只有一个线程执行 Python 字节码。",
            "   这简化了 CPython 的实现，并使得 C 扩展更容易集成。",
            "",
            "2. GIL 切换时机",
            "   ┌────────────────────────────────────────────────────────────────────────┐",
            "   │ 时间片到期: 默认 5 毫秒（Python 3.2+），使用 sys.setswitchinterval() 控制 │",
            "   │ IO 操作: 遇到阻塞 IO（如 socket、file read）时主动释放 GIL              │",
            "   │ 系统调用: 某些 C 扩展调用会主动释放 GIL 以允许并行执行                   │",
            "   └────────────────────────────────────────────────────────────────────────┘",
            "",
            "3. GIL 对各模型的影响",
            "   ┌────────────────────────────────────────────────────────────────────────┐",
            "   │ Threading    │ CPU密集型: 受严重限制，本质串行执行 + 切换开销            │",
            "   │              │ IO密集型: 影响较小，IO等待时释放 GIL                       │",
            "   ├────────────────────────────────────────────────────────────────────────┤",
            "   │ Multiprocess │ 无影响 - 每个进程有独立的 GIL，真正多核并行               │",
            "   ├────────────────────────────────────────────────────────────────────────┤",
            "   │ Asyncio      │ 无影响 - 单线程执行，不涉及 GIL 切换                       │",
            "   └────────────────────────────────────────────────────────────────────────┘",
            "",
            "二、调度方式对比",
            "────────────────────────────────────────",
            "",
            "1. Threading - 内核级抢占式调度",
            "   - 由操作系统内核调度器决定线程切换",
            "   - 线程可在任意时刻被抢占（时间片到期）",
            "   - 调度器考虑优先级、时间片、IO等待等因素",
            "",
            "2. Multiprocessing - 内核级进程调度",
            "   - 进程是操作系统调度的基本单位",
            "   - 每个进程有独立的地址空间和资源",
            "   - 进程切换比线程切换开销大得多",
            "",
            "3. Asyncio - 用户态协作式调度",
            "   - 由事件循环（Event Loop）统一调度",
            "   - 协程主动交出控制权（await 语句）",
            "   - 无抢占，长时间运行的协程会阻塞其他任务",
            "",
            "三、上下文切换开销根源",
            "────────────────────────────────────────",
            "",
            "1. 协程切换（最低开销）",
            "   只需保存和恢复少量寄存器状态（如栈指针、指令指针）",
            "   完全在用户态完成，无内核态切换",
            "   开销: 约 100-200 纳秒",
            "",
            "2. 线程切换（中等开销）",
            "   需要保存/恢复通用寄存器、浮点寄存器、栈指针、程序计数器",
            "   涉及用户态 → 内核态 → 用户态的切换",
            "   开销: 约 1-10 微秒",
            "",
            "3. 进程切换（最高开销）",
            "   包含线程切换的所有开销",
            "   切换页表基址寄存器（CR3）",
            "   刷新 TLB（Translation Lookaside Buffer）",
            "   切换地址空间",
            "   开销: 约 10-100 微秒",
            "",
            "四、内存模型差异",
            "────────────────────────────────────────",
            "",
            "1. Threading 内存模型",
            "   ┌─────────────────────────────────────────────────────────────┐",
            "   │ 同一进程内的所有线程共享:                                      │",
            "   │   - 代码段 (Text Segment)                                     │",
            "   │   - 数据段 (Data Segment) - 全局变量、静态变量               │",
            "   │   - 堆 (Heap) - dynamic memory allocation                     │",
            "   │   - 打开的文件描述符                                          │",
            "   │                                                               │",
            "   │ 每个线程独立拥有:                                             │",
            "   │   - 栈 (Stack) - 默认通常 8MB                                │",
            "   │   - 线程本地存储 (TLS - Thread Local Storage)                │",
            "   │   - 寄存器状态                                                 │",
            "   └─────────────────────────────────────────────────────────────┘",
            "",
            "2. Multiprocessing 内存模型",
            "   ┌─────────────────────────────────────────────────────────────┐",
            "   │ 每个进程拥有独立的地址空间:                                    │",
            "   │   - 写时复制 (Copy-On-Write, COW) - fork 时共享页面        │",
            "   │   - 修改时才复制页面内容                                      │",
            "   │                                                               │",
            "   │ 进程间通信 (IPC) 方式:                                        │",
            "   │   - Queue/Pipe - 基于管道的消息传递                          │",
            "   │   - Manager - 共享对象管理器                                  │",
            "   │   - multiprocessing.shared_memory - 共享内存                  │",
            "   │   - Value/Array - 共享基本类型和数组                          │",
            "   └─────────────────────────────────────────────────────────────┘",
            "",
            "3. Asyncio 内存模型",
            "   ┌─────────────────────────────────────────────────────────────┐",
            "   │ 单线程内执行:                                                 │",
            "   │   - 所有协程共享同一栈（但有独立的帧）                       │",
            "   │   - 事件循环和任务队列在同一线程内                            │",
            "   │                                                               │",
            "   │ 无竞争条件（纯协程）:                                         │",
            "   │   - 同一时刻只有一个协程执行                                  │",
            "   │   - await 是唯一的切换点                                      │",
            "   │   - 无需锁机制保护共享状态                                    │",
            "   └─────────────────────────────────────────────────────────────┘",
            "",
            "五、Asyncio 事件循环与 IO 多路复用",
            "────────────────────────────────────────",
            "",
            "1. 事件循环工作流程",
            "",
            "   ┌─────────────────────────────────────────────────────────────────────────┐",
            "   │                                                                           │",
            "   │   ┌──────────┐    ┌──────────────┐    ┌──────────────┐                │",
            "   │   │ 等待就绪 │───▶│  运行任务   │───▶│  回调处理   │                │",
            "   │   │  (select)│    │  (execute)  │    │  (callback)  │                │",
            "   │   └──────────┘    └──────────────┘    └──────────────┘                │",
            "   │        ▲                                      │                         │",
            "   │        │                                      ▼                         │",
            "   │   ┌────────────────────────────────────────────────────┐               │",
            "   │   │              任务队列 (Task Queue)                  │               │",
            "   │   │  ┌─────┬─────┬─────┬─────┬─────┬─────┬─────┐   │               │",
            "   │   │  │Task1│Task2│Task3│Task4│Task5│ ... │ ... │   │               │",
            "   │   │  └─────┴─────┴─────┴─────┴─────┴─────┴─────┘   │               │",
            "   │   └────────────────────────────────────────────────────┘               │",
            "   │                                                                           │",
            "   └─────────────────────────────────────────────────────────────────────────┘",
            "",
            "2. IO 多路复用机制",
            "",
            "   Asyncio 在不同平台使用不同的 IO 多路复用 API:",
            "",
            "   ┌────────────────────────────────────────────────────────────────────────┐",
            "   │ Linux:   epoll - 高效的事件通知机制，支持大规模并发连接                   │",
            "   │ macOS:   kqueue - BSD 系统的事件通知机制                                 │",
            "   │ Windows: IOCP (Input/Output Completion Ports) - Windows 异步 IO 模型   │",
            "   └────────────────────────────────────────────────────────────────────────┘",
            "",
            "3. selectors 模块抽象",
            "",
            "   Python 的 selectors 模块提供了统一的抽象层:",
            "",
            "   DefaultSelector 会自动选择最佳实现:",
            "   - EpollSelector (Linux)",
            "   - KqueueSelector (macOS/BSD)",
            "   - SelectSelector (通用回退)",
            "",
            "4. 阻塞 IO vs 非阻塞 IO",
            "",
            "   阻塞 IO:",
            "   ```",
            "   # 阻塞等待，线程挂起",
            "   data = socket.recv(1024)",
            "   # 直到数据到达才继续执行",
            "   ```",
            "",
            "   非阻塞 IO + 多路复用:",
            "   ```",
            "   # 设置非阻塞",
            "   socket.setblocking(False)",
            "   ",
            "   # 使用 select/epoll 等待就绪",
            "   events = selector.select(timeout=1)",
            "   ",
            "   # 只有就绪的 socket 才会返回",
            "   for key, mask in events:",
            "       data = key.fileobj.recv(1024)",
            "   ```",
            "",
            "5. Asyncio 的 Future 和 Task",
            "",
            "   - Future: 表示一个异步操作的结果",
            "   - Task: Future 的子类，包装协程对象",
            "   - await: 等待 Future/Task 完成",
            "",
            "   当执行 await some_coroutine() 时:",
            "   1. 当前协程挂起，交出控制权",
            "   2. 事件循环继续执行其他就绪任务",
            "   3. 当被等待的协程完成时，挂起的协程恢复执行",
        ]
    
    def _get_recommendations(self) -> List[str]:
        return [
            "",
            "一、快速决策矩阵",
            "────────────────────────────────────────",
            "",
            "┌─────────────────────────────────────────────────────────────────────────┐",
            "│ 场景类型          │ 首选方案        │ 备选方案        │ 理由              │",
            "├─────────────────────────────────────────────────────────────────────────┤",
            "│ CPU密集型         │ Multiprocessing │ -               │ 真正多核并行      │",
            "│ 数据处理          │ ProcessPool     │ -               │ 绕过GIL限制       │",
            "├─────────────────────────────────────────────────────────────────────────┤",
            "│ 中低并发IO        │ Threading       │ Asyncio         │ 代码简单          │",
            "│ (10-100连接)      │ ThreadPool      │                 │ 可用同步库        │",
            "├─────────────────────────────────────────────────────────────────────────┤",
            "│ 高并发IO          │ Asyncio         │ Threading       │ 极低切换开销      │",
            "│ (1000+连接)       │                 │                 │ 支持数万并发       │",
            "├─────────────────────────────────────────────────────────────────────────┤",
            "│ 混合任务          │ Asyncio +       │ Multiprocessing │ 灵活性最高        │",
            "│ (IO为主+CPU)      │ Thread/Process  │ + Threading     │ 按需组合          │",
            "│                   │ Executor        │                 │                   │",
            "└─────────────────────────────────────────────────────────────────────────┘",
            "",
            "二、各方案详细对比",
            "────────────────────────────────────────",
            "",
            "【Threading 分析】",
            "",
            "  ✅ 优点:",
            "    - 代码编写简单直观",
            "    - 可直接使用同步阻塞库",
            "    - 线程间共享内存，通信高效",
            "    - 操作系统级调度，公平性好",
            "",
            "  ❌ 缺点:",
            "    - GIL 限制 CPU 密集型任务并行",
            "    - 线程切换开销中等",
            "    - 需要锁机制保护共享数据",
            "    - 最大线程数受栈大小限制",
            "    - 死锁风险",
            "",
            "  适用场景:",
            "    - IO 密集型 GUI 应用",
            "    - 需要共享状态的任务",
            "    - 已有同步代码库的项目",
            "    - 并发数中等（几十到几百）",
            "",
            "【Multiprocessing 分析】",
            "",
            "  ✅ 优点:",
            "    - 真正的多核并行计算",
            "    - 绕过 GIL 限制",
            "    - 进程隔离，稳定性高",
            "    - 崩溃不影响主进程",
            "",
            "  ❌ 缺点:",
            "    - 进程创建/销毁开销大",
            "    - 进程间通信复杂且开销高",
            "    - 内存占用大（COW 后仍需复制）",
            "    - 序列化开销（pickle）",
            "",
            "  适用场景:",
            "    - 科学计算、数值分析",
            "    - 图像处理、视频编码",
            "    - 数据处理、ETL 任务",
            "    - 需要隔离的任务（如运行用户代码）",
            "",
            "【Asyncio 分析】",
            "",
            "  ✅ 优点:",
            "    - 极低的上下文切换开销",
            "    - 支持极高并发（数万连接）",
            "    - 单线程，无锁竞争",
            "    - 内存占用低",
            "",
            "  ❌ 缺点:",
            "    - 需要异步版本的库",
            "    - CPU 密集型代码会阻塞事件循环",
            "    - 调试困难（调用栈不直观）",
            "    - 异常处理需要特殊处理",
            "    - 生态系统仍在完善中",
            "",
            "  适用场景:",
            "    - Web 服务器（FastAPI, Starlette）",
            "    - 网络爬虫",
            "    - 数据库连接池",
            "    - 微服务间通信",
            "    - 任何需要高并发 IO 的场景",
            "",
            "三、混合模式最佳实践",
            "────────────────────────────────────────",
            "",
            "【模式 1: Asyncio + ThreadPoolExecutor】",
            "",
            "  适用场景:",
            "    - 主要是 IO 密集型",
            "    - 需要调用同步阻塞库（如 requests, psycopg2）",
            "    - 少量 CPU 计算",
            "",
            "  工作方式:",
            "    - 事件循环处理异步 IO",
            "    - 同步阻塞调用提交到线程池",
            "    - 使用 run_in_executor() 包装",
            "",
            "【模式 2: Asyncio + ProcessPoolExecutor】",
            "",
            "  适用场景:",
            "    - IO 密集型为主",
            "    - 夹杂 CPU 密集型任务",
            "    - 需要多核并行",
            "",
            "  工作方式:",
            "    - 事件循环处理网络 IO",
            "    - CPU 任务提交到进程池",
            "    - 避免阻塞事件循环",
            "",
            "【模式 3: Multiprocessing + Threading】",
            "",
            "  适用场景:",
            "    - 整体是 CPU 密集型",
            "    - 每个进程内部有 IO 操作",
            "    - 需要最大化 CPU 利用率",
            "",
            "  工作方式:",
            "    - 主进程分配任务到子进程",
            "    - 每个子进程使用多线程处理 IO",
            "    - 充分利用多核 + IO 重叠",
            "",
            "四、常见陷阱与避坑指南",
            "────────────────────────────────────────",
            "",
            "【Threading 常见陷阱】",
            "",
            "1. 忘记加锁导致数据竞争",
            "   ```",
            "   # 错误示范",
            "   counter = 0",
            "   def worker():",
            "       global counter",
            "       for _ in range(1000):",
            "           counter += 1  # 竞态条件！",
            "   ```",
            "",
            "2. 死锁",
            "   - 多个锁的获取顺序不一致",
            "   - 锁未正确释放（异常时）",
            "   - 使用 RLock 而非 Lock",
            "",
            "3. GIL 误解",
            "   - 认为多线程一定能加速",
            "   - CPU 密集型任务用多线程反而更慢",
            "",
            "【Multiprocessing 常见陷阱】",
            "",
            "1. Pickle 错误",
            "   - lambda 函数无法序列化",
            "   - 局部函数无法序列化",
            "   - 解决: 使用模块级函数",
            "",
            "2. 全局变量不共享",
            "   - 每个进程有独立的地址空间",
            "   - 修改全局变量不会影响其他进程",
            "   - 解决: 使用 Manager 或共享内存",
            "",
            "3. 僵尸进程",
            "   - 子进程结束但未被 join",
            "   - 使用 context manager 或确保 join",
            "",
            "【Asyncio 常见陷阱】",
            "",
            "1. 阻塞事件循环",
            "   ```",
            "   # 错误示范 - 阻塞整个事件循环",
            "   async def bad_task():",
            "       time.sleep(1)  # 阻塞！",
            "   ",
            "   # 正确示范",
            "   async def good_task():",
            "       await asyncio.sleep(1)  # 非阻塞",
            "   ```",
            "",
            "2. 忘记 await",
            "   ```",
            "   # 错误 - 协程对象未执行",
            "   async def main():",
            "       some_coroutine()  # 没有 await！",
            "   ```",
            "",
            "3. 同步库混用",
            "   - 使用 requests 而非 aiohttp",
            "   - 使用 psycopg2 而非 asyncpg",
            "   - 解决: 要么找异步库，要么用 run_in_executor",
            "",
            "五、性能调优建议",
            "────────────────────────────────────────",
            "",
            "【Threading 调优】",
            "",
            "1. 调整线程数量",
            "   - IO 密集型: 可多于 CPU 核心数",
            "   - CPU 密集型: 约等于 CPU 核心数",
            "   - 避免过多线程导致切换开销",
            "",
            "2. 使用线程池",
            "   - ThreadPoolExecutor 复用线程",
            "   - 避免频繁创建/销毁线程",
            "",
            "3. 减少锁竞争",
            "   - 细粒度锁 vs 粗粒度锁",
            "   - 使用 Queue 进行线程间通信",
            "   - 考虑使用 Lock-free 数据结构",
            "",
            "【Multiprocessing 调优】",
            "",
            "1. 进程数量",
            "   - CPU 密集型: 等于 CPU 核心数",
            "   - 混合任务: 略少于 CPU 核心数",
            "",
            "2. 减少 IPC 开销",
            "   - 批量处理，减少通信次数",
            "   - 使用共享内存 (shared_memory)",
            "   - 避免传输大量数据",
            "",
            "3. 使用进程池",
            "   - ProcessPoolExecutor",
            "   - 复用进程，减少创建开销",
            "",
            "【Asyncio 调优】",
            "",
            "1. 使用 uvloop",
            "   - 比默认事件循环快 2-4x",
            "   ```",
            "   import asyncio",
            "   import uvloop",
            "   asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())",
            "   ```",
            "",
            "2. 限制并发数",
            "   - 使用 Semaphore 控制并发",
            "   ```",
            "   semaphore = asyncio.Semaphore(100)",
            "   async def bounded_task():",
            "       async with semaphore:",
            "           await actual_task()",
            "   ```",
            "",
            "3. 批量处理",
            "   - 使用 gather 但限制数量",
            "   - 分批次处理大量任务",
            "",
            "六、监控与调试",
            "────────────────────────────────────────",
            "",
            "【Threading 监控】",
            "",
            "   - threading.enumerate() - 列出所有活跃线程",
            "   - threading.active_count() - 活跃线程数",
            "   - sys._current_frames() - 各线程的栈帧",
            "",
            "【Multiprocessing 监控】",
            "",
            "   - multiprocessing.active_children() - 子进程列表",
            "   - psutil 库 - 详细进程信息",
            "   - 日志记录进程创建/销毁",
            "",
            "【Asyncio 监控】",
            "",
            "   - asyncio.all_tasks() - 所有任务",
            "   - task.get_name() / set_name() - 任务命名",
            "   - 启用 debug 模式:",
            "     ```",
            "     loop = asyncio.get_event_loop()",
            "     loop.set_debug(True)",
            "     ```",
            "",
            "   - 检测慢任务: 开启 debug 后会警告执行超过 100ms 的任务",
        ]
    
    def generate_json_report(self) -> str:
        summary = self.report.get_summary()
        output = {
            "system_info": self.system_info.to_dict(),
            "generated_at": self.report.generated_at,
            "results": summary,
        }
        return json.dumps(output, indent=2, ensure_ascii=False)
    
    def generate_markdown_report(self) -> str:
        lines = []
        lines.append("# Python 并发模型深度对比报告")
        lines.append("")
        lines.append(f"**生成时间**: {self.report.generated_at}")
        lines.append("")
        lines.append("## 系统信息")
        lines.append("")
        lines.append("| 项 | 值 |")
        lines.append("|----|-----|")
        lines.append(f"| Python 版本 | {self.system_info.python_version} |")
        lines.append(f"| CPU 核心数 | {self.system_info.cpu_count} |")
        lines.append(f"| 平台 | {self.system_info.platform} |")
        
        summary = self.report.get_summary()
        by_task_type: Dict[str, List[ModelComparison]] = {}
        
        for key, data in summary.items():
            task_type = data["task_type"]
            comparison = ModelComparison(
                model_name=data["model"],
                total_time=data["total_time"],
                throughput=data["throughput"],
                efficiency=data["efficiency"],
                peak_memory_mb=data["peak_memory_mb"],
                success_rate=data["success_rate"],
                task_type=task_type,
            )
            if task_type not in by_task_type:
                by_task_type[task_type] = []
            by_task_type[task_type].append(comparison)
        
        for task_type, comparisons in by_task_type.items():
            lines.append("")
            lines.append(f"## {self._format_task_type(task_type)}")
            lines.append("")
            lines.append("| 模型 | 执行时间(秒) | 吞吐量(任务/秒) | 效率(x) | 峰值内存(MB) | 成功率 |")
            lines.append("|------|-------------|-----------------|---------|--------------|--------|")
            
            sorted_by_time = sorted(comparisons, key=lambda x: x.total_time)
            for cmp in sorted_by_time:
                lines.append(
                    f"| {cmp.model_name} | {cmp.total_time:.4f} | {cmp.throughput:.2f} | "
                    f"{cmp.efficiency:.2f}x | {cmp.peak_memory_mb:.2f} | {cmp.success_rate:.1%} |"
                )
        
        return "\n".join(lines)
    
    def print_report(self, format: ReportFormat = ReportFormat.CONSOLE):
        if format == ReportFormat.CONSOLE:
            print(self.generate_console_report())
        elif format == ReportFormat.JSON:
            print(self.generate_json_report())
        elif format == ReportFormat.MARKDOWN:
            print(self.generate_markdown_report())
