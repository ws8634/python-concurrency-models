"""
Web 服务工程化模板

包含两种实现:
1. AsyncWebServerTemplate - 基于 Asyncio 的高性能 Web 服务模板
2. ThreadedWebServerTemplate - 基于 Threading 的传统 Web 服务模板
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional
import asyncio
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import parse_qs, urlparse


@dataclass
class Request:
    method: str
    path: str
    headers: Dict[str, str] = field(default_factory=dict)
    query_params: Dict[str, List[str]] = field(default_factory=dict)
    body: bytes = b""
    timestamp: datetime = field(default_factory=datetime.now)


@dataclass
class Response:
    status: int = 200
    headers: Dict[str, str] = field(default_factory=dict)
    body: bytes = b""
    
    @classmethod
    def json(cls, data: Any, status: int = 200) -> "Response":
        return cls(
            status=status,
            headers={"Content-Type": "application/json"},
            body=json.dumps(data, ensure_ascii=False).encode("utf-8"),
        )
    
    @classmethod
    def text(cls, text: str, status: int = 200) -> "Response":
        return cls(
            status=status,
            headers={"Content-Type": "text/plain; charset=utf-8"},
            body=text.encode("utf-8"),
        )
    
    @classmethod
    def error(cls, message: str, status: int = 500) -> "Response":
        return cls.json({"error": message}, status=status)


class BaseWebServerTemplate(ABC):
    def __init__(self, host: str = "localhost", port: int = 8080):
        self.host = host
        self.port = port
        self._routes: Dict[str, Callable] = {}
        self._middlewares: List[Callable] = []
    
    def route(self, path: str) -> Callable:
        def decorator(handler: Callable) -> Callable:
            self._routes[path] = handler
            return handler
        return decorator
    
    def add_middleware(self, middleware: Callable):
        self._middlewares.append(middleware)
    
    @abstractmethod
    async def start(self):
        pass
    
    @abstractmethod
    def stop(self):
        pass


class AsyncWebServerTemplate(BaseWebServerTemplate):
    """
    基于 Asyncio 的高性能 Web 服务模板
    
    适用场景:
    - 高并发 IO 密集型 Web 服务
    - API 网关
    - 微服务间通信
    
    特性:
    - 原生异步支持
    - 极低的上下文切换开销
    - 支持数万并发连接
    """
    
    def __init__(self, host: str = "localhost", port: int = 8080):
        super().__init__(host, port)
        self._server: Optional[asyncio.AbstractServer] = None
        self._running = False
    
    async def _handle_request(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ):
        try:
            request_line = await reader.readline()
            if not request_line:
                return
            
            parts = request_line.decode().strip().split()
            if len(parts) < 3:
                return
            
            method, path, _ = parts
            
            headers = {}
            while True:
                line = await reader.readline()
                if line == b"\r\n" or line == b"":
                    break
                header_line = line.decode().strip()
                if ":" in header_line:
                    key, value = header_line.split(":", 1)
                    headers[key.strip()] = value.strip()
            
            parsed_url = urlparse(path)
            query_params = parse_qs(parsed_url.query)
            
            content_length = int(headers.get("Content-Length", 0))
            body = await reader.read(content_length) if content_length > 0 else b""
            
            request = Request(
                method=method,
                path=parsed_url.path,
                headers=headers,
                query_params=query_params,
                body=body,
            )
            
            for middleware in self._middlewares:
                request = await middleware(request) if asyncio.iscoroutinefunction(middleware) else middleware(request)
            
            handler = self._routes.get(request.path)
            if handler:
                if asyncio.iscoroutinefunction(handler):
                    response = await handler(request)
                else:
                    response = handler(request)
            else:
                response = Response.error("Not Found", 404)
            
            status_text = {
                200: "OK",
                201: "Created",
                400: "Bad Request",
                404: "Not Found",
                500: "Internal Server Error",
            }.get(response.status, "Unknown")
            
            response_lines = [
                f"HTTP/1.1 {response.status} {status_text}",
            ]
            
            response.headers.setdefault("Content-Length", str(len(response.body)))
            response.headers.setdefault("Connection", "close")
            
            for key, value in response.headers.items():
                response_lines.append(f"{key}: {value}")
            
            response_lines.append("")
            response_lines.append("")
            
            writer.write("\r\n".join(response_lines).encode())
            writer.write(response.body)
            await writer.drain()
        
        except Exception as e:
            print(f"Error handling request: {e}")
        finally:
            writer.close()
            await writer.wait_closed()
    
    async def start(self):
        self._running = True
        self._server = await asyncio.start_server(
            self._handle_request,
            self.host,
            self.port,
        )
        print(f"Async Web Server running on http://{self.host}:{self.port}")
        
        async with self._server:
            await self._server.serve_forever()
    
    def stop(self):
        self._running = False
        if self._server:
            self._server.close()


class ThreadedWebServerTemplate(BaseWebServerTemplate):
    """
    基于 Threading 的传统 Web 服务模板
    
    适用场景:
    - 中低并发 Web 服务
    - 需要使用同步阻塞库
    - 简单的内部服务
    
    特性:
    - 代码简单直观
    - 可直接使用同步库
    - 线程池管理连接
    """
    
    def __init__(self, host: str = "localhost", port: int = 8080, max_workers: int = 10):
        super().__init__(host, port)
        self.max_workers = max_workers
        self._executor: Optional[ThreadPoolExecutor] = None
        self._http_server: Optional[HTTPServer] = None
        self._running = False
    
    def _create_request_handler(self):
        routes = self._routes
        middlewares = self._middlewares
        
        class RequestHandler(BaseHTTPRequestHandler):
            def do_GET(self):
                self._handle_request("GET")
            
            def do_POST(self):
                self._handle_request("POST")
            
            def do_PUT(self):
                self._handle_request("PUT")
            
            def do_DELETE(self):
                self._handle_request("DELETE")
            
            def _handle_request(self, method: str):
                try:
                    parsed_url = urlparse(self.path)
                    query_params = parse_qs(parsed_url.query)
                    
                    headers = dict(self.headers)
                    
                    content_length = int(self.headers.get("Content-Length", 0))
                    body = self.rfile.read(content_length) if content_length > 0 else b""
                    
                    request = Request(
                        method=method,
                        path=parsed_url.path,
                        headers=headers,
                        query_params=query_params,
                        body=body,
                    )
                    
                    for middleware in middlewares:
                        request = middleware(request)
                    
                    handler = routes.get(request.path)
                    if handler:
                        response = handler(request)
                    else:
                        response = Response.error("Not Found", 404)
                    
                    self.send_response(response.status)
                    for key, value in response.headers.items():
                        self.send_header(key, value)
                    self.end_headers()
                    self.wfile.write(response.body)
                
                except Exception as e:
                    self.send_response(500)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(json.dumps({"error": str(e)}).encode())
            
            def log_message(self, format, *args):
                pass
        
        return RequestHandler
    
    def start(self):
        self._running = True
        self._executor = ThreadPoolExecutor(max_workers=self.max_workers)
        
        handler_class = self._create_request_handler()
        self._http_server = HTTPServer((self.host, self.port), handler_class)
        
        print(f"Threaded Web Server running on http://{self.host}:{self.port}")
        print(f"  Max workers: {self.max_workers}")
        
        def serve_forever():
            while self._running:
                self._http_server.handle_request()
        
        self._executor.submit(serve_forever)
    
    def stop(self):
        self._running = False
        if self._http_server:
            self._http_server.shutdown()
        if self._executor:
            self._executor.shutdown(wait=False)


async def run_async_web_server_demo():
    """演示 AsyncWebServerTemplate 的使用"""
    server = AsyncWebServerTemplate(host="localhost", port=8080)
    
    @server.route("/")
    async def index(request: Request) -> Response:
        return Response.json({
            "message": "Hello from Async Web Server",
            "timestamp": datetime.now().isoformat(),
        })
    
    @server.route("/api/data")
    async def get_data(request: Request) -> Response:
        await asyncio.sleep(0.01)
        return Response.json({
            "data": [1, 2, 3, 4, 5],
            "query": request.query_params,
        })
    
    @server.route("/api/heavy")
    async def heavy_task(request: Request) -> Response:
        loop = asyncio.get_running_loop()
        
        def cpu_task():
            count = 0
            for i in range(1_000_000):
                count += i
            return count
        
        result = await loop.run_in_executor(None, cpu_task)
        return Response.json({"result": result})
    
    print("Starting async web server demo (press Ctrl+C to stop)")
    try:
        await server.start()
    except KeyboardInterrupt:
        print("\nStopping server...")
        server.stop()


def run_threaded_web_server_demo():
    """演示 ThreadedWebServerTemplate 的使用"""
    import time
    
    server = ThreadedWebServerTemplate(host="localhost", port=8081, max_workers=20)
    
    @server.route("/")
    def index(request: Request) -> Response:
        return Response.json({
            "message": "Hello from Threaded Web Server",
            "timestamp": datetime.now().isoformat(),
        })
    
    @server.route("/api/slow")
    def slow_api(request: Request) -> Response:
        time.sleep(0.1)
        return Response.json({"status": "completed"})
    
    server.start()
    
    print("Threaded web server demo running on port 8081")
    print("Press Enter to stop...")
    input()
    
    server.stop()


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "threaded":
        run_threaded_web_server_demo()
    else:
        asyncio.run(run_async_web_server_demo())
