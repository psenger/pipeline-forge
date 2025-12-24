import asyncio
import time
import logging
from typing import Any, Dict, List, Optional, Callable
from enum import Enum
from dataclasses import dataclass, field
from concurrent.futures import ThreadPoolExecutor

logger = logging.getLogger(__name__)

class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"
    CANCELLED = "cancelled"
    SKIPPED = "skipped"


# Alias for backwards compatibility
TaskState = TaskStatus

@dataclass
class TaskMetrics:
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    duration: Optional[float] = None
    retry_count: int = 0
    memory_usage: Optional[float] = None
    cpu_usage: Optional[float] = None
    
    @property
    def execution_time(self) -> Optional[float]:
        if self.start_time and self.end_time:
            return self.end_time - self.start_time
        return None

@dataclass
class TaskResult:
    success: bool
    data: Any = None
    error: Optional[Exception] = None
    metrics: TaskMetrics = field(default_factory=TaskMetrics)
    metadata: Dict[str, Any] = field(default_factory=dict)

class Task:
    def __init__(
        self,
        name: str,
        func: Optional[Callable] = None,
        dependencies: Optional[List[str]] = None,
        config: Optional[Dict[str, Any]] = None,
        retry_config: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None,
        priority: int = 0,
        command: Optional[str] = None
    ):
        self.name = name
        self.command = command
        self.dependencies = dependencies or []
        self.config = config or {}
        self.retry_config = retry_config or {}
        self.timeout = timeout
        self.priority = priority

        # If command is provided but no func, create a shell executor
        if command and not func:
            self.func = self._create_command_executor(command)
        else:
            self.func = func

        self._status = TaskStatus.PENDING
        self._result: Optional[TaskResult] = None
        self._metrics = TaskMetrics()
        self._event = asyncio.Event()
        self._lock = asyncio.Lock()
        self._cancelled = False

    def _create_command_executor(self, command: str) -> Callable:
        """Create an async function that executes a shell command."""
        async def execute_command(**kwargs):
            process = await asyncio.create_subprocess_shell(
                command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            stdout, stderr = await process.communicate()
            if stdout:
                print(stdout.decode().strip())
            if process.returncode != 0:
                raise RuntimeError(f"Command failed: {stderr.decode().strip()}")
            return stdout.decode() if stdout else ""
        return execute_command

    @property
    def status(self) -> TaskStatus:
        return self._status
    
    @property
    def result(self) -> Optional[TaskResult]:
        return self._result
    
    @property
    def metrics(self) -> TaskMetrics:
        return self._metrics
    
    @property
    def is_ready(self) -> bool:
        """Check if task is ready to execute (dependencies met)"""
        return self._status == TaskStatus.PENDING
    
    @property
    def is_finished(self) -> bool:
        """Check if task has finished execution (success or failure)"""
        return self._status in [TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED]
    
    async def wait_for_completion(self, timeout: Optional[float] = None) -> bool:
        """Wait for task completion with optional timeout"""
        try:
            await asyncio.wait_for(self._event.wait(), timeout=timeout)
            return self.is_finished
        except asyncio.TimeoutError:
            return False
    
    async def execute(self, context: Optional[Dict[str, Any]] = None) -> TaskResult:
        """Execute the task with improved error handling and metrics collection"""
        async with self._lock:
            if self._status != TaskStatus.PENDING:
                if self._result:
                    return self._result
                raise RuntimeError(f"Task {self.name} cannot be executed in status {self._status}")
            
            self._status = TaskStatus.RUNNING
            self._metrics.start_time = time.time()
        
        try:
            logger.info(f"Starting execution of task: {self.name}")
            
            # Execute with timeout if specified
            if self.timeout:
                result_data = await asyncio.wait_for(
                    self._execute_with_context(context),
                    timeout=self.timeout
                )
            else:
                result_data = await self._execute_with_context(context)
            
            # Task completed successfully
            self._metrics.end_time = time.time()
            self._metrics.duration = self._metrics.end_time - self._metrics.start_time
            
            self._result = TaskResult(
                success=True,
                data=result_data,
                metrics=self._metrics,
                metadata={
                    'execution_node': context.get('node_id') if context else None,
                    'pipeline_id': context.get('pipeline_id') if context else None
                }
            )
            
            async with self._lock:
                self._status = TaskStatus.COMPLETED
            
            logger.info(f"Task {self.name} completed successfully in {self._metrics.duration:.2f}s")
            
        except asyncio.CancelledError:
            await self._handle_cancellation()
            raise
        except asyncio.TimeoutError:
            await self._handle_timeout()
        except Exception as e:
            await self._handle_error(e)
        finally:
            self._event.set()
        
        return self._result
    
    async def _execute_with_context(self, context: Optional[Dict[str, Any]]) -> Any:
        """Execute the task function with context"""
        if asyncio.iscoroutinefunction(self.func):
            if context:
                return await self.func(**self.config, context=context)
            else:
                return await self.func(**self.config)
        else:
            # Run synchronous function in thread pool
            loop = asyncio.get_event_loop()
            with ThreadPoolExecutor(max_workers=1) as executor:
                if context:
                    return await loop.run_in_executor(
                        executor, lambda: self.func(**self.config, context=context)
                    )
                else:
                    return await loop.run_in_executor(
                        executor, lambda: self.func(**self.config)
                    )
    
    async def _handle_error(self, error: Exception):
        """Handle task execution error"""
        self._metrics.end_time = time.time()
        if self._metrics.start_time:
            self._metrics.duration = self._metrics.end_time - self._metrics.start_time
        
        self._result = TaskResult(
            success=False,
            error=error,
            metrics=self._metrics
        )
        
        async with self._lock:
            self._status = TaskStatus.FAILED
        
        logger.error(f"Task {self.name} failed: {str(error)}")
    
    async def _handle_timeout(self):
        """Handle task timeout"""
        error = TimeoutError(f"Task {self.name} timed out after {self.timeout}s")
        await self._handle_error(error)
    
    async def _handle_cancellation(self):
        """Handle task cancellation"""
        self._metrics.end_time = time.time()
        if self._metrics.start_time:
            self._metrics.duration = self._metrics.end_time - self._metrics.start_time
        
        self._result = TaskResult(
            success=False,
            error=asyncio.CancelledError(f"Task {self.name} was cancelled"),
            metrics=self._metrics
        )
        
        async with self._lock:
            self._status = TaskStatus.CANCELLED
            self._cancelled = True
        
        logger.warning(f"Task {self.name} was cancelled")
    
    async def cancel(self):
        """Cancel the task if it's running"""
        async with self._lock:
            if self._status == TaskStatus.RUNNING:
                self._cancelled = True
                logger.info(f"Cancelling task: {self.name}")
    
    async def retry(self) -> bool:
        """Prepare task for retry"""
        async with self._lock:
            if self._status == TaskStatus.FAILED and self._metrics.retry_count < self.retry_config.get('max_retries', 3):
                self._status = TaskStatus.RETRYING
                self._metrics.retry_count += 1
                self._result = None
                self._event.clear()
                
                # Reset for retry
                await asyncio.sleep(0.1)  # Brief pause
                self._status = TaskStatus.PENDING
                
                logger.info(f"Task {self.name} prepared for retry #{self._metrics.retry_count}")
                return True
        return False
    
    def __str__(self) -> str:
        return f"Task(name={self.name}, status={self.status.value}, dependencies={self.dependencies})"
    
    def __repr__(self) -> str:
        return self.__str__()