import asyncio
import time
from typing import Dict, Any, List, Optional, Callable
from enum import Enum
from dataclasses import dataclass, field
from pipeline_forge.core.retry import RetryManager, RetryConfig, CircuitBreakerConfig


class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"
    SKIPPED = "skipped"


class TaskPriority(Enum):
    LOW = 1
    NORMAL = 2
    HIGH = 3
    CRITICAL = 4


@dataclass
class TaskMetrics:
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    execution_time: float = 0.0
    retry_count: int = 0
    memory_usage: float = 0.0
    cpu_usage: float = 0.0
    
    @property
    def duration(self) -> float:
        if self.start_time and self.end_time:
            return self.end_time - self.start_time
        return 0.0


@dataclass 
class TaskConfig:
    timeout: Optional[float] = None
    retry_config: Optional[RetryConfig] = None
    circuit_config: Optional[CircuitBreakerConfig] = None
    priority: TaskPriority = TaskPriority.NORMAL
    tags: List[str] = field(default_factory=list)
    environment: Dict[str, Any] = field(default_factory=dict)


class Task:
    def __init__(self, 
                 task_id: str, 
                 name: str, 
                 command: str,
                 config: Optional[TaskConfig] = None,
                 dependencies: Optional[List[str]] = None):
        self.task_id = task_id
        self.name = name
        self.command = command
        self.config = config or TaskConfig()
        self.dependencies = dependencies or []
        self.status = TaskStatus.PENDING
        self.result = None
        self.error = None
        self.metrics = TaskMetrics()
        self.retry_manager = RetryManager(
            retry_config=self.config.retry_config,
            circuit_config=self.config.circuit_config
        )
        self._execution_context = {}
    
    async def execute(self, context: Dict[str, Any] = None) -> Any:
        """Execute the task with retry logic and metrics collection"""
        self._execution_context = context or {}
        self.metrics.start_time = time.time()
        
        try:
            self.status = TaskStatus.RUNNING
            
            # Execute with retry logic
            self.result = await self.retry_manager.execute_with_retry(
                self._run_task
            )
            
            self.status = TaskStatus.COMPLETED
            self.metrics.end_time = time.time()
            return self.result
            
        except Exception as e:
            self.status = TaskStatus.FAILED
            self.error = str(e)
            self.metrics.end_time = time.time()
            raise e
    
    async def _run_task(self) -> Any:
        """Internal method to run the actual task logic"""
        # This is a placeholder - in real implementation, this would:
        # 1. Parse and execute the command
        # 2. Handle different task types (shell, python, etc.)
        # 3. Apply environment variables
        # 4. Handle timeouts
        
        # Simulate task execution
        if self.config.timeout:
            try:
                await asyncio.wait_for(
                    self._execute_command(), 
                    timeout=self.config.timeout
                )
            except asyncio.TimeoutError:
                raise Exception(f"Task {self.task_id} timed out after {self.config.timeout} seconds")
        else:
            await self._execute_command()
        
        return {"task_id": self.task_id, "status": "success"}
    
    async def _execute_command(self):
        """Execute the actual command - placeholder for now"""
        # Simulate some work
        await asyncio.sleep(0.1)
        
        # Simulate occasional failures for testing retry logic
        import random
        if random.random() < 0.1:  # 10% failure rate for testing
            raise Exception(f"Simulated failure in task {self.task_id}")
    
    def can_run(self, completed_tasks: set) -> bool:
        """Check if task dependencies are satisfied"""
        return all(dep_id in completed_tasks for dep_id in self.dependencies)
    
    def get_status_info(self) -> Dict[str, Any]:
        """Get comprehensive task status information"""
        return {
            "task_id": self.task_id,
            "name": self.name,
            "status": self.status.value,
            "dependencies": self.dependencies,
            "priority": self.config.priority.value,
            "tags": self.config.tags,
            "metrics": {
                "duration": self.metrics.duration,
                "retry_count": self.metrics.retry_count,
                "start_time": self.metrics.start_time,
                "end_time": self.metrics.end_time
            },
            "retry_status": self.retry_manager.get_status(),
            "error": self.error
        }
    
    def __repr__(self) -> str:
        return f"Task(id={self.task_id}, name={self.name}, status={self.status.value})"
