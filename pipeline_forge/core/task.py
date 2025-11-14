"""Task execution and management functionality."""

import time
import logging
from typing import Dict, Any, Optional, Callable
from dataclasses import dataclass, field
from enum import Enum

from .retry import RetryConfig, exponential_backoff_retry
from .circuit_breaker import CircuitBreaker, CircuitBreakerConfig


class TaskStatus(Enum):
    """Task execution status."""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"
    CIRCUIT_OPEN = "circuit_open"


@dataclass
class TaskMetrics:
    """Task execution metrics."""
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    execution_time: Optional[float] = None
    retry_count: int = 0
    memory_usage: Optional[float] = None
    cpu_usage: Optional[float] = None

    @property
    def duration(self) -> Optional[float]:
        """Calculate task duration."""
        if self.start_time and self.end_time:
            return self.end_time - self.start_time
        return None


@dataclass
class Task:
    """Represents a single task in the pipeline."""
    id: str
    name: str
    command: str
    dependencies: list = field(default_factory=list)
    retry_config: RetryConfig = field(default_factory=RetryConfig)
    circuit_breaker_config: CircuitBreakerConfig = field(default_factory=CircuitBreakerConfig)
    timeout: float = 300.0
    environment: Dict[str, str] = field(default_factory=dict)
    working_directory: Optional[str] = None
    
    # Runtime state
    status: TaskStatus = TaskStatus.PENDING
    metrics: TaskMetrics = field(default_factory=TaskMetrics)
    error_message: Optional[str] = None
    output: Optional[str] = None
    
    # Internal components
    _circuit_breaker: Optional[CircuitBreaker] = field(default=None, init=False)
    _logger: logging.Logger = field(init=False)

    def __post_init__(self):
        """Initialize task after creation."""
        self._logger = logging.getLogger(f"task.{self.id}")
        self._circuit_breaker = CircuitBreaker(self.circuit_breaker_config)

    def execute(self, executor_func: Callable[[str, Dict[str, Any]], str]) -> bool:
        """Execute the task with retry and circuit breaker protection."""
        self._logger.info(f"Starting task execution: {self.name}")
        self.status = TaskStatus.RUNNING
        self.metrics.start_time = time.time()

        try:
            # Execute with circuit breaker and retry protection
            result = exponential_backoff_retry(
                self._execute_with_circuit_breaker,
                config=self.retry_config,
                executor_func=executor_func
            )
            
            self.output = result
            self.status = TaskStatus.COMPLETED
            self._logger.info(f"Task completed successfully: {self.name}")
            return True

        except Exception as e:
            self.status = TaskStatus.FAILED
            self.error_message = str(e)
            self._logger.error(f"Task failed: {self.name} - {e}")
            return False
        
        finally:
            self.metrics.end_time = time.time()
            if self.metrics.start_time:
                self.metrics.execution_time = self.metrics.end_time - self.metrics.start_time

    def _execute_with_circuit_breaker(self, executor_func: Callable[[str, Dict[str, Any]], str]) -> str:
        """Execute task with circuit breaker protection."""
        execution_context = {
            'command': self.command,
            'environment': self.environment,
            'working_directory': self.working_directory,
            'timeout': self.timeout
        }

        try:
            return self._circuit_breaker.call(executor_func, self.command, execution_context)
        except Exception as e:
            if "Circuit breaker is open" in str(e):
                self.status = TaskStatus.CIRCUIT_OPEN
            raise

    def reset(self):
        """Reset task to initial state."""
        self.status = TaskStatus.PENDING
        self.metrics = TaskMetrics()
        self.error_message = None
        self.output = None
        if self._circuit_breaker:
            self._circuit_breaker.reset()

    def get_circuit_breaker_stats(self) -> Dict[str, Any]:
        """Get circuit breaker statistics."""
        if self._circuit_breaker:
            return self._circuit_breaker.get_stats()
        return {}

    def is_ready_to_execute(self, completed_tasks: set) -> bool:
        """Check if task is ready to execute based on dependencies."""
        if self.status != TaskStatus.PENDING:
            return False
        
        # Check if all dependencies are completed
        for dep_id in self.dependencies:
            if dep_id not in completed_tasks:
                return False
        
        return True

    def to_dict(self) -> Dict[str, Any]:
        """Convert task to dictionary representation."""
        return {
            'id': self.id,
            'name': self.name,
            'command': self.command,
            'dependencies': self.dependencies,
            'status': self.status.value,
            'metrics': {
                'duration': self.metrics.duration,
                'retry_count': self.metrics.retry_count,
                'memory_usage': self.metrics.memory_usage,
                'cpu_usage': self.metrics.cpu_usage
            },
            'error_message': self.error_message,
            'circuit_breaker': self.get_circuit_breaker_stats()
        }
