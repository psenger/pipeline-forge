"""Core task execution module with state management."""

import logging
import time
from enum import Enum
from typing import Any, Dict, Optional, Callable
from datetime import datetime


class TaskStatus(Enum):
    """Task execution status enumeration."""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"
    CANCELLED = "cancelled"


class TaskExecutionError(Exception):
    """Custom exception for task execution failures."""
    def __init__(self, message: str, task_id: str, exit_code: Optional[int] = None):
        super().__init__(message)
        self.task_id = task_id
        self.exit_code = exit_code
        self.timestamp = datetime.now()


class Task:
    """Represents a single task in a pipeline with execution state management."""
    
    def __init__(self, task_id: str, command: str, config: Dict[str, Any]):
        self.id = task_id
        self.command = command
        self.config = config
        self.dependencies = config.get('depends_on', [])
        self.timeout = config.get('timeout', 300)
        self.max_retries = config.get('max_retries', 3)
        
        # State management
        self._status = TaskStatus.PENDING
        self._start_time: Optional[datetime] = None
        self._end_time: Optional[datetime] = None
        self._retry_count = 0
        self._error: Optional[Exception] = None
        self._result: Optional[Any] = None
        
        # Thread safety
        self._lock = threading.Lock()
        
        self.logger = logging.getLogger(f"task.{self.id}")
    
    @property
    def status(self) -> TaskStatus:
        """Get current task status thread-safely."""
        with self._lock:
            return self._status
    
    def _set_status(self, status: TaskStatus) -> None:
        """Set task status thread-safely with logging."""
        with self._lock:
            old_status = self._status
            self._status = status
            self.logger.info(f"Status changed: {old_status.value} -> {status.value}")
    
    @property
    def duration(self) -> Optional[float]:
        """Get task execution duration in seconds."""
        if not self._start_time:
            return None
        end_time = self._end_time or datetime.now()
        return (end_time - self._start_time).total_seconds()
    
    @property
    def is_ready(self) -> bool:
        """Check if task is ready for execution."""
        return self.status == TaskStatus.PENDING
    
    @property
    def is_complete(self) -> bool:
        """Check if task has completed successfully."""
        return self.status == TaskStatus.COMPLETED
    
    @property
    def has_failed(self) -> bool:
        """Check if task has failed permanently."""
        return self.status == TaskStatus.FAILED
    
    def can_retry(self) -> bool:
        """Check if task can be retried."""
        return (
            self.status in [TaskStatus.FAILED, TaskStatus.RETRYING] and
            self._retry_count < self.max_retries
        )
    
    def execute(self, executor_func: Callable[[str, Dict], Any]) -> Any:
        """Execute the task with proper state management and error handling."""
        if self.status != TaskStatus.PENDING:
            raise TaskExecutionError(
                f"Task {self.id} cannot be executed in {self.status.value} state",
                self.id
            )
        
        self._set_status(TaskStatus.RUNNING)
        self._start_time = datetime.now()
        
        try:
            self.logger.info(f"Starting execution: {self.command}")
            result = executor_func(self.command, self.config)
            
            # Validate result if validator is provided
            if 'result_validator' in self.config:
                validator = self.config['result_validator']
                if not validator(result):
                    raise TaskExecutionError(
                        f"Task {self.id} result validation failed",
                        self.id
                    )
            
            self._result = result
            self._end_time = datetime.now()
            self._set_status(TaskStatus.COMPLETED)
            
            self.logger.info(f"Completed successfully in {self.duration:.2f}s")
            return result
            
        except Exception as e:
            self._error = e
            self._end_time = datetime.now()
            
            if self.can_retry():
                self._retry_count += 1
                self._set_status(TaskStatus.RETRYING)
                self.logger.warning(
                    f"Execution failed (attempt {self._retry_count}/{self.max_retries}): {e}"
                )
                raise TaskExecutionError(
                    f"Task {self.id} failed, will retry", 
                    self.id
                ) from e
            else:
                self._set_status(TaskStatus.FAILED)
                self.logger.error(f"Execution failed permanently: {e}")
                raise TaskExecutionError(
                    f"Task {self.id} failed after {self._retry_count} retries",
                    self.id
                ) from e
    
    def retry(self, executor_func: Callable[[str, Dict], Any]) -> Any:
        """Retry task execution with proper state management."""
        if not self.can_retry():
            raise TaskExecutionError(
                f"Task {self.id} cannot be retried",
                self.id
            )
        
        # Reset state for retry
        self._set_status(TaskStatus.PENDING)
        self._start_time = None
        self._end_time = None
        self._error = None
        self._result = None
        
        return self.execute(executor_func)
    
    def cancel(self) -> None:
        """Cancel task execution."""
        if self.status in [TaskStatus.PENDING, TaskStatus.RUNNING, TaskStatus.RETRYING]:
            self._set_status(TaskStatus.CANCELLED)
            self._end_time = datetime.now()
            self.logger.info("Task cancelled")
    
    def get_metrics(self) -> Dict[str, Any]:
        """Get task execution metrics."""
        return {
            'id': self.id,
            'status': self.status.value,
            'duration': self.duration,
            'retry_count': self._retry_count,
            'start_time': self._start_time.isoformat() if self._start_time else None,
            'end_time': self._end_time.isoformat() if self._end_time else None,
            'error': str(self._error) if self._error else None,
            'command': self.command
        }
    
    def __str__(self) -> str:
        return f"Task({self.id}, {self.status.value})"
    
    def __repr__(self) -> str:
        return f"Task(id='{self.id}', status='{self.status.value}', command='{self.command}')"


# Import threading after class definitions to avoid circular imports
import threading