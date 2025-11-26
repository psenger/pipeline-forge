"""Enhanced task definition with improved state management."""

from typing import Dict, List, Any, Optional, Callable
from dataclasses import dataclass, field
from enum import Enum
import uuid


class TaskStatus(Enum):
    """Task execution status enumeration."""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"
    SKIPPED = "skipped"


class TaskPriority(Enum):
    """Task priority levels."""
    LOW = 1
    NORMAL = 2
    HIGH = 3
    CRITICAL = 4


@dataclass
class TaskConfig:
    """Simplified task configuration."""
    name: str
    plugin_type: str
    parameters: Dict[str, Any] = field(default_factory=dict)
    dependencies: List[str] = field(default_factory=list)
    timeout: Optional[int] = None
    priority: TaskPriority = TaskPriority.NORMAL
    retry_count: int = 3
    allow_failure: bool = False


@dataclass
class TaskExecution:
    """Task execution state and metadata."""
    task_id: str
    status: TaskStatus = TaskStatus.PENDING
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    duration: Optional[float] = None
    attempts: int = 0
    max_attempts: int = 3
    last_error: Optional[str] = None
    result: Any = None
    metrics: Dict[str, Any] = field(default_factory=dict)


class Task:
    """Enhanced task with simplified state management."""
    
    def __init__(self, task_config: TaskConfig):
        self.id = str(uuid.uuid4())
        self.config = task_config
        self.execution = TaskExecution(task_id=self.id, max_attempts=task_config.retry_count)
        
        # Validation
        self._validate_config()
    
    def _validate_config(self):
        """Validate task configuration."""
        if not self.config.name:
            raise ValueError("Task name cannot be empty")
        
        if not self.config.plugin_type:
            raise ValueError("Task plugin_type cannot be empty")
        
        if self.config.retry_count < 0:
            raise ValueError("Retry count cannot be negative")
    
    def can_execute(self, completed_tasks: set) -> bool:
        """Check if task dependencies are satisfied."""
        return all(dep in completed_tasks for dep in self.config.dependencies)
    
    def should_retry(self) -> bool:
        """Determine if task should be retried."""
        return (
            self.execution.status == TaskStatus.FAILED and
            self.execution.attempts < self.execution.max_attempts and
            not self.config.allow_failure
        )
    
    def start_execution(self):
        """Mark task as started."""
        import time
        self.execution.status = TaskStatus.RUNNING
        self.execution.start_time = time.time()
        self.execution.attempts += 1
    
    def complete_execution(self, result: Any = None, metrics: Dict[str, Any] = None):
        """Mark task as completed successfully."""
        import time
        self.execution.status = TaskStatus.COMPLETED
        self.execution.end_time = time.time()
        if self.execution.start_time:
            self.execution.duration = self.execution.end_time - self.execution.start_time
        self.execution.result = result
        if metrics:
            self.execution.metrics.update(metrics)
    
    def fail_execution(self, error: str, metrics: Dict[str, Any] = None):
        """Mark task as failed."""
        import time
        self.execution.status = TaskStatus.FAILED
        self.execution.end_time = time.time()
        if self.execution.start_time:
            self.execution.duration = self.execution.end_time - self.execution.start_time
        self.execution.last_error = error
        if metrics:
            self.execution.metrics.update(metrics)
    
    def get_summary(self) -> Dict[str, Any]:
        """Get task execution summary."""
        return {
            'id': self.id,
            'name': self.config.name,
            'plugin_type': self.config.plugin_type,
            'status': self.execution.status.value,
            'priority': self.config.priority.value,
            'duration': self.execution.duration,
            'attempts': self.execution.attempts,
            'dependencies': self.config.dependencies,
            'has_result': self.execution.result is not None,
            'last_error': self.execution.last_error
        }
    
    def __str__(self) -> str:
        return f"Task(name='{self.config.name}', status={self.execution.status.value})"
    
    def __repr__(self) -> str:
        return self.__str__()


class TaskBuilder:
    """Builder pattern for creating tasks with validation."""
    
    def __init__(self):
        self._config = TaskConfig(name="", plugin_type="")
    
    def name(self, name: str) -> 'TaskBuilder':
        self._config.name = name
        return self
    
    def plugin_type(self, plugin_type: str) -> 'TaskBuilder':
        self._config.plugin_type = plugin_type
        return self
    
    def parameters(self, **kwargs) -> 'TaskBuilder':
        self._config.parameters.update(kwargs)
        return self
    
    def dependencies(self, *deps: str) -> 'TaskBuilder':
        self._config.dependencies.extend(deps)
        return self
    
    def timeout(self, seconds: int) -> 'TaskBuilder':
        self._config.timeout = seconds
        return self
    
    def priority(self, priority: TaskPriority) -> 'TaskBuilder':
        self._config.priority = priority
        return self
    
    def retry_count(self, count: int) -> 'TaskBuilder':
        self._config.retry_count = count
        return self
    
    def allow_failure(self, allow: bool = True) -> 'TaskBuilder':
        self._config.allow_failure = allow
        return self
    
    def build(self) -> Task:
        """Build and validate the task."""
        return Task(self._config)
