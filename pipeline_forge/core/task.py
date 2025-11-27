import time
import threading
import psutil
import os
from typing import Any, Dict, List, Optional, Callable
from dataclasses import dataclass
from enum import Enum
import weakref

class TaskStatus(Enum):
    """Task execution status."""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"
    CANCELLED = "cancelled"

@dataclass
class TaskResult:
    """Task execution result."""
    task_id: str
    status: TaskStatus
    output: Any
    error: Optional[str]
    duration: float
    memory_usage: float
    cpu_usage: float
    timestamp: float

class Task:
    """Represents a single task in the pipeline."""
    
    def __init__(self, task_id: str, name: str, command: str, 
                 dependencies: Optional[List[str]] = None,
                 config: Optional[Dict[str, Any]] = None,
                 timeout: Optional[int] = None):
        self.task_id = task_id
        self.name = name
        self.command = command
        self.dependencies = dependencies or []
        self.config = config or {}
        self.timeout = timeout
        self.status = TaskStatus.PENDING
        self.result: Optional[TaskResult] = None
        self.start_time: Optional[float] = None
        self.end_time: Optional[float] = None
        self._lock = threading.Lock()
        self._process = None
        self._memory_tracker = None
        self._metrics_collector_ref = None
        self.retry_count = 0
        self.max_retries = config.get('max_retries', 3)
    
    def set_metrics_collector(self, metrics_collector):
        """Set metrics collector using weak reference to prevent memory leaks."""
        if metrics_collector:
            self._metrics_collector_ref = weakref.ref(metrics_collector)
            # Register this task with the collector
            metrics_collector.register_active_task(self)
    
    def _get_metrics_collector(self):
        """Get metrics collector if still available."""
        if self._metrics_collector_ref:
            return self._metrics_collector_ref()
        return None
    
    def _start_memory_tracking(self):
        """Start tracking memory usage."""
        try:
            self._process = psutil.Process(os.getpid())
            return self._process.memory_info().rss / (1024 * 1024)  # MB
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            return 0.0
    
    def _get_current_memory(self):
        """Get current memory usage."""
        try:
            if self._process and self._process.is_running():
                return self._process.memory_info().rss / (1024 * 1024)  # MB
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
        return 0.0
    
    def _get_cpu_usage(self):
        """Get CPU usage percentage."""
        try:
            if self._process and self._process.is_running():
                return self._process.cpu_percent(interval=0.1)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
        return 0.0
    
    def execute(self, context: Optional[Dict[str, Any]] = None) -> TaskResult:
        """Execute the task and return result."""
        with self._lock:
            if self.status != TaskStatus.PENDING and self.retry_count == 0:
                raise ValueError(f"Task {self.task_id} is not in pending state")
            
            self.status = TaskStatus.RUNNING
            self.start_time = time.time()
            
            # Start memory tracking
            start_memory = self._start_memory_tracking()
            
            # Record start metrics
            metrics_collector = self._get_metrics_collector()
            if metrics_collector:
                metrics_collector.record_metric(f"task.{self.task_id}.started", 1)
        
        try:
            # Simulate task execution (replace with actual task logic)
            output = self._execute_command(context or {})
            
            with self._lock:
                self.end_time = time.time()
                duration = self.end_time - self.start_time
                
                # Get final resource usage
                end_memory = self._get_current_memory()
                cpu_usage = self._get_cpu_usage()
                memory_delta = max(0, end_memory - start_memory)
                
                self.status = TaskStatus.COMPLETED
                self.result = TaskResult(
                    task_id=self.task_id,
                    status=self.status,
                    output=output,
                    error=None,
                    duration=duration,
                    memory_usage=memory_delta,
                    cpu_usage=cpu_usage,
                    timestamp=self.end_time
                )
                
                # Record completion metrics
                if metrics_collector:
                    metrics_collector.record_task_metrics(
                        self.task_id, duration, "completed", 
                        memory_delta, cpu_usage
                    )
                    metrics_collector.record_metric(f"task.{self.task_id}.completed", 1)
                
                return self.result
        
        except Exception as e:
            with self._lock:
                self.end_time = time.time()
                duration = self.end_time - self.start_time if self.start_time else 0
                
                # Get resource usage even on failure
                end_memory = self._get_current_memory()
                cpu_usage = self._get_cpu_usage()
                memory_delta = max(0, end_memory - start_memory)
                
                self.status = TaskStatus.FAILED
                self.result = TaskResult(
                    task_id=self.task_id,
                    status=self.status,
                    output=None,
                    error=str(e),
                    duration=duration,
                    memory_usage=memory_delta,
                    cpu_usage=cpu_usage,
                    timestamp=self.end_time
                )
                
                # Record failure metrics
                if metrics_collector:
                    metrics_collector.record_task_metrics(
                        self.task_id, duration, "failed", 
                        memory_delta, cpu_usage
                    )
                    metrics_collector.record_metric(f"task.{self.task_id}.failed", 1)
                
                raise
        finally:
            # Cleanup process reference to prevent memory leaks
            self._process = None
    
    def _execute_command(self, context: Dict[str, Any]) -> Any:
        """Execute the actual command/task logic."""
        # This is a placeholder - in real implementation this would:
        # 1. Parse and execute the command
        # 2. Handle different task types (shell, python, etc.)
        # 3. Process input/output data
        
        # Simulate work
        time.sleep(0.1)
        
        if "fail" in self.command.lower():
            raise RuntimeError(f"Task {self.task_id} failed as requested")
        
        return f"Output from {self.name}: {self.command}"
    
    def can_execute(self, completed_tasks: List[str]) -> bool:
        """Check if all dependencies are satisfied."""
        return all(dep in completed_tasks for dep in self.dependencies)
    
    def reset(self):
        """Reset task to pending state for retry."""
        with self._lock:
            self.status = TaskStatus.PENDING
            self.result = None
            self.start_time = None
            self.end_time = None
            self._process = None
    
    def cancel(self):
        """Cancel task execution."""
        with self._lock:
            if self.status == TaskStatus.RUNNING:
                self.status = TaskStatus.CANCELLED
                # In real implementation, would terminate running process
    
    def __str__(self) -> str:
        return f"Task({self.task_id}, {self.name}, {self.status.value})"
    
    def __repr__(self) -> str:
        return self.__str__()
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert task to dictionary representation."""
        return {
            'task_id': self.task_id,
            'name': self.name,
            'command': self.command,
            'dependencies': self.dependencies,
            'config': self.config,
            'status': self.status.value,
            'retry_count': self.retry_count,
            'max_retries': self.max_retries,
            'duration': (self.end_time - self.start_time) if (self.start_time and self.end_time) else None
        }
