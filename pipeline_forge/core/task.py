import logging
from typing import Dict, Any, Optional, List
from dataclasses import dataclass, field
from enum import Enum
import time
import uuid
from .retry import RetryConfig
from .circuit_breaker import CircuitBreaker, CircuitBreakerError

logger = logging.getLogger(__name__)

class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"
    RETRY = "retry"

@dataclass
class TaskResult:
    """Result of task execution"""
    task_id: str
    status: TaskStatus
    output: Optional[Any] = None
    error: Optional[str] = None
    execution_time: Optional[float] = None
    retry_count: int = 0
    metadata: Dict[str, Any] = field(default_factory=dict)

class Task:
    """Represents a single task in the pipeline"""
    
    def __init__(self, task_id: str, name: str, command: str, 
                 dependencies: List[str] = None, 
                 retry_config: RetryConfig = None,
                 circuit_breaker_config: dict = None,
                 metadata: Dict[str, Any] = None):
        self.task_id = task_id
        self.name = name
        self.command = command
        self.dependencies = dependencies or []
        self.retry_config = retry_config
        self.metadata = metadata or {}
        self.status = TaskStatus.PENDING
        self.result = None
        self.created_at = time.time()
        
        # Initialize circuit breaker if configured
        self.circuit_breaker = None
        if circuit_breaker_config:
            self.circuit_breaker = CircuitBreaker(
                failure_threshold=circuit_breaker_config.get('failure_threshold', 5),
                timeout=circuit_breaker_config.get('timeout', 60),
                expected_exception=Exception
            )
            logger.info(f"Circuit breaker enabled for task {self.task_id}")
    
    def execute(self, context: Dict[str, Any] = None) -> TaskResult:
        """Execute the task with circuit breaker protection"""
        context = context or {}
        start_time = time.time()
        
        try:
            self.status = TaskStatus.RUNNING
            logger.info(f"Executing task: {self.task_id} ({self.name})")
            
            if self.circuit_breaker:
                output = self.circuit_breaker.call(self._run_command, context)
            else:
                output = self._run_command(context)
            
            execution_time = time.time() - start_time
            self.status = TaskStatus.COMPLETED
            
            self.result = TaskResult(
                task_id=self.task_id,
                status=self.status,
                output=output,
                execution_time=execution_time,
                metadata=self._get_execution_metadata()
            )
            
            logger.info(f"Task {self.task_id} completed in {execution_time:.2f}s")
            return self.result
            
        except CircuitBreakerError as e:
            execution_time = time.time() - start_time
            self.status = TaskStatus.FAILED
            error_msg = f"Circuit breaker open: {str(e)}"
            
            self.result = TaskResult(
                task_id=self.task_id,
                status=self.status,
                error=error_msg,
                execution_time=execution_time,
                metadata=self._get_execution_metadata()
            )
            
            logger.error(f"Task {self.task_id} failed due to circuit breaker: {error_msg}")
            return self.result
            
        except Exception as e:
            execution_time = time.time() - start_time
            self.status = TaskStatus.FAILED
            error_msg = str(e)
            
            self.result = TaskResult(
                task_id=self.task_id,
                status=self.status,
                error=error_msg,
                execution_time=execution_time,
                metadata=self._get_execution_metadata()
            )
            
            logger.error(f"Task {self.task_id} failed: {error_msg}")
            return self.result
    
    def _run_command(self, context: Dict[str, Any]) -> Any:
        """Execute the actual task command"""
        # Simulate command execution
        # In real implementation, this would execute shell commands, scripts, etc.
        import subprocess
        import json
        
        # Replace context variables in command
        resolved_command = self.command
        for key, value in context.items():
            resolved_command = resolved_command.replace(f"${{{key}}}", str(value))
        
        logger.debug(f"Executing command: {resolved_command}")
        
        try:
            result = subprocess.run(
                resolved_command,
                shell=True,
                capture_output=True,
                text=True,
                timeout=300  # 5 minute timeout
            )
            
            if result.returncode != 0:
                raise Exception(f"Command failed with exit code {result.returncode}: {result.stderr}")
            
            return result.stdout.strip() if result.stdout else None
            
        except subprocess.TimeoutExpired:
            raise Exception("Task execution timed out")
    
    def _get_execution_metadata(self) -> Dict[str, Any]:
        """Get metadata about task execution"""
        metadata = {
            "task_name": self.name,
            "dependencies": self.dependencies,
            "created_at": self.created_at,
            "executed_at": time.time()
        }
        
        if self.circuit_breaker:
            metadata["circuit_breaker"] = self.circuit_breaker.get_metrics()
        
        metadata.update(self.metadata)
        return metadata
    
    def can_execute(self, completed_tasks: set) -> bool:
        """Check if task can be executed based on dependencies"""
        return all(dep in completed_tasks for dep in self.dependencies)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert task to dictionary representation"""
        return {
            "task_id": self.task_id,
            "name": self.name,
            "command": self.command,
            "dependencies": self.dependencies,
            "status": self.status.value,
            "metadata": self.metadata,
            "created_at": self.created_at,
            "result": self.result.metadata if self.result else None
        }