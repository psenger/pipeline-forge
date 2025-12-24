import asyncio
import logging
import subprocess
import time
from typing import Dict, Any, Optional
from dataclasses import dataclass, field
from enum import Enum

from .task import Task, TaskState
from .retry import RetryHandler
from .circuit_breaker import CircuitBreaker


class ExecutionMode(Enum):
    """Execution mode for pipeline tasks."""

    SEQUENTIAL = "sequential"
    PARALLEL = "parallel"
    DISTRIBUTED = "distributed"


@dataclass
class ExecutionResult:
    """Result of task execution."""

    success: bool
    task_name: str
    duration: float = 0.0
    error: Optional[str] = None
    output: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ExecutionContext:
    """Context information for task execution"""
    task_id: str
    attempt: int
    start_time: float
    environment: Dict[str, str]
    working_directory: Optional[str] = None
    timeout: Optional[float] = None


class ExecutionError(Exception):
    """Custom exception for execution-related errors"""
    def __init__(self, message: str, task_name: str, exit_code: Optional[int] = None):
        super().__init__(message)
        self.task_name = task_name
        self.exit_code = exit_code


class Executor:
    def __init__(self, max_concurrent_tasks: int = 4):
        self.max_concurrent_tasks = max_concurrent_tasks
        self.semaphore = asyncio.Semaphore(max_concurrent_tasks)
        self.retry_handler = RetryHandler()
        self.circuit_breaker = CircuitBreaker(failure_threshold=5, timeout=60)
        self.logger = logging.getLogger("executor")
        
        # Execution tracking with corruption detection
        self.active_executions: Dict[str, ExecutionContext] = {}
        self.execution_history: Dict[str, list] = {}
        self.max_history_per_task = 10
    
    async def _validate_task_state(self, task: Task) -> bool:
        """Validate task state before execution"""
        try:
            # Check if task is already running
            if task.name in self.active_executions:
                self.logger.warning(f"Task {task.name} is already running, potential state corruption")
                return False
            
            # Validate task configuration
            if not task.command and not task.config.get('plugin'):
                self.logger.error(f"Task {task.name} has no command or plugin specified")
                return False
            
            # Check for circular execution patterns
            if task.name in self.execution_history:
                recent_executions = self.execution_history[task.name][-3:]  # Last 3 executions
                if len(recent_executions) >= 3:
                    time_diffs = [recent_executions[i]['start_time'] - recent_executions[i-1]['start_time'] 
                                for i in range(1, len(recent_executions))]
                    if all(diff < 1.0 for diff in time_diffs):  # All within 1 second
                        self.logger.warning(f"Potential execution loop detected for task {task.name}")
                        return False
            
            return True
        except Exception as e:
            self.logger.error(f"Error validating task state for {task.name}: {e}")
            return False
    
    def _create_execution_context(self, task: Task, attempt: int = 1) -> ExecutionContext:
        """Create execution context with corruption-resistant tracking"""
        context = ExecutionContext(
            task_id=f"{task.name}_{int(time.time() * 1000)}_{attempt}",
            attempt=attempt,
            start_time=time.time(),
            environment=task.config.get('environment', {}),
            working_directory=task.config.get('working_directory'),
            timeout=task.config.get('timeout', 300)  # 5 minute default timeout
        )
        
        # Track execution history for corruption detection
        if task.name not in self.execution_history:
            self.execution_history[task.name] = []
        
        self.execution_history[task.name].append({
            'context_id': context.task_id,
            'start_time': context.start_time,
            'attempt': attempt
        })
        
        # Limit history size
        if len(self.execution_history[task.name]) > self.max_history_per_task:
            self.execution_history[task.name] = self.execution_history[task.name][-self.max_history_per_task:]
        
        return context
    
    async def _execute_command(self, task: Task, context: ExecutionContext) -> bool:
        """Execute task command with enhanced error handling"""
        try:
            # Prepare environment
            env = {**task.config.get('environment', {}), **context.environment}
            
            # Create the subprocess with proper error handling
            process = await asyncio.create_subprocess_shell(
                task.command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
                cwd=context.working_directory
            )
            
            # Wait for completion with timeout
            try:
                stdout, stderr = await asyncio.wait_for(
                    process.communicate(), 
                    timeout=context.timeout
                )
            except asyncio.TimeoutError:
                self.logger.error(f"Task {task.name} timed out after {context.timeout} seconds")
                process.kill()
                await process.wait()
                raise ExecutionError(f"Task timed out", task.name, -1)
            
            # Log output
            if stdout:
                self.logger.info(f"Task {task.name} stdout: {stdout.decode().strip()}")
            if stderr and process.returncode != 0:
                self.logger.error(f"Task {task.name} stderr: {stderr.decode().strip()}")
            
            # Check return code
            if process.returncode != 0:
                raise ExecutionError(
                    f"Task failed with exit code {process.returncode}",
                    task.name,
                    process.returncode
                )
            
            return True
            
        except ExecutionError:
            raise
        except Exception as e:
            self.logger.error(f"Unexpected error executing command for task {task.name}: {e}")
            raise ExecutionError(f"Execution error: {e}", task.name)
    
    async def _cleanup_execution(self, task: Task, context: ExecutionContext, success: bool):
        """Clean up after task execution with state consistency checks"""
        try:
            # Remove from active executions
            if task.name in self.active_executions:
                if self.active_executions[task.name].task_id == context.task_id:
                    del self.active_executions[task.name]
                else:
                    self.logger.warning(f"Context mismatch during cleanup for task {task.name}")
            
            # Update execution history
            if task.name in self.execution_history:
                for entry in self.execution_history[task.name]:
                    if entry['context_id'] == context.task_id:
                        entry['end_time'] = time.time()
                        entry['success'] = success
                        entry['duration'] = entry['end_time'] - entry['start_time']
                        break
            
            # Update circuit breaker
            if success:
                self.circuit_breaker.record_success()
            else:
                self.circuit_breaker.record_failure()
            
            self.logger.debug(f"Cleaned up execution context for task {task.name}")
            
        except Exception as e:
            self.logger.error(f"Error during execution cleanup for task {task.name}: {e}")
    
    async def execute_task(self, task: Task) -> bool:
        """Execute a task with comprehensive error handling and state management"""
        async with self.semaphore:
            # Validate task state
            if not await self._validate_task_state(task):
                return False
            
            # Check circuit breaker
            if not self.circuit_breaker.can_execute():
                self.logger.error(f"Circuit breaker open, cannot execute task {task.name}")
                return False
            
            context = None
            try:
                # Create execution context
                context = self._create_execution_context(task)
                self.active_executions[task.name] = context
                
                # Update task state
                task.state = TaskState.RUNNING
                
                self.logger.info(f"Starting execution of task {task.name} (attempt {context.attempt})")
                
                # Execute with retry logic - use async wrapper
                async def execute_task_command():
                    return await self._execute_command(task, context)

                success = await self.retry_handler.execute_with_retry(execute_task_command)
                
                if success:
                    task.state = TaskState.COMPLETED
                    self.logger.info(f"Task {task.name} completed successfully")
                else:
                    task.state = TaskState.FAILED
                    self.logger.error(f"Task {task.name} failed after all retry attempts")
                
                return success
                
            except Exception as e:
                self.logger.error(f"Error executing task {task.name}: {e}")
                task.state = TaskState.FAILED
                return False
            
            finally:
                if context:
                    await self._cleanup_execution(task, context, task.state == TaskState.COMPLETED)
    
    def get_execution_stats(self) -> Dict[str, Any]:
        """Get comprehensive execution statistics"""
        total_executions = sum(len(history) for history in self.execution_history.values())
        successful_executions = sum(
            len([entry for entry in history if entry.get('success', False)])
            for history in self.execution_history.values()
        )
        
        return {
            'active_executions': len(self.active_executions),
            'total_executions': total_executions,
            'successful_executions': successful_executions,
            'failure_rate': 1 - (successful_executions / total_executions) if total_executions > 0 else 0,
            'circuit_breaker_state': self.circuit_breaker.state.value,
            'max_concurrent_tasks': self.max_concurrent_tasks
        }


# Alias for backwards compatibility
PipelineExecutor = Executor