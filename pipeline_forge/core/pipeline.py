"""Core pipeline orchestration and execution management."""

import logging
import asyncio
from typing import Dict, List, Any, Optional, Set
from concurrent.futures import ThreadPoolExecutor, Future
from datetime import datetime

from .task import Task, TaskStatus, TaskExecutionError
from .dependency_resolver import DependencyResolver
from .retry import RetryManager
from .circuit_breaker import CircuitBreaker


class PipelineExecutionError(Exception):
    """Pipeline execution error with detailed context."""
    def __init__(self, message: str, failed_tasks: List[str]):
        super().__init__(message)
        self.failed_tasks = failed_tasks
        self.timestamp = datetime.now()


class Pipeline:
    """Main pipeline orchestrator with dependency management and execution control."""
    
    def __init__(self, pipeline_id: str, config: Dict[str, Any]):
        self.id = pipeline_id
        self.config = config
        self.tasks: Dict[str, Task] = {}
        self.dependency_resolver = DependencyResolver()
        self.retry_manager = RetryManager()
        self.circuit_breaker = CircuitBreaker()
        
        # Execution state
        self.is_running = False
        self.start_time: Optional[datetime] = None
        self.end_time: Optional[datetime] = None
        self.failed_tasks: List[str] = []
        
        # Thread pool for parallel execution
        self.max_workers = config.get('max_workers', 4)
        self.executor = ThreadPoolExecutor(max_workers=self.max_workers)
        
        self.logger = logging.getLogger(f"pipeline.{self.id}")
        
        # Initialize tasks from config
        self._initialize_tasks()
    
    def _initialize_tasks(self) -> None:
        """Initialize tasks from pipeline configuration."""
        tasks_config = self.config.get('tasks', {})
        
        for task_id, task_config in tasks_config.items():
            command = task_config.get('command', '')
            if not command:
                raise ValueError(f"Task {task_id} missing required 'command' field")
            
            task = Task(task_id, command, task_config)
            self.tasks[task_id] = task
            
            # Add dependencies to resolver
            for dep_id in task.dependencies:
                if dep_id not in tasks_config:
                    raise ValueError(f"Task {task_id} depends on undefined task {dep_id}")
                self.dependency_resolver.add_dependency(task_id, dep_id)
        
        self.logger.info(f"Initialized {len(self.tasks)} tasks")
    
    def get_ready_tasks(self) -> List[Task]:
        """Get tasks that are ready for execution based on dependencies."""
        ready_task_ids = []
        
        for task_id, task in self.tasks.items():
            if not task.is_ready:
                continue
                
            # Check if all dependencies are completed
            deps_completed = all(
                self.tasks[dep_id].is_complete 
                for dep_id in task.dependencies
            )
            
            if deps_completed:
                ready_task_ids.append(task_id)
        
        return [self.tasks[tid] for tid in ready_task_ids]
    
    def _execute_task(self, task: Task) -> Any:
        """Execute a single task with circuit breaker protection."""
        def executor_func(command: str, config: Dict) -> Any:
            # Simulate command execution - in real implementation,
            # this would interface with actual execution systems
            import subprocess
            import time
            
            # Check circuit breaker
            if not self.circuit_breaker.can_execute(task.id):
                raise TaskExecutionError(
                    f"Circuit breaker is open for task {task.id}",
                    task.id
                )
            
            try:
                # For now, simulate execution
                if config.get('simulate', True):
                    duration = config.get('duration', 1)
                    time.sleep(duration)
                    
                    # Simulate occasional failures for testing
                    if config.get('failure_rate', 0) > 0:
                        import random
                        if random.random() < config['failure_rate']:
                            raise Exception("Simulated task failure")
                    
                    return {'status': 'success', 'output': f'Task {task.id} completed'}
                else:
                    # Real execution
                    result = subprocess.run(
                        command, 
                        shell=True, 
                        capture_output=True, 
                        text=True,
                        timeout=task.timeout
                    )
                    
                    if result.returncode != 0:
                        raise TaskExecutionError(
                            f"Command failed with exit code {result.returncode}: {result.stderr}",
                            task.id,
                            result.returncode
                        )
                    
                    return {
                        'status': 'success',
                        'output': result.stdout,
                        'stderr': result.stderr,
                        'return_code': result.returncode
                    }
                    
                # Record success in circuit breaker
                self.circuit_breaker.record_success(task.id)
                
            except Exception as e:
                # Record failure in circuit breaker
                self.circuit_breaker.record_failure(task.id)
                raise
        
        return task.execute(executor_func)
    
    async def execute(self) -> Dict[str, Any]:
        """Execute the entire pipeline with dependency resolution and parallel execution."""
        if self.is_running:
            raise PipelineExecutionError("Pipeline is already running", [])
        
        self.is_running = True
        self.start_time = datetime.now()
        self.failed_tasks = []
        
        self.logger.info(f"Starting pipeline execution with {len(self.tasks)} tasks")
        
        try:
            running_futures: Dict[str, Future] = {}
            completed_tasks = set()
            
            while len(completed_tasks) < len(self.tasks):
                # Get tasks ready for execution
                ready_tasks = self.get_ready_tasks()
                
                # Submit ready tasks for execution
                for task in ready_tasks:
                    if task.id not in running_futures:
                        self.logger.info(f"Submitting task {task.id} for execution")
                        future = self.executor.submit(self._execute_task, task)
                        running_futures[task.id] = future
                
                # Check for completed tasks
                completed_futures = []
                for task_id, future in running_futures.items():
                    if future.done():
                        completed_futures.append(task_id)
                        
                        try:
                            result = future.result()
                            self.logger.info(f"Task {task_id} completed successfully")
                            completed_tasks.add(task_id)
                        except TaskExecutionError as e:
                            task = self.tasks[task_id]
                            
                            if task.can_retry():
                                self.logger.info(f"Retrying task {task_id}")
                                # Task will be retried in next iteration
                            else:
                                self.logger.error(f"Task {task_id} failed permanently: {e}")
                                self.failed_tasks.append(task_id)
                                completed_tasks.add(task_id)
                        except Exception as e:
                            self.logger.error(f"Unexpected error in task {task_id}: {e}")
                            self.failed_tasks.append(task_id)
                            completed_tasks.add(task_id)
                
                # Remove completed futures
                for task_id in completed_futures:
                    del running_futures[task_id]
                
                # Check for deadlock (no progress)
                if not ready_tasks and not running_futures and len(completed_tasks) < len(self.tasks):
                    remaining_tasks = [tid for tid in self.tasks.keys() if tid not in completed_tasks]
                    raise PipelineExecutionError(
                        f"Pipeline deadlocked. Remaining tasks: {remaining_tasks}",
                        remaining_tasks
                    )
                
                # Brief pause to avoid busy waiting
                await asyncio.sleep(0.1)
            
            self.end_time = datetime.now()
            duration = (self.end_time - self.start_time).total_seconds()
            
            if self.failed_tasks:
                raise PipelineExecutionError(
                    f"Pipeline completed with {len(self.failed_tasks)} failed tasks",
                    self.failed_tasks
                )
            
            self.logger.info(f"Pipeline completed successfully in {duration:.2f}s")
            
            return {
                'status': 'success',
                'duration': duration,
                'completed_tasks': len(completed_tasks),
                'failed_tasks': len(self.failed_tasks)
            }
            
        finally:
            self.is_running = False
    
    def get_status(self) -> Dict[str, Any]:
        """Get current pipeline execution status."""
        task_statuses = {tid: task.status.value for tid, task in self.tasks.items()}
        
        return {
            'pipeline_id': self.id,
            'is_running': self.is_running,
            'start_time': self.start_time.isoformat() if self.start_time else None,
            'end_time': self.end_time.isoformat() if self.end_time else None,
            'duration': (datetime.now() - self.start_time).total_seconds() if self.start_time else None,
            'task_count': len(self.tasks),
            'completed_tasks': len([t for t in self.tasks.values() if t.is_complete]),
            'failed_tasks': len(self.failed_tasks),
            'task_statuses': task_statuses
        }
    
    def cancel(self) -> None:
        """Cancel pipeline execution."""
        self.logger.info("Cancelling pipeline execution")
        
        # Cancel all running tasks
        for task in self.tasks.values():
            if task.status == TaskStatus.RUNNING:
                task.cancel()
        
        # Shutdown executor
        self.executor.shutdown(wait=False)
        
        self.is_running = False
        self.end_time = datetime.now()
    
    def __del__(self):
        """Cleanup resources on pipeline destruction."""
        if hasattr(self, 'executor'):
            self.executor.shutdown(wait=True)