import asyncio
import logging
from typing import Dict, List, Optional, Any
from concurrent.futures import ThreadPoolExecutor, Future
import threading
import time

from .pipeline import Pipeline
from .task import Task
from .dependency_resolver import DependencyResolver
from .retry import RetryHandler
from .circuit_breaker import CircuitBreaker


logger = logging.getLogger(__name__)


class ExecutorError(Exception):
    """Base exception for executor errors."""
    pass


class TaskExecutionError(ExecutorError):
    """Exception raised when task execution fails."""
    def __init__(self, task_id: str, original_error: Exception):
        self.task_id = task_id
        self.original_error = original_error
        super().__init__(f"Task {task_id} failed: {original_error}")


class PipelineExecutor:
    """Executes pipeline tasks with dependency resolution and monitoring."""
    
    def __init__(self, max_workers: int = 4, enable_profiling: bool = False):
        self.max_workers = max_workers
        self.enable_profiling = enable_profiling
        self._thread_pool = ThreadPoolExecutor(max_workers=max_workers)
        self._running_tasks: Dict[str, Future] = {}
        self._completed_tasks: Dict[str, Any] = {}
        self._failed_tasks: Dict[str, Exception] = {}
        self._task_results: Dict[str, Any] = {}
        self._lock = threading.RLock()
        self._metrics_observers: List[callable] = []
        
        # Retry and circuit breaker components
        self._retry_handler = RetryHandler()
        self._circuit_breakers: Dict[str, CircuitBreaker] = {}
    
    def register_metrics_observer(self, observer: callable) -> None:
        """Register an observer for execution metrics."""
        with self._lock:
            self._metrics_observers.append(observer)
    
    def _notify_metrics(self, event_type: str, **kwargs) -> None:
        """Notify metrics observers of execution events."""
        for observer in self._metrics_observers:
            try:
                observer(event_type, kwargs)
            except Exception as e:
                logger.warning(f"Error notifying metrics observer: {e}")
    
    def _get_circuit_breaker(self, task_id: str) -> CircuitBreaker:
        """Get or create circuit breaker for task."""
        if task_id not in self._circuit_breakers:
            self._circuit_breakers[task_id] = CircuitBreaker(
                failure_threshold=3,
                timeout=30.0
            )
        return self._circuit_breakers[task_id]
    
    def _execute_single_task(self, task: Task, pipeline_context: Dict[str, Any]) -> Any:
        """Execute a single task with error handling and metrics."""
        task_id = task.id
        start_time = time.time()
        
        try:
            # Check circuit breaker
            circuit_breaker = self._get_circuit_breaker(task_id)
            if not circuit_breaker.can_execute():
                raise ExecutorError(f"Circuit breaker open for task {task_id}")
            
            # Notify start
            self._notify_metrics('task_started', 
                               pipeline_id=pipeline_context.get('pipeline_id'),
                               task_id=task_id)
            
            # Execute with retry logic
            def execute_func():
                return task.execute(pipeline_context, self._task_results)
            
            result = self._retry_handler.execute_with_retry(
                func=execute_func,
                task_id=task_id
            )
            
            # Record success
            circuit_breaker.record_success()
            execution_time = time.time() - start_time
            
            with self._lock:
                self._completed_tasks[task_id] = result
                self._task_results[task_id] = result
            
            # Notify completion
            self._notify_metrics('task_completed',
                               pipeline_id=pipeline_context.get('pipeline_id'),
                               task_id=task_id,
                               duration=execution_time)
            
            logger.info(f"Task {task_id} completed successfully in {execution_time:.2f}s")
            return result
            
        except Exception as e:
            # Record failure
            circuit_breaker.record_failure()
            execution_time = time.time() - start_time
            
            with self._lock:
                self._failed_tasks[task_id] = e
            
            # Notify failure
            self._notify_metrics('task_failed',
                               pipeline_id=pipeline_context.get('pipeline_id'),
                               task_id=task_id,
                               error=str(e),
                               duration=execution_time)
            
            logger.error(f"Task {task_id} failed after {execution_time:.2f}s: {e}")
            raise TaskExecutionError(task_id, e)
    
    def _can_execute_task(self, task: Task) -> bool:
        """Check if a task's dependencies are satisfied."""
        with self._lock:
            for dep_id in task.dependencies:
                if dep_id not in self._completed_tasks:
                    return False
            return True
    
    def _get_ready_tasks(self, tasks: List[Task]) -> List[Task]:
        """Get tasks that are ready to execute (dependencies satisfied)."""
        ready_tasks = []
        with self._lock:
            for task in tasks:
                if (task.id not in self._running_tasks and 
                    task.id not in self._completed_tasks and 
                    task.id not in self._failed_tasks and
                    self._can_execute_task(task)):
                    ready_tasks.append(task)
        return ready_tasks
    
    async def execute_pipeline(self, pipeline: Pipeline, 
                             context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Execute a complete pipeline with dependency resolution."""
        if context is None:
            context = {}
        
        pipeline_id = pipeline.id
        context['pipeline_id'] = pipeline_id
        
        # Resolve dependencies
        resolver = DependencyResolver()
        try:
            execution_order = resolver.resolve_dependencies(pipeline.tasks)
        except Exception as e:
            logger.error(f"Failed to resolve dependencies for pipeline {pipeline_id}: {e}")
            raise ExecutorError(f"Dependency resolution failed: {e}")
        
        # Initialize state
        with self._lock:
            self._running_tasks.clear()
            self._completed_tasks.clear()
            self._failed_tasks.clear()
            self._task_results.clear()
        
        # Notify pipeline start
        total_tasks = len(pipeline.tasks)
        self._notify_metrics('pipeline_started',
                           pipeline_id=pipeline_id,
                           total_tasks=total_tasks)
        
        logger.info(f"Starting pipeline {pipeline_id} with {total_tasks} tasks")
        
        try:
            remaining_tasks = list(pipeline.tasks.values())
            
            while remaining_tasks:
                # Get tasks ready for execution
                ready_tasks = self._get_ready_tasks(remaining_tasks)
                
                if not ready_tasks:
                    # Check if we're deadlocked
                    with self._lock:
                        if not self._running_tasks:
                            failed_deps = []
                            for task in remaining_tasks:
                                for dep_id in task.dependencies:
                                    if dep_id in self._failed_tasks:
                                        failed_deps.append(dep_id)
                            
                            if failed_deps:
                                error_msg = f"Pipeline deadlocked due to failed dependencies: {failed_deps}"
                            else:
                                error_msg = "Pipeline deadlocked - no tasks ready and none running"
                            
                            raise ExecutorError(error_msg)
                    
                    # Wait for running tasks to complete
                    await asyncio.sleep(0.1)
                    continue
                
                # Submit ready tasks for execution
                for task in ready_tasks:
                    if len(self._running_tasks) < self.max_workers:
                        future = self._thread_pool.submit(
                            self._execute_single_task,
                            task,
                            context
                        )
                        with self._lock:
                            self._running_tasks[task.id] = future
                        
                        logger.debug(f"Submitted task {task.id} for execution")
                    else:
                        break  # Wait for worker slots to free up
                
                # Check for completed tasks
                completed_task_ids = []
                with self._lock:
                    for task_id, future in list(self._running_tasks.items()):
                        if future.done():
                            completed_task_ids.append(task_id)
                            try:
                                future.result()  # This will raise if task failed
                            except TaskExecutionError:
                                pass  # Already handled in _execute_single_task
                
                # Remove completed tasks
                with self._lock:
                    for task_id in completed_task_ids:
                        del self._running_tasks[task_id]
                
                # Remove completed/failed tasks from remaining list
                remaining_tasks = [
                    task for task in remaining_tasks
                    if task.id not in self._completed_tasks and 
                       task.id not in self._failed_tasks
                ]
                
                # Small delay to prevent busy waiting
                await asyncio.sleep(0.01)
            
            # Wait for any remaining running tasks
            while self._running_tasks:
                await asyncio.sleep(0.1)
                completed_task_ids = []
                with self._lock:
                    for task_id, future in list(self._running_tasks.items()):
                        if future.done():
                            completed_task_ids.append(task_id)
                            try:
                                future.result()
                            except TaskExecutionError:
                                pass
                
                with self._lock:
                    for task_id in completed_task_ids:
                        del self._running_tasks[task_id]
            
            # Check final results
            with self._lock:
                if self._failed_tasks:
                    failed_task_ids = list(self._failed_tasks.keys())
                    raise ExecutorError(f"Pipeline failed - tasks failed: {failed_task_ids}")
                
                results = dict(self._task_results)
            
            # Notify pipeline completion
            self._notify_metrics('pipeline_completed',
                               pipeline_id=pipeline_id)
            
            logger.info(f"Pipeline {pipeline_id} completed successfully")
            return results
            
        except Exception as e:
            # Notify pipeline failure
            self._notify_metrics('pipeline_failed',
                               pipeline_id=pipeline_id,
                               error=str(e))
            
            logger.error(f"Pipeline {pipeline_id} failed: {e}")
            raise
    
    def get_execution_status(self) -> Dict[str, Any]:
        """Get current execution status."""
        with self._lock:
            return {
                'running_tasks': list(self._running_tasks.keys()),
                'completed_tasks': list(self._completed_tasks.keys()),
                'failed_tasks': list(self._failed_tasks.keys()),
                'total_results': len(self._task_results)
            }
    
    def shutdown(self) -> None:
        """Shutdown the executor and cleanup resources."""
        logger.info("Shutting down pipeline executor")
        self._thread_pool.shutdown(wait=True)
