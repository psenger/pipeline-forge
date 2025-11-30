import asyncio
import logging
import time
from typing import Dict, List, Optional, Set, Any
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

from .task import Task, TaskStatus, TaskResult
from .dependency_resolver import DependencyResolver
from .retry import RetryManager
from .circuit_breaker import CircuitBreaker

logger = logging.getLogger(__name__)

@dataclass
class ExecutionContext:
    pipeline_id: str
    node_id: Optional[str] = None
    execution_id: Optional[str] = None
    start_time: float = field(default_factory=time.time)
    metadata: Dict[str, Any] = field(default_factory=dict)
    
class PipelineExecutor:
    def __init__(self, max_concurrent_tasks: int = 10):
        self.max_concurrent_tasks = max_concurrent_tasks
        self.retry_manager = RetryManager()
        self.circuit_breaker = CircuitBreaker()
        self._execution_semaphore = asyncio.Semaphore(max_concurrent_tasks)
        self._task_results: Dict[str, TaskResult] = {}
        self._running_tasks: Set[str] = set()
        
    async def execute_pipeline(
        self,
        tasks: List[Task],
        context: Optional[ExecutionContext] = None
    ) -> Dict[str, TaskResult]:
        """Execute a pipeline of tasks with dependency resolution and concurrency control"""
        if not context:
            context = ExecutionContext(pipeline_id=f"pipeline_{int(time.time())}")
        
        logger.info(f"Starting pipeline execution: {context.pipeline_id}")
        
        # Resolve dependencies
        resolver = DependencyResolver()
        execution_order = await resolver.resolve_async(tasks)
        
        # Create task lookup
        task_lookup = {task.name: task for task in tasks}
        
        # Execute tasks in dependency order with concurrency
        try:
            await self._execute_with_concurrency(execution_order, task_lookup, context)
        except Exception as e:
            logger.error(f"Pipeline execution failed: {str(e)}")
            await self._cleanup_running_tasks(task_lookup)
            raise
        
        # Collect results
        results = {}
        for task in tasks:
            if task.result:
                results[task.name] = task.result
            else:
                # Create a failed result for tasks that never executed
                results[task.name] = TaskResult(
                    success=False,
                    error=Exception(f"Task {task.name} was not executed")
                )
        
        execution_time = time.time() - context.start_time
        logger.info(f"Pipeline {context.pipeline_id} completed in {execution_time:.2f}s")
        
        return results
    
    async def _execute_with_concurrency(
        self,
        execution_order: List[List[str]],
        task_lookup: Dict[str, Task],
        context: ExecutionContext
    ):
        """Execute tasks with controlled concurrency"""
        for level in execution_order:
            # Execute all tasks at this dependency level concurrently
            level_tasks = [task_lookup[name] for name in level if name in task_lookup]
            
            if not level_tasks:
                continue
            
            logger.info(f"Executing level with {len(level_tasks)} tasks: {[t.name for t in level_tasks]}")
            
            # Create execution coroutines
            execution_coros = [
                self._execute_single_task(task, context)
                for task in level_tasks
            ]
            
            # Wait for all tasks in this level to complete
            results = await asyncio.gather(*execution_coros, return_exceptions=True)
            
            # Process results and handle failures
            failed_tasks = []
            for task, result in zip(level_tasks, results):
                if isinstance(result, Exception):
                    logger.error(f"Task {task.name} raised exception: {result}")
                    failed_tasks.append(task)
                elif not result.success:
                    failed_tasks.append(task)
            
            # Handle retry logic for failed tasks
            if failed_tasks:
                await self._handle_failed_tasks(failed_tasks, context)
    
    async def _execute_single_task(self, task: Task, context: ExecutionContext) -> TaskResult:
        """Execute a single task with semaphore control and circuit breaker"""
        async with self._execution_semaphore:
            self._running_tasks.add(task.name)
            
            try:
                # Check circuit breaker
                if not self.circuit_breaker.can_execute(task.name):
                    raise Exception(f"Circuit breaker open for task {task.name}")
                
                # Prepare execution context
                task_context = {
                    'pipeline_id': context.pipeline_id,
                    'node_id': context.node_id,
                    'execution_id': context.execution_id,
                    **context.metadata
                }
                
                # Execute with retry manager
                result = await self.retry_manager.execute_with_retry(
                    task.execute,
                    task.retry_config,
                    context=task_context
                )
                
                # Update circuit breaker on success
                if result.success:
                    self.circuit_breaker.record_success(task.name)
                else:
                    self.circuit_breaker.record_failure(task.name)
                
                self._task_results[task.name] = result
                return result
                
            except Exception as e:
                # Record failure in circuit breaker
                self.circuit_breaker.record_failure(task.name)
                
                error_result = TaskResult(
                    success=False,
                    error=e
                )
                self._task_results[task.name] = error_result
                return error_result
            
            finally:
                self._running_tasks.discard(task.name)
    
    async def _handle_failed_tasks(
        self,
        failed_tasks: List[Task],
        context: ExecutionContext
    ):
        """Handle failed tasks with retry logic"""
        retry_tasks = []
        
        for task in failed_tasks:
            if await task.retry():
                retry_tasks.append(task)
                logger.info(f"Task {task.name} will be retried")
            else:
                logger.error(f"Task {task.name} failed permanently")
        
        # Execute retry tasks if any
        if retry_tasks:
            logger.info(f"Retrying {len(retry_tasks)} failed tasks")
            
            retry_coros = [
                self._execute_single_task(task, context)
                for task in retry_tasks
            ]
            
            await asyncio.gather(*retry_coros, return_exceptions=True)
    
    async def _cleanup_running_tasks(self, task_lookup: Dict[str, Task]):
        """Cancel all running tasks during cleanup"""
        cleanup_tasks = []
        
        for task_name in list(self._running_tasks):
            if task_name in task_lookup:
                task = task_lookup[task_name]
                cleanup_tasks.append(task.cancel())
        
        if cleanup_tasks:
            await asyncio.gather(*cleanup_tasks, return_exceptions=True)
        
        self._running_tasks.clear()
    
    def get_task_result(self, task_name: str) -> Optional[TaskResult]:
        """Get result for a specific task"""
        return self._task_results.get(task_name)
    
    def get_execution_summary(self) -> Dict[str, Any]:
        """Get summary of pipeline execution"""
        total_tasks = len(self._task_results)
        successful_tasks = sum(1 for r in self._task_results.values() if r.success)
        failed_tasks = total_tasks - successful_tasks
        
        total_duration = sum(
            r.metrics.duration or 0
            for r in self._task_results.values()
            if r.metrics.duration
        )
        
        return {
            'total_tasks': total_tasks,
            'successful_tasks': successful_tasks,
            'failed_tasks': failed_tasks,
            'success_rate': successful_tasks / total_tasks if total_tasks > 0 else 0,
            'total_execution_time': total_duration,
            'running_tasks': len(self._running_tasks),
            'circuit_breaker_status': self.circuit_breaker.get_status()
        }