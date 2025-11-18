"""Pipeline execution engine with concurrent task processing."""

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Optional, Set, Any, Callable
from dataclasses import dataclass
from enum import Enum
from datetime import datetime

from .task import Task, TaskStatus
from .dependency_resolver import DependencyResolver
from .retry import RetryHandler
from .circuit_breaker import CircuitBreaker
from ..plugins.registry import PluginRegistry


class ExecutionMode(Enum):
    """Execution modes for the pipeline."""
    SEQUENTIAL = "sequential"
    CONCURRENT = "concurrent"
    DISTRIBUTED = "distributed"


@dataclass
class ExecutionContext:
    """Context passed to task executors."""
    pipeline_id: str
    execution_id: str
    variables: Dict[str, Any]
    shared_state: Dict[str, Any]
    metrics: Dict[str, Any]
    start_time: datetime


@dataclass
class ExecutionResult:
    """Result of pipeline execution."""
    success: bool
    execution_id: str
    completed_tasks: List[str]
    failed_tasks: List[str]
    execution_time: float
    metrics: Dict[str, Any]
    error_message: Optional[str] = None


class PipelineExecutor:
    """Main pipeline execution engine."""
    
    def __init__(self, max_workers: int = 4):
        self.max_workers = max_workers
        self.logger = logging.getLogger(__name__)
        self.plugin_registry = PluginRegistry()
        self.retry_handler = RetryHandler()
        self.circuit_breakers: Dict[str, CircuitBreaker] = {}
        self._execution_callbacks: List[Callable] = []
        
    def add_execution_callback(self, callback: Callable):
        """Add callback to be called during execution events."""
        self._execution_callbacks.append(callback)
        
    def _notify_callbacks(self, event_type: str, data: Dict[str, Any]):
        """Notify all registered callbacks of execution events."""
        for callback in self._execution_callbacks:
            try:
                callback(event_type, data)
            except Exception as e:
                self.logger.warning(f"Callback error: {e}")
    
    async def execute_pipeline(self, 
                             tasks: List[Task], 
                             mode: ExecutionMode = ExecutionMode.CONCURRENT,
                             context: Optional[ExecutionContext] = None) -> ExecutionResult:
        """Execute a pipeline with given tasks and mode."""
        
        if context is None:
            context = ExecutionContext(
                pipeline_id="default",
                execution_id=f"exec_{datetime.now().timestamp()}",
                variables={},
                shared_state={},
                metrics={},
                start_time=datetime.now()
            )
            
        self.logger.info(f"Starting pipeline execution: {context.execution_id}")
        self._notify_callbacks("execution_started", {
            "execution_id": context.execution_id,
            "task_count": len(tasks),
            "mode": mode.value
        })
        
        try:
            # Resolve dependencies
            resolver = DependencyResolver()
            execution_order = resolver.resolve_execution_order(tasks)
            
            if mode == ExecutionMode.SEQUENTIAL:
                result = await self._execute_sequential(tasks, execution_order, context)
            elif mode == ExecutionMode.CONCURRENT:
                result = await self._execute_concurrent(tasks, execution_order, context)
            else:
                raise NotImplementedError(f"Execution mode {mode} not implemented")
                
            self._notify_callbacks("execution_completed", {
                "execution_id": context.execution_id,
                "result": result
            })
            
            return result
            
        except Exception as e:
            self.logger.error(f"Pipeline execution failed: {e}")
            result = ExecutionResult(
                success=False,
                execution_id=context.execution_id,
                completed_tasks=[],
                failed_tasks=[task.id for task in tasks],
                execution_time=(datetime.now() - context.start_time).total_seconds(),
                metrics=context.metrics,
                error_message=str(e)
            )
            
            self._notify_callbacks("execution_failed", {
                "execution_id": context.execution_id,
                "error": str(e)
            })
            
            return result
    
    async def _execute_sequential(self, 
                                tasks: List[Task], 
                                execution_order: List[List[str]], 
                                context: ExecutionContext) -> ExecutionResult:
        """Execute tasks sequentially in dependency order."""
        
        completed_tasks = []
        failed_tasks = []
        task_map = {task.id: task for task in tasks}
        
        for batch in execution_order:
            for task_id in batch:
                task = task_map[task_id]
                
                try:
                    success = await self._execute_single_task(task, context)
                    if success:
                        completed_tasks.append(task_id)
                        self.logger.info(f"Task {task_id} completed successfully")
                    else:
                        failed_tasks.append(task_id)
                        self.logger.error(f"Task {task_id} failed")
                        # Stop execution on failure in sequential mode
                        break
                        
                except Exception as e:
                    self.logger.error(f"Task {task_id} execution error: {e}")
                    failed_tasks.append(task_id)
                    break
            
            # Break outer loop if any task failed
            if failed_tasks:
                break
        
        execution_time = (datetime.now() - context.start_time).total_seconds()
        
        return ExecutionResult(
            success=len(failed_tasks) == 0,
            execution_id=context.execution_id,
            completed_tasks=completed_tasks,
            failed_tasks=failed_tasks,
            execution_time=execution_time,
            metrics=context.metrics
        )
    
    async def _execute_concurrent(self, 
                                tasks: List[Task], 
                                execution_order: List[List[str]], 
                                context: ExecutionContext) -> ExecutionResult:
        """Execute tasks concurrently respecting dependencies."""
        
        completed_tasks = []
        failed_tasks = []
        task_map = {task.id: task for task in tasks}
        
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            for batch in execution_order:
                # Submit all tasks in current batch concurrently
                future_to_task = {
                    executor.submit(self._execute_task_sync, task_map[task_id], context): task_id
                    for task_id in batch
                }
                
                # Wait for all tasks in batch to complete
                for future in as_completed(future_to_task):
                    task_id = future_to_task[future]
                    try:
                        success = future.result()
                        if success:
                            completed_tasks.append(task_id)
                            self.logger.info(f"Task {task_id} completed successfully")
                        else:
                            failed_tasks.append(task_id)
                            self.logger.error(f"Task {task_id} failed")
                            
                    except Exception as e:
                        self.logger.error(f"Task {task_id} execution error: {e}")
                        failed_tasks.append(task_id)
        
        execution_time = (datetime.now() - context.start_time).total_seconds()
        
        return ExecutionResult(
            success=len(failed_tasks) == 0,
            execution_id=context.execution_id,
            completed_tasks=completed_tasks,
            failed_tasks=failed_tasks,
            execution_time=execution_time,
            metrics=context.metrics
        )
    
    def _execute_task_sync(self, task: Task, context: ExecutionContext) -> bool:
        """Synchronous wrapper for task execution."""
        return asyncio.run(self._execute_single_task(task, context))
    
    async def _execute_single_task(self, task: Task, context: ExecutionContext) -> bool:
        """Execute a single task with retry and circuit breaker logic."""
        
        task_id = task.id
        
        # Get or create circuit breaker for this task type
        cb_key = task.config.get('type', 'default')
        if cb_key not in self.circuit_breakers:
            self.circuit_breakers[cb_key] = CircuitBreaker(
                failure_threshold=task.config.get('circuit_breaker_threshold', 5),
                recovery_timeout=task.config.get('circuit_breaker_timeout', 60)
            )
        
        circuit_breaker = self.circuit_breakers[cb_key]
        
        self._notify_callbacks("task_started", {
            "task_id": task_id,
            "execution_id": context.execution_id
        })
        
        start_time = datetime.now()
        
        try:
            # Check circuit breaker
            if not circuit_breaker.can_execute():
                self.logger.warning(f"Circuit breaker open for task {task_id}")
                task.status = TaskStatus.FAILED
                return False
            
            # Execute with retry logic
            success = await self.retry_handler.execute_with_retry(
                self._run_task_plugin,
                task,
                context,
                max_retries=task.config.get('max_retries', 3)
            )
            
            execution_time = (datetime.now() - start_time).total_seconds()
            context.metrics[f"task_{task_id}_execution_time"] = execution_time
            
            if success:
                circuit_breaker.record_success()
                task.status = TaskStatus.COMPLETED
                self._notify_callbacks("task_completed", {
                    "task_id": task_id,
                    "execution_id": context.execution_id,
                    "execution_time": execution_time
                })
            else:
                circuit_breaker.record_failure()
                task.status = TaskStatus.FAILED
                self._notify_callbacks("task_failed", {
                    "task_id": task_id,
                    "execution_id": context.execution_id,
                    "execution_time": execution_time
                })
            
            return success
            
        except Exception as e:
            circuit_breaker.record_failure()
            execution_time = (datetime.now() - start_time).total_seconds()
            context.metrics[f"task_{task_id}_execution_time"] = execution_time
            
            self.logger.error(f"Task {task_id} failed with error: {e}")
            task.status = TaskStatus.FAILED
            task.error_message = str(e)
            
            self._notify_callbacks("task_failed", {
                "task_id": task_id,
                "execution_id": context.execution_id,
                "error": str(e),
                "execution_time": execution_time
            })
            
            return False
    
    async def _run_task_plugin(self, task: Task, context: ExecutionContext) -> bool:
        """Execute the actual task using the appropriate plugin."""
        
        task_type = task.config.get('type', 'generic')
        plugin = self.plugin_registry.get_plugin(task_type)
        
        if not plugin:
            raise ValueError(f"No plugin found for task type: {task_type}")
        
        # Prepare task execution context
        task_context = {
            'task_id': task.id,
            'pipeline_id': context.pipeline_id,
            'execution_id': context.execution_id,
            'variables': context.variables,
            'shared_state': context.shared_state,
            'config': task.config
        }
        
        # Execute the plugin
        result = await plugin.execute(task_context)
        
        # Update shared state with task results
        if isinstance(result, dict) and 'output' in result:
            context.shared_state[f"task_{task.id}_output"] = result['output']
        
        return result.get('success', True) if isinstance(result, dict) else bool(result)
