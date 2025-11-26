"""Enhanced pipeline executor with dependency injection and performance optimizations."""

import asyncio
import logging
from typing import Dict, List, Any, Optional, Set
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
from dataclasses import dataclass

from .task import Task
from .dependency_resolver import DependencyResolver
from .retry import RetryMechanism
from .circuit_breaker import CircuitBreaker
from ..plugins.registry import PluginRegistry
from ..dashboard.metrics_collector import MetricsCollector


@dataclass
class ExecutionContext:
    """Simplified execution context for dependency injection."""
    task_id: str
    pipeline_id: str
    retry_mechanism: RetryMechanism
    circuit_breaker: CircuitBreaker
    metrics_collector: MetricsCollector
    plugin_registry: PluginRegistry
    shared_state: Dict[str, Any]


class PipelineExecutor:
    """Optimized pipeline executor with simplified dependency management."""
    
    def __init__(self, max_workers: int = 4, enable_profiling: bool = True):
        self.max_workers = max_workers
        self.enable_profiling = enable_profiling
        self.logger = logging.getLogger(__name__)
        self.thread_pool = ThreadPoolExecutor(max_workers=max_workers)
        
        # Centralized dependencies
        self._retry_mechanism = RetryMechanism()
        self._circuit_breaker = CircuitBreaker()
        self._metrics_collector = MetricsCollector()
        self._plugin_registry = PluginRegistry()
        
        # Performance tracking
        self._execution_stats = {
            'tasks_completed': 0,
            'total_execution_time': 0.0,
            'avg_task_duration': 0.0
        }
    
    def _create_execution_context(self, task_id: str, pipeline_id: str, 
                                 shared_state: Dict[str, Any]) -> ExecutionContext:
        """Factory method for creating execution contexts."""
        return ExecutionContext(
            task_id=task_id,
            pipeline_id=pipeline_id,
            retry_mechanism=self._retry_mechanism,
            circuit_breaker=self._circuit_breaker,
            metrics_collector=self._metrics_collector,
            plugin_registry=self._plugin_registry,
            shared_state=shared_state
        )
    
    async def execute_pipeline(self, pipeline_config: Dict[str, Any]) -> Dict[str, Any]:
        """Execute pipeline with optimized task scheduling."""
        start_time = time.time()
        pipeline_id = pipeline_config.get('id', 'unknown')
        
        try:
            # Resolve dependencies once
            resolver = DependencyResolver()
            execution_order = resolver.resolve(pipeline_config['tasks'])
            
            # Shared state for inter-task communication
            shared_state = {'pipeline_start_time': start_time}
            
            # Execute tasks in batches for better parallelism
            results = await self._execute_task_batches(
                execution_order, pipeline_id, shared_state
            )
            
            # Update performance statistics
            execution_time = time.time() - start_time
            self._update_execution_stats(execution_time)
            
            self.logger.info(
                f"Pipeline '{pipeline_id}' completed in {execution_time:.2f}s"
            )
            
            return {
                'status': 'completed',
                'pipeline_id': pipeline_id,
                'execution_time': execution_time,
                'results': results,
                'stats': self._execution_stats.copy()
            }
            
        except Exception as e:
            self.logger.error(f"Pipeline '{pipeline_id}' failed: {e}")
            return {
                'status': 'failed',
                'pipeline_id': pipeline_id,
                'error': str(e),
                'execution_time': time.time() - start_time
            }
    
    async def _execute_task_batches(self, execution_order: List[List[str]], 
                                   pipeline_id: str, 
                                   shared_state: Dict[str, Any]) -> Dict[str, Any]:
        """Execute tasks in dependency-resolved batches."""
        all_results = {}
        
        for batch_idx, task_batch in enumerate(execution_order):
            self.logger.debug(f"Executing batch {batch_idx + 1} with {len(task_batch)} tasks")
            
            # Execute all tasks in current batch concurrently
            batch_futures = []
            for task_id in task_batch:
                context = self._create_execution_context(task_id, pipeline_id, shared_state)
                future = asyncio.create_task(self._execute_single_task(task_id, context))
                batch_futures.append((task_id, future))
            
            # Wait for all tasks in batch to complete
            batch_results = {}
            for task_id, future in batch_futures:
                try:
                    result = await future
                    batch_results[task_id] = result
                    # Update shared state with task results
                    shared_state[f'task_{task_id}_result'] = result
                except Exception as e:
                    self.logger.error(f"Task '{task_id}' failed: {e}")
                    batch_results[task_id] = {'status': 'failed', 'error': str(e)}
            
            all_results.update(batch_results)
        
        return all_results
    
    async def _execute_single_task(self, task_id: str, context: ExecutionContext) -> Any:
        """Execute a single task with all necessary context."""
        task_start = time.time()
        
        try:
            # Check circuit breaker
            if context.circuit_breaker.is_open():
                raise Exception(f"Circuit breaker open for task '{task_id}'")
            
            # Get task plugin
            plugin = context.plugin_registry.get_plugin(task_id)
            if not plugin:
                raise Exception(f"No plugin found for task '{task_id}'")
            
            # Execute with retry mechanism
            result = await context.retry_mechanism.execute_with_retry(
                lambda: plugin.execute(context.shared_state)
            )
            
            # Record success metrics
            duration = time.time() - task_start
            context.metrics_collector.record_task_success(task_id, duration)
            context.circuit_breaker.record_success()
            
            self.logger.debug(f"Task '{task_id}' completed in {duration:.2f}s")
            return result
            
        except Exception as e:
            duration = time.time() - task_start
            context.metrics_collector.record_task_failure(task_id, duration, str(e))
            context.circuit_breaker.record_failure()
            raise e
    
    def _update_execution_stats(self, execution_time: float):
        """Update internal performance statistics."""
        self._execution_stats['tasks_completed'] += 1
        self._execution_stats['total_execution_time'] += execution_time
        self._execution_stats['avg_task_duration'] = (
            self._execution_stats['total_execution_time'] / 
            self._execution_stats['tasks_completed']
        )
    
    def get_performance_metrics(self) -> Dict[str, Any]:
        """Get current performance metrics."""
        return {
            **self._execution_stats,
            'circuit_breaker_state': self._circuit_breaker.get_state(),
            'active_workers': self.max_workers,
            'profiling_enabled': self.enable_profiling
        }
    
    def shutdown(self):
        """Clean shutdown of executor resources."""
        self.thread_pool.shutdown(wait=True)
        self.logger.info("Pipeline executor shut down successfully")
