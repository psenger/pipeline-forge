"""
Execution node for distributed pipeline processing.

Represents a single execution node in the distributed system that can
process tasks and communicate with the scheduler and coordinator.
"""

import asyncio
import logging
import platform
import psutil
import time
from dataclasses import dataclass, field
from typing import Dict, Optional, Any, Callable, Awaitable
from uuid import uuid4

from ..core.task import Task, TaskStatus
from ..core.executor import TaskExecutor
from .scheduler import WorkStealingScheduler, TaskItem


@dataclass
class NodeStats:
    """Statistics for an execution node."""
    cpu_percent: float = 0.0
    memory_percent: float = 0.0
    tasks_completed: int = 0
    tasks_failed: int = 0
    tasks_running: int = 0
    uptime_seconds: float = 0.0
    last_heartbeat: float = field(default_factory=time.time)


@dataclass
class NodeInfo:
    """Information about an execution node."""
    node_id: str
    hostname: str
    platform: str
    cpu_count: int
    memory_gb: float
    max_concurrent_tasks: int
    stats: NodeStats = field(default_factory=NodeStats)


class ExecutionNode:
    """Distributed execution node for processing pipeline tasks."""
    
    def __init__(
        self,
        node_id: Optional[str] = None,
        max_concurrent_tasks: int = 4,
        heartbeat_interval: float = 30.0,
        task_timeout: float = 300.0
    ):
        self.node_id = node_id or str(uuid4())
        self.max_concurrent_tasks = max_concurrent_tasks
        self.heartbeat_interval = heartbeat_interval
        self.task_timeout = task_timeout
        
        self.logger = logging.getLogger(f"{__name__}.{self.node_id}")
        
        # Node info
        self.info = NodeInfo(
            node_id=self.node_id,
            hostname=platform.node(),
            platform=platform.platform(),
            cpu_count=psutil.cpu_count(),
            memory_gb=psutil.virtual_memory().total / (1024**3),
            max_concurrent_tasks=max_concurrent_tasks
        )
        
        # Runtime state
        self._running = False
        self._start_time = time.time()
        self._current_tasks: Dict[str, asyncio.Task] = {}
        self._scheduler: Optional[WorkStealingScheduler] = None
        self._executor = TaskExecutor()
        
        # Callbacks
        self._on_task_complete: Optional[Callable[[str, Any], Awaitable[None]]] = None
        self._on_task_failed: Optional[Callable[[str, Exception], Awaitable[None]]] = None
        self._on_heartbeat: Optional[Callable[[NodeInfo], Awaitable[None]]] = None
    
    def set_scheduler(self, scheduler: WorkStealingScheduler) -> None:
        """Set the work stealing scheduler."""
        self._scheduler = scheduler
    
    def set_callbacks(
        self,
        on_task_complete: Optional[Callable[[str, Any], Awaitable[None]]] = None,
        on_task_failed: Optional[Callable[[str, Exception], Awaitable[None]]] = None,
        on_heartbeat: Optional[Callable[[NodeInfo], Awaitable[None]]] = None
    ) -> None:
        """Set callback functions for node events."""
        self._on_task_complete = on_task_complete
        self._on_task_failed = on_task_failed
        self._on_heartbeat = on_heartbeat
    
    async def start(self) -> None:
        """Start the execution node."""
        if self._running:
            return
        
        self._running = True
        self._start_time = time.time()
        
        if self._scheduler:
            await self._scheduler.register_node(self.node_id)
        
        self.logger.info(f"Started execution node {self.node_id}")
        
        # Start background tasks
        asyncio.create_task(self._task_processing_loop())
        asyncio.create_task(self._heartbeat_loop())
        asyncio.create_task(self._stats_update_loop())
    
    async def stop(self) -> None:
        """Stop the execution node."""
        if not self._running:
            return
        
        self._running = False
        
        # Cancel running tasks
        for task_id, task_handle in list(self._current_tasks.items()):
            if not task_handle.done():
                task_handle.cancel()
                try:
                    await task_handle
                except asyncio.CancelledError:
                    pass
        
        self._current_tasks.clear()
        
        if self._scheduler:
            await self._scheduler.unregister_node(self.node_id)
        
        self.logger.info(f"Stopped execution node {self.node_id}")
    
    async def _task_processing_loop(self) -> None:
        """Main task processing loop."""
        while self._running:
            try:
                # Check if we can accept more tasks
                if len(self._current_tasks) >= self.max_concurrent_tasks:
                    await asyncio.sleep(0.1)
                    continue
                
                # Get next task from scheduler
                if not self._scheduler:
                    await asyncio.sleep(1.0)
                    continue
                
                task_item = await self._scheduler.get_task(self.node_id)
                if not task_item:
                    await asyncio.sleep(0.5)
                    continue
                
                # Process the task
                task_handle = asyncio.create_task(
                    self._process_task(task_item)
                )
                self._current_tasks[task_item.task.id] = task_handle
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.logger.error(f"Error in task processing loop: {e}")
                await asyncio.sleep(1.0)
    
    async def _process_task(self, task_item: TaskItem) -> None:
        """Process a single task."""
        task = task_item.task
        task_id = task.id
        
        try:
            self.logger.debug(f"Processing task {task_id}")
            
            # Execute the task with timeout
            result = await asyncio.wait_for(
                self._executor.execute_task(task),
                timeout=self.task_timeout
            )
            
            # Mark as completed
            if self._scheduler:
                await self._scheduler.mark_task_completed(task_id)
            
            # Update stats
            self.info.stats.tasks_completed += 1
            
            # Notify callback
            if self._on_task_complete:
                await self._on_task_complete(task_id, result)
            
            self.logger.debug(f"Completed task {task_id}")
            
        except asyncio.TimeoutError:
            error = f"Task {task_id} timed out after {self.task_timeout}s"
            self.logger.error(error)
            await self._handle_task_failure(task_id, TimeoutError(error))
            
        except Exception as e:
            self.logger.error(f"Task {task_id} failed: {e}")
            await self._handle_task_failure(task_id, e)
            
        finally:
            # Clean up
            if task_id in self._current_tasks:
                del self._current_tasks[task_id]
    
    async def _handle_task_failure(self, task_id: str, error: Exception) -> None:
        """Handle task failure."""
        # Mark as failed in scheduler
        if self._scheduler:
            await self._scheduler.mark_task_failed(task_id, retry=True)
        
        # Update stats
        self.info.stats.tasks_failed += 1
        
        # Notify callback
        if self._on_task_failed:
            await self._on_task_failed(task_id, error)
    
    async def _heartbeat_loop(self) -> None:
        """Send periodic heartbeats."""
        while self._running:
            try:
                self.info.stats.last_heartbeat = time.time()
                
                if self._on_heartbeat:
                    await self._on_heartbeat(self.info)
                
                await asyncio.sleep(self.heartbeat_interval)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.logger.error(f"Error in heartbeat loop: {e}")
                await asyncio.sleep(self.heartbeat_interval)
    
    async def _stats_update_loop(self) -> None:
        """Update node statistics periodically."""
        while self._running:
            try:
                # Update system stats
                self.info.stats.cpu_percent = psutil.cpu_percent(interval=1)
                self.info.stats.memory_percent = psutil.virtual_memory().percent
                self.info.stats.tasks_running = len(self._current_tasks)
                self.info.stats.uptime_seconds = time.time() - self._start_time
                
                await asyncio.sleep(5.0)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.logger.error(f"Error updating stats: {e}")
                await asyncio.sleep(5.0)
    
    def get_status(self) -> Dict[str, Any]:
        """Get current node status."""
        return {
            'node_id': self.node_id,
            'running': self._running,
            'info': {
                'hostname': self.info.hostname,
                'platform': self.info.platform,
                'cpu_count': self.info.cpu_count,
                'memory_gb': self.info.memory_gb,
                'max_concurrent_tasks': self.info.max_concurrent_tasks
            },
            'stats': {
                'cpu_percent': self.info.stats.cpu_percent,
                'memory_percent': self.info.stats.memory_percent,
                'tasks_completed': self.info.stats.tasks_completed,
                'tasks_failed': self.info.stats.tasks_failed,
                'tasks_running': self.info.stats.tasks_running,
                'uptime_seconds': self.info.stats.uptime_seconds,
                'last_heartbeat': self.info.stats.last_heartbeat
            },
            'current_tasks': list(self._current_tasks.keys())
        }
