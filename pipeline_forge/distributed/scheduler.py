"""
Work stealing scheduler for distributed task execution.

Implements a work-stealing algorithm to balance load across execution nodes
and ensure optimal resource utilization in distributed environments.
"""

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Any
from uuid import uuid4

from ..core.task import Task


@dataclass
class TaskItem:
    """Wrapper for tasks in the scheduler queue."""
    task: Task
    priority: int = 0
    enqueued_at: float = field(default_factory=time.time)
    attempts: int = 0
    node_id: Optional[str] = None


class WorkStealingScheduler:
    """Work-stealing scheduler for distributed task execution."""
    
    def __init__(self, max_steal_attempts: int = 3, steal_threshold: int = 2):
        self.logger = logging.getLogger(__name__)
        self.max_steal_attempts = max_steal_attempts
        self.steal_threshold = steal_threshold
        
        # Task queues per node
        self._node_queues: Dict[str, deque] = {}
        self._node_locks: Dict[str, asyncio.Lock] = {}
        
        # Global state
        self._active_nodes: Set[str] = set()
        self._task_assignments: Dict[str, str] = {}  # task_id -> node_id
        self._completed_tasks: Set[str] = set()
        self._failed_tasks: Set[str] = set()
        
        # Metrics
        self._steal_attempts = 0
        self._successful_steals = 0
        self._total_tasks_processed = 0
    
    async def register_node(self, node_id: str) -> None:
        """Register a new execution node."""
        if node_id not in self._node_queues:
            self._node_queues[node_id] = deque()
            self._node_locks[node_id] = asyncio.Lock()
            self._active_nodes.add(node_id)
            self.logger.info(f"Registered node: {node_id}")
    
    async def unregister_node(self, node_id: str) -> None:
        """Unregister an execution node and redistribute its tasks."""
        if node_id in self._active_nodes:
            self._active_nodes.discard(node_id)
            
            # Redistribute remaining tasks
            async with self._node_locks.get(node_id, asyncio.Lock()):
                remaining_tasks = list(self._node_queues.get(node_id, []))
                if node_id in self._node_queues:
                    del self._node_queues[node_id]
                if node_id in self._node_locks:
                    del self._node_locks[node_id]
            
            if remaining_tasks:
                await self._redistribute_tasks(remaining_tasks)
            
            self.logger.info(f"Unregistered node: {node_id}, redistributed {len(remaining_tasks)} tasks")
    
    async def submit_task(self, task: Task, priority: int = 0) -> None:
        """Submit a task for execution."""
        if not self._active_nodes:
            raise RuntimeError("No active nodes available for task execution")
        
        task_item = TaskItem(task=task, priority=priority)
        
        # Find node with smallest queue
        target_node = min(self._active_nodes, 
                         key=lambda n: len(self._node_queues.get(n, [])))
        
        async with self._node_locks[target_node]:
            # Insert by priority (higher priority first)
            queue = self._node_queues[target_node]
            inserted = False
            for i, item in enumerate(queue):
                if priority > item.priority:
                    queue.insert(i, task_item)
                    inserted = True
                    break
            
            if not inserted:
                queue.append(task_item)
        
        self._task_assignments[task.id] = target_node
        self.logger.debug(f"Submitted task {task.id} to node {target_node}")
    
    async def get_task(self, node_id: str) -> Optional[TaskItem]:
        """Get next task for execution by a specific node."""
        if node_id not in self._active_nodes:
            return None
        
        # First try to get task from own queue
        async with self._node_locks[node_id]:
            queue = self._node_queues[node_id]
            if queue:
                task_item = queue.popleft()
                task_item.node_id = node_id
                return task_item
        
        # If own queue is empty, try work stealing
        return await self._attempt_work_steal(node_id)
    
    async def _attempt_work_steal(self, requesting_node: str) -> Optional[TaskItem]:
        """Attempt to steal work from other nodes."""
        self._steal_attempts += 1
        
        # Find nodes with more tasks than threshold
        candidate_nodes = []
        for node_id in self._active_nodes:
            if node_id != requesting_node:
                queue_size = len(self._node_queues.get(node_id, []))
                if queue_size > self.steal_threshold:
                    candidate_nodes.append((node_id, queue_size))
        
        # Sort by queue size (descending)
        candidate_nodes.sort(key=lambda x: x[1], reverse=True)
        
        for node_id, _ in candidate_nodes[:self.max_steal_attempts]:
            async with self._node_locks[node_id]:
                queue = self._node_queues[node_id]
                if len(queue) > self.steal_threshold:
                    # Steal from the end (lowest priority tasks)
                    stolen_task = queue.pop()
                    stolen_task.node_id = requesting_node
                    
                    # Update assignment
                    self._task_assignments[stolen_task.task.id] = requesting_node
                    
                    self._successful_steals += 1
                    self.logger.debug(
                        f"Node {requesting_node} stole task {stolen_task.task.id} from {node_id}"
                    )
                    return stolen_task
        
        return None
    
    async def _redistribute_tasks(self, tasks: List[TaskItem]) -> None:
        """Redistribute tasks across available nodes."""
        if not self._active_nodes or not tasks:
            return
        
        nodes = list(self._active_nodes)
        node_index = 0
        
        for task_item in tasks:
            target_node = nodes[node_index % len(nodes)]
            
            async with self._node_locks[target_node]:
                self._node_queues[target_node].append(task_item)
            
            self._task_assignments[task_item.task.id] = target_node
            node_index += 1
    
    async def mark_task_completed(self, task_id: str) -> None:
        """Mark a task as completed."""
        self._completed_tasks.add(task_id)
        self._total_tasks_processed += 1
        if task_id in self._task_assignments:
            del self._task_assignments[task_id]
        
        self.logger.debug(f"Marked task {task_id} as completed")
    
    async def mark_task_failed(self, task_id: str, retry: bool = True) -> None:
        """Mark a task as failed."""
        if not retry:
            self._failed_tasks.add(task_id)
            if task_id in self._task_assignments:
                del self._task_assignments[task_id]
        
        self.logger.debug(f"Marked task {task_id} as failed (retry={retry})")
    
    def get_metrics(self) -> Dict[str, Any]:
        """Get scheduler performance metrics."""
        total_queued = sum(len(queue) for queue in self._node_queues.values())
        steal_success_rate = (
            self._successful_steals / max(self._steal_attempts, 1) * 100
        )
        
        return {
            'active_nodes': len(self._active_nodes),
            'total_queued_tasks': total_queued,
            'completed_tasks': len(self._completed_tasks),
            'failed_tasks': len(self._failed_tasks),
            'total_processed': self._total_tasks_processed,
            'steal_attempts': self._steal_attempts,
            'successful_steals': self._successful_steals,
            'steal_success_rate': steal_success_rate,
            'node_queue_sizes': {
                node_id: len(queue) 
                for node_id, queue in self._node_queues.items()
            }
        }
    
    async def get_status(self) -> Dict[str, Any]:
        """Get current scheduler status."""
        return {
            'scheduler_type': 'work_stealing',
            'metrics': self.get_metrics(),
            'active_nodes': list(self._active_nodes),
            'pending_assignments': len(self._task_assignments)
        }
