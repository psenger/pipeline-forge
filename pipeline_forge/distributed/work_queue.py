"""Thread-safe work queue implementation with work stealing support.

Handles distributed task allocation across nodes.
"""

import asyncio
import logging
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Set, Deque

logger = logging.getLogger(__name__)


@dataclass
class WorkQueueStats:
    """Statistics for a work queue."""

    queued: int = 0
    pending: int = 0
    completed: int = 0
    failed: int = 0
    node_id: str = ""
    steal_enabled: bool = True


class WorkQueue:
    """Thread-safe work queue with work stealing support."""

    def __init__(self, node_id: str = "local", steal_enabled: bool = True):
        """Initialize the work queue.

        Args:
            node_id: Identifier for this node
            steal_enabled: Whether work stealing is enabled
        """
        self.node_id = node_id
        self.steal_enabled = steal_enabled
        self._queue: Deque[Any] = deque()
        self._pending: Set[str] = set()
        self._completed: Set[str] = set()
        self._failed: Set[str] = set()
        self._lock = asyncio.Lock()

        logger.info(f"WorkQueue initialized for node {node_id}")

    async def enqueue_task(self, task: Any) -> bool:
        """Add a task to the queue.

        Args:
            task: Task to enqueue (must have 'id' attribute)

        Returns:
            True if task was enqueued successfully
        """
        async with self._lock:
            self._queue.append(task)
            task_id = getattr(task, "id", getattr(task, "name", str(id(task))))
            logger.debug(f"Task {task_id} enqueued on node {self.node_id}")
            return True

    async def dequeue_task(self) -> Optional[Any]:
        """Remove and return a task from the queue.

        Returns:
            Task if available, None if queue is empty
        """
        async with self._lock:
            if not self._queue:
                return None

            task = self._queue.popleft()
            task_id = getattr(task, "id", getattr(task, "name", str(id(task))))
            self._pending.add(task_id)

            logger.debug(f"Task {task_id} dequeued on node {self.node_id}")
            return task

    async def steal_task(self) -> Optional[Any]:
        """Attempt to steal a task from this queue.

        Called by other nodes to steal work. Steals from the end of the queue
        to minimize contention with local dequeue operations.

        Returns:
            Stolen task if available and stealing enabled, None otherwise
        """
        if not self.steal_enabled:
            logger.debug(f"Work stealing disabled on node {self.node_id}")
            return None

        # Try to acquire lock without blocking
        if self._lock.locked():
            logger.debug(f"Queue busy on node {self.node_id}, cannot steal")
            return None

        async with self._lock:
            # Don't steal if queue has 1 or fewer tasks
            if len(self._queue) <= 1:
                return None

            # Steal from the end of the queue
            task = self._queue.pop()
            task_id = getattr(task, "id", getattr(task, "name", str(id(task))))

            logger.debug(f"Task {task_id} stolen from node {self.node_id}")
            return task

    async def mark_completed(self, task_id: str) -> None:
        """Mark a task as completed.

        Args:
            task_id: ID of the completed task
        """
        async with self._lock:
            self._pending.discard(task_id)
            self._completed.add(task_id)
            logger.debug(f"Task {task_id} marked as completed on node {self.node_id}")

    async def mark_failed(self, task_id: str, reason: Optional[str] = None) -> None:
        """Mark a task as failed.

        Args:
            task_id: ID of the failed task
            reason: Optional failure reason
        """
        async with self._lock:
            self._pending.discard(task_id)
            self._failed.add(task_id)
            logger.warning(
                f"Task {task_id} failed on node {self.node_id}: {reason or 'unknown'}"
            )

    async def requeue_task(self, task: Any, priority: bool = False) -> bool:
        """Re-add a task to the queue (for retries).

        Args:
            task: Task to requeue
            priority: If True, add to front of queue

        Returns:
            True if task was requeued successfully
        """
        async with self._lock:
            task_id = getattr(task, "id", getattr(task, "name", str(id(task))))
            self._pending.discard(task_id)
            self._failed.discard(task_id)

            if priority:
                self._queue.appendleft(task)
            else:
                self._queue.append(task)

            logger.debug(f"Task {task_id} requeued on node {self.node_id}")
            return True

    def get_stats(self) -> WorkQueueStats:
        """Get queue statistics.

        Returns:
            WorkQueueStats with current queue state
        """
        return WorkQueueStats(
            queued=len(self._queue),
            pending=len(self._pending),
            completed=len(self._completed),
            failed=len(self._failed),
            node_id=self.node_id,
            steal_enabled=self.steal_enabled,
        )

    def get_stats_dict(self) -> Dict[str, Any]:
        """Get queue statistics as dictionary.

        Returns:
            Dictionary with current queue state
        """
        stats = self.get_stats()
        return {
            "queued": stats.queued,
            "pending": stats.pending,
            "completed": stats.completed,
            "failed": stats.failed,
            "node_id": stats.node_id,
            "steal_enabled": stats.steal_enabled,
        }

    @property
    def queue_length(self) -> int:
        """Get the current queue length."""
        return len(self._queue)

    @property
    def is_empty(self) -> bool:
        """Check if the queue is empty."""
        return len(self._queue) == 0

    def set_steal_enabled(self, enabled: bool) -> None:
        """Enable or disable work stealing.

        Args:
            enabled: Whether work stealing should be enabled
        """
        self.steal_enabled = enabled
        logger.info(
            f"Work stealing {'enabled' if enabled else 'disabled'} "
            f"on node {self.node_id}"
        )

    async def clear(self) -> int:
        """Clear all tasks from the queue.

        Returns:
            Number of tasks cleared
        """
        async with self._lock:
            count = len(self._queue)
            self._queue.clear()
            logger.info(f"Cleared {count} tasks from queue on node {self.node_id}")
            return count

    async def get_pending_tasks(self) -> Set[str]:
        """Get set of pending task IDs.

        Returns:
            Set of task IDs currently being processed
        """
        async with self._lock:
            return self._pending.copy()

    async def get_failed_tasks(self) -> Set[str]:
        """Get set of failed task IDs.

        Returns:
            Set of task IDs that have failed
        """
        async with self._lock:
            return self._failed.copy()
