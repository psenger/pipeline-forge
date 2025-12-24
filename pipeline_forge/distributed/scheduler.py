"""Enhanced distributed scheduler with work stealing algorithm.

Coordinates task distribution across multiple nodes with fault tolerance.
"""

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any
from enum import Enum

logger = logging.getLogger(__name__)


class SchedulerState(Enum):
    """Scheduler state enumeration."""

    IDLE = "idle"
    RUNNING = "running"
    STOPPED = "stopped"


@dataclass
class NodeInfo:
    """Information about a registered node."""

    node_id: str
    host: str
    port: int
    active: bool = True
    last_seen: float = field(default_factory=time.time)
    current_load: int = 0
    max_capacity: int = 4


@dataclass
class SchedulerConfig:
    """Configuration for the scheduler."""

    steal_threshold: int = 2
    max_steal_attempts: int = 3
    backoff_base_ms: int = 100
    heartbeat_interval: float = 5.0
    node_timeout: float = 30.0


class Scheduler:
    """Distributed scheduler with work stealing support."""

    def __init__(self, config: Optional[SchedulerConfig] = None):
        """Initialize the scheduler.

        Args:
            config: Scheduler configuration
        """
        self.config = config or SchedulerConfig()
        self.nodes: Dict[str, NodeInfo] = {}
        self.state = SchedulerState.IDLE
        self.steal_attempts: Dict[str, int] = {}
        self._lock = asyncio.Lock()
        self._work_stealing_task: Optional[asyncio.Task] = None

        logger.info(
            f"Scheduler initialized with steal_threshold={self.config.steal_threshold}"
        )

    async def start(self) -> None:
        """Start the scheduler."""
        async with self._lock:
            if self.state == SchedulerState.RUNNING:
                return

            self.state = SchedulerState.RUNNING
            self._work_stealing_task = asyncio.create_task(self._work_stealing_loop())
            logger.info("Scheduler started")

    async def stop(self) -> None:
        """Stop the scheduler."""
        async with self._lock:
            if self.state != SchedulerState.RUNNING:
                return

            self.state = SchedulerState.STOPPED
            if self._work_stealing_task:
                self._work_stealing_task.cancel()
                try:
                    await self._work_stealing_task
                except asyncio.CancelledError:
                    pass
            logger.info("Scheduler stopped")

    async def add_node(self, node_id: str, host: str, port: int) -> bool:
        """Add a node to the scheduler.

        Args:
            node_id: Unique node identifier
            host: Node host address
            port: Node port

        Returns:
            True if node was added, False if already exists
        """
        async with self._lock:
            if node_id in self.nodes:
                logger.warning(f"Node {node_id} already exists")
                return False

            self.nodes[node_id] = NodeInfo(
                node_id=node_id,
                host=host,
                port=port,
            )
            logger.info(f"Node {node_id} added to cluster")
            return True

    async def remove_node(self, node_id: str) -> bool:
        """Remove a node from the scheduler.

        Args:
            node_id: Node identifier to remove

        Returns:
            True if node was removed, False if not found
        """
        async with self._lock:
            if node_id not in self.nodes:
                logger.warning(f"Node {node_id} not found")
                return False

            del self.nodes[node_id]
            self.steal_attempts.pop(node_id, None)
            logger.info(f"Node {node_id} removed from cluster")
            return True

    async def schedule_task(self, task: Any) -> Optional[str]:
        """Schedule a task to a node.

        Args:
            task: Task to schedule

        Returns:
            Node ID the task was assigned to, or None if no nodes available
        """
        async with self._lock:
            node_id = await self._select_target_node()
            if not node_id:
                logger.error("No nodes available for scheduling")
                return None

            node = self.nodes[node_id]
            node.current_load += 1

            task_id = getattr(task, "id", getattr(task, "name", str(id(task))))
            logger.debug(f"Task {task_id} scheduled to node {node_id}")
            return node_id

    async def _select_target_node(self) -> Optional[str]:
        """Select the best node for task assignment.

        Returns:
            Node ID or None if no nodes available
        """
        active_nodes = self._get_active_nodes()
        if not active_nodes:
            return None

        # Simple load-based selection: pick node with lowest load
        min_load = float("inf")
        selected = None

        for node_id in active_nodes:
            node = self.nodes[node_id]
            if node.current_load < min_load:
                min_load = node.current_load
                selected = node_id

        return selected

    def _get_active_nodes(self) -> List[str]:
        """Get list of active node IDs.

        Returns:
            List of active node IDs
        """
        current_time = time.time()
        return [
            node_id
            for node_id, node in self.nodes.items()
            if node.active
            and (current_time - node.last_seen) < self.config.node_timeout
        ]

    async def record_heartbeat(self, node_id: str) -> None:
        """Record a heartbeat from a node.

        Args:
            node_id: Node that sent heartbeat
        """
        async with self._lock:
            if node_id in self.nodes:
                self.nodes[node_id].last_seen = time.time()
                self.nodes[node_id].active = True

    async def record_task_completion(self, node_id: str) -> None:
        """Record task completion on a node.

        Args:
            node_id: Node that completed a task
        """
        async with self._lock:
            if node_id in self.nodes:
                self.nodes[node_id].current_load = max(
                    0, self.nodes[node_id].current_load - 1
                )

    async def _work_stealing_loop(self) -> None:
        """Background loop for work stealing."""
        while self.state == SchedulerState.RUNNING:
            try:
                await self._attempt_work_stealing()
                await asyncio.sleep(1.0)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in work stealing loop: {e}")

    async def _attempt_work_stealing(self) -> None:
        """Attempt to steal work from busy nodes."""
        async with self._lock:
            node_loads = [
                (node_id, node.current_load)
                for node_id, node in self.nodes.items()
                if node.active
            ]

            if len(node_loads) < 2:
                return

            # Sort by load
            node_loads.sort(key=lambda x: x[1])
            idle_node, idle_load = node_loads[0]
            busy_node, busy_load = node_loads[-1]

            # Check if imbalance exceeds threshold
            if busy_load - idle_load >= self.config.steal_threshold:
                await self._steal_work(idle_node, busy_node)

    async def _steal_work(self, idle_node: str, busy_node: str) -> bool:
        """Steal work from busy node to idle node.

        Args:
            idle_node: Node to receive work
            busy_node: Node to steal from

        Returns:
            True if steal was successful
        """
        attempts = self.steal_attempts.get(idle_node, 0)
        if attempts >= self.config.max_steal_attempts:
            return False

        # In a real implementation, this would coordinate with the work queue
        logger.debug(f"Attempting to steal work from {busy_node} to {idle_node}")

        # Simulate steal (in real implementation, would interact with work queue)
        self.steal_attempts[idle_node] = attempts + 1
        return True

    def get_cluster_stats(self) -> Dict[str, Any]:
        """Get cluster statistics.

        Returns:
            Dictionary of cluster stats
        """
        active_nodes = self._get_active_nodes()
        total_load = sum(self.nodes[n].current_load for n in active_nodes)

        return {
            "total_nodes": len(self.nodes),
            "active_nodes": len(active_nodes),
            "total_load": total_load,
            "scheduler_state": self.state.value,
            "steal_threshold": self.config.steal_threshold,
            "node_stats": {
                node_id: {
                    "active": node.active,
                    "load": node.current_load,
                    "last_seen": node.last_seen,
                }
                for node_id, node in self.nodes.items()
            },
        }
