import asyncio
import logging
import time
from pathlib import Path
from typing import Dict, List, Optional, Any, Union
from enum import Enum
from dataclasses import dataclass, field

import yaml
from typing import TYPE_CHECKING

from .task import Task
from .dependency_resolver import DependencyResolver
from .executor import Executor
from ..dashboard.metrics_collector import MetricsCollector

if TYPE_CHECKING:
    from ..dashboard.terminal_dashboard import TerminalDashboard


class PipelineState(Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    PAUSED = "paused"
    CORRUPTED = "corrupted"


@dataclass
class PipelineSnapshot:
    """Immutable snapshot of pipeline state for recovery purposes"""
    pipeline_id: str
    state: PipelineState
    task_states: Dict[str, str]
    completed_tasks: List[str]
    failed_tasks: List[str]
    timestamp: float
    execution_metadata: Dict[str, Any] = field(default_factory=dict)


class Pipeline:
    def __init__(self, name: str, config: Dict[str, Any]):
        self.name = name
        self.config = config
        self.tasks: Dict[str, Task] = {}
        self.state = PipelineState.PENDING
        self.dependency_resolver = DependencyResolver()
        self.executor = Executor()
        self.metrics_collector = MetricsCollector()
        self.logger = logging.getLogger(f"pipeline.{name}")
        
        # State recovery and corruption handling
        self.snapshots: List[PipelineSnapshot] = []
        self.max_snapshots = 10
        self.state_lock = asyncio.Lock()
        self.recovery_attempts = 0
        self.max_recovery_attempts = 3
        
        # Execution tracking
        self.start_time: Optional[float] = None
        self.end_time: Optional[float] = None
        self.completed_tasks: List[str] = []
        self.failed_tasks: List[str] = []
        
        self._load_tasks()

    @classmethod
    def from_file(cls, path: Union[str, Path], config: Optional[Any] = None) -> "Pipeline":
        """Load a pipeline from a YAML file.

        Args:
            path: Path to the pipeline YAML file
            config: Optional configuration object

        Returns:
            Pipeline instance
        """
        path = Path(path)
        if not path.exists():
            raise FileNotFoundError(f"Pipeline file not found: {path}")

        with open(path, "r") as f:
            pipeline_config = yaml.safe_load(f)

        name = pipeline_config.get("name", path.stem)
        return cls(name=name, config=pipeline_config)

    def validate(self) -> List[str]:
        """Validate the pipeline configuration.

        Returns:
            List of validation error messages (empty if valid)
        """
        errors = []

        # Check required fields
        if not self.name:
            errors.append("Pipeline name is required")

        if not self.tasks:
            errors.append("Pipeline must have at least one task")

        # Check for circular dependencies
        try:
            self.dependency_resolver.resolve_dependencies(list(self.tasks.values()))
        except Exception as e:
            errors.append(f"Dependency error: {e}")

        # Validate each task
        for task_name, task in self.tasks.items():
            if not task.name:
                errors.append(f"Task missing name")
            if not task.command and not task.func:
                errors.append(f"Task '{task_name}' has no command or function")

            # Check dependencies exist
            for dep in task.dependencies:
                if dep not in self.tasks:
                    errors.append(f"Task '{task_name}' depends on unknown task '{dep}'")

        return errors

    def _load_tasks(self):
        """Load tasks from configuration"""
        tasks_config = self.config.get('tasks', [])
        for task_config in tasks_config:
            task = Task(
                name=task_config['name'],
                command=task_config.get('command', ''),
                dependencies=task_config.get('dependencies', []),
                config=task_config
            )
            self.tasks[task.name] = task
    
    async def _create_snapshot(self) -> PipelineSnapshot:
        """Create an immutable snapshot of current pipeline state"""
        task_states = {}
        for task_name, task in self.tasks.items():
            task_states[task_name] = task.state.value if hasattr(task, 'state') else 'pending'
        
        return PipelineSnapshot(
            pipeline_id=self.name,
            state=self.state,
            task_states=task_states,
            completed_tasks=self.completed_tasks.copy(),
            failed_tasks=self.failed_tasks.copy(),
            timestamp=time.time(),
            execution_metadata={
                'start_time': self.start_time,
                'end_time': self.end_time,
                'recovery_attempts': self.recovery_attempts
            }
        )
    
    async def _save_snapshot(self):
        """Save current state snapshot and manage snapshot history"""
        try:
            snapshot = await self._create_snapshot()
            self.snapshots.append(snapshot)
            
            # Keep only the most recent snapshots
            if len(self.snapshots) > self.max_snapshots:
                self.snapshots = self.snapshots[-self.max_snapshots:]
                
            self.logger.debug(f"Saved pipeline snapshot at {snapshot.timestamp}")
        except Exception as e:
            self.logger.error(f"Failed to create pipeline snapshot: {e}")
    
    async def _detect_state_corruption(self) -> bool:
        """Detect if pipeline state has been corrupted"""
        try:
            # Check for inconsistent task states
            running_tasks = [name for name, task in self.tasks.items() 
                           if hasattr(task, 'state') and task.state.value == 'running']
            
            if self.state == PipelineState.COMPLETED and running_tasks:
                self.logger.warning(f"State corruption detected: pipeline completed but tasks still running: {running_tasks}")
                return True
            
            # Check for circular dependency violations
            if self.state == PipelineState.RUNNING:
                try:
                    self.dependency_resolver.resolve_dependencies(list(self.tasks.values()))
                except Exception as e:
                    self.logger.warning(f"Dependency resolution failed during execution: {e}")
                    return True
            
            # Check for orphaned completed tasks
            if len(self.completed_tasks) > len(self.tasks):
                self.logger.warning("State corruption detected: more completed tasks than total tasks")
                return True
            
            return False
        except Exception as e:
            self.logger.error(f"Error during state corruption detection: {e}")
            return True
    
    async def _recover_from_corruption(self) -> bool:
        """Attempt to recover from corrupted state using snapshots"""
        if not self.snapshots:
            self.logger.error("No snapshots available for recovery")
            return False
        
        self.recovery_attempts += 1
        if self.recovery_attempts > self.max_recovery_attempts:
            self.logger.error(f"Maximum recovery attempts ({self.max_recovery_attempts}) exceeded")
            return False
        
        # Find the most recent non-corrupted snapshot
        for snapshot in reversed(self.snapshots[:-1]):  # Skip the current corrupted snapshot
            try:
                self.logger.info(f"Attempting recovery from snapshot at {snapshot.timestamp}")
                
                # Restore pipeline state
                self.state = snapshot.state
                self.completed_tasks = snapshot.completed_tasks.copy()
                self.failed_tasks = snapshot.failed_tasks.copy()
                
                # Restore task states
                for task_name, task_state in snapshot.task_states.items():
                    if task_name in self.tasks:
                        # Reset task state (implementation depends on Task class)
                        pass
                
                # Restore metadata
                metadata = snapshot.execution_metadata
                self.start_time = metadata.get('start_time')
                self.end_time = metadata.get('end_time')
                
                self.logger.info(f"Successfully recovered pipeline state from snapshot")
                return True
                
            except Exception as e:
                self.logger.warning(f"Failed to recover from snapshot at {snapshot.timestamp}: {e}")
                continue
        
        self.logger.error("All recovery attempts from snapshots failed")
        return False
    
    async def execute(self, dashboard: Optional["TerminalDashboard"] = None) -> bool:
        """Execute the pipeline with state corruption detection and recovery.

        Args:
            dashboard: Optional terminal dashboard for real-time monitoring
        """
        async with self.state_lock:
            try:
                # Initial snapshot
                await self._save_snapshot()

                self.state = PipelineState.RUNNING
                self.start_time = time.time()
                self.logger.info(f"Starting pipeline execution: {self.name}")

                # Start dashboard if provided
                if dashboard:
                    from ..dashboard.terminal_dashboard import TaskStatus as DashboardTaskStatus
                    dashboard.start(self.name)
                    # Register all tasks as pending
                    for task_name in self.tasks:
                        dashboard.update_task_status(task_name, DashboardTaskStatus.PENDING)
                
                # Resolve dependencies
                try:
                    execution_order = self.dependency_resolver.resolve_dependencies(list(self.tasks.values()))
                except Exception as e:
                    self.logger.error(f"Dependency resolution failed: {e}")
                    self.state = PipelineState.FAILED
                    return False
                
                # Execute tasks
                for task in execution_order:
                    # Check for corruption before each task
                    if await self._detect_state_corruption():
                        self.logger.error("Pipeline state corruption detected during execution")
                        self.state = PipelineState.CORRUPTED
                        
                        if await self._recover_from_corruption():
                            self.logger.info("Pipeline state recovered, continuing execution")
                            continue
                        else:
                            self.logger.error("Pipeline recovery failed, aborting execution")
                            return False
                    
                    try:
                        self.logger.info(f"Executing task: {task.name}")

                        # Update dashboard - task starting
                        if dashboard:
                            dashboard.update_task_status(task.name, DashboardTaskStatus.RUNNING)

                        success = await self.executor.execute_task(task)

                        if success:
                            self.completed_tasks.append(task.name)
                            self.logger.info(f"Task completed: {task.name}")
                            if dashboard:
                                dashboard.update_task_status(task.name, DashboardTaskStatus.COMPLETED)
                        else:
                            self.failed_tasks.append(task.name)
                            self.logger.error(f"Task failed: {task.name}")
                            if dashboard:
                                dashboard.update_task_status(task.name, DashboardTaskStatus.FAILED)
                            self.state = PipelineState.FAILED
                            if dashboard:
                                dashboard.stop()
                            return False
                        
                        # Save snapshot after each task
                        await self._save_snapshot()
                        
                    except Exception as e:
                        self.logger.error(f"Error executing task {task.name}: {e}")
                        self.failed_tasks.append(task.name)
                        self.state = PipelineState.FAILED
                        return False
                
                # Final state check
                if await self._detect_state_corruption():
                    self.logger.error("Pipeline state corruption detected after execution")
                    self.state = PipelineState.CORRUPTED
                    return False
                
                self.state = PipelineState.COMPLETED
                self.end_time = time.time()
                self.logger.info(f"Pipeline execution completed: {self.name}")

                # Stop dashboard
                if dashboard:
                    dashboard.stop()

                # Final snapshot
                await self._save_snapshot()
                return True
                
            except Exception as e:
                self.logger.error(f"Unexpected error during pipeline execution: {e}")
                self.state = PipelineState.FAILED
                if dashboard:
                    dashboard.stop()
                return False
    
    def get_execution_summary(self) -> Dict[str, Any]:
        """Get comprehensive execution summary including recovery information"""
        duration = None
        if self.start_time and self.end_time:
            duration = self.end_time - self.start_time
        
        return {
            'name': self.name,
            'state': self.state.value,
            'total_tasks': len(self.tasks),
            'completed_tasks': len(self.completed_tasks),
            'failed_tasks': len(self.failed_tasks),
            'duration': duration,
            'recovery_attempts': self.recovery_attempts,
            'snapshots_count': len(self.snapshots),
            'start_time': self.start_time,
            'end_time': self.end_time
        }