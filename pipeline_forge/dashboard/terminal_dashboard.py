"""Terminal-based dashboard for real-time pipeline monitoring."""

import time
import threading
from typing import Dict, List, Optional
from dataclasses import dataclass
from enum import Enum


class TaskStatus(Enum):
    """Task execution status enumeration."""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class TaskMetrics:
    """Metrics for a single task."""
    name: str
    status: TaskStatus
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    duration: Optional[float] = None
    error_message: Optional[str] = None
    retry_count: int = 0


class TerminalDashboard:
    """Real-time terminal dashboard for pipeline monitoring."""
    
    def __init__(self, refresh_interval: float = 1.0):
        self.refresh_interval = refresh_interval
        self._task_metrics: Dict[str, TaskMetrics] = {}
        self._pipeline_start_time: Optional[float] = None
        self._is_running = False
        self._display_thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
    
    def start(self, pipeline_name: str) -> None:
        """Start the dashboard display."""
        self._pipeline_start_time = time.time()
        self._is_running = True
        self._display_thread = threading.Thread(
            target=self._display_loop,
            args=(pipeline_name,),
            daemon=True
        )
        self._display_thread.start()
    
    def stop(self) -> None:
        """Stop the dashboard display."""
        self._is_running = False
        if self._display_thread:
            self._display_thread.join(timeout=2.0)
    
    def update_task_status(self, task_name: str, status: TaskStatus, 
                          error_message: Optional[str] = None) -> None:
        """Update the status of a task."""
        with self._lock:
            if task_name not in self._task_metrics:
                self._task_metrics[task_name] = TaskMetrics(task_name, status)
            else:
                self._task_metrics[task_name].status = status
                
            current_time = time.time()
            task_metric = self._task_metrics[task_name]
            
            if status == TaskStatus.RUNNING and task_metric.start_time is None:
                task_metric.start_time = current_time
            elif status in [TaskStatus.COMPLETED, TaskStatus.FAILED]:
                task_metric.end_time = current_time
                if task_metric.start_time:
                    task_metric.duration = current_time - task_metric.start_time
                    
            if error_message:
                task_metric.error_message = error_message
    
    def increment_retry(self, task_name: str) -> None:
        """Increment retry count for a task."""
        with self._lock:
            if task_name in self._task_metrics:
                self._task_metrics[task_name].retry_count += 1
    
    def _display_loop(self, pipeline_name: str) -> None:
        """Main display loop running in separate thread."""
        while self._is_running:
            self._render_dashboard(pipeline_name)
            time.sleep(self.refresh_interval)
    
    def _render_dashboard(self, pipeline_name: str) -> None:
        """Render the current dashboard state."""
        # Clear screen
        print("\033[2J\033[H", end="")
        
        # Header
        print(f"🚀 Pipeline Forge - {pipeline_name}")
        print("=" * 60)
        
        # Pipeline summary
        elapsed = time.time() - (self._pipeline_start_time or time.time())
        print(f"⏱️  Elapsed: {elapsed:.1f}s")
        
        with self._lock:
            total_tasks = len(self._task_metrics)
            completed = sum(1 for m in self._task_metrics.values() 
                          if m.status == TaskStatus.COMPLETED)
            failed = sum(1 for m in self._task_metrics.values() 
                        if m.status == TaskStatus.FAILED)
            running = sum(1 for m in self._task_metrics.values() 
                         if m.status == TaskStatus.RUNNING)
        
        print(f"📊 Tasks: {total_tasks} total, {completed} completed, "
              f"{running} running, {failed} failed")
        print()
        
        # Task details
        print("Task Details:")
        print("-" * 60)
        
        with self._lock:
            for task_name, metrics in self._task_metrics.items():
                status_emoji = self._get_status_emoji(metrics.status)
                duration_str = f"{metrics.duration:.1f}s" if metrics.duration else "--"
                retry_str = f"(retry {metrics.retry_count})" if metrics.retry_count > 0 else ""
                
                print(f"{status_emoji} {task_name:<20} {duration_str:<8} {retry_str}")
                
                if metrics.error_message:
                    print(f"   ❌ Error: {metrics.error_message}")
    
    def _get_status_emoji(self, status: TaskStatus) -> str:
        """Get emoji representation for task status."""
        emoji_map = {
            TaskStatus.PENDING: "⏳",
            TaskStatus.RUNNING: "⚡",
            TaskStatus.COMPLETED: "✅",
            TaskStatus.FAILED: "❌",
            TaskStatus.SKIPPED: "⏭️"
        }
        return emoji_map.get(status, "❓")
