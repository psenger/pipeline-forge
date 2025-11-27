import threading
import time
import weakref
from collections import defaultdict, deque
from typing import Dict, List, Optional, Any, Callable
from dataclasses import dataclass
import gc

@dataclass
class MetricPoint:
    """Single metric data point."""
    timestamp: float
    value: float
    tags: Dict[str, str]

@dataclass
class TaskMetrics:
    """Task execution metrics."""
    task_id: str
    duration: float
    status: str
    memory_usage: float
    cpu_usage: float
    timestamp: float

class MetricsCollector:
    """Collects and manages pipeline execution metrics."""
    
    def __init__(self, max_history: int = 1000, cleanup_interval: int = 300):
        self.max_history = max_history
        self.cleanup_interval = cleanup_interval
        self._metrics: Dict[str, deque] = defaultdict(lambda: deque(maxlen=max_history))
        self._task_metrics: Dict[str, List[TaskMetrics]] = defaultdict(list)
        self._lock = threading.RLock()
        self._cleanup_timer = None
        self._active_tasks = weakref.WeakSet()
        self._last_cleanup = time.time()
        self._observers: List[Callable] = []
        self._start_cleanup_timer()
    
    def _start_cleanup_timer(self):
        """Start periodic cleanup timer."""
        if self._cleanup_timer:
            self._cleanup_timer.cancel()
        
        self._cleanup_timer = threading.Timer(
            self.cleanup_interval, 
            self._periodic_cleanup
        )
        self._cleanup_timer.daemon = True
        self._cleanup_timer.start()
    
    def _periodic_cleanup(self):
        """Perform periodic cleanup of old metrics."""
        try:
            with self._lock:
                current_time = time.time()
                cutoff_time = current_time - (self.cleanup_interval * 3)
                
                # Clean up old task metrics
                for task_id in list(self._task_metrics.keys()):
                    metrics_list = self._task_metrics[task_id]
                    # Keep only recent metrics
                    self._task_metrics[task_id] = [
                        m for m in metrics_list 
                        if m.timestamp > cutoff_time
                    ]
                    
                    # Remove empty entries
                    if not self._task_metrics[task_id]:
                        del self._task_metrics[task_id]
                
                # Clean up metric points older than cutoff
                for metric_name in list(self._metrics.keys()):
                    metric_deque = self._metrics[metric_name]
                    # Create new deque with only recent points
                    new_deque = deque(
                        (point for point in metric_deque 
                         if point.timestamp > cutoff_time),
                        maxlen=self.max_history
                    )
                    
                    if new_deque:
                        self._metrics[metric_name] = new_deque
                    else:
                        del self._metrics[metric_name]
                
                self._last_cleanup = current_time
                
                # Force garbage collection
                gc.collect()
                
        except Exception as e:
            # Log error but don't crash
            print(f"Metrics cleanup error: {e}")
        finally:
            # Restart timer
            self._start_cleanup_timer()
    
    def record_metric(self, name: str, value: float, tags: Optional[Dict[str, str]] = None):
        """Record a metric data point."""
        with self._lock:
            point = MetricPoint(
                timestamp=time.time(),
                value=value,
                tags=tags or {}
            )
            
            self._metrics[name].append(point)
            
            # Notify observers
            for observer in self._observers:
                try:
                    observer(name, point)
                except Exception:
                    # Remove failed observers
                    self._observers.remove(observer)
    
    def record_task_metrics(self, task_id: str, duration: float, status: str, 
                           memory_usage: float = 0.0, cpu_usage: float = 0.0):
        """Record task execution metrics."""
        with self._lock:
            metrics = TaskMetrics(
                task_id=task_id,
                duration=duration,
                status=status,
                memory_usage=memory_usage,
                cpu_usage=cpu_usage,
                timestamp=time.time()
            )
            
            task_metrics_list = self._task_metrics[task_id]
            task_metrics_list.append(metrics)
            
            # Keep only recent metrics per task
            if len(task_metrics_list) > 100:
                self._task_metrics[task_id] = task_metrics_list[-50:]
    
    def get_metric_history(self, name: str, limit: Optional[int] = None) -> List[MetricPoint]:
        """Get historical data for a metric."""
        with self._lock:
            if name not in self._metrics:
                return []
            
            points = list(self._metrics[name])
            if limit:
                return points[-limit:]
            return points
    
    def get_task_metrics(self, task_id: Optional[str] = None) -> Dict[str, List[TaskMetrics]]:
        """Get task execution metrics."""
        with self._lock:
            if task_id:
                return {task_id: self._task_metrics.get(task_id, [])}
            return dict(self._task_metrics)
    
    def get_current_stats(self) -> Dict[str, Any]:
        """Get current metrics statistics."""
        with self._lock:
            stats = {
                'total_metrics': len(self._metrics),
                'total_task_records': sum(len(metrics) for metrics in self._task_metrics.values()),
                'active_tasks': len(self._active_tasks),
                'last_cleanup': self._last_cleanup,
                'memory_usage_mb': self._estimate_memory_usage()
            }
            return stats
    
    def _estimate_memory_usage(self) -> float:
        """Estimate memory usage of stored metrics."""
        # Rough estimation
        total_points = sum(len(deque_obj) for deque_obj in self._metrics.values())
        total_task_metrics = sum(len(metrics) for metrics in self._task_metrics.values())
        
        # Estimate bytes per point (rough calculation)
        point_size = 100  # MetricPoint with tags
        task_metric_size = 150  # TaskMetrics object
        
        total_bytes = (total_points * point_size) + (total_task_metrics * task_metric_size)
        return total_bytes / (1024 * 1024)  # Convert to MB
    
    def add_observer(self, callback: Callable[[str, MetricPoint], None]):
        """Add metric update observer."""
        with self._lock:
            self._observers.append(callback)
    
    def register_active_task(self, task_ref):
        """Register an active task for tracking."""
        with self._lock:
            self._active_tasks.add(task_ref)
    
    def clear_all_metrics(self):
        """Clear all stored metrics (for testing/reset)."""
        with self._lock:
            self._metrics.clear()
            self._task_metrics.clear()
            self._active_tasks.clear()
            gc.collect()
    
    def shutdown(self):
        """Shutdown metrics collector and cleanup resources."""
        with self._lock:
            if self._cleanup_timer:
                self._cleanup_timer.cancel()
                self._cleanup_timer = None
            
            self.clear_all_metrics()
            self._observers.clear()
