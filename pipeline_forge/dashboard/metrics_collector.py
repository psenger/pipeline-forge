import time
import threading
from collections import defaultdict, deque
from typing import Dict, Any, List, Optional
from dataclasses import dataclass, field


@dataclass
class TaskMetric:
    """Represents metrics for a single task."""
    task_id: str
    status: str
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    duration: Optional[float] = None
    memory_usage: float = 0.0
    cpu_usage: float = 0.0
    error_message: Optional[str] = None
    retry_count: int = 0


@dataclass
class PipelineMetrics:
    """Aggregated metrics for an entire pipeline."""
    pipeline_id: str
    total_tasks: int = 0
    completed_tasks: int = 0
    failed_tasks: int = 0
    running_tasks: int = 0
    pending_tasks: int = 0
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    total_duration: Optional[float] = None
    throughput: float = 0.0  # tasks per second
    task_metrics: Dict[str, TaskMetric] = field(default_factory=dict)


class MetricsCollector:
    """Collects and manages pipeline execution metrics."""
    
    def __init__(self, max_history_size: int = 1000):
        self.max_history_size = max_history_size
        self._metrics: Dict[str, PipelineMetrics] = {}
        self._history: deque = deque(maxlen=max_history_size)
        self._lock = threading.RLock()
        self._observers: List[callable] = []
        
    def register_observer(self, callback: callable) -> None:
        """Register a callback to be notified of metric updates."""
        with self._lock:
            self._observers.append(callback)
    
    def unregister_observer(self, callback: callable) -> None:
        """Unregister a metric update observer."""
        with self._lock:
            if callback in self._observers:
                self._observers.remove(callback)
    
    def _notify_observers(self, event_type: str, data: Dict[str, Any]) -> None:
        """Notify all registered observers of metric updates."""
        for observer in self._observers:
            try:
                observer(event_type, data)
            except Exception as e:
                # Log error but don't fail the collection process
                print(f"Error notifying observer: {e}")
    
    def start_pipeline(self, pipeline_id: str, total_tasks: int) -> None:
        """Record the start of a pipeline execution."""
        with self._lock:
            metrics = PipelineMetrics(
                pipeline_id=pipeline_id,
                total_tasks=total_tasks,
                pending_tasks=total_tasks,
                start_time=time.time()
            )
            self._metrics[pipeline_id] = metrics
            self._notify_observers('pipeline_started', {
                'pipeline_id': pipeline_id,
                'total_tasks': total_tasks
            })
    
    def end_pipeline(self, pipeline_id: str) -> None:
        """Record the completion of a pipeline execution."""
        with self._lock:
            if pipeline_id in self._metrics:
                metrics = self._metrics[pipeline_id]
                metrics.end_time = time.time()
                if metrics.start_time:
                    metrics.total_duration = metrics.end_time - metrics.start_time
                    if metrics.total_duration > 0:
                        metrics.throughput = metrics.completed_tasks / metrics.total_duration
                
                # Archive completed pipeline metrics
                self._history.append(dict(metrics.__dict__))
                self._notify_observers('pipeline_completed', {
                    'pipeline_id': pipeline_id,
                    'metrics': metrics
                })
    
    def start_task(self, pipeline_id: str, task_id: str) -> None:
        """Record the start of a task execution."""
        with self._lock:
            if pipeline_id not in self._metrics:
                return
            
            pipeline_metrics = self._metrics[pipeline_id]
            task_metric = TaskMetric(
                task_id=task_id,
                status='running',
                start_time=time.time()
            )
            pipeline_metrics.task_metrics[task_id] = task_metric
            pipeline_metrics.running_tasks += 1
            pipeline_metrics.pending_tasks = max(0, pipeline_metrics.pending_tasks - 1)
            
            self._notify_observers('task_started', {
                'pipeline_id': pipeline_id,
                'task_id': task_id
            })
    
    def complete_task(self, pipeline_id: str, task_id: str, 
                     memory_usage: float = 0.0, cpu_usage: float = 0.0) -> None:
        """Record the successful completion of a task."""
        with self._lock:
            if pipeline_id not in self._metrics:
                return
            
            pipeline_metrics = self._metrics[pipeline_id]
            if task_id not in pipeline_metrics.task_metrics:
                return
            
            task_metric = pipeline_metrics.task_metrics[task_id]
            task_metric.status = 'completed'
            task_metric.end_time = time.time()
            task_metric.memory_usage = memory_usage
            task_metric.cpu_usage = cpu_usage
            
            if task_metric.start_time:
                task_metric.duration = task_metric.end_time - task_metric.start_time
            
            pipeline_metrics.completed_tasks += 1
            pipeline_metrics.running_tasks = max(0, pipeline_metrics.running_tasks - 1)
            
            self._notify_observers('task_completed', {
                'pipeline_id': pipeline_id,
                'task_id': task_id,
                'duration': task_metric.duration
            })
    
    def fail_task(self, pipeline_id: str, task_id: str, error_message: str,
                  retry_count: int = 0) -> None:
        """Record the failure of a task."""
        with self._lock:
            if pipeline_id not in self._metrics:
                return
            
            pipeline_metrics = self._metrics[pipeline_id]
            if task_id not in pipeline_metrics.task_metrics:
                return
            
            task_metric = pipeline_metrics.task_metrics[task_id]
            task_metric.status = 'failed'
            task_metric.end_time = time.time()
            task_metric.error_message = error_message
            task_metric.retry_count = retry_count
            
            if task_metric.start_time:
                task_metric.duration = task_metric.end_time - task_metric.start_time
            
            pipeline_metrics.failed_tasks += 1
            pipeline_metrics.running_tasks = max(0, pipeline_metrics.running_tasks - 1)
            
            self._notify_observers('task_failed', {
                'pipeline_id': pipeline_id,
                'task_id': task_id,
                'error': error_message,
                'retry_count': retry_count
            })
    
    def get_pipeline_metrics(self, pipeline_id: str) -> Optional[PipelineMetrics]:
        """Get current metrics for a specific pipeline."""
        with self._lock:
            return self._metrics.get(pipeline_id)
    
    def get_all_metrics(self) -> Dict[str, PipelineMetrics]:
        """Get metrics for all active pipelines."""
        with self._lock:
            return dict(self._metrics)
    
    def get_task_metrics(self, pipeline_id: str, task_id: str) -> Optional[TaskMetric]:
        """Get metrics for a specific task."""
        with self._lock:
            pipeline_metrics = self._metrics.get(pipeline_id)
            if pipeline_metrics:
                return pipeline_metrics.task_metrics.get(task_id)
            return None
    
    def get_bottlenecks(self, pipeline_id: str, threshold_seconds: float = 5.0) -> List[str]:
        """Identify tasks that are taking longer than expected."""
        bottlenecks = []
        with self._lock:
            pipeline_metrics = self._metrics.get(pipeline_id)
            if not pipeline_metrics:
                return bottlenecks
            
            current_time = time.time()
            for task_id, task_metric in pipeline_metrics.task_metrics.items():
                if (task_metric.status == 'running' and 
                    task_metric.start_time and 
                    current_time - task_metric.start_time > threshold_seconds):
                    bottlenecks.append(task_id)
        
        return bottlenecks
    
    def clear_pipeline_metrics(self, pipeline_id: str) -> None:
        """Clear metrics for a specific pipeline."""
        with self._lock:
            if pipeline_id in self._metrics:
                del self._metrics[pipeline_id]
    
    def get_historical_metrics(self) -> List[Dict[str, Any]]:
        """Get historical metrics for completed pipelines."""
        with self._lock:
            return list(self._history)
