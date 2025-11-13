"""Metrics collection and aggregation for pipeline monitoring."""

import time
from typing import Dict, List, Optional, Any
from dataclasses import dataclass, field
from collections import defaultdict, deque
import threading


@dataclass
class PerformanceMetrics:
    """Performance metrics for tasks and pipelines."""
    execution_time: float
    memory_usage: Optional[float] = None
    cpu_usage: Optional[float] = None
    throughput: Optional[float] = None
    error_rate: float = 0.0
    retry_count: int = 0


@dataclass
class SystemMetrics:
    """System-level metrics."""
    timestamp: float
    cpu_percent: float
    memory_percent: float
    disk_io: Dict[str, float] = field(default_factory=dict)
    network_io: Dict[str, float] = field(default_factory=dict)


class MetricsCollector:
    """Collects and aggregates metrics for pipeline execution."""
    
    def __init__(self, history_size: int = 1000):
        self.history_size = history_size
        self._task_metrics: Dict[str, List[PerformanceMetrics]] = defaultdict(list)
        self._system_metrics: deque = deque(maxlen=history_size)
        self._bottlenecks: List[Dict[str, Any]] = []
        self._lock = threading.Lock()
    
    def record_task_metrics(self, task_name: str, metrics: PerformanceMetrics) -> None:
        """Record performance metrics for a task."""
        with self._lock:
            self._task_metrics[task_name].append(metrics)
            # Keep only recent metrics
            if len(self._task_metrics[task_name]) > self.history_size:
                self._task_metrics[task_name] = self._task_metrics[task_name][-self.history_size:]
    
    def record_system_metrics(self, metrics: SystemMetrics) -> None:
        """Record system-level metrics."""
        with self._lock:
            self._system_metrics.append(metrics)
    
    def get_task_statistics(self, task_name: str) -> Optional[Dict[str, float]]:
        """Get statistical summary for a task."""
        with self._lock:
            if task_name not in self._task_metrics or not self._task_metrics[task_name]:
                return None
            
            metrics_list = self._task_metrics[task_name]
            execution_times = [m.execution_time for m in metrics_list]
            error_rates = [m.error_rate for m in metrics_list]
            retry_counts = [m.retry_count for m in metrics_list]
            
            return {
                "avg_execution_time": sum(execution_times) / len(execution_times),
                "min_execution_time": min(execution_times),
                "max_execution_time": max(execution_times),
                "total_executions": len(metrics_list),
                "avg_error_rate": sum(error_rates) / len(error_rates),
                "total_retries": sum(retry_counts)
            }
    
    def detect_bottlenecks(self, threshold_percentile: float = 95.0) -> List[Dict[str, Any]]:
        """Detect performance bottlenecks in the pipeline."""
        bottlenecks = []
        
        with self._lock:
            for task_name, metrics_list in self._task_metrics.items():
                if len(metrics_list) < 5:  # Need minimum samples
                    continue
                
                execution_times = [m.execution_time for m in metrics_list]
                execution_times.sort()
                
                # Calculate percentile threshold
                index = int(len(execution_times) * threshold_percentile / 100)
                threshold_time = execution_times[min(index, len(execution_times) - 1)]
                
                # Check if recent executions exceed threshold
                recent_metrics = metrics_list[-10:]  # Last 10 executions
                slow_executions = [m for m in recent_metrics if m.execution_time > threshold_time]
                
                if len(slow_executions) >= len(recent_metrics) * 0.5:  # 50% of recent are slow
                    bottlenecks.append({
                        "task_name": task_name,
                        "type": "slow_execution",
                        "avg_time": sum(m.execution_time for m in slow_executions) / len(slow_executions),
                        "threshold": threshold_time,
                        "severity": "high" if len(slow_executions) == len(recent_metrics) else "medium"
                    })
                
                # Check for high error rates
                recent_error_rate = sum(m.error_rate for m in recent_metrics) / len(recent_metrics)
                if recent_error_rate > 0.1:  # 10% error rate threshold
                    bottlenecks.append({
                        "task_name": task_name,
                        "type": "high_error_rate",
                        "error_rate": recent_error_rate,
                        "severity": "high" if recent_error_rate > 0.25 else "medium"
                    })
        
        self._bottlenecks = bottlenecks
        return bottlenecks
    
    def get_pipeline_summary(self) -> Dict[str, Any]:
        """Get overall pipeline performance summary."""
        with self._lock:
            total_tasks = len(self._task_metrics)
            total_executions = sum(len(metrics) for metrics in self._task_metrics.values())
            
            if total_executions == 0:
                return {"total_tasks": 0, "total_executions": 0}
            
            all_execution_times = []
            total_errors = 0
            total_retries = 0
            
            for metrics_list in self._task_metrics.values():
                for metrics in metrics_list:
                    all_execution_times.append(metrics.execution_time)
                    total_errors += metrics.error_rate
                    total_retries += metrics.retry_count
            
            return {
                "total_tasks": total_tasks,
                "total_executions": total_executions,
                "avg_execution_time": sum(all_execution_times) / len(all_execution_times),
                "total_errors": total_errors,
                "total_retries": total_retries,
                "bottlenecks_detected": len(self._bottlenecks)
            }
    
    def clear_metrics(self) -> None:
        """Clear all collected metrics."""
        with self._lock:
            self._task_metrics.clear()
            self._system_metrics.clear()
            self._bottlenecks.clear()
