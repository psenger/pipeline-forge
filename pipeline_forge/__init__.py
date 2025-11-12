"""
Pipeline Forge - An intelligent CLI framework for data processing pipelines.

This package provides tools for building, orchestrating, and monitoring
complex data processing workflows with real-time visualization.
"""

__version__ = "0.1.0"
__author__ = "Pipeline Forge Team"
__email__ = "team@pipeline-forge.com"

from .core.pipeline import Pipeline
from .core.executor import PipelineExecutor
from .core.monitor import PipelineMonitor

__all__ = [
    "Pipeline",
    "PipelineExecutor", 
    "PipelineMonitor",
]