"""Pipeline Forge - An intelligent CLI framework for data processing pipelines.

Provides comprehensive tools for building, orchestrating, and monitoring
complex data processing pipelines with real-time visualization and
distributed execution capabilities.
"""

from .core.pipeline import Pipeline
from .core.task import Task
from .core.config import Config
from .cli.main import main

__version__ = "1.0.0"
__author__ = "Pipeline Forge Team"
__description__ = "Intelligent CLI framework for data processing pipelines"

__all__ = [
    "Pipeline",
    "Task",
    "Config",
    "main",
]