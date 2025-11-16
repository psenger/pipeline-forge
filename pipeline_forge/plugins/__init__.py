"""Plugin system for PipelineForge."""

from .loader import PluginLoader
from .registry import PluginRegistry
from .base import BasePlugin, TransformPlugin, ConnectorPlugin

__all__ = ['PluginLoader', 'PluginRegistry', 'BasePlugin', 'TransformPlugin', 'ConnectorPlugin']
