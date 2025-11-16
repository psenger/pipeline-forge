"""Plugin registry for managing loaded plugins."""

from typing import Dict, Type, Optional, List
from .base import BasePlugin


class PluginRegistry:
    """Central registry for managing plugins."""
    
    def __init__(self):
        self._plugins: Dict[str, Type[BasePlugin]] = {}
        self._instances: Dict[str, BasePlugin] = {}
    
    def register(self, plugin_class: Type[BasePlugin], name: Optional[str] = None) -> None:
        """Register a plugin class."""
        plugin_name = name or plugin_class.__name__
        
        if not issubclass(plugin_class, BasePlugin):
            raise ValueError(f"Plugin {plugin_name} must inherit from BasePlugin")
        
        self._plugins[plugin_name] = plugin_class
    
    def get_plugin_class(self, name: str) -> Optional[Type[BasePlugin]]:
        """Get plugin class by name."""
        return self._plugins.get(name)
    
    def create_instance(self, name: str, config: Optional[dict] = None) -> BasePlugin:
        """Create plugin instance with configuration."""
        plugin_class = self.get_plugin_class(name)
        if not plugin_class:
            raise ValueError(f"Plugin '{name}' not found in registry")
        
        instance = plugin_class(config)
        
        if not instance.validate_config():
            raise ValueError(f"Invalid configuration for plugin '{name}'")
        
        instance.initialize()
        self._instances[f"{name}_{id(instance)}"] = instance
        return instance
    
    def list_plugins(self) -> List[str]:
        """List all registered plugin names."""
        return list(self._plugins.keys())
    
    def cleanup_instances(self) -> None:
        """Cleanup all plugin instances."""
        for instance in self._instances.values():
            try:
                instance.cleanup()
            except Exception:
                pass  # Log error in real implementation
        self._instances.clear()


# Global plugin registry instance
registry = PluginRegistry()
