"""Base plugin classes and interfaces."""

from abc import ABC, abstractmethod
from typing import Any, Dict, Optional


class BasePlugin(ABC):
    """Base class for all plugins."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        self.config = config or {}
        self.name = self.__class__.__name__
        self.version = getattr(self.__class__, 'VERSION', '1.0.0')
    
    @abstractmethod
    def validate_config(self) -> bool:
        """Validate plugin configuration."""
        pass
    
    def initialize(self) -> None:
        """Initialize plugin resources."""
        pass
    
    def cleanup(self) -> None:
        """Cleanup plugin resources."""
        pass


class TransformPlugin(BasePlugin):
    """Base class for data transformation plugins."""
    
    @abstractmethod
    def transform(self, data: Any) -> Any:
        """Transform input data."""
        pass
    
    def get_schema(self) -> Optional[Dict[str, Any]]:
        """Return input/output schema if available."""
        return None


class ConnectorPlugin(BasePlugin):
    """Base class for data connector plugins."""
    
    @abstractmethod
    def connect(self) -> bool:
        """Establish connection to data source/sink."""
        pass
    
    @abstractmethod
    def disconnect(self) -> None:
        """Close connection."""
        pass
    
    def test_connection(self) -> bool:
        """Test connection health."""
        try:
            return self.connect()
        except Exception:
            return False
