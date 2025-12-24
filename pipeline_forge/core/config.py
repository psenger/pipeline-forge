"""Configuration management for pipeline execution."""

import os
from pathlib import Path
from typing import Any, Dict, Optional, Union

import yaml


class Config:
    """Manages configuration settings for pipeline execution.
    
    Handles loading, validation, and access to configuration parameters
    from YAML files and environment variables.
    """

    def __init__(self, config_path: Optional[Union[str, Path]] = None) -> None:
        """Initialize configuration manager.
        
        Args:
            config_path: Path to YAML configuration file
        """
        self._config: Dict[str, Any] = {}
        self._defaults: Dict[str, Any] = {
            "max_workers": 4,
            "retry_attempts": 3,
            "retry_delay": 1.0,
            "circuit_breaker_threshold": 5,
            "dashboard_refresh_rate": 0.5,
            "log_level": "INFO",
            "distributed_mode": False,
            "node_port": 8080,
            "metrics_enabled": True,
        }
        
        if config_path:
            self.load_from_file(config_path)
        self._load_from_env()

    def load_from_file(self, config_path: Union[str, Path]) -> None:
        """Load configuration from YAML file.
        
        Args:
            config_path: Path to configuration file
            
        Raises:
            FileNotFoundError: If configuration file doesn't exist
            yaml.YAMLError: If YAML parsing fails
        """
        path = Path(config_path)
        if not path.exists():
            raise FileNotFoundError(f"Configuration file not found: {path}")
            
        with path.open('r', encoding='utf-8') as file:
            try:
                file_config = yaml.safe_load(file)
                if file_config:
                    self._config.update(file_config)
            except yaml.YAMLError as e:
                raise yaml.YAMLError(f"Error parsing configuration file: {e}")

    def _load_from_env(self) -> None:
        """Load configuration from environment variables.
        
        Environment variables should be prefixed with PIPELINE_FORGE_
        """
        prefix = "PIPELINE_FORGE_"
        env_mapping = {
            f"{prefix}MAX_WORKERS": "max_workers",
            f"{prefix}RETRY_ATTEMPTS": "retry_attempts",
            f"{prefix}LOG_LEVEL": "log_level",
            f"{prefix}DISTRIBUTED_MODE": "distributed_mode",
            f"{prefix}NODE_PORT": "node_port",
        }
        
        for env_var, config_key in env_mapping.items():
            value = os.getenv(env_var)
            if value is not None:
                # Type conversion based on default type
                default_value = self._defaults.get(config_key)
                if isinstance(default_value, bool):
                    self._config[config_key] = value.lower() in ('true', '1', 'yes')
                elif isinstance(default_value, int):
                    self._config[config_key] = int(value)
                elif isinstance(default_value, float):
                    self._config[config_key] = float(value)
                else:
                    self._config[config_key] = value

    def get(self, key: str, default: Any = None) -> Any:
        """Get configuration value.
        
        Args:
            key: Configuration key
            default: Default value if key not found
            
        Returns:
            Configuration value or default
        """
        return self._config.get(key, self._defaults.get(key, default))

    def set(self, key: str, value: Any) -> None:
        """Set configuration value.
        
        Args:
            key: Configuration key
            value: Value to set
        """
        self._config[key] = value

    def to_dict(self) -> Dict[str, Any]:
        """Return configuration as dictionary.
        
        Returns:
            Complete configuration dictionary
        """
        result = self._defaults.copy()
        result.update(self._config)
        return result

    def __getitem__(self, key: str) -> Any:
        """Allow dictionary-style access to configuration.
        
        Args:
            key: Configuration key
            
        Returns:
            Configuration value
            
        Raises:
            KeyError: If key not found
        """
        if key in self._config:
            return self._config[key]
        elif key in self._defaults:
            return self._defaults[key]
        else:
            raise KeyError(f"Configuration key '{key}' not found")

    def __setitem__(self, key: str, value: Any) -> None:
        """Allow dictionary-style setting of configuration.

        Args:
            key: Configuration key
            value: Value to set
        """
        self._config[key] = value


# Alias for backwards compatibility
PipelineConfig = Config