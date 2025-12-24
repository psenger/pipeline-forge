"""Tests for pipeline_forge.core.config module."""

import os
import pytest
import yaml

from pipeline_forge.core.config import Config


class TestConfig:
    """Tests for Config class."""

    def test_config_default_values(self):
        """Config should have sensible defaults."""
        config = Config()

        assert config.get("max_workers") == 4
        assert config.get("retry_attempts") == 3
        assert config.get("log_level") == "INFO"
        assert config.get("distributed_mode") is False

    def test_config_load_from_file(self, sample_config_yaml):
        """Config should load values from YAML file."""
        config = Config(sample_config_yaml)

        assert config.get("max_workers") == 4
        assert config.get("retry_attempts") == 3
        assert config.get("log_level") == "DEBUG"

    def test_config_file_not_found(self, temp_dir):
        """Config should raise FileNotFoundError for missing file."""
        with pytest.raises(FileNotFoundError):
            Config(temp_dir / "nonexistent.yaml")

    def test_config_invalid_yaml(self, temp_dir):
        """Config should raise error for invalid YAML."""
        invalid_file = temp_dir / "invalid.yaml"
        invalid_file.write_text("invalid: yaml: content: [")

        with pytest.raises(yaml.YAMLError):
            Config(invalid_file)

    def test_config_get_with_default(self):
        """Config.get should return default for missing keys."""
        config = Config()

        assert config.get("nonexistent_key") is None
        assert config.get("nonexistent_key", "default") == "default"

    def test_config_set(self):
        """Config.set should update configuration."""
        config = Config()

        config.set("custom_key", "custom_value")
        assert config.get("custom_key") == "custom_value"

    def test_config_dictionary_access(self):
        """Config should support dictionary-style access."""
        config = Config()

        assert config["max_workers"] == 4

        config["custom_key"] = "value"
        assert config["custom_key"] == "value"

    def test_config_dictionary_key_error(self):
        """Config should raise KeyError for missing keys with [] access."""
        config = Config()

        with pytest.raises(KeyError):
            _ = config["nonexistent_key"]

    def test_config_to_dict(self):
        """Config.to_dict should return complete configuration."""
        config = Config()
        config.set("custom_key", "custom_value")

        result = config.to_dict()

        assert isinstance(result, dict)
        assert result["max_workers"] == 4
        assert result["custom_key"] == "custom_value"

    def test_config_from_environment(self, monkeypatch):
        """Config should load values from environment variables."""
        monkeypatch.setenv("PIPELINE_FORGE_MAX_WORKERS", "8")
        monkeypatch.setenv("PIPELINE_FORGE_LOG_LEVEL", "DEBUG")

        config = Config()

        assert config.get("max_workers") == 8
        assert config.get("log_level") == "DEBUG"

    def test_config_env_boolean_conversion(self, monkeypatch):
        """Config should convert boolean env vars correctly."""
        monkeypatch.setenv("PIPELINE_FORGE_DISTRIBUTED_MODE", "true")

        config = Config()

        assert config.get("distributed_mode") is True

    def test_config_env_int_conversion(self, monkeypatch):
        """Config should convert integer env vars correctly."""
        monkeypatch.setenv("PIPELINE_FORGE_NODE_PORT", "9090")

        config = Config()

        assert config.get("node_port") == 9090

    def test_config_file_overrides_defaults(self, temp_dir):
        """File configuration should override defaults."""
        config_data = {"max_workers": 16, "log_level": "ERROR"}
        config_file = temp_dir / "config.yaml"
        with config_file.open("w") as f:
            yaml.dump(config_data, f)

        config = Config(config_file)

        assert config.get("max_workers") == 16
        assert config.get("log_level") == "ERROR"
        # Default value should still be accessible
        assert config.get("retry_attempts") == 3

    def test_config_empty_file(self, temp_dir):
        """Config should handle empty YAML file."""
        empty_file = temp_dir / "empty.yaml"
        empty_file.write_text("")

        config = Config(empty_file)

        # Should still have defaults
        assert config.get("max_workers") == 4
