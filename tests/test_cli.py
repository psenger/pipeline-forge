"""Tests for pipeline_forge.cli.main module."""

import pytest
from unittest.mock import patch, MagicMock
from pathlib import Path

from pipeline_forge.cli.main import (
    create_parser,
    main,
    setup_logging,
    cmd_init,
    cmd_validate,
)


class TestCreateParser:
    """Tests for CLI argument parser."""

    def test_parser_creation(self):
        """Parser should be created successfully."""
        parser = create_parser()

        assert parser is not None
        assert parser.prog == "pipeline-forge"

    def test_version_argument(self):
        """Parser should support --version."""
        parser = create_parser()

        with pytest.raises(SystemExit) as exc_info:
            parser.parse_args(["--version"])

        assert exc_info.value.code == 0

    def test_help_argument(self):
        """Parser should support --help."""
        parser = create_parser()

        with pytest.raises(SystemExit) as exc_info:
            parser.parse_args(["--help"])

        assert exc_info.value.code == 0

    def test_log_level_argument(self):
        """Parser should support --log-level."""
        parser = create_parser()

        args = parser.parse_args(["--log-level", "DEBUG", "run", "test.yaml"])

        assert args.log_level == "DEBUG"

    def test_config_argument(self):
        """Parser should support --config."""
        parser = create_parser()

        args = parser.parse_args(["--config", "config.yaml", "run", "test.yaml"])

        assert args.config == Path("config.yaml")

    def test_run_command(self):
        """Parser should parse run command."""
        parser = create_parser()

        args = parser.parse_args(["run", "pipeline.yaml"])

        assert args.command == "run"
        assert args.pipeline_file == Path("pipeline.yaml")

    def test_run_with_dashboard(self):
        """Parser should parse run --dashboard."""
        parser = create_parser()

        args = parser.parse_args(["run", "pipeline.yaml", "--dashboard"])

        assert args.command == "run"
        assert args.dashboard is True

    def test_run_with_distributed(self):
        """Parser should parse run --distributed."""
        parser = create_parser()

        args = parser.parse_args(["run", "pipeline.yaml", "--distributed"])

        assert args.command == "run"
        assert args.distributed is True

    def test_validate_command(self):
        """Parser should parse validate command."""
        parser = create_parser()

        args = parser.parse_args(["validate", "pipeline.yaml"])

        assert args.command == "validate"
        assert args.pipeline_file == Path("pipeline.yaml")

    def test_dashboard_command(self):
        """Parser should parse dashboard command."""
        parser = create_parser()

        args = parser.parse_args(["dashboard"])

        assert args.command == "dashboard"

    def test_dashboard_with_port(self):
        """Parser should parse dashboard --port."""
        parser = create_parser()

        args = parser.parse_args(["dashboard", "--port", "9090"])

        assert args.command == "dashboard"
        assert args.port == 9090

    def test_init_command(self):
        """Parser should parse init command."""
        parser = create_parser()

        args = parser.parse_args(["init", "my_project"])

        assert args.command == "init"
        assert args.name == "my_project"


class TestSetupLogging:
    """Tests for setup_logging function."""

    def test_setup_logging_default(self):
        """setup_logging should use INFO by default."""
        # Should not raise
        setup_logging()

    def test_setup_logging_debug(self):
        """setup_logging should accept DEBUG level."""
        setup_logging("DEBUG")

    def test_setup_logging_warning(self):
        """setup_logging should accept WARNING level."""
        setup_logging("WARNING")


class TestCmdInit:
    """Tests for init command."""

    def test_init_creates_project(self, temp_dir, monkeypatch):
        """init should create project directory and files."""
        monkeypatch.chdir(temp_dir)

        args = MagicMock()
        args.name = "test_project"
        config = MagicMock()

        result = cmd_init(args, config)

        assert result == 0
        assert (temp_dir / "test_project").exists()
        assert (temp_dir / "test_project" / "pipeline.yaml").exists()
        assert (temp_dir / "test_project" / "config.yaml").exists()

    def test_init_pipeline_content(self, temp_dir, monkeypatch):
        """init should create valid pipeline.yaml."""
        import yaml
        monkeypatch.chdir(temp_dir)

        args = MagicMock()
        args.name = "my_pipeline"
        config = MagicMock()

        cmd_init(args, config)

        pipeline_file = temp_dir / "my_pipeline" / "pipeline.yaml"
        content = yaml.safe_load(pipeline_file.read_text())

        assert content["name"] == "my_pipeline"
        assert "tasks" in content


class TestCmdValidate:
    """Tests for validate command."""

    def test_validate_missing_file(self, temp_dir, capsys):
        """validate should fail for missing file."""
        args = MagicMock()
        args.pipeline_file = temp_dir / "nonexistent.yaml"
        config = MagicMock()

        result = cmd_validate(args, config)

        assert result == 1
        captured = capsys.readouterr()
        assert "not found" in captured.out


class TestMain:
    """Tests for main function."""

    def test_main_no_command(self, capsys):
        """main with no command should show help."""
        result = main([])

        assert result == 1

    def test_main_invalid_command(self, capsys):
        """main with invalid command should fail."""
        # This would be caught by argparse
        with pytest.raises(SystemExit):
            main(["invalid_command"])

    def test_main_init(self, temp_dir, monkeypatch):
        """main should handle init command."""
        monkeypatch.chdir(temp_dir)

        result = main(["init", "new_project"])

        assert result == 0
        assert (temp_dir / "new_project").exists()

    def test_main_validate_missing(self, temp_dir):
        """main should handle validate with missing file."""
        result = main(["validate", str(temp_dir / "missing.yaml")])

        assert result == 1

    def test_main_with_log_level(self, temp_dir, monkeypatch):
        """main should respect --log-level."""
        monkeypatch.chdir(temp_dir)

        result = main(["--log-level", "DEBUG", "init", "project"])

        assert result == 0

    def test_main_with_config_file(self, temp_dir, sample_config_yaml):
        """main should load config file."""
        result = main([
            "--config", str(sample_config_yaml),
            "validate", str(temp_dir / "missing.yaml")
        ])

        # Should still fail because pipeline file is missing
        assert result == 1

    def test_main_config_file_missing(self, temp_dir, capsys):
        """main should fail gracefully with missing config."""
        result = main([
            "--config", str(temp_dir / "missing_config.yaml"),
            "init", "project"
        ])

        assert result == 1
        captured = capsys.readouterr()
        assert "Error loading configuration" in captured.out
