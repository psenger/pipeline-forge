"""Main CLI entry point for Pipeline Forge."""

import argparse
import logging
import sys
from pathlib import Path
from typing import List, Optional

from ..core.config import Config
from ..core.pipeline import Pipeline
from ..dashboard.terminal_dashboard import TerminalDashboard


def setup_logging(level: str = "INFO") -> None:
    """Configure logging for the application.
    
    Args:
        level: Logging level (DEBUG, INFO, WARNING, ERROR)
    """
    logging.basicConfig(
        level=getattr(logging, level.upper()),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )


def create_parser() -> argparse.ArgumentParser:
    """Create and configure argument parser.
    
    Returns:
        Configured argument parser
    """
    parser = argparse.ArgumentParser(
        prog="pipeline-forge",
        description="Intelligent CLI framework for data processing pipelines",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""Examples:
  pipeline-forge run pipeline.yaml
  pipeline-forge validate --config config.yaml pipeline.yaml
  pipeline-forge dashboard --port 8080
"""
    )
    
    parser.add_argument(
        "--version",
        action="version",
        version="%(prog)s 1.0.0"
    )
    
    parser.add_argument(
        "--config", "-c",
        type=Path,
        help="Path to configuration file"
    )
    
    parser.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="Set logging level (default: INFO)"
    )
    
    subparsers = parser.add_subparsers(
        dest="command",
        help="Available commands",
        metavar="{run,validate,dashboard,init}"
    )
    
    # Run command
    run_parser = subparsers.add_parser(
        "run",
        help="Execute a pipeline"
    )
    run_parser.add_argument(
        "pipeline_file",
        type=Path,
        help="Path to pipeline YAML file"
    )
    run_parser.add_argument(
        "--dashboard", "-d",
        action="store_true",
        help="Show terminal dashboard during execution"
    )
    run_parser.add_argument(
        "--distributed",
        action="store_true",
        help="Enable distributed execution mode"
    )
    
    # Validate command
    validate_parser = subparsers.add_parser(
        "validate",
        help="Validate pipeline definition"
    )
    validate_parser.add_argument(
        "pipeline_file",
        type=Path,
        help="Path to pipeline YAML file"
    )
    
    # Dashboard command
    dashboard_parser = subparsers.add_parser(
        "dashboard",
        help="Start standalone dashboard"
    )
    dashboard_parser.add_argument(
        "--port", "-p",
        type=int,
        default=8080,
        help="Dashboard port (default: 8080)"
    )
    
    # Init command
    init_parser = subparsers.add_parser(
        "init",
        help="Initialize new pipeline project"
    )
    init_parser.add_argument(
        "name",
        help="Project name"
    )
    
    return parser


def cmd_run(args: argparse.Namespace, config: Config) -> int:
    """Execute pipeline command.

    Args:
        args: Parsed command line arguments
        config: Configuration instance

    Returns:
        Exit code (0 for success, 1 for error)
    """
    import asyncio

    async def run_pipeline():
        pipeline = Pipeline.from_file(args.pipeline_file, config)

        if args.dashboard:
            dashboard = TerminalDashboard()
            success = await pipeline.execute(dashboard=dashboard)
        else:
            success = await pipeline.execute()

        return 0 if success else 1

    try:
        if not args.pipeline_file.exists():
            print(f"Error: Pipeline file not found: {args.pipeline_file}")
            return 1

        return asyncio.run(run_pipeline())

    except Exception as e:
        print(f"Error executing pipeline: {e}")
        logging.exception("Pipeline execution failed")
        return 1


def cmd_validate(args: argparse.Namespace, config: Config) -> int:
    """Validate pipeline command.
    
    Args:
        args: Parsed command line arguments
        config: Configuration instance
        
    Returns:
        Exit code (0 for success, 1 for error)
    """
    try:
        if not args.pipeline_file.exists():
            print(f"Error: Pipeline file not found: {args.pipeline_file}")
            return 1
            
        pipeline = Pipeline.from_file(args.pipeline_file, config)
        errors = pipeline.validate()
        
        if errors:
            print("Pipeline validation failed:")
            for error in errors:
                print(f"  - {error}")
            return 1
        else:
            print("Pipeline validation successful")
            return 0
            
    except Exception as e:
        print(f"Error validating pipeline: {e}")
        logging.exception("Pipeline validation failed")
        return 1


def cmd_dashboard(args: argparse.Namespace, config: Config) -> int:
    """Start dashboard command.
    
    Args:
        args: Parsed command line arguments
        config: Configuration instance
        
    Returns:
        Exit code (0 for success, 1 for error)
    """
    try:
        dashboard = TerminalDashboard()
        print(f"Starting dashboard on port {args.port}...")
        dashboard.start_server(port=args.port)
        return 0
    except Exception as e:
        print(f"Error starting dashboard: {e}")
        logging.exception("Dashboard startup failed")
        return 1


def cmd_init(args: argparse.Namespace, config: Config) -> int:
    """Initialize project command.
    
    Args:
        args: Parsed command line arguments
        config: Configuration instance
        
    Returns:
        Exit code (0 for success, 1 for error)
    """
    try:
        project_dir = Path(args.name)
        project_dir.mkdir(exist_ok=True)
        
        # Create basic pipeline template
        pipeline_content = """name: {}
version: "1.0"

tasks:
  - name: example_task
    type: shell
    command: echo "Hello from Pipeline Forge!"
    
dependencies: []
""".format(args.name)
        
        (project_dir / "pipeline.yaml").write_text(pipeline_content)
        
        # Create config template
        config_content = """max_workers: 4
retry_attempts: 3
log_level: INFO
dashboard_refresh_rate: 0.5
"""
        
        (project_dir / "config.yaml").write_text(config_content)
        
        print(f"Initialized pipeline project in {project_dir}")
        print("Files created:")
        print(f"  - {project_dir / 'pipeline.yaml'}")
        print(f"  - {project_dir / 'config.yaml'}")
        
        return 0
    except Exception as e:
        print(f"Error initializing project: {e}")
        logging.exception("Project initialization failed")
        return 1


def main(argv: Optional[List[str]] = None) -> int:
    """Main CLI entry point.
    
    Args:
        argv: Command line arguments (defaults to sys.argv[1:])
        
    Returns:
        Exit code (0 for success, non-zero for error)
    """
    parser = create_parser()
    args = parser.parse_args(argv)
    
    # Setup logging
    setup_logging(args.log_level)
    
    # Load configuration
    try:
        config = Config(args.config) if args.config else Config()
    except Exception as e:
        print(f"Error loading configuration: {e}")
        return 1
    
    # Execute command
    command_handlers = {
        "run": cmd_run,
        "validate": cmd_validate,
        "dashboard": cmd_dashboard,
        "init": cmd_init,
    }
    
    if not args.command:
        parser.print_help()
        return 1
        
    handler = command_handlers.get(args.command)
    if handler:
        return handler(args, config)
    else:
        print(f"Unknown command: {args.command}")
        return 1


if __name__ == "__main__":
    sys.exit(main())