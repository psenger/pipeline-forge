#!/usr/bin/env python3
"""
Main CLI entry point for Pipeline Forge.

Provides command-line interface for running, validating, and monitoring
data processing pipelines.
"""

import argparse
import sys
from pathlib import Path

from ..core.pipeline import Pipeline
from ..core.executor import PipelineExecutor
from ..core.monitor import PipelineMonitor
from ..utils.logger import setup_logger


def create_parser():
    """Create and configure argument parser."""
    parser = argparse.ArgumentParser(
        prog="pipeline-forge",
        description="Intelligent CLI framework for data processing pipelines"
    )
    parser.add_argument("--version", action="version", version="%(prog)s 0.1.0")
    parser.add_argument("-v", "--verbose", action="store_true", 
                       help="Enable verbose logging")
    
    subparsers = parser.add_subparsers(dest="command", help="Available commands")
    
    # Run command
    run_parser = subparsers.add_parser("run", help="Execute a pipeline")
    run_parser.add_argument("pipeline_file", type=Path, 
                           help="Path to pipeline YAML file")
    run_parser.add_argument("--dashboard", action="store_true",
                           help="Show real-time dashboard")
    run_parser.add_argument("--nodes", type=int, default=1,
                           help="Number of execution nodes")
    run_parser.add_argument("--retry-limit", type=int, default=3,
                           help="Maximum retry attempts")
    
    # Validate command
    validate_parser = subparsers.add_parser("validate", 
                                           help="Validate pipeline definition")
    validate_parser.add_argument("pipeline_file", type=Path,
                                help="Path to pipeline YAML file")
    
    # Monitor command
    monitor_parser = subparsers.add_parser("monitor", 
                                          help="Monitor running pipelines")
    monitor_parser.add_argument("--port", type=int, default=8080,
                               help="Monitoring server port")
    
    return parser


def run_pipeline(args):
    """Execute a pipeline with specified configuration."""
    try:
        pipeline = Pipeline.from_file(args.pipeline_file)
        executor = PipelineExecutor(
            nodes=args.nodes,
            retry_limit=args.retry_limit,
            enable_dashboard=args.dashboard
        )
        
        print(f"Running pipeline: {pipeline.name}")
        result = executor.execute(pipeline)
        
        if result.success:
            print("✅ Pipeline completed successfully")
            return 0
        else:
            print(f"❌ Pipeline failed: {result.error}")
            return 1
            
    except Exception as e:
        print(f"Error: {e}")
        return 1


def validate_pipeline(args):
    """Validate pipeline definition file."""
    try:
        pipeline = Pipeline.from_file(args.pipeline_file)
        errors = pipeline.validate()
        
        if not errors:
            print("✅ Pipeline definition is valid")
            return 0
        else:
            print("❌ Pipeline validation failed:")
            for error in errors:
                print(f"  - {error}")
            return 1
            
    except Exception as e:
        print(f"Error: {e}")
        return 1


def monitor_pipelines(args):
    """Start pipeline monitoring server."""
    try:
        monitor = PipelineMonitor(port=args.port)
        print(f"Starting monitoring server on port {args.port}")
        monitor.start()
        return 0
        
    except Exception as e:
        print(f"Error: {e}")
        return 1


def main():
    """Main CLI entry point."""
    parser = create_parser()
    args = parser.parse_args()
    
    # Setup logging
    setup_logger(verbose=args.verbose)
    
    # Route to appropriate command handler
    if args.command == "run":
        return run_pipeline(args)
    elif args.command == "validate":
        return validate_pipeline(args)
    elif args.command == "monitor":
        return monitor_pipelines(args)
    else:
        parser.print_help()
        return 1


if __name__ == "__main__":
    sys.exit(main())