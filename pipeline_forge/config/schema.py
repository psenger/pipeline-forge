"""Pipeline configuration schema validation."""

from typing import Dict, List, Any, Optional
from dataclasses import dataclass
import yaml
from pathlib import Path


@dataclass
class TaskConfig:
    """Configuration for a pipeline task."""
    name: str
    type: str
    command: str
    dependencies: List[str]
    retry: Optional[Dict[str, Any]] = None
    timeout: Optional[int] = None
    resources: Optional[Dict[str, Any]] = None
    plugins: Optional[List[str]] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'TaskConfig':
        """Create TaskConfig from dictionary."""
        return cls(
            name=data['name'],
            type=data.get('type', 'command'),
            command=data['command'],
            dependencies=data.get('dependencies', []),
            retry=data.get('retry'),
            timeout=data.get('timeout'),
            resources=data.get('resources'),
            plugins=data.get('plugins')
        )


@dataclass
class PipelineConfig:
    """Complete pipeline configuration."""
    name: str
    description: Optional[str]
    version: str
    tasks: List[TaskConfig]
    global_settings: Optional[Dict[str, Any]] = None
    environment: Optional[Dict[str, str]] = None

    @classmethod
    def from_yaml(cls, yaml_path: Path) -> 'PipelineConfig':
        """Load pipeline configuration from YAML file."""
        with open(yaml_path, 'r') as f:
            data = yaml.safe_load(f)
        
        return cls(
            name=data['name'],
            description=data.get('description'),
            version=data['version'],
            tasks=[TaskConfig.from_dict(task) for task in data['tasks']],
            global_settings=data.get('global_settings'),
            environment=data.get('environment')
        )

    def validate(self) -> List[str]:
        """Validate pipeline configuration and return list of errors."""
        errors = []
        
        # Check required fields
        if not self.name:
            errors.append("Pipeline name is required")
        if not self.version:
            errors.append("Pipeline version is required")
        if not self.tasks:
            errors.append("Pipeline must have at least one task")
        
        # Check task names are unique
        task_names = [task.name for task in self.tasks]
        if len(task_names) != len(set(task_names)):
            errors.append("Task names must be unique")
        
        # Check dependencies exist
        for task in self.tasks:
            for dep in task.dependencies:
                if dep not in task_names:
                    errors.append(f"Task '{task.name}' depends on non-existent task '{dep}'")
        
        return errors


class SchemaValidator:
    """Validates pipeline YAML against schema."""
    
    REQUIRED_FIELDS = {
        'pipeline': ['name', 'version', 'tasks'],
        'task': ['name', 'command']
    }
    
    VALID_TASK_TYPES = ['command', 'python', 'sql', 'http', 'custom']
    
    @classmethod
    def validate_yaml(cls, yaml_path: Path) -> List[str]:
        """Validate YAML file structure and content."""
        errors = []
        
        try:
            config = PipelineConfig.from_yaml(yaml_path)
            errors.extend(config.validate())
            
            # Additional validations
            for task in config.tasks:
                if task.type not in cls.VALID_TASK_TYPES:
                    errors.append(f"Invalid task type '{task.type}' in task '{task.name}'")
                
                if task.retry:
                    cls._validate_retry_config(task.retry, task.name, errors)
                    
        except yaml.YAMLError as e:
            errors.append(f"Invalid YAML syntax: {e}")
        except Exception as e:
            errors.append(f"Configuration error: {e}")
        
        return errors
    
    @classmethod
    def _validate_retry_config(cls, retry_config: Dict[str, Any], task_name: str, errors: List[str]):
        """Validate retry configuration."""
        if 'max_attempts' in retry_config:
            if not isinstance(retry_config['max_attempts'], int) or retry_config['max_attempts'] < 1:
                errors.append(f"Task '{task_name}': max_attempts must be positive integer")
        
        if 'backoff_factor' in retry_config:
            if not isinstance(retry_config['backoff_factor'], (int, float)) or retry_config['backoff_factor'] < 0:
                errors.append(f"Task '{task_name}': backoff_factor must be non-negative number")
