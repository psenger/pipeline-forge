"""YAML configuration validation for pipeline definitions."""

import yaml
import jsonschema
from typing import Dict, Any, List
from pathlib import Path

from .schema import PIPELINE_SCHEMA


class YamlValidationError(Exception):
    """Raised when YAML validation fails."""
    pass


class YamlValidator:
    """Validates YAML pipeline configurations against schema."""
    
    def __init__(self):
        self.schema = PIPELINE_SCHEMA
    
    def validate_file(self, file_path: Path) -> Dict[str, Any]:
        """Validate a YAML pipeline file.
        
        Args:
            file_path: Path to the YAML file
            
        Returns:
            Validated pipeline configuration
            
        Raises:
            YamlValidationError: If validation fails
        """
        try:
            with open(file_path, 'r') as f:
                config = yaml.safe_load(f)
        except yaml.YAMLError as e:
            raise YamlValidationError(f"Invalid YAML syntax: {e}")
        except FileNotFoundError:
            raise YamlValidationError(f"Pipeline file not found: {file_path}")
        
        return self.validate_config(config)
    
    def validate_config(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """Validate a pipeline configuration dictionary.
        
        Args:
            config: Pipeline configuration to validate
            
        Returns:
            Validated configuration
            
        Raises:
            YamlValidationError: If validation fails
        """
        try:
            jsonschema.validate(config, self.schema)
        except jsonschema.ValidationError as e:
            raise YamlValidationError(f"Schema validation failed: {e.message}")
        except jsonschema.SchemaError as e:
            raise YamlValidationError(f"Invalid schema: {e.message}")
        
        # Additional custom validation
        self._validate_task_dependencies(config)
        self._validate_task_names(config)
        
        return config
    
    def _validate_task_dependencies(self, config: Dict[str, Any]) -> None:
        """Validate that task dependencies reference existing tasks."""
        if 'tasks' not in config:
            return
        
        task_names = {task['name'] for task in config['tasks']}
        
        for task in config['tasks']:
            dependencies = task.get('depends_on', [])
            for dep in dependencies:
                if dep not in task_names:
                    raise YamlValidationError(
                        f"Task '{task['name']}' depends on unknown task '{dep}'"
                    )
    
    def _validate_task_names(self, config: Dict[str, Any]) -> None:
        """Validate that task names are unique."""
        if 'tasks' not in config:
            return
        
        task_names = [task['name'] for task in config['tasks']]
        duplicates = [name for name in set(task_names) if task_names.count(name) > 1]
        
        if duplicates:
            raise YamlValidationError(
                f"Duplicate task names found: {', '.join(duplicates)}"
            )
    
    def get_validation_errors(self, config: Dict[str, Any]) -> List[str]:
        """Get all validation errors without raising exceptions.
        
        Args:
            config: Pipeline configuration to validate
            
        Returns:
            List of validation error messages
        """
        errors = []
        
        try:
            jsonschema.validate(config, self.schema)
        except jsonschema.ValidationError as e:
            errors.append(f"Schema validation: {e.message}")
        
        try:
            self._validate_task_dependencies(config)
        except YamlValidationError as e:
            errors.append(str(e))
        
        try:
            self._validate_task_names(config)
        except YamlValidationError as e:
            errors.append(str(e))
        
        return errors
