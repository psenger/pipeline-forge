"""
Core pipeline definition and validation logic.

Provides the Pipeline class for loading, validating, and representing
data processing workflows defined in YAML format.
"""

import yaml
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Any

from ..utils.validators import validate_step_config
from ..utils.dependency_resolver import DependencyResolver


@dataclass
class PipelineStep:
    """Represents a single step in a data processing pipeline."""
    name: str
    type: str
    config: Dict[str, Any] = field(default_factory=dict)
    depends_on: List[str] = field(default_factory=list)
    retry_config: Optional[Dict[str, Any]] = None
    timeout: Optional[int] = None
    
    def validate(self) -> List[str]:
        """Validate step configuration and return any errors."""
        errors = []
        
        if not self.name:
            errors.append("Step name cannot be empty")
        
        if not self.type:
            errors.append(f"Step '{self.name}' must specify a type")
        
        # Validate step-specific configuration
        step_errors = validate_step_config(self.type, self.config)
        errors.extend([f"Step '{self.name}': {err}" for err in step_errors])
        
        return errors


@dataclass
class Pipeline:
    """Represents a complete data processing pipeline."""
    name: str
    description: Optional[str] = None
    steps: List[PipelineStep] = field(default_factory=list)
    global_config: Dict[str, Any] = field(default_factory=dict)
    
    @classmethod
    def from_file(cls, file_path: Path) -> 'Pipeline':
        """Load pipeline definition from YAML file."""
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                data = yaml.safe_load(f)
        except Exception as e:
            raise ValueError(f"Failed to load pipeline file: {e}")
        
        return cls.from_dict(data)
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'Pipeline':
        """Create pipeline from dictionary representation."""
        steps = []
        for step_data in data.get('steps', []):
            step = PipelineStep(
                name=step_data['name'],
                type=step_data['type'],
                config=step_data.get('config', {}),
                depends_on=step_data.get('depends_on', []),
                retry_config=step_data.get('retry_config'),
                timeout=step_data.get('timeout')
            )
            steps.append(step)
        
        return cls(
            name=data['name'],
            description=data.get('description'),
            steps=steps,
            global_config=data.get('global_config', {})
        )
    
    def validate(self) -> List[str]:
        """Validate the entire pipeline and return any errors."""
        errors = []
        
        if not self.name:
            errors.append("Pipeline name cannot be empty")
        
        if not self.steps:
            errors.append("Pipeline must contain at least one step")
        
        # Validate individual steps
        step_names = set()
        for step in self.steps:
            step_errors = step.validate()
            errors.extend(step_errors)
            
            # Check for duplicate step names
            if step.name in step_names:
                errors.append(f"Duplicate step name: '{step.name}'")
            step_names.add(step.name)
        
        # Validate dependencies
        dependency_errors = self._validate_dependencies()
        errors.extend(dependency_errors)
        
        return errors
    
    def _validate_dependencies(self) -> List[str]:
        """Validate step dependencies for cycles and missing references."""
        errors = []
        step_names = {step.name for step in self.steps}
        
        # Check for missing dependencies
        for step in self.steps:
            for dep in step.depends_on:
                if dep not in step_names:
                    errors.append(f"Step '{step.name}' depends on unknown step '{dep}'")
        
        # Check for circular dependencies
        try:
            resolver = DependencyResolver()
            for step in self.steps:
                resolver.add_node(step.name, step.depends_on)
            resolver.resolve()
        except ValueError as e:
            errors.append(f"Dependency error: {e}")
        
        return errors
    
    def get_execution_order(self) -> List[List[str]]:
        """Get steps grouped by execution level (parallelizable groups)."""
        resolver = DependencyResolver()
        for step in self.steps:
            resolver.add_node(step.name, step.depends_on)
        
        return resolver.get_execution_levels()
    
    def get_step(self, name: str) -> Optional[PipelineStep]:
        """Get a step by name."""
        for step in self.steps:
            if step.name == name:
                return step
        return None