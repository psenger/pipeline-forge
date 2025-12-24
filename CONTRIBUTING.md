# Contributing to Pipeline Forge

Thank you for your interest in contributing to Pipeline Forge! This document provides guidelines and instructions for contributing.

## Table of Contents

- [Code of Conduct](#code-of-conduct)
- [Getting Started](#getting-started)
- [Development Setup](#development-setup)
- [Making Changes](#making-changes)
- [Pull Request Process](#pull-request-process)
- [Coding Standards](#coding-standards)
- [Testing](#testing)

---

## Code of Conduct

Be respectful and constructive. We welcome contributors of all experience levels.

---

## Getting Started

### Prerequisites

- Python 3.8+
- Git
- A GitHub account

### Fork and Clone

1. Fork the repository on GitHub
2. Clone your fork:
   ```bash
   git clone https://github.com/YOUR_USERNAME/pipeline-forge.git
   cd pipeline-forge
   ```
3. Add upstream remote:
   ```bash
   git remote add upstream https://github.com/your-org/pipeline-forge.git
   ```

---

## Development Setup

### Install Dependencies

```bash
# Create virtual environment (recommended)
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Install development dependencies (when available)
# pip install -r requirements-dev.txt
```

### Verify Setup

```bash
python -m pipeline_forge.cli.main --version
python -m pipeline_forge.cli.main --help
```

---

## Making Changes

### Branch Naming

Use descriptive branch names:
- `feature/add-plugin-system`
- `fix/retry-timeout-bug`
- `docs/improve-getting-started`

### Create a Branch

```bash
git checkout -b feature/your-feature-name
```

### Commit Messages

Follow conventional commit format:

```
<type>: <description>

[optional body]

[optional footer]
```

**Types:**
- `feat`: New feature
- `fix`: Bug fix
- `docs`: Documentation changes
- `refactor`: Code refactoring
- `test`: Adding or updating tests
- `chore`: Maintenance tasks

**Examples:**
```
feat: add circuit breaker reset command

fix: resolve race condition in work stealing queue

docs: update getting started guide with troubleshooting section
```

---

## Pull Request Process

### Before Submitting

1. **Update your branch:**
   ```bash
   git fetch upstream
   git rebase upstream/main
   ```

2. **Run tests:** (when available)
   ```bash
   pytest
   ```

3. **Check code style:**
   ```bash
   # When linting is configured
   # flake8 pipeline_forge/
   # black --check pipeline_forge/
   ```

### Submitting

1. Push your branch:
   ```bash
   git push origin feature/your-feature-name
   ```

2. Open a Pull Request on GitHub

3. Fill out the PR template:
   - Description of changes
   - Related issues
   - Testing performed

### Review Process

- PRs require at least one approval
- Address review feedback promptly
- Keep PRs focused and reasonably sized

---

## Coding Standards

### Python Style

- Follow PEP 8
- Use type hints where practical
- Maximum line length: 100 characters

### Documentation

- Add docstrings to public functions/classes
- Update relevant docs when changing behavior
- Include examples in docstrings when helpful

### Example

```python
from typing import List, Optional

def resolve_dependencies(tasks: List[Task], max_depth: int = 100) -> List[Task]:
    """Resolve task dependencies and return execution order.

    Args:
        tasks: List of tasks to resolve
        max_depth: Maximum recursion depth for cycle detection

    Returns:
        Tasks sorted in execution order

    Raises:
        CircularDependencyError: If circular dependency detected

    Example:
        >>> tasks = [Task("a"), Task("b", deps=["a"])]
        >>> order = resolve_dependencies(tasks)
        >>> [t.name for t in order]
        ['a', 'b']
    """
    # Implementation
```

---

## Testing

### Requirements

- **All new features must include tests**
- **All bug fixes must include a regression test**
- **PRs that decrease coverage will not be merged**

### Running Tests

```bash
# Run all tests
pytest

# Run with coverage report
pytest --cov=pipeline_forge --cov-report=term-missing

# Run with HTML coverage report
pytest --cov=pipeline_forge --cov-report=html
# Open htmlcov/index.html in browser

# Run specific test file
pytest tests/test_config.py

# Run specific test
pytest tests/test_config.py::TestConfig::test_config_default_values

# Run only async tests
pytest -m asyncio
```

### Coverage Guidelines

| Component | Minimum Coverage |
|-----------|------------------|
| `core/` | 80% |
| `cli/` | 70% |
| `plugins/` | 70% |

Check coverage before submitting:
```bash
pytest --cov=pipeline_forge --cov-fail-under=70
```

### Writing Tests

- Place tests in `tests/` directory
- Name test files `test_<module>.py`
- Name test classes `Test<ClassName>`
- Name test functions `test_<behavior>`
- Use fixtures from `conftest.py` for common setup

**Test Structure:**
```python
# tests/test_config.py
import pytest
from pipeline_forge.core.config import Config

class TestConfig:
    """Tests for Config class."""

    def test_default_values(self):
        """Config should have sensible defaults."""
        config = Config()
        assert config.get("max_workers") == 4

    def test_load_from_file(self, sample_config_yaml):
        """Config should load from YAML file."""
        config = Config(sample_config_yaml)
        assert config.get("log_level") == "DEBUG"
```

**Async Test Example:**
```python
import pytest

@pytest.mark.asyncio
async def test_task_execution():
    """Task should execute async function."""
    async def my_func():
        return "result"

    task = Task(name="test", func=my_func)
    result = await task.execute()

    assert result.success is True
```

### What to Test

- **Happy path**: Normal expected behavior
- **Edge cases**: Empty inputs, None values, boundaries
- **Error cases**: Invalid inputs, exceptions
- **Async behavior**: Timeouts, cancellation, concurrent execution

---

## Areas for Contribution

### Good First Issues

- Documentation improvements
- Adding type hints
- Writing tests
- Fixing typos

### Feature Development

Check [ROADMAP.md](docs/ROADMAP.md) for planned features:
- Plugin CLI commands
- Enhanced metrics
- Web dashboard

### Bug Fixes

Check GitHub Issues for reported bugs.

---

## Questions?

- Open a GitHub Issue for questions
- Tag with `question` label

Thank you for contributing!
