"""Resolves task dependencies and creates execution order for pipeline tasks.

Implements topological sorting with cycle detection.
"""

from typing import Dict, List, Set, Optional
from dataclasses import dataclass


class CircularDependencyError(Exception):
    """Raised when circular dependencies are detected."""

    def __init__(self, cycle: List[str]):
        self.cycle = cycle
        super().__init__(f"Circular dependency detected: {' -> '.join(cycle)}")


@dataclass
class Task:
    """Minimal task representation for dependency resolution."""

    name: str
    dependencies: List[str]
    status: str = "pending"


class DependencyResolver:
    """Resolves task dependencies and creates execution order."""

    def resolve_dependencies(self, tasks: List) -> List:
        """Resolve dependencies and return tasks in execution order.

        Args:
            tasks: List of task objects with 'name' and 'dependencies' attributes

        Returns:
            Tasks sorted in execution order

        Raises:
            CircularDependencyError: If circular dependency detected
        """
        # Build dependency graph
        graph = self._build_dependency_graph(tasks)
        task_map = {task.name: task for task in tasks}

        # Detect cycles
        cycle = self._find_cycle(graph)
        if cycle:
            raise CircularDependencyError(cycle)

        # Topological sort
        order = self._topological_sort(graph)

        # Return tasks in order
        return [task_map[name] for name in order if name in task_map]

    def _build_dependency_graph(self, tasks: List) -> Dict[str, List[str]]:
        """Build a dependency graph from task list.

        Args:
            tasks: List of task objects

        Returns:
            Dictionary mapping task names to their dependencies
        """
        graph = {}
        for task in tasks:
            name = task.name if hasattr(task, "name") else task.get("name")
            deps = (
                task.dependencies
                if hasattr(task, "dependencies")
                else task.get("dependencies", [])
            )
            graph[name] = deps if deps else []
        return graph

    def _find_cycle(self, graph: Dict[str, List[str]]) -> Optional[List[str]]:
        """Detect circular dependencies in the dependency graph.

        Args:
            graph: Dependency graph

        Returns:
            List of task names forming a cycle, or None if no cycle
        """
        visited: Set[str] = set()
        path: Set[str] = set()
        path_list: List[str] = []

        def dfs(node: str) -> Optional[List[str]]:
            if node in path:
                # Found cycle - extract it from path_list
                cycle_start = path_list.index(node)
                return path_list[cycle_start:] + [node]

            if node in visited:
                return None

            visited.add(node)
            path.add(node)
            path_list.append(node)

            for dep in graph.get(node, []):
                cycle = dfs(dep)
                if cycle:
                    return cycle

            path.remove(node)
            path_list.pop()
            return None

        for node in graph:
            if node not in visited:
                cycle = dfs(node)
                if cycle:
                    return cycle

        return None

    def _topological_sort(self, graph: Dict[str, List[str]]) -> List[str]:
        """Perform topological sort on the dependency graph.

        Args:
            graph: Dependency graph

        Returns:
            List of task names in execution order
        """
        # Calculate in-degrees
        in_degree = self._calculate_in_degrees(graph)

        # Start with nodes that have no dependencies
        queue = [node for node, degree in in_degree.items() if degree == 0]
        result = []

        while queue:
            node = queue.pop(0)
            result.append(node)

            # For each node that depends on this one, reduce in-degree
            for dependent, deps in graph.items():
                if node in deps:
                    in_degree[dependent] -= 1
                    if in_degree[dependent] == 0:
                        queue.append(dependent)

        return result

    def _calculate_in_degrees(self, graph: Dict[str, List[str]]) -> Dict[str, int]:
        """Calculate in-degrees for all nodes.

        Args:
            graph: Dependency graph

        Returns:
            Dictionary mapping task names to their in-degree
        """
        # Get all nodes (both keys and dependencies)
        all_nodes = set(graph.keys())
        for deps in graph.values():
            all_nodes.update(deps)

        # Initialize all to 0
        in_degree = {node: 0 for node in all_nodes}

        # Count dependencies
        for node, deps in graph.items():
            for dep in deps:
                if dep in in_degree:
                    pass  # dep doesn't depend on node
            # The node depends on its deps, so node's in_degree = len(deps)
            in_degree[node] = len(deps)

        return in_degree

    def get_ready_tasks(self, tasks: List) -> List:
        """Get tasks that are ready to run (no pending dependencies).

        Args:
            tasks: List of task objects

        Returns:
            List of tasks with all dependencies completed
        """
        completed = {
            t.name if hasattr(t, "name") else t.get("name")
            for t in tasks
            if (t.status if hasattr(t, "status") else t.get("status")) == "completed"
        }

        ready = []
        for task in tasks:
            name = task.name if hasattr(task, "name") else task.get("name")
            status = task.status if hasattr(task, "status") else task.get("status")
            deps = (
                task.dependencies
                if hasattr(task, "dependencies")
                else task.get("dependencies", [])
            )

            if status == "pending" and all(dep in completed for dep in (deps or [])):
                ready.append(task)

        return ready
