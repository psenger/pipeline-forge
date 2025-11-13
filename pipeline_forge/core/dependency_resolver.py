defmodule PipelineForge.Core.DependencyResolver do
  @moduledoc """
  Resolves task dependencies and creates execution order for pipeline tasks.
  Implements topological sorting with cycle detection.
  """

  alias PipelineForge.Core.Task

  @type dependency_graph :: %{String.t() => [String.t()]}
  @type execution_order :: [String.t()]

  @doc """
  Resolves dependencies and returns tasks in execution order.
  Returns error if circular dependencies are detected.
  """
  @spec resolve([Task.t()]) :: {:ok, execution_order()} | {:error, String.t()}
  def resolve(tasks) do
    dependency_graph = build_dependency_graph(tasks)
    
    case detect_cycles(dependency_graph) do
      {:error, cycle} -> 
        {:error, "Circular dependency detected: #{Enum.join(cycle, " -> ")}"}
      :ok -> 
        {:ok, topological_sort(dependency_graph)}
    end
  end

  @doc """
  Gets tasks that are ready to run (no pending dependencies).
  """
  @spec get_ready_tasks([Task.t()]) :: [Task.t()]
  def get_ready_tasks(tasks) do
    completed_tasks = Enum.filter(tasks, &(&1.status == :completed))
    pending_tasks = Enum.filter(tasks, &(&1.status == :pending))
    
    Enum.filter(pending_tasks, &Task.ready_to_run?(&1, completed_tasks))
  end

  @doc """
  Builds a dependency graph from task list.
  """
  @spec build_dependency_graph([Task.t()]) :: dependency_graph()
  def build_dependency_graph(tasks) do
    Enum.into(tasks, %{}, fn task ->
      {task.name, task.depends_on}
    end)
  end

  @doc """
  Detects circular dependencies in the dependency graph.
  """
  @spec detect_cycles(dependency_graph()) :: :ok | {:error, [String.t()]}
  def detect_cycles(graph) do
    case find_cycle(graph) do
      nil -> :ok
      cycle -> {:error, cycle}
    end
  end

  defp find_cycle(graph) do
    visited = MapSet.new()
    path = MapSet.new()
    
    Enum.find_value(Map.keys(graph), fn node ->
      if MapSet.member?(visited, node) do
        nil
      else
        dfs_cycle_detection(graph, node, visited, path, [])
      end
    end)
  end

  defp dfs_cycle_detection(graph, node, visited, path, current_path) do
    cond do
      MapSet.member?(path, node) ->
        # Found cycle, extract it from current path
        cycle_start_index = Enum.find_index(current_path, &(&1 == node))
        Enum.drop(current_path, cycle_start_index) ++ [node]
      
      MapSet.member?(visited, node) ->
        nil
      
      true ->
        new_visited = MapSet.put(visited, node)
        new_path = MapSet.put(path, node)
        new_current_path = [node | current_path]
        
        dependencies = Map.get(graph, node, [])
        
        cycle = Enum.find_value(dependencies, fn dep ->
          dfs_cycle_detection(graph, dep, new_visited, new_path, new_current_path)
        end)
        
        if cycle do
          cycle
        else
          # Remove from path when backtracking
          nil
        end
    end
  end

  defp topological_sort(graph) do
    in_degree = calculate_in_degrees(graph)
    queue = :queue.from_list(get_zero_in_degree_nodes(in_degree))
    
    topological_sort_helper(graph, in_degree, queue, [])
  end

  defp topological_sort_helper(_graph, _in_degree, queue, result) when :queue.is_empty(queue) do
    Enum.reverse(result)
  end
  
  defp topological_sort_helper(graph, in_degree, queue, result) do
    {{:value, node}, new_queue} = :queue.out(queue)
    new_result = [node | result]
    
    # Reduce in-degree for all dependent nodes
    {updated_in_degree, updated_queue} = 
      Enum.reduce(Map.get(graph, node, []), {in_degree, new_queue}, fn dependent, {acc_in_degree, acc_queue} ->
        new_in_degree = Map.update!(acc_in_degree, dependent, &(&1 - 1))
        
        if Map.get(new_in_degree, dependent) == 0 do
          {new_in_degree, :queue.in(dependent, acc_queue)}
        else
          {new_in_degree, acc_queue}
        end
      end)
    
    topological_sort_helper(graph, updated_in_degree, updated_queue, new_result)
  end

  defp calculate_in_degrees(graph) do
    all_nodes = Map.keys(graph) ++ Enum.flat_map(Map.values(graph), & &1)
    |> Enum.uniq()
    
    initial_degrees = Map.new(all_nodes, &{&1, 0})
    
    Enum.reduce(graph, initial_degrees, fn {_node, dependencies}, acc ->
      Enum.reduce(dependencies, acc, fn dep, inner_acc ->
        Map.update(inner_acc, dep, 1, &(&1 + 1))
      end)
    end)
  end

  defp get_zero_in_degree_nodes(in_degree) do
    in_degree
    |> Enum.filter(fn {_node, degree} -> degree == 0 end)
    |> Enum.map(fn {node, _degree} -> node end)
  end
end