defmodule PipelineForge.Distributed.Scheduler do
  @moduledoc """
  Enhanced distributed scheduler with improved work stealing algorithm.
  Coordinates task distribution across multiple nodes with fault tolerance.
  """

  use GenServer
  require Logger
  alias PipelineForge.Distributed.{Node, WorkQueue}

  defstruct [
    :nodes,
    :load_balancer,
    :steal_threshold,
    :steal_attempts,
    :backoff_timer
  ]

  @steal_threshold 2
  @max_steal_attempts 3
  @backoff_base_ms 100

  # Client API

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  def add_node(node_config) do
    GenServer.call(__MODULE__, {:add_node, node_config})
  end

  def remove_node(node_id) do
    GenServer.call(__MODULE__, {:remove_node, node_id})
  end

  def schedule_task(task) do
    GenServer.call(__MODULE__, {:schedule_task, task})
  end

  def get_cluster_stats() do
    GenServer.call(__MODULE__, :cluster_stats)
  end

  # Server Callbacks

  def init(opts) do
    steal_threshold = Keyword.get(opts, :steal_threshold, @steal_threshold)
    
    state = %__MODULE__{
      nodes: %{},
      load_balancer: :round_robin,
      steal_threshold: steal_threshold,
      steal_attempts: %{},
      backoff_timer: nil
    }

    # Start work stealing process
    schedule_work_stealing()
    
    Logger.info("Distributed scheduler started with steal_threshold: #{steal_threshold}")
    {:ok, state}
  end

  def handle_call({:add_node, node_config}, _from, state) do
    node_id = node_config[:node_id]
    
    case Map.has_key?(state.nodes, node_id) do
      true ->
        {:reply, {:error, :node_exists}, state}
      
      false ->
        {:ok, node_pid} = Node.start_link(node_config)
        new_nodes = Map.put(state.nodes, node_id, %{
          pid: node_pid,
          config: node_config,
          last_seen: System.monotonic_time(:millisecond),
          active: true
        })
        
        Logger.info("Node #{node_id} added to cluster")
        {:reply, :ok, %{state | nodes: new_nodes}}
    end
  end

  def handle_call({:remove_node, node_id}, _from, state) do
    case Map.get(state.nodes, node_id) do
      nil ->
        {:reply, {:error, :node_not_found}, state}
      
      node_info ->
        GenServer.stop(node_info.pid)
        new_nodes = Map.delete(state.nodes, node_id)
        new_attempts = Map.delete(state.steal_attempts, node_id)
        
        Logger.info("Node #{node_id} removed from cluster")
        {:reply, :ok, %{state | nodes: new_nodes, steal_attempts: new_attempts}}
    end
  end

  def handle_call({:schedule_task, task}, _from, state) do
    case select_target_node(state) do
      {:ok, node_id} ->
        case assign_task_to_node(node_id, task, state) do
          :ok ->
            Logger.debug("Task #{task.id} scheduled to node #{node_id}")
            {:reply, {:ok, node_id}, state}
          
          {:error, reason} ->
            Logger.warn("Failed to schedule task #{task.id} to node #{node_id}: #{reason}")
            {:reply, {:error, reason}, state}
        end
      
      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call(:cluster_stats, _from, state) do
    stats = collect_cluster_stats(state)
    {:reply, stats, state}
  end

  def handle_info(:work_stealing, state) do
    new_state = attempt_work_stealing(state)
    schedule_work_stealing()
    {:noreply, new_state}
  end

  def handle_info({:node_heartbeat, node_id}, state) do
    case Map.get(state.nodes, node_id) do
      nil ->
        {:noreply, state}
      
      node_info ->
        updated_info = %{node_info | last_seen: System.monotonic_time(:millisecond)}
        new_nodes = Map.put(state.nodes, node_id, updated_info)
        {:noreply, %{state | nodes: new_nodes}}
    end
  end

  # Private Functions

  defp select_target_node(state) do
    active_nodes = get_active_nodes(state)
    
    case Enum.count(active_nodes) do
      0 ->
        {:error, :no_nodes_available}
      
      _ ->
        # Simple round-robin for now, can be enhanced with load-based selection
        node_id = active_nodes |> Enum.random()
        {:ok, node_id}
    end
  end

  defp assign_task_to_node(node_id, task, state) do
    case Map.get(state.nodes, node_id) do
      nil ->
        {:error, :node_not_found}
      
      node_info ->
        try do
          Node.assign_task(node_info.pid, task)
          :ok
        catch
          :exit, reason ->
            Logger.warn("Node #{node_id} died during task assignment: #{inspect(reason)}")
            {:error, :node_unavailable}
        end
    end
  end

  defp attempt_work_stealing(state) do
    node_loads = get_node_loads(state)
    
    case find_steal_opportunities(node_loads, state.steal_threshold) do
      [] ->
        state
      
      opportunities ->
        Enum.reduce(opportunities, state, fn {idle_node, busy_node}, acc_state ->
          steal_work(idle_node, busy_node, acc_state)
        end)
    end
  end

  defp find_steal_opportunities(node_loads, threshold) do
    sorted_nodes = Enum.sort_by(node_loads, fn {_node, load} -> load end)
    
    case {List.first(sorted_nodes), List.last(sorted_nodes)} do
      {{idle_node, idle_load}, {busy_node, busy_load}} 
        when busy_load - idle_load >= threshold and idle_node != busy_node ->
        [{idle_node, busy_node}]
      
      _ ->
        []
    end
  end

  defp steal_work(idle_node, busy_node, state) do
    attempts = Map.get(state.steal_attempts, idle_node, 0)
    
    if attempts < @max_steal_attempts do
      case WorkQueue.steal_task(busy_node) do
        {:ok, task} ->
          case assign_task_to_node(idle_node, task, state) do
            :ok ->
              Logger.debug("Successfully stole task #{task.id} from #{busy_node} to #{idle_node}")
              %{state | steal_attempts: Map.put(state.steal_attempts, idle_node, 0)}
            
            {:error, _reason} ->
              increment_steal_attempts(state, idle_node)
          end
        
        {:error, _reason} ->
          increment_steal_attempts(state, idle_node)
      end
    else
      # Back off if too many failed attempts
      state
    end
  end

  defp increment_steal_attempts(state, node_id) do
    current_attempts = Map.get(state.steal_attempts, node_id, 0)
    %{state | steal_attempts: Map.put(state.steal_attempts, node_id, current_attempts + 1)}
  end

  defp get_active_nodes(state) do
    current_time = System.monotonic_time(:millisecond)
    timeout_ms = 30_000  # 30 seconds
    
    state.nodes
    |> Enum.filter(fn {_node_id, node_info} ->
      node_info.active and (current_time - node_info.last_seen) < timeout_ms
    end)
    |> Enum.map(fn {node_id, _} -> node_id end)
  end

  defp get_node_loads(state) do
    state.nodes
    |> Enum.map(fn {node_id, node_info} ->
      case Node.get_load(node_info.pid) do
        {:ok, load} -> {node_id, load}
        {:error, _} -> {node_id, 0}  # Assume no load if can't get stats
      end
    end)
  end

  defp collect_cluster_stats(state) do
    total_nodes = map_size(state.nodes)
    active_nodes = length(get_active_nodes(state))
    
    node_stats = state.nodes
    |> Enum.map(fn {node_id, node_info} ->
      case Node.get_stats(node_info.pid) do
        {:ok, stats} -> {node_id, stats}
        {:error, _} -> {node_id, %{error: "unavailable"}}
      end
    end)
    |> Map.new()
    
    %{
      total_nodes: total_nodes,
      active_nodes: active_nodes,
      node_stats: node_stats,
      steal_threshold: state.steal_threshold
    }
  end

  defp schedule_work_stealing() do
    Process.send_after(self(), :work_stealing, 1000)  # Check every second
  end
end