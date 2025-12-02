defmodule PipelineForge.Distributed.WorkQueue do
  @moduledoc """
  Thread-safe work queue implementation with work stealing support.
  Handles distributed task allocation across nodes.
  """

  use GenServer
  require Logger

  defstruct [
    :queue,
    :pending,
    :completed,
    :failed,
    :node_id,
    :steal_enabled,
    :lock
  ]

  @type t :: %__MODULE__{
    queue: :queue.queue(),
    pending: MapSet.t(),
    completed: MapSet.t(),
    failed: MapSet.t(),
    node_id: String.t(),
    steal_enabled: boolean(),
    lock: :atomics.atomics_ref()
  }

  # Client API

  def start_link(opts \\ []) do
    node_id = Keyword.get(opts, :node_id, node() |> Atom.to_string())
    GenServer.start_link(__MODULE__, [node_id: node_id], name: __MODULE__)
  end

  def enqueue_task(task) do
    GenServer.call(__MODULE__, {:enqueue, task})
  end

  def dequeue_task() do
    GenServer.call(__MODULE__, :dequeue)
  end

  def steal_task(from_node) do
    GenServer.call({__MODULE__, from_node}, :steal_request)
  end

  def mark_completed(task_id) do
    GenServer.cast(__MODULE__, {:completed, task_id})
  end

  def mark_failed(task_id, reason) do
    GenServer.cast(__MODULE__, {:failed, task_id, reason})
  end

  def get_stats() do
    GenServer.call(__MODULE__, :stats)
  end

  # Server Callbacks

  def init([node_id: node_id]) do
    state = %__MODULE__{
      queue: :queue.new(),
      pending: MapSet.new(),
      completed: MapSet.new(),
      failed: MapSet.new(),
      node_id: node_id,
      steal_enabled: true,
      lock: :atomics.new(1, [{:signed, false}])
    }

    Logger.info("WorkQueue initialized for node #{node_id}")
    {:ok, state}
  end

  def handle_call({:enqueue, task}, _from, state) do
    # Acquire lock to prevent race conditions during enqueue
    :atomics.put(state.lock, 1, 1)
    
    try do
      new_queue = :queue.in(task, state.queue)
      new_state = %{state | queue: new_queue}
      
      Logger.debug("Task #{task.id} enqueued on node #{state.node_id}")
      {:reply, :ok, new_state}
    after
      :atomics.put(state.lock, 1, 0)
    end
  end

  def handle_call(:dequeue, _from, state) do
    # Acquire lock to prevent race conditions during dequeue
    :atomics.put(state.lock, 1, 1)
    
    try do
      case :queue.out(state.queue) do
        {{:value, task}, new_queue} ->
          new_pending = MapSet.put(state.pending, task.id)
          new_state = %{state | queue: new_queue, pending: new_pending}
          
          Logger.debug("Task #{task.id} dequeued on node #{state.node_id}")
          {:reply, {:ok, task}, new_state}
        
        {:empty, _} ->
          {:reply, {:error, :empty}, state}
      end
    after
      :atomics.put(state.lock, 1, 0)
    end
  end

  def handle_call(:steal_request, {from_pid, _ref}, state) do
    if state.steal_enabled and :atomics.get(state.lock, 1) == 0 do
      # Try to acquire lock for stealing
      case :atomics.compare_exchange(state.lock, 1, 0, 1) do
        :ok ->
          try do
            case steal_from_queue(state.queue) do
              {:ok, task, new_queue} ->
                new_state = %{state | queue: new_queue}
                Logger.debug("Task #{task.id} stolen from node #{state.node_id}")
                {:reply, {:ok, task}, new_state}
              
              {:error, :empty} ->
                {:reply, {:error, :empty}, state}
            end
          after
            :atomics.put(state.lock, 1, 0)
          end
        
        _ ->
          # Lock is held, cannot steal
          {:reply, {:error, :busy}, state}
      end
    else
      {:reply, {:error, :disabled}, state}
    end
  end

  def handle_call(:stats, _from, state) do
    stats = %{
      queued: :queue.len(state.queue),
      pending: MapSet.size(state.pending),
      completed: MapSet.size(state.completed),
      failed: MapSet.size(state.failed),
      node_id: state.node_id,
      steal_enabled: state.steal_enabled
    }
    {:reply, stats, state}
  end

  def handle_cast({:completed, task_id}, state) do
    new_pending = MapSet.delete(state.pending, task_id)
    new_completed = MapSet.put(state.completed, task_id)
    new_state = %{state | pending: new_pending, completed: new_completed}
    
    Logger.debug("Task #{task_id} marked as completed on node #{state.node_id}")
    {:noreply, new_state}
  end

  def handle_cast({:failed, task_id, reason}, state) do
    new_pending = MapSet.delete(state.pending, task_id)
    new_failed = MapSet.put(state.failed, task_id)
    new_state = %{state | pending: new_pending, failed: new_failed}
    
    Logger.warn("Task #{task_id} failed on node #{state.node_id}: #{inspect(reason)}")
    {:noreply, new_state}
  end

  # Private Functions

  defp steal_from_queue(queue) do
    case :queue.len(queue) do
      0 ->
        {:error, :empty}
      
      len when len > 1 ->
        # Steal from the end of the queue to minimize contention
        case :queue.out_r(queue) do
          {{:value, task}, new_queue} ->
            {:ok, task, new_queue}
          
          {:empty, _} ->
            {:error, :empty}
        end
      
      _ ->
        # Don't steal if only one task remains
        {:error, :empty}
    end
  end
end