defmodule PipelineForge.Core.Task do
  @moduledoc """
  Core task structure and execution logic for pipeline tasks.
  Handles task lifecycle, dependencies, and retry mechanisms.
  """

  defstruct [
    :id,
    :name,
    :type,
    :config,
    :depends_on,
    :retry_config,
    :status,
    :start_time,
    :end_time,
    :attempts,
    :error,
    :result
  ]

  @type status :: :pending | :running | :completed | :failed | :retrying
  
  @type t :: %__MODULE__{
    id: String.t(),
    name: String.t(),
    type: String.t(),
    config: map(),
    depends_on: [String.t()],
    retry_config: map(),
    status: status(),
    start_time: DateTime.t() | nil,
    end_time: DateTime.t() | nil,
    attempts: non_neg_integer(),
    error: String.t() | nil,
    result: any()
  }

  @doc """
  Creates a new task from configuration.
  """
  @spec new(map()) :: t()
  def new(task_config) do
    %__MODULE__{
      id: generate_task_id(),
      name: Map.get(task_config, :name),
      type: Map.get(task_config, :type, "transform"),
      config: Map.get(task_config, :config, %{}),
      depends_on: Map.get(task_config, :depends_on, []),
      retry_config: Map.get(task_config, :retry, default_retry_config()),
      status: :pending,
      attempts: 0
    }
  end

  @doc """
  Checks if a task is ready to run based on its dependencies.
  """
  @spec ready_to_run?(t(), [t()]) :: boolean()
  def ready_to_run?(%__MODULE__{status: :pending, depends_on: deps}, completed_tasks) do
    completed_names = MapSet.new(completed_tasks, & &1.name)
    deps_set = MapSet.new(deps)
    
    MapSet.subset?(deps_set, completed_names)
  end
  def ready_to_run?(_, _), do: false

  @doc """
  Marks a task as started and updates timestamps.
  """
  @spec start(t()) :: t()
  def start(%__MODULE__{} = task) do
    %{task |
      status: :running,
      start_time: DateTime.utc_now(),
      attempts: task.attempts + 1
    }
  end

  @doc """
  Marks a task as completed with result.
  """
  @spec complete(t(), any()) :: t()
  def complete(%__MODULE__{} = task, result) do
    %{task |
      status: :completed,
      end_time: DateTime.utc_now(),
      result: result,
      error: nil
    }
  end

  @doc """
  Marks a task as failed with error information.
  Determines if retry should be attempted based on retry configuration.
  """
  @spec fail(t(), String.t()) :: t()
  def fail(%__MODULE__{} = task, error_message) do
    max_attempts = get_in(task.retry_config, [:max_attempts]) || 3
    
    new_status = if task.attempts < max_attempts, do: :retrying, else: :failed
    
    %{task |
      status: new_status,
      end_time: if(new_status == :failed, do: DateTime.utc_now(), else: nil),
      error: error_message
    }
  end

  @doc """
  Calculates retry delay based on exponential backoff configuration.
  """
  @spec retry_delay(t()) :: non_neg_integer()
  def retry_delay(%__MODULE__{retry_config: config, attempts: attempts}) do
    base_delay = Map.get(config, :backoff_ms, 1000)
    exponential = Map.get(config, :exponential, true)
    
    if exponential do
      base_delay * :math.pow(2, attempts - 1) |> round()
    else
      base_delay
    end
  end

  @doc """
  Resets task status for retry attempt.
  """
  @spec reset_for_retry(t()) :: t()
  def reset_for_retry(%__MODULE__{status: :retrying} = task) do
    %{task | status: :pending, error: nil}
  end

  defp generate_task_id do
    :crypto.strong_rand_bytes(8) |> Base.encode16(case: :lower)
  end

  defp default_retry_config do
    %{
      max_attempts: 3,
      backoff_ms: 1000,
      exponential: true
    }
  end
end