defmodule PipelineForge.Core.Config do
  @moduledoc """
  Configuration parser for YAML-based pipeline definitions.
  Handles loading and validation of pipeline configuration files.
  """

  alias PipelineForge.Core.{Pipeline, Task}

  @type pipeline_config :: %{
    name: String.t(),
    version: String.t(),
    tasks: [map()],
    dependencies: map(),
    settings: map()
  }

  @doc """
  Loads and parses a pipeline configuration from a YAML file.
  """
  @spec load_config(String.t()) :: {:ok, pipeline_config()} | {:error, String.t()}
  def load_config(file_path) do
    case YamlElixir.read_from_file(file_path) do
      {:ok, config} ->
        case validate_config(config) do
          :ok -> {:ok, normalize_config(config)}
          {:error, reason} -> {:error, "Invalid configuration: #{reason}"}
        end
      {:error, reason} ->
        {:error, "Failed to read YAML file: #{reason}"}
    end
  end

  @doc """
  Validates the structure and content of a pipeline configuration.
  """
  @spec validate_config(map()) :: :ok | {:error, String.t()}
  def validate_config(config) when is_map(config) do
    required_fields = ["name", "tasks"]
    
    case check_required_fields(config, required_fields) do
      :ok -> validate_tasks(Map.get(config, "tasks", []))
      error -> error
    end
  end
  def validate_config(_), do: {:error, "Configuration must be a map"}

  defp check_required_fields(config, fields) do
    missing = Enum.filter(fields, &(not Map.has_key?(config, &1)))
    
    case missing do
      [] -> :ok
      missing_fields -> {:error, "Missing required fields: #{Enum.join(missing_fields, ", ")}"}
    end
  end

  defp validate_tasks(tasks) when is_list(tasks) do
    case Enum.find_index(tasks, &(not is_map(&1) or not Map.has_key?(&1, "name"))) do
      nil -> :ok
      index -> {:error, "Task at index #{index} is invalid or missing name"}
    end
  end
  defp validate_tasks(_), do: {:error, "Tasks must be a list"}

  defp normalize_config(config) do
    %{
      name: Map.get(config, "name"),
      version: Map.get(config, "version", "1.0.0"),
      tasks: normalize_tasks(Map.get(config, "tasks", [])),
      dependencies: Map.get(config, "dependencies", %{}),
      settings: Map.get(config, "settings", %{})
    }
  end

  defp normalize_tasks(tasks) do
    Enum.map(tasks, fn task ->
      %{
        name: Map.get(task, "name"),
        type: Map.get(task, "type", "transform"),
        config: Map.get(task, "config", %{}),
        depends_on: Map.get(task, "depends_on", []),
        retry: normalize_retry_config(Map.get(task, "retry", %{}))
      }
    end)
  end

  defp normalize_retry_config(retry_config) do
    %{
      max_attempts: Map.get(retry_config, "max_attempts", 3),
      backoff_ms: Map.get(retry_config, "backoff_ms", 1000),
      exponential: Map.get(retry_config, "exponential", true)
    }
  end
end