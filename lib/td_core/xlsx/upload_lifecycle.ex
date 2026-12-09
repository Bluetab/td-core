defmodule TdCore.XLSX.UploadLifecycle do
  @moduledoc """
  Runs an XLSX upload job with a time limit, and makes sure the upload ends.

  The work runs in a task and the caller, the Oban job, waits for it at most the time limit:

    * If the work ends, its result is returned.
    * If it takes longer, the task is stopped and the upload job is marked as `FAILED` in
      td-audit. Without this a hung upload would stay `STARTED` and block its queue.
    * If the task exits without returning (an exit that the work does not rescue), the
      upload job is marked as `FAILED` with the message
      #{inspect("Process stopped unexpectedly")}.

  In every case the uploaded file is removed when the upload ends: by the task when its work
  ends, and by the job when it ends. The task removes it too so that the file is not left
  behind if the job is killed from outside while the work is running.

  The Oban `timeout/1` of the workers must stay `:infinity`: when it fires, Oban kills the job
  process, so nothing could record the failure.

  The time limit is read from `config :td_core, TdCore.XLSX.UploadLifecycle, timeout: ms`.
  Default: 2 hours.
  """

  require Logger

  alias TdCluster.Cluster.TdAudit.UploadJobs

  @default_timeout :timer.hours(2)
  @supervisor TdCore.XLSX.TaskSupervisor

  @doc """
  Runs `fun.(args)` for the upload job `args["job_id"]`.

  Options:

    * `:path` - the uploaded file, removed at the end. Default: `args["path"]`.
    * `:timeout` - the time limit in milliseconds. Default: the configured one.

  Returns the result of `fun`, or `{:error, message}` if the upload was marked as `FAILED`.
  """
  @spec run(map(), (map() -> term()), keyword()) :: term()
  def run(%{"job_id" => _} = args, fun, opts \\ []) when is_function(fun, 1) do
    path = Keyword.get_lazy(opts, :path, fn -> Map.get(args, "path") end)
    timeout = Keyword.get_lazy(opts, :timeout, &timeout/0)

    try do
      do_run(args, fun, timeout, path)
    after
      remove_file(path)
    end
  end

  # The task removes the file itself: if the Oban job is killed from outside (for example
  # cancelled while it executes), its `after` never runs but the task, which is not linked to
  # it, goes on and ends. Removing a file that is already gone is not an error.
  defp run_and_remove(fun, args, path) do
    fun.(args)
  after
    remove_file(path)
  end

  defp do_run(%{"job_id" => job_id} = args, fun, timeout, path) do
    task = Task.Supervisor.async_nolink(@supervisor, fn -> run_and_remove(fun, args, path) end)

    case Task.yield(task, timeout) || Task.shutdown(task, :brutal_kill) do
      {:ok, result} ->
        result

      nil ->
        fail(job_id, "Process stopped: the upload took longer than #{format(timeout)}")

      {:exit, reason} ->
        Logger.error("Upload job #{job_id} stopped unexpectedly: #{inspect(reason)}")
        fail(job_id, "Process stopped unexpectedly")
    end
  end

  @doc "The configured time limit of an upload, in milliseconds"
  @spec timeout() :: pos_integer()
  def timeout do
    :td_core
    |> Application.get_env(__MODULE__, [])
    |> Keyword.get(:timeout, @default_timeout)
  end

  defp fail(job_id, message) do
    Logger.error("Upload job #{job_id} marked as FAILED: #{message}")
    UploadJobs.create_failed(job_id, message)
    {:error, message}
  rescue
    e ->
      Logger.error("Could not mark upload job #{job_id} as FAILED: #{Exception.message(e)}")
      {:error, message}
  end

  defp format(ms) when ms > 0 and rem(ms, 60_000) == 0, do: "#{div(ms, 60_000)} minutes"
  defp format(ms), do: "#{ms} ms"

  defp remove_file(path) when is_binary(path), do: File.rm(path)
  defp remove_file(_path), do: :ok
end
