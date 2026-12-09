defmodule TdCore.XLSX.UploadReconciler do
  @moduledoc """
  Closes as `FAILED` the XLSX uploads that a restart of the service left unfinished.

  An upload runs as an Oban job. If the service stops while the job is executing, the job
  stays `executing` in Oban and its upload job stays `STARTED` in td-audit: nothing else
  closes it, so the user keeps seeing it as in progress.

  Each service calls `reconcile/1` once on startup (a Quantum `@reboot` job). This module
  does not depend on Oban or Ecto: the service passes the functions that use its own Oban and
  Repo.

  ## Options

    * `:list_orphans` (required) - `(started_at -> [job])`. Returns the upload jobs of the
      service that are `executing` and were attempted before `started_at`. `started_at` is the
      start of this VM, so no job run by this start can be returned: an upload that runs
      normally is never touched.
    * `:cancel_job` (required) - `(job -> term)`. Cancels the job in Oban, so that it does
      not stay `executing`.
    * `:file_path` - `(job -> path | nil)`. The uploaded file of the job. Default:
      `job.args["path"]`.
    * `:started_at` - Default: `started_at/0`.
    * `:attempts` and `:retry_interval` - td-audit may not be reachable yet when the service
      starts, so writing the failure is retried. Default: 12 attempts, 5 seconds apart.

  For each orphan job the upload job is marked as `FAILED` in td-audit with the message
  #{inspect("Process stopped unexpectedly")}, then the Oban job is cancelled and its file
  removed. If td-audit cannot be reached, the Oban job is left as it is, so the next start
  tries again.
  """

  require Logger

  alias TdCluster.Cluster.TdAudit.UploadJobs

  @message "Process stopped unexpectedly"
  @default_attempts 12
  @default_retry_interval :timer.seconds(5)

  @type job :: %{required(:id) => term(), required(:args) => map(), optional(atom()) => term()}
  @type result :: %{closed: [term()], pending: [term()]}

  @doc """
  Closes the uploads left unfinished by a previous start of the service.

  Returns the ids of the Oban jobs that were closed and of those left `executing` because
  td-audit could not be reached.
  """
  @spec reconcile(keyword()) :: result()
  def reconcile(opts) do
    config = build_config(opts)

    config.started_at
    |> config.list_orphans.()
    |> Enum.reduce(%{closed: [], pending: []}, &reconcile_job(&1, &2, config))
    |> Map.new(fn {key, ids} -> {key, Enum.reverse(ids)} end)
    |> tap(&log_result/1)
  end

  @doc """
  Returns the time this VM started.

  A job attempted before it was run by a previous start of the service.
  """
  @spec started_at() :: DateTime.t()
  def started_at do
    {uptime_ms, _} = :erlang.statistics(:wall_clock)
    DateTime.add(DateTime.utc_now(), -uptime_ms, :millisecond)
  end

  @doc "The message of the failure written for an orphan upload"
  @spec message() :: String.t()
  def message, do: @message

  # Once FAILED is written the upload is closed for the user, so the job counts as closed even
  # if cancelling it or removing its file fails: retrying would only write FAILED again on the
  # next start.
  defp reconcile_job(%{id: id} = job, acc, config) do
    case safely(fn -> write_failed(job, config) end, "close job #{id}") do
      :ok ->
        safely(fn -> config.cancel_job.(job) end, "cancel job #{id}")
        safely(fn -> remove_file(config.file_path.(job)) end, "remove the file of job #{id}")
        Map.update!(acc, :closed, &[id | &1])

      _error ->
        Map.update!(acc, :pending, &[id | &1])
    end
  end

  defp safely(fun, what) do
    fun.()
  rescue
    e ->
      Logger.error("Upload reconciliation could not #{what}: #{Exception.message(e)}")
      :error
  end

  defp write_failed(%{id: id, args: args}, config) do
    case Map.get(args, "job_id") do
      nil ->
        Logger.warning("Upload reconciliation: job #{id} has no job_id in its args")
        :ok

      job_id ->
        do_write_failed(job_id, config.attempts, config)
    end
  end

  defp do_write_failed(job_id, attempts_left, config) do
    case UploadJobs.create_failed(job_id, @message) do
      {:error, reason} ->
        Logger.error(
          "Upload reconciliation: td-audit rejected the failure of upload job " <>
            "#{job_id}: #{inspect(reason)}"
        )

        :ok

      _ok ->
        Logger.info("Upload job #{job_id} marked as FAILED: #{@message}")
        :ok
    end
  rescue
    e ->
      if attempts_left > 1 do
        Process.sleep(config.retry_interval)
        do_write_failed(job_id, attempts_left - 1, config)
      else
        Logger.error(
          "Upload reconciliation could not mark upload job #{job_id} as FAILED, " <>
            "it will be retried on the next start: #{Exception.message(e)}"
        )

        :error
      end
  end

  defp remove_file(path) when is_binary(path), do: File.rm(path)
  defp remove_file(_path), do: :ok

  defp log_result(%{closed: [], pending: []}),
    do: Logger.info("Upload reconciliation: no unfinished uploads")

  defp log_result(%{closed: closed, pending: pending}) do
    Logger.info(
      "Upload reconciliation: #{length(closed)} uploads closed as FAILED, " <>
        "#{length(pending)} left for the next start"
    )
  end

  defp build_config(opts) do
    %{
      list_orphans: Keyword.fetch!(opts, :list_orphans),
      cancel_job: Keyword.fetch!(opts, :cancel_job),
      file_path: Keyword.get(opts, :file_path, &default_file_path/1),
      started_at: Keyword.get_lazy(opts, :started_at, &started_at/0),
      attempts: Keyword.get(opts, :attempts, @default_attempts),
      retry_interval: Keyword.get(opts, :retry_interval, @default_retry_interval)
    }
  end

  defp default_file_path(%{args: args}), do: Map.get(args, "path")
end
