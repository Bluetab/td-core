defmodule TdCore.XLSX.UploadReconcilerTest do
  use ExUnit.Case

  @moduletag :capture_log

  import ExUnit.CaptureLog
  import Mox

  alias TdCluster.TestHelpers.TdAuditMock.UploadJobs
  alias TdCore.XLSX.UploadReconciler

  @message "Process stopped unexpectedly"
  @started_at ~U[2026-12-03 10:00:00.000000Z]

  setup :verify_on_exit!

  setup do
    test_pid = self()
    dir = Path.join(System.tmp_dir!(), "upload_reconciler_#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)

    opts = [
      started_at: @started_at,
      retry_interval: 0,
      cancel_job: fn job ->
        send(test_pid, {:cancelled, job.id})
        :ok
      end
    ]

    [dir: dir, opts: opts]
  end

  defp orphans(jobs) do
    test_pid = self()

    fn started_at ->
      send(test_pid, {:listed, started_at})
      jobs
    end
  end

  defp upload_file(dir, name) do
    path = Path.join(dir, name)
    File.write!(path, "xlsx")
    path
  end

  describe "reconcile/1" do
    test "marks the orphan uploads as FAILED, cancels their jobs and removes their files", %{
      dir: dir,
      opts: opts
    } do
      path_1 = upload_file(dir, "one.xlsx")
      path_2 = upload_file(dir, "two.xlsx")

      jobs = [
        %{id: 1, args: %{"job_id" => 11, "path" => path_1}},
        %{id: 2, args: %{"job_id" => 12, "path" => path_2}}
      ]

      UploadJobs.create_failed(&expect/4, 11, @message)
      UploadJobs.create_failed(&expect/4, 12, @message)

      assert %{closed: [1, 2], pending: []} =
               UploadReconciler.reconcile([list_orphans: orphans(jobs)] ++ opts)

      assert_received {:listed, @started_at}
      assert_received {:cancelled, 1}
      assert_received {:cancelled, 2}
      refute File.exists?(path_1)
      refute File.exists?(path_2)
    end

    test "does nothing when there are no orphan uploads", %{opts: opts} do
      log =
        capture_log([level: :info], fn ->
          assert %{closed: [], pending: []} =
                   UploadReconciler.reconcile([list_orphans: orphans([])] ++ opts)
        end)

      assert log =~ "no unfinished uploads"
      refute_received {:cancelled, _}
    end

    test "uses the injected file path", %{dir: dir, opts: opts} do
      path = upload_file(dir, "links.xlsx")
      job = %{id: 3, args: %{"job_id" => 13, "relation_params" => %{"path" => path}}}

      UploadJobs.create_failed(&expect/4, 13, @message)

      opts =
        [
          list_orphans: orphans([job]),
          file_path: fn %{args: %{"relation_params" => %{"path" => path}}} -> path end
        ] ++ opts

      assert %{closed: [3]} = UploadReconciler.reconcile(opts)
      refute File.exists?(path)
    end

    test "closes a job whose file no longer exists", %{dir: dir, opts: opts} do
      job = %{id: 4, args: %{"job_id" => 14, "path" => Path.join(dir, "gone.xlsx")}}

      UploadJobs.create_failed(&expect/4, 14, @message)

      assert %{closed: [4]} = UploadReconciler.reconcile([list_orphans: orphans([job])] ++ opts)
      assert_received {:cancelled, 4}
    end

    test "retries writing the failure while td-audit cannot be reached", %{opts: opts} do
      job = %{id: 5, args: %{"job_id" => 15}}

      expect(MockClusterHandler, :call!, fn :audit, TdAudit.UploadJobs, :create_failed, _ ->
        raise TdCluster.ClusterError, service: :audit, error: :nodedown
      end)

      UploadJobs.create_failed(&expect/4, 15, @message)

      assert %{closed: [5], pending: []} =
               UploadReconciler.reconcile([list_orphans: orphans([job])] ++ opts)

      assert_received {:cancelled, 5}
    end

    test "leaves the job executing for the next start when td-audit never answers", %{
      dir: dir,
      opts: opts
    } do
      path = upload_file(dir, "pending.xlsx")
      job = %{id: 6, args: %{"job_id" => 16, "path" => path}}

      expect(MockClusterHandler, :call!, 3, fn :audit, TdAudit.UploadJobs, :create_failed, _ ->
        raise TdCluster.ClusterError, service: :audit, error: :nodedown
      end)

      log =
        capture_log(fn ->
          assert %{closed: [], pending: [6]} =
                   UploadReconciler.reconcile([list_orphans: orphans([job]), attempts: 3] ++ opts)
        end)

      assert log =~ "will be retried on the next start"
      refute_received {:cancelled, 6}
      assert File.exists?(path)
    end

    test "closes the job when td-audit rejects the failure", %{opts: opts} do
      job = %{id: 7, args: %{"job_id" => 17}}

      UploadJobs.create_failed(&expect/4, 17, @message, {:error, :not_found})

      log =
        capture_log(fn ->
          assert %{closed: [7]} =
                   UploadReconciler.reconcile([list_orphans: orphans([job])] ++ opts)
        end)

      assert log =~ "td-audit rejected the failure of upload job 17"
      assert_received {:cancelled, 7}
    end

    test "cancels a job without job_id in its args", %{opts: opts} do
      job = %{id: 8, args: %{}}

      log =
        capture_log(fn ->
          assert %{closed: [8]} =
                   UploadReconciler.reconcile([list_orphans: orphans([job])] ++ opts)
        end)

      assert log =~ "job 8 has no job_id in its args"
      assert_received {:cancelled, 8}
    end

    test "counts a job as closed once FAILED is written, even if cancelling it raises", %{
      dir: dir,
      opts: opts
    } do
      path = upload_file(dir, "cancel_fails.xlsx")

      jobs = [
        %{id: 9, args: %{"job_id" => 19, "path" => path}},
        %{id: 10, args: %{"job_id" => 20}}
      ]

      test_pid = self()

      # FAILED is written once: the job is not left pending, so the next start does not write it
      # again for the same upload
      UploadJobs.create_failed(&expect/4, 19, @message)
      UploadJobs.create_failed(&expect/4, 20, @message)

      cancel_job = fn
        %{id: 9} ->
          raise "db down"

        job ->
          send(test_pid, {:cancelled, job.id})
          :ok
      end

      log =
        capture_log(fn ->
          assert %{closed: [9, 10], pending: []} =
                   UploadReconciler.reconcile(
                     [list_orphans: orphans(jobs), cancel_job: cancel_job] ++ opts
                   )
        end)

      assert log =~ "could not cancel job 9: db down"
      assert_received {:cancelled, 10}
      # the file is still removed after the cancel failed
      refute File.exists?(path)
    end

    test "counts a job as closed once FAILED is written, even if removing its file raises", %{
      opts: opts
    } do
      job = %{id: 21, args: %{"job_id" => 31}}

      UploadJobs.create_failed(&expect/4, 31, @message)

      log =
        capture_log(fn ->
          assert %{closed: [21], pending: []} =
                   UploadReconciler.reconcile(
                     [list_orphans: orphans([job]), file_path: fn _ -> raise "disk error" end] ++
                       opts
                   )
        end)

      assert log =~ "could not remove the file of job 21: disk error"
      assert_received {:cancelled, 21}
    end

    test "leaves a job pending when writing FAILED raises unexpectedly", %{opts: opts} do
      job = %{id: 22, args: %{"job_id" => 32}}

      expect(MockClusterHandler, :call!, fn :audit, TdAudit.UploadJobs, :create_failed, _ ->
        raise ArgumentError, "unexpected"
      end)

      log =
        capture_log(fn ->
          assert %{closed: [], pending: [22]} =
                   UploadReconciler.reconcile([list_orphans: orphans([job]), attempts: 1] ++ opts)
        end)

      assert log =~ "will be retried on the next start"
      refute_received {:cancelled, 22}
    end

    test "requires list_orphans and cancel_job" do
      assert_raise KeyError, fn -> UploadReconciler.reconcile(cancel_job: & &1) end
      assert_raise KeyError, fn -> UploadReconciler.reconcile(list_orphans: fn _ -> [] end) end
    end
  end

  describe "started_at/0" do
    test "returns a time in the past, before any job of this start" do
      started_at = UploadReconciler.started_at()

      assert DateTime.compare(started_at, DateTime.utc_now()) == :lt
    end
  end
end
