defmodule TdCore.XLSX.UploadLifecycleTest do
  use ExUnit.Case

  import ExUnit.CaptureLog
  import Mox

  alias TdCluster.TestHelpers.TdAuditMock.UploadJobs
  alias TdCore.XLSX.UploadLifecycle

  setup :set_mox_from_context
  setup :verify_on_exit!

  setup do
    dir = Path.join(System.tmp_dir!(), "upload_lifecycle_#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)

    path = Path.join(dir, "upload.xlsx")
    File.write!(path, "xlsx")

    [path: path, args: %{"job_id" => 42, "path" => path}]
  end

  describe "run/3" do
    test "returns the result of the work and removes the file", %{args: args, path: path} do
      assert {:ok, :done} = UploadLifecycle.run(args, fn ^args -> {:ok, :done} end)
      refute File.exists?(path)
    end

    test "marks the upload as FAILED when it takes longer than the time limit", %{
      args: args,
      path: path
    } do
      test_pid = self()
      message = "Process stopped: the upload took longer than 50 ms"

      UploadJobs.create_failed(&expect/4, 42, message)

      log =
        capture_log(fn ->
          assert {:error, ^message} =
                   UploadLifecycle.run(
                     args,
                     fn _ ->
                       send(test_pid, {:working, self()})
                       Process.sleep(:infinity)
                     end,
                     timeout: 50
                   )
        end)

      assert_received {:working, task}
      refute Process.alive?(task)
      refute File.exists?(path)
      assert log =~ "Upload job 42 marked as FAILED"
    end

    test "describes a time limit of 0 in milliseconds, not as 0 minutes", %{args: args} do
      message = "Process stopped: the upload took longer than 0 ms"

      UploadJobs.create_failed(&expect/4, 42, message)

      capture_log(fn ->
        assert {:error, ^message} =
                 UploadLifecycle.run(args, fn _ -> Process.sleep(:infinity) end, timeout: 0)
      end)
    end

    test "marks the upload as FAILED when the work exits", %{args: args, path: path} do
      UploadJobs.create_failed(&expect/4, 42, "Process stopped unexpectedly")

      log =
        capture_log(fn ->
          assert {:error, "Process stopped unexpectedly"} =
                   UploadLifecycle.run(args, fn _ -> exit(:killed_by_test) end)
        end)

      assert log =~ "Upload job 42 stopped unexpectedly"
      refute File.exists?(path)
    end

    test "does not stop the caller when td-audit cannot be reached", %{args: args} do
      expect(MockClusterHandler, :call!, fn :audit, TdAudit.UploadJobs, :create_failed, _ ->
        raise TdCluster.ClusterError, service: :audit, error: :nodedown
      end)

      log =
        capture_log(fn ->
          assert {:error, "Process stopped unexpectedly"} =
                   UploadLifecycle.run(args, fn _ -> exit(:boom) end)
        end)

      assert log =~ "Could not mark upload job 42 as FAILED"
    end

    test "the work removes the file when the job that waits for it is killed", %{
      args: args,
      path: path
    } do
      test_pid = self()

      # the job process waits for the work; it is killed while the work runs, as Oban does
      # when an executing job is cancelled, so its own clean up never runs
      job =
        spawn(fn ->
          UploadLifecycle.run(args, fn _ ->
            send(test_pid, {:working, self()})

            receive do
              :finish -> :ok
            end
          end)
        end)

      assert_receive {:working, task}
      Process.exit(job, :kill)
      refute Process.alive?(job)
      assert File.exists?(path)

      ref = Process.monitor(task)
      send(task, :finish)
      assert_receive {:DOWN, ^ref, :process, ^task, _}

      refute File.exists?(path)
    end

    test "removes the file given in the options", %{path: path} do
      args = %{"job_id" => 42, "relation_params" => %{"path" => path}}

      assert :ok = UploadLifecycle.run(args, fn _ -> :ok end, path: path)
      refute File.exists?(path)
    end
  end

  describe "timeout/0" do
    test "is two hours by default" do
      assert UploadLifecycle.timeout() == :timer.hours(2)
    end
  end
end
