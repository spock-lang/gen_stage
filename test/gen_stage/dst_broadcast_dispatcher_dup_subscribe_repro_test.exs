defmodule GenStage.DSTBroadcastDispatcherDupSubscribeReproTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog
  alias GenStage.BroadcastDispatcher, as: D

  defmodule Producer do
    use GenStage
    def start_link(opts), do: GenStage.start_link(__MODULE__, opts)
    def init(opts), do: {:producer, 1, opts}
    def handle_demand(demand, next) when demand > 0 do
      {:noreply, Enum.to_list(next..(next + demand - 1)), next + demand}
    end
  end

  defmodule ManualConsumer do
    use GenStage
    def start_link(parent), do: GenStage.start_link(__MODULE__, parent)
    def init(parent), do: {:consumer, parent}
    def handle_subscribe(:producer, _opts, _from, parent), do: {:manual, parent}
    def handle_cast({:ask, from, n}, parent) do
      GenStage.ask(from, n)
      {:noreply, [], parent}
    end
    def handle_events(events, from, parent) do
      send(parent, {:events, self(), from, events})
      {:noreply, [], parent}
    end
  end

  test "cancel for a rejected duplicate subscription does not remove pid from subscribed_processes" do
    pid = self()
    ref1 = make_ref()
    ref2 = make_ref()
    ref3 = make_ref()

    {:ok, disp} = D.init([])
    {:ok, 0, disp} = D.subscribe([], {pid, ref1}, disp)

    capture_log(fn ->
      assert {:error, :already_subscribed} = D.subscribe([], {pid, ref2}, disp)
    end)

    {:ok, 0, disp} = D.cancel({pid, ref2}, disp)

    capture_log(fn ->
      assert {:error, :already_subscribed} = D.subscribe([], {pid, ref3}, disp)
    end)
  end

  test "end-to-end GenStage prevents third subscribe from bypassing BroadcastDispatcher duplicate guard" do
    {:ok, p} = Producer.start_link(dispatcher: D)
    {:ok, c} = ManualConsumer.start_link(self())

    {:ok, ref1} = GenStage.sync_subscribe(c, to: p)

    capture_log(fn ->
      {:ok, _ref2} = GenStage.sync_subscribe(c, to: p)
      :sys.get_state(p)
      :sys.get_state(c)

      {:ok, ref3} = GenStage.sync_subscribe(c, to: p)
      :sys.get_state(p)
      :sys.get_state(c)

      GenStage.cast(c, {:ask, {p, ref1}, 3})
      GenStage.cast(c, {:ask, {p, ref3}, 3})

      assert_receive {:events, ^c, {^p, ^ref1}, [1, 2, 3]}, 500
      refute_receive {:events, ^c, {^p, ^ref3}, _}, 100
    end)

    GenStage.stop(c)
    GenStage.stop(p)
  end
end
