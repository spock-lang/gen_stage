defmodule GenStage.DSTPartitionDispatcherInfoHangReproTest do
  use ExUnit.Case, async: true

  alias GenStage.PartitionDispatcher, as: D

  defmodule InfoProducer do
    use GenStage
    def start_link(opts), do: GenStage.start_link(__MODULE__, opts)
    def init({parent, dispatcher}), do: {:producer, {parent, 1}, dispatcher: dispatcher}
    def handle_demand(demand, {parent, next}) when demand > 0 do
      {:noreply, Enum.to_list(next..(next + demand - 1)), {parent, next + demand}}
    end
    def handle_info(msg, {parent, _} = state) do
      send(parent, {:producer_info, msg})
      {:noreply, [], state}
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
    def handle_events(events, _from, parent) do
      send(parent, {:events, self(), events})
      {:noreply, [], parent}
    end
  end

  test "dispatch exactly matching partition demand resets demand to integer 0 so info/2 is delivered immediately" do
    pid = self()
    ref = make_ref()
    {:ok, disp} = D.init(partitions: 2, hash: fn e -> {e, rem(e, 2)} end)
    {:ok, 0, disp} = D.subscribe([partition: 1], {pid, ref}, disp)
    {:ok, 1, disp} = D.ask(1, {pid, ref}, disp)
    {:ok, [], disp} = D.dispatch([1], 1, disp)
    assert_received {:"$gen_consumer", {_, ^ref}, [1]}

    {:ok, _disp} = D.info(:done_after_exact_dispatch, disp)
    assert_received :done_after_exact_dispatch
  end

  test "ask exactly draining a partition queue delivers trailing queued info and resets queue to integer 0" do
    pid = self()
    ref0 = make_ref()
    ref1 = make_ref()
    {:ok, disp} = D.init(partitions: 2, hash: fn e -> {e, rem(e, 2)} end)
    {:ok, 0, disp} = D.subscribe([partition: 0], {pid, ref0}, disp)
    {:ok, 0, disp} = D.subscribe([partition: 1], {pid, ref1}, disp)

    {:ok, 1, disp} = D.ask(1, {pid, ref1}, disp)
    {:ok, [], disp} = D.dispatch([2], 1, disp)

    {:ok, disp} = D.info(:done_trailing, disp)
    refute_received :done_trailing

    {:ok, 1, disp} = D.ask(1, {pid, ref0}, disp)
    assert_received {:"$gen_consumer", {_, ^ref0}, [2]}
    assert_received :done_trailing

    {:ok, _disp} = D.info(:done_subsequent, disp)
    assert_received :done_subsequent
  end

  test "end-to-end GenStage.sync_info delivers message after exact-demand dispatch on PartitionDispatcher" do
    {:ok, p} = InfoProducer.start_link({self(), {D, partitions: 2, hash: fn e -> {e, rem(e, 2)} end}})
    {:ok, c} = ManualConsumer.start_link(self())
    {:ok, ref} = GenStage.sync_subscribe(c, to: p, partition: 1)

    GenStage.cast(c, {:ask, {p, ref}, 1})
    assert_receive {:events, ^c, [1]}, 500

    :ok = GenStage.sync_info(p, :flush_done)
    assert_receive {:producer_info, :flush_done}, 500

    GenStage.stop(c)
    GenStage.stop(p)
  end
end
