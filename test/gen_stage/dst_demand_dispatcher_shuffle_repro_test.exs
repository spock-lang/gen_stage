defmodule GenStage.DSTDemandDispatcherShuffleReproTest do
  use ExUnit.Case, async: true

  alias GenStage.DemandDispatcher, as: D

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
    def handle_events(events, _from, parent) do
      send(parent, {:events, self(), events})
      {:noreply, [], parent}
    end
  end

  test "shuffle_demands_on_first_dispatch preserves descending demand order and never stalls behind 0-demand consumer" do
    pid = self()
    ref1 = make_ref()
    ref2 = make_ref()
    ref3 = make_ref()

    {:ok, disp} = D.init(shuffle_demands_on_first_dispatch: true)
    {:ok, 0, disp} = D.subscribe([], {pid, ref1}, disp)
    {:ok, 0, disp} = D.subscribe([], {pid, ref2}, disp)
    {:ok, 0, disp} = D.subscribe([], {pid, ref3}, disp)
    {:ok, 5, disp} = D.ask(5, {pid, ref1}, disp)

    for seed <- 1..30 do
      :rand.seed(:exsss, {seed, seed * 31, seed * 97})
      {:ok, left, {demands, _pending, _max, false}} = D.dispatch([1, 2, 3, 4, 5], 5, disp)
      assert left == [], "seed=#{seed}: events were buffered instead of dispatched to ref1: #{inspect(left)}"
      counts = Enum.map(demands, &elem(&1, 0))
      assert counts == Enum.sort(counts, &>=/2), "seed=#{seed}: demands not sorted descending: #{inspect(counts)}"
      assert_received {:"$gen_consumer", {_, ^ref1}, [1, 2, 3, 4, 5]}
    end
  end

  test "end-to-end GenStage producer with shuffle_demands_on_first_dispatch does not stall active consumer" do
    for _ <- 1..20 do
      {:ok, p} = Producer.start_link(dispatcher: {D, shuffle_demands_on_first_dispatch: true})
      {:ok, c1} = ManualConsumer.start_link(self())
      {:ok, c2} = ManualConsumer.start_link(self())
      {:ok, ref1} = GenStage.sync_subscribe(c1, to: p)
      {:ok, _ref2} = GenStage.sync_subscribe(c2, to: p)
      :sys.get_state(p)

      GenStage.cast(c1, {:ask, {p, ref1}, 5})
      assert_receive {:events, ^c1, [1, 2, 3, 4, 5]}, 500

      GenStage.stop(c1)
      GenStage.stop(c2)
      GenStage.stop(p)
    end
  end
end
