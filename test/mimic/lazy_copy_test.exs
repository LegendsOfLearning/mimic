defmodule Mimic.LazyCopyTest do
  use ExUnit.Case, async: true

  test "concurrent first use copies a marked module once and every caller gets :ok" do
    # LazyCopyTarget is marked in test_helper but stubbed nowhere else, so it is
    # still uncopied here — the copy is driven lazily by the calls below.
    refute Mimic.Module.copied?(LazyCopyTarget)

    parent = self()
    count = 25

    for _ <- 1..count do
      spawn(fn -> send(parent, {:result, Mimic.Server.ensure_copied(LazyCopyTarget)}) end)
    end

    results =
      for _ <- 1..count do
        assert_receive {:result, result}, 30_000
        result
      end

    assert results == List.duplicate(:ok, count)
    assert Mimic.Module.copied?(LazyCopyTarget)

    # The backup still holds the original implementation. A second concurrent
    # copy would have renamed the freshly-installed mock into the backup, so an
    # intact original proves the racing callers coalesced onto a single copy.
    original = Mimic.Module.original(LazyCopyTarget)
    assert original.value() == 0
  end
end
