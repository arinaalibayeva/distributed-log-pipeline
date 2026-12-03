"""Tests for the measurement script's helpers (the experiments themselves run real brokers for minutes)."""

from scripts.measure import _number, percentile_ms


def test_percentile_picks_the_nearest_rank_in_milliseconds():
    values = [i / 1000 for i in range(1, 101)]  # 1 ms to 100 ms
    assert percentile_ms(values, 50) == 51.0
    assert percentile_ms(values, 99) == 99.0
    assert percentile_ms([0.25], 95) == 250.0
    assert percentile_ms([], 50) is None


def test_csv_values_come_back_as_numbers():
    assert [_number(v) for v in ("3", "2.5", "", "None", "on")] == [3, 2.5, None, None, "on"]
