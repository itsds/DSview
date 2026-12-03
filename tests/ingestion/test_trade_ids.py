"""Tests for ingestion/trade_ids.py: snapshots fill a reconnect's gap, never repeat a trade."""

from __future__ import annotations

import logging

from trade_ids import TradeIdGate


def _offer(gate: TradeIdGate, symbol: str, ids, snapshot: bool):
    return gate.admit(symbol, list(ids), snapshot)


def test_the_first_snapshot_is_only_a_starting_point():
    gate = TradeIdGate("Test")
    # A previous run may already have sent these.
    assert _offer(gate, "M", range(1, 101), snapshot=True) == []
    assert _offer(gate, "M", [101, 102], snapshot=False) == [101, 102]


def test_a_reconnects_snapshot_sends_only_what_was_missed():
    gate = TradeIdGate("Test")
    _offer(gate, "M", range(1, 51), snapshot=True)
    assert _offer(gate, "M", [51, 52, 53], snapshot=False) == [51, 52, 53]
    # The connection drops; the next one's snapshot overlaps what was sent.
    assert _offer(gate, "M", range(10, 60), snapshot=True) == [54, 55, 56, 57, 58, 59]
    assert _offer(gate, "M", [58, 59, 60], snapshot=False) == [60]


def test_without_a_snapshot_the_first_update_starts_the_market():
    gate = TradeIdGate("Test")
    assert _offer(gate, "M", [7, 8], snapshot=False) == [7, 8]


def test_a_batch_comes_back_oldest_first():
    gate = TradeIdGate("Test")
    _offer(gate, "M", [1], snapshot=True)
    assert _offer(gate, "M", [4, 2, 3], snapshot=False) == [2, 3, 4]


def test_markets_are_followed_apart():
    gate = TradeIdGate("Test")
    _offer(gate, "A", [100], snapshot=True)
    _offer(gate, "B", [5], snapshot=True)
    assert _offer(gate, "A", [6, 101], snapshot=False) == [101]
    assert _offer(gate, "B", [6, 101], snapshot=False) == [6, 101]


def test_a_gap_past_the_snapshots_reach_is_logged_with_its_size(caplog):
    gate = TradeIdGate("Test")
    _offer(gate, "M", [10], snapshot=True)
    with caplog.at_level(logging.WARNING, logger="trade_ids"):
        assert _offer(gate, "M", range(40, 45), snapshot=True) == [40, 41, 42, 43, 44]
        assert _offer(gate, "M", [45], snapshot=False) == [45]
    [record] = caplog.records
    assert "M: 29 trades missed (ids 11 to 39) before this snapshot reaches back" in record.getMessage()
