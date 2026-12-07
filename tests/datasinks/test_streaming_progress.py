"""Tests for BaseDataSink._await_streaming_query: progress of each micro-batch."""

import warnings

import pytest

from laktory import models


class _Query:
    """Streaming query stub: `recentProgress` of each poll, then terminated."""

    def __init__(self, polls):
        self.polls = list(polls)
        self.i = -1

    def awaitTermination(self, timeout):
        self.i += 1
        return self.i >= len(self.polls) - 1

    @property
    def recentProgress(self):
        ids = self.polls[min(max(self.i, 0), len(self.polls) - 1)]
        return [{"batchId": i, "numInputRows": 1} for i in ids]


def _sink():
    return models.FileDataSink(path="/tmp/x", format="DELTA")


def test_progress_collected_across_polls():
    """Batches that leave `recentProgress` after being read are kept."""
    sink = _sink()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        sink._await_streaming_query(_Query([[3, 4], [4, 5, 6], [6, 7]]))
    assert [p["batchId"] for p in sink.streaming_progress] == [3, 4, 5, 6, 7]


def test_progress_missing_batches_warns():
    """Batches dropped between two reads are reported as missing."""
    sink = _sink()
    with pytest.warns(UserWarning, match=r"micro-batches 3, 6-8 .* partial"):
        sink._await_streaming_query(_Query([[1, 2], [4, 5], [9]]))
    assert [p["batchId"] for p in sink.streaming_progress] == [1, 2, 4, 5, 9]
