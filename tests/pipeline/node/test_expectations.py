"""Tests for DataQualityExpectation on PipelineNode - WARN/DROP/QUARANTINE/FAIL, AGGREGATE, streaming, tolerance."""

import pytest

from laktory import models
from laktory._testing import StreamingSource
from laktory._testing import get_df0
from laktory.exceptions import DataQualityCheckFailedError
from laktory.exceptions import DataQualityExpectationsNotSupported
from laktory.exceptions import LaktoryDeprecationWarning


def _node_with(action, expr="x1 < 3", backend="POLARS", lazy=True):
    df0 = get_df0(backend, lazy=lazy)
    return models.PipelineNode(
        name="node0",
        sources=[{"df": df0}],
        expectations=[
            models.DataQualityExpectation(name="check", expr=expr, action=action)
        ],
    )


@pytest.mark.parametrize("backend", ["POLARS", "PYSPARK"])
def test_warn(backend):
    node = _node_with("WARN", backend=backend)
    node.execute()
    o = node.output_df.collect().to_pandas()
    assert node.checks[0].status == "FAIL"
    assert node.checks[0].rows_count == 3
    assert node.checks[0].fails_count == 1
    assert len(o) == 3  # WARN keeps all rows


@pytest.mark.parametrize("backend", ["POLARS", "PYSPARK"])
def test_drop(backend):
    node = _node_with("DROP", backend=backend)
    node.execute()
    o = node.output_df.collect().to_pandas()
    assert node.checks[0].status == "FAIL"
    assert node.checks[0].rows_count == 3
    assert node.checks[0].fails_count == 1
    assert len(o) == 2  # DROP removes failing row


@pytest.mark.parametrize("backend", ["POLARS", "PYSPARK"])
def test_quarantine(backend):
    node = _node_with("QUARANTINE", backend=backend)
    node.execute()
    o = node.output_df.collect().to_pandas()
    q = node.quarantine_df.collect().to_pandas()
    assert node.checks[0].status == "FAIL"
    assert node.checks[0].fails_count == 1
    assert len(o) == 2
    assert len(q) == 1
    assert o["x1"].max() < 3
    assert q["x1"].min() >= 3


@pytest.mark.parametrize("backend", ["POLARS", "PYSPARK"])
def test_quarantine_sink_gets_quarantine_data(backend, tmp_path):
    """Regression test for #658: the quarantine sink must receive the
    quarantine DataFrame, not a duplicate of the output DataFrame."""
    df0 = get_df0(backend, lazy=True)
    mode = "OVERWRITE" if backend == "PYSPARK" else None
    primary_path = str(tmp_path / "primary") + ("/" if backend == "PYSPARK" else "")
    quarantine_path = str(tmp_path / "quarantine") + (
        "/" if backend == "PYSPARK" else ""
    )

    node = models.PipelineNode(
        name="node0",
        sources=[{"df": df0}],
        expectations=[
            models.DataQualityExpectation(
                name="check", expr="x1 < 3", action="QUARANTINE"
            )
        ],
        sinks=[
            {"path": primary_path, "format": "PARQUET", "mode": mode},
            {
                "path": quarantine_path,
                "format": "PARQUET",
                "mode": mode,
                "is_quarantine": True,
            },
        ],
    )
    node.execute()

    primary = node.primary_sink.read().collect().to_pandas()
    quarantine = node.quarantine_sinks[0].read().collect().to_pandas()

    assert len(primary) == 2
    assert len(quarantine) == 1
    assert primary["x1"].max() < 3
    assert quarantine["x1"].min() >= 3


@pytest.mark.parametrize("backend", ["POLARS", "PYSPARK"])
def test_fail(backend):
    node = _node_with("FAIL", backend=backend)
    with pytest.raises(DataQualityCheckFailedError):
        node.execute()
    assert node.checks[0].status == "FAIL"


@pytest.mark.parametrize("backend", ["POLARS", "PYSPARK"])
def test_aggregate_pass(backend):
    df0 = get_df0(backend, lazy=True)
    node = models.PipelineNode(
        name="node0",
        sources=[{"df": df0}],
        expectations=[
            models.DataQualityExpectation(
                name="max ok",
                expr="nw.max('x1') <= 10",
                action="WARN",
                type="AGGREGATE",
            )
        ],
    )
    node.execute()
    assert node.checks[0].status == "PASS"
    assert node.checks[0].fails_count is None


@pytest.mark.parametrize("backend", ["POLARS", "PYSPARK"])
def test_aggregate_fail_raises(backend):
    df0 = get_df0(backend, lazy=True)
    node = models.PipelineNode(
        name="node0",
        sources=[{"df": df0}],
        expectations=[
            models.DataQualityExpectation(
                name="max too big",
                expr="nw.max('x1') > 5",
                action="FAIL",
                type="AGGREGATE",
            )
        ],
    )
    with pytest.raises(DataQualityCheckFailedError):
        node.execute()
    assert node.checks[0].status == "FAIL"
    assert node.checks[0].fails_count is None


def test_aggregate_on_stream_raises():
    with pytest.raises(DataQualityExpectationsNotSupported):
        models.PipelineNode(
            name="node0",
            sources=[{"path": "some_path", "format": "DELTA", "as_stream": True}],
            expectations=[
                {"name": "row count ok", "expr": "count(*) > 20", "type": "AGGREGATE"},
            ],
        )


def test_tolerance_on_stream_raises():
    with pytest.raises(DataQualityExpectationsNotSupported):
        models.PipelineNode(
            name="node0",
            sources=[{"path": "some_path", "format": "DELTA", "as_stream": True}],
            expectations=[
                {
                    "name": "close ok",
                    "expr": "close < 300",
                    "action": "WARN",
                    "tolerance": {"abs": 20},
                },
            ],
        )


@pytest.mark.parametrize("backend", ["POLARS", "PYSPARK"])
def test_multi_expectations(backend):
    df0 = get_df0(backend, lazy=True)
    node = models.PipelineNode(
        name="node0",
        sources=[{"df": df0}],
        expectations=[
            models.DataQualityExpectation(
                name="quarantine x>=3", expr="x1 < 3", action="QUARANTINE"
            ),
            models.DataQualityExpectation(
                name="drop x<2", expr="x1 >= 2", action="DROP"
            ),
        ],
    )
    node.execute()
    o = node.output_df.collect().to_pandas()
    q = node.quarantine_df.collect().to_pandas()
    assert node.checks[0].status == "FAIL"
    assert node.checks[0].fails_count == 1
    assert node.checks[1].status == "FAIL"
    assert node.checks[1].fails_count == 1
    assert len(o) == 1
    assert len(q) == 1


def test_checks_populated():
    df0 = get_df0("POLARS", lazy=True)
    node = models.PipelineNode(
        name="node0",
        sources=[{"df": df0}],
        expectations=[
            models.DataQualityExpectation(name="check", expr="x1 < 3", action="WARN")
        ],
    )
    node.execute()
    checks = node.checks
    assert len(checks) == 1
    assert checks[0].status in ("PASS", "FAIL")
    assert checks[0].rows_count == 3


def _streaming_node(tmp_path, expectations, sinks=("a",), name="node0"):
    return models.PipelineNode(
        name=name,
        sources=[
            {"path": str(tmp_path / "source"), "format": "DELTA", "as_stream": True}
        ],
        expectations=expectations,
        sinks=[
            {"path": str(tmp_path / s), "format": "DELTA", "mode": "APPEND"}
            for s in sinks
        ],
    )


def _read(path):
    return sorted(
        models.FileDataSource(path=str(path), format="DELTA")
        .read()
        .collect()
        .to_pandas()["_idx"]
        .tolist()
    )


def test_streaming_multi(tmp_path):
    """Streaming expectations are checked in the sink queries: counts summed over
    the micro-batches of the run, no checkpoint of their own."""
    ss = StreamingSource(backend="PYSPARK")
    for _ in range(3):
        ss.write_to_delta(str(tmp_path / "source"))

    node = _streaming_node(
        tmp_path,
        [
            models.DataQualityExpectation(name="id_b", expr="id != 'b'", action="WARN"),
            models.DataQualityExpectation(
                name="batch2", expr="_batch_id != 2", action="QUARANTINE"
            ),
            models.DataQualityExpectation(name="drop3", expr="x1 != 3", action="DROP"),
        ],
    )
    node.sources[0].reader_kwargs = {"maxFilesPerTrigger": 1}

    with pytest.warns(UserWarning, match="Expectation 'id_b' for node 'node0' FAILED"):
        node.execute()

    progress = node.sinks[0].streaming_progress
    assert len(progress) == 3  # one micro-batch per source commit
    assert [c.model_dump(exclude={"variables"}) for c in node.checks] == [
        {"fails_count": 3, "rows_count": 9, "status": "FAIL"},
        {"fails_count": 3, "rows_count": 9, "status": "FAIL"},
        {"fails_count": 3, "rows_count": 9, "status": "FAIL"},
    ]
    # DROP and QUARANTINE rows are not written: batch 2 and x1 == 3 removed
    assert _read(tmp_path / "a") == [0, 1, 3, 4]


def test_streaming_two_sinks(tmp_path):
    """Each sink query reports the expectations of its own write."""
    ss = StreamingSource(backend="PYSPARK")
    ss.write_to_delta(str(tmp_path / "source"))

    node = _streaming_node(
        tmp_path,
        [models.DataQualityExpectation(name="id_b", expr="id != 'b'", action="WARN")],
        sinks=("a", "b"),
    )
    with pytest.warns(UserWarning) as record:
        node.execute()

    assert len([r for r in record if "id_b" in str(r.message)]) == 2
    for s in node.sinks:
        metrics = s.streaming_progress[0]["observedMetrics"]
        assert [k.rsplit(":", 1)[0] for k in metrics] == ["laktory_expectations:node0"]
    assert node.checks[0].fails_count == 1
    assert _read(tmp_path / "a") == _read(tmp_path / "b") == [0, 1, 2]


def test_streaming_fail(tmp_path):
    """A failing row of a FAIL expectation aborts its micro-batch before commit:
    earlier batches are written (and their counts reported), and the next run
    resumes at the failed batch."""
    ss = StreamingSource(backend="PYSPARK")
    for _ in range(3):
        ss.write_to_delta(str(tmp_path / "source"))

    node = _streaming_node(
        tmp_path,
        [
            models.DataQualityExpectation(
                name="no batch 1", expr="_batch_id != 1", action="FAIL"
            ),
            models.DataQualityExpectation(name="id_b", expr="id != 'b'", action="WARN"),
        ],
    )
    node.sources[0].reader_kwargs = {"maxFilesPerTrigger": 1}

    with pytest.warns(UserWarning, match="Expectation 'id_b' for node 'node0' FAILED"):
        with pytest.raises(DataQualityCheckFailedError) as e:
            node.execute()
    assert str(e.value).startswith(
        "Expectation 'no batch 1' failed on node 'node0' | expr: _batch_id != 1"
    )
    assert node.checks[0].status == "FAIL"
    # WARN counts of the micro-batch written before the failure (batch 0)
    assert node.checks[1].model_dump(exclude={"variables"}) == {
        "fails_count": 1,
        "rows_count": 3,
        "status": "FAIL",
    }
    assert _read(tmp_path / "a") == [0, 1, 2]  # batch 0 only

    # Without the expectation, the rerun resumes at batch 1
    node = _streaming_node(tmp_path, [])
    node.sources[0].reader_kwargs = {"maxFilesPerTrigger": 1}
    node.execute()
    assert _read(tmp_path / "a") == list(range(9))


def test_streaming_upstream_node_without_sinks(tmp_path):
    """The expectations of a node without sinks are checked in the query of the
    downstream node that reads it, and reported on the upstream node."""
    ss = StreamingSource(backend="PYSPARK")
    ss.write_to_delta(str(tmp_path / "source"))

    pl = models.Pipeline(
        name="pl",
        root_path=str(tmp_path / "root"),
        nodes=[
            {
                "name": "up",
                "source": {
                    "path": str(tmp_path / "source"),
                    "format": "DELTA",
                    "as_stream": True,
                },
                "expectations": [
                    {"name": "id_b", "expr": "id != 'b'", "action": "WARN"},
                    {"name": "x1_1", "expr": "x1 != 1", "action": "DROP"},
                ],
            },
            {
                "name": "down",
                "source": {"node_name": "up", "as_stream": True},
                "expectations": [{"name": "x1_2", "expr": "x1 != 2", "action": "WARN"}],
                "sinks": [
                    {
                        "path": str(tmp_path / "down"),
                        "format": "DELTA",
                        "mode": "APPEND",
                    }
                ],
            },
        ],
    )
    with pytest.warns(UserWarning) as record:
        pl.execute()
    messages = [str(r.message) for r in record]
    assert any("'id_b' for node 'up'" in m for m in messages)
    assert any("'x1_2' for node 'down'" in m for m in messages)

    up, down = pl.nodes
    assert [c.fails_count for c in up.checks] == [1, 1]
    assert up.checks[0].rows_count == 3
    assert down.checks[0].fails_count == 1
    assert down.checks[0].rows_count == 2  # x1 == 1 dropped upstream
    assert _read(tmp_path / "down") == [1, 2]


@pytest.mark.parametrize("action", ["FAIL", "WARN"])
def test_streaming_null(action, tmp_path, spark):
    """A row where the expectation is NULL fails, as in the batch check."""
    spark.createDataFrame(
        [(0, 1.0), (1, None), (2, 3.0)], "_idx INT, x1 DOUBLE"
    ).write.format("DELTA").save(str(tmp_path / "source"))

    node = _streaming_node(
        tmp_path,
        [models.DataQualityExpectation(name="x1_pos", expr="x1 > 0", action=action)],
    )
    if action == "FAIL":
        with pytest.raises(DataQualityCheckFailedError):
            node.execute()
        assert (
            not (tmp_path / "a" / "_delta_log").exists() or _read(tmp_path / "a") == []
        )
    else:
        with pytest.warns(UserWarning, match="x1_pos"):
            node.execute()
        assert node.checks[0].fails_count == 1
        assert node.checks[0].rows_count == 3


def test_streaming_upstream_node_read_twice(tmp_path):
    """A downstream query reading a node without sinks through two branches: each
    read has its own observed metrics (Spark rejects duplicated names), and the
    counts of the node are not doubled."""
    ss = StreamingSource(backend="PYSPARK")
    ss.write_to_delta(str(tmp_path / "source"))

    pl = models.Pipeline(
        name="pl",
        root_path=str(tmp_path / "root"),
        nodes=[
            {
                "name": "up",
                "source": {
                    "path": str(tmp_path / "source"),
                    "format": "DELTA",
                    "as_stream": True,
                },
                "expectations": [
                    {"name": "id_b", "expr": "id != 'b'", "action": "WARN"}
                ],
            },
            {"name": "b", "source": {"node_name": "up", "as_stream": True}},
            {"name": "c", "source": {"node_name": "up", "as_stream": True}},
            {
                "name": "down",
                "sources": [
                    {"node_name": "b", "as_stream": True, "name": "b"},
                    {"node_name": "c", "as_stream": True, "name": "c"},
                ],
                "transformer": {
                    "nodes": [
                        {
                            "expr": "SELECT * FROM {sources.b} UNION ALL SELECT * FROM {sources.c}"
                        }
                    ]
                },
                "sinks": [
                    {
                        "path": str(tmp_path / "down"),
                        "format": "DELTA",
                        "mode": "APPEND",
                    }
                ],
            },
        ],
    )
    with pytest.warns(UserWarning, match="'id_b' for node 'up'"):
        pl.execute()

    up = pl.nodes_dict["up"]
    assert up.checks[0].fails_count == 1
    assert up.checks[0].rows_count == 3
    assert _read(tmp_path / "down") == [0, 0, 1, 1, 2, 2]


def test_expectations_checkpoint_path_deprecated():
    with pytest.warns(
        LaktoryDeprecationWarning,
        match="Node 'node0': `expectations_checkpoint_path` is deprecated since "
        "Laktory 0.14.0 and will be removed in Laktory 0.15.0. It is ignored",
    ):
        node = models.PipelineNode(
            name="node0",
            source={"table_name": "t"},
            expectations_checkpoint_path="/chk",
        )
    assert "expectations_checkpoint_path" not in node.model_dump()


def test_quarantine_sink_streaming_defaults_to_append(tmp_path):
    """A streaming quarantine sink with no explicit `mode:` defaults to
    APPEND (see #661) - the only Spark streaming output mode that is both
    valid (COMPLETE requires an aggregation, UPDATE isn't supported by Delta
    as a streaming sink) and semantically correct (MERGE would key off
    columns the quarantined rows typically violate) for a plain row filter
    like a quarantine DataFrame."""
    ss = StreamingSource(backend="PYSPARK")
    source_path = str(tmp_path / "source")
    primary_path = str(tmp_path / "primary")
    quarantine_path = str(tmp_path / "quarantine")

    node = models.PipelineNode(
        name="node0",
        sources=[{"path": source_path, "format": "DELTA", "as_stream": True}],
        expectations=[
            models.DataQualityExpectation(
                name="check", expr="x1 < 3", action="QUARANTINE"
            ),
        ],
        sinks=[
            {"path": primary_path, "format": "DELTA", "mode": "APPEND"},
            {"path": quarantine_path, "format": "DELTA", "is_quarantine": True},
        ],
    )

    ss.write_to_delta(source_path)
    node.execute()  # should not raise

    quarantine = node.quarantine_sinks[0].read().collect().to_pandas()
    assert len(quarantine) == 1


def test_quarantine_sink_static_requires_explicit_mode(tmp_path):
    """A *static* quarantine sink has no single correct default mode -
    OVERWRITE vs APPEND depends on whether the node fully recomputes each
    run or ingests incrementally, which Laktory cannot infer - so, unlike
    the streaming case, `mode` stays required here just like any other
    sink."""
    df0 = get_df0("PYSPARK", lazy=True)
    primary_path = str(tmp_path / "primary") + "/"
    quarantine_path = str(tmp_path / "quarantine") + "/"

    node = models.PipelineNode(
        name="node0",
        sources=[{"df": df0}],
        expectations=[
            models.DataQualityExpectation(
                name="check", expr="x1 < 3", action="QUARANTINE"
            )
        ],
        sinks=[
            {"path": primary_path, "format": "PARQUET", "mode": "OVERWRITE"},
            {"path": quarantine_path, "format": "PARQUET", "is_quarantine": True},
        ],
    )

    with pytest.raises(ValueError, match="Mode 'None' is not supported"):
        node.execute()

    # Setting mode explicitly on the quarantine sink resolves it.
    node.sinks[1].mode = "OVERWRITE"
    node.execute()
    quarantine = node.quarantine_sinks[0].read().collect().to_pandas()
    assert len(quarantine) == 1
