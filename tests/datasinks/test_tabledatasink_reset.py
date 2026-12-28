from pathlib import Path

import pytest

from laktory import get_spark_session
from laktory.models import HiveMetastoreDataSink


def _create_table(schema, table, path):
    spark = get_spark_session()
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    spark.createDataFrame(
        [(1, "acme"), (2, "acme"), (3, "other")], ["id", "client_id"]
    ).write.format("DELTA").mode("OVERWRITE").option("path", str(path)).saveAsTable(
        f"{schema}.{table}"
    )


def test_reset_drop(tmp_path):
    schema, table = "default", "purge_drop"
    _create_table(schema, table, tmp_path / "drop")

    sink = HiveMetastoreDataSink(
        schema_name=schema, table_name=table, reset_mode="DROP"
    )

    sink.reset()
    assert not sink.exists()


def test_reset_mode_override_rejects_invalid(tmp_path):
    schema, table = "default", "purge_override_reject"
    _create_table(schema, table, tmp_path / "override_reject")

    sink = HiveMetastoreDataSink(schema_name=schema, table_name=table)
    with pytest.raises(ValueError):
        sink.reset(mode="DELETE_WHERE")


def test_reset_mode_override_drop(tmp_path):
    schema, table = "default", "purge_override_drop"
    _create_table(schema, table, tmp_path / "override_drop")

    sink = HiveMetastoreDataSink(
        schema_name=schema, table_name=table, reset_mode="TRUNCATE"
    )
    sink.reset(mode="DROP")
    assert not sink.exists()


def test_reset_truncate_table(tmp_path):
    schema, table = "default", "purge_truncate"
    _create_table(schema, table, tmp_path / "truncate")

    sink = HiveMetastoreDataSink(
        schema_name=schema, table_name=table, reset_mode="TRUNCATE"
    )
    sink.reset()

    assert sink.exists()
    spark = get_spark_session()
    assert spark.table(sink.full_name).count() == 0


def test_reset_truncate_view_raises(tmp_path):
    schema, table, view = "default", "purge_truncate_view_src", "purge_truncate_view"
    _create_table(schema, table, tmp_path / "truncate_view_src")

    spark = get_spark_session()
    spark.sql(
        f"CREATE OR REPLACE VIEW {schema}.{view} AS SELECT * FROM {schema}.{table}"
    )

    # Set on the sink: rejected
    with pytest.raises(ValueError, match="not supported by view"):
        HiveMetastoreDataSink(
            schema_name=schema,
            table_name=view,
            table_type="VIEW",
            reset_mode="TRUNCATE",
        )

    # Override: falls back to DROP
    sink = HiveMetastoreDataSink(schema_name=schema, table_name=view, table_type="VIEW")
    sink.reset(mode="TRUNCATE")
    assert not sink.exists()


def test_reset_shared_where(tmp_path, caplog, monkeypatch):
    """A single writer owning part of a table: a reset only deletes the rows matching its
    predicate"""
    import laktory.models.datasinks.basedatasink as bds_module

    monkeypatch.setattr(bds_module.logger, "propagate", True)

    schema, table = "default", "reset_shared_where"
    _create_table(schema, table, tmp_path / "shared_where")

    sink = HiveMetastoreDataSink(
        schema_name=schema,
        table_name=table,
        mode="APPEND",
        shared={"where": "client_id = 'acme'"},
    )
    with caplog.at_level("INFO"):
        sink.reset()

    assert sink.exists()
    spark = get_spark_session()
    rows = spark.table(sink.full_name).collect()
    assert len(rows) == 1
    assert rows[0]["client_id"] == "other"
    assert "Deleted 2 rows" in caplog.text


def test_reset_shared_where_requires_delta():
    with pytest.raises(ValueError, match="require a DELTA"):
        HiveMetastoreDataSink(
            schema_name="default",
            table_name="reset_shared_where_format",
            format="PARQUET",
            mode="APPEND",
            shared={"where": "client_id = 'acme'"},
        )


@pytest.mark.parametrize("mode", ["DROP", "TRUNCATE"])
def test_reset_checkpoint_deleted_in_all_modes(mode, tmp_path):
    schema, table = "default", f"purge_checkpoint_{mode.lower()}"
    _create_table(schema, table, tmp_path / f"checkpoint_{mode}")

    checkpoint_path = tmp_path / "checkpoint"
    checkpoint_path.mkdir()

    kwargs = {}

    sink = HiveMetastoreDataSink(
        schema_name=schema,
        table_name=table,
        reset_mode=mode,
        checkpoint_path_=checkpoint_path,
        **kwargs,
    )
    sink.reset()

    assert not checkpoint_path.exists()


def _shared_pipeline(name, table, path, shared, node_names, sink_kwargs=None):
    from laktory import models
    from laktory._testing import get_df0

    sink = {
        "schema_name": "default",
        "table_name": table,
        "mode": "APPEND",
        "format": "DELTA",
        "writer_kwargs": {"path": path},
        "shared": shared,
    }
    return models.Pipeline(
        name=name,
        dataframe_backend="PYSPARK",
        nodes=[
            models.PipelineNode(
                name=n,
                sources=[{"df": get_df0("PYSPARK")}],
                transformer={
                    "nodes": [{"expr": f"SELECT *, '{n}' AS feed FROM {{df}}"}]
                },
                sinks=[sink | (sink_kwargs or {}).get(n, {})],
            )
            for n in node_names
        ],
    )


def _writer_counts(table):
    rows = (
        get_spark_session()
        .table(f"default.{table}")
        .groupBy("_laktory_writer", "feed")
        .count()
        .collect()
    )
    return {(r[0], r[1]): r[2] for r in rows}


def test_reset_shared_multiple_writers_table(tmp_path):
    table = "purge_shared_writers"
    get_spark_session().sql(f"DROP TABLE IF EXISTS default.{table}")
    pl = _shared_pipeline("pl", table, (tmp_path / "t").as_posix(), True, ["a", "b"])

    # Node-owned by default, one task per writer
    assert [t.name for t in pl.get_execution_plan().tasks] == ["node-a", "node-b"]
    assert [n.sinks[0].shared.writer_id for n in pl.nodes] == ["pl.a", "pl.b"]

    for _ in range(2):
        pl.execute(refresh="full")
        assert _writer_counts(table) == {("pl.a", "a"): 3, ("pl.b", "b"): 3}

    # Full refresh of one writer: its own rows only
    pl.execute(selects=["b"])
    pl.execute(selects=["a"], refresh="full")
    assert _writer_counts(table) == {("pl.a", "a"): 3, ("pl.b", "b"): 6}


def test_reset_shared_legacy_table(tmp_path):
    """A table written before being shared has no writer column: clear error until it is
    dropped once."""
    table = "purge_shared_legacy"
    spark = get_spark_session()
    spark.sql(f"DROP TABLE IF EXISTS default.{table}")
    path = (tmp_path / "t").as_posix()

    _shared_pipeline("pl", table, path, None, ["a"]).execute()
    assert "_laktory_writer" not in spark.table(f"default.{table}").columns

    pl = _shared_pipeline("pl", table, path, True, ["a", "b"])
    for refresh in ["incremental", "full"]:
        with pytest.raises(ValueError, match="has no `_laktory_writer` column"):
            pl.execute(refresh=refresh)

    pl.execute(refresh="reset_only", reset_mode="DROP")
    assert not spark.catalog.tableExists(f"default.{table}")
    pl.execute()
    assert _writer_counts(table) == {("pl.a", "a"): 3, ("pl.b", "b"): 3}


def test_reset_shared_streaming_dropped_table(tmp_path):
    """A table dropped by a reset run of one of its writers only: the checkpoints of the other
    writers are reset too, so that they reprocess their source instead of resuming."""
    from laktory import models
    from laktory._testing import StreamingSource

    table = "purge_shared_stream"
    spark = get_spark_session()
    spark.sql(f"DROP TABLE IF EXISTS default.{table}")
    source = (tmp_path / "source").as_posix()
    StreamingSource("PYSPARK").write_to_delta(source)

    def _node(name):
        return {
            "name": name,
            "sources": [{"path": source, "format": "DELTA", "as_stream": True}],
            "transformer": {
                "nodes": [{"expr": f"SELECT *, '{name}' AS feed FROM {{df}}"}]
            },
            "sinks": [
                {
                    "schema_name": "default",
                    "table_name": table,
                    "mode": "APPEND",
                    "writer_kwargs": {"path": (tmp_path / "t").as_posix()},
                    "shared": True,
                }
            ],
        }

    pl = models.Pipeline(
        name="pl",
        root_path=str(tmp_path / "pl"),
        dataframe_backend="PYSPARK",
        nodes=[_node("a"), _node("b")],
    )
    expected = {("pl.a", "a"): 3, ("pl.b", "b"): 3}

    pl.execute()
    assert _writer_counts(table) == expected

    # Incremental run: nothing new to process
    pl.execute()
    assert _writer_counts(table) == expected

    # Table dropped by a reset run of `a` only, which also resets the checkpoint of `b`
    pl.execute(selects=["a"], refresh="reset_only", reset_mode="DROP")
    assert not spark.catalog.tableExists(f"default.{table}")

    pl.execute()
    assert _writer_counts(table) == expected


def test_reset_shared_several_pipelines_table(tmp_path):
    table = "purge_shared_pipeline"
    path = (tmp_path / "t").as_posix()
    pl1 = _shared_pipeline("pl1", table, path, True, ["a"])
    pl2 = _shared_pipeline("pl2", table, path, True, ["b"])

    spark = get_spark_session()
    pl1.execute(refresh="full")
    pl2.execute(refresh="full")
    pl2.execute(refresh="full")
    df = spark.table(f"default.{table}")
    assert df.columns[0] == "_laktory_writer"
    rows = df.groupBy("_laktory_writer").count().collect()
    assert {r[0]: r[1] for r in rows} == {"pl1.a": 3, "pl2.b": 3}


def test_reset_shared_where_table(tmp_path):
    table = "purge_shared_where"
    get_spark_session().sql(f"DROP TABLE IF EXISTS default.{table}")
    path = (tmp_path / "t").as_posix()
    pl1 = _shared_pipeline("pl1", table, path, {"where": "feed = 'a'"}, ["a"])
    pl2 = _shared_pipeline("pl2", table, path, {"where": "feed = 'b'"}, ["b"])

    spark = get_spark_session()
    pl1.execute(refresh="full")
    pl2.execute(refresh="full")
    pl2.execute(refresh="full")
    df = spark.table(f"default.{table}")
    assert "_laktory_writer" not in df.columns
    rows = df.groupBy("feed").count().collect()
    assert {r[0]: r[1] for r in rows} == {"a": 3, "b": 3}


@pytest.mark.parametrize(
    "where",
    [
        None,
        "feed = '{n}'",
        # Predicates beyond comparisons: Spark SQL
        "feed IN ('{n}', 'x')",
        "feed LIKE '{n}%'",
        "feed BETWEEN '{n}' AND '{n}'",
    ],
)
def test_shared_node_source_spark(tmp_path, where):
    """A node reading a writer of a shared table from the table gets the writer rows only"""
    from laktory import models

    table = "purge_shared_node_source"
    get_spark_session().sql(f"DROP TABLE IF EXISTS default.{table}")
    shared = True
    sink_kwargs = None
    if where:
        shared = None
        sink_kwargs = {n: {"shared": {"where": where.format(n=n)}} for n in ["a", "b"]}
    pl = _shared_pipeline(
        "pl", table, (tmp_path / "t").as_posix(), shared, ["a", "b"], sink_kwargs
    )
    pl.execute()

    source = models.PipelineNodeDataSource(node_name="a")
    source._parent = pl.nodes_dict["b"]
    pl.nodes_dict["a"]._output_df = None  # e.g. separate job task
    df = source.read().to_native()
    assert "_laktory_writer" not in df.columns
    assert {r[0] for r in df.select("feed").distinct().collect()} == {"a"}


def test_retry_on_spark_concurrent_append(tmp_path):
    """A writer's delete conflicting with another writer's append raises Spark's
    `ConcurrentAppendException`, recognized and retried. The conflict is deterministic: the
    delete predicate blocks (UDF) until the append is committed."""
    import os
    import threading
    import time

    from pyspark.sql.types import BooleanType

    from laktory.models.datasinks import basedatasink

    spark = get_spark_session()
    path = (tmp_path / "t").as_posix()
    started, go = str(tmp_path / "started"), str(tmp_path / "go")
    columns = ["_laktory_writer", "x"]
    spark.createDataFrame([("a", 1), ("b", 2)], columns).write.format("delta").save(
        path
    )

    # Runs in the Python worker process: signals through files
    def _wait(x):
        open(started, "w").close()
        for _ in range(600):
            if os.path.exists(go):
                break
            time.sleep(0.05)
        return True

    spark.udf.register("laktory_test_wait", _wait, BooleanType())

    def _append_while_deleting():
        while not os.path.exists(started):
            time.sleep(0.05)
        spark.createDataFrame([("b", 3)], columns).write.format("delta").mode(
            "append"
        ).save(path)
        open(go, "w").close()

    errors = []

    def _delete():
        # First attempt blocked until the append is committed: conflict
        predicate = "_laktory_writer = 'a'"
        if not errors:
            predicate += " AND laktory_test_wait(x)"
        try:
            spark.sql(f"DELETE FROM delta.`{path}` WHERE {predicate}").collect()
        except Exception as e:
            errors.append(e)
            raise

    appender = threading.Thread(target=_append_while_deleting)
    appender.start()
    basedatasink.retry_on_concurrent_commit(_delete, label=path, wait=0)
    appender.join()

    assert len(errors) == 1
    assert "ConcurrentAppendException" in str(errors[0])
    assert basedatasink.is_concurrent_commit_error(errors[0])
    rows = spark.read.format("delta").load(path).collect()
    assert sorted((r[0], r[1]) for r in rows) == [("b", 2), ("b", 3)]


# --------------------------------------------------------------------------- #
# REPLACE                                                                     #
# --------------------------------------------------------------------------- #


def _drop_managed_table(full_name):
    """Drop a managed table and its location, which a table left by an earlier test
    session may still hold (the table is then unknown to the metastore)"""
    import shutil
    from urllib.parse import urlparse

    spark = get_spark_session()
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    warehouse = urlparse(spark.conf.get("spark.sql.warehouse.dir")).path
    shutil.rmtree(Path(warehouse) / full_name.split(".")[-1], ignore_errors=True)


def _detail(table):
    return get_spark_session().sql(f"DESCRIBE DETAIL {table}").first().asDict()


def _history(table):
    return [
        r.operation
        for r in get_spark_session().sql(f"DESCRIBE HISTORY {table}").collect()
    ]


def test_reset_replace_default(tmp_path):
    spark = get_spark_session()
    schema, table = "default", "reset_replace"
    full_name = f"{schema}.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "replace").as_posix()
    spark.createDataFrame(
        [(1, "acme"), (2, "other")], ["id", "client_id"]
    ).write.format("DELTA").partitionBy("client_id").option("path", path).saveAsTable(
        full_name
    )
    spark.sql(f"ALTER TABLE {full_name} SET TBLPROPERTIES ('team' = 'data')")
    spark.sql(f"COMMENT ON TABLE {full_name} IS 'Stock prices'")
    before = _detail(full_name)

    sink = HiveMetastoreDataSink(
        schema_name=schema, table_name=table, writer_kwargs={"path": path}
    )
    assert sink.reset_mode is None
    assert sink._get_reset_mode() == "REPLACE"
    sink.reset()

    # Table kept (history, location, properties, comment, partitioning), data removed
    after = _detail(full_name)
    assert spark.table(full_name).count() == 0
    assert spark.table(full_name).columns == ["id", "client_id"]
    assert _history(full_name)[0] == "CREATE OR REPLACE TABLE"
    assert len(_history(full_name)) == 4
    assert after["location"] == before["location"]
    assert after["properties"]["team"] == "data"
    assert after["description"] == "Stock prices"
    assert after["partitionColumns"] == ["client_id"]

    # Missing table: nothing to replace
    spark.sql(f"DROP TABLE {full_name}")
    sink.reset()
    assert not sink.exists()


def test_reset_replace_views(tmp_path):
    spark = get_spark_session()
    _create_table("default", "reset_replace_view_src", tmp_path / "view_src")
    spark.sql(
        "CREATE OR REPLACE VIEW default.reset_replace_view AS "
        "SELECT * FROM default.reset_replace_view_src"
    )
    sink = HiveMetastoreDataSink(
        schema_name="default", table_name="reset_replace_view", table_type="VIEW"
    )

    # Default: the view is kept
    assert sink._get_reset_mode() == "REPLACE"
    sink.reset()
    assert sink.exists()

    # Explicit DROP
    sink.reset(mode="drop")
    assert not sink.exists()


def test_write_view_keeps_properties(tmp_path):
    from laktory import models

    spark = get_spark_session()
    _create_table("default", "write_view_src", tmp_path / "view_src")
    spark.sql("DROP VIEW IF EXISTS default.write_view")

    def _pipeline(select):
        return models.Pipeline(
            name="pl-write-view",
            nodes=[
                {
                    "name": "write_view",
                    "source": {
                        "schema_name": "default",
                        "table_name": "write_view_src",
                    },
                    "sinks": [
                        {
                            "schema_name": "default",
                            "table_name": "write_view",
                            "table_type": "VIEW",
                        }
                    ],
                    "transformer": {
                        "nodes": [{"expr": f"SELECT {select} FROM {{df}}"}]
                    },
                }
            ],
        )

    _pipeline("id").execute()
    spark.sql("ALTER VIEW default.write_view SET TBLPROPERTIES ('team'='data')")

    # Full refresh with a schema change: the view is kept and its definition replaced
    _pipeline("id, client_id").execute(refresh="FULL")

    assert spark.table("default.write_view").columns == ["id", "client_id"]
    props = {
        r["key"]: r["value"]
        for r in spark.sql("SHOW TBLPROPERTIES default.write_view").collect()
    }
    assert props.get("team") == "data"


def _replace_pipeline(table, path, select, **sink_kwargs):
    from laktory import models
    from laktory._testing import get_df0

    return models.Pipeline(
        name="pl",
        dataframe_backend="PYSPARK",
        nodes=[
            {
                "name": "slv",
                "sources": [{"df": get_df0("PYSPARK")}],
                "transformer": {"nodes": [{"expr": f"SELECT {select} FROM {{df}}"}]},
                "sinks": [
                    {
                        "schema_name": "default",
                        "table_name": table,
                        "mode": "APPEND",
                        "writer_kwargs": {"path": path},
                    }
                    | sink_kwargs
                ],
            }
        ],
    )


def test_full_refresh_replace_schema_change(tmp_path):
    spark = get_spark_session()
    table = "reset_replace_schema"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "t").as_posix()

    _replace_pipeline(table, path, "id, x1").execute()
    spark.sql(f"ALTER TABLE {full_name} SET TBLPROPERTIES ('team' = 'data')")
    _replace_pipeline(table, path, "id, x1").execute()
    assert spark.table(full_name).count() == 6
    n = len(_history(full_name))

    # Same schema: table replaced once, then written
    _replace_pipeline(table, path, "id, x1").execute(refresh="full")
    assert spark.table(full_name).count() == 3
    assert _history(full_name)[:2] == ["WRITE", "CREATE OR REPLACE TABLE"]
    assert len(_history(full_name)) == n + 2

    # New schema (column added, type changed): replaced once, with the new schema
    _replace_pipeline(table, path, "id, CAST(x1 AS STRING) AS x1, _idx").execute(
        refresh="full"
    )
    df = spark.table(full_name)
    assert df.count() == 3
    assert dict(df.dtypes) == {"id": "string", "x1": "string", "_idx": "bigint"}
    assert _history(full_name)[:3] == ["WRITE", "CREATE OR REPLACE TABLE", "WRITE"]
    assert _detail(full_name)["properties"]["team"] == "data"

    # Incremental run after: no replace
    _replace_pipeline(table, path, "id, CAST(x1 AS STRING) AS x1, _idx").execute()
    assert spark.table(full_name).count() == 6


def test_full_refresh_replace_merge(tmp_path):
    spark = get_spark_session()
    table = "reset_replace_merge"
    full_name = f"default.{table}"
    # The merge target is a managed table (`writer_kwargs.path` is not used)
    _drop_managed_table(full_name)
    path = (tmp_path / "t").as_posix()
    merge = {
        "mode": "MERGE",
        "merge_cdc_options": {
            "primary_keys": ["id"],
            "scd_type": 2,
            "order_by": "_idx",
        },
    }

    _replace_pipeline(table, path, "id, _idx, x1", **merge).execute()
    assert spark.table(full_name).count() == 3
    n = len(_history(full_name))

    # New schema with the SCD2 columns of the merge target
    _replace_pipeline(table, path, "id, _idx, x1, x1 * 2 AS x2", **merge).execute(
        refresh="full"
    )
    df = spark.table(full_name)
    assert "x2" in df.columns and "__start_at" in df.columns
    assert df.count() == 3
    # Table kept (not dropped): its history goes on
    assert len(_history(full_name)) > n


def test_full_refresh_replace_streaming(tmp_path):
    from laktory import models
    from laktory._testing import StreamingSource

    spark = get_spark_session()
    table = "reset_replace_stream"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    source = (tmp_path / "source").as_posix()
    StreamingSource("PYSPARK").write_to_delta(source)

    def _pl(select):
        return models.Pipeline(
            name="pl",
            root_path=str(tmp_path / "pl"),
            dataframe_backend="PYSPARK",
            nodes=[
                {
                    "name": "slv",
                    "sources": [{"path": source, "format": "DELTA", "as_stream": True}],
                    "transformer": {
                        "nodes": [{"expr": f"SELECT {select} FROM {{df}}"}]
                    },
                    "sinks": [
                        {
                            "schema_name": "default",
                            "table_name": table,
                            "mode": "APPEND",
                            "writer_kwargs": {"path": (tmp_path / "t").as_posix()},
                        }
                    ],
                }
            ],
        )

    _pl("*").execute()
    _pl("*").execute()
    assert spark.table(full_name).count() == 3

    # Full refresh with a new column: checkpoint reset, table replaced, data reprocessed
    _pl("*, 1 AS version").execute(refresh="full")
    df = spark.table(full_name)
    assert df.count() == 3
    assert "version" in df.columns
    assert "CREATE OR REPLACE TABLE" in _history(full_name)


def test_reset_replace_delta_managed_properties():
    """Properties generated by Delta (row tracking) are not copied: Delta rejects them on
    create. The others (change data feed, custom) are kept."""
    spark = get_spark_session()
    full_name = "default.reset_replace_row_tracking"
    _drop_managed_table(full_name)
    spark.sql(
        f"CREATE TABLE {full_name} (id BIGINT) USING DELTA TBLPROPERTIES ("
        "'delta.enableRowTracking' = 'true', 'delta.enableChangeDataFeed' = 'true', "
        "'team' = 'data')"
    )
    spark.sql(f"INSERT INTO {full_name} VALUES (1)")
    assert any(
        k.startswith("delta.rowTracking.") for k in _detail(full_name)["properties"]
    )

    HiveMetastoreDataSink(
        schema_name="default", table_name="reset_replace_row_tracking"
    ).reset()

    props = _detail(full_name)["properties"]
    assert spark.table(full_name).count() == 0
    assert props["delta.enableChangeDataFeed"] == "true"
    assert props["delta.enableRowTracking"] == "true"
    assert props["team"] == "data"


def test_reset_replace_keeps_columns():
    """A replace keeps `NOT NULL` columns, column comments and defaults, and `CHECK`
    constraints (a CTAS would make every column nullable)."""
    spark = get_spark_session()
    full_name = "default.reset_replace_columns"
    _drop_managed_table(full_name)
    spark.sql(
        f"CREATE TABLE {full_name} (id BIGINT NOT NULL COMMENT 'the id', "
        "x DOUBLE DEFAULT 1.0) USING DELTA "
        "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')"
    )
    spark.sql(f"ALTER TABLE {full_name} ADD CONSTRAINT pos CHECK (x > 0)")
    spark.sql(f"INSERT INTO {full_name} VALUES (1, 2.0)")

    HiveMetastoreDataSink(
        schema_name="default", table_name="reset_replace_columns"
    ).reset()

    fields = {f.name: f for f in spark.table(full_name).schema.fields}
    assert spark.table(full_name).count() == 0
    assert not fields["id"].nullable
    assert fields["id"].metadata.get("comment") == "the id"
    assert fields["x"].nullable
    assert fields["x"].metadata.get("CURRENT_DEFAULT") == "1.0"
    assert _detail(full_name)["properties"]["delta.constraints.pos"] == "x > 0"


def test_reset_replace_shared_then_normal_run(tmp_path):
    """After a `RESET_ONLY` run with the `REPLACE` override, a normal run of shared writers
    with different columns keeps the rows of every writer: once a writer wrote, the table
    is not replaced again."""
    from laktory import models
    from laktory._testing import get_df0

    table = "reset_replace_shared_rerun"
    path = (tmp_path / "t").as_posix()
    get_spark_session().sql(f"DROP TABLE IF EXISTS default.{table}")

    def _pl():
        nodes = []
        for name, select in [("a", "id, x1"), ("b", "id, x1, _idx")]:
            node = {
                "name": name,
                "sources": [{"df": get_df0("PYSPARK")}],
                "transformer": {"nodes": [{"expr": f"SELECT {select} FROM {{df}}"}]},
                "sinks": [
                    {
                        "schema_name": "default",
                        "table_name": table,
                        "mode": "APPEND",
                        "writer_kwargs": {"path": path, "mergeSchema": "true"},
                        "shared": True,
                    }
                ],
            }
            if name == "b":
                node["depends_on"] = ["a"]
            nodes.append(node)
        return models.Pipeline(name="pl", dataframe_backend="PYSPARK", nodes=nodes)

    pl = _pl()
    pl.execute()
    pl.execute(refresh="RESET_ONLY", reset_mode="REPLACE")
    assert get_spark_session().table(f"default.{table}").count() == 0
    pl.execute()

    rows = (
        get_spark_session()
        .table(f"default.{table}")
        .groupBy("_laktory_writer")
        .count()
        .collect()
    )
    assert {r[0]: r[1] for r in rows} == {"pl.a": 3, "pl.b": 3}


def test_reset_then_run_schema_change(tmp_path):
    """A `RESET_ONLY` run has no data: the table is replaced with its current schema and
    marked, and the next run replaces it with the schema of its data, as a full refresh
    does. The table keeps its metadata and the marker is removed."""
    spark = get_spark_session()
    table = "reset_replace_new_process"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "t").as_posix()

    _replace_pipeline(table, path, "id, x1").execute()
    spark.sql(f"ALTER TABLE {full_name} SET TBLPROPERTIES ('team' = 'data')")
    spark.sql(f"ALTER TABLE {full_name} ALTER COLUMN id COMMENT 'the id'")
    _replace_pipeline(table, path, "id, x1").execute(refresh="RESET_ONLY")
    assert spark.table(full_name).count() == 0
    assert dict(spark.table(full_name).dtypes) == {"id": "string", "x1": "bigint"}
    assert _detail(full_name)["properties"]["laktory.reset.pending"] == "true"

    select = "id, CAST(x1 AS STRING) AS x1, _idx"
    _replace_pipeline(table, path, select).execute()
    fields = {f.name: f for f in spark.table(full_name).schema.fields}
    props = _detail(full_name)["properties"]
    assert dict(spark.table(full_name).dtypes) == {
        "id": "string",
        "x1": "string",
        "_idx": "bigint",
    }
    assert spark.table(full_name).count() == 3
    assert "laktory.reset.pending" not in props
    assert props["team"] == "data"
    assert fields["id"].metadata.get("comment") == "the id"
    assert _history(full_name)[:3] == [
        "WRITE",
        "CREATE OR REPLACE TABLE",
        "CREATE OR REPLACE TABLE",
    ]

    # Marker removed: the next run appends without replacing
    _replace_pipeline(table, path, select).execute()
    assert spark.table(full_name).count() == 6
    assert _history(full_name)[:2] == ["WRITE", "WRITE"]


def test_reset_then_run_same_schema(tmp_path):
    """`reset()` then a run with the same schema: the marker is removed and the table is
    not replaced again, so it keeps the Delta id that streaming consumers refreshed after
    the reset read."""
    spark = get_spark_session()
    table = "reset_replace_pending_same"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "t").as_posix()

    pl = _replace_pipeline(table, path, "id, x1")
    pl.execute()
    pl.nodes[0].reset()
    assert _detail(full_name)["properties"]["laktory.reset.pending"] == "true"
    delta_id = _detail(full_name)["id"]
    pl.execute()

    assert spark.table(full_name).count() == 3
    assert "laktory.reset.pending" not in _detail(full_name)["properties"]
    assert _detail(full_name)["id"] == delta_id
    assert _history(full_name)[:2] == ["WRITE", "UNSET TBLPROPERTIES"]


def test_truncate_after_reset_only_removes_pending_reset(tmp_path):
    """A `TRUNCATE` full refresh after a `RESET_ONLY` run supersedes the pending reset:
    the marker is removed and the table is not replaced (same Delta id)."""
    spark = get_spark_session()
    table = "reset_replace_pending_truncate"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "t").as_posix()

    _replace_pipeline(table, path, "id, x1").execute()
    _replace_pipeline(table, path, "id, x1").execute(refresh="RESET_ONLY")
    delta_id = _detail(full_name)["id"]
    _replace_pipeline(table, path, "id, x1").execute(
        refresh="FULL", reset_mode="TRUNCATE"
    )

    assert spark.table(full_name).count() == 3
    assert "laktory.reset.pending" not in _detail(full_name)["properties"]
    assert _detail(full_name)["id"] == delta_id
    # `DELETE FROM` on the empty table writes no commit (delta-spark)
    assert _history(full_name)[:3] == [
        "WRITE",
        "UNSET TBLPROPERTIES",
        "CREATE OR REPLACE TABLE",
    ]


def test_full_refresh_no_pending_reset(tmp_path):
    """A full refresh replaces the table with the schema of its data: no marker."""
    spark = get_spark_session()
    table = "reset_replace_full_no_marker"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "t").as_posix()

    _replace_pipeline(table, path, "id, x1").execute()
    _replace_pipeline(table, path, "id, x1").execute(refresh="FULL")
    assert "laktory.reset.pending" not in _detail(full_name)["properties"]


def test_pending_reset_with_rows_written_since(tmp_path):
    """Rows written after the `RESET_ONLY` run (e.g. outside Laktory): the next run keeps the
    table and its rows, and removes the marker."""
    spark = get_spark_session()
    table = "reset_replace_pending_rows"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "t").as_posix()

    _replace_pipeline(table, path, "id, x1").execute()
    _replace_pipeline(table, path, "id, x1").execute(refresh="RESET_ONLY")
    spark.sql(f"INSERT INTO {full_name} VALUES ('x', 1)")
    _replace_pipeline(table, path, "id, x1").execute()

    assert spark.table(full_name).count() == 4
    assert "laktory.reset.pending" not in _detail(full_name)["properties"]
    assert "CREATE OR REPLACE TABLE" not in _history(full_name)[:2]


def test_pending_reset_not_set_on_shared_table(tmp_path):
    """A shared table keeps its schema on a `REPLACE` reset without data: it holds the
    columns of all its writers."""
    spark = get_spark_session()
    table = "reset_replace_pending_shared"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "t").as_posix()

    pl = _replace_pipeline(table, path, "id, x1", shared=True)
    pl.execute()
    pl.execute(refresh="RESET_ONLY", reset_mode="REPLACE")
    assert spark.table(full_name).count() == 0
    assert "laktory.reset.pending" not in _detail(full_name)["properties"]


def test_full_refresh_replace_drops_constraint_on_removed_column(tmp_path):
    """A `CHECK` constraint on a column no longer in the schema is not copied."""
    spark = get_spark_session()
    table = "reset_replace_constraint"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "t").as_posix()

    _replace_pipeline(table, path, "id, x1, _idx").execute()
    spark.sql(f"ALTER TABLE {full_name} ADD CONSTRAINT x1_min CHECK (x1 > -1000)")
    spark.sql(f"ALTER TABLE {full_name} ADD CONSTRAINT idx_pos CHECK (_idx >= 0)")

    _replace_pipeline(table, path, "id, _idx").execute(refresh="full")
    _replace_pipeline(table, path, "id, _idx").execute()

    props = _detail(full_name)["properties"]
    assert spark.table(full_name).count() == 6
    assert "delta.constraints.x1_min" not in props
    assert props["delta.constraints.idx_pos"] == "_idx >= 0"


def test_generated_columns():
    from laktory.models.datasinks.tabledatasink import _generated_columns
    from laktory.models.datasinks.tabledatasink import _missing_columns

    ddl = """CREATE TABLE laktory.default.t (
  sk BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
  id STRING COMMENT 'not GENERATED here',
  x1 BIGINT,
  `x 2` BIGINT GENERATED ALWAYS AS (x1 * 2))
USING delta"""
    assert _generated_columns(ddl) == ["sk", "x 2"]
    assert _generated_columns(None) == []
    assert _missing_columns("x1 > -1000 AND `X2` IS NOT NULL", ["x2", "id"]) == ["x1"]


def test_reset_replace_warns_generated_columns(monkeypatch, caplog):
    from laktory.models.datasinks import tabledatasink

    monkeypatch.setattr(tabledatasink.logger, "propagate", True)
    spark = get_spark_session()
    full_name = "default.reset_replace_generated"
    _drop_managed_table(full_name)
    spark.sql(f"CREATE TABLE {full_name} (sk BIGINT, x1 BIGINT) USING DELTA")
    sink = HiveMetastoreDataSink(
        schema_name="default", table_name="reset_replace_generated"
    )
    monkeypatch.setattr(
        type(sink),
        "_show_create_table",
        lambda self: (
            f"CREATE TABLE {full_name} (\n"
            "  sk BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),\n"
            "  x1 BIGINT)\nUSING delta"
        ),
    )
    with caplog.at_level("WARNING"):
        sink.reset()
    assert "['sk']" in caplog.text
    assert "TRUNCATE" in caplog.text


def test_full_refresh_schema_change_keeps_column_metadata(tmp_path):
    """A full refresh with a new schema keeps the column comments and defaults of the
    current table (the data has none)."""
    spark = get_spark_session()
    table = "reset_replace_schema_metadata"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "t").as_posix()

    _replace_pipeline(table, path, "id, x1").execute()
    spark.sql(
        f"ALTER TABLE {full_name} SET TBLPROPERTIES "
        "('delta.feature.allowColumnDefaults' = 'supported')"
    )
    spark.sql(f"ALTER TABLE {full_name} ALTER COLUMN id COMMENT 'the id'")
    spark.sql(f"ALTER TABLE {full_name} ALTER COLUMN x1 SET DEFAULT 0")

    _replace_pipeline(table, path, "id, x1, _idx").execute(refresh="full")

    fields = {f.name: f for f in spark.table(full_name).schema.fields}
    assert spark.table(full_name).count() == 3
    assert "_idx" in fields
    assert fields["id"].metadata.get("comment") == "the id"
    assert fields["x1"].metadata.get("CURRENT_DEFAULT") == "0"


def test_full_refresh_keeps_struct_field_constraint(tmp_path):
    """A `CHECK` constraint on a struct field references the struct column, which is
    still in the schema: the constraint is kept, also when the struct field has a
    comment (the column type is unchanged), and so is the comment."""
    from laktory.models.datasinks.tabledatasink import _missing_columns

    assert _missing_columns("address.zip IS NOT NULL", ["id", "address"]) == []
    assert _missing_columns("address.zip IS NOT NULL", ["id"]) == ["address"]

    spark = get_spark_session()
    table = "reset_replace_struct_constraint"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "t").as_posix()
    select = "id, named_struct('zip', CAST(_idx AS STRING)) AS address"

    _replace_pipeline(table, path, select).execute()
    spark.sql(
        f"ALTER TABLE {full_name} ADD CONSTRAINT zip CHECK (address.zip IS NOT NULL)"
    )
    spark.sql(f"ALTER TABLE {full_name} ALTER COLUMN address.zip COMMENT 'zip code'")
    _replace_pipeline(table, path, select).execute(refresh="full")

    assert spark.table(full_name).count() == 3
    # Stored by Spark as `address . zip IS NOT NULL`
    assert "delta.constraints.zip" in _detail(full_name)["properties"]
    address = spark.table(full_name).schema["address"].dataType
    assert address["zip"].metadata.get("comment") == "zip code"


def test_full_refresh_type_change_drops_column_constraint_and_default(tmp_path):
    """A column whose type changes is handled as a new column: its `CHECK` constraints
    and default are not copied (they may not apply to the new type), its comment is."""
    spark = get_spark_session()
    table = "reset_replace_retyped"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "t").as_posix()

    _replace_pipeline(table, path, "id, x1, _idx").execute()
    spark.sql(
        f"ALTER TABLE {full_name} SET TBLPROPERTIES "
        "('delta.feature.allowColumnDefaults' = 'supported')"
    )
    spark.sql(f"ALTER TABLE {full_name} ADD CONSTRAINT x1_min CHECK (x1 > -1000)")
    spark.sql(f"ALTER TABLE {full_name} ADD CONSTRAINT idx_pos CHECK (_idx >= 0)")
    spark.sql(f"ALTER TABLE {full_name} ALTER COLUMN x1 SET DEFAULT 0")
    spark.sql(f"ALTER TABLE {full_name} ALTER COLUMN x1 COMMENT 'x one'")
    spark.sql(f"ALTER TABLE {full_name} ALTER COLUMN _idx SET DEFAULT 0")

    select = "id, array(x1) AS x1, _idx"
    _replace_pipeline(table, path, select).execute(refresh="full")
    _replace_pipeline(table, path, select).execute()

    props = _detail(full_name)["properties"]
    fields = {f.name: f for f in spark.table(full_name).schema.fields}
    assert spark.table(full_name).count() == 6
    assert "delta.constraints.x1_min" not in props
    assert props["delta.constraints.idx_pos"] == "_idx >= 0"
    assert "CURRENT_DEFAULT" not in fields["x1"].metadata
    assert fields["x1"].metadata.get("comment") == "x one"
    assert fields["_idx"].metadata.get("CURRENT_DEFAULT") == "0"


def test_full_refresh_failure_keeps_table(tmp_path):
    """A full refresh resets the table once the data is defined: if the transformer
    fails, the table and its rows are kept."""
    spark = get_spark_session()
    table = "reset_replace_failure"
    full_name = f"default.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    path = (tmp_path / "t").as_posix()

    _replace_pipeline(table, path, "id, x1").execute()
    with pytest.raises(Exception):
        _replace_pipeline(table, path, "id, missing_column").execute(refresh="full")
    assert spark.table(full_name).count() == 3
    assert "CREATE OR REPLACE TABLE" not in _history(full_name)
