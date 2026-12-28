A pipeline run either processes new data on top of what its sinks already contain, or first
resets its sinks - data and checkpoints - to reprocess everything. `refresh` selects what a run
does, `reset_mode` how sinks are reset.

## Run Modes

| `refresh` | What the run does |
|---|---|
| `INCREMENTAL` (default) | writes the sinks according to their `mode` (`APPEND` adds rows, `OVERWRITE` replaces them); streaming sources resume from their checkpoint |
| `FULL` | resets the sinks of the selected nodes, then runs: all the data is reprocessed. A node resets its sinks once its data is defined (sources read, transformer and expectations applied), right before writing |
| `RESET_ONLY` | only resets the sinks of the selected nodes, without reading or writing data: the first half of `FULL`, the next run writes. Named `RESET` before 0.14.0 |

`RESET_ONLY` resets both the data and the checkpoints of the sinks. It differs from the Databricks
pipelines `reset_checkpoint_selection` option, which only resets the checkpoints of streaming
flows and keeps the data.

Set it wherever a pipeline runs:

| Where | How |
|---|---|
| Python | `pl.execute(refresh="FULL")`, or `node.execute(refresh="FULL")` for a single node |
| CLI | `laktory run --databricks-job <job> --refresh FULL` |
| `LAKEFLOW_JOB` | `refresh` job parameter (*Run now with different parameters*) |
| `AIRFLOW` | `refresh` DAG param |

Run parameters (`refresh`, `reset_mode`) are case-insensitive: `refresh=full` works too.

`refresh="FULL"` replaces `full_refresh=True`. A run still passing `full_refresh=true` fails
instead of running incrementally: `pl.execute(full_refresh=True)`,
`node.execute(full_refresh=True)`, or a job or Airflow run (e.g. a job deployed before 0.13.0, or
an existing trigger) - redeploy the job and update the trigger. `full_refresh=false` runs
incrementally with a deprecation warning. `full_refresh` is removed in 0.15.0.

## Reset Modes

| `reset_mode` | Effect |
|---|---|
| `REPLACE` (default for Delta tables and views) | replaces the table with an empty one, keeping the table, its grants, tags, history and properties; the next write sets the schema. A view is kept, and the next write replaces its definition |
| `DROP` (default for other sinks) | drops the table; it's recreated on the next write |
| `TRUNCATE` | deletes all rows, keeping the table, its schema, location and grants |

What each mode keeps of a table, besides its rows (all deleted):

| | `REPLACE` | `TRUNCATE` | `DROP` |
|---|---|---|---|
| Unity Catalog table: id, grants and tags, so data quality monitors, Delta Sharing and `SNAPSHOT` synced tables keep working | kept | kept | dropped |
| Table properties, comment, partitioning, clustering | kept | kept | dropped |
| Column comments, defaults, `NOT NULL` and `CHECK` constraints | kept, except on removed or retyped columns | kept | dropped |
| `PRIMARY KEY` and `FOREIGN KEY` constraints | dropped | kept | dropped |
| Identity and generated columns | become plain columns | kept | dropped |
| History and time travel | kept | kept | dropped |
| Schema change on a full refresh (or a `RESET_ONLY` then a run) | yes | no: the write fails | yes |
| Delta table id, read by streaming readers and `TRIGGERED` / `CONTINUOUS` synced tables | new: they need a full refresh | kept: synced tables sync the deletes; streaming readers fail on the deletes, or with `skipChangeCommits` read the rewritten rows as new rows | new: they need a full refresh |
| Views | kept, the next write replaces the definition | not supported | dropped, recreated by the next write |
| Supported by | Delta tables and views | tables and Delta files | all sinks |

"Dropped" applies to what was set outside Laktory: the metadata declared on the sink
(`metadata`) is applied again after the write with any mode.

`REPLACE` is supported by Delta tables, with `CREATE OR REPLACE TABLE`:

- Unlike `DROP`, the Unity Catalog table is kept (same table id), with its grants and tags set
  outside Laktory, so what references it keeps working: data quality monitors, Delta Sharing,
  `SNAPSHOT` Lakebase synced tables.
- Streaming consumers of the table still need a full refresh, as with `DROP`: a replace gives the
  Delta table a new id, which a stream can't resume from (`DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE`).
  This includes downstream streaming nodes (a full refresh of the whole pipeline handles them)
  and `TRIGGERED` / `CONTINUOUS` synced tables (run a full refresh of the synced table). For
  synced tables, use `TRUNCATE` when the schema doesn't change: rows are deleted in the same
  Delta table, and the synced table syncs the deletes. A streaming reader fails on these deletes
  (`DELTA_SOURCE_IGNORE_DELETE`); with `skipChangeCommits`, it keeps running and reads the
  rewritten rows as new rows.
- On a full refresh, the table is reset once the data to write is defined (not computed), with
  the schema of that data: a full refresh handles schema changes (e.g. a column added or with a
  new type), as with `DROP`. The schema comes from the data, as with `DROP`: columns the data
  doesn't have (e.g. added to a table created outside Laktory) are removed. A node that fails
  before its sinks are reset (e.g. a missing column, or a `FAIL` expectation on batch data)
  keeps its tables and their rows. Errors raised while the data is computed (e.g. an invalid
  cast, a failing UDF, or a `FAIL` expectation on streaming data) happen during the write,
  after the reset: the sink is left reset, as with any reset mode.
- A `RESET_ONLY` run (or `reset()`) has no data: the table is replaced with its current schema and
  marked (table property `laktory.reset.pending`). The next run removes the marker and, if
  the schema of its data differs, replaces the table with it before writing: a `RESET_ONLY`
  then a run gives the same table as a full refresh. With a schema change, the table is
  replaced again by that run (new Delta id): refresh streaming consumers after it, not after
  the `RESET_ONLY` run. If rows were written in between (e.g. outside Laktory), the table and
  its rows are kept. A `TRUNCATE` or `DROP` reset in between removes the marker. A shared table
  is not marked: it keeps its schema, which holds the columns of all its writers.
- The table properties, comment, partitioning, clustering, `CHECK` constraints, `NOT NULL`
  columns, column comments and column defaults are kept. A `CHECK` constraint on a column
  that is no longer in the table, or has a new type, is dropped (logged), as is the default of a
  column with a new type.
- Not kept: `PRIMARY KEY` and `FOREIGN KEY` constraints (Databricks drops them on any
  `CREATE OR REPLACE TABLE`; add them back after the full refresh), and the definition of
  identity and generated columns, which become plain columns (logged). Use `TRUNCATE` to keep
  them.
- External tables stay external, at the same location.
- As with `TRUNCATE`, the old data files are kept until `VACUUM` (history, time travel).

`REPLACE` is also supported by views. A view holds no data: on a reset, it is kept as is, and
the next write replaces its definition (`ALTER VIEW ... AS`), schema changes included. The view
keeps its Unity Catalog table id, grants, tags, comment and properties. `DROP` drops the view, as
before 0.14.0.

`TRUNCATE` is supported by:

| Sink | How |
|---|---|
| table (not views) | `DELETE FROM <table>` |
| DELTA file | `DELETE FROM delta.<path>`: also keeps the table identity (downstream streams keep reading it), history and properties |

`reset_mode` is set on each sink, since it depends on the table (grants, downstream consumers,
schema changes):

```yaml
name: pl-stocks
nodes:
- name: gld_prices
  sinks:
  - table_name: gld_prices
    reset_mode: DROP    # drop the table on a full refresh (before 0.14.0 default)
```

- On other sinks (PARQUET / CSV / JSON / ... files, declarative pipelines), `TRUNCATE` and
  `REPLACE` are rejected (`TRUNCATE` also on views, `REPLACE` also on non-Delta tables); passed
  as a run override, the sink falls back to `DROP` (logged).
- To use the same value for many sinks, use a [variable](variables.md) (e.g.
  `reset_mode: ${vars.reset_mode}`).
- To reset only part of a table, declare the rows the sink owns with `shared.where` (see
  [Shared Sinks](sharedsinks.md#identifying-the-rows-of-a-writer)).

## Overriding the Reset Mode

Override `reset_mode` for a single run, e.g. to drop a table configured with `TRUNCATE` after a
schema change, or a Delta table to start over without its history:

| Where | How |
|---|---|
| Python | `pl.execute(refresh="FULL", reset_mode="DROP")` |
| CLI | `laktory run --databricks-job <job> --refresh FULL --reset-mode DROP` |
| `LAKEFLOW_JOB` | `reset_mode` job parameter |
| `AIRFLOW` | `reset_mode` DAG param |

The override requires `refresh` `FULL` or `RESET_ONLY`.

## Resetting a Table

To reset a table before a breaking schema change or after a data corruption - e.g. by someone who
can run the pipeline but not drop tables - run with `refresh=RESET_ONLY`, then normally:

- Lakeflow Job: *Run now with different parameters* with `refresh=RESET_ONLY` and `reset_mode=DROP`
  (optionally on a selection of tasks), then *Run now*.
- CLI: `laktory run --databricks-job <job> --refresh RESET_ONLY --reset-mode DROP` (optionally with
  `--tasks`), then `laktory run --databricks-job <job>`.
- Python: `pl.execute(refresh="RESET_ONLY", reset_mode="DROP")`, then `pl.execute()`.

Outside of a run, `reset()` deletes the data and checkpoints of a pipeline, a node or a single
sink, with the same optional `mode` override (not with a declarative orchestrator): `pl.reset()`, `pl.nodes_dict["slv"].reset(mode="DROP")`
or `sink.reset()`. It replaces `purge()`, deprecated since 0.14.0 and removed in 0.15.0.

## Shared Sinks

A [shared sink](sharedsinks.md) is written by several nodes or pipelines, each owning its rows. A
full refresh of a writer only deletes its own rows, and `reset_mode` doesn't apply - unless it's
overridden:

| Run | Regular sink | Shared sink |
|---|---|---|
| `FULL` | reset (`reset_mode`), reprocess | delete the writer's rows, reprocess |
| `RESET_ONLY` | reset (`reset_mode`) | delete the writer's rows |
| `RESET_ONLY` + override | reset (override) | reset the whole table (override), from any writer's task |
| `FULL` + override | reset (override), reprocess | rejected: a full refresh never deletes the rows of the other writers |

See [Resetting a Shared Table](sharedsinks.md#resetting-a-shared-table).

## Declarative Orchestrators

With Lakeflow / Spark Declarative Pipelines, the engine performs the full refresh itself: it
clears the tables and resets their flows. `reset_mode` set on their sinks must be `DROP`, and `refresh="RESET_ONLY"` is not supported.
