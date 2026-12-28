# Laktory — AI Agent Reference

> **Audience:** Data engineers using Laktory to build lakehouses on Databricks.
> Contributors developing Laktory itself should refer to `CLAUDE.md` at the repo root.

## What is Laktory

Laktory is a DataOps and ETL framework for building lakehouses on Databricks. Pipelines,
catalogs, users, groups, clusters, warehouses, and all other Databricks resources are
declared as YAML and deployed via Terraform or Databricks Asset Bundles (DABs).
Transformations are written as SQL expressions or Python functions using the Narwhals
DataFrame abstraction layer, enabling backend-agnostic logic that runs on both Spark and
Polars. The result is a single source of truth for both infrastructure and data pipelines
that can be version-controlled and CI/CD-deployed.

---

## MCP Server

When the Laktory MCP server is configured, use these tools to get accurate, up-to-date
model documentation without relying on training data.

| Tool | Purpose |
|------|---------|
| `list_models()` | List all queryable models grouped by category |
| `get_model_docs(model_name)` | Full field reference for a model; nested sub-model schemas are inlined automatically — no follow-up calls needed |
| `validate_yaml(yaml_content, model_name=None)` | Validate any Laktory model YAML; pass `model_name` (e.g. `"Cluster"`) for resource snippets; auto-detects Pipeline/Stack when omitted |
| `get_version()` | Installed Laktory version |
| `get_laktory_docs()` | Returns this reference document |

**Recommended workflow:**

1. If you are writing a resource type for the first time in this session, call `get_laktory_docs()` first — it contains YAML patterns and examples you can use as a starting point.
2. Call `get_model_docs(model_name)` for any model you are writing or modifying YAML for, even if the pattern looks familiar. Nested sub-models are included inline — no follow-up call needed.
3. Always call `validate_yaml` on the **complete final YAML block** after all fields are filled in — do not validate an incomplete skeleton and then add more fields without re-validating. For Pipeline/Stack YAML, omit `model_name` (auto-detected). For any other model (e.g. a catalog or cluster block), pass the model name explicitly: `model_name="Catalog"`, `model_name="Cluster"`, etc.

**When MCP adds the most value:** writing a model block from scratch, using a model or sub-model for the first time, or verifying a non-trivial YAML block you're uncertain about. For small incremental edits to existing resource files (e.g. adding a group to a user's `group_ids`), reading the surrounding codebase context is sufficient — MCP is not required.

---

## Core YAML Concepts

### Composition tags

| Tag | Effect |
|-----|--------|
| `!use <path>` | Replace node with the full contents of another file |
| `<<: !update <path>` | Deep-merge another file's mapping into the current mapping |
| `!extend <path>` | Append another file's list items into the current list |

All paths are relative to the current file. Variables can appear in paths:
`!use catalogs_${vars.env}.yaml`

### Variable placeholders

| Syntax | Description |
|--------|-------------|
| `${vars.name}` | String substitution; resolved at deploy time from stack variables |
| `${var.name}` | Alias for `${vars.name}` — resolves identically; prefer it in DAB-integrated pipeline YAML (see DAB section) to match `databricks.yml`'s own bundle-variable syntax |
| `${vars.NAME}` | Upper-case name reads from environment / system variables |
| `${{ expr }}` | Python expression — evaluated at deploy time; supports conditionals |
| `${resources.<key>.<prop>}` | Cross-reference another resource's runtime output (e.g. `.id`, `.name`) |
| `${settings.name}` | Reuse a `laktory.settings` value (e.g. `settings.workspace_root`) elsewhere in the stack; also works inside `${{ }}` |
| `${params.name}` | Pipeline parameter; resolved at **run time** (job parameters, Airflow `conf`, `pl.execute(params=...)`, `laktory run --param`); only valid in pipeline `nodes` and `root_path` (see Pipeline parameters below) |

```yaml
catalog_name: ${vars.catalog}
isolation_mode: ${{ 'ISOLATED' if vars.env == 'prd' else 'OPEN' }}
group_ids:
  - ${resources.group-role-engineers.id}
```

---

## Stack Structure

A `Stack` is the top-level deployment unit. Top-level fields:

```yaml
name: my-stack
description: Short description
backend: terraform          # only "terraform" is supported

resources:
  providers: ...            # Terraform provider configs
  pipelines: ...            # Laktory Pipeline definitions
  databricks_catalogs: ...  # Unity Catalog resources
  databricks_groups: ...
  # ... 50+ resource types

variables:                  # stack-level defaults
  env: dev
  catalog: dev

environments:               # per-environment variable overrides
  dev:
    variables:
      env: dev
      catalog: o3_dev
  prd:
    variables:
      env: prd
      catalog: o3_prd
```

### Multi-provider setup

Databricks has two provider scopes: **account-level** (groups, users, metastore) and
**workspace-level** (catalogs, pipelines, jobs). Both can be declared in one stack using
provider aliases:

```yaml
resources:
  providers:
    databricks:                       # account-level provider
      host: https://accounts.azuredatabricks.net
      account_id: ${vars.DATABRICKS_ACCOUNT_ID}
      azure_tenant_id: ${vars.AZURE_TENANT_ID}
      azure_client_id: ${vars.AZURE_CLIENT_ID}
      azure_client_secret: ${vars.AZURE_CLIENT_SECRET}
      auth_type: azure-client-secret

    databricks.dev:                   # workspace-level alias for dev
      alias: dev
      host: ${vars.DATABRICKS_HOST}
      token: ${vars.DATABRICKS_TOKEN}
```

Resources that need a specific provider set `resource_options.provider`:
```yaml
catalog-dev:
  name: dev
  resource_options:
    provider: ${resources.databricks.dev}
```

---

## Model Hierarchy

```
Stack
  ├── resources
  │     ├── pipelines
  │     │     └── Pipeline
  │     │           ├── orchestrator
  │     │           │     └── LakeflowJobOrchestrator
  │     │           │         | LakeflowDeclarativePipelineOrchestrator
  │     │           │         | SparkDeclarativePipelineOrchestrator
  │     │           │         | AirflowOrchestrator
  │     │           └── nodes[]
  │     │                 └── PipelineNode
  │     │                       ├── sources[]
  │     │                       │     └── UnityCatalogDataSource
  │     │                       │         | FileDataSource
  │     │                       │         | PipelineNodeDataSource
  │     │                       │         | HiveMetastoreDataSource
  │     │                       ├── sinks[]
  │     │                       │     └── UnityCatalogDataSink
  │     │                       │         | FileDataSink
  │     │                       │         | PipelineViewDataSink
  │     │                       └── transformer
  │     │                             └── DataFrameTransformer
  │     │                                   └── nodes[]
  │     │                                         └── DataFrameExpr (SQL)
  │     │                                             | DataFrameMethod (func call)
  │     │
  │     ├── databricks_catalogs → Catalog
  │     │     └── schemas[] → Schema
  │     │           └── volumes[] → Volume
  │     │
  │     ├── databricks_groups → Group
  │     ├── databricks_users → User
  │     ├── databricks_serviceprincipals → ServicePrincipal
  │     ├── databricks_metastores → Metastore
  │     ├── databricks_storagecredentials → StorageCredential
  │     ├── databricks_externallocations → ExternalLocation
  │     ├── databricks_warehouses → SqlWarehouse
  │     ├── databricks_clusters → Cluster
  │     ├── databricks_clusterpolicies → ClusterPolicy
  │     ├── databricks_secretscopes → SecretScope (with inline secrets[])
  │     ├── databricks_jobs → Job (standalone, not a pipeline orchestrator)
  │     ├── databricks_workspacetrees → WorkspaceTree
  │     ├── databricks_pythonpackages → PythonPackage
  │     └── ... (50+ resource types total)
  │
  └── providers → Terraform provider configuration
```

`Pipeline` can also be used standalone (without a `Stack`) when only pipeline resources are needed.

---

## Key Model Field Reference

### `PipelineNode`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | `str` | required | Unique node name within the pipeline |
| `primary_keys` | `list[str]` | `null` | Columns that uniquely identify each row; used as default keys for CDC merge |
| `time_column` | `str` | `null` | Timestamp column; enables time-aware operations |
| `sources` | `list[...]` | `[]` | Data sources. First entry is the primary (`{df}`); assign `name` to reference as `{sources.name}` |
| `sinks` | `list[...]` | `[]` | Data sinks. Set `is_quarantine: true` to store expectation-failed rows |
| `transformer` | `DataFrameTransformer` | `null` | Chain of SQL / method transformations |
| `execution_task_name` | `str` | `null` | Groups nodes into one task in Databricks Jobs / Airflow |
| `dataframe_api` | `NARWHALS \| NATIVE` | `NARWHALS` | API used in transformer nodes. `NATIVE` exposes backend-specific API. Ignored for `expectations` - those are always checked via Narwhals regardless of this setting |
| `depends_on` | `list[str]` | `[]` | Node names to wait for even when no data flows between them |
| `expectations` | `list[...]` | `[]` | Data quality checks: warn, drop, quarantine, or fail |
| `ldp_template` | `str` | `DEFAULT` | Notebook template for Lakeflow Declarative Pipeline orchestrator |
| `tags` | `list[str]` | `[]` | Tags for selective execution |
| `comment` | `str` | `null` | Comment written to the associated table or view |
| `root_path` | `str` | inherited from `Pipeline` | Root for this node's streaming checkpoints; overrides `Pipeline.root_path` |

---

### `UnityCatalogDataSource`

Inherits common fields from `BaseDataSource`.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `catalog_name` | `str` | `null` | Source table catalog |
| `schema_name` | `str` | `null` | Source table schema |
| `table_name` | `str` | required | Source table name; supports fully qualified `catalog.schema.table` |
| `as_stream` | `bool` | `false` | Read as Spark Structured Streaming DataFrame |
| `reader_kwargs` | `dict` | `{}` | Options passed to the Spark reader (`.options(...)`) |
| `name` | `str` | `null` | Source alias; referenced as `{sources.name}` in transformer expressions |
| `filter` | `str` | `null` | SQL `WHERE` expression applied after read |
| `selects` | `list[str] \| dict[str, str]` | `null` | Columns to select (list) or select-and-rename (dict) |
| `renames` | `dict[str, str]` | `null` | Column rename mapping |
| `drop_duplicates` | `bool \| list[str]` | `null` | Remove duplicates; pass a list to deduplicate on specific columns |

---

### `FileDataSource`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `path` | `str` | required | File path on local disk, remote storage, or Databricks volume |
| `format` | `str` | required | `AVRO`, `CSV`, `DELTA`, `JSON`, `JSONL`, `PARQUET`, `XML`, etc. |
| `as_stream` | `bool` | `false` | Read as stream (uses Databricks Auto Loader for cloud storage) |
| `has_header` | `bool` | `true` | First row is a header (CSV only) |
| `infer_schema` | `bool` | `false` | Infer column types from data (CSV, JSON) |
| `reader_kwargs` | `dict` | `{}` | Options passed directly to the backend reader |
| `schema_definition` | `DataFrameSchema` | `null` | Explicit schema (YAML alias: `schema`) |
| `name` | `str` | `null` | Source alias; referenced as `{sources.name}` |

---

### `PipelineNodeDataSource`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `node_name` | `str` | required | Name of the upstream `PipelineNode` whose output to read |
| `as_stream` | `bool` | `false` | Read the upstream node's sink as a streaming DataFrame |
| `reader_kwargs` | `dict` | `{}` | Options passed to the backend reader |

---

### `UnityCatalogDataSink`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `catalog_name` | `str` | `null` | Target table catalog |
| `schema_name` | `str` | `null` | Target table schema |
| `table_name` | `str` | required | Target table name; supports fully qualified `catalog.schema.table` |
| `table_type` | `TABLE \| VIEW` | `TABLE` | Write a materialized table or a SQL view |
| `mode` | `str` | `null` | `OVERWRITE`, `APPEND`, `MERGE`, `ERROR`, `IGNORE`. Always required, except an `is_quarantine` sink on a streaming source, which defaults to `APPEND` (the only mode that's valid there) |
| `format` | `DELTA \| PARQUET \| ORC \| AVRO` | `DELTA` | Storage format |
| `merge_cdc_options` | `DataSinkMergeCDCOptions` | `null` | CDC merge config; required when `mode: MERGE` |
| `databricks_data_profiling_config` | `...` | `null` | Automatically creates a Databricks Data Quality Monitor on this table |
| `is_quarantine` | `bool` | `false` | Stores rows that fail `expectations` |
| `checkpoint_path` | `str` | `null` | Checkpoint directory for streaming writes |
| `metadata` | `TableDataSinkMetadata` | `null` | Table/column-level comments, tags, and Delta properties |
| `reset_mode` | `DROP \| TRUNCATE \| REPLACE` | `null`: `REPLACE` for Delta tables and views (not with declarative orchestrators), `DROP` otherwise | How the sink is reset on a full refresh or reset run. Set per sink only (not on nodes, pipelines or settings). Partial reset: `shared.where` |
| `shared` | `DataSinkSharedOptions` \| `bool` | `null` | Options for a sink written by several nodes / pipelines (`true` for defaults): `writer_id`, `column`, `where`. See [Shared sinks](#data-pipeline--shared-sinks) |

---

### `DataSinkMergeCDCOptions`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `scd_type` | `1 \| 2` | `1` | SCD type: 1 = upsert in place, 2 = keep history with start/end timestamps |
| `primary_keys` | `list[str]` | `null` | Columns that identify a unique record in the source |
| `order_by` | `str` | `null` | Column used to sequence out-of-order CDC events; required for SCD 2 |
| `delete_where` | `str` | `null` | SQL expression — when true, treat the CDC event as a DELETE |
| `start_at_column_name` | `str` | `__start_at` | SCD 2: effective-start timestamp column |
| `end_at_column_name` | `str` | `__end_at` | SCD 2: effective-end timestamp column |
| `ignore_null_updates` | `bool` | `false` | Null values in an update do not overwrite existing non-null values |
| `null_equals_null` | `bool` | `false` | Use null-safe equality (`<=>`) for primary key matching |
| `include_columns` | `list[str]` | `null` | Subset of columns to include; mutually exclusive with `exclude_columns` |
| `exclude_columns` | `list[str]` | `null` | Columns to exclude from the target |

---

### `DataFrameTransformer`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `nodes` | `list[DataFrameExpr \| DataFrameMethod]` | required | Ordered list of transformation steps applied sequentially |

**`DataFrameExpr` fields:**

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `expr` | `str` | required | SQL `SELECT` statement; use `{df}` for primary source, `{sources.name}` for named source |

**`DataFrameMethod` fields:**

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `func_name` | `str` | required | Method, attribute, or accessor-chain name (e.g. `drop_duplicates`, `dt.strftime`, `udp.bronze.my_func`) |
| `func_args` | `list` | `[]` | Positional args; use `{df}`, `{sources.name}`, `{nodes.X}` as DataFrame references |
| `func_kwargs` | `dict` | `{}` | Keyword args; same reference syntax as `func_args` |
| `dataframe_api` | `NARWHALS \| NATIVE` | inherited | Override the DataFrame API for this step only |

> `func_name` is resolved as a chain of attribute lookups on the DataFrame object, one dot per
> level (e.g. `udp.bronze.my_func` resolves `df.udp.bronze.my_func`) - arbitrarily deep, not just
> `namespace.method`. This is how registered namespace accessors (e.g. via
> `register_spark_dataframe_namespace`) are reached, and is unrelated to `CustomReader`/
> `CustomWriter`'s `func_name`, which dynamically imports a standalone function instead.

---

### `LakeflowJobOrchestrator`

Generates a Databricks Lakeflow Job that runs all pipeline nodes as tasks.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | `str` | `null` | Job name (auto-derived from pipeline name if omitted) |
| `timeout_seconds` | `int` | `null` | Job-level timeout |
| `schedule` | `JobSchedule` | `null` | Cron schedule: `{ quartz_cron_expression, timezone_id, pause_status }` |
| `serverless_environment_version` | `str` | `null` | Pin to a specific Databricks serverless runtime version |
| `node_max_retries` | `int` | `null` | Max retries per node task on failure |
| `access_controls` | `list[AccessControl]` | `null` | RBAC permissions: `{ group_name, permission_level }` |
| `tags` | `dict[str, str]` | `null` | Key-value tags attached to the job |
| `webhook_notifications` | `JobWebhookNotifications` | `null` | Alerts on start, success, or failure |
| `job_clusters` | `list[JobCluster]` | `null` | Reusable cluster definitions |
| `data_profiling_config_task` | `bool` | `false` | Appends a post-execute task to update data quality monitor configs |

---

## Common Patterns

### Data Pipeline — Bronze (streaming from files)

```yaml
name: brz_stock_prices
sources:
- path: /Volumes/${vars.catalog}/sources/landing/events/yahoo-finance/stock_price/
  format: JSON
  as_stream: true
  reader_kwargs:
    cloudFiles.inferColumnTypes: true
sinks:
- schema_name: yahoo
  table_name: brz_stock_prices
```

### Data Pipeline — Silver (CDC merge with expectations)

```yaml
name: slv_stock_prices
sources:
- node_name: brz_stock_prices
  as_stream: true
expectations:
- name: positive_price
  expr: open > 0
  action: QUARANTINE
sinks:
- schema_name: yahoo
  table_name: slv_stock_prices
  mode: APPEND  # required - mode has no implicit default, even for a streaming source
- schema_name: yahoo
  table_name: slv_stock_prices_quarantine
  is_quarantine: true  # mode: APPEND is the default here specifically - a streaming quarantine sink has no other valid/correct mode
transformer:
  nodes:
  - expr: |
      SELECT
        data.created_at AS created_at,
        data.symbol AS symbol,
        data.open AS open,
        data.close AS close
      FROM {df}
  - func_name: drop_duplicates
    dataframe_api: NATIVE
    func_kwargs:
      subset: [symbol, created_at]
```

### Data Pipeline — Silver merge with SCD 1

```yaml
name: slv_stock_metadata
sources:
- node_name: brz_stock_metadata
  as_stream: true
sinks:
- schema_name: yahoo
  table_name: slv_stock_metadata
  mode: MERGE
  merge_cdc_options:
    scd_type: 1
    primary_keys: [symbol]
    order_by: extracted_at
```

### Data Pipeline — Gold (Narwhals aggregation)

```yaml
name: gld_stock_prices_by_1d
sources:
- node_name: slv_stocks
  as_stream: false
sinks:
- schema_name: yahoo
  table_name: gld_stock_prices_by_1d
  mode: OVERWRITE
transformer:
  dataframe_api: NARWHALS
  nodes:
  - func_name: with_columns
    func_kwargs:
      day_id: nw.col("created_at").dt.truncate("1d")
  - func_name: laktory.groupby_and_agg
    func_kwargs:
      groupby_columns: [symbol, day_id]
      agg_expressions:
      - expr: nw.col('low').min().alias("low")
      - expr: nw.col('high').max().alias("high")
      - expr: nw.col('close').max().alias("close")
```

### Data Pipeline — Multi-source join

```yaml
name: slv_stocks
sources:
- name: prices                        # primary source → {df} in transformer
  node_name: slv_stock_prices
  as_stream: false
- name: metadata                      # secondary source → {sources.metadata}
  node_name: slv_stock_metadata
  selects: [symbol, currency, first_traded]
sinks:
- schema_name: market
  table_name: slv_stocks
transformer:
  nodes:
  - func_name: join
    func_kwargs:
      other: "{sources.metadata}"
      "on": [symbol]
```

### Data Pipeline — Scoped view

```yaml
name: gld_stock_prices_consumer
execution_task_name: views
sources:
- node_name: gld_stock_prices_by_1d
sinks:
- schema_name: yahoo
  table_name: "`gld_stock_prices[consumer]`"
  table_type: VIEW
transformer:
  nodes:
  - expr: SELECT * FROM {df} WHERE symbol = 'AAPL'
```

### Data Pipeline — Shared sinks

A table written by several nodes and/or several pipelines. Each writer owns its rows and a full
refresh of a writer only deletes and reprocesses its own rows: writers run and refresh
independently (own task, any selection of tasks, in parallel), no coordination needed.

Declare `shared` (`shared: true` for the defaults) on every sink writing to the table, whether
the writers are nodes of one pipeline or several pipelines: two nodes of a pipeline writing to the
same table without `shared` fail validation. Declarative orchestrators are the exception (see
below).

Rows are identified by a writer column (`_laktory_writer`, first column,
`{pipeline}.{node}`) or, without adding a column, by a SQL predicate:

```yaml
# pl-client-23.yaml - one pipeline per client, all appending to the same table
sinks:
- schema_name: shared
  table_name: slv_all_orders
  mode: APPEND
  shared: true                  # rows tagged `pl-client-23.slv_orders`
  # shared: {where: client_id = 23}   # alternative: no column, rows matching the predicate
```

- `shared` options: `writer_id` (default `{pipeline}.{node}`), `column` (default
  `_laktory_writer`), `where` (predicate instead of the column; excludes `writer_id` /
  `column`). `shared: true` = default options.
- Shared sinks require `mode: APPEND` and a DELTA table or file sink (otherwise validation
  error: use separate tables). `reset_mode` is ignored on full refresh.
- All writers of a table use the same kind of ownership (column or `where`), the same `column`,
  and distinct ids / predicates. Predicates must not overlap (not checked).
- Validation within a pipeline: every sink writing to a target written by several nodes declares
  `shared` (error otherwise).
- Validation across pipelines deployed together (Stack or DAB, `laktory.dab.build_resources`):
  error if a declarative pipeline writes to the table, or if `shared` sinks identify their rows
  inconsistently; warning if some sinks don't declare `shared`. Pipelines deployed separately
  are not validated: sharing across pipelines is the user's responsibility. After resetting a
  table shared across pipelines, run a full refresh of every other writing pipeline.
- Reading: `node_name: <writer>` returns that writer's rows only (no writer column), from memory
  or from the table; `table_name` reads all the writers' rows. Declarative orchestrators: no
  writer column, so reading a writer of an append-flow table with `node_name` / `{nodes.x}` fails
  validation (use `table_name`, or a separate table). A writer's full refresh deletes rows: streaming
  readers of the table fail (`DELTA_SOURCE_IGNORE_DELETE`) until fully refreshed. With
  `reader_kwargs: {skipChangeCommits: true}` on a `node_name` reader, refreshes of the other
  writers have no effect, but a refresh of the writer it reads duplicates its rows downstream
  unless the reader is fully refreshed too.
- Reset / drop a shared table as a whole: `refresh=RESET_ONLY` + `reset_mode=DROP` (or `TRUNCATE`, `REPLACE`) on
  any selection of writer tasks (one is enough); the checkpoints of all its writers in the
  pipeline are reset too. `refresh=FULL` + override is rejected on shared sinks (a full
  refresh never deletes the other writers' rows).
- `LAKEFLOW_DECLARATIVE_PIPELINE` / `SPARK_DECLARATIVE_PIPELINE`: several nodes of a pipeline
  write to the same table without declaring anything; `shared` options rejected, no writer
  column (one streaming table, one append flow per node named `{table}__{node}`); all sinks
  streaming, non-`MERGE`, with the same expectations.
- Concurrent writers: a writer's delete (full refresh) conflicting with another writer's append
  fails the Delta commit; Laktory retries it (5 attempts, exponential backoff, logged). Fewer
  conflicts: Databricks row-level concurrency (deletion vectors) / liquid clustering, or OSS
  Delta partitioned by the writer column (`writer_methods: [{name: partitionBy, args:
  [_laktory_writer]}]`).
- Keep writer ids stable: rows of a renamed/removed writer or of a decommissioned pipeline are
  never deleted by a full refresh (clean up with `DELETE FROM <table> WHERE _laktory_writer =
  '<id>'`, or reset the table). A table written before being shared has no writer column (e.g. several nodes
  writing to it before 0.13.0): writes and refreshes fail until it is dropped once (`refresh=RESET_ONLY`, `reset_mode=DROP`).
- Full guide: https://www.laktory.ai/concepts/sharedsinks/

### Data Pipeline — Pipeline parameters (one deployed pipeline, many clients)

Declare `parameters` and reference them as `${params.name}` in the nodes. The deployed config
keeps the references; values are set for each run, and each resolved sink gets its own checkpoint.

```yaml
name: pl-sales
orchestrator:
  type: LAKEFLOW_JOB
  serverless_environment_version: "3"
  max_concurrent_runs: 10   # run several clients in parallel
parameters:
  client: {}                # no default: required for each run
  region:
    default: eu
nodes:
  - name: slv_sales
    source:
      table_name: brz_sales
    sinks:
      - schema_name: ${params.client}_silver
        table_name: slv_sales_${params.region}
```

```bash
laktory run --env dev --databricks-job pl-sales --param client=acme
```

- `LAKEFLOW_JOB`: one job parameter per pipeline parameter. `AIRFLOW`: DAG run `conf`. Python:
  `pl.execute(params={"client": "acme"})`.
- Only valid in `nodes` (sources, sinks, transformers) and `root_path`: not in node names, the
  orchestrator or any value used at deployment (validation error).
- Not supported by declarative orchestrators (`LAKEFLOW_DECLARATIVE_PIPELINE`,
  `SPARK_DECLARATIVE_PIPELINE`): use `${vars.x}` and deploy one pipeline per value.
- Not available inside `${{ }}` expressions (evaluated at deployment).
- Reserved names: `filepath`, `selects`, `refresh`, `reset_mode`, `full_refresh`.

### Data Pipeline — Pipeline with Lakeflow Job orchestrator

```yaml
name: pl-stock-prices

dependencies:
- laktory==0.13.x
- /Workspace/${vars.workspace_root}/wheels/lake-0.0.1-py3-none-any.whl

orchestrator:
  type: LAKEFLOW_JOB
  serverless_environment_version: "3"
  schedule:
    quartz_cron_expression: '0 0 0 ? * * *'
    timezone_id: UTC
    pause_status: ${vars.pause_status}
  access_controls:
  - group_name: account users
    permission_level: CAN_VIEW
  - group_name: role-engineers
    permission_level: CAN_MANAGE_RUN

nodes:
- name: brz_stock_prices
  ...
```

### Data Pipeline — Pipeline with Lakeflow Declarative Pipeline orchestrator

```yaml
name: pl-stock-prices

orchestrator:
  type: LAKEFLOW_DECLARATIVE_PIPELINE
  serverless: true
  catalog: ${vars.catalog}
  schema: yahoo
  development: ${vars.is_dev}
  libraries:
  - notebook:
      path: /.laktory/pipelines/laktory_ldp.py
  access_controls:
  - group_name: role-engineers
    permission_level: CAN_RUN

nodes:
- name: brz_stock_prices
  ...
```

---

### Unity Catalog — Catalog with schemas, volumes, and grants

```yaml
# stack.yaml
resources:
  databricks_catalogs:
    catalog-dev:
      name: dev
      isolation_mode: ${{ 'ISOLATED' if vars.env == 'prd' else 'OPEN' }}
      grants:
      - principal: account users
        privileges: [USE_CATALOG, USE_SCHEMA]
      - principal: role-metastore-admins
        privileges: [ALL_PRIVILEGES, MANAGE]
      schemas:
      - !extend schemas.yaml       # shared schema list
      - name: sources
        volumes:
        - name: landing
          volume_type: EXTERNAL
          storage_location: ${resources.external-location-landing.url}
          grants:
          - principal: account users
            privileges: [READ_VOLUME]
      resource_options:
        provider: ${resources.databricks.dev}
        is_enabled: true           # set to false to skip deploying this resource
```

```yaml
# schemas.yaml (shared list, extended by !extend)
- name: yahoo
  grants:
  - principal: domain-yahoo
    privileges: [SELECT]
- name: market
  grants:
  - principal: domain-market
    privileges: [SELECT]
- name: sandbox
  grants:
  - principal: account users
    privileges: [SELECT, MODIFY, CREATE_TABLE, CREATE_FUNCTION]
```

### Unity Catalog — Storage credentials and external locations

```yaml
resources:
  databricks_storagecredentials:
    storage-credentials-lakehouse:
      name: lakehouse-${vars.env}
      azure_managed_identity:
        access_connector_id: /subscriptions/.../accessConnectors/o3-dbksac-lakehouse-${vars.env}
      grants:
      - principal: role-metastore-admins
        privileges: [ALL_PRIVILEGES, MANAGE]

  databricks_externallocations:
    external-location-landing:
      name: external-location-landing-${vars.env}
      credential_name: ${resources.storage-credentials-lakehouse.name}
      url: abfss://landing@mystorageaccount${vars.env}.dfs.core.windows.net/
      grants:
      - principal: role-metastore-admins
        privileges: [ALL_PRIVILEGES, EXTERNAL_USE_LOCATION]
```

---

### Account — Groups, users, and service principals

```yaml
# groups.yaml
group-role-engineers:
  display_name: role-engineers
  workspace_permission_assignments:
  - workspace_id: ${vars.workspace_id_dev}
    permissions: [USER]
  - workspace_id: ${vars.workspace_id_prd}
    permissions: [USER]

group-role-workspace-admins:
  display_name: role-workspace-admins
  workspace_permission_assignments:
  - workspace_id: ${vars.workspace_id_dev}
    permissions: [ADMIN]
```

```yaml
# users.yaml
user-data-engineer:
  user_name: data.engineer@company.com
  group_ids:
  - ${resources.group-role-engineers.id}

# Reference an existing user without re-creating them
user-admin:
  lookup_existing:
    user_id: "7450234719887892"
  group_ids:
  - ${resources.group-role-workspace-admins.id}
```

```yaml
# serviceprincipals.yaml
service-principal-cicd-dev:
  lookup_existing:
    application_id: ${vars.SP_CLIENT_ID_DEV}
  group_ids:
  - ${resources.group-role-workspace-admins.id}
  roles:
  - account_admin
```

---

### Workspace — Warehouses, clusters, and secrets

```yaml
# warehouses.yaml
warehouse-default:
  name: default
  cluster_size: 2X-Small
  enable_serverless_compute: true
  auto_stop_mins: 10
  min_num_clusters: 1
  max_num_clusters: 2
  access_controls:
  - group_name: account users
    permission_level: CAN_USE
```

```yaml
# clusters.yaml
cluster-default:
  cluster_name: default
  spark_version: 17.2.x-scala2.13
  data_security_mode: USER_ISOLATION
  node_type_id: Standard_DS3_v2
  autoscale:
    min_workers: 1
    max_workers: 4
  autotermination_minutes: 30
  access_controls:
  - group_name: role-engineers
    permission_level: CAN_RESTART
  spark_env_vars:
    LAKTORY_WORKSPACE_ENV: ${vars.env}
```

```yaml
# secretscopes.yaml
secret-scope-azure:
  name: azure
  secrets:
  - key: tenant-id
    string_value: ${vars.AZURE_TENANT_ID}
  - key: client-id
    string_value: ${vars.AZURE_CLIENT_ID}
  permissions:
  - permission: READ
    principal: role-engineers
```

### Workspace — Standalone Databricks Job (not a pipeline orchestrator)

```yaml
# job-ingest.yaml
name: job-ingest-stock-prices

schedule:
  quartz_cron_expression: '0 0 6 ? * * *'
  timezone_id: UTC
  pause_status: ${vars.pause_status}

environments:
- environment_key: default
  spec:
    environment_version: "4"
    dependencies:
    - laktory==0.13.x
    - databricks-sdk>=0.114.0

tasks:
- task_key: ingest
  notebook_task:
    notebook_path: /.laktory/jobs/ingest_stock_prices.py

- task_key: pipeline
  depends_on:
  - task_key: ingest
  pipeline_task:
    pipeline_id: ${resources.pl-stock-prices.id}

access_controls:
- group_name: account users
  permission_level: CAN_VIEW
- group_name: role-engineers
  permission_level: CAN_MANAGE_RUN
```

---

### Databricks Asset Bundles (DABs) — Alternative to Terraform

DABs is a modern alternative to Terraform for deploying pipelines and jobs. Pipeline YAML
files stay identical; DABs discovers and deploys them automatically.

**`databricks.yml`:**
```yaml
bundle:
  name: my-lakehouse

artifacts:
  python_artifact:
    type: whl
    build: uv build --wheel

# Laktory discovers pipeline YAMLs and creates jobs/pipelines in Databricks
python:
  venv_path: .venv
  resources:
    - 'laktory.dab:build_resources'

sync:
  paths:
    - ./src
    - ./laktory
  include:
    - ./laktory/.build/**

variables:
  dab_workspace_root:           # required by Laktory
    default: ${workspace.root_path}
  laktory_pipelines_dir:        # where pipeline YAMLs live
    default: ./laktory/pipelines
  catalog:
    description: The target catalog

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://adb-<workspace-id>.azuredatabricks.net
    variables:
      catalog: dev
  prd:
    mode: production
    workspace:
      host: https://adb-<workspace-id>.azuredatabricks.net
    variables:
      catalog: prd
```

Key differences from Terraform:
- `targets` (dev/prd) replace Stack `environments`
- Account-level resources (groups, metastore) still require Terraform
- Pipeline YAML still needs `orchestrator.type` — DABs uses it to create the matching job/pipeline resource; a pipeline with no orchestrator is skipped silently (no error)
- Use `databricks bundle deploy` instead of `laktory deploy`
- Prefer `${var.x}` (singular) over `${vars.x}` in pipeline YAML — it resolves identically, but matches `databricks.yml`'s own native bundle-variable syntax, so you're not switching spellings between the two file types in the same project
- DAB does not expose a computed reference for an `artifacts:` block's deployed wheel path — define it as a bundle variable using `${dab_workspace_root}`, e.g. `default: ${dab_workspace_root}/artifacts/.internal/my_package-0.1.0-py3-none-any.whl`, and reference that variable (`${var.package_wheel}`) from the pipeline's `dependencies:` list
- Any Laktory setting except `workspace_root` (`build_root`, `dataframe_api`, `dataframe_backend`, `runtime_root`, `cli_raise_external_exceptions`, `register_nw_extensions`, `log_level`) can be set via a `laktory_settings_<field>` bundle variable in `databricks.yml` (e.g. `laktory_settings_runtime_root: /Volumes/<catalog>/<schema>/<volume>/<path>` to replace what `settings.runtime_root` did stack-wide under Terraform — needed when the default checkpoint location fails with `[DBFS_DISABLED]`), or via the matching env var (e.g. `LAKTORY_RUNTIME_ROOT`). `workspace_root` is not settable this way — it keeps its own dedicated `dab_workspace_root`-based auto-configuration (see above), which is resolved *after* any `build_root` override so it never derives from a stale value

---

## Refresh and Reset

What a run does is selected with `refresh`:

| `refresh` | Effect |
|---|---|
| `INCREMENTAL` (default) | no reset: sinks are written according to their `mode`, streams resume from their checkpoint |
| `FULL` | reset the sinks of the selected nodes (data and checkpoints), then reprocess everything |
| `RESET_ONLY` | only reset the sinks of the selected nodes; no data read or written |

- Python: `pl.execute(refresh="FULL")`; `LAKEFLOW_JOB`: `refresh` job parameter (*Run now with
  different parameters*) or `laktory run --databricks-job <job> --refresh FULL [--reset-mode DROP]
  [--tasks node-a,node-b]`; `AIRFLOW`: `refresh` DAG param. `full_refresh` was replaced in 0.13.0:
  `pl.execute(full_refresh=True)` and job / Airflow tasks receiving `full_refresh=true` fail
  with a message pointing to `refresh` (redeploy jobs deployed before 0.13.0), `false` only
  warns - never generate it.
- How a sink is reset is set by `reset_mode`: `REPLACE` (default for Delta tables since 0.14.0:
  `CREATE OR REPLACE TABLE`, keeps the UC table, grants, tags, history, properties, CHECK constraints, NOT NULL, column comments/defaults - not PK/FK constraints nor identity/generated column definitions; on a full
  refresh the table is replaced with the schema of the data to write (reset after the transformer); a RESET_ONLY run replaces with the current schema and sets `laktory.reset.pending`, and the next write replaces the table with its data schema if it differs, else only removes the marker (not on shared tables; a TRUNCATE / DROP reset removes it); new Delta id, so streaming consumers incl.
  TRIGGERED / CONTINUOUS synced tables still need a full refresh - `TRUNCATE` keeps them; on a view: keeps the view, the next write runs `ALTER VIEW ... AS`, default for views too), `DROP` (default for other sinks; recreated on next
  write), `TRUNCATE` (keeps table, schema, grants; also DELTA files - same table id). Only sinks
  natively supporting the mode: `REPLACE` Delta tables and views, `TRUNCATE` tables (not views)
  and DELTA files, neither with declarative orchestrators: rejected if set on the sink, falls back to `DROP`
  if passed as a run override.
  Set per sink only: for many sinks, use a variable (`reset_mode: ${vars.reset_mode}`). To reset only the rows of a sink (e.g. `client_id = 'acme'`), use
  `shared: {where: ...}` instead.
- Override for one run with `reset_mode` (`DROP`, `TRUNCATE` or `REPLACE`), together with `refresh` `FULL`
  or `RESET_ONLY` (rejected on `INCREMENTAL`): `pl.execute(refresh="FULL", reset_mode="DROP")`, or the
  `reset_mode` job parameter / DAG param. Rejected on a full refresh of shared sinks: run
  `refresh="RESET_ONLY"` with the override first, then a normal run.
- Resetting a table without table grants (e.g. before a breaking schema change): run the job with
  `refresh=RESET_ONLY` and `reset_mode=DROP` (optionally on a subset of tasks), then a normal run.
- The deleted-row count of shared-sink deletes (writer column or `shared.where`) is logged:
  check it to catch a wrong predicate.
- Full guide: https://www.laktory.ai/concepts/refresh/

---

## Local Development & Debugging

Prefer this over a full deploy+run cycle as the *first* debugging step for transform-logic issues
(SQL errors, bad column mappings, type casts) — it's much faster and touches nothing deployed.
Reserve deploy+run for verifying job/task orchestration and streaming/checkpoint behavior end-to-end.

```python
from databricks.connect import DatabricksSession
from laktory import models, register_spark_session

spark = DatabricksSession.builder.profile(
    "<profile>"
).getOrCreate()  # or .getOrCreate() for serverless
register_spark_session(spark)

with open("laktory/pipelines/pl-stock-prices.yml") as fp:
    pl = models.Pipeline.model_validate_yaml(fp)
pl = pl.inject_vars(vars={"catalog": "dev"})  # DAB: use bundle_vars instead

pl.execute(write_sinks=False)  # run every node first
# pl.execute(write_sinks=False, selects=["brz_stock_prices"])  # then narrow to the failing node
df = pl.nodes_dict["brz_stock_prices"].output_df.to_native()
# pl.execute(refresh="FULL")  # reset the sinks, then reprocess (writes to the real targets)
```

- `write_sinks=False` only reads + transforms, nothing is written; `True` writes to the real target from the injected variables — not a dry run
- A node with `as_stream: true` returns a genuine streaming DataFrame that can't be inspected directly — override `pl.nodes_dict["x"].sources[0].as_stream = False` to debug it as a static read
- `checkpoint_path` defaults to `{root_path}/checkpoints/sink-{uuid}`, the *same* path the deployed job uses — `write_sinks=True` on a streaming node without pointing `root_path` elsewhere first will advance the real checkpoint and cause the production job to skip data
- Full guide, including `selects` syntax - see the `Pipeline` docs page's "Debugging a single node" section

---

## Naming Conventions

| Element | Convention | Example |
|---------|-----------|---------|
| Table names | `snake_case` with layer prefix | `brz_stock_prices`, `slv_stock_prices`, `gld_stock_prices_by_1d` |
| Schema names | Domain noun, `snake_case` | `yahoo`, `finance`, `market`, `nyctaxi` |
| Table with brackets | Enclose entire name in backticks | `` "`gld_stock_prices[consumer]`" `` |

Layer prefixes: `brz_` (bronze/raw), `slv_` (silver/cleansed), `gld_` (gold/business-ready).

Node names, resource keys, and file names are project-specific — Laktory enforces no
particular pattern beyond uniqueness within a stack or pipeline.

---

## Variable Injection

Variables are defined at the Stack level and overridden per environment:

```yaml
variables:
  env: dev
  catalog: dev

environments:
  prd:
    variables:
      env: prd
      catalog: prd
```

Inside YAML, three injection syntaxes are available:

```yaml
# Simple substitution
catalog_name: ${vars.catalog}

# Environment / system variable (upper-case)
token: ${vars.DATABRICKS_TOKEN}

# Python expression — conditional or computed value
isolation_mode: ${{ 'ISOLATED' if vars.env == 'prd' else 'OPEN' }}

# Variables in file paths
<<: !update ./overrides_${vars.env}.yaml
```

`${var.x}` (singular) is an accepted alias for `${vars.x}` — both resolve identically.

Cross-reference a resource's runtime output:
```yaml
group_ids:
- ${resources.group-role-engineers.id}
catalog: ${resources.catalog-dev.name}
```

The top-level `settings:` block (`laktory.settings` / `LaktorySettings` - `workspace_root`, `build_root`, `runtime_root`, `dataframe_backend`, `dataframe_api`) accepts `${vars.x}` too, and its resolved values can be reused anywhere else in the stack via `${settings.x}` - useful for keeping deployed-object paths consistent without duplicating the literal:

```yaml
settings:
  workspace_root: /Users/${vars.username}/.laktory/${vars.env}/

resources:
  databricks_workspacetrees:
    app:
      source: ./app/
      path: ${settings.workspace_root}app
```

`${resources.x.y}` cannot be used inside `settings:` (it's resolved by Terraform, after settings have already been applied) - Laktory raises a validation error if you try. This is independent of the Terraform state file location used by the `backend.databricks_workspace: true` shortcut, which is computed separately (`/Users/{user}/.laktory/{stack}/{env}/state/...`).

Set `settings.workspace_root: user_root` to auto-compute that same `/Users/{user}/.laktory/{stack}/{env}/` root for deployed objects too (requires a `DatabricksProvider`). It's an independent opt-in from `backend.databricks_workspace: true`, but combining both nests state inside the same root with zero extra config - see the `Workspace Root` docs page for the full recipe.

---

## MCP Server (if configured)

If a Laktory MCP server is configured in `.mcp.json`, prefer the MCP tools over this
static file — they return live, version-accurate documentation from the installed package:

| Tool | Use it to… |
|------|-----------|
| `get_model_docs` | Look up any model's fields before writing YAML |
| `validate_yaml` | Validate a YAML snippet before finalizing |
| `list_models` | Discover all available model names grouped by category |
| `get_version` | Confirm the installed Laktory version |

**`.mcp.json`:**
```json
{
  "mcpServers": {
    "laktory": {
      "command": "python",
      "args": ["-m", "laktory.mcp.server"]
    }
  }
}
```

Install the MCP extra first: `pip install laktory[mcp]`
