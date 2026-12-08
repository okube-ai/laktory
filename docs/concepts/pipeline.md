??? "API Documentation"
    [`laktory.models.Pipeline`][laktory.models.pipeline.pipeline.Pipeline]<br>

The Pipeline model is the cornerstone of Laktory, orchestrating the process of reading, transforming, and writing data. 
It is built around the concept of the DataFrame-a two-dimensional, tabular data structure with labeled rows and 
columns-commonly used in data analysis for efficient data manipulation. While Pandas, Spark, and Polars are popular 
DataFrame backends, Laktory primarily operates on [Narwhals DataFrames](https://narwhals-dev.github.io/narwhals/basics/dataframe/).
This abstraction allows seamless integration with multiple engines (e.g., Spark, Polars) and enables selecting the most
suitable backend for each operation.

<img src="/../../images/diagrams/pl_diagram.png" alt="data pipeline" width="400"/>


## Pipeline Node
??? "API Documentation"
    [`laktory.models.PipelineNode`][laktory.models.PipelineNode]<br>

A pipeline is composed of a sequence of nodes, each designed to generate a Spark or Polars DataFrame. Each node reads
from a designated source, applies specified transformations, and optionally writes the result to one or more sinks.

<img src="/../../images/diagrams/pl_node_diagram.png" alt="data pipeline node" width="300"/>

## Sources and Sinks
<img src="/../../images/diagrams/source_logo.png" alt="node source" width="100"/>
<img src="/../../images/diagrams/sink_logo.png" alt="node sink" width="100"/>

Laktory supports a variety of [sources and sinks](./sourcessinks.md), including data files and data tables. By linking 
a node as the source for a downstream node, you establish dependencies, creating a directed acyclic graph (DAG).

## Transformer
<img src="/../../images/diagrams/transformer_logo.png" alt="node transformer" width="100"/>

The transformations are defined through a [transformer](./transformer.md) which is a chain of SQL statements and/or 
DataFrame API function calls. This flexible and highly modular framework supports scalable batch and
streaming operations.

## Expectations
<img src="/../../images/diagrams/expectations_logo.png" alt="node transformer" width="100"/>

Data quality is achieved through the use of [expectations](./dataquality.md) and corresponding actions, which can drop,
quarantine, or even halt pipelines if invalid data is detected before it reaches the output.

## Declaration
Because a pipeline definition is entirely serializable, it can be declared as Python code or as a YAML file. The latter
provides the required portability for deployment on remote compute environments. 
This makes Laktory ideal for a [DataOps](./dataops.md) approach using infrastructure-as-code principles.

Here is an example of a pipeline declaration:

=== "YAML"
    
    ```yaml
    name: pl-stock-prices
    dataframe_backend: POLARS

    nodes:
    - name: brz_stock_prices
      sources:
      - path: ./data/stock_prices/
        format: JSONL
      sinks:
      - path: ./data/brz_stock_prices.parquet
        format: PARQUET

    - name: slv_stock_prices
      sources:
      - node_name: brz_stock_prices
        as_stream: false
      sinks:
      - path: ./data/slv_stock_prices.parquet
        format: PARQUET
      transformer:
        nodes:
        - expr: |
            SELECT
              CAST(STRPTIME(data.created_at, '%Y-%m-%dT%H:%M:%S%z') AS TIMESTAMP) AS created_at,
              data.symbol AS name,
              data.symbol AS symbol,
              data.open AS open,
              data.close AS close,
              data.high AS high,
              data.low AS low,
              data.volume AS volume
            FROM
              {df}
        - func_name: unique
          func_kwargs:
            subset:
              - symbol
              - created_at
            keep:
              any
    ```

=== "Python"
    ```py
    import laktory as lk
    
    brz = lk.models.PipelineNode(
        name="brz_stock_prices",
        sources=[
            lk.models.FileDataSource(
                path="./data/stock_prices/",
                format="JSONL",
            )
        ],
        sinks=[
            lk.models.FileDataSink(
                path="./data/brz_stock_prices.parquet",
                format="PARQUET",
            )
        ],
    )
    
    
    slv = lk.models.PipelineNode(
        name="slv_stock_prices",
        sources=[lk.models.PipelineNodeDataSource(node_name="brz_stock_prices")],
        sinks=[
            lk.models.FileDataSink(
                path="./data/slv_stock_prices.parquet",
                format="PARQUET",
            )
        ],
        transformer={
            "nodes": [
                lk.models.DataFrameExpr(
                    expr="""
                     SELECT
                          CAST(STRPTIME(data.created_at, '%Y-%m-%dT%H:%M:%S%z') AS TIMESTAMP) AS created_at,
                          data.symbol AS name,
                          data.symbol AS symbol,
                          data.open AS open,
                          data.close AS close,
                          data.high AS high,
                          data.low AS low,
                          data.volume AS volume
                        FROM
                          {df}
                    """
                ),
                lk.models.DataFrameMethod(
                    func_name="unique",
                    func_kwargs={
                        "subset": ["symbol", "created_at"],
                        "keep": "any"
                    }
                )
            ]
        }
    )
    
    pl = lk.models.Pipeline(
        name="pl-stock-prices",
        dataframe_backend="POLARS",
        nodes=[brz, slv],
    )
    ```

## Execution
A run processes data on top of what the sinks already contain (`refresh="INCREMENTAL"`, the
default), or first resets them to reprocess everything (`refresh="FULL"`). See
[Refresh and Reset](refresh.md) for the run modes, how sinks are reset and how to reset tables
without reprocessing data.

### Local
You can execute the pipeline in a local or remote Spark session using the `pipeline.execute()` command. If Polars 
is the DataFrame engine, the pipeline can run in a simple Python environment without external dependencies. In all
cases, each node processes sequentially: reading data from the source, applying transformations, and writing to the
sink.

```py
from laktory import models

with open("pipeline.yaml") as fp:
    pl = models.Pipeline.model_validate(fp)
        
pl.execute()
print(pl.nodes_dict["slv_stock_prices"].output_df.to_native().collect())
```

<div class="code-output">
```commandline title="output"
[laktory] Executing pipeline node slv_stock_prices
[laktory] Reading `PipelineNodeDataSource` brz_stock_prices with DataFrameBackends.POLARS
[laktory] Reading pipeline node brz_stock_prices from output DataFrame
[laktory] Read completed.
[laktory] Executing DataFrame Transformer
[laktory] Executing DataFrame transformer node 0 (DataFrameExpr).
[laktory] DataFrame as 
SELECT
  CAST(STRPTIME(data.created_at, '%Y-%m-%dT%H:%M:%S%z') AS TIMESTAMP) AS created_at,
  data.symbol AS name,
  data.symbol AS symbol,
  data.open AS open,
  data.close AS close,
  data.high AS high,
  data.low AS low,
  data.volume AS volume
FROM
  {df}
[laktory] Executing DataFrame transformer node 1 (DataFrameMethod).
[laktory] Applying df.unique(subset=['symbol', 'created_at'],keep=any)
[laktory] Writing static df to ./data/slv_stock_prices.parquet with format 'PARQUET' and {}
[laktory] Write completed.
┌────────────────┬───────┬────────┬────────────┬────────────┬────────────┬────────────┬────────────┐
│ created_at     ┆ name  ┆ symbol ┆ open       ┆ close      ┆ high       ┆ low        ┆ volume     │
│ ---            ┆ ---   ┆ ---    ┆ ---        ┆ ---        ┆ ---        ┆ ---        ┆ ---        │
│ datetime[μs]   ┆ str   ┆ str    ┆ f64        ┆ f64        ┆ f64        ┆ f64        ┆ f64        │
╞════════════════╪═══════╪════════╪════════════╪════════════╪════════════╪════════════╪════════════╡
│ 2023-04-04     ┆ AMZN  ┆ AMZN   ┆ 103.175003 ┆ 103.129997 ┆ 103.419998 ┆ 103.072502 ┆ 3.998703e6 │
│ 13:30:00       ┆       ┆        ┆            ┆            ┆            ┆            ┆            │
│ 2023-04-06     ┆ MSFT  ┆ MSFT   ┆ 288.859985 ┆ 290.360107 ┆ 291.070007 ┆ 288.700012 ┆ 4.355298e6 │
│ 13:30:00       ┆       ┆        ┆            ┆            ┆            ┆            ┆            │
│ 2023-03-02     ┆ AMZN  ┆ AMZN   ┆ 90.589996  ┆ 90.860001  ┆ 91.004997  ┆ 90.529999  ┆ 4.143251e6 │
│ 12:30:00       ┆       ┆        ┆            ┆            ┆            ┆            ┆            │
│ 2023-10-03     ┆ AMZN  ┆ AMZN   ┆ 125.150002 ┆ 125.580002 ┆ 125.699997 ┆ 124.800003 ┆ 5.416032e6 │
│ 11:30:00       ┆       ┆        ┆            ┆            ┆            ┆            ┆            │
│ 2024-03-05     ┆ AAPL  ┆ AAPL   ┆ 170.785004 ┆ 170.470001 ┆ 170.828705 ┆ 170.149994 ┆ 4.315788e6 │
│ 12:30:00       ┆       ┆        ┆            ┆            ┆            ┆            ┆            │
│ …              ┆ …     ┆ …      ┆ …          ┆ …          ┆ …          ┆ …          ┆ …          │
│ 2023-11-30     ┆ AAPL  ┆ AAPL   ┆ 188.335007 ┆ 188.789993 ┆ 188.830002 ┆ 188.289993 ┆ 2.75059e6  │
│ 13:30:00       ┆       ┆        ┆            ┆            ┆            ┆            ┆            │
│ 2023-03-22     ┆ MSFT  ┆ MSFT   ┆ 275.850006 ┆ 277.049988 ┆ 277.149994 ┆ 275.764008 ┆ 1.790997e6 │
│ 12:30:00       ┆       ┆        ┆            ┆            ┆            ┆            ┆            │
│ 2023-01-12     ┆ GOOGL ┆ GOOGL  ┆ 91.480003  ┆ 91.510002  ┆ 91.870003  ┆ 89.75      ┆ 7.320764e6 │
│ 09:30:00       ┆       ┆        ┆            ┆            ┆            ┆            ┆            │
│ 2023-07-20     ┆ GOOGL ┆ GOOGL  ┆ 120.459999 ┆ 120.059998 ┆ 120.470001 ┆ 119.764999 ┆ 2.94552e6  │
│ 12:30:00       ┆       ┆        ┆            ┆            ┆            ┆            ┆            │
│ 2023-08-22     ┆ AAPL  ┆ AAPL   ┆ 176.922897 ┆ 177.214996 ┆ 177.429993 ┆ 176.310104 ┆ 6.823573e6 │
│ 10:30:00       ┆       ┆        ┆            ┆            ┆            ┆            ┆            │
└────────────────┴───────┴────────┴────────────┴────────────┴────────────┴────────────┴────────────┘
```
</div>

#### Spark session

If you select `PYSPARK` as the DataFrame backend, Laktory will instantiate 
a default Spark Session, but you can register your own instead. This works using a 
local, a Databricks notebook or Databricks connect Spark Session:
```py title="set_spark.py"
from databricks.connect import DatabricksSession

from laktory import register_spark_session

spark = DatabricksSession.builder.getOrCreate()
register_spark_session(spark)
```

#### Debugging a single node

Combine a live Databricks Connect session (above) with `write_sinks=False` and `selects` to validate
a node's transform logic in seconds, without deploying anything. This is a much faster iteration loop
than a full deploy + run cycle, and should be the first thing you reach for when a node's SQL or
DataFrame logic is failing - reserve deploy + run for verifying job/task orchestration and
streaming/checkpoint behavior end-to-end.

```py title="debug.py"
from databricks.connect import DatabricksSession
from laktory import models, register_spark_session

spark = DatabricksSession.builder.profile("<profile>").getOrCreate()  # or .getOrCreate() for serverless
register_spark_session(spark)

with open("laktory/pipelines/pl-stock-prices.yml") as fp:
    pl = models.Pipeline.model_validate_yaml(fp)
pl = pl.inject_vars(vars={"catalog": "dev"})  # under DAB, use bundle_vars instead - see the DAB integration guide

pl.execute(write_sinks=False)                                 # run every node first
# pl.execute(write_sinks=False, selects=["brz_stock_prices"])  # then narrow down to the failing node

df = pl.nodes_dict["brz_stock_prices"].output_df.to_native()
df.show()
```

`selects` accepts `node_name` (that node only), `*node_name` (with upstream dependencies),
`node_name*` (with downstream dependencies), or `*node_name*` (both).

A few things to know before relying on this:

- **`write_sinks` is real.** `False` only reads sources and runs transformations - nothing is written
  anywhere. `True` writes to whatever catalog/schema/table the injected variables resolve to, which is
  useful for an end-to-end check but is a real write against that environment, not a dry run.
- **A streaming source can't be inspected directly.** When a source has `as_stream: true`, `output_df`
  is a genuine Spark streaming DataFrame and cannot be `.show()`n or collected. To inspect it, override
  the source to a static read for the debug session: `pl.nodes_dict["x"].sources[0].as_stream = False`.
- **Checkpoints are shared with production.** A sink's `checkpoint_path` defaults to
  `{root_path}/checkpoints/sink-{uuid}` - a deterministic path based on pipeline/node identity, the same
  one the deployed job uses. Running `write_sinks=True` on a streaming node without first pointing
  `root_path` (or the sink's `checkpoint_path`) at a separate scratch location will advance the real
  checkpoint, and the production job will skip data on its next run believing it was already processed.

### Orchestrators
While local execution is ideal for small datasets or prototyping, orchestrators unlock more advanced features such as 
parallel processing, automatic schema management, and historical re-processing. The desired orchestrator can be 
configured directly within the pipeline.

```yaml title="pipeline.yaml"
- name: stock_prices
  nodes: ...
  orchestrator: 
    type: LAKEFLOW_DECLARATIVE_PIPELINE
    catalog: dev
    target: finance
    
    clusters:
    - name : default
      node_type_id: Standard_DS3_v2
      autoscale:
        min_workers: 1
        max_workers: 2
    
    libraries:
    - notebook:
        path: /.laktory/ldp/laktory_ldp.py
```

The choice of orchestrator determines which resources are deployed when 
running the `laktory deploy` CLI command. 

#### Databricks Job
A [Databricks Job](https://docs.databricks.com/en/workflows/jobs/create-run-jobs.html)
is a powerful orchestration mechanism. In this case, Laktory will create a 
task for each node, enabling parallel execution of nodes. Each reading and 
writing operation is entirely handled by Laktory source and sink. 

![job](../images/screenshots/job_stock_prices.png)

Each task will call a Laktory function that will read the pipeline configuration 
and execute a node.

Selecting the `LAKEFLOW_JOB` orchestrator will deploy a pipeline json 
configuration file which can be found in your workspace under `/Workspace/{runtime_root}/pipelines/{pipeline_name}/`.

#### Lakeflow Declarative Pipeline
[Lakeflow Declarative Pipelines](https://www.databricks.com/product/data-engineering/lakeflow-declarative-pipelines)
offers features like automatic schema change management, continuous execution, advanced monitoring and 
autoscaling. 

![ldp](../images/screenshots/ldp_stock_prices.png)

Each pipeline node runs inside a `dp.materialized_view()` or `dp.table()` function. In the context of Declarative
Pipelines, node execution does not trigger a sink write, as this operation is internally managed by Lakeflow. When
a source is a pipeline node, `spark.table()` and `spark.readStream.table()` are used to ensure dependency tracking
within the framework.

To use the `LAKEFLOW_DECLARATIVE_PIPELINE` orchestrator, you must also add the supporting
[notebook](https://github.com/okube-ai/laktory/blob/main/laktory/resources/quickstart-stacks/workflows/workspacefiles/notebooks/laktory_ldp.py) 
to your stack. 

Here is a simplified version:
```py title="laktory_ldp.py"
from pyspark import pipelines as dp

import laktory as lk

with open("pipeline.json") as fp:
    pl = lk.models.Pipeline.model_validate_json(fp.read())


def define_table(node, sink):
    @dp.table(**sink.sdp_table_or_view_kwargs)
    def get_df():
        node.execute()
        return node.output_df.to_native()


# Build nodes
for node in pl.nodes:
    for sink in node.sinks:
        define_table(node, sink)
```

Selecting the `LAKEFLOW_DECLARATIVE_PIPELINE` orchestrator will deploy a pipeline json 
configuration file which can be found in your workspace under `/Workspace/{runtime_root}/pipelines/{pipeline_name}/`.

#### Spark Declarative Pipeline
[Spark Declarative Pipelines](https://spark.apache.org/docs/latest/declarative-pipelines.html)
is the open-source counterpart of Lakeflow Declarative Pipelines, available from PySpark 4.1+. It runs entirely 
locally - no Databricks account is required. The pipeline is executed via the `spark-pipelines` CLI, which is 
included in `pyspark>=4.1.1`.

```yaml title="pipeline.yaml"
orchestrator:
  type: SPARK_DECLARATIVE_PIPELINE
  catalog: dev        # optional default catalog
  schema: finance     # optional default schema
```

Laktory generates three artifacts into the pipeline root directory when `pl.execute()` is called:

- `laktory_sdp.py` - Python definition script using `@dp.materialized_view` / `@dp.table` decorators
- `{pipeline_name}.json` - serialized pipeline configuration
- `spark-pipeline.yaml` - SDP spec file pointing to the script

Here is a simplified version of the generated definition script:
```py title="laktory_sdp.py"
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

import laktory as lk

spark = SparkSession.getActiveSession()
config_filepath = spark.conf.get("config_filepath")

with open(config_filepath) as fp:
    pl = lk.models.Pipeline.model_validate_json(fp.read())


def define_table(node, sink):
    table_or_view = dp.materialized_view
    if isinstance(sink, lk.models.PipelineViewDataSink):
        table_or_view = dp.temporary_view
    elif sink.is_streaming():
        table_or_view = dp.table

    @table_or_view(**sink.sdp_table_or_view_kwargs)
    def get_df():
        node.execute()
        return node.output_df.to_native()


for node in pl.nodes:
    for sink in node.sinks:
        define_table(node, sink)
```

`pl.execute()` builds the artifacts and shells out to `spark-pipelines run`. Outputs are written to
`spark-warehouse/` in the working directory. When the Laktory Spark session has Delta configured, its
jars and configuration are passed to `spark-pipelines` and tables default to Delta, as on Databricks.

!!! warning "Local runs are one-shot"
    A local `spark-pipelines` run can't be repeated over tables created by a previous run. Local runs
    use an in-memory catalog, so a second run tries to re-create existing tables. With a persistent
    (Hive) catalog, open-source SDP and Delta are not yet compatible on re-runs: SDP re-applies the
    reserved `provider` property of existing tables and truncates materialized views, both rejected
    by Delta. Local runs are therefore suited to testing and CI - clear `spark-warehouse/` and the
    pipeline storage between runs - while incremental runs require Databricks. See
    [#680](https://github.com/okube-ai/laktory/issues/680).

#### Apache Airflow
Apache Airflow is a widely used orchestrator for scheduling, monitoring, and managing data workflows. When used with
Laktory, Airflow handles task orchestration while the execution logic of each pipeline node remains managed by Laktory.

In this setup, each pipeline node is mapped to an Airflow task. Dependencies between nodes are translated into task 
dependencies, allowing Airflow to execute independent branches in parallel while preserving the pipeline DAG structure.

A typical Laktory pipeline configured to run on Airflow can be declared as:
```yaml title="pipeline.yaml"
name: stock-prices
orchestrator: 
    type: AIRFLOW
    dag_display_name: "A simple Laktory pipeline"
    schedule:
      cron: "0 0 * * *"
      timezone: utc
    start_date: 2026-03-06
    [...]
nodes: [...]
```

The pipeline DAG can then be registered using a standard Python script:
```py title="stock_prices.py"
import jinja2

import laktory as lk

# Load Pipeline
with open("./pipeline.yaml") as fp:
    pl = lk.models.Pipeline.model_validate_yaml(fp.read())

# Declare Dag
dag = pl.to_airflow_dag(
    template_undefined=jinja2.DebugUndefined,  # Allow overriding attributes defined in YAML
)
```

The pipeline then becomes available in Airflow, where each node is automatically configured as a task.
![airflow](../images/screenshots/airflow_pl_simple.png)

#### Dagster
Support for Dagster as an orchestrator is on the roadmap.

## Streaming Operations

Laktory supports event-based and kappa architectures using [Apache Spark
Structured Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html) 
for continuous, scalable data processing.

By setting `as_stream: True` in a pipeline node's data source, the DataFrame becomes streaming-enabled, processing only
new rows of data at each run instead of re-processing the entire dataset.

Streaming does not mean the pipeline is continuously running. Execution can still be scheduled, but each run is
incremental. Currently, the only way to deploy a continuously running pipeline is by selecting the Databricks pipeline
orchestrator with `continuous: True`.

For more information about streaming data, consider reading this 
[blog post](https://www.linkedin.com/pulse/mastering-streaming-data-pipelines-kappa-architecture-olivier-soucy-0gjgf/).