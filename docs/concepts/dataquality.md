## Data Quality

Laktory elevates data quality to a first-class citizen by integrating it
directly into the dataflow, ensuring issues are caught before data reaches
production. Instead of merely monitoring data quality post-factum-when it may be
too late-Laktory provides mechanisms to intercept and handle data quality issues
during execution. Whether by failing a pipeline before corrupted data is
written, or by quarantining invalid records, Laktory guarantees that only clean,
reliable data enters your analytics.

<img src="/../../images/diagrams/expectations_diagram.png" alt="node transformer" width="500"/>

### Expectations

??? "API Documentation"
[`laktory.models.DataQualityExpectation`][laktory.models.DataQualityExpectation]<br>

<img src="/../../images/diagrams/expectations_logo.png" alt="node transformer" width="100"/>

Data quality expectations can be assigned directly to pipeline nodes, as shown
in the example below:

```yaml
nodes:
  ...
  - name: slv_stock_prices
    source:
      node_name: brz_stock_prices
    transformer:
      ...
    expectations:
    - name: positive price
      expr: close > 0
      action: QUARANTINE
    - name: not empty
      type: AGGREGATE
      expr: COUNT(*) > 50
      action: FAIL
    sinks:
    - schema_name: finance
      table_name: slv_stock_prices
      mode: APPEND
    - schema_name: finance
      table_name: slv_stock_prices_quarantine
      is_quarantine: True
      mode: APPEND
  ...
```

#### Expression

Expectations are defined by expressions that evaluate to a boolean value, either
at the row level (`ROW` `type`) or aggregate level (`AGGREGATE` `type`). Laktory
supports both SQL and Narwhals DataFrame API functions, giving you flexibility in setting
quality targets. Here are examples of valid expressions:

- `nw.col('close') < 300` (Narwhals)
- `close < 300` (SQL)
- `COUNT(*) > 50` (SQL)

#### Action

Unlike traditional monitoring solutions, Laktory uses expectations to actively
control data flow. The following actions can be taken when an expectation is not
met:

- `WARN`: Logs a warning in the pipeline output
- `FAIL`: Raises an exception before data is written, preventing any potential
  corruption
- `DROP` (`ROW`-type only): Removes records that fail the expectation,
  preserving data integrity
- `QUARANTINE` (`ROW`-type only): Directs invalid records to designated
  quarantine sinks (`is_quarantine`), allowing for easy review and further
  analysis

To accommodate minor deviations, a tolerance (absolute or relative) can be
configured. This allows a specified number of failures before triggering a
warning or failure.

### Check

??? "API Documentation"
[`laktory.models.DataQualityCheck`][laktory.models.DataQualityCheck]<br>

A data quality check evaluates each expectation at runtime for each node. It
records the number and proportion of failed rows and provides a summary status
that considers both failures and any specified tolerances.

### Quarantine

As shown in the example above, a sink with the `is_quarantine` attribute set to
`True` will receive only records that fail expectations with the `QUARANTINE`
action. This setup simplifies the process of isolating invalid data for later
review, protecting production data from contamination.

### Compatibility Matrix

Data Quality Expectations in Laktory are designed to be highly adaptable, but
not all configurations are compatible across different scenarios. The tables
below outline which combinations of expectation types, actions, and environments
are supported.

#### Type vs Action

|              | `ROW` | `AGGREGATE` |
| ------------ | ----- | ----------- |
| `WARN`       | yes   | yes         |
| `FAIL`       | yes   | yes         |
| `DROP`       | yes   | no          |
| `QUARANTINE` | yes   | no          |

#### DataFrame type vs Action

|           | `ROW` | `AGGREGATE` |
| --------- | ----- | ----------- |
| Batch     | yes   | yes         |
| Streaming | yes   | no          |

### Limitations

Specific configurations might limit the ability of check data quality expectations.

#### Databricks Declarative Pipelines Orchestrator

- `WARN` expectations appear as `ALLOW` in the Data Quality Tab.
- `QUARANTINE` expectations appear as `DROP` in the Data Quality Tab,
  though quarantine sinks remain fully supported.
- `AGGREGATE` expectations do not appear in the Data Quality Tab but can
  be accessed via logs.
- Expectations defined with DataFrame expressions (instead of SQL) are not
  displayed in the Data Quality Tab.
- `WARN` and `FAIL` actions on streaming tables are supported only for SQL
  expressions. Static tables support both SQL and DataFrame expressions.

#### Streaming DataFrames

Outside of a Declarative Pipeline (which checks expectations itself), expectations on a
streaming DataFrame are checked in the queries writing the node sinks, micro-batch by
micro-batch, with no query or checkpoint of their own:

- A failing row of a `FAIL` expectation fails the micro-batch before it is written. Earlier
  micro-batches of the same run are already written, and the next run resumes at the failed
  micro-batch.
- The sinks of a node are written one after the other, so a `FAIL` in the first sink stops the
  node before the next sinks (e.g. the quarantine sink) are written: until the failing data is
  fixed, they lag behind the first sink. Each catches up from its own checkpoint on the next
  successful run.
- The failing rows of `WARN`, `DROP` and `QUARANTINE` expectations are counted over the
  micro-batches of the run and reported (warning and `node.checks`) after each sink write,
  once per sink, including the micro-batches written before a `FAIL`. A row where the
  expectation is `NULL` fails, as with a batch DataFrame. If more micro-batches complete within
  a second than Spark keeps the progress of (`spark.sql.streaming.numRecentProgressUpdates`, 100
  by default), the counts are partial and a warning says so.
- The counts are computed each time a micro-batch is evaluated. A sink with a `custom_writer`
  that evaluates the micro-batch more than once (e.g. a `count()` before the write, or a write
  to two targets) multiplies them; `FAIL` expectations are not affected.
- Expectations are checked when data is written: for a node without sinks, in the queries of
  the downstream nodes that read it. A streaming node that isn't written (e.g. executed with
  `write_sinks=False`) is not checked.
