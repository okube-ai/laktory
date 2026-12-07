# Streaming expectations in the sink queries (A13 #3, 0.14)

Status: decided 2026-12-06, serverless spike passed the same day (`scratch/e2e/spk/`). Replaces
#725 (closed), which keyed the expectations checkpoint on the node sinks.

## Problem

For a streaming node outside Lakeflow (LDP checks its own expectations), `check_expectations()`
starts a second streaming query on the stage DataFrame. It writes nothing and only runs WARN /
FAIL checks in a `foreachBatch`, with its own checkpoint (`{node root}/checkpoints/expectations`).
Then each sink reads the source again with its own checkpoint. Consequences:

- **Collision**: the path has no hash, so environments, stacks or developers running a pipeline
  of the same name in a workspace share it; with `availableNow` each skips the batches another
  already checked (expectations silently not checked). Every way of naming it is a workaround.
- **Drift**: the checks and the writes progress separately. A batch checked but not written
  (sink failure) isn't checked again.
- **Cost**: one extra read of the source per run.
- **Upkeep**: purge, the "checkpoint not specified" warning, orphaned folders on layout changes.

## Design

Streaming expectations are already restricted to ROW type with zero tolerance
(`validate_expectations`, `Expectation.is_streaming_compatible`), so every one is a per-row
condition that can be evaluated in the sink queries' own plan:

| Action | Streaming implementation |
|---|---|
| DROP / QUARANTINE | Unchanged: `keep_filter` / `quarantine_filter` |
| FAIL | `filter(when(~cond, raise_error(msg)).otherwise(True))` on the stage DataFrame: the micro-batch fails before commit, the rerun resumes at it. A filter, not a column, so it can't be pruned |
| WARN (and DROP / QUARANTINE counts) | `observe("laktory_expectations_{node}", count(*), count_if(~cond) per expectation)` on the stage DataFrame, read from the sink queries' progress (`observedMetrics`) and logged per sink and run |

No separate query, no expectations checkpoint. Lakeflow's own model (expect_or_fail aborts,
warn is a metric), so jobs and LDP behave the same.

Implementation:

- `PipelineNode.check_expectations()`: streaming branch builds the observe + FAIL filter on
  `_stage_df` instead of starting a query. Batch path unchanged (eager `run_check`).
- Sinks: one helper used by the 4 places that start a streaming query (`basedatasink`,
  `tabledatasink`, `filedatasink`, `mergecdcoptions`): waits for the query while collecting
  `lastProgress` by `batchId` (`recentProgress` keeps only the last 100 batches), stores the
  progress list on the sink.
- After each sink write, the node reads `observedMetrics` and, per `laktory_expectations_*`
  name, builds a `DataQualityCheck` (summed over batches) for each expectation and warns as in
  `raise_or_warn`. A node without sinks read downstream: its metrics come in the downstream
  query (spike check B), attributed by name to that node.
- FAIL: the `StreamingQueryException` carries `[USER_RAISED_EXCEPTION] Expectation '<name>' for
  node '<node>' FAILED ...`; re-raise as `DataQualityCheckFailedError` when it matches.
- `expectations_checkpoint_path`: deprecated, accepted and ignored with a warning in 0.14,
  removed in 0.15. Purge no longer touches it. The "checkpoint not specified" warning goes.

## Behaviour changes (CHANGELOG, Breaking)

- FAIL with several micro-batches: batches before the failing one are written (before, all
  checks ran first, so a failure wrote nothing). Same as Lakeflow.
- WARN is reported after each sink write, once per sink query, summed over the run's batches
  (before: before the writes, per batch).
- Checks run when data flows to a sink: a streaming node run with `write_sinks=False`, or
  without sinks and not read downstream, no longer checks.
- `checkpoints/expectations` folders under the runtime root are no longer used and can be
  deleted.

## Tests

- Local Spark streaming: WARN counts with 2 sinks and multiple batches, FAIL aborts and the
  rerun resumes, node without sinks read downstream, quarantine sink, `foreachBatch` (merge)
  sink; deprecation warning on `expectations_checkpoint_path`.
- Live e2e before release: a `LAKEFLOW_JOB` pipeline on serverless with WARN and FAIL
  expectations on a streaming node.
