# Laktory TODO

---

## A2 — AI-first solution

How can we offer an AI-first solution? Agents that understand lineage and propose solutions from natural language.

## A3 — SDP Lakeflow Job dual-mode path (DROPPED)

**Decision (2026-10-24, #697): dropped.** Running the `SPARK_DECLARATIVE_PIPELINE` artifacts as a
Databricks Job task adds little: the cost-saving path on Jobs compute already exists
(`LakeflowJobOrchestrator`), and SDP in a Job loses what makes declarative pipelines worth it on
Databricks (incremental materialized view refresh, managed UC streaming tables / MVs, event log,
expectations UI, serverless) - users wanting those use LDP. Runtime support for OSS
`spark-pipelines` on Databricks was also unverified. Revisit only on user demand.

The SDP orchestrator is positioned as local / non-Databricks execution (OSS Spark 4.1+) with the
same behavior as LDP, e.g. to test a declarative pipeline locally before deploying it with
`LakeflowDeclarativePipelineOrchestrator` (makes #680 more important than A3).

## A4 — Scoped default `workspace_root` and per-environment `user_root`

**Decision (2026-10-22, #697):** `user_root` does *not* become the default. It makes deployed
paths depend on who deploys (CI service principal vs developer), needs a live SDK call and a
`DatabricksProvider` on every build, and doesn't apply to DAB.

Instead, for 0.14:

1. **Scoped default**: inside a stack, `workspace_root` defaults to
   `/.laktory/{stack_name}/{env_name}/` (`/.laktory/{stack_name}/` without env). No network
   call, deterministic, same path whoever deploys. Standalone pipelines (no stack) keep
   `/.laktory/`. Breaking (deployed paths move): CHANGELOG `### Breaking changes` + migration
   note (`workspace_root: /.laktory/` restores the old layout).
2. **Per-environment settings**: add `settings` to `EnvironmentSettings`, merged field by field
   over the stack `settings` in `Stack._apply_env_overrides` (like `variables`, not a full
   replace), so `user_root` can be enabled for `dev` only. Resource paths read the
   `settings` singleton lazily (`Notebook.path`, `Dashboard`, ...), so applying the merged env
   settings before `_resolve_user_root` is enough.
3. **`${vars.x}` -> `user_root`**: resolve variables in `settings.workspace_root` before the
   sentinel check in `_resolve_user_root` (today the check sees the raw template; unverified).

```yaml
settings:
  runtime_root: /Volumes/main/laktory/runtime/
environments:
  dev:
    settings:
      workspace_root: user_root   # /Users/{you}/.laktory/{stack}/dev/
  prod: {}                        # /.laktory/{stack}/prod/
```

**Done (2026-10-25, branch `feat/a4-scoped-workspace-root`):** all three items, in
`Stack._resolve_workspace_root` (renamed from `_resolve_user_root`). Notes:
- `LaktorySettings.workspace_root` defaults to `None` so "unset" is detectable; the scoped
  default is skipped when `LAKTORY_WORKSPACE_ROOT` is set in the environment.
- Env settings are `EnvironmentLaktorySettings` (`_push_to_singleton = False`): not pushed onto
  the singleton at stack construction, only once merged for the selected env.
- Fixed on the way: `get_env()` mutated the stack (`get_env(None)` returned `self`; env
  `variables`/`settings` merged in place into the shallow copy's shared objects), so building
  several envs in one process leaked the first one into the next.
- Still open (pre-existing): env `resources` are merged in place into the stack's
  `StackResources` dicts, so they leak across envs built in one process; env-level `providers`
  aren't routed to typed providers (`EnvironmentSettings.resources: Any`). A deep copy breaks
  pipeline/orchestrator `_parent` links.
- Workspace file resource names include the root (`workspace-file-laktory-{stack}-{env}-...`),
  so files are recreated, not moved, on upgrade.

## A5 — `${current_user.short_name}` (DONE)

**Done (2026-10-26):** shipped as `${current_user.short_name}` with the Declarative Automation Bundles algorithm (`GetShortUserName` in `databricks/cli` `libs/iamutil/user.go`: part before `@`, lowercase, non letter/digit -> `_`, collapse and trim `_`, service principal -> display name when set), not Terraform's `alphanumeric` (ASCII only, no collapse/trim, service principal -> application id). Chosen for parity with bundles, which Laktory users are more likely to use alongside a stack, and for cleaner names. `CurrentUser.short_name` in `laktory/_current_user.py`; `display_name` comes from the same `current_user.me()` call.


`${current_user.user_name}` shipped in #633 (`laktory/_current_user.py`, wired into `Stack._resolve_user_root`, documented in `docs/concepts/variables.md#current-user`). Not yet added: a "short name" form. The Databricks SDK's `User` object (`databricks.sdk.service.iam.User`) has no `short_name`/`alphanumeric` field — verified fields are `active, display_name, emails, entitlements, external_id, groups, id, name, roles, schemas, user_name`. Terraform's `databricks_current_user.alphanumeric` attribute is computed by the provider itself (Go code), not returned by the raw API. Before implementing, either (a) check the Databricks Terraform provider's source/docs to replicate that exact sanitization so it matches `${resources.x.alphanumeric}` if both appear in the same stack, or (b) derive Laktory's own convention (e.g. the part of `user_name` before `@`) and document it explicitly as not a claim of parity with Terraform's `alphanumeric`.

## A7 — Discriminated unions for sinks, sources and nodes (DONE)

**Done (2026-10-27):** `tagged_union(members, infer, kind)` in `laktory/typing.py` builds
`Annotated[Union[Annotated[X, Tag("X")], ..., Annotated[VariableType, Tag("VariableType")]],
Discriminator(fn)]` with a custom `invalid_<kind>_type` error listing the valid `type` values. Used by
`DataSinksUnion`, `DataSourcesUnion`, `DataFrameTransformerNode` (`dataframetransformer.py`) and
`PipelineOrchestrator` (`pipeline.py`, `type` required: no inference, `nullable=True`).
`_inject_variable_types` skips tagged unions (and tagged list / dict items). Removed the ad-hoc `_validate_sink_types`
/ `_validate_sources_types` field validators of `PipelineNode` (#559, explicit `type` only). MCP
`_nice_type` / `_inner_model` unwrap `Annotated`; mkdocs `griffe_fieldz` uses `strip_annotated: True`.
Parse pass (HEAD vs branch, `tests/`, `docs/`, quickstarts): 105 sources / sinks / nodes /
orchestrators select the same class. Tests: `tests/pipeline/node/test_discrimination.py`.
Not done: `type` in every reference example (class docstrings construct the classes directly; documented
in `docs/concepts/sourcessinks.md` instead).

**Follow-up (done 2026-10-27): generic `VariableType` wrapper.** `_inject_variable_types` now produces
`Annotated[Union[T, VariableType], VARIABLE_OR]` (`variable_or()` in `laktory/typing.py`, also on list
items and dict keys / values). The `_VariableOr` marker builds a wrap validator: a `${...}` string is kept
as-is, anything else is validated against `T` only; a wrap serializer passes placeholders through; the
JSON schema keeps `anyOf: [T, VariableType]` (`json_schema_input_schema`). Pydantic moves the marker to
`FieldInfo.metadata`, so `model_fields[x].annotation` keeps the `Union[T, VariableType]` shape (list / dict
items show `variable_or(T)`). Placeholders first (not "T first") matches smart mode: e.g.
`DataFrameMethod.func_kwargs: {x: "${vars.y}"}` stays a raw string. Probe of every injected field of
every model with `${vars.x}` / `${{ ... }}`: 14,156 checks, 0 differences vs the plain union. Result: a
typo'd sink field in a stack is 1 error at `resources.pipelines.p.nodes.0.sinks.0.UnityCatalogDataSink.modee`
(was 6, with `function-after[...]` paths). Perf (workflows quickstart stack): validation ~30% faster
(no multi-member trials), `model_dump` 0.8 -> 1.2 ms, import unchanged. `tagged_list()` removed.

A validation error in a sink is buried among the errors of every union member (one per sink type
plus the `${...}` variable placeholder string), with unrelated errors first and very long error
paths. Measured 2026-10-22: `mode: OVERWRITE` + `shared: true` -> 11 errors, a typo'd sink field
-> 13 errors, a bad `PipelineNodeDataSource` field -> 24 errors.

**Prototype (scratch, 2026-10-22):** `Annotated[Union[Annotated[X, Tag("X")], ...,
Annotated[VariableType, Tag("var")]], Discriminator(fn)]` reduces each case to **1 error** with a
short path (`sinks.0.UnityCatalogDataSink.modee`). Unknown `type` gives a single
`union_tag_invalid` listing the valid tags.

**Design:**
- Tag function: `str` -> variable; model instance -> its class (`isinstance`, so subclasses
  work); dict with an explicit `type` (and not a `${...}` placeholder) -> that type; otherwise
  infer from keys:
  - sinks: `pipeline_view_name` -> view, `path` -> file, else -> Unity Catalog table
  - sources: `node_name` -> node, `custom_reader` -> custom, `df` / `data` -> dataframe,
    `path` -> file, else -> Unity Catalog table
  - transformer nodes: `expr` -> `DataFrameExpr`, else `DataFrameMethod`
  - `Pipeline.orchestrator`: `type` (all orchestrators have a `type` literal; the commented-out
    `discriminator="type"` in `pipeline.py` failed because `type` gets `| VariableType`)
- `_inject_variable_types` (`laktory/models/basemodel.py`) must not wrap an already
  discriminated union in `| VariableType` (it would bring back a second error): the tagged union
  carries `VariableType` as its own member.
- Keys inference mirrors each class's required fields, so every config valid today selects the
  same class: **not breaking for valid configs**. What changes: error messages, and the shape of
  `DataSinksUnion` / `DataSourcesUnion` for Python users introspecting them. Not a 1.0 blocker,
  but ship in 0.14 with a parse pass over all YAML in `tests/`, `docs/` and quickstart stacks,
  variables / `inject_vars` re-validation, and the MCP / docs rendering of the annotations.

**Design choice (2026-10-22):** keep a single, ordered, mixed list (order matters: the first
source is the transformer's `{df}`), with key inference for today's kinds. Rejected:
per-kind lists (`file_data_sources`, ...) - loses ordering / primary source, mixed kinds are
the norm, two new node fields per kind. An explicit kind (required `type` or a wrapper key like
`- table: {...}`) would be the from-scratch choice (clean errors, precise JSON schema for IDEs and
agents) but breaks every config for little gain over A7. Rules:
- `type` accepted on every source / sink, shown in reference examples.
- **New source / sink kinds must declare `type`**; inference stays frozen to today's kinds
  (a Lakebase / Postgres / JDBC kind would share `table_name` and be misread as Unity Catalog).
- Making `type` required stays possible as a deprecated-then-removed change for a 2.0.

## A8 — Remove the legacy `full_refresh` argument

`full_refresh` was replaced by `refresh` in 0.13.0 (2026-09-28). It is still accepted, only to fail
with a guided error when `True` (warning when `False`), via `check_legacy_full_refresh`
(`laktory/models/pipeline/_execute.py`).

**Decision (2026-10-22, #697): remove everything in 0.15:**
- `full_refresh` argument of `Pipeline.execute()` and `PipelineNode.execute()` (-> `TypeError`)
- `--full_refresh` argument of the `_execute` job script
- Airflow orchestrator `conf["full_refresh"]` / `params["full_refresh"]` check
- `check_legacy_full_refresh` itself, and `full_refresh` from `RESERVED_PARAMETER_NAMES`
  (`laktory/models/pipeline/pipeline.py`)
- `SparkDeclarativePipelineOrchestrator.execute(full_refresh=...)` renamed to `refresh`
  (Laktory naming everywhere)
- `laktory/AGENTS.md` and docs mentions

Out of scope: `DatabricksPipelineRunner.run(full_refresh=...)` (dispatcher, maps to the Databricks
`start_update` API) and generated `job_base.py` fields (Terraform provider).

Known consequence, accepted: the job script uses `parse_known_args()` and Airflow ignores unknown
`conf` keys, so a job / trigger still passing `full_refresh=true` after the removal runs
**incrementally without error**. CHANGELOG `### Breaking changes` entry must say so explicitly:
redeploy jobs deployed before 0.13.0 and update triggers / Airflow `conf` passing `full_refresh`.

## A9 — `purge()` -> `reset()` naming (done)

Done 2026-12-09 (`feat/a9-reset`): `reset(mode=None)` on sinks, nodes and pipelines,
`reset_target`, private helpers renamed; `purge()` / `purge_target` deprecated aliases
(`warn_deprecated`), to remove in 0.15.0.

Since 0.13.0 the docs and run parameters say "reset" (`refresh="RESET"`, `reset_mode`), but the
methods are still `purge`.

**Decision (2026-10-22, #697):**
- **0.14**: rename to `reset(mode=None)` with the same signature on `BaseDataSink` (and the file /
  table / pipeline view overrides), `PipelineNode` and `Pipeline` (drops the unused `spark`
  argument of `Pipeline.purge(spark=None)`, adds `mode`). `purge()` kept as a deprecated alias
  (first user of the W3 `warn_deprecated` helper) calling `reset()`.
- Rename the `purge_target` property to `reset_target` (public in practice; deprecated alias
  property too), and the private helpers (`_get_purge_mode`, `_purge_checkpoint`,
  `_purge_shared_data`, `_purge_other_writers_checkpoints`, `purge_checkpoint()`) without alias.
- **0.15**: remove the `purge()` / `purge_target` aliases, so 1.0 starts clean.
- Keep public `reset()` (not only `execute(refresh="RESET")`): resetting a single sink outside a
  run is useful and `pl.reset()` is discoverable.
- ~26 `.purge(` call sites in `laktory/`, `docs/`, `tests/`.

## A10 — Streaming readers of shared sinks: automatic handling

A writer's full refresh deletes rows from a shared table, failing its streaming readers
(`DELTA_SOURCE_IGNORE_DELETE`). 0.13.0 documents the choice (`docs/concepts/sharedsinks.md`,
"Streaming Readers"): full refresh of the reader, or `skipChangeCommits` on a `node_name` reader
(immune to other writers' refreshes, duplicates after its own writer's refresh). Verified locally
(Spark, delta-spark 4.2).

Candidate improvement: set `skipChangeCommits` automatically on `node_name` stream reads of a
shared sink, and cascade a full refresh of a writer to its downstream streaming readers in the same
run (`refresh=FULL` on `feed_a` also resets the checkpoints / sinks of `gld_feed_a`). Needs a
design for job task selections (the reader may not be part of the run).

## A11 — `REPLACE` reset mode (default for Delta tables)

`reset_mode` supports `DROP` (default) and `TRUNCATE`. `DROP` on a Unity Catalog table creates a
new table object: grants / tags set outside Laktory, comments, history and the **table identity**
are lost, breaking what references it by id (Lakebase synced tables #710, data profiling
monitors, Delta Sharing, downstream streaming readers). Databricks recommends
`CREATE OR REPLACE TABLE`.

**Decision (2026-10-24, #697): add `reset_mode: REPLACE` and make it the default for Delta table
sinks (Unity Catalog and Hive) in 0.14.** Other sinks keep `DROP`. 0.14 rather than 0.15 because
0.15 is the no-new-breaking rehearsal release.

Design:
- On reset, `CREATE OR REPLACE TABLE <t> (<schema of the DataFrame to write>)` (empty, new
  schema), then write normally. Same path for batch and streaming (schema known before the first
  micro-batch).
- `refresh=RESET` (no write): replace with the table's current schema (identity-preserving
  truncate).
- Delta tables only (native support); not file sinks, not declarative orchestrators.
- Shared sinks unchanged (they delete their writer's rows).
- Document: old files are kept until `VACUUM` (unlike `DROP`).
- CHANGELOG `### Breaking changes`: full refresh of Delta tables now keeps the table;
  `reset_mode: DROP` restores the former behavior.

**Release gate:** e2e on Databricks (`e2e-test` skill): grants, tags, a `PostgresSyncedTable` and a
streaming reader survive a full refresh; schema change on full refresh works; local Spark +
delta-spark tests.

**Status (2026-12-12): implemented on `feat/a11-replace-reset`, e2e run
(`scratch/e2e/a11-replace/`).** UC table id, grants, tags, properties (incl. CDF), comment and
history survive a REPLACE full refresh / reset; schema changes work. Fixed during the e2e:
Delta-managed properties (`delta.rowTracking.*`) must not be copied. **Gate not met as written:
any `CREATE OR REPLACE` (Databricks too) gives the Delta table a new id**, so streaming consumers
(downstream nodes, TRIGGERED / CONTINUOUS synced tables) still need a full refresh, as with DROP.
TRUNCATE keeps the Delta id: a TRIGGERED synced table followed it, deletes included.

**Decision (2026-12-23): keep REPLACE as the default for Delta tables despite the gate.** It is
never worse than DROP (streaming consumers need a full refresh with both) and keeps the UC
object. Documented: streaming consumers need a full refresh; `reset_mode: TRUNCATE` for
stable-schema tables feeding streams / synced tables. Gate amended accordingly.

**Design change (2026-12-27, fourth review of #732):** the reset first replaced the table with its
current schema, then the write replaced it again if the data schema differed, guarded by state
checks (empty table, `DESCRIBE HISTORY`). Each review found a gap in those guards (pre-created
tables, shared writers, `TRUNCATE` overrides, external `CREATE OR REPLACE`). Back to the original
design: on a full refresh, `PipelineNode.execute()` resets the sinks after the transformer and
expectations, with the data (`sink.reset(df=...)`), so the table is replaced once with the data
schema (Spark analysis only, no compute). Bonus: a node failing before its write keeps its table.

**Pending reset (2026-12-27, after the fifth review of #732):** a RESET run (or `reset()`) has
no data, so `RESET` then a run differed from `FULL` (a schema change failed, unlike `DROP` in
0.13). The REPLACE reset without data now sets the table property `laktory.reset.pending`; the
next `create()` (called by the node before every write) replaces the table with the data schema
and drops the marker (excluded from copied properties). Explicit marker, not inferred from
history: a pre-created table, an outside `CREATE OR REPLACE` or a `TRUNCATE` never carry it. If
the table holds rows when the marker is found, it is kept and the marker removed. Shared tables
are not marked (their schema is the union of the writers' columns), which also avoids writers
racing on the marker. Sixth review: the next write only removes the marker when the data has the
same columns and types (`_same_columns`, keeps the Delta id for consumers refreshed after the
reset), and a `TRUNCATE` reset removes it.

**Naming (2026-12-27):** the `refresh` value `RESET` is renamed `RESET_ONLY` (breaking in 0.14.0:
`RESET` fails with a message naming `RESET_ONLY`, `normalize_refresh()` in `pipeline/_execute.py`): `refresh` values name runs
(`INCREMENTAL`, `FULL`, `RESET_ONLY` = first half of `FULL`), "reset" names what happens to a
sink (`reset()`, `reset_mode`), as Databricks (`full_refresh`, `pipelines.reset.allowed`).
`reset_mode` and the `REPLACE` / `TRUNCATE` / `DROP` values (SQL statements) are kept.

**Views (2026-12-23): `REPLACE` also supported and default for views.** Probed on UC:
`CREATE OR REPLACE VIEW` keeps the table id, grants, tags and comment but drops properties;
`ALTER VIEW ... AS` keeps all of them (schema change included), while `DROP` loses everything.
REPLACE on a view skips the drop; an existing view is written with `ALTER VIEW ... AS`.

## A12 — Default resource name prefix: strict match (DROPPED)

**Decision (2026-10-23, #697): dropped.** The strict `{resource_type_id}-` prefix check would
rename very common default names (`dev_catalog` -> `catalog-dev_catalog`, schema `raw_schema` ->
`schema-dev-raw_schema`, `job_ingest` -> `job-job_ingest`, `/notebooks/` files): destroy /
recreate of catalogs, schemas and volumes plus broken `${resources.<old>}` references, for a
cosmetic gain. Any rule change (even a token-based match) changes state addresses.

Instead: document the current rule exactly (substring match in
`BaseResource._resource_safe_key_has_type_id`; `File` uses the strict check since 0.13.1, kept as
is) in the 1.0 stability page - the default name is the state address, so it is part of the
contract. Escape hatch: `resource_options.name`.

## A13 — `runtime_root`: guided error without DBFS, single default

`runtime_root` is the root of Spark structured-streaming checkpoints (sinks; node expectations
before 0.14).
DBFS is still supported on serverless but **not on new workspaces**, and the configuration can't
tell a legacy workspace from a new one: no build-time failure.

**Decision (2026-10-24, #697):**
1. **Run-time guided error (additive, any release)**: catch `[DBFS_DISABLED]` on checkpoint
   writes and re-raise with "this workspace has no DBFS: set `settings.runtime_root` to a Unity
   Catalog Volume, e.g. `/Volumes/<catalog>/<schema>/<volume>/laktory/`".
2. **Single default (breaking, 0.14)** - bug [#716](https://github.com/okube-ai/laktory/issues/716):
   the default checkpoint root depends on whether the stack has a `settings:` block
   (`/.laktory/` without, `/laktory/` with, verified). Align on the documented `/laktory/`: stack
   `settings.runtime_root` defaults to `None`, `Pipeline.root_path` substitutes `/laktory/` for
   Databricks orchestrators, SDP (local) keeps `./.laktory/`. Upgrade note: set `runtime_root`
   explicitly to keep existing checkpoints.
   **Done (#716): aligned on `/.laktory/` instead** - the default since v0.10.0 for stacks without
   a `settings:` block (all quickstarts, DAB), consistent with `workspace_root` and `./.laktory/`.
   Only stacks with a `settings:` block not setting `runtime_root` move (from `/laktory/`).
3. **Follow-up - scope checkpoints by stack / env (decide with A4, 0.14)**: the root is
   `{runtime_root}/pipelines/{pipeline}/`, so dev and prod of a stack sharing a workspace with
   the same pipeline name share streaming checkpoints. Scoping like A4
   (`/.laktory/{stack}/{env}/pipelines/{pipeline}/`) fixes it, but moving checkpoints restarts
   every stream (unlike A4's deployed files): if done, a single checkpoint move for everyone.
   **Decided 2026-12-06: no move.** Sink checkpoints were already keyed on their target
   (`sink-{hash of the table / path}`), so dev and prd only shared one when writing the same
   table (broken anyway). The only real collision was the expectations checkpoint
   (`checkpoints/expectations`, no hash): environments, stacks or developers running a pipeline
   of the same name shared it, and with `availableNow` each skipped the batches another had
   already checked (expectations silently not checked). Keying it on the node sinks was tried
   (#725, closed): fragile (nodes without sinks keyed on upstream nodes, any sink change resets
   it). Instead, 0.14 removes it: streaming WARN / FAIL expectations (ROW, zero tolerance only)
   are checked inside the sink queries (`observe()` metrics, `raise_error` filter), with no
   separate query or checkpoint. Serverless spike passed 2026-12-06 (`scratch/e2e/spk/`); plan
   in `plan_streaming_expectations.md`.
   Moving the whole root (`/.laktory/{stack}/{env}/pipelines/...`) is not worth restarting every
   streaming sink (duplicates in append mode), and is breaking after 1.0. Instead:
   - scoping stays opt-in: `environments.<env>.settings.runtime_root` (documented in
     `laktorysettings.md`; to show in the A14 quickstarts);
   - rule for new runtime state under the pipeline root (metrics, logs, snapshots, ...): key it on
     its target, or put it under a stack/env-scoped sub-root from the start. Existing checkpoint
     paths don't move;
   - reconsider (before 1.0 only) if that rule turns out not to be enough.

## A14 — Quickstarts on a Unity Catalog Volume

Quickstarts must run as-is on any workspace, but the `workflows` quickstart depends on DBFS for its
data (`DbfsFile` upload, sources `dbfs:/laktory/data/stock_prices/` in `pl-stocks-job.yaml` /
`pl-stocks-ldp.yaml`), so it fails on new (DBFS-less) workspaces regardless of `runtime_root`.

**Decision (2026-10-24, #697):** quickstarts declare their own `Volume` under `${vars.catalog}`
(not a hard-coded `main`: new workspaces have a catalog named after the workspace), upload data
there and point `runtime_root` at it. Works on legacy and new Unity Catalog workspaces (non-UC
workspaces not covered, accepted). Not a 1.0 blocker, but an adoption one: verify each quickstart
e2e on a new workspace.

## A15 — `path` computed fields mutate `dirpath` during serialization (DONE)

Found 2026-10-28 while verifying the A7 `get_env` leak fix. The `path` computed field of
`Notebook`, `WorkspaceFile`, `DbfsFile` and `PythonPackage` normalizes `dirpath` by assigning
back to the model (`None` -> `""`, backslashes -> `/`, leading `/` stripped). Every
`model_dump()` therefore mutates the model: dumping one environment changes a model shared with
another one (e.g. the base stack and an environment that doesn't override it), so a dump made
before and after another dump can differ (`dirpath: null` vs `dirpath: ""`).

Harmless for builds today (the computed `path` is the same either way), but a serialization side
effect on shared models, and it made equivalence checks look like mismatches.

**Done (2026-10-28):** `path` normalizes into a local variable and leaves `dirpath` as declared
(no validator, so the user's value round-trips). Tests `test_*_dump_does_not_mutate` in
`tests/resources/test_{notebook,workspacefile,dbfsfile,pythonpackage}.py` check that two dumps
match and `dirpath` is unchanged; they fail on the previous code.

## A16 — `CLIController` default `stack_filepath` is dead code

Found 2026-11-14 in the final A7 branch review. `CLIController.model_post_init` opens
`self.stack_filepath` to scan the stack environments before the later
`if self.stack_filepath is None: self.stack_filepath = "./stack.yaml"` default is applied, so a
controller created without `stack_filepath` fails with `TypeError: expected str, bytes or
os.PathLike object, not NoneType` instead of reading `./stack.yaml`.

Predates A7 and not reachable from the CLI today (every command passes its `--filepath` option,
which defaults to `./stack.yaml`), only from Python code building a `CLIController` directly. Fix: apply
the default first (or as the field default) and add a test.

## A17 — `${...}` placeholder fields: serialization overhead

Found 2026-11-14 in the final A7 branch review. `variable_or()` fields (`_VariableOr`, almost every
field of every model) validate and serialize through a Python wrap function
(`_passthrough_placeholder`) instead of a Rust-only `Union[T, VariableType]`. Validation got faster
(shorter errors, no `VariableType` member tried on failure: 50 pipelines 0.07s -> 0.04s), but
`model_dump()` got slower: 5 dumps of 50 pipelines + 100 jobs 0.51s -> 0.85s (~70ms more per dump
of that stack). The wrap serializer exists so that a `${...}` string in a non-string field (e.g.
`int`) doesn't trigger Pydantic serializer warnings.

Options: a serializer that stays in Rust (e.g. a union serialization schema of `T` and `str`),
or a wrap serializer only on fields whose type isn't already a string. Measure on a real stack
(`to_terraform`, `validate_parameters` and job config dumps) before choosing; not a 1.0 blocker.

## A18 — CLI: format stack validation errors raised during variable injection

Found 2026-11-14 in the final A7 branch review. `CLIController.stack_errors()` formats validation
errors of the stack file and of environment overrides (locations under `environments`), and
re-raises any other `ValidationError` with its traceback (narrowed on purpose in the A7 review).
Errors that only surface when variables are injected also come from stack content, e.g.
`sinks: [${vars.sink}]` where `vars.sink` resolves to a sink with a typo (`modee`): they are raised
from `inject_vars()` with a location relative to the injected model (`sinks.0.UnityCatalogDataSink.modee`),
so the user gets a raw traceback.

Fix: catch `ValidationError` around the CLI `inject_vars()` call and report it as an invalid stack,
ideally with the location prefixed by the model path in the stack (e.g.
`resources.pipelines.my-pipeline.nodes.0.sinks.0...`), which `inject_vars()` doesn't track today.

## A19 — Resolve, then validate (variable injection redesign)

Decided 2026-11-14, after the A7 PR (#721): about 20 bugs in 2026-08 to 2026-11 came from
validating the models before resolving variables and then mutating them (`get_env()` overrides,
`inject_vars()`). Proposal: merge environment overrides and resolve variables on the raw
data, then validate once. Removes the placeholder-tolerant code, the post-injection rebuilds, the
environment copy machinery and the injection cache, and addresses A17 and A18.

Full plan, decisions to make and phases: `.claude/docs/plan_resolve_then_validate.md`. Phase 0
(comparison test `tests/test_resolve_then_validate.py`: current path vs a dict-level reference,
plus parent links and shared-stack leaks) passes on `main` and fails 18/35 on `main` before #721.
Phase 1 (2026-12-04): 169 cases (4 stack files, 16 inline stacks, CLI `--var`, model dumps and
`to_terraform()` output + build files); 160 pass, 3 bugs of today's path found (A20, A21), kept
as `xfail`. A21 fixed on the same branch; A20 stays `xfail` (unity-catalog quickstart).

**Release (decided 2026-12-06): 0.15.** Not in 0.14, which ships today's injection with the
#721 / #723 / #724 fixes (comparison test and live e2e pass, 2026-12-05). Phases 2-3 land in 0.15
as its breaking change; the no-new-breaking rehearsal moves to 0.16, then 1.0 (`plan_v1.md`, W2b).

## A20 — `core_resources` mutates the models it reads

Found 2026-12-04 by the A19 comparison test (Phase 1). Reading `core_resources` writes into the
model instead of only deriving from it:

- `Group`, `User` (and `ServicePrincipal` to check) `additional_core_resources` set
  `principal_id` on their `workspace_permission_assignments` items, so a stack dump differs
  depending on whether its core resources were read (unity-catalog quickstart).
- `BaseResource.core_resources` appends the parent to each child's `resource_options.depends_on`
  in place. If the parent's `resource_name` changes after a first read (a name resolved later), the
  stale entry is resolved too and the new one appended: `depends_on` lists the job twice (see A21
  for the trigger).

Why not fixed now: not variable injection itself, same class as A15; Terraform output is otherwise
correct. Fix: build copies (`model_copy(update=...)`) in `additional_core_resources` and compute
the dependencies on a copy of `resource_options` (or dedupe), so reading never changes the model.

## A21 — `${{ pipeline.name }}` evaluated before the pipeline name is resolved (done)

Fixed 2026-12-04 on `test/injection-oracle`: `BaseModel.inject_vars()` fetches the expression
objects from the copy it injects (they pointed to the original, never injected, model), and
injects the fields in a fixed order (simple values, then models / dicts / lists, each in
declaration order), and resolves the variables of all simple fields before their expressions
(fields declared before `name`, found in the #723 reviews). A field that is itself an expression
is only seen resolved by its children and the fields declared after it (documented in
`variables.md`). Regression tests: `test_pipeline_name_variable_in_expression`,
`test_node_name_variable_in_expression`. The comparison
test cases pass for every `PYTHONHASHSEED` tried (0-9). Original report below.

Found 2026-12-04 by the A19 comparison test (Phase 1), also on `main` before #721 (not a
regression). With `name: pl-${vars.env}`, a node sink `table_name: x_${{ pipeline.name }}` is
injected as `x_pl-${vars.env}`: the expression reads the pipeline name before its own variables
are resolved, and the result isn't resolved again, so a literal `${vars.env}` is deployed. An
orchestrator `name: job-${{ pipeline.name }}` ends up right only because the orchestrator is
rebuilt after injection, which triggers the duplicate `depends_on` of A20. The docs use both
patterns (`docs/concepts/variables.md`).

Nondeterministic: `BaseModel.inject_vars()` iterates `list(self.model_fields_set)`, a set, so
whether `name` is injected before `nodes` depends on the process hash seed (`PYTHONHASHSEED`
1, 4, 7, 8 give the right result on the test stack, 0, 2, 3, 5, 6, 9 the wrong one). The same
stack can deploy a correct table name on one run and a broken one on the next. Any other
dependency between fields of one model during injection has the same issue.

Fix (0.14.x): iterate the fields in a fixed order (declaration order) so the result is at least
deterministic, and resolve model-context expressions after the `${vars.x}` pass (or resolve
the string again until stable); in the A19 design they run in a residual pass on validated
models.

## A22 — CI: Spark 3 test job can't resolve its Maven packages (done)

Fixed 2026-12-05 on `test/injection-oracle` (PR #723). Not a version issue: the next run passed
with the same `pyspark-3.5.10` / `delta-spark-3.3.3`, and both artifacts are on Maven Central. Every
resolver returned "not found" for both artifacts at once, including `delta-spark_2.12:3.3.3`, which
resolved on `main` before: a transient Maven Central failure. `test.yml` now caches the Spark
packages (`~/.ivy2`, `~/.ivy2.5.2` for Spark 4), keyed on the installed `pyspark` and
`delta-spark` versions (they resolve from version ranges), so runs no longer download them each
time.
Original report below.

Found 2026-12-05 in the PR #723 review (pre-existing, unrelated to the diff). The
`tests (3.12, 3)` job fails at collection: Maven can't resolve `spark-avro_2.12:3.5.10` and
`delta-spark_2.12:3.3.3`, the artifacts derived from the installed pyspark version. Every PR
and `main` hit it on their next run.

Why not fixed now: CI configuration, outside PR #723's scope. Fix: cap pyspark below 3.5.10 for
the Spark 3 job, or map the pyspark version to artifacts that exist (delta-spark / spark-avro
releases lag pyspark patch releases).

## A23 — Shared-writer warning on sink targets that still hold placeholders

Found 2026-12-05 in the PR #723 review (pre-existing). The shared sink check runs at stack
validation, on sink targets that still contain `${...}` / `${{ }}` placeholders: 50 pipelines
writing `t_${{ pipeline.name }}` are flagged as one target written by 50 pipelines, while the
resolved names all differ.

Why not fixed now: same class as A19 (state computed at validation from placeholders); the
redesign removes it. Fix until then: skip targets that contain placeholders, or run the check on
the injected stack (`build()` / `to_terraform()`).

## A24 — Streaming expectation counts with sinks evaluating the micro-batch more than once

Found 2026-12-07 by the review of #727. Streaming expectation counts are `observe()` metrics,
accumulated each time the micro-batch plan is computed. A `custom_writer` running more than one
action on the batch (e.g. a `count()` then a write) multiplies them (2 / 6 instead of 1 / 3);
`FAIL` is not affected. Plain sinks and the OSS Delta `MERGE` sink give exact counts; Databricks
`MERGE` may scan the source twice (not checked).

Why not fixed now: the fix, `persist()` / `unpersist()` of the batch in the Laktory
`foreachBatch` wrappers, costs a micro-batch in memory, and caching is likely not supported on
serverless (to verify). Documented on `custom_writer` and in `dataquality.md`.

Suggested next step: check the counts of a `MERGE` sink in a live e2e on serverless. If doubled,
divide by the number of evaluations or count in the writer wrapper instead (e.g. aggregate the
batch flags once in `foreachBatch`).


## A25 — `CAST` in a NARWHALS `sql_expr` crashes

Found 2026-12-08 by the review of #728 (pre-existing on main). `SQLParser.map_sql_type`
(`laktory/sqlparser.py`) maps `TEXT` to `engine.Utf8`, which Narwhals doesn't have, so the types
map raises `AttributeError: module 'narwhals' has no attribute 'Utf8'` for any `CAST` (source
`filter` / `selects`, NARWHALS column expressions), whatever the target type. Unknown types also
map to `None` instead of an error. The `CAST` cases of `tests/test_sqlparser.py` are commented
out, which is why CI never caught it.

Why not fixed now: unrelated to the dependency baseline of #728.

Suggested fix: `engine.String`, an explicit error for unsupported types (or map `INTEGER`,
`DOUBLE`, `STRING`, ... too), and re-enable the `CAST` tests.

## A26 — `reset_mode: ${vars.x}` rejected at validation (done)

Fixed 2026-12-28: `BaseDataSink.validate_reset_mode` skips a `${...}` placeholder; injection
assigns the resolved value, which runs the validator again (an unsupported or unknown resolved
mode is still rejected). Regression test: `test_reset_mode_variable` (standalone sink and the
documented pipeline `reset_mode: ${vars.reset_mode}`). Original report below.

Found 2026-12-23 by the second review of #732 (pre-existing on main, with `TRUNCATE`).
`BaseDataSink.validate_reset_mode` compares the raw value with the supported modes before
variables are injected, so the documented `reset_mode: ${vars.reset_mode}` (`refresh.md`,
`AGENTS.md`) fails with "`reset_mode` '${vars.rm}' is not supported by table ...".

Why not fixed now: pre-existing, unrelated to the `REPLACE` mode of #732.

Suggested fix: skip `validate_reset_mode` while the value is a `${...}` placeholder (it is
validated again after injection), with a test of a sink using `reset_mode: ${vars.x}`.
