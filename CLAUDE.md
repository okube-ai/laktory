# Laktory

## Project Overview

Laktory is a DataOps and ETL framework for building lakehouses on Databricks. It combines:
- **Data pipeline definitions** as code (transformations, sources, sinks)
- **Infrastructure-as-Code** for Databricks resources (Unity Catalog, compute, access grants)
- **Multi-backend dataframe support** via Narwhals (Spark and Polars)
- **Multiple orchestrator support** (local, Databricks Jobs/Declarative Pipelines, Apache Airflow)

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Language | Python 3.11+ |
| Data modeling | Pydantic v2 |
| DataFrame abstraction | Narwhals |
| DataFrame backends | Apache Spark (PySpark), Polars |
| SQL parsing | SQLGlot |
| IaC backends | Pulumi, Terraform |
| CLI | Typer |
| DAG management | NetworkX |

## Key Directories

| Path | Purpose |
|------|---------|
| `laktory/models/` | All Pydantic models - the core of the library |
| `laktory/models/resources/databricks/` | 50+ Databricks resource definitions (Catalog, Job, Cluster, etc.) |
| `laktory/models/pipeline/` | Pipeline, PipelineNode, and execution plan |
| `laktory/models/datasources/` | Input sources (file, Unity Catalog, Hive, DataFrame, node) |
| `laktory/models/datasinks/` | Output sinks (file, Unity Catalog, Hive, pipeline view) |
| `laktory/models/dataframe/` | Transformation chain: DataFrameTransformer, DataFrameMethod, DataFrameExpr |
| `laktory/models/stacks/` | Stack composition (Stack, StackResources, PulumiStack, TerraformStack) |
| `laktory/models/grants/` | Access control grant models |
| `laktory/narwhals_ext/` | Custom Narwhals extensions (dataframe, expr, functions) |
| `laktory/yaml/` | YAML loader with custom tags (`!use`, `!extend`, `!update`) |
| `laktory/cli/` | CLI commands (`laktory run`, `laktory validate`, etc.) |
| `laktory/_testing/` | Test helpers and fixture utilities |
| `tests/` | Pytest test suite |

## Build & Test Commands

```bash
# Install
uv sync                  # base dependencies
uv sync --all-extras     # all extras (dev, polars, pyspark, databricks, airflow)

# Code quality
ruff format ./
ruff check ./

# Tests (excludes Databricks Connect and slow tests)
make test
# or directly:
uv run pytest -m "not databricks_connect and not slow" --cov=laktory tests
make test-slow           # slow tests only

# Build & publish
uv build
uv publish
```

## Cross-repo access

The sibling okube-growth repo lives at `../okube-growth/`

**You are allowed to read and write `.md` files in `../okube-growth/` from this repo's context.** Use this when:
- A Laktory technical decision, new feature, or positioning change should be reflected in the growth strategy or content calendar
- A release or milestone should be logged as a content opportunity in `../okube-growth/strategy/content_calendar.md`
- Laktory's public messaging (README, docs) should stay in sync with the growth strategy in `../okube-growth/strategy/positioning.md`

Do not touch okube-growth's tooling code or LinkedIn config files from this context - only `.md` strategy and documentation files.

The okube-growth CLAUDE.md has a reciprocal instruction allowing it to write into this repo.

## Git policy

Git write operations (`git commit`, `git push`, branch creation, PRs) are allowed, but always confirm with the user before executing them.

## Additional Documentation

Check these files when working on related topics:

| File | When to consult |
|------|----------------|
| `.claude/docs/architectural_patterns.md` | Model hierarchy, resource patterns, pipeline composition, variable injection, YAML tags, SDP orchestrator |
| `.claude/docs/todo.md` | Open items: A2 AI-first solution, A3 SDP Lakeflow Job dual-mode path (dropped), A4 scoped default `workspace_root` + per-env `user_root`, A5 `${current_user}` short name (done), A7 discriminated unions for sinks/sources/nodes + generic `VariableType` wrapper (done), A8 remove legacy `full_refresh` argument, A9 `purge()` → `reset()` naming (done, aliases removed in 0.15), A10 automatic handling of streaming readers of shared sinks, A11 `REPLACE` reset mode (default for Delta tables and views in 0.14, done, streaming consumers still need a full refresh), A12 strict name prefix (dropped), A13 `runtime_root` default + DBFS error (#716), A14 quickstarts on UC Volume, A15 `path` computed fields mutate `dirpath` on dump (done), A16 `CLIController` default `stack_filepath` applied too late, A17 `${...}` placeholder fields serialization overhead, A18 CLI formatting of validation errors raised during variable injection, A19 resolve-then-validate redesign of variable injection (0.15, plan in `plan_resolve_then_validate.md`), A20 `core_resources` mutates the models it reads, A21 `${{ pipeline.name }}` evaluated before the pipeline name is resolved (done), A22 CI Spark 3 job Maven packages (done), A23 shared-writer warning on placeholder sink targets, A24 streaming expectation counts with sinks evaluating the micro-batch more than once, A25 `CAST` in a NARWHALS `sql_expr` crashes, A26 `reset_mode: ${vars.x}` rejected at validation (done) |
| `.claude/docs/documentation_system.md` | Full reference for the MkDocs stack, griffe extension, doc stub automation, and VariableType fix - Claude owns this system |
| `.claude/docs/testing.md` | Test setup, markers, fixtures, backend parametrization, live test credentials, and live end-to-end tests (`e2e-test` skill) |
| `.claude/docs/placeholder_convention.md` | Variable / Expression / Reference naming convention; the `$` rule; where each applies |
