# Architectural Patterns

## 1. Model Hierarchy

All models follow a strict inheritance chain:

```
pydantic.BaseModel
  └── BaseModel (laktory/models/basemodel.py)
        ├── PipelineChild (laktory/models/pipelinechild.py) - tracks pipeline context
        ├── BaseChild (laktory/models/basechild.py) - tracks parent reference
        └── BaseResource (laktory/models/resources/baseresource.py) - adds options, lookup_existing
              └── XyzBase(BaseModel, TerraformResource) - generated base (e.g. catalog_base.py)
                    └── Xyz(XyzBase) - hand-written override (e.g. catalog.py)
```

- `BaseModel` uses a custom metaclass (`ModelMetaclass`) that injects `VariableType` into every field, enabling `${vars.x}` substitution in all string values. Each field becomes `Annotated[Union[T, VariableType], VARIABLE_OR]` (`laktory/typing.py`): a `${...}` string is kept as-is, anything else is validated against `T` only, so a validation error is reported once with a short path. Sources, sinks, transformer nodes and orchestrators are discriminated unions (`tagged_union()`) carrying `VariableType` as a member.
- `BaseChild` adds `_parent` tracking and propagates parent assignments down the tree.
- `BaseModel.__deepcopy__` memoizes the copy before copying its fields, so a deep copy keeps `_parent` back-references inside the copy (pydantic's own `__deepcopy__` duplicated the parent instead). `BaseChild.model_copy` additionally re-runs `update_from_parent()`; `BaseChild._copy_tree()` is the cheap copy that skips it. Private attributes listed in `_uncopied_private` (the `inject_vars` cache, `Pipeline._plan`) are reset instead of copied, since a copy is often modified next (environment overrides); `update()` also clears the `inject_vars` cache.
- `BaseResource` adds `options`, `lookup_existing`, and `resource_type_id` fields present on all cloud resources.

Key files: `laktory/models/basemodel.py`, `laktory/models/basechild.py`, `laktory/models/resources/baseresource.py`

---

## 2. IaC Backend (Terraform)

All Databricks resource base classes inherit from `TerraformResource`:

```python
# generated - laktory/models/resources/databricks/catalog_base.py
class CatalogBase(BaseModel, TerraformResource):
    ...

# hand-written - laktory/models/resources/databricks/catalog.py
class Catalog(CatalogBase):
    ...
```

- `TerraformResource` (`laktory/models/resources/terraformresource.py`) - provides `terraform_dump()`, HCL serialization, and the `terraform_resource_type` property
- Pulumi was dropped in v0.11 (PR #537). There is no `PulumiResource` mixin.
- The `iac_backend` property on `Stack` identifies which backend to use (only `"terraform"` is valid now)

---

## 3. Union-Based Type Dispatch

Instead of a single abstract base class with polymorphism, related types are combined into `Union` type aliases used in model fields. Pydantic uses the `discriminator` field for efficient dispatch.

Examples:
- `laktory/models/datasources/__init__.py` - `DataSourcesUnion`
- `laktory/models/datasinks/__init__.py` - `DataSinksUnion`
- `laktory/models/grants/__init__.py` - `GrantsUnion`

```python
source: DataSourcesUnion = Field(..., discriminator="source_type")
```

---

## 4. Composite Resource & Parent Propagation

Resources can contain child resources. Parent assignments cascade via `@model_validator(mode="after")`:

```python
# laktory/models/resources/databricks/catalog.py
@model_validator(mode="after")
def assign_names(self):
    for schema in self.schemas:
        schema.catalog_name = self.name
        for table in schema.tables:
            table.catalog_name = self.name
            table.schema_name = schema.name
    return self
```

This pattern ensures that when a `Catalog` is constructed from YAML with nested `Schema` and `Table` objects, all hierarchical names are automatically resolved without requiring the user to repeat them.

---

## 5. Hierarchical Naming via Properties

Resources expose `full_name` and `parent_full_name` properties for Unity Catalog dot-notation paths:

```python
@property
def full_name(self) -> str:
    return f"{self.catalog_name}.{self.schema_name}.{self.name}"
```

Applies consistently to: `Catalog`, `Schema`, `Table`, `Volume`, `Function`, `Grant`, etc.

---

## 6. Lookup / Existing Resource Pattern

Every resource has an optional `lookup_existing` field (typed as `XyzLookup`) to reference a pre-existing cloud resource instead of creating a new one:

```python
class Table(TableBase):
    lookup_existing: TableLookup | None = Field(None, exclude=True)
```

`XyzLookup` classes are defined alongside the resource in the same file (e.g., `laktory/models/resources/databricks/table.py`).

---

## 7. Variable Injection

All model fields accept `${vars.name}` (simple substitution) and `${{ expression }}` (evaluated Python expression) syntax. This is enabled by the custom metaclass in `BaseModel`.

Key methods on every model:
- `inject_vars(vars: dict)` - recursively substitutes variables in all fields
- `push_vars(vars: dict)` - propagates variables down to child models

Usage pattern in YAML configs:
```yaml
name: cluster-${vars.env}
num_workers: ${{ 4 if vars.env == 'prod' else 1 }}
```

Exceptions and placeholder lifecycle:
- A single-literal `type` field (`Literal["FILE"]`: sources, sinks, orchestrators, `DataFrameExpr`) never accepts a placeholder (`_is_type_selector` in `basemodel.py`): it selects the union member at parse time.
- Before injection, a list of models may hold a placeholder string (the whole list or an item). Code that runs at construction iterates the resolved models only (`PipelineNode._sources` / `_sinks`, `DataFrameTransformer._resolved_nodes`).
- `inject_vars` re-assigns a list/dict field whose `${...}` items resolved to a dict or list, so they are validated into models (and get their parent). Plain string items (e.g. `dependencies: [laktory==${vars.v}]`) are resolved in place without re-validation.
- `BaseModel._before_inject_vars()` / `_after_inject_vars()` hooks run around the field injection (not on a cache hit). `Pipeline` uses them: when a node had placeholder sources/sinks/transformer (nodes or the whole transformer, `PipelineNode._transformer` skips it) (`PipelineNode._has_placeholders`) or the `_execution_plan_signature()` changed (built from `PipelineNode._dag_signature`, shared with the `PipelineExecutionPlan.dag` cache key), it re-assigns `nodes` (re-running the pipeline validators and `update_from_parent()`: job tasks, declarative catalog/schema defaults, supported sink types) and re-injects its orchestrator.
- `inject_vars` copies with the plain `BaseModel.model_copy(deep=True)`, not `BaseChild.model_copy`: the copy keeps its parents and derived state, so no `update_from_parent()` rebuild.

---

## 8. YAML Custom Tags

`laktory/yaml/recursiveloader.py` extends PyYAML with three custom tags:

| Tag | Behavior |
|-----|---------|
| `!use filepath` | Replace node with contents of another YAML file |
| `!extend filepath` | Append items from another YAML file into a list |
| `<<: !update filepath` | Deep-merge a dict from another YAML file |

Variables can be used in filepaths: `!use catalogs_${vars.env}.yaml`

Loading entry point: `BaseModel.model_validate_yaml(fp, vars=None)` in `laktory/models/basemodel.py`.

---

## 9. Pipeline as DAG

A `Pipeline` (`laktory/models/pipeline/pipeline.py`) contains a list of `PipelineNode` objects forming a DAG tracked by NetworkX.

Each `PipelineNode`:
- Has one `source` (a `DataSource` or another node via `PipelineNodeDataSource`)
- Has a `transformer` (`DataFrameTransformer`) - an ordered list of `DataFrameMethod` or `DataFrameExpr` steps
- Has zero or more `sinks` (list of `DataSink`)

Transformation chain (applied sequentially):
```
source_df → method1(df) → expr2(df) → method3(df) → sink
```

`DataFrameTransformer`: `laktory/models/dataframe/dataframetransformer.py`
`PipelineNode`: `laktory/models/pipeline/pipelinenode.py`

---

## 10. Stack Composition

A `Stack` (`laktory/models/stacks/stack.py`) is the top-level deployment unit combining:
- Named `Pipeline` objects (`dict[str, Pipeline]`)
- Named resource objects via `StackResources` - which contains one `dict[str, XyzResource]` field per resource type (50+ fields)

This flat dictionary structure (rather than nesting) means all resources are directly addressable and can be iterated uniformly.

`TerraformStack` (`laktory/models/stacks/terraformstack.py`) wraps `Stack` for Terraform-specific output. There is no `PulumiStack`.

---

## 11. Generated Base Class Pattern

All Databricks resource models follow a two-file split: a generated base and a hand-written override.

**Generated base** (`*_base.py`) - produced by `scripts/build_resources/01_build.py`:
```python
class CatalogBase(BaseModel, TerraformResource):
    """Generated base class for `databricks_catalog`."""
    __doc_generated_base__ = True

    name: str | None = None
    comment: str | None = None
    force_destroy: bool | None = None
    ...

    @property
    def terraform_resource_type(self) -> str:
        return "databricks_catalog"
```

**Hand-written override** (`catalog.py`) - adds Laktory-specific logic:
```python
from laktory.models.resources.databricks.catalog_base import *  # NOQA: F403
from laktory.models.resources.databricks.catalog_base import CatalogBase

class Catalog(CatalogBase):
    # grants, full_name, custom validators, doc examples, default overrides
```

Rules:
- **Never hand-edit `*_base.py` files** - they are overwritten the next time `01_build.py` runs
- To add or fix a field, either update the generation script or override it in the hand-written class
- `__doc_generated_base__ = True` on the base class tells the griffe extension to split documentation into "Base" and "Laktory" field sections

Generation workflow:
```bash
cd scripts/build_resources
python 00_fetch.py   # fetch terraform provider schema + descriptions
python 01_build.py   # regenerate all *_base.py files
python 02_update_api.py  # regenerate docs/api/models/resources/databricks/*.md stubs
```

Key files: `scripts/build_resources/`, `laktory/models/resources/databricks/*_base.py`

---

## 12. DABs Deployment Path

Databricks Declarative Automation Bundles (DABs) is a second deployment path for pipeline-level resources (Jobs, DLT Pipelines). Unity Catalog and account-level resources still require Terraform.

**Entry point**: `laktory/dab.py` - exports `build_resources(bundle)`, which the Databricks CLI calls via `databricks.yml`:

```yaml
variables:
  laktory_pipelines_dir: ./laktory/pipelines/
  dab_workspace_root: ${workspace.root_path}
python:
  venv_path: .venv
  resources:
    - 'laktory.dab:build_resources'
```

**What `build_resources` does**:
1. Discovers Laktory pipeline YAML files in the configured directory
2. Injects DAB bundle variables into pipelines
3. Writes pipeline JSON config files to the build directory for workspace sync
4. Returns a DABs `Resources` object with all Job and DLT Pipeline definitions

**Orchestrator integration**: `DatabricksJobOrchestrator` and `DatabricksPipelineOrchestrator` both have `to_dab_resource()` methods that convert Laktory orchestrator definitions to DAB-compatible resource dicts.

Key files: `laktory/dab.py`, `laktory/models/orchestrators/databricksjoborchestrator.py`, `laktory/models/orchestrators/databrickspipelineorchestrator.py`

---

## 13. Resource Naming

Every resource has a `resource_name` property that serves two roles:
1. **IaC state address** - the IaC backend uses it to track the resource across deployments. Renaming a resource causes destroy-and-recreate.
2. **Cross-reference key** - other resources and YAML configs reference this resource via `${resources.<name>.<property>}` (e.g., `${resources.catalog-dev.id}`).

### Auto-generated name algorithm

If `resource_options.name` is not set, the name is built as:

```
{resource_type_id}-{resource_safe_key}
```

- `resource_type_id` = class name converted to kebab-case (`SecretScope` → `secret-scope`)
- `resource_safe_key` = the resource's `name` property with special characters (`.`, `@`, spaces, etc.) replaced by `-`
- If `resource_safe_key` is empty → use `resource_type_id` alone
- If `resource_type_id` is already a prefix of `resource_safe_key` → skip the prefix (avoids `catalog-catalog-dev`)

Examples:

| Resource | Auto-generated name |
|----------|-------------------|
| `Catalog(name="dev")` | `catalog-dev` |
| `Schema(name="finance", catalog_name="dev")` | `schema-dev-finance` |
| `Table(name="slv_stock_prices", catalog_name="dev", schema_name="finance")` | `table-dev-finance-slv_stock_prices` |
| `SecretScope(name="my-scope")` | `secret-scope-my-scope` |

### Overriding the name

Set `resource_options.name` to pin the address and decouple it from the resource's `name` property:

```yaml
name: dev
resource_options:
  name: catalog-prod   # IaC address stays "catalog-prod" even if name changes
```

The override value must start with a letter and contain only letters, digits, hyphens, underscores, or `${vars.*}` placeholders.

### Cross-referencing resources

Use `${resources.<name>.<property>}` to inject a resource attribute as the value of another field:

```yaml
# In stack.yaml - reference the catalog's id in a grant
grant:
  principal: account users
  privileges: [USE_CATALOG]
catalog: ${resources.catalog-dev.id}
```

Common properties: `.id`, `.name`, `.full_name`, `.path`. The available properties depend on the resource type.

Key files: `laktory/models/resources/baseresource.py` - `resource_name`, `resource_type_id`, `resource_key`, `to_safe_name()`

---

## 14. Grant Model

Unity Catalog access control is expressed through four overlapping constructs. Understanding which to use prevents accidental privilege loss.

### The two authority modes

| Field / Class | Authority scope | Terraform resource | Behaviour |
|---|---|---|---|
| `Resource.grant` (embedded) | Per-principal | `databricks_grant` | Adds/updates privileges for listed principal(s); all other principals untouched |
| `Resource.grants` (embedded) | All principals | `databricks_grants` | Replaces **every** grant on the resource, including those set outside Laktory |
| Standalone `Grant` resource | Per-principal | `databricks_grant` | Same as embedded `grant` |
| Standalone `Grants` resource | All principals | `databricks_grants` | Same as embedded `grants` |

### Decision guide

**Use `grant` (singular) when:**
- Access is also managed from other sources (Databricks UI, another tool, another stack)
- You want to add Laktory-managed principals without disturbing existing grants
- Safe default: no risk of accidentally revoking access

**Use `grants` (plural) when:**
- Laktory is the single source of truth for all access on this resource
- You want a "complete picture" declaration - exactly this list, nothing more
- Be aware: any grant not in the list is deleted on the next `terraform apply`

**Use standalone `Grant` / `Grants` when:**
- The target securable is not created by Laktory (pre-existing catalog, external table)
- You need to manage grants without owning the resource definition

**For resources Laktory creates, always prefer the embedded fields** (`Catalog.grant`, `Schema.grants`, etc.) - they render the same Terraform resource but keep grants co-located with the resource definition.

### Mutual exclusivity

`grant` and `grants` are mutually exclusive on any resource. Setting both raises a `ValidationError` at construction time (enforced by `BaseResource.grants_validator` in `laktory/models/resources/baseresource.py`).

### Key files

| File | Purpose |
|------|---------|
| `laktory/models/resources/baseresource.py` | `grants_validator()` (mutual exclusivity), `get_grants_additional_resources()` (renders embedded fields into TF resources) |
| `laktory/models/resources/databricks/grant.py` | Standalone per-principal grant resource |
| `laktory/models/resources/databricks/grants.py` | Standalone all-principals grant resource |
| `laktory/models/grants/` | Per-resource grant types (`CatalogGrant`, `SchemaGrant`, etc.) |
| `tests/resources/test_resource_grants.py` | Behaviour tests for all three patterns |

---

## 14. Testing Patterns

- Tests are parametrized over backends: `@pytest.mark.parametrize("backend", ["POLARS", "PYSPARK"])`
- Databricks-only tests are marked: `@pytest.mark.databricks_connect` and excluded from standard test run
- `conftest.py` provides `spark`, `wsclient`, and `assert_dfs_equal()` fixtures
- Test data and fixtures are in `tests/` alongside test files; sample stack configs are in `tests/*/`

---

## 15. PipelineNode Sources (list design)

`PipelineNode.sources` is `list[DataSourcesUnion]` (changed from `dict[str, DataSourcesUnion]` in v0.12, never released as dict). Each source has an optional `name: str` field from `BaseDataSource`.

**Rules:**
- Single unnamed source: no `name` needed; referenced as `{df}` (the flowing DataFrame) in transformer expressions
- Named source: referenced as `{sources.name}` in transformer SQL expressions and method arguments
- Multiple sources: each must have a `name` to be individually addressable; the first is still the primary (`{df}`)

**Backward compat:** `_migrate_source` model_validator on `PipelineNode` converts the legacy singular `source:` key to `sources: [source]` (a single-item list). No dict backward compat - dict format was never released.

**Critical execution bug (fixed):** `_stage_df` (the primary source DataFrame) must be selected as `named_dfs[f"sources.{self.sources[0].name or 'df'}"]` - NOT by scanning `named_dfs` for the first `sources.*` key. `pipeline.execute()` shares a single `named_dfs` dict across all nodes, so stale `sources.*` keys from previous nodes would be found first otherwise.

**Key files:**
- `laktory/models/pipeline/pipelinenode.py` - `sources` field, `_migrate_source`, `_validate_sources_types`, `execute()`
- `laktory/models/datasources/basedatasource.py` - `name: str | None` field
- `laktory/models/dataframe/dataframeexpr.py` - `{sources.X}` and `{df}` resolution in `to_sql()` and `to_df()`
- `laktory/models/dataframe/dataframemethod.py` - `{sources.X}` resolution in `DataFrameMethodArg.eval()`

---

## 16. SDP Orchestrator (`SparkDeclarativePipelineOrchestrator`)

`SPARK_DECLARATIVE_PIPELINE` orchestrator generates and executes [Spark Declarative Pipelines](https://spark.apache.org/docs/latest/pipelines.html) (`pyspark.pipelines`, available from PySpark 4.1.1+). It is the open-source counterpart of Databricks' Lakeflow Declarative Pipelines (LDP).

**Key file:** `laktory/models/pipeline/orchestrators/sparkdeclarativepipelineorchestrator.py`

### Generated artifacts (three per pipeline)

| Artifact | Purpose |
|----------|---------|
| `laktory_sdp.py` | Python definition script using `@dp.materialized_view` / `@dp.table` decorators |
| `{pipeline_name}.json` | Serialized pipeline config (reuses `PipelineConfigWorkspaceFile`) |
| `spark-pipeline.yaml` | SDP YAML spec pointing at the script and config |

### Python API quick reference

```python
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession()  # must be called explicitly; not injected

@dp.materialized_view          # batch → MaterializedView
def brz():
    return spark.read.parquet("path/to/source.parquet")

@dp.table                      # streaming → StreamingTable
def slv():
    return spark.readStream.table("brz")

@dp.temporary_view             # ephemeral view
def tmp():
    return spark.table("brz")
```

Decorator kwargs: `name`, `comment`, `spark_conf`, `table_properties`, `partition_cols`, `cluster_by`, `schema`, `format`.

### YAML spec format

```yaml
name: my-pipeline
libraries:
  - glob:
      include: laktory_sdp.py   # relative to spec file directory, NOT cwd
storage: file:///tmp/checkpoints  # must be absolute URI with scheme
catalog: my_catalog               # optional default catalog
database: my_schema               # optional default schema
configuration:
  laktory.executor: SDP
```

**Glob constraint:** only file paths or paths ending with `/**` are valid — `*.py` is not.

### Dependency tracking

SDP infers dependencies from Spark logical plans — no explicit declarations needed.

`spark.table("brz")` inside `slv()` creates an `UnresolvedRelation ["brz"]` node in the plan. The SDP JVM server resolves it to the `brz` dataset and runs `brz` first.

**Laktory implication:** `PipelineNodeDataSource._read_spark()` needs no special SDP handling. The normal path (`primary_sink.read()` → `spark.table(full_name)`) produces the right `UnresolvedRelation` automatically.

### Laktory source type mapping

| Laktory source | SDP read pattern | Creates SDP dependency? |
|---|---|---|
| `PipelineNodeDataSource` (batch) | `spark.table("sink_name")` | Yes |
| `PipelineNodeDataSource` (streaming) | `spark.readStream.table("sink_name")` | Yes |
| `FileDataSource` | `spark.read.format(...).load(path)` | No — leaf source |
| `UnityCatalogDataSource` | `spark.table("cat.schema.table")` | No — external catalog |
| `HiveMetastoreDataSource` | `spark.table("schema.table")` | No — external catalog |

**Rule:** external data must use `spark.read.*`, not `spark.table()`. The SDP Spark Connect server has an isolated catalog — tables from other sessions are not visible.

### Key constraints

- **No programmatic runner** — `spark-pipelines run --spec <path>` CLI only; execution shells out via `subprocess.run`
- **No DDL in pipeline code** — `spark.sql("CREATE TABLE …")` is blocked
- **`collect()`, `count()`, `toPandas()`** are forbidden inside dataset functions
- **`spark` must be obtained explicitly** — `SparkSession.getActiveSession()`
- **Glob paths** are relative to the spec file directory, not the working directory
- **CDC (`create_auto_cdc_flow`)** — Databricks-only extension; not in open-source SDP (use LDP instead)
- **`is_sdp_compatible`** returns `False` (SDP has no `@dp.expect_*` yet); single place to flip when SDP adds expectation support

### Execution detection

`is_sdp_execute()` (in `laktory/__init__`) reads `spark.conf.get("laktory.executor") == "SDP"`. The generated YAML injects this conf key. Parallel: `is_ldp_execute()` checks `"LDP"`, `is_declarative_execute()` returns `True` for either.

---

## 17. Rendered File Content Pattern

Some resources point at a local file whose *content* (not just field values) is uploaded verbatim by Terraform — `Dashboard.file_path`, `WorkspaceFile.source`, `Notebook.source`, `DbfsFile.source`, and files generated by `WorkspaceTree`. Variable injection (section 7) only touches field values, so by default this content is never `${vars.x}`-resolved.

The reusable pattern for opting a resource's file content into rendering — do **not** reach for `content_base64`/`serialized_*` inline embedding for this (discouraged, bloats Terraform state):

1. Give the field a `xxx_`/computed-`xxx` alias override (`validation_alias=AliasChoices("xxx", "xxx_")`, `exclude=True`, plus `@computed_field def xxx`) so the public field can be transparently redirected. Generated `*_base.py` classes must have the plain field added to `PER_RESOURCE_SKIP_ATTRS` in `scripts/build_resources/01_build.py` first (see section 11), or the computed-field override conflicts with the generated plain field.
2. Mix in `RenderableFileMixin` (`laktory/models/resources/databricks/_renderablefile.py`) for the shared `render_vars` opt-in field and `_staged_path`/`_render_to_staged_path` helpers.
3. The computed field returns a path under `settings.build_root` when `render_vars` is `True`, else the original path unchanged — never based on the field itself (avoid a `xxx → path → filename → xxx` cycle; derive `filename`/staging keys from the raw `xxx_`, not the computed `xxx`).
4. A `build(self, vars=None)` method reads the original file, resolves it via `self.resolve_string(text, vars=vars)` (thin wrapper over `inject_vars_into_dump`, in `basemodel.py`), and writes the result to the staged path.
5. Add `"render_vars"` to the class's `terraform_excludes` — it's a Laktory-only flag, not a real Terraform argument.
6. Wire `.build()` calls into `Stack.build()` (`laktory/models/stacks/stack.py`) so rendering runs automatically before every `preview`/`deploy`/`destroy` (which all call `env.build()` via `to_terraform()`), not only on an explicit `laktory build`.

First established by `PipelineConfigWorkspaceFile` (pipeline config JSON, step 1 pre-existing via `WorkspaceFile`), generalized to `WorkspaceFile`, `Notebook`, `DbfsFile`, and `Dashboard` via `RenderableFileMixin`. `WorkspaceTree` exposes bulk opt-in via `render_paths` (glob patterns relative to `source`, matched with `PurePosixPath.match()` - a bare `*.ext` pattern matches at any depth, so it doubles as extension-based opt-in without a separate field) and sets `render_vars` on the `WorkspaceFile`/`Notebook` instances it generates per file.

## 17. Deprecations

Policy (W3 of `plan_v1.md`): a deprecated feature keeps working for at least one minor release,
then is removed in a later minor (the next major once in 1.x). Each deprecation:

- warns through `laktory/_deprecation.py`: `warn_deprecated(name, since, removed_in,
  replacement, details)`, or `rename_deprecated_field(data, old, new, ...)` in a
  `model_validator(mode="before")` for a renamed field. Both emit
  `laktory.exceptions.LaktoryDeprecationWarning` (a `FutureWarning`, shown by default) with the
  message "{name} is deprecated since Laktory {since} and will be removed in Laktory
  {removed_in}. Use {replacement} instead. {details}";
- has a CHANGELOG entry under `### Deprecated` in the release deprecating it, and under
  `### Breaking changes` in the release removing it;
- is tested with `pytest.warns(LaktoryDeprecationWarning, match=...)`.

Removed features that still get a guided error (e.g. `dlt_template`, `${include.}`, orchestrator
types renamed in 0.12, `full_refresh=true`) raise a `ValueError` instead: they no longer work.
