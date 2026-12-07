# Resolve, then validate: variable injection redesign (0.15)

Status: proposed 2026-11-14, after the A7 PR (#721). Phase 0 done; Phase 1 done 2026-12-04. The 0.14 live e2e (`scratch/e2e/varinj/`) passed 2026-12-05. Phases 2-3 (the redesign itself) not started, planned for 0.15 (decided 2026-12-06, `plan_v1.md` W2b).
Tracked as A19 in `todo.md`.

## Problem

Variable injection and environment overrides account for about 20 bugs between 2026-08 and
2026-11:

- Issues: #615 (recursive variables), #617 / #618 (variables in and references to settings),
  #628 (explicit `type` crashing `inject_vars`), #630 (`user_root` not applied to job content),
  #653 / #656 (stale `_parent` after `inject_vars`).
- A4: `get_env()` mutating the stack.
- A7 (#721) alone: environment overrides leaking into the stack and other environments, unknown
  override fields raising `AttributeError`, deep copies detached from their parents, variables as
  list items (sources, sinks, transformer nodes), the orchestrator not rebuilt after injection
  (SDP, Airflow, job tasks), declarative catalog/schema defaults missing on variable sinks, a stale
  injection cache after `get_env()`, override aliases, a variable transformer, VIEW sinks.

Each review of #721 found more in the same area. Not bad luck: they share one cause.

### Root cause

Laktory validates the models **before** resolving variables, then mutates the validated model
graph in place (`get_env()` merges overrides into it, `inject_vars()` substitutes values into it).
Every feature must then keep four obligations, and each bug above broke one:

1. **Tolerate placeholders**: every validator and derived property accepts a `${...}` it can't
   read yet (`PipelineNode._sources`, `_sinks`, `_transformer`, `_has_placeholders`,
   `DataFrameTransformer._resolved_nodes`, the `validate_sinks` / `validate_view` skips,
   `variable_or()` on every field).
2. **Recompute after injection**: state derived at validation is rebuilt once values are known
   (`_before_inject_vars` / `_after_inject_vars`, `self.nodes = self.nodes`,
   `update_from_parent()`, `build()` re-running `orchestrator.update_from_parent()`).
3. **Copy graphs with back-references**: copies of models with `_parent` links stay consistent
   (`BaseModel.__deepcopy__` memo, `BaseChild._copy_tree`, `_copy_overridden_resources`).
4. **Keep caches and merges fresh**: the `inject_vars` cache, `_uncopied_private`, `update()`
   with alias mapping and error-location remapping.

The combinations multiply (field kind x placeholder position x copy / in place x environment) and
tests only cover the combinations someone thought of.

## Proposal

Resolve on raw data, validate once:

1. **Load** the stack YAML into dicts (`RecursiveLoader`, unchanged).
2. **Merge** the selected environment (`environments.<env>`) into the dicts.
3. **Resolve** `${vars.x}`, `${settings.x}`, `${current_user.x}`, `${resources.x}` and `${{ }}`
   on the dicts, settings first (they feed `${settings.x}`), with `variables` scoping (a
   `variables` key declares the variables of its model and its children, inner wins).
4. **Validate** once into a `Stack` that is never mutated afterwards.

Not resolved in step 3 (unchanged):

- `${params.x}`: run-time parameters (#694), resolved by `Pipeline.resolve_parameters()`.
- `{df}`, `{sources.x}`, `{nodes.x}`: execution-time references.
- `${{ ... }}` expressions using model objects (`pipeline`, `pipeline_node`): a second pass on the
  validated models (or dict views of them, to decide).

For models built in Python, `inject_vars()` becomes dump (`exclude_unset`, by field name) ->
resolve -> validate, returning a new model.

### What it removes

- Placeholder-tolerant code: `_sources`, `_sinks`, `_transformer`, `_has_placeholders`, the
  placeholder skips in validators, most `variable_or()` wrapping (only fields that can hold a
  deferred `${params.x}` or an unresolved variable at validation keep it), which also addresses
  A17 (dump slowdown).
- Post-injection rebuilds: `_before_inject_vars` / `_after_inject_vars`,
  `_execution_plan_signature`, the `update_from_parent()` re-run in `build()`.
- Copy machinery for environments: `_apply_env_overrides`, `_copy_overridden_resources`,
  `_deep_copy`, `Stack._copy`, `BaseModel.update()` (alias mapping, `_prefix_loc`), the
  `inject_vars` cache and `_uncopied_private`.
- A18: validation errors are located in the stack naturally (`resources.pipelines.pl.nodes.0...`).
- The restriction on `type` from a variable (A7 breaking change): `type` is resolved before
  the model is selected.

## Decisions to make

1. **Merge semantics of overrides.** Today `update()` merges recursively through models, one
   level into plain dict fields, and replaces lists. A dict merge is naturally deep everywhere.
   Proposed: deep merge for dicts, replace lists and scalars, document it. The comparison test
   flags where results differ. Exception found in Phase 1: `variables` are merged by name, a
   variable's value replaced, not merged (e.g. an environment `orchestrator: {type: ...}` variable
   replaces the stack's), as today.
2. **Alias keys in overrides.** Base `tasks:` overridden with `task:` (or the reverse) would end
   up as two keys in a dict merge. Normalize keys to field names during the merge (needs the
   model schema: walk the dicts with the model types) or reject mixed keys.
3. **`variables` scoping on raw data.** A `variables` key is assumed to be a model's `variables`
   field. Check no model has a plain dict field named `variables`, or walk with the schema.
4. **Model-context expressions** (`${{ pipeline.name }}`): keep a residual pass on models, or
   evaluate against dict views (no computed attributes), or restrict them. Survey usage first.
   The residual pass must run after every `${vars.x}` is resolved: today's path evaluates them
   too early (A21).
5. **Settings resolution order.** Today the stack's unresolved settings are pushed to the
   singleton at validation, before the environment is selected (#716 / #630 class). Proposed:
   resolve the merged settings first, push them, then resolve and validate the rest. Consider
   passing settings explicitly instead of through the singleton (out of scope here, but related).
6. **`laktory validate` without an environment.** Validates the default (no environment) stack;
   validate every environment by default? Probably yes: errors are per environment.
7. **Python API.** `inject_vars()` returns a new model (no `inplace=True`), `get_env()` needs the
   raw stack: keep the loaded dict on the `Stack` (private) when loaded from YAML, dump otherwise.
8. **DAB path** (`laktory.dab.build_resources`): same resolver, so Stack and DAB behave the same
   (#643, 0.13 second review).

## Plan

- **Phase 0 - comparison test (this branch).** `tests/test_resolve_then_validate.py`: a reference
  resolver on dicts (steps 1-4 above) compared with `Stack.model_validate(raw).get_env(env)
  .inject_vars()` for every stack x environment (model dumps), with a check of `_parent` links,
  and every environment built from one shared stack after a first injection (leaks, stale cache).
  - Today: 35/35 pass (3 stack files, 6 inline stacks targeting the bug classes above).
  - On `main` before #721 (`1b154b7a`): 18/35 fail, catching the detached parents in the real
    workflows quickstart and `tests/data/stack.yaml`, variable sources/sinks/transformers, and the
    `tasks` alias override. The test has teeth.
- **Phase 1 - grow the corpus.** Docs YAML examples (`docs/concepts/*.md`), the stacks built in
  `tests/test_stack.py` and `tests/pipeline/pipeline/test_variables.py`, CLI `--var` / variable
  files, `render_vars` file content, settings referencing variables, `${current_user.x}` with a
  stubbed user. Every mismatch is either a bug of today's path (fix it, 0.14.x) or a decision
  above (record it). Also compare `to_terraform()` output, not only model dumps: derived values
  (job task paths, config files) are what gets deployed.
  - Done 2026-12-04: 169 cases. Corpus: the 4 quickstart / test stack files, 16 inline stacks
    (the Phase 0 ones, plus `test_stack.py`, `test_variables.py` and `test_injectvars.py` stacks
    and the `variables.md` patterns: expressions with lookups, variables of variables, resource
    variables from stack variables, `${{ pipeline.x }}` / `${{ pipeline_node.x }}`, `${params.x}`,
    an orchestrator from a variable, an explicit source `type`, a VIEW transformer, `user_root`,
    `${current_user.x}` with a stubbed user, a stack name from variables, rendered files,
    override aliases and a replaced `nodes` list), CLI `--var` on 7 stacks. Each case compares
    model dumps and `to_terraform()` output plus the build files (pipeline config files,
    rendered files). The docs `variables.md` examples are fragments, not stacks: their patterns
    are covered by the inline stacks.
  - 160 pass, 9 `xfail` for 3 bugs of today's path: A20 (`core_resources` mutates
    models: `principal_id`, duplicate `depends_on`) and A21 (`${{ pipeline.name }}` before the
    name is resolved, pre-existing, and nondeterministic: `inject_vars()` iterates a set of
    field names, so the outcome depends on `PYTHONHASHSEED`). On `main` before #721: 64 fail.
  - A21 fixed on the same branch (fixed field order, expression objects from the injected
    copy): 167 pass, 2 `xfail` (A20).
- **Phase 2 - implement.** Move the reference resolver into `laktory/` (e.g.
  `laktory/models/stacks/_resolve.py`), with the decisions above, and switch `Stack.get_env()` /
  `to_terraform()` / `build()` and the CLI to it. Keep the comparison test running against the
  old path while both exist.
- **Phase 3 - remove the old machinery** (list above), release in 0.15 with the breaking
  changes (merge semantics, `inject_vars()` return value). Python API removals (e.g.
  `inject_vars(inplace=True)`) may be deprecated in 0.15 and removed in 0.16.

## Risks

- Round-trip fidelity of dump -> resolve -> validate for Python-built models (unset fields,
  aliases, computed fields, private state).
- Performance: one validation per environment instead of one plus in-place injection; to measure
  on a large stack (the A7 benchmark: 200 pipelines x 20 nodes).
- Behaviour changes users relied on (merge depth, `inject_vars(inplace=True)`), to list in the
  0.15 breaking changes.

## Recommendation for 0.14

Release once (1) a live `e2e-test` passes on a multi-environment stack with variable sources and
sinks and a job orchestrator, and (2) Phase 1 has run over the docs examples and test stacks.
0.14 is strictly better than 0.13 here (several bugs fixed in #721 also existed on `main`); the new
mechanisms (re-validation after injection, custom deep copy, cache reset) have little time in use,
which these two checks cover.
