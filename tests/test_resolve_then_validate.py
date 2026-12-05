"""Comparison test between the current variable injection and a
"resolve, then validate" reference.

Current path: the stack is validated with its `${...}` placeholders, the
environment overrides are merged into the validated models (`get_env()`),
then the variables are injected into the models (`inject_vars()`).

Reference path: the environment overrides are merged and the variables
resolved on the raw data (dicts), then the stack is validated once.

Both must give the same stack, and the same Terraform stack and build files
(pipeline config files, rendered files) once deployed. A difference is either a bug of the current
path (state computed at validation from a placeholder or before the
overrides) or a semantic choice to settle for the redesign (see
`.claude/docs/plan_resolve_then_validate.md`).
"""

import copy
import os
import re
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest

import laktory.models.stacks.stack as stack_module
from laktory._current_user import current_user
from laktory._parsers import _resolve_value
from laktory._settings import settings
from laktory.models import Stack
from laktory.models.basechild import BaseChild
from laktory.models.stacks.stack import _WORKSPACE_ROOT_ENV_VAR
from laktory.models.stacks.stack import USER_ROOT_SENTINEL
from laktory.models.stacks.stack import LaktorySettings
from laktory.models.stacks.stack import _scoped_workspace_root
from laktory.models.stacks.stack import _user_workspace_root
from laktory.yaml import RecursiveLoader

ROOT = Path(__file__).parent.parent

# Expressions using model objects (`${{ pipeline.name }}`) need validated
# models: left to a second pass on the models
_MODEL_CONTEXT = re.compile(r"\$\{\{[^}]*\b(pipeline|pipeline_node)\b")


# --------------------------------------------------------------------------- #
# Reference path                                                              #
# --------------------------------------------------------------------------- #


def _merge(base, override):
    """Deep merge of dicts; any other value (list, scalar) is replaced.
    Variables are merged by name: a variable value is replaced, not merged."""
    if isinstance(base, dict) and isinstance(override, dict):
        merged = dict(base)
        for k, v in override.items():
            if k == "variables" and isinstance(v, dict):
                merged[k] = {**(base.get(k) or {}), **copy.deepcopy(v)}
            else:
                merged[k] = _merge(base.get(k), v)
        return merged
    return copy.deepcopy(override)


def _resolve(data, vars: dict):
    """Resolve the variables of raw data. A `variables` key declares the
    variables of a model, available to the model and its children."""
    if isinstance(data, dict):
        local = data.get("variables")
        if isinstance(local, dict):
            # Copied: resolving a dict or list variable resolves it in place
            vars = {**vars, **copy.deepcopy(local)}
        return {
            k: v if k == "variables" else _resolve(v, vars) for k, v in data.items()
        }
    if isinstance(data, list):
        return [_resolve(v, vars) for v in data]
    if isinstance(data, str) and _MODEL_CONTEXT.search(data):
        return data
    return _resolve_value(data, vars, None)


def resolve_then_validate(
    raw: dict, env_name: str | None, vars: dict | None = None, deploy: bool = False
) -> Stack:
    """Reference stack of `env_name`, with `vars` overriding the stack and
    environment variables (CLI `--var`). With `deploy`, the workspace root is
    resolved as for a deployment (scoped default, `user_root`)."""
    data = copy.deepcopy(raw)
    envs = data.pop("environments", None) or {}
    data = _merge(data, envs.get(env_name) or {})
    if vars:
        data["variables"] = {**(data.get("variables") or {}), **copy.deepcopy(vars)}

    vars = copy.deepcopy(data.get("variables") or {})
    # Settings first: `${settings.x}` resolves from the settings singleton
    _settings = _resolve(data.get("settings") or {}, vars)
    if deploy:
        name = _resolve(data.get("name"), vars)
        root = _settings.get("workspace_root")
        if root is None and _WORKSPACE_ROOT_ENV_VAR not in os.environ:
            _settings["workspace_root"] = _scoped_workspace_root(name, env_name)
        elif root == USER_ROOT_SENTINEL:
            _settings["workspace_root"] = _user_workspace_root(
                current_user.user_name, name, env_name
            )
    if _settings:
        data["settings"] = _settings
        LaktorySettings(**_settings)
    data = _resolve(data, vars)

    stack = Stack.model_validate(data)
    if _MODEL_CONTEXT.search(str(data)):
        stack = stack.inject_vars()
    return stack


# --------------------------------------------------------------------------- #
# Current path and comparison                                                 #
# --------------------------------------------------------------------------- #


def current_path(raw: dict, env_name: str | None, vars: dict | None = None) -> Stack:
    env = Stack.model_validate(copy.deepcopy(raw)).get_env(env_name)
    if vars:
        # As `Stack.build()` and `Stack.to_terraform()`
        env = env.model_copy(update={"variables": {**env.variables, **vars}})
    return env.inject_vars()


def _diff(a, b, path="") -> list[str]:
    if isinstance(a, dict) and isinstance(b, dict):
        out = []
        for k in sorted(set(a) | set(b), key=str):
            if k not in a or k not in b:
                out.append(
                    f"{path}.{k}: only in {'reference' if k in b else 'current'}"
                )
            else:
                out += _diff(a[k], b[k], f"{path}.{k}")
        return out
    if isinstance(a, list) and isinstance(b, list) and len(a) == len(b):
        return [
            d for i, (x, y) in enumerate(zip(a, b)) for d in _diff(x, y, f"{path}[{i}]")
        ]
    if a != b:
        return [f"{path}: current={a!r} reference={b!r}"]
    return []


def _parent_errors(stack: Stack) -> list[str]:
    """Children whose `_parent` isn't the model holding them (e.g. a detached
    copy of their parent, which a dump doesn't show)."""
    errors = []

    def _check(model, path):
        for name in model.children_names:
            # Only stored children: properties (e.g. `PipelineNode.data_sources`)
            # may build new objects on each call
            if name not in type(model).model_fields:
                continue
            value = getattr(model, name)
            if isinstance(value, dict):
                children = list(value.values())
            elif isinstance(value, list):
                children = value
            else:
                children = [value]
            for i, child in enumerate(children):
                if not isinstance(child, BaseChild):
                    continue
                if child._parent is not model:
                    errors.append(f"{path}.{name}[{i}]: stale parent")
                _check(child, f"{path}.{name}[{i}]")

    for name, r in stack.resources._get_all(providers_excluded=True).items():
        if isinstance(r, BaseChild):
            _check(r, name)
    return errors


def _reset_settings(initial: dict) -> None:
    for k, v in initial.items():
        if getattr(settings, k) != v:
            setattr(settings, k, v)


# `environments` is kept by `get_env(None)`, and already applied otherwise
_EXCLUDE = {"environments"}


def compare(
    current: Stack, raw: dict, env_name: str | None, vars: dict | None = None
) -> list[str]:
    """Differences between `current` and the reference stack of `env_name`,
    and stale parents in `current`. Dumps `current` first: computed fields
    (e.g. a notebook `path`) read the settings singleton."""
    initial = settings.model_dump()
    dump = current.model_dump(exclude=_EXCLUDE)
    reference = resolve_then_validate(raw, env_name, vars).model_dump(exclude=_EXCLUDE)
    _reset_settings(initial)
    return _diff(dump, reference) + _parent_errors(current)


def _files(root: Path) -> dict[str, str]:
    if not root.exists():
        return {}
    return {
        p.relative_to(root).as_posix(): p.read_text()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def compare_terraform(
    raw: dict, env_name: str | None, vars: dict | None = None
) -> list[str]:
    """Differences between the Terraform stacks and the build files (under
    `settings.build_root`) of the current and the reference path."""
    build_root = Path(settings.build_root)
    initial = settings.model_dump()

    stack = Stack.model_validate(copy.deepcopy(raw))
    current = stack.to_terraform(env_name=env_name, vars=vars).model_dump()
    current_files = _files(build_root)
    _reset_settings(initial)
    shutil.rmtree(build_root, ignore_errors=True)

    stack = resolve_then_validate(raw, env_name, vars, deploy=True)
    reference = stack.to_terraform().model_dump()
    reference_files = _files(build_root)
    _reset_settings(initial)
    shutil.rmtree(build_root, ignore_errors=True)

    return _diff(current, reference) + _diff(current_files, reference_files, "files")


# --------------------------------------------------------------------------- #
# Corpus                                                                      #
# --------------------------------------------------------------------------- #

STACK_FILES = [
    "tests/data/stack.yaml",
    "laktory/resources/quickstart-stacks/unity-catalog/stack.yaml",
    "laktory/resources/quickstart-stacks/workflows/stack.yaml",
    "laktory/resources/quickstart-stacks/workspace/stack.yaml",
]


def _load(filepath: str) -> dict:
    with open(ROOT / filepath) as fp:
        return RecursiveLoader.load(fp)


_SINK = {"catalog_name": "${vars.catalog}", "schema_name": "s"}

INLINE_STACKS = {
    # Variables as list items (sources, sinks) of a job pipeline, with a
    # source resolving to an upstream node: changes the job tasks
    "pipeline-placeholder-items": {
        "name": "s",
        "variables": {"catalog": "dev", "src": {"node_name": "brz"}},
        "resources": {
            "pipelines": {
                "pl": {
                    "name": "pl",
                    "orchestrator": {
                        "type": "LAKEFLOW_JOB",
                        "serverless_environment_version": "3",
                    },
                    "nodes": [
                        {
                            "name": "brz",
                            "sources": [{"table_name": "x.y.src"}],
                            "sinks": [{"table_name": "brz", **_SINK}],
                        },
                        {
                            "name": "slv",
                            "sources": ["${vars.src}"],
                            "sinks": [{"table_name": "slv", **_SINK}, "${vars.sink}"],
                        },
                    ],
                }
            }
        },
        "environments": {
            "dev": {"variables": {"sink": {"table_name": "slv2", **_SINK}}},
            "prd": {
                "variables": {
                    "catalog": "prd",
                    "sink": {"table_name": "slv3", **_SINK},
                }
            },
        },
    },
    # Declarative pipeline: catalog and schema of the sinks from the
    # orchestrator, the orchestrator catalog from a variable
    "pipeline-declarative-defaults": {
        "name": "s",
        "variables": {"catalog": "dev"},
        "resources": {
            "pipelines": {
                "pl": {
                    "name": "pl",
                    "orchestrator": {
                        "type": "LAKEFLOW_DECLARATIVE_PIPELINE",
                        "catalog": "${vars.catalog}",
                        "schema": "s",
                    },
                    "nodes": [
                        {
                            "name": "brz",
                            "sources": [{"table_name": "x.y.src"}],
                            "sinks": [{"table_name": "brz"}, "${vars.sink}"],
                        }
                    ],
                }
            }
        },
        "environments": {
            "dev": {"variables": {"sink": {"table_name": "brz2"}}},
            "prd": {
                "variables": {"catalog": "prd", "sink": {"table_name": "brz3"}},
                "resources": {
                    "pipelines": {"pl": {"orchestrator": {"development": False}}}
                },
            },
        },
    },
    # Transformer from a variable, referencing an upstream node
    "pipeline-transformer-variable": {
        "name": "s",
        "variables": {
            "t": {"nodes": [{"expr": "SELECT * FROM {nodes.brz}"}]},
        },
        "resources": {
            "pipelines": {
                "pl": {
                    "name": "pl",
                    "orchestrator": {
                        "type": "LAKEFLOW_JOB",
                        "serverless_environment_version": "3",
                    },
                    "nodes": [
                        {
                            "name": "brz",
                            "sources": [{"table_name": "x.y.src"}],
                            "sinks": [{"table_name": "brz", **_SINK}],
                        },
                        {
                            "name": "slv",
                            "sources": [{"table_name": "x.y.src"}],
                            "transformer": "${vars.t}",
                            "sinks": [{"table_name": "slv", **_SINK}],
                        },
                    ],
                }
            }
        },
        "environments": {"dev": {"variables": {"catalog": "dev"}}},
    },
    # Variable scoping (stack < environment < resource) and expressions
    "variables-scoping": {
        "name": "s",
        "variables": {"env": "default", "owner": "stack-owner"},
        "resources": {
            "databricks_catalogs": {
                "cat": {
                    "name": "cat_${vars.env}",
                    "owner": "${vars.owner}",
                    "comment": "${{ 'production' if vars.env == 'prd' else 'test' }}",
                },
                "cat-local": {
                    "variables": {"owner": "local-owner"},
                    "name": "local_${vars.env}",
                    "owner": "${vars.owner}",
                },
            }
        },
        "environments": {
            "dev": {"variables": {"env": "dev"}},
            "prd": {"variables": {"env": "prd", "owner": "prd-owner"}},
        },
    },
    # Overrides of nested models, plural aliases and dict fields
    "overrides-nested": {
        "name": "s",
        "resources": {
            "databricks_jobs": {
                "job": {
                    "name": "job",
                    "tasks": [
                        {"task_key": "a", "notebook_task": {"notebook_path": "/a"}}
                    ],
                    "job_clusters": [
                        {
                            "job_cluster_key": "main",
                            "new_cluster": {
                                "spark_version": "16.4.x-scala2.12",
                                "node_type_id": "${vars.node_type}",
                                "spark_conf": {"a": "1", "b": "2"},
                            },
                        }
                    ],
                }
            }
        },
        "variables": {"node_type": "small"},
        "environments": {
            "dev": {},
            "prd": {
                "variables": {"node_type": "large"},
                "resources": {
                    "databricks_jobs": {
                        "job": {
                            "tasks": [
                                {
                                    "task_key": "b",
                                    "notebook_task": {"notebook_path": "/b"},
                                }
                            ],
                            "max_concurrent_runs": 2,
                        }
                    }
                },
            },
        },
    },
    # Settings from variables, and referenced from resources
    "settings-variables": {
        "name": "s",
        "variables": {"root": "/Workspace/custom/"},
        "settings": {"workspace_root": "${vars.root}"},
        "resources": {
            "databricks_notebooks": {
                "nb": {"source": "./nb.py", "dirpath": "${settings.workspace_root}"}
            }
        },
        "environments": {
            "dev": {},
            "prd": {"variables": {"root": "/Workspace/prd/"}},
        },
    },
    # Settings from a variable, referenced by a resource
    "settings-reference": {
        "name": "s",
        "variables": {"root": "/foo/"},
        "settings": {"workspace_root": "${vars.root}"},
        "resources": {
            "databricks_notebooks": {
                "nb": {
                    "source": "./nb.py",
                    "path": "${settings.workspace_root}notebooks/nb.py",
                }
            }
        },
        "environments": {"dev": {}, "prd": {"variables": {"root": "/prd/"}}},
    },
    # Stack name from variables: feeds the default workspace root
    "stack-name-variables": {
        "name": "stack-${vars.v0}-${vars.v1}",
        "variables": {"v0": "value0", "v1": "value1"},
        "resources": {
            "databricks_notebooks": {"nb": {"source": "./nb.py"}},
            "databricks_catalogs": {"cat": {"name": "cat_${vars.v1}"}},
        },
        "environments": {
            "dev": {"variables": {"v1": "dev"}},
            "prd": {"variables": {"v1": "prd"}},
        },
    },
    # `user_root` (from a variable) and `${current_user.x}`
    "user-root-current-user": {
        "name": "s",
        "variables": {"root": "/Workspace/default/"},
        "settings": {"workspace_root": "${vars.root}"},
        "resources": {
            "providers": {"databricks": {"host": "https://mock.databricks.com"}},
            "databricks_notebooks": {"nb": {"source": "./nb.py"}},
            "databricks_schemas": {
                "sandbox": {
                    "name": "sandbox_${current_user.short_name}",
                    "catalog_name": "dev",
                }
            },
        },
        "environments": {
            "dev": {"variables": {"root": "user_root"}},
            "prd": {"variables": {"root": "/Workspace/prd/"}},
        },
    },
    # File content rendered with the environment variables
    "render-vars": {
        "name": "s",
        "variables": {"catalog": "default_cat"},
        "resources": {
            "databricks_workspacefiles": {
                "app": {
                    "source": "./tests/data/render_vars.json",
                    "path": "/apps/app.json",
                    "render_vars": True,
                }
            }
        },
        "environments": {
            "dev": {"variables": {"catalog": "dev_cat"}},
            "prd": {"variables": {"catalog": "prd_cat"}},
        },
    },
    # Overrides with field aliases (`path` of a notebook) and of a pipeline
    # orchestrator, and a pipeline `nodes` list replaced (changes the DAG)
    "overrides-pipeline-aliases": {
        "name": "s",
        "resources": {
            "databricks_notebooks": {"nb": {"source": "./nb.py", "path": "/a/nb.py"}},
            "pipelines": {
                "pl": {
                    "name": "pl",
                    "orchestrator": {
                        "type": "LAKEFLOW_JOB",
                        "serverless_environment_version": "3",
                    },
                    "nodes": [
                        {"name": "brz", "sinks": [{"table_name": "brz", **_SINK}]},
                        {
                            "name": "slv",
                            "sources": [{"node_name": "brz"}],
                            "sinks": [{"table_name": "slv", **_SINK}],
                        },
                    ],
                }
            },
        },
        "variables": {"catalog": "dev"},
        "environments": {
            "dev": {
                "resources": {
                    "databricks_notebooks": {"nb": {"path": "/b/nb.py"}},
                    "pipelines": {"pl": {"orchestrator": {"max_concurrent_runs": 2}}},
                }
            },
            "prd": {
                "resources": {
                    "pipelines": {
                        "pl": {
                            "nodes": [
                                {
                                    "name": "gld",
                                    "sinks": [{"table_name": "gld", **_SINK}],
                                }
                            ]
                        }
                    }
                }
            },
        },
    },
    # Resource variables built from stack variables with an expression,
    # expressions with lookups, and variables referencing variables
    "expressions": {
        "name": "s",
        "variables": {
            "env": "dev",
            "catalog": "default",
            "user": "laktory",
            "prefix": "${vars.user}-${vars.env}",
            "sizes": {"dev": 2, "prd": 4},
        },
        "resources": {
            "databricks_clusters": {
                "cl": {
                    "cluster_name": "${vars.prefix}",
                    "spark_version": "16.4.x-scala2.12",
                    "node_type_id": "xs",
                    "num_workers": "${{ vars.sizes[vars.env] }}",
                    "autotermination_minutes": "${{ 60 if vars.env == 'prd' else 10 }}",
                    "custom_tags": {
                        "catalog": "${vars.catalog}",
                        "catalog_local": "${vars.catalog_local}",
                    },
                    "variables": {"catalog_local": "${{vars.catalog + '_local'}}"},
                }
            }
        },
        "environments": {
            "dev": {"variables": {"catalog": "sandbox"}},
            "prd": {"variables": {"env": "prd", "catalog": "prod"}},
        },
    },
    # Expressions using the pipeline and node models, run-time parameters
    "pipeline-model-expressions": {
        "name": "s",
        "variables": {"catalog": "dev"},
        "resources": {
            "pipelines": {
                "pl": {
                    "name": "pl-${vars.catalog}",
                    "orchestrator": {
                        "type": "LAKEFLOW_JOB",
                        "serverless_environment_version": "3",
                        "name": "job-${{ pipeline.name }}",
                    },
                    "parameters": {"client": {}, "region": {"default": "eu"}},
                    "nodes": [
                        {
                            "name": "brz",
                            "sources": [{"table_name": "x.y.src"}],
                            "sinks": [
                                {
                                    "catalog_name": "${vars.catalog}",
                                    "schema_name": "${{ pipeline_node.name }}",
                                    "table_name": "${params.client}_${{ pipeline.name }}",
                                }
                            ],
                        },
                        {
                            "name": "slv",
                            "primary_keys": ["id"],
                            "sources": [{"node_name": "brz"}],
                            "sinks": [
                                {
                                    "catalog_name": "${vars.catalog}",
                                    "schema_name": "s",
                                    "table_name": "slv_${params.region}",
                                    "mode": "MERGE",
                                    "merge_cdc_options": {
                                        "primary_keys": "${{ pipeline_node.primary_keys }}"
                                    },
                                }
                            ],
                        },
                    ],
                }
            }
        },
        "environments": {"dev": {}, "prd": {"variables": {"catalog": "prd"}}},
    },
    # A whole orchestrator from a variable, its type by environment, with a
    # source variable resolving to an upstream node
    "pipeline-orchestrator-variable": {
        "name": "s",
        "variables": {
            "src": {"node_name": "brz"},
            "orchestrator": {
                "type": "LAKEFLOW_JOB",
                "serverless_environment_version": "3",
            },
        },
        "resources": {
            "pipelines": {
                "pl": {
                    "name": "pl",
                    "orchestrator": "${vars.orchestrator}",
                    "nodes": [
                        {
                            "name": "brz",
                            "sources": [{"table_name": "x.y.src"}],
                            "sinks": [{"table_name": "brz", **_SINK}],
                        },
                        {
                            "name": "slv",
                            "sources": ["${vars.src}"],
                            "sinks": [{"table_name": "slv", **_SINK}],
                        },
                    ],
                }
            }
        },
        "environments": {
            "dev": {
                "variables": {
                    "catalog": "dev",
                    "orchestrator": {"type": "SPARK_DECLARATIVE_PIPELINE"},
                }
            },
            "prd": {"variables": {"catalog": "prd"}},
        },
    },
    # Source with an explicit `type` (#628), VIEW sink with a transformer
    # from a variable
    "pipeline-source-type-view": {
        "name": "s",
        "variables": {"t": {"nodes": [{"expr": "SELECT * FROM {sources.src}"}]}},
        "resources": {
            "pipelines": {
                "pl": {
                    "name": "pl",
                    "nodes": [
                        {
                            "name": "brz",
                            "sources": [
                                {
                                    "type": "CUSTOM",
                                    "custom_reader": "tests.datasources.test_customdatasource._read_polars",
                                }
                            ],
                            "sinks": [{"schema_name": "default", "table_name": "brz"}],
                        },
                        {
                            "name": "slv",
                            "sources": [{"table_name": "src"}],
                            "transformer": "${vars.t}",
                            "sinks": [{"table_name": "slv", "table_type": "VIEW"}],
                        },
                    ],
                }
            }
        },
        "environments": {
            "dev": {},
            "prd": {
                "variables": {"t": {"nodes": [{"expr": "SELECT a FROM {sources.src}"}]}}
            },
        },
    },
}

# CLI `--var` values, overriding the stack and environment variables
CLI_VARS = {
    "tests/data/stack.yaml": {"node_type_id": "Standard_DS5_v2"},
    "variables-scoping": {"env": "cli", "owner": "cli-owner"},
    "settings-variables": {"root": "/Workspace/cli/"},
    "user-root-current-user": {"root": "user_root"},
    "pipeline-placeholder-items": {"sink": {"table_name": "cli", **_SINK}},
    "pipeline-orchestrator-variable": {
        "orchestrator": {"type": "SPARK_DECLARATIVE_PIPELINE"}
    },
    "render-vars": {"catalog": "cli_cat"},
}


def _all_stacks() -> dict[str, dict]:
    stacks = {filepath: _load(filepath) for filepath in STACK_FILES}
    return {**stacks, **INLINE_STACKS}


STACKS = _all_stacks()

# Known bugs of the current path: (test, stack) -> reason
XFAIL = {
    ("models", "laktory/resources/quickstart-stacks/unity-catalog/stack.yaml"): (
        "Group / User `additional_core_resources` set the `principal_id` of "
        "their workspace permission assignments: the model changes when its "
        "core resources are first read (A20)"
    ),
}


def _cases(test: str):
    for name, raw in STACKS.items():
        marks = []
        if (test, name) in XFAIL:
            marks = [pytest.mark.xfail(reason=XFAIL[test, name], strict=True)]
        for env_name in [None, *(raw.get("environments") or {})]:
            yield pytest.param(
                name, env_name, None, id=f"{name}-{env_name}", marks=marks
            )
            if name in CLI_VARS:
                yield pytest.param(
                    name,
                    env_name,
                    CLI_VARS[name],
                    id=f"{name}-{env_name}-cli",
                    marks=marks,
                )


def _stacks():
    for name in STACKS:
        marks = []
        if ("models", name) in XFAIL:
            marks = [pytest.mark.xfail(reason=XFAIL["models", name], strict=True)]
        yield pytest.param(name, id=name, marks=marks)


@pytest.fixture(autouse=True)
def _deploy_context(monkeypatch, tmp_path):
    """Offline deployment context: a stubbed current user, mock credentials,
    and a temporary build root."""
    user = SimpleNamespace(user_name="jane.doe@okube.ai", display_name="Jane Doe")
    monkeypatch.setattr(current_user, "user_name", user.user_name)
    monkeypatch.setattr(current_user, "display_name", user.display_name)
    monkeypatch.setattr(
        stack_module,
        "_resolve_databricks_provider_and_user",
        lambda env: (object(), None, user),
    )
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    monkeypatch.delenv(_WORKSPACE_ROOT_ENV_VAR, raising=False)
    monkeypatch.setattr(settings, "build_root", str(tmp_path / "build"))
    # Inline stacks reference files relative to the repository root
    monkeypatch.chdir(ROOT)


@pytest.mark.parametrize("name,env_name,vars", list(_cases("models")))
def test_resolve_then_validate(name, env_name, vars):
    raw = STACKS[name]
    initial = settings.model_dump()
    current = current_path(raw, env_name, vars)
    assert compare(current, raw, env_name, vars) == []
    _reset_settings(initial)


@pytest.mark.parametrize("name,env_name,vars", list(_cases("terraform")))
def test_resolve_then_validate_terraform(monkeypatch, name, env_name, vars):
    if name in STACK_FILES:
        # Resource files (e.g. a Python package) are relative to the stack
        monkeypatch.chdir((ROOT / name).parent)
    assert compare_terraform(STACKS[name], env_name, vars) == []


@pytest.mark.parametrize("name", list(_stacks()))
def test_resolve_then_validate_shared_stack(name):
    """Every environment built from the same stack, after a first injection
    (cached), matches its reference: nothing leaks between environments, and
    nothing is served stale from the cache."""
    raw = STACKS[name]
    stack = Stack.model_validate(copy.deepcopy(raw))
    stack.inject_vars()
    envs = list(raw.get("environments") or {})
    initial = settings.model_dump()
    for env_name in [*envs, None, *envs]:
        current = stack.get_env(env_name).inject_vars()
        assert compare(current, raw, env_name) == [], env_name
        _reset_settings(initial)
