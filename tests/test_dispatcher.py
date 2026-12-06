from pathlib import Path

import pytest

from laktory import models
from laktory._version import VERSION
from laktory.dispatcher import Dispatcher
from laktory.dispatcher.databricksjobrunner import DatabricksJobRunner
from laktory.dispatcher.databrickspipelinerunner import DatabricksPipelineRunner

root = Path(__file__).parent


@pytest.fixture
def stack():
    with open(root / "data/stack.yaml", "r") as fp:
        stack = models.Stack.model_validate_yaml(fp)

    stack.terraform.backend = {
        "azurerm": {
            "resource_group_name": "o3-rg-laktory-dev",
            "storage_account_name": "o3stglaktorydev",
            "container_name": "unit-testing",
            "key": "terraform/dev.terraform.tfstate",
        }
    }

    return stack


def test_workspace_client(monkeypatch, stack):
    tstack = stack.model_copy()
    tstack.iac_backend = "terraform"

    # Using a dummy host results in taking a long time (minutes)
    # to resolve host metadata. We use an actual one.
    host = "https://adb-2211091707396001.1.azuredatabricks.net"

    monkeypatch.setenv("DATABRICKS_HOST", host)
    monkeypatch.setenv("DATABRICKS_TOKEN", "my-token")

    for _stack in [stack, tstack]:
        dispatcher = Dispatcher(stack=_stack)
        wc = dispatcher.wc
        assert f"okube-laktory/{VERSION}" in wc.config.user_agent
        assert wc.config.host == host
        assert wc.config.token == "my-token"


def test_resources(stack):
    dispatcher = Dispatcher(stack)

    # Names are resolved: `${vars.workflow_name}` from the pipeline variables
    assert list(dispatcher.resources.keys()) == [
        "pl-stock-prices-ut-stack",
        "job-stock-prices-ut-stack",
    ]
    job = dispatcher.resources["job-stock-prices-ut-stack"]
    ldp = dispatcher.resources["pl-stock-prices-ut-stack"]

    assert job.model_dump() == {"name": "job-stock-prices-ut-stack", "id": None}
    assert ldp.model_dump() == {"name": "pl-stock-prices-ut-stack", "id": None}


def get_vars_stack():
    return models.Stack(
        name="s",
        variables={"env": "default"},
        resources={
            "pipelines": {
                "pl-job": {
                    "name": "pl-job-${vars.env}",
                    "orchestrator": {
                        "type": "LAKEFLOW_JOB",
                        "name": "job-${{ pipeline.name }}",
                        "serverless_environment_version": "3",
                    },
                    "nodes": [
                        {
                            "name": "brz",
                            "source": {"table_name": "brz_source"},
                        }
                    ],
                },
                "pl-ldp": {
                    "name": "pl-ldp-${vars.env}",
                    "orchestrator": {"type": "LAKEFLOW_DECLARATIVE_PIPELINE"},
                    "nodes": [
                        {
                            "name": "brz",
                            "source": {"table_name": "brz_source"},
                            "sinks": [{"table_name": "brz", "schema_name": "s"}],
                        }
                    ],
                },
            },
            "databricks_jobs": {
                "job-x": {"name": "job-x-${vars.env}"},
            },
            "databricks_pipelines": {
                "dlt-x": {"name": "dlt-x-${vars.env}"},
            },
        },
        environments={
            "dev": {
                "variables": {"env": "dev"},
                "resources": {"databricks_jobs": {"job-x": {"name": "job-x-dev-o"}}},
            },
            "prd": {"variables": {"env": "prd"}},
        },
    )


def test_dispatcher_resource_names():
    """Runners are keyed on the resolved names of the selected environment,
    including names from variables, expressions and environment overrides."""
    dispatcher = Dispatcher(stack=get_vars_stack(), env="dev")
    resources = dispatcher.resources

    assert sorted(resources) == [
        "dlt-x-dev",
        "job-pl-job-dev",
        "job-x-dev-o",
        "pl-ldp-dev",
    ]
    assert isinstance(resources["job-pl-job-dev"], DatabricksJobRunner)
    assert isinstance(resources["job-x-dev-o"], DatabricksJobRunner)
    assert isinstance(resources["pl-ldp-dev"], DatabricksPipelineRunner)
    assert isinstance(resources["dlt-x-dev"], DatabricksPipelineRunner)
    for k, r in resources.items():
        assert r.name == k


def test_dispatcher_env_change():
    """Changing the environment rebuilds the runners."""
    dispatcher = Dispatcher(stack=get_vars_stack(), env="dev")
    dispatcher.env = "prd"

    assert sorted(dispatcher.resources) == [
        "dlt-x-prd",
        "job-pl-job-prd",
        "job-x-prd",
        "pl-ldp-prd",
    ]

    dispatcher.env = None
    assert "job-pl-job-default" in dispatcher.resources


def test_dispatcher_vars():
    """`vars` (e.g. CLI `--var`) override the stack and environment
    variables, as in `Stack.to_terraform()`."""
    dispatcher = Dispatcher(stack=get_vars_stack(), env="prd", vars={"env": "cli"})
    assert sorted(dispatcher.resources) == [
        "dlt-x-cli",
        "job-pl-job-cli",
        "job-x-cli",
        "pl-ldp-cli",
    ]


def test_dispatcher_current_user(monkeypatch):
    """`${current_user.x}` in a name is resolved, as in
    `Stack.to_terraform()`."""
    from types import SimpleNamespace

    from laktory._current_user import current_user
    from laktory.models.stacks import stack as stack_module

    user = SimpleNamespace(user_name="jane.doe@okube.ai", display_name="Jane Doe")
    monkeypatch.setattr(current_user, "user_name", current_user.user_name)
    monkeypatch.setattr(current_user, "display_name", current_user.display_name)
    monkeypatch.setattr(
        stack_module,
        "_resolve_databricks_provider_and_user",
        lambda env: (object(), None, user),
    )

    stack = models.Stack(
        name="s",
        resources={
            "databricks_jobs": {
                "job": {"name": "job-${current_user.short_name}"},
            },
        },
    )
    dispatcher = Dispatcher(stack=stack)
    assert list(dispatcher.resources) == ["job-jane_doe"]


def test_dispatcher_get_runner():
    """An unknown name, or the name of a resource of the other kind, is a
    `ValueError` listing the available names."""
    dispatcher = Dispatcher(stack=get_vars_stack(), env="dev")

    assert dispatcher.get_runner("job-x-dev-o", DatabricksJobRunner).name == (
        "job-x-dev-o"
    )
    assert dispatcher.get_runner("pl-ldp-dev", DatabricksPipelineRunner).name == (
        "pl-ldp-dev"
    )

    with pytest.raises(ValueError) as e:
        dispatcher.run_databricks_job("job-x-${vars.env}")
    assert str(e.value) == (
        "No Databricks job 'job-x-${vars.env}' in environment 'dev'. "
        "Available: job-pl-job-dev, job-x-dev-o."
    )

    with pytest.raises(ValueError) as e:
        dispatcher.run_databricks_pipeline("job-x-dev-o")
    assert str(e.value) == (
        "No Databricks pipeline 'job-x-dev-o' in environment 'dev'. "
        "Available: dlt-x-dev, pl-ldp-dev."
    )
