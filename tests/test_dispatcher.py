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
