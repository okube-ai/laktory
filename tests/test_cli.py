from pathlib import Path
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

from laktory._settings import settings
from laktory._version import VERSION
from laktory.cli import app
from laktory.cli._common import parse_cli_vars

runner = CliRunner()
root = Path(__file__).parent
stack_filepath = str(root / "data" / "stack.yaml")


# --------------------------------------------------------------------------- #
# parse_cli_vars                                                               #
# --------------------------------------------------------------------------- #


def test_parse_cli_vars_empty(tmp_path):
    assert parse_cli_vars([], None, str(tmp_path)) == {}


def test_parse_cli_vars_inline(tmp_path):
    result = parse_cli_vars(["profile=MY_PROFILE", "env=dev"], None, str(tmp_path))
    assert result == {"profile": "MY_PROFILE", "env": "dev"}


def test_parse_cli_vars_value_with_equals(tmp_path):
    # value itself contains '=' - only split on first '='
    result = parse_cli_vars(["conn=host=localhost"], None, str(tmp_path))
    assert result == {"conn": "host=localhost"}


def test_parse_cli_vars_explicit_file(tmp_path):
    var_file = tmp_path / "vars.yaml"
    var_file.write_text("profile: MY_PROFILE\nnum_workers: 4\n")
    result = parse_cli_vars([], str(var_file), str(tmp_path))
    assert result == {"profile": "MY_PROFILE", "num_workers": 4}


def test_parse_cli_vars_complex_values(tmp_path):
    var_file = tmp_path / "vars.yaml"
    var_file.write_text(
        "cluster:\n  node_type: ds3\n  workers: 4\ntags:\n  - a\n  - b\n"
    )
    result = parse_cli_vars([], str(var_file), str(tmp_path))
    assert result == {"cluster": {"node_type": "ds3", "workers": 4}, "tags": ["a", "b"]}


def test_parse_cli_vars_auto_discover_base(tmp_path):
    (tmp_path / "variables.yaml").write_text("profile: base_profile\n")
    result = parse_cli_vars([], None, str(tmp_path))
    assert result == {"profile": "base_profile"}


def test_parse_cli_vars_auto_discover_env_wins(tmp_path):
    (tmp_path / "variables.yaml").write_text("profile: base_profile\n")
    (tmp_path / "variables.dev.yaml").write_text("profile: dev_profile\n")
    result = parse_cli_vars([], None, str(tmp_path), env="dev")
    assert result == {"profile": "dev_profile"}


def test_parse_cli_vars_auto_discover_env_fallback(tmp_path):
    # variables.dev.yaml absent → falls back to variables.yaml
    (tmp_path / "variables.yaml").write_text("profile: base_profile\n")
    result = parse_cli_vars([], None, str(tmp_path), env="dev")
    assert result == {"profile": "base_profile"}


def test_parse_cli_vars_inline_overrides_file(tmp_path):
    var_file = tmp_path / "vars.yaml"
    var_file.write_text("profile: file_profile\nenv: staging\n")
    result = parse_cli_vars(["profile=cli_profile"], str(var_file), str(tmp_path))
    assert result["profile"] == "cli_profile"
    assert result["env"] == "staging"


# --------------------------------------------------------------------------- #
# version                                                                      #
# --------------------------------------------------------------------------- #


def test_version():
    result = runner.invoke(app, ["version"])
    assert result.exit_code == 0
    assert VERSION in result.output


def test_version_flag():
    result = runner.invoke(app, ["--version"])
    assert result.exit_code == 0
    assert VERSION in result.output


# --------------------------------------------------------------------------- #
# validate                                                                     #
# --------------------------------------------------------------------------- #


def test_validate_dev(monkeypatch, tmp_path):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    monkeypatch.setattr(settings, "build_root", str(tmp_path))
    result = runner.invoke(
        app, ["validate", "--env", "dev", "--filepath", stack_filepath]
    )
    assert result.exit_code == 0


def test_validate_prod(monkeypatch, tmp_path):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    monkeypatch.setattr(settings, "build_root", str(tmp_path))
    result = runner.invoke(
        app, ["validate", "--env", "prod", "--filepath", stack_filepath]
    )
    assert result.exit_code == 0


def test_validate_default_env(monkeypatch, tmp_path):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    monkeypatch.setattr(settings, "build_root", str(tmp_path))
    result = runner.invoke(app, ["validate", "--filepath", stack_filepath])
    assert result.exit_code == 0


def test_validate_missing_file():
    result = runner.invoke(app, ["validate", "--filepath", "/nonexistent/stack.yaml"])
    assert result.exit_code != 0


def test_validate_malformed_yaml(tmp_path):
    bad = tmp_path / "stack.yaml"
    bad.write_text("name: test\norganization: {unclosed\n")
    result = runner.invoke(app, ["validate", "--filepath", str(bad)])
    assert result.exit_code != 0


def test_validate_invalid_model(tmp_path):
    bad = tmp_path / "stack.yaml"
    bad.write_text("name:\n  - not_a_string\norganization: o\n")
    result = runner.invoke(app, ["validate", "--filepath", str(bad)])
    assert result.exit_code != 0


def test_validate_invalid_stack_output(tmp_path, capsys):
    # Validation errors are printed without traceback; `app()` (not CliRunner,
    # which bypasses `LaktoryTyper.__call__`)
    bad = tmp_path / "stack.yaml"
    bad.write_text(
        """
name: s
resources:
  pipelines:
    pl:
      name: pl
      nodes:
        - name: brz
          sinks:
            - table_name: brz
              modee: APPEND
"""
    )
    with pytest.raises(SystemExit) as excinfo:
        app(["validate", "--filepath", str(bad)])
    assert excinfo.value.code == 1
    err = capsys.readouterr().err
    assert err.startswith(f"Invalid stack '{bad}': 1 validation error")
    assert "resources.pipelines.pl.nodes.0.sinks.0.UnityCatalogDataSink.modee" in err
    assert "Extra inputs are not permitted (got 'APPEND')" in err
    assert "errors.pydantic.dev" not in err


def test_validate_invalid_env_override_output(tmp_path, capsys):
    bad = tmp_path / "stack.yaml"
    bad.write_text(
        """
name: s
resources:
  databricks_catalogs:
    cat:
      name: cat
environments:
  dev:
    resources:
      databricks_catalogs:
        cat:
          commment: dev
"""
    )
    with pytest.raises(SystemExit) as excinfo:
        app(["validate", "--env", "dev", "--filepath", str(bad)])
    assert excinfo.value.code == 1
    err = capsys.readouterr().err
    assert err.startswith(f"Invalid stack '{bad}': 1 validation error")
    assert "environments.dev.resources.databricks_catalogs.cat.commment" in err


def test_non_stack_validation_error_traceback(monkeypatch, tmp_path):
    # A validation error not raised by reading or building the stack (e.g. a
    # model built at runtime) is not reported as an invalid stack
    from pydantic import BaseModel
    from pydantic import ValidationError

    from laktory.cli._common import CLIController

    class Runtime(BaseModel):
        x: int

    def validate(self):
        Runtime(x="not an int")

    monkeypatch.setattr(CLIController, "validate_stack", validate)
    stack = tmp_path / "stack.yaml"
    stack.write_text("name: s\n")
    with pytest.raises(ValidationError):
        app(["validate", "--filepath", str(stack)])


def test_build_validation_error_traceback(monkeypatch, tmp_path):
    # A validation error raised while building the stack, other than an
    # environment override error, is not reported as an invalid stack
    from pydantic import BaseModel
    from pydantic import ValidationError

    from laktory.models import Stack

    class Runtime(BaseModel):
        x: int

    def to_terraform(self, *args, **kwargs):
        Runtime(x="not an int")

    monkeypatch.setattr(Stack, "to_terraform", to_terraform)
    stack = tmp_path / "stack.yaml"
    stack.write_text("name: s\n")
    with pytest.raises(ValidationError):
        app(["validate", "--filepath", str(stack)])


def test_validate_bad_env(monkeypatch, tmp_path):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    monkeypatch.setattr(settings, "build_root", str(tmp_path))
    result = runner.invoke(
        app, ["validate", "--env", "nonexistent", "--filepath", stack_filepath]
    )
    assert result.exit_code != 0


def test_validate_with_var(monkeypatch, tmp_path):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    monkeypatch.setattr(settings, "build_root", str(tmp_path))
    with patch("laktory.cli._validate.CLIController") as MockController:
        MockController.return_value.env = "dev"
        MockController.return_value.cli_vars = {"workflow_name": "my-wf"}
        MockController.return_value.stack.to_terraform.return_value = None
        result = runner.invoke(
            app,
            [
                "validate",
                "--env",
                "dev",
                "--filepath",
                stack_filepath,
                "--var",
                "workflow_name=my-wf",
            ],
        )
    assert result.exit_code == 0
    _, kwargs = MockController.call_args
    assert kwargs.get("var_list") == ["workflow_name=my-wf"]


def test_validate_with_var_file(monkeypatch, tmp_path):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    monkeypatch.setattr(settings, "build_root", str(tmp_path))
    var_file = str(tmp_path / "vars.yaml")
    with patch("laktory.cli._validate.CLIController") as MockController:
        MockController.return_value.env = "dev"
        MockController.return_value.cli_vars = {}
        MockController.return_value.stack.to_terraform.return_value = None
        result = runner.invoke(
            app,
            [
                "validate",
                "--env",
                "dev",
                "--filepath",
                stack_filepath,
                "--var-file",
                var_file,
            ],
        )
    assert result.exit_code == 0
    _, kwargs = MockController.call_args
    assert kwargs.get("var_file_path") == var_file


# --------------------------------------------------------------------------- #
# build                                                                        #
# --------------------------------------------------------------------------- #


def test_build(monkeypatch, tmp_path):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    monkeypatch.setattr(settings, "build_root", str(tmp_path))
    result = runner.invoke(app, ["build", "--env", "dev", "--filepath", stack_filepath])
    assert result.exit_code == 0


# --------------------------------------------------------------------------- #
# init / preview / deploy / destroy  (terraform-mocked)                       #
# --------------------------------------------------------------------------- #


def test_init(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    with patch("laktory.cli._init.CLIController") as MockController:
        mock_instance = MockController.return_value
        mock_instance.iac_backend = "terraform"
        result = runner.invoke(
            app, ["init", "--env", "dev", "--filepath", stack_filepath]
        )
    assert result.exit_code == 0
    mock_instance.terraform_call.assert_called_once_with("init")


def test_preview(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    with patch("laktory.cli._preview.CLIController") as MockController:
        mock_instance = MockController.return_value
        mock_instance.iac_backend = "terraform"
        result = runner.invoke(
            app, ["preview", "--env", "dev", "--filepath", stack_filepath]
        )
    assert result.exit_code == 0
    mock_instance.terraform_call.assert_called_once_with("plan")


def test_deploy(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    with patch("laktory.cli._deploy.CLIController") as MockController:
        mock_instance = MockController.return_value
        mock_instance.iac_backend = "terraform"
        result = runner.invoke(
            app, ["deploy", "--env", "dev", "--filepath", stack_filepath]
        )
    assert result.exit_code == 0
    mock_instance.terraform_call.assert_called_once_with("apply")


def test_deploy_auto_approve(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    with patch("laktory.cli._deploy.CLIController") as MockController:
        mock_instance = MockController.return_value
        mock_instance.iac_backend = "terraform"
        result = runner.invoke(
            app,
            ["deploy", "--yes", "--env", "dev", "--filepath", stack_filepath],
        )
    assert result.exit_code == 0
    _, kwargs = MockController.call_args
    assert kwargs.get("auto_approve") is True


def test_destroy(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    with patch("laktory.cli._destroy.CLIController") as MockController:
        mock_instance = MockController.return_value
        mock_instance.iac_backend = "terraform"
        result = runner.invoke(
            app, ["destroy", "--env", "dev", "--filepath", stack_filepath]
        )
    assert result.exit_code == 0
    mock_instance.terraform_call.assert_called_once_with("destroy")


# --------------------------------------------------------------------------- #
# run  (Dispatcher-mocked)                                                     #
# --------------------------------------------------------------------------- #


def test_run_job(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    with patch("laktory.cli._run.Dispatcher") as MockDispatcher:
        mock_dispatcher = MockDispatcher.return_value
        result = runner.invoke(
            app,
            [
                "run",
                "--env",
                "dev",
                "--filepath",
                stack_filepath,
                "--databricks-job",
                "job-stock-prices-ut-stack",
            ],
        )
    assert result.exit_code == 0
    mock_dispatcher.get_resource_ids.assert_called_once()
    mock_dispatcher.run_databricks_job.assert_called_once_with(
        job_name="job-stock-prices-ut-stack",
        timeout=1200,
        raise_exception=True,
        current_run_action="WAIT",
        job_parameters=None,
        only=None,
    )


def test_run_pipeline(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    with patch("laktory.cli._run.Dispatcher") as MockDispatcher:
        mock_dispatcher = MockDispatcher.return_value
        result = runner.invoke(
            app,
            [
                "run",
                "--env",
                "dev",
                "--filepath",
                stack_filepath,
                "--databricks-pipeline",
                "pl-stock-prices-ut-stack",
            ],
        )
    assert result.exit_code == 0
    mock_dispatcher.get_resource_ids.assert_called_once()
    mock_dispatcher.run_databricks_pipeline.assert_called_once_with(
        pipeline_name="pl-stock-prices-ut-stack",
        timeout=1200,
        raise_exception=True,
        current_run_action="WAIT",
        full_refresh=False,
    )


def test_run_full_refresh(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    with patch("laktory.cli._run.Dispatcher") as MockDispatcher:
        mock_dispatcher = MockDispatcher.return_value
        result = runner.invoke(
            app,
            [
                "run",
                "--env",
                "dev",
                "--filepath",
                stack_filepath,
                "--databricks-pipeline",
                "pl-stock-prices-ut-stack",
                "--refresh",
                "full",
            ],
        )
    assert result.exit_code == 0
    _, kwargs = mock_dispatcher.run_databricks_pipeline.call_args
    assert kwargs.get("full_refresh") is True


def test_run_no_target(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    with patch("laktory.cli._run.Dispatcher"):
        result = runner.invoke(
            app,
            ["run", "--env", "dev", "--filepath", stack_filepath],
        )
    assert result.exit_code != 0


def test_run_both_targets(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "mock-host")
    monkeypatch.setenv("DATABRICKS_TOKEN", "mock-token")
    with patch("laktory.cli._run.Dispatcher"):
        result = runner.invoke(
            app,
            [
                "run",
                "--env",
                "dev",
                "--filepath",
                stack_filepath,
                "--databricks-job",
                "job-stock-prices-ut-stack",
                "--databricks-pipeline",
                "pl-stock-prices-ut-stack",
            ],
        )
    assert result.exit_code != 0


# --------------------------------------------------------------------------- #
# run                                                                          #
# --------------------------------------------------------------------------- #


class _Dispatcher:
    """Stand-in for the Dispatcher, recording the runs"""

    calls = []

    def __init__(self, *args, **kwargs):
        pass

    def get_runner(self, *args):
        pass

    def get_resource_ids(self):
        pass

    def run_databricks_job(self, **kwargs):
        _Dispatcher.calls.append(("job", kwargs))

    def run_databricks_pipeline(self, **kwargs):
        _Dispatcher.calls.append(("pipeline", kwargs))


def _run(*args):
    _Dispatcher.calls = []
    with (
        patch("laktory.cli._run.CLIController"),
        patch("laktory.cli._run.Dispatcher", _Dispatcher),
    ):
        return runner.invoke(app, ["run", *args])


def test_run_job_options():
    result = _run("--databricks-job", "job")
    assert result.exit_code == 0, result.output
    assert _Dispatcher.calls[0][1]["job_parameters"] is None
    assert _Dispatcher.calls[0][1]["only"] is None

    result = _run(
        "--databricks-job",
        "job",
        "--refresh",
        "Reset_Only",
        "--reset-mode",
        "drop",
        "--tasks",
        "node-a, node-b",
    )
    assert result.exit_code == 0, result.output
    kind, kwargs = _Dispatcher.calls[0]
    assert kind == "job"
    assert kwargs["job_parameters"] == {"refresh": "RESET_ONLY", "reset_mode": "DROP"}
    assert kwargs["only"] == ["node-a", "node-b"]

    result = _run(
        "--databricks-job", "job", "--refresh", "full", "--reset-mode", "replace"
    )
    assert result.exit_code == 0, result.output
    assert _Dispatcher.calls[0][1]["job_parameters"] == {
        "refresh": "FULL",
        "reset_mode": "REPLACE",
    }


def test_run_job_params():
    result = _run("--databricks-job", "job", "--param", "client=acme", "--param", "x=")
    assert result.exit_code == 0, result.output
    assert _Dispatcher.calls[0][1]["job_parameters"] == {"client": "acme", "x": ""}

    result = _run("--databricks-job", "job", "--refresh", "full", "--param", "client=a")
    assert result.exit_code == 0, result.output
    assert _Dispatcher.calls[0][1]["job_parameters"] == {
        "refresh": "FULL",
        "client": "a",
    }


def test_run_pipeline_options():
    result = _run("--databricks-pipeline", "pl", "--refresh", "full")
    assert result.exit_code == 0, result.output
    assert _Dispatcher.calls[0] == (
        "pipeline",
        {
            "pipeline_name": "pl",
            "timeout": 1200,
            "raise_exception": True,
            "current_run_action": "WAIT",
            "full_refresh": True,
        },
    )


def test_run_refresh_reset_renamed():
    """`--refresh RESET`, renamed `RESET_ONLY` in 0.14.0, fails before starting anything."""
    result = _run("--databricks-job", "job", "--refresh", "RESET")
    assert result.exit_code != 0
    assert "renamed 'RESET_ONLY'" in str(result.exception)
    assert _Dispatcher.calls == []


def test_run_invalid_options():
    cases = [
        (["--databricks-job", "job", "--refresh", "partial"], "is not supported"),
        (["--databricks-job", "job", "--reset-mode", "DROP"], "requires `--refresh"),
        (
            ["--databricks-job", "job", "--refresh", "full", "--reset-mode", "X"],
            "is not supported",
        ),
        (
            ["--databricks-pipeline", "pl", "--refresh", "reset_only"],
            "not supported with",
        ),
        (["--databricks-pipeline", "pl", "--tasks", "a"], "not supported with"),
        (["--databricks-pipeline", "pl", "--param", "a=1"], "not supported with"),
        (["--databricks-job", "job", "--param", "client"], "not formatted as"),
        (["--databricks-job", "job", "--param", "refresh=FULL"], "is reserved"),
    ]
    for args, match in cases:
        result = _run(*args)
        assert result.exit_code != 0
        assert match in str(result.exception)
        assert _Dispatcher.calls == []


def test_run_full_refresh_flag_removed():
    result = _run("--databricks-pipeline", "pl", "--full-refresh")
    assert result.exit_code != 0
    assert "No such option" in result.output


def test_job_runner_parameters():
    from types import SimpleNamespace

    from laktory.dispatcher.databricksjobrunner import DatabricksJobRunner

    calls = {}

    class _Jobs:
        def list_runs(self, **kwargs):
            return []

        def run_now(self, **kwargs):
            calls.update(kwargs)
            return SimpleNamespace(run_id=1)

        def get_run(self, run_id):
            return SimpleNamespace(run_page_url="url")

    job = DatabricksJobRunner(
        name="job", id="1", dispatcher=SimpleNamespace(wc=SimpleNamespace(jobs=_Jobs()))
    )
    job.run(wait=False, job_parameters={"refresh": "full"}, only=["node-a"])
    assert calls == {
        "job_id": "1",
        "job_parameters": {"refresh": "full"},
        "only": ["node-a"],
    }


def _run_stack(tmp_path, *args):
    """Run `laktory run` with the actual Dispatcher on a stack whose job name
    is a variable, without calling Databricks. Returns the result, the names
    of the jobs run and the mocked `get_id`."""
    from laktory.dispatcher.databricksjobrunner import DatabricksJobRunner

    stack_file = tmp_path / "stack.yaml"
    stack_file.write_text(
        """
name: s
resources:
  databricks_jobs:
    job-x:
      name: job-x-${vars.suffix}
variables:
  suffix: base
environments:
  dev:
    variables:
      suffix: dev
"""
    )
    ran = []
    with (
        patch.object(DatabricksJobRunner, "get_id") as get_id,
        patch.object(
            DatabricksJobRunner, "run", lambda self, **kwargs: ran.append(self.name)
        ),
    ):
        result = runner.invoke(
            app, ["run", "--env", "dev", "--filepath", str(stack_file), *args]
        )
    return result, ran, get_id


def test_run_job_cli_vars(tmp_path):
    """`--var` overrides resolve the job name, as when deployed."""
    result, ran, get_id = _run_stack(
        tmp_path, "--databricks-job", "job-x-cli", "--var", "suffix=cli"
    )
    assert result.exit_code == 0, result.output
    assert ran == ["job-x-cli"]
    get_id.assert_called_once()


def test_run_unknown_job(tmp_path):
    """An unknown name fails before any resource id is fetched, listing the
    available names."""
    result, ran, get_id = _run_stack(tmp_path, "--databricks-job", "job-x-base")
    assert result.exit_code != 0
    assert isinstance(result.exception, ValueError)
    assert str(result.exception) == (
        "No Databricks job 'job-x-base' in environment 'dev'. Available: job-x-dev."
    )
    assert ran == []
    get_id.assert_not_called()
