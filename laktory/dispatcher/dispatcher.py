from typing import TYPE_CHECKING

from laktory.dispatcher.databricksjobrunner import DatabricksJobRunner
from laktory.dispatcher.databrickspipelinerunner import DatabricksPipelineRunner
from laktory.models.stacks.stack import Stack

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient


class Dispatcher:
    """
    The dispatcher is a manager that can be used to run and monitor remote jobs
    and DLT pipelines defined in a stack. It is generally used through Laktory
    CLI `run` command, but may be used directly in scripts and python
    programs.

    Parameters
    ----------
    stack
        Stack object
    env
        Selected environment
    vars
        Variables overriding the stack and environment variables, e.g. the
        `--var` / `--var-file` of `laktory run`.

    Examples
    --------
    ```py tag:skip-run
    from laktory import Dispatcher
    from laktory import models

    with open("./stack.yaml", encoding="utf-8") as fp:
        stack = models.Stack.model_validate_yaml(fp)

    dispatcher = Dispatcher(stack=stack)
    dispatcher.get_resource_ids()
    pl = dispatcher.resources["pl-stock-prices"]
    job = dispatcher.resources["job-stock-prices"]

    # Run pipeline
    pl.run(current_run_action="WAIT", full_refresh=False)

    # Run job
    job.run(current_run_action="CANCEL")
    ```
    """

    def __init__(self, stack: Stack = None, env: str = None, vars: dict = None):
        self.stack = stack
        self._env = env
        self.vars = vars
        self._wc = None
        self._env_stack = None
        self.resources = {}

        self.init_resources()

    @property
    def env_stack(self) -> Stack:
        """
        Stack of the selected environment as deployed: `vars` merged,
        `settings.workspace_root` and `${current_user.x}` resolved and
        variables injected, as in `Stack.to_terraform()`.
        """
        if self._env_stack is None:
            self._env_stack, _ = self.stack._get_resolved_env(self.env, vars=self.vars)
        return self._env_stack

    def init_resources(self):
        """
        Set resource for each of the resources defined in the stack. Names are
        read from the stack of the selected environment, with variables
        injected, so they match the deployed resources.
        """

        from laktory.models.pipeline.orchestrators.lakeflowdeclarativepipelineorchestrator import (
            LakeflowDeclarativePipelineOrchestrator,
        )
        from laktory.models.pipeline.orchestrators.lakeflowjoborchestrator import (
            LakeflowJobOrchestrator,
        )

        self.resources = {}
        resources = self.env_stack.resources

        for k, pl in resources.pipelines.items():
            if not pl.resource_options.is_enabled:
                continue

            if isinstance(pl.orchestrator, LakeflowDeclarativePipelineOrchestrator):
                self.resources[pl.orchestrator.name] = DatabricksPipelineRunner(
                    dispatcher=self, name=pl.orchestrator.name
                )

            if isinstance(pl.orchestrator, LakeflowJobOrchestrator):
                self.resources[pl.orchestrator.name] = DatabricksJobRunner(
                    dispatcher=self, name=pl.orchestrator.name
                )

        for k, pl in resources.databricks_pipelines.items():
            if not pl.resource_options.is_enabled:
                continue
            self.resources[pl.name] = DatabricksPipelineRunner(
                dispatcher=self, name=pl.name
            )

        for k, job in resources.databricks_jobs.items():
            if not job.resource_options.is_enabled:
                continue
            self.resources[job.name] = DatabricksJobRunner(
                dispatcher=self, name=job.name
            )

    # ----------------------------------------------------------------------- #
    # Environment                                                             #
    # ----------------------------------------------------------------------- #

    @property
    def env(self) -> str:
        """Selected environment"""
        return self._env

    @env.setter
    def env(self, value):
        """Set environment"""
        self._env = value
        self._wc = None
        self._env_stack = None
        self.init_resources()

    # ----------------------------------------------------------------------- #
    # Workspace Client                                                        #
    # ----------------------------------------------------------------------- #

    @property
    def wc(self) -> "WorkspaceClient":
        """Databricks Workspace Client"""
        from laktory.models.resources.providers.databricksprovider import (
            DatabricksProvider,
        )

        if self._wc is None:
            db_provider = next(
                (
                    _r
                    for r in self.env_stack.resources._get_all(
                        providers_only=True
                    ).values()
                    for _r in r.core_resources
                    if isinstance(_r, DatabricksProvider)
                ),
                None,
            )
            if db_provider is None:
                raise ValueError("No DatabricksProvider found in stack.")
            self._wc = db_provider.workspace_client
        return self._wc

    # ----------------------------------------------------------------------- #
    # Resources                                                               #
    # ----------------------------------------------------------------------- #

    def get_runner(
        self,
        name: str,
        runner_type: type[DatabricksJobRunner] | type[DatabricksPipelineRunner],
    ) -> DatabricksJobRunner | DatabricksPipelineRunner:
        """
        Runner of the job or pipeline `name`.

        Parameters
        ----------
        name:
            Name of the job or pipeline, as deployed (variables resolved)
        runner_type:
            `DatabricksJobRunner` or `DatabricksPipelineRunner`

        Returns
        -------
        :
            Runner

        Raises
        ------
        ValueError
            If the stack has no job or pipeline `name` in the selected
            environment.
        """
        runner = self.resources.get(name)
        if not isinstance(runner, runner_type):
            kind = "job" if runner_type is DatabricksJobRunner else "pipeline"
            names = sorted(
                k for k, r in self.resources.items() if isinstance(r, runner_type)
            )
            env = f" in environment '{self.env}'" if self.env else ""
            raise ValueError(
                f"No Databricks {kind} '{name}'{env}. Available: "
                f"{', '.join(names) or 'none'}."
            )
        return runner

    def get_resource_ids(self, env=None):
        """
        Get resource ids for each of the resources defined in the stack in the
        provided environment `env`.
        """
        if env is not None:
            self.env = env

        for r in self.resources.values():
            r.get_id()

    # ----------------------------------------------------------------------- #
    # Run                                                                     #
    # ----------------------------------------------------------------------- #

    def run_databricks_job(self, job_name: str, *args, **kwargs):
        """
        Run job with name `job_name`

        Parameters
        ----------
        job_name:
            Name of the job
        *args:
            Arguments passed to `JobRunner.run()`
        **kwargs:
            Keyword arguments passed to `JobRunner.run()`
        """
        job = self.get_runner(job_name, DatabricksJobRunner)
        job.run(*args, **kwargs)

    def run_databricks_pipeline(self, pipeline_name: str, *args, **kwargs):
        """
        Run Databricks pipeline with name `pipeline_name`

        Parameters
        ----------
        pipeline_name:
            Name of the Databricks pipeline
        *args:
            Arguments passed to `JobRunner.run()`
        **kwargs:
            Keyword arguments passed to `JobRunner.run()`
        """
        pl = self.get_runner(pipeline_name, DatabricksPipelineRunner)
        pl.run(*args, **kwargs)
