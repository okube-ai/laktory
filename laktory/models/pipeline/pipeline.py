import os
import re
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from typing import ClassVar
from typing import Literal

import networkx as nx
from pydantic import AliasChoices
from pydantic import Field
from pydantic import computed_field
from pydantic import field_serializer
from pydantic import field_validator
from pydantic import model_validator

from laktory._deprecation import warn_deprecated
from laktory._logger import get_logger
from laktory._settings import DEFAULT_DATABRICKS_RUNTIME_ROOT
from laktory._settings import DEFAULT_RUNTIME_ROOT
from laktory._settings import settings
from laktory.models import UnityCatalogDataSink
from laktory.models.basemodel import BaseModel
from laktory.models.dataquality.check import DataQualityCheck
from laktory.models.pipeline._execute import _execute  # noqa: F401
from laktory.models.pipeline._execute import check_legacy_full_refresh
from laktory.models.pipeline._execute import normalize_run_parameters
from laktory.models.pipeline._update_data_profiling_configs import (
    _update_data_profiling_configs,  # noqa: F401
)
from laktory.models.pipeline._update_tables_metadata import (
    _update_tables_metadata,  # noqa: F401
)
from laktory.models.pipeline.orchestrators.airfloworchestrator import (
    AirflowOrchestrator,
)
from laktory.models.pipeline.orchestrators.lakeflowdeclarativepipelineorchestrator import (
    LakeflowDeclarativePipelineOrchestrator,
)
from laktory.models.pipeline.orchestrators.lakeflowjoborchestrator import (
    LakeflowJobOrchestrator,
)
from laktory.models.pipeline.orchestrators.sparkdeclarativepipelineorchestrator import (
    SparkDeclarativePipelineOrchestrator,
)
from laktory.models.pipeline.pipelinenode import PipelineNode
from laktory.models.pipeline.pipelineparameter import PipelineParameter
from laktory.models.pipelinechild import PipelineChild
from laktory.models.resources.virtualterraformresource import VirtualTerraformResource
from laktory.typing import AnyFrame
from laktory.typing import tagged_union

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient
    from plotly.graph_objs import Figure

    from laktory.models.pipeline.pipelineexecutionplan import PipelineExecutionPlan

logger = get_logger(__name__)

PipelineOrchestrator = tagged_union(
    [
        LakeflowJobOrchestrator,
        LakeflowDeclarativePipelineOrchestrator,
        SparkDeclarativePipelineOrchestrator,
        AirflowOrchestrator,
    ],
    lambda data: None,  # selected through `type` only
    "orchestrator",
    nullable=True,
)

# --------------------------------------------------------------------------- #
# Helper Functions                                                            #
# --------------------------------------------------------------------------- #


def str2bool(v):
    return v.lower() in ("yes", "true", "t", "1")


def parse_requirement_name(req: str) -> str | None:
    """
    Extract the package name from a requirement string.
    Returns None if it looks like a non-standard format (e.g., git+).
    """

    # Wheel file
    if req.endswith(".whl") or req.endswith(".wheel"):
        # Match the wheel filename pattern: {name}-{version}-{build?}-{python_tag}-{abi_tag}-{platform_tag}.whl
        # https://peps.python.org/pep-0427/
        filename = os.path.basename(req)
        match = re.match(
            r"^(?P<name>.+?)-\d+\.\d+(?:\.\d+)?(?:[a-zA-Z0-9]*)?-.*\.whl$", filename
        )
        if match:
            return match.group("name")
        else:
            return None

    # Git
    if req.startswith("git+") or "://" in req:
        return None

    # PyPi
    # Extract up to the first occurrence of one of these: [<=>~]
    match = re.match(r"^\s*([A-Za-z0-9_.-]+)", req)
    if match:
        return match.group(1)
    return None


# Arguments of the job task entry point (`_execute`), which can't be used as parameters
RESERVED_PARAMETER_NAMES = [
    "filepath",
    "selects",
    "refresh",
    "reset_mode",
    "full_refresh",
]

PARAMETER_PATTERN = re.compile(r"\$\{params\.([a-zA-Z_][a-zA-Z0-9_]*)\}")


def _find_parameters(o) -> set[str]:
    """Names of the `${params.<name>}` references found in a model dump"""
    if isinstance(o, dict):
        return set().union(*[_find_parameters(v) for v in o.values()])
    if isinstance(o, list):
        return set().union(*[_find_parameters(v) for v in o])
    if isinstance(o, str):
        return set(PARAMETER_PATTERN.findall(o))
    return set()


# --------------------------------------------------------------------------- #
# Main Class                                                                  #
# --------------------------------------------------------------------------- #


class Pipeline(BaseModel, VirtualTerraformResource, PipelineChild):
    """
    Pipeline model to manage a data pipeline including reading from data sources,
    applying data transformations and outputting to data sinks.

    A pipeline is composed of collections of `nodes`, each one defining its
    own source, transformations and optional sink. A node may be the source of
    another node.

    A pipeline may be run manually by using python or the CLI, but it may also
    be deployed and scheduled using one of the supported orchestrators, such as
    a Databricks job or Lakeflow Declarative Pipeline.

    The DataFrame backend used to run the pipeline can be configured at the pipeline
    level or at the nodes level.

    Examples
    --------
    This first example shows how to configure a simple pipeline with 2 nodes.
    Upon execution, raw data will be read from a JSON files and two DataFrames
    (bronze and silver) will be created and saved as parquet files. Notice how
    the first node is used as a data source for the second node. Polars is used
    as the DataFrame backend.

    ```py
    import io

    import laktory as lk

    pipeline_yaml = '''
        name: pl-stock-prices
        dataframe_backend: POLARS

        nodes:
        - name: brz_stock_prices
          source:
            path: ./data/stock_prices/
            format: JSONL
          sinks:
          - path: ./data/brz_stock_prices.parquet
            format: PARQUET

        - name: slv_stock_prices
          source:
            node_name: brz_stock_prices
            as_stream: false
          sinks:
          - path: ./data/slv_stock_prices.parquet
            format: PARQUET
          transformer:
            nodes:
            - expr: |
                SELECT
                  CAST(STRPTIME(data.created_at, '%+') AS TIMESTAMP) AS created_at,
                  data.symbol AS name,
                  data.symbol AS symbol,
                  data.open AS open,
                  data.close AS close,
                  data.high AS high,
                  data.low AS low,
                  data.volume AS volume
                FROM
                  {df}
            - func_name: unique
              func_kwargs:
                subset:
                  - symbol
                  - created_at
                keep:
                  any
    '''

    pl = lk.models.Pipeline.model_validate_yaml(io.StringIO(pipeline_yaml))

    # Execute pipeline
    # pl.execute()
    ```

    The next example also defines a 2 nodes pipeline, but uses PySpark as the DataFrame
    backend. It defines the configuration required to deploy it as a Databricks job. In
    this case, the sinks are writing to unity catalog tables.

    ```py
    import io

    import laktory as lk

    pipeline_yaml = '''
        name: pl-stocks-job
        dataframe_backend: PYSPARK
        orchestrator:
          type: LAKEFLOW_JOB
          serverless_environment_version: "5"

        nodes:

        - name: brz_stock_prices
          source:
            path: dbfs:/laktory/data/stock_prices/
            as_stream: false
            format: JSONL
          sinks:
          - table_name: brz_stock_prices_job
            mode: OVERWRITE

        - name: slv_stock_prices
          expectations:
          - name: positive_price
            expr: open > 0
            action: DROP
          source:
            node_name: brz_stock_prices
            as_stream: false
          sinks:
          - table_name: slv_stock_prices_job
            mode: OVERWRITE

          transformer:
            nodes:
            - expr: |
                SELECT
                    cast(data.created_at AS TIMESTAMP) AS created_at,
                    data.symbol AS symbol,
                    data.open AS open,
                    data.close AS close
                FROM
                    {df}
            - func_name: drop_duplicates
              func_kwargs:
                subset: ["created_at", "symbol"]
              dataframe_api: NATIVE
    '''
    pl = lk.models.Pipeline.model_validate_yaml(io.StringIO(pipeline_yaml))
    ```
    References
    ----------
    * [Data Pipeline](https://www.laktory.ai/concepts/pipeline/)
    """

    dependencies: list[str] = Field(
        [],
        description="""
        List of dependencies required to run the pipeline. If Laktory is not provided, it's current version is added
        to the list.
        """,
    )
    imports: list[str] = Field(
        [],
        description="""
        List of modules to import before execution. Generally used to load Narwhals extensions. 
        Packages listed in `dependencies` are automatically included in the list of imports.
        """,
    )
    name: str = Field(..., description="Name of the pipeline")
    nodes: list[PipelineNode] = Field(
        [],
        description="""
        List of pipeline nodes. Each node defines a data source, a series of transformations and optionally a sink.
        """,
    )
    orchestrator: PipelineOrchestrator = Field(
        None,
        description="""
        Orchestrator used for scheduling and executing the pipeline. The
        selected option defines which resources are to be deployed.
        Supported options are instances of classes:

        - `LakeflowJobOrchestrator`: When deployed through a Lakeflow Job, a task
          is created for each pipeline node and all the required dependencies
          are set automatically. If a given task (or pipeline node) uses a
          `PipelineNodeDataSource` as the source, the data will be read from
          the upstream node sink.
        - `LakeflowDeclarativePipelineOrchestrator`: When orchestrated through Lakeflow
          Spark Declarative Pipelines, each pipeline node creates a table (or view). 
          Behind the scenes, `PipelineNodeDataSource` leverages
          native `spark` `read` and `read_stream` functions to define the
          interdependencies between the tables as in a standard declarative pipeline.
        """,
    )
    parameters: dict[str, PipelineParameter | None] = Field(
        {},
        description="""
        Parameters referenced as `${params.<name>}` in the pipeline nodes (e.g. in sink
        table names) and resolved at run time, to reuse a single deployed pipeline across
        clients. Set as job parameters with a Lakeflow Job orchestrator, DAG run `conf` with
        Airflow or `params` with `execute()`. Not supported with declarative pipelines
        orchestrators.
        """,
    )
    root_path_: str | Path = Field(
        None,
        description="Location of the pipeline node root used to store logs, metrics and checkpoints.",
        validation_alias=AliasChoices("root_path", "root_path_"),
        exclude=True,
    )
    _imports_imported: bool = False
    _plan: "PipelineExecutionPlan" = None
    _uncopied_private: ClassVar[frozenset[str]] = BaseModel._uncopied_private | {
        "_plan"
    }
    _parameter_values: dict[str, str] | None = None

    @model_validator(mode="before")
    @classmethod
    def assign_name(cls, data: Any) -> Any:
        o = data.get("orchestrator", None)

        pl_name = data.get("name", None)

        # Hard break for 0.11 type strings
        _renamed = {
            "DATABRICKS_PIPELINE": "LAKEFLOW_DECLARATIVE_PIPELINE",
            "DATABRICKS_JOB": "LAKEFLOW_JOB",
        }
        if o and isinstance(o, dict):
            old_type = o.get("type", None)
            if old_type in _renamed:
                raise ValueError(
                    f"Orchestrator type '{old_type}' was renamed in Laktory 0.12. "
                    f"Update your pipeline YAML: type: {_renamed[old_type]}"
                )

        # orchestrator as a dict
        if o and isinstance(o, dict):
            if o.get("type", None) in ["LAKEFLOW_JOB", "LAKEFLOW_DECLARATIVE_PIPELINE"]:
                o["name"] = o.get("name", None) or pl_name

        # orchestrator as a model
        elif isinstance(
            o, (LakeflowDeclarativePipelineOrchestrator, LakeflowJobOrchestrator)
        ):
            o.name = o.name or pl_name
        return data

    @field_validator("parameters", mode="after")
    @classmethod
    def default_parameters(cls, v: dict) -> dict:
        return {k: p or PipelineParameter() for k, p in v.items()}

    @model_validator(mode="after")
    def validate_parameters(self) -> Any:
        for name in self.parameters:
            if name in RESERVED_PARAMETER_NAMES:
                raise ValueError(
                    f"Parameter name '{name}' is reserved. Reserved names are "
                    f"{RESERVED_PARAMETER_NAMES}."
                )

        if not self.parameters:
            return self

        if self.is_orchestrator_ldp or self.is_orchestrator_sdp:
            raise ValueError(
                f"`parameters` are not supported with {type(self.orchestrator).__name__}: "
                "the tables of a declarative pipeline are defined at deployment. Use "
                "`variables` instead and deploy one pipeline per value."
            )

        # Node names identify nodes before parameters are resolved (execution plan,
        # job tasks, `selects`)
        names = sorted(
            {n.name for n in self.nodes if n.name and PARAMETER_PATTERN.search(n.name)}
        )
        if names:
            raise ValueError(
                f"Nodes {names} of pipeline '{self.name}' use parameters in their name. "
                "Node names identify nodes before parameters are resolved: use parameters "
                "in sources, sinks and transformers instead."
            )

        # Values consumed at deployment (orchestrator, resources, etc.) can't depend on
        # parameters. `root_path` is only used at run time, e.g. to store checkpoints.
        names = _find_parameters(
            self.model_dump(
                mode="json", exclude={"nodes", "parameters", "variables", "root_path"}
            )
        )
        if names:
            raise ValueError(
                f"Parameters {sorted(names)} of pipeline '{self.name}' are used outside "
                "of the pipeline nodes. Parameters are resolved at run time and can only "
                "be used in `nodes`."
            )

        names = _find_parameters(self.model_dump(mode="json", include={"nodes"}))
        undeclared = sorted(names - set(self.parameters))
        if undeclared:
            raise ValueError(
                f"Parameters {undeclared} of pipeline '{self.name}' are not declared in "
                f"`parameters`."
            )

        return self

    @model_validator(mode="after")
    def validate_sinks(self) -> Any:
        from laktory.models.datasinks.basedatasink import BaseDataSink
        from laktory.models.datasinks.hivemetastoredatasink import HiveMetastoreDataSink
        from laktory.models.datasinks.pipelineviewdatasink import PipelineViewDataSink
        from laktory.models.datasinks.unitycatalogdatasink import UnityCatalogDataSink

        o = self.orchestrator

        for n in self.nodes:
            if isinstance(o, LakeflowDeclarativePipelineOrchestrator):
                for i, s in enumerate(n.sinks or []):
                    if not isinstance(s, BaseDataSink):
                        # `${...}` placeholder, validated once injected
                        continue
                    if not isinstance(
                        s,
                        (
                            PipelineViewDataSink,
                            HiveMetastoreDataSink,
                            UnityCatalogDataSink,
                        ),
                    ):
                        raise ValueError(
                            f"Node '{n.name}' sinks[{i}] ({type(s)}) is not supported with Lakeflow Declarative Pipeline orchestrator"
                        )

        return self

    @model_validator(mode="after")
    def validate_unique_declarative_sink_targets(self) -> Any:
        from laktory.models.datasinks.tabledatasink import TableDataSink

        if not (self.is_orchestrator_ldp or self.is_orchestrator_sdp):
            return self

        for name, sinks in self.sdp_append_flow_sinks.items():
            node_names = [s.parent_pipeline_node.name for s in sinks]
            if len(set(node_names)) < len(node_names):
                raise ValueError(
                    f"Pipeline nodes {node_names} target '{name}' more than once. A "
                    "pipeline node can only write once to a given table."
                )
            for s in sinks:
                if not isinstance(s, TableDataSink) or s.is_cdc or not s.is_streaming():
                    raise ValueError(
                        f"Pipeline nodes {node_names} all target '{name}', but the sink "
                        f"of node '{s.parent_pipeline_node.name}' is not a streaming "
                        f"table sink. With {type(self.orchestrator).__name__}, multiple "
                        "nodes can only write to the same table through append flows, "
                        "which require streaming, non-CDC (MERGE) table sinks."
                    )
            self.get_sdp_streaming_table_kwargs(name)

        return self

    @model_validator(mode="after")
    def validate_declarative_append_flow_reads(self) -> Any:
        from laktory.models.datasources import PipelineNodeDataSource

        if not (self.is_orchestrator_ldp or self.is_orchestrator_sdp):
            return self

        tables = self.sdp_append_flow_sinks
        if not tables:
            return self

        # Rows written by append flows carry no writer: reading a writer by `node_name`
        # would return the rows of all the writers of the table, unlike with other
        # orchestrators, where it returns the writer's rows only.
        for node in self.nodes:
            for source in node.data_sources:
                if not isinstance(source, PipelineNodeDataSource):
                    continue
                upstream = self.nodes_dict.get(source.node_name)
                if upstream is None or upstream.primary_sink is None:
                    continue
                table = getattr(upstream.primary_sink, "sdp_table_or_view_name", None)
                if table not in tables:
                    continue
                writers = [s.parent_pipeline_node.name for s in tables[table]]
                raise ValueError(
                    f"Node '{node.name}' reads node '{source.node_name}', which writes to "
                    f"'{table}' with nodes {writers}. With "
                    f"{type(self.orchestrator).__name__}, rows written by append flows "
                    "don't identify their writer: reading the node would return the rows "
                    f"of all the writers. Read the table with `table_name` to get the "
                    f"rows of all the writers, or write node '{source.node_name}' to its "
                    "own table."
                )

        return self

    @model_validator(mode="after")
    def validate_shared_sinks(self) -> Any:
        is_declarative = self.is_orchestrator_ldp or self.is_orchestrator_sdp

        for target, sinks in self.sink_targets.items():
            node_names = list(dict.fromkeys(s.parent_pipeline_node.name for s in sinks))

            # The declarative engine owns the tables: several writers go through append
            # flows (see `validate_unique_declarative_sink_targets`)
            if is_declarative:
                if any(s.shared is not None for s in sinks):
                    raise ValueError(
                        f"`shared` is not supported with {type(self.orchestrator).__name__} "
                        f"(target '{target}'): the declarative engine owns the table and "
                        "refreshes it as a whole."
                    )
                continue

            if len(node_names) < 2:
                continue

            # Several writers: each node owns its rows, so that a writer can be executed and
            # refreshed independently of the others. Declared explicitly, as it adds a writer
            # column to the target (unless `shared.where` is used).
            missing = list(
                dict.fromkeys(
                    s.parent_pipeline_node.name for s in sinks if s.shared is None
                )
            )
            if missing:
                raise ValueError(
                    f"Pipeline nodes {node_names} write to '{target}', but the sinks of "
                    f"nodes {missing} don't declare `shared` options. Declare them on every "
                    "sink writing to this target (e.g. `shared: true`), so that each node "
                    "owns its rows and a full refresh only deletes the rows of its node. "
                    "Shared sinks must be DELTA table or file sinks in `APPEND` mode: "
                    "otherwise, write to separate targets."
                )

            self._validate_shared_writers(target, sinks, node_names)

        return self

    @staticmethod
    def _validate_shared_writers(target: str, sinks: list, writer_names: list) -> None:
        """
        Validate that the writers of a shared target identify their rows the same way (writer
        column or `shared.where`) and with distinct identifiers / predicates. Used for the
        nodes of a pipeline and for the pipelines of a Stack.
        """
        kinds = {s.shared.uses_writer_column for s in sinks}
        if len(kinds) > 1:
            raise ValueError(
                f"Writers {writer_names} of '{target}' identify their rows differently: some "
                "with a writer column (default), others with `shared.where`. Use the same "
                "for all of them, as a predicate could match the rows of the other writers."
            )

        if kinds == {True}:
            columns = {s.shared.column for s in sinks}
            if len(columns) > 1:
                raise ValueError(
                    f"Writers {writer_names} of '{target}' use different `shared.column` "
                    f"values {sorted(columns)}."
                )
            keys = [s.shared.writer_id for s in sinks]
            label = "`shared.writer_id`"
        else:
            keys = [s.shared.where.strip() for s in sinks]
            label = "`shared.where`"

        # A writer (node) may write several times to the same target
        owners = {}
        for s, key in zip(sinks, keys):
            owners.setdefault(key, set()).add(id(s.parent_pipeline_node))
        duplicates = sorted(k for k, o in owners.items() if len(o) > 1)
        if duplicates:
            raise ValueError(
                f"Writers {writer_names} of '{target}' use the same {label} "
                f"{duplicates}. Each writer needs its own."
            )

    @staticmethod
    def validate_shared_sinks_across_pipelines(pipelines: list["Pipeline"]) -> None:
        """
        Validate the sinks of targets written by several pipelines deployed together. Used
        by Stacks and Databricks Asset Bundles (`laktory.dab.build_resources`).

        Raises an error if a pipeline uses a declarative orchestrator (the engine owns the
        table) or if the sinks declaring `shared` identify their rows inconsistently. Logs a
        warning if some sinks don't declare `shared`: sharing a table across pipelines may
        be deliberate without row ownership (e.g. a backfill pipeline), so it's the
        responsibility of the user. Pipelines deployed separately can't be validated.

        Parameters
        ----------
        pipelines:
            Pipelines deployed together
        """
        groups = {}
        for pl in pipelines:
            for node in pl.nodes:
                for s in node.all_sinks:
                    if s.reset_target is not None:
                        groups.setdefault(s.reset_target, []).append((pl, s))

        for target, items in groups.items():
            pl_names = list(dict.fromkeys(pl.name for pl, _ in items))
            if len(pl_names) < 2:
                continue

            declarative = [
                pl.name
                for pl, _ in items
                if pl.is_orchestrator_ldp or pl.is_orchestrator_sdp
            ]
            if declarative:
                raise ValueError(
                    f"Pipelines {pl_names} all write to '{target}', but pipelines "
                    f"{list(dict.fromkeys(declarative))} use a declarative orchestrator. A "
                    "table written by a Lakeflow / Spark Declarative Pipeline is owned by "
                    "that pipeline and can't be shared with other pipelines."
                )

            declared = [(pl, s) for pl, s in items if s.shared is not None]
            missing = [
                f"{pl.name}.{s.parent_pipeline_node.name}"
                for pl, s in items
                if s.shared is None
            ]
            if missing and declared:
                logger.warning(
                    f"Pipelines {pl_names} all write to '{target}', but the sinks of nodes "
                    f"{missing} don't declare `shared` while others do: a full refresh or "
                    "an overwrite of these sinks deletes the rows of the other writers. "
                    "Declare `shared` on every sink writing to this target."
                )
            elif missing:
                logger.warning(
                    f"Pipelines {pl_names} all write to '{target}' without declaring "
                    "`shared`: a full refresh or an overwrite of any of them deletes the "
                    "rows of the others. If each pipeline should own its rows, declare "
                    "`shared` (e.g. `shared: true`) on every sink writing to this target."
                )

            if len(declared) > 1:
                Pipeline._validate_shared_writers(
                    target,
                    [s for _, s in declared],
                    [f"{pl.name}.{s.parent_pipeline_node.name}" for pl, s in declared],
                )

    # ----------------------------------------------------------------------- #
    # Children                                                                #
    # ----------------------------------------------------------------------- #

    @property
    def children_names(self):
        return ["nodes", "orchestrator"]

    def _inject_vars_objs(self) -> dict:
        return {"pipeline": self}

    def _execution_plan_signature(self) -> list:
        # Node properties the execution plan (and orchestrator tasks) is built from
        return [(n._dag_signature, n.is_sql_expressible) for n in self.nodes]

    def _before_inject_vars(self) -> tuple:
        has_placeholders = any(n._has_placeholders for n in self.nodes)
        return self._execution_plan_signature(), has_placeholders

    def _after_inject_vars(self, state: tuple, vars: dict, objs: dict) -> None:
        signature, had_placeholders = state
        if not had_placeholders and self._execution_plan_signature() == signature:
            return
        # Variables resolved into sources, sinks or transformer nodes (e.g.
        # `sinks: [${vars.sink}]`) or changed the DAG: re-assign the nodes to
        # validate the pipeline again and rebuild the state derived from them
        # at construction (e.g. job tasks, sinks catalog and schema defaults)
        self.nodes = self.nodes
        if isinstance(self.orchestrator, BaseModel):
            self.orchestrator.inject_vars(inplace=True, vars=vars, objs=objs)

    # ----------------------------------------------------------------------- #
    # ID                                                                      #
    # ----------------------------------------------------------------------- #

    @property
    def resolved_name(self) -> str:
        return self.inject_vars_into_dump({"name": self.name})["name"]

    @property
    def safe_name(self):
        name = self.resolved_name

        # Replace special characters
        chars = [" ", ".", "@", "{", "}", "[", "]", "$", "|"]
        for c in chars:
            name = name.replace(c, "-")

        return name

    # ----------------------------------------------------------------------- #
    # Libraries                                                               #
    # ----------------------------------------------------------------------- #

    @property
    def _dependencies(self):
        from laktory import __version__

        laktory_found = False

        dependencies = [d for d in self.dependencies]
        for d in dependencies:
            if "laktory" in d:
                laktory_found = True

        if not laktory_found:
            dependencies += [f"laktory=={__version__}"]

        if isinstance(self.orchestrator, LakeflowJobOrchestrator):
            if self.orchestrator.data_profiling_config_task:
                dependencies += ["databricks-sdk>=0.114.0"]

        return dependencies

    @property
    def _imports(self) -> list[str]:
        pkg_names = self.imports
        for req in self.dependencies:
            name = parse_requirement_name(req)
            if name is None:
                logger.info(f"Skipping import of non-parseable requirement: {req}")
                continue
            if name not in pkg_names:
                pkg_names += [name]

        return pkg_names

    # ----------------------------------------------------------------------- #
    # Orchestrator                                                            #
    # ----------------------------------------------------------------------- #

    @property
    def is_orchestrator_ldp(self) -> bool:
        """If `True`, pipeline orchestrator is Lakeflow Declarative Pipelines"""
        return isinstance(self.orchestrator, LakeflowDeclarativePipelineOrchestrator)

    @property
    def is_orchestrator_sdp(self) -> bool:
        """If `True`, pipeline orchestrator is Spark Declarative Pipelines"""
        return isinstance(self.orchestrator, SparkDeclarativePipelineOrchestrator)

    def to_airflow_dag(self, **dag_kwargs):
        return self.orchestrator.to_airflow(**dag_kwargs)

    # ----------------------------------------------------------------------- #
    # Paths                                                                   #
    # ----------------------------------------------------------------------- #

    @computed_field(description="root_path")
    @property
    def root_path(self) -> Path:
        if self.root_path_:
            return Path(self.root_path_)

        root = settings.runtime_root
        if (
            root == DEFAULT_RUNTIME_ROOT
            and self.orchestrator
            and isinstance(
                self.orchestrator,
                (
                    LakeflowDeclarativePipelineOrchestrator,
                    LakeflowJobOrchestrator,
                ),
            )
        ):
            root = DEFAULT_DATABRICKS_RUNTIME_ROOT

        return Path(root) / "pipelines" / self.safe_name

    @field_serializer("root_path", when_used="json")
    def serialize_path(self, value: Path) -> str:
        return value.as_posix()

    # ----------------------------------------------------------------------- #
    # Expectations                                                            #
    # ----------------------------------------------------------------------- #

    @property
    def checks(self) -> list[DataQualityCheck]:
        checks = []
        for node in self.nodes:
            checks += node.checks
        return checks

    # ----------------------------------------------------------------------- #
    # Nodes                                                                   #
    # ----------------------------------------------------------------------- #

    @property
    def nodes_dict(self) -> dict[str, PipelineNode]:
        """
        Nodes dictionary whose keys are the node names.

        Returns
        -------
        :
            Nodes
        """
        return {n.name: n for n in self.nodes}

    @property
    def dag(self) -> nx.DiGraph:
        """
        Networkx Directed Acyclic Graph representation of the pipeline. Useful
        to identify interdependencies between nodes.

        Returns
        -------
        :
            Directed Acyclic Graph
        """
        import networkx as nx

        # TODO: Review if this needs to be computed dynamically or if we can
        #       compute it only after initialization. It depends if we believe
        #       that the nodes will be changed after initialization.

        dag = nx.DiGraph()

        # Build nodes
        for n in self.nodes:
            dag.add_node(n.name)
        # Build edges and assign nodes to pipeline node data sources
        node_names = []
        for n in self.nodes:
            if n.name in node_names:
                raise ValueError(
                    f"Pipeline node '{n.name}' is declared twice in pipeline '{self.name}'"
                )
            node_names += [n.name]

            # for s in n.get_sources(PipelineNodeDataSource):
            for _node_name in n.upstream_node_names:
                dag.add_edge(_node_name, n.name)
                if _node_name not in self.nodes_dict:
                    raise ValueError(
                        f"Pipeline node data source '{_node_name}' is not defined in pipeline '{self.name}'"
                    )

        if not nx.is_directed_acyclic_graph(dag):
            for n in dag.nodes:
                logger.info(f"Pipeline {self.name} node: {n}")
            for e in dag.edges:
                logger.info(f"Pipeline {self.name} edge: {e[0]} -> {e[1]}")
            raise ValueError(
                f"Pipeline '{self.name}' is not a DAG (directed acyclic graph)."
                " A circular dependency has been detected. Please review nodes dependencies."
            )

        return dag

    @property
    def sorted_node_names(self):
        import networkx as nx

        return list(nx.topological_sort(self.dag))

    @property
    def sorted_nodes(self) -> list[PipelineNode]:
        """
        Topologically sorted nodes.

        Returns
        -------
        :
            List of Topologically sorted nodes.
        """
        node_names = self.sorted_node_names
        nodes = []
        for node_name in node_names:
            for node in self.nodes:
                if node.name == node_name:
                    nodes += [node]
                    break

        return nodes

    @property
    def sink_targets(self) -> dict[str, list]:
        """
        Sinks grouped by physical target (`reset_target`).

        Returns
        -------
        :
            Sinks keyed by target.
        """
        targets = {}
        for node in self.nodes:
            for s in node.all_sinks:
                if s.reset_target is not None:
                    targets.setdefault(s.reset_target, []).append(s)
        return targets

    @property
    def sdp_append_flow_sinks(self) -> dict[str, list]:
        """
        Sinks of different nodes targeting the same table of a declarative pipeline
        (Lakeflow / Spark Declarative Pipeline), keyed by table name. Such a table is
        declared once as a streaming table and each sink appends to it through its own
        append flow.

        Returns
        -------
        :
            Sinks keyed by table name.
        """
        groups = {}
        for node in self.nodes:
            for s in node.sinks:
                name = getattr(s, "sdp_table_or_view_name", None)
                if name is not None:
                    groups.setdefault(name, []).append(s)

        return {k: v for k, v in groups.items() if len(v) > 1}

    def get_sdp_streaming_table_kwargs(self, table_name: str) -> dict:
        """
        Keyword arguments of the streaming table shared by multiple append flows. Table
        properties can be declared on any of the sinks, but must not conflict. With
        Lakeflow Declarative Pipelines, expectations apply to the whole table and must
        be identical for all sinks.

        Parameters
        ----------
        table_name:
            Name of the shared table

        Returns
        -------
        :
            `create_streaming_table` keyword arguments
        """
        sinks = self.sdp_append_flow_sinks[table_name]
        node_names = [s.parent_pipeline_node.name for s in sinks]

        formats = {(s.format or "DELTA").upper() for s in sinks}
        if len(formats) > 1:
            raise ValueError(
                f"Pipeline nodes {node_names} write to '{table_name}' with different "
                f"formats {sorted(formats)}."
            )

        kwargs = {}
        for s in sinks:
            for k, v in s.sdp_table_or_view_kwargs.items():
                if k in kwargs and kwargs[k] != v:
                    raise ValueError(
                        f"Pipeline nodes {node_names} write to '{table_name}' with "
                        f"conflicting `{k}` values: {kwargs[k]!r} and {v!r}. Declare "
                        "table properties on a single sink or use identical values."
                    )
                kwargs[k] = v

        if self.is_orchestrator_ldp:
            for key, attr in [
                ("expect_all", "ldp_warning_expectations"),
                ("expect_all_or_drop", "ldp_drop_expectations"),
                ("expect_all_or_fail", "ldp_fail_expectations"),
            ]:
                values = [getattr(s, attr) for s in sinks]
                if any(v != values[0] for v in values):
                    raise ValueError(
                        f"Pipeline nodes {node_names} write to '{table_name}' with "
                        "different expectations. Lakeflow Declarative Pipelines apply "
                        "expectations to the whole table, so they must be identical "
                        "for all nodes writing to it."
                    )
                if values[0]:
                    kwargs[key] = values[0]

        return kwargs

    # ----------------------------------------------------------------------- #
    # Data Sources                                                            #
    # ----------------------------------------------------------------------- #

    @property
    def data_sources(self):
        sources = []
        for n in self.nodes:
            sources += n.data_sources
        return sources

    @property
    def has_databricks_data_profiling_configs(self) -> bool:
        for node in self.nodes:
            for s in node.sinks:
                if (
                    isinstance(s, UnityCatalogDataSink)
                    and s.databricks_data_profiling_config is not None
                ):
                    return True
        return False

    # ----------------------------------------------------------------------- #
    # Methods                                                                 #
    # ----------------------------------------------------------------------- #

    def reset(self, mode: Literal["DROP", "TRUNCATE", "REPLACE"] | None = None) -> None:
        """
        Delete the data and checkpoints of the sinks of all nodes.

        Parameters
        ----------
        mode:
            Optional override for sinks `reset_mode` (`DROP`, `TRUNCATE` or
            `REPLACE`, case-insensitive).

        Raises
        ------
        NotImplementedError
            With a declarative orchestrator (`LAKEFLOW_DECLARATIVE_PIPELINE`,
            `SPARK_DECLARATIVE_PIPELINE`), whose tables are managed by the declarative
            engine, as for `execute(refresh="RESET_ONLY")`.
        """
        # Same validation as `execute(refresh="RESET_ONLY", reset_mode=mode)`
        _, mode = self.validate_run_parameters("RESET_ONLY", mode)

        logger.info(f"Resetting pipeline {self.name}")

        for node in self.sorted_nodes:
            node.reset(mode=mode)

    def purge(self, spark=None) -> None:
        """
        Deprecated alias of `reset()`, removed in 0.15.0. `spark` is ignored.
        """
        warn_deprecated(
            "`Pipeline.purge()`",
            since="0.14.0",
            removed_in="0.15.0",
            replacement="`Pipeline.reset()`",
        )
        self.reset()

    def get_execution_plan(
        self,
        selects: list[str] | None = None,
    ):
        """
        Execute the pipeline (read sources and write sinks) by sequentially
        executing each node. The selected orchestrator might impact how
        data sources or sinks are processed.

        Parameters
        ----------
        selects:
            List of node names with optional dependency notation:

            - `{node_name}`: Execute the node only.
            - `*{node_name}`: Execute the node and its upstream dependencies.
            - `{node_name}*`: Execute the node and its downstream dependencies.
            - `*{node_name}*`: Execute the node, its upstream, and downstream dependencies.
        """

        from laktory.models.pipeline.pipelineexecutionplan import PipelineExecutionPlan

        plan = PipelineExecutionPlan(
            pipeline=self,
            selects=selects,
        )
        self._plan = plan
        return plan

    def resolve_parameters(self, params: dict[str, Any] | None = None) -> "Pipeline":
        """
        Resolve the `${params.<name>}` references of the pipeline nodes.

        Parameters
        ----------
        params:
            Parameter values. Parameters not set (or set to an empty string) fall back to
            their default.

        Returns
        -------
        :
            Copy of the pipeline with resolved parameters.
        """
        params = params or {}

        unknown = sorted(set(params) - set(self.parameters))
        if unknown:
            raise ValueError(
                f"Parameters {unknown} are not declared by pipeline '{self.name}'. "
                f"Declared parameters are {sorted(self.parameters)}."
            )

        values = {}
        missing = []
        for name, p in self.parameters.items():
            value = params.get(name)
            if value is None or value == "":
                value = p.default
            if value is None or value == "":
                missing += [name]
            values[name] = value
        if missing:
            raise ValueError(
                f"Parameters {missing} of pipeline '{self.name}' are required: set them "
                "for the run (e.g. as job parameters) or declare a default."
            )

        logger.info(f"Resolving pipeline '{self.name}' parameters {values}")
        pl = self.inject_vars(objs={"params": values})
        pl._plan = None
        pl._parameter_values = values
        return pl

    def validate_run_parameters(
        self,
        refresh: str | None,
        reset_mode: str | None,
        node_names: list[str] | None = None,
    ) -> tuple[str, str | None]:
        """
        Validate and normalize the run parameters of an execution.

        Parameters
        ----------
        refresh:
            `INCREMENTAL`, `FULL` or `RESET_ONLY` (case-insensitive). Defaults to `INCREMENTAL`.
        reset_mode:
            Optional `reset_mode` override (`DROP`, `TRUNCATE` or `REPLACE`,
            case-insensitive).
        node_names:
            Names of the executed nodes. If provided, the override is also validated
            against their sinks.

        Returns
        -------
        :
            Normalized `refresh` and `reset_mode`
        """
        refresh, reset_mode = normalize_run_parameters(refresh, reset_mode)

        if refresh == "RESET_ONLY" and (
            self.is_orchestrator_ldp or self.is_orchestrator_sdp
        ):
            raise NotImplementedError(
                "`refresh='RESET_ONLY'` and `reset()` are not supported with declarative orchestrators, whose "
                "tables are managed by the declarative engine. Use `refresh='FULL'` instead."
            )

        if refresh == "FULL" and reset_mode and node_names:
            nodes = [
                n
                for n in node_names
                if any(s.shared is not None for s in self.nodes_dict[n].all_sinks)
            ]
            if nodes:
                raise ValueError(
                    f"`reset_mode` override '{reset_mode}' is not supported with "
                    f"`refresh='FULL'` for nodes {nodes}, which write to shared tables: it "
                    "would also delete the rows of the other writers. Run with "
                    "`refresh='RESET_ONLY'` and the `reset_mode` override to reset the whole "
                    "table, then run normally."
                )

        return refresh, reset_mode

    def execute(
        self,
        write_sinks=True,
        named_dfs: dict[str, AnyFrame] = None,
        update_tables_metadata: bool = True,
        selects: list[str] | None = None,
        use_orchestrator: bool = False,
        refresh: Literal["INCREMENTAL", "FULL", "RESET_ONLY"] = "INCREMENTAL",
        reset_mode: Literal["DROP", "TRUNCATE", "REPLACE"] | None = None,
        full_refresh: bool | None = None,
        params: dict[str, Any] | None = None,
    ) -> None:
        """
        Execute the pipeline (read sources and write sinks) by sequentially
        executing each node. The selected orchestrator might impact how
        data sources or sinks are processed.

        Parameters
        ----------
        write_sinks:
            If `False` writing of node sinks will be skipped
        named_dfs:
            Named DataFrames to be passed to pipeline nodes transformer.
        update_tables_metadata:
            Update tables metadata
        selects:
            List of node names with optional dependency notation:

            - `{node_name}`: Execute the node only.
            - `*{node_name}`: Execute the node and its upstream dependencies.
            - `{node_name}*`: Execute the node and its downstream dependencies.
            - `*{node_name}*`: Execute the node, its upstream, and downstream dependencies.
        use_orchestrator:
            If `True` and an orchestrator is configured, execution is
            delegated to the orchestrator (e.g. `spark-pipelines run` for SDP)
            instead of running the pure-Python path. Defaults to `False` so
            that `pl.execute()` always runs in-process unless explicitly
            requested. This flag is ignored when already running inside an
            orchestrator context (e.g. inside `laktory_sdp.py`).
        refresh:
            What the run does:

            - `INCREMENTAL` (default): run without resetting anything first. Sinks are
              written according to their `mode` (e.g. `OVERWRITE` replaces the data,
              `APPEND` adds rows) and streaming sources resume from their checkpoint.
            - `FULL`: reset the sinks of the selected nodes (data and checkpoints, according
              to their `reset_mode`), then run: all the data is reprocessed.
            - `RESET_ONLY`: only reset the sinks of the selected nodes, without reading or writing
              data. The next run reprocesses all the data. Used to reset tables, e.g. before
              a breaking schema change, including the tables of shared sinks.
        reset_mode:
            Override of the sinks `reset_mode` for this run (`DROP`, `TRUNCATE` or
            `REPLACE`), with `refresh` `FULL` or `RESET_ONLY`. For shared sinks (`shared`), the whole table is
            reset, including the rows written by other writers: only supported with
            `refresh='RESET_ONLY'`.
        full_refresh:
            Replaced by `refresh` in 0.13.0: `True` raises an error (use
            `refresh='FULL'`), `False` runs incrementally with a deprecation warning.
            Removed in 0.15.0.
        params:
            Values of the pipeline `parameters` for this run.
        """

        if self._parameter_values is None and (self.parameters or params):
            return self.resolve_parameters(params).execute(
                write_sinks=write_sinks,
                named_dfs=named_dfs,
                update_tables_metadata=update_tables_metadata,
                selects=selects,
                use_orchestrator=use_orchestrator,
                refresh=refresh,
                reset_mode=reset_mode,
                full_refresh=full_refresh,
            )
        if params:
            raise ValueError(
                f"Parameters of pipeline '{self.name}' are already resolved."
            )

        logger.info(f"Executing pipeline '{self.name}'")

        check_legacy_full_refresh(full_refresh)
        refresh, reset_mode = self.validate_run_parameters(refresh, reset_mode)

        if use_orchestrator:
            if self.orchestrator is None:
                raise NotImplementedError(
                    "use_orchestrator=True requires an orchestrator to be configured."
                )
            if not self.is_orchestrator_sdp:
                raise NotImplementedError(
                    f"use_orchestrator=True is not supported for orchestrator type '{self.orchestrator.type}'. "
                    "Only SPARK_DECLARATIVE_PIPELINE supports local execution via use_orchestrator."
                )
            from laktory import is_sdp_execute

            if not is_sdp_execute():
                self.orchestrator.execute(
                    full_refresh=refresh == "FULL",
                    selects=selects,
                )
                return

        plan = self.get_execution_plan(selects=selects)
        node_names = plan.node_names

        logger.info(f"Selected nodes: {node_names}")

        self.validate_run_parameters(refresh, reset_mode, node_names=node_names)

        if named_dfs is None:
            named_dfs = {}

        for task in plan.tasks:
            task.execute(
                write_sinks=write_sinks,
                refresh=refresh,
                named_dfs=named_dfs,
                update_tables_metadata=update_tables_metadata,
                reset_mode=reset_mode,
            )

    def update_tables_metadata(self):
        logger.info("Updating pipeline tables metadata")

        for inode, node in enumerate(self.sorted_nodes):
            for s in node.sinks:
                if s.metadata:
                    s.metadata.execute()

    def update_data_profiling_configs(self, workspace_client: "WorkspaceClient" = None):
        logger.info(f"Updating data profiling configs for pipeline '{self.name}'")
        for node in self.sorted_nodes:
            for s in node.sinks:
                if not isinstance(s, UnityCatalogDataSink):
                    continue

                if s.databricks_data_profiling_config:
                    s.data_quality_monitor.sdk(
                        workspace_client=workspace_client
                    ).create_or_update()
                else:
                    from laktory.models.resources.databricks import DataQualityMonitor

                    DataQualityMonitor(
                        object_type="table",
                        object_id=s.full_name,
                    ).sdk(workspace_client=workspace_client).delete()

    def dag_figure(self) -> "Figure":
        """
        [UNDER DEVELOPMENT] Generate a figure representation of the pipeline
        DAG.

        Returns
        -------
        :
            Plotly figure representation of the pipeline.
        """
        import networkx as nx
        import plotly.graph_objs as go

        dag = self.dag
        pos = nx.spring_layout(dag)

        # ------------------------------------------------------------------- #
        # Edges                                                               #
        # ------------------------------------------------------------------- #

        edge_traces = []
        for e in dag.edges:
            edge_traces += [
                go.Scatter(
                    x=[pos[e[0]][0], pos[e[1]][0]],
                    y=[pos[e[0]][1], pos[e[1]][1]],
                    line={
                        "color": "#a006b1",
                    },
                    marker=dict(
                        symbol="arrow-bar-up",
                        angleref="previous",
                        size=30,
                    ),
                    mode="lines+markers",
                    hoverinfo="none",
                    showlegend=False,
                )
            ]

        # ------------------------------------------------------------------- #
        # Nodes                                                               #
        # ------------------------------------------------------------------- #

        nodes_trace = go.Scatter(
            x=[_p[0] for _p in pos.values()],
            y=[_p[1] for _p in pos.values()],
            text=list(dag.nodes),
            name="pl nodes",
            mode="markers+text",
            marker=dict(
                size=50,
                color="#06d49e",
                line=dict(
                    width=2,
                    color="#dff2ed",
                ),
            ),
            textfont=dict(
                color="#a006b1",
            ),
        )

        return go.Figure(data=[nodes_trace] + edge_traces)

    # ----------------------------------------------------------------------- #
    # Resource Properties                                                     #
    # ----------------------------------------------------------------------- #

    @property
    def resource_type_id(self) -> str:
        """
        pl
        """
        return "pl"

    @property
    def additional_core_resources(self) -> list:
        """
        if orchestrator is `LAKEFLOW_DECLARATIVE_PIPELINE`:

        - Lakeflow Declarative Pipeline

        if orchestrator is `LAKEFLOW_JOB`:

        - Lakeflow Job
        """

        resources = []

        if self.orchestrator:
            resources += [self.orchestrator]

        return resources
