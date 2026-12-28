import importlib
import itertools
from pathlib import Path
from typing import Any
from typing import Literal

import narwhals as nw
from pydantic import AliasChoices
from pydantic import Field
from pydantic import computed_field
from pydantic import field_serializer
from pydantic import model_validator

from laktory._deprecation import warn_deprecated
from laktory._logger import get_logger
from laktory._settings import settings
from laktory.enums import STREAMING_BACKENDS
from laktory.enums import DataFrameBackends
from laktory.exceptions import DataQualityCheckFailedError
from laktory.exceptions import DataQualityExpectationsNotSupported
from laktory.models.basemodel import BaseModel
from laktory.models.dataframe.dataframetransformer import DataFrameTransformer
from laktory.models.dataquality.check import DataQualityCheck
from laktory.models.dataquality.expectation import DataQualityExpectation
from laktory.models.datasinks import BaseDataSink
from laktory.models.datasinks import DataSinksUnion
from laktory.models.datasinks import TableDataSink
from laktory.models.datasources import BaseDataSource
from laktory.models.datasources import DataSourcesUnion
from laktory.models.datasources import PipelineNodeDataSource
from laktory.models.datasources import TableDataSource
from laktory.models.pipeline._execute import check_legacy_full_refresh
from laktory.models.pipeline._execute import normalize_run_parameters
from laktory.models.pipelinechild import PipelineChild
from laktory.typing import AnyFrame

logger = get_logger(__name__)

# Observed metrics names of streaming expectations: `{prefix}{node name}:{counter}`
_METRICS_PREFIX = "laktory_expectations:"
_metrics_counter = itertools.count()


def _observed_metric_values(metric) -> dict:
    """
    Observed metric of a streaming query progress as a dict of values: an object
    of values in classic Spark, `{"values": [...], "schema": {...}}` in Spark
    Connect.
    """
    if hasattr(metric, "asDict"):
        return metric.asDict()
    if isinstance(metric, dict) and "values" in metric and "schema" in metric:
        names = [f["name"] for f in metric["schema"]["fields"]]
        return dict(zip(names, metric["values"]))
    return dict(metric)


class PipelineNode(BaseModel, PipelineChild):
    """
    Pipeline base component generating a DataFrame by reading a data source and
    applying a transformer (chain of dataframe transformations). Optional
    output to a data sink.

    Examples
    --------
    A node reading stock prices data from a CSV file and writing a DataFrame
    as a parquet file.
    ```py
    import io

    import laktory as lk

    node_yaml = '''
        name: brz_stock_prices
        sources:
        - path: "./events/stock_prices/"
          format: JSON
        sinks:
        - path: ./tables/brz_stock_prices/
          format: PARQUET
    '''

    node = lk.models.PipelineNode.model_validate_yaml(io.StringIO(node_yaml))

    # node.execute()
    ```

    A node reading stock prices from an upstream node and writing a DataFrame
    to a data table.
    ```py
    import io

    import laktory as lk

    node_yaml = '''
        name: slv_stock_prices
        sources:
        - node_name: brz_stock_prices
        sinks:
        - schema_name: finance
          table_name: slv_stock_prices
        transformer:
          nodes:
          - expr: |
                SELECT
                  data.created_at AS created_at,
                  data.symbol AS symbol,
                  data.open AS open,
                  data.close AS close,
                  data.high AS high,
                  data.low AS low,
                  data.volume AS volume
                FROM
                  {df}
          - func_name: drop_duplicates
            func_kwargs:
              subset:
                - symbol
                - timestamp
    '''

    node = lk.models.PipelineNode.model_validate_yaml(io.StringIO(node_yaml))

    # node.execute()
    ```
    References
    ----------
    * [Data Pipeline](https://www.laktory.ai/concepts/pipeline/)
    """

    ldp_template: str | None = Field(
        "DEFAULT",
        description="Specify which template (notebook) to use when Lakeflow Declarative Pipeline is selected as the orchestrator.",
    )
    execution_task_name_: str = Field(
        None,
        description="""
        Execution task name when orchestrator (such as Databricks Jobs and Airflow) supports multi-tasks execution. 
        Nodes with the same task name will be executed together in a single task. If `None` is provided, node will be 
        executed under `node-{node-name}`.
        """,
        validation_alias=AliasChoices("execution_task_name", "execution_task_name_"),
    )
    comment: str = Field(
        None,
        description="Comment for the associated table or view",
    )
    expectations: list[DataQualityExpectation] = Field(
        [],
        description="List of data expectations. Can trigger warnings, drop invalid records or fail a pipeline.",
    )
    expectations_checkpoint_path: str | Path | None = Field(
        None,
        description=(
            "Deprecated in 0.14.0 and ignored, removed in 0.15.0: expectations on a "
            "streaming DataFrame are checked in the sink queries, without a checkpoint of "
            "their own."
        ),
        validation_alias=AliasChoices(
            "expectations_checkpoint_path", "expectations_checkpoint_path_"
        ),
        exclude=True,
    )
    name: str = Field(..., description="Name given to the node.")
    primary_keys: list[str] = Field(
        None,
        description="""
        A list of column names that uniquely identify each row in the
        DataFrame. These columns are used to:
            - Document the uniqueness constraints of the node's output data.
            - Define the default primary keys for sinks CDC merge operations
            - Referenced in expectations and unit tests.
        While optional, specifying `primary_keys` helps enforce data integrity
        and ensures that downstream operations, such as deduplication, are
        consistent and reliable.
        """,
    )
    depends_on: list[str] = Field(
        [],
        description="Pipeline node names that must complete before this node executes. Use for DAG ordering when no data flows between nodes.",
    )
    sources: list[DataSourcesUnion] = Field(
        [],
        description="Data sources for this node. The first entry is the primary input fed into the transformer as `{df}`. Assign a `name` to each source to reference it as `{sources.name}` in transformer expressions.",
    )
    sinks: list[DataSinksUnion] = Field(
        [],
        description="Definition of the data sink(s). Set `is_quarantine` to True to store node quarantine DataFrame.",
    )
    tags: list[str] = Field([], description="Node tags for selective execution.")
    time_column: str | None = Field(
        None,
        description="""
        The name of the column that represents the timestamp or temporal dimension in the DataFrame. This column is 
        used to:
            - Document the time-based ordering and filtering semantics of the node’s output data.
            - Enable time-aware operations such as point-in-time joins, incremental processing, and time-series analysis.
            - Serve as a reference in expectations, unit tests, and feature engineering workflows.
        While optional, specifying time_column helps ensure consistency in time-based logic and improves the 
        reliability of downstream operations that depend on temporal alignment.        
        """,
    )
    transformer: DataFrameTransformer = Field(
        None,
        description="Data transformations applied between the source and the sink(s).",
    )
    root_path_: str | Path = Field(
        None,
        description="Location of the pipeline node root used to store logs, metrics and checkpoints.",
        validation_alias=AliasChoices("root_path", "root_path_"),
        exclude=True,
    )
    _stage_df: Any = None
    _output_df: Any = None
    _quarantine_df: Any = None

    @model_validator(mode="before")
    @classmethod
    def _check_deprecated_dlt_template(cls, data):
        if isinstance(data, dict) and "dlt_template" in data:
            raise ValueError(
                "'dlt_template' was renamed to 'ldp_template' in v0.12. Please update your YAML."
            )
        return data

    @model_validator(mode="before")
    @classmethod
    def _migrate_source(cls, data):
        """Accept legacy `source` key and normalise it to `sources: [...]`."""
        if not isinstance(data, dict):
            return data
        if "source" in data and "sources" not in data:
            source = data.pop("source")
            if source is not None:
                data["sources"] = [source]
        return data

    @model_validator(mode="after")
    def push_primary_keys(self) -> Any:
        # Assign primary keys
        if self.primary_keys:
            for s in self._sinks:
                if s.is_cdc:
                    if s.merge_cdc_options.primary_keys is None:
                        s.merge_cdc_options.primary_keys = self.primary_keys

        return self

    @model_validator(mode="after")
    def validate_expectations(self):
        if self.has_streaming_source:
            # Expectations type
            for e in self.expectations:
                if not e.is_streaming_compatible:
                    raise DataQualityExpectationsNotSupported(e, self)

        if self.expectations_checkpoint_path is not None:
            warn_deprecated(
                f"Node '{self.name}': `expectations_checkpoint_path`",
                since="0.14.0",
                removed_in="0.15.0",
                details="It is ignored: expectations on a streaming DataFrame are "
                "checked in the sink queries, without a checkpoint of their own.",
            )

        return self

    @model_validator(mode="after")
    def validate_view(self):
        if not self.is_view:
            return self

        # Validate Sources
        for isource, source in enumerate(self._sources):
            label = source.name or str(isource)
            if not (
                isinstance(source, TableDataSource)
                or isinstance(source, PipelineNodeDataSource)
            ):
                raise ValueError(
                    f"Source '{label}' for node '{self.name}' is not supported. VIEW sink only supports Table or Pipeline Node with a Table sink"
                )

            if source.as_stream:
                raise ValueError(
                    f"Source '{label}' for node '{self.name}' is not supported. VIEW sink does not support streaming sources."
                )

        # Validate Sinks
        m = f"node '{self.name}': "

        # Validate Transformer (a `${...}` placeholder is validated once injected)
        if isinstance(self.transformer, str):
            pass
        elif not self.transformer or not self.transformer.is_sql_expressible:
            raise ValueError(
                f"{m}VIEW sink requires a transformer with single node expressed as SQL statement."
            )

        # Validate Expectations
        if self.expectations:
            raise ValueError(f"{m}Expectations not supported for a view sink.")

        return self

    @property
    def _sources(self) -> list[BaseDataSource]:
        # Skip `${...}` placeholders (the list or an item) not yet injected
        return [s for s in self.sources if isinstance(s, BaseDataSource)]

    @property
    def _sinks(self) -> list[BaseDataSink]:
        # Skip `${...}` placeholders (the list or an item) not yet injected
        return [s for s in self.sinks or [] if isinstance(s, BaseDataSink)]

    @property
    def _transformer(self) -> DataFrameTransformer | None:
        # Skip a `${...}` placeholder transformer not yet injected
        if isinstance(self.transformer, DataFrameTransformer):
            return self.transformer
        return None

    @property
    def _has_placeholders(self) -> bool:
        # Sources, sinks or transformer nodes not yet injected
        t = self._transformer
        if t is not None and len(t._resolved_nodes) != len(t.nodes):
            return True
        return (
            isinstance(self.transformer, str)
            or len(self._sources) != len(self.sources)
            or len(self._sinks) != len(self.sinks or [])
        )

    @property
    def has_streaming_source(self) -> bool:
        """True if any declared source is read as a stream."""
        return any(s.as_stream for s in self._sources)

    @property
    def view_definition(self):
        """Transformer View Definition (when applicable)"""
        if self._transformer is None:
            return None
        return self._transformer.view_definition

    # ----------------------------------------------------------------------- #
    # Children                                                                #
    # ----------------------------------------------------------------------- #

    @property
    def children_names(self):
        return [
            "sources",
            "data_sources",
            "expectations",
            "transformer",
            "sinks",
        ]

    def _inject_vars_objs(self) -> dict:
        return {"pipeline_node": self}

    # ----------------------------------------------------------------------- #
    # Orchestrator                                                            #
    # ----------------------------------------------------------------------- #

    @property
    def execution_task_name(self) -> str:
        if self.execution_task_name_:
            return self.execution_task_name_
        return f"node-{self.name}"

    @property
    def is_orchestrator_ldp(self) -> bool:
        """If `True`, pipeline node is used in the context of a Lakeflow Declarative Pipeline"""
        pl = self.parent_pipeline
        if pl:
            return pl.is_orchestrator_ldp
        return False

    @property
    def is_orchestrator_sdp(self) -> bool:
        """If `True`, pipeline node is used in the context of a Spark Declarative Pipeline"""
        pl = self.parent_pipeline
        if pl:
            return pl.is_orchestrator_sdp
        return False

    @property
    def is_ldp_execute(self) -> bool:
        if not self.is_orchestrator_ldp:
            return False
        from laktory import is_ldp_execute

        return is_ldp_execute()

    @property
    def is_sdp_execute(self) -> bool:
        if not self.is_orchestrator_sdp:
            return False
        from laktory import is_sdp_execute

        return is_sdp_execute()

    # ----------------------------------------------------------------------- #
    # Paths                                                                   #
    # ----------------------------------------------------------------------- #

    @computed_field(description="root_path")
    @property
    def root_path(self) -> Path:
        if self.root_path_:
            return Path(self.root_path_)

        pl = self.parent_pipeline
        if pl and pl.root_path:
            return pl.root_path / self.name

        return Path(settings.runtime_root) / self.name

    @field_serializer("root_path", when_used="json")
    def serialize_path(self, value: Path) -> str:
        return value.as_posix()

    # ----------------------------------------------------------------------- #
    # Outputs and Sinks                                                       #
    # ----------------------------------------------------------------------- #

    @property
    def is_view(self) -> bool:
        is_view = False
        for s in self._sinks:
            if isinstance(s, TableDataSink) and s.table_type == "VIEW":
                is_view = True
                break
        return is_view

    @property
    def is_sql_expressible(self) -> bool:
        """`True` if the node can be executed on a SQL warehouse."""
        if self._transformer is None:
            return False
        if not self.sinks or len(self._sinks) != len(self.sinks):
            return False
        return self._transformer.is_sql_expressible and all(
            s.is_sql_expressible for s in self._sinks
        )

    @property
    def sql_statements(self) -> list[str]:
        """
        Generate one SQL statement per sink, suitable for execution on a SQL warehouse.

        Raises ValueError if the node is not SQL-expressible.
        """
        if not self.is_sql_expressible:
            raise ValueError(
                f"Node '{self.name}' is not SQL-expressible. "
                "Transformer must be a single SQL DataFrameExpr and all sinks must be "
                "TableDataSink with mode OVERWRITE, APPEND, or None (VIEW)."
            )

        select_sql = self.view_definition.to_sql()
        statements = []
        for sink in self.sinks:
            if sink.table_type == "VIEW":
                stmt = f"CREATE OR REPLACE VIEW {sink.full_name} AS\n{select_sql}"
            elif sink.mode == "APPEND":
                stmt = f"INSERT INTO {sink.full_name}\n{select_sql}"
            else:
                stmt = f"CREATE OR REPLACE TABLE {sink.full_name} AS\n{select_sql}"
            statements.append(stmt)
        return statements

    @property
    def stage_df(self) -> AnyFrame:
        """
        Dataframe resulting from reading source and applying transformer, before data quality checks are applied.
        """
        return self._stage_df

    @property
    def output_df(self) -> AnyFrame:
        """
        Dataframe resulting from reading source, applying transformer and dropping rows not meeting data quality
        expectations.
        """
        return self._output_df

    @property
    def quarantine_df(self) -> AnyFrame:
        """
        DataFrame storing `stage_df` rows not meeting data quality expectations.
        """
        return self._quarantine_df

    @property
    def output_sinks(self) -> list[DataSinksUnion]:
        """List of sinks writing the output DataFrame"""
        sinks = []
        for s in self._sinks:
            if not s.is_quarantine:
                sinks += [s]
        return sinks

    @property
    def quarantine_sinks(self) -> list[DataSinksUnion]:
        """List of sinks writing the quarantine DataFrame"""
        sinks = []
        for s in self._sinks:
            if s.is_quarantine:
                sinks += [s]
        return sinks

    @property
    def all_sinks(self):
        """List of all sinks (output and quarantine)."""
        return self.output_sinks + self.quarantine_sinks

    @property
    def sinks_count(self) -> int:
        """Total number of sinks."""
        return len(self.all_sinks)

    @property
    def has_output_sinks(self) -> bool:
        """`True` if node has at least one output sink."""
        return len(self.output_sinks) > 0

    # @property
    # def has_quarantine_sinks(self) -> bool:
    #     """`True` if node has at least one quarantine sink."""
    #     return len(self.quarantine_sinks) > 0

    @property
    def has_sinks(self) -> bool:
        """`True` if node has at least one sink."""
        return self.sinks_count > 0

    @property
    def primary_sink(self) -> DataSinksUnion | None:
        """Primary output sink used as a source for downstream nodes."""
        if not self.has_output_sinks:
            return None

        return self.output_sinks[0]

    # ----------------------------------------------------------------------- #
    # Expectations                                                            #
    # ----------------------------------------------------------------------- #

    @property
    def ldp_warning_expectations(self) -> dict[str, str]:
        expectations = {}
        for e in self.expectations:
            if e.is_ldp_compatible and e.action == "WARN":
                expectations[e.name] = e.expr.expr
        return expectations

    @property
    def ldp_drop_expectations(self) -> dict[str, str]:
        expectations = {}
        for e in self.expectations:
            if e.is_ldp_compatible and e.action in ["DROP", "QUARANTINE"]:
                expectations[e.name] = e.expr.expr
        return expectations

    @property
    def ldp_fail_expectations(self) -> dict[str, str]:
        expectations = {}
        for e in self.expectations:
            if e.is_ldp_compatible and e.action == "FAIL":
                expectations[e.name] = e.expr.expr
        return expectations

    @property
    def sdp_warning_expectations(self) -> dict[str, str]:
        expectations = {}
        for e in self.expectations:
            if e.is_sdp_compatible and e.action == "WARN":
                expectations[e.name] = e.expr.expr
        return expectations

    @property
    def sdp_drop_expectations(self) -> dict[str, str]:
        expectations = {}
        for e in self.expectations:
            if e.is_sdp_compatible and e.action in ["DROP", "QUARANTINE"]:
                expectations[e.name] = e.expr.expr
        return expectations

    @property
    def sdp_fail_expectations(self) -> dict[str, str]:
        expectations = {}
        for e in self.expectations:
            if e.is_sdp_compatible and e.action == "FAIL":
                expectations[e.name] = e.expr.expr
        return expectations

    @property
    def checks(self):
        return [e.check for e in self.expectations]

    # ----------------------------------------------------------------------- #
    # Upstream Nodes                                                          #
    # ----------------------------------------------------------------------- #

    @property
    def _dag_signature(self) -> tuple:
        # Node properties the pipeline execution plan DAG is built from
        return (
            self.name,
            self.execution_task_name,
            tuple(self.upstream_node_names),
            self.has_sinks,
            tuple(self.tags),
        )

    @property
    def upstream_node_names(self) -> list[str]:
        """Pipeline node names required to execute current node."""
        names = [
            src.node_name
            for src in self.sources
            if isinstance(src, PipelineNodeDataSource)
        ]
        names += self.depends_on
        if self._transformer:
            names += self._transformer.upstream_node_names
        return list(dict.fromkeys(names))  # deduplicate, preserve order

    # ----------------------------------------------------------------------- #
    # Data Sources                                                            #
    # ----------------------------------------------------------------------- #

    @property
    def data_sources(self) -> list[BaseDataSource]:
        """Get all sources feeding the pipeline node: explicit sources and {nodes.X} transformer references."""
        sources = list(self._sources)
        if self._transformer:
            sources += self._transformer.data_sources
        seen = set()
        unique = []
        for s in sources:
            key = (type(s), s._id)
            if key not in seen:
                seen.add(key)
                unique.append(s)
        return unique

    # ----------------------------------------------------------------------- #
    # Execution                                                               #
    # ----------------------------------------------------------------------- #

    def reset(
        self,
        mode: Literal["DROP", "TRUNCATE", "REPLACE"] | None = None,
    ):
        """
        Delete sinks data and checkpoints.

        Parameters
        ----------
        mode:
            Optional override for sinks `reset_mode` (`DROP`, `TRUNCATE` or
            `REPLACE`, case-insensitive).
        """
        _, mode = normalize_run_parameters("RESET_ONLY", mode)
        self._reset_sinks(mode)

    def _reset_sinks(self, mode, with_data: bool = False) -> None:
        """
        Reset the sinks. With `with_data` (full refresh), each sink gets the data it is
        about to write: a sink that keeps its table (`REPLACE`) replaces it with the
        schema of that data.
        """
        logger.info(f"Resetting pipeline node {self.name}")

        if self.has_sinks:
            for s in self.sinks:
                df = None
                if with_data:
                    df = self._quarantine_df if s.is_quarantine else self._output_df
                s.reset(mode=mode, df=df)
                if mode is not None and s.shared is not None:
                    self._reset_other_writers_checkpoints(s)

    def purge(
        self,
        mode: Literal["DROP", "TRUNCATE", "REPLACE"] | None = None,
    ):
        """
        Deprecated alias of `reset()`, removed in 0.15.0.
        """
        warn_deprecated(
            "`PipelineNode.purge()`",
            since="0.14.0",
            removed_in="0.15.0",
            replacement="`PipelineNode.reset()`",
        )
        self.reset(mode=mode)

    def _reset_other_writers_checkpoints(self, sink) -> None:
        """
        Reset the checkpoints of the other writers of a shared sink in the pipeline, after
        the whole target was reset (`reset_mode` override): resuming from their checkpoint
        would skip the data they already wrote, which is gone. They reprocess their source
        on their next run, whether or not they are part of this run.
        """
        pl = self.parent_pipeline
        if pl is None:
            return
        others = [
            o
            for o in pl.sink_targets.get(sink.reset_target, [])
            if o.parent_pipeline_node is not self
        ]
        for o in others:
            o._reset_checkpoint()
        if others:
            names = sorted({o.parent_pipeline_node.name for o in others})
            logger.info(
                f"Reset the checkpoints of nodes {names} also writing to "
                f"'{sink.reset_target}'."
            )

    def execute(
        self,
        apply_transformer: bool = True,
        write_sinks: bool = True,
        refresh: Literal["INCREMENTAL", "FULL", "RESET_ONLY"] = "INCREMENTAL",
        named_dfs: dict[str, AnyFrame] = None,
        update_tables_metadata: bool = True,
        reset_mode: Literal["DROP", "TRUNCATE", "REPLACE"] | None = None,
        full_refresh: bool | None = None,
    ) -> AnyFrame | None:
        """
        Execute pipeline node by:

        - Reading the source
        - Applying the user defined (and layer-specific if applicable) transformations
        - Checking expectations
        - Writing the sinks

        Parameters
        ----------
        apply_transformer:
            Flag to apply transformer in the execution
        write_sinks:
            Flag to include writing sink in the execution
        refresh:
            What the run does: `INCREMENTAL` (default), `FULL` (reset the sinks, then
            reprocess all the data) or `RESET_ONLY` (only reset the sinks, without reading or
            writing data). See `Pipeline.execute()`.
        named_dfs:
            Named DataFrame passed to transformer nodes
        update_tables_metadata:
            Update tables metadata
        reset_mode:
            Optional override for sinks `reset_mode` with `refresh` `FULL` or `RESET_ONLY`.
        full_refresh:
            Replaced by `refresh` in 0.13.0: `True` raises an error (use
            `refresh='FULL'`), `False` runs incrementally with a deprecation warning.
            Removed in 0.15.0.

        Returns
        -------
        :
            output DataFrame, `None` with `refresh='RESET_ONLY'`
        """
        logger.info(f"Executing pipeline node {self.name}")

        # Run parameters
        check_legacy_full_refresh(full_refresh)
        pl = self.parent_pipeline
        if pl is not None:
            refresh, reset_mode = pl.validate_run_parameters(
                refresh, reset_mode, node_names=[self.name]
            )
        else:
            refresh, reset_mode = normalize_run_parameters(refresh, reset_mode)

        if refresh == "RESET_ONLY":
            self.reset(mode=reset_mode)
            return None

        # Install dependencies
        if pl and not pl._imports_imported:
            for package_name in pl._imports:
                try:
                    logger.info(f"Importing {package_name}")
                    importlib.import_module(package_name)
                except ModuleNotFoundError:
                    logger.info(f"Importing {package_name} failed.")
            pl._imports_imported = True

        # Skip sink writes when a declarative pipeline framework owns them
        if self.is_orchestrator_ldp or self.is_orchestrator_sdp:
            logger.info(
                "Declarative pipeline orchestrator selected. Sinks writing will be skipped."
            )
            write_sinks = False
            refresh = "INCREMENTAL"

        # Read all declared sources into named_dfs with "sources." prefix
        if named_dfs is None:
            named_dfs = {}
        for src in self.sources:
            src_key = src.name if src.name else "df"
            named_dfs[f"sources.{src_key}"] = src.read()

        # Primary df: always the first declared source of THIS node
        if self.sources:
            first_src_key = self.sources[0].name if self.sources[0].name else "df"
            self._stage_df = named_dfs.get(f"sources.{first_src_key}")
        else:
            self._stage_df = None

        # Pre-load upstream nodes referenced in transformer ({nodes.X} in SQL/method args)
        if apply_transformer and self.transformer and self.parent_pipeline:
            for upstream_name in self.transformer.upstream_node_names:
                key = f"nodes.{upstream_name}"
                if key not in named_dfs:
                    # Reuse if already loaded via a sources entry for the same node
                    existing = next(
                        (
                            df
                            for src, df in (
                                (
                                    src,
                                    named_dfs.get(
                                        f"sources.{src.name if src.name else 'df'}"
                                    ),
                                )
                                for src in self.sources
                                if isinstance(src, PipelineNodeDataSource)
                                and src.node_name == upstream_name
                            )
                            if df is not None
                        ),
                        None,
                    )
                    if existing is not None:
                        named_dfs[key] = existing
                    else:
                        tmp = PipelineNodeDataSource(node_name=upstream_name)
                        tmp._parent = self
                        named_dfs[key] = tmp.read()

        # Apply transformer
        if apply_transformer and self.transformer:
            self._stage_df = self.transformer.execute(
                self._stage_df, named_dfs=named_dfs
            )

        # Check expectations
        self._output_df = self._stage_df
        self._quarantine_df = None
        self.check_expectations()

        # Full refresh: reset once the data is defined (not computed), before writing:
        # a table kept by the reset (`REPLACE`) gets the schema of the data.
        if refresh == "FULL":
            _, mode = normalize_run_parameters("RESET_ONLY", reset_mode)
            self._reset_sinks(mode, with_data=True)

        # Output and Quarantine to Sinks
        if write_sinks and self.sinks:
            view_definition = self.view_definition

            for s in self.sinks:
                # Get DataFrame
                _df = self._output_df
                if s.is_quarantine:
                    _df = self._quarantine_df

                # Create Sink
                s.create(df=_df)

                _is_update_metadata = (
                    update_tables_metadata and s.metadata and not self.is_ldp_execute
                )

                if self.is_view:
                    s.write(view_definition=view_definition)
                    if _is_update_metadata:
                        s.metadata.execute()
                    self._output_df = s.as_source().read()
                else:
                    if _is_update_metadata:
                        s.metadata.execute()
                    try:
                        s.write(df=_df)
                    except Exception as error:
                        # Micro-batches committed before the failure were written: report them
                        self._report_streaming_expectations(s)
                        self._raise_streaming_expectation_error(error)
                        raise
                    self._report_streaming_expectations(s)

                    # Metadata update required because of schema overwrite
                    if _is_update_metadata and s.metadata.update_required:
                        s.metadata.execute()

        return self._output_df

    # ----------------------------------------------------------------------- #
    # Streaming Expectations                                                  #
    # ----------------------------------------------------------------------- #

    def _new_expectations_metrics_name(self) -> str:
        """
        Name of the observed metrics of the node expectations on a stream, unique
        for each read of the node: a downstream query may read a node without
        sinks more than once (e.g. through two branches), and Spark rejects two
        observations with the same name and different plans.
        """
        return f"{_METRICS_PREFIX}{self.name}:{next(_metrics_counter)}"

    @staticmethod
    def _metrics_node_name(metrics_name: str) -> str | None:
        """Node name of an observed metrics name, `None` if not Laktory's"""
        if not metrics_name.startswith(_METRICS_PREFIX):
            return None
        return metrics_name[len(_METRICS_PREFIX) :].rsplit(":", 1)[0]

    @staticmethod
    def _expectation_column(i: int) -> str:
        return f"__laktory_expectation_{i}"

    def _expectation_fail_msg(self, e: DataQualityExpectation) -> str:
        return (
            f"Expectation '{e.name}' failed on node '{self.name}' | expr: {e.expr.expr}"
        )

    def _with_streaming_expectations(self, df):
        """
        Add the expectations to a streaming DataFrame plan, so they are checked in
        the queries writing it (the sinks of the node, or of a downstream node for
        a node without sinks), without a query or checkpoint of their own:

        - the number of rows and of failing rows of each expectation are observed
          metrics (`observe`), read from the progress of the sink queries;
        - a failing row of a `FAIL` expectation raises an error
          (`raise_error`) in a filter, which aborts the micro-batch before it is
          committed. A filter can't be pruned, unlike an unused column.

        Streaming expectations are `ROW` expectations with no tolerance (see
        `validate_expectations`), so each is a condition on a single row. A row
        where the condition is `NULL` fails, as in the batch check.
        """
        import pyspark.sql.functions as F

        cols = [self._expectation_column(i) for i in range(len(self.expectations))]
        df = df.with_columns(
            *[
                nw.when(e.fail_filter.fill_null(True))
                .then(nw.lit(1))
                .otherwise(nw.lit(0))
                .alias(c)
                for e, c in zip(self.expectations, cols)
            ]
        )
        df = df.to_native()
        df = df.observe(
            self._new_expectations_metrics_name(),
            F.count(F.lit(1)).alias("rows"),
            *[F.sum(c).alias(c) for c in cols],
        )
        for e, c in zip(self.expectations, cols):
            if e.action == "FAIL":
                df = df.filter(
                    F.when(
                        F.col(c) == 1,
                        F.raise_error(F.lit(self._expectation_fail_msg(e))),
                    ).otherwise(F.lit(True))
                )
        df = df.drop(*cols)
        return nw.from_native(df)

    def _report_streaming_expectations(self, sink: BaseDataSink) -> None:
        """
        Set the checks of the expectations observed in the last streaming write
        of `sink` (summed over its micro-batches), and warn for the failing ones.
        The metrics of an upstream node without sinks come with the query of the
        downstream node that reads it. When the query reads the node more than
        once (e.g. through two branches), each read sees the same rows: the
        largest counts of the micro-batch are kept, not their sum.
        """
        progress = sink.streaming_progress
        if not progress:
            return

        metrics = {}  # node name -> summed counts
        for p in progress:
            batch = {}  # node name -> counts of this micro-batch
            for name, m in (p.get("observedMetrics") or {}).items():
                node_name = self._metrics_node_name(name)
                if node_name is None:
                    continue
                acc = batch.setdefault(node_name, {})
                for k, v in _observed_metric_values(m).items():
                    acc[k] = max(acc.get(k, 0), v or 0)
            for node_name, counts in batch.items():
                acc = metrics.setdefault(node_name, {})
                for k, v in counts.items():
                    acc[k] = acc.get(k, 0) + v

        pl = self.parent_pipeline
        nodes = pl.nodes if pl is not None else [self]
        for node in nodes:
            m = metrics.get(node.name)
            if m is None:
                continue
            rows_count = m.get("rows", 0)
            for i, e in enumerate(node.expectations):
                fails_count = m.get(node._expectation_column(i), 0)
                status = "FAIL" if fails_count > (e.tolerance.abs or 0) else "PASS"
                e._check = DataQualityCheck(
                    fails_count=fails_count, rows_count=rows_count, status=status
                )
                logger.info(
                    f"Checking expectation '{e.name}' of node '{node.name}' in sink "
                    f"'{sink._id}' | status : {status} - failed rows : {fails_count} / "
                    f"{rows_count}"
                )
                # A FAIL expectation raises in the query, before the micro-batch is committed
                if e.action != "FAIL":
                    e.raise_or_warn(node)

    def _raise_streaming_expectation_error(self, error: Exception) -> None:
        """
        Raise `DataQualityCheckFailedError` from a streaming query error raised by
        a `FAIL` expectation of this node, or of an upstream node without sinks.
        """
        msg = str(error)
        pl = self.parent_pipeline
        nodes = pl.nodes if pl is not None else [self]
        for node in nodes:
            for e in node.expectations:
                if e.action == "FAIL" and node._expectation_fail_msg(e) in msg:
                    e._check = DataQualityCheck(status="FAIL")
                    raise DataQualityCheckFailedError(e, node) from error

    def check_expectations(self):
        """
        Check expectations, raise errors, warnings where required and build
        filtered and quarantine DataFrames.

        Some actions have to be disabled when selected orchestrator is
        Databricks LDP:

        * Raising error on Failure when expectation is supported by LDP
        * Dropping rows when expectation is supported by LDP

        On a streaming DataFrame, the checks are not run here but added to the
        stage DataFrame plan, so they run in the sink queries, micro-batch by
        micro-batch: a `FAIL` expectation aborts the micro-batch before it is
        committed and the counts of failing rows are observed metrics, reported
        after each sink write (see `_with_streaming_expectations`).
        """

        # Data Quality Checks
        qfilter = None  # Quarantine filter
        kfilter = None  # Keep filter
        if self._stage_df is None:
            # Node without source or transformer
            return
        if not self.expectations:
            return
        if self.is_sdp_execute:
            # SDP blocks DataFrame analysis (AnalyzePlan RPCs) inside decorated
            # functions. SDP-compatible expectations are enforced via @dp.expect_*
            # decorators in laktory_sdp.py; Laktory cannot run checks in-process.
            names = [e.name for e in self.expectations if not e.is_sdp_compatible]
            if names:
                raise TypeError(
                    f"Expectations {names} are not natively supported by SDP and "
                    "cannot be enforced inside an SDP decorated function."
                )
            return
        is_streaming = getattr(nw.to_native(self._stage_df), "isStreaming", False)

        def _batch_check(df, node):
            for e in node.expectations:
                # Run Check: this only warn or raise exceptions.
                if not e.is_sdp_managed:
                    e.run_check(
                        df,
                        raise_or_warn=True,
                        node=node,
                    )

        logger.info("Checking Data Quality Expectations")

        if not is_streaming:
            _batch_check(
                self._stage_df,
                self,
            )

        else:
            skip = False

            if self.is_ldp_execute:
                names = []
                for e in self.expectations:
                    if not e.is_ldp_compatible:
                        names += [e.name]
                if names:
                    raise TypeError(
                        f"Expectations {names} are not natively supported by Lakeflow and can't be computed on a streaming DataFrame with Lakeflow executor."
                    )

                skip = True

            backend = DataFrameBackends.from_df(self._stage_df)
            if backend not in STREAMING_BACKENDS:
                raise TypeError(
                    f"DataFrame backend {backend} is not supported for streaming operations"
                )

            if not skip:
                self._stage_df = self._with_streaming_expectations(self._stage_df)

        # Build Filters
        for e in self.expectations:
            # Update Keep Filter
            if not e.is_sdp_managed:
                _filter = e.keep_filter
                if _filter is not None:
                    if kfilter is None:
                        kfilter = _filter
                    else:
                        kfilter = kfilter & _filter

            # Update Quarantine Filter
            _filter = e.quarantine_filter
            if _filter is not None:
                if qfilter is None:
                    qfilter = _filter
                else:
                    qfilter = qfilter & _filter

        if qfilter is not None:
            logger.info("Building quarantine DataFrame")
            self._quarantine_df = self._stage_df.filter(qfilter)
        else:
            self._quarantine_df = self._stage_df  # .filter("False")

        if kfilter is not None:
            logger.info("Dropping invalid rows")
            self._output_df = self._stage_df.filter(kfilter)
        else:
            self._output_df = self._stage_df
