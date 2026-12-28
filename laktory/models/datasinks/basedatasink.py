import hashlib
import os
import random
import shutil
import time
import uuid
import warnings
from pathlib import Path
from typing import Any
from typing import Literal

import narwhals as nw
from pydantic import AliasChoices
from pydantic import Field
from pydantic import computed_field
from pydantic import field_serializer
from pydantic import field_validator
from pydantic import model_validator

from laktory._deprecation import warn_deprecated
from laktory._logger import get_logger
from laktory.enums import DataFrameBackends
from laktory.models.basemodel import BaseModel
from laktory.models.dataframe.dataframeschema import DataFrameSchema
from laktory.models.datasinks.customwriter import CustomWriter
from laktory.models.datasinks.mergecdcoptions import DataSinkMergeCDCOptions
from laktory.models.datasinks.sharedoptions import DataSinkSharedOptions
from laktory.models.pipelinechild import PipelineChild
from laktory.models.readerwritermethod import ReaderWriterMethod
from laktory.typing import AnyFrame
from laktory.typing import _is_placeholder

logger = get_logger(__name__)

RESET_MODES = ["DROP", "TRUNCATE", "REPLACE"]


def is_concurrent_commit_error(e: Exception) -> bool:
    """
    `True` if a Delta commit failed because of a concurrent transaction: Spark
    `DELTA_CONCURRENT_*` exceptions (e.g. `ConcurrentAppendException`) and deltalake
    `CommitFailedError` ("a concurrent transaction ...").
    """
    return "concurrent" in str(e).lower()


def retry_on_concurrent_commit(
    fn, label: str, attempts: int = 5, wait: float = 1.0
) -> Any:
    """
    Call `fn`, retrying when its Delta commit fails because of a concurrent transaction.
    The writers of a shared sink run independently: a writer deleting its rows (full
    refresh, reset) may conflict with another writer appending to the same table (Spark
    `ConcurrentAppendException` on the delete, deltalake `CommitFailedError` on the
    append). A failed commit writes nothing, so the operation can be retried.

    Parameters
    ----------
    fn:
        Operation to execute
    label:
        Target description, for logs
    attempts:
        Maximum number of attempts
    wait:
        Base delay (seconds) before the first retry, doubled for each retry, with jitter

    Returns
    -------
    :
        Output of `fn`
    """
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as e:
            if attempt == attempts or not is_concurrent_commit_error(e):
                raise
            delay = wait * 2 ** (attempt - 1) * (1 + random.random())
            logger.info(
                f"Concurrent update of {label}, retrying in {delay:.1f}s "
                f"(attempt {attempt + 1}/{attempts})"
            )
            time.sleep(delay)


def _progress_to_dict(progress) -> dict:
    """Streaming query progress as a dict: classic Spark returns dicts or
    `StreamingQueryProgress` objects depending on the version, Spark Connect objects."""
    if isinstance(progress, dict):
        return progress
    import json

    return json.loads(progress.json)


def reset_checkpoint(path, dataframe_backend, label: str = "checkpoint") -> None:
    """
    Delete a streaming checkpoint from the local file system, DBFS or Unity Catalog
    Volumes.
    """
    if not path:
        return

    # Local file system or FUSE-mounted Unity Catalog Volumes
    if os.path.exists(path):
        logger.info(f"Deleting {label} at {path}")
        shutil.rmtree(path)
        return

    # If spark is not used, dbfs is most likely not used
    if dataframe_backend != DataFrameBackends.PYSPARK:
        return

    _path = Path(path).as_posix()
    is_volume = _path.startswith(("/Volumes/", "dbfs:/Volumes/"))

    try:
        from databricks.sdk import WorkspaceClient

        w = WorkspaceClient()
    except (
        ModuleNotFoundError,  # SDK not installed
        ImportError,  # SDK with different version / API
        ValueError,  # client not configure (would never happen in a notebook)
    ):
        if is_volume:
            logger.warning(
                f"{label.capitalize()} at {_path} is not visible on the local file "
                "system and no Databricks workspace client is available. Skipping."
            )
        return

    # Format path for DBFS
    if not _path.startswith("/") and not _path.startswith("dbfs:"):
        _path = "/" + _path
    if _path.startswith("/dbfs/"):
        _path = _path.replace("/dbfs/", "dbfs:/")
    if not _path.startswith("dbfs:"):
        _path = "dbfs:" + _path

    # The SDK routes Volumes paths to the Files API and others to the DBFS API
    if not w.dbfs.exists(_path):
        logger.info(f"{label.capitalize()} at {_path} does not exist. Skipping.")
        return

    logger.info(f"Deleting {label} at {_path}.")
    w.dbfs.delete(_path, recursive=True)


SUPPORTED_BACKENDS = [DataFrameBackends.POLARS, DataFrameBackends.PYSPARK]
LAKTORY_MODES = ["MERGE"]
SPARK_MODES = [
    "OVERWRITE",
    "APPEND",
    "IGNORE",
    "ERROR",
    "ERRORIFEXISTS",
] + LAKTORY_MODES
SPARK_STREAMING_MODES = ["APPEND", "COMPLETE", "UPDATE"] + LAKTORY_MODES
POLARS_DELTA_MODES = ["ERROR", "APPEND", "OVERWRITE"] + LAKTORY_MODES
SUPPORTED_MODES = tuple(set(SPARK_MODES + SPARK_STREAMING_MODES + POLARS_DELTA_MODES))


class BaseDataSink(BaseModel, PipelineChild):
    """Base class for data sinks"""

    as_stream: bool | None = Field(
        None,
        description="If `True` output DataFrame is written as Streaming DataFrame. If `None`, write mode is derived from"
        "DataFrame.",
    )
    databricks_data_profiling_config: Literal[None] = Field(
        None, description="Databricks Data Quality Monitor data profiling configuration"
    )
    checkpoint_path_: str | Path | None = Field(
        None,
        description="Path to which the checkpoint file for which a streaming dataframe should be written.",
        validation_alias=AliasChoices("checkpoint_path", "checkpoint_path_"),
        exclude=True,
    )
    is_quarantine: bool = Field(
        False,
        description="Sink used to store quarantined results from a pipeline node expectations.",
    )
    type: Literal["FILE", "HIVE_METASTORE", "UNITY_CATALOG"] = Field(
        ..., description="Name of the data sink type"
    )
    metadata: Literal[None] = Field(None, description="Table and columns metadata.")
    merge_cdc_options: DataSinkMergeCDCOptions = Field(
        None,
        description="Merge options to handle input DataFrames that are Change Data Capture (CDC). Only used when `MERGE` mode is selected.",
    )  # TODO: Review parameter name
    reset_mode: Literal["DROP", "TRUNCATE", "REPLACE"] | None = Field(
        None,
        description="""
        Strategy used to reset this sink's data on a full refresh or a reset run.

        - REPLACE: Replace the table with an empty one (`CREATE OR REPLACE TABLE`), keeping
          the Unity Catalog table, its grants, tags, history and properties, with the schema
          of the data written next. Streaming consumers of the table still need a full
          refresh (new Delta table id). On a view, keep the view (same table id, grants, tags,
          comment and properties): the next write replaces its definition. Default for Delta
          tables and views, not supported by other sinks nor with declarative orchestrators.
        - DROP: Drop the table (or delete the file/data) entirely, then recreate it on next
          write. Default for other sinks.
        - TRUNCATE: Remove all rows but keep the table/schema/location intact. Only supported
          by tables (not views) and DELTA file sinks, not with declarative orchestrators.

        Ignored by shared sinks (`shared`), which only delete the rows of their writer. To
        reset only part of a table, declare the rows owned by the sink with `shared.where`.
        Can be overridden for a single run (`reset_mode` run parameter).
        """,
    )

    shared: DataSinkSharedOptions | None = Field(
        None,
        description="""
        Options for a sink written by multiple writers: each writer owns its rows, identified
        by a writer column or a SQL predicate, and a full refresh of a writer only deletes its
        own rows. Required on every sink of a target written by several nodes or pipelines.
        `true` for the default options. See `DataSinkSharedOptions`.
        """,
    )

    @field_validator("shared", mode="before")
    @classmethod
    def shared_is_options(cls, v):
        # `shared: true` is a shorthand for default options
        if v is True:
            return {}
        if v is False:
            return None
        return v

    @model_validator(mode="after")
    def validate_shared(self) -> Any:
        if self.shared is None:
            return self
        if self.mode not in [None, "APPEND"]:
            raise ValueError(
                f"Shared sinks (`shared`) only support `APPEND` mode, not '{self.mode}'."
            )
        if not self._supports_shared:
            raise ValueError(
                f"Shared sinks (`shared`) are not supported for {type(self).__name__} with "
                f"format '{getattr(self, 'format', None)}'. They require a DELTA table or "
                "file sink."
            )
        return self

    mode: Literal.__getitem__(SUPPORTED_MODES) | None = Field(
        None,
        description="""
        Write mode.
        
        Spark
        -----
        - OVERWRITE: Overwrite existing data.
        - APPEND: Append contents of this DataFrame to existing data.
        - ERROR: Throw an exception if data already exists.
        - IGNORE: Silently ignore this operation if data already exists.

        Spark Streaming
        ---------------
        - APPEND: Only the new rows in the streaming DataFrame/Dataset will be written to the sink.
        - COMPLETE: All the rows in the streaming DataFrame/Dataset will be written to the sink every time there are some updates.
        - UPDATE: Only the rows that were updated in the streaming DataFrame/Dataset will be written to the sink every time there are some updates.

        Polars Delta
        ------------
        - OVERWRITE: Overwrite existing data.
        - APPEND: Append contents of this DataFrame to existing data.
        - ERROR: Throw an exception if data already exists.
        - IGNORE: Silently ignore this operation if data already exists.

        Laktory
        -------
        - MERGE: Append, update and optionally delete records. Only supported for DELTA format. Requires cdc specification.
        """,
    )
    schema_definition: DataFrameSchema = Field(
        None,
        validation_alias=AliasChoices("schema", "schema_definition"),
        description="Explicit table schema used when creating the table. If not set, schema is inferred from the transformer output DataFrame.",
    )
    writer_kwargs: dict[str, Any] = Field(
        {},
        description="Keyword arguments passed directly to dataframe backend writer. Passed to `.options()` method when using PySpark.",
    )
    writer_methods: list[ReaderWriterMethod] = Field(
        [], description="DataFrame backend writer methods."
    )
    custom_writer: CustomWriter | None = Field(
        None,
        description=(
            "Custom writer that fully replaces Laktory's built-in write logic. "
            "Laktory manages the streaming query lifecycle "
            "(foreachBatch, trigger, checkpoint, start/await). "
            "Can be set as a plain string (func_name only) or a full CustomWriter object "
            "with func_name, func_args, and func_kwargs. "
            "Mutually exclusive with `mode` and `merge_cdc_options`. "
            "On a stream, the counts of failing rows of the node expectations are "
            "computed each time the writer evaluates the micro-batch: evaluate it once "
            "to keep them exact."
        ),
    )
    _streaming_progress: list[dict] | None = None

    @field_validator("custom_writer", mode="before")
    @classmethod
    def coerce_custom_writer(cls, v):
        if isinstance(v, str):
            return {"func_name": v}
        return v

    @model_validator(mode="after")
    def custom_writer_is_exclusive(self) -> Any:
        if self.custom_writer:
            if self.mode is not None:
                raise ValueError("`custom_writer` and `mode` are mutually exclusive.")
            if self.merge_cdc_options is not None:
                raise ValueError(
                    "`custom_writer` and `merge_cdc_options` are mutually exclusive."
                )

            from laktory.models.pipeline.orchestrators.lakeflowdeclarativepipelineorchestrator import (
                LakeflowDeclarativePipelineOrchestrator,
            )

            if (
                self.parent_pipeline
                and self.parent_pipeline.orchestrator
                and isinstance(
                    self.parent_pipeline.orchestrator,
                    LakeflowDeclarativePipelineOrchestrator,
                )
            ):
                raise ValueError(
                    "`custom_writer` is not supported when using the Databricks Declarative Pipelines orchestrator."
                )
        return self

    @model_validator(mode="after")
    def merge_has_options(self) -> Any:
        if self.mode == "MERGE":
            if self.merge_cdc_options is None:
                raise ValueError(
                    "If 'MERGE' `mode` is selected, `merge_cdc_options` must be specified."
                )

            from laktory.models.pipeline.orchestrators.lakeflowdeclarativepipelineorchestrator import (
                LakeflowDeclarativePipelineOrchestrator,
            )

            if (
                self.parent_pipeline
                and self.parent_pipeline.orchestrator
                and isinstance(
                    self.parent_pipeline.orchestrator,
                    LakeflowDeclarativePipelineOrchestrator,
                )
            ):
                if self.merge_cdc_options.order_by is None:
                    raise ValueError(
                        "`merge_cdc_options` requires a value for `order_by` when Databricks Pipeline orchestrator is selected."
                    )

        return self

    @model_validator(mode="after")
    def validate_reset_mode(self) -> Any:
        mode = self.reset_mode
        if mode is None or mode in self._supported_reset_modes:
            return self

        if _is_placeholder(mode):
            # `${vars.x}`: validated again once the variable is injected
            return self

        if self._is_declarative:
            raise ValueError(
                f"`reset_mode` '{mode}' has no effect when using the "
                f"{type(self.parent_pipeline.orchestrator).__name__} - the full refresh is "
                "handled entirely by the Databricks/Spark Declarative Pipelines engine, "
                "which never calls Laktory's `reset()`. Remove `reset_mode` from this sink, "
                "or use the LAKEFLOW_JOB orchestrator."
            )
        raise ValueError(
            f"`reset_mode` '{mode}' is not supported by {self._reset_mode_label}: use "
            f"{self._supported_reset_modes}."
        )

    @property
    def _is_declarative(self) -> bool:
        """`True` if the sink is written by a declarative pipeline engine"""
        pl = self.parent_pipeline
        return pl is not None and (pl.is_orchestrator_ldp or pl.is_orchestrator_sdp)

    @property
    def _supported_reset_modes(self) -> list[str]:
        """`reset_mode` values the sink supports"""
        if self._is_declarative:
            return ["DROP"]
        return ["DROP", "TRUNCATE"]

    @property
    def _default_reset_mode(self) -> str:
        """`reset_mode` used when the sink does not set one"""
        return "DROP"

    @property
    def _reset_mode_label(self) -> str:
        return type(self).__name__

    def _get_reset_mode(self, mode: str | None = None) -> str:
        """
        `reset_mode` used to reset the sink: the run override `mode` if set, otherwise
        `reset_mode`, otherwise the sink default (`REPLACE` for Delta tables, `DROP`
        otherwise). An override the sink doesn't support falls back to `DROP`. The
        override is case-insensitive, as for a run.
        """
        if mode is not None:
            mode = mode.upper()
            if mode not in RESET_MODES:
                raise ValueError(
                    f"`reset_mode` override '{mode}' is not supported. Use one of "
                    f"{RESET_MODES}."
                )
            if mode not in self._supported_reset_modes:
                logger.warning(
                    f"`reset_mode` override '{mode}' is not supported by "
                    f"{self._reset_mode_label}: using 'DROP'."
                )
                return "DROP"
            return mode

        if self.reset_mode is not None:
            return self.reset_mode
        return self._default_reset_mode

    # ----------------------------------------------------------------------- #
    # Children                                                                #
    # ----------------------------------------------------------------------- #

    @property
    def children_names(self):
        return ["custom_writer", "merge_cdc_options", "shared"]

    # -------------------------------------------------------------------------------- #
    # Properties                                                                       #
    # -------------------------------------------------------------------------------- #

    @property
    def _id(self):
        raise NotImplementedError()

    @property
    def _uuid(self) -> str:
        _id = self._id
        hash_object = hashlib.sha1(_id.encode())
        hash_digest = hash_object.hexdigest()
        return str(uuid.UUID(hash_digest[:32]))

    @computed_field(description="checkpoint_path")
    @property
    def checkpoint_path(self) -> Path | None:
        if self.checkpoint_path_:
            return Path(self.checkpoint_path_)

        node = self.parent_pipeline_node

        if node and node.root_path:
            for i, s in enumerate(node.all_sinks):
                if s == self:
                    return node.root_path / "checkpoints" / f"sink-{self._uuid}"
        return None

    @field_serializer("checkpoint_path", when_used="json")
    def serialize_path(self, value: Path) -> str | None:
        # Derived from a sink resolved at run time (`${params.<name>}`): left out of the
        # dump so that it's derived again once resolved and each run gets its own
        # checkpoint
        if not self.checkpoint_path_ and "${params." in self._id:
            return None
        return value.as_posix()

    def is_streaming(self, df=None) -> bool:
        """
        Return `True` if the write should use Spark Structured Streaming.

        Resolution order:
        1. If a Narwhals-wrapped PySpark DataFrame is provided, read its native
           ``isStreaming`` attribute.
        2. Fall back to ``self.as_stream`` (explicit sink configuration).
        3. Fall back to the parent node's source ``as_stream`` flag.
        4. Default to ``False`` (static write).

        If both the DataFrame state and the configuration are set and they
        disagree, a ``TypeError`` is raised to surface the misconfiguration
        early.

        Parameters
        ----------
        df:
            Optional Narwhals DataFrame or LazyFrame. Must be passed before
            calling ``.to_native()`` so that the Narwhals ``implementation``
            attribute is still available.
        """
        # Check if DataFrame is streaming
        df_is_streaming = None
        if df is not None:
            df = nw.from_native(df)
            dataframe_backend = DataFrameBackends(df.implementation)
            if dataframe_backend == DataFrameBackends.PYSPARK:
                df_is_streaming = df.to_native().isStreaming

        # Check if configured as stream from writer or source
        configured_as_stream = self.as_stream
        if configured_as_stream is None:
            node = self.parent_pipeline_node
            if node is not None and node.sources:
                configured_as_stream = node.has_streaming_source

        # Resolve conflict
        if df_is_streaming is not None and configured_as_stream is not None:
            if df_is_streaming != configured_as_stream:
                if df_is_streaming:
                    raise TypeError(
                        "Sink configured as static, but received dataframe is streaming."
                    )
                else:
                    raise TypeError(
                        "Sink configured as stream, but received dataframe is not streaming."
                    )

        is_streaming = df_is_streaming or configured_as_stream or False

        return is_streaming

    # -------------------------------------------------------------------------------- #
    # CDC                                                                              #
    # -------------------------------------------------------------------------------- #

    @property
    def is_sql_expressible(self) -> bool:
        return False

    @property
    def is_cdc(self) -> bool:
        return self.merge_cdc_options is not None

    @property
    def sdp_pre_merge_view_name(self):
        """
        SPD view applying node transformer prior to applying CDC changes.
        """
        return "_" + self.sdp_table_or_view_name.split(".")[-1]

    @property
    def ldp_auto_cdc_flow_kwargs(self) -> dict[str, str]:
        """
        Keyword arguments for dp.create_auto_cdc_flow function
        """
        cdc = self.merge_cdc_options
        return {
            "apply_as_deletes": cdc.delete_where,
            # "apply_as_truncates": ,  # NOT SUPPORTED
            "column_list": cdc.include_columns,
            "except_column_list": cdc.exclude_columns,
            "ignore_null_updates": cdc.ignore_null_updates,
            "keys": cdc.primary_keys,
            "sequence_by": cdc.order_by,
            "source": self.sdp_pre_merge_view_name,
            "stored_as_scd_type": cdc.scd_type,
            "target": self.table_name,
            # "track_history_column_list": cdc.track_history_columns,  # NOT SUPPORTED
            # "track_history_except_column_list": cdc.track_history_except_columns,  # NOT SUPPORTED
        }

    # -------------------------------------------------------------------------------- #
    # Create                                                                           #
    # -------------------------------------------------------------------------------- #

    def _update_backend_from_df(self, df):
        dataframe_backend = DataFrameBackends(df.implementation)
        if dataframe_backend not in SUPPORTED_BACKENDS:
            raise ValueError(
                f"DataFrame provided is of {dataframe_backend} backend, which is not supported."
            )

        if self.dataframe_backend_ and self.dataframe_backend_ != dataframe_backend:
            raise ValueError(
                f"DataFrame provided is {dataframe_backend} and source has been configure with {self.dataframe_backend_} backend."
            )
        self.dataframe_backend_ = dataframe_backend

    def _get_create_schema(self, df):
        schema = None
        dataframe_backend = None
        if self.schema_definition:
            schema = self.schema_definition
            if self.shared is not None and self.shared.uses_writer_column:
                columns = [c for c in schema.columns if c.name != self.shared.column]
                schema = DataFrameSchema(
                    columns=[{"name": self.shared.column, "dtype": "string"}]
                    + [c.model_dump(exclude_unset=True) for c in columns]
                )
        elif df is not None:
            df = self.with_writer_column(df)
            schema = DataFrameSchema.from_df(df)
            dataframe_backend = DataFrameBackends.from_df(df)

        # TODO: We should probably validate that the schema from the DataFrame matches
        # the schema_definition if provided.

        if schema is None:
            return

        return schema.to_native(dataframe_backend=dataframe_backend)

    def create(self, df: "AnyFrame" = None) -> bool:
        """
        Initialize the sink if required.

        Some sinks (e.g., Unity Catalog or Delta tables) must exist before
        metadata can be applied or data can be written in append mode.

        Parameters
        ----------
        df : DataFrame
            Input DataFrame that may be used during sink initialization.

        Returns
        -------
        bool
            True if the sink was created, False if it already existed or if
            creation is not required.

        Notes
        -----
        This method is intended to be overridden by subclasses to implement
        sink-specific initialization logic.
        """
        return False

    # -------------------------------------------------------------------------------- #
    # Write                                                                            #
    # -------------------------------------------------------------------------------- #

    @property
    def streaming_progress(self) -> list[dict] | None:
        """
        Progress of each micro-batch of the last streaming write, ordered by batch id
        (Spark `StreamingQueryProgress` as a dict). `None` if the last write was not
        streaming. Holds the observed metrics of the node expectations.
        """
        return self._streaming_progress

    def _await_streaming_query(self, query, poll_seconds: float = 1) -> None:
        """
        Wait for a streaming query to terminate and keep the progress of each of its
        micro-batches: `query.recentProgress` only retains the last ones
        (`spark.sql.streaming.numRecentProgressUpdates`, 100 by default), so it is read
        while the query runs, every `poll_seconds`. Micro-batches that dropped out of
        it between two reads are missing: a warning says so, since the expectation
        counts of the write are then partial.
        """
        progress = {}

        def _collect():
            for p in query.recentProgress:
                p = _progress_to_dict(p)
                progress[p.get("batchId")] = p

        try:
            while not query.awaitTermination(poll_seconds):
                _collect()
        finally:
            _collect()
            self._streaming_progress = [
                progress[k] for k in sorted(progress, key=lambda k: (k is None, k))
            ]
            ids = sorted(k for k in progress if k is not None)
            missing = [
                f"{a + 1}-{b - 1}" if b - a > 2 else str(a + 1)
                for a, b in zip(ids, ids[1:])
                if b - a > 1
            ]
            if missing:
                warnings.warn(
                    f"Sink '{self._id}': the progress of micro-batches "
                    f"{', '.join(missing)} of the streaming write is missing, so the "
                    "expectation counts of this write are partial. More micro-batches "
                    "completed between two reads than Spark keeps "
                    "(`spark.sql.streaming.numRecentProgressUpdates`): increase it."
                )

    def _validate_format(self):
        return None

    def _validate_mode(self, mode, df):
        if self.dataframe_backend == DataFrameBackends.POLARS:
            self._validate_mode_polars(mode, df)
        elif self.dataframe_backend == DataFrameBackends.PYSPARK:
            self._validate_mode_spark(mode, df)

    def write(
        self,
        df: AnyFrame = None,
        view_definition: str = None,
        mode: str = None,
    ) -> None:
        """
        Write dataframe into sink.

        Parameters
        ----------
        df:
            Input dataframe.
        mode:
            Write mode overwrite of the sink default mode.
        view_definition:
            View definition for table data sinks of `VIEW` type
        """

        logger.info("Write initiated.")
        self._streaming_progress = None

        if getattr(self, "table_type", None) == "VIEW":
            if view_definition is None:
                raise ValueError(f"`view_definition` for '{self._id}' is `None`")

            from laktory.models.dataframe.dataframeexpr import DataFrameExpr

            if not isinstance(view_definition, DataFrameExpr):
                view_definition = DataFrameExpr(expr=view_definition)

            if self.dataframe_backend == DataFrameBackends.PYSPARK:
                self._write_spark_view(view_definition)
            elif self.dataframe_backend == DataFrameBackends.POLARS:
                self._write_polars_view(view_definition)
            else:
                raise ValueError(
                    f"DataFrame backend '{self.dataframe_backend}' is not supported"
                )
            return

        if not isinstance(df, (nw.DataFrame, nw.LazyFrame)):
            df = nw.from_native(df)
        self._update_backend_from_df(df)
        if self.shared is not None:
            self._check_writer_column()
        df = self.with_writer_column(df)

        # Custom Writer
        if self.custom_writer:
            df_native = df.to_native()

            # Special Treatment for Spark Streaming
            if (
                self.dataframe_backend == DataFrameBackends.PYSPARK
                and self.is_streaming(df=df)
            ):
                if self.checkpoint_path is None:
                    raise ValueError(
                        f"Checkpoint location not specified for sink '{self._id}'"
                    )
                # Build context before the foreachBatch lambda so that _parent
                # references are captured while intact. Inside foreachBatch on
                # Databricks, the lambda closure is serialized via cloudpickle
                # and _parent attributes may not survive the round-trip.
                from laktory.models.laktorycontext import LaktoryContext

                _context = LaktoryContext(
                    node=self.parent_pipeline_node,
                    pipeline=self.parent_pipeline,
                    sink=self,
                )
                query = (
                    df_native.writeStream.foreachBatch(
                        lambda batch_df, _: self.custom_writer.execute(
                            batch_df, context=_context
                        )
                    )
                    .trigger(availableNow=True)
                    .options(checkpointLocation=self.checkpoint_path)
                    .start()
                )
                self._await_streaming_query(query)

            else:
                self.custom_writer.execute(df)

            logger.info("Write completed.")
            return

        if mode is None:
            mode = self.mode

        if mode is None and self.is_quarantine and self.is_streaming(df=df):
            # Unlike a regular sink, a streaming quarantine sink has exactly
            # one mode that is both valid and correct, so defaulting it is
            # not a guess:
            # - COMPLETE requires a streaming aggregation; a quarantine
            #   DataFrame is a plain row filter, so Spark rejects it outright
            #   ([STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION]).
            # - UPDATE is not supported by Delta as a streaming output mode
            #   at all ([DELTA_UNSUPPORTED_OUTPUT_MODE]).
            # - MERGE is semantically wrong here: rows are typically
            #   quarantined precisely because they violate the primary
            #   keys/constraints a merge would key off (e.g. a null id).
            # That leaves APPEND as the only mode that runs and means the
            # right thing. For a *static* quarantine sink there is no such
            # single answer - OVERWRITE vs APPEND depends on whether the
            # node fully recomputes each run or ingests incrementally - so
            # mode stays required there, same as any other sink.
            mode = "APPEND"

        self._validate_mode(mode, df)
        self._validate_format()

        if mode and mode.lower() == "merge":
            self.merge_cdc_options.execute(source=df)
            logger.info("Write completed.")
            return

        if self.dataframe_backend == DataFrameBackends.PYSPARK:
            self._write_spark(df=df, mode=mode)
        elif self.dataframe_backend == DataFrameBackends.POLARS:
            self._write_polars(df=df, mode=mode)
        else:
            raise ValueError(
                f"DataFrame backend '{self.dataframe_backend}' is not supported"
            )

        logger.info("Write completed.")

    def _write_spark_view(self, view_definition) -> None:
        raise NotImplementedError(
            f"View creation with spark is not implemented for type '{type(self)}'"
        )

    def _write_polars_view(self, view_definition) -> None:
        raise NotImplementedError(
            f"View creation with polars is not implemented for type '{type(self)}'"
        )

    # -------------------------------------------------------------------------------- #
    # Write - Spark                                                                    #
    # -------------------------------------------------------------------------------- #

    def _validate_mode_spark(self, mode, df):
        if self.is_streaming(df=df):
            if mode not in SPARK_STREAMING_MODES:
                raise ValueError(
                    f"Mode '{mode}' is not supported for Spark Streaming DataFrame. Choose from {SPARK_STREAMING_MODES}"
                )
        else:
            if mode not in SPARK_MODES:
                raise ValueError(
                    f"Mode '{mode}' is not supported for Spark DataFrame. Choose from {SPARK_MODES}"
                )

    def _get_spark_kwargs(self, mode, is_streaming):
        fmt = self.format.lower()

        # Build kwargs
        kwargs = {}

        kwargs["mergeSchema"] = True
        kwargs["overwriteSchema"] = False
        if mode in ["OVERWRITE", "COMPLETE"]:
            kwargs["mergeSchema"] = False
            kwargs["overwriteSchema"] = True  # This option overwrite columns metadata
            if self.metadata:
                self.metadata._update_required = True
        if is_streaming:
            kwargs["checkpointLocation"] = self.checkpoint_path.as_posix()

        if fmt in ["jsonl", "ndjson"]:
            fmt = "json"
            kwargs["multiline"] = False
        elif fmt in ["json"]:
            kwargs["multiline"] = True

        # User Options
        for k, v in self.writer_kwargs.items():
            kwargs[k] = v

        return kwargs, fmt

    def _get_spark_writer_methods(self, mode, is_streaming):
        methods = []

        options, fmt = self._get_spark_kwargs(mode=mode, is_streaming=is_streaming)

        methods += [ReaderWriterMethod(name="format", args=[fmt])]

        if is_streaming:
            methods += [ReaderWriterMethod(name="outputMode", args=[mode])]
            methods += [
                ReaderWriterMethod(name="trigger", kwargs={"availableNow": True})
            ]
        else:
            methods += [ReaderWriterMethod(name="mode", args=[mode])]

        if options:
            methods += [ReaderWriterMethod(name="options", kwargs=options)]

        for m in self.writer_methods:
            methods += [m]

        return methods

    def _write_spark(self, df, mode) -> None:
        raise NotImplementedError(
            f"`{self.dataframe_backend}` not supported for `{type(self)}`"
        )

    # -------------------------------------------------------------------------------- #
    # Write - Polars                                                                   #
    # -------------------------------------------------------------------------------- #

    def _validate_mode_polars(self, mode, df):
        if mode is not None:
            raise ValueError(
                f"Mode '{mode}' is not supported for Polars DataFrame. Set to `None`"
            )

    def _get_polars_kwargs(self, mode):
        fmt = self.format.lower()

        kwargs = {}

        if self.format != "DELTA":
            if mode:
                raise ValueError(
                    "'mode' configuration with Polars only supported by 'DELTA' format"
                )
        else:
            if not mode:
                raise ValueError(
                    "'mode' configuration required with Polars 'DELTA' format"
                )

        if mode:
            kwargs["mode"] = mode

        for k, v in self.writer_kwargs.items():
            kwargs[k] = v

        return kwargs, fmt

    def _write_polars(self, df, mode) -> None:
        raise NotImplementedError(
            f"`{self.dataframe_backend}` not supported for `{type(self)}`"
        )

    # ----------------------------------------------------------------------- #
    # Reset                                                                   #
    # ----------------------------------------------------------------------- #

    def exists(self):
        raise NotImplementedError()

    @property
    def _supports_shared(self) -> bool:
        return False

    def _deletes_writer_rows(self, mode: str | None) -> bool:
        """
        `True` if a reset only deletes the rows of this writer. With a `reset_mode`
        override, the whole target is reset instead.
        """
        if self.shared is None:
            return False
        if mode is None:
            return True
        logger.warning(
            f"Resetting shared target '{self.reset_target}' entirely ({mode}), including the "
            "rows of the other writers: the other writers (other nodes and pipelines) need a "
            "full refresh."
        )
        return False

    def with_writer_column(self, df: AnyFrame) -> AnyFrame:
        """
        Add the writer identifier column to a DataFrame written by a shared sink, as the
        first column so that its statistics are collected. Returns the DataFrame unchanged
        if the sink is not shared or identifies its rows with `shared.where`.

        Parameters
        ----------
        df:
            DataFrame to be written

        Returns
        -------
        :
            DataFrame with writer identifier column
        """
        if self.shared is None or not self.shared.uses_writer_column:
            return df

        self._check_writer_id()
        is_nw = isinstance(df, (nw.DataFrame, nw.LazyFrame))
        _df = df if is_nw else nw.from_native(df)
        column = self.shared.column
        columns = [c for c in _df.columns if c != column]
        _df = _df.with_columns(nw.lit(self.shared.writer_id).alias(column)).select(
            [column] + columns
        )
        return _df if is_nw else _df.to_native()

    def filter_writer_rows(self, df: AnyFrame) -> AnyFrame:
        """
        Keep the rows written by the writer of a shared sink - matching its writer
        identifier or `shared.where` - without the writer column: the output of the writer
        read back from the shared target. Returns the DataFrame unchanged if the sink is not
        shared.

        Parameters
        ----------
        df:
            DataFrame read from the sink

        Returns
        -------
        :
            DataFrame with the rows of the writer
        """
        if self.shared is None:
            return df

        is_nw = isinstance(df, (nw.DataFrame, nw.LazyFrame))
        _df = df if is_nw else nw.from_native(df)
        if self.shared.uses_writer_column:
            self._check_writer_id()
            column = self.shared.column
            if column in _df.columns:
                _df = _df.filter(nw.col(column) == self.shared.writer_id).drop(column)
        else:
            _df = nw.from_native(self._filter_where_native(_df))
        return _df if is_nw else _df.to_native()

    def _filter_where_native(self, df: nw.DataFrame | nw.LazyFrame) -> Any:
        """
        Filter a DataFrame with `shared.where` using the SQL of its backend, as the delete
        of the rows of the writer does (Spark SQL / deltalake), so that any predicate valid
        for the delete is also valid for the read.
        """
        where = self.shared.where
        backend = DataFrameBackends.from_df(df)
        native = df.to_native()
        if backend == DataFrameBackends.PYSPARK:
            return native.filter(where)
        if backend == DataFrameBackends.POLARS:
            import polars as pl

            return native.filter(pl.sql_expr(where))

        from laktory.narwhals_ext.functions import sql_expr

        return df.filter(sql_expr(where)).to_native()

    @property
    def _existing_columns(self) -> list[str] | None:
        """
        Columns of the existing target. `None` if it doesn't exist or if its columns can't be
        read.
        """
        return None

    def _check_writer_column(self) -> None:
        """
        Raise an error if the target of a shared sink exists without the writer column: it
        was written before being shared, and its rows can't be attributed to a writer.
        """
        if not self.shared.uses_writer_column:
            return
        columns = self._existing_columns
        if columns is None or self.shared.column in columns:
            return
        raise ValueError(
            f"'{self.reset_target}' is shared (`shared` options), but it has no "
            f"`{self.shared.column}` column identifying the writer of each row: it was "
            "written before being shared. Drop it once, e.g. by running the pipeline with "
            "`refresh='RESET_ONLY'` and `reset_mode='DROP'`, then run normally."
        )

    def _check_writer_id(self):
        if self.shared.writer_id is None:
            raise ValueError(
                "`shared.writer_id` must be set for a shared sink that is not part of a "
                "pipeline."
            )

    def _delete_where_spark(self, target: str, predicate: str) -> None:
        """Delete rows of a Delta target with Spark and log the number of deleted rows."""
        from laktory import get_spark_session

        rows = retry_on_concurrent_commit(
            lambda: (
                get_spark_session()
                .sql(f"DELETE FROM {target} WHERE {predicate}")
                .collect()
            ),
            label=target,
        )
        count = rows[0][0] if rows else None
        logger.info(f"Deleted {count} rows from {target} where {predicate}")

    def _shared_delete_predicate(self, quote: str = "`") -> str:
        if not self.shared.uses_writer_column:
            return f"({self.shared.where})"
        self._check_writer_id()
        writer_id = self.shared.writer_id.replace("'", "''")
        return f"{quote}{self.shared.column}{quote} = '{writer_id}'"

    @property
    def reset_target(self) -> str | None:
        """
        Identifier of the physical data written by the sink. Sinks of different pipeline
        nodes sharing a `reset_target` write to the same data. `None` if the sink does not
        materialize data.
        """
        return None

    def _reset_checkpoint(self):
        reset_checkpoint(self.checkpoint_path, self.dataframe_backend)

    def reset(
        self,
        mode: Literal["DROP", "TRUNCATE", "REPLACE"] | None = None,
        df: AnyFrame | None = None,
    ):
        """
        Delete sink data and checkpoints

        Parameters
        ----------
        mode:
            Optional override for `reset_mode` (`DROP`, `TRUNCATE` or `REPLACE`), taking
            precedence over the resolved `self.reset_mode` value for this call only.
        df:
            Data to be written after the reset (full refresh). Used by sinks that keep
            the target on reset (`REPLACE`) to replace it with the data schema.
        """
        raise NotImplementedError()

    def purge(self, mode: Literal["DROP", "TRUNCATE", "REPLACE"] | None = None):
        """
        Deprecated alias of `reset()`, removed in 0.15.0.
        """
        warn_deprecated(
            "`purge()` of data sinks",
            since="0.14.0",
            removed_in="0.15.0",
            replacement="`reset()`",
        )
        self.reset(mode=mode)

    @property
    def purge_target(self) -> str | None:
        """
        Deprecated alias of `reset_target`, removed in 0.15.0.
        """
        warn_deprecated(
            "`purge_target` of data sinks",
            since="0.14.0",
            removed_in="0.15.0",
            replacement="`reset_target`",
        )
        return self.reset_target

    # ----------------------------------------------------------------------- #
    # Data Sources                                                            #
    # ----------------------------------------------------------------------- #

    def as_source(self, as_stream=None, reader_kwargs=None, reader_methods=None):
        raise NotImplementedError()

    def read(self, as_stream=None, reader_kwargs=None, reader_methods=None):
        """
        Read dataframe from sink.

        Parameters
        ----------
        as_stream:
            If `True`, dataframe read as stream.
        reader_kwargs:
            Keyword arguments passed to the dataframe backend reader.
        reader_methods:
            DataFrame backend reader methods.

        Returns
        -------
        AnyFrame
            DataFrame
        """
        return self.as_source(
            as_stream=as_stream,
            reader_kwargs=reader_kwargs,
            reader_methods=reader_methods,
        ).read()
