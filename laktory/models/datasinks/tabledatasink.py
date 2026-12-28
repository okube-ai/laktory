import os
import re
import shutil
from pathlib import Path
from typing import Any
from typing import Literal

from pydantic import Field
from pydantic import model_validator

from laktory._logger import get_logger
from laktory.enums import DataFrameBackends
from laktory.models.datasinks.basedatasink import BaseDataSink
from laktory.models.datasinks.basedatasink import retry_on_concurrent_commit
from laktory.models.datasinks.tabledatasinkmetadata import TableDataSinkMetadata
from laktory.models.datasources.tabledatasource import TableDataSource
from laktory.typing import AnyFrame

logger = get_logger(__name__)

# Table properties managed by Delta (or the platform), not copied when a table is replaced:
# Delta rejects some of them on create (e.g. `delta.rowTracking.*`, generated when row
# tracking is enabled) and sets them again itself.
_REPLACE_SKIPPED_PROPERTIES = (
    "delta.rowTracking.",
    "delta.columnMapping.maxColumnId",
    "delta.feature.",
    "delta.minReaderVersion",
    "delta.minWriterVersion",
    "delta.lastCommitTimestamp",
    "delta.lastUpdateVersion",
    "spark.sql.statistics.",
    "databricks.internal.",
    "laktory.reset.pending",
)

# Set by a `REPLACE` reset without data (`RESET_ONLY` run, `reset()`): the table keeps its
# schema until the next write, which replaces it with the schema of the data.
_RESET_PENDING_PROPERTY = "laktory.reset.pending"


def _missing_columns(expr: str, names: list[str]) -> list[str]:
    """Columns referenced by the SQL expression `expr` that are not in `names`"""
    import sqlglot
    from sqlglot import exp

    try:
        parsed = sqlglot.parse_one(expr, read="databricks")
    except Exception:
        return []
    lower = {n.lower() for n in names}
    # Top-level column: `address` for the struct field `address.zip`
    cols = {c.parts[0].name for c in parsed.find_all(exp.Column)}
    return sorted(c for c in cols if c.lower() not in lower)


def _plain_type(dtype):
    """Spark data type without nested field metadata (e.g. comments) and nullability,
    to compare column types"""
    from pyspark.sql.types import ArrayType
    from pyspark.sql.types import MapType
    from pyspark.sql.types import StructField
    from pyspark.sql.types import StructType

    if isinstance(dtype, StructType):
        return StructType(
            [StructField(f.name.lower(), _plain_type(f.dataType)) for f in dtype.fields]
        )
    if isinstance(dtype, ArrayType):
        return ArrayType(_plain_type(dtype.elementType))
    if isinstance(dtype, MapType):
        return MapType(_plain_type(dtype.keyType), _plain_type(dtype.valueType))
    return dtype


def _same_columns(schema, other) -> bool:
    """`schema` and `other` have the same columns (case-insensitive, any order) with the
    same types (without nested field comments and nullability)"""

    def _columns(s):
        return {f.name.lower(): _plain_type(f.dataType) for f in s.fields}

    return _columns(schema) == _columns(other)


def _generated_columns(ddl: str | None) -> list[str]:
    """Identity and generated columns declared in a `SHOW CREATE TABLE` statement"""
    if not ddl:
        return []
    pattern = re.compile(
        r"^\s*(`[^`]+`|[^\s`(]+)\s+.*?\bGENERATED\s+(?:ALWAYS|BY\s+DEFAULT)\s+AS\b",
        re.MULTILINE | re.IGNORECASE,
    )
    return [m.group(1).strip("`") for m in pattern.finditer(ddl)]


class TableDataSink(BaseDataSink):
    catalog_name: str | None = Field(
        None,
        description="Sink table catalog name",
    )
    format: Literal["PARQUET", "DELTA", "ORC", "AVRO"] = Field(
        "DELTA", description="Storage format for data table."
    )
    schema_name: str | None = Field(
        None,
        description="Sink table schema name",
    )
    metadata: TableDataSinkMetadata = Field(
        None, description="Table and columns metadata."
    )
    table_name: str = Field(
        ...,
        description="""
        Sink table name. Also supports fully qualified name (`{catalog}.{schema}.{table}`). 
        In this case, `catalog_name` and `schema_name` arguments are ignored.
        """,
    )
    table_type: Literal["TABLE", "VIEW"] = Field(
        "TABLE",
        description="Type of table. 'TABLE' and 'VIEW' are currently supported.",
    )

    @model_validator(mode="after")
    def validate_backend(self) -> Any:
        if self.dataframe_backend == DataFrameBackends.POLARS:
            raise ValueError(
                "Table data sink does not support the Polars backend. "
                "Use FileDataSink with DELTA format for Polars file-based writes."
            )
        return self

    @model_validator(mode="after")
    def validate_format_merge(self) -> Any:
        if self.merge_cdc_options is not None and self.format != "DELTA":
            raise ValueError(
                f"MERGE mode requires DELTA format, got '{self.format}'. "
                "ORC and AVRO do not support merge operations."
            )
        return self

    @model_validator(mode="after")
    def validate_table_full_name(self) -> Any:
        name = self.table_name
        if name is None:
            return

        # names = re.findall(r"\$\{vars\.[^}]+\}|[^.]+", name)
        names = re.split(r"\.(?![^{}]*})", name)

        self._setattr("table_name", names[-1])
        if len(names) > 1:
            self._setattr("schema_name", names[-2])
        if len(names) > 2:
            self._setattr("catalog_name", names[-3])

        return self

    # ----------------------------------------------------------------------- #
    # Properties                                                              #
    # ----------------------------------------------------------------------- #

    @property
    def is_sql_expressible(self) -> bool:
        if self.merge_cdc_options is not None:
            return False
        if self.custom_writer is not None:
            return False
        return self.mode in (None, "OVERWRITE", "APPEND")

    @property
    def full_name(self) -> str:
        """Table full name {catalog_name}.{schema_name}.{table_name}"""
        if self.table_name is None:
            return None

        name = ""
        if self.catalog_name is not None:
            name = self.catalog_name

        if self.schema_name is not None:
            if name == "":
                name = self.schema_name
            else:
                name += f".{self.schema_name}"

        if name == "":
            name = self.table_name
        else:
            name += f".{self.table_name}"

        return name

    @property
    def _id(self) -> str:
        return self.full_name

    # ----------------------------------------------------------------------- #
    # Children                                                                #
    # ----------------------------------------------------------------------- #

    @property
    def children_names(self):
        return ["metadata"] + super().children_names

    # ----------------------------------------------------------------------- #
    # Create                                                                  #
    # ----------------------------------------------------------------------- #

    def create(self, df=None) -> bool:
        """
        Creates an empty table with the expected schema if it does not already exist.

        Returns True if the table was created, False otherwise.
        Schema is taken from `schema_definition` if set, otherwise inferred from `df`.
        """
        logger.info(f"Table '{self.full_name}' creation initiated.")

        # Skip for views
        if self.table_type == "VIEW":
            logger.info("Table is view. Skipping.")
            return False

        if self.exists():
            if df is not None and self._apply_pending_reset(df):
                return True
            logger.info("Table exists. Skipping.")
            return False

        self._update_backend_from_df(df)

        # For merge CDC sinks, delegate to _init_target() which builds the correct
        # schema (including SCD2 extra columns). Using the raw df schema here would
        # produce a table without those columns, causing the first merge to fail.
        if self.merge_cdc_options is not None:
            if df is None:
                logger.info("Schema is empty and `df` is None. Skipping table.")
                return False
            native_df = df.to_native()
            self.merge_cdc_options._source_schema = native_df.schema
            self.merge_cdc_options._init_target(native_df)
            return True

        schema = self._get_create_schema(df)

        if schema is None:
            logger.info("Schema is empty and `df` is None. Skipping table.")
            return False

        logger.info(f"Creating empty table '{self.full_name}'.")
        if self.dataframe_backend == DataFrameBackends.PYSPARK:
            from laktory import get_spark_session

            spark = get_spark_session()

            kwargs = {}
            path = self.writer_kwargs.get("path", None)
            if path:
                kwargs["path"] = path

            df_empty = spark.createDataFrame(data=[], schema=schema)
            df_empty.write.format(self.format.lower()).mode("ignore").options(
                **kwargs
            ).saveAsTable(self.full_name)

        else:
            raise NotImplementedError(
                f"Table Data Sink for '{self.dataframe_backend}' is not yet supported."
            )

        logger.info(f"Table '{self.full_name}' creation completed.")

        return True

    # ----------------------------------------------------------------------- #
    # Write                                                                   #
    # ----------------------------------------------------------------------- #

    def _write_spark(self, df, mode) -> None:
        is_streaming = self.is_streaming(df=df)
        df = df.to_native()

        # Format
        methods = self._get_spark_writer_methods(mode=mode, is_streaming=is_streaming)

        if is_streaming:
            logger.info(
                f"Writing df to {self.full_name} with writeStream.{'.'.join([m.as_string for m in methods])}"
            )

            writer = df.writeStream
            for m in methods:
                writer = getattr(writer, m.name)(*m.args, **m.kwargs)

            query = writer.toTable(self.full_name)
            self._await_streaming_query(query)

        else:
            logger.info(
                f"Writing df to {self.full_name} with write.{'.'.join([m.as_string for m in methods])}"
            )
            writer = df.write
            for m in methods:
                writer = getattr(writer, m.name)(*m.args, **m.kwargs)

            writer.saveAsTable(self.full_name)

    def _write_spark_view(self, view_definition) -> None:
        from laktory import get_spark_session

        spark = get_spark_session()

        logger.info(f"Creating view {self.full_name} AS {view_definition.expr}")

        _view = view_definition.to_sql()
        if self._is_existing_view():
            # Unlike `CREATE OR REPLACE VIEW`, keeps the view properties (on Unity
            # Catalog, both keep the table id, grants, tags and comment).
            df = spark.sql(f"ALTER VIEW {self.full_name} AS {_view}")
        else:
            df = spark.sql(f"CREATE OR REPLACE VIEW {self.full_name} AS {_view}")
        if self.parent_pipeline_node:
            self.parent_pipeline_node._output_df = df

    # ----------------------------------------------------------------------- #
    # Reset                                                                   #
    # ----------------------------------------------------------------------- #

    def exists(self):
        if self.dataframe_backend == DataFrameBackends.PYSPARK:
            from laktory import get_spark_session

            spark = get_spark_session()

            return spark.catalog.tableExists(self.full_name)

        else:
            raise NotImplementedError()

    def _is_existing_view(self) -> bool:
        from laktory import get_spark_session

        spark = get_spark_session()
        if not spark.catalog.tableExists(self.full_name):
            return False
        return spark.catalog.getTable(self.full_name).tableType == "VIEW"

    @property
    def reset_target(self) -> str | None:
        if self.table_type != "TABLE":
            return None
        return self.full_name

    @property
    def _supported_reset_modes(self) -> list[str]:
        if self.table_type != "TABLE":
            # Views can't be truncated. A view holds no data: `REPLACE` keeps it on reset,
            # its definition is replaced by the next write.
            return ["DROP", "REPLACE"]
        modes = super()._supported_reset_modes
        if not self._is_declarative and (self.format or "DELTA").upper() == "DELTA":
            # Delta natively supports `CREATE OR REPLACE TABLE`
            modes = modes + ["REPLACE"]
        return modes

    @property
    def _default_reset_mode(self) -> str:
        if "REPLACE" in self._supported_reset_modes:
            return "REPLACE"
        return "DROP"

    @property
    def _reset_mode_label(self) -> str:
        return f"{self.table_type.lower()} '{self.full_name}'"

    @property
    def _existing_columns(self) -> list[str] | None:
        if self.dataframe_backend != DataFrameBackends.PYSPARK or not self.exists():
            return None
        from laktory import get_spark_session

        return get_spark_session().table(self.full_name).columns

    @property
    def _supports_shared(self) -> bool:
        return (
            self.table_type == "TABLE" and (self.format or "DELTA").upper() == "DELTA"
        )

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
            Data to be written after the reset (full refresh). With `REPLACE`, the table is
            replaced with its schema (e.g. a column added). Without it, the table keeps
            its current schema.
        """
        if df is not None:
            self._update_backend_from_df(df)

        if self.dataframe_backend == DataFrameBackends.PYSPARK:
            from laktory import get_spark_session

            spark = get_spark_session()

            deletes_writer_rows = self._deletes_writer_rows(mode)
            reset_mode = None if deletes_writer_rows else self._get_reset_mode(mode)

            if deletes_writer_rows:
                if self.exists():
                    self._check_writer_column()
                    self._delete_where_spark(
                        self.full_name, self._shared_delete_predicate()
                    )

            elif reset_mode == "DROP":
                logger.info(f"Dropping {self.table_type} {self.full_name}")
                spark.sql(f"DROP {self.table_type} IF EXISTS {self.full_name}")

                path = self.writer_kwargs.get("path", None)
                if path:
                    path = Path(path)
                    if path.exists():
                        is_dir = path.is_dir()
                        if is_dir:
                            logger.info(f"Deleting data dir {path}")
                            shutil.rmtree(path)
                        else:
                            logger.info(f"Deleting data file {path}")
                            os.remove(path)

            elif reset_mode == "REPLACE" and self.table_type == "VIEW":
                logger.info(
                    f"Keeping view {self.full_name}: its definition is replaced on write"
                )

            elif reset_mode == "REPLACE":
                if self.exists():
                    logger.info(f"Replacing table {self.full_name} with an empty table")
                    # Without data, the next write sets the schema (pending reset). A
                    # shared table keeps its schema: it holds the columns of all writers.
                    pending = df is None and self.shared is None
                    # Writers of a shared target may replace it concurrently (`reset_mode`
                    # override of a `refresh="RESET_ONLY"` run): a replace can be retried.
                    retry_on_concurrent_commit(
                        lambda: self._replace_table(
                            self._replace_schema(df), pending=pending
                        ),
                        label=self.full_name,
                    )

            elif reset_mode == "TRUNCATE":
                # Delta does not implement Spark's `SupportsTruncate`/`TRUNCATE TABLE` DDL
                # (verified: raises "Table does not support truncates"). `DELETE FROM` with
                # no predicate is Delta's supported equivalent - an efficient, metadata-only
                # removal of every current-version file.
                if self.exists():
                    logger.info(f"Truncating table {self.full_name}")
                    # Writers of a shared target may truncate it concurrently (e.g. node-owned
                    # writers of a `refresh="RESET_ONLY"` run): once another writer emptied it, a retry
                    # has nothing left to delete.
                    retry_on_concurrent_commit(
                        lambda: spark.sql(f"DELETE FROM {self.full_name}"),
                        label=self.full_name,
                    )
                    # A pending `REPLACE` reset (earlier `RESET_ONLY` run) is superseded
                    detail = spark.sql(f"DESCRIBE DETAIL {self.full_name}").first()
                    if _RESET_PENDING_PROPERTY in (detail["properties"] or {}):
                        self._unset_pending_reset()

            else:
                raise ValueError(f"`reset_mode` '{reset_mode}' is not supported.")

            # Remove Checkpoint
            self._reset_checkpoint()

        else:
            raise TypeError(
                f"DataFrame backend {self.dataframe_backend} is not supported."
            )

    def _apply_pending_reset(self, df) -> bool:
        """
        Complete a `REPLACE` reset done without data (`RESET_ONLY` run, `reset()`): replace the
        table with the schema of `df`, the first data written since, if it differs from the
        current one. Otherwise, or if rows were written in between (e.g. outside Laktory),
        the table is kept (same Delta id) and the marker removed.

        Returns True if the table was replaced.
        """
        self._update_backend_from_df(df)
        if (
            self.dataframe_backend != DataFrameBackends.PYSPARK
            or self.table_type != "TABLE"
            or "REPLACE" not in self._supported_reset_modes
        ):
            return False

        from laktory import get_spark_session

        spark = get_spark_session()
        detail = spark.sql(f"DESCRIBE DETAIL {self.full_name}").first().asDict()
        if (detail.get("properties") or {}).get(_RESET_PENDING_PROPERTY) != "true":
            return False

        if detail.get("numFiles"):
            logger.warning(
                f"Table {self.full_name} has a pending `REPLACE` reset but holds data "
                "written since: it is kept with its schema."
            )
            self._unset_pending_reset()
            return False

        schema = self._replace_schema(df)
        if _same_columns(schema, spark.table(self.full_name).schema):
            # Same columns and types: keep the table (and its Delta id, which streaming
            # consumers refreshed since the reset read)
            logger.info(
                f"Table {self.full_name} already has the schema of the data: pending "
                "`REPLACE` reset completed."
            )
            self._unset_pending_reset()
            return False

        logger.info(
            f"Replacing table {self.full_name} with the schema of the data (pending "
            "`REPLACE` reset)"
        )
        self._replace_table(schema)
        return True

    def _unset_pending_reset(self) -> None:
        from laktory import get_spark_session

        get_spark_session().sql(
            f"ALTER TABLE {self.full_name} UNSET TBLPROPERTIES IF EXISTS "
            f"('{_RESET_PENDING_PROPERTY}')"
        )

    def _replace_table(self, schema, pending: bool = False) -> None:
        """
        Replace the table with an empty Delta table of `schema` (`CREATE OR REPLACE TABLE`).
        `schema` is the current one (reset without data) or the schema of the data written
        next (full refresh). With `pending`, the table is marked for the next write to
        replace it with the schema of the data (`_apply_pending_reset`).
        Unlike a `DROP`, the table object is kept, with its grants, tags and history (on
        Unity Catalog, its id). The Delta table id changes: streaming consumers of the table
        need a full refresh, as with `DROP`. Old data files are
        kept until `VACUUM`. Table properties (e.g. change data feed), comment,
        partitioning, clustering, `NOT NULL` columns and column defaults are reset by a
        replace: they are copied from the current table, except the properties managed by
        Delta.
        """
        from delta.tables import DeltaTable
        from pyspark.sql.types import StructField
        from pyspark.sql.types import StructType

        from laktory import get_spark_session

        spark = get_spark_session()

        detail = spark.sql(f"DESCRIBE DETAIL {self.full_name}").first().asDict()
        names = [f.name for f in schema.fields]

        generated = _generated_columns(self._show_create_table())
        if generated:
            logger.warning(
                f"Identity and generated columns of {self.full_name} ({generated}) are "
                "replaced by plain columns: their definition is not kept by a `REPLACE` "
                "reset. Use `reset_mode: TRUNCATE` to keep them."
            )
        # Columns that are `NOT NULL` in the current table stay so. Unlike a CTAS
        # (`writeTo().createOrReplace()`), the Delta table builder keeps nullability.
        # Column comments and defaults of the current table are kept too, also when the
        # schema changes (the schema of the data has its own metadata).
        # A column whose type changed is handled as a new column: its default and the
        # `CHECK` constraints using it may not apply to the new type. Types are compared
        # without nested field comments and nullability; an unchanged type is taken from
        # the current table, which keeps its nested field comments.
        current = {f.name.lower(): f for f in spark.table(self.full_name).schema.fields}
        retyped = sorted(
            f.name
            for f in schema.fields
            if f.name.lower() in current
            and _plain_type(current[f.name.lower()].dataType) != _plain_type(f.dataType)
        )
        kept = [n for n in names if n not in retyped]

        def _field(f):
            cur = current.get(f.name.lower())
            metadata = dict(f.metadata)
            if f.name in retyped:
                metadata.pop("CURRENT_DEFAULT", None)
                if "comment" in cur.metadata:
                    metadata["comment"] = cur.metadata["comment"]
                return StructField(f.name, f.dataType, f.nullable, metadata)
            if cur is None:
                return f
            for k in ("comment", "CURRENT_DEFAULT"):
                if k in cur.metadata:
                    metadata[k] = cur.metadata[k]
            return StructField(
                f.name, cur.dataType, f.nullable and cur.nullable, metadata
            )

        schema = StructType([_field(f) for f in schema.fields])

        # The table keeps its location (external tables included)
        builder = DeltaTable.createOrReplace(spark).tableName(self.full_name)
        builder = builder.addColumns(schema)
        for k, v in (detail.get("properties") or {}).items():
            if k.startswith(_REPLACE_SKIPPED_PROPERTIES):
                continue
            if k.startswith("delta.constraints."):
                missing = _missing_columns(v, kept)
                if missing:
                    logger.warning(
                        f"CHECK constraint '{k.removeprefix('delta.constraints.')}' "
                        f"({v}) of {self.full_name} is dropped: columns {missing} are "
                        "no longer in the table or have a new type."
                    )
                    continue
            builder = builder.property(k, v)
        if pending:
            builder = builder.property(_RESET_PENDING_PROPERTY, "true")
        if detail.get("description"):
            builder = builder.comment(detail["description"])
        partitions = [c for c in detail.get("partitionColumns") or [] if c in names]
        if partitions:
            builder = builder.partitionedBy(*partitions)
        builder.execute()

        clustering = [c for c in detail.get("clusteringColumns") or [] if c in names]
        if clustering:
            cols = ", ".join(f"`{c}`" for c in clustering)
            spark.sql(f"ALTER TABLE {self.full_name} CLUSTER BY ({cols})")

        # The builder drops column defaults
        for f in schema.fields:
            default = f.metadata.get("CURRENT_DEFAULT")
            if default is not None:
                spark.sql(
                    f"ALTER TABLE {self.full_name} ALTER COLUMN `{f.name}` "
                    f"SET DEFAULT {default}"
                )

    def _show_create_table(self) -> str | None:
        """`SHOW CREATE TABLE` statement, `None` where not supported (e.g. Delta OSS)"""
        from laktory import get_spark_session

        try:
            return (
                get_spark_session()
                .sql(f"SHOW CREATE TABLE {self.full_name}")
                .first()[0]
            )
        except Exception:
            return None

    def _replace_schema(self, df):
        """Schema of the table replacing the current one: the schema of the data to be
        written if any (merge target schema for merge sinks), else the current one."""
        from laktory import get_spark_session

        schema = None
        if df is not None:
            if self.merge_cdc_options is not None:
                native_df = df.to_native()
                self.merge_cdc_options._source_schema = native_df.schema
                schema = self.merge_cdc_options._target_schema(native_df)
            else:
                schema = self._get_create_schema(df)
        if schema is None:
            schema = get_spark_session().table(self.full_name).schema
        return schema

    # ----------------------------------------------------------------------- #
    # Source                                                                  #
    # ----------------------------------------------------------------------- #

    def as_source(
        self, as_stream=None, reader_kwargs=None, reader_methods=None
    ) -> TableDataSource:
        """
        Generate a table data source with the same properties as the sink.

        Parameters
        ----------
        as_stream:
            If `True`, sink will be read as stream.
        reader_kwargs:
            Keyword arguments passed to the dataframe backend reader.
        reader_methods:
            DataFrame backend reader methods.

        Returns
        -------
        :
            Table Data Source
        """
        source = TableDataSource(
            catalog_name=self.catalog_name,
            table_name=self.table_name,
            schema_name=self.schema_name,
            type=self.type,
            dataframe_backend=self.dataframe_backend,
        )

        if as_stream:
            source.as_stream = as_stream
        if reader_kwargs:
            source.reader_kwargs.update(reader_kwargs)
        if reader_methods:
            source.reader_methods.extend(reader_methods)

        if self.dataframe_backend_:
            source.dataframe_backend_ = self.dataframe_backend_
        source.parent = self.parent

        return source

    # ----------------------------------------------------------------------- #
    # Lakeflow Declarative Pipelines LDP                                      #
    # ----------------------------------------------------------------------- #

    @property
    def sdp_table_or_view_name(self) -> str:
        if self.catalog_name:
            # Unity catalog is used only when catalog is defined. In this case
            # LDP allows full name specification
            return self.full_name

        # If catalog is not defined, table is written to Hive Metastore and only table
        # name is allowed
        return self.table_name

    @property
    def sdp_table_or_view_kwargs(self):
        kwargs = {"name": self.sdp_table_or_view_name}
        if self.format and self.format.upper() != "DELTA":
            kwargs["format"] = self.format.lower()
        if self.metadata:
            if self.metadata.comment:
                kwargs["comment"] = self.metadata.comment
            if self.metadata.properties:
                kwargs["table_properties"] = self.metadata.properties
        return kwargs

    @property
    def sdp_append_flow_name(self) -> str:
        """
        Name of the append flow writing to the table when multiple pipeline nodes write
        to it. It identifies the flow checkpoint, so it must be stable across runs.
        """
        table_name = self.sdp_table_or_view_name.split(".")[-1]
        return f"{table_name}__{self.parent_pipeline_node.name}"

    @property
    def ldp_warning_expectations(self):
        e = {}
        if not self.is_quarantine:
            e = self.parent_pipeline_node.ldp_warning_expectations
        return e

    @property
    def ldp_drop_expectations(self):
        e = {}
        if not self.is_quarantine:
            e = self.parent_pipeline_node.ldp_drop_expectations
        return e

    @property
    def ldp_fail_expectations(self):
        e = {}
        if not self.is_quarantine:
            e = self.parent_pipeline_node.ldp_fail_expectations
        return e

    @property
    def sdp_warning_expectations(self):
        e = {}
        if not self.is_quarantine:
            e = self.parent_pipeline_node.sdp_warning_expectations
        return e

    @property
    def sdp_drop_expectations(self):
        e = {}
        if not self.is_quarantine:
            e = self.parent_pipeline_node.sdp_drop_expectations
        return e

    @property
    def sdp_fail_expectations(self):
        e = {}
        if not self.is_quarantine:
            e = self.parent_pipeline_node.sdp_fail_expectations
        return e
