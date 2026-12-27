import os
import shutil
from pathlib import Path
from typing import Any
from typing import Literal

from pydantic import Field
from pydantic import field_validator

from laktory._logger import get_logger
from laktory.enums import DataFrameBackends
from laktory.models.datasinks.basedatasink import POLARS_DELTA_MODES
from laktory.models.datasinks.basedatasink import BaseDataSink
from laktory.models.datasinks.basedatasink import retry_on_concurrent_commit
from laktory.models.datasources.filedatasource import FileDataSource
from laktory.typing import AnyFrame

SUPPORTED_FORMATS = {
    DataFrameBackends.PYSPARK: [
        "AVRO",
        "BINARYFILE",
        "CSV",
        "DELTA",
        "JSON",
        "JSONL",
        "NDJSON",  # SAME AS JSONL
        "ORC",
        "PARQUET",
        "TEXT",
        "XML",
    ],
    DataFrameBackends.POLARS: [
        "AVRO",
        "CSV",
        "DELTA",
        "EXCEL",
        "IPC",
        # "ICEBERG", # TODO
        "JSON",
        "JSONL",
        "NDJSON",  # SAME AS JSONL
        "PARQUET",
        "PYARROW",
    ],
}

logger = get_logger(__name__)


class FileDataSink(BaseDataSink):
    """
    Data sink writing to disk file(s) as csv, parquet or Delta Table.

    Examples
    ---------
    Write polars DataFrame as CSV
    ```python
    import polars as pl

    import laktory as lk

    df = pl.DataFrame({"x": [0, 1]})

    sink = lk.models.FileDataSink(
        path="./dataframe.csv", format="CSV", writer_kwargs={"separator": ";"}
    )
    sink.write(df)
    ```

    Write Spark Streaming DataFrame as Delta
    ```python tag:skip-run
    from laktory import models

    df = spark.readStream(...)  # skip

    sink = models.FileDataSink(
        path="./delta_table/",
        format="DELTA",
        mode="APPEND",
        checkpoint_path="./delta_table/checkpoint/",
    )
    sink.write(df)
    ```
    References
    ----------
    * [Data Sources and Sinks](https://www.laktory.ai/concepts/sourcessinks/)
    """

    format: str = Field(..., description="Format of the data files.")
    path: str = Field(
        ...,
        description="File path on a local disk, remote storage or Databricks volume.",
    )
    type: Literal["FILE"] = Field("FILE", frozen=True, description="Source Type")

    @field_validator("path", mode="before")
    @classmethod
    def posixpath_to_string(cls, path: Any) -> Any:
        if isinstance(path, Path):
            path = str(path)
        return path

    # ----------------------------------------------------------------------- #
    # Properties                                                              #
    # ----------------------------------------------------------------------- #

    @property
    def _id(self):
        return self.path

    # ----------------------------------------------------------------------- #
    # Create                                                                  #
    # ----------------------------------------------------------------------- #

    def create(self, df=None) -> bool:
        """
        Creates an empty Delta table at `self.path` if the path does not already exist.

        Returns True if the table was created, False otherwise.
        Schema is taken from `schema_definition` if set, otherwise inferred from `df`.
        """

        # Create table only for formats that supports append/insert/merge/delete modes
        if self.format.lower() not in ["delta", "parquet", "iceberg"]:
            return False

        if self.exists():
            return False

        self._update_backend_from_df(df)

        # For merge CDC sinks, delegate to _init_target() which builds the correct
        # schema (including SCD2 extra columns). Using the raw df schema here would
        # produce a table without those columns, causing the first merge to fail.
        if self.merge_cdc_options is not None:
            if df is None:
                logger.info(
                    f"Schema is empty and `df` is None. Skipping DataFrame '{self.path}' creation."
                )
                return False
            native_df = df.to_native()
            self.merge_cdc_options._source_schema = native_df.schema
            self.merge_cdc_options._init_target(native_df)
            return True

        schema = self._get_create_schema(df)

        if schema is None:
            logger.info(
                f"Schema is empty and `df` is None. Skipping DataFrame '{self.path}' creation."
            )
            return False

        # TODO: Add logging of schema
        logger.info(f"Creating empty DataFrame at '{self.path}'")

        if self.dataframe_backend == DataFrameBackends.PYSPARK:
            from laktory import get_spark_session

            spark = get_spark_session()

            df_empty = spark.createDataFrame(data=[], schema=schema)
            df_empty.write.format(self.format).mode("overwrite").save(self.path)

        elif self.dataframe_backend == DataFrameBackends.POLARS:
            import polars as pl

            df_empty = pl.DataFrame(schema=schema)

            if self.format.lower() == "delta":
                df_empty.write_delta(self.path, mode="overwrite")
            elif self.format.lower() == "parquet":
                df_empty.write_parquet(self.path)
            else:
                raise NotImplementedError(
                    f"Format '{self.format}' is not support for {self.dataframe_backend} backend."
                )

        else:
            raise NotImplementedError(
                f"DataFrame creation is not implemented for '{self.dataframe_backend}' backend"
            )

        return True

    # ----------------------------------------------------------------------- #
    # Write                                                                   #
    # ----------------------------------------------------------------------- #

    def _validate_format(self) -> None:
        if self.format not in SUPPORTED_FORMATS[self.dataframe_backend]:
            if self.dataframe_backend == DataFrameBackends.PYSPARK:
                logger.warning(
                    f"'{self.format}' is not in Laktory's known PySpark formats "
                    f"{SUPPORTED_FORMATS[self.dataframe_backend]}. Passing it through to Spark as-is."
                )
            else:
                raise ValueError(
                    f"'{self.format}' format is not supported with {self.dataframe_backend}. "
                    f"Use one of {SUPPORTED_FORMATS[self.dataframe_backend]}"
                )
        if self.mode == "MERGE" and self.format != "DELTA":
            raise ValueError("Only 'DELTA' format is supported with 'MERGE' mode.")

    def _validate_mode_polars(self, mode, df):
        if self.format == "DELTA":
            if mode not in POLARS_DELTA_MODES:
                raise ValueError(
                    f"Mode '{mode}' is not supported for Polars DataFrame with DELTA format. Set to {POLARS_DELTA_MODES}"
                )
        else:
            if mode:
                raise ValueError(
                    f"Mode '{mode}' is not supported for Polars DataFrame. Set to `None`"
                )

    def _write_spark(self, df, mode) -> None:
        is_streaming = self.is_streaming(df=df)
        df = df.to_native()

        # Format
        methods = self._get_spark_writer_methods(mode=mode, is_streaming=is_streaming)

        if is_streaming:
            logger.info(
                f"Writing df to {self.path} with writeStream.{'.'.join([m.as_string for m in methods])}"
            )

            writer = df.writeStream
            for m in methods:
                writer = getattr(writer, m.name)(*m.args, **m.kwargs)

            query = writer.start(self.path)
            self._await_streaming_query(query)

        else:
            logger.info(
                f"Writing df to {self.path} with write.{'.'.join([m.as_string for m in methods])}"
            )
            writer = df.write
            for m in methods:
                writer = getattr(writer, m.name)(*m.args, **m.kwargs)

            writer.save(self.path)

    def _write_polars(self, df, mode) -> None:
        import polars as pl

        if self.is_streaming():
            raise TypeError(
                "Streaming writes are not supported for the Polars backend."
            )

        kwargs, fmt = self._get_polars_kwargs(mode=mode)

        df = df.to_native()

        is_streaming = False

        _mode = "streaming" if is_streaming else "static"
        logger.info(
            f"Writing {_mode} df to {self.path} with format '{self.format}' and {kwargs}"
        )

        if isinstance(df, pl.LazyFrame):
            df = df.collect()

        if self.format.lower() == "avro":
            df.write_avro(self.path, **self.writer_kwargs)
        if self.format.lower() == "csv":
            df.write_csv(self.path, **self.writer_kwargs)
        elif self.format.lower() == "delta":
            if str(mode).lower() == "append":
                # A concurrent delete by another writer of a shared sink fails the commit
                retry_on_concurrent_commit(
                    lambda: df.write_delta(self.path, mode=mode, **self.writer_kwargs),
                    label=self.path,
                )
            else:
                df.write_delta(self.path, mode=mode, **self.writer_kwargs)
        elif self.format.lower() == "excel":
            df.write_excel(self.path, **self.writer_kwargs)
        elif self.format.lower() == "ipc":
            df.write_ipc(self.path, **self.writer_kwargs)
        elif self.format.lower() == "json":
            df.write_json(self.path, **self.writer_kwargs)
        elif self.format.lower() in ["ndjson", "jsonl"]:
            df.write_ndjson(self.path, **self.writer_kwargs)
        elif self.format.lower() == "parquet":
            df.write_parquet(self.path, **self.writer_kwargs)
        elif self.format.lower() == "pyarrow":
            import pyarrow.dataset as ds

            kwargs = {"format": "parquet", "partitioning": None}
            for k, v in self.writer_kwargs.items():
                kwargs[k] = v
            ds.write_dataset(data=df.to_arrow(), base_dir=self.path, **kwargs)

    # ----------------------------------------------------------------------- #
    # Reset                                                                   #
    # ----------------------------------------------------------------------- #

    def exists(self):
        return os.path.exists(self.path)

    @property
    def reset_target(self) -> str | None:
        return self.path.rstrip("/")

    @property
    def _existing_columns(self) -> list[str] | None:
        if self.format.upper() != "DELTA" or not self.exists():
            return None
        if self.dataframe_backend == DataFrameBackends.PYSPARK:
            from laktory import get_spark_session

            return get_spark_session().read.format("delta").load(self.path).columns

        import polars as pl

        return pl.scan_delta(self.path).collect_schema().names()

    @property
    def _supported_reset_modes(self) -> list[str]:
        # Only formats natively supporting a truncate
        if self.format.upper() == "DELTA":
            return ["DROP", "TRUNCATE"]
        return ["DROP"]

    @property
    def _reset_mode_label(self) -> str:
        return f"FileDataSink '{self.path}' with format '{self.format}'"

    def _truncate(self) -> None:
        """
        Delete all the rows of a DELTA sink with a transactional delete, keeping the table
        identity (read by downstream streams), history and properties.
        """
        logger.info(f"Truncating {self.format} data at {self.path}")
        if self.dataframe_backend == DataFrameBackends.PYSPARK:
            from laktory import get_spark_session

            retry_on_concurrent_commit(
                lambda: get_spark_session().sql(f"DELETE FROM delta.`{self.path}`"),
                label=self.path,
            )
        else:
            from deltalake import DeltaTable

            retry_on_concurrent_commit(
                lambda: DeltaTable(self.path).delete(), label=self.path
            )

    @property
    def _supports_shared(self) -> bool:
        return self.format.upper() == "DELTA"

    def _reset_shared_data(self):
        if self.dataframe_backend == DataFrameBackends.PYSPARK:
            self._delete_where_spark(
                f"delta.`{self.path}`", self._shared_delete_predicate()
            )
        else:
            from deltalake import DeltaTable

            predicate = self._shared_delete_predicate(quote='"')
            metrics = retry_on_concurrent_commit(
                lambda: DeltaTable(self.path).delete(predicate), label=self.path
            )
            logger.info(
                f"Deleted {metrics.get('num_deleted_rows')} rows from shared data "
                f"{self.path} where {predicate}"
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
            Data to be written after the reset. Not used.
        """
        deletes_writer_rows = self._deletes_writer_rows(mode)
        reset_mode = None if deletes_writer_rows else self._get_reset_mode(mode)

        # Remove Data
        if deletes_writer_rows:
            if self.exists():
                self._check_writer_column()
                self._reset_shared_data()
        elif reset_mode == "TRUNCATE":
            if self.exists():
                self._truncate()
        elif self.exists():
            is_dir = os.path.isdir(self.path)
            if is_dir:
                logger.info(f"Deleting data dir {self.path}")
                shutil.rmtree(self.path)
            else:
                logger.info(f"Deleting data file {self.path}")
                os.remove(self.path)

        # TODO: Add support for Databricks dbfs / workspace / Volume?

        # Remove Checkpoint
        self._reset_checkpoint()

    # ----------------------------------------------------------------------- #
    # Source                                                                  #
    # ----------------------------------------------------------------------- #

    def as_source(
        self, as_stream: bool = None, reader_kwargs=None, reader_methods=None
    ) -> FileDataSource:
        """
        Generate a file data source with the same path as the sink.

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
            File Data Source
        """

        # Spark writes JSON as JSON Lines (one object per line), while a `JSON`
        # source reads each file as a single JSON document
        fmt = self.format
        if fmt == "JSON" and self.dataframe_backend == DataFrameBackends.PYSPARK:
            fmt = "JSONL"

        source = FileDataSource(
            path=self.path, format=fmt, dataframe_backend=self.dataframe_backend
        )

        if as_stream:
            source.as_stream = as_stream
        if reader_kwargs:
            source.reader_kwargs.update(reader_kwargs)
        if reader_methods:
            source.reader_methods.extend(reader_methods)

        # if self.dataframe_backend:
        #     source.dataframe_backend = self.dataframe_backend
        source.parent = self.parent

        return source
