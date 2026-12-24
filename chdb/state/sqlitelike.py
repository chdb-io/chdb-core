from __future__ import annotations

from typing import Optional, Any
import collections.abc
import sys
from decimal import Decimal
from urllib.parse import parse_qsl
from chdb import _chdb
from chdb._exceptions import ChdbError
from chdb.polars_io import to_polars, _require_polars
from chdb.progress_display import (
    get_notebook_display as _get_notebook_display,
    is_notebook as _is_notebook,
    get_marimo_output as _get_marimo_output,
    create_auto_progress_callback as _create_auto_progress_callback,
)

# pyarrow is optional: it is only needed for the Arrow-based APIs
# (ArrowTable output, record_batch streaming). Everything else (CSV, JSON,
# Parquet, dbapi, sessions, ...) must keep working without it.
try:
    import pyarrow as pa  # noqa
except ImportError:
    pa = None


def _require_pyarrow(feature):
    if pa is None:
        raise ImportError(
            f'{feature} requires pyarrow. Install it via "pip install pyarrow".'
        )


_arrow_format = set({"arrowtable"})
_polars_format = set({"polars"})
_df_format = set({"dataframe", "datastore"})
_process_result_format_funs = {
    "arrowtable": lambda x: to_arrowTable(x),
    "datastore": lambda x: to_datastore(x),
    "polars": lambda x: to_polars(x),
}


# return pyarrow table
def to_arrowTable(res):
    """Convert query result to PyArrow Table.

    This function converts chdb query results to a PyArrow Table format,
    which provides efficient columnar data access and interoperability
    with other data processing libraries.

    Args:
        res: Query result object from chdb containing Arrow format data

    Returns:
        pyarrow.Table: PyArrow Table containing the query results

    Raises:
        ImportError: If pyarrow or pandas packages are not installed

    .. note::
        This function requires both pyarrow and pandas to be installed.
        Install them with: ``pip install pyarrow pandas``

    .. warning::
        Empty results return an empty PyArrow Table with no schema.

    Examples:
        >>> import chdb
        >>> result = chdb.query("SELECT 1 as num, 'hello' as text", "Arrow")
        >>> table = to_arrowTable(result)
        >>> print(table.schema)
        num: int64
        text: string
        >>> print(table.to_pandas())
           num   text
        0    1  hello
    """
    # try import pyarrow and pandas, if failed, raise ImportError with suggestion
    try:
        import pyarrow as pa  # noqa
        import pandas as pd  # noqa
    except ImportError as e:
        print(f"ImportError: {e}")
        print('Please install pyarrow and pandas via "pip install pyarrow pandas"')
        raise ImportError("Failed to import pyarrow or pandas") from None
    if len(res) == 0:
        return pa.Table.from_batches([], schema=pa.schema([]))

    memview = res.get_memview()
    return pa.RecordBatchFileReader(memview.view()).read_all()


def to_datastore(df):
    """Wrap a pandas DataFrame in a chdb DataStore.

    Requires the ``chdb`` pip package (providing the DataStore API) to be
    installed alongside ``chdb-core``.
    """
    try:
        from chdb.datastore import DataStore
    except ImportError as e:
        raise ImportError(
            'DataStore output format requires the chdb package. '
            'Install it via "pip install chdb".'
        ) from e
    return DataStore(df)


class StreamingResult:
    def __init__(
        self, c_result, conn, result_func, supports_record_batch, is_dataframe
    ):
        self._result = c_result
        self._result_func = result_func
        self._conn = conn
        self._exhausted = False
        self._supports_record_batch = supports_record_batch
        self._is_dataframe = is_dataframe
        self._arrow_c_stream_exported = False
        self._progress_callback = None
        self._cleanup_progress_callback = None
        self._progress_callback_cleaned = False

    def _bind_progress_cleanup(self, progress_callback, cleanup_progress_callback):
        self._progress_callback = progress_callback
        self._cleanup_progress_callback = cleanup_progress_callback

    def _cleanup_progress_callback_once(self):
        if self._progress_callback_cleaned:
            return
        self._progress_callback_cleaned = True
        if self._cleanup_progress_callback is not None:
            self._cleanup_progress_callback(self._progress_callback)

    def fetch(self):
        """Fetch the next chunk of streaming results.

        This method retrieves the next available chunk of data from the streaming
        query result. It automatically handles exhaustion detection and applies
        the configured result transformation function.

        Returns:
            The next chunk of results in the format specified during query execution,
            or None if no more data is available

        Raises:
            ChdbError: If the streaming query encounters an error

        .. note::
            Once the stream is exhausted (returns None), subsequent calls will
            continue to return None.

        .. note::
            The last chunk can have data but no rows: what the format writes for
            a query without rows, such as the names of the columns, or the totals
            and extremes. DataFrame streams return only the rows.

        .. warning::
            This method should be called sequentially. Concurrent calls may
            result in undefined behavior.

        Examples:
            >>> conn = Connection(":memory:")
            >>> stream = conn.send_query("SELECT number FROM numbers(100)")
            >>> chunk = stream.fetch()
            >>> while chunk is not None:
            ...     print(f"Got chunk with {len(chunk)} bytes")
            ...     chunk = stream.fetch()
        """
        if self._exhausted:
            return None

        try:
            if self._is_dataframe:
                result = self._conn.streaming_fetch_df(self._result)
                if result is None or result.empty:
                    self._exhausted = True
                    self._cleanup_progress_callback_once()
                    return None
            else:
                result = self._conn.streaming_fetch_result(self._result)
                # Only a result without rows and without data is the end. The one
                # before it can have data alone: the names of the columns of a
                # query without rows, or the totals and extremes.
                if result is None or (result.rows_read() == 0 and len(result) == 0):
                    self._exhausted = True
                    self._cleanup_progress_callback_once()
                    return None
            return self._result_func(result)
        except Exception as e:
            self._exhausted = True
            self._cleanup_progress_callback_once()
            raise ChdbError(f"Streaming query failed: {str(e)}") from e.with_traceback(None)

    def __iter__(self):
        return self

    def __next__(self):
        if self._exhausted:
            raise StopIteration

        chunk = self.fetch()
        if chunk is None:
            self._exhausted = True
            raise StopIteration

        return chunk

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.cancel()

    def __del__(self):
        try:
            self.cancel()
        except Exception:
            pass

    def close(self):
        """Close the streaming result and cleanup resources.

        This method is an alias for :meth:`cancel` and provides a more
        intuitive interface for resource cleanup. It cancels the streaming
        query and marks the result as exhausted.

        .. seealso::
            :meth:`cancel` - The underlying cancellation method

        Examples:
            >>> stream = conn.send_query("SELECT * FROM large_table")
            >>> # Process some data
            >>> chunk = stream.fetch()
            >>> # Close when done
            >>> stream.close()
        """
        self.cancel()

    def cancel(self):
        """Cancel the streaming query and cleanup resources.

        This method cancels the streaming query on the server side and marks
        the StreamingResult as exhausted. After calling this method, no more
        data can be fetched from this result.

        Raises:
            ChdbError: If cancellation fails on the server side

        .. note::
            This method is idempotent - calling it multiple times is safe
            and will not cause errors.

        .. warning::
            Once cancelled, the streaming result cannot be resumed or reset.
            You must create a new query to get fresh results.

        Examples:
            >>> stream = conn.send_query("SELECT * FROM huge_table")
            >>> # Process first few chunks
            >>> for i, chunk in enumerate(stream):
            ...     if i >= 5:  # Stop after 5 chunks
            ...         stream.cancel()
            ...         break
            ...     process_chunk(chunk)
        """
        if not self._exhausted:
            self._exhausted = True
            try:
                self._conn.streaming_cancel_query(self._result)
            except Exception as e:
                raise ChdbError(f"Failed to cancel streaming query: {str(e)}") from e.with_traceback(None)
            finally:
                self._cleanup_progress_callback_once()
        else:
            self._cleanup_progress_callback_once()

    def record_batch(self, rows_per_batch: int = 1000000) -> pa.RecordBatchReader:
        """
        Create a PyArrow RecordBatchReader from this StreamingResult.

        This method requires that the StreamingResult was created with arrow format.
        It wraps the streaming result with ChdbRecordBatchReader to provide efficient
        batching with configurable batch sizes.

        Args:
            rows_per_batch (int): Number of rows per batch. Defaults to 1000000.

        Returns:
            pa.RecordBatchReader: PyArrow RecordBatchReader for efficient streaming

        Raises:
            ValueError: If the StreamingResult was not created with arrow format
        """
        if not self._supports_record_batch:
            raise ValueError(
                "record_batch() can only be used with arrow format. "
                "Please use format='Arrow' when calling send_query."
            )
        _require_pyarrow("record_batch()")

        chdb_reader = ChdbRecordBatchReader(self, rows_per_batch)
        return pa.RecordBatchReader.from_batches(chdb_reader.schema(), chdb_reader)

    def __arrow_c_stream__(self, requested_schema=None):
        """
        Arrow PyCapsule interface: export this streaming result as an
        ArrowArrayStream capsule so Arrow-native consumers (polars, pyarrow,
        duckdb, pandas, ...) can ingest it directly, e.g. ``pl.DataFrame(stream)``.

        Requires the streaming query to have been started with arrow format
        (``send_query(sql, "Arrow")``) and pyarrow to be installed. Like the
        stream itself, the export is single-use: batches are consumed as the
        caller reads them.
        """
        if not self._supports_record_batch:
            raise ValueError(
                "__arrow_c_stream__ requires arrow format. "
                "Please use format='Arrow' when calling send_query."
            )
        _require_pyarrow("__arrow_c_stream__()")
        # Single-use: the underlying stream is consumed as the caller reads it.
        # A second export (or an export after the stream was drained/cancelled)
        # would otherwise silently hand back a zero-column, zero-row stream, so
        # reject it with a clear error instead.
        if self._arrow_c_stream_exported or self._exhausted:
            raise RuntimeError(
                "streaming result already consumed; __arrow_c_stream__() is "
                "single-use. Start a new send_query() to read the data again."
            )
        self._arrow_c_stream_exported = True
        return self.record_batch().__arrow_c_stream__(requested_schema)


class ArrowStreamingResult(StreamingResult):
    """StreamingResult of an "Arrow" format query, the format that exports __arrow_c_stream__."""


# polars before 1.22 reads any iterable that is not Sized as a sequence of rows
# and only then looks for __arrow_c_stream__, so pl.DataFrame(stream) turned an
# Arrow stream into a single row. Registering ArrowStreamingResult as a virtual
# Sized sends those releases to __arrow_c_stream__. It still has no __len__,
# since a stream's length is unknown until it is drained: len() fails as before,
# and code that tests hasattr(x, "__len__"), such as multiprocessing's Pool.map,
# still lists the chunks first. Streams of the other formats are not Sized, so
# pd.concat(stream) and the like keep listing their chunks.
collections.abc.Sized.register(ArrowStreamingResult)


class InsertResult:
    """Result of a finished streaming INSERT (returned by :meth:`StreamingInserter.finish`).

    Attributes:
        rows_written (int): Rows written to the target (including cascaded
            materialized views), same semantics as X-ClickHouse-Summary.written_rows.
        bytes_written (int): Bytes written.
        elapsed (float): Elapsed time in seconds.
    """

    def __init__(self, rows_written, bytes_written, elapsed):
        self.rows_written = rows_written
        self.bytes_written = bytes_written
        self.elapsed = elapsed

    def __repr__(self):
        return (
            f"InsertResult(rows_written={self.rows_written}, "
            f"bytes_written={self.bytes_written}, elapsed={self.elapsed})"
        )


class StreamingInserter:
    """Write-side streaming handle returned by :meth:`Connection.send_insert`.

    This is the dual of :class:`StreamingResult`: instead of pulling result
    chunks out of a query, you push raw FORMAT-encoded byte chunks into an
    INSERT, in constant memory, then commit with :meth:`finish`.

    The engine parses the bytes with the input format declared in
    ``send_insert(..., format=...)``. For non-streamable formats (Parquet, ORC)
    the chunks are accumulated and rows are written at :meth:`finish`.

    Cancel semantics follow ClickHouse defaults (no special rollback): a partially
    written local file is left partial, already-committed MergeTree parts remain,
    and a single S3 object is aborted (never appears).

    Examples:
        >>> conn = connect(":memory:")
        >>> conn.query("CREATE TABLE t (a UInt64, b String) ENGINE = MergeTree ORDER BY a")
        >>> with conn.send_insert("INSERT INTO t (a, b)", "CSV") as ins:
        ...     ins.append("1,one\\n")
        ...     ins.append("2,two\\n")
        ...     res = ins.finish()
        >>> print(res.rows_written)
        2
    """

    def __init__(self, c_inserter, conn):
        self._c_inserter = c_inserter
        self._conn = conn
        self._finished = False

    def append(self, data):
        """Append a chunk of FORMAT-encoded bytes.

        Args:
            data (bytes | bytearray | memoryview | str): One chunk of data
                encoded in the stream's input format. ``str`` is UTF-8 encoded
                (convenient for text formats like CSV/TSV/JSONEachRow).

        Raises:
            TypeError: If ``data`` is not bytes/bytearray/memoryview/str.
            RuntimeError: If the stream is already finished/cancelled, or the
                engine rejected the data (e.g. a malformed row).
        """
        if self._finished:
            raise RuntimeError("Cannot append to a finished or cancelled insert stream")
        if isinstance(data, str):
            data = data.encode("utf-8")
        elif isinstance(data, (bytearray, memoryview)):
            data = bytes(data)
        elif not isinstance(data, bytes):
            # Fail fast: e.g. bytes(5) would silently produce 5 NUL bytes.
            raise TypeError(
                f"append() expects bytes, bytearray, memoryview, or str, got {type(data).__name__}"
            )
        try:
            self._conn.insert_append(self._c_inserter, data)
        except Exception as e:
            raise RuntimeError(f"Streaming insert append failed: {str(e)}") from e

    def finish(self) -> InsertResult:
        """Finalize and commit the INSERT.

        Returns:
            InsertResult: write statistics (rows_written, bytes_written, elapsed).

        Raises:
            RuntimeError: If the stream was already finished/cancelled, or the
                final commit failed.
        """
        if self._finished:
            raise RuntimeError("Insert stream already finished or cancelled")
        self._finished = True
        try:
            result = self._conn.insert_done(self._c_inserter)
        except Exception as e:
            raise RuntimeError(f"Streaming insert finish failed: {str(e)}") from e
        return InsertResult(
            rows_written=result.rows_written(),
            bytes_written=result.bytes_written(),
            elapsed=result.elapsed(),
        )

    def cancel(self):
        """Abort the INSERT without committing. Idempotent.

        Raises:
            RuntimeError: If cancellation fails on the engine side.
        """
        if self._finished:
            return
        self._finished = True
        try:
            self._conn.insert_cancel(self._c_inserter)
        except Exception as e:
            raise RuntimeError(f"Failed to cancel insert stream: {str(e)}") from e

    def close(self):
        """Alias for :meth:`cancel`."""
        self.cancel()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        # No implicit commit: if finish() was not called (including on an
        # exception), abort the insert. Mirrors StreamingResult.__exit__.
        if not self._finished:
            self.cancel()
        return False


class ChdbRecordBatchReader:
    """
    A PyArrow RecordBatchReader wrapper for chdb StreamingResult.

    This class provides an efficient way to read large result sets as PyArrow RecordBatches
    with configurable batch sizes to optimize memory usage and performance.
    """

    def __init__(self, chdb_stream_result, batch_size_rows):
        self._stream_result = chdb_stream_result
        self._schema = None
        self._closed = False
        self._pending_batches = []
        self._accumulator = []
        self._batch_size_rows = batch_size_rows
        self._current_rows = 0
        self._first_batch = None
        self._first_batch_consumed = True
        self._schema = self.schema()

    def schema(self):
        if self._schema is None:
            # Get the first chunk to determine schema
            chunk = self._stream_result.fetch()
            if chunk is not None:
                arrow_bytes = chunk.bytes()
                reader = pa.RecordBatchFileReader(arrow_bytes)
                self._schema = reader.schema

                table = reader.read_all()
                if table.num_rows > 0:
                    batches = table.to_batches()
                    self._first_batch = batches[0]
                    if len(batches) > 1:
                        self._pending_batches = batches[1:]
                    self._first_batch_consumed = False
                else:
                    self._first_batch = None
                    self._first_batch_consumed = True
            else:
                self._schema = pa.schema([])
                self._first_batch = None
                self._first_batch_consumed = True
                self._closed = True
        return self._schema

    def read_next_batch(self):
        if self._accumulator:
            result = self._accumulator.pop(0)
            return result

        if self._closed:
            raise StopIteration

        while True:
            batch = None

            # 1. Return the first batch if not consumed yet
            if not self._first_batch_consumed:
                self._first_batch_consumed = True
                batch = self._first_batch

            # 2. Check pending batches from current chunk
            elif self._pending_batches:
                batch = self._pending_batches.pop(0)

            # 3. Fetch new chunk from chdb stream
            else:
                chunk = self._stream_result.fetch()
                if chunk is None:
                    # No more data - return accumulated batches if any
                    break

                arrow_bytes = chunk.bytes()
                if not arrow_bytes:
                    continue

                reader = pa.RecordBatchFileReader(arrow_bytes)
                table = reader.read_all()

                if table.num_rows > 0:
                    batches = table.to_batches()
                    batch = batches[0]
                    if len(batches) > 1:
                        self._pending_batches = batches[1:]
                else:
                    continue

            # Process the batch if we got one
            if batch is not None:
                self._accumulator.append(batch)
                self._current_rows += batch.num_rows

                # If accumulated enough rows, return combined batch
                if self._current_rows >= self._batch_size_rows:
                    if len(self._accumulator) == 1:
                        result = self._accumulator.pop(0)
                    else:
                        if hasattr(pa, "concat_batches"):
                            result = pa.concat_batches(self._accumulator)
                            self._accumulator = []
                        else:
                            result = self._accumulator.pop(0)

                    self._current_rows = 0
                    return result

        # End of stream - return any accumulated batches
        if self._accumulator:
            if len(self._accumulator) == 1:
                result = self._accumulator.pop(0)
            else:
                if hasattr(pa, "concat_batches"):
                    result = pa.concat_batches(self._accumulator)
                    self._accumulator = []
                else:
                    result = self._accumulator.pop(0)

            self._current_rows = 0
            self._closed = True
            return result

        # No more data
        self._closed = True
        raise StopIteration

    def close(self):
        if not self._closed:
            self._stream_result.close()
            self._closed = True

    def __iter__(self):
        return self

    def __next__(self):
        return self.read_next_batch()


class Connection:
    def __init__(
        self,
        connection_string: str = ":memory:",
        *,
        _raw_conn=None,
        _progress_mode: Optional[str] = None,
    ):
        self._cursor: Optional[Cursor] = None
        if _raw_conn is not None:
            self._conn = _raw_conn
            progress_mode = _progress_mode
        else:
            connection_string, progress_mode = self._strip_progress_mode(connection_string)
            self._conn = _chdb.connect(connection_string)
        self._auto_progress = False
        self._user_progress_callback = False
        # The callback last set on the native connection, by a query of this wrapper or by the user.
        self._installed_progress_callback = None
        self._notebook_display = None
        self._notebook_replace_output = None
        self._progress_mode = progress_mode
        if progress_mode == "auto":
            self._auto_progress = True
            self._notebook_replace_output = _get_marimo_output()
            self._notebook_display = _get_notebook_display()

    @staticmethod
    def _strip_progress_mode(connection_string: str) -> tuple[str, Optional[str]]:
        if "?" not in connection_string:
            return connection_string, None
        query = connection_string.split("?", 1)[1]
        progress_mode = None
        kept_parts = []
        for key, value in parse_qsl(query, keep_blank_values=True):
            lower_key = key.lower()
            if lower_key == "progress":
                lower_value = value.lower()
                if lower_value == "auto":
                    progress_mode = lower_value
                    if lower_value == "auto" and not _is_notebook() and (sys.stdout.isatty() or sys.stderr.isatty()):
                        kept_parts.append("progress=tty")
                    continue
            if value == "":
                kept_parts.append(f"{key}")
            else:
                kept_parts.append(f"{key}={value}")
        if not kept_parts:
            return connection_string.split("?", 1)[0], progress_mode
        return f"{connection_string.split('?', 1)[0]}?{'&'.join(kept_parts)}", progress_mode

    def cursor(self) -> "Cursor":
        """Create a cursor object for executing queries.

        This method creates a database cursor that provides the standard
        DB-API 2.0 interface for executing queries and fetching results.
        The cursor allows for fine-grained control over query execution
        and result retrieval.

        Returns:
            Cursor: A cursor object for database operations

        .. note::
            Creating a new cursor will replace any existing cursor associated
            with this connection. Only one cursor per connection is supported.

        Examples:
            >>> conn = connect(":memory:")
            >>> cursor = conn.cursor()
            >>> cursor.execute("CREATE TABLE test (id INT, name String)")
            >>> cursor.execute("INSERT INTO test VALUES (1, 'Alice')")
            >>> cursor.execute("SELECT * FROM test")
            >>> rows = cursor.fetchall()
            >>> print(rows)
            ((1, 'Alice'),)

        .. seealso::
            :class:`Cursor` - Database cursor implementation
        """
        self._cursor = Cursor(self._conn)
        return self._cursor

    def _setup_auto_progress_callback(self):
        if not self._auto_progress or self._user_progress_callback:
            return None

        progress_callback = _create_auto_progress_callback(
            notebook_replace_output=self._notebook_replace_output,
            notebook_display=self._notebook_display,
        )
        if progress_callback is not None:
            self._conn.set_progress_callback(progress_callback)
            self._installed_progress_callback = progress_callback
        return progress_callback

    def _cleanup_auto_progress_callback(self, progress_callback):
        if progress_callback is None:
            return
        progress_callback.close()
        # A stream collected long after it was abandoned must not clear the callback
        # that a newer query or the user has set since.
        if self._installed_progress_callback is not progress_callback:
            return
        self._installed_progress_callback = None
        conn = self._conn
        if conn is not None:
            conn.set_progress_callback(None)

    def set_progress_callback(self, callback) -> None:
        """Set a user-defined progress callback.

        When a user callback is set, auto notebook progress rendering is disabled
        for this connection until the callback is cleared with None.
        """
        self._conn.set_progress_callback(callback)
        self._installed_progress_callback = callback
        self._user_progress_callback = callback is not None

    def interrupt(self) -> None:
        """Interrupt any in-flight queries or active streams on this connection."""
        conn = self._conn
        if conn is not None:
            conn.interrupt()

    def register(self, name: str, obj: Any) -> None:
        """Register a Python table object (DataFrame, PyArrow, Polars, PyReader, dict) as ``Python(name)``."""
        conn = self._conn
        if conn is None:
            raise RuntimeError("Connection is closed")
        conn.register(name, obj)

    def unregister(self, name: str) -> None:
        """Unregister a previously registered ``Python(name)`` table from this connection."""
        conn = self._conn
        if conn is None:
            raise RuntimeError("Connection is closed")
        conn.unregister(name)

    def query(self, query: str, format: str = "CSV", params=None, tables=None) -> Any:
        """Execute a SQL query and return the complete results.

        This method executes a SQL query synchronously and returns the complete
        result set. It supports various output formats and automatically applies
        format-specific post-processing.

        Args:
            query (str): SQL query string to execute
            format (str, optional): Output format for results. Defaults to "CSV".
                Supported formats:

                - "CSV" - Comma-separated values (string)
                - "JSON" - JSON format (string)
                - "Arrow" - Apache Arrow format (bytes)
                - "Dataframe" - Pandas DataFrame (requires pandas)
                - "Arrowtable" - PyArrow Table (requires pyarrow)
                - "Polars" - Polars DataFrame (requires polars)

        Returns:
            Query results in the specified format. Type depends on format:

            - String formats return str
            - Arrow format returns bytes
            - dataframe format returns pandas.DataFrame
            - arrowtable format returns pyarrow.Table
            - polars format returns polars.DataFrame

        Raises:
            ChdbError: If query execution fails
            ImportError: If required packages for format are not installed

        .. warning::
            This method loads the entire result set into memory. For large
            results, consider using :meth:`send_query` for streaming.

        Examples:
            >>> conn = connect(":memory:")
            >>>
            >>> # Basic CSV query
            >>> result = conn.query("SELECT 1 as num, 'hello' as text")
            >>> print(result)
            num,text
            1,hello

            >>> # DataFrame format
            >>> df = conn.query("SELECT number FROM numbers(5)", "dataframe")
            >>> print(df)
               number
            0       0
            1       1
            2       2
            3       3
            4       4

        .. seealso::
            :meth:`send_query` - For streaming query execution
        """
        lower_output_format = format.lower()
        result_func = _process_result_format_funs.get(lower_output_format, lambda x: x)
        if lower_output_format in _arrow_format:
            _require_pyarrow(f'output format "{format}"')
            format = "Arrow"
        elif lower_output_format in _polars_format:
            _require_polars(f'output format "{format}"')
            format = "Arrow"

        progress_callback = self._setup_auto_progress_callback()

        try:
            if lower_output_format in _df_format:
                result = self._conn.query_df(query, params=params, tables=tables)
            else:
                result = self._conn.query(query, format, params=params, tables=tables)
        except ChdbError:
            raise
        except RuntimeError as e:
            raise ChdbError(str(e)) from e.with_traceback(None)
        else:
            return result_func(result)
        finally:
            self._cleanup_auto_progress_callback(progress_callback)

    def query_df(self, query: str, params=None, tables=None) -> Any:
        """Execute a SQL query and return the results as a pandas DataFrame."""
        return self.query(query, "DataFrame", params=params, tables=tables)

    def query_arrow_reader(self, query: str, params=None, options=None, tables=None) -> Any:
        """Execute a SQL query and return a PyArrow RecordBatchReader (zero-copy C Data Interface)."""
        _require_pyarrow("query_arrow_reader()")
        if self._conn is None:
            raise RuntimeError("Connection is closed")
        try:
            return self._conn.query_arrow_reader(
                query, params=params, options=options, tables=tables
            )
        except ChdbError:
            raise
        except RuntimeError as e:
            raise ChdbError(str(e)) from e.with_traceback(None)

    def send_query_arrow(self, query: str, params=None, options=None, tables=None):
        """Begin an incremental Arrow C Data Interface streaming query.

        Returns a handle to pass to :meth:`streaming_fetch_arrow` for each chunk
        and to :meth:`streaming_cancel_query` when done.
        """
        if self._conn is None:
            raise RuntimeError("Connection is closed")
        try:
            return self._conn.send_query_arrow(
                query, params=params, options=options, tables=tables
            )
        except ChdbError:
            raise
        except RuntimeError as e:
            raise ChdbError(str(e)) from e.with_traceback(None)

    def streaming_fetch_arrow(self, handle) -> Any:
        """Fetch the next chunk of a :meth:`send_query_arrow` query as a PyArrow RecordBatchReader.

        At the end of the stream the reader has the query's schema and no batches.
        """
        conn = self._conn
        if conn is None:
            raise RuntimeError("Connection is closed")
        try:
            return conn.streaming_fetch_arrow(handle)
        except ChdbError:
            raise
        except RuntimeError as e:
            raise ChdbError(str(e)) from e.with_traceback(None)

    def streaming_cancel_query(self, handle) -> None:
        """Cancel a :meth:`send_query_arrow` query and release its resources.

        Closing the connection cancels it as well, so this is a no-op then.
        """
        conn = self._conn
        if conn is None:
            return
        try:
            conn.streaming_cancel_query(handle)
        except ChdbError:
            raise
        except RuntimeError as e:
            raise ChdbError(str(e)) from e.with_traceback(None)

    def generate_sql(self, prompt: str) -> str:
        """Generate SQL text from a natural language prompt using the configured AI provider."""
        if not hasattr(self._conn, "generate_sql"):
            raise RuntimeError("AI SQL generation is not available in this build.")
        return self._conn.generate_sql(prompt)

    def ask(self, prompt: str, **kwargs) -> Any:
        """Generate SQL from a prompt, execute it, and return the results.

        This convenience method first calls :meth:`generate_sql` to translate
        a natural language prompt into SQL, then executes the generated SQL via
        :meth:`query`, forwarding any keyword arguments to :meth:`query`.

        Args:
            prompt (str): Natural language description of the desired query.
            **kwargs: Additional keyword arguments forwarded to :meth:`query`
                (for example ``format`` or ``params``). If omitted, defaults
                from :meth:`query` are used.

        Returns:
            Query results in the requested format (CSV by default).

        Raises:
            RuntimeError: If SQL generation is unavailable or query execution fails.
        """
        generated_sql = self.generate_sql(prompt)
        return self.query(generated_sql, **kwargs)

    def send_query(
        self, query: str, format: str = "CSV", params=None, tables=None
    ) -> StreamingResult:
        """Execute a SQL query and return a streaming result iterator.

        This method executes a SQL query and returns a StreamingResult object
        that allows you to iterate over the results without loading everything
        into memory at once. This is ideal for processing large result sets.

        Args:
            query (str): SQL query string to execute
            format (str, optional): Output format for results. Defaults to "CSV".
                Supported formats:

                - "CSV" - Comma-separated values
                - "JSON" - JSON format
                - "Arrow" - Apache Arrow format (enables record_batch() method)
                - "dataframe" - Pandas DataFrame chunks
                - "arrowtable" - PyArrow Table chunks
                - "polars" - Polars DataFrame chunks

        Returns:
            StreamingResult: A streaming iterator for query results that supports:

            - Iterator protocol (for loops)
            - Context manager protocol (with statements)
            - Manual fetching with fetch() method
            - PyArrow RecordBatch streaming (Arrow format only)

        Raises:
            ChdbError: If query execution fails
            ImportError: If required packages for format are not installed

        .. note::
            Only the "Arrow" format supports the record_batch() method on the
            returned StreamingResult.

        Examples:
            >>> conn = connect(":memory:")
            >>>
            >>> # Basic streaming
            >>> stream = conn.send_query("SELECT number FROM numbers(1000)")
            >>> for chunk in stream:
            ...     print(f"Processing chunk: {len(chunk)} bytes")

            >>> # Using context manager for cleanup
            >>> with conn.send_query("SELECT * FROM large_table") as stream:
            ...     chunk = stream.fetch()
            ...     while chunk:
            ...         process_data(chunk)
            ...         chunk = stream.fetch()

            >>> # Arrow format with RecordBatch streaming
            >>> stream = conn.send_query("SELECT * FROM data", "Arrow")
            >>> reader = stream.record_batch(rows_per_batch=10000)
            >>> for batch in reader:
            ...     print(f"Batch shape: {batch.num_rows} x {batch.num_columns}")

        .. seealso::
            :meth:`query` - For non-streaming query execution
            :class:`StreamingResult` - Streaming result iterator
        """
        lower_output_format = format.lower()
        supports_record_batch = lower_output_format == "arrow"
        result_func = _process_result_format_funs.get(lower_output_format, lambda x: x)
        if lower_output_format in _arrow_format:
            # Fail fast: otherwise the missing-pyarrow ImportError would only
            # surface on the first fetch(), wrapped into a RuntimeError.
            _require_pyarrow(f'output format "{format}"')
            format = "Arrow"
        elif lower_output_format in _polars_format:
            _require_polars(f'output format "{format}"')
            format = "Arrow"
        if lower_output_format == "datastore":
            format = "DataFrame"

        progress_callback = self._setup_auto_progress_callback()
        try:
            c_stream_result = self._conn.send_query(query, format, params=params, tables=tables)
        except ChdbError:
            self._cleanup_auto_progress_callback(progress_callback)
            raise
        except RuntimeError as e:
            self._cleanup_auto_progress_callback(progress_callback)
            raise ChdbError(str(e)) from e.with_traceback(None)
        except Exception:
            self._cleanup_auto_progress_callback(progress_callback)
            raise

        is_dataframe = lower_output_format in _df_format
        stream_class = ArrowStreamingResult if supports_record_batch else StreamingResult
        stream_result = stream_class(
            c_stream_result,
            self._conn,
            result_func,
            supports_record_batch,
            is_dataframe,
        )
        stream_result._bind_progress_cleanup(
            progress_callback,
            self._cleanup_auto_progress_callback,
        )
        return stream_result

    def send_insert(self, query: str, format: str = "CSV") -> StreamingInserter:
        """Begin a streaming INSERT and return a :class:`StreamingInserter`.

        Write-side dual of :meth:`send_query`. Hand it an INSERT statement
        (without a trailing ``FORMAT`` clause or data) and the input format of
        the bytes you will push, then call :meth:`StreamingInserter.append`
        repeatedly and :meth:`StreamingInserter.finish` to commit.

        Args:
            query (str): INSERT statement, e.g. ``"INSERT INTO t (a, b)"`` or
                ``"INSERT INTO FUNCTION s3(...)"``. Do not append ``FORMAT`` or data.
            format (str, optional): Input format of the appended bytes. Defaults
                to ``"CSV"``. Any ClickHouse input format is accepted (CSV, TSV,
                Native, JSONEachRow, Values, Parquet, Arrow, ...). Streamable
                formats (CSV/TSV/Native/RowBinary/JSONEachRow) parse incrementally;
                Parquet/ORC are buffered until :meth:`StreamingInserter.finish`.

        Returns:
            StreamingInserter: a streaming writer supporting append()/finish()/
            cancel() and the context-manager protocol.

        Raises:
            RuntimeError: If the INSERT could not be initialized (bad SQL,
                missing table, or another statement already active).

        .. note::
            The connection accepts no other query/insert while a streaming
            insert is open; leaving a ``with`` block without calling finish()
            cancels the insert (no implicit commit).

        Examples:
            >>> conn = connect(":memory:")
            >>> conn.query("CREATE TABLE t (a UInt64, b String) ENGINE = MergeTree ORDER BY a")
            >>> with conn.send_insert("INSERT INTO t (a, b)", "CSV") as ins:
            ...     ins.append("1,one\\n2,two\\n")
            ...     res = ins.finish()
            >>> res.rows_written
            2

        .. seealso::
            :meth:`send_query` - read-side streaming counterpart
            :class:`StreamingInserter` - streaming writer
        """
        c_inserter = self._conn.send_insert(query, format)
        return StreamingInserter(c_inserter, self._conn)

    def __enter__(self):
        """Enter the context manager and return the connection.

        Returns:
            Connection: The connection object itself
        """
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Exit the context manager and close the connection.

        Args:
            exc_type: Exception type if an exception was raised
            exc_val: Exception value if an exception was raised
            exc_tb: Exception traceback if an exception was raised

        Returns:
            False to propagate any exception that occurred
        """
        self.close()
        return False

    def close(self) -> None:
        """Close the connection and cleanup resources.

        This method closes the database connection and cleans up any associated
        resources including active cursors. After calling this method, the
        connection becomes invalid and cannot be used for further operations.

        .. note::
            This method is idempotent - calling it multiple times is safe.

        .. warning::
            Any ongoing streaming queries will be cancelled when the connection
            is closed. Ensure all important data is processed before closing.

        Examples:
            >>> conn = connect("test.db")
            >>> # Use connection for queries
            >>> conn.query("CREATE TABLE test (id INT)")
            >>> # Close when done
            >>> conn.close()

            >>> # Using with context manager (automatic cleanup)
            >>> with connect("test.db") as conn:
            ...     conn.query("SELECT 1")
            ...     # Connection automatically closed
        """
        # Use local references to avoid race conditions
        cursor = self._cursor
        conn = self._conn

        # Set to None first to prevent duplicate close
        self._cursor = None
        self._conn = None

        if cursor:
            try:
                cursor.close()
            except Exception:
                pass

        if conn:
            try:
                conn.close(interrupt=True)
            except Exception:
                pass

    def __del__(self):
        """Safe cleanup on garbage collection."""
        try:
            self.close()
        except Exception:
            pass


class Cursor:
    # Format settings the cursor enables on its underlying connection so that
    # JSONCompactEachRowWithNamesAndTypes preserves exact values rather than
    # silently lossy-rounding them. Without these, ClickHouse emits:
    #   * Float NaN / +Inf / -Inf as JSON null (indistinguishable from SQL NULL)
    #   * Decimal(P, S) as an unquoted JSON number (lossy double precision)
    #   * Float64 as an unquoted JSON number (lossy on large magnitudes)
    # With these set to 1, the values come through as JSON strings carrying
    # the exact textual representation, which Python can parse back losslessly.
    _CURSOR_FORMAT_SETTINGS = (
        "SET output_format_json_quote_denormals = 1, "
        "output_format_json_quote_decimals = 1, "
        "output_format_json_quote_64bit_floats = 1"
    )

    def __init__(self, connection):
        self._conn = connection
        self._cursor = self._conn.cursor()
        self._current_table: Optional[pa.Table] = None
        self._current_row: int = 0
        # Apply lossless-output settings to the underlying connection. The
        # cursor uses JSONCompactEachRowWithNamesAndTypes, which by default
        # collapses NaN/Inf to null and truncates Decimal precision through
        # double. The SET keeps the textual representation exact so that the
        # Python conversion below sees real values, not lossy substitutes.
        try:
            self._cursor.execute(self._CURSOR_FORMAT_SETTINGS)
        except Exception:
            # Older engines may not know one of these settings; fall back to
            # leaving them at the engine default rather than refusing to
            # construct the cursor. Tests cover the modern path.
            pass

    def execute(self, query: str) -> None:
        """Execute a SQL query and prepare results for fetching.

        This method executes a SQL query and prepares the results for retrieval
        using the fetch methods. It handles the parsing of result data and
        automatic type conversion for ClickHouse data types.

        Args:
            query (str): SQL query string to execute

        Raises:
            ChdbError: If query execution fails

        .. note::
            This method follows DB-API 2.0 specifications for cursor.execute().
            After execution, use fetchone(), fetchmany(), or fetchall() to
            retrieve results.

        .. note::
            The method automatically converts ClickHouse data types to appropriate
            Python types:

            - Int/UInt types → int
            - Float types → float
            - String/FixedString → str
            - DateTime → datetime.datetime
            - Date → datetime.date
            - Bool → bool

        Examples:
            >>> cursor = conn.cursor()
            >>>
            >>> # Execute DDL
            >>> cursor.execute("CREATE TABLE test (id INT, name String)")
            >>>
            >>> # Execute DML
            >>> cursor.execute("INSERT INTO test VALUES (1, 'Alice')")
            >>>
            >>> # Execute SELECT and fetch results
            >>> cursor.execute("SELECT * FROM test")
            >>> rows = cursor.fetchall()
            >>> print(rows)
            ((1, 'Alice'),)

        .. seealso::
            :meth:`fetchone` - Fetch single row
            :meth:`fetchmany` - Fetch multiple rows
            :meth:`fetchall` - Fetch all remaining rows
        """
        self._cursor.execute(query)
        result_mv = self._cursor.get_memview()
        if self._cursor.has_error():
            raise ChdbError(self._cursor.error_message())
        if self._cursor.data_size() == 0:
            self._current_table = None
            self._current_row = 0
            self._column_names = []
            self._column_types = []
            return

        # Parse JSON data
        json_data = result_mv.tobytes().decode("utf-8")
        import json

        try:
            # First line contains column names
            # Second line contains column types
            # Following lines contain data
            lines = json_data.strip().split("\n")
            if len(lines) < 2:
                self._current_table = None
                self._current_row = 0
                self._column_names = []
                self._column_types = []
                return

            self._column_names = json.loads(lines[0])
            self._column_types = json.loads(lines[1])

            # Convert data rows
            rows = []
            for line in lines[2:]:
                if not line.strip():
                    continue
                row_data = json.loads(line)
                converted_row = []
                for val, type_info in zip(row_data, self._column_types):
                    # Handle NULL values first
                    if val is None:
                        converted_row.append(None)
                        continue

                    # Strip Nullable(...) wrapper so the inner type is matched
                    # by the conversion branches below. Without this, a column
                    # typed Nullable(Float64) would fall through to str(val).
                    inner_type = type_info
                    if inner_type.startswith("Nullable(") and inner_type.endswith(")"):
                        inner_type = inner_type[len("Nullable("):-1]

                    # Basic type conversion
                    try:
                        if inner_type.startswith("Int") or inner_type.startswith("UInt"):
                            converted_row.append(int(val))
                        elif inner_type.startswith("Float"):
                            # With output_format_json_quote_denormals=1, NaN /
                            # Inf / -Inf arrive as the strings "nan" / "inf" /
                            # "-inf"; float() accepts those directly.
                            converted_row.append(float(val))
                        elif inner_type.startswith("Decimal"):
                            # With output_format_json_quote_decimals=1, the
                            # value is the exact textual representation, so
                            # Decimal() round-trips losslessly. Without the
                            # SET it would arrive as a lossy double.
                            converted_row.append(Decimal(str(val)))
                        elif inner_type == "Bool":
                            converted_row.append(bool(val))
                        elif inner_type == "String" or inner_type == "FixedString":
                            converted_row.append(str(val))
                        elif inner_type.startswith("DateTime"):
                            from datetime import datetime

                            # Check if the value is numeric (timestamp)
                            val_str = str(val)
                            if val_str.replace(".", "").isdigit():
                                converted_row.append(datetime.fromtimestamp(float(val)))
                            else:
                                # Handle datetime string formats
                                if "." in val_str:  # Has microseconds
                                    converted_row.append(
                                        datetime.strptime(
                                            val_str, "%Y-%m-%d %H:%M:%S.%f"
                                        )
                                    )
                                else:  # No microseconds
                                    converted_row.append(
                                        datetime.strptime(val_str, "%Y-%m-%d %H:%M:%S")
                                    )
                        elif inner_type.startswith("Date"):
                            from datetime import date, datetime

                            # Check if the value is numeric (days since epoch)
                            val_str = str(val)
                            if val_str.isdigit():
                                converted_row.append(
                                    date.fromtimestamp(float(val) * 86400)
                                )
                            else:
                                # Handle date string format
                                converted_row.append(
                                    datetime.strptime(val_str, "%Y-%m-%d").date()
                                )
                        else:
                            # For unsupported types, keep as string
                            converted_row.append(str(val))
                    except (ValueError, TypeError):
                        # If conversion fails, keep original value as string
                        converted_row.append(str(val))
                rows.append(tuple(converted_row))

            self._current_table = rows
            self._current_row = 0

        except json.JSONDecodeError as e:
            raise Exception(f"Failed to parse JSON data: {e}")

    def commit(self) -> None:
        """Commit any pending transaction.

        This method commits any pending database transaction. In ClickHouse,
        most operations are auto-committed, but this method is provided for
        DB-API 2.0 compatibility.

        .. note::
            ClickHouse typically auto-commits operations, so explicit commits
            are usually not necessary. This method is provided for compatibility
            with standard DB-API 2.0 workflow.

        Examples:
            >>> cursor = conn.cursor()
            >>> cursor.execute("INSERT INTO test VALUES (1, 'data')")
            >>> cursor.commit()
        """
        self._cursor.commit()

    def fetchone(self) -> Optional[tuple]:
        """Fetch the next row from the query result.

        This method retrieves the next available row from the current query
        result set. It returns a tuple containing the column values with
        appropriate Python type conversion applied.

        Returns:
            Optional[tuple]: Next row as a tuple of column values, or None
            if no more rows are available

        .. note::
            This method follows DB-API 2.0 specifications. Column values are
            automatically converted to appropriate Python types based on
            ClickHouse column types.

        Examples:
            >>> cursor = conn.cursor()
            >>> cursor.execute("SELECT id, name FROM users")
            >>> row = cursor.fetchone()
            >>> while row is not None:
            ...     user_id, user_name = row
            ...     print(f"User {user_id}: {user_name}")
            ...     row = cursor.fetchone()

        .. seealso::
            :meth:`fetchmany` - Fetch multiple rows
            :meth:`fetchall` - Fetch all remaining rows
        """
        if not self._current_table or self._current_row >= len(self._current_table):
            return None

        # Now self._current_table is a list of row tuples
        row = self._current_table[self._current_row]
        self._current_row += 1
        return row

    def fetchmany(self, size: int = 1) -> tuple:
        """Fetch multiple rows from the query result.

        This method retrieves up to 'size' rows from the current query result
        set. It returns a tuple of row tuples, with each row containing column
        values with appropriate Python type conversion.

        Args:
            size (int, optional): Maximum number of rows to fetch. Defaults to 1.

        Returns:
            tuple: Tuple containing up to 'size' row tuples. May contain fewer
            rows if the result set is exhausted.

        .. note::
            This method follows DB-API 2.0 specifications. It will return fewer
            than 'size' rows if the result set is exhausted.

        Examples:
            >>> cursor = conn.cursor()
            >>> cursor.execute("SELECT * FROM large_table")
            >>>
            >>> # Process results in batches
            >>> while True:
            ...     batch = cursor.fetchmany(100)  # Fetch 100 rows at a time
            ...     if not batch:
            ...         break
            ...     process_batch(batch)

        .. seealso::
            :meth:`fetchone` - Fetch single row
            :meth:`fetchall` - Fetch all remaining rows
        """
        if not self._current_table:
            return tuple()

        rows = []
        for _ in range(size):
            if (row := self.fetchone()) is None:
                break
            rows.append(row)
        return tuple(rows)

    def fetchall(self) -> tuple:
        """Fetch all remaining rows from the query result.

        This method retrieves all remaining rows from the current query result
        set starting from the current cursor position. It returns a tuple of
        row tuples with appropriate Python type conversion applied.

        Returns:
            tuple: Tuple containing all remaining row tuples from the result set.
            Returns empty tuple if no rows are available.

        .. warning::
            This method loads all remaining rows into memory at once. For large
            result sets, consider using :meth:`fetchmany` to process results
            in batches.

        Examples:
            >>> cursor = conn.cursor()
            >>> cursor.execute("SELECT id, name FROM users")
            >>> all_users = cursor.fetchall()
            >>> for user_id, user_name in all_users:
            ...     print(f"User {user_id}: {user_name}")

        .. seealso::
            :meth:`fetchone` - Fetch single row
            :meth:`fetchmany` - Fetch multiple rows in batches
        """
        if not self._current_table:
            return tuple()

        remaining_rows = []
        while (row := self.fetchone()) is not None:
            remaining_rows.append(row)
        return tuple(remaining_rows)

    def close(self) -> None:
        """Close the cursor and cleanup resources.

        This method closes the cursor and cleans up any associated resources.
        After calling this method, the cursor becomes invalid and cannot be
        used for further operations.

        .. note::
            This method is idempotent - calling it multiple times is safe.
            The cursor is also automatically closed when the connection is closed.

        Examples:
            >>> cursor = conn.cursor()
            >>> cursor.execute("SELECT 1")
            >>> result = cursor.fetchone()
            >>> cursor.close()  # Cleanup cursor resources
        """
        cursor = self._cursor
        self._cursor = None

        if cursor:
            try:
                cursor.close()
            except Exception:
                pass

    def interrupt(self) -> None:
        """Interrupt any in-flight operation on this cursor's connection."""
        if self._conn is not None:
            self._conn.interrupt()

    def __iter__(self):
        return self

    def __next__(self) -> tuple:
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def column_names(self) -> list:
        """Return a list of column names from the last executed query.

        This method returns the column names from the most recently executed
        SELECT query. The names are returned in the same order as they appear
        in the result set.

        Returns:
            list: List of column name strings, or empty list if no query
            has been executed or the query returned no columns

        Examples:
            >>> cursor = conn.cursor()
            >>> cursor.execute("SELECT id, name, email FROM users LIMIT 1")
            >>> print(cursor.column_names())
            ['id', 'name', 'email']

        .. seealso::
            :meth:`column_types` - Get column type information
            :attr:`description` - DB-API 2.0 column description
        """
        return self._column_names if hasattr(self, "_column_names") else []

    def column_types(self) -> list:
        """Return a list of column types from the last executed query.

        This method returns the ClickHouse column type names from the most
        recently executed SELECT query. The types are returned in the same
        order as they appear in the result set.

        Returns:
            list: List of ClickHouse type name strings, or empty list if no
            query has been executed or the query returned no columns

        Examples:
            >>> cursor = conn.cursor()
            >>> cursor.execute("SELECT toInt32(1), toString('hello')")
            >>> print(cursor.column_types())
            ['Int32', 'String']

        .. seealso::
            :meth:`column_names` - Get column name information
            :attr:`description` - DB-API 2.0 column description
        """
        return self._column_types if hasattr(self, "_column_types") else []

    @property
    def description(self) -> list:
        """Return column description as per DB-API 2.0 specification.

        This property returns a list of 7-item tuples describing each column
        in the result set of the last executed SELECT query. Each tuple contains:
        (name, type_code, display_size, internal_size, precision, scale, null_ok)

        Currently, only name and type_code are provided, with other fields set to None.

        Returns:
            list: List of 7-tuples describing each column, or empty list if no
            SELECT query has been executed

        .. note::
            This follows the DB-API 2.0 specification for cursor.description.
            Only the first two elements (name and type_code) contain meaningful
            data in this implementation.

        Examples:
            >>> cursor = conn.cursor()
            >>> cursor.execute("SELECT id, name FROM users LIMIT 1")
            >>> for desc in cursor.description:
            ...     print(f"Column: {desc[0]}, Type: {desc[1]}")
            Column: id, Type: Int32
            Column: name, Type: String

        .. seealso::
            :meth:`column_names` - Get just column names
            :meth:`column_types` - Get just column types
        """
        if not hasattr(self, "_column_names") or not self._column_names:
            return []

        return [
            (name, type_info, None, None, None, None, None)
            for name, type_info in zip(self._column_names, self._column_types)
        ]


class Database:
    """Two-level chDB database instance handle owning an isolated ``:memory:``
    namespace or a dynamically mounted persistent directory on the shared
    embedded ClickHouse engine.

    Multiple :class:`Database` instances — including independent ``:memory:``
    databases and distinct persistent paths (``/dir/A``, ``/dir/B``) — can be
    open simultaneously in the same process. Use :meth:`connect` to create
    lightweight session :class:`Connection` objects sharing this database.
    """

    def __init__(self, connection_string: str = ":memory:", *, read_only: bool = False):
        self._db = None
        cleaned, progress_mode = Connection._strip_progress_mode(connection_string)
        self._default_progress_mode = progress_mode
        self._db = _chdb.Database(cleaned, read_only=read_only)

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def __enter__(self) -> "Database":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    @property
    def path(self) -> str:
        if self._db is None:
            return ""
        return self._db.path

    def is_open(self) -> bool:
        return self._db is not None and self._db.is_open()

    def connect(
        self,
        options: str = "",
        *,
        read_only: bool = False,
        **settings: Any,
    ) -> Connection:
        """Open a session :class:`Connection` attached to this database."""
        if self._db is None or not self._db.is_open():
            raise RuntimeError("Database is closed")

        parts = []
        progress_mode = self._default_progress_mode
        if options:
            raw_opt = options if options.startswith("?") else f"?{options}"
            stripped, opt_progress = Connection._strip_progress_mode(raw_opt)
            if opt_progress is not None:
                progress_mode = opt_progress
            elif any(key.lower() == "progress" for key, _ in parse_qsl(raw_opt[1:], keep_blank_values=True)):
                # Any other explicit progress overrides the database's progress=auto.
                progress_mode = None
            if "?" in stripped:
                parts.append(stripped.split("?", 1)[1])
            elif stripped:
                parts.append(stripped)

        for key, value in settings.items():
            if key.lower() == "progress":
                if isinstance(value, str) and value.lower() == "auto":
                    progress_mode = "auto"
                    if not _is_notebook() and (sys.stdout.isatty() or sys.stderr.isatty()):
                        parts.append("progress=tty")
                    continue
                progress_mode = None
            # The options string is split at each '&' and has no escape for it, so a value
            # holding one would become options of its own (password='a&max_threads=1').
            if "&" in key or "=" in key or "&" in str(value):
                raise ValueError(
                    f"Connection option {key!r} cannot have '&' in its value, or '&' or '=' in its name"
                )
            if value == "" or value is True:
                parts.append(f"{key}=1" if value is True else f"{key}")
            elif value is False:
                parts.append(f"{key}=0")
            else:
                parts.append(f"{key}={value}")

        options_str = "&".join(p for p in parts if p)
        raw_conn = self._db.connect(options_str, read_only=read_only)
        return Connection(_raw_conn=raw_conn, _progress_mode=progress_mode)

    def close(self) -> None:
        """Close this database handle (idempotent)."""
        if self._db is not None:
            self._db.close()


def open(connection_string: str = ":memory:", *, read_only: bool = False) -> Database:
    """Open a :class:`Database` handle on the shared embedded engine.

    - ``open(":memory:")`` creates an isolated zero-disk ``DatabaseMemory``
      namespace shared by connections created via ``db.connect()``, and dropped
      automatically when closed.
    - ``open("/path/to/dir")`` mounts (or joins) that persistent directory path
      coexisting alongside other open paths and ``:memory:`` databases.
    """
    return Database(connection_string, read_only=read_only)


def connect(connection_string: str = ":memory:") -> Connection:
    """Create a connection to chDB background server.

    This function establishes a connection to the chDB (ClickHouse) database engine.
    Each call returns an independent connection object, and any number of connections
    to the same database path may be open at the same time. Session state (such as
    the current database selected with ``USE`` and settings applied with ``SET``)
    is kept per connection and does not affect other connections.

    Args:
        connection_string (str, optional): Database connection string. Defaults to ":memory:".
            Supported connection string formats:

            **Basic formats:**

            - ":memory:" - In-memory database (default)
            - "test.db" - Relative path database file
            - "file:test.db" - Same as relative path
            - "/path/to/test.db" - Absolute path database file
            - "file:/path/to/test.db" - Same as absolute path

            **With query parameters:**

            - "file:test.db?param1=value1&param2=value2" - Relative path with params
            - "file::memory:?verbose&log-level=test" - In-memory with params
            - "///path/to/test.db?param1=value1&param2=value2" - Absolute path with params

            **Query parameter handling:**

            Query parameters are passed to ClickHouse engine as startup arguments.
            Special parameter handling:

            - "mode=ro" becomes "--readonly=2" (read-only: writes and DDL rejected, per-query settings still allowed)
            - "progress=tty" enables progress bar (TTY output)
            - "progress=err" enables progress bar (stderr output)
            - "progress=off" disables progress bar
            - "progress=auto" uses TTY progress when available, otherwise uses notebook text if possible
            - "progress-table=tty" enables progress table (TTY output)
            - "progress-table=err" enables progress table (stderr output)
            - "progress-table=off" disables progress table
            - "verbose" enables verbose logging
            - "log-level=test" sets logging level

            **Query-level settings:**

            Any parameter naming a ClickHouse query-level setting is applied to
            this connection's session only, exactly as if the connection had
            executed ``SET <setting> = <value>`` right after connecting:

            - ":memory:?max_threads=4" - this connection uses at most 4 threads
            - ":memory:?output_format_json_quote_denormals=1" - quote nan/inf
              in this connection's JSON output
            - ":memory:?final" - bare flags set boolean settings to 1

            Connections to the same path do not share these settings — each
            keeps its own. An invalid value for a known setting makes the
            connection fail.

            For complete parameter list, see ``clickhouse local --help --verbose``

    Returns:
        Connection: Database connection object that supports:

        - Creating cursors with :meth:`Connection.cursor`
        - Direct queries with :meth:`Connection.query`
        - Streaming queries with :meth:`Connection.send_query`
        - Context manager protocol for automatic cleanup

    Raises:
        RuntimeError: If connection to database fails, or if a different database
            path is requested while connections to another path are still open

    .. note::
        A process hosts a single embedded engine bound to a single database path.
        Any number of connections to that path may coexist; ``close()`` releases
        only its own connection, and the engine shuts down when the last open
        connection is closed. To open a different database path, close all
        existing connections first — otherwise ``connect()`` raises RuntimeError.

    .. warning::
        Concurrent queries from different connections (or threads) are safe and
        run in parallel. However, while a streaming query started with
        :meth:`Connection.send_query` is still open on a connection, issuing
        another query on that same connection returns an empty result. Serialize
        queries per connection, or use separate connections.

    Examples:
        >>> # In-memory database
        >>> conn = connect()
        >>> conn = connect(":memory:")
        >>>
        >>> # File-based database
        >>> conn = connect("my_data.db")
        >>> conn = connect("/path/to/data.db")
        >>>
        >>> # With parameters
        >>> conn = connect("data.db?mode=ro")  # Read-only mode
        >>> conn = connect(":memory:?verbose&log-level=debug")  # Debug logging
        >>> conn = connect(":memory:?progress=tty")  # Progress bar
        >>> conn = connect(":memory:?progress=auto")  # Auto progress (TTY or notebook text)
        >>> conn = connect(":memory:?progress-table=tty")  # Progress table
        >>>
        >>> # Using context manager for automatic cleanup
        >>> with connect("data.db") as conn:
        ...     result = conn.query("SELECT 1")
        ...     print(result)
        >>> # Connection automatically closed

    .. seealso::
        :class:`Connection` - Database connection class
        :class:`Cursor` - Database cursor for DB-API 2.0 operations
    """
    return Connection(connection_string)
