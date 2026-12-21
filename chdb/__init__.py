import sys
import os
import threading


from ._exceptions import ChdbError
from .polars_io import to_polars, _require_polars


_arrow_format = set({"arrowtable"})
_polars_format = set({"polars"})
_df_format = set({"dataframe", "datastore"})
_process_result_format_funs = {
    "arrowtable": lambda x: to_arrowTable(x),
    "datastore": lambda x: to_datastore(x),
    "polars": lambda x: to_polars(x),
}

# If any UDF is defined, the path of the UDF will be set to this variable
# and the path will be deleted when the process exits
# UDF config path will be f"{g_udf_path}/udf_config.xml"
# UDF script path will be f"{g_udf_path}/{func_name}.py"
g_udf_path = ""

__version__ = "26.12.0"


# The stable-ABI module loads a helper library built for each Python X.Y,
# named <prefix>X.Y<suffix> and found next to the module.
if sys.platform == "win32":
    _HELPER_PREFIX, _HELPER_SUFFIX = "pybind11nonlimitedapi_chdb_", ".dll"
elif sys.platform == "darwin":
    _HELPER_PREFIX, _HELPER_SUFFIX = "libpybind11nonlimitedapi_chdb_", ".dylib"
else:
    _HELPER_PREFIX, _HELPER_SUFFIX = "libpybind11nonlimitedapi_chdb_", ".so"


def _unsupported_python_error(package_dir):
    """ImportError for a Python this build of the module has no helper library for, or None.

    The module's loader ends the process when the helper library is missing, as
    on a Python released after the wheel was built."""
    version = "%d.%d" % sys.version_info[:2]
    helper = _HELPER_PREFIX + version + _HELPER_SUFFIX
    if os.path.exists(os.path.join(package_dir, helper)):
        return None
    supported = sorted(
        (name[len(_HELPER_PREFIX):-len(_HELPER_SUFFIX)] for name in os.listdir(package_dir)
         if name.startswith(_HELPER_PREFIX) and name.endswith(_HELPER_SUFFIX)),
        key=lambda v: tuple(int(part) for part in v.split(".") if part.isdigit()),
    )
    if supported:
        supported_text = "It supports Python %s." % ", ".join(supported)
    else:
        supported_text = "It has no helper library for any Python version."
    return ImportError(
        "chdb %s does not support Python %s: %s is not in %s. %s"
        % (__version__, version, helper, package_dir, supported_text))


def _cpu_has_avx2():
    """Whether the CPU supports AVX2, as the OS reports it: True, False, or None when that
    cannot be told."""
    try:
        if sys.platform == "linux":
            # io.open: the package's own open() replaces the builtin below.
            import io
            with io.open("/proc/cpuinfo") as cpuinfo:
                for line in cpuinfo:
                    if line.startswith("flags"):
                        return "avx2" in line.partition(":")[2].split()
        elif sys.platform == "darwin":
            import ctypes
            value = ctypes.c_int(0)
            size = ctypes.c_size_t(ctypes.sizeof(value))
            libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
            if libc.sysctlbyname(b"hw.optional.avx2_0", ctypes.byref(value), ctypes.byref(size),
                                 None, ctypes.c_size_t(0)) == 0:
                return value.value != 0
        elif sys.platform == "win32":
            import ctypes
            is_present = ctypes.windll.kernel32.IsProcessorFeaturePresent
            # PF_SSE4_2_INSTRUCTIONS_AVAILABLE (38) and PF_AVX2_INSTRUCTIONS_AVAILABLE (40)
            # came with Windows 10 2004; older versions report both as absent.
            if is_present(38):
                return bool(is_present(40))
    except Exception:
        pass
    return None


def _unsupported_cpu_error():
    """ImportError for an x86-64 CPU without AVX2, or None.

    The x86-64 builds target x86-64-v3 (-DX86_ARCH_LEVEL=3 in the build scripts), and on a
    CPU without AVX2 loading the module ends the process with an illegal instruction."""
    # Windows has only the x86-64 build.
    if sys.platform != "win32" and os.uname().machine != "x86_64":
        return None
    if _cpu_has_avx2() is not False:
        return None
    return ImportError(
        "chdb %s for x86-64 needs a CPU with AVX2 (x86-64-v3), and this CPU does not "
        "support it." % __version__)


if sys.version_info[:2] >= (3, 7):
    import importlib.machinery

    _error = _unsupported_cpu_error()
    if _error is not None:
        raise _error

    current_path = os.path.dirname(os.path.abspath(__file__))
    # The file the import below loads: free-threading builds are not named
    # _chdb.abi3.so.
    _ext_path = None
    for _suffix in importlib.machinery.EXTENSION_SUFFIXES:
        _candidate = os.path.join(current_path, "_chdb" + _suffix)
        if os.path.exists(_candidate):
            _ext_path = _candidate
            break
    # The stable-ABI module is _chdb.abi3.so, or _chdb.pyd on Windows.
    if _ext_path is not None and os.path.basename(_ext_path) in ("_chdb.abi3.so", "_chdb.pyd"):
        _error = _unsupported_python_error(current_path)
        if _error is not None:
            raise _error
    # Pre-load the _chdb extension with RTLD_DEEPBIND so that its DT_NEEDED
    # dependency (pybind11 stubs) resolves weak operator new/delete from
    # _chdb's jemalloc rather than from a global libstdc++ (e.g. ray, torch),
    # and _chdb's own operator new/delete win over a preloaded allocator's.
    if sys.platform == "linux" and _ext_path is not None:
        import ctypes
        _RTLD_DEEPBIND = 0x00008
        try:
            ctypes.CDLL(_ext_path, mode=sys.getdlopenflags() | _RTLD_DEEPBIND)
        except OSError:
            pass
    from . import _chdb  # noqa

    engine_version = _chdb.engine_version()
else:
    raise NotImplementedError("Python 3.6 or lower version is not supported")

chdb_version = tuple(__version__.split("."))


# return pyarrow table
def to_arrowTable(res):
    """Convert query result to PyArrow Table.

    Converts a chDB query result to a PyArrow Table for efficient columnar data processing.
    Returns an empty table if the result is empty.

    Args:
        res: chDB query result object containing binary Arrow data

    Returns:
        pa.Table: PyArrow Table containing the query results

    Raises:
        ImportError: If pyarrow or pandas are not installed

    Example:
        >>> result = chdb.query("SELECT 1 as id, 'hello' as msg", "Arrow")
        >>> table = chdb.to_arrowTable(result)
        >>> print(table.to_pandas())
           id    msg
        0   1  hello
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


# global connection lock, for multi-threading use of legacy chdb.query()
g_conn_lock = threading.Lock()


def _reset_after_fork():
    global g_conn_lock
    g_conn_lock = threading.Lock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_after_fork)

from .progress_display import (
    is_notebook as _is_notebook,
    create_auto_progress_callback as _create_auto_progress_callback,
)


# wrap _chdb functions
def query(sql, output_format="CSV", path="", udf_path="", params=None, options=None, tables=None):
    """Execute SQL query using chDB engine.

    This is the main query function that executes SQL statements using the embedded
    ClickHouse engine. Supports various output formats and can work with in-memory
    or file-based databases.

    Args:
        sql (str): SQL query string to execute
        output_format (str, optional): Output format for results. Defaults to "CSV".
            Supported formats include:

            - "CSV" - Comma-separated values
            - "JSON" - JSON format
            - "Arrow" - Apache Arrow format
            - "Parquet" - Parquet format
            - "DataFrame" - Pandas DataFrame
            - "ArrowTable" - PyArrow Table
            - "Polars" - Polars DataFrame
            - "Debug" - Enable verbose logging

        path (str, optional): Database file path. Defaults to "" (in-memory database).
            Can be a file path or ":memory:" for in-memory database.
        udf_path (str, optional): Path to User-Defined Functions directory. Defaults to "".
        params (dict, optional): Named query parameters matching placeholders like ``{key:Type}``.
            Values are converted to strings and passed to the engine without manual escaping.
        options (dict, optional): Connection options passed through to ClickHouse as
            startup arguments (e.g. {"progress": "tty", "progress-table": "tty"}).
            Special values:
            - progress="auto": use TTY progress when available, otherwise a notebook text progress if possible

    Returns:
        Query result in the specified format:

        - str: For text formats like CSV, JSON
        - pd.DataFrame: When output_format is "DataFrame" or "dataframe"
        - pa.Table: When output_format is "ArrowTable" or "arrowtable"
        - pl.DataFrame: When output_format is "Polars" or "polars"
        - chdb result object: For other formats

    Raises:
        ChdbError: If the SQL query execution fails
        ImportError: If required dependencies are missing for DataFrame/Arrow formats

    Examples:
        >>> # Basic CSV query
        >>> result = chdb.query("SELECT 1, 'hello'")
        >>> print(result)
        "1,hello"

        >>> # Query with DataFrame output
        >>> df = chdb.query("SELECT 1 as id, 'hello' as msg", "DataFrame")
        >>> print(df)
           id    msg
        0   1  hello

        >>> # Query with file-based database
        >>> result = chdb.query("CREATE TABLE test (id INT)", path="mydb.chdb")

        >>> # Query with UDF
        >>> result = chdb.query("SELECT my_udf('test')", udf_path="/path/to/udfs")

        >>> # Query with progress bar
        >>> result = chdb.query("SELECT 1", options={"progress": "tty"})
        >>> # Query with auto progress (TTY or notebook text)
        >>> result = chdb.query("SELECT 1", options={"progress": "auto"})
    """
    global g_udf_path
    params = params or {}
    options = dict(options or {})
    if udf_path != "":
        g_udf_path = udf_path
    conn_str = ":memory:" if path == "" else f"{path}"
    if g_udf_path != "":
        options["udf_path"] = g_udf_path
    if output_format == "Debug":
        output_format = "CSV"
        options.setdefault("verbose", "")
        options.setdefault("log-level", "test")
    progress_mode = options.get("progress")
    if isinstance(progress_mode, str):
        progress_mode = progress_mode.lower()
    if progress_mode == "auto":
        options.pop("progress", None)
        if not _is_notebook() and (sys.stdout.isatty() or sys.stderr.isatty()):
            options["progress"] = "tty"
    if options:
        parts = []
        for key, value in options.items():
            if value == "":
                parts.append(f"{key}")
            else:
                parts.append(f"{key}={value}")
        conn_str = f"{conn_str}?{'&'.join(parts)}"

    lower_output_format = output_format.lower()
    result_func = _process_result_format_funs.get(lower_output_format, lambda x: x)
    if lower_output_format in _polars_format:
        # Fail before running the query, like Connection.query does.
        _require_polars(f'output format "{output_format}"')
    if lower_output_format in _arrow_format or lower_output_format in _polars_format:
        output_format = "Arrow"

    with g_conn_lock:
        try:
            conn = _chdb.connect(conn_str)
        except RuntimeError as e:
            raise ChdbError(str(e)) from e.with_traceback(None)
        progress_callback = None
        if progress_mode == "auto":
            progress_callback = _create_auto_progress_callback()
            if progress_callback is not None:
                conn.set_progress_callback(progress_callback)

        try:
            if lower_output_format in _df_format:
                res = conn.query_df(sql, params=params, tables=tables)
            else:
                res = conn.query(sql, output_format, params=params, tables=tables)
        except ChdbError:
            raise
        except RuntimeError as e:
            raise ChdbError(str(e)) from e.with_traceback(None)
        else:
            if lower_output_format not in _df_format and res.has_error():
                raise ChdbError(res.error_message(), error_code=res.error_code())
            return result_func(res)
        finally:
            if progress_callback is not None:
                progress_callback.close()
                conn.set_progress_callback(None)
            conn.close()


# alias for query
sql = query


PyReader = _chdb.PyReader
create_function = _chdb.create_function
drop_function = _chdb.drop_function
create_aggregate_function = _chdb.create_aggregate_function
drop_aggregate_function = _chdb.drop_aggregate_function
NullHandling = _chdb.NullHandling
ExceptionHandling = _chdb.ExceptionHandling
UDFType = _chdb.UDFType

from . import dbapi, session, udf, utils  # noqa: E402
from .udf import agg, func  # noqa: E402
from .state import Database, connect, open  # noqa: E402

__all__ = [
    "_chdb",
    "PyReader",
    "ChdbError",
    "Database",
    "open",
    "query",
    "sql",
    "func",
    "agg",
    "create_function",
    "drop_function",
    "create_aggregate_function",
    "drop_aggregate_function",
    "NullHandling",
    "ExceptionHandling",
    "UDFType",
    "chdb_version",
    "engine_version",
    "to_arrowTable",
    "to_datastore",
    "to_polars",
    "dbapi",
    "session",
    "udf",
    "utils",
    "connect",
]
