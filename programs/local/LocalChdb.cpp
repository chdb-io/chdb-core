#include "LocalChdb.h"
#include "ForkGuard.h"
#include "PyBorrowGuard.h"

#include <base/scope_guard.h>
#include "chdb-internal.h"
#include "PandasDataFrameBuilder.h"
#include "PythonArrowStream.h"
#include "PythonImporter.h"
#include "ChdbPyType.h"
#include "ChdbGlobalFunctions.h"
#include "PythonUDAFRegistry.h"
#include "PythonUDFRegistry.h"
#include "PythonTableCache.h"
#include "StoragePython.h"
#include "EmbeddedSession.h"
#include "EmbeddedServer.h"
#include "LocalFilesystemRestriction.h"
#include "PyDateTimeHelper.h"
#include "chdb.h"

#ifndef CHDB_FREE_THREADING
#include <pybind11/detail/non_limited_api.h>
#endif
#include <pybind11/pybind11.h>
#include <arrow/c/abi.h>
#include <IO/Progress.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Common/CurrentThread.h>
#include <Poco/Exception.h>
#include <base/pathToString.h>
#include "PythonMessage.h"
#include <Poco/String.h>
#include <Common/logger_useful.h>
#include <sstream>
#include <stdexcept>
#include <algorithm>
#include <cctype>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <exception>
#include <cstring>
#include <thread>
#include <unistd.h>
#include <vector>
#if USE_JEMALLOC
#    include <Common/memory.h>
#endif

#if USE_EMBEDDED_COMPILER
#    include <Interpreters/JIT/CompiledExpressionCache.h>
#endif

#if USE_CLIENT_AI
#    include "AIQueryProcessor.h"
#endif

namespace py = pybind11;

extern bool inside_main = true;

namespace
{

/// chdb_spec: Python owns only connections constructed by this module. Keep
/// their registry alive past C++ static teardown; the Python atexit callback
/// drains it while Python and the engine's static dependencies are still live.
struct PythonConnectionRegistry
{
    std::mutex mutex;
    std::condition_variable state_changed;
    bool exiting = false;
    size_t active_stateless_queries = 0;
    std::atomic<bool> exit_complete{false};
    std::vector<std::weak_ptr<connection_wrapper>> connections;
    std::vector<std::weak_ptr<database_wrapper>> databases;

    static PythonConnectionRegistry & instance()
    {
        static auto * registry = new PythonConnectionRegistry;
        return *registry;
    }
};

/// Registers a new handle unless the exit drain has begun. If it has, the caller closes the handle after this returns,
/// outside the lock: closing releases the GIL, and a thread that holds the GIL may be waiting for this lock.
template <typename Handle>
bool registerPythonHandle(std::vector<std::weak_ptr<Handle>> & handles, const std::shared_ptr<Handle> & handle)
{
    auto & registry = PythonConnectionRegistry::instance();
    std::lock_guard lock(registry.mutex);
    if (registry.exiting)
        return false;
    if (handles.size() >= 64)
        std::erase_if(handles, [](const auto & item) { return item.expired(); });
    handles.push_back(handle);
    return true;
}

/// Diagnostic deadline only: the monitor never releases an object that an
/// operation still uses. The embedding process' watchdog owns the hard limit.
class PythonExitWatchdog
{
public:
    PythonExitWatchdog() : monitor([this]
    {
        std::unique_lock lock(mutex);
        if (!finished_changed.wait_for(lock, std::chrono::minutes(5), [this] { return finished; }))
        {
            const char * current = phase.load(std::memory_order_acquire);
            (void)::write(STDERR_FILENO, current, std::strlen(current));
            finished_changed.wait(lock, [this] { return finished; });
        }
    }) {}

    ~PythonExitWatchdog()
    {
        {
            std::lock_guard lock(mutex);
            finished = true;
        }
        finished_changed.notify_all();
        monitor.join();
    }

    void setPhase(const char * value) { phase.store(value, std::memory_order_release); }

private:
    std::mutex mutex;
    std::condition_variable finished_changed;
    bool finished = false;
    std::atomic<const char *> phase{"chDB Python exit: shutdown still pending after 300s\n"};
    std::thread monitor;
};
thread_local connection_wrapper::Operation * current_python_operation = nullptr;
/// chdb_spec: end Python connection exit ownership.

std::string paramValueToString(const py::handle & value)
{
    if (value.is_none())
        return "NULL";
    if (py::isinstance<py::bool_>(value))
        return py::cast<bool>(value) ? "1" : "0";

    if (py::isinstance<py::list>(value) || py::isinstance<py::tuple>(value))
    {
        std::vector<std::string> parts;
        parts.reserve(static_cast<size_t>(py::len(value)));
        for (const auto & item : value)
            parts.emplace_back(paramValueToString(item));

        std::ostringstream out;
        out << '[';
        for (size_t i = 0; i < parts.size(); ++i)
        {
            if (i)
                out << ',';
            out << parts[i];
        }
        out << ']';
        return out.str();
    }

    return py::cast<std::string>(py::str(value));
}

DB::NameToNameMap parseParametersDict(const py::object & params_obj)
{
    DB::NameToNameMap parsed;
    if (!params_obj || params_obj.is_none())
        return parsed;
    if (!py::isinstance<py::dict>(params_obj))
        throw py::type_error("params must be a dict or None");

    auto params = py::reinterpret_borrow<py::dict>(params_obj);
    for (const auto & item : params)
    {
        const std::string key = py::cast<std::string>(item.first);
        const auto & value = item.second;
        parsed.emplace(key, paramValueToString(value));
    }
    return parsed;
}

chdb_arrow_options parseArrowOptions(const py::object & options_obj)
{
    chdb_arrow_options parsed{0, 0, 1};
    if (!options_obj || options_obj.is_none())
        return parsed;
    if (!py::isinstance<py::dict>(options_obj))
        throw py::type_error("options must be a dict or None");

    auto options = py::reinterpret_borrow<py::dict>(options_obj);
    for (const auto & item : options)
    {
        const auto key = py::cast<std::string>(item.first);
        if (!py::isinstance<py::bool_>(item.second))
            throw std::invalid_argument("Arrow option '" + key + "' must be a bool");
        const int value = py::cast<bool>(item.second) ? 1 : 0;
        if (key == "unsupported_as_binary")
            parsed.unsupported_as_binary = value;
        else if (key == "low_cardinality_as_dictionary")
            parsed.low_cardinality_as_dictionary = value;
        else if (key == "string_as_string")
            parsed.string_as_string = value;
        else
            throw std::invalid_argument("Unknown Arrow option '" + key + "'");
    }
    return parsed;
}

/// PyArrow moves the C stream into its reader, clearing the source release
/// callback. The caller retains responsibility if the import raises.
py::object importArrowReader(ArrowArrayStream & stream)
{
    auto reader_type = py::module_::import("pyarrow").attr("RecordBatchReader");
    return reader_type.attr("_import_from_c")(py::int_(reinterpret_cast<uintptr_t>(&stream)));
}

class QueryParameterGuard
{
public:
    QueryParameterGuard(DB::EmbeddedSession * client, const DB::NameToNameMap & params)
    {
        if (client && !params.empty())
        {
            previous = DB::EmbeddedSession::setCallQueryParameters({client, &params});
            applied = true;
        }
    }

    ~QueryParameterGuard()
    {
        if (applied)
            DB::EmbeddedSession::setCallQueryParameters(previous);
    }

private:
    DB::EmbeddedSession::CallQueryParameters previous{nullptr, nullptr};
    bool applied = false;
};

DB::EmbeddedSession * getChdbClient(chdb_connection handle)
{
    auto lease = CHDB::acquireConnectionLease(handle);
    return lease ? lease.getClient() : nullptr;
}

}

CHDB::PythonRuntimeOperationGuard::PythonRuntimeOperationGuard()
{
    if (CHDB::isForkedAfterEngineInit())
        throw std::runtime_error(CHDB::forkedAfterEngineInitError());

    auto & registry = PythonConnectionRegistry::instance();
    std::lock_guard lock(registry.mutex);
    if (registry.exiting)
        throw std::runtime_error("chDB is shutting down");
    ++registry.active_stateless_queries;
}

CHDB::PythonRuntimeOperationGuard::~PythonRuntimeOperationGuard()
{
    if (CHDB::isForkedAfterEngineInit())
        return;

    auto & registry = PythonConnectionRegistry::instance();
    std::lock_guard lock(registry.mutex);
    if (!--registry.active_stateless_queries)
        registry.state_changed.notify_all();
}

namespace CHDB
{
extern chdb_connection * connect_chdb_with_exception(int argc, char ** argv);
extern void cachePythonTablesFromQuery(chdb_conn * conn, const std::string & query_str);
extern void bindPythonTablesForQuery(chdb_conn * conn, const std::string & query_str, const void * explicit_tables_pyobj);
}

const static char * CURSOR_DEFAULT_FORMAT = "JSONCompactEachRowWithNamesAndTypes";
const static size_t CURSOR_DEFAULT_FORMAT_LEN = strlen(CURSOR_DEFAULT_FORMAT);

chdb_result * queryToBuffer(
    const std::string & queryStr,
    const std::string & output_format = "CSV",
    const std::string & path = {},
    const std::string & udfPath = {},
    const DB::NameToNameMap & params = {})
{
    std::vector<std::string> argv = {"clickhouse", "--multiquery"};

    // If format is "Debug" or "debug", then we will add `--verbose` and `--log-level=trace` to argv
    if (output_format == "Debug" || output_format == "debug")
    {
        argv.push_back("--verbose");
        argv.push_back("--log-level=test");
        // Add format string
        argv.push_back("--output-format=CSV");
    }
    else
    {
        // Add format string
        argv.push_back("--output-format=" + output_format);
    }

    // If path is not empty, then we will add `--path` to argv. This is used for chdb.Session to support stateful query
    if (!path.empty())
    {
        // Add path string
        argv.push_back("--path=" + path);
    }
    // argv.push_back("--no-system-tables");
    // Add query string
    argv.push_back("--query=" + queryStr);

    // If udfPath is not empty, then we will add `--user_scripts_path` and `--user_defined_executable_functions_config` to argv
    // the path should be a one time thing, so the caller should take care of the temporary files deletion
    if (!udfPath.empty())
    {
        argv.push_back("--");
        argv.push_back("--user_scripts_path=" + udfPath);
        argv.push_back("--user_defined_executable_functions_config=" + udfPath + "/*.xml");
    }

    for (const auto & [key, value] : params)
    {
        argv.push_back("--param_" + key + "=" + value);
    }

    // Convert std::string to char*
    std::vector<char *> argv_char;
    argv_char.reserve(argv.size());
    for (auto & arg : argv)
        argv_char.push_back(const_cast<char *>(arg.c_str()));

    py::gil_scoped_release release;
    return chdb_query_cmdline(argv_char.size(), argv_char.data());
}

// Pybind11 will take over the ownership of the `query_result` object
// using smart ptr will cause early free of the object
query_result * query(
    const std::string & queryStr,
    const std::string & output_format = "CSV",
    const std::string & path = {},
    const std::string & udfPath = {},
    const py::object & params = py::none())
{
    CHDB::PythonRuntimeOperationGuard operation;
    if (DB::EmbeddedServer::hasActiveClients())
        throw std::runtime_error("Cannot run one-shot _chdb.query() while a connection is open");
    return new query_result(queryToBuffer(queryStr, output_format, path, udfPath, parseParametersDict(params)));
}

// The `query_result` and `memoryview_wrapper` will hold `local_result_wrapper` with shared_ptr
memoryview_wrapper * query_result::get_memview()
{
    return new memoryview_wrapper(this->result_wrapper);
}


// Parse SQLite-style connection string
std::pair<std::string, std::map<std::string, std::string>> connection_wrapper::parse_connection_string(const std::string & conn_str)
{
    std::string path;
    std::map<std::string, std::string> params;

    if (conn_str.empty() || conn_str == ":memory:")
    {
        return {":memory:", params};
    }

    std::string working_str = conn_str;

    // Handle file: prefix
    if (working_str.starts_with("file:"))
    {
        working_str = working_str.substr(5);

        // Handle triple slash for absolute paths
        if (working_str.starts_with("///"))
        {
            working_str = working_str.substr(2); // Remove two slashes, keep one
        }
#if defined(OS_WINDOWS)
        /// file:///C:/data/db is the Windows form (what pathlib's as_uri() gives): no slash before the drive.
        if (working_str.size() >= 3 && working_str[0] == '/' && std::isalpha(static_cast<unsigned char>(working_str[1]))
            && working_str[2] == ':')
            working_str.erase(0, 1);
#endif
    }

    // Split path and parameters
    auto query_pos = working_str.find('?');
    if (query_pos != std::string::npos)
    {
        path = working_str.substr(0, query_pos);
        std::string params_str = working_str.substr(query_pos + 1);

        // Parse parameters
        std::istringstream params_stream(params_str);
        std::string param;
        while (std::getline(params_stream, param, '&'))
        {
            auto eq_pos = param.find('=');
            if (eq_pos != std::string::npos)
            {
                std::string key = param.substr(0, eq_pos);
                std::string value = param.substr(eq_pos + 1);
                params[key] = value;
            }
            else if (!param.empty())
            {
                // Handle parameters without values
                params[param] = "";
            }
        }
        // Handle udf_path
        // add user_scripts_path and user_defined_executable_functions_config to params
        // these two parameters need "--" as prefix
        if (params.contains("udf_path"))
        {
            std::string udf_path = params["udf_path"];
            if (!udf_path.empty())
            {
                params["--"] = "";
                params["user_scripts_path"] = udf_path;
                params["user_defined_executable_functions_config"] = udf_path + "/*.xml";
            }
            // remove udf_path from params
            params.erase("udf_path");
        }
    }
    else
    {
        path = working_str;
    }

    // Convert relative paths to absolute. The path is UTF-8: pathFromString/pathToString keep it so
    // on Windows, where std::filesystem would go through the ANSI code page (on POSIX they are the
    // identity), and is_absolute() knows drive letters and UNC paths.
    if (!path.empty() && path != ":memory:")
    {
        const auto fs_path = pathFromString(path);
        if (!fs_path.is_absolute())
        {
            std::error_code ec;
            auto absolute_path = std::filesystem::absolute(fs_path, ec);
            if (ec)
            {
                throw std::runtime_error("Failed to resolve path: " + path);
            }
            path = pathToString(absolute_path);
        }
    }

    return {path, params};
}

std::vector<std::string>
connection_wrapper::build_clickhouse_args(const std::string & path, const std::map<std::string, std::string> & params)
{
    std::vector<std::string> argv = {"clickhouse"};

    if (path != ":memory:")
    {
        argv.push_back("--path=" + path);
    }

    // Map SQLite parameters to ClickHouse arguments
    for (const auto & [key, value] : params)
    {
        if (key == "mode")
        {
            if (value == "ro")
            {
                is_readonly = true;
                /// readonly=2, not 1: writes and DDL are rejected, but the
                /// connection may still tune per-query settings (SET /
                /// SETTINGS clauses), matching what a SQLite-style mode=ro
                /// promises. readonly=1 would reject those too.
                argv.push_back("--readonly=2");
            }
        }
        else if (key == "--")
        {
            // Handle special parameters "--"
            argv.push_back("--");
        }
        else if (value.empty() && key != "user" && key != "password")
        {
            // Handle parameters without values (like ?withoutarg)
            // A bare --password would read as "1", not as an empty password.
            argv.push_back("--" + key);
        }
        else
        {
            argv.push_back("--" + key + "=" + value);
        }
    }

    return argv;
}

database_wrapper::database_wrapper(const std::string & conn_str, bool read_only)
{
    if (CHDB::isForkedAfterEngineInit())
        throw std::runtime_error(CHDB::forkedAfterEngineInitError());

    is_readonly = read_only;
    auto [path, params] = connection_wrapper::parse_connection_string(conn_str);

#if USE_CLIENT_AI
    ai_config = connection_wrapper::extractAIParams(params);
#endif

    std::vector<std::string> option_args;
    for (const auto & [key, value] : params)
    {
        if (key == "mode")
        {
            if (value == "ro")
                is_readonly = true;
        }
        else if (key == "--")
        {
            option_args.push_back("--");
        }
        else if (key == CHDB::RESTRICT_LOCAL_FILESYSTEM_ACCESS_OPTION)
        {
            /// A per-connection option, which chdb_open refuses: only the connections made from this database get it.
            default_conn_params[key] = value;
        }
        else if (value.empty() && key != "user" && key != "password")
        {
            /// A bare --password would read as "1", not as an empty password.
            option_args.push_back("--" + key);
            default_conn_params[key] = "";
        }
        else
        {
            option_args.push_back("--" + key + "=" + value);
            if (key != "user_scripts_path" && key != "user_defined_executable_functions_config"
                && key != "backups.allowed_path" && key != "config-file")
            {
                default_conn_params[key] = value;
            }
        }
    }

    std::vector<const char *> argv_ptrs;
    argv_ptrs.reserve(option_args.size());
    for (const auto & arg : option_args)
        argv_ptrs.push_back(arg.c_str());

    chdb_open_options opts{};
    opts.struct_size = sizeof(chdb_open_options);
    opts.read_only = is_readonly ? 1 : 0;
    opts.argc = static_cast<int>(argv_ptrs.size());
    opts.argv = argv_ptrs.empty() ? nullptr : argv_ptrs.data();

    const std::string effective_path = path.empty() ? ":memory:" : path;
    {
        py::gil_scoped_release release;
        db = CHDB::open_chdb_database_with_exception(effective_path.c_str(), &opts);
    }
    db_path = effective_path;
    is_memory_db = (effective_path == ":memory:");
}

database_wrapper::~database_wrapper()
{
    try
    {
        close();
    }
    catch (...)
    {
    }
}

std::shared_ptr<database_wrapper> database_wrapper::createPython(const std::string & conn_str, bool read_only)
{
    if (CHDB::isForkedAfterEngineInit())
        throw std::runtime_error(CHDB::forkedAfterEngineInitError());

    {
        auto & registry = PythonConnectionRegistry::instance();
        std::lock_guard lock(registry.mutex);
        if (registry.exiting)
            throw std::runtime_error("chDB is shutting down");
    }

    auto result = std::make_shared<database_wrapper>(conn_str, read_only);
    std::string warning = DB::EmbeddedServer::takeConnectWarning();

    if (!registerPythonHandle(PythonConnectionRegistry::instance().databases, result))
    {
        result->close();
        throw std::runtime_error("chDB is shutting down");
    }

    if (!warning.empty() && PyErr_WarnEx(PyExc_RuntimeWarning, warning.c_str(), 1) != 0)
        throw py::error_already_set();
    return result;
}

chdb_database database_wrapper::snapshotHandle() const
{
    std::lock_guard lock(lifecycle_mutex);
    if (closed || !db)
        throw std::runtime_error("Database is closed");
    return db;
}

bool database_wrapper::isOpen() const
{
    if (CHDB::isForkedAfterEngineInit())
        return false;

    std::lock_guard lock(lifecycle_mutex);
    return db && !closed;
}

bool database_wrapper::needsExitClose() const
{
    if (CHDB::isForkedAfterEngineInit())
        return false;

    std::lock_guard lock(lifecycle_mutex);
    return !closed;
}

void database_wrapper::close()
{
    if (CHDB::isForkedAfterEngineInit())
    {
        /// The parent's engine is not usable here: drop the handle without closing it, like connection_wrapper::close.
        db = nullptr;
        closed = true;
        return;
    }

    chdb_database to_close = nullptr;
    {
        std::lock_guard lock(lifecycle_mutex);
        if (closed)
            return;
        closed = true;
        to_close = std::exchange(db, nullptr);
    }

    if (to_close)
    {
        py::gil_scoped_release release;
        chdb_close_database(&to_close);
    }
}

std::shared_ptr<connection_wrapper> database_wrapper::connect(const std::string & options_str, bool read_only)
{
    return connection_wrapper::createFromDatabase(*this, options_str, read_only);
}

connection_wrapper::connection_wrapper(const std::string & conn_str)
{
    if (CHDB::isForkedAfterEngineInit())
        throw std::runtime_error(CHDB::forkedAfterEngineInitError());

    is_readonly = false;
    auto [path, params] = parse_connection_string(conn_str);

#if USE_CLIENT_AI
    applyAIParams(params);
#endif

    auto argv = build_clickhouse_args(path, params);
    std::vector<char *> argv_char;
    argv_char.reserve(argv.size());
    for (auto & arg : argv)
    {
        argv_char.push_back(const_cast<char *>(arg.c_str()));
    }

    {
        py::gil_scoped_release release;
        conn = CHDB::connect_chdb_with_exception(argv_char.size(), argv_char.data());
    }
    db_path = path;
    is_memory_db = (path == ":memory:");
}

connection_wrapper::connection_wrapper(
    const database_wrapper & db_owner, const std::string & options_str, bool read_only)
{
    if (CHDB::isForkedAfterEngineInit())
        throw std::runtime_error(CHDB::forkedAfterEngineInitError());

    chdb_database db_handle = db_owner.snapshotHandle();
    is_readonly = read_only;
    db_path = db_owner.path();
    is_memory_db = (db_path == ":memory:");

#if USE_CLIENT_AI
    ai_config = db_owner.getAIConfig();
#endif

    std::map<std::string, std::string> params = db_owner.defaultConnectionParams();
    if (!options_str.empty())
    {
        const std::string query_form = options_str.front() == '?' ? options_str : ("?" + options_str);
        for (auto & [k, v] : parse_connection_string(query_form).second)
            params[k] = std::move(v);
    }

#if USE_CLIENT_AI
    if (auto override_ai = extractAIParams(params))
        ai_config = std::move(override_ai);
#endif

    std::vector<std::string> option_args;
    for (const auto & [key, value] : params)
    {
        if (key == "mode")
        {
            if (value == "ro")
                is_readonly = true;
        }
        else if (key == "--")
        {
            option_args.push_back("--");
        }
        else if (value.empty() && key != "user" && key != "password")
        {
            /// A bare --password would read as "1", not as an empty password.
            option_args.push_back("--" + key);
        }
        else
        {
            option_args.push_back("--" + key + "=" + value);
        }
    }

    std::vector<const char *> argv_ptrs;
    argv_ptrs.reserve(option_args.size());
    for (const auto & arg : option_args)
        argv_ptrs.push_back(arg.c_str());

    chdb_connect_options opts{};
    opts.struct_size = sizeof(chdb_connect_options);
    opts.read_only = is_readonly ? 1 : 0;
    opts.argc = static_cast<int>(argv_ptrs.size());
    opts.argv = argv_ptrs.empty() ? nullptr : argv_ptrs.data();

    {
        py::gil_scoped_release release;
        conn = CHDB::connect_chdb_database_with_exception(db_handle, &opts);
    }
}

std::shared_ptr<connection_wrapper> connection_wrapper::createPython(const std::string & conn_str)
{
    if (CHDB::isForkedAfterEngineInit())
        throw std::runtime_error(CHDB::forkedAfterEngineInitError());

    {
        auto & registry = PythonConnectionRegistry::instance();
        std::lock_guard lock(registry.mutex);
        if (registry.exiting)
            throw std::runtime_error("chDB is shutting down");
    }

    auto result = std::make_shared<connection_wrapper>(conn_str);
    std::string warning = DB::EmbeddedServer::takeConnectWarning();
    if (!registerPythonHandle(PythonConnectionRegistry::instance().connections, result))
    {
        result->close();
        throw std::runtime_error("chDB is shutting down");
    }
    /// Outside the registry lock: a warning filter may run Python code that connects again.
    if (!warning.empty() && PyErr_WarnEx(PyExc_RuntimeWarning, warning.c_str(), 1) != 0)
        throw py::error_already_set();
    return result;
}

std::shared_ptr<connection_wrapper> connection_wrapper::createFromDatabase(
    const database_wrapper & db_owner, const std::string & options_str, bool read_only)
{
    /// Before the registry lock: a thread that held it at the fork never releases it in the child.
    if (CHDB::isForkedAfterEngineInit())
        throw std::runtime_error(CHDB::forkedAfterEngineInitError());

    {
        auto & registry = PythonConnectionRegistry::instance();
        std::lock_guard lock(registry.mutex);
        if (registry.exiting)
            throw std::runtime_error("chDB is shutting down");
    }

    auto result = std::make_shared<connection_wrapper>(db_owner, options_str, read_only);
    if (!registerPythonHandle(PythonConnectionRegistry::instance().connections, result))
    {
        result->close();
        throw std::runtime_error("chDB is shutting down");
    }
    return result;
}

connection_wrapper::Operation connection_wrapper::startOperation()
{
    if (CHDB::isForkedAfterEngineInit())
        throw std::runtime_error(CHDB::forkedAfterEngineInitError());

    auto & registry = PythonConnectionRegistry::instance();
    std::lock_guard registry_lock(registry.mutex);
    if (registry.exiting)
        throw std::runtime_error("chDB is shutting down");

    std::lock_guard lock(lifecycle_mutex);
    if (closing || !conn)
        throw std::runtime_error("Connection is closed");
    ++active_operations;
    return Operation(shared_from_this(), conn);
}

connection_wrapper::Operation::Operation(std::shared_ptr<connection_wrapper> owner_, chdb_connection * cell)
    : owner(std::move(owner_)), cell_(cell), previous(current_python_operation)
{
    current_python_operation = this;
}

connection_wrapper::Operation::~Operation()
{
    if (owner)
    {
        current_python_operation = previous;
        owner->finishOperation();
    }
}

void connection_wrapper::finishOperation()
{
    if (CHDB::isForkedAfterEngineInit())
        return;

    std::lock_guard lock(lifecycle_mutex);
    --active_operations;
    if (!active_operations)
        lifecycle_changed.notify_all();
}

bool connection_wrapper::isOpen() const
{
    if (CHDB::isForkedAfterEngineInit())
        return false;

    std::lock_guard lock(lifecycle_mutex);
    return conn && !closing;
}

size_t connection_wrapper::activeOperationCount() const
{
    if (CHDB::isForkedAfterEngineInit())
        return 0;

    std::lock_guard lock(lifecycle_mutex);
    return active_operations;
}

bool connection_wrapper::needsExitClose() const
{
    if (CHDB::isForkedAfterEngineInit())
        return false;

    std::lock_guard lock(lifecycle_mutex);
    return !closed;
}

bool connection_wrapper::closePythonConnectionsAtExit()
{
    if (CHDB::isForkedAfterEngineInit())
        return false;

    auto & registry = PythonConnectionRegistry::instance();
    std::vector<std::shared_ptr<connection_wrapper>> live;
    std::vector<std::shared_ptr<database_wrapper>> live_databases;
    {
        std::lock_guard lock(registry.mutex);
        registry.exiting = true;
        for (auto & entry : registry.connections)
            if (auto connection = entry.lock())
                live.push_back(std::move(connection));
        registry.connections.clear();
        for (auto & entry : registry.databases)
            if (auto db = entry.lock())
                live_databases.push_back(std::move(db));
        registry.databases.clear();
    }

    const bool had_live_connection = std::any_of(live.begin(), live.end(), [](const auto & connection)
    {
        return connection->needsExitClose();
    }) || std::any_of(live_databases.begin(), live_databases.end(), [](const auto & db)
    {
        return db->needsExitClose();
    });

    {
        std::unique_lock lock(registry.mutex);
        py::gil_scoped_release release;
        registry.state_changed.wait(lock, [&registry] { return !registry.active_stateless_queries; });
        lock.unlock();
    }

    const size_t open_python_clients = static_cast<size_t>(std::count_if(live.begin(), live.end(), [](const auto & connection)
    {
        return connection->isOpen();
    }));
    {
        py::gil_scoped_release release;
        DB::EmbeddedServer::cancelPythonQueriesIfExclusive(open_python_clients);
    }

    std::exception_ptr first_error;
    for (auto & connection : live)
    {
        try
        {
            connection->close(/*interrupt=*/true);
        }
        catch (...)
        {
            if (!first_error)
                first_error = std::current_exception();
        }
    }
    for (auto & db : live_databases)
    {
        try
        {
            db->close();
        }
        catch (...)
        {
            if (!first_error)
                first_error = std::current_exception();
        }
    }
    if (first_error)
        std::rethrow_exception(first_error);
    return had_live_connection;
}

connection_wrapper::~connection_wrapper()
{
    try
    {
        close();
    }
    catch (...)
    {
        /// C++ destructors must not throw.
    }
}

void connection_wrapper::close(bool interrupt)
{
    if (CHDB::isForkedAfterEngineInit())
    {
        conn = nullptr;
        closed = true;
        closing = false;
        return;
    }

    for (auto * active = current_python_operation; active; active = active->previous)
        if (active->owner.get() == this)
            throw std::runtime_error("Cannot close a connection with active operations from a query callback");

    /// Python UDFs and readers may call back on an engine pipeline thread, not
    /// the thread that owns Operation's TLS marker. Waiting there for this
    /// connection's active query would wait for the callback itself to return.
    if (DB::CurrentThread::tryGetQueryContext())
    {
        std::lock_guard lock(lifecycle_mutex);
        if (active_operations)
            throw std::runtime_error("Cannot close a connection with active operations from a query callback");
    }

    chdb_connection * to_close = nullptr;
    {
        std::unique_lock lock(lifecycle_mutex);
        if (closed)
            return;
        if (closing)
        {
            py::gil_scoped_release release;
            lifecycle_changed.wait(lock, [this] { return closed; });
            lock.unlock();
            return;
        }
        closing = true;
        if (active_operations)
        {
            /// Without interrupt, close waits for the running operations to finish.
            chdb_connection raw_to_interrupt = (interrupt && conn) ? *conn : nullptr;
            {
                py::gil_scoped_release release;
                lock.unlock();
                if (raw_to_interrupt)
                    chdb_interrupt(raw_to_interrupt);
                lock.lock();
                lifecycle_changed.wait(lock, [this] { return !active_operations; });
                lock.unlock();
            }
            lock.lock();
        }
        to_close = std::exchange(conn, nullptr);
    }

    SCOPE_EXIT({
        std::lock_guard lock(lifecycle_mutex);
        closed = true;
        closing = false;
        lifecycle_changed.notify_all();
    });

    std::exception_ptr callback_error;
    try
    {
        py::object old_callback;
        {
            std::lock_guard lock(callback_mutex);
            old_callback = std::move(progress_callback);
            progress_callback = py::object{};
        }
        if (to_close && old_callback && !old_callback.is_none())
        {
            if (auto * client = getChdbClient(*to_close))
                client->setProgressValuesCallback(nullptr);
            old_callback = py::object{};
        }
    }
    catch (...)
    {
        callback_error = std::current_exception();
    }
#if USE_CLIENT_AI
    {
        std::unique_ptr<AIQueryProcessor> old_ai;
        {
            std::lock_guard lock(ai_mutex);
            old_ai = std::move(ai_processor);
        }
        old_ai.reset();
    }
#endif
    if (to_close)
    {
        py::gil_scoped_release release;
        chdb_close_conn(to_close);
    }
    if (callback_error)
        std::rethrow_exception(callback_error);
}

void connection_wrapper::interrupt() noexcept
{
    if (CHDB::isForkedAfterEngineInit())
        return;

    chdb_connection raw_conn = nullptr;
    {
        std::lock_guard lock(lifecycle_mutex);
        if (conn)
            raw_conn = *conn;
    }
    if (!raw_conn)
        return;

    py::gil_scoped_release release;
    chdb_interrupt(raw_conn);
}

void connection_wrapper::register_table(const std::string & name, const py::object & obj)
{
    auto operation = startOperation();
    auto lease = CHDB::acquireConnectionLease(*operation.cell());
    if (!lease || !lease.getClient() || !lease.getClient()->getPythonTableCache())
        throw std::runtime_error("Connection is closed");
    lease.getClient()->getPythonTableCache()->registerObject(name, obj);
}

void connection_wrapper::unregister_table(const std::string & name)
{
    auto operation = startOperation();
    auto lease = CHDB::acquireConnectionLease(*operation.cell());
    if (!lease || !lease.getClient() || !lease.getClient()->getPythonTableCache())
        throw std::runtime_error("Connection is closed");
    lease.getClient()->getPythonTableCache()->unregisterObject(name);
}

void connection_wrapper::set_progress_callback(const py::object & callback)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
    auto * client = getChdbClient(*conn);
    if (!client)
        return;

    if (callback.is_none())
    {
        py::object old_callback;
        {
            std::lock_guard lock(callback_mutex);
            old_callback = std::exchange(progress_callback, py::none());
        }
        old_callback = py::object{};
        client->setProgressValuesCallback(nullptr);
        return;
    }

    if (!PyCallable_Check(callback.ptr()))
        throw std::runtime_error("progress callback must be callable");

    {
        py::object old_callback;
        {
            std::lock_guard lock(callback_mutex);
            old_callback = std::exchange(progress_callback, callback);
        }
        old_callback = py::object{};
    }
    auto * callback_ptr = callback.ptr();
    Py_INCREF(callback_ptr);
    auto callback_holder = std::shared_ptr<void>(
        callback_ptr,
        [](void * ptr)
        {
            py::gil_scoped_acquire acquire;
            Py_DECREF(reinterpret_cast<PyObject *>(ptr));
        });
    client->setProgressValuesCallback(
        [callback_holder](const DB::ProgressValues & values, UInt64 elapsed_ns)
        {
            py::gil_scoped_acquire acquire;
            try
            {
                py::dict payload;
                payload["read_rows"] = py::int_(values.read_rows);
                payload["read_bytes"] = py::int_(values.read_bytes);
                payload["total_rows_to_read"] = py::int_(values.total_rows_to_read);
                payload["total_bytes_to_read"] = py::int_(values.total_bytes_to_read);
                payload["elapsed_ns"] = py::int_(elapsed_ns);
                payload["written_rows"] = py::int_(values.written_rows);
                payload["written_bytes"] = py::int_(values.written_bytes);
                payload["result_rows"] = py::int_(values.result_rows);
                payload["result_bytes"] = py::int_(values.result_bytes);

                py::handle callback_obj(reinterpret_cast<PyObject *>(callback_holder.get()));
                callback_obj(payload);
            }
            catch (const py::error_already_set &)
            {
                PyErr_Print();
            }
        });
}

cursor_wrapper * connection_wrapper::cursor()
{
    return new cursor_wrapper(shared_from_this());
}

void connection_wrapper::commit()
{
    // do nothing
}

query_result * connection_wrapper::query(
    const std::string & query_str,
    const std::string & format,
    const py::object & params,
    const py::object & tables)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
    if (Poco::toLower(format) == "dataframe")
        throw std::runtime_error("Unsupported output format dataframe, please use 'query_df' function");

    const auto parsed_params = parseParametersDict(params);
    auto * client = getChdbClient(*conn);
    QueryParameterGuard guard(client, parsed_params);

    CHDB::bindPythonTablesForQuery(reinterpret_cast<chdb_conn *>(*conn), query_str, &tables);
    py::gil_scoped_release release;

    auto * result = chdb_query_n(*conn, query_str.data(), query_str.size(), format.data(), format.size());

    const auto & error_msg = CHDB::chdb_result_error_string(result);
    if (!error_msg.empty())
    {
        std::string msg_copy(error_msg);
        chdb_destroy_query_result(result);
        throw std::runtime_error(msg_copy);
    }

    return new query_result(result, false);
}

py::object connection_wrapper::query_df(
    const std::string & query_str,
    const py::object & params,
    const py::object & tables)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
    static const std::string format = "dataframe";

    chdb_result * result = nullptr;
    CHDB::ChunkQueryResult * chunk_result = nullptr;

    SCOPE_EXIT({
        if (result)
        {
            chdb_destroy_query_result(result);
            CHDB::drainPyBorrowGuardQueue();
        }
    });

    const auto parsed_params = parseParametersDict(params);
    auto * client = getChdbClient(*conn);
    QueryParameterGuard guard(client, parsed_params);

    CHDB::bindPythonTablesForQuery(reinterpret_cast<chdb_conn *>(*conn), query_str, &tables);

    {
        py::gil_scoped_release release;

        result = chdb_query_n(*conn, query_str.data(), query_str.size(), format.data(), format.size());

        const auto & error_msg = CHDB::chdb_result_error_string(result);
        if (!error_msg.empty())
            throw std::runtime_error(std::string(error_msg));

        if (!(chunk_result = dynamic_cast<CHDB::ChunkQueryResult *>(reinterpret_cast<CHDB::QueryResult *>(result))))
            throw std::runtime_error("Expected ChunkQueryResult for dataframe format");
    }

    CHDB::PandasDataFrameBuilder builder(*chunk_result);
    auto df = builder.getDataFrame();

    return df;
}

py::object connection_wrapper::query_arrow_reader(
    const std::string & query_str,
    const py::object & params,
    const py::object & options,
    const py::object & tables)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
    const auto parsed_params = parseParametersDict(params);
    const auto arrow_options = parseArrowOptions(options);
    QueryParameterGuard guard(getChdbClient(*conn), parsed_params);
    CHDB::bindPythonTablesForQuery(reinterpret_cast<chdb_conn *>(*conn), query_str, &tables);

    ArrowArrayStream stream{};
    chdb_result * result = nullptr;
    SCOPE_EXIT({
        if (stream.release)
            stream.release(&stream);
        if (result)
            chdb_destroy_query_result(result);
        CHDB::drainPyBorrowGuardQueue();
    });
    {
        py::gil_scoped_release release;
        result = chdb_query_arrow_n(
            *conn, query_str.data(), query_str.size(), reinterpret_cast<chdb_arrow_stream>(&stream), &arrow_options);
        if (!result)
            throw std::runtime_error("Arrow query returned no result handle");
        const auto & error = CHDB::chdb_result_error_string(result);
        if (!error.empty())
            throw std::runtime_error(std::string(error));
    }
    return importArrowReader(stream);
}

streaming_query_result * connection_wrapper::send_query_arrow(
    const std::string & query_str,
    const py::object & params,
    const py::object & options,
    const py::object & tables)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
    const auto parsed_params = parseParametersDict(params);
    const auto arrow_options = parseArrowOptions(options);
    QueryParameterGuard guard(getChdbClient(*conn), parsed_params);
    CHDB::bindPythonTablesForQuery(reinterpret_cast<chdb_conn *>(*conn), query_str, &tables);

    py::gil_scoped_release release;
    auto * result = chdb_stream_query_arrow_n(*conn, query_str.data(), query_str.size(), &arrow_options);
    if (!result)
        throw std::runtime_error("Arrow streaming query returned no result handle");
    const auto & error = CHDB::chdb_result_error_string(result);
    if (!error.empty())
    {
        std::string message(error);
        chdb_destroy_query_result(result);
        throw std::runtime_error(message);
    }
    return new streaming_query_result(result, weak_from_this());
}

py::object connection_wrapper::streaming_fetch_arrow(streaming_query_result * streaming_result)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
    if (!streaming_result || !streaming_result->get_result())
        throw std::invalid_argument("Arrow streaming result is closed");

    ArrowArrayStream batch{};
    SCOPE_EXIT({
        if (batch.release)
            batch.release(&batch);
    });
    chdb_state status;
    {
        py::gil_scoped_release release;
        status = chdb_stream_fetch_arrow(
            *conn, streaming_result->get_result(), reinterpret_cast<chdb_arrow_stream>(&batch));
    }
    if (status != CHDBSuccess)
    {
        const char * error = chdb_result_error(streaming_result->get_result());
        throw std::runtime_error(error ? error : "Arrow streaming fetch failed");
    }
    /// Even at EOF the one-batch stream carries the query's Arrow schema.
    /// The Python iterator sees StopIteration when it reads that stream.
    return importArrowReader(batch);
}

std::string connection_wrapper::generate_sql(const std::string & prompt)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
#if USE_CLIENT_AI
    try
    {
        py::gil_scoped_release release;
        std::lock_guard lock(ai_mutex);
        if (!ai_config.has_value())
            ai_config = DB::AIConfiguration{};
        if (!ai_processor)
            ai_processor = std::make_unique<AIQueryProcessor>(conn, *ai_config);
        return ai_processor->generateSQL(prompt);
    }
    catch (const std::exception & e)
    {
        throw std::runtime_error(std::string("AI SQL generation failed: ") + e.what());
    }
#else
    (void)conn;
    (void)prompt;
    throw std::runtime_error("AI SQL generation is not available in this build. Rebuild with USE_CLIENT_AI enabled.");
#endif
}

streaming_query_result * connection_wrapper::send_query(
    const std::string & query_str,
    const std::string & format,
    const py::object & params,
    const py::object & tables)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
    const auto parsed_params = parseParametersDict(params);
    auto * client = getChdbClient(*conn);
    QueryParameterGuard guard(client, parsed_params);

    CHDB::bindPythonTablesForQuery(reinterpret_cast<chdb_conn *>(*conn), query_str, &tables);
    py::gil_scoped_release release;
    auto * result = chdb_stream_query_n(*conn, query_str.data(), query_str.size(), format.data(), format.size());
    const auto & error_msg = CHDB::chdb_result_error_string(result);
    if (!error_msg.empty())
    {
        std::string msg_copy(error_msg);
        chdb_destroy_query_result(result);
        throw std::runtime_error(msg_copy);
    }

    return new streaming_query_result(result, weak_from_this());
}

query_result * connection_wrapper::streaming_fetch_result(streaming_query_result * streaming_result)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
    py::gil_scoped_release release;

    if (!streaming_result || !streaming_result->get_result())
        return nullptr;

    auto * result  = chdb_stream_fetch_result(*conn, streaming_result->get_result());

    const auto & error_msg = CHDB::chdb_result_error_string(result);
    if (!error_msg.empty())
    {
        std::string msg_copy(error_msg);
        chdb_destroy_query_result(result);
        throw std::runtime_error(msg_copy);
    }

    return new query_result(result, false);
}

py::object connection_wrapper::streaming_fetch_df(streaming_query_result * streaming_result)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
    if (!streaming_result || !streaming_result->get_result())
        return py::none();

    chdb_result * result = nullptr;
    CHDB::ChunkQueryResult * chunk_result = nullptr;
    bool empty_eof_result = false;

    SCOPE_EXIT({
        if (result)
        {
            chdb_destroy_query_result(result);
            CHDB::drainPyBorrowGuardQueue();
        }
    });

    {
        py::gil_scoped_release release;

        result = chdb_stream_fetch_result(*conn, streaming_result->get_result());

        const auto & error_msg = CHDB::chdb_result_error_string(result);
        if (!error_msg.empty())
            throw std::runtime_error(std::string(error_msg));

        auto * generic_result = reinterpret_cast<CHDB::QueryResult *>(result);
        chunk_result = dynamic_cast<CHDB::ChunkQueryResult *>(generic_result);
        if (!chunk_result)
        {
            if (generic_result && generic_result->isEmpty())
                empty_eof_result = true;
            else
                throw std::runtime_error("Expected ChunkQueryResult for dataframe format");
        }
    }

    if (empty_eof_result)
    {
        CHDB::ChunkQueryResult empty_chunks({}, nullptr, 0.0, 0, 0, 0, 0);
        CHDB::PandasDataFrameBuilder builder(empty_chunks);
        return builder.getDataFrame();
    }

    CHDB::PandasDataFrameBuilder builder(*chunk_result);
    return builder.getDataFrame();
}

void connection_wrapper::streaming_cancel_query(streaming_query_result * streaming_result)
{
    if (CHDB::isForkedAfterEngineInit())
        return;

    auto operation = startOperation();
    auto * conn = operation.cell();
    py::gil_scoped_release release;

    if (!streaming_result || !streaming_result->get_result())
        return;

    chdb_stream_cancel_query(*conn, streaming_result->get_result());
}

void connection_wrapper::tryCancelAbandonedStream(chdb_result * stream_result) noexcept
{
    if (!stream_result)
        return;

    /// Never re-enter this connection from a callback or operation on the same thread/query.
    for (auto * active = current_python_operation; active; active = active->previous)
    {
        if (active->owner.get() == this)
            return;
    }

    try
    {
        chdb_connection * conn_cell = nullptr;
        {
            auto & registry = PythonConnectionRegistry::instance();
            std::lock_guard registry_lock(registry.mutex);
            if (registry.exiting)
                return;

            std::lock_guard lock(lifecycle_mutex);
            if (closing || !conn)
                return;

            auto lease = CHDB::acquireConnectionLease(*conn);
            if (!lease || lease.getClient()->isActiveOnCurrentThreadOrQuery())
                return;

            ++active_operations;
            conn_cell = conn;
        }

        Operation operation(shared_from_this(), conn_cell);
        py::gil_scoped_release release;
        chdb_stream_cancel_query(*conn_cell, stream_result);
    }
    catch (...)
    {
    }
}

streaming_query_result::~streaming_query_result()
{
    if (result)
    {
        /// Release the GIL while tearing down the self-contained stream handle so
        /// joining a background pipeline worker that awaits the GIL (e.g. Python UDF)
        /// can never deadlock against this destructor.
        py::gil_scoped_release release;
        chdb_destroy_query_result(result);
    }
    /// Runs on a Python thread with the GIL held; settle borrow-guard
    /// decrefs from any still-buffered batches instead of leaving them
    /// queued until the next query.
    CHDB::drainPyBorrowGuardQueue();
}

streaming_insert_result * connection_wrapper::send_insert(const std::string & query_str, const std::string & format)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
    py::gil_scoped_release release;
    auto * stream = chdb_stream_insert_n(*conn, query_str.data(), query_str.size(), format.data(), format.size());
    auto * err = chdb_stream_insert_error(stream);
    if (err)
    {
        std::string msg_copy(err);
        chdb_destroy_insert_stream(stream);
        throw std::runtime_error(msg_copy);
    }
    return new streaming_insert_result(stream);
}

void connection_wrapper::insert_append(streaming_insert_result * ins, const py::bytes & data)
{
    auto operation = startOperation();
    if (!ins || !ins->get_stream())
        throw std::runtime_error("Invalid insert stream");

    /// Borrow the buffer under the GIL (py::bytes accessors need it), then
    /// release the GIL for the (potentially blocking, backpressured) append.
    char * buffer = nullptr;
    Py_ssize_t length = 0;
    if (PyBytes_AsStringAndSize(data.ptr(), &buffer, &length) != 0)
        throw std::runtime_error("send_insert append expects bytes");

    chdb_insert_stream stream = ins->get_stream();
    chdb_state state;
    {
        py::gil_scoped_release release;
        state = chdb_stream_append(stream, buffer, static_cast<size_t>(length));
    }
    if (state != CHDBSuccess)
    {
        auto * err = chdb_stream_insert_error(stream);
        throw std::runtime_error(err ? err : "streaming insert append failed");
    }
}

query_result * connection_wrapper::insert_done(streaming_insert_result * ins)
{
    auto operation = startOperation();
    if (!ins || !ins->get_stream())
        throw std::runtime_error("Invalid insert stream");

    chdb_result * result = nullptr;
    {
        py::gil_scoped_release release;
        result = chdb_stream_done(ins->get_stream());
    }

    const auto & error_msg = CHDB::chdb_result_error_string(result);
    if (!error_msg.empty())
    {
        std::string msg_copy(error_msg);
        chdb_destroy_query_result(result);
        throw std::runtime_error(msg_copy);
    }

    return new query_result(result, false);
}

void connection_wrapper::insert_cancel(streaming_insert_result * ins)
{
    if (CHDB::isForkedAfterEngineInit())
        return;

    auto operation = startOperation();
    py::gil_scoped_release release;

    if (!ins || !ins->get_stream())
        return;

    chdb_stream_cancel_insert(ins->get_stream());
}

namespace
{

/// backup_database and restore_database return nothing, so the result exists
/// only to carry an error. Raise it if there is one, and drop the result
/// either way.
void raiseOnEngineError(chdb_result * result)
{
    const auto & error_msg = CHDB::chdb_result_error_string(result);
    if (error_msg.empty())
    {
        chdb_destroy_query_result(result);
        return;
    }

    std::string msg_copy(error_msg);
    chdb_destroy_query_result(result);
    throw std::runtime_error(msg_copy);
}

}

/// close() sets conn to nullptr, so every entry point has to look before it
/// dereferences -- otherwise using a closed connection segfaults the
/// interpreter instead of raising.
void connection_wrapper::requireOpen() const
{
    if (!isOpen())
        throw std::runtime_error("Connection is closed");
}

void connection_wrapper::backup_database(
    const std::string & database, const std::string & file_path, const std::string & base_file_path)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
    py::gil_scoped_release release;
    raiseOnEngineError(chdb_backup_database_n(
        *conn,
        database.data(),
        database.size(),
        file_path.data(),
        file_path.size(),
        base_file_path.empty() ? nullptr : base_file_path.data(),
        base_file_path.size()));
}

void connection_wrapper::restore_database(const std::string & database, const std::string & file_path)
{
    auto operation = startOperation();
    auto * conn = operation.cell();
    py::gil_scoped_release release;
    raiseOnEngineError(
        chdb_restore_database_n(*conn, database.data(), database.size(), file_path.data(), file_path.size()));
}

py::dict connection_wrapper::classify_query(const std::string & sql, const std::string & target_database)
{
    auto operation = startOperation();
    auto * conn = operation.cell();

    chdb_query_analysis_v1 analysis{};
    analysis.struct_size = sizeof(analysis);
    {
        py::gil_scoped_release release;
        if (chdb_classify_query_n(
                *conn,
                sql.data(),
                sql.size(),
                target_database.empty() ? nullptr : target_database.data(),
                target_database.size(),
                &analysis)
            != CHDBSuccess)
        {
            /// The C API has no error message here, so name the one failure a caller can cause.
            if (auto * client = getChdbClient(*conn); client && client->isActiveOnCurrentThreadOrQuery())
                throw std::runtime_error("Cannot execute an operation on a connection from its own active callback");
            throw std::runtime_error("Invalid or closed connection");
        }
    }

    py::dict out;
    out["query_class"] = static_cast<chdb_query_class>(analysis.query_class);
    out["statement_count"] = analysis.statement_count;
    out["has_secrets"] = (analysis.flags & CHDB_QUERY_HAS_SECRETS) != 0;
    out["writes_only_target_database"] = (analysis.flags & CHDB_QUERY_WRITES_ONLY_TARGET_DATABASE) != 0;
    out["changes_database_lifecycle"] = (analysis.flags & CHDB_QUERY_CHANGES_DATABASE_LIFECYCLE) != 0;
    return out;
}

#if USE_CLIENT_AI
std::optional<DB::AIConfiguration> connection_wrapper::extractAIParams(std::map<std::string, std::string> & params)
{
    DB::AIConfiguration config;
    bool saw_any = false;

    auto consume_string = [&](const std::string & target, std::string DB::AIConfiguration::* field)
    {
        for (auto it = params.begin(); it != params.end();)
        {
            if (Poco::toLower(it->first) == target)
            {
                saw_any = true;
                if (!it->second.empty())
                {
                    if ((config.*field).empty())
                        config.*field = it->second;
                }
                it = params.erase(it);
            }
            else
            {
                ++it;
            }
        }
    };

    auto consume_double = [&](const std::string & target, std::optional<double> DB::AIConfiguration::* field)
    {
        for (auto it = params.begin(); it != params.end();)
        {
            if (Poco::toLower(it->first) == target)
            {
                saw_any = true;
                if (!it->second.empty())
                {
                    try
                    {
                        config.*field = std::stod(it->second);
                    }
                    catch (...)
                    {
                    }
                }
                it = params.erase(it);
            }
            else
            {
                ++it;
            }
        }
    };

    auto consume_size_t = [&](const std::string & target, size_t DB::AIConfiguration::* field)
    {
        for (auto it = params.begin(); it != params.end();)
        {
            if (Poco::toLower(it->first) == target)
            {
                saw_any = true;
                if (!it->second.empty())
                {
                    try
                    {
                        config.*field = static_cast<size_t>(std::stoul(it->second));
                    }
                    catch (...)
                    {
                    }
                }
                it = params.erase(it);
            }
            else
            {
                ++it;
            }
        }
    };

    auto consume_bool = [&](const std::string & target, bool DB::AIConfiguration::* field)
    {
        for (auto it = params.begin(); it != params.end();)
        {
            if (Poco::toLower(it->first) == target)
            {
                saw_any = true;
                if (!it->second.empty())
                {
                    std::string val = Poco::toLower(it->second);
                    if (val == "1" || val == "true" || val == "yes" || val == "on")
                        config.*field = true;
                    else if (val == "0" || val == "false" || val == "no" || val == "off")
                        config.*field = false;
                }
                it = params.erase(it);
            }
            else
            {
                ++it;
            }
        }
    };

    consume_string("ai_api_key", &DB::AIConfiguration::api_key);
    consume_string("ai_base_url", &DB::AIConfiguration::base_url);
    consume_string("ai_model", &DB::AIConfiguration::model);
    consume_string("ai_provider", &DB::AIConfiguration::provider);
    consume_double("ai_temperature", &DB::AIConfiguration::temperature);
    consume_size_t("ai_max_tokens", &DB::AIConfiguration::max_tokens);
    /// chdb: upstream's AI configuration has no request timeout any more (ClickHouse#114043). The key is still
    /// taken out of the connection string, so that a string with it keeps working, but its value is unused.
    std::erase_if(params, [](const auto & param) { return Poco::toLower(param.first) == "ai_timeout_seconds"; });
    consume_string("ai_system_prompt", &DB::AIConfiguration::system_prompt);
    consume_size_t("ai_max_steps", &DB::AIConfiguration::max_steps);
    consume_bool("ai_enable_schema_access", &DB::AIConfiguration::enable_schema_access);

    if (!saw_any)
        return std::nullopt;
    return config;
}

void connection_wrapper::applyAIParams(std::map<std::string, std::string> & params)
{
    ai_config = extractAIParams(params).value_or(DB::AIConfiguration{});
}
#endif

void cursor_wrapper::execute(const std::string & query_str)
{
    auto operation = conn->startOperation();
    release_result();
    CHDB::cachePythonTablesFromQuery(reinterpret_cast<chdb_conn *>(*operation.cell()), query_str);
    // Use JSONCompactEachRowWithNamesAndTypes format for better type support
    chdb_result * raw_result = nullptr;
    {
        py::gil_scoped_release release;
        raw_result = chdb_query_n(*operation.cell(), query_str.data(), query_str.size(), CURSOR_DEFAULT_FORMAT, CURSOR_DEFAULT_FORMAT_LEN);
    }
    auto wrapped = std::make_shared<local_result_wrapper>(raw_result);
    std::shared_ptr<local_result_wrapper> displaced;
    {
        std::lock_guard<std::mutex> lock(cursor_mutex);
        displaced = std::exchange(current_result, std::move(wrapped));
    }
    displaced.reset();
}


/// chdb_spec: Python's atexit callbacks run before C++ static destructors.
/// Close only this extension's live connections while their Python callbacks
/// and the engine's static dependencies are still valid. C hosts retain
/// ownership of their own connections and terminate the engine themselves.
static void chdb_cleanup_at_exit()
{
    if (CHDB::isForkedAfterEngineInit())
        return;

    auto & registry = PythonConnectionRegistry::instance();
    try
    {
        PythonExitWatchdog watchdog;
        watchdog.setPhase("chDB Python exit: waiting for active operations or connection close after 300s\n");
        const bool closed_live_connection = connection_wrapper::closePythonConnectionsAtExit();
        watchdog.setPhase("chDB Python exit: waiting for engine pool shutdown after 300s\n");
        if (closed_live_connection)
        {
            if (chdb_shutdown() != CHDBSuccess && !DB::EmbeddedServer::hasActiveClients())
                throw std::runtime_error("chDB shutdown did not finish before Python exit");
        }
        else if (!DB::EmbeddedServer::hasActiveClients()
            && (!DB::EmbeddedServer::lastCleanupSucceeded() || DB::DatabaseCatalog::isAvailable()))
            throw std::runtime_error("Context/catalog cleanup did not finish before Python exit");
        registry.exit_complete.store(true, std::memory_order_release);
    }
    catch (const std::exception & e)
    {
        std::fputs("chDB Python exit shutdown incomplete: ", stderr);
        std::fputs(e.what(), stderr);
        std::fputc('\n', stderr);
    }
    catch (...)
    {
        std::fputs("chDB Python exit shutdown incomplete: unknown error\n", stderr);
    }

    /// The JIT cache must be empty before its process-global owners die.
#if USE_EMBEDDED_COMPILER
    try
    {
        if (auto * cache = DB::CompiledExpressionCacheFactory::instance().tryGetCache())
            cache->clear();
    }
    catch (...)
    {
        // Ignore errors during cleanup at exit
    }
#endif
}
/// chdb_spec: end Python pre-static shutdown.

static void initChdbModule(py::module_ & m);

#ifdef CHDB_FREE_THREADING
PYBIND11_MODULE(_chdb, m, py::mod_gil_not_used())
#else
PYBIND11_MODULE(_chdb, m)
#endif
{
    /// pybind11 reports a C++ exception escaping module initialization as ImportError(e.what()).
    /// Poco::Exception::what() is only the class name ("Exception"), not what went wrong (DB::Exception
    /// overrides it with its message), and the text must be valid UTF-8, see messageForPython.
    try
    {
        initChdbModule(m);
    }
    catch (const py::error_already_set &)
    {
        throw;
    }
    catch (const Poco::Exception & e)
    {
        throw std::runtime_error(
            CHDB::messageForPython(dynamic_cast<const DB::Exception *>(&e) ? std::string(e.what()) : e.displayText()));
    }
    catch (const std::exception & e)
    {
        throw std::runtime_error(CHDB::messageForPython(e.what()));
    }
}

static void initChdbModule(py::module_ & m)
{
    m.doc() = "chDB module for query function";

#ifndef CHDB_FREE_THREADING
    /// pybind11 translates its own exception types (py::error_already_set and the
    /// py::*_error family) with catch clauses compiled into the nonlimitedapi shim,
    /// against the shim's copy of their type_info. _chdb exports none of its own, so
    /// where libc++ compares type_info by address (Linux, macOS x86_64) an exception
    /// thrown here misses those clauses and reaches Python as RuntimeError. Catch
    /// them on this side, where the type_info is the thrower's.
    py::register_local_exception_translator([](std::exception_ptr p)
    {
        try
        {
            if (p)
                std::rethrow_exception(p);
        }
        catch (py::error_already_set & e)
        {
            e.restore();
        }
        catch (const py::builtin_exception & e)
        {
            e.set_error();
        }
    });
#endif

    /// A C++ exception from a bound function becomes a Python exception with what() as its text,
    /// decoded as strict UTF-8. Leave valid UTF-8 to pybind11's own translators, which pick the
    /// Python type; otherwise report the same error with the text made valid (messageForPython),
    /// instead of a UnicodeDecodeError that hides it. pybind11 tries the local translator above
    /// first, so its own exception types never get here where it is registered.
    py::register_exception_translator([](std::exception_ptr exception)
    {
        try
        {
            if (exception)
                std::rethrow_exception(exception);
        }
        catch (const py::error_already_set &)
        {
            throw;
        }
        catch (const std::exception & e)
        {
            const std::string_view what = e.what();
            const std::string message = CHDB::messageForPython(what);
            if (message == what)
                throw;
            PyObject * type = PyExc_RuntimeError;
            if (dynamic_cast<const std::invalid_argument *>(&e))
                type = PyExc_ValueError;
            else if (dynamic_cast<const std::out_of_range *>(&e))
                type = PyExc_IndexError;
            else if (dynamic_cast<const std::bad_alloc *>(&e))
                type = PyExc_MemoryError;
            PyErr_SetString(type, message.c_str());
        }
    });

    /// Register before user code can create a connection. This callback also
    /// clears the JIT cache before its static owners are destroyed.
    py::module_::import("atexit").attr("register")(py::cpp_function(&chdb_cleanup_at_exit));
    m.def("_python_exit_cleanup_complete", []
    {
        return PythonConnectionRegistry::instance().exit_complete.load(std::memory_order_acquire);
    });
    m.def("_python_active_operations", []
    {
        if (CHDB::isForkedAfterEngineInit())
            return static_cast<size_t>(0);
        auto & registry = PythonConnectionRegistry::instance();
        std::lock_guard lock(registry.mutex);
        size_t active = 0;
        for (const auto & entry : registry.connections)
            if (auto connection = entry.lock())
                active += connection->activeOperationCount();
        return active;
    });

    /// py::arithmetic() is what makes the documented ordering usable: without
    /// it a pybind enum has no __lt__, and max() over a batch's classes fails.
    py::enum_<chdb_query_class>(
        m,
        "query_class",
        "What a statement does to state that outlives it, as decided by the ClickHouse parser. "
        "The members compare in ascending order of restriction, so a batch of statements "
        "classifies as max() over its members",
        py::arithmetic())
        .value("READ_ONLY", CHDB_QUERY_READ_ONLY, "Leaves no trace: SELECT, SHOW, DESCRIBE, EXPLAIN, EXISTS, CHECK")
        .value(
            "MUTATING",
            CHDB_QUERY_MUTATING,
            "Changes a database, and BACKUP DATABASE captures the change: INSERT, CREATE, ALTER, "
            "DROP, TRUNCATE, RENAME, UPDATE, DELETE, OPTIMIZE")
        .value(
            "MUTATING_GLOBAL",
            CHDB_QUERY_MUTATING_GLOBAL,
            "Persistent and worth replaying, but outside every database a checkpoint could "
            "capture: global UDFs, named collections, workloads, resources, access management, "
            "writes into the system database")
        .value(
            "CONTROL",
            CHDB_QUERY_CONTROL,
            "Session-scoped, so replaying is meaningless, or not something to issue through a "
            "managed connection: USE, SET, ATTACH, DETACH, SYSTEM, BACKUP, RESTORE, KILL, "
            "transactions, and writes outside the engine such as INTO OUTFILE")
        .value("UNKNOWN", CHDB_QUERY_UNKNOWN, "Did not parse, or parsed into a statement this version does not classify");

    py::class_<memoryview_wrapper>(m, "memoryview_wrapper")
        .def(py::init<std::shared_ptr<local_result_wrapper>>(), py::return_value_policy::take_ownership)
        .def("tobytes", &memoryview_wrapper::bytes)
        .def("__len__", &memoryview_wrapper::size)
        .def("size", &memoryview_wrapper::size)
        .def("release", &memoryview_wrapper::release)
        .def("view", &memoryview_wrapper::view);

    py::class_<query_result>(m, "query_result")
        .def(py::init<chdb_result *>(), py::return_value_policy::take_ownership)
        /// Bound to the length-aware accessor on purpose. Binding query_result::data
        /// (a char *) makes pybind11's type_caster<char> call strlen() on a buffer that
        /// is exactly chdb_result_length() bytes and carries no terminator, which reads
        /// out of bounds (AddressSanitizer: container-overflow). Same Python type as
        /// before -- str -- just built from the length the engine reports.
        .def("data", &query_result::str)
        .def("bytes", &query_result::bytes)
        .def("__str__", &query_result::str)
        .def("__len__", &query_result::size)
        .def("__repr__", &query_result::str)
        .def("show", [](query_result & self) { py::print(self); })
        .def("size", &query_result::size)
        .def("rows_read", &query_result::rows_read)
        .def("bytes_read", &query_result::bytes_read)
        .def("storage_rows_read", &query_result::storage_rows_read)
        .def("storage_bytes_read", &query_result::storage_bytes_read)
        .def("elapsed", &query_result::elapsed)
        .def("rows_written", &query_result::rows_written)
        .def("bytes_written", &query_result::bytes_written)
        .def("get_memview", &query_result::get_memview)
        .def("has_error", &query_result::has_error)
        .def("error_code", &query_result::error_code)
        .def("error_message", &query_result::error_message)
        .def(
            "__arrow_c_stream__",
            [](query_result & self, py::object /*requested_schema*/)
            {
                if (self.has_error())
                    throw std::invalid_argument("query result carries an error: " + self.error_message().cast<std::string>());
                return CHDB::exportArrowIPCAsCapsule(
                    self.data(), self.size(), std::static_pointer_cast<void>(self.get_result_wrapper()));
            },
            py::arg("requested_schema") = py::none(),
            "Arrow PyCapsule interface: export the result as an ArrowArrayStream capsule.\n"
            "Requires the query to have produced Arrow IPC output, i.e. output format\n"
            "\"Arrow\" or \"ArrowStream\". The exported record batches reference the\n"
            "result buffer directly (no copy) and keep the result alive until released.\n"
            "Can be called multiple times; each call yields an independent stream.");

    py::class_<streaming_query_result>(m, "streaming_query_result")
        .def(py::init<chdb_result *>(), py::return_value_policy::take_ownership)
        .def("has_error", &streaming_query_result::has_error)
        .def("error_code", &streaming_query_result::error_code)
        .def("error_message", &streaming_query_result::error_message);

    py::class_<streaming_insert_result>(m, "streaming_insert_result")
        .def(py::init<chdb_insert_stream>(), py::return_value_policy::take_ownership)
        .def("has_error", &streaming_insert_result::has_error)
        .def("error_message", &streaming_insert_result::error_message);

    py::class_<DB::PyReader, std::shared_ptr<DB::PyReader>>(m, "PyReader")
        .def(
            py::init<const py::object &>(),
            "Initialize the reader with data. The exact type and structure of `data` can vary."
            "you must hold the data with `self.data` in your inherit class\n\n"
            "Args:\n"
            "    data (Any): The data with which to initialize the reader, format and type are not strictly defined.")
        .def(
            "read",
            [](DB::PyReader & self, const std::vector<std::string> & col_names, int count)
            {
                // GIL is held when called from Python code. Release it to avoid deadlock
                py::gil_scoped_release release;
                return std::move(self.read(col_names, count));
            },
            "Read a specified number of rows from the given columns and return a list of objects, "
            "where each object is a sequence of values for a column.\n\n"
            "Args:\n"
            "    col_names (List[str]): List of column names to read.\n"
            "    count (int): Maximum number of rows to read.\n\n"
            "Returns:\n"
            "    List[Any]: List of sequences, one for each column.")
        .def(
            "get_schema",
            &DB::PyReader::getSchema,
            "Return a list of column names and their types.\n\n"
            "Returns:\n"
            "    List[str, str]: List of column name and type pairs.");

    py::class_<cursor_wrapper>(m, "cursor")
        .def(py::init<std::shared_ptr<connection_wrapper>>())
        .def("execute", &cursor_wrapper::execute)
        .def("commit", &cursor_wrapper::commit)
        .def("close", &cursor_wrapper::close)
        .def("interrupt", &cursor_wrapper::interrupt)
        .def("get_memview", &cursor_wrapper::get_memview)
        .def("data_size", &cursor_wrapper::data_size)
        .def("rows_read", &cursor_wrapper::rows_read)
        .def("bytes_read", &cursor_wrapper::bytes_read)
        .def("storage_rows_read", &cursor_wrapper::storage_rows_read)
        .def("storage_bytes_read", &cursor_wrapper::storage_bytes_read)
        .def("elapsed", &cursor_wrapper::elapsed)
        .def("has_error", &cursor_wrapper::has_error)
        .def("error_code", &cursor_wrapper::error_code)
        .def("error_message", &cursor_wrapper::error_message);

    py::class_<database_wrapper, std::shared_ptr<database_wrapper>>(m, "Database")
        .def(
            py::init(&database_wrapper::createPython),
            py::arg("path") = ":memory:",
            py::kw_only(),
            py::arg("read_only") = false,
            "Open a database instance handle owning an isolated `:memory:` namespace or mounted persistent directory")
        .def_property_readonly("path", &database_wrapper::path)
        .def("is_open", &database_wrapper::isOpen)
        .def(
            "connect",
            &database_wrapper::connect,
            py::arg("options") = "",
            py::kw_only(),
            py::arg("read_only") = false,
            "Open a lightweight session connection attached to this database instance")
        .def("close", &database_wrapper::close, "Close this database handle")
        .def("__enter__", [](const std::shared_ptr<database_wrapper> & self) { return self; })
        .def("__exit__", [](database_wrapper & self, const py::object &, const py::object &, const py::object &) { self.close(); });

    m.def(
        "open",
        &database_wrapper::createPython,
        py::arg("path") = ":memory:",
        py::kw_only(),
        py::arg("read_only") = false,
        "Open a database instance (`_chdb.Database`) on the shared embedded engine");

    py::class_<connection_wrapper, std::shared_ptr<connection_wrapper>>(m, "connect")
        .def(py::init(&connection_wrapper::createPython), py::arg("path") = ":memory:")
        .def("cursor", &connection_wrapper::cursor)
        .def(
            "execute",
            &connection_wrapper::query,
            py::arg("query_str"),
            py::arg("format") = "CSV",
            py::kw_only(),
            py::arg("params") = py::none(),
            py::arg("tables") = py::none())
        .def("commit", &connection_wrapper::commit)
        .def(
            "close",
            &connection_wrapper::close,
            py::arg("interrupt") = false,
            "Close the connection. Waits for running queries, or interrupts them first if interrupt is true")
        .def(
            "interrupt",
            &connection_wrapper::interrupt,
            "Interrupt any in-flight queries or active streams on this connection without blocking")
        .def(
            "register",
            &connection_wrapper::register_table,
            py::arg("name"),
            py::arg("obj"),
            "Register a DataFrame, Arrow, Polars, PyReader, or dict object as Python(name) on this connection")
        .def(
            "unregister",
            &connection_wrapper::unregister_table,
            py::arg("name"),
            "Unregister a previously registered Python(name) table from this connection")
        .def(
            "set_progress_callback",
            &connection_wrapper::set_progress_callback,
            py::arg("callback") = py::none(),
            "Register a progress callback to receive progress values during query execution")
        .def(
            "query",
            &connection_wrapper::query,
            py::arg("query_str"),
            py::arg("format") = "CSV",
            py::kw_only(),
            py::arg("params") = py::none(),
            py::arg("tables") = py::none(),
            "Execute a query and return a query_result object")
        .def(
            "query_df",
            &connection_wrapper::query_df,
            py::arg("query_str"),
            py::kw_only(),
            py::arg("params") = py::none(),
            py::arg("tables") = py::none(),
            "Execute a query and return a DataFrame")
        .def(
            "query_arrow_reader",
            &connection_wrapper::query_arrow_reader,
            py::arg("query_str"),
            py::kw_only(),
            py::arg("params") = py::none(),
            py::arg("options") = py::none(),
            py::arg("tables") = py::none(),
            "Execute a query as a materialized Arrow C stream and return a PyArrow RecordBatchReader (no IPC)")
        .def(
            "send_query_arrow",
            &connection_wrapper::send_query_arrow,
            py::arg("query_str"),
            py::kw_only(),
            py::arg("params") = py::none(),
            py::arg("options") = py::none(),
            py::arg("tables") = py::none(),
            "Begin an incremental Arrow C Data query (no IPC)")
        .def(
            "streaming_fetch_arrow",
            &connection_wrapper::streaming_fetch_arrow,
            py::arg("streaming_result"),
            "Fetch one Arrow batch as a PyArrow RecordBatchReader; an empty reader signals EOF")
#if USE_CLIENT_AI
        .def(
            "generate_sql",
            &connection_wrapper::generate_sql,
            py::arg("prompt"),
            "Generate SQL text from a natural language prompt using the configured AI provider")
#endif
        .def(
            "send_query",
            &connection_wrapper::send_query,
            py::arg("query_str"),
            py::arg("format") = "CSV",
            py::kw_only(),
            py::arg("params") = py::none(),
            py::arg("tables") = py::none(),
            "Send a streaming query and return a streaming query result object")
        .def(
            "streaming_fetch_result",
            &connection_wrapper::streaming_fetch_result,
                py::arg("streaming_result"),
                "Fetches a data chunk from the streaming result. This function should be called repeatedly until the result is exhausted")
        .def(
            "streaming_fetch_df",
            &connection_wrapper::streaming_fetch_df,
                py::arg("streaming_result"),
                "Fetches a DataFrame from the streaming result. This function should be called repeatedly until the result is exhausted")
        .def(
            "streaming_cancel_query",
            &connection_wrapper::streaming_cancel_query,
            py::arg("streaming_result"),
            "Cancel a streaming query")
        .def(
            "send_insert",
            &connection_wrapper::send_insert,
            py::arg("query_str"),
            py::arg("format") = "CSV",
            "Begin a streaming INSERT and return a streaming_insert_result handle")
        .def(
            "insert_append",
            &connection_wrapper::insert_append,
            py::arg("insert_result"),
            py::arg("data"),
            "Append a chunk of FORMAT-encoded bytes to a streaming INSERT")
        .def(
            "insert_done",
            &connection_wrapper::insert_done,
            py::arg("insert_result"),
            "Finalize a streaming INSERT and return a query_result with write stats")
        .def(
            "insert_cancel",
            &connection_wrapper::insert_cancel,
            py::arg("insert_result"),
            "Abort a streaming INSERT without committing")
        .def(
            "backup_database",
            &connection_wrapper::backup_database,
            py::arg("database"),
            py::arg("file_path"),
            py::arg("base_file_path") = "",
            "Back a database up into file_path. The engine quotes both arguments, so neither can "
            "alter the statement. file_path must be absolute, its directory must exist and be "
            "covered by backups.allowed_path, and an existing file is never overwritten. Pass "
            "base_file_path to write only what changed since that archive")
        .def(
            "restore_database",
            &connection_wrapper::restore_database,
            py::arg("database"),
            py::arg("file_path"),
            "Restore a database from an archive written by backup_database. Leaves the current "
            "database of the session unchanged")
        .def(
            "classify_query",
            &connection_wrapper::classify_query,
            py::arg("sql"),
            py::arg("target_database") = "",
            "Report what the SQL would do, without running it, as a dict of query_class, "
            "statement_count, has_secrets, writes_only_target_database and "
            "changes_database_lifecycle. A batch takes the most restricted class among its "
            "members; SQL that does not parse reports UNKNOWN with a count of zero and no flags. "
            "target_database is the database the caller owns, and is what "
            "writes_only_target_database is judged against; unqualified names resolve through the "
            "connection's current database first");

    CHDB::ChdbPyType::initialize(m);
    CHDB::PythonUDFRegistry::instance();
    CHDB::PythonUDAFRegistry::instance();
    CHDB::PyDateTimeHelper::initialize();
    CHDB::registerGlobalFunctions(m);

    m.def(
        "query",
        &query,
        py::arg("queryStr"),
        py::arg("output_format") = "CSV",
        py::kw_only(),
        py::arg("path") = "",
        py::arg("udf_path") = "",
        py::arg("params") = py::none(),
        "Query chDB and return a query_result object or DataFrame");

    m.def(
        "engine_version",
        &chdb_engine_version,
        "Return the embedded ClickHouse engine version without starting the engine.");

    m.def(
        "chdb_version",
        &chdb_version,
        "Return the linked chDB library version without starting the engine.");

    m.def(
        "set_signal_handlers_enabled",
        [](int enabled) { chdb_set_signal_handlers_enabled(enabled); },
        py::arg("enabled"),
        "Enable (1) or disable (0) chDB process-wide signal handler installation. "
        "Must be called BEFORE chdb_connect() or query() to take effect.");

    m.def(
        "reset_signal_handlers",
        []() { chdb_reset_signal_handlers(); },
        "Reset all signal handlers installed by chDB back to SIG_DFL.");

    auto destroy_import_cache = []()
    {
        if (CHDB::isForkedAfterEngineInit())
            return;
        CHDB::PythonUDFRegistry::instance().clear();
        CHDB::PythonUDAFRegistry::instance().clear();
        CHDB::PythonImporter::destroy();
    };
    m.add_object("_destroy_import_cache", py::capsule(destroy_import_cache));
}
