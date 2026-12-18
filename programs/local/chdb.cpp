#include <base/pathToString.h>
#include "chdb.h"
#include "chdb-internal.h"
#include "ChunkCollectorOutputFormat.h"
#include "ForkGuard.h"
#include "LocalServer.h"

#include <atomic>
#include <condition_variable>
#include <csignal>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <mutex>
#include <optional>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <EmbeddedSession.h>
#include <EmbeddedServer.h>
#include <LocalFilesystemRestriction.h>
#include <Interpreters/DatabaseCatalog.h>
#if USE_PYTHON
#    include <PythonTableCache.h>
#endif
#include <IO/SharedThreadPools.h>
/// chdb: `DB::LocalServer app` below needs the types LocalServer.h only declares (its unique_ptr members).
#include <Server/TCPServer.h>
#include <Common/AsynchronousMetrics.h>
#include <Common/config_version.h>
#include <Common/CurrentThread.h>
#include <Common/EventNotifier.h>
#include <Common/MemoryTracker.h>
#include <Common/quoteString.h>
#include <Common/SignalHandlers.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadStatus.h>

#if defined(USE_MUSL) && defined(__aarch64__)
void chdb_musl_compile_stub(int arg)
{
    jmp_buf buf1;
    sigjmp_buf buf2;

    setjmp(buf1);
    sigsetjmp(buf2, arg);
}
#endif

#if USE_JEMALLOC
#    include <Common/Jemalloc.h>
#    include <Common/memory.h>
#endif

/// Defined in CurrentMemoryTracker.cpp.
extern std::atomic<bool> g_memory_tracking_disabled;

#ifdef CHDB_STATIC_LIBRARY_BUILD
/// Force reference to ensure function registration object is linked
namespace DB
{
    extern void * ForceStaticRegistrationObjects();
}

[[maybe_unused]] void * force_link_function_references = DB::ForceStaticRegistrationObjects();
#endif

namespace CHDB
{

#if !USE_PYTHON && !defined(OS_WASM)
extern "C"
{
    extern chdb_state chdb_arrow_scan(chdb_connection, const char *, chdb_arrow_stream);
    extern chdb_result * chdb_insert_arrow_array(
        chdb_connection, const char *, chdb_arrow_schema, chdb_arrow_array, const chdb_arrow_insert_options *);
    extern chdb_result * chdb_insert_arrow_stream(
        chdb_connection, const char *, chdb_arrow_stream, const chdb_arrow_insert_options *);
    extern chdb_result * chdb_query_arrow(chdb_connection, const char *, chdb_arrow_stream, const chdb_arrow_options *);
    extern chdb_result * chdb_query_arrow_n(chdb_connection, const char *, size_t, chdb_arrow_stream, const chdb_arrow_options *);
    extern chdb_result * chdb_stream_query_arrow(chdb_connection, const char *, const chdb_arrow_options *);
    extern chdb_result * chdb_stream_query_arrow_n(chdb_connection, const char *, size_t, const chdb_arrow_options *);
    extern chdb_state chdb_stream_fetch_arrow(chdb_connection, chdb_result *, chdb_arrow_stream);
    extern chdb_result * chdb_create_scalar_function(chdb_connection, const char *, const chdb_scalar_function_options *);
    extern chdb_result * chdb_register_table(
        chdb_connection, const char *, const chdb_column_source * const *, size_t, uint64_t, void *, void (*)(void *));
    /// ADBC entrypoint (chdb-adbc.cpp). Anchor declaration with erased pointer
    /// types — C linkage, address-only use; real signature is in adbc/adbc.h.
    /// Return type matches AdbcStatusCode (uint8_t) without pulling in adbc.h.
    extern unsigned char chdb_adbc_init(int, void *, void *);
}

/// Force-link references: chdb-arrow.cpp.o, chdb-arrow-insert.cpp.o,
/// chdb-arrow-output.cpp.o, chdb-udf.cpp.o and chdb-columns.cpp.o each live in their own translation unit and have
/// no internal callers, so the linker would discard them under --gc-sections /
/// .a archive semantics when libchdb.so is linked from main.cpp's perspective.
/// Taking the address of one entry point from each .o keeps the whole .o alive.
[[maybe_unused]] void * force_link_arrow_functions[] = {
    reinterpret_cast<void*>(chdb_arrow_scan),
    reinterpret_cast<void*>(chdb_insert_arrow_array),
    reinterpret_cast<void*>(chdb_insert_arrow_stream),
    reinterpret_cast<void*>(chdb_query_arrow),
    reinterpret_cast<void*>(chdb_query_arrow_n),
    reinterpret_cast<void*>(chdb_stream_query_arrow),
    reinterpret_cast<void*>(chdb_stream_query_arrow_n),
    reinterpret_cast<void*>(chdb_stream_fetch_arrow),
    reinterpret_cast<void*>(chdb_create_scalar_function),
    reinterpret_cast<void*>(chdb_register_table),
    reinterpret_cast<void*>(chdb_adbc_init)
};
#endif

// used only in pyEntryClickHouseLocal
static std::mutex CHDB_MUTEX;

static local_result_v2 * convert2LocalResultV2(QueryResult * query_result)
{
    auto * local_result = new local_result_v2();
    auto * materialized_query_result = static_cast<MaterializedQueryResult *>(query_result);

    if (!materialized_query_result)
    {
        String error = "Query processing failed";
        local_result->error_message = new char[error.size() + 1];
        std::memcpy(local_result->error_message, error.c_str(), error.size() + 1);
    }
    else if (!materialized_query_result->getError().empty())
    {
        const String & error = materialized_query_result->getError();
        local_result->error_message = new char[error.size() + 1];
        std::memcpy(local_result->error_message, error.c_str(), error.size() + 1);
    }
    else if (!materialized_query_result->result_buffer)
    {
        local_result->rows_read = materialized_query_result->rows_read;
        local_result->bytes_read = materialized_query_result->bytes_read;
        local_result->elapsed = materialized_query_result->elapsed;
    }
    else
    {
        local_result->len = materialized_query_result->result_buffer->size();
        local_result->buf = materialized_query_result->result_buffer->data();
        local_result->_vec = materialized_query_result->result_buffer.release();
        local_result->rows_read = materialized_query_result->rows_read;
        local_result->bytes_read = materialized_query_result->bytes_read;
        local_result->elapsed = materialized_query_result->elapsed;
    }

    return local_result;
}

static local_result_v2 * createErrorLocalResultV2(const String & error)
{
    auto * local_result = new local_result_v2();
    local_result->error_message = new char[error.size() + 1];
    std::memcpy(local_result->error_message, error.c_str(), error.size() + 1);
    return local_result;
}

std::unique_ptr<MaterializedQueryResult> pyEntryClickHouseLocal(int argc, char ** argv)
{
    if (isForkedAfterEngineInit())
        throw std::runtime_error(forkedAfterEngineInitError());

    try
    {
        std::lock_guard<std::mutex> lock(CHDB_MUTEX);
        /// chdb_spec: Reserve exclusive process-global catalog/application state before
        /// constructing LocalServer. Constructing LocalServer while an EmbeddedServer
        /// connection is open trips poco_assert(_pInstance == 0) in debug builds and, in
        /// release builds, overwrites ContextData::global_context_instance and tears down
        /// the live EmbeddedServer's DatabaseCatalog during stack unwinding.
        DB::EmbeddedServer::LocalServerGuard local_server_guard;
        /// chdb_spec: every call boots a LocalServer, whose global context initializes the
        /// process-wide EventNotifier (Context::makeGlobalContext), and nothing shut it down, so
        /// from the second call in a process on, startup threw "EventNotifier is initialized
        /// twice". Shut it down once this call's server is gone, before releasing local_server_guard.
        SCOPE_EXIT({
            DB::EventNotifier::shutdown();
        });
        std::optional<DB::ThreadStatus> thread_status;
        if (!DB::CurrentThread::isInitialized())
            thread_status.emplace();
        DB::LocalServer app;
        app.init(argc, argv);

        /// Install crash-signal handlers so that chDB can produce useful stack traces
        /// on SIGSEGV/SIGILL/etc.  This is a no-op when the caller has opted out via
        /// chdb_set_signal_handlers_enabled(0), and it is safe to call on every query
        /// because addSignalHandler() is idempotent with respect to the OS handler.
#if !defined(OS_WINDOWS)
        HandledSignals::instance().setupCommonDeadlySignalHandlers();
#endif

        int ret = app.run();
        std::unique_ptr<MaterializedQueryResult> result;
        if (ret == 0)
        {
            result = std::make_unique<MaterializedQueryResult>(
                ResultBuffer(app.stealQueryOutputVector()), app.getElapsedTime(), app.getProcessedRows(), app.getProcessedBytes(), 0, 0);
        }
        else
        {
            const int code = app.server_exception ? app.server_exception->code()
                : (app.client_exception ? app.client_exception->code() : app.error_code);
            result = std::make_unique<MaterializedQueryResult>(app.getErrorMsg(), code);
        }

        return result;
    }
    catch (const DB::Exception & e)
    {
        return std::make_unique<MaterializedQueryResult>(DB::getExceptionMessage(e, false), e.code());
    }
    catch (const boost::program_options::error & e)
    {
        return std::make_unique<MaterializedQueryResult>(
            "Bad arguments: " + std::string(e.what()), DB::ErrorCodes::BAD_ARGUMENTS);
    }
    catch (...)
    {
        return std::make_unique<MaterializedQueryResult>(
            DB::getCurrentExceptionMessage(true), DB::getCurrentExceptionCode());
    }
}

const static std::string empty_string;
const std::string & chdb_result_error_string(chdb_result * result)
{
    if (!result)
        return empty_string;

    auto * query_result = reinterpret_cast<QueryResult *>(result);
    return query_result->getError();
}

const std::string & chdb_streaming_result_error_string(chdb_streaming_result * result)
{
    if (!result)
        return empty_string;

    auto * stream_query_result = reinterpret_cast<StreamQueryResult *>(result);
    return stream_query_result->getError();
}

struct ChdbConnectionState
{
    chdb_conn raw_conn{nullptr, false};
    chdb_conn ** owned_outer_cell = nullptr;
    std::unique_ptr<DB::EmbeddedSession> owned_client;
    std::shared_ptr<CHDB::InterruptController> interrupt_controller;
    std::condition_variable cv;
    size_t active_ops = 0;
    bool closing = false;
    bool closed = false;

    explicit ChdbConnectionState(std::unique_ptr<DB::EmbeddedSession> client_)
        : owned_client(std::move(client_))
        , interrupt_controller(owned_client ? owned_client->getInterruptController() : nullptr)
    {
        raw_conn.server = owned_client.get();
        raw_conn.connected = true;
    }
};

struct ChdbDatabaseState
{
    chdb_database_ raw_db{nullptr};
    DB::EmbeddedDatabasePtr owned_db;
    /// `chdb_open_options.read_only` of this handle: the connections made from it are read-only. Not a property of
    /// the mount, which every handle opened on the same path shares.
    bool read_only = false;
    bool closed = false;

    ChdbDatabaseState(DB::EmbeddedDatabasePtr db_, bool read_only_)
        : owned_db(std::move(db_))
        , read_only(read_only_)
    {
        raw_db.internal_data = owned_db.get();
    }
};

namespace
{
struct ConnectionRegistry
{
    std::mutex mutex;
    std::unordered_map<const chdb_conn *, std::shared_ptr<ChdbConnectionState>> by_conn;
    std::unordered_map<const void *, std::shared_ptr<ChdbConnectionState>> by_client;
    std::unordered_set<chdb_conn **> owned_cells;

    static ConnectionRegistry & instance()
    {
        static auto * reg = new ConnectionRegistry;
        return *reg;
    }
};

struct DatabaseRegistry
{
    std::mutex mutex;
    std::unordered_map<const chdb_database_ *, std::shared_ptr<ChdbDatabaseState>> by_handle;

    static DatabaseRegistry & instance()
    {
        static auto * reg = new DatabaseRegistry;
        return *reg;
    }
};

struct NormalizedOptionArgv
{
    std::vector<char *> ptrs;
};

NormalizedOptionArgv normalizeOptionArgv(int argc, const char * const * argv)
{
    NormalizedOptionArgv out;
    if (argc <= 0 || !argv)
        return out;

    static char kProgName[] = "chdb";
    const bool needs_prog_prefix = argv[0] && std::strncmp(argv[0], "--", 2) == 0;
    out.ptrs.reserve(static_cast<size_t>(argc) + (needs_prog_prefix ? 1 : 0));
    if (needs_prog_prefix)
        out.ptrs.push_back(kProgName);
    for (int i = 0; i < argc; ++i)
        out.ptrs.push_back(const_cast<char *>(argv[i]));
    return out;
}

thread_local std::vector<const ChdbConnectionState *> active_leases_on_thread;

bool isStateHeldOnCurrentThread(const ChdbConnectionState * state) noexcept
{
    for (const auto * s : active_leases_on_thread)
    {
        if (s == state)
            return true;
    }
    return false;
}
}

ChdbConnectionLease::ChdbConnectionLease(std::shared_ptr<ChdbConnectionState> state_, DB::EmbeddedSession * client_) noexcept
    : state(std::move(state_)), client(client_)
{
    if (state)
        active_leases_on_thread.push_back(state.get());
}

ChdbConnectionLease::~ChdbConnectionLease()
{
    if (!state)
        return;

    for (auto it = active_leases_on_thread.rbegin(); it != active_leases_on_thread.rend(); ++it)
    {
        if (*it == state.get())
        {
            active_leases_on_thread.erase(std::next(it).base());
            break;
        }
    }

    auto & reg = ConnectionRegistry::instance();
    bool notify = false;
    {
        std::lock_guard<std::mutex> lock(reg.mutex);
        if (--state->active_ops == 0 && state->closing)
            notify = true;
    }
    if (notify)
        state->cv.notify_all();
}

ChdbConnectionLease::ChdbConnectionLease(ChdbConnectionLease && other) noexcept
    : state(std::move(other.state)), client(std::exchange(other.client, nullptr))
{
}

ChdbConnectionLease & ChdbConnectionLease::operator=(ChdbConnectionLease && other) noexcept
{
    if (this != &other)
    {
        ChdbConnectionLease tmp(std::move(*this));
        state = std::move(other.state);
        client = std::exchange(other.client, nullptr);
    }
    return *this;
}

ChdbConnectionLease acquireConnectionLease(const chdb_conn * connection)
{
    if (!connection)
        return {};

    auto & reg = ConnectionRegistry::instance();
    std::lock_guard<std::mutex> lock(reg.mutex);
    auto it = reg.by_conn.find(connection);
    if (it == reg.by_conn.end())
        return {};

    const auto & state = it->second;
    if (state->closing || !state->raw_conn.connected || !state->owned_client)
        return {};

    ++state->active_ops;
    return ChdbConnectionLease(state, state->owned_client.get());
}

ChdbConnectionLease acquireConnectionLeaseByClient(const void * client_ptr)
{
    if (!client_ptr)
        return {};

    auto & reg = ConnectionRegistry::instance();
    std::lock_guard<std::mutex> lock(reg.mutex);
    auto it = reg.by_client.find(client_ptr);
    if (it == reg.by_client.end())
        return {};

    const auto & state = it->second;
    if (state->closing || !state->raw_conn.connected || !state->owned_client)
        return {};

    ++state->active_ops;
    return ChdbConnectionLease(state, state->owned_client.get());
}

chdb_database open_chdb_database_with_exception(const char * path, const chdb_open_options * opts)
{
    if (isForkedAfterEngineInit())
        throw std::runtime_error(forkedAfterEngineInitError());

    try
    {
        if (opts && opts->struct_size != 0 && opts->struct_size < sizeof(chdb_open_options))
            throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Invalid chdb_open_options struct_size");
        if (opts && opts->argc > 0 && !opts->argv)
            throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "chdb_open_options argv is NULL with positive argc");

        std::optional<DB::ThreadStatus> thread_status;
        if (!DB::CurrentThread::isInitialized())
            thread_status.emplace();

        auto norm = normalizeOptionArgv(opts ? opts->argc : 0, opts ? opts->argv : nullptr);
        if (!norm.ptrs.empty())
        {
            for (const auto & [key, _] : DB::EmbeddedServer::parseOptions(static_cast<int>(norm.ptrs.size()), norm.ptrs.data()))
            {
                if (key == CHDB::RESTRICT_LOCAL_FILESYSTEM_ACCESS_OPTION)
                    throw DB::Exception(
                        DB::ErrorCodes::BAD_ARGUMENTS,
                        "{} is a per-connection option; pass it in chdb_connect_options to chdb_connect_database(), or to chdb_connect()",
                        CHDB::RESTRICT_LOCAL_FILESYSTEM_ACCESS_OPTION);
            }
        }
        const bool read_only = opts && opts->read_only != 0;
        const std::string target_path = (path && path[0] != '\0') ? std::string(path) : std::string(":memory:");

        auto db = DB::EmbeddedServer::openDatabase(
            target_path,
            static_cast<int>(norm.ptrs.size()),
            norm.ptrs.empty() ? nullptr : norm.ptrs.data(),
            /*isolated_memory=*/true,
            /*default_read_only=*/read_only,
            /*explicit_path_arg=*/false,
            /*allow_readonly_os_dir=*/read_only);

        auto state = std::make_shared<ChdbDatabaseState>(std::move(db), read_only);
        {
            auto & reg = DatabaseRegistry::instance();
            std::lock_guard<std::mutex> lock(reg.mutex);
            reg.by_handle.emplace(&state->raw_db, state);
        }
        return &state->raw_db;
    }
    catch (const DB::Exception & e)
    {
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Failed to open database: {}", DB::getExceptionMessage(e, false));
    }
    catch (const Poco::Exception & e)
    {
        throw std::domain_error(std::string("Database open failed: ") + e.displayText());
    }
    catch (const std::exception & e)
    {
        throw std::domain_error(std::string("Database open failed: ") + e.what());
    }
    catch (...)
    {
        throw std::domain_error(DB::getCurrentExceptionMessage(true));
    }
}

namespace
{
chdb_connection createConnectionFromDatabaseImpl(
    chdb_database db,
    const chdb_connect_options * opts,
    bool allocate_outer_cell,
    chdb_connection ** out_cell)
{
    if (!db)
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Database handle is NULL");
    if (opts && opts->struct_size != 0 && opts->struct_size < sizeof(chdb_connect_options))
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Invalid chdb_connect_options struct_size");
    if (opts && opts->argc > 0 && !opts->argv)
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "chdb_connect_options argv is NULL with positive argc");

    DB::EmbeddedDatabasePtr db_ptr;
    bool db_read_only = false;
    {
        auto & reg = DatabaseRegistry::instance();
        std::lock_guard<std::mutex> lock(reg.mutex);
        auto it = reg.by_handle.find(db);
        if (it == reg.by_handle.end() || !it->second || it->second->closed || !it->second->owned_db)
            throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Database handle is invalid or closed");
        db_ptr = it->second->owned_db;
        db_read_only = it->second->read_only;
    }

    std::optional<DB::ThreadStatus> thread_status;
    if (!DB::CurrentThread::isInitialized())
        thread_status.emplace();

    auto norm = normalizeOptionArgv(opts ? opts->argc : 0, opts ? opts->argv : nullptr);
    const bool force_ro = db_read_only || (opts && opts->read_only != 0);

    auto client = DB::EmbeddedSession::create(
        std::move(db_ptr),
        static_cast<int>(norm.ptrs.size()),
        norm.ptrs.empty() ? nullptr : norm.ptrs.data(),
        force_ro);
    if (!client)
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Failed to create EmbeddedSession");

    auto state = std::make_shared<ChdbConnectionState>(std::move(client));
    std::unique_ptr<chdb_conn *> outer_cell;
    if (allocate_outer_cell)
    {
        outer_cell = std::make_unique<chdb_conn *>(&state->raw_conn);
        state->owned_outer_cell = outer_cell.get();
    }

    {
        auto & reg = ConnectionRegistry::instance();
        std::lock_guard<std::mutex> lock(reg.mutex);
        reg.by_conn.emplace(&state->raw_conn, state);
        reg.by_client.emplace(state->raw_conn.server, state);
        if (state->owned_outer_cell)
            reg.owned_cells.insert(state->owned_outer_cell);
    }

    if (out_cell)
        *out_cell = reinterpret_cast<chdb_connection *>(outer_cell.release());
    return reinterpret_cast<chdb_connection>(&state->raw_conn);
}
}

chdb_connection * connect_chdb_database_with_exception(chdb_database db, const chdb_connect_options * opts)
{
    if (isForkedAfterEngineInit())
        throw std::runtime_error(forkedAfterEngineInitError());

    try
    {
        chdb_connection * cell = nullptr;
        (void)createConnectionFromDatabaseImpl(db, opts, /*allocate_outer_cell=*/true, &cell);
        return cell;
    }
    catch (const DB::Exception & e)
    {
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Failed to create connection: {}", DB::getExceptionMessage(e, false));
    }
    catch (const Poco::Exception & e)
    {
        throw std::domain_error(std::string("Connection failed: ") + e.displayText());
    }
    catch (const std::exception & e)
    {
        throw std::domain_error(std::string("Connection failed: ") + e.what());
    }
    catch (...)
    {
        throw std::domain_error(DB::getCurrentExceptionMessage(true));
    }
}

chdb_connection * connect_chdb_with_exception(int argc, char ** argv)
{
    if (isForkedAfterEngineInit())
        throw std::runtime_error(forkedAfterEngineInitError());

    try
    {
        std::optional<DB::ThreadStatus> thread_status;
        if (!DB::CurrentThread::isInitialized())
            thread_status.emplace();
        auto database = DB::EmbeddedServer::openDatabaseFromArgs(argc, argv);
        auto client = DB::EmbeddedSession::create(std::move(database), argc, argv);
        if (!client)
        {
            throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Failed to create EmbeddedSession");
        }

        auto state = std::make_shared<ChdbConnectionState>(std::move(client));
        auto conn_ptr = std::make_unique<chdb_conn *>(&state->raw_conn);
        state->owned_outer_cell = conn_ptr.get();

        {
            auto & reg = ConnectionRegistry::instance();
            std::lock_guard<std::mutex> lock(reg.mutex);
            reg.by_conn.emplace(&state->raw_conn, state);
            reg.by_client.emplace(state->raw_conn.server, state);
            reg.owned_cells.insert(state->owned_outer_cell);
        }

        return reinterpret_cast<chdb_connection *>(conn_ptr.release());
    }
    catch (const DB::Exception & e)
    {
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Failed to create connection: {}", DB::getExceptionMessage(e, false));
    }
    catch (const Poco::Exception & e)
    {
        /// what() of a Poco exception is only its class name ("System exception"); the message is in displayText().
        throw std::domain_error(std::string("Connection failed: ") + e.displayText());
    }
    catch (const std::exception & e)
    {
        throw std::domain_error(std::string("Connection failed: ") + e.what());
    }
    catch (...)
    {
        throw std::domain_error(DB::getCurrentExceptionMessage(true));
    }
}

#if USE_PYTHON
void cachePythonTablesFromQuery(chdb_conn * conn, const std::string & query_str)
{
    if (isForkedAfterEngineInit())
        return;
    auto lease = acquireConnectionLease(conn);
    if (!lease)
        return;
    lease.getClient()->findQueryableObjFromPyCache(query_str);
}

void bindPythonTablesForQuery(chdb_conn * conn, const std::string & query_str, const void * explicit_tables_pyobj)
{
    auto lease = acquireConnectionLease(conn);
    if (!lease)
        return;
    lease.getClient()->bindPythonTablesForQuery(query_str, explicit_tables_pyobj);
}
#endif

} // namespace CHDB

using namespace CHDB;

local_result * query_stable(int argc, char ** argv)
{
    if (isForkedAfterEngineInit())
        return nullptr;

    /// pyEntryClickHouseLocal reports bad arguments and engine errors by throwing. No C++
    /// exception may leave a C API function: the host has its own C++ runtime, and an
    /// exception thrown by chDB's private one terminates the process when it reaches the
    /// host's frames. nullptr is this function's only error signal.
    try
    {
        auto query_result = pyEntryClickHouseLocal(argc, argv);
        if (!query_result->getError().empty() || query_result->result_buffer == nullptr)
            return nullptr;

        local_result * res = new local_result;
        res->len = query_result->result_buffer->size();
        res->buf = query_result->result_buffer->data();
        res->_vec = query_result->result_buffer.release();
        res->rows_read = query_result->rows_read;
        res->bytes_read = query_result->bytes_read;
        res->elapsed = query_result->elapsed;
        return res;
    }
    catch (...)
    {
        return nullptr;
    }
}

void free_result(local_result * result)
{
    if (!result)
    {
        return;
    }
    if (result->_vec)
    {
        std::vector<char> * vec = reinterpret_cast<std::vector<char> *>(result->_vec);
        delete vec;
        result->_vec = nullptr;
    }
    delete result;
}

local_result_v2 * query_stable_v2(int argc, char ** argv)
{
    if (isForkedAfterEngineInit())
        return createErrorLocalResultV2(forkedAfterEngineInitError());

    // pyEntryClickHouseLocal may throw some serious exceptions, although it's not likely
    // to happen in the context of clickhouse-local. we catch them here and return an error
    local_result_v2 * res = nullptr;
    try
    {
        auto query_result = pyEntryClickHouseLocal(argc, argv);
        return convert2LocalResultV2(query_result.get());
    }
    catch (const std::exception & e)
    {
        res = new local_result_v2();
        res->error_message = new char[strlen(e.what()) + 1];
        std::strcpy(res->error_message, e.what());
    }
    catch (...)
    {
        res = new local_result_v2();
        const char * unknown_exception_msg = "Unknown exception";
        size_t len = std::strlen(unknown_exception_msg) + 1;
        res->error_message = new char[len];
        std::strcpy(res->error_message, unknown_exception_msg);
    }

    return res;
}

void free_result_v2(local_result_v2 * result)
{
    if (!result)
        return;

    delete reinterpret_cast<std::vector<char> *>(result->_vec);
    delete[] result->error_message;
    delete result;
}

chdb_conn ** connect_chdb(int argc, char ** argv)
{
    auto * connection = chdb_connect(argc, argv);
    if (!connection)
    {
        return nullptr;
    }
    return reinterpret_cast<chdb_conn **>(connection);
}

void close_conn(chdb_conn ** conn)
{
    if (!conn || !*conn)
        return;

    if (isForkedAfterEngineInit())
    {
        (*conn)->connected = false;
        (*conn)->server = nullptr;
        *conn = nullptr;
        return;
    }

    std::shared_ptr<ChdbConnectionState> state_to_close;
    std::unique_ptr<DB::EmbeddedSession> client_to_destroy;
    bool delete_outer_cell = false;
    {
        auto & reg = ConnectionRegistry::instance();
        std::unique_lock<std::mutex> lock(reg.mutex);
        auto it = reg.by_conn.find(*conn);
        if (it == reg.by_conn.end())
        {
            delete_outer_cell = reg.owned_cells.erase(conn) > 0;
            lock.unlock();
            *conn = nullptr;
            if (delete_outer_cell)
                delete conn;
            return;
        }

        state_to_close = it->second;
        /// Refuse self-deadlock if a callback on this thread/query attempts to close its own connection.
        if (isStateHeldOnCurrentThread(state_to_close.get())
            || (state_to_close->owned_client && state_to_close->owned_client->isActiveOnCurrentThreadOrQuery()))
        {
            return;
        }

        if (state_to_close->closing)
        {
            state_to_close->cv.wait(lock, [&] { return state_to_close->closed; });
            return;
        }

        state_to_close->closing = true;
        state_to_close->raw_conn.connected = false;
        if (state_to_close->active_ops > 0)
        {
            auto ctrl = state_to_close->interrupt_controller;
            if (ctrl)
            {
                lock.unlock();
                ctrl->interruptAll();
                lock.lock();
            }
            state_to_close->cv.wait(lock, [&] { return state_to_close->active_ops == 0; });
        }

        delete_outer_cell = (state_to_close->owned_outer_cell == conn);
        if (state_to_close->owned_outer_cell)
        {
            reg.owned_cells.erase(state_to_close->owned_outer_cell);
            state_to_close->owned_outer_cell = nullptr;
        }
        reg.by_client.erase(state_to_close->raw_conn.server);
        reg.by_conn.erase(it);
        state_to_close->raw_conn.server = nullptr;
        client_to_destroy = std::move(state_to_close->owned_client);
    }

    try
    {
        client_to_destroy.reset();
    }
    catch (...)
    {
        DB::tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    {
        auto & reg = ConnectionRegistry::instance();
        std::lock_guard<std::mutex> lock(reg.mutex);
        state_to_close->closed = true;
    }
    state_to_close->cv.notify_all();

    *conn = nullptr;
    if (delete_outer_cell)
        delete conn;
}

struct local_result_v2 * query_conn(chdb_conn * conn, const char * query, const char * format)
{
    return query_conn_n(conn, query, query ? std::strlen(query) : 0, format, format ? std::strlen(format) : 0);
}

struct local_result_v2 * query_conn_n(struct chdb_conn * conn, const char * query, size_t query_len, const char * format, size_t format_len)
{
    if (isForkedAfterEngineInit())
        return createErrorLocalResultV2(forkedAfterEngineInitError());

    auto lease = acquireConnectionLease(conn);
    if (!lease)
        return createErrorLocalResultV2("Invalid or closed connection");

    try
    {
        auto * client = lease.getClient();
        auto query_result = client->executeMaterializedQuery(query, query_len, format, format_len);
        return convert2LocalResultV2(query_result.get());
    }
    catch (const std::exception & e)
    {
        return createErrorLocalResultV2(std::string("Error: ") + e.what());
    }
    catch (...)
    {
        return createErrorLocalResultV2(DB::getCurrentExceptionMessage(true));
    }
}

chdb_streaming_result * query_conn_streaming(chdb_conn * conn, const char * query, const char * format)
{
    return query_conn_streaming_n(conn, query, query ? std::strlen(query) : 0, format, format ? std::strlen(format) : 0);
}

chdb_streaming_result *
query_conn_streaming_n(struct chdb_conn * conn, const char * query, size_t query_len, const char * format, size_t format_len)
{
    if (isForkedAfterEngineInit())
    {
        auto * result = new StreamQueryResult(forkedAfterEngineInitError());
        return reinterpret_cast<chdb_streaming_result *>(result);
    }

    auto lease = acquireConnectionLease(conn);
    if (!lease)
    {
        auto * result = new StreamQueryResult("Invalid or closed connection");
        return reinterpret_cast<chdb_streaming_result *>(result);
    }

    try
    {
        auto * client = lease.getClient();
        auto query_result = client->executeStreamingInit(query, query_len, format, format_len);

        if (!query_result)
        {
            auto * result = new StreamQueryResult("Query processing failed");
            return reinterpret_cast<chdb_streaming_result *>(result);
        }

        return reinterpret_cast<chdb_streaming_result *>(query_result.release());
    }
    catch (const std::exception & e)
    {
        auto * result = new StreamQueryResult(std::string("Error: ") + e.what());
        return reinterpret_cast<chdb_streaming_result *>(result);
    }
    catch (...)
    {
        auto * result = new StreamQueryResult(DB::getCurrentExceptionMessage(true));
        return reinterpret_cast<chdb_streaming_result *>(result);
    }
}

const char * chdb_streaming_result_error(chdb_streaming_result * result)
{
    if (!result)
        return nullptr;

    auto * stream_query_result = reinterpret_cast<StreamQueryResult *>(result);

    const auto & error_message = stream_query_result->getError();
    if (!error_message.empty())
        return error_message.c_str();

    return nullptr;
}

local_result_v2 * chdb_streaming_fetch_result(chdb_conn * conn, chdb_streaming_result * result)
{
    if (isForkedAfterEngineInit())
        return createErrorLocalResultV2(forkedAfterEngineInitError());

    auto lease = acquireConnectionLease(conn);
    if (!lease)
        return createErrorLocalResultV2("Invalid or closed connection");

    if (!result)
        return createErrorLocalResultV2("Invalid streaming result");

    try
    {
        /// Same idempotent-EOF contract as chdb_stream_fetch_result: a
        /// naturally-finished stream keeps answering with empty non-error
        /// results instead of "No active streaming query".
        auto * handle = reinterpret_cast<QueryResult *>(result);
        if (handle->stream_exhausted.load(std::memory_order_acquire))
        {
            MaterializedQueryResult empty(nullptr, 0.0, 0, 0, 0, 0);
            return convert2LocalResultV2(&empty);
        }

        auto * client = lease.getClient();
        auto * stream_result = reinterpret_cast<StreamQueryResult *>(result);
        if (!stream_result->stream_state)
            return createErrorLocalResultV2("No active streaming query");
        auto query_result = client->executeStreamingIterate(stream_result, false);
        if (!query_result)
            return createErrorLocalResultV2("Failed to fetch streaming results");

        if (query_result->getError().empty() && query_result->isEmpty())
            handle->stream_exhausted.store(true, std::memory_order_release);

        auto * local_result = convert2LocalResultV2(query_result.release());
        return local_result;
    }
    catch (const std::exception & e)
    {
        return createErrorLocalResultV2(std::string("Error fetching streaming results: ") + e.what());
    }
    catch (...)
    {
        return createErrorLocalResultV2(std::string("Unknown error fetching streaming results: ") + DB::getCurrentExceptionMessage(true));
    }
}

void chdb_streaming_cancel_query(chdb_conn * conn, chdb_streaming_result * result)
{
    if (isForkedAfterEngineInit())
        return;

    auto lease = acquireConnectionLease(conn);
    if (!lease)
        return;

    if (!result)
        return;

    /// Same reason as chdb_stream_cancel_query below: a naturally-finished stream
    /// has nothing to cancel, and its state is already retired.
    auto * handle = reinterpret_cast<QueryResult *>(result);
    if (handle->stream_exhausted.load(std::memory_order_acquire))
        return;

    try
    {
        lease.getClient()->cancelStreamingQuery(result);
    }
    catch (...)
    {
        DB::tryLogCurrentException(__PRETTY_FUNCTION__);
    }
    /// Note: The result object should be freed by chdb_destroy_result(), not here
}

void chdb_destroy_result(chdb_streaming_result * result)
{
    if (!result)
        return;

    auto * stream_query_result = reinterpret_cast<StreamQueryResult *>(result);
    /// A stream that ran in the parent holds engine state its destructor would cancel.
    if (isForkedAfterEngineInit() && (stream_query_result->private_data || stream_query_result->stream_state))
        return;

    delete stream_query_result;
}

/// ============== New API Implementation ==============

chdb_state chdb_open(const char * path, const chdb_open_options * opts, chdb_database * out_db)
{
    if (!out_db)
        return CHDBError;
    *out_db = nullptr;
    if (isForkedAfterEngineInit())
        return CHDBError;

    try
    {
        *out_db = open_chdb_database_with_exception(path, opts);
        return *out_db ? CHDBSuccess : CHDBError;
    }
    catch (const DB::Exception & e)
    {
        LOG_ERROR(&Poco::Logger::get("EmbeddedServer"), "chdb_open failed with DB::Exception: {}", DB::getExceptionMessage(e, false));
        return CHDBError;
    }
    catch (const boost::program_options::error & e)
    {
        LOG_ERROR(&Poco::Logger::get("EmbeddedServer"), "chdb_open failed with bad arguments: {}", e.what());
        return CHDBError;
    }
    catch (const Poco::Exception & e)
    {
        LOG_ERROR(&Poco::Logger::get("EmbeddedServer"), "chdb_open failed with Poco::Exception: {}", e.displayText());
        return CHDBError;
    }
    catch (...)
    {
        LOG_ERROR(&Poco::Logger::get("EmbeddedServer"), "chdb_open failed with unknown exception: {}", DB::getCurrentExceptionMessage(true));
        return CHDBError;
    }
}

void chdb_close_database(chdb_database * db)
{
    if (!db || !*db)
        return;

    /// The parent's engine is not usable after fork(): drop the handle without unmounting, as close_conn does.
    if (isForkedAfterEngineInit())
    {
        *db = nullptr;
        return;
    }

    DB::EmbeddedDatabasePtr db_to_destroy;
    {
        auto & reg = DatabaseRegistry::instance();
        std::lock_guard<std::mutex> lock(reg.mutex);
        auto it = reg.by_handle.find(*db);
        if (it != reg.by_handle.end())
        {
            if (it->second)
            {
                it->second->closed = true;
                it->second->raw_db.internal_data = nullptr;
                db_to_destroy = std::move(it->second->owned_db);
            }
            reg.by_handle.erase(it);
        }
    }

    *db = nullptr;

    try
    {
        db_to_destroy.reset();
    }
    catch (...)
    {
        DB::tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

chdb_state chdb_connect_database(chdb_database db, const chdb_connect_options * opts, chdb_connection * out_conn)
{
    if (!out_conn)
        return CHDBError;
    *out_conn = nullptr;
    if (isForkedAfterEngineInit())
        return CHDBError;

    try
    {
        *out_conn = createConnectionFromDatabaseImpl(db, opts, /*allocate_outer_cell=*/false, /*out_cell=*/nullptr);
        return *out_conn ? CHDBSuccess : CHDBError;
    }
    catch (const DB::Exception & e)
    {
        LOG_ERROR(&Poco::Logger::get("EmbeddedServer"), "chdb_connect_database failed with DB::Exception: {}", DB::getExceptionMessage(e, false));
        return CHDBError;
    }
    catch (const boost::program_options::error & e)
    {
        LOG_ERROR(&Poco::Logger::get("EmbeddedServer"), "chdb_connect_database failed with bad arguments: {}", e.what());
        return CHDBError;
    }
    catch (const Poco::Exception & e)
    {
        LOG_ERROR(&Poco::Logger::get("EmbeddedServer"), "chdb_connect_database failed with Poco::Exception: {}", e.displayText());
        return CHDBError;
    }
    catch (...)
    {
        LOG_ERROR(&Poco::Logger::get("EmbeddedServer"), "chdb_connect_database failed with unknown exception: {}", DB::getCurrentExceptionMessage(true));
        return CHDBError;
    }
}

chdb_connection * chdb_connect(int argc, char ** argv)
{
    if (isForkedAfterEngineInit())
        return nullptr;

    try
    {
        return connect_chdb_with_exception(argc, argv);
    }
    catch (const DB::Exception & e)
    {
        LOG_ERROR(&Poco::Logger::get("EmbeddedServer"), "Connection failed with DB::Exception: {}", DB::getExceptionMessage(e, false));
        return nullptr;
    }
    catch (const boost::program_options::error & e)
    {
        LOG_ERROR(&Poco::Logger::get("EmbeddedServer"), "Connection failed with bad arguments: {}", e.what());
        return nullptr;
    }
    catch (const Poco::Exception & e)
    {
        LOG_ERROR(&Poco::Logger::get("EmbeddedServer"), "Connection failed with Poco::Exception: {}", e.displayText());
        return nullptr;
    }
    catch (...)
    {
        LOG_ERROR(
            &Poco::Logger::get("EmbeddedServer"), "Connection failed with unknown exception: {}", DB::getCurrentExceptionMessage(true));
        return nullptr;
    }
}

void chdb_close_conn(chdb_connection * conn)
{
    if (!conn || !*conn)
        return;

    auto * connection = reinterpret_cast<chdb_conn **>(conn);

    close_conn(connection);
}

void chdb_interrupt(chdb_connection conn)
{
    if (isForkedAfterEngineInit() || !conn)
        return;

    std::shared_ptr<CHDB::InterruptController> controller;
    {
        auto & reg = ConnectionRegistry::instance();
        std::lock_guard<std::mutex> lock(reg.mutex);
        auto it = reg.by_conn.find(reinterpret_cast<const chdb_conn *>(conn));
        if (it != reg.by_conn.end() && it->second)
            controller = it->second->interrupt_controller;
    }

    if (controller)
        controller->interruptAll();
}

chdb_result * chdb_query(chdb_connection conn, const char * query, const char * format)
{
    return chdb_query_n(conn, query, query ? std::strlen(query) : 0, format, format ? std::strlen(format) : 0);
}

chdb_result * chdb_query_n(chdb_connection conn, const char * query, size_t query_len, const char * format, size_t format_len)
{
    if (isForkedAfterEngineInit())
    {
        auto * result = new MaterializedQueryResult(forkedAfterEngineInitError());
        return reinterpret_cast<chdb_result *>(result);
    }

    if (!conn)
    {
        auto * result = new MaterializedQueryResult("Unexpected null connection");
        return reinterpret_cast<chdb_result *>(result);
    }

    auto lease = acquireConnectionLease(conn);
    if (!lease)
    {
        auto * result = new MaterializedQueryResult("Invalid or closed connection");
        return reinterpret_cast<chdb_result *>(result);
    }

    try
    {
        auto * client = lease.getClient();
        auto query_result = client->executeMaterializedQuery(query, query_len, format, format_len);

        return reinterpret_cast<chdb_result *>(query_result.release());
    }
    catch (const std::exception & e)
    {
        auto * result = new MaterializedQueryResult(std::string("Error: ") + e.what());
        return reinterpret_cast<chdb_result *>(result);
    }
    catch (...)
    {
        auto * result = new MaterializedQueryResult(DB::getCurrentExceptionMessage(true));
        return reinterpret_cast<chdb_result *>(result);
    }
}

chdb_result * chdb_query_cmdline(int argc, char ** argv)
{
    if (isForkedAfterEngineInit())
    {
        auto * result = new MaterializedQueryResult(forkedAfterEngineInitError());
        return reinterpret_cast<chdb_result *>(result);
    }

    MaterializedQueryResult * result = nullptr;
    try
    {
        auto query_result = pyEntryClickHouseLocal(argc, argv);

        return reinterpret_cast<chdb_result *>(query_result.release());
    }
    catch (const std::exception & e)
    {
        result = new MaterializedQueryResult(e.what());
    }
    catch (...)
    {
        result = new MaterializedQueryResult("Unknown exception");
    }

    return reinterpret_cast<chdb_result *>(result);
}

chdb_result * chdb_stream_query(chdb_connection conn, const char * query, const char * format)
{
    return chdb_stream_query_n(conn, query, query ? std::strlen(query) : 0, format, format ? std::strlen(format) : 0);
}

chdb_result * chdb_stream_query_n(chdb_connection conn, const char * query, size_t query_len, const char * format, size_t format_len)
{
    if (isForkedAfterEngineInit())
    {
        auto * result = new StreamQueryResult(forkedAfterEngineInitError());
        return reinterpret_cast<chdb_result *>(result);
    }

    if (!conn)
    {
        auto * result = new StreamQueryResult("Unexpected null connection");
        return reinterpret_cast<chdb_result *>(result);
    }

    auto lease = acquireConnectionLease(conn);
    if (!lease)
    {
        auto * result = new StreamQueryResult("Invalid or closed connection");
        return reinterpret_cast<chdb_result *>(result);
    }

    try
    {
        auto * client = lease.getClient();
        auto query_result = client->executeStreamingInit(query, query_len, format, format_len);

        if (!query_result)
        {
            auto * result = new StreamQueryResult("Query processing failed");
            return reinterpret_cast<chdb_result *>(result);
        }

        return reinterpret_cast<chdb_result *>(query_result.release());
    }
    catch (const std::exception & e)
    {
        auto * result = new StreamQueryResult(std::string("Error: ") + e.what());
        return reinterpret_cast<chdb_result *>(result);
    }
    catch (...)
    {
        auto * result = new StreamQueryResult(DB::getCurrentExceptionMessage(true));
        return reinterpret_cast<chdb_result *>(result);
    }
}

namespace CHDB
{

/// See chdb-internal.h — shared by every *_with_params C entry point.
DB::NameToNameMap buildParameterMap(
    const char * const * param_names,
    const size_t * param_name_lens,
    const char * const * param_values,
    const size_t * param_value_lens,
    size_t param_count)
{
    DB::NameToNameMap params;
    if (param_count == 0)
        return params;

    if (!param_names || !param_values)
        throw std::invalid_argument("chdb_query_with_params: param_names/param_values must be non-null when param_count > 0");

    params.reserve(param_count);
    for (size_t i = 0; i < param_count; ++i)
    {
        const char * name = param_names[i];
        const char * value = param_values[i];
        if (!name || !value)
            throw std::invalid_argument("chdb_query_with_params: parameter name/value pointers must be non-null");

        const size_t name_len = param_name_lens ? param_name_lens[i] : std::strlen(name);
        const size_t value_len = param_value_lens ? param_value_lens[i] : std::strlen(value);

        params.insert_or_assign(std::string(name, name_len), std::string(value, value_len));
    }
    return params;
}

CApiQueryParameterGuard::CApiQueryParameterGuard(DB::EmbeddedSession * client, const DB::NameToNameMap & params)
{
    if (client && !params.empty())
    {
        std::tie(previous_client, previous_params) = DB::EmbeddedSession::setCallQueryParameters({client, &params});
        applied = true;
    }
}

CApiQueryParameterGuard::~CApiQueryParameterGuard()
{
    if (applied)
        DB::EmbeddedSession::setCallQueryParameters({previous_client, previous_params});
}

} // namespace CHDB

chdb_result * chdb_query_with_params(
    chdb_connection conn,
    const char * query,
    const char * format,
    const char * const * param_names,
    const char * const * param_values,
    size_t param_count)
{
    return chdb_query_with_params_n(
        conn,
        query,
        query ? std::strlen(query) : 0,
        format,
        format ? std::strlen(format) : 0,
        param_names,
        /*param_name_lens=*/nullptr,
        param_values,
        /*param_value_lens=*/nullptr,
        param_count);
}

chdb_result * chdb_query_with_params_n(
    chdb_connection conn,
    const char * query,
    size_t query_len,
    const char * format,
    size_t format_len,
    const char * const * param_names,
    const size_t * param_name_lens,
    const char * const * param_values,
    const size_t * param_value_lens,
    size_t param_count)
{
    if (isForkedAfterEngineInit())
    {
        auto * result = new MaterializedQueryResult(forkedAfterEngineInitError());
        return reinterpret_cast<chdb_result *>(result);
    }

    if (!conn)
    {
        auto * result = new MaterializedQueryResult("Unexpected null connection");
        return reinterpret_cast<chdb_result *>(result);
    }

    auto lease = acquireConnectionLease(conn);
    if (!lease)
    {
        auto * result = new MaterializedQueryResult("Invalid or closed connection");
        return reinterpret_cast<chdb_result *>(result);
    }

    try
    {
        auto * client = lease.getClient();
        const auto params = CHDB::buildParameterMap(param_names, param_name_lens, param_values, param_value_lens, param_count);
        CHDB::CApiQueryParameterGuard guard(client, params);

        auto query_result = client->executeMaterializedQuery(query, query_len, format, format_len);
        return reinterpret_cast<chdb_result *>(query_result.release());
    }
    catch (const std::exception & e)
    {
        auto * result = new MaterializedQueryResult(std::string("Error: ") + e.what());
        return reinterpret_cast<chdb_result *>(result);
    }
    catch (...)
    {
        auto * result = new MaterializedQueryResult(DB::getCurrentExceptionMessage(true));
        return reinterpret_cast<chdb_result *>(result);
    }
}

chdb_result * chdb_stream_query_with_params(
    chdb_connection conn,
    const char * query,
    const char * format,
    const char * const * param_names,
    const char * const * param_values,
    size_t param_count)
{
    return chdb_stream_query_with_params_n(
        conn,
        query,
        query ? std::strlen(query) : 0,
        format,
        format ? std::strlen(format) : 0,
        param_names,
        /*param_name_lens=*/nullptr,
        param_values,
        /*param_value_lens=*/nullptr,
        param_count);
}

chdb_result * chdb_stream_query_with_params_n(
    chdb_connection conn,
    const char * query,
    size_t query_len,
    const char * format,
    size_t format_len,
    const char * const * param_names,
    const size_t * param_name_lens,
    const char * const * param_values,
    const size_t * param_value_lens,
    size_t param_count)
{
    if (isForkedAfterEngineInit())
    {
        auto * result = new StreamQueryResult(forkedAfterEngineInitError());
        return reinterpret_cast<chdb_result *>(result);
    }

    if (!conn)
    {
        auto * result = new StreamQueryResult("Unexpected null connection");
        return reinterpret_cast<chdb_result *>(result);
    }

    auto lease = acquireConnectionLease(conn);
    if (!lease)
    {
        auto * result = new StreamQueryResult("Invalid or closed connection");
        return reinterpret_cast<chdb_result *>(result);
    }

    try
    {
        auto * client = lease.getClient();
        const auto params = CHDB::buildParameterMap(param_names, param_name_lens, param_values, param_value_lens, param_count);
        CHDB::CApiQueryParameterGuard guard(client, params);

        auto query_result = client->executeStreamingInit(query, query_len, format, format_len);
        if (!query_result)
        {
            auto * result = new StreamQueryResult("Query processing failed");
            return reinterpret_cast<chdb_result *>(result);
        }

        return reinterpret_cast<chdb_result *>(query_result.release());
    }
    catch (const std::exception & e)
    {
        auto * result = new StreamQueryResult(std::string("Error: ") + e.what());
        return reinterpret_cast<chdb_result *>(result);
    }
    catch (...)
    {
        auto * result = new StreamQueryResult(DB::getCurrentExceptionMessage(true));
        return reinterpret_cast<chdb_result *>(result);
    }
}

chdb_result * chdb_stream_fetch_result(chdb_connection conn, chdb_result * result)
{
    if (isForkedAfterEngineInit())
    {
        auto * query_result = new MaterializedQueryResult(forkedAfterEngineInitError());
        return reinterpret_cast<chdb_result *>(query_result);
    }

    if (!conn)
    {
        auto * query_result = new MaterializedQueryResult("Unexpected null connection");
        return reinterpret_cast<chdb_result *>(query_result);
    }

    if (!result)
    {
        auto * query_result = new MaterializedQueryResult("Unexpected null result");
        return reinterpret_cast<chdb_result *>(query_result);
    }

    auto lease = acquireConnectionLease(conn);
    if (!lease)
    {
        auto * query_result = new MaterializedQueryResult("Invalid or closed connection");
        return reinterpret_cast<chdb_result *>(query_result);
    }

    try
    {
        /// A naturally-finished stream answers further fetches with fresh
        /// empty results — idempotent EOF, like read(2) — instead of the
        /// "No active streaming query" error a stale handle hits below.
        /// Only natural end-of-stream sets the flag: fetch after cancel or
        /// after a mid-stream error still reports an error.
        auto * handle = reinterpret_cast<QueryResult *>(result);
        if (handle->stream_exhausted.load(std::memory_order_acquire))
            return reinterpret_cast<chdb_result *>(new MaterializedQueryResult(nullptr, 0.0, 0, 0, 0, 0));

        auto * client = lease.getClient();
        auto * stream_result = reinterpret_cast<StreamQueryResult *>(result);
        if (!stream_result->stream_state)
            return reinterpret_cast<chdb_result *>(
                new MaterializedQueryResult("No active streaming query", DB::ErrorCodes::BAD_ARGUMENTS));
        auto query_result = client->executeStreamingIterate(stream_result, false);
        if (!query_result)
            return reinterpret_cast<chdb_result *>(new MaterializedQueryResult("Failed to fetch streaming results"));

        if (query_result->getError().empty() && query_result->isEmpty())
            handle->stream_exhausted.store(true, std::memory_order_release);

        return reinterpret_cast<chdb_result *>(query_result.release());
    }
    catch (const std::exception & e)
    {
        auto * query_result = new MaterializedQueryResult(std::string("Error: ") + e.what());
        return reinterpret_cast<chdb_result *>(query_result);
    }
    catch (...)
    {
        auto * query_result = new MaterializedQueryResult(DB::getCurrentExceptionMessage(true));
        return reinterpret_cast<chdb_result *>(query_result);
    }
}

void chdb_stream_cancel_query(chdb_connection conn, chdb_result * result)
{
    if (isForkedAfterEngineInit() || !result || !conn)
        return;

    auto lease = acquireConnectionLease(conn);
    if (!lease)
        return;

    /// A naturally-finished stream has nothing left to cancel, and the state the
    /// cancel path walks has already been retired. This is the flag
    /// chdb_stream_fetch_result checks to make a post-EOF fetch idempotent, honoured
    /// here for the same reason: draining a stream and then closing it is the
    /// ordinary shape of a caller's cleanup, and it should not depend on whether
    /// the last chunk was empty.
    auto * handle = reinterpret_cast<QueryResult *>(result);
    if (handle->stream_exhausted.load(std::memory_order_acquire))
        return;

    try
    {
        auto * stream_result = reinterpret_cast<StreamQueryResult *>(result);
        lease.getClient()->cancelStreamingQuery(stream_result);
    }
    catch (...)
    {
        DB::tryLogCurrentException(__PRETTY_FUNCTION__);
    }
    /// Note: The result object should be freed by chdb_destroy_query_result(), not here
}

void chdb_destroy_query_result(chdb_result * result)
{
    if (!result)
        return;

    auto * query_result = reinterpret_cast<QueryResult *>(result);
    if (isForkedAfterEngineInit())
    {
        if (query_result->getType() == QueryResultType::RESULT_TYPE_MATERIALIZED)
        {
            delete query_result;
            return;
        }
        if (query_result->getType() == QueryResultType::RESULT_TYPE_STREAMING
            && !static_cast<StreamQueryResult *>(query_result)->private_data
            && !static_cast<StreamQueryResult *>(query_result)->stream_state)
        {
            delete query_result;
            return;
        }
        return;
    }

    delete query_result;
}

chdb_insert_stream chdb_stream_insert(chdb_connection conn, const char * query, const char * format)
{
    return chdb_stream_insert_n(conn, query, query ? std::strlen(query) : 0, format, format ? std::strlen(format) : 0);
}

chdb_insert_stream chdb_stream_insert_n(
    chdb_connection conn, const char * query, size_t query_len, const char * format, size_t format_len)
{
    if (isForkedAfterEngineInit())
        return reinterpret_cast<chdb_insert_stream>(new InsertStreamResult(forkedAfterEngineInitError()));

    if (!conn)
        return reinterpret_cast<chdb_insert_stream>(new InsertStreamResult("Unexpected null connection"));

    auto lease = acquireConnectionLease(conn);
    if (!lease)
        return reinterpret_cast<chdb_insert_stream>(new InsertStreamResult("Invalid or closed connection"));

    try
    {
        auto * client = lease.getClient();
        auto query_result = client->executeInsertStreamingInit(query, query_len, format, format_len);
        if (!query_result)
            return reinterpret_cast<chdb_insert_stream>(new InsertStreamResult("Insert stream initialization failed"));
        return reinterpret_cast<chdb_insert_stream>(query_result.release());
    }
    catch (const std::exception & e)
    {
        return reinterpret_cast<chdb_insert_stream>(new InsertStreamResult(std::string("Error: ") + e.what()));
    }
    catch (...)
    {
        return reinterpret_cast<chdb_insert_stream>(new InsertStreamResult(DB::getCurrentExceptionMessage(true)));
    }
}

chdb_insert_stream chdb_stream_insert_with_params(
    chdb_connection conn,
    const char * query,
    const char * format,
    const char * const * param_names,
    const char * const * param_values,
    size_t param_count)
{
    return chdb_stream_insert_with_params_n(
        conn,
        query,
        query ? std::strlen(query) : 0,
        format,
        format ? std::strlen(format) : 0,
        param_names,
        /*param_name_lens=*/nullptr,
        param_values,
        /*param_value_lens=*/nullptr,
        param_count);
}

chdb_insert_stream chdb_stream_insert_with_params_n(
    chdb_connection conn,
    const char * query,
    size_t query_len,
    const char * format,
    size_t format_len,
    const char * const * param_names,
    const size_t * param_name_lens,
    const char * const * param_values,
    const size_t * param_value_lens,
    size_t param_count)
{
    if (isForkedAfterEngineInit())
        return reinterpret_cast<chdb_insert_stream>(new InsertStreamResult(forkedAfterEngineInitError()));

    if (!conn)
        return reinterpret_cast<chdb_insert_stream>(new InsertStreamResult("Unexpected null connection"));

    auto lease = acquireConnectionLease(conn);
    if (!lease)
        return reinterpret_cast<chdb_insert_stream>(new InsertStreamResult("Invalid or closed connection"));

    try
    {
        auto * client = lease.getClient();
        const auto params = buildParameterMap(param_names, param_name_lens, param_values, param_value_lens, param_count);
        /// The guard only needs to span init: executeInsertStreamingInit's
        /// handshake waits for the worker thread's sendQuery (which passes the
        /// client's query_parameters through), and the engine substitutes
        /// parameter values at query start.
        CApiQueryParameterGuard guard(client, params);
        auto query_result = client->executeInsertStreamingInit(query, query_len, format, format_len);
        if (!query_result)
            return reinterpret_cast<chdb_insert_stream>(new InsertStreamResult("Insert stream initialization failed"));
        return reinterpret_cast<chdb_insert_stream>(query_result.release());
    }
    catch (const std::exception & e)
    {
        return reinterpret_cast<chdb_insert_stream>(new InsertStreamResult(std::string("Error: ") + e.what()));
    }
    catch (...)
    {
        return reinterpret_cast<chdb_insert_stream>(new InsertStreamResult(DB::getCurrentExceptionMessage(true)));
    }
}

/// True when the stream has already been finalized by done()/cancel() or by
/// the owning connection's teardown. Once set, the handle must not touch its
/// owner pointer (the client may be gone if the connection was closed with
/// the stream still open) — every entry point below checks this first.
static bool insert_stream_finalized(InsertStreamResult * res)
{
    if (!res->context)
        return false;
    auto ctx = std::static_pointer_cast<CHDB::InsertStreamContext>(res->context);
    return ctx->finalized.load(std::memory_order_acquire);
}

chdb_state chdb_stream_append(chdb_insert_stream stream, const void * data, size_t len)
{
    if (isForkedAfterEngineInit())
    {
        if (stream)
            reinterpret_cast<InsertStreamResult *>(stream)->setError(forkedAfterEngineInitError());
        return CHDBError;
    }

    if (!stream)
        return CHDBError;

    auto * res = reinterpret_cast<InsertStreamResult *>(stream);
    if (insert_stream_finalized(res))
        return CHDBError;
    auto lease = acquireConnectionLeaseByClient(res->owner);
    if (!lease)
        return CHDBError;

    try
    {
        const bool ok = lease.getClient()->executeInsertStreamingAppend(res, static_cast<const char *>(data), len);
        return ok ? CHDBSuccess : CHDBError;
    }
    catch (...)
    {
        res->setError(DB::getCurrentExceptionMessage(true));
        return CHDBError;
    }
}

chdb_result * chdb_stream_done(chdb_insert_stream stream)
{
    if (isForkedAfterEngineInit())
        return reinterpret_cast<chdb_result *>(new MaterializedQueryResult(forkedAfterEngineInitError()));

    if (!stream)
        return reinterpret_cast<chdb_result *>(new MaterializedQueryResult("Unexpected null insert stream"));

    auto * res = reinterpret_cast<InsertStreamResult *>(stream);
    if (insert_stream_finalized(res))
        return reinterpret_cast<chdb_result *>(new MaterializedQueryResult("Insert stream already finalized"));
    auto lease = acquireConnectionLeaseByClient(res->owner);
    if (!lease)
        return reinterpret_cast<chdb_result *>(new MaterializedQueryResult("Invalid or closed connection"));

    try
    {
        auto query_result = lease.getClient()->executeInsertStreamingDone(res);
        return reinterpret_cast<chdb_result *>(query_result.release());
    }
    catch (const std::exception & e)
    {
        return reinterpret_cast<chdb_result *>(new MaterializedQueryResult(std::string("Error: ") + e.what()));
    }
    catch (...)
    {
        return reinterpret_cast<chdb_result *>(new MaterializedQueryResult(DB::getCurrentExceptionMessage(true)));
    }
}

void chdb_stream_cancel_insert(chdb_insert_stream stream)
{
    if (isForkedAfterEngineInit() || !stream)
        return;

    auto * res = reinterpret_cast<InsertStreamResult *>(stream);
    if (insert_stream_finalized(res))
        return;
    auto lease = acquireConnectionLeaseByClient(res->owner);
    if (!lease)
        return;

    try
    {
        lease.getClient()->cancelInsertStream(res);
    }
    catch (...)
    {
        DB::tryLogCurrentException(__PRETTY_FUNCTION__);
    }
    /// Note: the handle is freed by chdb_destroy_insert_stream(), not here.
}

const char * chdb_stream_insert_error(chdb_insert_stream stream)
{
    if (!stream)
        return nullptr;

    auto * res = reinterpret_cast<InsertStreamResult *>(stream);
    const std::string & err = res->getError();
    if (!err.empty())
        return err.c_str();

    /// The worker records its failure (e.g. a parse error or
    /// MEMORY_LIMIT_EXCEEDED) in the context, not on the handle; surface it
    /// here so a failed append can be diagnosed before done() is called. The
    /// error_set acquire pairs with the worker's release-store, after which
    /// the worker never touches error_message again; the context is kept
    /// alive by the handle's shared_ptr.
    if (res->context)
    {
        auto ctx = std::static_pointer_cast<CHDB::InsertStreamContext>(res->context);
        if (ctx->error_set.load(std::memory_order_acquire) && !ctx->error_message.empty())
            return ctx->error_message.c_str();
    }
    return nullptr;
}

void chdb_destroy_insert_stream(chdb_insert_stream stream)
{
    if (!stream)
        return;

    auto * res = reinterpret_cast<InsertStreamResult *>(stream);
    if (isForkedAfterEngineInit())
    {
        if (!res->context && !res->owner)
            delete res;
        return;
    }
    /// If the stream was never finalized, abort it so the worker thread is
    /// joined and engine resources are released before we free the handle.
    /// Skip when already finalized — including by connection teardown, in
    /// which case res->owner dangles and must not be dereferenced.
    if (res->context && res->owner && !insert_stream_finalized(res))
    {
        if (auto lease = acquireConnectionLeaseByClient(res->owner))
        {
            try
            {
                lease.getClient()->cancelInsertStream(res);
            }
            catch (...)
            {
                DB::tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }
    }
    delete res;
}

char * chdb_result_buffer(chdb_result * result)
{
    if (!result)
        return nullptr;

    auto * query_result = reinterpret_cast<QueryResult *>(result);

    if (query_result->getType() == QueryResultType::RESULT_TYPE_MATERIALIZED)
    {
        auto * materialized_result = reinterpret_cast<MaterializedQueryResult *>(result);
        return materialized_result->result_buffer ? materialized_result->result_buffer->data() : nullptr;
    }

    return nullptr;
}

size_t chdb_result_length(chdb_result * result)
{
    if (!result)
        return 0;

    auto * query_result = reinterpret_cast<QueryResult *>(result);
    if (query_result->getType() == QueryResultType::RESULT_TYPE_MATERIALIZED)
    {
        auto * materialized_result = reinterpret_cast<MaterializedQueryResult *>(result);
        return materialized_result->result_buffer ? materialized_result->result_buffer->size() : 0;
    }

    return 0;
}

double chdb_result_elapsed(chdb_result * result)
{
    if (!result)
        return 0.0;

    auto * query_result = reinterpret_cast<QueryResult *>(result);

    if (query_result->getType() == QueryResultType::RESULT_TYPE_MATERIALIZED)
    {
        auto * materialized_result = reinterpret_cast<MaterializedQueryResult *>(result);
        return materialized_result->elapsed;
    }
    return 0.0;
}

uint64_t chdb_result_rows_read(chdb_result * result)
{
    if (!result)
        return 0;

    auto * query_result = reinterpret_cast<QueryResult *>(result);

    if (query_result->getType() == QueryResultType::RESULT_TYPE_MATERIALIZED)
    {
        auto * materialized_result = reinterpret_cast<MaterializedQueryResult *>(result);
        return materialized_result->rows_read;
    }

    return 0;
}

uint64_t chdb_result_bytes_read(chdb_result * result)
{
    if (!result)
        return 0;

    auto * query_result = reinterpret_cast<QueryResult *>(result);

    if (query_result->getType() == QueryResultType::RESULT_TYPE_MATERIALIZED)
    {
        auto * materialized_result = reinterpret_cast<MaterializedQueryResult *>(result);
        return materialized_result->bytes_read;
    }

    return 0;
}

uint64_t chdb_result_storage_rows_read(chdb_result * result)
{
    if (!result)
        return 0;

    auto * query_result = reinterpret_cast<QueryResult *>(result);

    if (query_result->getType() == QueryResultType::RESULT_TYPE_MATERIALIZED)
    {
        auto * materialized_result = reinterpret_cast<MaterializedQueryResult *>(result);
        return materialized_result->storage_rows_read;
    }

    return 0;
}

uint64_t chdb_result_storage_bytes_read(chdb_result * result)
{
    if (!result)
        return 0;

    auto * query_result = reinterpret_cast<QueryResult *>(result);

    if (query_result->getType() == QueryResultType::RESULT_TYPE_MATERIALIZED)
    {
        auto * materialized_result = reinterpret_cast<MaterializedQueryResult *>(result);
        return materialized_result->storage_bytes_read;
    }

    return 0;
}

uint64_t chdb_result_rows_written(chdb_result * result)
{
    if (!result)
        return 0;

    auto * query_result = reinterpret_cast<QueryResult *>(result);

    if (query_result->getType() == QueryResultType::RESULT_TYPE_MATERIALIZED)
    {
        auto * materialized_result = reinterpret_cast<MaterializedQueryResult *>(result);
        return materialized_result->rows_written;
    }

    return 0;
}

uint64_t chdb_result_bytes_written(chdb_result * result)
{
    if (!result)
        return 0;

    auto * query_result = reinterpret_cast<QueryResult *>(result);

    if (query_result->getType() == QueryResultType::RESULT_TYPE_MATERIALIZED)
    {
        auto * materialized_result = reinterpret_cast<MaterializedQueryResult *>(result);
        return materialized_result->bytes_written;
    }

    return 0;
}

const char * chdb_result_error(chdb_result * result)
{
    if (!result)
        return nullptr;

    auto * query_result = reinterpret_cast<QueryResult *>(result);

    if (query_result->getError().empty())
        return nullptr;

    return query_result->getError().c_str();
}

int chdb_result_error_code(chdb_result * result)
{
    if (!result)
        return 0;

    auto * query_result = reinterpret_cast<QueryResult *>(result);
    return query_result->getErrorCode();
}

namespace
{
const std::vector<std::string> * resultColumnField(chdb_result * result, int col, bool names)
{
    if (!result || col < 0)
        return nullptr;
    auto * query_result = reinterpret_cast<QueryResult *>(result);
    const auto & field = names ? query_result->column_names : query_result->column_types;
    return static_cast<size_t>(col) < field.size() ? &field : nullptr;
}
}

int chdb_result_column_count(chdb_result * result)
{
    if (!result)
        return 0;

    auto * query_result = reinterpret_cast<QueryResult *>(result);
    return static_cast<int>(query_result->column_names.size());
}

const char * chdb_result_column_name(chdb_result * result, int col)
{
    const auto * names = resultColumnField(result, col, /*names=*/true);
    return names ? (*names)[col].c_str() : nullptr;
}

const char * chdb_result_column_type(chdb_result * result, int col)
{
    const auto * types = resultColumnField(result, col, /*names=*/false);
    return types ? (*types)[col].c_str() : nullptr;
}

const char * chdb_version(void)
{
    return CHDB_VERSION;
}

const char * chdb_engine_version(void)
{
    return VERSION_STRING;
}

namespace CHDB
{
namespace
{

/// Backup and restore differ only in the keyword and the direction word, so
/// one builder writes both. The caller hands us a bare database name and a
/// bare path; we quote each for the syntactic position it lands in, which is
/// the whole point of taking them apart instead of accepting a SQL string.
/// A path the engine will read the same way we do.
///
/// `backups.allowed_path` resolves a relative value against the data
/// directory, and a relative archive path then resolves against *that*, so a
/// caller passing `backups/x.tar.gz` lands two directories deeper than it
/// meant and only finds out by looking. There is no reading of a relative
/// path here that is both obvious and correct, so refuse it. Refuse a missing
/// directory too: the engine's own message for it names the allow-list rather
/// than the directory, which sends people to the wrong place.
void checkArchivePath(std::string_view what, std::string_view file_path, bool must_exist)
{
    if (file_path.empty())
        throw std::invalid_argument(std::string(what) + " must not be empty");
    /// A null byte would end the string the lexer sees while leaving the rest
    /// of the argument behind it, so refuse rather than truncate.
    if (file_path.find('\0') != std::string_view::npos)
        throw std::invalid_argument(std::string(what) + " must not contain a null byte");

    const std::filesystem::path path = pathFromString(file_path);
    if (!path.is_absolute())
        throw std::invalid_argument(
            std::string(what) + " must be absolute: a relative path resolves against backups.allowed_path, "
            "which itself resolves against the data directory");

    const auto parent = path.parent_path();
    std::error_code ec;
    if (!std::filesystem::is_directory(parent, ec))
        throw std::invalid_argument(
            "Directory '" + pathToString(parent) + "' does not exist; create it, or point " + std::string(what)
            + " somewhere that does. It must also be covered by backups.allowed_path");

    if (must_exist && !std::filesystem::is_regular_file(path, ec))
        throw std::invalid_argument("Backup archive '" + pathToString(path) + "' does not exist");
}

String buildBackupOrRestoreQuery(
    bool restore, std::string_view database, std::string_view file_path, std::string_view base_file_path)
{
    if (database.empty())
        throw std::invalid_argument("Database name must not be empty");
    if (database.find('\0') != std::string_view::npos)
        throw std::invalid_argument("Database name must not contain a null byte");

    checkArchivePath(restore ? "Source archive path" : "Destination archive path", file_path, /*must_exist=*/restore);

    String query = (restore ? "RESTORE DATABASE " : "BACKUP DATABASE ") + DB::backQuote(database)
        + (restore ? " FROM File(" : " TO File(") + DB::quoteString(file_path) + ")";

    if (!base_file_path.empty())
    {
        if (restore)
            throw std::invalid_argument("A base archive applies to backup only; RESTORE reads the base named in the archive");

        checkArchivePath("Base archive path", base_file_path, /*must_exist=*/true);
        query += " SETTINGS base_backup = File(" + DB::quoteString(base_file_path) + ")";
    }

    return query;
}

chdb_result * runBackupOrRestore(
    chdb_connection conn,
    bool restore,
    const char * database,
    size_t database_len,
    const char * file_path,
    size_t file_path_len,
    const char * base_file_path,
    size_t base_file_path_len)
{
    if (isForkedAfterEngineInit())
        return reinterpret_cast<chdb_result *>(new MaterializedQueryResult(forkedAfterEngineInitError()));

    if (!conn)
        return reinterpret_cast<chdb_result *>(new MaterializedQueryResult("Unexpected null connection"));

    auto lease = acquireConnectionLease(conn);
    if (!lease)
        return reinterpret_cast<chdb_result *>(new MaterializedQueryResult("Invalid or closed connection"));

    try
    {
        const auto query = buildBackupOrRestoreQuery(
            restore,
            std::string_view(database ? database : "", database ? database_len : 0),
            std::string_view(file_path ? file_path : "", file_path ? file_path_len : 0),
            std::string_view(base_file_path ? base_file_path : "", base_file_path ? base_file_path_len : 0));

        /// Neither statement returns rows; the format only names the empty
        /// buffer's encoding.
        static constexpr std::string_view result_format = "CSV";
        auto query_result
            = lease.getClient()->executeMaterializedQuery(query.data(), query.size(), result_format.data(), result_format.size());
        return reinterpret_cast<chdb_result *>(query_result.release());
    }
    catch (const std::exception & e)
    {
        return reinterpret_cast<chdb_result *>(new MaterializedQueryResult(std::string("Error: ") + e.what()));
    }
    catch (...)
    {
        return reinterpret_cast<chdb_result *>(new MaterializedQueryResult(DB::getCurrentExceptionMessage(true)));
    }
}

}
}

chdb_result * chdb_backup_database_n(
    chdb_connection conn,
    const char * database,
    size_t database_len,
    const char * file_path,
    size_t file_path_len,
    const char * base_file_path,
    size_t base_file_path_len)
{
    return CHDB::runBackupOrRestore(
        conn, /*restore=*/false, database, database_len, file_path, file_path_len, base_file_path, base_file_path_len);
}

chdb_result * chdb_restore_database_n(
    chdb_connection conn, const char * database, size_t database_len, const char * file_path, size_t file_path_len)
{
    return CHDB::runBackupOrRestore(
        conn, /*restore=*/true, database, database_len, file_path, file_path_len, /*base_file_path=*/nullptr, 0);
}

chdb_state chdb_classify_query_n(
    chdb_connection conn,
    const char * sql,
    size_t sql_len,
    const char * target_database,
    size_t target_database_len,
    chdb_query_analysis_v1 * out_analysis)
{
    if (isForkedAfterEngineInit() || !conn || !out_analysis)
        return CHDBError;

    /// The caller declares how much room it has. Anything smaller than the
    /// header we would write past is a mismatched build, not a smaller
    /// version -- refuse rather than scribble outside it.
    const uint32_t declared_size = out_analysis->struct_size;
    if (declared_size < sizeof(chdb_query_analysis_v1))
        return CHDBError;

    auto lease = acquireConnectionLease(conn);
    if (!lease)
        return CHDBError;

    try
    {
        lease.getClient()->analyzeQuery(
            sql,
            sql_len,
            std::string_view(target_database ? target_database : "", target_database ? target_database_len : 0),
            *out_analysis);
        out_analysis->struct_size = declared_size;
        return CHDBSuccess;
    }
    catch (...)
    {
        return CHDBError;
    }
}

chdb_state chdb_set(chdb_connection conn, const char * key, const char * value)
{
    if (isForkedAfterEngineInit() || !conn || !key)
        return CHDBError;

    auto lease = acquireConnectionLease(conn);
    if (!lease)
        return CHDBError;

    try
    {
        const std::string value_str = value ? value : "";
        lease.getClient()->setConnectionSetting(key, value ? &value_str : nullptr);
        return CHDBSuccess;
    }
    catch (...)
    {
        return CHDBError;
    }
}

const char * chdb_get(chdb_connection conn, const char * key)
{
    if (isForkedAfterEngineInit() || !conn || !key)
        return nullptr;

    auto lease = acquireConnectionLease(conn);
    if (!lease)
        return nullptr;

    try
    {
        /// Per thread, so the pointer outlives the connection and threads don't clobber it.
        thread_local std::string value;
        if (!lease.getClient()->getConnectionSetting(key, value))
            return nullptr;
        return value.c_str();
    }
    catch (...)
    {
        return nullptr;
    }
}

void chdb_set_signal_handlers_enabled(int enabled)
{
#if defined(OS_WINDOWS)
    /// Windows reports faults through SEH, and chDB installs no signal handlers there,
    /// so there is nothing to enable or take back. Kept as a no-op for the C ABI.
    (void)enabled;
#else
    HandledSignals::disable_signal_handlers.store(!enabled, std::memory_order_relaxed);

    if (!enabled)
        chdb_reset_signal_handlers();
#endif
}

chdb_state chdb_shutdown(void)
{
    if (isForkedAfterEngineInit())
        return CHDBError;

    /// Serializes the whole transition. Without it two first callers would both
    /// reach the joins, and a second caller could be told the engine is stopped
    /// while the first is still joining.
    static std::mutex shutdown_mutex;
    /// Set only once the engine is fully stopped, so a call that bailed out below
    /// can be retried. Guarded by shutdown_mutex.
    static bool stopped = false;

    std::lock_guard<std::mutex> lock(shutdown_mutex);

    if (stopped)
        return CHDBSuccess;

    /// Decides and claims under the instance lock, so a connect racing this either
    /// gets in first and is counted here, or arrives later and is refused. From
    /// here on the engine is closed for business even if a join below fails.
    if (!DB::EmbeddedServer::beginShutdown())
        return CHDBError;

    /// chdb_spec: Closing the last client is not proof that Context and its
    /// catalog finished shutting down. Do not destroy pools beneath a catalog
    /// left alive by an exception in embedded cleanup.
    if (!DB::EmbeddedServer::lastCleanupSucceeded() || DB::DatabaseCatalog::isAvailable())
    {
        std::fputs("chDB shutdown refused: Context/catalog cleanup did not complete\n", stderr);
        return CHDBError;
    }
    /// chdb_spec: end embedded catalog-before-pool invariant.

    const char * shutdown_stage = "static thread pools";
    try
    {
        /// Order matters: the shared pools run their workers on threads borrowed
        /// from the global pool, so joining the global pool first would block on
        /// a worker parked inside a shared pool.
        DB::StaticThreadPool::shutdownAll();

        shutdown_stage = "global thread pool";
        /// Declines to join, and logs which pools are to blame, when a job still
        /// holds a pool thread -- a pool owned by some static-lifetime object we
        /// cannot reach, such as a filesystem cache. Those threads then outlive
        /// this call, as they did before it existed, so report the failure.
        if (!GlobalThreadPool::shutdownAndJoin())
        {
            std::fputs("chDB shutdown failed: global thread pool did not become idle\n", stderr);
            return CHDBError;
        }

#if USE_JEMALLOC
        /// chdb_spec: the engine turns jemalloc's background purge threads on when it starts
        /// (jemalloc_enable_background_threads), and they outlived this call. A host that unloaded
        /// the library afterwards (dlclose, as Deno does at exit) then had them wake up in code that
        /// was no longer mapped. Turning them off joins them.
        shutdown_stage = "jemalloc background threads";
        DB::Jemalloc::setBackgroundThreads(false);
#endif
    }
    catch (const std::exception & e)
    {
        std::fprintf(stderr, "chDB shutdown failed during %s: %s\n", shutdown_stage, e.what());
        DB::tryLogCurrentException(__PRETTY_FUNCTION__);
        return CHDBError;
    }
    catch (...)
    {
        std::fprintf(stderr, "chDB shutdown failed during %s: unknown exception\n", shutdown_stage);
        DB::tryLogCurrentException(__PRETTY_FUNCTION__);
        return CHDBError;
    }

    /// Nothing is left to account for, and the trackers outlive this call.
    g_memory_tracking_disabled.store(true, std::memory_order_relaxed);

    stopped = true;
    return CHDBSuccess;
}

void chdb_reset_signal_handlers(void)
{
    if (isForkedAfterEngineInit())
        return;

#if defined(OS_HAS_SIGNAL_HANDLERS)
    /// No instance means chDB never installed a handler, so there is nothing of ours
    /// to take back. Do not construct the singleton just to find that out.
    auto * instance = HandledSignals::tryGetInstance();
    if (!instance)
        return;

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
    sa.sa_handler = SIG_DFL;
#pragma clang diagnostic pop
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;

    /// Serialize against concurrent appends in addSignalHandler(), which a query or a
    /// connect on another thread can be doing right now, and against other concurrent
    /// callers. This is a leaf lock: nothing is acquired while holding it.
    std::lock_guard<std::mutex> lock(instance->handled_signals_mutex);

    /// Only the signals chDB actually installed a handler for. Resetting a fixed list of
    /// deadly signals instead would hand SIG_DFL to signals the embedding process owns,
    /// which is fatal for a host that recovers from them as a matter of course -- a JVM
    /// turns SIGSEGV into NullPointerException and SIGFPE into ArithmeticException.
    /// A signal can have several records (one per handler that replaced another), so walk
    /// the list through a seen-set to reset each signal once.
    sigset_t already_reset;
    sigemptyset(&already_reset);
    /// `handled_signals` also records the action each install replaced (HandledSignals::reset()
    /// restores those, ClickHouse#133286); this function keeps its documented SIG_DFL.
    for (const auto & handled_signal : instance->handled_signals)
    {
        const int sig = handled_signal.first;
        if (sigismember(&already_reset, sig) == 1)
            continue;
        sigaddset(&already_reset, sig);
        sigaction(sig, &sa, nullptr);
    }

    instance->handled_signals.clear();
#endif
}
