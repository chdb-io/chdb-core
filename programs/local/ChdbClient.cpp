#include <memory>
#include <mutex>
#include <utility>
#include <ChdbClient.h>
#include <EmbeddedServer.h>
#include <ForkGuard.h>
#include <LocalFilesystemRestriction.h>
#include <Client/Connection.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Session.h>
#include <base/getFQDNOrHostName.h>
#include <base/scope_guard.h>
#include <chdb-internal.h>
#include <Poco/Net/SocketAddress.h>
#include <Common/Config/ConfigHelper.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <Common/SettingsChanges.h>
#include <Core/Settings.h>
#include <Core/Block.h>
#include <Formats/FormatFactory.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/TokenIterator.h>
#include <Interpreters/InterpreterSetQuery.h>
#include <QueryClassifier.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Formats/Impl/ValuesBlockInputFormat.h>
#include <Processors/Transforms/AddingDefaultsTransform.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>

#if USE_PYTHON
#include <DataFrameQueryResult.h>
#include <PythonTableCache.h>
#include <PandasDataFrameBuilder.h>
#include <pybind11/pybind11.h>
namespace py = pybind11;
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int TABLE_ALREADY_EXISTS;
}

namespace Setting
{
    extern const SettingsUInt64 max_insert_block_size;
    extern const SettingsUInt64 max_insert_block_size_bytes;
    extern const SettingsUInt64 min_insert_block_size_rows;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
}

ChdbClient::ChdbClient(EmbeddedServer & server_ref, int argc, char ** argv)
    : ClientBase()
    , server(server_ref)
{
    /// Detach the client from the host process's stdin (#239).
    /// ClientBase defaults `std_in` to fd 0, which is right for clickhouse-local as a
    /// CLI -- a pipe into the process *is* the query input -- but wrong for a library,
    /// where fd 0 belongs to the embedding application. Left bound, whatever the host
    /// has on fd 0 becomes external data for an INSERT, so the same SQL succeeds or
    /// fails depending on how the host was started, and can store rows the application
    /// never wrote. An empty buffer makes isStdinNotEmptyAndValid() false by
    /// construction, so INSERT data comes only from the query text; it also covers the
    /// `input()` table function, which reads this buffer via the pointer connect()
    /// hands to LocalConnection.
    std_in = std::make_unique<EmptyReadBuffer>();

    query_kind = ClientInfo::QueryKind::INITIAL_QUERY;
    configuration = ConfigHelper::createEmpty();
    layered_configuration = new Poco::Util::LayeredConfiguration();
    layered_configuration->addWriteable(configuration, 0);
    if (server.config().has("progress"))
        configuration->setString("progress", server.config().getString("progress"));
    if (server.config().has("progress-table"))
        configuration->setString("progress-table", server.config().getString("progress-table"));
    if (server.config().has("enable-progress-table-toggle"))
        configuration->setBool("enable-progress-table-toggle", server.config().getBool("enable-progress-table-toggle"));
    if (!configuration->has("enable-progress-table-toggle"))
        configuration->setBool("enable-progress-table-toggle", false);
    session = std::make_unique<Session>(server.getGlobalContext(), ClientInfo::Interface::LOCAL);
#if USE_PYTHON
    python_table_cache = std::make_shared<CHDB::PythonTableCache>();
    session->setPythonTableCache(python_table_cache);
#endif
    authenticate(argc, argv);
    global_context = session->makeSessionContext();
    global_context->setCurrentDatabase("default");
    global_context->setApplicationType(Context::ApplicationType::LOCAL);
    applyCmdSettings(argc, argv);
    initClientContext(global_context);
    server_display_name = "chDB-embedded";
    query_processing_stage = QueryProcessingStage::Enum::Complete;
    is_interactive = false;
    ignore_error = false;
    echo_queries = false;
    /// Honor the `--stacktrace` connect flag (default off), like clickhouse-local:
    /// error strings omit the stack trace unless the caller opts in.
    print_stack_trace = server.config().getBool("stacktrace", false);
    initTTYBuffer(toProgressOption(getClientConfiguration().getString("progress", "default")),
        toProgressOption(getClientConfiguration().getString("progress-table", "default")));
    initKeystrokeInterceptor();
}

/// A connection without the `user` and `password` options runs as `default`. With either one it logs in as `user`
/// (`default` when only `password` is given) and fails if the user does not exist or the password is wrong, instead
/// of falling back to `default`.
///
/// A connection that restricts local filesystem access runs as the restricted user for its whole lifetime: grants are
/// not settings, so no SET, RESET or SETTINGS clause can lift them, and every query context of the session inherits
/// them. A restriction that cannot be honored fails the connection instead of leaving it unrestricted.
void ChdbClient::authenticate(int argc, char ** argv)
{
    restrict_local_filesystem_access = CHDB::parseRestrictLocalFilesystemAccess(argc, argv);

    std::optional<String> user;
    std::optional<String> password;
    for (const auto & [key, value] : EmbeddedServer::parseOptions(argc, argv))
    {
        if (key == "user")
            user = value;
        else if (key == "password")
            password = value;
    }
    has_credentials = user || password;

    if (!restrict_local_filesystem_access)
    {
        /// Logging in as the restricted user would apply the restriction while the connection reports none.
        if (user == CHDB::RESTRICTED_LOCAL_FILESYSTEM_USER)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "User {} is reserved for connections with {}=1",
                CHDB::RESTRICTED_LOCAL_FILESYSTEM_USER, CHDB::RESTRICT_LOCAL_FILESYSTEM_ACCESS_OPTION);
        session->authenticate(user.value_or("default"), password.value_or(""), Poco::Net::SocketAddress{});
        return;
    }

    /// The restricted user is made from `default`; another user's grants would not be restricted.
    if (has_credentials)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot combine {} with the user and password options: a restricted connection always runs as user {}",
            CHDB::RESTRICT_LOCAL_FILESYSTEM_ACCESS_OPTION, CHDB::RESTRICTED_LOCAL_FILESYSTEM_USER);

    const auto restricted_user_id = CHDB::getRestrictedLocalFilesystemUserID();
    if (!restricted_user_id)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot honor {}: the engine has no user without local filesystem access, see the log for the reason",
            CHDB::RESTRICT_LOCAL_FILESYSTEM_ACCESS_OPTION);

    session->authenticate(String(CHDB::RESTRICTED_LOCAL_FILESYSTEM_USER), "", Poco::Net::SocketAddress{});
    if (session->getUserID() != restricted_user_id)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot honor {}: user {} is not the one the engine created",
            CHDB::RESTRICT_LOCAL_FILESYSTEM_ACCESS_OPTION, CHDB::RESTRICTED_LOCAL_FILESYSTEM_USER);
}

std::unique_ptr<ChdbClient> ChdbClient::create(EmbeddedServer & server_ref, int argc, char ** argv)
{
    return std::make_unique<ChdbClient>(server_ref, argc, argv);
}

/// Forward every connection argument that names a query-level setting into
/// this client's session context — the same place a `SET` statement writes —
/// giving clickhouse-local's `--setting=value` semantics per connection.
/// EmbeddedServer is a process-wide singleton that only reads argv when the
/// first connection boots it, so without this, settings passed to
/// chdb_connect() were silently swallowed into its config layer (#191); with
/// it, every connection (not just the first) gets its own isolated settings,
/// because each session context is a copy of the server context.
/// Recognized forms mirror argsToConfig: --key=value, --key value, and bare
/// --key meaning "1". Keys that are not built-in settings are left to the
/// config layer (server options like --path); an invalid value for a known
/// setting throws, failing the connection like clickhouse-local would.
void ChdbClient::applyCmdSettings(int argc, char ** argv)
{
    if (argc <= 1 || !argv)
        return;

    auto changes = EmbeddedServer::parseQuerySettingChanges(argc, argv);
    if (changes.empty())
        return;
    /// A user logged in with credentials keeps its settings constraints, as for SET.
    if (has_credentials)
        global_context->checkSettingsConstraints(changes, SettingSource::QUERY);
    global_context->applySettingsChanges(changes);
}

ChdbClient::~ChdbClient()
{
    if (CHDB::isForkedAfterEngineInit())
        return;

    {
        std::lock_guard<std::mutex> lock(client_mutex);
        cleanup();
        resetQueryOutputVector();
    }
    EmbeddedServer::releaseInstance();
}

void ChdbClient::cleanup()
{
    try
    {
        if (streaming_query_context && streaming_query_context->streaming_result)
            cancelStreamingQueryWithoutLock(streaming_query_context->streaming_result);
        streaming_query_context.reset();

        /// Tear down any in-flight streaming insert BEFORE freeing connection/
        /// client_context: the worker thread captured `this` and holds references
        /// to them, so it must be cancelled and joined first to avoid a
        /// use-after-free. The worker does not take client_mutex, so joining while
        /// holding it (we are called under the lock) cannot deadlock.
        if (streaming_insert_context)
        {
            auto ctx = streaming_insert_context;
            ctx->cancelled = true;
            if (connection)
            {
                try { connection->sendCancel(); } catch (...) { tryLogCurrentException(__PRETTY_FUNCTION__); }
            }
            if (ctx->queue_buf)
                ctx->queue_buf->finish();
            if (ctx->worker.joinable())
                ctx->worker.join();
            /// Mark the stream finalized so a handle that outlives this
            /// connection becomes inert: the C ABI checks this flag before
            /// dereferencing its (now dangling) owner pointer, making
            /// append/done/cancel/destroy after close safe error paths.
            ctx->finalized.store(true, std::memory_order_release);
            /// Keep teardown symmetric with done()/cancel(): restore the
            /// settings snapshot (connection/client_context are still alive
            /// here) so no stale saved-settings state is left behind.
            restoreSettingsAfterInsertStream();
            streaming_insert_context.reset();
        }

        connection.reset();
        client_context.reset();
        global_context.reset();
        session.reset();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void ChdbClient::connect()
{
    initTTYBuffer(toProgressOption(getClientConfiguration().getString("progress", "default")),
        toProgressOption(getClientConfiguration().getString("progress-table", "default")));
    initKeystrokeInterceptor();
    const bool send_progress = need_render_progress || need_render_progress_table || hasProgressCallback() || hasProgressValuesCallback();
    const bool send_profile_events = need_render_progress_table;
    connection_parameters = ConnectionParameters::createForEmbedded(
        session->sessionContext()->getUserName(),
        "default");
    connection = LocalConnection::createConnection(
        connection_parameters,
        std::move(session),
        std_in.get(),
        send_progress,
        send_profile_events,
        server_display_name);
        connection->setDefaultDatabase("default");
#if defined(OS_WASM)
    /// chdb-wasm: enable ClickHouse's interactive-cancel path (polled frequently between
    /// chunks by the executor) so a query can be cancelled from JS. chdbWasmCancelRequested()
    /// reads the shared-memory cancel flag. Wasm-only — native chdb's path is unaffected.
    connection->setCancelCallback([] { return chdbWasmCancelRequested(); });
#endif
}

Poco::Util::LayeredConfiguration & ChdbClient::getClientConfiguration()
{
    chassert(layered_configuration);
    return *layered_configuration;
}

void ChdbClient::processError(std::string_view) const
{
    if (server_exception)
        server_exception->rethrow();
    if (client_exception)
        client_exception->rethrow();
}

bool ChdbClient::hasStreamingQuery() const
{
    std::lock_guard<std::mutex> lock(client_mutex);
    return streaming_query_context != nullptr;
}

size_t ChdbClient::getStorageRowsRead() const
{
    if (connection)
    {
        auto * local_connection = static_cast<LocalConnection *>(connection.get());
        return local_connection->getCHDBProgress().read_rows;
    }
    return 0;
}

size_t ChdbClient::getStorageBytesRead() const
{
    if (connection)
    {
        auto * local_connection = static_cast<LocalConnection *>(connection.get());
        return local_connection->getCHDBProgress().read_bytes;
    }
    return 0;
}

namespace
{
/// "param_<name>" -> "<name>", as in `SET param_<name> = ...`; empty for a setting.
std::string_view connectionParameterName(std::string_view key)
{
    constexpr std::string_view prefix = "param_";
    return key.starts_with(prefix) ? key.substr(prefix.size()) : std::string_view{};
}
}

void ChdbClient::addTemporaryTable(const String & name, const std::function<StoragePtr(const StorageID &)> & creator)
{
    std::lock_guard<std::mutex> lock(client_mutex);
    if (global_context->findExternalTable(name))
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Temporary table {} already exists", backQuoteIfNeed(name));
    global_context->addExternalTable(name, std::make_shared<TemporaryTableHolder>(global_context, creator));
}

std::shared_ptr<TemporaryTableHolder> ChdbClient::takeTemporaryTable(const String & name, const std::function<bool(const IStorage &)> & accept)
{
    std::lock_guard<std::mutex> lock(client_mutex);
    auto holder = global_context->findExternalTable(name);
    if (!holder || !accept(*holder->getTable()))
        return nullptr;
    auto removed = global_context->removeExternalTable(name);
    /// The last query's context holds a copy of the session's temporary tables. Queries release
    /// theirs as they finish, but a streaming query keeps its context until the next query, so
    /// release it here unless a stream still runs.
    if (connection && !streaming_query_context && !streaming_insert_context)
        static_cast<LocalConnection *>(connection.get())->resetQueryContext();
    return removed;
}

void ChdbClient::setConnectionSetting(const String & key, const String * value)
{
    auto name = connectionParameterName(key);
    std::lock_guard<std::mutex> lock(client_mutex);

    if (key == CHDB::RESTRICT_LOCAL_FILESYSTEM_ACCESS_OPTION)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} is fixed when the connection is created", key);

    /// The insert restores its settings snapshot when it ends, undoing this.
    if (streaming_insert_context)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot change a setting while a streaming insert is active on this connection");

    if (!name.empty())
    {
        if (value)
            query_parameters.insert_or_assign(String(name), *value);
        else
            query_parameters.erase(String(name));
        client_context->setQueryParameters(query_parameters);
        return;
    }

    if (value)
    {
        SettingChange change(key, Field(*value));
        client_context->checkSettingsConstraints(change, SettingSource::QUERY);
        client_context->applySettingChange(change);
    }
    else
    {
        if (!client_context->getSettingsRef().has(key))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown setting '{}'", key);
        client_context->checkSettingsConstraintsForSettingsReset({key}, SettingSource::QUERY);
        client_context->resetSettingsToDefaultValue({key});
    }

    /// Queries copy client_context; refresh the connection's cached format settings.
    if (connection)
        connection->setFormatSettings(getFormatSettings(client_context));
}

bool ChdbClient::getConnectionSetting(const String & key, String & value) const
{
    std::lock_guard<std::mutex> lock(client_mutex);

    /// Lets a host confirm the restriction is in force: versions without the option know no such key.
    if (key == CHDB::RESTRICT_LOCAL_FILESYSTEM_ACCESS_OPTION)
    {
        value = restrict_local_filesystem_access ? "1" : "0";
        return true;
    }

    if (auto name = connectionParameterName(key); !name.empty())
    {
        auto it = query_parameters.find(String(name));
        if (it == query_parameters.end())
            return false;
        value = it->second;
        return true;
    }

    Field field;
    if (!client_context->getSettingsRef().tryGet(key, field))
        return false;
    if (Settings::hasBuiltin(key))
        value = Settings::valueToStringUtil(key, field);
    else if (field.getType() == Field::Types::String)
        value = field.safeGet<String>();
    else
        value = field.dump();
    return true;
}

void ChdbClient::takeResultSchema(CHDB::QueryResult & res)
{
    if (!result_header)
        return;
    res.column_names.reserve(result_header->columns());
    res.column_types.reserve(result_header->columns());
    for (const auto & column : *result_header)
    {
        res.column_names.push_back(column.name);
        res.column_types.push_back(column.type->getName());
    }
    result_header.reset();
}

namespace
{
/// Per-call parameters for the queries this thread runs; see setCallQueryParameters().
thread_local ChdbClient::CallQueryParameters call_query_parameters{nullptr, nullptr};
}

ChdbClient::CallQueryParameters ChdbClient::setCallQueryParameters(CallQueryParameters call)
{
    return std::exchange(call_query_parameters, call);
}

ChdbClient::ReplacedQueryParameters ChdbClient::applyCallQueryParameters()
{
    ReplacedQueryParameters replaced;
    const auto [client, params] = call_query_parameters;
    if (client != this || !params)
        return replaced;
    query_parameters_set_by_query.clear();
    for (const auto & [name, value] : *params)
    {
        auto it = query_parameters.find(name);
        replaced.push_back({name, it == query_parameters.end() ? std::nullopt : std::optional<String>(it->second)});
        query_parameters.insert_or_assign(name, value);
    }
    client_context->setQueryParameters(query_parameters);
    return replaced;
}

void ChdbClient::restoreCallQueryParameters(const ReplacedQueryParameters & replaced)
{
    if (replaced.empty())
        return;
    for (const auto & r : replaced)
    {
        /// Keep what the query itself SET.
        if (query_parameters_set_by_query.contains(r.name))
            continue;
        if (r.previous)
            query_parameters.insert_or_assign(r.name, *r.previous);
        else
            query_parameters.erase(r.name);
    }
    client_context->setQueryParameters(query_parameters);
}

#if USE_PYTHON
namespace
{
/// The prefill (pybind side, GIL held) and the execute call it precedes run
/// on the same thread; the token travels between them thread-locally so
/// concurrent queries on one connection cannot clobber each other's record.
thread_local UInt64 python_tables_bind_token = 0;

UInt64 takePythonTablesBindToken()
{
    return std::exchange(python_tables_bind_token, 0);
}
}

void ChdbClient::findQueryableObjFromPyCache(const String & query_str) const
{
    /// A leftover token means the previous prefill's execute never ran (e.g.
    /// the connection was invalidated in between); release its bindings
    /// instead of leaking them until connection close.
    python_table_cache->releaseQueryableObjs(std::exchange(python_tables_bind_token, 0));
    python_tables_bind_token = python_table_cache->findQueryableObjFromQuery(query_str);
}
#endif

#if USE_PYTHON
static bool isJSONSupported(const char * format, size_t format_len)
{
    if (format)
    {
        String lower_format{format, format_len};
        std::transform(lower_format.begin(), lower_format.end(), lower_format.begin(), ::tolower);

        return !(
            lower_format == "arrow" || lower_format == "parquet" || lower_format == "arrowstream" || lower_format == "protobuf"
            || lower_format == "protobuflist" || lower_format == "protobufsingle");
    }

    return true;
}
#endif

bool ChdbClient::parseQueryTextWithOutputFormat(const String & query, const String & format)
{
    if (!format.empty())
    {
        client_context->setDefaultFormat(format);
        setDefaultFormat(format);
    }

    if (!connection || !connection->checkConnected(connection_parameters.timeouts))
        connect();
#if USE_PYTHON
    (static_cast<DB::LocalConnection *>(connection.get()))->getSession().setJSONSupport(isJSONSupported(format.c_str(), format.size()));
#endif
    return processQueryText(query);
}

CHDB::QueryResultPtr ChdbClient::executeMaterializedQuery(
    const char * query, size_t query_len,
    const char * format, size_t format_len)
{
#if USE_PYTHON
    const UInt64 py_tables_token = takePythonTablesBindToken();
#endif
    std::lock_guard<std::mutex> lock(client_mutex);
    const auto replaced_parameters = applyCallQueryParameters();
    SCOPE_EXIT({ restoreCallQueryParameters(replaced_parameters); });

    String query_str(query, query_len);
    String format_str(format, format_len);

    if (streaming_insert_context)
    {
#if USE_PYTHON
        python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
        return std::make_unique<CHDB::MaterializedQueryResult>(
            "Cannot run a query while a streaming insert is active on this connection");
    }

    try
    {
        DB::ThreadStatus thread_status;

        /// A materialized query rebuilds this connection's LocalQueryState. An
        /// un-drained streaming read left active on the connection would then
        /// keep a ClientBase-side streaming context that outlives the engine
        /// state it points at, so cancelling it later (e.g. from cleanup() at
        /// connection close) dereferences a disengaged LocalQueryState and
        /// aborts. Retire the stream now, while its state is still valid; this
        /// also clears the process-global output buffer the abandoned stream
        /// would otherwise leave dirty. Mirrors executeStreamingInit abandoning
        /// an unfinished stream before starting a new one.
        if (streaming_query_context && streaming_query_context->streaming_result)
            cancelStreamingQueryWithoutLock(streaming_query_context->streaming_result);

        /// chdb_spec: a query that failed after its output buffer was created, e.g. on an
        /// unknown output format, left the buffer behind, and the next statement without
        /// output of its own (DDL, INSERT) handed it back as an empty result instead of
        /// none. Every query starts without one; a successful query has already taken its
        /// buffer by now (stealQueryOutputVector).
        resetQueryOutputVector();
        result_header.reset();

        if (!parseQueryTextWithOutputFormat(query_str, format_str))
        {
            (static_cast<LocalConnection *>(connection.get()))->resetQueryContext();
#if USE_PYTHON
            python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
            return std::make_unique<CHDB::MaterializedQueryResult>(getErrorMsg());
        }
        auto * local_connection = static_cast<LocalConnection *>(connection.get());
        size_t storage_rows_read = local_connection->getCHDBProgress().read_rows;
        size_t storage_bytes_read = local_connection->getCHDBProgress().read_bytes;
        size_t rows_written = local_connection->getCHDBProgress().written_rows;
        size_t bytes_written = local_connection->getCHDBProgress().written_bytes;

        if (format_str == CHUNK_COLLECT_FORMAT_NAME)
        {
            auto res = std::make_unique<CHDB::ChunkQueryResult>(
                std::move(collected_chunks),
                std::move(collected_chunks_header),
                getElapsedTime(),
                getProcessedRows(),
                getProcessedBytes(),
                storage_rows_read,
                storage_bytes_read,
                rows_written,
                bytes_written);
            takeResultSchema(*res);
            (static_cast<LocalConnection *>(connection.get()))->resetQueryContext();
#if USE_PYTHON
            python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
            return res;
        }

        auto res = std::make_unique<CHDB::MaterializedQueryResult>(
            CHDB::ResultBuffer(stealQueryOutputVector()),
            getElapsedTime(),
            getProcessedRows(),
            getProcessedBytes(),
            storage_rows_read,
            storage_bytes_read,
            rows_written,
            bytes_written);
        takeResultSchema(*res);
        (static_cast<LocalConnection *>(connection.get()))->resetQueryContext();
#if USE_PYTHON
        python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
        return res;
    }
    catch (const Exception & e)
    {
        if (connection)
            (static_cast<LocalConnection *>(connection.get()))->resetQueryContext();
#if USE_PYTHON
        python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
        return std::make_unique<CHDB::MaterializedQueryResult>(getExceptionMessage(e, print_stack_trace));
    }
    catch (...)
    {
        if (connection)
            (static_cast<LocalConnection *>(connection.get()))->resetQueryContext();
#if USE_PYTHON
        python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
        return std::make_unique<CHDB::MaterializedQueryResult>(getCurrentExceptionMessage(print_stack_trace));
    }
}

CHDB::QueryResultPtr ChdbClient::executeStreamingInit(
    const char * query, size_t query_len,
    const char * format, size_t format_len, bool dataframe_over_chunks)
{
#if USE_PYTHON
    const UInt64 py_tables_token = takePythonTablesBindToken();
#endif
    std::lock_guard<std::mutex> lock(client_mutex);
    const auto replaced_parameters = applyCallQueryParameters();
    SCOPE_EXIT({ restoreCallQueryParameters(replaced_parameters); });

    String query_str(query, query_len);
    String format_str(format, format_len);

    if (streaming_insert_context)
    {
#if USE_PYTHON
        python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
        return std::make_unique<CHDB::StreamQueryResult>(
            "Cannot start a streaming query while a streaming insert is active on this connection");
    }

    try
    {
        DB::ThreadStatus thread_status;

#if USE_PYTHON
        /// Starting a new stream implicitly abandons an unfinished one; its
        /// bindings must be released with it or they leak until close.
        if (streaming_query_context)
            python_table_cache->releaseQueryableObjs(streaming_query_context->python_tables_bind_token);
#endif
        streaming_query_context = std::make_shared<StreamingQueryContext>();
        /// chdb_spec: start without a buffer a failed query left behind, as above.
        resetQueryOutputVector();
        if (!parseQueryTextWithOutputFormat(query_str, format_str))
        {
            streaming_query_context.reset();
#if USE_PYTHON
            (static_cast<LocalConnection *>(connection.get()))->resetQueryContext();
            python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
            return std::make_unique<CHDB::StreamQueryResult>(getErrorMsg());
        }
        streaming_query_context->thread_group = DB::CurrentThread::getGroup();
        streaming_query_context->dataframe_over_chunks = dataframe_over_chunks;
#if USE_PYTHON
        streaming_query_context->python_tables_bind_token = py_tables_token;
#endif
        auto result = std::make_unique<CHDB::StreamQueryResult>();
        streaming_query_context->streaming_result = result.get();
        return result;
    }
    catch (const Exception & e)
    {
        streaming_query_context.reset();
#if USE_PYTHON
        if (connection)
            (static_cast<LocalConnection *>(connection.get()))->resetQueryContext();
        python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
        return std::make_unique<CHDB::StreamQueryResult>(getExceptionMessage(e, print_stack_trace));
    }
    catch (...)
    {
        streaming_query_context.reset();
#if USE_PYTHON
        if (connection)
            (static_cast<LocalConnection *>(connection.get()))->resetQueryContext();
        python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
        return std::make_unique<CHDB::StreamQueryResult>(getCurrentExceptionMessage(print_stack_trace));
    }
}

CHDB::QueryResultPtr ChdbClient::executeStreamingIterate(void * streaming_result, bool is_canceled)
{
    std::lock_guard<std::mutex> lock(client_mutex);

    if (!streaming_query_context)
        return std::make_unique<CHDB::MaterializedQueryResult>("No active streaming query");

    try
    {
        DB::ThreadStatus thread_status;

        if (streaming_query_context->thread_group)
        {
            DB::CurrentThread::attachToGroupIfDetached(streaming_query_context->thread_group);
        }
        auto * local_connection = static_cast<LocalConnection *>(connection.get());
        const auto old_processed_rows = getProcessedRows();
        const auto old_processed_bytes = getProcessedBytes();
        size_t old_storage_rows_read = local_connection->getCHDBProgress().read_rows;
        size_t old_storage_bytes_read = local_connection->getCHDBProgress().read_bytes;
        size_t old_rows_written = local_connection->getCHDBProgress().written_rows;
        size_t old_bytes_written = local_connection->getCHDBProgress().written_bytes;
        const auto old_elapsed_time = getElapsedTime();
        result_header.reset();

        CHDB::QueryResultPtr res;
        if (!processStreamingQuery(streaming_result, is_canceled))
        {
            res = std::make_unique<CHDB::MaterializedQueryResult>(getErrorMsg());
        }
        else
        {
            const auto processed_rows = getProcessedRows();
            const auto processed_bytes = getProcessedBytes();
            size_t storage_rows_read = local_connection->getCHDBProgress().read_rows;
            size_t storage_bytes_read = local_connection->getCHDBProgress().read_bytes;
            size_t rows_written = local_connection->getCHDBProgress().written_rows;
            size_t bytes_written = local_connection->getCHDBProgress().written_bytes;
            const auto elapsed_time = getElapsedTime();

            if (Poco::toLower(default_output_format) == CHUNK_COLLECT_FORMAT_NAME)
            {
                auto rows_read = processed_rows - old_processed_rows;
                auto chunk_result = std::make_unique<CHDB::ChunkQueryResult>(
                    std::move(collected_chunks),
                    std::move(collected_chunks_header),
                    elapsed_time - old_elapsed_time,
                    rows_read,
                    processed_bytes - old_processed_bytes,
                    storage_rows_read - old_storage_rows_read,
                    storage_bytes_read - old_storage_bytes_read,
                    rows_written - old_rows_written,
                    bytes_written - old_bytes_written);

#if USE_PYTHON
                if (streaming_query_context->dataframe_over_chunks)
                {
                    py::gil_scoped_acquire acquire;
                    CHDB::PandasDataFrameBuilder builder(*chunk_result);
                    py::handle df = builder.getDataFrame().release();

                    res = std::make_unique<CHDB::DataFrameQueryResult>(df, rows_read);
                }
                else
                {
                    /// Arrow C Data / ADBC consumers want raw chunks.
                    res = std::move(chunk_result);
                }
#else
                res = std::move(chunk_result);
#endif
            }
            else
            {
                auto * output_vec = stealQueryOutputVector();
                bool has_output_data = output_vec && !output_vec->empty();
                if (has_output_data)
                {
                    res = std::make_unique<CHDB::MaterializedQueryResult>(
                        CHDB::ResultBuffer(output_vec),
                        elapsed_time - old_elapsed_time,
                        processed_rows - old_processed_rows,
                        processed_bytes - old_processed_bytes,
                        storage_rows_read - old_storage_rows_read,
                        storage_bytes_read - old_storage_bytes_read,
                        rows_written - old_rows_written,
                        bytes_written - old_bytes_written);
                }
                else
                {
                    delete output_vec;
                    res = std::make_unique<CHDB::MaterializedQueryResult>(nullptr, 0.0, 0, 0, 0, 0);
                }
            }
            takeResultSchema(*res);
        }

        /// Check if query should end based on result type
        bool is_end = !res->getError().empty() || is_canceled || res->isEmpty();
        if (is_end)
        {
            // End of stream reached or cancelled, cleanup
#if USE_PYTHON
            const UInt64 py_tables_token = streaming_query_context ? streaming_query_context->python_tables_bind_token : 0;
#endif
            streaming_query_context.reset();
#if USE_PYTHON
            if (connection)
            {
                auto * local_connection = static_cast<LocalConnection *>(connection.get());
                local_connection->resetQueryContext();
            }
            python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
        }
        return res;
    }
    catch (const Exception & e)
    {
#if USE_PYTHON
        const UInt64 py_tables_token = streaming_query_context ? streaming_query_context->python_tables_bind_token : 0;
#endif
        streaming_query_context.reset();
#if USE_PYTHON
        if (connection)
        {
            auto * local_connection = static_cast<LocalConnection *>(connection.get());
            local_connection->resetQueryContext();
        }
        python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
        return std::make_unique<CHDB::MaterializedQueryResult>(getExceptionMessage(e, print_stack_trace));
    }
    catch (...)
    {
#if USE_PYTHON
        const UInt64 py_tables_token = streaming_query_context ? streaming_query_context->python_tables_bind_token : 0;
#endif
        streaming_query_context.reset();
#if USE_PYTHON
        if (connection)
        {
            auto * local_connection = static_cast<LocalConnection *>(connection.get());
            local_connection->resetQueryContext();
        }
        python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
        return std::make_unique<CHDB::MaterializedQueryResult>(getCurrentExceptionMessage(print_stack_trace));
    }
}

void ChdbClient::cancelStreamingQuery(void * streaming_result)
{
    std::lock_guard<std::mutex> lock(client_mutex);

    cancelStreamingQueryWithoutLock(streaming_result);
}

void ChdbClient::cancelStreamingQueryWithoutLock(void * streaming_result)
{
    if (streaming_query_context)
    {
        try
        {
            /// Process the cancellation through ClientBase's streaming query method
            processStreamingQuery(streaming_result, true);
        }
        catch (...)
        {
            /// Ignore errors during cancellation
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }

        /// Ensure cleanup happens
#if USE_PYTHON
        const UInt64 py_tables_token = streaming_query_context->python_tables_bind_token;
#endif
        streaming_query_context.reset();
#if USE_PYTHON
        if (connection)
        {
            auto * local_connection = static_cast<LocalConnection *>(connection.get());
            local_connection->resetQueryContext();
        }
        python_table_cache->releaseQueryableObjs(py_tables_token);
#endif
    }
}

CHDB::QueryResultPtr ChdbClient::executeInsertStreamingInit(
    const char * query, size_t query_len, const char * format, size_t format_len)
{
    std::lock_guard<std::mutex> lock(client_mutex);
    const auto replaced_parameters = applyCallQueryParameters();
    SCOPE_EXIT({ restoreCallQueryParameters(replaced_parameters); });

    String query_str(query, query_len);
    String format_str(format, format_len);

    /// Single-active-statement: the connection has one state/input buffer.
    if (streaming_query_context || streaming_insert_context)
        return std::make_unique<CHDB::InsertStreamResult>(
            "Another streaming query or insert is already active on this connection");

    try
    {
        DB::ThreadStatus thread_status;

        if (!connection || !connection->checkConnected(connection_parameters.timeouts))
            connect();

        /// Keep (query, format) split in the public API, but assemble the full
        /// statement so the engine knows the input format and treats the data as
        /// external (streamed) rather than inline.
        String full_query = query_str;
        if (!format_str.empty())
            full_query += " FORMAT " + format_str;

        const auto & settings = client_context->getSettingsRef();
        const char * begin = full_query.data();
        const char * pos = begin;
        const char * end = begin + full_query.size();
        ASTPtr parsed_query = parseQuery(pos, end, settings, /*allow_multi_statements*/ false);
        if (!parsed_query)
            return std::make_unique<CHDB::InsertStreamResult>("Failed to parse INSERT query");

        auto * insert_ast = parsed_query->as<ASTInsertQuery>();
        if (!insert_ast)
            return std::make_unique<CHDB::InsertStreamResult>("send_insert requires an INSERT query");
        if (insert_ast->select)
            return std::make_unique<CHDB::InsertStreamResult>(
                "send_insert does not support INSERT ... SELECT (use a normal query)");

        /// Snapshot the connection settings before applying the INSERT's
        /// SETTINGS clause; restored by restoreSettingsAfterInsertStream() when
        /// the stream ends (mirrors ClientBase's old_settings SCOPE_EXIT, so
        /// e.g. `SETTINGS s3_max_single_part_upload_size=...` on one streaming
        /// insert never leaks into later statements on this connection).
        insert_stream_saved_settings = std::make_unique<Settings>(client_context->getSettingsRef());
        DB::InterpreterSetQuery::applySettingsFromQuery(parsed_query, client_context);
        connection->setFormatSettings(getFormatSettings(client_context));

        client_context->setCurrentQueryId("");

        auto ctx = std::make_shared<CHDB::InsertStreamContext>();
        ctx->queue_buf = std::make_shared<CHDB::QueueReadBuffer>();
        ctx->parsed_query = parsed_query;
        ctx->full_query = full_query;
        ctx->format = format_str.empty() ? String("Values") : format_str;
        ctx->thread_group = DB::CurrentThread::getGroup();

        /// Force non-parallel parsing so the engine builds a pushing pipeline
        /// (awaiting our sendData blocks) rather than a self-reading completed
        /// pipeline. Undone by the settings restore in done()/cancel().
        client_context->setSetting("input_format_parallel_parsing", false);

        streaming_insert_context = ctx;

        /// All connection I/O (sendQuery, receiveSampleBlock, sendData, finalize)
        /// happens on the worker thread, so the pushing pipeline is driven from a
        /// single thread. We block here until the worker reports setup status.
        auto init_future = ctx->init_promise.get_future();
        ctx->worker = ThreadFromGlobalPool([this, ctx]() { runInsertStreamWorker(ctx); });

        String init_error = init_future.get();
        if (!init_error.empty())
        {
            if (ctx->worker.joinable())
                ctx->worker.join();
            restoreSettingsAfterInsertStream();
            streaming_insert_context.reset();
            return std::make_unique<CHDB::InsertStreamResult>(init_error);
        }

        auto result = std::make_unique<CHDB::InsertStreamResult>();
        result->context = ctx;
        result->owner = this;
        return result;
    }
    catch (const Exception & e)
    {
        /// Restore any settings the INSERT already applied (the non-exception
        /// failure path does the same); otherwise they leak on client_context
        /// for all subsequent statements.
        restoreSettingsAfterInsertStream();
        streaming_insert_context.reset();
        return std::make_unique<CHDB::InsertStreamResult>(getExceptionMessage(e, print_stack_trace));
    }
    catch (...)
    {
        restoreSettingsAfterInsertStream();
        streaming_insert_context.reset();
        return std::make_unique<CHDB::InsertStreamResult>(getCurrentExceptionMessage(print_stack_trace));
    }
}

void ChdbClient::restoreSettingsAfterInsertStream()
{
    if (insert_stream_saved_settings)
    {
        client_context->setSettings(*insert_stream_saved_settings);
        insert_stream_saved_settings.reset();
        if (connection)
            connection->setFormatSettings(getFormatSettings(client_context));
    }
}

void ChdbClient::runInsertStreamWorker(const CHDB::InsertStreamContextPtr & ctx)
{
    auto signal_init = [&](const String & err)
    {
        if (!ctx->init_signaled)
        {
            ctx->init_signaled = true;
            ctx->init_promise.set_value(err);
        }
    };

    try
    {
        /// No ThreadStatus here: the worker runs on a global-pool thread and
        /// startThreadFromGlobalPool already constructed one for it. A second one trips
        /// chassert(!current_thread) in its constructor, and where the assert is compiled
        /// out it is worse -- the inner object's destructor clears current_thread while the
        /// pool's own ThreadStatus is still alive, so the thread finishes its work with no
        /// thread status at all and loses memory accounting and query attribution.
        if (ctx->thread_group)
            DB::CurrentThread::attachToGroupIfDetached(ctx->thread_group);

        auto * local_connection = static_cast<LocalConnection *>(connection.get());
        auto * insert_ast = ctx->parsed_query->as<ASTInsertQuery>();

        /// Send the INSERT (without data); the engine sets up a pushing pipeline.
        connection->sendQuery(
            connection_parameters.timeouts,
            ctx->full_query,
            query_parameters,
            client_context->getCurrentQueryId(),
            query_processing_stage,
            &client_context->getSettingsRef(),
            &client_context->getClientInfo(),
            /*with_pending_data*/ true,
            /*external_roles*/ {},
            [](const Progress &) {});

        Block sample;
        ColumnsDescription columns;
        /// false: return at the first Data packet, as before; upstream passes false for local connections too.
        if (!receiveSampleBlock(sample, columns, ctx->parsed_query, /*wait_for_timezone_update=*/ false))
        {
            /// receiveSampleBlock stored the real cause in server_exception (via
            /// onReceiveExceptionFromServer) but, unlike the query paths, does not
            /// format it into getErrorMsg() — so surface server_exception here
            /// instead of dropping it for a generic message (issue #612). The
            /// generic fallback only applies when the engine reported nothing.
            String reason = getErrorMsg();
            if (reason.empty())
            {
                /// Mirror executeInsertStreamingInit's catch pattern: format a
                /// known DB::Exception without a stack trace, and reserve the
                /// stack-trace fallback for truly unknown exceptions.
                try
                {
                    processError("receiveSampleBlock");
                }
                catch (const Exception & e)
                {
                    reason = getExceptionMessage(e, print_stack_trace);
                }
                catch (...)
                {
                    reason = getCurrentExceptionMessage(print_stack_trace);
                }
            }
            signal_init(reason.empty()
                ? String("Streaming INSERT initialization failed (no error reported by the engine)")
                : reason);
            ctx->worker_done = true;
            return;
        }

        setInsertionTable(*insert_ast);
        ctx->sample = sample;
        ctx->columns = columns;
        ctx->rows_written = local_connection->getCHDBProgress().written_rows;
        ctx->bytes_written = local_connection->getCHDBProgress().written_bytes;

        const auto & settings = client_context->getSettingsRef();
        auto source = client_context->getInputFormat(
            ctx->format,
            *ctx->queue_buf,
            ctx->sample,
            settings[Setting::max_insert_block_size],
            std::nullopt,
            settings[Setting::max_insert_block_size_bytes],
            settings[Setting::min_insert_block_size_rows],
            settings[Setting::min_insert_block_size_bytes]);

        Pipe pipe(source);
        if (ctx->columns.hasDefaults())
        {
            pipe.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<AddingDefaultsTransform>(header, ctx->columns, *source, client_context);
            });
        }

        QueryPipeline pipeline(std::move(pipe));
        pipeline.setConcurrencyControl(false);
        PullingPipelineExecutor executor(pipeline);

        /// Setup succeeded; unblock executeInsertStreamingInit().
        signal_init("");

        Block block;
        while (executor.pull(block))
        {
            if (ctx->cancelled)
            {
                executor.cancel();
                break;
            }
            if (!block.empty())
                connection->sendData(block, "", false);
        }

        if (!ctx->cancelled)
        {
            connection->sendData({}, "", false);
            /// The parsed query lets upstream's loop route the result of `INSERT ... RETURNING`.
            receiveEndOfQueryForInsert(ctx->parsed_query);
        }
    }
    catch (...)
    {
        ctx->error = std::current_exception();
        try
        {
            ctx->error_message = getCurrentExceptionMessage(print_stack_trace);
        }
        catch (...)
        {
        }
        /// Release-store after writing error/error_message so a reader that
        /// observes error_set (acquire) sees them fully written.
        ctx->error_set.store(true, std::memory_order_release);
        signal_init(ctx->error_message.empty() ? String("Streaming insert failed") : ctx->error_message);
    }
    /// Close the queue on the way out (idempotent). Critical on the error
    /// path: the producer may be blocked in a full-queue push, and with the
    /// worker gone nobody would ever pop — without this, a worker failure
    /// (e.g. MEMORY_LIMIT_EXCEEDED) deadlocks the appending thread. After
    /// finish(), a blocked push returns false and append reports the error.
    ctx->queue_buf->finish();
    ctx->worker_done = true;
}

bool ChdbClient::executeInsertStreamingAppend(void * insert_stream, const char * data, size_t len)
{
    CHDB::InsertStreamContextPtr ctx;
    {
        std::lock_guard<std::mutex> lock(client_mutex);
        auto * res = reinterpret_cast<CHDB::InsertStreamResult *>(insert_stream);
        if (!res || !res->context)
            return false;
        ctx = std::static_pointer_cast<CHDB::InsertStreamContext>(res->context);
        /// Only the atomic flag is safe to read concurrently with the worker;
        /// ctx->error/error_message are non-atomic and must not be touched here.
        if (ctx->error_set.load(std::memory_order_acquire) || ctx->worker_done.load())
            return false;
    }
    /// Push outside the lock: append() may block on backpressure while the
    /// worker concurrently drains the queue.
    if (!ctx->queue_buf->append(data, len))
        return false;
    return !ctx->error_set.load(std::memory_order_acquire);
}

CHDB::QueryResultPtr ChdbClient::executeInsertStreamingDone(void * insert_stream)
{
    auto * res = reinterpret_cast<CHDB::InsertStreamResult *>(insert_stream);
    CHDB::InsertStreamContextPtr ctx =
        (res && res->context) ? std::static_pointer_cast<CHDB::InsertStreamContext>(res->context) : nullptr;
    if (!ctx)
        return std::make_unique<CHDB::MaterializedQueryResult>(res ? res->getError() : "Invalid insert stream");

    if (ctx->finalized.exchange(true))
        return std::make_unique<CHDB::MaterializedQueryResult>(
            res->getError().empty() ? String("Insert stream already finalized") : res->getError());

    /// Signal EOF and let the worker drain + finalize. Do not hold client_mutex
    /// across the join.
    ctx->queue_buf->finish();
    if (ctx->worker.joinable())
        ctx->worker.join();

    std::lock_guard<std::mutex> lock(client_mutex);

    /// Guard the connection like the USE_PYTHON block below: if teardown reset
    /// it before we acquired the lock, report zero progress instead of crashing.
    auto * local_connection = static_cast<LocalConnection *>(connection.get());
    uint64_t rows_written = 0;
    uint64_t bytes_written = 0;
    if (local_connection)
    {
        rows_written = local_connection->getCHDBProgress().written_rows - ctx->rows_written;
        bytes_written = local_connection->getCHDBProgress().written_bytes - ctx->bytes_written;
    }
    double elapsed = getElapsedTime();

    /// The worker has been joined (happens-before), so reading error/error_message
    /// is safe here. Treat a set exception_ptr (or error_set) as failure even when
    /// error_message ended up empty (e.g. getCurrentExceptionMessage threw).
    const bool failed = ctx->error_set.load(std::memory_order_acquire) || static_cast<bool>(ctx->error);
    String err = ctx->error_message;
    if (failed && err.empty())
        err = "Streaming insert failed";

    restoreSettingsAfterInsertStream();
    streaming_insert_context.reset();
#if USE_PYTHON
    if (connection)
    {
        local_connection->resetQueryContext();
    }
#endif

    if (failed)
    {
        res->setError(err);
        return std::make_unique<CHDB::MaterializedQueryResult>(err);
    }

    return std::make_unique<CHDB::MaterializedQueryResult>(
        nullptr, elapsed, 0, 0, 0, 0, rows_written, bytes_written);
}

void ChdbClient::cancelInsertStream(void * insert_stream)
{
    auto * res = reinterpret_cast<CHDB::InsertStreamResult *>(insert_stream);
    CHDB::InsertStreamContextPtr ctx =
        (res && res->context) ? std::static_pointer_cast<CHDB::InsertStreamContext>(res->context) : nullptr;
    if (!ctx)
        return;

    if (ctx->finalized.exchange(true))
        return;

    ctx->cancelled = true;
    if (connection)
    {
        try
        {
            connection->sendCancel();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }
    ctx->queue_buf->finish();
    if (ctx->worker.joinable())
        ctx->worker.join();

    std::lock_guard<std::mutex> lock(client_mutex);
    restoreSettingsAfterInsertStream();
    cancelInsertStreamWithoutLock();
}

void ChdbClient::cancelInsertStreamWithoutLock()
{
    if (streaming_insert_context)
    {
        streaming_insert_context.reset();
#if USE_PYTHON
        if (connection)
        {
            auto * local_connection = static_cast<LocalConnection *>(connection.get());
            local_connection->resetQueryContext();
        }
#endif
    }
}

namespace
{

/// Where a parsed statement stops and the next one may begin.
///
/// For everything but an INSERT carrying its rows in the query text, the
/// parser has already left `parsed_end` in the right place. An INSERT stops
/// the parser at the first byte of the data, and the data is in whatever
/// format the statement named, so finding its end means reading it the way the
/// engine would. This mirrors ClientBase's own multi-query split; classifying
/// a batch differently from how the client would run it is the one thing this
/// must not do.
const char * findStatementEnd(const IAST & ast, const char * parsed_end, const char * all_queries_end)
{
    const auto * insert = ast.as<ASTInsertQuery>();
    /// `EXPLAIN INSERT ... VALUES ...` carries its rows the same way.
    if (!insert)
    {
        if (const auto * explain = ast.as<ASTExplainQuery>(); explain && explain->getExplainedQuery())
            insert = explain->getExplainedQuery()->as<ASTInsertQuery>();
    }
    if (!insert || !insert->data)
        return parsed_end;

    if (insert->format == "Values")
    {
        ReadBufferFromMemory data_in(insert->data, all_queries_end - insert->data);
        skipBOMIfExists(data_in);
        do
        {
            skipWhitespaceAndSQLComments(data_in);
            if (data_in.eof() || *data_in.position() == ';')
                break;
        } while (ValuesBlockInputFormat::skipToNextRow(&data_in, 1, 0));
        return insert->data + data_in.count();
    }

    /// Any other format is arbitrary bytes in which a `;` may well be data, so
    /// the client's convention is that a blank line ends the statement.
    const auto blank_line = std::string_view(insert->data, all_queries_end - insert->data).find("\n\n");
    return blank_line == std::string_view::npos ? all_queries_end : insert->data + blank_line;
}

}

void ChdbClient::analyzeQuery(
    const char * sql, size_t sql_len, std::string_view target_database, chdb_query_analysis_v1 & out)
{
    out.statement_count = 0;
    out.flags = 0;
    out.query_class = CHDB_QUERY_UNKNOWN;

    if (!sql || sql_len == 0)
        return;

    std::lock_guard<std::mutex> lock(client_mutex);

    const String text(sql, sql_len);
    const char * pos = text.data();
    const char * const end = pos + text.size();

    auto result = CHDB_QUERY_READ_ONLY;
    size_t statements = 0;
    bool has_secrets = false;
    bool writes_only_target = true;
    bool changes_lifecycle = false;

    try
    {
        const Settings & settings = client_context->getSettingsRef();
        const auto max_parser_depth = static_cast<uint32_t>(settings[Setting::max_parser_depth]);
        const auto max_parser_backtracks = static_cast<uint32_t>(settings[Setting::max_parser_backtracks]);
        /// Resolving an unqualified name is the difference between
        /// `INSERT INTO wasm_modules` being a table write and being a write
        /// into `system`; only the connection knows which.
        const String current_database = client_context->getCurrentDatabase();
        const String target(target_database);

        while (pos < end)
        {
            /// Step over the separators and any comment between statements, so
            /// that a trailing `;` or `-- note` is end of input rather than a
            /// statement that fails to parse.
            Tokens separators(pos, end);
            IParser::Pos separator_iterator(separators, max_parser_depth, max_parser_backtracks);
            while (separator_iterator.isValid() && separator_iterator->type == TokenType::Semicolon)
                ++separator_iterator;

            pos = separator_iterator->begin;
            if (pos >= end)
                break;

            ASTPtr ast = parseQuery(pos, end, settings, /*allow_multi_statements=*/true);
            if (!ast)
                return;

            statements += CHDB::countExecutableStatements(*ast);
            result = CHDB::combineQueryClass(result, CHDB::classifyStatement(*ast, current_database));
            has_secrets |= CHDB::statementHasSecrets(*ast);
            changes_lifecycle |= CHDB::changesDatabaseLifecycle(*ast);
            writes_only_target &= CHDB::writesOnlyToDatabase(*ast, target, current_database);

            pos = findStatementEnd(*ast, pos, end);
        }
    }
    catch (...)
    {
        /// SQL we cannot parse is SQL we cannot vouch for, and nothing was
        /// proven about it -- leave the report at its refusing default.
        return;
    }

    if (statements == 0)
        return;

    out.statement_count = static_cast<uint32_t>(statements);
    out.query_class = static_cast<uint32_t>(result);
    if (has_secrets)
        out.flags |= CHDB_QUERY_HAS_SECRETS;
    if (changes_lifecycle)
        out.flags |= CHDB_QUERY_CHANGES_DATABASE_LIFECYCLE;
    if (writes_only_target && !target_database.empty())
        out.flags |= CHDB_QUERY_WRITES_ONLY_TARGET_DATABASE;
}

} // namespace DB
