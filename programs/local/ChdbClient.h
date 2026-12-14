#pragma once

#include <Client/ClientBase.h>
#include <Client/LocalConnection.h>
#include <Interpreters/Session.h>
#include <Interpreters/StorageID.h>
#include <Storages/IStorage_fwd.h>
#include <Common/Config/ConfigProcessor.h>
#include <Core/Names.h>
#include "chdb.h"
#include "QueryResult.h"
#include "StreamingInsert.h"

#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

namespace DB
{
class EmbeddedServer;
struct TemporaryTableHolder;

/**
 * ChdbClient - Client for executing queries in chDB
 *
 * Designed for chDB's embedded use case and inherits from ClientBase
 * to reuse all query execution logic.
 * Each client has its own LocalConnection.
 * Holds a reference to EmbeddedServer (lifecycle managed by getInstance/releaseInstance).
 */
class ChdbClient : public ClientBase
{
public:
    /// argc/argv are the connection's command-line style arguments. Arguments
    /// naming a query-level setting (--max_threads=4, --final, ...) are applied
    /// to this client's session only, so concurrent connections to the same
    /// path keep isolated settings; server-level options are consumed once by
    /// EmbeddedServer when it boots.
    static std::unique_ptr<ChdbClient> create(EmbeddedServer & server_ref, int argc = 0, char ** argv = nullptr);

    explicit ChdbClient(EmbeddedServer & server_ref, int argc = 0, char ** argv = nullptr);
    ~ChdbClient() override;

    CHDB::QueryResultPtr executeMaterializedQuery(const char * query, size_t query_len, const char * format, size_t format_len);

    /// dataframe_over_chunks: what streaming iterate returns for chunk-collect
    /// queries in Python builds — a pandas DataFrame (Python send_query) or
    /// raw chunks (Arrow C Data / ADBC).
    CHDB::QueryResultPtr executeStreamingInit(
        const char * query, size_t query_len, const char * format, size_t format_len, bool dataframe_over_chunks = true);

    CHDB::QueryResultPtr executeStreamingIterate(void * streaming_result, bool is_canceled = false);

    void cancelStreamingQuery(void * streaming_result);

    bool hasStreamingQuery() const;

    /// Streaming INSERT (write side, mirror of the streaming-read methods above).
    /// Init sends the INSERT query, captures the target structure, and spawns a
    /// worker thread that pulls parsed blocks from a caller-fed QueueReadBuffer
    /// and pushes them into the engine. Returns an InsertStreamResult handle
    /// (never null; carries an error message on init failure).
    CHDB::QueryResultPtr executeInsertStreamingInit(
        const char * query, size_t query_len, const char * format, size_t format_len);

    /// Enqueue a chunk of raw, FORMAT-encoded bytes. Returns false on error
    /// (e.g. the worker already failed); the error is surfaced by
    /// executeInsertStreamingDone() (and the C ABI chdb_stream_insert_error()).
    bool executeInsertStreamingAppend(void * insert_stream, const char * data, size_t len);

    /// Signal end-of-input, join the worker, and return a MaterializedQueryResult
    /// carrying rows_written/bytes_written/elapsed (or the engine error).
    CHDB::QueryResultPtr executeInsertStreamingDone(void * insert_stream);

    /// Abort the INSERT (CH-default semantics: no special rollback) and join.
    void cancelInsertStream(void * insert_stream);

    /// What `sql` would do, decided by this connection's parser and parser
    /// settings without executing anything. Fills `out` with the class, the
    /// number of executable statements, and the flags described in chdb.h.
    ///
    /// `target_database` is the database the caller considers its own; an
    /// empty view means "do not judge containment", and the
    /// WRITES_ONLY_TARGET_DATABASE flag is then never set. Unqualified names
    /// resolve through this connection's current database, the way execution
    /// would resolve them.
    ///
    /// Text that fails to parse yields UNKNOWN, a count of zero and no flags.
    void analyzeQuery(
        const char * sql, size_t sql_len, std::string_view target_database, chdb_query_analysis_v1 & out);

    /// chdb_set(): `SET key = value` on this connection; null resets a setting or removes a
    /// param_<name>. Throws, leaving the connection unchanged, if the key or value is rejected.
    void setConnectionSetting(const String & key, const String * value);

    /// chdb_get(): the value getSetting(key) returns, or that of param_<name>; false if none.
    bool getConnectionSetting(const String & key, String & value) const;

    size_t getStorageRowsRead() const;
    size_t getStorageBytesRead() const;

    /// chdb_register_table(): adds a temporary table of this connection's session, made by
    /// `creator`. Throws, adding nothing, if the session has a temporary table with the name.
    void addTemporaryTable(const String & name, const std::function<StoragePtr(const StorageID &)> & creator);

    /// chdb_unregister_table(): takes a temporary table that `accept`s out of the session and returns
    /// it, or returns null. Dropping the holder drops the table, so the caller does it outside the lock.
    std::shared_ptr<TemporaryTableHolder> takeTemporaryTable(const String & name, const std::function<bool(const IStorage &)> & accept);

    /// Binds per-call parameters ({name:Type}) to the queries this thread runs on `client`; returns
    /// the previous binding. Each execute applies them over the connection's own under client_mutex
    /// and restores them before releasing it, so no other call sees them.
    using CallQueryParameters = std::pair<const ChdbClient *, const NameToNameMap *>;
    static CallQueryParameters setCallQueryParameters(CallQueryParameters call);

#if USE_PYTHON
    /// Prefill Python(name) bindings for a query issued on this thread; the
    /// returned token is stashed thread-locally and consumed by the execute
    /// call that follows on the same thread (takePythonTablesBindToken).
    void findQueryableObjFromPyCache(const String & query_str) const;
#endif

protected:
    void connect() override;
    Poco::Util::LayeredConfiguration & getClientConfiguration() override;
    void processError(std::string_view query) const override;
    String getName() const override { return "chdb"; }
    bool isEmbeeddedClient() const override { return false; }

    void printHelpMessage(const OptionsDescription &) override {}
    void addExtraOptions(OptionsDescription &) override {}
    void processOptions(const OptionsDescription &, const CommandLineOptions &,
                       const std::vector<Arguments> &, const std::vector<Arguments> &) override {}
    void processConfig() override {}
    void setupSignalHandler() override {}

private:
    void cleanup();
    void authenticate(int argc, char ** argv);
    void applyCmdSettings(int argc, char ** argv);
    void takeResultSchema(CHDB::QueryResult & res);

    struct ReplacedQueryParameter
    {
        String name;
        std::optional<String> previous;
    };
    using ReplacedQueryParameters = std::vector<ReplacedQueryParameter>;
    ReplacedQueryParameters applyCallQueryParameters();
    void restoreCallQueryParameters(const ReplacedQueryParameters & replaced);
    bool parseQueryTextWithOutputFormat(const String & query, const String & format);
    void cancelStreamingQueryWithoutLock(void * streaming_result);

    /// Runs on the worker thread: drives the INSERT pipeline to completion,
    /// pulling from ctx->queue_buf and pushing blocks into the connection.
    void runInsertStreamWorker(const CHDB::InsertStreamContextPtr & ctx);
    void cancelInsertStreamWithoutLock();

    /// Restores the connection settings saved by executeInsertStreamingInit
    /// (which applies the INSERT's SETTINGS clause + forces non-parallel
    /// parsing onto client_context). Mirrors ClientBase's old_settings
    /// SCOPE_EXIT so statement-level SETTINGS never leak past the stream.
    void restoreSettingsAfterInsertStream();

    EmbeddedServer & server;
    std::unique_ptr<Session> session;
    ConfigurationPtr configuration;
    Poco::AutoPtr<Poco::Util::LayeredConfiguration> layered_configuration;
    std::unique_ptr<ReadBufferFromFile> input;
#if USE_PYTHON
    std::shared_ptr<CHDB::PythonTableCache> python_table_cache;
#endif
    CHDB::InsertStreamContextPtr streaming_insert_context;
    /// Connection settings snapshot taken before applying the streaming
    /// INSERT's SETTINGS clause; restored by restoreSettingsAfterInsertStream().
    std::unique_ptr<Settings> insert_stream_saved_settings;
    mutable std::mutex client_mutex;
    /// The restrict_local_filesystem_access connection option, fixed for the connection's lifetime.
    bool restrict_local_filesystem_access = false;
    /// Whether the connection logged in with the user or password option.
    bool has_credentials = false;
};

} // namespace DB
