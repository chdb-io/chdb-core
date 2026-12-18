#include "EmbeddedServer.h"
#include "ForkGuard.h"
#include "InstancePaths.h"
#include "LocalFilesystemRestriction.h"
#include <Core/Settings.h>
#include "ChdbSettingsOverrides.h"

#include "ChunkCollectorOutputFormat.h"
#if USE_PYTHON
#include "TableFunctionPython.h"
#endif
#if !defined(OS_WASM)
#include "StorageArrowStream.h"
#include "TableFunctionArrowStream.h"
#endif
#include <Formats/FormatFactory.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Storages/StorageFactory.h>

#include <algorithm>
#include <utility>
#include <Common/FieldVisitorToString.h>
#include <Poco/Util/MapConfiguration.h>
#include <unordered_set>
#include <fmt/ranges.h>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <set>
#include <Access/AccessControl.h>
#include <AggregateFunctions/registerAggregateFunctions.h>
#include <Core/ServerUUID.h>
#include <Core/UUID.h>
#include <Databases/DatabaseAtomic.h>
#include <Databases/DatabaseFilesystem.h>
#include <Databases/DatabaseMemory.h>
#include <Databases/DatabaseOverlay.h>
#include <Databases/registerDatabases.h>
#include <Dictionaries/registerDictionaries.h>
#include <Disks/registerDisks.h>
#include <Formats/registerFormats.h>
#include <Functions/UserDefined/ExternalUserDefinedExecutableFunctionsLoader.h>
#include <Functions/UserDefined/IUserDefinedSQLObjectsStorage.h>
#include <Functions/registerFunctions.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromString.h>
#include <IO/SharedThreadPools.h>
#include <Common/SQLDefinedHandlers/SQLDefinedHandlersFactory.h>
#include <Storages/StreamingStorageRegistry.h>
#include <Interpreters/FileCache/FileCacheFactory.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/JIT/CompiledExpressionCache.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/SecretArgumentsRegistry.h>
#include <Interpreters/SystemLog.h>
#include <Interpreters/loadMetadata.h>
#include <Interpreters/registerInterpreters.h>
#include <Loggers/OwnFormattingChannel.h>
#include <Loggers/OwnPatternFormatter.h>
#include <Loggers/OwnSplitChannel.h>
#include <Parsers/registerParsers.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MaterializedView/RefreshSet.h>
#include <Storages/System/attachInformationSchemaTables.h>
#include <Storages/System/attachSystemTables.h>
#include <Storages/registerStorages.h>
#include <TableFunctions/registerTableFunctions.h>
#include <WindowFunctions/registerWindowFunctions.h>
#include <base/argsToConfig.h>
#include <base/getMemoryAmount.h>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>
#include <boost/program_options/options_description.hpp>
#if !defined(OS_WINDOWS)
#include <sys/resource.h>
#endif
#include <base/pathToString.h>
#include <Common/getUserHomePath.h>
#include <unistd.h>
#include <Poco/Logger.h>
#include <Poco/NullChannel.h>
#include <Poco/SimpleFileChannel.h>
#include <Poco/String.h>
#include <Poco/Util/XMLConfiguration.h>
#include <Common/Config/ConfigProcessor.h>
#include <Common/Config/getLocalConfigPath.h>
#include <Common/CurrentMetrics.h>
#if USE_JEMALLOC
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#endif
#include <Common/ErrorHandlers.h>
#include <Common/escapeForFileName.h>
#include <Common/EventNotifier.h>
#include <Common/Exception.h>
#include <Common/IMemoryReleasableCache.h>
#include <Common/Macros.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/PoolId.h>
#include <Common/TLDListsHolder.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadStatus.h>
#include <Common/filesystemHelpers.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/SignalHandlers.h>
#include <Common/StackTrace.h>
#if defined(OS_WINDOWS)
#include <Poco/Net/Net.h>
#include <mutex>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabasesCommon.h>
#include <Parsers/ASTCreateQuery.h>
#endif

#include "config.h"

#if USE_AZURE_BLOB_STORAGE
#    include <azure/storage/common/internal/xml_wrapper.hpp>
#endif

bool chdb_embedded_server_initialized = false;
extern std::atomic<bool> g_memory_tracking_disabled;

namespace fs = std::filesystem;

namespace CurrentMetrics
{
extern const Metric MemoryTracking;
}

namespace DB
{

namespace Setting
{
extern const SettingsBool allow_introspection_functions;
#if defined(OS_WINDOWS)
extern const SettingsBool fsync_metadata;
#endif
extern const SettingsBool implicit_select;
extern const SettingsLocalFSReadMethod storage_file_read_method;
}

namespace ServerSetting
{
extern const ServerSettingsUInt32 allow_feature_tier;
extern const ServerSettingsDouble cache_size_to_ram_max_ratio;
extern const ServerSettingsString columns_cache_policy;
extern const ServerSettingsDouble columns_cache_free_memory_ratio;
extern const ServerSettingsUInt64 columns_cache_history_window_ms;
extern const ServerSettingsDouble columns_cache_size_ratio;
extern const ServerSettingsDouble columns_cache_size_to_ram_ratio;
extern const ServerSettingsUInt64 compiled_expression_cache_elements_size;
extern const ServerSettingsUInt64 compiled_expression_cache_size;
extern const ServerSettingsUInt64 database_catalog_drop_table_concurrency;
extern const ServerSettingsString default_database;
extern const ServerSettingsBool enable_gpu;
extern const ServerSettingsString index_mark_cache_policy;
extern const ServerSettingsUInt64 index_mark_cache_size;
extern const ServerSettingsDouble index_mark_cache_size_ratio;
extern const ServerSettingsString index_uncompressed_cache_policy;
extern const ServerSettingsUInt64 index_uncompressed_cache_size;
extern const ServerSettingsDouble index_uncompressed_cache_size_ratio;
extern const ServerSettingsString vector_similarity_index_cache_policy;
extern const ServerSettingsUInt64 vector_similarity_index_cache_size;
extern const ServerSettingsUInt64 vector_similarity_index_cache_max_entries;
extern const ServerSettingsDouble vector_similarity_index_cache_size_ratio;
extern const ServerSettingsString text_index_tokens_cache_policy;
extern const ServerSettingsUInt64 text_index_tokens_cache_size;
extern const ServerSettingsUInt64 text_index_tokens_cache_max_entries;
extern const ServerSettingsDouble text_index_tokens_cache_size_ratio;
extern const ServerSettingsString text_index_header_cache_policy;
extern const ServerSettingsUInt64 text_index_header_cache_size;
extern const ServerSettingsUInt64 text_index_header_cache_max_entries;
extern const ServerSettingsDouble text_index_header_cache_size_ratio;
extern const ServerSettingsString text_index_postings_cache_policy;
extern const ServerSettingsUInt64 text_index_postings_cache_size;
extern const ServerSettingsUInt64 text_index_postings_cache_max_entries;
extern const ServerSettingsDouble text_index_postings_cache_size_ratio;
extern const ServerSettingsUInt64 io_thread_pool_queue_size;
extern const ServerSettingsUInt64 backups_io_thread_pool_queue_size;
extern const ServerSettingsUInt64 max_backups_io_thread_pool_free_size;
extern const ServerSettingsUInt64 max_backups_io_thread_pool_size;
extern const ServerSettingsString mark_cache_policy;
extern const ServerSettingsUInt64 mark_cache_size;
extern const ServerSettingsDouble mark_cache_size_ratio;
extern const ServerSettingsString iceberg_metadata_files_cache_policy;
extern const ServerSettingsUInt64 iceberg_metadata_files_cache_size;
extern const ServerSettingsUInt64 iceberg_metadata_files_cache_max_entries;
extern const ServerSettingsDouble iceberg_metadata_files_cache_size_ratio;
extern const ServerSettingsString parquet_metadata_cache_policy;
extern const ServerSettingsUInt64 parquet_metadata_cache_size;
extern const ServerSettingsUInt64 parquet_metadata_cache_max_entries;
extern const ServerSettingsDouble parquet_metadata_cache_size_ratio;
extern const ServerSettingsUInt64 max_active_parts_loading_thread_pool_size;
extern const ServerSettingsUInt64 max_io_thread_pool_free_size;
extern const ServerSettingsUInt64 max_io_thread_pool_size;
extern const ServerSettingsUInt64 max_outdated_parts_loading_thread_pool_size;
extern const ServerSettingsUInt64 max_parts_cleaning_thread_pool_size;
extern const ServerSettingsUInt64 max_server_memory_usage;
extern const ServerSettingsDouble max_server_memory_usage_to_ram_ratio;
extern const ServerSettingsUInt64 max_thread_pool_free_size;
extern const ServerSettingsUInt64 max_thread_pool_size;
extern const ServerSettingsUInt64 max_unexpected_parts_loading_thread_pool_size;
extern const ServerSettingsBool jemalloc_enable_background_threads;
extern const ServerSettingsUInt64 jemalloc_max_background_threads_num;
extern const ServerSettingsUInt64 jemalloc_merge_tree_arenas;
extern const ServerSettingsUInt64 mmap_cache_size;
extern const ServerSettingsBool show_addresses_in_stack_traces;
extern const ServerSettingsUInt64 thread_pool_queue_size;
extern const ServerSettingsString uncompressed_cache_policy;
extern const ServerSettingsUInt64 uncompressed_cache_size;
extern const ServerSettingsDouble uncompressed_cache_size_ratio;
extern const ServerSettingsString primary_index_cache_policy;
extern const ServerSettingsUInt64 primary_index_cache_size;
extern const ServerSettingsDouble primary_index_cache_size_ratio;
extern const ServerSettingsString statistics_cache_policy;
extern const ServerSettingsUInt64 statistics_cache_size;
extern const ServerSettingsDouble statistics_cache_size_ratio;
extern const ServerSettingsUInt64 query_cache_max_entry_size_in_bytes;
extern const ServerSettingsUInt64 query_cache_max_entry_size_in_rows;
extern const ServerSettingsString query_condition_cache_policy;
extern const ServerSettingsString unique_key_bitmap_cache_policy;
extern const ServerSettingsString unique_key_sst_reader_cache_policy;
extern const ServerSettingsUInt64 query_condition_cache_size;
extern const ServerSettingsDouble query_condition_cache_size_ratio;
extern const ServerSettingsNonZeroUInt64 max_prefixes_deserialization_thread_pool_size;
extern const ServerSettingsUInt64 max_prefixes_deserialization_thread_pool_free_size;
extern const ServerSettingsUInt64 prefixes_deserialization_thread_pool_thread_pool_queue_size;
extern const ServerSettingsUInt64 max_format_parsing_thread_pool_size;
extern const ServerSettingsUInt64 max_format_parsing_thread_pool_free_size;
extern const ServerSettingsUInt64 format_parsing_thread_pool_queue_size;
extern const ServerSettingsNonZeroUInt64 ai_function_max_thread_pool_size;
extern const ServerSettingsUInt64 ai_function_max_thread_pool_free_size;
extern const ServerSettingsUInt64 ai_function_thread_pool_queue_size;
extern const ServerSettingsUInt64 ai_call_result_cache_size;
extern const ServerSettingsUInt64 ai_call_result_cache_ttl;
extern const ServerSettingsUInt64 shutdown_wait_unfinished;
extern const ServerSettingsUInt64 memory_worker_period_ms;
extern const ServerSettingsDouble memory_worker_purge_dirty_pages_threshold_ratio;
extern const ServerSettingsDouble memory_worker_purge_total_memory_threshold_ratio;
extern const ServerSettingsBool memory_worker_correct_memory_tracker;
extern const ServerSettingsUInt64 memory_worker_decay_adjustment_period_ms;
extern const ServerSettingsBool memory_worker_use_cgroup;
}

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int CANNOT_LOAD_CONFIG;
extern const int FILE_ALREADY_EXISTS;
extern const int SUPPORT_IS_DISABLED;
extern const int UNKNOWN_FORMAT;
}

static void applySettingsOverridesForLocal(ContextMutablePtr context)
{
    Settings settings = context->getSettingsCopy();

    settings[Setting::allow_introspection_functions] = true;
    settings[Setting::storage_file_read_method] = LocalFSReadMethod::mmap;
    settings[Setting::implicit_select] = true;

    context->setSettings(settings);
}

EmbeddedServer::~EmbeddedServer()
{
    if (CHDB::isForkedAfterEngineInit())
    {
        (void)memory_worker.release();
        temporary_directory_to_delete.reset();
        return;
    }
    cleanup();
}

void EmbeddedServer::initialize(Poco::Util::Application & self)
{
    CHDB::markEngineInitialized();
    setShuttingDown(false);
#if defined(OS_WINDOWS)
    /// chdb_spec: Winsock needs WSAStartup before any socket call (gethostname included). The
    /// executable does it in main(); the Python module never runs main(), so do it here, once.
    /// It is reference-counted and never undone, which also keeps it alive through teardown.
    static std::once_flag winsock_started;
    std::call_once(winsock_started, [] { Poco::Net::initializeNetwork(); });
#endif

    Poco::Util::Application::initialize(self);

    /// Not the raw `HOME`: on Windows the home directory lives in `USERPROFILE` (see getUserHomePath).
    home_path = getUserHomePath();

    /// Load config files if exists
    std::string config_path;
    /// Decide this before the file layer is merged in: afterwards a <config-file> element inside
    /// an auto-discovered config would be indistinguishable from one the caller passed.
    config_file_passed_explicitly = config().has("config-file");
    if (config_file_passed_explicitly)
        config_path = config().getString("config-file");
    else if (config_path.empty() && fs::exists("config.xml"))
        config_path = "config.xml";
    else if (config_path.empty())
        config_path = getLocalConfigPath(home_path).value_or("");

    if (fs::exists(pathFromString(config_path)))
    {
        ConfigProcessor config_processor(config_path);
        ConfigProcessor::setConfigPath(pathToGenericString(pathFromString(config_path).parent_path()));
        auto loaded_config = config_processor.loadConfig();
        config().add(loaded_config.configuration.duplicate(), PRIO_DEFAULT, false);
    }

    server_settings.loadSettingsFromConfig(config());

#if USE_JEMALLOC
    /// The compiled-in malloc_conf keeps jemalloc background threads OFF
    /// (spawning them while the module is being dlopen'd crashes; see the
    /// Linux chdb_spec in contrib/jemalloc-cmake). Enable them at runtime
    /// instead, mirroring BaseDaemon for clickhouse-server: without them,
    /// dirty-page purging runs synchronously on query threads and serializes
    /// allocation-heavy aggregations on many-core machines.
    Jemalloc::setBackgroundThreads(server_settings[ServerSetting::jemalloc_enable_background_threads]);
    if (auto max_background_threads = server_settings[ServerSetting::jemalloc_max_background_threads_num])
        Jemalloc::setMaxBackgroundThreads(max_background_threads);

    /// Create the dedicated MergeTree metadata arena pool before any parts are loaded, same as
    /// clickhouse-server and clickhouse-local. Without this the `jemalloc_merge_tree_arenas`
    /// server setting is silently ignored in the embedded server.
    JemallocMergeTreeArena::initialize(server_settings[ServerSetting::jemalloc_merge_tree_arenas]);
#endif

    GlobalThreadPool::initialize(
        server_settings[ServerSetting::max_thread_pool_size],
        server_settings[ServerSetting::max_thread_pool_free_size],
        server_settings[ServerSetting::thread_pool_queue_size]);

    static std::once_flag static_thread_pools_constructed;
    std::call_once(static_thread_pools_constructed, []
    {
        /// chdb_spec: construct the static thread pools before the exit teardown below is first
        /// registered: a function-local static constructed after std::atexit() is destroyed
        /// before the handler runs, and the server it destroys still uses them. The
        /// ShutdownTablesThreadPool is otherwise first constructed when tables are shut down,
        /// which with a connection open at exit made the teardown shut them down on a destroyed
        /// pool ("The ShutdownTablesThreadPool is not initialized").
#define CONSTRUCT_STATIC_THREAD_POOL(SUFFIX, NAME, METRIC) (void)get##SUFFIX##ThreadPool();
        APPLY_FOR_STATIC_THREAD_POOLS(CONSTRUCT_STATIC_THREAD_POOL)
#undef CONSTRUCT_STATIC_THREAD_POOL

        /// The same for the singletons ContextSharedPart::shutdown() shuts down, which the start
        /// constructs later (processConfig) or only a query does. With the static library, a
        /// process that returned from main with a connection open crashed in the teardown, in
        /// NamedCollectionFactory::shutdown() on the already destroyed factory.
        (void)NamedCollectionFactory::instance();
        (void)SQLDefinedHandlersFactory::instance();
        (void)FileCacheFactory::instance();
        (void)StreamingStorageRegistry::instance();

#if USE_AZURE_BLOB_STORAGE
        /// See the explanation near the same line in Server.cpp
        GlobalThreadPool::instance().addOnDestroyCallback([] { Azure::Storage::_internal::XmlGlobalDeinitialize(); });
#endif
    });

    /// chdb_spec: register the exit teardown on every engine start, not only the first. A
    /// function-local static constructed after std::atexit() is destroyed before the handler
    /// runs, so with the first start's registration alone, an engine started later and still
    /// open at exit was torn down on statics that the earlier engines had constructed while they
    /// ran and shut down, already destroyed ("mutex lock failed: Invalid argument" on macOS, a
    /// crash at exit after a few restarts on Linux). Every start registers at this early point,
    /// where the first one always did: the deadly-signal handlers the first start installs below
    /// are then still removed before its handler runs, so a crash in that teardown ends the
    /// process at once instead of waiting minutes for a signal listener that cannot answer.
    /// Running the handler more than once is harmless.
    (void)std::atexit([]
    {
        g_memory_tracking_disabled.store(true, std::memory_order_relaxed);
        if (CHDB::isForkedAfterEngineInit())
        {
            /// Never lock instance_mutex, run global_context->shutdown(), join
            /// vanished background/jemalloc threads, or unlink the parent's
            /// status file / temporary DB directory. Abandon static owners of
            /// thread-bearing singletons so C++ static destructors do not
            /// deadlock when exit() continues past atexit handlers.
            (void)global_instance.release();
            DatabaseCatalog::abandonAfterFork();
            EventNotifier::abandonAfterFork();
            NamedCollectionFactory::instance().abandonAfterFork();
            StaticThreadPool::abandonAllAfterFork();
            GlobalThreadPool::abandonAfterFork();
            return;
        }
        /// If a connection is still open at interpreter exit, destroy the server
        /// here, before the global pool teardown, while logging and the statics
        /// its shutdown touches are still alive. Waiting for global_instance's
        /// static destructor is too late: it interleaves with unrelated static
        /// teardown (cross-TU destruction order is unspecified) while worker
        /// threads are still live - the residual SIGSEGV window seen as the
        /// DataStore-suite subprocess crashes on v26.7.
        /// Take ownership under the lock but destroy outside it: the
        /// teardown must not run under instance_mutex, or a teardown
        /// path taking the mutex would self-deadlock and a concurrent
        /// close would block for the whole teardown.
        std::unique_ptr<EmbeddedServer> instance_to_destroy;
        {
            std::lock_guard<std::mutex> exit_lock(instance_mutex);
            client_ref_count = 0;
            instance_to_destroy = std::move(global_instance);
        }
        instance_to_destroy.reset();
        GlobalThreadPool::shutdown();
#if USE_JEMALLOC
        /// The background purge threads the start turned on, as chdb_shutdown() does: this also
        /// runs when the host unloads the library, and they must not outlive its code.
        Jemalloc::setBackgroundThreads(false);
#endif
    });

    getIOThreadPool().initialize(
        server_settings[ServerSetting::max_io_thread_pool_size],
        server_settings[ServerSetting::max_io_thread_pool_free_size],
        server_settings[ServerSetting::io_thread_pool_queue_size]);

    getBackupsIOThreadPool().initialize(
        server_settings[ServerSetting::max_backups_io_thread_pool_size],
        server_settings[ServerSetting::max_backups_io_thread_pool_free_size],
        server_settings[ServerSetting::backups_io_thread_pool_queue_size]);

    const size_t active_parts_loading_threads = server_settings[ServerSetting::max_active_parts_loading_thread_pool_size];
    getActivePartsLoadingThreadPool().initialize(
        active_parts_loading_threads,
        0, // We don't need any threads one all the parts will be loaded
        active_parts_loading_threads);

    const size_t outdated_parts_loading_threads = server_settings[ServerSetting::max_outdated_parts_loading_thread_pool_size];
    getOutdatedPartsLoadingThreadPool().initialize(
        outdated_parts_loading_threads,
        0, // We don't need any threads one all the parts will be loaded
        outdated_parts_loading_threads);

    getOutdatedPartsLoadingThreadPool().setMaxTurboThreads(active_parts_loading_threads);

    const size_t unexpected_parts_loading_threads = server_settings[ServerSetting::max_unexpected_parts_loading_thread_pool_size];
    getUnexpectedPartsLoadingThreadPool().initialize(
        unexpected_parts_loading_threads,
        0, // We don't need any threads one all the parts will be loaded
        unexpected_parts_loading_threads);

    getUnexpectedPartsLoadingThreadPool().setMaxTurboThreads(active_parts_loading_threads);

    const size_t cleanup_threads = server_settings[ServerSetting::max_parts_cleaning_thread_pool_size];
    getPartsCleaningThreadPool().initialize(
        cleanup_threads,
        0, // We don't need any threads one all the parts will be deleted
        cleanup_threads);

    getDatabaseCatalogDropTablesThreadPool().initialize(
        server_settings[ServerSetting::database_catalog_drop_table_concurrency],
        0, // We don't need any threads if there are no DROP queries.
        server_settings[ServerSetting::database_catalog_drop_table_concurrency]);

    getMergeTreePrefixesDeserializationThreadPool().initialize(
        server_settings[ServerSetting::max_prefixes_deserialization_thread_pool_size],
        server_settings[ServerSetting::max_prefixes_deserialization_thread_pool_free_size],
        server_settings[ServerSetting::prefixes_deserialization_thread_pool_thread_pool_queue_size]);

    getFormatParsingThreadPool().initialize(
        server_settings[ServerSetting::max_format_parsing_thread_pool_size],
        server_settings[ServerSetting::max_format_parsing_thread_pool_free_size],
        server_settings[ServerSetting::format_parsing_thread_pool_queue_size]);

    /// As LocalServer does: `AIRequestExecutor` uses the pool without initializing it. (The Iceberg
    /// manifest decode pool initialized here before is gone: manifests are read on the IO pool.)
    getAIRequestThreadPool().initialize(
        server_settings[ServerSetting::ai_function_max_thread_pool_size],
        server_settings[ServerSetting::ai_function_max_thread_pool_free_size],
        server_settings[ServerSetting::ai_function_thread_pool_queue_size]);
}

static DatabasePtr createMemoryDatabaseIfNotExists(ContextPtr context, const String & database_name)
{
    DatabasePtr system_database = DatabaseCatalog::instance().tryGetDatabase(database_name);
    if (!system_database)
    {
        /// TODO: add attachTableDelayed into DatabaseMemory to speedup loading
        system_database = std::make_shared<DatabaseMemory>(database_name, context);
        /// Lock the UUID before attaching the database to avoid assertion failure in addUUIDMapping
        if (UUID uuid = system_database->getUUID(); uuid != UUIDHelpers::Nil)
            DatabaseCatalog::instance().addUUIDMapping(uuid);
        DatabaseCatalog::instance().attachDatabase(database_name, system_database);
    }
    return system_database;
}

/// Whether the `system` database can be created with the `Atomic` engine in `path`, which has no `metadata/system.sql`.
/// A `system` database of the `Memory` engine, used before on the path, keeps the data of the system log tables in real
/// directories in `data/system`, and the `Atomic` engine refuses to load them (it expects symbolic links there). The
/// directories of the configured logs go: their metadata is lost, and removeOrphanedSystemLogData would remove them
/// anyway. Any other one may hold the history of a log configured under another name, so it is left alone, and the
/// `system` database stays in memory, as before.
static bool prepareForPersistentSystemDatabase(const fs::path & path, const Poco::Util::AbstractConfiguration & config, LoggerRawPtr log)
{
    const fs::path system_data_path = path / "data" / DatabaseCatalog::SYSTEM_DATABASE;
    if (!fs::is_directory(system_data_path))
        return true;

    std::unordered_set<String> configured_tables;
    for (const auto & table : getConfiguredSystemLogTables(config))
        if (!table.empty())
            configured_tables.insert(escapeForFileName(table));

    std::vector<fs::path> orphaned_paths;
    for (const auto & entry : fs::directory_iterator(system_data_path))
    {
        if (entry.is_symlink())
            continue;

        if (!configured_tables.contains(pathToString(entry.path().filename())))
        {
            LOG_WARNING(log,
                "The system log tables are not kept between runs, because {} was left by an older version with a "
                "non-persistent `system` database. Move it away to keep the system log tables",
                pathToString(entry.path()));
            return false;
        }
        orphaned_paths.push_back(entry.path());
    }

    for (const auto & orphaned_path : orphaned_paths)
    {
        LOG_INFO(log,
            "Removing orphaned data directory {} left by a system log table of an older version: its metadata was not "
            "kept, so the table has to be created anew",
            pathToString(orphaned_path));

        std::error_code ec;
        fs::remove_all(orphaned_path, ec);
        if (ec)
        {
            LOG_WARNING(log,
                "The system log tables are not kept between runs, because {} cannot be removed: {}",
                pathToString(orphaned_path), ec.message());
            return false;
        }
    }
    return true;
}

#if defined(OS_WINDOWS)
/// chdb_spec: the default database's UUID is normally recovered on reopen from the metadata/default
/// symlink DatabaseAtomic creates. On Windows creating a symbolic link needs Developer Mode or an
/// elevated process; without it the link silently goes missing, and every reopen of a persistent path
/// picked a new UUID - its tables then looked gone. So, as LocalServer does on every platform, record
/// the database in metadata/<name>.sql and read the UUID back from there. Only on Windows for now, so
/// that the layout of existing Linux and macOS paths does not change.

/// The UUID from `metadata/<name>.sql` if it defines an `Atomic` database, otherwise Nil.
static UUID tryReadAtomicDatabaseUUID(const String & name, ContextPtr context)
{
    auto db_disk = context->getDatabaseDisk();
    auto metadata_file_path = pathToGenericString(DatabaseCatalog::getMetadataFilePath(name));
    if (!db_disk->existsFile(metadata_file_path))
        return UUIDHelpers::Nil;

    auto ast = DatabaseOnDisk::parseQueryFromMetadata(nullptr, context, db_disk, metadata_file_path);
    const auto & create = ast->as<const ASTCreateQuery &>();
    if (!create.storage || !create.storage->engine || create.storage->engine->name != "Atomic")
        return UUIDHelpers::Nil;
    return create.uuid;
}

/// Records the database like `CREATE DATABASE` does.
static void writeMissingDatabaseMetadataFile(const IDatabase & database, ContextPtr context)
{
    auto db_disk = context->getDatabaseDisk();
    const String database_name = database.getDatabaseName();
    auto metadata_file_path = pathToGenericString(DatabaseCatalog::getMetadataFilePath(database_name));
    if (db_disk->existsFile(metadata_file_path))
        return;

    String statement = fmt::format(
        "ATTACH DATABASE {} UUID '{}'\nENGINE = Atomic\n", TABLE_WITH_UUID_NAME_PLACEHOLDER, toString(database.getUUID()));
    auto metadata_tmp_file_path = pathToGenericString(DatabaseCatalog::getMetadataTmpFilePath(database_name));
    db_disk->createDirectories(pathToGenericString(DatabaseCatalog::getMetadataDirPath()));
    db_disk->removeFileIfExists(metadata_tmp_file_path);
    writeMetadataFile(
        db_disk,
        /*file_path=*/metadata_tmp_file_path,
        /*content=*/statement,
        /*fsync_metadata=*/context->getSettingsRef()[Setting::fsync_metadata]);
    db_disk->moveFile(metadata_tmp_file_path, metadata_file_path);
}
#endif

static DatabasePtr createClickHouseLocalDatabaseOverlay(const String & name_, ContextPtr context)
{
    auto overlay = std::make_shared<DatabaseOverlay>(name_, context);

    UUID default_database_uuid;

    const fs::path context_path = pathFromString(context->getPath());
    fs::path existing_path_symlink = fs::weakly_canonical(context_path) / "metadata" / "default";
    if (FS::isSymlinkNoThrow(existing_path_symlink))
        default_database_uuid = parse<UUID>(pathToGenericString(FS::readSymlink(existing_path_symlink).filename()));
#if defined(OS_WINDOWS)
    else if (UUID uuid_from_metadata_file = tryReadAtomicDatabaseUUID(name_, context); uuid_from_metadata_file != UUIDHelpers::Nil)
        default_database_uuid = uuid_from_metadata_file;
#endif
    else
        default_database_uuid = UUIDHelpers::generateV4();

    fs::path default_database_metadata_path
        = fs::weakly_canonical(context_path) / "store" / DatabaseCatalog::getPathForUUID(default_database_uuid);

    overlay->registerNextDatabase(std::make_shared<DatabaseAtomic>(name_, pathToGenericString(default_database_metadata_path), default_database_uuid, context));
    overlay->registerNextDatabase(std::make_shared<DatabaseFilesystem>(name_, "", context,
        /// v26.9 added this: true downgrades a missing path to a warning, for the server's own
        /// metadata replay. chdb is not replaying metadata, and v26.7 always threw, so keep that.
        /*is_internal_metadata_replay=*/ false));
    return overlay;
}

/// If path is specified and not empty, will try to setup server environment and load existing metadata
void EmbeddedServer::tryInitPath()
{
    std::string path;

    if (config().has("path"))
    {
        /// User-supplied path.
        path = config().getString("path");
        Poco::trimInPlace(path);

        if (path.empty())
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot work with empty storage path that is explicitly specified"
                " by the --path option. Please check the program options and"
                " correct the --path.");
        }
    }
    else
    {
        /// The user requested to use a temporary path - use a unique path in the system temporary directory
        /// (or in the current dir if a temporary doesn't exist)
        LoggerRawPtr log = &logger();
        std::filesystem::path parent_folder;
        std::filesystem::path default_path;

        try
        {
            /// Try to guess a tmp folder name, and check if it's a directory (throw an exception otherwise).
            parent_folder = std::filesystem::temp_directory_path();
        }
        catch (const fs::filesystem_error & e)
        {
            // The tmp folder doesn't exist? Is it a misconfiguration? Or chroot?
            LOG_DEBUG(log, "Can not get temporary folder: {}", e.what());
            parent_folder = std::filesystem::current_path();

            (void)std::filesystem::is_directory(parent_folder); // checks the path is accessible (may throw on I/O error)
            LOG_DEBUG(log, "Will create working directory inside current directory: {}", pathToString(parent_folder));
        }

        /// we can have another clickhouse-embedded running simultaneously, even with the same PID (for ex. - several dockers mounting the same folder)
        /// or it can be some leftovers from other clickhouse-embedded runs
        /// as we can't accurately distinguish those situations we don't touch any existent folders
        /// we just try to pick some free name for our working folder

        default_path = parent_folder / fmt::format("clickhouse-embedded-{}", UUIDHelpers::generateV4());

        if (fs::exists(default_path))
            throw Exception(
                ErrorCodes::FILE_ALREADY_EXISTS,
                "Unsuccessful attempt to set up the working directory: {} already exists.",
                pathToString(default_path));

        /// The directory can be created lazily during the runtime.
        temporary_directory_to_delete = default_path;

        path = pathToGenericString(default_path);

        LOG_DEBUG(log, "Working directory will be created as needed: {}", path);

        config().setString("path", path);
    }
    fs::create_directories(pathFromString(path));

    /// Lock the directory before anything touches its contents: setupInstancePaths() removes the
    /// leftover `tmp*` files of the temporary storage, and setupUsers() may rewrite the access storage.
    /// Another process that holds the directory may be spilling to those files right now, so an
    /// instance that cannot lock it must fail here, with nothing changed.
    try
    {
        status.emplace(pathToGenericString(pathFromString(path) / "status"), StatusFile::write_full_info);
    }
    catch (Exception & e)
    {
        e.addMessage(
            "A directory can be used by one process at a time. To run concurrent queries on it,"
            " open several connections or sessions with this path inside one process,"
            " or give every process its own path");
        throw;
    }

    /// No limit on temporary data here, unlike clickhouse-local: the engine runs inside the caller's process.
    setupInstancePaths(global_context, config(), pathFromString(path), 0);
}


/// Shutdown cancels running merges and drops the ones not yet scheduled, so record per table what
/// layout work is being abandoned. Must run before setShuttingDown(), which silences logging.
void EmbeddedServer::logMergeTreeStateAtShutdown() const
{
    if (!global_context)
        return;

    auto log = getLogger("EmbeddedServer");
    if (!log->is(Poco::Message::PRIO_INFORMATION))
        return;

    struct RunningMerges
    {
        size_t merges = 0;
        size_t source_parts = 0;
        UInt64 source_bytes = 0;
    };
    std::map<std::pair<String, String>, RunningMerges> running;
    for (const auto & merge : global_context->getMergeList().get())
    {
        auto & entry = running[{merge.database, merge.table}];
        ++entry.merges;
        entry.source_parts += merge.num_parts;
        entry.source_bytes += merge.total_size_bytes_compressed;
    }

    for (const auto & [database_name, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        if (database->isExternal() || database_name == DatabaseCatalog::SYSTEM_DATABASE)
            continue;

        for (auto it = database->getTablesIterator(global_context, {}, true); it->isValid(); it->next())
        {
            const auto * data = dynamic_cast<const MergeTreeData *>(it->table().get());
            if (!data)
                continue;

            const auto parts = data->getDataPartsVectorForInternalUsage();
            std::set<String> partitions;
            for (const auto & part : parts)
                partitions.insert(part->info.getPartitionId());

            const auto merges_it = running.find({database_name, it->name()});
            const RunningMerges merges = merges_it == running.end() ? RunningMerges{} : merges_it->second;
            if (parts.size() <= partitions.size() && merges.merges == 0)
                continue;

            LOG_INFO(
                log,
                "Shutting down {}.{} with {} active parts in {} partitions ({}), {} outdated parts, "
                "cancelling {} running merges over {} parts ({})",
                backQuoteIfNeed(database_name), backQuoteIfNeed(it->name()),
                parts.size(), partitions.size(), ReadableSize(data->getTotalActiveSizeInBytes()),
                data->getOutdatedPartsCount(),
                merges.merges, merges.source_parts, ReadableSize(merges.source_bytes));
        }
    }
}

void EmbeddedServer::cleanup()
{
    if (CHDB::isForkedAfterEngineInit())
        return;

    bool context_cleaned = !global_context;
    try
    {
        logMergeTreeStateAtShutdown();
    }
    catch (...) {}

    /// Mark that we're shutting down to prevent logging operations from
    /// crashing when Poco::Logger's internal data structures are destroyed
    /// (which can happen during Python interpreter exit).
    setShuttingDown();

    /// Clear JIT cache BEFORE shutting down context to avoid use-after-free.
#if USE_EMBEDDED_COMPILER
    try
    {
        if (auto * cache = CompiledExpressionCacheFactory::instance().tryGetCache())
            cache->clear();
    }
    catch (const std::exception & e)
    {
        std::cerr << "Exception clearing JIT cache: " << e.what() << std::endl;
    }
    catch (...) {}
#endif

    try
    {
        EventNotifier::shutdown();
    }
    catch (...) {}

    /// The columns cache goes away with the context; stop resizing it.
    setMemoryReleasableCache(nullptr);
    if (memory_worker)
        memory_worker->setReleasableCache(nullptr);

    try
    {
        if (global_context)
        {
            /// A refresh creates and exchanges tables, so none may run once the databases shut down, as in
            /// LocalServer::cleanup. The metadata is loaded synchronously here, so there is no asynchronous table
            /// load to stop in between. The RefreshSet logs a refresh that does not stop in time; clickhouse-local
            /// exits then, which a library loaded into its host must not do, so the shutdown goes on.
            global_context->getRefreshSet().setRefreshesStopped(true);
            global_context->getRefreshSet().joinBackgroundTasks(
                std::chrono::steady_clock::now() + std::chrono::seconds(server_settings[ServerSetting::shutdown_wait_unfinished]));
            global_context->shutdown();
            /// The tables and the ZooKeeper client are shut down by now, so nothing uses Keeper anymore.
            if (embedded_keeper)
                embedded_keeper->shutdown();
            global_context.reset();
            context_cleaned = true;
        }
    }
    catch (const std::exception & e)
    {
        /// chdb_spec: A failed Context shutdown can leave the catalog alive.
        /// Never hide it as a benign mutex error before the pool teardown.
        /// Use raw stderr: the C++ logger/iostream statics might be gone.
        static constexpr char prefix[] = "Exception in global_context->shutdown(): ";
        (void)::write(STDERR_FILENO, prefix, sizeof(prefix) - 1);
        (void)::write(STDERR_FILENO, e.what(), std::strlen(e.what()));
        (void)::write(STDERR_FILENO, "\n", 1);
        /// chdb_spec: end embedded shutdown failure reporting.
    }
    catch (...)
    {
        static constexpr char message[] = "Unknown exception in global_context->shutdown()\n";
        (void)::write(STDERR_FILENO, message, sizeof(message) - 1);
    }
    last_cleanup_succeeded.store(context_cleaned, std::memory_order_release);

    /// Also when the context failed to shut down: Keeper writes into the locked directory.
    embedded_keeper.reset();

    try
    {
        status.reset();
    }
    catch (...) {}

    /// The next engine may open another path.
    UUID nil_uuid = UUIDHelpers::Nil;
    ServerUUID::set(nil_uuid);

#if defined(OS_WINDOWS)
    /// chdb_spec: release the log files. The logger channels outlive the engine (the next start reuses
    /// or rebuilds them, and a FileChannel reopens its file on the next message), so on POSIX the file
    /// just stays open; Windows does not let anyone delete a file that is open, nor the directory that
    /// holds it, which is often a temporary directory of the caller's. Nothing logs from here on:
    /// setShuttingDown() above silences LOG_*.
    if (config().has("logger.log") || config().has("logger.errorlog"))
    {
        try
        {
            closeLogs(logger());
        }
        catch (...) {}
    }
#endif

    // Delete the temporary directory if needed.
    try
    {
        if (temporary_directory_to_delete)
        {
            fs::remove_all(*temporary_directory_to_delete);
            temporary_directory_to_delete.reset();
        }
    }
    catch (...) {}
}

static ConfigurationPtr getConfigurationFromXMLString(const char * xml_data)
{
    std::stringstream ss{std::string{xml_data}}; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    Poco::XML::InputSource input_source{ss};
    return {new Poco::Util::XMLConfiguration{&input_source}};
}

/// The built-in users XML is a compile-time constant, so parse it once per process rather
/// than once per engine start. chdb starts and stops the engine repeatedly inside one
/// process, and each parse left its Poco name pool behind -- 40,736 bytes per start, the
/// largest single per-start leak LeakSanitizer reports. Sharing one configuration is safe:
/// Context::setUsersConfig() only stores the pointer and hands a const reference to
/// AccessControl, and nothing outside Context reads it back.
static ConfigurationPtr getDefaultUsersConfiguration(const char * xml_data)
{
    static ConfigurationPtr default_users_config = getConfigurationFromXMLString(xml_data);
    return default_users_config;
}


void EmbeddedServer::setupUsers()
{
    static const char * minimal_default_user_xml = "<clickhouse>"
                                                   "    <profiles>"
                                                   "        <default></default>"
                                                   "    </profiles>"
                                                   "    <users>"
                                                   "        <default>"
                                                   "            <password></password>"
                                                   "            <networks>"
                                                   "                <ip>::/0</ip>"
                                                   "            </networks>"
                                                   "            <profile>default</profile>"
                                                   "            <quota>default</quota>"
                                                   "            <named_collection_control>1</named_collection_control>"
                                                   "        </default>"
                                                   "    </users>"
                                                   "    <quotas>"
                                                   "        <default></default>"
                                                   "    </quotas>"
                                                   "</clickhouse>";

    ConfigurationPtr users_config;
    auto & access_control = global_context->getAccessControl();
    access_control.setNoPasswordAllowed(config().getBool("allow_no_password", true));
    access_control.setPlaintextPasswordAllowed(config().getBool("allow_plaintext_password", true));
    /// EXECUTE AS is opt-in: the same keys as AccessControl::setupFromMainConfig, but off unless the config enables it.
    access_control.setImpersonateUserAllowed(config().getBool(
        "access_control_improvements.allow_impersonate_user", config().getBool("allow_impersonate_user", false)));

    /// Before the users config is loaded: its settings profiles may set custom settings.
    /// Mirrors LocalServer::setupUsers (ClickHouse 6c99880936b7).
    if (config().has("custom_settings_prefixes"))
        access_control.setCustomSettingsPrefixes(config().getString("custom_settings_prefixes"));

    if (config().has("config-file") || fs::exists("config.xml"))
    {
        String config_path = config().getString("config-file", "");
        bool has_user_directories = config().has("user_directories");
        const auto config_dir = pathToGenericString(pathFromString(config_path).remove_filename());
        String users_config_path = config().getString("users_config", "");

        if (users_config_path.empty() && has_user_directories)
        {
            users_config_path = config().getString("user_directories.users_xml.path");
            if (pathFromString(users_config_path).is_relative()
                && fs::exists(pathFromString(config_dir) / pathFromString(users_config_path)))
                users_config_path = pathToGenericString(pathFromString(config_dir) / pathFromString(users_config_path));
        }

        if (users_config_path.empty())
            users_config = getDefaultUsersConfiguration(minimal_default_user_xml);
        else
        {
            ConfigProcessor config_processor(users_config_path);
            const auto loaded_config = config_processor.loadConfig();
            users_config = loaded_config.configuration;
        }
    }
    else
        users_config = getDefaultUsersConfiguration(minimal_default_user_xml);
    if (users_config)
    {
        global_context->setUsersConfig(users_config);
        // NamedCollectionUtils::loadIfNot();
    }
    else
        throw Exception(ErrorCodes::CANNOT_LOAD_CONFIG, "Can't load config for users");

    CHDB::addRestrictedLocalFilesystemUser(access_control);
}

int EmbeddedServer::main(const std::vector<std::string> & /*args*/)
try
{
    StackTrace::setShowAddresses(server_settings[ServerSetting::show_addresses_in_stack_traces]);
    std::cout << std::fixed << std::setprecision(3);
    std::cerr << std::fixed << std::setprecision(3);

#if !defined(OS_WINDOWS)
    /// Re-install ClickHouse signal handlers (SA_SIGINFO) after Poco::Application::initialize()
    /// which overwrites them with its own non-SA_SIGINFO handlers.
    /// None on Windows, where faults are reported through SEH (see Common/SignalHandlers.h).
    HandledSignals::instance().setupCommonDeadlySignalHandlers();

    /// Try to increase limit on number of open files. Windows has no such per-process limit.
    {
        rlimit rlim;
        if (getrlimit(RLIMIT_NOFILE, &rlim))
            throw Poco::Exception("Cannot getrlimit");

        if (rlim.rlim_cur < rlim.rlim_max)
        {
            rlim.rlim_cur = config().getUInt("max_open_files", static_cast<unsigned>(rlim.rlim_max));
            int rc = setrlimit(RLIMIT_NOFILE, &rlim);
            if (rc != 0)
                std::cerr << fmt::format(
                    "Cannot set max number of file descriptors to {}. Try to specify max_open_files according to your system limits. "
                    "error: {}",
                    rlim.rlim_cur,
                    errnoToString())
                          << '\n';
        }
    }
#endif

    std::call_once(
        global_register_once_flag,
        []()
        {
            chdb_embedded_server_initialized = true;

            registerInterpreters();
            registerParsers();
            /// Don't initialize DateLUT
            registerFunctions();
            registerAggregateFunctions();
            /// Window functions have a factory of their own (ClickHouse#131687), as in LocalServer.
            registerWindowFunctions();

            registerTableFunctions();
            auto & table_function_factory = TableFunctionFactory::instance();
#if USE_PYTHON
            registerTableFunctionPython(table_function_factory);
#endif
#if !defined(OS_WASM)
            /// Also in Python builds: the ADBC driver's ingest path uses it.
            registerTableFunctionArrowStream(table_function_factory);
#endif

            registerDatabases();
            registerStorages();
            CHDB::registerDataFrameOutputFormat();
#if !defined(OS_WASM)
            auto & storage_factory = StorageFactory::instance();
            registerStorageArrowStream(storage_factory);
#endif

            registerDictionaries();
            /// Without a finder, formatting a query that may carry secrets (an s3() argument, a
            /// dictionary SOURCE, ...) throws LOGICAL_ERROR, as upstream LocalServer installs it too.
            setSecretArgumentsFinder(&SecretArgumentsRegistry::instance());
            registerDisks(/* global_skip_access_check= */ true);
            registerFormats();
            QueryPlanStepRegistry::registerPlanSteps();
        });

    processConfig();
    /// try to load user defined executable functions, throw on error and die
    try
    {
        global_context->loadOrReloadUserDefinedExecutableFunctions(config());
    }
    catch (...)
    {
        tryLogCurrentException(&logger(), "Caught exception while loading user defined executable functions.");
        throw;
    }

#if USE_FUZZING_MODE
    runLibFuzzer();
#endif

    return Application::EXIT_OK;
}
catch (DB::Exception & e)
{
    bool need_print_stack_trace = config().getBool("stacktrace", false);
    auto message = getExceptionMessageForLogging(e, need_print_stack_trace, true);
    std::cerr << message << std::endl;
    error_message_oss << message << '\n';
    auto code = DB::getCurrentExceptionCode();
    return static_cast<UInt8>(code) ? code : 1;
}
catch (...)
{
    error_message_oss << DB::getCurrentExceptionMessage(true) << '\n';
    auto code = DB::getCurrentExceptionCode();
    return static_cast<UInt8>(code) ? code : 1;
}

void EmbeddedServer::processConfig()
{

    auto logging
        = (config().has("logger.console") || config().has("logger.level")
           || config().has("log-level") || config().has("logger.log"));

    /// An explicit log-level wins, then the <logger><level> of a config file, which used to be
    /// overwritten with "trace".
    auto level = config().getString(
        "log-level", config().getString("logger.level", config().getString("send_logs_level", "trace")));
    config().setString("logger", "logger");
    config().setString("logger.level", logging ? level : "fatal");
    buildLoggers(config(), logger(), "clickhouse-embedded");

#if defined(OS_LINUX)
    /// Not in initialize(): buildLoggers() replaces the channel of every existing logger without
    /// synchronization, so a MemoryWorker thread already logging through the old channel could
    /// use it after it is freed. Its constructor also logs, which must respect the configured level.
    MemoryWorkerConfig memory_worker_config{
        .rss_update_period_ms = server_settings[ServerSetting::memory_worker_period_ms],
        .purge_dirty_pages_threshold_ratio = server_settings[ServerSetting::memory_worker_purge_dirty_pages_threshold_ratio],
        .purge_total_memory_threshold_ratio = server_settings[ServerSetting::memory_worker_purge_total_memory_threshold_ratio],
        .correct_tracker = server_settings[ServerSetting::memory_worker_correct_memory_tracker],
        .decay_adjustment_period_ms = server_settings[ServerSetting::memory_worker_decay_adjustment_period_ms],
        .use_cgroup = server_settings[ServerSetting::memory_worker_use_cgroup],
    };
    memory_worker = std::make_unique<MemoryWorker>(memory_worker_config, nullptr);
    memory_worker->start();
#endif

    shared_context = Context::createSharedHolder();
    global_context = Context::createGlobal(shared_context.get());
    global_context->makeGlobalContext();
    global_context->setApplicationType(Context::ApplicationType::LOCAL);

    tryInitPath();

    LoggerRawPtr log = &logger();

    /// Maybe useless
    if (config().has("macros"))
        global_context->setMacros(std::make_unique<Macros>(config(), "macros", log));

    /// Sets external authenticators config (LDAP, Kerberos).
    global_context->setExternalAuthenticatorsConfig(config());

    setupUsers();

    /// Limit on total number of concurrently executing queries.
    /// There is no need for concurrent queries, override max_concurrent_queries.
    global_context->getProcessList().setMaxSize(0);

    size_t max_server_memory_usage = server_settings[ServerSetting::max_server_memory_usage];
    const double max_server_memory_usage_to_ram_ratio = server_settings[ServerSetting::max_server_memory_usage_to_ram_ratio];
    const size_t physical_server_memory = getMemoryAmount();
    const size_t default_max_server_memory_usage = static_cast<size_t>(static_cast<double>(physical_server_memory) * max_server_memory_usage_to_ram_ratio);

    if (max_server_memory_usage == 0)
    {
        max_server_memory_usage = default_max_server_memory_usage;
        LOG_INFO(
            log,
            "Changed setting 'max_server_memory_usage' to {}"
            " ({} available memory * {:.2f} max_server_memory_usage_to_ram_ratio)",
            formatReadableSizeWithBinarySuffix(max_server_memory_usage),
            formatReadableSizeWithBinarySuffix(physical_server_memory),
            max_server_memory_usage_to_ram_ratio);
    }
    else if (max_server_memory_usage > default_max_server_memory_usage)
    {
        max_server_memory_usage = default_max_server_memory_usage;
        LOG_INFO(
            log,
            "Lowered setting 'max_server_memory_usage' to {}"
            " because the system has little few memory. The new value was"
            " calculated as {} available memory * {:.2f} max_server_memory_usage_to_ram_ratio",
            formatReadableSizeWithBinarySuffix(max_server_memory_usage),
            formatReadableSizeWithBinarySuffix(physical_server_memory),
            max_server_memory_usage_to_ram_ratio);
    }

    total_memory_tracker.setHardLimit(max_server_memory_usage);
    total_memory_tracker.setDescription("(total)");
    total_memory_tracker.setMetric(CurrentMetrics::MemoryTracking);

    const double cache_size_to_ram_max_ratio = server_settings[ServerSetting::cache_size_to_ram_max_ratio];
    const size_t max_cache_size = static_cast<size_t>(static_cast<double>(physical_server_memory) * cache_size_to_ram_max_ratio);

    String uncompressed_cache_policy = server_settings[ServerSetting::uncompressed_cache_policy];
    size_t uncompressed_cache_size = server_settings[ServerSetting::uncompressed_cache_size];
    double uncompressed_cache_size_ratio = server_settings[ServerSetting::uncompressed_cache_size_ratio];
    if (uncompressed_cache_size > max_cache_size)
    {
        uncompressed_cache_size = max_cache_size;
        LOG_DEBUG(
            log,
            "Lowered uncompressed cache size to {} because the system has limited RAM",
            formatReadableSizeWithBinarySuffix(uncompressed_cache_size));
    }
    global_context->setUncompressedCache(uncompressed_cache_policy, uncompressed_cache_size, uncompressed_cache_size_ratio);

    if (server_settings[ServerSetting::enable_gpu])
    {
#if USE_GPU
        global_context->setGPU(server_settings);
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The server setting `enable_gpu` is set, but the server is built without GPU support");
#endif
    }

    String mark_cache_policy = server_settings[ServerSetting::mark_cache_policy];
    size_t mark_cache_size = server_settings[ServerSetting::mark_cache_size];
    double mark_cache_size_ratio = server_settings[ServerSetting::mark_cache_size_ratio];
    if (!mark_cache_size)
        LOG_ERROR(log, "Too low mark cache size will lead to severe performance degradation.");
    if (mark_cache_size > max_cache_size)
    {
        mark_cache_size = max_cache_size;
        LOG_DEBUG(
            log, "Lowered mark cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(mark_cache_size));
    }
    global_context->setMarkCache(mark_cache_policy, mark_cache_size, mark_cache_size_ratio);

    /// The columns cache is only filled by queries with `use_columns_cache` enabled; set it up as
    /// clickhouse-local does, or that setting is silently ignored.
    String columns_cache_policy = server_settings[ServerSetting::columns_cache_policy];
    /// Unless configured explicitly, the columns cache is sized relative to the memory of the server.
    size_t columns_cache_size = config().getUInt64("columns_cache_size",
        getDefaultColumnsCacheSize(physical_server_memory, server_settings[ServerSetting::columns_cache_size_to_ram_ratio]));
    double columns_cache_size_ratio = server_settings[ServerSetting::columns_cache_size_ratio];
    if (columns_cache_size > max_cache_size)
    {
        columns_cache_size = max_cache_size;
        LOG_DEBUG(log, "Lowered columns cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(columns_cache_size));
    }
    global_context->setColumnsCache(columns_cache_policy, columns_cache_size, columns_cache_size_ratio);
    /// The cache counts against `max_server_memory_usage`, so it has to be able to give that memory back.
    /// Unregistered in cleanup(), before the context that owns the cache goes away.
    if (auto columns_cache = global_context->getColumnsCache())
    {
        columns_cache->setAutoResizeSettings(
            server_settings[ServerSetting::columns_cache_free_memory_ratio],
            server_settings[ServerSetting::columns_cache_history_window_ms]);
        setMemoryReleasableCache(columns_cache.get());
        if (memory_worker)
            memory_worker->setReleasableCache(columns_cache);
    }

    String index_uncompressed_cache_policy = server_settings[ServerSetting::index_uncompressed_cache_policy];
    size_t index_uncompressed_cache_size = server_settings[ServerSetting::index_uncompressed_cache_size];
    double index_uncompressed_cache_size_ratio = server_settings[ServerSetting::index_uncompressed_cache_size_ratio];
    if (index_uncompressed_cache_size > max_cache_size)
    {
        index_uncompressed_cache_size = max_cache_size;
        LOG_INFO(
            log,
            "Lowered index uncompressed cache size to {} because the system has limited RAM",
            formatReadableSizeWithBinarySuffix(index_uncompressed_cache_size));
    }
    global_context->setIndexUncompressedCache(
        index_uncompressed_cache_policy, index_uncompressed_cache_size, index_uncompressed_cache_size_ratio);

    String index_mark_cache_policy = server_settings[ServerSetting::index_mark_cache_policy];
    size_t index_mark_cache_size = server_settings[ServerSetting::index_mark_cache_size];
    double index_mark_cache_size_ratio = server_settings[ServerSetting::index_mark_cache_size_ratio];
    if (index_mark_cache_size > max_cache_size)
    {
        index_mark_cache_size = max_cache_size;
        LOG_INFO(
            log,
            "Lowered index mark cache size to {} because the system has limited RAM",
            formatReadableSizeWithBinarySuffix(index_mark_cache_size));
    }
    global_context->setIndexMarkCache(index_mark_cache_policy, index_mark_cache_size, index_mark_cache_size_ratio);

    String primary_index_cache_policy = server_settings[ServerSetting::primary_index_cache_policy];
    size_t primary_index_cache_size = server_settings[ServerSetting::primary_index_cache_size];
    double primary_index_cache_size_ratio = server_settings[ServerSetting::primary_index_cache_size_ratio];
    if (primary_index_cache_size > max_cache_size)
    {
        primary_index_cache_size = max_cache_size;
        LOG_INFO(
            log,
            "Lowered primary index cache size to {} because the system has limited RAM",
            formatReadableSizeWithBinarySuffix(primary_index_cache_size));
    }
    global_context->setPrimaryIndexCache(primary_index_cache_policy, primary_index_cache_size, primary_index_cache_size_ratio);

    /// MergeTree reads column statistics through this cache, and system.server_settings
    /// dereferences it, so it has to exist as it does in clickhouse-local.
    String statistics_cache_policy = server_settings[ServerSetting::statistics_cache_policy];
    size_t statistics_cache_size = server_settings[ServerSetting::statistics_cache_size];
    double statistics_cache_size_ratio = server_settings[ServerSetting::statistics_cache_size_ratio];
    if (statistics_cache_size > max_cache_size)
    {
        statistics_cache_size = max_cache_size;
        LOG_INFO(
            log,
            "Lowered statistics cache size to {} because the system has limited RAM",
            formatReadableSizeWithBinarySuffix(statistics_cache_size));
    }
    global_context->setStatisticsCache(statistics_cache_policy, statistics_cache_size, statistics_cache_size_ratio);

    String vector_similarity_index_cache_policy = server_settings[ServerSetting::vector_similarity_index_cache_policy];
    size_t vector_similarity_index_cache_size = server_settings[ServerSetting::vector_similarity_index_cache_size];
    size_t vector_similarity_index_cache_max_count = server_settings[ServerSetting::vector_similarity_index_cache_max_entries];
    double vector_similarity_index_cache_size_ratio = server_settings[ServerSetting::vector_similarity_index_cache_size_ratio];
    if (vector_similarity_index_cache_size > max_cache_size)
    {
        vector_similarity_index_cache_size = max_cache_size;
        LOG_INFO(
            log,
            "Lowered vector similarity index cache size to {} because the system has limited RAM",
            formatReadableSizeWithBinarySuffix(vector_similarity_index_cache_size));
    }
    global_context->setVectorSimilarityIndexCache(
        vector_similarity_index_cache_policy,
        vector_similarity_index_cache_size,
        vector_similarity_index_cache_max_count,
        vector_similarity_index_cache_size_ratio);

    String text_index_tokens_cache_policy = server_settings[ServerSetting::text_index_tokens_cache_policy];
    size_t text_index_tokens_cache_size = server_settings[ServerSetting::text_index_tokens_cache_size];
    size_t text_index_tokens_cache_max_count = server_settings[ServerSetting::text_index_tokens_cache_max_entries];
    double text_index_tokens_cache_size_ratio = server_settings[ServerSetting::text_index_tokens_cache_size_ratio];
    if (text_index_tokens_cache_size > max_cache_size)
    {
        text_index_tokens_cache_size = max_cache_size;
        LOG_INFO(log, "Lowered text index tokens cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(text_index_tokens_cache_size));
    }
    global_context->setTextIndexTokensCache(text_index_tokens_cache_policy, text_index_tokens_cache_size, text_index_tokens_cache_max_count, text_index_tokens_cache_size_ratio);

    String text_index_header_cache_policy = server_settings[ServerSetting::text_index_header_cache_policy];
    size_t text_index_header_cache_size = server_settings[ServerSetting::text_index_header_cache_size];
    size_t text_index_header_cache_max_count = server_settings[ServerSetting::text_index_header_cache_max_entries];
    double text_index_header_cache_size_ratio = server_settings[ServerSetting::text_index_header_cache_size_ratio];
    if (text_index_header_cache_size > max_cache_size)
    {
        text_index_header_cache_size = max_cache_size;
        LOG_INFO(log, "Lowered text index header cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(text_index_header_cache_size));
    }
    global_context->setTextIndexHeaderCache(text_index_header_cache_policy, text_index_header_cache_size, text_index_header_cache_max_count, text_index_header_cache_size_ratio);

    String text_index_postings_cache_policy = server_settings[ServerSetting::text_index_postings_cache_policy];
    size_t text_index_postings_cache_size = server_settings[ServerSetting::text_index_postings_cache_size];
    size_t text_index_postings_cache_max_count = server_settings[ServerSetting::text_index_postings_cache_max_entries];
    double text_index_postings_cache_size_ratio = server_settings[ServerSetting::text_index_postings_cache_size_ratio];
    if (text_index_postings_cache_size > max_cache_size)
    {
        text_index_postings_cache_size = max_cache_size;
        LOG_INFO(log, "Lowered text index posting list cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(text_index_postings_cache_size));
    }
    global_context->setTextIndexPostingsCache(text_index_postings_cache_policy, text_index_postings_cache_size, text_index_postings_cache_max_count, text_index_postings_cache_size_ratio);

    size_t mmap_cache_size = server_settings[ServerSetting::mmap_cache_size];
    if (mmap_cache_size > max_cache_size)
    {
        mmap_cache_size = max_cache_size;
        LOG_INFO(
            log,
            "Lowered mmap file cache size to {} because the system has limited RAM",
            formatReadableSizeWithBinarySuffix(mmap_cache_size));
    }
    global_context->setMMappedFileCache(mmap_cache_size);

#if USE_AVRO
    String iceberg_metadata_files_cache_policy = server_settings[ServerSetting::iceberg_metadata_files_cache_policy];
    size_t iceberg_metadata_files_cache_size = server_settings[ServerSetting::iceberg_metadata_files_cache_size];
    size_t iceberg_metadata_files_cache_max_entries = server_settings[ServerSetting::iceberg_metadata_files_cache_max_entries];
    double iceberg_metadata_files_cache_size_ratio = server_settings[ServerSetting::iceberg_metadata_files_cache_size_ratio];
    if (iceberg_metadata_files_cache_size > max_cache_size)
    {
        iceberg_metadata_files_cache_size = max_cache_size;
        LOG_INFO(
            log,
            "Lowered Iceberg metadata cache size to {} because the system has limited RAM",
            formatReadableSizeWithBinarySuffix(iceberg_metadata_files_cache_size));
    }
    global_context->setIcebergMetadataFilesCache(
        iceberg_metadata_files_cache_policy,
        iceberg_metadata_files_cache_size,
        iceberg_metadata_files_cache_max_entries,
        iceberg_metadata_files_cache_size_ratio);
#endif

#if USE_PARQUET
    /// Initialize Parquet metadata cache (required by input_format_parquet_use_native_reader_v3
    /// which defaults to true in ClickHouse 26.3+; getParquetMetadataCache() throws LOGICAL_ERROR
    /// if this is not initialized before any parquet-over-S3/deltaLake query is executed).
    String parquet_metadata_cache_policy = server_settings[ServerSetting::parquet_metadata_cache_policy];
    size_t parquet_metadata_cache_size = server_settings[ServerSetting::parquet_metadata_cache_size];
    size_t parquet_metadata_cache_max_entries = server_settings[ServerSetting::parquet_metadata_cache_max_entries];
    double parquet_metadata_cache_size_ratio = server_settings[ServerSetting::parquet_metadata_cache_size_ratio];
    if (parquet_metadata_cache_size > max_cache_size)
    {
        parquet_metadata_cache_size = max_cache_size;
        LOG_INFO(
            log,
            "Lowered Parquet metadata cache size to {} because the system has limited RAM",
            formatReadableSizeWithBinarySuffix(parquet_metadata_cache_size));
    }
    global_context->setParquetMetadataCache(parquet_metadata_cache_policy, parquet_metadata_cache_size, parquet_metadata_cache_max_entries, parquet_metadata_cache_size_ratio);
#endif

    String query_condition_cache_policy = server_settings[ServerSetting::query_condition_cache_policy];
    size_t query_condition_cache_size = server_settings[ServerSetting::query_condition_cache_size];
    double query_condition_cache_size_ratio = server_settings[ServerSetting::query_condition_cache_size_ratio];
    query_condition_cache_size = std::min(query_condition_cache_size, max_cache_size);
    global_context->setQueryConditionCache(query_condition_cache_policy, query_condition_cache_size, query_condition_cache_size_ratio);

    /// The AI call result cache, as LocalServer sets it up.
    size_t ai_call_result_cache_size = server_settings[ServerSetting::ai_call_result_cache_size];
    if (ai_call_result_cache_size > max_cache_size)
    {
        ai_call_result_cache_size = max_cache_size;
        LOG_INFO(
            log,
            "Lowered AI call result cache size to {} because the system has limited RAM",
            formatReadableSizeWithBinarySuffix(ai_call_result_cache_size));
    }
    global_context->setAICallResultCache(ai_call_result_cache_size, server_settings[ServerSetting::ai_call_result_cache_ttl]);

    /// Initialize a query result cache which stores nothing in memory. The maximum entry sizes are configured as in the server: they
    /// apply to the query result cache on disk as well, as in clickhouse-local.
    global_context->setQueryResultCache(
        0, 0, server_settings[ServerSetting::query_cache_max_entry_size_in_bytes], server_settings[ServerSetting::query_cache_max_entry_size_in_rows]);

    /// Initialize a dummy UNIQUE KEY delete-bitmap cache.
    global_context->setDeleteBitmapCache(server_settings[ServerSetting::unique_key_bitmap_cache_policy], 0, 0);

    /// The UNIQUE KEY SST reader cache, as LocalServer sets it up; size 0 leaves it off (its readers open the SST directly).
    global_context->setUniqueKeySSTReaderCache(server_settings[ServerSetting::unique_key_sst_reader_cache_policy], 0, 0);

    /// Initialize a dummy encryption header cache (0 size disables it; still needed because
    /// system.server_settings dereferences its getter without a null check).
    global_context->setEncryptionHeaderCache(DEFAULT_ENCRYPTION_HEADER_CACHE_POLICY, 0, 0);

#if USE_AVRO
    /// Initialize a dummy Paimon metadata files cache.
    global_context->setPaimonMetadataFilesCache(DEFAULT_PAIMON_METADATA_CACHE_POLICY, 0, 0, 0);
#endif

    /// Initialize allowed tiers
    global_context->getAccessControl().setAllowTierSettings(server_settings[ServerSetting::allow_feature_tier]);

#if USE_EMBEDDED_COMPILER
    size_t compiled_expression_cache_max_size_in_bytes = server_settings[ServerSetting::compiled_expression_cache_size];
    size_t compiled_expression_cache_max_elements = server_settings[ServerSetting::compiled_expression_cache_elements_size];
    CompiledExpressionCacheFactory::instance().init(compiled_expression_cache_max_size_in_bytes, compiled_expression_cache_max_elements);
#endif

    NamedCollectionFactory::instance().loadIfNot();
    FileCacheFactory::instance().loadDefaultCaches(config(), global_context);
    applySettingsOverridesForLocal(global_context);
    CHDB::applySettingsOverridesForChdb(global_context);
    applyCmdOptions(global_context);

    /// Load global settings from default_profile and system_profile.
    global_context->setDefaultProfiles(config());
    /// We load temporary database first, because projections need it.
    DatabaseCatalog::instance().initializeAndLoadTemporaryDatabase();

    std::string server_default_database = server_settings[ServerSetting::default_database];
    if (!server_default_database.empty())
    {
        DatabasePtr database = createClickHouseLocalDatabaseOverlay(server_default_database, global_context);
        if (UUID uuid = database->getUUID(); uuid != UUIDHelpers::Nil)
            DatabaseCatalog::instance().addUUIDMapping(uuid);
        DatabaseCatalog::instance().attachDatabase(server_default_database, database);
        global_context->setCurrentDatabase(server_default_database);
    }

    if (config().has("path"))
    {
        attachInformationSchema(global_context, *createMemoryDatabaseIfNotExists(global_context, DatabaseCatalog::INFORMATION_SCHEMA));
        attachInformationSchema(
            global_context, *createMemoryDatabaseIfNotExists(global_context, DatabaseCatalog::INFORMATION_SCHEMA_UPPERCASE));

        /// Attaching "automatic" tables in the system database is done after attaching the system database.
        /// Consequently, it depends on whether we load it from the path.
        /// If it is loaded from a user-specified path, we load it as usual. If not, we create it as a memory (ephemeral) database.
        bool attached_system_database = false;

        /// The directory is locked by tryInitPath().
        String path = global_context->getPath();

        /// As in the server, and before Keeper and the tables: the ZooKeeper client names its session node after it,
        /// and KeeperMap its table's replica. A temporary path gets a new one each time.
        ServerUUID::load(pathFromString(path) / "uuid", log);

#if defined(OS_WINDOWS)
        /// See tryReadAtomicDatabaseUUID. With `only-system-tables` the directory is only inspected.
        if (!server_default_database.empty() && !config().has("only-system-tables"))
            writeMissingDatabaseMetadataFile(*DatabaseCatalog::instance().getDatabase(server_default_database), global_context);
#endif

        /// Under the directory lock, and before any table is loaded: KeeperMap tables, even the dropped ones
        /// cleaned up below, need Keeper to have recovered.
        if (EmbeddedKeeper::isRequested(config()))
            embedded_keeper = EmbeddedKeeper::start(global_context, config(), path, !temporary_directory_to_delete);

        /// As in the server: system.zookeeper* with a Keeper configured, system.keeper_* with the embedded Keeper.
        const bool has_zookeeper = global_context->hasZooKeeper();
        const bool has_keeper_server = embedded_keeper != nullptr;

        const bool metadata_exists = fs::exists(pathFromString(path) / "metadata");
        const bool has_system_database_metadata = metadata_exists && fs::exists(pathFromString(path) / "metadata" / "system.sql");

        /// System log tables keep their data in this directory. In a `system` database with the `Memory` engine their
        /// metadata, and with it their history, would be lost when the engine stops. So, as clickhouse-local does, when
        /// system logs are enabled on a persistent path, make the `system` database persistent. Later engines on the
        /// path load it even without system logs enabled, so the history stays queryable.
        const bool persistent_system_database = !has_system_database_metadata && !temporary_directory_to_delete
            && systemLogsRequested() && prepareForPersistentSystemDatabase(pathFromString(path), config(), log);

        /// Before the other databases, like the server does.
        if (has_system_database_metadata || persistent_system_database)
        {
            LoadTaskPtrs load_system_metadata_tasks
                = loadMetadataSystem(global_context, /* async_load_system_database */ false, persistent_system_database);
            waitLoad(TablesLoaderForegroundPoolId, load_system_metadata_tasks);

            attachSystemTablesServer(
                global_context,
                *DatabaseCatalog::instance().tryGetDatabase(DatabaseCatalog::SYSTEM_DATABASE),
                has_zookeeper,
                has_keeper_server);
            attached_system_database = true;
        }

        if (metadata_exists)
        {
            LOG_DEBUG(log, "Loading metadata from {}", path);

            if (!config().has("only-system-tables"))
            {
                DatabaseCatalog::instance().loadMarkedAsDroppedTables();
                DatabaseCatalog::instance().createBackgroundTasks();
                try
                {
                    waitLoad(loadMetadata(global_context));
                }
                catch (const Exception & e)
                {
                    /// The KeeperMap tables of a directory opened with embedded_keeper=1 do not load without it. The hint
                    /// goes first: the message ends with the table's stack trace, which is cut off when it is shown.
                    if (!embedded_keeper)
                        if (String hint = EmbeddedKeeper::reopenHint(e.message(), path, has_zookeeper); !hint.empty())
                            throw Exception(e.code(), "{}. {}", hint, e.message());
                    throw;
                }
                DatabaseCatalog::instance().startupBackgroundTasks();
            }

            LOG_DEBUG(log, "Loaded metadata.");
        }

        /// A fresh persistent path has no metadata directory yet. DDL executed by
        /// the first session can create it, so start the cleanup tasks even when
        /// there was no metadata to load. Otherwise DROP ... SYNC waits forever.
        if (!metadata_exists && !config().has("only-system-tables"))
        {
            DatabaseCatalog::instance().createBackgroundTasks();
            DatabaseCatalog::instance().startupBackgroundTasks();
        }

        if (!attached_system_database)
            attachSystemTablesServer(
                global_context,
                *createMemoryDatabaseIfNotExists(global_context, DatabaseCatalog::SYSTEM_DATABASE),
                has_zookeeper,
                has_keeper_server);

        if (fs::exists(pathFromString(path) / "user_defined"))
            global_context->getUserDefinedSQLObjectsStorage().loadObjects();
    }
    else if (!config().has("no-system-tables"))
    {
        attachSystemTablesServer(
            global_context,
            *createMemoryDatabaseIfNotExists(global_context, DatabaseCatalog::SYSTEM_DATABASE),
            global_context->hasZooKeeper(),
            false);
        attachInformationSchema(global_context, *createMemoryDatabaseIfNotExists(global_context, DatabaseCatalog::INFORMATION_SCHEMA));
        attachInformationSchema(
            global_context, *createMemoryDatabaseIfNotExists(global_context, DatabaseCatalog::INFORMATION_SCHEMA_UPPERCASE));

        /// Create background tasks necessary for DDL operations like DROP VIEW SYNC,
        /// even in temporary mode (--path not set) without persistent storage
        DatabaseCatalog::instance().createBackgroundTasks();
        DatabaseCatalog::instance().startupBackgroundTasks();
    }
    else
    {
        /// Similarly, for other cases, create background tasks for DDL operations like
        /// DROP VIEW SYNC in temporaty mode (--path not set) without persistent storage
        DatabaseCatalog::instance().createBackgroundTasks();
        DatabaseCatalog::instance().startupBackgroundTasks();
    }

    setupSystemLogs();

    std::string default_database = config().getString("database", server_default_database);
    if (default_database.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "default_database cannot be empty");
    global_context->setCurrentDatabase(default_database);
}

void EmbeddedServer::setupSystemLogs()
{
    /// clickhouse-local initializes system logs only when the config asks for them
    /// (LocalServer::processConfig). EmbeddedServer never initialized them at all, so a
    /// <query_log> section was accepted and silently ignored on the embedded path: the table
    /// never appeared and SYSTEM FLUSH LOGS reported success without doing anything.
    ///
    /// Keep LocalServer's conditions and add one more: only a config the caller passed explicitly
    /// arms system logs. EmbeddedServer also picks up ./config.xml, ~/.clickhouse-local/config.*
    /// and /etc/clickhouse-local/config.*, and spawning a background flush thread per log because
    /// a config file happens to sit in the host process' working directory is not a reasonable
    /// thing for an embedded engine to do.
    if (!systemLogsRequested())
        return;

    removeOrphanedSystemLogData(global_context, config());

    global_context->initializeSystemLogs();
}

bool EmbeddedServer::systemLogsRequested() const
{
    return !config().has("no-system-tables") && !config().has("only-system-tables") && config_file_passed_explicitly
        && hasAnySystemLogConfigured(config());
}

void EmbeddedServer::applyCmdOptions(ContextMutablePtr context)
{
    context->setDefaultFormat(
        config().getString(
            "output-format", config().getString("format",  "TSV")));
}

std::unique_ptr<EmbeddedServer> EmbeddedServer::global_instance;
std::mutex EmbeddedServer::instance_mutex;
size_t EmbeddedServer::client_ref_count = 0;
bool EmbeddedServer::engine_stopped = false;
std::atomic<bool> EmbeddedServer::last_cleanup_succeeded{true};

std::vector<std::pair<std::string, std::string>> EmbeddedServer::parseOptions(int argc, char ** argv)
{
    if (argc <= 1 || !argv)
        return {};

    std::vector<std::pair<std::string, std::string>> options;
    for (int i = 1; i < argc; ++i)
    {
        if (!argv[i])
            continue;
        std::string_view arg = argv[i];
        if (!arg.starts_with("--") || arg.size() <= 2)
            continue;
        arg.remove_prefix(2);

        String key;
        String value;
        if (auto pos = arg.find('='); pos != std::string_view::npos)
        {
            key = String(arg.substr(0, pos));
            value = String(arg.substr(pos + 1));
        }
        else
        {
            key = String(arg);
            /// Space-separated value; do not advance i — the value token is
            /// harmless to re-scan since it does not start with "--".
            /// A dash-leading token counts as the value only when it is a
            /// negative number (e.g. --max_partitions_to_read -1); any other
            /// dash-leading token is the next option, making this key a bare
            /// boolean flag.
            if (i + 1 < argc && argv[i + 1]
                && (argv[i + 1][0] != '-'
                    || (argv[i + 1][1] >= '0' && argv[i + 1][1] <= '9')
                    || argv[i + 1][1] == '.'))
                value = argv[i + 1];
            else
                value = "1";
        }

        if (!key.empty())
            options.emplace_back(std::move(key), std::move(value));
    }
    return options;
}

SettingsChanges EmbeddedServer::parseQuerySettingChanges(int argc, char ** argv)
{
    SettingsChanges changes;
    for (const auto & [key, value] : parseOptions(argc, argv))
        if (Settings::hasBuiltin(key))
            changes.emplace_back(key, value);
    return changes;
}

namespace
{

thread_local std::string connect_warning;

/// The paths of executable UDFs: a connection that names other ones gets them, reloaded into the running instance.
bool isFunctionPathOption(std::string_view key)
{
    return key == "user_scripts_path" || key == "dynamic_user_defined_executable_functions_path"
        || key == "user_defined_executable_functions_config";
}

/// Paths that decide what a query reads (schema files, domain lists): a connection whose value the running instance
/// would ignore is refused, since its queries would silently read other files.
bool isResultPathOption(std::string_view key)
{
    return key == "format_schema_path" || key == "google_protos_path" || key == "top_level_domains_path";
}

String normalizePath(const String & value)
{
    if (value.empty())
        return value;
    std::error_code ec;
    auto path = fs::weakly_canonical(value, ec);
    String result = ec ? fs::path(value).lexically_normal().string() : path.lexically_normal().string();
    while (result.size() > 1 && result.ends_with('/'))
        result.pop_back();
    return result;
}

}

std::string EmbeddedServer::takeConnectWarning()
{
    return std::exchange(connect_warning, {});
}

void EmbeddedServer::reconcileStartupOptions(int argc, char ** argv)
{
    auto running_path = [&](const std::string & key) -> String
    {
        if (key == "user_scripts_path")
            return global_context->getUserScriptsPath();
        if (key == "dynamic_user_defined_executable_functions_path")
            return global_context->getDynamicUserDefinedExecutableFunctionsPath();
        if (key == "filesystem_caches_path")
            return global_context->getFilesystemCachesPath();
        if (key == "format_schema_path")
            return global_context->getFormatSchemaPath();
        if (key == "google_protos_path")
            return global_context->getGoogleProtosPath();
        if (key == "top_level_domains_path")
            return config().getString(key, pathToGenericString(pathFromString(global_context->getPath()) / "top_level_domains/"));
        return config().getString(key, "");
    };

    std::vector<std::string> refused;
    std::vector<std::string> ignored;
    std::vector<std::string> server_level_ignored;
    std::vector<std::string> replaced;
    std::vector<std::pair<std::string, std::string>> function_paths;
    Poco::AutoPtr<Poco::Util::MapConfiguration> requested_config = new Poco::Util::MapConfiguration;

    for (const auto & [key, value] : parseOptions(argc, argv))
    {
        const bool is_path = std::ranges::find(instance_path_options, key) != std::end(instance_path_options);
        if (is_path)
        {
            String running = running_path(key);
            if (normalizePath(value) == normalizePath(running))
                continue;
            if (isFunctionPathOption(key))
            {
                function_paths.emplace_back(key, value);
                /// The executable UDFs of a path an earlier connection named are replaced, not added to.
                if (config().has(key))
                    replaced.push_back(fmt::format("{}={} (was: {})", key, value, running));
            }
            else
                (isResultPathOption(key) ? refused : ignored).push_back(fmt::format("{}={} (running: {})", key, value, running));
            continue;
        }

        requested_config->setString(key, value);
    }

    /// Read over the running values the way the instance read its own configuration, so a setting is found under its
    /// name, its alias or its configuration path (query_cache.max_entries), and equal values compare equal however
    /// they are written.
    ServerSettings requested(server_settings);
    requested.loadSettingsFromConfig(*requested_config);
    std::unordered_set<std::string> query_setting_names;
    for (const auto & change : parseQuerySettingChanges(argc, argv))
        query_setting_names.insert(change.name);
    for (auto name : server_settings.getAllRegisteredNames())
    {
        Field running = server_settings.get(name);
        Field value = requested.get(name);
        if (value == running)
            continue;
        auto entry = fmt::format(
            "{}={} (running: {})", name, applyVisitor(FieldVisitorToString(), value), applyVisitor(FieldVisitorToString(), running));
        /// An option given under a query setting's name applies to this connection's queries
        /// (ChdbClient::applyCmdSettings); only its server-level use keeps the running value.
        (query_setting_names.contains(String(name)) ? server_level_ignored : ignored).push_back(std::move(entry));
    }

    /// Keeper runs or not for the whole engine, and a connection that asks for it would otherwise fail on its
    /// first KeeperMap query, or silently share another engine's coordination.
    if (requested_config->has(EmbeddedKeeper::config_key))
    {
        const bool requested_keeper = EmbeddedKeeper::isRequested(*requested_config);
        if (requested_keeper != static_cast<bool>(embedded_keeper))
            refused.push_back(fmt::format("{}={} (running: {})", EmbeddedKeeper::config_key, requested_keeper, static_cast<bool>(embedded_keeper)));
    }

    if (!refused.empty())
        throw DB::Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot connect with {}: another connection to this process's chDB engine is open, and the engine reads these "
            "options only when it starts. Close the other connections first, or connect with the same values",
            fmt::join(refused, ", "));

    if (!function_paths.empty())
    {
        /// The functions are shared by every connection: a connection that is going to fail must not replace them.
        if (auto changes = parseQuerySettingChanges(argc, argv); !changes.empty())
            global_context->getSettingsCopy().applyChanges(changes);

        for (const auto & [key, value] : function_paths)
            config().setString(key, value);
        global_context->setUserScriptsPath(config().getString("user_scripts_path", global_context->getUserScriptsPath()));
        global_context->setDynamicUserDefinedExecutableFunctionsPath(config().getString(
            "dynamic_user_defined_executable_functions_path", global_context->getDynamicUserDefinedExecutableFunctionsPath()));
        global_context->loadOrReloadUserDefinedExecutableFunctions(config());
        /// A function whose configuration did not change keeps its process pool, which runs the command it was
        /// created with, so one from the previous scripts directory would still answer.
        global_context->getExternalUserDefinedExecutableFunctionsLoader().reloadAllTriedToLoad();
    }

    std::vector<std::string> warnings;
    if (!ignored.empty())
        warnings.push_back(fmt::format(
            "Ignoring startup options {}: another connection to this process's chDB engine is open, and the engine reads them "
            "only when it starts. Close the other connections first for them to take effect",
            fmt::join(ignored, ", ")));
    if (!server_level_ignored.empty())
        warnings.push_back(fmt::format(
            "Startup options {} apply to this connection's queries, but their server-level values stay as the running engine "
            "started with them",
            fmt::join(server_level_ignored, ", ")));
    if (!replaced.empty())
        warnings.push_back(fmt::format(
            "Replaced the executable UDF paths of the running engine: {}. The functions loaded from the previous paths are no "
            "longer available to any connection",
            fmt::join(replaced, ", ")));
    if (!warnings.empty())
    {
        connect_warning = fmt::format("{}", fmt::join(warnings, ". "));
        LOG_WARNING(&logger(), "{}", connect_warning);
    }
}

EmbeddedServer & EmbeddedServer::getInstance(int argc, char ** argv)
{
    if (CHDB::isForkedAfterEngineInit())
        throw DB::Exception(ErrorCodes::BAD_ARGUMENTS, "{}", CHDB::forkedAfterEngineInitError());

    std::lock_guard<std::mutex> lock(instance_mutex);
    /// A warning belongs to the connection that is being made, not to an earlier one that failed after leaving it.
    connect_warning.clear();

    /// The pools this instance needs have been joined and cannot be rebuilt, so a
    /// new client would run on a dead engine. Refusing here is also what makes the
    /// shutdown refusal contract hold under a concurrent connect: whichever of the
    /// two takes this lock first, the other sees a decided state.
    if (engine_stopped)
        throw DB::Exception(ErrorCodes::BAD_ARGUMENTS, "chDB has been shut down and cannot be used again in this process");

    if (global_instance)
    {
        if (argc > 0 && argv)
        {
            std::string path = ":memory:"; // Default path
            for (int i = 1; i < argc; i++)
            {
                if (strncmp(argv[i], "--path=", 7) == 0)
                {
                    path = argv[i] + 7;
                    break;
                }
            }
            if (!global_instance->db_path.empty() && global_instance->db_path != path)
            {
                throw DB::Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "EmbeddedServer already initialized with path '{}', cannot connect with different path '{}'",
                    global_instance->db_path,
                    path);
            }

            global_instance->reconcileStartupOptions(argc, argv);
        }
        ++client_ref_count;
        return *global_instance;
    }

    CHDB::markEngineInitialized();
    last_cleanup_succeeded.store(false, std::memory_order_release);
    global_instance = std::make_unique<EmbeddedServer>();
    try
    {
        if (argc == 0 || !argv)
        {
            const char * default_argv[] = {"chdb"};
            global_instance->initializeWithArgs(1, const_cast<char **>(default_argv));
        }
        else
        {
            global_instance->initializeWithArgs(argc, argv);
        }
    }
    catch (...)
    {
        global_instance.reset();
        throw;
    }

    client_ref_count = 1;
    return *global_instance;
}

void EmbeddedServer::releaseInstance()
{
    if (CHDB::isForkedAfterEngineInit())
        return;

    std::lock_guard<std::mutex> lock(instance_mutex);

    if (client_ref_count == 0)
        return;

    --client_ref_count;
    if (client_ref_count == 0)
    {
        global_instance.reset();
    }
}

bool EmbeddedServer::beginShutdown()
{
    if (CHDB::isForkedAfterEngineInit())
        return false;

    std::lock_guard<std::mutex> lock(instance_mutex);

    if (client_ref_count != 0)
        return false;

    engine_stopped = true;
    return true;
}

bool EmbeddedServer::hasActiveClients()
{
    if (CHDB::isForkedAfterEngineInit())
        return false;

    std::lock_guard<std::mutex> lock(instance_mutex);
    return client_ref_count != 0;
}

bool EmbeddedServer::lastCleanupSucceeded()
{
    return last_cleanup_succeeded.load(std::memory_order_acquire);
}

void EmbeddedServer::cancelPythonQueriesIfExclusive(size_t python_clients)
{
    if (CHDB::isForkedAfterEngineInit())
        return;

    std::lock_guard<std::mutex> lock(instance_mutex);
    /// chdb_spec: Do not cancel a C/Go host's query when its connection shares
    /// this embedded server with a finalizing Python interpreter.
    if (python_clients && client_ref_count == python_clients && global_instance && global_instance->global_context)
        global_instance->global_context->getProcessList().killAllQueries();
    /// chdb_spec: end Python-only exit cancellation.
}

void EmbeddedServer::initializeWithArgs(int argc, char ** argv)
{
    db_path = ":memory:"; // Default path
    for (int i = 1; i < argc; i++)
    {
        if (strncmp(argv[i], "--path=", 7) == 0)
        {
            db_path = argv[i] + 7;
            break;
        }
    }

    try
    {
        std::vector<std::string> args;
        for (int i = 0; i < argc; ++i)
        {
            args.push_back(argv[i]);
        }

        Poco::Util::Application::ArgVec arg_vec;
        for (const auto & arg : args)
        {
            arg_vec.push_back(arg);
        }
        argsToConfig(arg_vec, config(), 100);
        /// argsToConfig drops a value-less flag that appears last, so capture the
        /// boolean `--stacktrace` and `--embedded_keeper` flags explicitly to make them
        /// position-independent (bare `--stacktrace` works like in clickhouse-local).
        /// Only fall back when argsToConfig did not capture a usable value, so explicit
        /// forms like `--stacktrace=0` or `--stacktrace 0` keep the user's value.
        for (const std::string flag : {"stacktrace", EmbeddedKeeper::config_key})
        {
            if (config().getString(flag, "").empty()
                && std::ranges::any_of(args, [&](const auto & arg) { return arg == "--" + flag; }))
                config().setBool(flag, true);
        }

        initialize(*this);
        int ret = main(args);
        if (ret != 0)
        {
            auto err_msg = getErrorMsg();
            LOG_ERROR(&logger(), "Error initializing EmbeddedServer: {}", err_msg);
            throw DB::Exception(ErrorCodes::BAD_ARGUMENTS, "Error initializing EmbeddedServer: {}", err_msg);
        }
    }
    catch (const std::exception & e)
    {
        LOG_ERROR(&Poco::Logger::get("EmbeddedServer"), "Failed to initialize EmbeddedServer: {}", e.what());
        throw;
    }
}
} // namespace DB
