#include <base/pathToString.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>

#include <Access/ContextAccess.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Databases/DatabaseMemory.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/IDatabase.h>
#include <Disks/IDisk.h>
#include <IO/ReadHelpers.h>
#include <IO/SharedThreadPools.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/TableNameHints.h>
#include <Storages/IStorage.h>
#include <Storages/MemorySettings.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageMemory.h>
#include <Storages/StorageProxy.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/UniqueLock.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/levenshteinDistance.h>
#include <Common/logger_useful.h>
#include <Common/noexcept_scope.h>
#include <base/scope_guard.h>
#include <Common/quoteString.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>

#include <algorithm>
#include <mutex>
#include <string>
#include <utility>
#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif

#include <base/isSharedPtrUnique.h>
#include <boost/range/adaptor/map.hpp>
#include <fmt/ranges.h>

#include <config.h>
#include <base/sleep.h>

#if USE_LIBPQXX
#    include <Databases/PostgreSQL/DatabaseMaterializedPostgreSQL.h>
#    include <Storages/PostgreSQL/StorageMaterializedPostgreSQL.h>
#endif

namespace CurrentMetrics
{
    extern const Metric TablesToDropQueueSize;
    extern const Metric DatabaseCatalogThreads;
    extern const Metric DatabaseCatalogThreadsActive;
    extern const Metric DatabaseCatalogThreadsScheduled;
}

namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsUInt64 database_atomic_delay_before_drop_table_sec;
    extern const ServerSettingsUInt64 database_catalog_drop_error_cooldown_sec;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_TABLE;
    extern const int TABLE_UUID_MISMATCH;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int DATABASE_ALREADY_EXISTS;
    extern const int DATABASE_NOT_EMPTY;
    extern const int DATABASE_ACCESS_DENIED;
    extern const int LOGICAL_ERROR;
    extern const int HAVE_DEPENDENT_OBJECTS;
    extern const int UNFINISHED;
    extern const int INFINITE_LOOP;
    extern const int THERE_IS_NO_QUERY;
    extern const int TIMEOUT_EXCEEDED;
}

namespace Setting
{
    extern const SettingsBool fsync_metadata;
    extern const SettingsBool show_data_lake_catalogs_in_system_tables;
    extern const SettingsBool show_remote_databases_in_system_tables;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsSearchOrphanedPartsDisks search_orphaned_parts_disks;
}

namespace FailPoints
{
    extern const char database_catalog_drop_finally_before_id_erase[];
    extern const char database_catalog_drop_finally_after_notify[];
}

<<<<<<< ours
namespace
{

String resolveCatalogDatabaseName(std::string_view database_name, const ChdbNamespace * ns)
{
    if (database_name.empty() || DatabaseCatalog::isPredefinedDatabase(database_name))
        return String(database_name);
    if (!ns)
        return String(database_name);
    if (ns->ownsCatalogName(database_name))
        return String(database_name);
    return ns->catalog_prefix + String(database_name);
}

String resolveLogicalDatabaseName(std::string_view database_name, const ChdbNamespace * ns)
{
    if (ns)
        return String(ns->stripPrefix(database_name));
    return String(database_name);
}

/// Whether the table that the UUID map resolved to `owner` is the table `catalog_db` serves under table_id's name.
/// A namespace's default database is a DatabaseOverlay, while the UUID map records the inner database that owns
/// the table, so the pointers differ for every table of `default`.
bool catalogDatabaseHasTable(const DatabasePtr & catalog_db, const DatabasePtr & owner, const StorageID & table_id)
{
    if (!catalog_db)
        return false;
    if (catalog_db.get() == owner.get())
        return true;
    return catalog_db->tryGetTableUUID(table_id.getTableName()) == table_id.uuid;
}

StorageID toCatalogStorageID(const StorageID & id, const ChdbNamespace * ns)
{
    if (!ns || id.database_name.empty())
        return id;
    StorageID copy = id;
    copy.database_name = resolveCatalogDatabaseName(id.database_name, ns);
    return copy;
}

StorageID fromCatalogStorageID(const StorageID & id, const ChdbNamespace * ns)
{
    if (!ns || id.database_name.empty())
        return id;
    StorageID copy = id;
    copy.database_name = resolveLogicalDatabaseName(id.database_name, ns);
    return copy;
}

QualifiedTableName toCatalogQualifiedName(const QualifiedTableName & name, const ChdbNamespace * ns)
{
    if (!ns || name.database.empty())
        return name;
    return QualifiedTableName{resolveCatalogDatabaseName(name.database, ns), name.table};
}

std::vector<StorageID> toCatalogStorageIDs(const std::vector<StorageID> & ids, const ChdbNamespace * ns)
{
    if (!ns)
        return ids;
    std::vector<StorageID> out;
    out.reserve(ids.size());
    for (const auto & id : ids)
        out.push_back(toCatalogStorageID(id, ns));
    return out;
}

std::vector<StorageID> fromCatalogStorageIDs(const std::vector<StorageID> & ids, const ChdbNamespace * ns)
{
    if (!ns)
        return ids;
    std::vector<StorageID> out;
    out.reserve(ids.size());
    for (const auto & id : ids)
        out.push_back(fromCatalogStorageID(id, ns));
    return out;
}

TableNamesSet toCatalogTableNamesSet(const TableNamesSet & names, const ChdbNamespace * ns)
{
    if (!ns)
        return names;
    TableNamesSet out;
    out.reserve(names.size());
    for (const auto & name : names)
        out.insert(toCatalogQualifiedName(name, ns));
    return out;
}

TablesDependencyGraph toCatalogDependencyGraph(const TablesDependencyGraph & graph, const ChdbNamespace * ns)
{
    if (!ns)
        return graph;
    TablesDependencyGraph out("chdb_catalog_deps");
    for (const auto & table_id : graph.getTables())
    {
        auto deps = graph.getDependencies(table_id);
        if (!deps.empty())
            out.addDependencies(toCatalogStorageID(table_id, ns), toCatalogStorageIDs(deps, ns));
    }
    return out;
}

Databases filterDatabasesForNamespace(const Databases & source, const ChdbNamespace * ns)
{
    if (!ns)
        return source;
    Databases filtered;
    for (const auto & [catalog_name, database] : source)
    {
        if (DatabaseCatalog::isPredefinedDatabase(catalog_name))
            filtered.emplace(catalog_name, database);
        else if (ns->ownsCatalogName(catalog_name))
            filtered.emplace(String(ns->stripPrefix(catalog_name)), database);
    }
    return filtered;
}

||||||| base
=======
/// The host of a distributed DDL entry replays it without the initiator's user (see `DDLTaskBase::makeQueryContext`):
/// its full access says nothing about what the initiator may see, and its error is sent back to the initiator.
static bool isReplayWithoutUser(const Context & context)
{
    return context.getClientInfo().is_restricted_replay && !context.getUserID();
>>>>>>> theirs
}

class DatabaseNameHints : public IHints<>
{
public:
    explicit DatabaseNameHints(
        const DatabaseCatalog & database_catalog_
    )
        : database_catalog(database_catalog_)
    {}

    [[nodiscard]] VectorWithMemoryTracking<String> getAllRegisteredNames() const override
    {
        auto context = CurrentThread::tryGetQueryContext();
        if (!context || isReplayWithoutUser(*context))
            return {};

        const auto access = context->getAccess();
        const bool need_to_check_access_for_databases = !access->isGranted(AccessType::SHOW_DATABASES);

        VectorWithMemoryTracking<String> result;
        auto databases_list = database_catalog.getDatabases(GetDatabasesOptions{.with_datalake_catalogs = true, .with_remote_databases = true});
        for (const auto & database_name : databases_list | boost::adaptors::map_keys)
        {
            if (need_to_check_access_for_databases && !access->isGranted(AccessType::SHOW_DATABASES, database_name))
                continue;

            if (database_name == DatabaseCatalog::TEMPORARY_DATABASE)
                continue;

            result.emplace_back(database_name);
        }
        return result;
    }
private:
    const DatabaseCatalog & database_catalog;
};

TemporaryTableHolder::TemporaryTableHolder(ContextPtr context_, const TemporaryTableHolder::Creator & creator, const ASTPtr & query)
    : WithContext(context_->getGlobalContext())
    , temporary_tables(DatabaseCatalog::instance().getDatabaseForTemporaryTables())
{
    ASTPtr original_create;
    ASTCreateQuery * create = dynamic_cast<ASTCreateQuery *>(query.get());
    String global_name;
    if (create)
    {
        original_create = create->clone();
        if (create->uuid == UUIDHelpers::Nil)
            create->uuid = UUIDHelpers::generateV4();
        id = create->uuid;
        create->setTable("_tmp_" + toString(id));
        global_name = create->getTable();
        create->setDatabase(DatabaseCatalog::TEMPORARY_DATABASE);
    }
    else
    {
        id = UUIDHelpers::generateV4();
        global_name = "_tmp_" + toString(id);
    }
    auto table_id = StorageID(DatabaseCatalog::TEMPORARY_DATABASE, global_name, id);
    /// Reserve the UUID first, so the storage constructor never registers the UUID of another table (e.g. in `DefinerDependencies`).
    DatabaseCatalog::instance().addUUIDMapping(id);
    StoragePtr table;
    try
    {
        table = creator(table_id);
    }
    catch (...)
    {
        DatabaseCatalog::instance().removeUUIDMappingFinally(id);
        throw;
    }
    getDatabase()->createTable(getContext(), global_name, table, original_create);
    table->startup();
}


TemporaryTableHolder::TemporaryTableHolder(
    ContextPtr context_,
    const ColumnsDescription & columns,
    const ConstraintsDescription & constraints,
    const ASTPtr & query,
    bool create_for_global_subquery)
    : TemporaryTableHolder(
        context_,
        [&](const StorageID & table_id)
        {
            auto storage = std::make_shared<StorageMemory>(table_id, ColumnsDescription{columns}, ConstraintsDescription{constraints}, String{}, MemorySettings{});

            if (create_for_global_subquery)
                storage->delayReadForGlobalSubqueries();

            return storage;
        },
        query)
{
}

TemporaryTableHolder::TemporaryTableHolder(TemporaryTableHolder && rhs) noexcept
        : WithContext(rhs.context), temporary_tables(std::move(rhs.temporary_tables)), id(rhs.id), future_set(std::move(rhs.future_set))
{
    rhs.id = UUIDHelpers::Nil;
}

TemporaryTableHolder & TemporaryTableHolder::operator=(TemporaryTableHolder && rhs) noexcept
{
    id = rhs.id;
    rhs.id = UUIDHelpers::Nil;
    return *this;
}

TemporaryTableHolder::~TemporaryTableHolder()
{
    if (id != UUIDHelpers::Nil)
    {
        try
        {
            auto table = getTable();
            table->flushAndShutdown(/*is_drop=*/ true);
            getDatabase()->dropTable(getContext(), "_tmp_" + toString(id));
        }
        catch (...)
        {
            tryLogCurrentException("TemporaryTableHolder");
        }
    }
}

StorageID TemporaryTableHolder::getGlobalTableID() const
{
    return StorageID{DatabaseCatalog::TEMPORARY_DATABASE, "_tmp_" + toString(id), id};
}

std::shared_ptr<IDatabase> TemporaryTableHolder::getDatabase() const
{
    auto database = temporary_tables.lock();
    if (!database)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Database for temporary tables is already destroyed, but TemporaryTableHolder for {} is still alive",
            getGlobalTableID().getNameForLogs());
    return database;
}

StoragePtr TemporaryTableHolder::getTable() const
{
    auto table = getDatabase()->tryGetTable("_tmp_" + toString(id), getContext());
    if (!table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary table {} not found", getGlobalTableID().getNameForLogs());
    return table;
}

void DatabaseCatalog::initializeAndLoadTemporaryDatabase()
{
    auto db_for_temporary_and_external_tables = std::make_shared<DatabaseMemory>(TEMPORARY_DATABASE, getContext());
    attachDatabase(TEMPORARY_DATABASE, db_for_temporary_and_external_tables);
}

void DatabaseCatalog::createBackgroundTasks()
{
#if defined(CHDB_WASM_SINGLE_THREADED)
    /// Single-threaded WASM build: these tasks live on the BackgroundSchedulePool,
    /// whose construction eagerly spawns OS threads (impossible without -pthread).
    /// Skip them entirely; the tasks (async table-data cleanup, disk reload) are not
    /// needed for an in-memory session. drop_task/reload_disks_task stay null and are
    /// only dereferenced from DROP/RELOAD paths, which are unsupported here.
    return;
#else
    /// It has to be done before databases are loaded (to avoid a race condition on initialization)
    auto drop_task_holder = getContext()->getSchedulePool()->createTask(StorageID::createEmpty(), "DatabaseCatalogDropTableTask", [this](){ this->dropTableDataTask(); });
    drop_task = std::make_unique<BackgroundSchedulePoolTaskHolder>(std::move(drop_task_holder));

    auto reload_disks_task_holder = getContext()->getSchedulePool()->createTask(StorageID::createEmpty(), "DatabaseCatalogReloadDisksTask", [this](){ this->reloadDisksTask(); });
    reload_disks_task = std::make_unique<BackgroundSchedulePoolTaskHolder>(std::move(reload_disks_task_holder));
#endif
}

void DatabaseCatalog::startupBackgroundTasks()
{
#if defined(CHDB_WASM_SINGLE_THREADED)
    /// See createBackgroundTasks(): no schedule-pool tasks exist in this build.
    return;
#else
    (*drop_task)->activate();
    std::lock_guard lock{tables_marked_dropped_mutex};
    if (!tables_marked_dropped.empty())
        (*drop_task)->schedule();
#endif
}

void DatabaseCatalog::shutdownImpl(std::function<void()> shutdown_system_logs)
{
    is_shutting_down = true;
    wait_table_finally_dropped.notify_all();

    if (drop_task)
        (*drop_task)->deactivate();

    /** At this point, some tables may have threads that block our mutex.
      * To shutdown them correctly, we will copy the current list of tables,
      *  and ask them all to finish their work.
      * Then delete all objects with tables.
      */

    Databases current_databases;
    {
        std::lock_guard lock(databases_mutex);
        current_databases = databases;
    }

    /// We still hold "databases" (instead of std::move) for Buffer tables to flush data correctly.

    /// Delay shutdown of temporary and system databases. They will be shutdown last.
    /// Because some databases might use them until their shutdown is called, but calling shutdown
    /// on temporary database means clearing its set of tables, which will lead to unnecessary errors like "table not found".
    std::vector<DatabasePtr> databases_with_delayed_shutdown;
    std::vector<DatabasePtr> databases_to_shutdown;
    for (const auto & database : current_databases)
    {
        if (database.first == TEMPORARY_DATABASE || database.first == SYSTEM_DATABASE)
            databases_with_delayed_shutdown.push_back(database.second);
        else
            databases_to_shutdown.push_back(database.second);
    }

    /// Runs the shutdown work whose order does not matter: stopping background writers and shutting databases down.
    /// Each database waits for its tables in the shared shutdown pool, so as many threads as that pool keep it busy.
    /// Its threads are not from the global pool, as the table workers that a database waits for are taken from there.
    auto & tables_pool = getDatabaseCatalogShutdownTablesThreadPool();
    tables_pool.initializeWithDefaultSettingsIfNotInitialized();
    FreeThreadPool shutdown_pool(
        CurrentMetrics::DatabaseCatalogThreads,
        CurrentMetrics::DatabaseCatalogThreadsActive,
        CurrentMetrics::DatabaseCatalogThreadsScheduled,
        tables_pool.get().getMaxThreads(),
        /*max_free_threads=*/ 0,
        /*queue_size=*/ 0,
        /*shutdown_on_exception=*/ false);

    /// Runs inline if the OS refuses a new thread, so the work is still done.
    auto run_concurrently = [&](const std::function<void()> & task)
    {
        auto job = [task]
        {
            ThreadStatus thread_status;
            task();
        };

        if (!shutdown_pool.trySchedule(job))
            task();
    };

    auto wait_for_concurrent_work = [&]
    {
        try
        {
            shutdown_pool.wait();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to wait for the shutdown work");
        }
    };

    /** Hand the buffered rows over before any database goes away.
      *
      * A `Buffer` table flushes into its destination when it is prepared for shutdown below, one table
      * at a time: its destination can already be prepared and reject the rows by then, and a chain
      * of `Buffer` tables moves rows at most one link per pass, so the rows left in an
      * already-prepared `Buffer` die with it. Both are silent losses of acknowledged rows on a
      * graceful shutdown.
      *
      * So drain every table of every database here, repeating while a pass still moves something -
      * one pass per link of the longest chain. The number of tables bounds the number of passes; a
      * `Buffer` whose destination is itself would otherwise keep the loop alive forever.
      */
    {
        auto list_user_tables = [&]
        {
            std::vector<StoragePtr> tables;
            for (const auto & database : current_databases)
            {
                /// The predefined databases shut down last, and `list_tables` takes their tables.
                if (isPredefinedDatabase(database.first))
                    continue;

                /// Neither a data lake catalog nor a `Remote` database: listing their tables is a request
                /// to another server, which can be retried for minutes when that server is unreachable,
                /// and their tables hold no buffered rows.
                if (database.second->isDatalakeCatalog() || database.second->isRemoteDatabase())
                    continue;

                /// Nor an `Overlay` database: it forwards the listing to its sources, which can be the databases
                /// skipped above, and returns `StorageAlias` tables, which hold no buffered rows either.
                /// Its sources are visited by this loop on their own.
                if (!database.second->ownsTables())
                    continue;

                try
                {
                    for (auto it = database.second->getTablesIterator(getContext(), {}, /*skip_not_loaded=*/ true); it->isValid(); it->next())
                        tables.push_back(it->table());
                }
                catch (...)
                {
                    tryLogCurrentException(
                        log, fmt::format("Failed to list tables of database {} before shutdown", backQuoteIfNeed(database.first)));
                }
            }
            return tables;
        };

        /// Also the tables already attached to the predefined databases, such as a user's `Buffer` table.
        /// Enumerating such a database would create its lazily created system tables during shutdown.
        auto list_tables = [&]
        {
            auto tables = list_user_tables();
            for (const auto & database : current_databases)
            {
                if (!isPredefinedDatabase(database.first))
                    continue;
                if (const auto * own_tables = dynamic_cast<const DatabaseWithOwnTablesBase *>(database.second.get()))
                    for (const auto & [_, table] : own_tables->getAttachedTables())
                        tables.push_back(table);
            }
            return tables;
        };

        /// Background writers do not depend on each other, so they stop concurrently, and all of them before returning.
        /// Returns whether it stopped a writer for the first time.
        std::unordered_set<StoragePtr> stopped_writers;
        auto stop_background_writes = [&](const std::vector<StoragePtr> & tables)
        {
            bool stopped_new = false;
            for (const auto & table : tables)
            {
                try
                {
                    if (!table || stopped_writers.contains(table) || !table->hasBackgroundWrites())
                        continue;
                    stopped_writers.insert(table);
                }
                catch (...)
                {
                    tryLogCurrentException(log, "Failed to check whether a table writes in the background");
                    continue;
                }

                stopped_new = true;
                run_concurrently([this, table]
                {
                    auto component_guard = Coordination::setCurrentComponent("DatabaseCatalog::shutdown");
                    try
                    {
                        table->stopBackgroundWrites();
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, fmt::format("Failed to stop background writes of table {}", table->getStorageID().getNameForLogs()));
                    }
                });
            }
            wait_for_concurrent_work();
            return stopped_new;
        };

        /// Returns whether a pass moved nothing.
        auto drain_buffers = [&](const std::vector<StoragePtr> & tables)
        {
            for (size_t pass = 0; pass <= tables.size(); ++pass)
            {
                size_t flushed = 0;
                for (const auto & table : tables)
                {
                    if (!table)
                        continue;

                    try
                    {
                        flushed += table->flushBufferedRowsBeforeShutdown();
                    }
                    catch (...)
                    {
                        tryLogCurrentException(
                            log, fmt::format("Failed to flush buffered rows of table {}", table->getStorageID().getNameForLogs()));
                    }
                }

                if (flushed == 0)
                    return true;

                LOG_TRACE(log, "Flushed {} buffers of tables before shutdown (pass {})", flushed, pass + 1);
            }
            return false;
        };

        drain_buffers(list_tables());

        /// After the drain, which can wait for a destination that is still starting, nothing may load,
        /// start or replicate tables anymore. Replicated DDL must not drop or detach a table prepared below.
        for (const auto & database : databases_to_shutdown)
        {
            try
            {
                database->stopLoading();
                if (database->hasReplicationThread())
                    database->stopReplication();
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to stop loading or replication of database {}", backQuoteIfNeed(database->getDatabaseName())));
            }
        }

        /// Collect what was written until loading and replication stopped.
        bool drained = drain_buffers(list_tables());

        /// Background writers stop before all tables are prepared, and what they wrote is drained while destinations still accept it.
        /// Every call lists the tables anew, so a writer that a stop creates or a drain loads is found by the next stop.
        while (stop_background_writes(list_tables()))
            drained = drain_buffers(list_tables());

        if (!drained)
            LOG_WARNING(log, "Buffered rows still move between tables after all flush passes, the tables likely write into each other in a loop");

        /// List again to include the tables that finished loading meanwhile.
        for (const auto & table : list_user_tables())
        {
            if (!table)
                continue;

            try
            {
                table->flushAndPrepareForShutdown();
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to prepare to shut down table {}", table->getStorageID().getNameForLogs()));
            }
        }
    }

    /// A database shutdown() can throw (e.g. a table flushAndShutdown hitting a ZooKeeper timeout).
    /// It must not skip the steps below: shutdown_system_logs() joins the system log flush threads,
    /// and if one stays alive into the static thread pool teardown in `main` its lazy backing-table
    /// (re)creation hits an already-reset pool and aborts. So log and continue, keeping the ordering
    /// user databases -> system logs -> system / temporary databases. The throwing shutdown() still
    /// releases that database's table references (see DatabaseWithOwnTablesBase::shutdown), so the
    /// UUID mappings below are emptied as usual.
    for (const auto & database : databases_to_shutdown)
    {
        run_concurrently([this, database]
        {
            auto component_guard = Coordination::setCurrentComponent("DatabaseCatalog::shutdown");
            try
            {
                LOG_TRACE(log, "Shutting down database {}", database->getDatabaseName());
                database->shutdown();
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to shut down database {}", backQuoteIfNeed(database->getDatabaseName())));
            }
        });
    }
    wait_for_concurrent_work();

    LOG_TRACE(log, "Shutting down system logs");
    shutdown_system_logs();

    LOG_TRACE(log, "Shutting down system databases");
    for (auto & database : databases_with_delayed_shutdown)
    {
        database->shutdown();
    }

    TablesMarkedAsDropped tables_marked_dropped_to_destroy;
    {
        std::lock_guard lock(tables_marked_dropped_mutex);
        tables_marked_dropped.swap(tables_marked_dropped_to_destroy);
    }
    tables_marked_dropped_to_destroy.clear();

    std::lock_guard lock(databases_mutex);
    for (const auto & db : databases)
    {
        UUID db_uuid = db.second->getUUID();
        if (db_uuid != UUIDHelpers::Nil)
            removeUUIDMapping(db_uuid);
    }
    chassert(std::find_if(uuid_map.begin(), uuid_map.end(), [](const auto & elem)
    {
        /// Ensure that all UUID mappings are empty (i.e. all mappings contain nullptr instead of a pointer to storage)
        const auto & not_empty_mapping = [] (const auto & mapping)
        {
            auto & db = mapping.second.first;
            auto & table = mapping.second.second;
            return db || table;
        };
        std::lock_guard map_lock{elem.mutex};
        auto it = std::find_if(elem.map.begin(), elem.map.end(), not_empty_mapping);
        return it != elem.map.end();
    }) == uuid_map.end());

    databases.clear();
    databases_without_datalake_catalogs.clear();
    databases_without_remote.clear();

    referential_dependencies.clear();
    loading_dependencies.clear();
    view_dependencies.clear();
}

bool DatabaseCatalog::isPredefinedDatabase(std::string_view database_name)
{
    return database_name == TEMPORARY_DATABASE || database_name == SYSTEM_DATABASE || database_name == INFORMATION_SCHEMA
        || database_name == INFORMATION_SCHEMA_UPPERCASE;
}


DatabaseAndTable DatabaseCatalog::tryGetByUUID(const UUID & uuid) const
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    const UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    auto it = map_part.map.find(uuid);
    if (it == map_part.map.end())
        return {};
    return it->second;
}


DatabaseAndTable DatabaseCatalog::getTableImpl(
    const StorageID & table_id,
    ContextPtr context_,
    std::optional<Exception> * exception) const
{
    checkStackSize();

    if (!table_id)
    {
        if (exception)
            exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "Cannot find table: StorageID is empty"));
        return {};
    }

    const ChdbNamespace * active_ns = ChdbNamespaceScope::tryGetActive(context_);

    if (table_id.hasUUID())
    {
        /// Shortcut for tables which have persistent UUID
        auto db_and_table = tryGetByUUID(table_id.uuid);
        if (db_and_table.first && active_ns && !isPredefinedDatabase(table_id.getDatabaseName()))
        {
            const String expected_catalog_db = resolveCatalogDatabaseName(table_id.getDatabaseName(), active_ns);
            DatabasePtr ns_db;
            {
                std::lock_guard lock{databases_mutex};
                if (auto it = databases.find(expected_catalog_db); it != databases.end())
                    ns_db = it->second;
            }
            if (!catalogDatabaseHasTable(ns_db, db_and_table.first, table_id))
                db_and_table = {};
        }
        if (!db_and_table.first || !db_and_table.second)
        {
            if (db_and_table.first && !db_and_table.second)
            {
                /// UUID is used by a database, not a table: the user specified a table UUID that collides with a database UUID.
                if (exception)
                    exception->emplace(Exception(
                        ErrorCodes::TABLE_ALREADY_EXISTS,
                        "Table UUID {} is already used by database {}",
                        table_id.uuid,
                        db_and_table.first->getDatabaseName()));
                return {};
            }
            chassert(!db_and_table.first && !db_and_table.second);
            if (exception)
            {
                TableNameHints hints(this->tryGetDatabase(table_id.getDatabaseName()), context_);
                auto [hint_db_name, hint_table_name] = hints.getHintForTable(table_id.getTableName());
                if (hint_db_name.empty())
                    exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} does not exist", table_id.getNameForLogs()));
                else
                    exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} does not exist. Maybe you meant {}.{}?", table_id.getNameForLogs(), backQuoteIfNeed(hint_db_name), backQuoteIfNeed(hint_table_name)));
            }
            return {};
        }
        else
        {
            const auto & table_storage_id = db_and_table.second->getStorageID();
            if (db_and_table.first->getDatabaseName() != table_id.database_name ||
                std::tie(table_storage_id.database_name, table_storage_id.table_name) != std::tie(table_id.database_name, table_id.table_name))
            {
                if (exception)
                    exception->emplace(Exception(ErrorCodes::TABLE_UUID_MISMATCH, "Table {} does not match {}", table_id.getNameForLogs(), table_storage_id.getNameForLogs()));
                return {};
            }
        }

        /// Wait for table to be started because we are going to return StoragePtr
        db_and_table.first->waitTableStarted(table_id.getTableName());

#if USE_LIBPQXX
        if (!context_->isInternalQuery() && (db_and_table.first->getEngineName() == "MaterializedPostgreSQL"))
        {
            db_and_table.second = std::make_shared<StorageMaterializedPostgreSQL>(std::move(db_and_table.second), getContext(),
                                        assert_cast<const DatabaseMaterializedPostgreSQL *>(db_and_table.first.get())->getPostgreSQLDatabaseName(),
                                        db_and_table.second->getStorageID().table_name);
        }
#endif

        return db_and_table;
    }

    if (table_id.database_name == TEMPORARY_DATABASE)
    {
        /// For temporary tables UUIDs are set in Context::resolveStorageID(...).
        /// If table_id has no UUID, then the name of database was specified by user and table_id was not resolved through context.
        /// Do not allow access to TEMPORARY_DATABASE because it contains all temporary tables of all contexts and users.
        if (exception)
            exception->emplace(Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "Direct access to `{}` database is not allowed", TEMPORARY_DATABASE));
        return {};
    }

    DatabasePtr database;
    {
        // Callers assume that this method doesn't throw exceptions, but getDatabaseName() will throw if there is no database part.
        // So, fail early and gracefully...
        if (!table_id.hasDatabase())
        {
            if (exception)
                exception->emplace(Exception(ErrorCodes::UNKNOWN_DATABASE, "Empty database name"));
            return {};
        }

        const String catalog_db_name = resolveCatalogDatabaseName(table_id.getDatabaseName(), active_ns);
        std::lock_guard lock{databases_mutex};
        auto it = databases.find(catalog_db_name);
        if (databases.end() != it)
            database = it->second;
    }

    if (!database)
    {
        if (exception)
        {
            const String logical_db_name = resolveLogicalDatabaseName(table_id.getDatabaseName(), active_ns);
            DatabaseNameHints hints(*this);
            auto names = hints.getHints(logical_db_name);
            if (names.empty())
            {
                exception->emplace(Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuoteIfNeed(logical_db_name)));
            }
            else
            {
                exception->emplace(Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist. Maybe you meant {}?", backQuoteIfNeed(logical_db_name), backQuoteIfNeed(names[0])));
            }
        }
        return {};
    }

    StoragePtr table;
    if (exception)
    {
        try
        {
            table = database->getTable(table_id.table_name, context_);
        }
        catch (const Exception & e)
        {
            exception->emplace(e);
        }
    }
    else
    {
        table = database->tryGetTable(table_id.table_name, context_);
    }

    if (!table && exception && !exception->has_value())
    {
        TableNameHints hints(this->tryGetDatabase(table_id.getDatabaseName()), context_);
        auto [hint_db_name, hint_table_name] = hints.getHintForTable(table_id.getTableName());
        if (hint_db_name.empty())
        {
            exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} does not exist", table_id.getNameForLogs()));
        }
        else
        {
            exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} does not exist. Maybe you meant {}.{}?", table_id.getNameForLogs(), backQuoteIfNeed(hint_db_name), backQuoteIfNeed(hint_table_name)));
        }
    }
    if (!table)
        database = nullptr;

    return {database, table};
}

bool DatabaseCatalog::isPredefinedTable(const StorageID & table_id) const
{
    static const char * information_schema_views[] = {
        "schemata", "tables", "views", "columns", "key_column_usage", "referential_constraints", "statistics",
        "engines", "character_sets", "collations", "user_privileges", "schema_privileges", "table_privileges", "column_privileges"};
    static const char * information_schema_views_uppercase[] = {
        "SCHEMATA", "TABLES", "VIEWS", "COLUMNS", "KEY_COLUMN_USAGE", "REFERENTIAL_CONSTRAINTS", "STATISTICS",
        "ENGINES", "CHARACTER_SETS", "COLLATIONS", "USER_PRIVILEGES", "SCHEMA_PRIVILEGES", "TABLE_PRIVILEGES", "COLUMN_PRIVILEGES"};

    auto check_database_and_table_name = [&](const String & database_name, const String & table_name)
    {
        if (database_name == SYSTEM_DATABASE)
        {
            auto storage = getSystemDatabase()->tryGetTable(table_name, getContext());
            return storage && storage->isSystemStorage();
        }
        /// Each view is attached under both its lowercase and its UPPERCASE name in both databases
        /// (see attachInformationSchema), so both spellings are predefined in both databases.
        if (database_name == INFORMATION_SCHEMA || database_name == INFORMATION_SCHEMA_UPPERCASE)
        {
            return std::find(std::begin(information_schema_views), std::end(information_schema_views), table_name)
                    != std::end(information_schema_views)
                || std::find(std::begin(information_schema_views_uppercase), std::end(information_schema_views_uppercase), table_name)
                    != std::end(information_schema_views_uppercase);
        }
        return false;
    };

    if (table_id.hasUUID())
    {
        if (auto storage = tryGetByUUID(table_id.uuid).second)
        {
            if (storage->isSystemStorage())
                return true;
            auto res_id = storage->getStorageID();
            String database_name = res_id.getDatabaseName();
            if (database_name != SYSTEM_DATABASE) /// If (database_name == SYSTEM_DATABASE) then we have already checked it (see isSystemStorage() above).
                return check_database_and_table_name(database_name, res_id.getTableName());
        }
        return false;
    }

    return check_database_and_table_name(table_id.getDatabaseName(), table_id.getTableName());
}

void DatabaseCatalog::assertDatabaseExists(const String & database_name) const
{
    if (database_name.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Database name cannot be empty");

    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const String catalog_db_name = resolveCatalogDatabaseName(database_name, ns);
    const String logical_db_name = resolveLogicalDatabaseName(database_name, ns);

    DatabasePtr db;
    {
        std::lock_guard lock{databases_mutex};
        if (auto it = databases.find(catalog_db_name); it != databases.end())
            db = it->second;
    }
    if (!db)
    {
        DatabaseNameHints hints(*this);
        auto names = hints.getHints(logical_db_name);
        if (names.empty())
        {
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuoteIfNeed(logical_db_name));
        }

        throw Exception(
            ErrorCodes::UNKNOWN_DATABASE,
            "Database {} does not exist. Maybe you meant {}?",
            backQuoteIfNeed(logical_db_name),
            backQuoteIfNeed(names[0]));
    }
}

bool DatabaseCatalog::hasDatalakeCatalogs() const
{
    std::lock_guard lock{databases_mutex};
    return databases.size() != databases_without_datalake_catalogs.size();
}

bool DatabaseCatalog::isDatalakeCatalog(const String & database_name) const
{
    const String catalog_db_name = resolveCatalogDatabaseName(database_name, ChdbNamespaceScope::tryGetActive());
    std::lock_guard lock{databases_mutex};
    return databases.contains(catalog_db_name) && !databases_without_datalake_catalogs.contains(catalog_db_name);
}

bool DatabaseCatalog::hasRemoteDatabases() const
{
    std::lock_guard lock{databases_mutex};
    return databases.size() != databases_without_remote.size();
}

bool DatabaseCatalog::isRemoteDatabase(const String & database_name) const
{
    const String catalog_db_name = resolveCatalogDatabaseName(database_name, ChdbNamespaceScope::tryGetActive());
    std::lock_guard lock{databases_mutex};
    return databases.contains(catalog_db_name) && !databases_without_remote.contains(catalog_db_name);
}

void DatabaseCatalog::assertDatabaseDoesntExist(const String & database_name) const
{
    const String catalog_db_name = resolveCatalogDatabaseName(database_name, ChdbNamespaceScope::tryGetActive());
    std::lock_guard lock{databases_mutex};
    assertDatabaseDoesntExistUnlocked(catalog_db_name);
}

void DatabaseCatalog::assertDatabaseDoesntExistUnlocked(const String & database_name) const
{
    chassert(!database_name.empty());
    if (databases.contains(database_name))
    {
        const String logical_db_name = resolveLogicalDatabaseName(database_name, ChdbNamespaceScope::tryGetActive());
        throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS, "Database {} already exists", backQuoteIfNeed(logical_db_name));
    }
}

void DatabaseCatalog::attachDatabase(const String & database_name, const DatabasePtr & database)
{
    const String catalog_db_name = resolveCatalogDatabaseName(database_name, ChdbNamespaceScope::tryGetActive());
    std::lock_guard lock{databases_mutex};
    /// Shutdown sets the flag before it copies the databases under this mutex, so a database attached later never shuts down.
    if (is_shutting_down)
        throw Exception(ErrorCodes::ABORTED, "Cannot attach database {}, the server is shutting down", backQuoteIfNeed(database_name));
    attachDatabaseUnlocked(catalog_db_name, database);
}

void DatabaseCatalog::attachDatabaseUnlocked(const String & database_name, const DatabasePtr & database)
{
    assertDatabaseDoesntExistUnlocked(database_name);

    /// chDB: a database of another directory open in this process may have the same UUID, if one directory is a copy of
    /// the other. Refuse it here: once the database is published, failing to map its UUID would terminate the process.
    const UUID db_uuid = database->getUUID();
    if (db_uuid != UUIDHelpers::Nil && tryGetByUUID(db_uuid).first)
        throw Exception(
            ErrorCodes::DATABASE_ALREADY_EXISTS,
            "Cannot attach database {}: its UUID {} is taken by another database or table (a copy of a directory that is "
            "open already has the same UUIDs)",
            backQuoteIfNeed(resolveLogicalDatabaseName(database_name, ChdbNamespaceScope::tryGetActive())), db_uuid);

    databases.emplace(database_name, database);
    if (!database->isDatalakeCatalog())
        databases_without_datalake_catalogs.emplace(database_name, database);
    if (!database->isRemoteDatabase())
        databases_without_remote.emplace(database_name, database);

    NOEXCEPT_SCOPE({
        if (db_uuid != UUIDHelpers::Nil)
            addUUIDMapping(db_uuid, database, nullptr);
    });
}


DatabasePtr DatabaseCatalog::detachDatabase(ContextPtr local_context, const String & database_name, bool drop, bool check_empty)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseCatalog::detachDatabase");
    if (database_name == TEMPORARY_DATABASE)
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "Cannot detach database with temporary tables.");
    chassert(!database_name.empty());
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive(local_context);
    const String catalog_db_name = resolveCatalogDatabaseName(database_name, ns);
    const String logical_db_name = resolveLogicalDatabaseName(database_name, ns);
    DatabasePtr db;
    {
        std::lock_guard lock{databases_mutex};
        if (auto it = databases.find(catalog_db_name); it != databases.end())
        {
            db = it->second;

            UUID db_uuid = db->getUUID();
            if (db_uuid != UUIDHelpers::Nil)
                removeUUIDMapping(db_uuid);
            databases.erase(catalog_db_name);
        }
        if (auto it = databases_without_datalake_catalogs.find(catalog_db_name); it != databases_without_datalake_catalogs.end())
            databases_without_datalake_catalogs.erase(it);
        if (auto it = databases_without_remote.find(catalog_db_name); it != databases_without_remote.end())
            databases_without_remote.erase(it);
    }
    if (!db)
    {
        DatabaseNameHints hints(*this);
        auto names = hints.getHints(logical_db_name);
        if (names.empty())
        {
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuoteIfNeed(logical_db_name));
        }

        throw Exception(
            ErrorCodes::UNKNOWN_DATABASE,
            "Database {} does not exist. Maybe you meant {}?",
            backQuoteIfNeed(logical_db_name),
            backQuoteIfNeed(names[0]));
    }
    if (check_empty)
    {
        try
        {
            if (!db->empty())
                throw Exception(ErrorCodes::DATABASE_NOT_EMPTY, "New table appeared in database being dropped or detached. Try again.");
            if (!drop)
                db->assertCanBeDetached(false);
        }
        catch (...)
        {
            std::lock_guard lock{databases_mutex};
            attachDatabaseUnlocked(catalog_db_name, db);
            throw;
        }
    }
    db->shutdown();

    if (drop)
    {
        UUID db_uuid = db->getUUID();
        auto default_db_disk = local_context ? local_context->getDatabaseDisk() : db->getDisk();
        const bool skip_disk_metadata_removal = ns && ns->is_memory && db->getEngineName() == "Memory";

        try
        {
            /// Delete the database.
            db->drop(local_context);
        }
        catch (...)
        {
            std::lock_guard lock{databases_mutex};
            attachDatabaseUnlocked(catalog_db_name, db);
            throw;
        }

        /// Databases managed by Shared Catalog keep no metadata on disk.
        /// Skip the removal to avoid a needless metadata-disk transaction that could fail.
#if CLICKHOUSE_CLOUD
        const bool managed_by_shared_catalog = SharedDatabaseCatalog::initialized() && SharedDatabaseCatalog::isDatabaseEngineSupported(db->getEngineName());
#else
        const bool managed_by_shared_catalog = false;
#endif

        if (!managed_by_shared_catalog && !skip_disk_metadata_removal)
        {
            /// Old ClickHouse versions did not store database.sql files
            /// Remove metadata dir (if exists) to avoid recreation of .sql file on server startup
            default_db_disk->removeDirectoryIfExists(pathToGenericString(getMetadataDirPath(logical_db_name)));
            default_db_disk->removeFileIfExists(pathToGenericString(getMetadataFilePath(logical_db_name)));
        }

        if (db_uuid != UUIDHelpers::Nil)
            removeUUIDMappingFinally(db_uuid);
    }
    return db;
}

void DatabaseCatalog::updateDatabaseName(const String & old_name, const String & new_name, const Strings & tables_in_database)
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const String catalog_old_name = resolveCatalogDatabaseName(old_name, ns);
    const String catalog_new_name = resolveCatalogDatabaseName(new_name, ns);
    std::lock_guard lock{databases_mutex};

    /// Re-check under the same lock as the rewrite: a concurrent `CREATE TABLE` in another database may
    /// have added an edge to a table under the new name since the preflight check of the caller.
    /// Nothing is modified yet, so the exception leaves the catalog intact.
    checkDatabaseCanBeRenamedWithNoCyclicDependenciesUnlocked(catalog_old_name, catalog_new_name, tables_in_database);

    chassert(!databases.contains(catalog_new_name));
    auto it = databases.find(catalog_old_name);
    chassert(it != databases.end());
    auto db = it->second;
    databases.erase(it);
    databases.emplace(catalog_new_name, db);

    auto datalake_it = databases_without_datalake_catalogs.find(catalog_old_name);
    if (datalake_it != databases_without_datalake_catalogs.end())
    {
        databases_without_datalake_catalogs.erase(datalake_it);
        databases_without_datalake_catalogs.emplace(catalog_new_name, db);
    }

    auto local_it = databases_without_remote.find(catalog_old_name);
    if (local_it != databases_without_remote.end())
    {
        databases_without_remote.erase(local_it);
        databases_without_remote.emplace(catalog_new_name, db);
    }

    for (const auto & table_name : tables_in_database)
    {
        auto removed_ref_deps = referential_dependencies.removeDependencies(StorageID{catalog_old_name, table_name}, /* remove_isolated_tables= */ true);
        auto removed_loading_deps = loading_dependencies.removeDependencies(StorageID{catalog_old_name, table_name}, /* remove_isolated_tables= */ true);
        referential_dependencies.addDependencies(StorageID{catalog_new_name, table_name}, removed_ref_deps);
        loading_dependencies.addDependencies(StorageID{catalog_new_name, table_name}, removed_loading_deps);

        /// `view_dependencies` is rewired in both directions: the table being renamed
        /// may be a materialized view (incoming edges from its source) and/or a source
        /// of materialized views (outgoing edges to its dependent MVs). Both sides must
        /// be re-keyed under `new_name`, otherwise lookups by the new name fail and
        /// inserts into the renamed source no longer reach its MVs.
        auto tables_from = view_dependencies.getDependents(StorageID{catalog_old_name, table_name});
        for (const auto & the_table_from : tables_from)
        {
            view_dependencies.removeDependency(the_table_from, StorageID{catalog_old_name, table_name}, /* remove_isolated_tables= */ true);
            addViewDependencyUnlocked(the_table_from, StorageID{catalog_new_name, table_name});
        }

        auto views_from = view_dependencies.getDependencies(StorageID{catalog_old_name, table_name});
        for (const auto & view : views_from)
        {
            view_dependencies.removeDependency(StorageID{catalog_old_name, table_name}, view, /* remove_isolated_tables= */ true);
            addViewDependencyUnlocked(StorageID{catalog_new_name, table_name}, view);
        }
    }
}

void DatabaseCatalog::updateMetadataFile(const String & database_name, const ASTPtr & create_query)
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const String catalog_db_name = resolveCatalogDatabaseName(database_name, ns);
    const String logical_db_name = resolveLogicalDatabaseName(database_name, ns);
    std::lock_guard lock{databases_mutex};
    if (!create_query)
        throw Exception(ErrorCodes::THERE_IS_NO_QUERY, "Unable to show the create query of database {}", backQuoteIfNeed(logical_db_name));

    auto * ast_create_query = create_query->as<ASTCreateQuery>();
    ast_create_query->attach = true;

    WriteBufferFromOwnString statement_buf;
    IAST::FormatSettings format_settings(/*one_line=*/false);
    ast_create_query->format(statement_buf, format_settings);
    writeChar('\n', statement_buf);
    String statement = statement_buf.str();

    auto metadata_file_path = getMetadataFilePath(logical_db_name);
    auto metadata_tmp_file_path = getMetadataTmpFilePath(logical_db_name);
    auto db_it = databases.find(catalog_db_name);
    auto default_db_disk = (db_it != databases.end() && db_it->second) ? db_it->second->getDisk() : getContext()->getDatabaseDisk();

    writeMetadataFile(
        default_db_disk,
        pathToGenericString(metadata_tmp_file_path),
        /*content=*/statement,
        getContext()->getSettingsRef()[Setting::fsync_metadata]);

    try
    {
        /// rename atomically replaces the old file with the new one.
        default_db_disk->replaceFile(pathToGenericString(metadata_tmp_file_path), pathToGenericString(metadata_file_path));
    }
    catch (...)
    {
        default_db_disk->removeFileIfExists(pathToGenericString(metadata_tmp_file_path));
        throw;
    }
}

DatabasePtr DatabaseCatalog::getDatabase(std::string_view database_name) const
{
    chassert(!database_name.empty());
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const String catalog_db_name = resolveCatalogDatabaseName(database_name, ns);
    const String logical_db_name = resolveLogicalDatabaseName(database_name, ns);
    DatabasePtr db;
    {
        std::lock_guard lock{databases_mutex};
        if (auto it = databases.find(catalog_db_name); it != databases.end())
            db = it->second;
    }

    if (!db)
    {
        DatabaseNameHints hints(*this);
        auto names = hints.getHints(logical_db_name);
        if (names.empty())
        {
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuoteIfNeed(logical_db_name));
        }

        throw Exception(
            ErrorCodes::UNKNOWN_DATABASE,
            "Database {} does not exist. Maybe you meant {}?",
            backQuoteIfNeed(logical_db_name),
            backQuoteIfNeed(names[0]));
    }
    return db;
}

DatabasePtr DatabaseCatalog::tryGetDatabase(std::string_view database_name) const
{
    chassert(!database_name.empty());
    const String catalog_db_name = resolveCatalogDatabaseName(database_name, ChdbNamespaceScope::tryGetActive());
    std::lock_guard lock{databases_mutex};
    auto it = databases.find(catalog_db_name);
    if (it == databases.end())
        return {};
    return it->second;
}

DatabasePtr DatabaseCatalog::getDatabase(const UUID & uuid) const
{
    auto db_and_table = tryGetByUUID(uuid);
    if (!db_and_table.first || db_and_table.second)
        throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database UUID {} does not exist", uuid);
    return db_and_table.first;
}

DatabasePtr DatabaseCatalog::tryGetDatabase(const UUID & uuid) const
{
    chassert(uuid != UUIDHelpers::Nil);
    auto db_and_table = tryGetByUUID(uuid);
    if (!db_and_table.first || db_and_table.second)
        return {};
    return db_and_table.first;
}

bool DatabaseCatalog::isDatabaseExist(std::string_view database_name) const
{
    chassert(!database_name.empty());
    const String catalog_db_name = resolveCatalogDatabaseName(database_name, ChdbNamespaceScope::tryGetActive());
    std::lock_guard lock{databases_mutex};
    return databases.contains(catalog_db_name);
}

Databases DatabaseCatalog::getDatabases(GetDatabasesOptions options) const
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    std::lock_guard lock{databases_mutex};
    if (options.with_datalake_catalogs && options.with_remote_databases)
        return filterDatabasesForNamespace(databases, ns);

    if (options.with_datalake_catalogs)
        return filterDatabasesForNamespace(databases_without_remote, ns);

    if (options.with_remote_databases)
        return filterDatabasesForNamespace(databases_without_datalake_catalogs, ns);

    Databases res;
    for (const auto & [database_name, database] : databases_without_datalake_catalogs)
    {
        if (databases_without_remote.contains(database_name))
            res.emplace(database_name, database);
    }
    return filterDatabasesForNamespace(res, ns);
}

bool DatabaseCatalog::isTableExist(const DB::StorageID & table_id, ContextPtr context_) const
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive(context_);
    if (table_id.hasUUID())
    {
        auto db_and_table = tryGetByUUID(table_id.uuid);
        if (!db_and_table.second)
            return false;
        if (ns && !table_id.database_name.empty() && !isPredefinedDatabase(table_id.database_name))
        {
            const String catalog_db_name = resolveCatalogDatabaseName(table_id.database_name, ns);
            DatabasePtr catalog_db;
            {
                std::lock_guard lock{databases_mutex};
                if (auto it = databases.find(catalog_db_name); it != databases.end())
                    catalog_db = it->second;
            }
            return catalogDatabaseHasTable(catalog_db, db_and_table.first, table_id);
        }
        return true;
    }

    const String catalog_db_name = resolveCatalogDatabaseName(table_id.database_name, ns);
    DatabasePtr db;
    {
        std::lock_guard lock{databases_mutex};
        auto iter = databases.find(catalog_db_name);
        if (iter != databases.end())
            db = iter->second;
    }
    return db && db->isTableExist(table_id.table_name, context_);
}

void DatabaseCatalog::assertTableDoesntExist(const StorageID & table_id, ContextPtr context_) const
{
    if (isTableExist(table_id, context_))
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {} already exists.", table_id);
}

DatabasePtr DatabaseCatalog::getDatabaseForTemporaryTables() const
{
    return getDatabase(TEMPORARY_DATABASE);
}

DatabasePtr DatabaseCatalog::getSystemDatabase() const
{
    return getDatabase(SYSTEM_DATABASE);
}

void DatabaseCatalog::addUUIDMapping(const UUID & uuid)
{
    addUUIDMapping(uuid, nullptr, nullptr);
}

void DatabaseCatalog::addUUIDMapping(const UUID & uuid, const DatabasePtr & database, const StoragePtr & table)
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    chassert(database || !table);
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    auto [it, inserted] = map_part.map.try_emplace(uuid, database, table);
    if (inserted)
    {
        /// Mapping must be locked before actually inserting something
        chassert((!database && !table));
        return;
    }

    auto & prev_database = it->second.first;
    auto & prev_table = it->second.second;
    chassert(prev_database || !prev_table);

    if (!prev_database && database)
    {
        /// It's empty mapping, it was created to "lock" UUID and prevent collision. Just update it.
        prev_database = database;
        prev_table = table;
        return;
    }

    /// We are trying to replace existing mapping (prev_database != nullptr), it's logical error
    if (database || table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mapping for table with UUID={} already exists", uuid);
    /// Normally this should never happen, but it's possible when the same UUIDs are explicitly specified in different CREATE queries,
    /// so it's not LOGICAL_ERROR
    /// chDB: No exception if table uuid exist for stateful query
    // throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Mapping for table with UUID={} already exists. It happened due to UUID collision, "
    //                 "most likely because some not random UUIDs were manually specified in CREATE queries.", uuid);
}

void DatabaseCatalog::removeUUIDMapping(const UUID & uuid)
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    auto it = map_part.map.find(uuid);
    if (it == map_part.map.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mapping for table with UUID={} doesn't exist", uuid);
    it->second = {nullptr, nullptr};
}

void DatabaseCatalog::removeUUIDMappingFinally(const UUID & uuid)
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    if (!map_part.map.erase(uuid))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mapping for table with UUID={} doesn't exist", uuid);
}

void DatabaseCatalog::removeUUIDMappingFinallyIfPresent(const UUID & uuid)
{
    if (uuid == UUIDHelpers::Nil)
        return;
    chassert(getFirstLevelIdx(uuid) < uuid_map.size());
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    map_part.map.erase(uuid);
}

void DatabaseCatalog::updateUUIDMapping(const UUID & uuid, DatabasePtr database, StoragePtr table)
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    chassert(database && table);
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    auto it = map_part.map.find(uuid);
    if (it == map_part.map.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mapping for table with UUID={} doesn't exist", uuid);
    auto & prev_database = it->second.first;
    auto & prev_table = it->second.second;
    chassert(prev_database && prev_table);
    prev_database = std::move(database);
    prev_table = std::move(table);
}

bool DatabaseCatalog::replaceUnusedTableInUUIDMapping(const UUID & uuid, const StoragePtr & old_table, StoragePtr new_table)
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    chassert(old_table && new_table);
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    auto it = map_part.map.find(uuid);
    if (it == map_part.map.end() || it->second.second != old_table)
        return false;
    /// The mapping and the caller.
    if (old_table.use_count() != 2)
        return false;
    it->second.second = std::move(new_table);
    return true;
}

bool DatabaseCatalog::hasUUIDMapping(const UUID & uuid)
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    return map_part.map.contains(uuid);
}

std::unique_ptr<DatabaseCatalog> DatabaseCatalog::database_catalog;

DatabaseCatalog::DatabaseCatalog(ContextMutablePtr global_context_)
    : WithMutableContext(global_context_)
    , referential_dependencies{"ReferentialDeps"}
    , loading_dependencies{"LoadingDeps"}
    , view_dependencies{"ViewDeps"}
    , log(getLogger("DatabaseCatalog"))
    , first_async_drop_in_queue(tables_marked_dropped.end())
{
}

DatabaseCatalog & DatabaseCatalog::init(ContextMutablePtr global_context_)
{
    if (database_catalog)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Database catalog is initialized twice. This is a bug.");
    }

    database_catalog.reset(new DatabaseCatalog(global_context_));

    return *database_catalog;
}

DatabaseCatalog & DatabaseCatalog::instance()
{
    if (!database_catalog)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Database catalog is not initialized. This is a bug.");
    }

    return *database_catalog;
}

bool DatabaseCatalog::isAvailable()
{
    return database_catalog != nullptr;
}

void DatabaseCatalog::shutdown(std::function<void()> shutdown_system_logs)
{
    auto compoment_guard = Coordination::setCurrentComponent("DatabaseCatalog::shutdown");
    // The catalog might not be initialized yet by init(global_context). It can
    // happen if some exception was thrown on first steps of startup.
    if (database_catalog)
    {
        database_catalog->shutdownImpl(std::move(shutdown_system_logs));
    }

    database_catalog.reset();
}

void DatabaseCatalog::abandonAfterFork() noexcept
{
    auto * leaked [[maybe_unused]] = database_catalog.release();
}

DatabasePtr DatabaseCatalog::getDatabase(const String & database_name, ContextPtr local_context) const
{
    String resolved_database = local_context->resolveDatabase(database_name);
    return getDatabase(resolved_database);
}

void DatabaseCatalog::addViewDependencyUnlocked(const StorageID & source_table_id, const StorageID & view_id)
{
    /// By name only, see the comment for `view_dependencies`.
    view_dependencies.addDependency(StorageID{source_table_id.getQualifiedName()}, StorageID{view_id.getQualifiedName()});
}

void DatabaseCatalog::removeViewDependency(const StorageID & source_table_id, const StorageID & view_id)
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    std::lock_guard lock{databases_mutex};
    view_dependencies.removeDependency(
        toCatalogStorageID(StorageID{source_table_id.getQualifiedName()}, ns),
        toCatalogStorageID(StorageID{view_id.getQualifiedName()}, ns),
        /* remove_isolated_tables= */ true);
}

std::vector<StorageID> DatabaseCatalog::getDependentViews(const StorageID & source_table_id) const
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    std::lock_guard lock{databases_mutex};
    auto views = view_dependencies.getDependencies(toCatalogStorageID(source_table_id, ns));
    /// See the comment for `view_dependencies`.
    chassert(std::ranges::none_of(views, &StorageID::hasUUID));
    return fromCatalogStorageIDs(views, ns);
}

std::vector<StorageID> DatabaseCatalog::takeSourceViewDependencies(const StorageID & source_table_id)
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const StorageID catalog_source = toCatalogStorageID(source_table_id, ns);
    std::lock_guard lock{databases_mutex};
    auto views = view_dependencies.getDependencies(catalog_source);
    for (const auto & view : views)
        view_dependencies.removeDependency(catalog_source, view, /* remove_isolated_tables= */ true);
    return fromCatalogStorageIDs(views, ns);
}

void DatabaseCatalog::addSourceViewDependencies(const StorageID & source_table_id, const std::vector<StorageID> & view_ids)
{
    if (view_ids.empty())
        return;
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const StorageID catalog_source = toCatalogStorageID(source_table_id, ns);
    std::lock_guard lock{databases_mutex};
    for (const auto & view_id : view_ids)
        addViewDependencyUnlocked(catalog_source, toCatalogStorageID(view_id, ns));
}

std::vector<StorageID> DatabaseCatalog::getReadyDependentViews(const StorageID & source_table_id, const ContextPtr & query_context) const
{
    /// During server startup, not all dependent views may be registered yet.
    /// Return empty to prevent streaming engines from processing with a
    /// partial dependency graph, which would permanently lose data for
    /// views not yet loaded.
    auto global_context = Context::getGlobalContextInstance();
    if (global_context->getApplicationType() == Context::ApplicationType::SERVER
        && !global_context->isServerCompletelyStarted())
        return {};

    auto view_ids = getDependentViews(source_table_id);
    if (view_ids.empty())
        return {};

    for (const auto & view_id : view_ids)
    {
        auto view = tryGetTable(view_id, query_context);
        if (!view)
            return {};

        auto * materialized_view = dynamic_cast<StorageMaterializedView *>(view.get());
        if (materialized_view && !materialized_view->tryGetTargetTable())
            return {};
    }

    return view_ids;
}

DDLGuardPtr DatabaseCatalog::getDDLGuard(const String & database, const String & table, const IDatabase * expected_database)
{
    if (database.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot obtain lock for empty database");

    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const String catalog_db = resolveCatalogDatabaseName(database, ns);
    const String logical_db = resolveLogicalDatabaseName(database, ns);

    DDLGuardPtr guard;
    {
        std::unique_lock lock(ddl_guards_mutex);
        /// TSA does not support unique_lock
        auto db_guard_iter = TSA_SUPPRESS_WARNING_FOR_WRITE(ddl_guards).try_emplace(catalog_db).first;
        DatabaseGuard & db_guard = db_guard_iter->second;
        guard = std::make_unique<DDLGuard>(db_guard.table_guards, db_guard.database_ddl_mutex, std::move(lock), table, catalog_db);
    }

    if (expected_database && expected_database != tryGetDatabase(catalog_db).get())
        throw Exception(ErrorCodes::UNFINISHED, "The database {} was dropped or renamed concurrently", logical_db);

    return guard;
}

DDLGuardPtr DatabaseCatalog::tryGetDDLGuard(
    const String & database, const String & table, const IDatabase * expected_database, std::chrono::milliseconds table_lock_timeout)
{
    if (database.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot obtain lock for empty database");

    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const String catalog_db = resolveCatalogDatabaseName(database, ns);
    const String logical_db = resolveLogicalDatabaseName(database, ns);

    DDLGuardPtr guard;
    {
        std::unique_lock lock(ddl_guards_mutex);
        auto db_guard_iter = TSA_SUPPRESS_WARNING_FOR_WRITE(ddl_guards).try_emplace(catalog_db).first;
        DatabaseGuard & db_guard = db_guard_iter->second;
        guard = std::make_unique<DDLGuard>(db_guard.table_guards, db_guard.database_ddl_mutex, std::move(lock), table, catalog_db, table_lock_timeout);
    }

    if (!guard->ownsTableLock())
        return guard;

    if (expected_database && expected_database != tryGetDatabase(catalog_db).get())
        throw Exception(ErrorCodes::UNFINISHED, "The database {} was dropped or renamed concurrently", logical_db);

    return guard;
}

DDLGuardPtr DatabaseCatalog::tryGetDDLGuardForStorage(
    const StoragePtr & storage,
    const Poco::Timespan & timeout,
    std::function<bool()> is_alive)
{
    /// Wait in short chunks: each chunk blocks on the guard mutex and wakes up as soon as it is
    /// released, the chunk boundary only re-checks `is_alive` and the rename check below.
    static constexpr auto wait_chunk = std::chrono::milliseconds(50);

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(timeout.totalMicroseconds());
    /// A zero or exhausted budget still gets one attempt, `try_lock_for` degrades to `try_lock`.
    for (bool attempted = false; is_alive(); attempted = true)
    {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
        if (attempted && remaining <= std::chrono::milliseconds::zero())
            return nullptr;
        const auto attempt_timeout = std::max(std::chrono::milliseconds::zero(), std::min(wait_chunk, remaining));

        StorageID before = storage->getStorageID();
        DDLGuardPtr guard = tryGetDDLGuard(before.database_name, before.table_name, /*expected_database=*/nullptr, attempt_timeout);
        if (guard->ownsTableLock())
        {
            /// Re-check StorageID: a RENAME could have moved the storage while we were waiting.
            StorageID after = storage->getStorageID();
            if (after.database_name == before.database_name
                && after.table_name == before.table_name
                && after.uuid == before.uuid)
                return guard;
            continue;
        }

        /// An exclusive database DDL is running, waiting it out on the table mutex is pointless.
        if (guard->databaseLockBusy())
            return nullptr;
    }
    return nullptr;
}

DDLGuardPtr DatabaseCatalog::getDDLGuardForStorage(const StoragePtr & storage, const Poco::Timespan & timeout)
{
    auto guard = tryGetDDLGuardForStorage(storage, timeout);
    if (!guard)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
            "Cannot acquire the DDL guard for {}, lock_acquire_timeout is {} ms",
            storage->getStorageID().getNameForLogs(), timeout.totalMilliseconds());
    return guard;
}

DatabaseCatalog::DatabaseGuard & DatabaseCatalog::getDatabaseGuard(const String & database)
{
    const String catalog_db = resolveCatalogDatabaseName(database, ChdbNamespaceScope::tryGetActive());
    DDLGuards::iterator db_guard_iter;
    {
        std::lock_guard lock(ddl_guards_mutex);
        db_guard_iter = ddl_guards.try_emplace(catalog_db).first;
    }
    DatabaseGuard & db_guard = db_guard_iter->second;
    return db_guard;
}

std::unique_lock<SharedMutex> DatabaseCatalog::getExclusiveDDLGuardForDatabase(const String & database)
{
    return std::unique_lock{getDatabaseGuard(database).database_ddl_mutex};
}

std::unique_lock<SharedMutex> DatabaseCatalog::getLockForDropDatabase(const String & database)
{
    return std::unique_lock{getDatabaseGuard(database).restart_replica_mutex};
}

std::optional<std::shared_lock<SharedMutex>> DatabaseCatalog::tryGetLockForRestartReplica(const String & database)
{
    DatabaseGuard & db_guard = getDatabaseGuard(database);
    std::shared_lock lock(db_guard.restart_replica_mutex, std::defer_lock);
    if (lock.try_lock())
        return lock;
    return {};
}

bool DatabaseCatalog::isDictionaryExist(const StorageID & table_id) const
{
    auto storage = tryGetTable(table_id, getContext());
    bool storage_is_dictionary = storage && storage->isDictionary();

    return storage_is_dictionary;
}

StoragePtr DatabaseCatalog::getTable(const StorageID & table_id, ContextPtr local_context) const
{
#if CLICKHOUSE_CLOUD
    if (SharedDatabaseCatalog::initialized())
    {
        if (auto res = SharedDatabaseCatalog::instance().tryGetStorageFromIntentions(table_id, local_context))
            return res;
    }
#endif
    std::optional<Exception> exc;
    auto table = local_context->hasQueryContext() ?
        local_context->getQueryContext()->getOrCacheStorage(table_id, [&](){ return getTableImpl(table_id, local_context, &exc); }).second :
        getTableImpl(table_id, local_context, &exc).second;
    if (!table)
        throw Exception(*exc);
    return table;
}

StoragePtr DatabaseCatalog::tryGetTable(const StorageID & table_id, ContextPtr local_context) const
{
    return local_context->hasQueryContext() ?
        local_context->getQueryContext()->getOrCacheStorage(table_id, [&](){ return getTableImpl(table_id, local_context, nullptr); }).second :
        getTableImpl(table_id, local_context, nullptr).second;
}

DatabaseAndTable DatabaseCatalog::getDatabaseAndTable(const StorageID & table_id, ContextPtr local_context) const
{
    std::optional<Exception> exc;
    auto res = local_context->hasQueryContext() ?
        local_context->getQueryContext()->getOrCacheStorage(table_id, [&](){ return getTableImpl(table_id, local_context, &exc); }) :
        getTableImpl(table_id, local_context, &exc);
    if (!res.second)
        throw Exception(*exc);
    return res;
}

DatabaseAndTable DatabaseCatalog::tryGetDatabaseAndTable(const StorageID & table_id, ContextPtr local_context) const
{
    return local_context->hasQueryContext() ?
        local_context->getQueryContext()->getOrCacheStorage(table_id, [&](){ return getTableImpl(table_id, local_context, nullptr); }) :
        getTableImpl(table_id, local_context, nullptr);
}

void DatabaseCatalog::loadMarkedAsDroppedTables()
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseCatalog::loadMarkedAsDroppedTables");
    // Because some DBs might have a `disk` setting defining the disk to store the table metadata files,
    // we need to check the dropped metadata on these disks, not just the default database disk.
    std::map<String, std::pair<StorageID, DiskPtr>> dropped_metadata;
    String path = pathToGenericString(fs::path("metadata_dropped") / "");

    auto db_map = getDatabases(GetDatabasesOptions{.with_datalake_catalogs = true, .with_remote_databases = true});
    std::set<DiskPtr> metadata_disk_list;
    for (const auto & [_, db] : db_map)
    {
        auto db_disk = db->getDisk();
        if (!db_disk->existsDirectory(path))
            continue;

        metadata_disk_list.insert(std::move(db_disk));
    }

    /// Startup may already have dropped tables, e.g. `SystemLog::prepareUnionTable` replaces union tables.
    /// They are queued with their storage and their UUID mapping is still registered, so only drops of previous runs are loaded here.
    auto is_drop_queued = [this](const DiskPtr & disk, const String & metadata_path)
    {
        std::lock_guard lock(tables_marked_dropped_mutex);
        return std::ranges::any_of(tables_marked_dropped, [&](const TableMarkedAsDropped & dropped)
        {
            return dropped.metadata_path == metadata_path && dropped.db_disk->getName() == disk->getName();
        });
    };

    /// /clickhouse_root/metadata_dropped/ contains files with metadata of tables,
    /// which where marked as dropped by Atomic databases.
    /// Data directories of such tables still exists in store/
    /// and metadata still exists in ZooKeeper for ReplicatedMergeTree tables.
    /// If server restarts before such tables was completely dropped,
    /// we should load them and enqueue cleanup to remove data from store/ and metadata from ZooKeeper
    for (const auto & db_disk : metadata_disk_list)
    {
        for (const auto it = db_disk->iterateDirectory(path); it->isValid(); it->next())
        {
            /// File name has the following format:
            /// database_name.table_name.uuid.sql

            auto sub_path_filename = it->name();

            /// Ignore unexpected files
            if (!sub_path_filename.ends_with(".sql"))
                continue;

            /// Process .sql files with metadata of tables which were marked as dropped
            StorageID dropped_id = StorageID::createEmpty();
            size_t dot_pos = sub_path_filename.find('.');
            if (dot_pos == std::string::npos)
                continue;
            dropped_id.database_name = unescapeForFileName(sub_path_filename.substr(0, dot_pos));

            size_t prev_dot_pos = dot_pos;
            dot_pos = sub_path_filename.find('.', prev_dot_pos + 1);
            if (dot_pos == std::string::npos)
                continue;
            dropped_id.table_name = unescapeForFileName(sub_path_filename.substr(prev_dot_pos + 1, dot_pos - prev_dot_pos - 1));

            prev_dot_pos = dot_pos;
            dot_pos = sub_path_filename.find('.', prev_dot_pos + 1);
            if (dot_pos == std::string::npos)
                continue;
            dropped_id.uuid = parse<UUID>(sub_path_filename.substr(prev_dot_pos + 1, dot_pos - prev_dot_pos - 1));

            String full_path = path + sub_path_filename;
            if (is_drop_queued(db_disk, full_path))
            {
                LOG_DEBUG(log, "Table {} was dropped during this startup and is already queued for removal", dropped_id.getNameForLogs());
                continue;
            }

            dropped_metadata.emplace(std::move(full_path), std::pair{std::move(dropped_id), db_disk});
        }
    }

    if (dropped_metadata.empty())
        return;

    LOG_INFO(log, "Found {} partially dropped tables. Will load them and retry removal.", dropped_metadata.size());

    ThreadPoolCallbackRunnerLocal<void> runner(getDatabaseCatalogDropTablesThreadPool().get(), ThreadName::DROP_TABLES);
    for (const auto & elem : dropped_metadata)
    {
        auto full_path = elem.first;
        auto storage_id = elem.second.first;
        auto db_disk = elem.second.second;
        runner.enqueueAndKeepTrack([this, full_path, storage_id, db_disk]() { this->enqueueDroppedTableCleanup(storage_id, nullptr, db_disk, full_path); });
    }
    runner.waitForAllToFinishAndRethrowFirstError();
}

String DatabaseCatalog::getPathForDroppedMetadata(const StorageID & table_id) const
{
    return pathToGenericString(fs::path("metadata_dropped")
        / fmt::format(
               "{}.{}.{}.sql",
               escapeForFileName(table_id.getDatabaseName()),
               escapeForFileName(table_id.getTableName()),
               toString(table_id.uuid)));
}

String DatabaseCatalog::getPathForMetadata(const StorageID & table_id) const
{
    auto database = getDatabase(table_id.getDatabaseName());
    auto * database_ptr = dynamic_cast<DatabaseOnDisk *>(database.get());

    if (!database_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to get metadata path from database {}", table_id.getDatabaseName());

    auto metadata_path = database_ptr->getMetadataPath();
    if (metadata_path.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty metadata path in database {}", table_id.getDatabaseName());

    return metadata_path + escapeForFileName(table_id.getTableName()) + ".sql";
}

void DatabaseCatalog::enqueueDroppedTableCleanup(
    StorageID table_id, StoragePtr table, DiskPtr db_disk, String dropped_metadata_path, bool ignore_delay)
{
    chassert(table_id.hasUUID());
    chassert(!table || table->getStorageID().uuid == table_id.uuid);
    chassert(dropped_metadata_path == getPathForDroppedMetadata(table_id));

    /// Table was removed from database. Enqueue removal of its data from disk.
    time_t drop_time = 0;
    if (table)
    {
        chassert(hasUUIDMapping(table_id.uuid));
        drop_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
        /// Do not postpone removal of in-memory tables
        ignore_delay = ignore_delay || !table->storesDataOnDisk();
        table->is_dropped = true;
    }
    else
    {
        /// Try load table from metadata to drop it correctly (e.g. remove metadata from zk or remove data from all volumes)
        LOG_INFO(log, "Trying load partially dropped table {} from {}", table_id.getNameForLogs(), dropped_metadata_path);
        ASTPtr ast = DatabaseOnDisk::parseQueryFromMetadata(
            log, getContext(), db_disk, dropped_metadata_path, /*throw_on_error*/ false, /*remove_empty*/ false);
        auto * create = typeid_cast<ASTCreateQuery *>(ast.get());
        chassert(!create || create->uuid == table_id.uuid);

        if (create)
        {
            String data_path = pathToGenericString(getStoreDirPath(table_id.uuid));
            create->setDatabase(table_id.database_name);
            create->setTable(table_id.table_name);
            try
            {
                table = createTableFromAST(*create, table_id.getDatabaseName(), data_path, getContext(), LoadingStrictnessLevel::FORCE_RESTORE).second;
                table->is_dropped = true;
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot load partially dropped table " + table_id.getNameForLogs() +
                                            " from: " + dropped_metadata_path +
                                            ". Parsed query: " + create->formatForLogging() +
                                            ". Will remove metadata and " + data_path +
                                            ". Garbage may be left in ZooKeeper.");
            }
        }
        else
        {
            LOG_WARNING(log, "Cannot parse metadata of partially dropped table {} from {}. Will remove metadata file and data directory. Garbage may be left in /store directory and ZooKeeper.", table_id.getNameForLogs(), dropped_metadata_path);
        }

        addUUIDMapping(table_id.uuid);
        drop_time = db_disk->getLastModified(dropped_metadata_path).epochTime();
    }

    std::lock_guard lock(tables_marked_dropped_mutex);
    if (ignore_delay)
    {
        /// Insert it before first_async_drop_in_queue, so sync drop queries will have priority over async ones,
        /// but the queue will remain fair for multiple sync drop queries.
        tables_marked_dropped.emplace(
            first_async_drop_in_queue, TableMarkedAsDropped{table_id, table, db_disk, dropped_metadata_path, drop_time});
    }
    else
    {
        tables_marked_dropped.push_back(
            {table_id,
             table,
             db_disk,
             dropped_metadata_path,
             drop_time
                 + static_cast<time_t>(getContext()->getServerSettings()[ServerSetting::database_atomic_delay_before_drop_table_sec])});
        if (first_async_drop_in_queue == tables_marked_dropped.end())
            --first_async_drop_in_queue;
    }
    tables_marked_dropped_ids.insert(table_id.uuid);
    CurrentMetrics::add(CurrentMetrics::TablesToDropQueueSize, 1);

    /// If list of dropped tables was empty, start a drop task.
    /// If ignore_delay is set, schedule drop task as soon as possible.
    if (drop_task && (tables_marked_dropped.size() == 1 || ignore_delay))
        (*drop_task)->schedule();
}

void DatabaseCatalog::undropTable(StorageID table_id, std::function<void()> throw_if_cancelled)
{
    auto database = getDatabase(table_id.database_name);
    auto db_disk = database->getDisk();

    /// The table limit is checked below; wait for the database to finish loading first, otherwise
    /// its table list is incomplete and the check would undercount. Do it before taking
    /// `tables_marked_dropped_mutex`, because startup can drop tables.
    database->waitDatabaseStarted();

    String latest_metadata_dropped_path;
    TableMarkedAsDropped dropped_table;
    {
        std::lock_guard lock(tables_marked_dropped_mutex);
        auto latest_drop_time = std::numeric_limits<time_t>::min();
        auto it_dropped_table = tables_marked_dropped.end();
        for (auto it = tables_marked_dropped.begin(); it != tables_marked_dropped.end(); ++it)
        {
            if (it->db_disk && db_disk && it->db_disk->getName() != db_disk->getName())
                continue;
            auto storage_ptr = it->table;
            if (it->table_id.uuid == table_id.uuid &&
                it->table_id.database_name == table_id.database_name &&
                it->table_id.table_name == table_id.table_name)
            {
                it_dropped_table = it;
                dropped_table = *it;
                break;
            }
            /// If table uuid exists, only find tables with equal uuid.
            if (table_id.uuid != UUIDHelpers::Nil)
                continue;
            if (it->table_id.database_name == table_id.database_name &&
                it->table_id.table_name == table_id.table_name &&
                it->drop_time >= latest_drop_time)
            {
                latest_drop_time = it->drop_time;
                it_dropped_table = it;
                dropped_table = *it;
            }
        }
        if (it_dropped_table == tables_marked_dropped.end() || !dynamic_cast<DatabaseOnDisk *>(database.get()))
            throw Exception(ErrorCodes::UNKNOWN_TABLE,
                "Table {} is being dropped, has been dropped, or the database engine does not support UNDROP",
                table_id.getNameForLogs());
        /// Check the limit before moving the metadata file: a table that cannot be attached must
        /// stay in the dropped-table queue, so that `UNDROP` can be retried after freeing a slot.
        if (auto * database_on_disk = dynamic_cast<DatabaseOnDisk *>(database.get()))
            database_on_disk->checkTablesLimit();

        latest_metadata_dropped_path = it_dropped_table->metadata_path;
        String table_metadata_path = getPathForMetadata(it_dropped_table->table_id);

        /// a table is successfully marked undropped,
        /// if and only if its metadata file was moved to a database.
        /// This maybe throw exception.
        db_disk->moveFile(latest_metadata_dropped_path, table_metadata_path);

        if (first_async_drop_in_queue == it_dropped_table)
            ++first_async_drop_in_queue;
        tables_marked_dropped.erase(it_dropped_table);
        /// Erase a single occurrence: the same UUID may be present more than once (CREATE OR REPLACE with a fixed UUID).
        auto id_it = tables_marked_dropped_ids.find(dropped_table.table_id.uuid);
        chassert(id_it != tables_marked_dropped_ids.end());
        if (id_it != tables_marked_dropped_ids.end())
            tables_marked_dropped_ids.erase(id_it);
        else
            LOG_ERROR(log, "Table {} is missing from tables_marked_dropped_ids while being undropped, it's a bug",
                      dropped_table.table_id.getNameForLogs());
        CurrentMetrics::sub(CurrentMetrics::TablesToDropQueueSize, 1);
    }

    LOG_INFO(log, "Attaching undropped table {} (metadata moved from {})",
             dropped_table.table_id.getNameForLogs(), latest_metadata_dropped_path);

    /// It's unsafe to create another instance while the old one exists
    /// We cannot wait on shared_ptr's refcount, so it's busy wait
    while (!isSharedPtrUnique(dropped_table.table))
    {
        if (throw_if_cancelled)
            throw_if_cancelled(); /// throws QUERY_WAS_CANCELLED if the query has been killed
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    dropped_table.table.reset();

    auto ast_attach = make_intrusive<ASTCreateQuery>();
    ast_attach->attach = true;
    ast_attach->setDatabase(dropped_table.table_id.database_name);
    ast_attach->setTable(dropped_table.table_id.table_name);

    auto query_context = Context::createCopy(getContext());
    /// Attach table needs to acquire ddl guard, that has already been acquired in undrop table,
    /// and cannot be acquired in the attach table again.
    InterpreterCreateQuery interpreter(ast_attach, query_context);
    interpreter.setForceAttach(true);
    interpreter.setForceRestoreData(true);
    interpreter.setDontNeedDDLGuard();  /// It's already locked by caller
    interpreter.execute();

    LOG_INFO(log, "Table {} was successfully undropped.", dropped_table.table_id.getNameForLogs());
}

std::tuple<size_t, size_t> DatabaseCatalog::getDroppedTablesCountAndInuseCount()
{
    std::lock_guard lock(tables_marked_dropped_mutex);

    size_t in_use_count = 0;
    for (const auto & item : tables_marked_dropped)
    {
        bool in_use = item.table && !isSharedPtrUnique(item.table);
        in_use_count += in_use;
    }
    return {tables_marked_dropped.size(), in_use_count};
}

time_t DatabaseCatalog::getMinDropTime()
{
    time_t min_drop_time = std::numeric_limits<time_t>::max();
    for (const auto & item : tables_marked_dropped)
    {
        min_drop_time = std::min(min_drop_time, item.drop_time);
    }
    return min_drop_time;
}

DatabaseCatalog::TablesMarkedAsDropped DatabaseCatalog::getTablesToDrop()
{
    time_t current_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    TablesMarkedAsDropped result;

    std::lock_guard lock(tables_marked_dropped_mutex);

    for (auto it = tables_marked_dropped.begin(); it != tables_marked_dropped.end();)
    {
        bool in_use = it->table && !isSharedPtrUnique(it->table);
        bool old_enough = it->drop_time <= current_time;
        if (!in_use && old_enough)
        {
            if (first_async_drop_in_queue == it)
                ++first_async_drop_in_queue;
            result.splice(result.end(), tables_marked_dropped, it++);
        }
        else
            ++it;
    }

    return result;
}

void DatabaseCatalog::rescheduleDropTableTask()
{
    std::lock_guard lock(tables_marked_dropped_mutex);

    if (tables_marked_dropped.empty())
        return;

    if (first_async_drop_in_queue != tables_marked_dropped.begin())
    {
        (*drop_task)->scheduleAfter(0);
        return;
    }

    time_t current_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    auto min_drop_time = getMinDropTime();
    time_t schedule_after_ms = min_drop_time > current_time ? (min_drop_time - current_time) * 1000 : 0;

    (*drop_task)->scheduleAfter(schedule_after_ms);
}

void DatabaseCatalog::dropTablesParallel(TablesMarkedAsDropped tables_to_drop)
{
    if (tables_to_drop.empty())
        return;

    ThreadPoolCallbackRunnerLocal<void> runner(getDatabaseCatalogDropTablesThreadPool().get(), ThreadName::DROP_TABLES);

    /// Handle cases when enqueueAndKeepTrack() **itself** throws, i.e. CANNOT_SCHEDULE_TASK
    auto it = tables_to_drop.begin();
    SCOPE_EXIT({
        runner.waitForAllToFinish();
        if (it != tables_to_drop.end())
        {
            std::lock_guard lock(tables_marked_dropped_mutex);
            tables_marked_dropped.splice(tables_marked_dropped.end(), tables_to_drop, it, tables_to_drop.end());
        }
    });

    for (; it != tables_to_drop.end(); ++it)
    {
        auto job = [this, table_iterator = it] ()
        {
            try
            {
                dropTableFinally(*table_iterator);

                /// The UUID mapping is gone (dropTableFinally above) but the id is still in
                /// tables_marked_dropped_ids until the guarded erase below: window for a same-UUID re-drop.
                FailPointInjection::pauseFailPoint(FailPoints::database_catalog_drop_finally_before_id_erase);

                /// The dropped storage is destroyed before the waiters of `DROP ... SYNC` see the drop finished.
                table_iterator->table.reset();

                TableMarkedAsDropped table_to_delete_without_lock;
                {
                    std::lock_guard lock(tables_marked_dropped_mutex);

                    /// Erase a single occurrence: the same UUID may be present more than once (CREATE OR REPLACE with a fixed UUID).
                    auto id_it = tables_marked_dropped_ids.find(table_iterator->table_id.uuid);
                    chassert(id_it != tables_marked_dropped_ids.end());
                    if (id_it != tables_marked_dropped_ids.end())
                        tables_marked_dropped_ids.erase(id_it);
                    else
                        LOG_ERROR(log, "Table {} is missing from tables_marked_dropped_ids while being dropped, it's a bug",
                                  table_iterator->table_id.getNameForLogs());

                    table_to_delete_without_lock = std::move(*table_iterator);

                    wait_table_finally_dropped.notify_all();
                }

                FailPointInjection::pauseFailPoint(FailPoints::database_catalog_drop_finally_after_notify);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot drop table " + table_iterator->table_id.getNameForLogs() +
                                            ". Will retry later.");
                std::lock_guard lock(tables_marked_dropped_mutex);

                table_iterator->drop_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()) + getContext()->getServerSettings()[ServerSetting::database_catalog_drop_error_cooldown_sec];
                tables_marked_dropped.emplace_back(std::move(*table_iterator));

                if (first_async_drop_in_queue == tables_marked_dropped.end())
                    --first_async_drop_in_queue;
            }
        };

        runner.enqueueAndKeepTrack(std::move(job));
    }

    runner.waitForAllToFinishAndRethrowFirstError();
}

void DatabaseCatalog::dropTableDataTask()
{
    /// Background task that removes data of tables which were marked as dropped by Atomic databases.
    /// Table can be removed when it's not used by queries and drop_delay_sec elapsed since it was marked as dropped.

    auto [drop_tables_count, drop_tables_in_use_count] = getDroppedTablesCountAndInuseCount();

    auto tables_to_drop = getTablesToDrop();

    if (!tables_to_drop.empty())
    {
        LOG_INFO(log, "Have {} tables in drop queue ({} of them are in use), will try drop {} tables",
            drop_tables_count, drop_tables_in_use_count, tables_to_drop.size());

        try
        {
            dropTablesParallel(std::move(tables_to_drop));
        }
        catch (...)
        {
            /// We don't re-throw exception, because we are in a background pool.
            tryLogCurrentException(log, "Cannot drop tables. Will retry later.");
        }
    }

    rescheduleDropTableTask();
}

void DatabaseCatalog::dropTableFinally(const TableMarkedAsDropped & table)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseCatalog::dropTableFinally");
    auto db_disk = table.db_disk;

    if (table.table)
    {
        table.table->drop();
    }

    /// Check if we are interested in a particular disk
    ///   or it is better to bypass it e.g. to avoid interactions with a remote storage
    auto is_disk_eligible_for_search = [](DiskPtr disk, std::shared_ptr<MergeTreeData> storage)
    {
        bool is_disk_eligible = !disk->isBroken() && !disk->isReadOnly();

        /// Disk is not actually used by MergeTree table
        if (is_disk_eligible && storage && !storage->getStoragePolicy()->tryGetVolumeIndexByDiskName(disk->getName()).has_value())
        {
            SearchOrphanedPartsDisks mode = (*storage->getSettings())[MergeTreeSetting::search_orphaned_parts_disks];
            is_disk_eligible = mode == SearchOrphanedPartsDisks::ANY || (mode == SearchOrphanedPartsDisks::LOCAL && !disk->isRemote());
        }

        return is_disk_eligible;
    };

    /// Even if table is not loaded, try remove its data from disks.
    for (const auto & [disk_name, disk] : getContext()->getDisksMap())
    {
        String data_path = pathToGenericString(getStoreDirPath(table.table_id.uuid));
        auto table_merge_tree = castStorage<MergeTreeData>(table.table, DeferredTable::Skip);
        if (!is_disk_eligible_for_search(disk, table_merge_tree) || !disk->existsDirectory(data_path))
            continue;

        LOG_INFO(log, "Removing data directory {} of dropped table {} from disk {}", data_path, table.table_id.getNameForLogs(), disk_name);
        disk->removeRecursive(data_path);
    }

    LOG_INFO(log, "Removing metadata {} of dropped table {}", table.metadata_path, table.table_id.getNameForLogs());
    db_disk->removeFileIfExists(pathToGenericString(fs::path(table.metadata_path)));

    removeUUIDMappingFinally(table.table_id.uuid);
    CurrentMetrics::sub(CurrentMetrics::TablesToDropQueueSize, 1);
}

String DatabaseCatalog::getPathForUUID(const UUID & uuid)
{
    const size_t uuid_prefix_len = 3;
    return toString(uuid).substr(0, uuid_prefix_len) + '/' + toString(uuid) + '/';
}

void DatabaseCatalog::waitTableFinallyDropped(const UUID & uuid, std::function<void()> throw_if_cancelled)
{
    if (uuid == UUIDHelpers::Nil)
        return;

    LOG_DEBUG(log, "Waiting for table {} to be finally dropped", toString(uuid));
    UniqueLock lock{tables_marked_dropped_mutex};

    while (tables_marked_dropped_ids.contains(uuid) && !is_shutting_down)
    {
        if (throw_if_cancelled)
            throw_if_cancelled(); /// throws QUERY_WAS_CANCELLED or TIMEOUT_EXCEEDED if the query has been killed
        wait_table_finally_dropped.wait_for(lock.getUnderlyingLock(), std::chrono::seconds(1));
    }

    const bool has_table = tables_marked_dropped_ids.contains(uuid);
    LOG_DEBUG(log, "Done waiting for the table {} to be dropped. The outcome: {}", toString(uuid), has_table ? "table still exists" : "table dropped successfully");

    if (has_table)
        throw Exception(ErrorCodes::UNFINISHED, "Did not finish dropping the table with UUID {} because the server is shutting down, "
                                                "will finish after restart", uuid);
}

void DatabaseCatalog::addDependencies(
    const StorageID & table_id,
    const std::vector<StorageID> & new_referential_dependencies,
    const std::vector<StorageID> & new_loading_dependencies,
    const std::vector<StorageID> & new_view_dependencies)
{
    if (new_referential_dependencies.empty() && new_loading_dependencies.empty() && new_view_dependencies.empty())
        return;
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const StorageID catalog_table_id = toCatalogStorageID(table_id, ns);
    std::lock_guard lock{databases_mutex};
    if (!new_referential_dependencies.empty())
        referential_dependencies.addDependencies(catalog_table_id, toCatalogStorageIDs(new_referential_dependencies, ns));
    if (!new_loading_dependencies.empty())
        loading_dependencies.addDependencies(catalog_table_id, toCatalogStorageIDs(new_loading_dependencies, ns));
    if (!new_view_dependencies.empty())
    {
        for (const auto & new_view_dependency : new_view_dependencies)
            addViewDependencyUnlocked(toCatalogStorageID(new_view_dependency, ns), catalog_table_id);
    }
}

void DatabaseCatalog::addDependencies(
    const QualifiedTableName & table_name,
    const TableNamesSet & new_referential_dependencies,
    const TableNamesSet & new_loading_dependencies,
    const TableNamesSet & new_view_dependencies)
{
    if (new_referential_dependencies.empty() && new_loading_dependencies.empty() && new_view_dependencies.empty())
        return;
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const QualifiedTableName catalog_table_name = toCatalogQualifiedName(table_name, ns);
    std::lock_guard lock{databases_mutex};
    if (!new_referential_dependencies.empty())
        referential_dependencies.addDependencies(catalog_table_name, toCatalogTableNamesSet(new_referential_dependencies, ns));
    if (!new_loading_dependencies.empty())
        loading_dependencies.addDependencies(catalog_table_name, toCatalogTableNamesSet(new_loading_dependencies, ns));

    if (!new_view_dependencies.empty())
    {
        for (const auto & new_view_dependency : new_view_dependencies)
            addViewDependencyUnlocked(StorageID{toCatalogQualifiedName(new_view_dependency, ns)}, StorageID{catalog_table_name});
    }
    view_dependencies.log();
}

void DatabaseCatalog::addDependencies(
    const TablesDependencyGraph & new_referential_dependencies,
    const TablesDependencyGraph & new_loading_dependencies,
    const TablesDependencyGraph & new_view_dependencies)
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    std::lock_guard lock{databases_mutex};
    referential_dependencies.mergeWith(toCatalogDependencyGraph(new_referential_dependencies, ns));
    loading_dependencies.mergeWith(toCatalogDependencyGraph(new_loading_dependencies, ns));

    for (auto & table_id : new_view_dependencies.getTables())
    {
        const StorageID catalog_table_id = toCatalogStorageID(table_id, ns);
        for (auto & dependency : new_view_dependencies.getDependencies(table_id))
            addViewDependencyUnlocked(catalog_table_id, toCatalogStorageID(dependency, ns));
    }
}

std::vector<StorageID> DatabaseCatalog::getReferentialDependencies(const StorageID & table_id) const
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    std::lock_guard lock{databases_mutex};
    return fromCatalogStorageIDs(referential_dependencies.getDependencies(toCatalogStorageID(table_id, ns)), ns);
}

std::vector<StorageID> DatabaseCatalog::getReferentialDependents(const StorageID & table_id) const
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    std::lock_guard lock{databases_mutex};
    return fromCatalogStorageIDs(referential_dependencies.getDependents(toCatalogStorageID(table_id, ns)), ns);
}

std::vector<StorageID> DatabaseCatalog::getLoadingDependencies(const StorageID & table_id) const
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    std::lock_guard lock{databases_mutex};
    return fromCatalogStorageIDs(loading_dependencies.getDependencies(toCatalogStorageID(table_id, ns)), ns);
}

std::vector<StorageID> DatabaseCatalog::getLoadingDependents(const StorageID & table_id) const
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    std::lock_guard lock{databases_mutex};
    return fromCatalogStorageIDs(loading_dependencies.getDependents(toCatalogStorageID(table_id, ns)), ns);
}

std::tuple<std::vector<StorageID>, std::vector<StorageID>, std::vector<StorageID>> DatabaseCatalog::removeDependencies(
    const StorageID & table_id, bool check_referential_dependencies, bool check_loading_dependencies, bool is_drop_database, bool is_mv)
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const StorageID catalog_table_id = toCatalogStorageID(table_id, ns);
    std::lock_guard lock{databases_mutex};
    checkTableCanBeRemovedOrRenamedUnlocked(catalog_table_id, check_referential_dependencies, check_loading_dependencies, is_drop_database);
    std::vector<StorageID> old_view_dependencies;

    if (is_mv)
    {
        auto tables_from = view_dependencies.getDependents(catalog_table_id);
        for (const auto & the_table_from : tables_from)
        {
            view_dependencies.removeDependency(the_table_from, catalog_table_id, /* remove_isolated_tables= */ true);
            old_view_dependencies.push_back(fromCatalogStorageID(the_table_from, ns));
        }
    }

    return {
        fromCatalogStorageIDs(referential_dependencies.removeDependencies(catalog_table_id, /* remove_isolated_tables= */ true), ns),
        fromCatalogStorageIDs(loading_dependencies.removeDependencies(catalog_table_id, /* remove_isolated_tables= */ true), ns),
        old_view_dependencies};
}

void DatabaseCatalog::updateDependencies(
    const StorageID & table_id,
    const TableNamesSet & new_referential_dependencies,
    const TableNamesSet & new_loading_dependencies,
    const TableNamesSet & new_view_dependencies)
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const StorageID catalog_table_id = toCatalogStorageID(table_id, ns);
    std::lock_guard lock{databases_mutex};
    /// By name only, like every other edge of these graphs.
    const StorageID table_name_id{catalog_table_id.getQualifiedName()};
    referential_dependencies.removeDependencies(table_name_id, /* remove_isolated_tables= */ true);
    loading_dependencies.removeDependencies(table_name_id, /* remove_isolated_tables= */ true);
    if (!new_referential_dependencies.empty())
        referential_dependencies.addDependencies(table_name_id, toCatalogTableNamesSet(new_referential_dependencies, ns));
    if (!new_loading_dependencies.empty())
        loading_dependencies.addDependencies(table_name_id, toCatalogTableNamesSet(new_loading_dependencies, ns));
    auto tables_from = view_dependencies.getDependents(catalog_table_id);
    for (const auto & the_table_from : tables_from)
        view_dependencies.removeDependency(the_table_from, catalog_table_id, /* remove_isolated_tables= */ true);
    if (!new_view_dependencies.empty())
    {
        chassert(new_view_dependencies.size() == 1);
        /// `table_id` comes from `ALTER` and has the UUID of the view, unlike the ids of the other queries.
        addViewDependencyUnlocked(StorageID{toCatalogQualifiedName(*new_view_dependencies.begin(), ns)}, catalog_table_id);
    }
}

void DatabaseCatalog::checkTableCanBeRemovedOrRenamed(
    const StorageID & table_id, bool check_referential_dependencies, bool check_loading_dependencies, bool is_drop_database) const
{
    if (!check_referential_dependencies && !check_loading_dependencies)
        return;
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    std::lock_guard lock{databases_mutex};
    checkTableCanBeRemovedOrRenamedUnlocked(toCatalogStorageID(table_id, ns), check_referential_dependencies, check_loading_dependencies, is_drop_database);
}

void DatabaseCatalog::checkTableCanBeRemovedOrRenamedUnlocked(
    const StorageID & removing_table, bool check_referential_dependencies, bool check_loading_dependencies, bool is_drop_database) const
{
    chassert(!check_referential_dependencies || !check_loading_dependencies); /// These flags must not be both set.
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    std::vector<StorageID> dependents;
    if (check_referential_dependencies)
        dependents = referential_dependencies.getDependents(removing_table);
    else if (check_loading_dependencies)
        dependents = loading_dependencies.getDependents(removing_table);
    else
        return;

    if (!is_drop_database)
    {
        if (!dependents.empty())
            throw Exception(ErrorCodes::HAVE_DEPENDENT_OBJECTS, "Cannot drop or rename {}, because some tables depend on it: {}",
                            fromCatalogStorageID(removing_table, ns), fmt::join(fromCatalogStorageIDs(dependents, ns), ", "));
        return;
    }

    /// For DROP DATABASE we should ignore dependent tables from the same database.
    /// `InterpreterDropQuery::executeToDatabaseImpl` unloads tables in reverse topological order of loading
    /// and referential dependencies, so a dependent is always dropped before the tables it depends on.
    std::vector<StorageID> from_other_databases;
    for (const auto & dependent : dependents)
        if (dependent.database_name != removing_table.database_name)
            from_other_databases.push_back(fromCatalogStorageID(dependent, ns));

    if (!from_other_databases.empty())
        throw Exception(ErrorCodes::HAVE_DEPENDENT_OBJECTS, "Cannot drop or rename {}, because some tables depend on it: {}",
                        fromCatalogStorageID(removing_table, ns), fmt::join(from_other_databases, ", "));
}

void DatabaseCatalog::checkTableCanBeAddedWithNoCyclicDependencies(
    const QualifiedTableName & table_name,
    const TableNamesSet & new_referential_dependencies,
    const TableNamesSet & new_loading_dependencies)
{
    if (new_referential_dependencies.empty() && new_loading_dependencies.empty())
        return;

    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const QualifiedTableName catalog_table_name = toCatalogQualifiedName(table_name, ns);
    const TableNamesSet catalog_ref_deps = toCatalogTableNamesSet(new_referential_dependencies, ns);
    const TableNamesSet catalog_load_deps = toCatalogTableNamesSet(new_loading_dependencies, ns);

    std::lock_guard lock{databases_mutex};

    StorageID table_id = StorageID{catalog_table_name};

    auto check = [&](TablesDependencyGraph & dependencies, const TableNamesSet & new_dependencies)
    {
        auto old_dependencies = dependencies.removeDependencies(table_id);
        dependencies.addDependencies(catalog_table_name, new_dependencies);
        auto restore_dependencies = [&]()
        {
            dependencies.removeDependencies(table_id);
            if (!old_dependencies.empty())
                dependencies.addDependencies(table_id, old_dependencies);
        };

        if (dependencies.hasCyclicDependencies())
        {
            auto cyclic_dependencies_description = dependencies.describeCyclicDependencies();
            restore_dependencies();
            throw Exception(
                ErrorCodes::INFINITE_LOOP,
                "Cannot add dependencies for '{}', because it will lead to cyclic dependencies: {}",
                table_name.getFullName(),
                cyclic_dependencies_description);
        }

        restore_dependencies();
    };

    check(referential_dependencies, catalog_ref_deps);
    check(loading_dependencies, catalog_load_deps);
}

void DatabaseCatalog::checkTableCanBeRenamedWithNoCyclicDependencies(const StorageID & from_table_id, const StorageID & to_table_id)
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const StorageID catalog_from = toCatalogStorageID(from_table_id, ns);
    const StorageID catalog_to = toCatalogStorageID(to_table_id, ns);
    std::lock_guard lock{databases_mutex};

    auto check = [&](TablesDependencyGraph & dependencies)
    {
        auto old_dependencies = dependencies.removeDependencies(catalog_from);
        dependencies.addDependencies(catalog_to, old_dependencies);
        auto restore_dependencies = [&]()
        {
            dependencies.removeDependencies(catalog_to);
            dependencies.addDependencies(catalog_from, old_dependencies);
        };

        if (dependencies.hasCyclicDependencies())
        {
            auto cyclic_dependencies_description = dependencies.describeCyclicDependencies();
            restore_dependencies();
            throw Exception(
                ErrorCodes::INFINITE_LOOP,
                "Cannot rename '{}' to '{}', because it will lead to cyclic dependencies: {}",
                from_table_id.getFullTableName(),
                to_table_id.getFullTableName(),
                cyclic_dependencies_description);
        }

        restore_dependencies();
    };

    check(referential_dependencies);
    check(loading_dependencies);
}

void DatabaseCatalog::checkTablesCanBeExchangedWithNoCyclicDependencies(const StorageID & table_id_1, const StorageID & table_id_2)
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    const StorageID catalog_1 = toCatalogStorageID(table_id_1, ns);
    const StorageID catalog_2 = toCatalogStorageID(table_id_2, ns);
    std::lock_guard lock{databases_mutex};

    auto check = [&](TablesDependencyGraph & dependencies)
    {
        auto old_dependencies_1 = dependencies.removeDependencies(catalog_1);
        auto old_dependencies_2 = dependencies.removeDependencies(catalog_2);
        dependencies.addDependencies(catalog_1, old_dependencies_2);
        dependencies.addDependencies(catalog_2, old_dependencies_1);
        auto restore_dependencies = [&]()
        {
            dependencies.removeDependencies(catalog_1);
            dependencies.removeDependencies(catalog_2);
            dependencies.addDependencies(catalog_1, old_dependencies_1);
            dependencies.addDependencies(catalog_2, old_dependencies_2);
        };

        if (dependencies.hasCyclicDependencies())
        {
            auto cyclic_dependencies_description = dependencies.describeCyclicDependencies();
            restore_dependencies();
            throw Exception(
                ErrorCodes::INFINITE_LOOP,
                "Cannot exchange '{}' and '{}', because it will lead to cyclic dependencies: {}",
                table_id_1.getFullTableName(),
                table_id_2.getFullTableName(),
                cyclic_dependencies_description);
        }

        restore_dependencies();
    };

    check(referential_dependencies);
    check(loading_dependencies);
}

void DatabaseCatalog::checkDatabaseCanBeRenamedWithNoCyclicDependencies(
    const String & old_database_name, const String & new_database_name, const Strings & tables_in_database)
{
    const ChdbNamespace * ns = ChdbNamespaceScope::tryGetActive();
    std::lock_guard lock{databases_mutex};
    checkDatabaseCanBeRenamedWithNoCyclicDependenciesUnlocked(
        resolveCatalogDatabaseName(old_database_name, ns),
        resolveCatalogDatabaseName(new_database_name, ns),
        tables_in_database);
}

void DatabaseCatalog::checkDatabaseCanBeRenamedWithNoCyclicDependenciesUnlocked(
    const String & old_database_name, const String & new_database_name, const Strings & tables_in_database) const
{
    auto check = [&](const TablesDependencyGraph & dependencies)
    {
        TablesDependencyGraph after_rename = dependencies;
        for (const auto & table_name : tables_in_database)
        {
            auto old_dependencies = after_rename.removeDependencies(StorageID{old_database_name, table_name}, /* remove_isolated_tables= */ true);
            after_rename.addDependencies(StorageID{new_database_name, table_name}, old_dependencies);
        }

        if (after_rename.hasCyclicDependencies())
            throw Exception(
                ErrorCodes::INFINITE_LOOP,
                "Cannot rename database {} to {}, because it will lead to cyclic dependencies: {}",
                backQuoteIfNeed(old_database_name),
                backQuoteIfNeed(new_database_name),
                after_rename.describeCyclicDependencies());
    };

    check(referential_dependencies);
    check(loading_dependencies);
}

void DatabaseCatalog::reloadDisksTask()
{
    std::set<String> disks;
    {
        std::lock_guard lock{reload_disks_mutex};
        disks.swap(disks_to_reload);
    }

    for (auto & database : getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        // WARNING: In case of `async_load_databases = true` getTablesIterator() call wait for all table in the database to be loaded.
        // WARNING: It means that no database will be able to update configuration until all databases are fully loaded.
        // TODO: We can split this task by table or by database to make loaded table operate as usual.
        auto it = database.second->getTablesIterator(getContext());
        while (it->isValid())
        {
            auto table = it->table();
            try
            {
                table->initializeDiskOnConfigChange(disks);
            }
            catch (const std::exception & e)
            {
                LOG_WARNING(log, "Fail to reinitialize disks [{}] for table {}, error: {}", fmt::join(disks, ","), table->getName(), e.what());
            }
            catch (...)
            {
                LOG_WARNING(log, "Fail to reinitialize disks [{}] for table {}", fmt::join(disks, ","), table->getName());
            }
            it->next();
        }
    }

    std::lock_guard lock{reload_disks_mutex};
    if (!disks_to_reload.empty()) /// during reload, another disks configuration change
        (*reload_disks_task)->scheduleAfter(DBMS_DEFAULT_DISK_RELOAD_PERIOD_SEC * 1000);
}

void DatabaseCatalog::triggerReloadDisksTask(const Strings & new_added_disks)
{
    std::lock_guard lock{reload_disks_mutex};
    disks_to_reload.insert(new_added_disks.begin(), new_added_disks.end());
    (*reload_disks_task)->schedule();
}

void DatabaseCatalog::stopReplicatedDDLQueries()
{
    replicated_ddl_queries_enabled = false;
}

void DatabaseCatalog::startReplicatedDDLQueries()
{
    replicated_ddl_queries_enabled = true;
}

bool DatabaseCatalog::canPerformReplicatedDDLQueries() const
{
    return replicated_ddl_queries_enabled;
}

/// chdb: chdb session query need to fix the path.
void DatabaseCatalog::fixPath(const String & path)
{
    getContext()->setPath(path);
}

void DatabaseCatalog::loadMarkedAsDroppedTablesForDisk(const DiskPtr & db_disk, ContextMutablePtr ns_context)
{
    if (!db_disk)
        return;

    const String dropped_dir = pathToGenericString(fs::path("metadata_dropped") / "");
    if (!db_disk->existsDirectory(dropped_dir))
        return;

    ChdbNamespaceScope ns_scope(ns_context ? ns_context->getChdbNamespace() : nullptr);
    std::vector<std::pair<String, StorageID>> pending;
    for (const auto it = db_disk->iterateDirectory(dropped_dir); it->isValid(); it->next())
    {
        const auto sub_path_filename = it->name();
        if (!sub_path_filename.ends_with(".sql"))
            continue;

        StorageID dropped_id = StorageID::createEmpty();
        size_t dot_pos = sub_path_filename.find('.');
        if (dot_pos == std::string::npos)
            continue;
        dropped_id.database_name = unescapeForFileName(sub_path_filename.substr(0, dot_pos));

        size_t prev_dot_pos = dot_pos;
        dot_pos = sub_path_filename.find('.', prev_dot_pos + 1);
        if (dot_pos == std::string::npos)
            continue;
        dropped_id.table_name = unescapeForFileName(sub_path_filename.substr(prev_dot_pos + 1, dot_pos - prev_dot_pos - 1));

        prev_dot_pos = dot_pos;
        dot_pos = sub_path_filename.find('.', prev_dot_pos + 1);
        if (dot_pos == std::string::npos)
            continue;
        if (!tryParse(dropped_id.uuid, sub_path_filename.substr(prev_dot_pos + 1, dot_pos - prev_dot_pos - 1))
            || dropped_id.uuid == UUIDHelpers::Nil)
            continue;

        pending.emplace_back(dropped_dir + sub_path_filename, std::move(dropped_id));
    }

    for (const auto & [full_path, storage_id] : pending)
    {
        try
        {
            const String data_path = pathToGenericString(getStoreDirPath(storage_id.uuid));
            if (!db_disk->isReadOnly())
            {
                if (db_disk->existsDirectory(data_path))
                    db_disk->removeRecursive(data_path);
                db_disk->removeFileIfExists(full_path);
            }
            removeUUIDMappingFinallyIfPresent(storage_id.uuid);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Failed to clean partially dropped table {} from {}", storage_id.getNameForLogs(), full_path));
        }
    }
}

void DatabaseCatalog::cleanupChdbNamespace(const ChdbNamespacePtr & ns, ContextMutablePtr ns_context)
{
    if (!ns || is_shutting_down)
        return;

    ChdbNamespaceScope ns_scope(ns);
    ContextMutablePtr effective_context = ns_context ? ns_context : getContext();

    std::vector<std::pair<String, DatabasePtr>> owned_databases;
    {
        std::lock_guard lock(databases_mutex);
        for (const auto & [catalog_name, database] : databases)
        {
            if (ns->ownsCatalogName(catalog_name))
                owned_databases.emplace_back(String(ns->stripPrefix(catalog_name)), database);
        }
    }

    /// Flush buffered rows (e.g. Buffer tables) before detaching/dropping any database in the namespace.
    std::vector<StoragePtr> buffered_tables;
    std::vector<UUID> uuids_to_purge;
    for (const auto & [logical_name, database] : owned_databases)
    {
        if (UUID db_uuid = database->getUUID(); db_uuid != UUIDHelpers::Nil)
            uuids_to_purge.push_back(db_uuid);

        try
        {
            for (auto it = database->getTablesIterator(effective_context, {}, /*skip_not_loaded=*/true); it->isValid(); it->next())
            {
                if (UUID u = it->uuid(); u != UUIDHelpers::Nil)
                    uuids_to_purge.push_back(u);
                if (auto tbl = it->table())
                {
                    if (UUID tu = tbl->getStorageID().uuid; tu != UUIDHelpers::Nil)
                        uuids_to_purge.push_back(tu);
                    buffered_tables.push_back(std::move(tbl));
                }
            }
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Failed to enumerate active tables of database {}", backQuoteIfNeed(logical_name)));
        }

        try
        {
            for (auto dit = database->getDetachedTablesIterator(effective_context, {}, /*skip_not_loaded=*/true); dit->isValid(); dit->next())
            {
                if (UUID du = dit->uuid(); du != UUIDHelpers::Nil)
                    uuids_to_purge.push_back(du);
            }
        }
        catch (...)
        {
        }
    }

    for (size_t pass = 0; pass <= buffered_tables.size(); ++pass)
    {
        size_t flushed = 0;
        for (const auto & table : buffered_tables)
        {
            if (!table)
                continue;
            try
            {
                flushed += table->flushBufferedRowsBeforeShutdown();
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to flush buffered rows of {}", table->getStorageID().getNameForLogs()));
            }
        }
        if (flushed == 0)
            break;
    }
    buffered_tables.clear();

    for (const auto & [logical_name, database] : owned_databases)
    {
        if (ns->is_memory)
        {
            Strings table_names;
            try
            {
                for (auto it = database->getTablesIterator(effective_context, {}, /*skip_not_loaded=*/false); it->isValid(); it->next())
                {
                    table_names.push_back(it->name());
                    if (auto tbl = it->table())
                    {
                        if (UUID tu = tbl->getStorageID().uuid; tu != UUIDHelpers::Nil)
                            uuids_to_purge.push_back(tu);
                    }
                }
            }
            catch (...)
            {
            }

            for (const auto & table_name : table_names)
            {
                try
                {
                    if (auto tbl = database->tryGetTable(table_name, effective_context))
                        tbl->flushAndShutdown(/*is_drop=*/true);
                    database->dropTable(effective_context, table_name, /*sync=*/true);
                }
                catch (...)
                {
                    tryLogCurrentException(log, fmt::format("Failed to drop table {}.{}", backQuoteIfNeed(logical_name), backQuoteIfNeed(table_name)));
                }
            }

            try
            {
                detachDatabase(effective_context, logical_name, /*drop=*/true, /*check_empty=*/false);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to drop memory database {}", backQuoteIfNeed(logical_name)));
            }
        }
        else
        {
            try
            {
                detachDatabase(effective_context, logical_name, /*drop=*/false, /*check_empty=*/false);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to detach persistent database {}", backQuoteIfNeed(logical_name)));
            }
        }
    }

    /// Synchronously finish any pending async table drops targeting this namespace's disk
    /// before its StatusFile lock and DiskLocal are released.
    if (ns->disk)
    {
        TablesMarkedAsDropped ns_dropped_tables;
        {
            std::lock_guard lock(tables_marked_dropped_mutex);
            for (auto it = tables_marked_dropped.begin(); it != tables_marked_dropped.end();)
            {
                if (it->db_disk.get() == ns->disk.get())
                {
                    if (first_async_drop_in_queue == it)
                        ++first_async_drop_in_queue;
                    ns_dropped_tables.splice(ns_dropped_tables.end(), tables_marked_dropped, it++);
                }
                else
                {
                    ++it;
                }
            }
        }

        for (auto & dropped : ns_dropped_tables)
        {
            const UUID dropped_uuid = dropped.table_id.uuid;
            try
            {
                dropTableFinally(dropped);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to finalize dropped table {}", dropped.table_id.getNameForLogs()));
            }
            dropped.table.reset();
            {
                std::lock_guard lock(tables_marked_dropped_mutex);
                if (auto id_it = tables_marked_dropped_ids.find(dropped_uuid); id_it != tables_marked_dropped_ids.end())
                    tables_marked_dropped_ids.erase(id_it);
                wait_table_finally_dropped.notify_all();
            }
        }
    }

    for (const UUID & uuid : uuids_to_purge)
        removeUUIDMappingFinallyIfPresent(uuid);

    {
        std::lock_guard lock(databases_mutex);
        auto owns_id = [&](const StorageID & id) { return ns->ownsCatalogName(id.database_name); };
        referential_dependencies.removeTablesIf(owns_id);
        loading_dependencies.removeTablesIf(owns_id);
        view_dependencies.removeTablesIf(owns_id);
    }

    {
        std::lock_guard lock(ddl_guards_mutex);
        for (auto it = ddl_guards.begin(); it != ddl_guards.end();)
        {
            if (ns->ownsCatalogName(it->first) && it->second.table_guards.empty())
                it = ddl_guards.erase(it);
            else
                ++it;
        }
    }
}

static void maybeUnlockUUID(UUID uuid)
{
    if (uuid == UUIDHelpers::Nil)
        return;

    chassert(DatabaseCatalog::instance().hasUUIDMapping(uuid));
    auto db_and_table = DatabaseCatalog::instance().tryGetByUUID(uuid);
    if (!db_and_table.first && !db_and_table.second)
    {
        DatabaseCatalog::instance().removeUUIDMappingFinally(uuid);
        return;
    }
    chassert(db_and_table.first || !db_and_table.second);
}

TemporaryLockForUUIDDirectory::TemporaryLockForUUIDDirectory(UUID uuid_)
    : uuid(uuid_)
{
    if (uuid != UUIDHelpers::Nil)
        DatabaseCatalog::instance().addUUIDMapping(uuid);
}

TemporaryLockForUUIDDirectory::~TemporaryLockForUUIDDirectory()
{
    maybeUnlockUUID(uuid);
}

TemporaryLockForUUIDDirectory::TemporaryLockForUUIDDirectory(TemporaryLockForUUIDDirectory && rhs) noexcept
    : uuid(rhs.uuid)
{
    rhs.uuid = UUIDHelpers::Nil;
}

TemporaryLockForUUIDDirectory & TemporaryLockForUUIDDirectory::operator = (TemporaryLockForUUIDDirectory && rhs) noexcept
{
    maybeUnlockUUID(uuid);
    uuid = rhs.uuid;
    rhs.uuid = UUIDHelpers::Nil;
    return *this;
}


DDLGuard::DDLGuard(Map & map_, SharedMutex & db_mutex_, std::unique_lock<std::mutex> guards_lock_, const String & elem, const String & database_name, std::optional<std::chrono::milliseconds> try_timeout)
        : map(map_), db_mutex(db_mutex_), guards_lock(std::move(guards_lock_))
{
    it = map.emplace(elem, Entry{std::make_unique<std::timed_mutex>(), 0}).first;
    ++it->second.counter;
    guards_lock.unlock();
    if (try_timeout)
    {
        table_lock = std::unique_lock(*it->second.mutex, std::defer_lock);
        if (!table_lock.try_lock_for(*try_timeout))
            return;
    }
    else
    {
        table_lock = std::unique_lock(*it->second.mutex);
    }
    is_database_guard = elem.empty();
    if (is_database_guard)
        return;

    if (try_timeout)
    {
        /// Single attempt: try-variant callers handle contention themselves, never sleep or throw here.
        if (!db_mutex.try_lock_shared())
        {
            database_lock_busy = true;
            table_lock.unlock();
            return;
        }
    }
    else
    {
        static constexpr int MAX_TRY = 10;
        static constexpr UInt64 INTERVAL_MS = 100;
        bool acquired_db_mutex_lock = false;
        for (int i = 0; i < MAX_TRY; ++i)
        {
            acquired_db_mutex_lock = db_mutex.try_lock_shared();
            if (acquired_db_mutex_lock)
                break;

            if (!DatabaseCatalog::instance().isDatabaseExist(database_name))
            {
                releaseTableLock();
                throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} is currently dropped or renamed", database_name);
            }

            sleepForMilliseconds(INTERVAL_MS);
        }
        if (!acquired_db_mutex_lock)
        {
            releaseTableLock();
            throw Exception(
                ErrorCodes::TIMEOUT_EXCEEDED,
                "Unable to acquire the database lock of {} after {} ms",
                database_name,
                MAX_TRY * INTERVAL_MS);
        }
    }
    db_mutex_held = true;
}

void DDLGuard::releaseTableLock() noexcept
{
    if (table_lock_removed)
        return;

    table_lock_removed = true;
    guards_lock.lock();
    UInt32 counter = --it->second.counter;
    if (table_lock.owns_lock())
        table_lock.unlock();
    if (counter == 0)
        map.erase(it);
    guards_lock.unlock();
}

DDLGuard::~DDLGuard()
{
    if (db_mutex_held)
        db_mutex.unlock_shared();
    releaseTableLock();
}


std::pair<String, String> TableNameHints::getHintForTable(const String & table_name) const
{
    /// Ask the prompter for several ranked candidates (closest first), not only the single closest
    /// one. A `SHOW_DICTIONARIES`-only grant can make the closest raw name a hidden table that must
    /// not be suggested; in that case we still want to offer a slightly farther dictionary the user
    /// is allowed to see, instead of masking it and falling back to the bare error.
    auto results = NamePrompter<max_hint_candidates>::getHints(table_name, getAllRegisteredNames());

    /// Return the closest candidate the user is actually allowed to see. Scanning past hidden names
    /// (rather than checking only the closest) is what lets a `SHOW_DICTIONARIES`-only user still get
    /// a dictionary hint when a closer hidden table would otherwise mask it. The visibility check is
    /// cheap for `SHOW_TABLES`-covered names and loads at most one table per remaining candidate.
    for (const auto & candidate : results)
    {
        /// Skip an exact match from the same database - suggesting the same name is not helpful. This
        /// can happen when a table name appears in `getAllRegisteredNames` but the table itself cannot
        /// be retrieved (e.g., during server startup when a table has not yet been loaded, or when the
        /// table is looked up by a stale UUID and a new table with the same name exists), and also on
        /// the remasked `SHOW CREATE DICTIONARY` path where the exact name is a hidden table. Skip only
        /// this one candidate and keep scanning - a slightly farther but visible name in this database
        /// (e.g. a dictionary such a user may see) is still a useful hint and must not be masked by it.
        if (candidate == table_name)
            continue;

        if (isHintNameVisible(candidate))
            return std::make_pair(database->getDatabaseName(), candidate);
    }

    /// Nothing else visible in this database - the table may still exist in another one.
    return getExtendedHintForTable(table_name);
}

std::pair<String, String> TableNameHints::getExtendedHintForTable(const String & table_name) const
{
    /// load all available databases from the DatabaseCatalog instance
    auto & database_catalog = DatabaseCatalog::instance();
    /// Data lake catalogs and remote databases are skipped: listing their tables is a request to another server.
    auto all_databases = database_catalog.getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false, .with_remote_databases = false});

    /// Cross-database hints would otherwise leak existence of databases the user cannot `SHOW`.
    /// Match the access checks done by `DatabaseNameHints`: skip databases the user does not have
    /// `SHOW_DATABASES` on. Per-table `SHOW_TABLES` filtering is applied inside `getAllRegisteredNames`.
    auto access = context ? context->getAccess() : nullptr;
    const bool need_to_check_access_for_databases = access && !access->isGranted(AccessType::SHOW_DATABASES);

    /// Pick the closest match across all databases, not just the first match found.
    /// Returning the first database with any match is non-deterministic when several
    /// databases contain similarly named tables (e.g. concurrent runs of the same
    /// stateless test in the flaky check), and the closest hint is more useful.
    std::pair<String, String> best_match;
    size_t best_distance = std::numeric_limits<size_t>::max();

    for (const auto & [db_name, db] : all_databases)
    {
        /// this case should be covered already by getHintForTable
        if (database && db_name == database->getDatabaseName())
            continue;

        /// An `Overlay` database lists the tables of its sources, which can be remote databases; its sources are visited on their own.
        if (!db->ownsTables())
            continue;

        if (need_to_check_access_for_databases && !access->isGranted(AccessType::SHOW_DATABASES, db_name))
            continue;

        TableNameHints hints(db, context);
        auto results = NamePrompter<max_hint_candidates>::getHints(table_name, hints.getAllRegisteredNames());
        /// As in `getHintForTable`, pick the closest candidate the user may actually see. Scanning
        /// past hidden names (rather than checking only the closest) means a `SHOW_DICTIONARIES`-only
        /// user still gets a dictionary hint when a closer hidden table would otherwise mask it.
        for (const auto & candidate : results)
        {
            if (!hints.isHintNameVisible(candidate))
                continue;

            /// Candidates are ordered closest-first, so the first visible one is the closest visible
            /// one for this database and no farther candidate here can beat it.
            size_t distance = levenshteinDistanceCaseInsensitive(candidate, table_name);
            if (distance < best_distance)
            {
                best_distance = distance;
                best_match = std::make_pair(db_name, candidate);
            }
            break;
        }
    }
    return best_match;
}

VectorWithMemoryTracking<String> TableNameHints::getAllRegisteredNames() const
{
    if (!database)
        return {};
    if (context && isReplayWithoutUser(*context))
        return {};
    /// `DataLakeCatalog::getAllTableNames` lists all tables from remote catalog - expensive. Skip when user opted out.
    if (database->isDatalakeCatalog() && context && !context->getSettingsRef()[Setting::show_data_lake_catalogs_in_system_tables])
        return {};
    if (database->isRemoteDatabase() && context && !context->getSettingsRef()[Setting::show_remote_databases_in_system_tables])
        return {};
    auto names = database->getAllTableNames(context);

    /// Filter out names the user cannot `SHOW`, otherwise the hint can leak the existence of
    /// tables (e.g. for the cross-database hint search in `getExtendedHintForTable`).
    ///
    /// This is a cheap, name-only filter - it never loads a table. `SHOW CREATE DICTIONARY` is
    /// authorized with `SHOW_DICTIONARIES`, which does not imply `SHOW_TABLES`, so a name visible
    /// only through that grant is kept here as a candidate. Whether such a candidate is really a
    /// dictionary (and not a table whose existence must stay hidden) is verified later by
    /// `isHintNameVisible`, which runs only for the few names that actually match the query - not
    /// for every table, which would otherwise foreground-load the whole database on a single typo.
    if (context)
    {
        const auto access = context->getAccess();
        const String & database_name = database->getDatabaseName();
        const bool need_to_check_access_for_tables = !access->isGranted(AccessType::SHOW_TABLES, database_name);
        if (need_to_check_access_for_tables)
        {
            std::erase_if(names, [&](const String & name)
            {
                return !access->isGranted(AccessType::SHOW_TABLES, database_name, name)
                    && !access->isGranted(AccessType::SHOW_DICTIONARIES, database_name, name);
            });
        }
    }
    return names;
}

bool TableNameHints::isHintNameVisible(const String & name) const
{
    if (!database || !context)
        return true;

    const auto access = context->getAccess();
    const String & database_name = database->getDatabaseName();

    /// Fast path: a name the user may `SHOW TABLES` is always safe to suggest, without any load.
    if (access->isGranted(AccessType::SHOW_TABLES, database_name, name))
        return true;

    /// Otherwise the name survived `getAllRegisteredNames` only because of a `SHOW_DICTIONARIES`
    /// grant. That grant does not tell tables and dictionaries apart, so verify the object really
    /// is a dictionary before suggesting it - suggesting a table here would leak the existence of a
    /// table the user is not allowed to see. This loads a single table (the matched candidate),
    /// never the whole database.
    if (access->isGranted(AccessType::SHOW_DICTIONARIES, database_name, name))
    {
        /// Fail closed. `TableNameHints` is shared by generic unknown-table lookups
        /// (`IDatabase::getTable`, `DatabaseCatalog::tryGetTable`, `IdentifierResolver`, ...), not
        /// only by the guarded `SHOW CREATE` wrapper, and `tryGetTable` on ordinary/atomic databases
        /// waits for the matched table to start up and rethrows any load error. Computing a hint must
        /// never replace the original `UNKNOWN_TABLE` with an unrelated startup/load failure, so treat
        /// any such error - like a name that turned out not to be a dictionary - as "not visible".
        try
        {
            auto table = database->tryGetTable(name, context);
            return table && table->isDictionary();
        }
        catch (...)
        {
            /// Ok to swallow: this runs only while formatting a hint. Any load error is not the
            /// reason the lookup failed, and it will resurface when the user really touches the table.
            return false;
        }
    }

    return false;
}

}
