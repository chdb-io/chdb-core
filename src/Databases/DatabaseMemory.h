#pragma once

#include <Core/UUID.h>
#include <Databases/DatabasesCommon.h>
#include <Common/escapeForFileName.h>
#include <Common/SecretString.h>
#include <Parsers/ASTCreateQuery.h>


namespace Poco { class Logger; }


namespace DB
{

/** A non-persistent database to store temporary data.
  * It doesn't make any manipulations with filesystem.
  * All tables are created by calling code.
  * TODO: Maybe DatabaseRuntime is more suitable class name.
  */
class DatabaseMemory final : public DatabaseWithOwnTablesBase
{
public:
    DatabaseMemory(const String & name_, ContextPtr context);
    DatabaseMemory(const String & name_, UUID uuid, ContextPtr context);

    String getEngineName() const override { return "Memory"; }
    UUID getUUID() const override { return db_uuid; }

    void createTable(
        ContextPtr context,
        const String & table_name,
        const StoragePtr & table,
        const ASTPtr & query) override;

    void dropTable(
        ContextPtr context,
        const String & table_name,
        bool sync) override;

    void renameTable(
        ContextPtr local_context,
        const String & table_name,
        IDatabase & to_database,
        const String & to_table_name,
        bool exchange,
        bool dictionary) override;

    ASTPtr getCreateTableQueryImpl(const String & name, ContextPtr context, bool throw_on_error) const override;

    void checkMetadataFilenameAvailability(const String & table_name) const override;
    bool canReattachTableWithFullDefinition() const override { return false; }

    /// DatabaseMemory allows to create tables, which store data on disk.
    /// It's needed to create such tables in default database of clickhouse-local.
    /// TODO May be it's better to use DiskMemory for such tables.
    ///      To save data on disk it's possible to explicitly CREATE DATABASE db ENGINE=Ordinary in clickhouse-local.
    String getTableDataPath(const String & table_name) const override;
    String getTableDataPath(const ASTCreateQuery & query) const override { return tableDataPath(query.getTable(), query.uuid); }

    UUID tryGetTableUUID(const String & table_name) const override;

    void drop(ContextPtr context) override;

    void alterTable(ContextPtr local_context, const StorageID & table_id, const StorageInMemoryMetadata & metadata, bool validate_new_create_query) override;

    std::vector<std::pair<ASTPtr, StoragePtr>> getTablesForBackup(const FilterByNameFunction & filter, const ContextPtr & local_context) const override;

protected:
    ASTPtr getCreateDatabaseQueryImpl() const override TSA_REQUIRES(mutex);

private:
    /// chdb_spec: where a table keeps its data on disk. The tables of a chDB `:memory:` namespace keep it under their
    /// UUID, as in an Atomic database: a table created again under the name of a dropped one must not reuse the
    /// dropped one's directory, whose files Windows may still hold open.
    String tableDataPath(const String & table_name, const UUID & table_uuid) const;

    void removeDataPath(ContextPtr local_context);
    void checkMetadataFilenameAvailabilityUnlocked(const String & table_name) const TSA_REQUIRES(mutex);

    const String data_path;
    const UUID db_uuid;
    const bool data_paths_by_uuid;
    /// SecretString instead of an AST, so that credentials in the create query do not rest in core-dumpable memory.
    using NameToCreateQuery = std::unordered_map<String, SecretString>;
    NameToCreateQuery create_queries TSA_GUARDED_BY(mutex);
};

}
