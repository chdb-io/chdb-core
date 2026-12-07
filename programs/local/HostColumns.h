#pragma once

#include "chdb.h"

#include <Columns/IColumn.h>
#include <Core/Block.h>
#include <DataTypes/IDataType.h>
#include <Storages/IStorage.h>

#include <memory>
#include <vector>

namespace CHDB
{

/// One column of a table in the caller's memory: a chdb_column_source, checked, with its type
/// resolved. chDB borrows the memory it points to (see chdb_register_table in chdb.h).
class HostColumn
{
public:
    /// Throws BAD_ARGUMENTS naming the column when the descriptor does not add up.
    HostColumn(const chdb_column_source & source, uint64_t row_count);

    const String & getName() const { return name; }
    const DB::DataTypePtr & getType() const { return type; }

    /// Rows [begin, end) as a column of getType().
    DB::ColumnPtr read(size_t begin, size_t end) const;

private:
    enum class Conversion : uint8_t
    {
        Cast,   /// read the layout's own type, then cast to `type` (none if they are equal)
        Time,   /// a date or time type, counted in time_unit since epoch_offset
        Bool,   /// any number, 0 is false
        Nothing, /// Nullable(Nothing): every row is NULL
    };

    DB::ColumnPtr readRows(size_t begin, size_t end) const;
    DB::ColumnPtr readNullMap(size_t begin, size_t end) const;
    DB::ColumnPtr readValues(size_t begin, size_t end, const DB::ColumnPtr & null_map) const;
    DB::ColumnPtr readTimes(size_t begin, size_t end, const DB::ColumnPtr & null_map) const;
    DB::ColumnPtr readBools(size_t begin, size_t end, const DB::ColumnPtr & null_map) const;
    DB::ColumnPtr readNothing(size_t begin, size_t end, const DB::ColumnPtr & null_map) const;
    bool isNull(size_t row) const;

    String name;
    DB::DataTypePtr type;          /// what the column becomes
    DB::DataTypePtr layout_type;   /// what the layout reads as, Nullable when the column has nulls
    Conversion conversion = Conversion::Cast;

    chdb_layout layout;
    size_t value_width = 0;
    const void * values = nullptr;
    const int64_t * offsets = nullptr;
    const int64_t * lengths = nullptr;

    chdb_null_encoding null_encoding;
    const uint8_t * nulls = nullptr;
    int64_t null_bit_offset = 0;
    int64_t null_sentinel = 0;

    chdb_time_unit time_unit;
    int64_t epoch_offset = 0;

    chdb_layout code_layout = CHDB_LAYOUT_UNSUPPORTED;
    int64_t code_base = 0;
    DB::ColumnPtr dictionary;      /// the dictionary's strings, copied when the table is registered
};

/// A registered table. The caller's destroy callback runs when the last holder lets go: the
/// storage, and every scan reading it.
class HostTable
{
public:
    HostTable(std::vector<HostColumn> columns_, uint64_t row_count_, void * user_data_, void (*destroy_)(void *));
    ~HostTable();

    HostTable(const HostTable &) = delete;
    HostTable & operator=(const HostTable &) = delete;

    const std::vector<HostColumn> & getColumns() const { return columns; }
    uint64_t getRowCount() const { return row_count; }

    /// For a registration that failed: the caller keeps its data, and destroy must not run.
    void cancelDestroy() { destroy = nullptr; }

private:
    std::vector<HostColumn> columns;
    uint64_t row_count;
    void * user_data;
    void (*destroy)(void *);
};

using HostTablePtr = std::shared_ptr<HostTable>;

}

namespace DB
{

/// The read-only storage behind a table registered with chdb_register_table: a temporary table of
/// the connection's session. Scans read ranges of rows straight from the caller's memory.
class StorageHostColumns final : public IStorage
{
public:
    StorageHostColumns(const StorageID & table_id, CHDB::HostTablePtr table_);

    String getName() const override { return "HostColumns"; }

    Pipe read(
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    bool supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr) const override { return true; }
    std::optional<UInt64> totalRows(ContextPtr) const override { return table->getRowCount(); }

private:
    CHDB::HostTablePtr table;
};

}
