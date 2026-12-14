#pragma once

#include "chdb.h"
#include "QueryResult.h"

#include <Columns/IColumn.h>
#include <DataTypes/IDataType.h>
#include <Processors/Chunk.h>

#include <memory>
#include <vector>

namespace CHDB
{

/// A column of a chdb_query_columns_n() result, as a chdb_column handle exposes it (chdb.h). Its
/// pointers point into the result's chunks, or into columns the view keeps when it had to build the
/// documented layout: a materialized LowCardinality, UUID bytes, the text of a type without a layout.
struct ColumnView
{
    String type_name;
    uint32_t layout = CHDB_LAYOUT_UNSUPPORTED;
    uint64_t row_count = 0;
    uint32_t value_width = 0;
    const void * values = nullptr;
    const uint64_t * offsets = nullptr;
    const uint8_t * null_map = nullptr;
    std::vector<std::unique_ptr<ColumnView>> children;
    std::vector<String> child_names;
    std::vector<DB::ColumnPtr> keep;

    static std::unique_ptr<ColumnView> build(DB::ColumnPtr column, DB::DataTypePtr type);
};

/// What chdb_query_columns_n() returns: the metrics of a materialized result, without a buffer, and
/// the result set as chunks of column views.
class ColumnsQueryResult : public MaterializedQueryResult
{
public:
    explicit ColumnsQueryResult(ChunkQueryResult & chunk_result);

    uint64_t row_count = 0;
    std::vector<std::vector<std::unique_ptr<ColumnView>>> chunk_views;

private:
    std::vector<DB::Chunk> chunks;
};

}
