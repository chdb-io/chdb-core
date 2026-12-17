/// The Host Columns section of chdb.h: tables registered from the caller's memory, and results kept
/// as column views.

#include "chdb.h"
#include "chdb-internal.h"
#include "ChdbClient.h"
#include "ColumnsResult.h"
#include "ForkGuard.h"
#include "HostColumns.h"
#include "QueryResult.h"

#include <Interpreters/DatabaseCatalog.h>
#include <Common/Exception.h>

#include <cstring>
#include <unordered_set>

using namespace DB;

namespace
{

chdb_result * errorResult(String message)
{
    return reinterpret_cast<chdb_result *>(new CHDB::MaterializedQueryResult(std::move(message)));
}

chdb_result * successResult()
{
    return reinterpret_cast<chdb_result *>(new CHDB::MaterializedQueryResult(CHDB::ResultBuffer(), 0, 0, 0, 0, 0));
}

/// The message of the exception being handled.
String currentMessage()
{
    try
    {
        throw;
    }
    catch (const Exception & e)
    {
        return getExceptionMessage(e, false);
    }
    catch (const std::exception & e)
    {
        return e.what();
    }
    catch (...)
    {
        return getCurrentExceptionMessage(false);
    }
}

CHDB::ColumnsQueryResult * columnsResult(chdb_result * result)
{
    return result ? dynamic_cast<CHDB::ColumnsQueryResult *>(reinterpret_cast<CHDB::QueryResult *>(result)) : nullptr;
}

const CHDB::ColumnView * viewOf(chdb_column column)
{
    return reinterpret_cast<const CHDB::ColumnView *>(column);
}

chdb_column handleOf(const CHDB::ColumnView * view)
{
    return reinterpret_cast<chdb_column>(const_cast<CHDB::ColumnView *>(view));
}

chdb_result * runColumnsQuery(chdb_connection conn, const char * query, size_t query_len, const NameToNameMap & params)
{
    if (CHDB::isForkedAfterEngineInit())
        return errorResult(CHDB::forkedAfterEngineInitError());
    if (!conn)
        return errorResult("Unexpected null connection");
    auto * connection = reinterpret_cast<chdb_conn *>(conn);
    if (!checkConnectionValidity(connection))
        return errorResult("Invalid or closed connection");
    if (!query)
        return errorResult("Unexpected null query");

    try
    {
        auto * client = static_cast<DB::ChdbClient *>(connection->server);
        CHDB::CApiQueryParameterGuard guard(client, params);
        auto query_result = client->executeMaterializedQuery(
            query, query_len, CHUNK_COLLECT_FORMAT_NAME, std::strlen(CHUNK_COLLECT_FORMAT_NAME));
        if (!query_result)
            return errorResult("Query processing failed");
        if (!query_result->getError().empty())
            return errorResult(query_result->getError());
        if (query_result->getType() != CHDB::QueryResultType::RESULT_TYPE_CHUNK)
            return errorResult("Expected a chunk-collecting result for column output");
        return reinterpret_cast<chdb_result *>(
            new CHDB::ColumnsQueryResult(static_cast<CHDB::ChunkQueryResult &>(*query_result)));
    }
    catch (...)
    {
        return errorResult(currentMessage());
    }
}

}

extern "C" {

chdb_result * chdb_register_table(
    chdb_connection conn, const char * table_name,
    const chdb_column_source * const * columns, size_t column_count,
    uint64_t row_count,
    void * user_data, void (*destroy)(void * user_data))
{
    if (CHDB::isForkedAfterEngineInit())
        return errorResult(CHDB::forkedAfterEngineInitError());
    if (!conn)
        return errorResult("Unexpected null connection");
    auto * connection = reinterpret_cast<chdb_conn *>(conn);
    if (!checkConnectionValidity(connection))
        return errorResult("Invalid or closed connection");
    if (!table_name || !*table_name)
        return errorResult("The table needs a name");
    if (!columns || column_count == 0)
        return errorResult("The table needs at least one column");

    CHDB::HostTablePtr table;
    try
    {
        std::vector<CHDB::HostColumn> host_columns;
        host_columns.reserve(column_count);
        std::unordered_set<String> names;
        for (size_t i = 0; i < column_count; ++i)
        {
            const chdb_column_source * source = columns[i];
            if (!source)
                return errorResult(fmt::format("Column {} has no descriptor", i));
            if (source->struct_size < sizeof(chdb_column_source))
                return errorResult(fmt::format(
                    "Column {}: struct_size is {}, smaller than the {} of chdb_column_source", i, source->struct_size, sizeof(chdb_column_source)));
            /// A newer caller's struct may be larger: read the fields this engine knows.
            chdb_column_source known{};
            std::memcpy(&known, source, sizeof(known));
            host_columns.emplace_back(known, row_count);
            if (!names.insert(host_columns.back().getName()).second)
                return errorResult(fmt::format("Column '{}' appears twice", host_columns.back().getName()));
        }

        table = std::make_shared<CHDB::HostTable>(std::move(host_columns), row_count, user_data, destroy);
        static_cast<DB::ChdbClient *>(connection->server)->addTemporaryTable(
            table_name, [&](const StorageID & table_id) { return std::make_shared<StorageHostColumns>(table_id, table); });
        return successResult();
    }
    catch (...)
    {
        /// Nothing is registered: the caller keeps its data, and destroy must not run.
        if (table)
            table->cancelDestroy();
        return errorResult(currentMessage());
    }
}

chdb_result * chdb_unregister_table(chdb_connection conn, const char * table_name)
{
    if (CHDB::isForkedAfterEngineInit())
        return errorResult(CHDB::forkedAfterEngineInitError());
    if (!conn)
        return errorResult("Unexpected null connection");
    auto * connection = reinterpret_cast<chdb_conn *>(conn);
    if (!checkConnectionValidity(connection))
        return errorResult("Invalid or closed connection");
    if (!table_name)
        return errorResult("Unexpected null table name");

    try
    {
        auto holder = static_cast<DB::ChdbClient *>(connection->server)->takeTemporaryTable(
            table_name, [](const IStorage & storage) { return dynamic_cast<const StorageHostColumns *>(&storage) != nullptr; });
        if (!holder)
            return errorResult(fmt::format("No table {} is registered on this connection", table_name));
        /// Drops the table: destroy runs now, unless a scan still reads it.
        holder.reset();
        return successResult();
    }
    catch (...)
    {
        return errorResult(currentMessage());
    }
}

chdb_result * chdb_query_columns_n(chdb_connection conn, const char * query, size_t query_len)
{
    return runColumnsQuery(conn, query, query_len, {});
}

chdb_result * chdb_query_columns_with_params_n(
    chdb_connection conn,
    const char * query,
    size_t query_len,
    const char * const * param_names,
    const size_t * param_name_lens,
    const char * const * param_values,
    const size_t * param_value_lens,
    size_t param_count)
{
    try
    {
        return runColumnsQuery(
            conn, query, query_len, CHDB::buildParameterMap(param_names, param_name_lens, param_values, param_value_lens, param_count));
    }
    catch (...)
    {
        return errorResult(currentMessage());
    }
}

uint64_t chdb_result_row_count(chdb_result * result)
{
    const auto * columns = columnsResult(result);
    return columns ? columns->row_count : 0;
}

uint64_t chdb_result_chunk_count(chdb_result * result)
{
    const auto * columns = columnsResult(result);
    return columns ? columns->chunk_views.size() : 0;
}

chdb_column chdb_result_column(chdb_result * result, uint64_t chunk, int col)
{
    const auto * columns = columnsResult(result);
    if (!columns || chunk >= columns->chunk_views.size() || col < 0)
        return nullptr;
    const auto & views = columns->chunk_views[chunk];
    return static_cast<size_t>(col) < views.size() ? handleOf(views[col].get()) : nullptr;
}

uint32_t chdb_column_layout(chdb_column column)
{
    return column ? viewOf(column)->layout : CHDB_LAYOUT_UNSUPPORTED;
}

const char * chdb_column_type(chdb_column column)
{
    return column ? viewOf(column)->type_name.c_str() : nullptr;
}

uint64_t chdb_column_row_count(chdb_column column)
{
    return column ? viewOf(column)->row_count : 0;
}

uint32_t chdb_column_value_width(chdb_column column)
{
    return column ? viewOf(column)->value_width : 0;
}

const void * chdb_column_values(chdb_column column)
{
    return column ? viewOf(column)->values : nullptr;
}

const uint64_t * chdb_column_offsets(chdb_column column)
{
    return column ? viewOf(column)->offsets : nullptr;
}

const uint8_t * chdb_column_null_map(chdb_column column)
{
    return column ? viewOf(column)->null_map : nullptr;
}

size_t chdb_column_child_count(chdb_column column)
{
    return column ? viewOf(column)->children.size() : 0;
}

chdb_column chdb_column_child(chdb_column column, size_t index)
{
    if (!column || index >= viewOf(column)->children.size())
        return nullptr;
    return handleOf(viewOf(column)->children[index].get());
}

const char * chdb_column_child_name(chdb_column column, size_t index)
{
    if (!column || index >= viewOf(column)->child_names.size())
        return nullptr;
    return viewOf(column)->child_names[index].c_str();
}

}
