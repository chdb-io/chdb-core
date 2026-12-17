#include "chdb.h"
#include "chdb-internal.h"
#include "ArrowStreamRegistry.h"
#include "EmbeddedSession.h"
#include "ForkGuard.h"

#include <arrow/c/abi.h>

#include <memory>
#include <vector>

/// Holds the connection open while it registers, and gives its registry: names are scoped to the connection.
static CHDB::ChdbConnectionLease leaseToRegister(chdb_connection conn, const char * table_name)
{
    if (CHDB::isForkedAfterEngineInit() || !table_name)
        return {};
    return CHDB::acquireConnectionLease(conn);
}

static CHDB::ArrowStreamRegistry & registryOf(const CHDB::ChdbConnectionLease & lease)
{
    auto * registry = lease.getClient()->getArrowStreamRegistry();
    return registry ? *registry : CHDB::ArrowStreamRegistry::instance();
}

/// Registers batches the caller keeps in memory. A failed registration never calls destroy.
static chdb_state chdb_register_arrow_batches(
    chdb_connection conn,
    const char * table_name,
    ArrowSchema * schema,
    std::vector<ArrowArray *> batches,
    void * user_data,
    void (*destroy)(void *))
{
    auto lease = leaseToRegister(conn, table_name);
    if (!lease || !schema || !schema->release)
        return CHDBError;
    for (const auto * batch : batches)
        if (!batch || !batch->release || batch->n_children != schema->n_children)
            return CHDBError;

    std::shared_ptr<CHDB::ArrowBatchesRegistration> registration;
    try
    {
        registration = std::make_shared<CHDB::ArrowBatchesRegistration>(schema, std::move(batches), user_data, destroy);
        if (registryOf(lease).add(String(table_name), registration))
            return CHDBSuccess;
    }
    catch (...)
    {
    }

    /// Not registered: the inputs, and user_data, stay with the caller.
    if (registration)
        registration->cancelDestroy();
    return CHDBError;
}

chdb_state chdb_arrow_scan(
    chdb_connection conn, const char * table_name,
    chdb_arrow_stream arrow_stream)
{
    auto lease = leaseToRegister(conn, table_name);
    if (!lease || !arrow_stream)
        return CHDBError;

    auto * stream = reinterpret_cast<ArrowArrayStream *>(arrow_stream);
    if (!stream->release || !stream->get_schema || !stream->get_next)
        return CHDBError;

    /// Only validates the stream; the schema is fetched again when the table is read.
    /// get_schema hands us a schema we own, so release it here.
    ArrowSchema schema{};
    if (stream->get_schema(stream, &schema) != 0)
        return CHDBError;
    if (schema.release)
        schema.release(&schema);

    try
    {
        return registryOf(lease).add(String(table_name), std::make_shared<CHDB::ArrowStreamRegistration>(stream))
            ? CHDBSuccess : CHDBError;
    }
    catch (...)
    {
        return CHDBError;
    }
}

chdb_state chdb_arrow_array_scan(
    chdb_connection conn, const char * table_name,
    chdb_arrow_schema arrow_schema, chdb_arrow_array arrow_array)
{
    if (!arrow_array)
        return CHDBError;

    try
    {
        return chdb_register_arrow_batches(
            conn,
            table_name,
            reinterpret_cast<ArrowSchema *>(arrow_schema),
            {reinterpret_cast<ArrowArray *>(arrow_array)},
            nullptr,
            nullptr);
    }
    catch (...)
    {
        return CHDBError;
    }
}

chdb_state chdb_arrow_register_table(
    chdb_connection conn, const char * table_name,
    chdb_arrow_schema arrow_schema, const chdb_arrow_array * batches, size_t n_batches,
    void * user_data, void (*destroy)(void * user_data))
{
    if (n_batches && !batches)
        return CHDBError;

    try
    {
        std::vector<ArrowArray *> arrays(n_batches);
        for (size_t i = 0; i < n_batches; ++i)
            arrays[i] = reinterpret_cast<ArrowArray *>(batches[i]);
        return chdb_register_arrow_batches(
            conn, table_name, reinterpret_cast<ArrowSchema *>(arrow_schema), std::move(arrays), user_data, destroy);
    }
    catch (...)
    {
        return CHDBError;
    }
}

chdb_state chdb_arrow_unregister_table(chdb_connection conn, const char * table_name)
{
    auto lease = leaseToRegister(conn, table_name);
    if (!lease)
        return CHDBError;

    try
    {
        registryOf(lease).remove(String(table_name));
        return CHDBSuccess;
    }
    catch (...)
    {
        return CHDBError;
    }
}
