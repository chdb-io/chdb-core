#include "ArrowStreamRegistry.h"
#include "ArrowStreamWrapper.h"

#include <Common/Exception.h>
#include <arrow/c/abi.h>

#include <cstring>
#include <mutex>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

}

using namespace DB;

namespace CHDB
{

namespace
{

/// One scan of a caller's stream. Forwards to the stream, and lets the next scan start
/// once the reader releases it.
struct StreamScan
{
    std::shared_ptr<ArrowStreamRegistration> registration;
};

ArrowStreamRegistration & scannedRegistration(ArrowArrayStream * scan)
{
    return *static_cast<StreamScan *>(scan->private_data)->registration;
}

int streamScanGetSchema(ArrowArrayStream * scan, ArrowSchema * out)
{
    return scannedRegistration(scan).getSchema(*out);
}

int streamScanGetNext(ArrowArrayStream * scan, ArrowArray * out)
{
    auto & registration = scannedRegistration(scan);
    std::lock_guard lock(registration.stream_mutex);
    return registration.stream->get_next(registration.stream, out);
}

const char * streamScanGetLastError(ArrowArrayStream * scan)
{
    auto & registration = scannedRegistration(scan);
    std::lock_guard lock(registration.stream_mutex);
    auto * stream = registration.stream;
    return stream->get_last_error ? stream->get_last_error(stream) : nullptr;
}

void streamScanRelease(ArrowArrayStream * scan)
{
    auto * state = static_cast<StreamScan *>(scan->private_data);
    state->registration->scanning = false;
    delete state;
    scan->private_data = nullptr;
    scan->release = nullptr;
}

/// Borrowed schemas and arrays are lent out as shallow copies whose release frees nothing:
/// the caller keeps owning them and their children.
void releaseNothing(ArrowSchema * schema)
{
    schema->release = nullptr;
}

void releaseNothing(ArrowArray * array)
{
    array->release = nullptr;
}

/// One scan over registered batches, from the first. Holds the registration, so the
/// batches outlive an unregister until the scan is done.
struct BatchCursor
{
    std::shared_ptr<ArrowBatchesRegistration> registration;
    size_t next = 0;
};

int cursorGetSchema(ArrowArrayStream * stream, ArrowSchema * out)
{
    return static_cast<BatchCursor *>(stream->private_data)->registration->getSchema(*out);
}

int cursorGetNext(ArrowArrayStream * stream, ArrowArray * out)
{
    auto * cursor = static_cast<BatchCursor *>(stream->private_data);
    if (cursor->next == cursor->registration->batches.size())
    {
        /// A released array marks the end of the stream.
        std::memset(out, 0, sizeof(*out));
        return 0;
    }
    *out = *cursor->registration->batches[cursor->next++];
    out->release = releaseNothing;
    return 0;
}

const char * cursorGetLastError(ArrowArrayStream * /*stream*/)
{
    return nullptr;
}

void cursorRelease(ArrowArrayStream * stream)
{
    delete static_cast<BatchCursor *>(stream->private_data);
    stream->private_data = nullptr;
    stream->release = nullptr;
}

}

int ArrowStreamRegistration::getSchema(ArrowSchema & out)
{
    std::lock_guard lock(stream_mutex);
    return stream->get_schema(stream, &out);
}

std::unique_ptr<ArrowArrayStreamWrapper> ArrowStreamRegistration::openScan(const String & name)
{
    auto scan = std::make_unique<ArrowArrayStreamWrapper>(/*should_release=*/true);
    auto state = std::make_unique<StreamScan>(StreamScan{shared_from_this()});
    if (scanning.exchange(true))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "ArrowStream '{}' is already being read. A stream registered with chdb_arrow_scan serves one scan at a time, "
            "so it cannot appear twice in a query or be read by two queries at once. Register in-memory data with "
            "chdb_arrow_register_table to scan it more than once",
            name);

    scan->arrow_array_stream.private_data = state.release();
    scan->arrow_array_stream.get_schema = streamScanGetSchema;
    scan->arrow_array_stream.get_next = streamScanGetNext;
    scan->arrow_array_stream.get_last_error = streamScanGetLastError;
    scan->arrow_array_stream.release = streamScanRelease;
    return scan;
}

ArrowBatchesRegistration::~ArrowBatchesRegistration()
{
    if (destroy)
        destroy(user_data);
}

int ArrowBatchesRegistration::getSchema(ArrowSchema & out)
{
    out = *schema;
    out.release = releaseNothing;
    return 0;
}

std::unique_ptr<ArrowArrayStreamWrapper> ArrowBatchesRegistration::openScan(const String & /*name*/)
{
    auto scan = std::make_unique<ArrowArrayStreamWrapper>(/*should_release=*/true);
    auto cursor = std::make_unique<BatchCursor>(BatchCursor{shared_from_this(), 0});
    scan->arrow_array_stream.private_data = cursor.release();
    scan->arrow_array_stream.get_schema = cursorGetSchema;
    scan->arrow_array_stream.get_next = cursorGetNext;
    scan->arrow_array_stream.get_last_error = cursorGetLastError;
    scan->arrow_array_stream.release = cursorRelease;
    return scan;
}

bool ArrowStreamRegistry::add(const String & name, ArrowRegistrationPtr registration)
{
    std::unique_lock lock(mutex);
    return registrations.emplace(name, std::move(registration)).second;
}

ArrowRegistrationPtr ArrowStreamRegistry::get(const String & name) const
{
    std::shared_lock lock(mutex);
    auto it = registrations.find(name);
    return it == registrations.end() ? nullptr : it->second;
}

bool ArrowStreamRegistry::remove(const String & name)
{
    ArrowRegistrationPtr removed;
    {
        std::unique_lock lock(mutex);
        auto it = registrations.find(name);
        if (it == registrations.end())
            return false;
        removed = std::move(it->second);
        registrations.erase(it);
    }
    /// Dropping the last reference may run the caller's destroy, so it happens unlocked.
    return true;
}

void ArrowStreamRegistry::clear()
{
    std::unordered_map<String, ArrowRegistrationPtr> removed;
    {
        std::unique_lock lock(mutex);
        removed.swap(registrations);
    }
    /// Dropping the last references may run the callers' destroy, so it happens unlocked.
}

}
