#pragma once

#include <base/types.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
#include <vector>

struct ArrowArray;
struct ArrowArrayStream;
struct ArrowSchema;

namespace CHDB
{

class ArrowArrayStreamWrapper;

/// Data registered under a name for the arrowstream() table function. The registry and
/// every storage reading the data share it, so unregistering while a scan is running only
/// drops the name; the data goes when the last scan finishes.
class ArrowRegistration
{
public:
    virtual ~ArrowRegistration() = default;

    /// Exports the schema into `out`, which the caller releases. Returns 0, or the
    /// stream's errno-style error.
    virtual int getSchema(ArrowSchema & out) = 0;

    /// Opens a stream for one scan, positioned at the first batch.
    virtual std::unique_ptr<ArrowArrayStreamWrapper> openScan(const String & name) = 0;
};

using ArrowRegistrationPtr = std::shared_ptr<ArrowRegistration>;

/// What a table function or storage keeps: only the registry and running scans hold the data,
/// so a query that has finished but whose storage is still cached does not delay destroy.
using ArrowRegistrationWeakPtr = std::weak_ptr<ArrowRegistration>;

/// chdb_arrow_scan: the caller's stream, borrowed. A stream only reads forward, so a second
/// scan while one is open (the name twice in one query, or another query still reading it)
/// is an error rather than a split of the batches between the two. Between queries the
/// caller may rewind its stream and query the name again.
class ArrowStreamRegistration final : public ArrowRegistration, public std::enable_shared_from_this<ArrowStreamRegistration>
{
public:
    explicit ArrowStreamRegistration(ArrowArrayStream * stream_) : stream(stream_) {}

    int getSchema(ArrowSchema & out) override;
    std::unique_ptr<ArrowArrayStreamWrapper> openScan(const String & name) override;

    ArrowArrayStream * const stream;
    std::atomic<bool> scanning{false};
    /// Serializes the calls into the caller's stream: a query on the connection may read the
    /// schema while another one is scanning it.
    std::mutex stream_mutex;
};

/// chdb_arrow_array_scan and chdb_arrow_register_table: batches the caller keeps in memory.
/// Every scan reads all of them from the first, so the name can be queried any number of
/// times and appear more than once in a query.
class ArrowBatchesRegistration final : public ArrowRegistration, public std::enable_shared_from_this<ArrowBatchesRegistration>
{
public:
    using Destroy = void (*)(void * user_data);

    ArrowBatchesRegistration(ArrowSchema * schema_, std::vector<ArrowArray *> batches_, void * user_data_, Destroy destroy_)
        : schema(schema_), batches(std::move(batches_)), user_data(user_data_), destroy(destroy_)
    {
    }

    /// Calls the caller's destroy: the registration is unregistered and no scan reads it.
    ~ArrowBatchesRegistration() override;

    int getSchema(ArrowSchema & out) override;
    std::unique_ptr<ArrowArrayStreamWrapper> openScan(const String & name) override;

    /// For a registration that was never added: user_data stays with the caller.
    void cancelDestroy() { destroy = nullptr; }

    ArrowSchema * const schema;
    const std::vector<ArrowArray *> batches;

private:
    void * user_data;
    Destroy destroy;
};

/// Each connection (EmbeddedSession) owns a registry, so its names are visible only to its own
/// queries and are dropped when it closes. The process-wide instance() serves callers without a
/// session.
class ArrowStreamRegistry
{
public:
    ArrowStreamRegistry() = default;
    ArrowStreamRegistry(const ArrowStreamRegistry &) = delete;
    ArrowStreamRegistry & operator=(const ArrowStreamRegistry &) = delete;

    /// Drops every name; registrations a running scan still reads go when it finishes.
    ~ArrowStreamRegistry() = default;

    /// Never destroyed, so no caller's destroy runs during static destruction at exit.
    static ArrowStreamRegistry & instance()
    {
        static auto * instance = new ArrowStreamRegistry;
        return *instance;
    }

    /// False if the name is already registered.
    bool add(const String & name, ArrowRegistrationPtr registration);

    ArrowRegistrationPtr get(const String & name) const;

    /// Drops the name. Scans that are still reading keep the data until they finish.
    bool remove(const String & name);

    /// Drops every name, as remove() does: when the owning connection closes.
    void clear();

private:
    std::unordered_map<String, ArrowRegistrationPtr> registrations;
    mutable std::shared_mutex mutex;
};

}
