#pragma once

#include <Interpreters/Context_fwd.h>
#include <base/types.h>

#include <memory>

namespace Poco
{
class ThreadPool;
namespace Util
{
class AbstractConfiguration;
class LayeredConfiguration;
}
}

namespace DB
{

class TCPServer;

/// Single-node ClickHouse Keeper running inside the chDB engine, so that KeeperMap tables work without an
/// external ZooKeeper or Keeper. Opt-in with `embedded_keeper=1` on a persistent path. It keeps its Raft log,
/// snapshots and state in <path>/coordination, listens only on 127.0.0.1 with ports picked by the kernel, and
/// has no HTTP control endpoint and no four letter word commands.
class EmbeddedKeeper
{
public:
    static constexpr auto config_key = "embedded_keeper";

    static bool isRequested(const Poco::Util::AbstractConfiguration & config);

    /// Starts Keeper over <path>/coordination, points the engine's ZooKeeper client at it and returns once
    /// Keeper has replayed its snapshot and log and answers requests. Run it after the data directory is
    /// locked and before any table is loaded. Throws if Keeper cannot be started or does not become ready.
    static std::unique_ptr<EmbeddedKeeper> start(
        const ContextMutablePtr & global_context, Poco::Util::LayeredConfiguration & config, const String & path, bool persistent_path);

    ~EmbeddedKeeper();

    /// Stops the listener, closes the client connections and shuts Keeper down. Call it after the context
    /// shut its tables and its ZooKeeper client down. Safe to call more than once.
    void shutdown();

private:
    explicit EmbeddedKeeper(ContextMutablePtr global_context_);

    ContextMutablePtr global_context;
    std::unique_ptr<Poco::ThreadPool> server_pool;
    std::unique_ptr<TCPServer> tcp_server;
    bool shut_down = false;
};

}
