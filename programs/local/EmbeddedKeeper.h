#pragma once

#include <Interpreters/Context_fwd.h>
#include <base/types.h>

#include <memory>

namespace Poco::Util
{
class AbstractConfiguration;
class LayeredConfiguration;
}

namespace DB
{

class TCPServer;
class TCPServerThreadPool;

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

    /// For an engine started without the embedded Keeper: if the tables of `path` failed to load with `error_message` because
    /// KeeperMap has no keeper_map_path_prefix, and `path` has the state of an embedded Keeper, says how to reopen the
    /// directory. Empty otherwise.
    static String reopenHint(const String & error_message, const String & path, bool has_zookeeper);

    ~EmbeddedKeeper();

    /// Stops the listener, closes the client connections and shuts Keeper down. Call it after the context
    /// shut its tables and its ZooKeeper client down. Safe to call more than once.
    void shutdown();

private:
    explicit EmbeddedKeeper(ContextMutablePtr global_context_);

    ContextMutablePtr global_context;
    std::unique_ptr<TCPServerThreadPool> server_pool;
    std::unique_ptr<TCPServer> tcp_server;
    bool shut_down = false;
};

}
