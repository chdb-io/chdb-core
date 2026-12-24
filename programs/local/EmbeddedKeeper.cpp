#include "EmbeddedKeeper.h"

#include "config.h"

#include <Server/TCPServer.h>
#include <Common/Exception.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/Util/LayeredConfiguration.h>

#if USE_NURAFT
#include <Coordination/KeeperDispatcher.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Server/CloudPlacementInfo.h>
#include <Server/KeeperTCPHandler.h>
#include <Server/KeeperTCPHandlerFactory.h>
#include <Server/socketBindListen.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/logger_useful.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/Util/MapConfiguration.h>
#include <base/pathToString.h>

#include <filesystem>
#include <thread>

namespace fs = std::filesystem;
#endif

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int SUPPORT_IS_DISABLED;
#if USE_NURAFT
extern const int TIMEOUT_EXCEEDED;
#endif
}

#if USE_NURAFT
namespace Setting
{
extern const SettingsSeconds receive_timeout;
extern const SettingsSeconds send_timeout;
}

namespace ServerSetting
{
extern const ServerSettingsUInt64 keeper_server_socket_receive_timeout_sec;
extern const ServerSettingsUInt64 keeper_server_socket_send_timeout_sec;
extern const ServerSettingsUInt64 shutdown_wait_unfinished;
}

namespace
{

constexpr auto listen_host = "127.0.0.1";

/// Sections that would make the engine use another coordination service, or run Keeper with another layout.
constexpr const char * conflicting_sections[] = {"zookeeper", "keeper", "auxiliary_zookeepers", "interserver_listen_host"};

}
#endif

bool EmbeddedKeeper::isRequested(const Poco::Util::AbstractConfiguration & config)
{
    return config.getBool(config_key, false);
}

#if USE_NURAFT

EmbeddedKeeper::EmbeddedKeeper(ContextMutablePtr global_context_)
    : global_context(std::move(global_context_))
{
}

EmbeddedKeeper::~EmbeddedKeeper()
{
    try
    {
        shutdown();
    }
    catch (...)
    {
        tryLogCurrentException("EmbeddedKeeper");
    }
}

std::unique_ptr<EmbeddedKeeper> EmbeddedKeeper::start(
    const ContextMutablePtr & global_context, Poco::Util::LayeredConfiguration & config, const String & path, bool persistent_path)
{
    if (!persistent_path)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "embedded_keeper needs a persistent database path: Keeper keeps its log and snapshots under it. "
            "Connect to a directory instead of ':memory:'");

    for (const auto * section : conflicting_sections)
        if (config.has(section))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "embedded_keeper cannot be combined with the <{}> configuration: the embedded Keeper configures the engine's "
                "coordination itself. Remove <{}>, or drop embedded_keeper to use your own ZooKeeper or Keeper",
                section,
                section);

    /// The embedded Keeper sets up its server and storage itself; only its coordination settings (snapshot distance,
    /// timeouts, force_sync) can be tuned.
    Poco::Util::AbstractConfiguration::Keys keeper_server_keys;
    config.keys("keeper_server", keeper_server_keys);
    for (const auto & key : keeper_server_keys)
        if (key != "coordination_settings")
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "embedded_keeper cannot be combined with <keeper_server><{}>: the embedded Keeper sets it itself. "
                "Only <keeper_server><coordination_settings> can be changed",
                key);

    LoggerPtr log = getLogger("EmbeddedKeeper");
    const fs::path storage_path = fs::path(path) / "coordination";

    /// A single voter that only this process talks to. The Raft port is picked by the kernel: nothing connects
    /// to it, and the endpoint stays "127.0.0.1:0" in the persisted cluster configuration across restarts.
    config.setInt("keeper_server.server_id", 1);
    config.setString("keeper_server.storage_path", storage_path.string());
    config.setBool("keeper_server.enable_ipv6", false);
    config.setInt("keeper_server.raft_configuration.server.id", 1);
    config.setString("keeper_server.raft_configuration.server.hostname", listen_host);
    config.setInt("keeper_server.raft_configuration.server.port", 0);
    config.setString("interserver_listen_host", listen_host);

    /// A lone voter waits one election timeout before it elects itself, on every start. Once it leads, there is no
    /// peer to lose and the timer never runs again, so the server's 1-2 s only delay `connect`.
    constexpr auto heart_beat_key = "keeper_server.coordination_settings.heart_beat_interval_ms";
    constexpr auto election_lower_key = "keeper_server.coordination_settings.election_timeout_lower_bound_ms";
    constexpr auto election_upper_key = "keeper_server.coordination_settings.election_timeout_upper_bound_ms";
    if (!config.has(heart_beat_key) && !config.has(election_lower_key) && !config.has(election_upper_key))
    {
        config.setInt(heart_beat_key, 100);
        config.setInt(election_lower_key, 200);
        config.setInt(election_upper_key, 400);
    }

    if (!config.has("keeper_map_path_prefix"))
        config.setString("keeper_map_path_prefix", "/keeper_map_tables");

    /// Keeper reads its availability zone from PlacementInfo, which only looks at the cloud metadata service when
    /// a <placement> section asks for it. Initialize it from an empty configuration so it stays local.
    {
        Poco::AutoPtr<Poco::Util::MapConfiguration> empty_config = new Poco::Util::MapConfiguration;
        PlacementInfo::PlacementInfo::instance().initialize(*empty_config);
    }

    std::unique_ptr<EmbeddedKeeper> keeper(new EmbeddedKeeper(global_context));
    try
    {
        Stopwatch watch;

        /// Synchronous start: replays the snapshot and the log, then waits until this node leads and has
        /// committed what it replayed. Four letter word commands are never registered, so the TCP handler
        /// refuses them, and no HTTP control endpoint is created.
        global_context->initializeKeeperDispatcher(/* start_async= */ false);
        auto dispatcher = global_context->getKeeperDispatcher();
        if (!dispatcher->checkInit())
            throw Exception(
                ErrorCodes::TIMEOUT_EXCEEDED,
                "The embedded Keeper in {} did not finish recovering its state within "
                "keeper_server.coordination_settings.startup_timeout",
                storage_path.string());

        const auto & server_settings = global_context->getServerSettings();
        Poco::Net::ServerSocket socket;
        auto address = socketBindListen(server_settings, socket, listen_host, 0, log.get());
        socket.setReceiveTimeout(Poco::Timespan(server_settings[ServerSetting::keeper_server_socket_receive_timeout_sec], 0));
        socket.setSendTimeout(Poco::Timespan(server_settings[ServerSetting::keeper_server_socket_send_timeout_sec], 0));

        auto config_getter = [context = global_context]() -> const Poco::Util::AbstractConfiguration &
        {
            return context->getConfigRefSlow();
        };
        /// Poco::ThreadPool is gone upstream (TCPServer takes the pool of its own type now); at most 64 connections
        /// are served at a time, as the Poco pool had threads, and the others wait for a thread.
        keeper->server_pool = std::make_unique<TCPServerThreadPool>(/* max_connections= */ 64);
        keeper->tcp_server = std::make_unique<TCPServer>(
            new KeeperTCPHandlerFactory(
                config_getter,
                dispatcher,
                global_context->getSettingsRef()[Setting::receive_timeout].totalSeconds(),
                global_context->getSettingsRef()[Setting::send_timeout].totalSeconds(),
                /* secure= */ false),
            *keeper->server_pool,
            socket);
        keeper->tcp_server->start();

        config.setString("zookeeper.node.host", listen_host);
        config.setInt("zookeeper.node.port", keeper->tcp_server->portNumber());

        /// Ready only once a session can be opened and a request answered through the listener.
        global_context->getZooKeeper()->exists("/");

        LOG_INFO(
            log,
            "Embedded Keeper is ready on {} with storage in {}, started in {} ms",
            address.toString(),
            storage_path.string(),
            watch.elapsedMilliseconds());
    }
    catch (...)
    {
        keeper->shutdown();
        throw;
    }

    return keeper;
}

void EmbeddedKeeper::shutdown()
{
    if (shut_down)
        return;
    shut_down = true;

    /// The order of Server's shutdown: stop accepting, close the TCP sessions, stop Raft, then wait for the
    /// handlers that still hold responses.
    if (tcp_server)
        tcp_server->stop();

    if (auto dispatcher = global_context->tryGetKeeperDispatcher())
        dispatcher->beginTCPConnectionDrain();
    KeeperTCPHandler::closeAllConnections();

    global_context->signalKeeperDispatcherShutdown();
    global_context->shutdownKeeperDispatcherBeforeConnectionsFinish();

    bool closed_all_connections = true;
    if (tcp_server)
    {
        const auto wait_limit_ms = global_context->getServerSettings()[ServerSetting::shutdown_wait_unfinished] * 1000;
        Stopwatch watch;
        while (tcp_server->currentConnections() > 0 && watch.elapsedMilliseconds() < wait_limit_ms)
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        closed_all_connections = tcp_server->currentConnections() == 0;
        if (!closed_all_connections)
            LOG_WARNING(getLogger("EmbeddedKeeper"), "{} Keeper connections are still open at shutdown", tcp_server->currentConnections());
    }

    global_context->shutdownKeeperDispatcherAfterConnectionsFinish(closed_all_connections);

    if (server_pool)
        server_pool->wait();
    tcp_server.reset();
    server_pool.reset();
    global_context.reset();
}

String EmbeddedKeeper::reopenHint(const String & error_message, const String & path, bool has_zookeeper)
{
    /// The table's error is nested in the message of its load job.
    if (error_message.find("'keeper_map_path_prefix' config is not defined") == String::npos)
        return {};

    const fs::path storage_path = pathFromString(path) / "coordination";
    std::error_code ec;
    if (!fs::is_directory(storage_path, ec))
        return {};

    auto hint = fmt::format(
        "The directory has the state of an embedded Keeper in {}. If its KeeperMap tables were created with embedded_keeper=1, "
        "reopen it with embedded_keeper=1 (--embedded_keeper=1 as a chdb_connect argument)",
        pathToString(storage_path));
    if (has_zookeeper)
        hint += " instead of the <zookeeper> configuration. To use the configured ZooKeeper or Keeper, set keeper_map_path_prefix";
    return hint;
}

#else

EmbeddedKeeper::EmbeddedKeeper(ContextMutablePtr global_context_)
    : global_context(std::move(global_context_))
{
}

EmbeddedKeeper::~EmbeddedKeeper() = default;

std::unique_ptr<EmbeddedKeeper> EmbeddedKeeper::start(
    const ContextMutablePtr &, Poco::Util::LayeredConfiguration &, const String &, bool)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "embedded_keeper is not available: this chDB build has no Keeper (NuRaft) support");
}

String EmbeddedKeeper::reopenHint(const String &, const String &, bool)
{
    return {};
}

void EmbeddedKeeper::shutdown()
{
    shut_down = true;
}

#endif

}
