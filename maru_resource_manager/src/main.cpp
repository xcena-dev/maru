#include <fcntl.h>
#include <sys/file.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <optional>
#include <string>
#include <thread>

#include "admin_server.h"
#include "log.h"
#include "plugin_chunk_source.h"
#include "pool_manager.h"
#include "reaper.h"
#include "resource_manager_main.h"
#include "server_config.h"
#include "tcp_server.h"
#include "util.h"

static volatile std::sig_atomic_t gStop = 0;
static volatile std::sig_atomic_t gRescan = 0;

static void onSignal(int) { gStop = 1; }
static void onRescan(int) { gRescan = 1; }

static void raiseOpenFileLimit(int maxClients, uint64_t maxChunks) {
    rlimit limit{};
    if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) {
        maru::logf(maru::LogLevel::Warn, "cannot read the open file limit: %s",
                   std::strerror(errno));
        return;
    }
    if (limit.rlim_cur < limit.rlim_max) {
        const rlimit raised{limit.rlim_max, limit.rlim_max};
        if (::setrlimit(RLIMIT_NOFILE, &raised) == 0) {
            limit = raised;
        } else {
            maru::logf(maru::LogLevel::Warn, "cannot raise the open file limit: %s",
                       std::strerror(errno));
        }
    }
    const uint64_t clients = static_cast<uint64_t>(maxClients);
    if (maxChunks != 0 && limit.rlim_cur != RLIM_INFINITY &&
        (limit.rlim_cur < clients || maxChunks > limit.rlim_cur - clients)) {
        maru::logf(maru::LogLevel::Warn,
                   "open file limit %llu is below capacity for %llu plugin chunks and %d "
                   "clients; raise LimitNOFILE",
                   static_cast<unsigned long long>(limit.rlim_cur),
                   static_cast<unsigned long long>(maxChunks), maxClients);
    }
}

int maru::runResourceManager(int argc, char **argv, const std::string &pluginRoot,
                            std::string_view pluginDirectory) {
    maru::ServerConfig cfg = maru::parseArgs(argc, argv);
    maru::setLogLevel(cfg.logLevel);

    // Ensure state directory exists
    maru::ensureDirExists(cfg.stateDir);

    // One RM per state directory: a second one would replay, truncate and
    // checkpoint the WAL, and take over the admin socket, under the first.
    // The lock is held until the process exits.
    const std::string lockPath = cfg.stateDir + "/maru-resource-manager.lock";
    const int lockFd = ::open(lockPath.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (lockFd < 0 || ::flock(lockFd, LOCK_EX | LOCK_NB) != 0) {
        maru::logf(maru::LogLevel::Error,
                   "cannot lock %s: %s (is another maru-resource-manager using this state "
                   "directory?)",
                   lockPath.c_str(), std::strerror(errno));
        return 1;
    }

    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);
    std::signal(SIGHUP, onRescan);
    std::signal(SIGPIPE, SIG_IGN);

    // INTENTIONAL: the admin thread must stop before the pool manager is destroyed.
    std::optional<maru::PoolManager> pools;
    maru::AdminServer admin(cfg.stateDir + "/admin.sock");
    int rc = admin.bindSocket();
    if (rc != 0) {
        maru::logf(maru::LogLevel::Error, "cannot create admin socket %s/admin.sock: %s",
                   cfg.stateDir.c_str(), std::strerror(-rc));
        return 1;
    }

    std::unique_ptr<maru::ChunkSource> chunkSource;
    const auto firstComponent = pluginDirectory.find_first_not_of('/');
    pluginDirectory.remove_prefix(std::min(firstComponent, pluginDirectory.size()));
    if (maru::PluginChunkSource::select(pluginRoot, pluginDirectory, cfg.allocatorPlugin,
                                        cfg.allocatorPluginConfig, chunkSource) != 0) {
        return 1;
    }
    const bool pluginMode = chunkSource != nullptr;
    if (pluginMode) {
        if (cfg.socketPath.empty()) {
            if (cfg.stateDir.find_first_of("\r\n") != std::string::npos) {
                maru::logf(maru::LogLevel::Error, "default socket path must not contain line breaks");
                return 1;
            }
            std::error_code error;
            const std::filesystem::path stateDir = std::filesystem::absolute(cfg.stateDir, error);
            if (error) {
                maru::logf(maru::LogLevel::Error, "cannot make the default socket path absolute: %s",
                           error.message().c_str());
                return 1;
            }
            cfg.socketPath = (stateDir / "rm.sock").string();
        }
        raiseOpenFileLimit(cfg.maxClients, chunkSource->maxChunks());
    }
    if (maru::resolveSocketGroup(cfg) != 0) return 1;

    maru::writeConfigFile(cfg);

    maru::logf(maru::LogLevel::Info, "maru-resource-manager starting");
    maru::logf(maru::LogLevel::Info, "  listen     : %s:%u", cfg.host.c_str(), cfg.port);
    if (cfg.socketPath.empty()) {
        maru::logf(maru::LogLevel::Info, "  socket     : off");
    } else {
        maru::logf(maru::LogLevel::Info, "  socket     : %s (%s)", cfg.socketPath.c_str(),
                   cfg.socketGroup ? ("mode 0660, group " + *cfg.socketGroupName).c_str()
                                   : "mode 0600");
    }
    maru::logf(maru::LogLevel::Info, "  state dir  : %s", cfg.stateDir.c_str());
    maru::logf(maru::LogLevel::Info, "  log level  : %s", maru::logLevelStr(cfg.logLevel));
    maru::logf(maru::LogLevel::Info, "  workers    : %d", cfg.numWorkers);
    maru::logf(maru::LogLevel::Info, "  grace period: %ds", cfg.gracePeriodSec);
    maru::logf(maru::LogLevel::Info, "  max clients : %d", cfg.maxClients);
    maru::logf(maru::LogLevel::Info, "  node lease  : %ds", cfg.nodeLeaseSec);
    maru::logf(maru::LogLevel::Info, "  hold grace  : %ds", cfg.holdGraceSec);

    auto &pm = pools.emplace(cfg.stateDir, cfg.gracePeriodSec, cfg.nodeLeaseSec, cfg.holdGraceSec,
                             std::move(chunkSource));
    rc = pm.loadPools();
    if (rc != 0) {
        maru::logf(maru::LogLevel::Error,
                   "loadPools failed (rc=%d); refusing to serve or checkpoint invalid state", rc);
        return 1;
    }
    if (!pluginMode && !pm.hasPools()) {
        maru::logf(maru::LogLevel::Warn,
                    "no pool is served yet (no CXL/DAX device, or every device was refused "
                    "or skipped; see maru-rm-ctl status)");
    }

    rc = admin.start(pm);
    if (rc != 0) {
        maru::logf(maru::LogLevel::Error, "cannot start admin socket %s/admin.sock: %s",
                   cfg.stateDir.c_str(), std::strerror(-rc));
        return 1;
    }

    maru::TcpServer server(pm, cfg.host, cfg.port, cfg.numWorkers, cfg.maxClients,
                           cfg.socketPath, cfg.socketGroup);
    rc = server.start();
    if (rc != 0) {
        if (server.unixSocketFailed()) {
            return 1;
        }
        if (rc == -EADDRINUSE) {
            maru::logf(maru::LogLevel::Error,
                        "port %u is already in use — "
                        "another maru-resource-manager may be running. "
                        "Use --port to specify a different port.",
                        cfg.port);
        } else {
            maru::logf(maru::LogLevel::Error,
                        "failed to start server on %s:%u: %s",
                        cfg.host.c_str(), cfg.port, std::strerror(-rc));
        }
        return 1;
    }

    maru::Reaper reaper(pm);
    reaper.start();

    maru::logf(maru::LogLevel::Info, "ready — listening on %s:%u",
               cfg.host.c_str(), cfg.port);

    auto lastRescan = std::chrono::steady_clock::now();
    while (!gStop) {
        if (gRescan) {
            gRescan = 0;
            if (!pluginMode) pm.rescanDevices();
            lastRescan = std::chrono::steady_clock::now();
        }

        auto now = std::chrono::steady_clock::now();
        if (!pluginMode && now - lastRescan >= std::chrono::seconds(10)) {
            maru::logf(maru::LogLevel::Debug,
                       "rescanning for newly available CXL/DAX devices...");
            int ret = pm.rescanDevices();
            lastRescan = now;
            if (ret < 0) {
                maru::logf(maru::LogLevel::Warn,
                           "auto-rescan failed (rc=%d), will retry", ret);
            }
        }

        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    // Graceful shutdown
    maru::logf(maru::LogLevel::Info, "shutting down...");
    reaper.stop();
    server.stop();
    admin.stop();
    rc = pm.checkpoint();
    if (rc != 0) {
        maru::logf(maru::LogLevel::Warn,
                   "shutdown checkpoint not written (rc=%d); WAL retained", rc);
        return 1;
    }
    maru::logf(maru::LogLevel::Info, "shutdown complete");
    return 0;
}

int main(int argc, char **argv) {
    constexpr std::string_view directory = MARU_ALLOCATOR_PLUGIN_DIRECTORY;
    static_assert(directory.front() == '/');
    return maru::runResourceManager(argc, argv, "/", directory);
}
