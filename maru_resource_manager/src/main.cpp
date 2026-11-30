#include <fcntl.h>
#include <sys/file.h>
#include <sys/resource.h>
#include <unistd.h>

#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <optional>
#include <string>
#include <thread>

#include "admin_server.h"
#ifdef MARU_HAVE_CXLMEM
#include "cxlmem_chunk_source.h"
#endif
#include "log.h"
#include "pool_manager.h"
#include "reaper.h"
#include "server_config.h"
#include "tcp_server.h"
#include "util.h"

static volatile std::sig_atomic_t gStop = 0;
static volatile std::sig_atomic_t gRescan = 0;

static void onSignal(int) { gStop = 1; }
static void onRescan(int) { gRescan = 1; }

static constexpr uint64_t kOpenFileHeadroom = 64;

static void raiseOpenFileLimit(int maxClients, std::optional<uint64_t> maxChunks) {
    rlimit limit{};
    if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) {
        maru::logf(maru::LogLevel::Warn, "cannot read the open file limit: %s",
                   std::strerror(errno));
        return;
    }
    if (limit.rlim_cur < limit.rlim_max) {
        rlimit raised = limit;
        raised.rlim_cur = limit.rlim_max;
        if (::setrlimit(RLIMIT_NOFILE, &raised) == 0)
            limit = raised;
        else
            maru::logf(maru::LogLevel::Warn, "cannot raise the open file limit to %llu: %s",
                       static_cast<unsigned long long>(limit.rlim_max), std::strerror(errno));
    }
    maru::logf(maru::LogLevel::Info, "  open files : %llu",
               static_cast<unsigned long long>(limit.rlim_cur));
    if (!maxChunks || limit.rlim_cur == RLIM_INFINITY) return;
    const uint64_t need = *maxChunks + static_cast<uint64_t>(maxClients) + kOpenFileHeadroom;
    if (limit.rlim_cur < need)
        maru::logf(maru::LogLevel::Warn,
                   "open file limit %llu is below the %llu that %llu cxlmemd chunks and %d "
                   "clients can take; raise LimitNOFILE, or NODE_ALLOC and NODE_HOLD fail "
                   "with -EMFILE once it is reached",
                   static_cast<unsigned long long>(limit.rlim_cur),
                   static_cast<unsigned long long>(need),
                   static_cast<unsigned long long>(*maxChunks), maxClients);
}

int main(int argc, char **argv) {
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

    // Persist config for reference
    maru::writeConfigFile(cfg);

    // Startup banner
    maru::logf(maru::LogLevel::Info, "maru-resource-manager starting");
    maru::logf(maru::LogLevel::Info, "  listen     : %s:%u", cfg.host.c_str(), cfg.port);
    maru::logf(maru::LogLevel::Info, "  socket     : %s (%s)", cfg.socketPath.c_str(),
               cfg.socketGroup ? ("mode 0660, group " + cfg.socketGroupName).c_str()
                               : "mode 0600");
    if (!cfg.cxlmemdSocket.empty())
        maru::logf(maru::LogLevel::Info, "  cxlmemd    : %s (pool %s)", cfg.cxlmemdSocket.c_str(),
                   cfg.cxlmemdPool ? std::to_string(*cfg.cxlmemdPool).c_str() : "any");
    maru::logf(maru::LogLevel::Info, "  state dir  : %s", cfg.stateDir.c_str());
    maru::logf(maru::LogLevel::Info, "  log level  : %s", maru::logLevelStr(cfg.logLevel));
    maru::logf(maru::LogLevel::Info, "  workers    : %d", cfg.numWorkers);
    maru::logf(maru::LogLevel::Info, "  grace period: %ds", cfg.gracePeriodSec);
    maru::logf(maru::LogLevel::Info, "  max clients : %d", cfg.maxClients);
    maru::logf(maru::LogLevel::Info, "  node lease  : %ds", cfg.nodeLeaseSec);
    maru::logf(maru::LogLevel::Info, "  hold grace  : %ds", cfg.holdGraceSec);

    // Signal handlers
    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);
    std::signal(SIGHUP, onRescan);
    std::signal(SIGPIPE, SIG_IGN);

    // Initialize components with explicit config injection
    maru::PoolManager pm(cfg.stateDir, cfg.gracePeriodSec, cfg.nodeLeaseSec, cfg.holdGraceSec);
    if (!cfg.cxlmemdSocket.empty()) {
#ifdef MARU_HAVE_CXLMEM
        auto source = std::make_unique<maru::CxlmemChunkSource>(cfg.cxlmemdSocket, cfg.cxlmemdPool);
        source->connectAndLog();
        raiseOpenFileLimit(cfg.maxClients, source->maxChunks());
        pm.setChunkSource(std::move(source));
#else
        maru::logf(maru::LogLevel::Error,
                   "--cxlmemd-socket: this maru-resource-manager was built without cxlmem");
        return 1;
#endif
    }
    int rc = pm.loadPools();
    if (rc != 0) {
        maru::logf(maru::LogLevel::Error,
                   "loadPools failed (rc=%d); refusing to serve or checkpoint invalid state", rc);
        return 1;
    }
    // loadPools returns 0 even when no devices found (scanDevices succeeds
    // with empty list). Report this, but keep rescanning even with live pools:
    // other devices may appear later during boot or after hot-add.
    if (!pm.hasPools() && !pm.servesChunks()) {
        maru::logf(maru::LogLevel::Warn,
                    "no pool is served yet (no CXL/DAX device, or every device was refused "
                    "or skipped; see maru-rm-ctl status)");
    }

    // maru-rm-ctl endpoint. Started while this is the only thread (see start()).
    maru::AdminServer admin(pm, cfg.stateDir + "/admin.sock");
    rc = admin.start();
    if (rc != 0) {
        maru::logf(maru::LogLevel::Error, "cannot create admin socket %s/admin.sock: %s",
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

    // Main loop — runs until SIGINT/SIGTERM
    auto lastRescan = std::chrono::steady_clock::now();
    while (!gStop) {
        if (gRescan) {
            gRescan = 0;
            pm.rescanDevices();
            lastRescan = std::chrono::steady_clock::now();
        }

        auto now = std::chrono::steady_clock::now();
        if (now - lastRescan >= std::chrono::seconds(10)) {
            // rescanDevices skips existing pools, preserving live allocations.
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
    pm.releaseRetiredChunks();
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
