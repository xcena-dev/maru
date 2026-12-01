#include "server_config.h"

#include "util.h"

#include <fcntl.h>
#include <getopt.h>
#include <grp.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <vector>

namespace maru {

static constexpr const char *kBootMarkerKey = "boot_id=";

std::string readBootMarker(const std::string &stateDir) {
    std::ifstream in(stateDir + "/rm.conf");
    std::string line, marker;
    while (std::getline(in, line))
        if (line.rfind(kBootMarkerKey, 0) == 0) marker = line.substr(std::strlen(kBootMarkerKey));
    return marker;
}

int writeBootMarker(const std::string &stateDir, const std::string &bootId) {
    const std::string path = stateDir + "/rm.conf";
    std::string content;
    {
        std::ifstream in(path);
        std::string line;
        while (std::getline(in, line))
            if (line.rfind(kBootMarkerKey, 0) != 0) content += line + "\n";
    }
    if (!bootId.empty()) content += kBootMarkerKey + bootId + "\n";
    const std::string tmp = path + ".tmp";
    const int fd = ::open(tmp.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (fd < 0) return -errno;
    int rc = writeFull(fd, content.data(), content.size());
    if (rc == 0 && ::fsync(fd) != 0) rc = -errno;
    ::close(fd);
    if (rc == 0 && ::rename(tmp.c_str(), path.c_str()) != 0) rc = -errno;
    if (rc != 0) {
        ::unlink(tmp.c_str());
        return rc;
    }
    // The new marker is in effect. If a power loss undoes the rename, the
    // next start is in a new boot, where the older marker is right anyway.
    if ((rc = syncDirectory(stateDir)) != 0)
        logf(LogLevel::Warn, "cannot sync %s after updating rm.conf: %s", stateDir.c_str(),
             std::strerror(-rc));
    return 0;
}

void writeConfigFile(const ServerConfig &cfg) {
    std::string confPath = cfg.stateDir + "/rm.conf";
    std::string tmpPath = confPath + ".tmp";
    // Kept until recovery has used it (pool_recovery.cpp, boot marker).
    const std::string bootMarker = readBootMarker(cfg.stateDir);

    FILE *fp = std::fopen(tmpPath.c_str(), "w");
    if (!fp) {
        logf(LogLevel::Warn,
             "failed to write config to %s: %s",
             confPath.c_str(), std::strerror(errno));
        return;
    }
    std::fprintf(fp, "host=%s\n", cfg.host.c_str());
    std::fprintf(fp, "port=%u\n", cfg.port);
    if (!cfg.socketPath.empty()) std::fprintf(fp, "socket=%s\n", cfg.socketPath.c_str());
    std::fprintf(fp, "log_level=%s\n", logLevelStr(cfg.logLevel));
    if (!bootMarker.empty()) std::fprintf(fp, "%s%s\n", kBootMarkerKey, bootMarker.c_str());
    bool writeOk = (std::ferror(fp) == 0);
    std::fclose(fp);

    if (!writeOk) {
        logf(LogLevel::Warn,
             "write error for config %s, not applying",
             tmpPath.c_str());
        std::remove(tmpPath.c_str());
        return;
    }

    if (std::rename(tmpPath.c_str(), confPath.c_str()) != 0) {
        logf(LogLevel::Warn,
             "failed to rename config %s -> %s: %s",
             tmpPath.c_str(), confPath.c_str(), std::strerror(errno));
    }
}

void printUsage(const char *prog) {
    std::fprintf(stderr,
        "Usage: %s [OPTIONS]\n\n"
        "Maru Resource Manager — CXL/DAX shared memory pool server.\n\n"
        "Options:\n"
        "  -H, --host ADDR           TCP bind address (default: 127.0.0.1)\n"
        "  -p, --port PORT           TCP port (default: 9850)\n"
        "  -d, --state-dir PATH      State directory for WAL/metadata (default: /var/lib/maru-resourced)\n"
        "  -l, --log-level LEVEL     Log level: debug, info, warn, error (default: info)\n"
        "  -w, --num-workers N       Worker thread pool size (default: 32)\n"
        "  -g, --grace-period SEC    Disconnect grace period in seconds (default: 30)\n"
        "  -m, --max-clients N       Maximum concurrent client connections (default: 256)\n"
        "  -N, --node-lease SEC      Free a node's regions after SEC seconds without a claim,\n"
        "                            alloc or renew from its current run (default: 900)\n"
        "  -G, --hold-grace SEC      Drop a process's hold SEC seconds after that process is\n"
        "                            seen gone on this host (default: 5)\n"
        "      --socket PATH         Enable the client Unix socket at PATH (mode 0600)\n"
        "                            Default: STATE_DIR/rm.sock with a provider, off otherwise.\n"
        "      --socket-group GROUP  Make the enabled socket mode 0660 and owned by GROUP (name or gid)\n"
        "      --chunk-provider PATH Use this plugin for node regions and skip DAX discovery\n"
        "      --chunk-provider-config STRING  Pass this string to the plugin (default: empty)\n"
        "  -h, --help                Show this help\n",
        prog);
}

static constexpr size_t kMaxGroupEntryBytes = 1 << 20;

static int lookupGroup(const char *name, std::optional<gid_t> &gid) {
    char *end = nullptr;
    errno = 0;
    const unsigned long long id = std::strtoull(name, &end, 10);
    if (errno == 0 && end != name && *end == '\0' && name[0] != '-' &&
        id < static_cast<unsigned long long>(static_cast<gid_t>(-1))) {
        gid = static_cast<gid_t>(id);
        return 0;
    }
    std::vector<char> buf(16384);
    for (;;) {
        struct group entry{};
        struct group *found = nullptr;
        const int rc = ::getgrnam_r(name, &entry, buf.data(), buf.size(), &found);
        if (rc == ERANGE && buf.size() < kMaxGroupEntryBytes) {
            buf.resize(buf.size() * 2);
            continue;
        }
        if (rc != 0) return rc;
        if (found) gid = found->gr_gid;
        return 0;
    }
}

int resolveSocketGroup(ServerConfig &cfg) {
    if (!cfg.socketGroupName) return 0;
    if (cfg.socketPath.empty()) {
        logf(LogLevel::Warn, "socket off, --socket-group unused");
        return 0;
    }
    const auto &name = *cfg.socketGroupName;
    const int rc = lookupGroup(name.c_str(), cfg.socketGroup);
    if (rc != 0) {
        logf(LogLevel::Error, "cannot look up socket-group %s: %s", name.c_str(),
             std::strerror(rc));
        return -rc;
    }
    if (!cfg.socketGroup) {
        logf(LogLevel::Error, "unknown socket-group: %s", name.c_str());
        return -ENOENT;
    }
    return 0;
}

static constexpr int kOptSocket = 1000;
static constexpr int kOptSocketGroup = 1001;
static constexpr int kOptChunkProvider = 1002;
static constexpr int kOptChunkProviderConfig = 1003;

ServerConfig parseArgs(int argc, char **argv) {
    ServerConfig cfg;
    bool providerConfigSet = false;
    static struct option longOpts[] = {
        {"host",         required_argument, nullptr, 'H'},
        {"port",         required_argument, nullptr, 'p'},
        {"state-dir",    required_argument, nullptr, 'd'},
        {"log-level",    required_argument, nullptr, 'l'},
        {"num-workers",  required_argument, nullptr, 'w'},
        {"grace-period", required_argument, nullptr, 'g'},
        {"max-clients",  required_argument, nullptr, 'm'},
        {"node-lease",   required_argument, nullptr, 'N'},
        {"hold-grace",   required_argument, nullptr, 'G'},
        {"socket",       required_argument, nullptr, kOptSocket},
        {"socket-group", required_argument, nullptr, kOptSocketGroup},
        {"chunk-provider", required_argument, nullptr, kOptChunkProvider},
        {"chunk-provider-config", required_argument, nullptr, kOptChunkProviderConfig},
        {"help",         no_argument,       nullptr, 'h'},
        {nullptr, 0, nullptr, 0}
    };

    int opt;
    while ((opt = getopt_long(argc, argv, "H:p:d:l:w:g:m:N:G:h", longOpts, nullptr)) != -1) {
        switch (opt) {
        case 'H': cfg.host = optarg; break;
        case 'p': {
            int p = std::atoi(optarg);
            if (p <= 0 || p > 65535) {
                std::fprintf(stderr, "invalid port: %s (must be 1-65535)\n", optarg);
                std::exit(1);
            }
            cfg.port = static_cast<uint16_t>(p);
            break;
        }
        case 'd': cfg.stateDir = optarg; break;
        case 'l': cfg.logLevel = parseLogLevel(optarg); break;
        case 'w': {
            int w = std::atoi(optarg);
            if (w <= 0) {
                std::fprintf(stderr, "invalid num-workers: %s (must be >= 1)\n", optarg);
                std::exit(1);
            }
            cfg.numWorkers = w;
            break;
        }
        case 'g': {
            int g = std::atoi(optarg);
            if (g < 0) {
                std::fprintf(stderr, "invalid grace-period: %s (must be >= 0)\n", optarg);
                std::exit(1);
            }
            cfg.gracePeriodSec = g;
            break;
        }
        case 'm': {
            int m = std::atoi(optarg);
            if (m <= 0) {
                std::fprintf(stderr, "invalid max-clients: %s (must be >= 1)\n", optarg);
                std::exit(1);
            }
            cfg.maxClients = m;
            break;
        }
        case 'N': {
            int n = std::atoi(optarg);
            if (n <= 0) {
                std::fprintf(stderr, "invalid node-lease: %s (must be >= 1)\n", optarg);
                std::exit(1);
            }
            cfg.nodeLeaseSec = n;
            break;
        }
        case 'G': {
            int g = std::atoi(optarg);
            if (g < 0) {
                std::fprintf(stderr, "invalid hold-grace: %s (must be >= 0)\n", optarg);
                std::exit(1);
            }
            cfg.holdGraceSec = g;
            break;
        }
        case kOptSocket:
            if (optarg[0] == '\0') {
                std::fprintf(stderr, "--socket needs a path\n");
                std::exit(1);
            }
            cfg.socketPath = optarg;
            break;
        case kOptSocketGroup:
            cfg.socketGroupName = optarg;
            break;
        case kOptChunkProvider:
            cfg.chunkProvider = optarg;
            if (cfg.chunkProvider.empty() || cfg.chunkProvider.front() != '/' ||
                cfg.chunkProvider.find_first_of("\r\n") != std::string::npos) {
                std::fprintf(stderr, "--chunk-provider needs an absolute path without line breaks\n");
                std::exit(1);
            }
            break;
        case kOptChunkProviderConfig:
            cfg.chunkProviderConfig = optarg;
            providerConfigSet = true;
            break;
        case 'h': printUsage(argv[0]); std::exit(0);
        default:  printUsage(argv[0]); std::exit(1);
        }
    }
    if (providerConfigSet && cfg.chunkProvider.empty()) {
        std::fprintf(stderr, "--chunk-provider-config requires --chunk-provider\n");
        std::exit(1);
    }
    if (cfg.socketPath.find_first_of("\r\n") != std::string::npos) {
        std::fprintf(stderr, "--socket path must not contain line breaks\n");
        std::exit(1);
    }
    return cfg;
}

}  // namespace maru
