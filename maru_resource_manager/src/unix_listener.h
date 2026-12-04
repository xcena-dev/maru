#pragma once

#include <sys/types.h>

#include <optional>
#include <string>

#include "unique_fd.h"

namespace maru {

class UnixListener {
public:
    ~UnixListener() { stop(); }

    int start(const std::string &path, int backlog, int socketFlags = 0,
              std::optional<gid_t> group = std::nullopt);
    void stop();
    int fd() const { return listener_.get(); }

private:
    UniqueFd directory_;
    UniqueFd lockDirectory_;
    UniqueFd listener_;
    UniqueFd socketEntry_;
    std::string name_;
    std::string path_;
};

}  // namespace maru
