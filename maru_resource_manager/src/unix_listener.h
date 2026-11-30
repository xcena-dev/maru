#pragma once

#include <sys/types.h>

#include <optional>
#include <string>

namespace maru {

int listenUnix(const std::string &path, mode_t mode, int backlog, int &outFd,
               std::optional<gid_t> group = std::nullopt);

}  // namespace maru
