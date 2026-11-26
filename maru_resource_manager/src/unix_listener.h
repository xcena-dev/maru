#pragma once

#include <sys/types.h>

#include <string>

namespace maru {

int listenUnix(const std::string &path, mode_t mode, int backlog, int &outFd);

}  // namespace maru
