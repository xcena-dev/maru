#pragma once

#include <string>
#include <string_view>

namespace maru {

int runResourceManager(int argc, char **argv, const std::string &providerRoot,
                       std::string_view providerDirectory);

}  // namespace maru
