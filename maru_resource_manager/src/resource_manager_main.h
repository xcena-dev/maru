#pragma once

#include <string>
#include <string_view>

namespace maru {

int runResourceManager(int argc, char **argv, const std::string &pluginRoot,
                       std::string_view pluginDirectory);

}  // namespace maru
