#pragma once

#include <cstddef>

namespace NActors::NPrivate {
    // available excludes the length fields already consumed by the parser.
    constexpr bool PayloadBytesFit(std::size_t available, std::size_t pending, std::size_t length) {
        return pending <= available && length <= available - pending;
    }
}
