#pragma once

#include <util/system/compiler.h>
#include <util/system/types.h>

#include <cstddef>

namespace NYdb::NWasm::NDetail {

struct TStackBounds {
    uintptr_t Begin = 0;
    size_t Length = 0;

    bool Contains(uintptr_t frame) const {
        // Unsigned subtraction also rejects frames below the stack.
        return frame - Begin < Length;
    }

    bool CheckFreeSpace(uintptr_t frame, size_t required, auto getBounds)
    {
        if (Y_UNLIKELY(!Contains(frame))) {
            const auto current = getBounds();
            if (!current.Begin || !current.Contains(frame)) {
                // On a fiber the OS may only know the native thread stack.
                // Keep the existing fallback for an unknown stack.
                return true;
            }
            *this = current;
        }

        // The host stack grows downward.
        return frame - Begin >= required;
    }
};

}   // namespace NYdb::NWasm::NDetail
