#pragma once

#include <util/generic/ptr.h>
#include <util/system/types.h>

#include <algorithm>

namespace NKikimr::NPQ {

// Shared used-memory counter for one PQ tablet. Cache and partitions add and
// subtract their accounted bytes; GetMemoryUsage() only reads the total.
class TTabletMemoryUsage : public TThrRefBase {
public:
    void Add(ui64 bytes) {
        Bytes_ += bytes;
    }

    void Sub(ui64 bytes) {
        Bytes_ -= std::min(Bytes_, bytes);
    }

    // Replace a previously published amount with the current amount.
    void Update(ui64& accounted, ui64 current) {
        if (current >= accounted) {
            Add(current - accounted);
        } else {
            Sub(accounted - current);
        }
        accounted = current;
    }

    ui64 Get() const {
        return Bytes_;
    }

private:
    ui64 Bytes_ = 0;
};

using TTabletMemoryUsagePtr = TIntrusivePtr<TTabletMemoryUsage>;

} // namespace NKikimr::NPQ
