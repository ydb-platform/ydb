#pragma once

#include <util/generic/deque.h>
#include <util/generic/ptr.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NReplication::NController {

struct TAllocatedTxIdsConfig {
    ui64 MinTxIds = 0;
};

class TAllocatedTxIds: public TSimpleRefCount<TAllocatedTxIds> {
public:
    using TPtr = TIntrusivePtr<TAllocatedTxIds>;

    explicit TAllocatedTxIds(const TAllocatedTxIdsConfig& config);

    bool NeedsRefill() const;
    void Add(const TVector<ui64>& txIds);

    std::optional<ui64> Extract();

    size_t Count() const;

private:
    TAllocatedTxIdsConfig Config;
    TDeque<ui64> TxIds;
};

}
