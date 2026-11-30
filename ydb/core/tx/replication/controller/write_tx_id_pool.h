#pragma once

#include <util/generic/deque.h>
#include <util/generic/ptr.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NReplication::NController {

struct TWriteTxIdPoolConfig {
    ui64 MinFreeWriteTxIds = 0;
};

class TWriteTxIdPool: public TSimpleRefCount<TWriteTxIdPool> {
public:
    using TPtr = TIntrusivePtr<TWriteTxIdPool>;

    explicit TWriteTxIdPool(const TWriteTxIdPoolConfig& config);

    bool NeedsRefill() const;
    void Add(const TVector<ui64>& writeTxIds);

    std::optional<ui64> Extract();

    size_t Count() const;

private:
    TWriteTxIdPoolConfig Config;
    TDeque<ui64> WriteTxIds;
};

}
