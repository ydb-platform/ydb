#include "allocated_tx_ids.h"

namespace NKikimr::NReplication::NController {

TAllocatedTxIds::TAllocatedTxIds(const TAllocatedTxIdsConfig& config)
    : Config(config)
{
}

bool TAllocatedTxIds::NeedsRefill() const {
    return TxIds.size() < Config.MinTxIds;
}

void TAllocatedTxIds::Add(const TVector<ui64>& txIds) {
    TxIds.insert(TxIds.end(), txIds.begin(), txIds.end());
}

std::optional<ui64> TAllocatedTxIds::Extract() {
    if (TxIds.empty()) {
        return std::nullopt;
    }

    const ui64 txId = TxIds.front();
    TxIds.pop_front();
    return txId;
}

size_t TAllocatedTxIds::Count() const {
    return TxIds.size();
}

}
