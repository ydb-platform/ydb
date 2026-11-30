#include "write_tx_id_pool.h"

namespace NKikimr::NReplication::NController {

TWriteTxIdPool::TWriteTxIdPool(const TWriteTxIdPoolConfig& config)
    : Config(config)
{
}

bool TWriteTxIdPool::NeedsRefill() const {
    return WriteTxIds.size() < Config.MinFreeWriteTxIds;
}

void TWriteTxIdPool::Add(const TVector<ui64>& writeTxIds) {
    WriteTxIds.insert(WriteTxIds.end(), writeTxIds.begin(), writeTxIds.end());
}

std::optional<ui64> TWriteTxIdPool::Extract() {
    if (WriteTxIds.empty()) {
        return std::nullopt;
    }

    const ui64 writeTxId = WriteTxIds.front();
    WriteTxIds.pop_front();
    return writeTxId;
}

size_t TWriteTxIdPool::Count() const {
    return WriteTxIds.size();
}

}
