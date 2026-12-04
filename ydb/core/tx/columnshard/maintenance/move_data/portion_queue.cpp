#include "portion_queue.h"

#include <util/generic/algorithm.h>

namespace NKikimr::NColumnShard {

void TPortionQueue::Add(const NOlap::TPortionInfo::TConstPtr& portion, bool committed) {
    auto it = Entries.insert(Entries.end(), { portion, committed });
    AFL_VERIFY(IteratorByPortionId.emplace(portion->GetPortionId(), it).second);
    Uncommitted += !committed;
}

bool TPortionQueue::Remove(ui64 id) {
    auto it = IteratorByPortionId.find(id);
    if (it != IteratorByPortionId.end()) {
        Uncommitted -= !it->second->Committed;
        Started -= it->second->Started;
        Entries.erase(it->second);
        IteratorByPortionId.erase(it);
        return true;
    }
    return false;
}

void TPortionQueue::MarkStarted(ui64 id) {
    auto& entry = *IteratorByPortionId.at(id);
    if (!entry.Started) {
        entry.Started = true;
        ++Started;
    }
}

std::vector<NOlap::TPortionInfo::TConstPtr> TPortionQueue::NextBatch(
    size_t limit, const std::function<bool(const NOlap::TPortionInfo&)>& isInserted) {
    std::vector<NOlap::TPortionInfo::TConstPtr> batch;
    const auto count = Min(limit, Entries.size());
    batch.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        auto it = Entries.begin();
        Entries.splice(Entries.end(), Entries, it);
        if (!it->Committed) {
            // An abort can set RemoveSnapshot during Execute while the write is still in the inserted index.
            if (isInserted(*it->Portion)) {
                continue;
            }
            it->Committed = true;
            --Uncommitted;
        }
        if (!it->Portion->HasRemoveSnapshot()) {
            batch.push_back(it->Portion);
        }
    }
    return batch;
}

}   // namespace NKikimr::NColumnShard
