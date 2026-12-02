#include "portion_queue.h"

#include <util/generic/algorithm.h>

namespace NKikimr::NColumnShard {

void TPortionQueue::AddReady(ui64 id, const NOlap::TPortionInfo::TConstPtr& portion) {
    const auto it = Ready.insert(Ready.end(), { portion, false });
    AFL_VERIFY(ReadyById.emplace(id, it).second);
}

void TPortionQueue::Add(const NOlap::TPortionInfo::TConstPtr& portion, bool committed) {
    if (committed) {
        AddReady(portion->GetPortionId(), portion);
    } else {
        AFL_VERIFY(Uncommitted.emplace(portion->GetPortionId(), portion).second);
    }
}

void TPortionQueue::OnPortionCommitted(ui64 id, bool removed) {
    const auto waiting = Uncommitted.find(id);
    if (waiting != Uncommitted.end()) {
        if (!removed) {
            AddReady(id, waiting->second);
        }
        Uncommitted.erase(waiting);
    } else if (removed) {
        const auto ready = ReadyById.find(id);
        if (ready != ReadyById.end()) {
            Started -= ready->second->Started;
            Ready.erase(ready->second);
            ReadyById.erase(ready);
        }
    }
}

void TPortionQueue::MarkStarted(ui64 id) {
    auto& entry = *ReadyById.at(id);
    if (!entry.Started) {
        entry.Started = true;
        ++Started;
    }
}

std::vector<NOlap::TPortionInfo::TConstPtr> TPortionQueue::NextBatch(size_t limit) {
    std::vector<NOlap::TPortionInfo::TConstPtr> batch;
    const auto count = Min(limit, Ready.size());
    batch.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        auto it = Ready.begin();
        batch.push_back(it->Portion);
        Ready.splice(Ready.end(), Ready, it);
    }
    return batch;
}

}   // namespace NKikimr::NColumnShard
