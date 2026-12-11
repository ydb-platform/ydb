#include "portion_queue.h"

#include <ydb/library/actors/core/log.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NColumnShard {

void TPortionQueue::Add(const NOlap::TPortionInfo::TConstPtr& portion, bool inserted) {
    const auto id = portion->GetPortionId();
    auto [it, added] = Entries.emplace(id, TEntry{ EState::WaitingForCleanup, {}, RewriteQueue.end() });
    YDB_LOG_VERIFY(added);
    if (!inserted && portion->HasRemoveSnapshot()) {
        return;
    }
    auto& entry = it->second;
    entry.State = inserted ? EState::AwaitingWriteResolution : EState::ReadyToRewrite;
    entry.Portion = portion;
    if (inserted) {
        ++WritesAwaitingResolution;
    } else {
        entry.Position = RewriteQueue.insert(RewriteQueue.end(), id);
    }
}

bool TPortionQueue::OnInsertedPortionResolved(ui64 id) {
    auto* entry = Entries.FindPtr(id);
    if (!entry || entry->State != EState::AwaitingWriteResolution) {
        return false;
    }
    if (entry->Portion->HasRemoveSnapshot()) {
        WaitForCleanup(*entry);
        return false;
    }
    --WritesAwaitingResolution;
    entry->State = EState::ReadyToRewrite;
    entry->Position = RewriteQueue.insert(RewriteQueue.begin(), id);
    return true;
}

std::vector<NOlap::TPortionInfo::TConstPtr> TPortionQueue::NextBatch(size_t limit) {
    std::vector<NOlap::TPortionInfo::TConstPtr> portions;
    const auto count = Min(limit, RewriteQueue.size());
    portions.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        auto& entry = Entries.at(RewriteQueue.front());
        if (entry.Portion->HasRemoveSnapshot()) {
            WaitForCleanup(entry);
        } else {
            portions.push_back(entry.Portion);
            RewriteQueue.splice(RewriteQueue.end(), RewriteQueue, entry.Position);
        }
    }
    return portions;
}

void TPortionQueue::WaitForCleanup(TEntry& entry) {
    if (entry.State == EState::WaitingForCleanup) {
        return;
    }
    WritesAwaitingResolution -= entry.State == EState::AwaitingWriteResolution;
    if (entry.Position != RewriteQueue.end()) {
        RewriteQueue.erase(entry.Position);
    }
    entry = { EState::WaitingForCleanup, {}, RewriteQueue.end() };
}

void TPortionQueue::DeferLocked(const std::vector<ui64>& ids) {
    for (const auto id : ids) {
        auto& entry = Entries.at(id);
        YDB_LOG_VERIFY(entry.State == EState::ReadyToRewrite);
        RewriteQueue.erase(entry.Position);
        entry.Position = RewriteQueue.end();
        entry.State = EState::WaitingForLockRetry;
    }
}

bool TPortionQueue::RequeueForRetry(const std::vector<ui64>& ids) {
    bool requeued = false;
    const auto first = RewriteQueue.begin();
    for (const auto id : ids) {
        auto* entry = Entries.FindPtr(id);
        if (!entry || entry->State != EState::WaitingForLockRetry) {
            continue;
        }
        entry->Position = RewriteQueue.insert(first, id);
        entry->State = EState::ReadyToRewrite;
        requeued = true;
    }
    return requeued;
}

void TPortionQueue::OnRetired(ui64 id) {
    if (auto* entry = Entries.FindPtr(id)) {
        WaitForCleanup(*entry);
    }
}

void TPortionQueue::OnErased(ui64 id) {
    const auto it = Entries.find(id);
    if (it != Entries.end()) {
        WaitForCleanup(it->second);
        Entries.erase(it);
    }
}

}   // namespace NKikimr::NColumnShard
