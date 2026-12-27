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
    entry.State = inserted ? EState::WaitingForCommit : EState::ReadyToRewrite;
    entry.Portion = portion;
    if (inserted) {
        ++PortionsWaitingForCommit;
    } else {
        entry.Position = RewriteQueue.insert(RewriteQueue.end(), id);
    }
}

bool TPortionQueue::OnPortionAdded(ui64 id) {
    auto* entry = Entries.FindPtr(id);
    if (!entry || entry->State != EState::WaitingForCommit) {
        return false;
    }
    if (entry->Portion->HasRemoveSnapshot()) {
        WaitForCleanup(*entry);
    } else {
        --PortionsWaitingForCommit;
        entry->State = EState::ReadyToRewrite;
        entry->Position = RewriteQueue.insert(RewriteQueue.begin(), id);
    }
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
    if (entry.State == EState::WaitingForCommit) {
        --PortionsWaitingForCommit;
    }
    if (entry.Position != RewriteQueue.end()) {
        RewriteQueue.erase(entry.Position);
    }
    entry = { EState::WaitingForCleanup, {}, RewriteQueue.end() };
}

void TPortionQueue::OnRewriteStarted(ui64 id) {
    auto& entry = Entries.at(id);
    YDB_LOG_VERIFY(entry.State == EState::ReadyToRewrite);
    RewriteQueue.erase(entry.Position);
    entry.Position = RewriteQueue.end();
    entry.State = EState::WaitingForRewrite;
}

void TPortionQueue::OnRewriteAborted(ui64 id) {
    auto* entry = Entries.FindPtr(id);
    if (entry && entry->State == EState::WaitingForRewrite) {
        entry->Position = RewriteQueue.insert(RewriteQueue.end(), id);
        entry->State = EState::ReadyToRewrite;
    }
}

void TPortionQueue::OnPortionRetired(ui64 id) {
    if (auto* entry = Entries.FindPtr(id)) {
        WaitForCleanup(*entry);
    }
}

void TPortionQueue::OnPortionErased(ui64 id) {
    const auto it = Entries.find(id);
    if (it != Entries.end()) {
        WaitForCleanup(it->second);
        Entries.erase(it);
    }
}

}   // namespace NKikimr::NColumnShard
