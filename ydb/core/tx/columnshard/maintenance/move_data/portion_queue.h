#pragma once

#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>

#include <util/generic/hash.h>

#include <list>
#include <vector>

namespace NKikimr::NColumnShard {

class TPortionQueue {
    enum class EState {
        AwaitingWriteResolution,
        ReadyToRewrite,
        WaitingForLockRetry,
        WaitingForCleanup,
    };

    struct TEntry {
        EState State;
        NOlap::TPortionInfo::TConstPtr Portion;
        std::list<ui64>::iterator Position;
    };

    THashMap<ui64, TEntry> Entries;
    std::list<ui64> RewriteQueue;
    size_t WritesAwaitingResolution = 0;

    void WaitForCleanup(TEntry& entry);

public:
    void Add(const NOlap::TPortionInfo::TConstPtr& portion, bool inserted);
    bool OnInsertedPortionResolved(ui64 id);
    void DeferLocked(const std::vector<ui64>& ids);
    bool RequeueForRetry(const std::vector<ui64>& ids);
    void OnRetired(ui64 id);
    void OnErased(ui64 id);

    bool HasRewriteCandidates() const {
        return !RewriteQueue.empty();
    }

    std::vector<NOlap::TPortionInfo::TConstPtr> NextBatch(size_t limit);

    bool Empty() const {
        return Entries.empty();
    }

    size_t GetWritesAwaitingResolution() const {
        return WritesAwaitingResolution;
    }
};

}   // namespace NKikimr::NColumnShard
