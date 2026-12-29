#pragma once

#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>

#include <util/generic/hash.h>

#include <list>
#include <vector>

namespace NKikimr::NColumnShard {

class TPortionQueue {
    enum class EState {
        WaitingForCommit,
        ReadyToRewrite,
        WaitingForRewrite,
        WaitingForCleanup,
    };

    struct TEntry {
        EState State;
        NOlap::TPortionInfo::TConstPtr Portion;
        std::list<ui64>::iterator Position;
    };

    THashMap<ui64, TEntry> Entries;
    std::list<ui64> RewriteQueue;
    size_t PortionsWaitingForCommit = 0;

    void WaitForCleanup(TEntry& entry);

public:
    void Add(const NOlap::TPortionInfo::TConstPtr& portion, bool inserted);
    bool OnPortionAdded(ui64 id);
    void OnRewriteStarted(ui64 id);
    void OnRewriteAborted(ui64 id);
    void OnPortionRetired(ui64 id);
    void OnPortionErased(ui64 id);

    size_t GetRewriteCandidateCount() const {
        return RewriteQueue.size();
    }

    size_t GetTrackedCount() const {
        return Entries.size();
    }

    bool HasRewriteCandidates() const {
        return !RewriteQueue.empty();
    }

    std::vector<NOlap::TPortionInfo::TConstPtr> NextBatch(size_t limit);

    bool Empty() const {
        return Entries.empty();
    }

    size_t GetWaitingForCommitCount() const {
        return PortionsWaitingForCommit;
    }
};

}   // namespace NKikimr::NColumnShard
