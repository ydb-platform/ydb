#pragma once

#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>

#include <util/generic/hash.h>

#include <list>

namespace NKikimr::NColumnShard {

class TPortionQueue {
    struct TEntry {
        NOlap::TPortionInfo::TConstPtr Portion;
        bool Started = false;
    };

    using TReady = std::list<TEntry>;
    TReady Ready;
    THashMap<ui64, TReady::iterator> ReadyById;
    THashMap<ui64, NOlap::TPortionInfo::TConstPtr> Uncommitted;
    size_t Started = 0;

    void AddReady(ui64 id, const NOlap::TPortionInfo::TConstPtr& portion);

public:
    void Add(const NOlap::TPortionInfo::TConstPtr& portion, bool committed);
    void OnPortionCommitted(ui64 id, bool removed);
    void MarkStarted(ui64 id);
    std::vector<NOlap::TPortionInfo::TConstPtr> NextBatch(size_t limit);

    size_t ReadyCount() const {
        return Ready.size();
    }

    size_t StartedCount() const {
        return Started;
    }

    size_t UncommittedCount() const {
        return Uncommitted.size();
    }
};

}   // namespace NKikimr::NColumnShard
