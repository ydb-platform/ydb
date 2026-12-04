#pragma once

#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>

#include <util/generic/hash.h>

#include <functional>
#include <list>

namespace NKikimr::NColumnShard {

class TPortionQueue {
    struct TEntry {
        NOlap::TPortionInfo::TConstPtr Portion;
        bool Committed;
        bool Started = false;
    };

    using TEntryList = std::list<TEntry>;
    TEntryList Entries;
    THashMap<ui64, TEntryList::iterator> IteratorByPortionId;
    size_t Uncommitted = 0;
    size_t Started = 0;

public:
    void Add(const NOlap::TPortionInfo::TConstPtr& portion, bool committed);
    bool Remove(ui64 id);
    void MarkStarted(ui64 id);
    std::vector<NOlap::TPortionInfo::TConstPtr> NextBatch(size_t limit, const std::function<bool(const NOlap::TPortionInfo&)>& isInserted);

    size_t ReadyCount() const {
        return Entries.size() - Uncommitted;
    }

    size_t StartedCount() const {
        return Started;
    }

    size_t UncommittedCount() const {
        return Uncommitted;
    }
};

}   // namespace NKikimr::NColumnShard
