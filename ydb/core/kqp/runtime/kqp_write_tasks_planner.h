#pragma once

#include <ydb/core/scheme/scheme_pathid.h>
#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/set.h>
#include <optional>
#include <vector>

namespace NKikimr::NKqp {

// An active task holds every path passed to AddTask() exclusively until ReleaseTask().
// When a path is released, the waiter with the lowest priority value is retried first.
// A task waiting on one path leaves its other paths available.
class TWriteTasksPlanner {
public:
    // Unique write paths, with the main table first so it takes precedence over its indexes.
    using TPaths = std::vector<TPathId>;
    using TCookies = TStackVec<ui64, 1>;

    void AddTask(ui64 cookie, ui64 executionId, i64 priority, TPaths paths);
    // Returns the number of candidates examined in this scheduling round.
    size_t StartUnblockedTasks(TCookies& started);
    void ReleaseTask(ui64 cookie);
    std::optional<ui64> GetPathOwner(const TPathId& path) const;
    void MarkTaskBuffered(ui64 cookie);
    void TakeReadyTasks(std::optional<ui64> signalled, bool forceFlush, TCookies& ready);
    void ResetPriorities();

private:
    struct TTask {
        ui64 Cookie;
        TPaths Paths;
    };

    void WakeNext(const TPathId& path);

    THashMap<TPathId, ui64> HeldPaths;
    // Active tasks with input that can be flushed before the producer closes.
    THashSet<ui64> BufferedTasks;
    THashMap<TPathId, TSet<i64>> Waiters;
    THashMap<i64, TTask> Blocked;
    THashMap<ui64, TPaths> Active;
    // A woken candidate either acquires this path or passes it to the next waiter.
    TMap<i64, std::optional<TPathId>> Candidates;
    std::optional<ui64> ExecutionId;
    i64 ExecutionBase = 0;
    i64 FirstUnknownPriority = 0;
};

} // namespace NKikimr::NKqp
