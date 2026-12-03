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

class TWriteTasksPlanner {
public:
    // Unique write paths, with the main table first so it takes precedence over its indexes.
    using TPaths = std::vector<TPathId>;
    using TCookies = TStackVec<ui64, 1>;

    void AddTask(ui64 cookie, i64 priority, TPaths paths);
    // Returns the number of candidates examined in this scheduling round.
    size_t StartUnblockedTasks(TCookies& started);
    void ReleaseTask(ui64 cookie);
    void GetActiveCookies(TCookies& cookies) const;
    void ResetPriorities();

private:
    struct TTask {
        ui64 Cookie;
        TPaths Paths;
    };

    void WakeNext(const TPathId& path);

    THashSet<TPathId> HeldPaths;
    THashMap<TPathId, TSet<i64>> Waiters;
    THashMap<i64, TTask> Blocked;
    THashMap<ui64, TPaths> Active;
    // A woken candidate either acquires this path or passes it to the next waiter.
    TMap<i64, std::optional<TPathId>> Candidates;
    i64 FirstUnknownPriority = 0;
};

} // namespace NKikimr::NKqp
