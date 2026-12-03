#pragma once

#include <ydb/core/scheme/scheme_pathid.h>
#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/set.h>

namespace NKikimr::NKqp {

class TWriteTasksPlanner {
public:
    using TPaths = THashSet<TPathId>;
    using TCookies = TStackVec<ui64, 1>;

    void AddTask(ui64 cookie, i64 priority, TPaths paths);
    void StartUnblockedTasks(TCookies& started);
    void ReleaseTask(ui64 cookie);
    void GetActiveCookies(TCookies& cookies) const;
    void ResetPriorities();

private:
    struct TTask {
        ui64 Cookie;
        TPaths Paths;
    };

    struct TLock {
        bool Held = false;
        TSet<i64> Waiters;
    };

    void WakeFirst(const TLock& lock);

    THashMap<TPathId, TLock> Locks;
    THashMap<i64, TTask> Blocked;
    THashMap<ui64, TPaths> Active;
    TSet<i64> Candidates;
    i64 FirstUnknownPriority = 0;
};

} // namespace NKikimr::NKqp
