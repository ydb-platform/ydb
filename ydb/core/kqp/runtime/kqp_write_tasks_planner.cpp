#include "kqp_write_tasks_planner.h"

#include <ydb/library/actors/core/log.h>

#include <algorithm>
#include <utility>

namespace NKikimr::NKqp {

void TWriteTasksPlanner::AddTask(ui64 cookie, i64 priority, TPaths paths) {
    YDB_LOG_ENSURE(Blocked.emplace(priority, TTask{cookie, std::move(paths)}).second);
    // A subsequent executor can reuse priorities without an intervening flush.
    if (priority < FirstUnknownPriority) {
        Candidates.emplace(priority, std::nullopt);
    }
    while (Blocked.contains(FirstUnknownPriority)) {
        Candidates.emplace(FirstUnknownPriority++, std::nullopt);
    }
}

size_t TWriteTasksPlanner::StartUnblockedTasks(TCookies& started) {
    started.clear();
    size_t examined = 0;
    while (!Candidates.empty()) {
        ++examined;
        const auto [priority, wakePath] = *Candidates.begin();
        Candidates.erase(Candidates.begin());
        auto it = Blocked.find(priority);
        YDB_LOG_ENSURE(it != Blocked.end());
        auto& task = it->second;

        const auto blocker = std::find_if(task.Paths.begin(), task.Paths.end(),
            [&](const TPathId& path) { return HeldPaths.contains(path); });
        if (blocker != task.Paths.end()) {
            // Waiting on one path is sufficient. In particular, releasing an index
            // must not wake tasks that still need the same busy main table.
            YDB_LOG_ENSURE(Waiters[*blocker].insert(priority).second);
            if (wakePath && !HeldPaths.contains(*wakePath)) {
                WakeNext(*wakePath);
            }
            continue;
        }

        for (const auto& path : task.Paths) {
            YDB_LOG_ENSURE(HeldPaths.insert(path).second);
        }
        started.push_back(task.Cookie);
        YDB_LOG_ENSURE(Active.emplace(task.Cookie, std::move(task.Paths)).second);
        Blocked.erase(it);
    }
    return examined;
}

void TWriteTasksPlanner::ReleaseTask(ui64 cookie) {
    auto it = Active.find(cookie);
    YDB_LOG_ENSURE(it != Active.end());
    for (const auto& path : it->second) {
        YDB_LOG_ENSURE(HeldPaths.erase(path) == 1);
        WakeNext(path);
    }
    Active.erase(it);
}

void TWriteTasksPlanner::GetActiveCookies(TCookies& cookies) const {
    cookies.clear();
    cookies.reserve(Active.size());
    for (const auto& [cookie, _] : Active) {
        cookies.push_back(cookie);
    }
}

void TWriteTasksPlanner::ResetPriorities() {
    YDB_LOG_ENSURE(Blocked.empty() && Active.empty() && Candidates.empty() && HeldPaths.empty() && Waiters.empty());
    FirstUnknownPriority = 0;
}

void TWriteTasksPlanner::WakeNext(const TPathId& path) {
    auto it = Waiters.find(path);
    if (it == Waiters.end()) {
        return;
    }
    auto& queue = it->second;
    const auto first = queue.begin();
    YDB_LOG_ENSURE(first != queue.end());
    YDB_LOG_ENSURE(Candidates.emplace(*first, path).second);
    queue.erase(first);
    if (queue.empty()) {
        Waiters.erase(it);
    }
}

} // namespace NKikimr::NKqp
