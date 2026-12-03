#include "kqp_write_tasks_planner.h"

#include <ydb/library/actors/core/log.h>

#include <utility>

namespace NKikimr::NKqp {

void TWriteTasksPlanner::AddTask(ui64 cookie, i64 priority, TPaths paths) {
    YDB_LOG_ENSURE(Blocked.emplace(priority, TTask{cookie, std::move(paths)}).second);
    // A subsequent executor can reuse priorities without an intervening flush.
    if (priority < FirstUnknownPriority) {
        Candidates.insert(priority);
    }
    while (Blocked.contains(FirstUnknownPriority)) {
        Candidates.insert(FirstUnknownPriority++);
    }
}

void TWriteTasksPlanner::StartUnblockedTasks(TCookies& started) {
    started.clear();
    while (!Candidates.empty()) {
        const i64 priority = *Candidates.begin();
        Candidates.erase(Candidates.begin());
        auto it = Blocked.find(priority);
        YDB_LOG_ENSURE(it != Blocked.end());
        auto& task = it->second;

        bool ready = true;
        for (const auto& path : task.Paths) {
            auto& lock = Locks[path];
            if (lock.Held) {
                lock.Waiters.insert(priority);
                ready = false;
            } else if (lock.Waiters.erase(priority)) {
                // This path is available even if another path still blocks the task.
                WakeFirst(lock);
            }
        }
        if (!ready) {
            continue;
        }

        for (const auto& path : task.Paths) {
            Locks.at(path).Held = true;
        }
        started.push_back(task.Cookie);
        YDB_LOG_ENSURE(Active.emplace(task.Cookie, std::move(task.Paths)).second);
        Blocked.erase(it);
    }
}

void TWriteTasksPlanner::ReleaseTask(ui64 cookie) {
    auto it = Active.find(cookie);
    YDB_LOG_ENSURE(it != Active.end());
    for (const auto& path : it->second) {
        auto& lock = Locks.at(path);
        YDB_LOG_ENSURE(lock.Held);
        lock.Held = false;
        WakeFirst(lock);
        if (lock.Waiters.empty()) {
            Locks.erase(path);
        }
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
    YDB_LOG_ENSURE(Blocked.empty() && Active.empty() && Candidates.empty() && Locks.empty());
    FirstUnknownPriority = 0;
}

void TWriteTasksPlanner::WakeFirst(const TLock& lock) {
    if (!lock.Waiters.empty()) {
        Candidates.insert(*lock.Waiters.begin());
    }
}

} // namespace NKikimr::NKqp
