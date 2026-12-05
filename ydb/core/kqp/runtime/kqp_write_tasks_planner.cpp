#include "kqp_write_tasks_planner.h"

#include <ydb/library/actors/core/log.h>

#include <algorithm>
#include <utility>

namespace NKikimr::NKqp {

void TWriteTasksPlanner::AddTask(ui64 cookie, ui64 executionId, i64 localPriority, TPaths paths) {
    if (ExecutionId != executionId) {
        // Each executor numbers its sinks from zero. The session starts the next
        // executor after the previous sinks have sent their final frames, even if
        // their write tasks still hold paths and are waiting for shard replies.
        ExecutionId = executionId;
        ExecutionBase = FirstUnknownPriority;
    }
    const i64 priority = ExecutionBase + localPriority;
    YDB_LOG_ENSURE(Blocked.emplace(priority, TTask{cookie, std::move(paths)}).second);
    // Multiple producers can register an already known sink priority.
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

        // A blocked task holds no paths. Check the main table first on every wakeup.
        const auto blocker = std::find_if(task.Paths.begin(), task.Paths.end(),
            [this](const TPathId& path) { return HeldPaths.contains(path); });
        if (blocker != task.Paths.end()) {
            YDB_LOG_ENSURE(Waiters[*blocker].insert(priority).second);
            if (wakePath && !HeldPaths.contains(*wakePath)) {
                WakeNext(*wakePath);
            }
            continue;
        }

        for (const auto& path : task.Paths) {
            YDB_LOG_ENSURE(HeldPaths.emplace(path, task.Cookie).second);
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

std::optional<ui64> TWriteTasksPlanner::GetPathOwner(const TPathId& path) const {
    if (const auto* cookie = HeldPaths.FindPtr(path)) {
        return *cookie;
    }
    return std::nullopt;
}

void TWriteTasksPlanner::MarkTaskBuffered(ui64 cookie) {
    YDB_LOG_ENSURE(Active.contains(cookie) && BufferedTasks.insert(cookie).second);
}

void TWriteTasksPlanner::TakeReadyTasks(std::optional<ui64> signalled, bool forceFlush, TCookies& ready) {
    ready.clear();
    // Data can arrive while a task is still blocked. StartUnblockedTasks will schedule it.
    if (signalled && Active.contains(*signalled)) {
        ready.push_back(*signalled);
        BufferedTasks.erase(*signalled);
    }
    if (forceFlush) {
        // Drop the bucket array too: subsequent ACKs at the limit often have no tasks to wake.
        auto buffered = std::exchange(BufferedTasks, {});
        for (ui64 cookie : buffered) {
            ready.push_back(cookie);
        }
    }
}

void TWriteTasksPlanner::ResetPriorities() {
    YDB_LOG_ENSURE(Blocked.empty() && Active.empty() && Candidates.empty() && HeldPaths.empty() && Waiters.empty()
        && BufferedTasks.empty());
    ExecutionId.reset();
    ExecutionBase = 0;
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
