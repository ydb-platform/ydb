#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status/status.h>

#include <util/generic/ptr.h>
#include <util/thread/pool.h>

#include <atomic>
#include <utility>

namespace NYdb::NConsoleClient::NPrivate {

template <typename TJobs, typename TWorker>
void SubmitCsvJob(IThreadPool& pool, TJobs& jobs, TWorker&& worker,
                  std::atomic<bool>& failed, THolder<TStatus>& errorStatus) {
    jobs.AcquireJob();
    if (!pool.AddFunc(std::forward<TWorker>(worker))) {
        // No callback will release this slot. Let the caller drain previously accepted jobs.
        jobs.ReleaseJob();
        if (!failed.exchange(true)) {
            NIssue::TIssues issues;
            issues.AddIssue("Couldn't add worker func");
            errorStatus = MakeHolder<TStatus>(EStatus::INTERNAL_ERROR, std::move(issues));
        }
    }
}

} // namespace NYdb::NConsoleClient::NPrivate
