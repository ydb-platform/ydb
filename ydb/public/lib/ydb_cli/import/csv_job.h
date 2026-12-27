#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status/status.h>

#include <util/generic/function_ref.h>
#include <util/generic/ptr.h>
#include <util/thread/pool.h>

#include <atomic>
#include <utility>

namespace NYdb::NConsoleClient::NPrivate {

inline void HandleCsvSubmission(bool accepted, TFunctionRef<void()> releaseJob,
                                std::atomic<bool>& failed, THolder<TStatus>& errorStatus) {
    if (!accepted) {
        // No callback will release this slot. Let the caller drain previously accepted jobs.
        releaseJob();
        if (!failed.exchange(true)) {
            NIssue::TIssues issues;
            issues.AddIssue("Couldn't add worker func");
            errorStatus = MakeHolder<TStatus>(EStatus::INTERNAL_ERROR, std::move(issues));
        }
    }
}

template <typename TJobs, typename TWorker>
void SubmitCsvJob(IThreadPool& pool, TJobs& jobs, TWorker&& worker,
                  std::atomic<bool>& failed, THolder<TStatus>& errorStatus) {
    jobs.AcquireJob();
    const bool accepted = pool.AddFunc(std::forward<TWorker>(worker));
    HandleCsvSubmission(accepted, [&jobs] { jobs.ReleaseJob(); }, failed, errorStatus);
}

} // namespace NYdb::NConsoleClient::NPrivate
