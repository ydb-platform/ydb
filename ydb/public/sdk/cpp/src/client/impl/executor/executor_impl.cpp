#define INCLUDE_YDB_INTERNAL_H
#include "executor_impl.h"
#undef INCLUDE_YDB_INTERNAL_H

#include <util/generic/scope.h>

#include <utility>

namespace NYdb::inline V3 {

namespace {
    thread_local IThreadPool* CurrentPool = nullptr;
}

TThreadPoolExecutor::TThreadPoolExecutor(std::shared_ptr<IThreadPool> threadPool)
    : ThreadPool_(threadPool)
    , IsStarted_(true)
    , DontStop_(true)
{
}

TThreadPoolExecutor::TThreadPoolExecutor(std::shared_ptr<IThreadPool> threadPool, std::size_t threadCount, std::size_t maxQueueSize, bool sdkPool)
    : ThreadPool_(threadPool)
    , Bounded_(sdkPool && threadCount && maxQueueSize)
    , IsStarted_(false)
    , DontStop_(false)
    , ThreadCount_(threadCount)
    , MaxQueueSize_(maxQueueSize)
{
}

void TThreadPoolExecutor::DoStart() {
    if (IsStarted_) {
        return;
    }
    ThreadPool_->Start(ThreadCount_, MaxQueueSize_);
}

void TThreadPoolExecutor::Stop() {
    if (DontStop_) {
        return;
    }
    std::shared_ptr<TThreadPool> submitter;
    {
        std::lock_guard guard(StartLock);
        Stopped_ = true;
        submitter = Submitter_;
    }
    if (submitter) {
        submitter->Stop();
    }
    ThreadPool_->Stop();
}

void TThreadPoolExecutor::Post(std::function<void()>&& f) {
    Post(std::move(f), ETask::Regular);
}

bool TThreadPoolExecutor::CanWaitForCompression() const {
    return CurrentPool != ThreadPool_.get() || (ThreadCount_ ? ThreadCount_ > 1 && *Active_ < ThreadCount_ : !DontStop_);
}

void TThreadPoolExecutor::Post(TFunction&& f, ETask kind) {
    auto run = [pool = ThreadPool_.get(), active = kind == ETask::Compression ? nullptr : Active_, task = std::move(f)]() mutable {
        auto* previous = std::exchange(CurrentPool, pool);
        if (active) {
            ++*active;
        }
        Y_DEFER {
            task = {};
            if (active) {
                --*active;
            }
            CurrentPool = previous;
        };
        task();
    };
    if (!Bounded_ || kind == ETask::Regular) {
        ThreadPool_->SafeAddFunc(std::move(run));
        return;
    }
    // Serialize potentially blocking submissions independently of the workers
    // that must consume them. Drain accepted work before stopping the target.
    std::lock_guard guard(StartLock);
    Y_ENSURE_EX(!Stopped_, TThreadPoolException() << "adding to a stopped queue");
    if (!Submitter_) {
        Submitter_ = std::make_shared<TThreadPool>();
        Submitter_->Start(1);
    }
    Submitter_->SafeAddFunc([pool = ThreadPool_, run = std::move(run)]() mutable {
        pool->SafeAddFunc(std::move(run));
    });
}

bool TThreadPoolExecutor::IsAsync() const {
    return true;
}

}
