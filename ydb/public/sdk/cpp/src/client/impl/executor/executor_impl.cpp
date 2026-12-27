#define INCLUDE_YDB_INTERNAL_H
#include "executor_impl.h"
#undef INCLUDE_YDB_INTERNAL_H

#include <util/generic/scope.h>

#include <thread>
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

TThreadPoolExecutor::TThreadPoolExecutor(std::shared_ptr<IThreadPool> threadPool, std::size_t threadCount, std::size_t maxQueueSize)
    : ThreadPool_(threadPool)
    , IsStarted_(false)
    , DontStop_(false)
    , ThreadCount_(threadCount)
    , MaxQueueSize_(maxQueueSize)
{
}

bool TThreadPoolExecutor::IsWorkerThread() noexcept {
    return CurrentPool != nullptr;
}

bool TThreadPoolExecutor::IsCurrentPool() const noexcept {
    return CurrentPool == ThreadPool_.get();
}

TThreadPoolExecutor::~TThreadPoolExecutor() {
    // Two workers can also drop the last references to each other's pools.
    if (IsWorkerThread() && (Started || IsStarted_)) {
        std::thread([pool = std::move(ThreadPool_)]() mutable { pool.reset(); }).detach();
    }
}

void TThreadPoolExecutor::DoStart() {
    if (IsStarted_) {
        return;
    }
    ThreadPool_->Start(ThreadCount_, MaxQueueSize_);
}

void TThreadPoolExecutor::Stop() {
    {
        std::lock_guard lock(StartLock);
        if (DontStop_ || !Started) {
            return;
        }
    }
    auto stop = [once = StopOnce_, pool = ThreadPool_] {
        std::call_once(*once, [&] { pool->Stop(); });
    };
    if (IsCurrentPool()) {
        std::thread(std::move(stop)).detach();
    } else {
        stop();
    }
}

void TThreadPoolExecutor::Post(std::function<void()>&& f) {
    ThreadPool_->SafeAddFunc([pool = ThreadPool_.get(), task = std::move(f)]() mutable {
        auto* previous = std::exchange(CurrentPool, pool);
        Y_DEFER {
            // Destroy the captures while we still know which pool is running the task.
            task = {};
            CurrentPool = previous;
        };
        task();
    });
}

bool TThreadPoolExecutor::IsAsync() const {
    return true;
}

}
