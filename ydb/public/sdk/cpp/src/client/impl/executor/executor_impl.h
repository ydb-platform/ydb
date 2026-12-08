#pragma once

#include <ydb/public/sdk/cpp/src/client/impl/internal/internal_header.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/executor/executor.h>

#include <util/thread/pool.h>

#include <atomic>


namespace NYdb::inline V3 {

class TThreadPoolExecutor : public IExecutor {
public:
    TThreadPoolExecutor(std::shared_ptr<IThreadPool> threadPool);
    TThreadPoolExecutor(std::shared_ptr<IThreadPool> threadPool, std::size_t threadCount, std::size_t maxQueueSize);

    void DoStart() override;
    void Stop() override;
    void Post(std::function<void()>&& f) override;
    bool IsAsync() const override;
    bool IsAdaptive() const { return dynamic_cast<TAdaptiveThreadPool*>(ThreadPool_.get()); }
    bool IsStopped() const { return Stopped_.load(); }

private:
    std::shared_ptr<IThreadPool> ThreadPool_;

    std::atomic<bool> Stopped_ = false;
    const bool IsStarted_;
    const bool DontStop_;
    const std::size_t ThreadCount_ = 0;
    const std::size_t MaxQueueSize_ = 0;
};

}
