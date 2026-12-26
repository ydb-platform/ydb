#pragma once

#include <ydb/public/sdk/cpp/src/client/impl/internal/internal_header.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/executor/executor.h>

#include <util/thread/pool.h>

#include <atomic>

namespace NYdb::inline V3 {

class TThreadPoolExecutor : public IExecutor {
public:
    TThreadPoolExecutor(std::shared_ptr<IThreadPool> threadPool);
    TThreadPoolExecutor(std::shared_ptr<IThreadPool> threadPool, std::size_t threadCount, std::size_t maxQueueSize, bool sdkPool = false);

    void DoStart() override;
    void Stop() override;
    void Post(std::function<void()>&& f) override;
    enum class ETask { Regular, Handler, Compression };
    void Post(TFunction&& f, ETask kind);
    bool HasBoundedQueue() const { return Bounded_; }
    bool CanWaitForCompression() const;
    bool IsAsync() const override;

private:
    std::shared_ptr<IThreadPool> ThreadPool_;
    std::shared_ptr<std::atomic_size_t> Active_ = std::make_shared<std::atomic_size_t>(0);

    std::shared_ptr<TThreadPool> Submitter_;
    bool Stopped_ = false;
    const bool Bounded_ = false;
    const bool IsStarted_;
    const bool DontStop_;
    const std::size_t ThreadCount_ = 0;
    const std::size_t MaxQueueSize_ = 0;
};

}
