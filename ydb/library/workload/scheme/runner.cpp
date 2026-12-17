#include "runner.h"

#include <library/cpp/threading/future/async.h>
#include <library/cpp/time_provider/monotonic.h>

#include <util/generic/yexception.h>
#include <util/system/event.h>
#include <util/thread/pool.h>

#include <algorithm>
#include <atomic>
#include <deque>
#include <exception>
#include <memory>
#include <vector>

namespace NYdbWorkload::NScheme {

namespace {

class TRequestSkipped final : public yexception {};

class TPendingOperations {
public:
    TPendingOperations(IThreadPool& pool, const TRunner::TCancelled& cancelled, TMonotonic deadline)
        : Pool_(pool)
        , CheckCancelled_([stopped = Stopped_, &cancelled, deadline] {
            if (stopped->load() || cancelled() || TMonotonic::Now() >= deadline) {
                throw TRequestSkipped{};
            }
        })
    {
        Pending_.reserve(MAX_IN_FLIGHT_OPERATIONS);
    }

    ~TPendingOperations() {
        Stop();
        // The operation may still refer to the caller's client or state.
        for (const auto& operation : Pending_) {
            operation.Future.Wait();
        }
    }

    template <typename TStart>
    void Start(TStart&& start, std::function<void()> complete) {
        auto future = NThreading::Async([this, start = std::forward<TStart>(start)]() mutable {
            try {
                // Pool admission is not an SDK request: recheck when a worker starts it.
                CheckCancelled_();
                return start(CheckCancelled_).Apply([stopped = Stopped_](const auto& result) {
                    try {
                        result.GetValue();
                    } catch (...) {
                        // Stop queued calls before the coordinator collects this failure.
                        stopped->store(true);
                        throw;
                    }
                });
            } catch (...) {
                Stop();
                throw;
            }
        }, Pool_);
        Pending_.push_back({std::move(future), std::move(complete)});
        Pending_.back().Future.Subscribe([changed = Changed_](const auto&) mutable {
            changed.Signal();
        });
    }

    size_t Size() const {
        return Pending_.size();
    }

    void Collect() {
        std::erase_if(Pending_, [&](const TOperation& operation) {
            if (!operation.Future.IsReady()) {
                return false;
            }
            try {
                operation.Future.GetValue();
                operation.Complete();
            } catch (const TRequestSkipped&) {
                // A deadline is a normal stop. Execute reports interruptions and
                // the original SDK error, if any, after draining the other calls.
                Stop();
            } catch (...) {
                Fail(std::current_exception());
            }
            return true;
        });
    }

    void Stop() {
        Stopped_->store(true);
    }

    void Fail(std::exception_ptr error) {
        Stop();
        if (!Error_) {
            Error_ = std::move(error);
        }
    }

    bool Stopped() const {
        return Stopped_->load();
    }

    void Rethrow() const {
        if (Error_) {
            std::rethrow_exception(Error_);
        }
    }

    void Wait(TDuration timeout) {
        Changed_.WaitT(timeout);
    }

private:
    struct TOperation {
        NThreading::TFuture<void> Future;
        std::function<void()> Complete;
    };

    IThreadPool& Pool_;
    const std::shared_ptr<std::atomic<bool>> Stopped_ = std::make_shared<std::atomic<bool>>(false);
    const TCheckCancelled CheckCancelled_;
    TAutoEvent Changed_;
    std::vector<TOperation> Pending_;
    std::exception_ptr Error_;
};

template <typename TSchedule>
void Execute(IThreadPool& pool, const TRunner::TCancelled& cancelled, TSchedule&& schedule,
        TMonotonic deadline = TMonotonic::Max()) {
    TPendingOperations pending(pool, cancelled, deadline);
    for (;;) {
        pending.Collect();
        const auto now = TMonotonic::Now();
        const bool issuing = !pending.Stopped() && !cancelled() && now < deadline;
        if (!issuing) {
            pending.Stop();
        }
        if (issuing) {
            try {
                if (schedule(pending)) {
                    continue;
                }
            } catch (...) {
                pending.Fail(std::current_exception());
            }
        }
        if (!pending.Size()) {
            break;
        }
        const auto interval = TDuration::MilliSeconds(50);
        pending.Wait(issuing ? std::min(interval, deadline - now) : interval);
    }

    pending.Rethrow();
    Y_ENSURE(!cancelled(), "Scheme workload interrupted; completed objects and alterations are preserved");
}

} // namespace

const char* OperationName(EOperation operation) {
    static constexpr const char* Names[] = {"CreateTable", "CreateTopic", "AddColumns", "DropColumns", "AddConsumers", "DropConsumers", "DescribeTable", "DescribeTopic", "ListDirectory"};
    return Names[static_cast<size_t>(operation)];
}

TRunner::TRunner(const TConfig& config, IClient& client, TCancelled cancelled, ui32 threads)
    : Config_(config)
    , Client_(client)
    , Cancelled_(std::move(cancelled))
    , Threads_(threads)
{
    Y_ENSURE(Threads_ > 0 && Threads_ <= MAX_WORKLOAD_THREADS,
        "--threads must be in [1, " << MAX_WORKLOAD_THREADS << "]");
    Y_ENSURE(Config_.TotalConcurrency() > 0 && Config_.TotalConcurrency() <= MAX_IN_FLIGHT_OPERATIONS,
        "Invalid scheme workload concurrency");
    Y_ENSURE(Config_.ObjectCount() <= MAX_WORKLOAD_OBJECTS,
        "Total table and topic count must not exceed " << MAX_WORKLOAD_OBJECTS);
}

void TRunner::Count(EOperation operation) {
    ++Counters_[static_cast<size_t>(operation)];
}

std::array<ui64, OperationCount> TRunner::Statistics() const {
    return Counters_;
}

void TRunner::PrepareDirectory(bool create) {
    Client_.PrepareDirectory(Config_.Path, create, [this] {
        Y_ENSURE(!Cancelled_(), "Scheme workload interrupted");
    });
}

void TRunner::Init() {
    Y_ENSURE(!Cancelled_(), "Scheme workload interrupted");
    const auto maxInFlight = Config_.InitConcurrency();
    Y_ENSURE(maxInFlight > 0 && maxInFlight <= MAX_IN_FLIGHT_OPERATIONS, "Invalid scheme init concurrency");
    TThreadPool pool;
    pool.Start(std::min<ui64>(Threads_, Config_.InitialObjectCount()));
    PrepareDirectory(true);
    ui64 next = 0;
    Execute(pool, Cancelled_, [&](TPendingOperations& pending) {
        if (next == Config_.InitialObjectCount() || pending.Size() >= maxInFlight) {
            return false;
        }
        const auto object = Config_.InitialObject(next++);
        pending.Start([this, object](const auto& checkCancelled) {
            return Client_.Create(object, checkCancelled);
        }, [this, type = object.Type] {
            Count(type == EObjectType::Table ? EOperation::CreateTable : EOperation::CreateTopic);
        });
        return true;
    });
}

void TRunner::Run(TDuration duration) {
    Y_ENSURE(duration > TDuration::Zero(), "Run duration must be positive");
    Y_ENSURE(!Cancelled_(), "Scheme workload interrupted");
    TThreadPool pool;
    pool.Start(std::min<ui64>(Threads_, std::max<ui64>(1, Config_.ObjectCount() + Config_.ListConcurrency)));
    PrepareDirectory(Config_.CreateConcurrency != 0);
    const ui64 objectCount = Config_.CreateConcurrency || Config_.AlterConcurrency || Config_.DescribeConcurrency
        ? Config_.ObjectCount() : 0;
    std::vector<EObjectState> states(objectCount);
    ui64 next = 0;
    Execute(pool, Cancelled_, [&](TPendingOperations& pending) {
        if (next == objectCount || pending.Size() >= Config_.TotalConcurrency()) {
            return false;
        }
        const ui64 index = next++;
        pending.Start([&, index](const auto& checkCancelled) {
            return Client_.Inspect(Config_.Object(index), checkCancelled).Apply([&, index](const auto& result) {
                states[index] = result.GetValue();
            });
        }, [] {});
        return true;
    });

    std::deque<ui64> missing;
    std::deque<ui64> ready;
    for (ui64 index = 0; index < objectCount; ++index) {
        (states[index] == EObjectState::Missing ? missing : ready).push_back(index);
    }

    Y_ENSURE(Config_.CreateConcurrency || missing.empty(),
        "Objects are missing while create is disabled; run init or enable create");

    enum EKind : size_t { Create, Alter, Describe, List, KindCount };
    const std::array<ui32, KindCount> limits = {Config_.CreateConcurrency, Config_.AlterConcurrency,
        Config_.DescribeConcurrency, Config_.ListConcurrency};
    std::array<ui32, KindCount> active{};
    size_t nextKind = Create;
    EKind nextReady = Alter;
    const auto deadline = TMonotonic::Now() + duration;
    // One coordinator owns the queues; ALTER and DESCRIBE share the ready set,
    // so no object has overlapping operations. Directory listings are independent.
    Execute(pool, Cancelled_, [&](TPendingOperations& pending) {
        for (size_t attempt = 0; attempt < KindCount; ++attempt) {
            const auto kind = static_cast<EKind>(nextKind);
            nextKind = (nextKind + 1) % KindCount;
            if (active[kind] >= limits[kind]) {
                continue;
            }
            if (kind == List) {
                ++active[kind];
                pending.Start([this](const auto& checkCancelled) {
                    return Client_.List(Config_.Path, checkCancelled);
                }, [&] {
                    --active[List];
                    Count(EOperation::ListDirectory);
                });
                return true;
            }
            auto& queue = kind == Create ? missing : ready;
            if (queue.empty()) {
                continue;
            }
            if (kind != Create) {
                // LIST can run while every object is busy. Keep the next turn for
                // the other operation on ready objects unless its limit is full.
                if (kind != nextReady && active[nextReady] < limits[nextReady]) {
                    continue;
                }
                nextReady = kind == Alter ? Describe : Alter;
            }
            const ui64 index = queue.front();
            queue.pop_front();
            ++active[kind];
            const bool add = states[index] == EObjectState::WithoutBatch;
            const auto object = Config_.Object(index);
            pending.Start([this, object, kind, add](const auto& checkCancelled) {
                if (kind == Create) {
                    return Client_.Create(object, checkCancelled);
                }
                if (kind == Describe) {
                    return Client_.Describe(object, checkCancelled);
                }
                return Client_.Alter(object, add, checkCancelled);
            }, [&, index, kind, add, type = object.Type] {
                if (kind == Create) {
                    Count(type == EObjectType::Table ? EOperation::CreateTable : EOperation::CreateTopic);
                    states[index] = EObjectState::WithoutBatch;
                } else if (kind == Describe) {
                    Count(type == EObjectType::Table ? EOperation::DescribeTable : EOperation::DescribeTopic);
                } else {
                    Count(type == EObjectType::Table
                        ? (add ? EOperation::AddColumns : EOperation::DropColumns)
                        : (add ? EOperation::AddConsumers : EOperation::DropConsumers));
                    states[index] = add ? EObjectState::WithBatch : EObjectState::WithoutBatch;
                }
                --active[kind];
                ready.push_back(index);
            });
            return true;
        }
        return false;
    }, deadline);
}

} // namespace NYdbWorkload::NScheme
