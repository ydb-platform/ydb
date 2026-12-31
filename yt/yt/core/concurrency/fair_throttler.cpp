#include "fair_throttler.h"

#include "fair_throttler_ipc.h"
#include "private.h"

#include <yt/yt/core/profiling/timing.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

#include <util/random/shuffle.h>

namespace NYT::NConcurrency {

////////////////////////////////////////////////////////////////////////////////

void TFairThrottlerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("total_limit", &TThis::TotalLimit)
        .Default(125_MB);

    registrar.Parameter("distribution_period", &TThis::DistributionPeriod)
        .Default(TDuration::MilliSeconds(100))
        .GreaterThan(TDuration::Zero());

    registrar.Parameter("bucket_accumulation_ticks", &TThis::BucketAccumulationTicks)
        .GreaterThan(0)
        .Default(5);

    registrar.Parameter("global_accumulation_ticks", &TThis::GlobalAccumulationTicks)
        .GreaterThan(0)
        .Default(5);

    registrar.Parameter("ipc_path", &TThis::IpcPath)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TFairThrottlerBucketConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("weight", &TThis::Weight)
        .Default(1.0)
        .GreaterThanOrEqual(0.01)
        .LessThanOrEqual(100);

    registrar.Parameter("limit", &TThis::Limit)
        .Default();

    registrar.Parameter("relative_limit", &TThis::RelativeLimit)
        .Default();

    registrar.Parameter("guarantee", &TThis::Guarantee)
        .Default();

    registrar.Parameter("relative_guarantee", &TThis::RelativeGuarantee)
        .Default();
}

std::optional<i64> TFairThrottlerBucketConfig::GetLimit(i64 totalLimit)
{
    if (Limit) {
        return Limit;
    }

    if (RelativeLimit) {
        return totalLimit * *RelativeLimit;
    }

    return {};
}

std::optional<i64> TFairThrottlerBucketConfig::GetGuarantee(i64 totalLimit)
{
    if (Guarantee) {
        return Guarantee;
    }

    if (RelativeGuarantee) {
        return totalLimit * *RelativeGuarantee;
    }

    return {};
}

////////////////////////////////////////////////////////////////////////////////

namespace {

DECLARE_REFCOUNTED_STRUCT(TBucketThrottleRequest)

struct TBucketThrottleRequest
    : public TRefCounted
{
    explicit TBucketThrottleRequest(i64 amount)
        : Pending(amount)
    { }

    i64 Pending;
    i64 Reserved = 0;
    TPromise<void> Promise = NewPromise<void>();
    std::atomic<bool> Cancelled = false;
    TCpuInstant StartTime = GetCpuInstant();
    TGuid RequestId = TGuid::Create();

    void Cancel(const TError& /*error*/)
    {
        Cancelled = true;
        Promise.TrySet(TError(NYT::EErrorCode::Canceled, "Cancelled"));
    }
};

DEFINE_REFCOUNTED_TYPE(TBucketThrottleRequest)

////////////////////////////////////////////////////////////////////////////////

using TAtomicValuePtr = std::shared_ptr<std::atomic<i64>>;

class TLeakyCounter
{
public:
    TLeakyCounter(
        int windowSize,
        NProfiling::TGauge quotaGauge,
        TAtomicValuePtr value = nullptr)
        : Value_(value
            ? std::move(value)
            : std::make_shared<std::atomic<i64>>(0))
        , Window_(windowSize)
        , QuotaGauge_(std::move(quotaGauge))
    { }

    i64 GetValue() const
    {
        return Value_->load();
    }

    void Acquire(i64 amount)
    {
        *Value_ -= amount;
    }

    void Release(i64 amount)
    {
        *Value_ += amount;
    }

    i64 Refill(i64 delta)
    {
        return Refill(delta, delta);
    }

    i64 Refill(i64 delta, i64 limit)
    {
        auto maxValue = std::accumulate(Window_.begin(), Window_.end(), i64(0)) - Window_[WindowPosition_];

        // CAS loop for `Value = std::min(Value, maxValue)`.
        auto currentValue = Value_->load();
        do {
            if (currentValue <= maxValue) {
                break;
            }
        } while (!Value_->compare_exchange_weak(currentValue, maxValue));

        Window_[WindowPosition_] = limit;
        WindowPosition_++;
        if (WindowPosition_ >= std::ssize(Window_)) {
            WindowPosition_ = 0;
        }

        auto newValue = (*Value_ += delta);
        QuotaGauge_.Update(newValue);

        return std::max<i64>(currentValue - maxValue, 0);
    }

private:
    TAtomicValuePtr Value_;

    std::vector<i64> Window_;
    int WindowPosition_ = 0;

    const NProfiling::TGauge QuotaGauge_;
};

////////////////////////////////////////////////////////////////////////////////

struct TSharedBucket final
{
    TSharedBucket(
        int windowSize,
        const NProfiling::TProfiler& profiler,
        TAtomicValuePtr limitValue)
        : Limit(
            windowSize,
            profiler.Gauge("/shared_quota"),
            std::move(limitValue))
    { }

    TLeakyCounter Limit;
};

using TSharedBucketPtr = TIntrusivePtr<TSharedBucket>;

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TBucketThrottler)

class TBucketThrottler
    : public IThroughputThrottler
{
public:
    TBucketThrottler(
        NLogging::TLogger logger,
        NProfiling::TProfiler profiler,
        const TSharedBucketPtr& sharedBucket,
        TFairThrottlerConfigPtr config)
        : Logger(std::move(logger))
        , SharedBucket_(sharedBucket)
        , Profiler_(std::move(profiler))
        , ValueCounter_(Profiler_.Counter("/value"))
        , ReleasedCounter_(Profiler_.Counter("/released"))
        , WaitTimer_(Profiler_.Timer("/wait_time"))
        , Quota_(config->BucketAccumulationTicks, Profiler_.Gauge("/quota"))
    {
        Profiler_.AddFuncGauge("/queue_size", MakeStrong(this), [this] {
            return GetQueueTotalAmount();
        });

        Profiler_.AddFuncGauge("/throttled", MakeStrong(this), [this] {
            return IsOverdraft();
        });
    }

    TFuture<void> Throttle(i64 amount) override
    {
        if (TryAcquire(amount)) {
            return OKFuture;
        }

        auto request = New<TBucketThrottleRequest>(amount);
        QueueSize_ += amount;

        request->Promise.OnCanceled(BIND(&TBucketThrottleRequest::Cancel, MakeWeak(request)));
        request->Promise.ToFuture().Subscribe(BIND(&TBucketThrottler::OnRequestComplete, MakeWeak(this), amount));

        YT_TLOG_DEBUG("Started waiting for throttler")
            .With("Amount", amount)
            .With("RequestId", request->RequestId);

        auto guard = Guard(Lock_);
        Queue_.push_back(request);
        return request->Promise.ToFuture();
    }

    bool TryAcquire(i64 amount) override
    {
        YT_VERIFY(amount >= 0);

        auto sharedBucket = SharedBucket_.Acquire();
        auto available = Quota_.GetValue();
        auto globalAvailable = IsLimited()
            ? 0
            : std::max<i64>(0, sharedBucket->Limit.GetValue());

        if (amount > available + globalAvailable) {
            return false;
        }

        auto globalConsumed = std::clamp<i64>(amount - available, 0, globalAvailable);
        Quota_.Acquire(amount - globalConsumed);
        sharedBucket->Limit.Acquire(globalConsumed);

        ValueCounter_.Increment(amount);
        Usage_ += amount;

        return true;
    }

    i64 TryAcquireAvailable(i64 amount) override
    {
        YT_VERIFY(amount >= 0);

        auto sharedBucket = SharedBucket_.Acquire();
        auto available = Quota_.GetValue();
        auto globalAvailable = IsLimited()
            ? 0
            : std::max<i64>(0, sharedBucket->Limit.GetValue());

        auto consumed = std::min(amount, available + globalAvailable);

        auto globalConsumed = std::clamp<i64>(consumed - available, 0, globalAvailable);
        Quota_.Acquire(consumed - globalConsumed);
        sharedBucket->Limit.Acquire(globalConsumed);

        ValueCounter_.Increment(consumed);
        Usage_ += consumed;

        return consumed;
    }

    void Acquire(i64 amount) override
    {
        YT_VERIFY(amount >= 0);

        auto sharedBucket = SharedBucket_.Acquire();
        auto available = Quota_.GetValue();
        // NB: Shared bucket limit can get below zero because resource acquisition is racy.
        auto globalAvailable = IsLimited()
            ? 0
            : std::max<i64>(0, sharedBucket->Limit.GetValue());

        auto globalConsumed = std::clamp<i64>(amount - available, 0, globalAvailable);
        Quota_.Acquire(amount - globalConsumed);
        sharedBucket->Limit.Acquire(globalConsumed);

        ValueCounter_.Increment(amount);
        Usage_ += amount;
    }

    void Release(i64 amount) override
    {
        YT_VERIFY(amount >= 0);

        if (amount == 0) {
            return;
        }

        Quota_.Release(amount);
        Usage_ -= amount;

        ReleasedCounter_.Increment(amount);
    }

    bool IsOverdraft() override
    {
        return GetQueueTotalAmount() > 0;
    }

    i64 GetQueueTotalAmount() const override
    {
        return Max<i64>(-Quota_.GetValue(), 0) + QueueSize_.load();
    }

    TDuration GetEstimatedOverdraftDuration() const override
    {
        auto queueTotalAmount = GetQueueTotalAmount();
        if (queueTotalAmount == 0) {
            return TDuration::Zero();
        }

        auto limit = EstimatedLimit_.load();
        auto distributionPeriod = DistributionPeriod_.load();
        if (limit == 0) {
            return distributionPeriod;
        }

        return queueTotalAmount / limit * distributionPeriod;
    }

    i64 GetAvailable() const override
    {
        auto sharedBucket = SharedBucket_.Acquire();
        auto available = Quota_.GetValue();
        auto globalAvailable = IsLimited() ? 0 : sharedBucket->Limit.GetValue();
        return available + globalAvailable;
    }

    struct TBucketState
    {
        i64 Usage; // Quota usage on current iteration.
        i64 Quota;
        i64 Overdraft; // Unpaid overdraft from previous iterations.
        i64 QueueSize; // Total size of all queued requests.
    };

    TBucketState Peek()
    {
        auto quota = Quota_.GetValue();

        return TBucketState{
            .Usage = Usage_.exchange(0),
            .Quota = quota,
            .Overdraft = Max<i64>(-quota, 0),
            .QueueSize = QueueSize_.load(),
        };
    }

    i64 SatisfyRequests(i64 quota)
    {
        std::vector<TBucketThrottleRequestPtr> readyList;

        {
            auto guard = Guard(Lock_);
            while (!Queue_.empty()) {
                auto request = Queue_.front();
                if (request->Cancelled.load()) {
                    quota += request->Reserved;
                    Queue_.pop_front();
                    continue;
                }

                if (request->Pending <= quota) {
                    quota -= request->Pending;
                    Queue_.pop_front();
                    readyList.push_back(std::move(request));
                } else {
                    request->Pending -= quota;
                    request->Reserved += quota;
                    quota = 0;
                    break;
                }
            }
        }

        auto now = GetCpuInstant();
        for (const auto& request : readyList) {
            auto waitTime = CpuDurationToDuration(now - request->StartTime);

            WaitTimer_.Record(waitTime);
            ValueCounter_.Increment(request->Pending + request->Reserved);
            Usage_ += request->Pending + request->Reserved;

            request->Promise.TrySet();
        }

        return quota;
    }

    i64 Refill(i64 quota, i64 guaranteedQuota)
    {
        // This value is used to compute estimated overdraft duration.
        // The limit is exceeded with |guaranteedQuota| because in case of an iteration with low demand
        // the bucket gets low quota however it is eligible for greater quota that is at least |guaranteedQuota|.
        EstimatedLimit_ = std::max(quota, guaranteedQuota);

        if (Quota_.GetValue() < 0) {
            auto remainingQuota = Quota_.Refill(quota);
            return SatisfyRequests(remainingQuota);
        } else {
            auto remainingQuota = SatisfyRequests(quota);
            return Quota_.Refill(remainingQuota, quota);
        }
    }

    void Update(
        const TFairThrottlerConfigPtr& config,
        const TFairThrottlerBucketConfigPtr& bucketConfig)
    {
        Limited_ = bucketConfig->Limit || bucketConfig->RelativeLimit;
        DistributionPeriod_.store(config->DistributionPeriod);

        if (const auto& limit = bucketConfig->GetLimit(config->TotalLimit)) {
            if (!Limit_) {
                Limit_ = Profiler_.Gauge("/limit");
            }
            Limit_->Update(limit.value());
        } else {
            Limit_ = std::nullopt;
        }

        if (const auto& guarantee = bucketConfig->GetGuarantee(config->TotalLimit)) {
            if (!Guarantee_) {
                Guarantee_ = Profiler_.Gauge("/guarantee");
            }
            Guarantee_->Update(guarantee.value());
        } else {
            Guarantee_ = std::nullopt;
        }
    }

    void SetSharedBucket(const TSharedBucketPtr& sharedBucket)
    {
        SharedBucket_.Store(sharedBucket);
    }

    bool IsLimited() const
    {
        return Limited_.load();
    }

private:
    const NLogging::TLogger Logger;
    TAtomicIntrusivePtr<TSharedBucket> SharedBucket_;
    const NProfiling::TProfiler Profiler_;
    const NProfiling::TCounter ValueCounter_;
    const NProfiling::TCounter ReleasedCounter_;
    const NProfiling::TEventTimer WaitTimer_;

    std::optional<NProfiling::TGauge> Limit_;
    std::optional<NProfiling::TGauge> Guarantee_;

    TLeakyCounter Quota_;
    std::atomic<i64> EstimatedLimit_ = 0;
    std::atomic<i64> QueueSize_ = 0;
    std::atomic<i64> Usage_ = 0;

    std::atomic<bool> Limited_ = false;

    std::atomic<TDuration> DistributionPeriod_{};

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    std::deque<TBucketThrottleRequestPtr> Queue_;

    void OnRequestComplete(i64 amount, const TError& /*error*/)
    {
        QueueSize_ -= amount;
    }
};

DEFINE_REFCOUNTED_TYPE(TBucketThrottler)

////////////////////////////////////////////////////////////////////////////////

class TFairThrottler
    : public IFairThrottler
{
public:
    TFairThrottler(
        TFairThrottlerConfigPtr config,
        NLogging::TLogger logger,
        NProfiling::TProfiler profiler,
        IInvokerPtr updateInvoker)
        : Logger(std::move(logger))
        , Profiler_(std::move(profiler))
        , UpdateInvoker_(std::move(updateInvoker))
        , Config_(std::move(config))
        , Ipc_(Config_->IpcPath
            ? CreateFairThrottlerFileIpc(*Config_->IpcPath, Logger)
            : nullptr)
        , SharedBucket_(New<TSharedBucket>(
            Config_->GlobalAccumulationTicks,
            Profiler_,
            GetSharedBucketValue(Ipc_)))
    {
        IsLeader_ = !Ipc_;
        Profiler_.AddFuncGauge("/leader", MakeStrong(this), [this] {
            return IsLeader_.load();
        });

        Profiler_.AddFuncGauge("/total_limit", MakeStrong(this), [this] {
            auto guard = Guard(Lock_);
            return Config_->TotalLimit;
        });

        ScheduleLimitUpdate(TInstant::Now());
    }

    IThroughputThrottlerPtr CreateBucketThrottler(
        const std::string& name,
        TFairThrottlerBucketConfigPtr config) final
    {
        auto guard = Guard(Lock_);
        return CreateBucketThrottler(name, std::move(config), Config_, Ipc_, SharedBucket_);
    }

    void Reconfigure(
        TFairThrottlerConfigPtr config,
        const THashMap<std::string, TFairThrottlerBucketConfigPtr>& buckets) final
    {
        auto guard = Guard(Lock_);
        bool ipcChanged = Config_->IpcPath != config->IpcPath;
        auto ipc = Ipc_;
        auto sharedBucket = SharedBucket_;
        if (ipcChanged) {
            ipc = config->IpcPath
                ? CreateFairThrottlerFileIpc(*config->IpcPath, Logger)
                : nullptr;
            sharedBucket = New<TSharedBucket>(
                config->GlobalAccumulationTicks,
                Profiler_,
                GetSharedBucketValue(ipc));
        }

        auto bucketConfigs = buckets;
        for (const auto& [name, bucket] : Buckets_) {
            bucketConfigs.emplace(name, bucket.Config);
        }
        for (const auto& [name, bucketConfig] : bucketConfigs) {
            CreateBucketThrottler(name, bucketConfig, config, ipc, sharedBucket);
        }

        Ipc_ = std::move(ipc);
        SharedBucket_ = std::move(sharedBucket);
        if (ipcChanged) {
            IsLeader_ = !Ipc_;
            YT_TLOG_INFO("Fair throttler IPC reconfigured")
                .With("IpcPath", config->IpcPath);
        }
        Config_ = std::move(config);
    }

private:
    const NLogging::TLogger Logger;
    const NProfiling::TProfiler Profiler_;
    const IInvokerPtr UpdateInvoker_;

    std::atomic<bool> IsLeader_ = false;

    struct TBucket
    {
        TFairThrottlerBucketConfigPtr Config;
        TBucketThrottlerPtr Throttler;
        IFairThrottlerIpcBucketPtr IpcBucket;
    };

    // Protects configuration, buckets, IPC state and limit updates.
    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    TFairThrottlerConfigPtr Config_;
    THashMap<std::string, TBucket> Buckets_;

    IFairThrottlerIpcPtr Ipc_;
    TSharedBucketPtr SharedBucket_;

    IThroughputThrottlerPtr CreateBucketThrottler(
        const std::string& name,
        TFairThrottlerBucketConfigPtr bucketConfig,
        const TFairThrottlerConfigPtr& config,
        const IFairThrottlerIpcPtr& ipc,
        const TSharedBucketPtr& sharedBucket)
    {
        if (!bucketConfig) {
            bucketConfig = New<TFairThrottlerBucketConfig>();
        }

        TBucket bucket;
        auto it = Buckets_.find(name);
        if (it != Buckets_.end()) {
            bucket = it->second;
        } else {
            bucket.Throttler = New<TBucketThrottler>(
                Logger().WithTag("Bucket", name),
                Profiler_.WithTag("bucket", name),
                sharedBucket,
                config);
        }
        if (it == Buckets_.end() || sharedBucket != SharedBucket_) {
            bucket.IpcBucket = ipc ? ipc->CreateBucket() : nullptr;
            bucket.Throttler->SetSharedBucket(sharedBucket);
        }
        bucket.Config = std::move(bucketConfig);
        bucket.Throttler->Update(config, bucket.Config);
        auto throttler = bucket.Throttler;
        Buckets_[name] = std::move(bucket);
        return throttler;
    }

    TAtomicValuePtr GetSharedBucketValue(const IFairThrottlerIpcPtr& ipc)
    {
        return ipc
            ? TAtomicValuePtr(
                &ipc->GetState()->Value,
                [ipc] (auto /*ptr*/) { })
            : nullptr;
    }

    void DoUpdateLeader()
    {
        const auto periodSeconds = Config_->DistributionPeriod.SecondsFloat();

        std::vector<double> weights;
        weights.reserve(Buckets_.size());

        std::vector<std::optional<i64>> limits;
        limits.reserve(Buckets_.size());

        std::vector<i64> demands;
        demands.reserve(Buckets_.size());

        std::vector<TBucketThrottler::TBucketState> states;
        states.reserve(Buckets_.size());

        THashMap<std::string, i64> bucketDemands;
        for (const auto& [name, bucket] : Buckets_) {
            auto state = bucket.Throttler->Peek();

            weights.push_back(bucket.Config->Weight);

            if (auto limit = bucket.Config->GetLimit(Config_->TotalLimit)) {
                limits.push_back(*limit * periodSeconds);
            } else {
                limits.emplace_back();
            }

            auto demand = state.Usage + state.Overdraft + state.QueueSize;
            if (auto guarantee = bucket.Config->GetGuarantee(Config_->TotalLimit)) {
                demand = std::max(demand, i64(*guarantee * periodSeconds));
            }

            demands.push_back(demand);

            bucketDemands[name] = demands.back();
            states.push_back(state);
        }

        std::vector<IFairThrottlerIpcBucketPtr> remoteBuckets;
        if (Ipc_) {
            remoteBuckets = Ipc_->ListBuckets();

            for (const auto& remote : remoteBuckets) {
                auto* state = remote->GetState();

                weights.push_back(state->Weight.load());

                if (auto limit = state->Limit.load(); limit != -1) {
                    limits.push_back(limit * periodSeconds);
                } else {
                    limits.emplace_back();
                }

                demands.push_back(state->Demand.load());
            }
        }

        auto tickLimit = i64(Config_->TotalLimit * periodSeconds);
        auto tickIncome = ComputeFairDistribution(tickLimit, weights, demands, limits);
        auto infiniteDemands = std::vector<i64>(weights.size(), tickLimit);
        auto guaranteedQuotas = ComputeFairDistribution(tickLimit, weights, infiniteDemands, limits);

        // Distribute remaining quota according to weights and limits.
        auto freeQuota = tickLimit - std::accumulate(tickIncome.begin(), tickIncome.end(), i64(0));
        for (int i = 0; i < std::ssize(tickIncome); i++) {
            demands[i] = freeQuota;

            if (limits[i]) {
                (*limits[i]) -= tickIncome[i];
            }
        }
        auto freeIncome = ComputeFairDistribution(freeQuota, weights, demands, limits);

        THashMap<std::string, i64> bucketUsage;
        THashMap<std::string, i64> bucketIncome;
        THashMap<std::string, i64> bucketQuota;

        i64 leakedQuota = 0;
        int i = 0;
        // TODO(akozhikhov): Shall we be concerned with the elements order on the second pass over buckets hash table?
        for (const auto& [name, bucket] : Buckets_) {
            const auto& state = states[i];
            auto newLimit = tickIncome[i] + freeIncome[i];

            bucketUsage[name] = state.Usage;
            bucketQuota[name] = state.Quota;
            bucketIncome[name] = newLimit;

            leakedQuota += bucket.Throttler->Refill(newLimit, guaranteedQuotas[i]);

            ++i;
        }

        for (const auto& remote : remoteBuckets) {
            auto* state = remote->GetState();
            state->InFlow += tickIncome[i] + freeIncome[i];
            state->GuaranteedQuota = guaranteedQuotas[i];

            leakedQuota += state->OutFlow.exchange(0);

            ++i;
        }

        if (Buckets_.empty() && remoteBuckets.empty()) {
            leakedQuota = tickLimit;
        }

        i64 droppedQuota = SharedBucket_->Limit.Refill(leakedQuota);

        RefillFromSharedBucket();

        YT_TLOG_DEBUG("Fair throttler tick")
            .With("SharedBucket", SharedBucket_->Limit.GetValue())
            .With("TickLimit", tickLimit)
            .With("FreeQuota", freeQuota)
            .With("DroppedQuota", droppedQuota);

        YT_TLOG_DEBUG("Fair throttler tick details")
            .With("BucketIncome", bucketIncome)
            .With("BucketUsage", bucketUsage)
            .With("BucketDemands", bucketDemands)
            .With("BucketQuota", bucketQuota);
    }

    void DoUpdateFollower()
    {
        const auto periodSeconds = Config_->DistributionPeriod.SecondsFloat();

        THashMap<std::string, i64> bucketIncome;
        THashMap<std::string, i64> bucketUsage;
        THashMap<std::string, i64> bucketDemands;
        THashMap<std::string, i64> bucketQuota;

        i64 inFlow = 0;
        i64 outFlow = 0;

        for (const auto& [name, bucket] : Buckets_) {
            auto* ipcState = bucket.IpcBucket->GetState();
            ipcState->Weight = bucket.Config->Weight;
            ipcState->Limit = bucket.Config->GetLimit(Config_->TotalLimit).value_or(-1);

            auto bucketState = bucket.Throttler->Peek();
            auto demand = bucketState.Usage + bucketState.Overdraft + bucketState.QueueSize;
            if (auto guarantee = bucket.Config->GetGuarantee(Config_->TotalLimit)) {
                demand = std::max(demand, i64(*guarantee * periodSeconds));
            }

            ipcState->Demand = demand;
            bucketDemands[name] = demand;

            auto in = ipcState->InFlow.exchange(0);
            auto out = bucket.Throttler->Refill(in, ipcState->GuaranteedQuota);
            ipcState->OutFlow += out;

            bucketIncome[name] = in;
            bucketUsage[name] = bucketState.Usage;
            bucketQuota[name] = bucketState.Quota;

            inFlow += in;
            outFlow += out;
        }

        RefillFromSharedBucket();

        YT_TLOG_DEBUG("Fair throttler tick")
            .With("SharedBucket", SharedBucket_->Limit.GetValue())
            .With("InFlow", inFlow)
            .With("OutFlow", outFlow);

        YT_TLOG_DEBUG("Fair throttler tick details")
            .With("BucketIncome", bucketIncome)
            .With("BucketUsage", bucketUsage)
            .With("BucketDemands", bucketDemands)
            .With("BucketQuota", bucketQuota);
    }

    void RefillFromSharedBucket()
    {
        std::vector<TBucketThrottlerPtr> throttlers;
        for (const auto& [name, bucket] : Buckets_) {
            throttlers.push_back(bucket.Throttler);
        }
        Shuffle(throttlers.begin(), throttlers.end());

        for (const auto& throttler : throttlers) {
            auto limit = SharedBucket_->Limit.GetValue();
            if (limit <= 0) {
                break;
            }

            if (throttler->IsLimited()) {
                continue;
            }

            SharedBucket_->Limit.Acquire(limit - throttler->SatisfyRequests(limit));
        }
    }

    void UpdateLimits(TInstant at)
    {
        try {
            DoUpdateLimits(at);
        } catch (const std::exception& ex) {
            // A failed update can leave the leader holding the lock without ever distributing quota again.
            YT_TLOG_FATAL("Failed to update fair throttler limits")
                .With("Exception", ex.what());
        }
    }

    void DoUpdateLimits(TInstant at)
    {
        auto guard = Guard(Lock_);

        if (!IsLeader_ && Ipc_->TryLock()) {
            IsLeader_ = true;

            YT_TLOG_DEBUG("Throttler is leader");
        }

        if (IsLeader_) {
            DoUpdateLeader();
        } else {
            DoUpdateFollower();
        }

        ScheduleLimitUpdate(at + Config_->DistributionPeriod);
    }

    void ScheduleLimitUpdate(TInstant at)
    {
        TDelayedExecutor::Submit(
            BIND(&TFairThrottler::UpdateLimits, MakeWeak(this), at),
            at,
            UpdateInvoker_);
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

IFairThrottlerPtr CreateFairThrottler(
    TFairThrottlerConfigPtr config,
    NLogging::TLogger logger,
    NProfiling::TProfiler profiler,
    IInvokerPtr updateInvoker)
{
    return New<TFairThrottler>(
        std::move(config),
        std::move(logger),
        std::move(profiler),
        std::move(updateInvoker));
}

////////////////////////////////////////////////////////////////////////////////

std::vector<i64> IFairThrottler::ComputeFairDistribution(
    i64 totalLimit,
    const std::vector<double>& weights,
    const std::vector<i64>& demands,
    const std::vector<std::optional<i64>>& limits)
{
    YT_VERIFY(weights.size() == demands.size() && weights.size() == limits.size());

    const auto& Logger = ConcurrencyLogger;

    if (weights.empty()) {
        return {};
    }

    std::vector<std::pair<double, int>> queue;
    for (int i = 0; i < std::ssize(weights); ++i) {
        queue.emplace_back(Min(demands[i], limits[i].value_or(Max<i64>())) / weights[i], i);
    }
    std::sort(queue.begin(), queue.end());

    std::vector<i64> totalLimits;
    totalLimits.resize(weights.size());

    double remainingWeight = std::accumulate(weights.begin(), weights.end(), 0.0);
    i64 remainingCapacity = totalLimit;

    int i = 0;
    for ( ; i < std::ssize(weights); ++i) {
        auto [targetShare, targetIndex] = queue[i];

        YT_TLOG_TRACE("Examining bucket")
            .With("Index", targetIndex)
            .With("TargetShare", targetShare)
            .With("RemainingWeight", remainingWeight)
            .With("RemainingCapacity", remainingCapacity);

        if (targetShare * remainingWeight >= static_cast<double>(remainingCapacity)) {
            break;
        }

        totalLimits[targetIndex] = Min(demands[targetIndex], limits[targetIndex].value_or(Max<i64>()));
        remainingCapacity -= totalLimits[targetIndex];
        remainingWeight -= weights[targetIndex];

        YT_TLOG_TRACE("Satisfied demand")
            .With("Index", targetIndex)
            .With("Capacity", totalLimits[targetIndex]);
    }

    auto finalShare = Max<double>(remainingCapacity, 0l) / Max(remainingWeight, 0.01);
    for (int j = i; j < std::ssize(weights); j++) {
        auto bucketIndex = queue[j].second;
        totalLimits[bucketIndex] = weights[bucketIndex] * finalShare;

        YT_TLOG_TRACE("Distributed remains")
            .With("Index", bucketIndex)
            .With("Capacity", totalLimits[bucketIndex]);
    }

    return totalLimits;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NConcurrency
