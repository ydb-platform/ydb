#pragma once

#include "impl.h"
#include "summary.h"

#include <library/cpp/yt/cpu_clock/public.h>

#include <library/cpp/yt/system/spin_lock.h>

namespace NYT::NProfiling {

////////////////////////////////////////////////////////////////////////////////

constexpr int PerCpuShardCount = 64;

////////////////////////////////////////////////////////////////////////////////

// The sharded counters and gauge below use an approximate shard selector and update the selected
// shard with a plain atomic. They are the default hot implementation and the fallback everywhere
// the rseq fast path is not enabled; the rseq-backed counterparts live in yt/yt/library/profiling/rseq
// and are selected at construction time (see registry.cpp).

class TPerCpuCounter
    : public ICounter
{
public:
    void Increment(i64 delta) override;

    i64 GetValue() override;

private:
    struct alignas(CacheLineSize) TShard
    {
        std::atomic<i64> Value = 0;
    };

    std::array<TShard, PerCpuShardCount> Shards_;
};

static_assert(sizeof(TPerCpuCounter) == 64 + PerCpuShardCount * 64);

////////////////////////////////////////////////////////////////////////////////

class TPerCpuTimeCounter
    : public ITimeCounter
{
public:
    void Add(TDuration delta) override;

    TDuration GetValue() override;

private:
    struct alignas(CacheLineSize) TShard
    {
        std::atomic<TDuration::TValue> Value = 0;
    };

    std::array<TShard, PerCpuShardCount> Shards_;
};

static_assert(sizeof(TPerCpuTimeCounter) == 64 + PerCpuShardCount * 64);

////////////////////////////////////////////////////////////////////////////////

class TPerCpuGauge
    : public IGauge
{
public:
    void Update(double value) override;

    double GetValue() override;

private:
    struct TWrite
    {
        double Value;
        TCpuInstant Timestamp;

        __int128 Pack();
        static TWrite Unpack(__int128 i);
    };

    struct alignas(CacheLineSize) TShard
    {
#ifdef __clang__
        std::atomic<__int128> Value = 0;
#else
        TSpinLock Lock;
        TWrite Value;
#endif
    };

#ifdef __clang__
    static_assert(std::atomic<TWrite>::is_always_lock_free);
#endif

    std::array<TShard, PerCpuShardCount> Shards_;
};

// One cache line larger than the counters: IGauge inherits TRefCounted virtually.
static_assert(sizeof(TPerCpuGauge) == 2 * 64 + PerCpuShardCount * 64);

////////////////////////////////////////////////////////////////////////////////

template <class T>
class TPerCpuSummary
    : public ISummaryBase<T>
{
public:
    void Record(T value) override;
    void RecordBatch(i64 count, T sum, T min, T max, T last) override;

    TSummarySnapshot<T> GetSummary() override;
    TSummarySnapshot<T> GetSummaryAndReset() override;

private:
    struct alignas(CacheLineSize) TShard
    {
        YT_DECLARE_SPIN_LOCK(TSpinLock, Lock);
        TSummarySnapshot<T> Value;
        // Lock-free fast path for the collect sweep: skip the lock for shards with no samples.
        std::atomic<bool> Empty = true;
    };

    std::array<TShard, PerCpuShardCount> Shards_;
};

DEFINE_REFCOUNTED_TYPE(TPerCpuSummary<double>)
DEFINE_REFCOUNTED_TYPE(TPerCpuSummary<TDuration>)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NProfiling
