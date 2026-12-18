#pragma once

#include <ydb/core/kqp/runtime/scheduler/fwd.h>

#include <util/generic/noncopyable.h>

#include <optional>

namespace NKikimr::NKqp::NScheduler {
class TComputeScheduler;
class TSchedulableBase;
}   // namespace NKikimr::NKqp::NScheduler

namespace NKikimr::NOlap {

// One scheduler permit admits one compaction. Keep the permit across I/O so that
// an admitted task can always finish, but account only CPU used on the workers.
class TCompactionCpu final: TNonCopyable {
public:
    const NKqp::NScheduler::NHdrf::TFullPoolId Pool;

    TCompactionCpu(TString database, TString pool, ui64 queryId);
    ~TCompactionCpu();
    std::optional<TDuration> TryAcquire();

    void AddCpuTime(ui64 microseconds) {
        CpuTimeUs.fetch_add(microseconds, std::memory_order_relaxed);
    }

private:
    const ui64 QueryId;
    std::shared_ptr<NKqp::NScheduler::TComputeScheduler> Scheduler;
    NKqp::NScheduler::NHdrf::NDynamic::TQueryPtr Query;
    std::unique_ptr<NKqp::NScheduler::TSchedulableBase> Work;
    std::atomic<ui64> CpuTimeUs = 0;
};

}   // namespace NKikimr::NOlap
