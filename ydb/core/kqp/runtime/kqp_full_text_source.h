
#pragma once

#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/protos/kqp.pb.h>

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io_factory.h>

#include <util/generic/ptr.h>

namespace NKikimrTxDataShard {
class TEvRead;
class TEvReadAck;
class TKqpReadRangesSourceSettings;
}

namespace NKikimr::NKqp {

// Byte quota for full-text TEvReads when the full-text source runs with LIMIT. Exposed for tests.
extern ui32 gFulltextPostingReadMaxBytesWithLimit;

// Maximum candidates verified before resuming the full posting intersection.
inline constexpr size_t FulltextProbeCandidateBudget = 1024;

std::pair<NYql::NDq::IDqComputeActorAsyncInput*, IActor*> CreateKqpFullTextSearchSource(NKikimrKqp::TKqpFullTextSourceSettings&& settings,
    TIntrusivePtr<NActors::TProtoArenaHolder> arena, // Arena for settings
    const NActors::TActorId& computeActorId,
    ui64 inputIndex,
    NYql::NDq::TCollectStatsLevel statsLevel,
    NYql::NDq::TTxId txId,
    ui64 taskId,
    const NKikimr::NMiniKQL::TTypeEnvironment& typeEnv,
    const NKikimr::NMiniKQL::THolderFactory& holderFactory,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
    const NWilson::TTraceId& traceId,
    TIntrusivePtr<TKqpCounters> counters);

void RegisterKqpFullTextSource(NYql::NDq::TDqAsyncIoFactory&, TIntrusivePtr<TKqpCounters>);

} // namespace NKikimr::NKqp
