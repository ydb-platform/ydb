#pragma once

#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/scheme/scheme_tablecell.h>

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io_factory.h>

#include <util/generic/ptr.h>

namespace NKikimrTxDataShard {
class TEvRead;
class TEvReadAck;
class TKqpReadRangesSourceSettings;
}

namespace NKikimr {
namespace NKqp {

std::pair<NYql::NDq::IDqComputeActorAsyncInput*, IActor*> CreateKqpReadActor(const NKikimrTxDataShard::TKqpReadRangesSourceSettings* settings,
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
    TIntrusivePtr<TKqpCounters> counters,
    // Pre-parsed point lookups handed over in-process, in place of the settings'
    // serialized KeyPoints (which each cost a copy plus a cell re-parse to load).
    // Mutually exclusive with ranges/points in the settings proto.
    TVector<TSerializedCellVec> keyPoints = {},
    // Use cluster ranges to select partitions, then read each selected shard in full.
    bool expandToFullShards = false);
void RegisterKqpReadActor(NYql::NDq::TDqAsyncIoFactory&, TIntrusivePtr<TKqpCounters>);
void InterceptReadActorPipeCache(NActors::TActorId);

} // namespace NKqp
} // namespace NKikimr
