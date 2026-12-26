#include "read_context.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/common/stats/cs_scan_stats.h>
#include <ydb/core/resource_pools/resource_pool_settings.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/constructor/resolver.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>

#include <utility>

namespace NKikimr::NOlap::NReader {

IDataReader::IDataReader(const std::shared_ptr<TReadContext>& context)
    : Context(context)
{
}

TReadContext::TReadContext(const std::shared_ptr<IStoragesManager>& storagesManager,
    const std::shared_ptr<NDataAccessorControl::IDataAccessorsManager>& dataAccessorsManager,
    const std::shared_ptr<NColumnFetching::TColumnDataManager>& columnDataManager, const NColumnShard::TConcreteScanCounters& counters,
    const TReadMetadataBase::TConstPtr& readMetadata, const TActorId& scanActorId, const TActorId& resourceSubscribeActorId,
    const TComputeShardingPolicy& computeShardingPolicy, const ui64 scanId, const NConveyorComposite::TCPULimitsConfig& cpuLimits,
    const std::shared_ptr<NLWTrace::TOrbit>& scanOrbit, const ui64 txId,
    const std::optional<NKqp::NScheduler::NHdrf::TFullPoolId>& schedulerPool)
    : StoragesManager(storagesManager)
    , DataAccessorsManager(dataAccessorsManager)
    , ColumnDataManager(columnDataManager)
    , Counters(counters)
    , ReadMetadata(readMetadata)
    , ResourcesTaskContext("CS::SCAN_READ", counters.ResourcesSubscriberCounters)
    , ScanId(scanId)
    , ScanActorId(scanActorId)
    , ResourceSubscribeActorId(resourceSubscribeActorId)
    , ComputeShardingPolicy(computeShardingPolicy)
    , ConveyorProcessGuard(NConveyorComposite::TScanServiceOperator::StartProcess(ScanId,
          cpuLimits.GetCPUGroupNameDef(NResourcePool::DEFAULT_POOL_ID), cpuLimits, txId, schedulerPool,
          [&]() {
              // ANALYZE / UseBatchPool already put the scan actor on Batch; keep that conveyor.
              if (HasAppData() && scanActorId.PoolID() != AppDataVerified().UserPoolId) {
                  return true;
              }
              return HasAppData() && AppDataVerified().ColumnShardConfig.HasScanDefaultPool() &&
                     AppDataVerified().ColumnShardConfig.GetScanDefaultPool() == "Batch";
          }()))
    , ScanOrbit(scanOrbit)
{
    Y_ABORT_UNLESS(ReadMetadata);
    if (ReadMetadata->HasResultSchema()) {
        Resolver = std::make_shared<NCommon::TIndexColumnResolver>(ReadMetadata->GetResultSchema()->GetIndexInfo());
    }
}

void TReadContext::AddPendingStats(NColumnShard::TScanStats&& stats) {
    if (PendingStats) {
        NKqp::MergeScanStats(*PendingStats, stats);
    } else {
        PendingStats.emplace(std::move(stats));
    }
}

std::optional<NColumnShard::TScanStats> TReadContext::ExtractPendingStats() {
    return std::exchange(PendingStats, std::nullopt);
}

}   // namespace NKikimr::NOlap::NReader
