#include "kqp_compute_actor_factory.h"
#include "kqp_compute_actor.h"
#include "kqp_anonymous_compute_actor.h"
#include "kqp_queued_compute_actor.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/kqp/common/kqp_resolve.h>
#include <ydb/core/kqp/node_service/kqp_node_state.h>
#include <ydb/core/kqp/node_service/kqp_query_control_plane.h>
#include <ydb/core/kqp/rm_service/kqp_resource_estimation.h>
#include <ydb/core/kqp/tracing/kqp_task_rendering.h>

#include <atomic>
#include <mutex>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE

namespace NKikimr::NKqp::NComputeActor {

class TKqpCaFactory : public IKqpNodeComputeActorFactory {
    std::shared_ptr<NRm::IKqpResourceManager> ResourceManager_;
    NYql::NDq::IDqAsyncIoFactory::TPtr AsyncIoFactory;
    const std::optional<TKqpFederatedQuerySetup> FederatedQuerySetup;
    std::shared_ptr<NYql::NDq::IDqChannelService> ChannelService;

    std::atomic<bool> VerboseMemoryLimitException = false;

    // shard scanning policy
    std::atomic<ui32> AggregationGroupByLimit = 256;
    std::atomic<ui32> AggregationNoGroupLimit = 1024;
    std::atomic<ui32> ScanLimit = 3;
    std::atomic<bool> IsParallelScanningAvailable = false;
    std::atomic<ui32> ShardSplitFactor = 5;
    std::atomic<ui32> CriticalTotalRetriesCount = 20;
    std::atomic<ui32> ReaskShardRetriesCount = 5;

    std::atomic<ui64> MinChannelBufferSize = 0;
    std::atomic<ui64> MinMemAllocSize = 1_MB;
    std::atomic<ui64> MinMemFreeSize = 32_MB;
    std::atomic<ui64> ChannelChunkSizeLimit = 48_MB;
    std::atomic<bool> EnableOperatorMemoryQuota = false;

    // pure compute tasks run their TaskRunner->Run() in the anonymous compute actors of the node
    std::atomic<bool> EnableAnonymousComputeActors = false;
    std::atomic<ui32> AnonymousComputeActorsCount = 0;
    std::atomic<ui64> AnonymousComputeActorActivationBudgetUs = 2000;
    std::mutex AnonymousComputeQueueMutex;
    NComputeActor::TKqpComputeTaskQueuePtr AnonymousComputeQueue;

    // The workers are started on the first queued task: the factory is created before the actor system runs.
    // The count and the budget are taken at start, later config changes only switch the queue on and off.
    NComputeActor::TKqpComputeTaskQueuePtr GetAnonymousComputeQueue() {
        std::lock_guard lock(AnonymousComputeQueueMutex);
        if (!AnonymousComputeQueue) {
            auto* actorSystem = TlsActivationContext->ActorSystem();
            const ui32 poolId = AppData()->UserPoolId;
            ui32 count = AnonymousComputeActorsCount.load();
            if (!count) {
                count = actorSystem->GetPoolThreadsCount(poolId).value_or(1);
            }
            count = std::max<ui32>(count, 1);
            auto counters = GetServiceCounters(AppData()->Counters, "kqp");
            AnonymousComputeQueue = NComputeActor::StartKqpAnonymousComputeActors(actorSystem, poolId, count,
                TDuration::MicroSeconds(std::max<ui64>(AnonymousComputeActorActivationBudgetUs.load(), 1)), counters);
            YDB_LOG_INFO("Started anonymous compute actors",
                {"count", count},
                {"pool", poolId});
        }
        return AnonymousComputeQueue;
    }

public:
    TKqpCaFactory(const NKikimrConfig::TTableServiceConfig::TResourceManager& config,
        std::shared_ptr<NRm::IKqpResourceManager> resourceManager,
        NYql::NDq::IDqAsyncIoFactory::TPtr asyncIoFactory,
        const std::optional<TKqpFederatedQuerySetup> federatedQuerySetup,
        std::shared_ptr<NYql::NDq::IDqChannelService> channelService)
        : ResourceManager_(resourceManager)
        , AsyncIoFactory(asyncIoFactory)
        , FederatedQuerySetup(federatedQuerySetup)
        , ChannelService(channelService)
    {
        ApplyConfig(config);
    }

    void ApplyConfig(const NKikimrConfig::TTableServiceConfig::TResourceManager& config) override
    {
        const auto& policy = config.GetShardsScanningPolicy();
        AggregationGroupByLimit.store(policy.GetAggregationGroupByLimit());
        AggregationNoGroupLimit.store(policy.GetAggregationNoGroupLimit());
        ScanLimit.store(policy.GetScanLimit());
        IsParallelScanningAvailable.store(policy.GetParallelScanningAvailable());
        ShardSplitFactor.store(policy.GetShardSplitFactor());
        CriticalTotalRetriesCount.store(policy.GetCriticalTotalRetriesCount());
        ReaskShardRetriesCount.store(policy.GetReaskShardRetriesCount());

        VerboseMemoryLimitException.store(config.GetVerboseMemoryLimitException());

        MkqlLightProgramMemoryLimit.store(config.GetMkqlLightProgramMemoryLimit());
        MkqlHeavyProgramMemoryLimit.store(config.GetMkqlHeavyProgramMemoryLimit());
        TaskMemory.store(config.GetExecutionUnitMemory());
        ElasticMemoryPercent.store(config.GetSpillingPercent());
        MinChannelBufferSize.store(config.GetMinChannelBufferSize());
        ChannelChunkSizeLimit.store(config.GetChannelChunkSizeLimit());
        MinMemAllocSize.store(config.GetMinMemAllocSize());
        MinMemFreeSize.store(config.GetMinMemFreeSize());
        EnableOperatorMemoryQuota.store(config.GetEnableOperatorMemoryQuota());
        EnableAnonymousComputeActors.store(config.GetEnableAnonymousComputeActors());
        AnonymousComputeActorsCount.store(config.GetAnonymousComputeActorsCount());
        AnonymousComputeActorActivationBudgetUs.store(config.GetAnonymousComputeActorActivationBudgetUs());
    }

    bool GetVerboseMemoryLimitException() override {
        return VerboseMemoryLimitException.load();
    }

    TShardsScanningPolicy GetShardsScanningPolicy() override {
        return TShardsScanningPolicy(AggregationGroupByLimit.load(), AggregationNoGroupLimit.load(), ScanLimit.load(),
            IsParallelScanningAvailable.load(), ShardSplitFactor.load(), CriticalTotalRetriesCount.load(), ReaskShardRetriesCount.load());
    }

    TActorId CreateKqpComputeActor(TCreateArgs&& args) override {
        args.TraceId = GetTaskTraceParent(*args.Task, args.TraceId);
        NYql::NDq::TComputeMemoryLimits memoryLimits;
        memoryLimits.ChannelBufferSize = 0;
        memoryLimits.MkqlLightProgramMemoryLimit = MkqlLightProgramMemoryLimit.load();
        memoryLimits.MkqlHeavyProgramMemoryLimit = MkqlHeavyProgramMemoryLimit.load();
        memoryLimits.MinMemAllocSize = MinMemAllocSize.load();
        memoryLimits.MinMemFreeSize = MinMemFreeSize.load();
        memoryLimits.EnableOperatorMemoryQuota = EnableOperatorMemoryQuota.load();
        memoryLimits.ArrayBufferMinFillPercentage = args.Task->GetArrayBufferMinFillPercentage();
        if (args.Task->HasBufferPageAllocSize()) {
            memoryLimits.BufferPageAllocSize = args.Task->GetBufferPageAllocSize();
        }

        auto estimation = ResourceManager_->EstimateTaskResources(*args.Task, args.NumberOfTasks);

        NScheduler::TSchedulableOptions schedulableOptions {
            .Query = args.Query,
            .IsSchedulable = args.Query && !args.TxInfo->PoolId.empty() && args.TxInfo->PoolId != NResourcePool::DEFAULT_POOL_ID,
        };

        {
            ui32 inputChannelsCount = 0;
            for (auto&& i : args.Task->GetInputs()) {
                inputChannelsCount += i.ChannelsSize();
            }

            memoryLimits.ChannelBufferSize = std::max<ui32>(estimation.ChannelBufferMemoryLimit / std::max<ui32>(1, inputChannelsCount), MinChannelBufferSize.load());
            memoryLimits.OutputChunkMaxSize = args.OutputChunkMaxSize;
            memoryLimits.ChunkSizeLimit = ChannelChunkSizeLimit.load();
            YDB_LOG_DEBUG("Computed compute actor channel memory limits",
                {"event", "channel_info"},
                {"chSize", estimation.ChannelBufferMemoryLimit},
                {"chCount", estimation.ChannelBuffersCount},
                {"chLimit", memoryLimits.ChannelBufferSize},
                {"inputs", args.Task->InputsSize()},
                {"inputChannelsCount", inputChannelsCount});
        }

        memoryLimits.MemoryQuotaManager = std::move(args.TaskQuotaManager);
        memoryLimits.ChannelQuotaManager = std::move(args.ChannelQuotaManager);

        NYql::NDq::TComputeRuntimeSettings runtimeSettings;

        runtimeSettings.ReportStatsSettings = args.ReportStatsSettings;
        runtimeSettings.UseSpilling = args.WithSpilling;
        runtimeSettings.StatsMode = args.StatsMode;
        runtimeSettings.WithProgressStats = args.WithProgressStats;

        if (runtimeSettings.UseSpilling) {
            args.Task->SetEnableSpilling(runtimeSettings.UseSpilling);
        }

        if (args.Deadline) {
            runtimeSettings.Timeout = args.Deadline - TAppData::TimeProvider->Now();
        }

        if (args.RlPath) {
            runtimeSettings.RlPath = args.RlPath;
        }

        runtimeSettings.TerminateHandler = [state=args.State, query=args.QueryQuotaManager, initialMemoryLimit=args.InitialMemoryLimit,
                elasticMemory=args.ElasticMemory,
                txId=args.TxId, executerId=args.ExecuterId, taskId=args.Task->GetId()]
            (bool success, const NYql::TIssues& issues) {
                YDB_LOG_DEBUG("Compute actor terminated",
                    {"problem", "finish_compute_actor"},
                    {"txId", txId},
                    {"taskId", taskId},
                    {"success", success},
                    {"message", issues.ToOneLineString()});
                if (query) {
                    // the task memory is freed by now, the task quota manager returns what it grew by when it dies
                    query->FreeTasks(1, initialMemoryLimit, elasticMemory);
                }
                if (state) {
                    state->OnTaskFinished(txId, executerId, taskId, success);
                }
            };

        runtimeSettings.ChannelService = ChannelService;

        NKikimrTxDataShard::TKqpTransaction::TScanTaskMeta meta;
        const auto tableKindExtract = [](const NKikimrTxDataShard::TKqpTransaction::TScanTaskMeta& meta) {
            ETableKind result = (ETableKind)meta.GetTable().GetTableKind();
            if (result == ETableKind::Unknown) {
                // For backward compatibility
                result = meta.GetTable().GetSysViewInfo().empty() ? ETableKind::Datashard : ETableKind::SysView;
            }
            return result;
        };

        ETableKind tableKind = ETableKind::Unknown;
        if (args.Task->HasMetaId()) {
            YQL_ENSURE(args.ComputesByStages);
            YQL_ENSURE(args.ComputesByStages->GetMetaById(*args.Task, meta) || args.Task->GetMeta().UnpackTo(&meta), "cannot take meta on MetaId exists in tasks");
            tableKind = tableKindExtract(meta);
        } else if (args.Task->GetMeta().UnpackTo(&meta)) {
            tableKind = tableKindExtract(meta);
        }

        if (tableKind == ETableKind::Datashard || tableKind == ETableKind::Olap) {
            YQL_ENSURE(args.ComputesByStages);
            auto& info = args.ComputesByStages->UpsertTaskWithScan(*args.Task, meta);
            info.TraceId = NWilson::TTraceId(args.TraceId);
            // Allocate bookkeeping before registering the actor.
            auto& actorId = info.MutableActorIds().emplace_back();
            IActor* computeActor = CreateKqpScanComputeActor(
                args.ExecuterId, args.TxId, args.Task, AsyncIoFactory, runtimeSettings, memoryLimits,
                std::move(args.TraceId), std::move(args.Arena),
                std::move(schedulableOptions), args.BlockTrackingMode, std::move(args.UserToken), args.Database);
            actorId = args.UseBatchPool
                ? TlsActivationContext->Register(computeActor, TActorId(), TMailboxType::HTSwap, AppData()->BatchPoolId)
                : TlsActivationContext->Register(computeActor);
            return actorId;
        } else {
            std::shared_ptr<TGUCSettings> GUCSettings;
            if (!args.SerializedGUCSettings.empty()) {
                GUCSettings = std::make_shared<TGUCSettings>(args.SerializedGUCSettings);
            }
            // HDRF accountable tasks (schedulableOptions.Query) stay with the old compute actor
            const bool queued = EnableAnonymousComputeActors.load()
                && tableKind == ETableKind::Unknown
                && !schedulableOptions.Query
                && (!args.UseBatchPool || AppData()->BatchPoolId == AppData()->UserPoolId)
                && IsKqpQueuedComputeTask(*args.Task);
            if (queued) {
                IActor* computeActor = NKqp::CreateKqpQueuedComputeActor(
                    args.ExecuterId, args.TxId, args.Task, AsyncIoFactory, runtimeSettings, memoryLimits,
                    std::move(args.TraceId), std::move(args.Arena),
                    FederatedQuerySetup, GUCSettings, GetAnonymousComputeQueue(),
                    std::move(args.UserToken), args.Database);
                return args.ShareMailbox ? TlsActivationContext->AsActorContext().RegisterWithSameMailbox(computeActor) :
                    TlsActivationContext->AsActorContext().Register(computeActor);
            }

            IActor* computeActor = NKqp::CreateKqpComputeActor(
                args.ExecuterId, args.TxId, args.Task, AsyncIoFactory, runtimeSettings, memoryLimits,
                std::move(args.TraceId), std::move(args.Arena),
                FederatedQuerySetup, GUCSettings,
                std::move(schedulableOptions), args.BlockTrackingMode, std::move(args.UserToken), args.Database);
            if (args.UseBatchPool) {
                return TlsActivationContext->Register(computeActor, TActorId(), TMailboxType::HTSwap, AppData()->BatchPoolId);
            }
            return args.ShareMailbox ? TlsActivationContext->AsActorContext().RegisterWithSameMailbox(computeActor) :
                TlsActivationContext->AsActorContext().Register(computeActor);
        }
    }
};

std::shared_ptr<IKqpNodeComputeActorFactory> MakeKqpCaFactory(const NKikimrConfig::TTableServiceConfig::TResourceManager& config,
        std::shared_ptr<NRm::IKqpResourceManager> resourceManager,
        NYql::NDq::IDqAsyncIoFactory::TPtr asyncIoFactory,
        const std::optional<TKqpFederatedQuerySetup> federatedQuerySetup,
        std::shared_ptr<NYql::NDq::IDqChannelService> channelService)
{
    return std::make_shared<TKqpCaFactory>(config, resourceManager, asyncIoFactory, federatedQuerySetup, channelService);
}

} // namespace NKikimr::NKqp::NComputeActor
