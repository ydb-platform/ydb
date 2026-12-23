#include "kqp_compute_actor_factory.h"
#include "kqp_compute_actor.h"

#include <ydb/core/kqp/common/kqp_resolve.h>
#include <ydb/core/kqp/node_service/kqp_node_state.h>
#include <ydb/core/kqp/rm_service/kqp_resource_estimation.h>

namespace NKikimr::NKqp::NComputeActor {


struct TMemoryQuotaManager : public NYql::NDq::TGuaranteeQuotaManager {

    TMemoryQuotaManager(std::shared_ptr<NRm::IKqpResourceManager> resourceManager
        , NRm::EKqpMemoryPool memoryPool
        , TIntrusivePtr<NRm::TTxState> tx
        , TIntrusivePtr<NRm::TTaskState> task
        , ui64 limit)
    : NYql::NDq::TGuaranteeQuotaManager(limit, limit)
    , ResourceManager(std::move(resourceManager))
    , MemoryPool(memoryPool)
    , Tx(std::move(tx))
    , Task(std::move(task))
    {}

    ~TMemoryQuotaManager() override {
        ResourceManager->FreeResources(Tx, Task);
    }

    bool AllocateExtraQuota(ui64 extraSize) override {
        auto result = ResourceManager->AllocateResources(Tx, Task,
            NRm::TKqpResourcesRequest{.MemoryPool = MemoryPool, .Memory = extraSize});

        if (!result) {
            AFL_WARN(NKikimrServices::KQP_COMPUTE)
                ("problem", "cannot_allocate_memory")
                ("tx_id", Tx->TxId)
                ("task_id", Task->TaskId)
                ("memory", extraSize);

            return false;
        }

        return true;
    }

    void FreeExtraQuota(ui64 extraSize) override {
        NRm::TKqpResourcesRequest request = NRm::TKqpResourcesRequest{.MemoryPool = MemoryPool, .Memory = extraSize};
        ResourceManager->FreeResources(Tx, Task, Task->FitRequest(request));
    }

    bool IsReasonableToUseSpilling() const override {
        return Task->IsReasonableToStartSpilling();
    }

    TString MemoryConsumptionDetails() const override {
        return Tx->ToString();
    }

    void TerminateHandler(bool success, const NYql::TIssues& issues) {
        AFL_DEBUG(NKikimrServices::KQP_COMPUTE)
            ("problem", "finish_compute_actor")
            ("tx_id", Tx->TxId)("task_id", Task->TaskId)("success", success)("message", issues.ToOneLineString());
        Success = success;
    }

    std::shared_ptr<NRm::IKqpResourceManager> ResourceManager;
    NRm::EKqpMemoryPool MemoryPool;
    TIntrusivePtr<NRm::TTxState> Tx;
    TIntrusivePtr<NRm::TTaskState> Task;
    bool Success = true;
    ui64 ReasonableSpillingTreshold = 0;
};

class TKqpCaFactory : public IKqpNodeComputeActorFactory {
    std::shared_ptr<NRm::IKqpResourceManager> ResourceManager_;
    NYql::NDq::IDqAsyncIoFactory::TPtr AsyncIoFactory;
    const std::optional<TKqpFederatedQuerySetup> FederatedQuerySetup;
    std::shared_ptr<NYql::NDq::IDqChannelService> ChannelService;

    std::atomic<ui64> MkqlLightProgramMemoryLimit = 0;
    std::atomic<ui64> MkqlHeavyProgramMemoryLimit = 0;
    std::atomic<ui64> MinChannelBufferSize = 0;
    std::atomic<ui64> MinMemAllocSize = 1_MB;
    std::atomic<ui64> MinMemFreeSize = 32_MB;
    std::atomic<ui64> ChannelChunkSizeLimit = 48_MB;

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
        MkqlLightProgramMemoryLimit.store(config.GetMkqlLightProgramMemoryLimit());
        MkqlHeavyProgramMemoryLimit.store(config.GetMkqlHeavyProgramMemoryLimit());
        MinChannelBufferSize.store(config.GetMinChannelBufferSize());
        ChannelChunkSizeLimit.store(config.GetChannelChunkSizeLimit());
        MinMemAllocSize.store(config.GetMinMemAllocSize());
        MinMemFreeSize.store(config.GetMinMemFreeSize());
    }

<<<<<<< HEAD
    TActorStartResult CreateKqpComputeActor(TCreateArgs&& args) override {
=======
    bool GetVerboseMemoryLimitException() override {
        return VerboseMemoryLimitException.load();
    }

    TShardsScanningPolicy GetShardsScanningPolicy() override {
        return TShardsScanningPolicy(AggregationGroupByLimit.load(), AggregationNoGroupLimit.load(), ScanLimit.load(),
            IsParallelScanningAvailable.load(), ShardSplitFactor.load(), CriticalTotalRetriesCount.load(), ReaskShardRetriesCount.load());
    }

    TActorId CreateKqpComputeActor(TCreateArgs&& args) override {
        auto& task = *args.Task.GetTask();
        args.TraceId = GetTaskTraceParent(task, args.TraceId);
>>>>>>> a60f40b875b ([KIKIMR-27292] Share stage programs and parameters across KQP compute tasks (#64282))
        NYql::NDq::TComputeMemoryLimits memoryLimits;
        memoryLimits.ChannelBufferSize = 0;
        memoryLimits.MkqlLightProgramMemoryLimit = MkqlLightProgramMemoryLimit.load();
        memoryLimits.MkqlHeavyProgramMemoryLimit = MkqlHeavyProgramMemoryLimit.load();
        memoryLimits.MinMemAllocSize = MinMemAllocSize.load();
        memoryLimits.MinMemFreeSize = MinMemFreeSize.load();
<<<<<<< HEAD
        memoryLimits.ArrayBufferMinFillPercentage = args.Task->GetArrayBufferMinFillPercentage();
        if (args.Task->HasBufferPageAllocSize()) {
            memoryLimits.BufferPageAllocSize = args.Task->GetBufferPageAllocSize();
        }

        auto estimation = ResourceManager_->EstimateTaskResources(*args.Task, args.NumberOfTasks);
        NRm::TKqpResourcesRequest resourcesRequest;
        resourcesRequest.MemoryPool = args.MemoryPool;
        resourcesRequest.ExecutionUnits = 1;
        resourcesRequest.Memory = memoryLimits.MkqlLightProgramMemoryLimit;
=======
        memoryLimits.EnableOperatorMemoryQuota = EnableOperatorMemoryQuota.load();
        memoryLimits.ArrayBufferMinFillPercentage = task.GetArrayBufferMinFillPercentage();
        if (task.HasBufferPageAllocSize()) {
            memoryLimits.BufferPageAllocSize = task.GetBufferPageAllocSize();
        }

        auto estimation = BuildInitialTaskResources(task, args.Task.GetProgram());
        ResourceManager_->EstimateTaskResources(estimation, args.NumberOfTasks);
>>>>>>> a60f40b875b ([KIKIMR-27292] Share stage programs and parameters across KQP compute tasks (#64282))

        NScheduler::TSchedulableActorOptions schedulableOptions {
            .Query = args.Query,
            .IsSchedulable = args.Query && !args.TxInfo->PoolId.empty() && args.TxInfo->PoolId != NResourcePool::DEFAULT_POOL_ID,
        };

        TIntrusivePtr<NRm::TTaskState> task = MakeIntrusive<NRm::TTaskState>(args.Task->GetId(), args.TxInfo->CreatedAt);

        auto rmResult = ResourceManager_->AllocateResources(
            args.TxInfo, task, resourcesRequest);

        if (!rmResult) {
            return NRm::TKqpRMAllocateResult{rmResult};
        }

        {
            ui32 inputChannelsCount = 0;
            for (auto&& i : task.GetInputs()) {
                inputChannelsCount += i.ChannelsSize();
            }

            memoryLimits.ChannelBufferSize = std::max<ui32>(estimation.ChannelBufferMemoryLimit / std::max<ui32>(1, inputChannelsCount), MinChannelBufferSize.load());
            memoryLimits.OutputChunkMaxSize = args.OutputChunkMaxSize;
            memoryLimits.ChunkSizeLimit = ChannelChunkSizeLimit.load();
<<<<<<< HEAD
            AFL_DEBUG(NKikimrServices::KQP_COMPUTE)("event", "channel_info")
                ("ch_size", estimation.ChannelBufferMemoryLimit)
                ("ch_count", estimation.ChannelBuffersCount)
                ("ch_limit", memoryLimits.ChannelBufferSize)
                ("inputs", args.Task->InputsSize())
                ("input_channels_count", inputChannelsCount);
=======
            YDB_LOG_DEBUG("Computed compute actor channel memory limits",
                {"event", "channel_info"},
                {"chSize", estimation.ChannelBufferMemoryLimit},
                {"chCount", estimation.ChannelBuffersCount},
                {"chLimit", memoryLimits.ChannelBufferSize},
                {"inputs", task.InputsSize()},
                {"inputChannelsCount", inputChannelsCount});
>>>>>>> a60f40b875b ([KIKIMR-27292] Share stage programs and parameters across KQP compute tasks (#64282))
        }

        auto& taskOpts = args.Task->GetProgram().GetSettings();
        auto limit = taskOpts.GetHasMapJoin() || taskOpts.GetHasStateAggregation()
            ? memoryLimits.MkqlHeavyProgramMemoryLimit
            : memoryLimits.MkqlLightProgramMemoryLimit;

        memoryLimits.MemoryQuotaManager = std::make_shared<TMemoryQuotaManager>(
            ResourceManager_,
            args.MemoryPool,
            std::move(args.TxInfo),
            std::move(task),
            limit);

        auto runtimeSettings = args.RuntimeSettings;
        runtimeSettings.ExtraMemoryAllocationPool = args.MemoryPool;
        runtimeSettings.UseSpilling = args.WithSpilling;
        runtimeSettings.StatsMode = args.StatsMode;
        runtimeSettings.WithProgressStats = args.WithProgressStats;

        if (runtimeSettings.UseSpilling) {
            task.SetEnableSpilling(runtimeSettings.UseSpilling);
        }

        if (args.Deadline) {
            runtimeSettings.Timeout = args.Deadline - TAppData::TimeProvider->Now();
        }

        if (args.RlPath) {
            runtimeSettings.RlPath = args.RlPath;
        }

<<<<<<< HEAD
        NYql::NDq::IMemoryQuotaManager::TWeakPtr memoryQuotaManager = memoryLimits.MemoryQuotaManager;
        runtimeSettings.TerminateHandler = [memoryQuotaManager, state=args.State, txId=args.TxId, taskId=args.Task->GetId()]
=======
        runtimeSettings.TerminateHandler = [state=args.State, query=args.QueryQuotaManager, initialMemoryLimit=args.InitialMemoryLimit,
                elasticMemory=args.ElasticMemory,
                txId=args.TxId, executerId=args.ExecuterId, taskId=task.GetId()]
>>>>>>> a60f40b875b ([KIKIMR-27292] Share stage programs and parameters across KQP compute tasks (#64282))
            (bool success, const NYql::TIssues& issues) {
                if (auto manager = memoryQuotaManager.lock()) {
                    static_cast<TMemoryQuotaManager*>(manager.get())->TerminateHandler(success, issues);
                }
                if (state) {
                    state->OnTaskFinished(txId, taskId, success);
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
        if (task.HasMetaId()) {
            YQL_ENSURE(args.ComputesByStages);
            YQL_ENSURE(args.ComputesByStages->GetMetaById(task, meta) || task.GetMeta().UnpackTo(&meta), "cannot take meta on MetaId exists in tasks");
            tableKind = tableKindExtract(meta);
        } else if (task.GetMeta().UnpackTo(&meta)) {
            tableKind = tableKindExtract(meta);
        }

        if (tableKind == ETableKind::Datashard || tableKind == ETableKind::Olap) {
            YQL_ENSURE(args.ComputesByStages);
<<<<<<< HEAD
            auto& info = args.ComputesByStages->UpsertTaskWithScan(*args.Task, meta);
            IActor* computeActor = CreateKqpScanComputeActor(
                args.ExecuterId, args.TxId, args.Task, AsyncIoFactory, runtimeSettings, memoryLimits,
                std::move(args.TraceId), std::move(args.Arena),
                std::move(schedulableOptions), args.BlockTrackingMode);
            TActorId result = TlsActivationContext->Register(computeActor);
            info.MutableActorIds().emplace_back(result);
            return result;
=======
            auto& info = args.ComputesByStages->UpsertTaskWithScan(task, meta);
            info.TraceId = NWilson::TTraceId(args.TraceId);
            // Allocate bookkeeping before registering the actor.
            auto& actorId = info.MutableActorIds().emplace_back();
            IActor* computeActor = CreateKqpScanComputeActor(
                args.ExecuterId, args.TxId, std::move(args.Task), AsyncIoFactory, runtimeSettings, memoryLimits,
                std::move(args.TraceId),
                std::move(schedulableOptions), args.BlockTrackingMode, std::move(args.UserToken), args.Database);
            actorId = args.UseBatchPool
                ? TlsActivationContext->Register(computeActor, TActorId(), TMailboxType::HTSwap, AppData()->BatchPoolId)
                : TlsActivationContext->Register(computeActor);
            return actorId;
>>>>>>> a60f40b875b ([KIKIMR-27292] Share stage programs and parameters across KQP compute tasks (#64282))
        } else {
            std::shared_ptr<TGUCSettings> GUCSettings;
            if (!args.SerializedGUCSettings.empty()) {
                GUCSettings = std::make_shared<TGUCSettings>(args.SerializedGUCSettings);
            }
            IActor* computeActor = NKqp::CreateKqpComputeActor(
                args.ExecuterId, args.TxId, std::move(args.Task), AsyncIoFactory, runtimeSettings, memoryLimits,
                std::move(args.TraceId),
                FederatedQuerySetup, GUCSettings,
                std::move(schedulableOptions), args.BlockTrackingMode, std::move(args.UserToken), args.Database);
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
