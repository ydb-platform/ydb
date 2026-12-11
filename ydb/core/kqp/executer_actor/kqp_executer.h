#pragma once

#include <library/cpp/lwtrace/shuttle.h>
#include <ydb/core/kqp/common/kqp_batch_operations.h>
#include <ydb/core/kqp/common/kqp_current_query_stats.h>
#include <ydb/core/kqp/common/kqp_tx.h>
#include <ydb/core/kqp/common/kqp_event_ids.h>
#include <ydb/core/kqp/common/buffer/events.h>
#include <ydb/core/kqp/common/kqp_user_request_context.h>
#include <ydb/core/kqp/executer_actor/kqp_partition_helper.h>
#include <ydb/core/kqp/executer_actor/shards_resolver/kqp_shards_resolver_events.h>
#include <ydb/core/kqp/query_data/kqp_query_data.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/protos/kqp_stats.pb.h>
#include <ydb/core/tx/long_tx_service/public/lock_handle.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io_factory.h>
#include <ydb/library/yql/dq/runtime/dq_channel_service.h>
#include <ydb/core/protos/table_service_config.pb.h>

namespace NKikimr {
namespace NKqp {

struct TEvKqpExecuter {
    struct TEvCurrentExecutionStats : public TEventLocal<TEvCurrentExecutionStats, TKqpExecuterEvents::EvCurrentExecutionStats> {
        TCurrentExecStatsReport Report;

        explicit TEvCurrentExecutionStats(TCurrentExecStatsReport report)
            : Report(report)
        {}
    };

    struct TEvTxRequest : public TEventPB<TEvTxRequest, NKikimrKqp::TEvExecuterTxRequest,
        TKqpExecuterEvents::EvTxRequest> {};

    struct TEvTxResponse : public TEventLocal<TEvTxResponse, TKqpExecuterEvents::EvTxResponse> {
        NKikimrKqp::TEvExecuterTxResponse Record;
        TTxAllocatorState::TPtr AllocState;
        NLongTxService::TLockHandle LockHandle;
        TVector<TKqpPhyTxHolder::TConstPtr> TxHolders;
        TVector<TKqpExecuterTxResult> TxResults;

        NLWTrace::TOrbit Orbit;
        IKqpGateway::TKqpSnapshot Snapshot;
        std::optional<TCommitTimestamp> CommitTimestamp;
        std::optional<NYql::TKikimrPathId> BrokenLockPathId;
        std::optional<ui64> BrokenLockShardId;
        std::optional<ui64> BrokenLockQuerySpanId;

        std::optional<TCurrentExecStatsReport> CurrentExecutionStats;
        std::unique_ptr<NKqpProto::TKqpStatsQuery> SubqueryStats;
        ui64 ResultRowsCount = 0;
        ui64 ResultRowsBytes = 0;
        ui64 LocksBrokenAsBreaker = 0;
        ui64 LocksBrokenAsVictim = 0;
        TVector<ui64> BreakerQuerySpanIds;  // QuerySpanIds of all queries that broke locks (from DataShard, one per shard/table)

        struct TDeferredBreakerInfo {
            ui64 QuerySpanId = 0;  // Breaker's QuerySpanId
            ui32 NodeId = 0;        // Node where breaker's query text is cached
        };
        TVector<TDeferredBreakerInfo> DeferredBreakers;  // Breaker info for deferred lock scenarios

        // For BATCH operations only
        TVector<TSerializedCellVec> BatchOperationMaxKeys;
        TVector<ui32> BatchOperationKeyIds;

        enum class EExecutionType {
            Data,
            Scan,
            Scheme,
            Literal,
        } ExecutionType;

        TEvTxResponse(TTxAllocatorState::TPtr allocState, EExecutionType type)
            : AllocState(std::move(allocState))
            , ExecutionType(type)
        {}

        ~TEvTxResponse();

        TVector<TKqpPhyTxHolder::TConstPtr>& GetTxHolders() { return TxHolders; }
        TVector<TKqpExecuterTxResult>& GetTxResults() { return TxResults; }
        void InitTxResult(const TKqpPhyTxHolder::TConstPtr& tx);
        void TakeResult(ui32 idx, NKikimr::NMiniKQL::TUnboxedValueVector&& rows);
        void TakeResult(ui32 idx, NYql::NDq::TDqSerializedBatch&& rows);

        ui64 GetResultRowsCount() const {
            return ResultRowsCount;
        }

        ui64 GetByteSize() {
            return Record.MutableResponse()->ByteSizeLong() + ResultRowsBytes;
        }

        size_t ResultsSize() const {
            return TxResults.size();
        }
    };

    struct TEvStreamData : public TEventPBWithArena<TEvStreamData, NKikimrKqp::TEvExecuterStreamData, TKqpExecuterEvents::EvStreamData> {
        using TBaseEv = TEventPBWithArena<TEvStreamData, NKikimrKqp::TEvExecuterStreamData, TKqpExecuterEvents::EvStreamData>;
        using TBaseEv::TEventPBBase;

        TEvStreamData() = default;
        explicit TEvStreamData(TIntrusivePtr<NActors::TProtoArenaHolder> arena)
            : TEventPBBase(std::move(arena))
        {}
    };

    struct TEvStreamDataAck : public TEventPB<TEvStreamDataAck, NKikimrKqp::TEvExecuterStreamDataAck,
        TKqpExecuterEvents::EvStreamDataAck>
    {
        friend class TEventPBBase;
        explicit TEvStreamDataAck(ui64 seqno, ui64 channelId)
        {
            Record.SetSeqNo(seqno);
            Record.SetChannelId(channelId);
        }

    private:
        // using a little hack to hide default empty constructor
        TEvStreamDataAck() = default;
    };

    // deprecated event, remove in the future releases.
    struct TEvExecuterProgress : public TEventPB<TEvExecuterProgress, NKikimrKqp::TEvExecuterProgress,
            TKqpExecuterEvents::EvProgress> {};

    struct TEvTableResolveStatus : public TEventLocal<TEvTableResolveStatus,
        TKqpExecuterEvents::EvTableResolveStatus>
    {
        Ydb::StatusIds::StatusCode Status = Ydb::StatusIds::SUCCESS;
        NYql::TIssues Issues;
        TDuration CpuTime;
    };

    struct TEvPqTopicResolveStatus : public TEventLocal<TEvPqTopicResolveStatus,
        TKqpExecuterEvents::EvPqTopicResolveStatus>
    {
        Ydb::StatusIds::StatusCode Status = Ydb::StatusIds::SUCCESS;
        NYql::TIssues Issues;
    };

    struct TEvTxDelayedExecution : public TEventLocal<TEvTxDelayedExecution,
        TKqpExecuterEvents::EvDelayedExecution>
    {
        TEvTxDelayedExecution(size_t partitionIdx)
            : PartitionIdx(partitionIdx)
        {}

        size_t PartitionIdx;
    };
};

struct TKqpFederatedQuerySetup;

struct TExecuterMutableConfig : public TAtomicRefCount<TExecuterMutableConfig>{
    std::atomic<bool> EnableRowsDuplicationCheck = false;
    std::atomic<i32> RuntimeParameterSizeLimit = 0;

    void ApplyFromTableServiceConfig(const NKikimrConfig::TTableServiceConfig& tableServiceConfig) {
        EnableRowsDuplicationCheck.store(tableServiceConfig.GetEnableRowsDuplicationCheck());
        RuntimeParameterSizeLimit.store(tableServiceConfig.GetExtractPredicateParameterListSizeLimit());
    }
};

struct TExecuterConfig : TNonCopyable {
    TIntrusivePtr<TExecuterMutableConfig> MutableConfig;
    const NKikimrConfig::TTableServiceConfig& TableServiceConfig;
    const NKikimrConfig::TTliConfig& TliConfig;
    TIntrusivePtr<NACLib::TUserContext> UserCtx;

    TExecuterConfig(TIntrusivePtr<TExecuterMutableConfig> mutableConfig,
        const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
        const NKikimrConfig::TTliConfig& tliConfig,
        TIntrusivePtr<NACLib::TUserContext> userCtx
    )
        : MutableConfig(mutableConfig)
        , TableServiceConfig(tableServiceConfig)
        , TliConfig(tliConfig)
        , UserCtx(userCtx)
    {}

    NKikimrConfig::TTableServiceConfig::EBlockTrackingMode GetBlockTrackingMode() const {
#ifdef PROFILE_MEMORY_ALLOCATIONS
        return NKikimrConfig::TTableServiceConfig::BLOCK_TRACKING_DEEP_COPY;
#endif
        return TableServiceConfig.GetBlockTrackingMode();
    }
};

IActor* CreateKqpExecuter(IKqpGateway::TExecPhysicalRequest&& request, const TString& database,
    const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, NFormats::TFormatsSettings formatsSettings,
    TKqpRequestCounters::TPtr counters, const TExecuterConfig& executerConfig,
    NYql::NDq::IDqAsyncIoFactory::TPtr asyncIoFactory, const TActorId& creator,
    const TIntrusivePtr<TUserRequestContext>& userRequestContext, ui32 statementResultIndex,
    const std::optional<TKqpFederatedQuerySetup>& federatedQuerySetup, const TGUCSettings::TPtr& GUCSettings,
    TPartitionPrunerConfig partitionPrunerConfig, TVector<NKikimr::TTableId> tableIdsForSnapshot, const TShardIdToTableInfoPtr& shardIdToTableInfo,
    const IKqpTransactionManagerPtr& txManager, const TActorId bufferActorId,
    TMaybe<NBatchOperations::TSettings> batchOperationSettings, const std::optional<TLlvmSettings>& llvmSettings,
    const NKikimrConfig::TQueryServiceConfig& queryServiceConfig, std::shared_ptr<NYql::NDq::IDqChannelService> channelService, bool useKqpTasksGraphV2);

IActor* CreateKqpSchemeExecuter(
    TKqpPhyTxHolder::TConstPtr phyTx, NKikimrKqp::EQueryType queryType, TQueryData::TPtr queryData, const TActorId& target,
    const TMaybe<TString>& requestType, const TString& database,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken, const TString& clientAddress,
    bool temporary, bool createTmpDir, bool isCreateTableAs, TString tempDirName, TIntrusivePtr<TUserRequestContext> ctx,
    bool expectsResult = false, TTxAllocatorState::TPtr txAlloc = nullptr,
    const TActorId& kqpTempTablesAgentActor = TActorId(), NWilson::TTraceId traceId = {},
    TInstant deadline = TInstant::Max());

IActor* CreateKqpPublishChecksumExecuter(TKqpPhyTxHolder::TConstPtr tx, const TActorId& target, const TString& database,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken, TInstant deadline, TTxAllocatorState::TPtr alloc, bool streamResult,
    NFormats::TFormatsSettings formats, const TUserRequestContext& requestContext, Ydb::Table::QueryStatsCollection::Mode statsMode);

std::unique_ptr<TEvKqpExecuter::TEvTxResponse> ExecuteLiteral(
    IKqpGateway::TExecPhysicalRequest&& request, TKqpRequestCounters::TPtr counters, TActorId owner, const TIntrusivePtr<TUserRequestContext>& userRequestContext);

} // namespace NKqp
} // namespace NKikimr
