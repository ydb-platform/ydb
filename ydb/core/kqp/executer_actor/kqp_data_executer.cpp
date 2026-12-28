#include "kqp_executer.h"
#include "kqp_executer_impl.h"
#include "kqp_planner.h"
#include "kqp_streaming_helper.h"
#include "kqp_tasks_validate.h"
#include "vector_execution/kqp_vector_executer.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/client/minikql_compile/db_key_resolver.h>
#include <ydb/core/kqp/common/buffer/events.h>
#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/kqp/common/kqp_data_integrity_trails.h>
#include <ydb/core/kqp/common/kqp_tx.h>
#include <ydb/core/kqp/common/kqp_shard_meta.h>
#include <ydb/core/kqp/common/kqp_tx_manager.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/simple/reattach.h>
#include <ydb/core/kqp/compute_actor/kqp_compute_actor.h>
#include <ydb/core/kqp/opt/kqp_query_plan.h>
#include <ydb/core/kqp/predictor/kqp_predictor.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_base.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_task.h>
#include <ydb/core/kqp/script_executions/common/kqp_script_executions.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/data_events/common/error_codes.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/tx/long_tx_service/public/lock_handle.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/library/yql/dq/runtime/dq_columns_resolve.h>
#include <ydb/library/yql/dq/tasks/dq_connection_builder.h>

#include <yql/essentials/public/issue/yql_issue_message.h>

#include <util/generic/scope.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_EXECUTER

namespace NKikimr {
namespace NKqp {

using namespace NYql;
using namespace NYql::NDq;
using namespace NLongTxService;

namespace {

static constexpr ui32 ReplySizeLimit = 48 * 1024 * 1024; // 48 MB

class TKqpDataExecuter : public TKqpExecuterBase<TKqpDataExecuter, EExecType::Data> {
    using TBase = TKqpExecuterBase<TKqpDataExecuter, EExecType::Data>;
    using TKqpSnapshot = IKqpGateway::TKqpSnapshot;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_DATA_EXECUTER_ACTOR;
    }

    TKqpDataExecuter(IKqpGateway::TExecPhysicalRequest&& request, const TString& database,
        const TIntrusiveConstPtr<NACLib::TUserToken>& userToken,
        NFormats::TFormatsSettings formatsSettings, TKqpRequestCounters::TPtr counters,
        const TExecuterConfig& executerConfig,
        NYql::NDq::IDqAsyncIoFactory::TPtr asyncIoFactory,
        const TActorId& creator, const TIntrusivePtr<TUserRequestContext>& userRequestContext,
        const std::optional<TKqpFederatedQuerySetup>& federatedQuerySetup,
        const TGUCSettings::TPtr& GUCSettings,
        TPartitionPrunerConfig partitionPrunerConfig,
        const TShardIdToTableInfoPtr& shardIdToTableInfo,
        const IKqpTransactionManagerPtr& txManager,
        const TActorId bufferActorId,
        TMaybe<NBatchOperations::TSettings> batchOperationSettings,
        const NKikimrConfig::TQueryServiceConfig& queryServiceConfig,
        std::shared_ptr<NYql::NDq::IDqChannelService> channelService,
        bool useKqpTasksGraphV2,
        TVector<NKikimr::TTableId> tableIdsForSnapshot)
        : TBase(std::move(request), std::move(asyncIoFactory), federatedQuerySetup, GUCSettings, std::move(partitionPrunerConfig),
            database, userToken, std::move(formatsSettings), counters,
            executerConfig, userRequestContext, TWilsonKqp::DataExecuter,
            "DataExecuter", bufferActorId, txManager, std::move(batchOperationSettings), channelService, useKqpTasksGraphV2)
        , ShardIdToTableInfo(shardIdToTableInfo)
        , TableIdsForSnapshot(std::move(tableIdsForSnapshot))
        , ReadOnlyTx(IsReadOnlyTx())
        , WaitCAStatsTimeout(TDuration::MilliSeconds(executerConfig.TableServiceConfig.GetQueryLimits().GetWaitCAStatsTimeoutMs()))
        , QueryServiceConfig(queryServiceConfig)
    {
        TasksGraph.GetMeta().AllowOlapDataQuery = executerConfig.TableServiceConfig.GetAllowOlapDataQuery();
        Target = creator;

        YQL_ENSURE(Request.IsolationLevel != NKqpProto::ISOLATION_LEVEL_UNDEFINED);

        if (Request.AcquireLocksTxId || Request.LocksOp == ELocksOp::Commit || Request.LocksOp == ELocksOp::Rollback) {
            YQL_ENSURE(Request.IsolationLevel == NKqpProto::ISOLATION_LEVEL_SERIALIZABLE
                || Request.IsolationLevel == NKqpProto::ISOLATION_LEVEL_STRICT_SERIALIZABLE
                || Request.IsolationLevel == NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RW
                || Request.IsolationLevel == NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW);
        }
    }

    bool CheckExecutionComplete() {
        if (TBase::CheckExecutionComplete()) {
            return true;
        }

        if (IsDebugLogEnabled()) {
            auto sb = TStringBuilder() << "ActorState: " << CurrentStateFuncName()
                << ", waiting for " << (Planner ? Planner->GetPendingComputeActors().size() : 0) << " compute actor(s): ";
            if (Planner) {
                for (const auto& shardId : Planner->GetPendingComputeActors()) {
                    sb << "CA " << shardId.first << ", ";
                }
            }
            YDB_LOG_DEBUG("Waiting for compute actors to finish",
                {"marker", "KQPDATA"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"details", sb},
                {"traceId", TraceId()});
        }
        return false;
    }

    bool CanRunTasksLocally() const {
        return !HasExternalSources && !HasOlapTable && !HasDatashardSourceScan;
    }

    const NKikimrTxDataShard::TKqpVectorSearchSettings* FindSnapshotlessHnswSearch() const {
        if (Request.IsolationLevel != NKqpProto::ISOLATION_LEVEL_READ_STALE
                || !AppData()->FeatureFlags.GetEnableHnswIndex()
                || !ReadOnlyTx || GetSnapshot().IsValid() || !CanRunTasksLocally()
                || HasPersistentChannels || GetUserRequestContext()->IsStreamingQuery) {
            return nullptr;
        }

        // A single covered, unprefixed search can defer the snapshot decision
        // until its read actor knows which posting shards it will read.
        const NKikimrTxDataShard::TKqpVectorSearchSettings* search = nullptr;
        for (const auto& task : TasksGraph.GetTasks()) {
            if ((task.Meta.Reads && !task.Meta.Reads->empty()) || task.Meta.Writes) {
                return nullptr;
            }
            for (const auto& input : task.Inputs) {
                if (input.Type() == TTaskInputType::Source) {
                    return nullptr;
                }
                if (input.Transform) {
                    const auto* settings = input.Meta.VectorSearchSettings;
                    if (search || !settings || !settings->HasHnswEfSearch()
                            || settings->GetHasPrefix() || !settings->GetPostingCovers()) {
                        return nullptr;
                    }
                    search = settings;
                }
            }
        }
        return search;
    }

    bool ForceAcquireSnapshot() const {
        const bool forceSnapshot = (
            !GetSnapshot().IsValid() &&
            ReadOnlyTx &&
            !ImmediateTx &&
            !HasPersistentChannels &&
            !HasOlapTable &&
            (!Database.empty() || AppData()->EnableMvccSnapshotWithLegacyDomainRoot)
        );
        YDB_LOG_ENSURE(!forceSnapshot || Request.IsolationLevel != NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW);

        return forceSnapshot;
    }

    // TODO: simplified way to detect if we should use followers - should be refactored away.
    bool GetSimplifiedUseFollowers() const {
        size_t sourceScanPartitionsCount = 0;
        bool unknownAffectedShardCount = false;

        for (auto& [_, stageInfo] : TasksGraph.GetStagesInfo()) {
            const auto& stage = stageInfo.Meta.GetStage(stageInfo.Id);

            const bool isComputeTask = !stageInfo.Meta.IsSysView() && stageInfo.Meta.ShardOperations.empty()
                || (stage.SinksSize() + stage.OutputTransformsSize() > 0 && (
                    !(TasksGraph.GetMeta().AllowOlapDataQuery || TasksGraph.GetMeta().StreamResult)
                    || !stageInfo.Meta.IsOlap()
                    || !stageInfo.Meta.HasReads())
                );

            if (stage.SourcesSize() > 0 && stage.GetSources(0).GetTypeCase() == NKqpProto::TKqpSource::kReadRangesSource) {
                const auto& source = stage.GetSources(0).GetReadRangesSource();
                const auto& partitions = stageInfo.Meta.PrunedPartitions.at(0);
                bool isSequentialInFlight = source.GetSequentialInFlightShards() > 0 && partitions.size() > source.GetSequentialInFlightShards();

                if (partitions.empty()) {
                    continue;
                }

                if (isSequentialInFlight) {
                    unknownAffectedShardCount = true;
                } else {
                    sourceScanPartitionsCount += partitions.size();
                }
            } else if (stage.SourcesSize() > 0 && stage.GetSources(0).GetTypeCase() == NKqpProto::TKqpSource::kFullTextSource) {
                unknownAffectedShardCount = true;
            } else if (isComputeTask) {
                for (ui32 inputIndex = 0; inputIndex < stage.InputsSize(); ++inputIndex) {
                    const auto& input = stage.GetInputs(inputIndex);
                    if (input.GetTypeCase() == NKqpProto::TKqpPhyConnection::kStreamLookup ||
                        input.GetTypeCase() == NKqpProto::TKqpPhyConnection::kVectorResolve ||
                        input.GetTypeCase() == NKqpProto::TKqpPhyConnection::kVectorSearch)
                    {
                        unknownAffectedShardCount = true;
                    }
                }
            }
        }

        bool isSingleShardRead = sourceScanPartitionsCount <= 1 && !unknownAffectedShardCount && !HasOlapTable;

        return
            Request.IsolationLevel == NKqpProto::ISOLATION_LEVEL_READ_STALE &&
            !GetSnapshot().IsValid() &&
            ReadOnlyTx && (
                isSingleShardRead ||
                HasPersistentChannels ||
                HasOlapTable ||
                (Database.empty() && !AppData()->EnableMvccSnapshotWithLegacyDomainRoot)
            );
    }

    bool GetUseFollowers() const {
        return (
            // first, we must specify read stale flag.
            Request.IsolationLevel == NKqpProto::ISOLATION_LEVEL_READ_STALE &&
            // next, if snapshot is already defined, so in this case followers are not allowed.
            !GetSnapshot().IsValid() &&
            // ensure that followers are allowed only for read only transactions.
            ReadOnlyTx &&
            // if we are forced to acquire snapshot by some reason, so we cannot use followers.
            !ForceAcquireSnapshot()
        );
    }

    void Finalize() {
        Y_ABORT_UNLESS(!AlreadyReplied);
        EndQueryTraceSpan(ExecuterStateSpan, Ydb::StatusIds::SUCCESS);

        FillLocksFromExtraData();
        TxManager->SetHasSnapshot(GetSnapshot().IsValid());
        if (!BufferActorId || (ReadOnlyTx && Request.LocksOp != ELocksOp::Rollback)) {
            Become(&TKqpDataExecuter::FinalizeState);
            MakeResponseAndPassAway();
            return;
        }  else if (Request.LocksOp == ELocksOp::Commit) {
            YDB_LOG_ENSURE(!ReadOnlyTx);
            Become(&TKqpDataExecuter::FinalizeState);
            YDB_LOG_DEBUG("Send Commit to BufferActor",
                {"marker", "KQPDATA"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"bufferActorId", BufferActorId},
                {"traceId", TraceId()});

            auto event = NActors::MakeEventUnique<NKikimr::NKqp::TEvKqpBuffer::TEvCommit>();
            event->ExecuterActorId = SelfId();
            event->TxId = TxId;
            Send<ESendingType::Tail>(
                BufferActorId,
                event.release(),
                IEventHandle::FlagTrackDelivery,
                0,
                ExecuterSpan.GetTraceId());
            return;
        } else if (Request.LocksOp == ELocksOp::Rollback) {
            Become(&TKqpDataExecuter::FinalizeState);
            YDB_LOG_DEBUG("Send Rollback to BufferActor",
                {"marker", "KQPDATA"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"bufferActorId", BufferActorId},
                {"traceId", TraceId()});

            auto event = NActors::MakeEventUnique<NKikimr::NKqp::TEvKqpBuffer::TEvRollback>();
            event->ExecuterActorId = SelfId();
            Send<ESendingType::Tail>(
                BufferActorId,
                event.release(),
                IEventHandle::FlagTrackDelivery,
                0,
                ExecuterSpan.GetTraceId());
            return;
        } else if (Request.FlushEffects) {
            Become(&TKqpDataExecuter::FinalizeState);
            YDB_LOG_DEBUG("Send Flush to BufferActor",
                {"marker", "KQPDATA"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"bufferActorId", BufferActorId},
                {"traceId", TraceId()});

            auto event = NActors::MakeEventUnique<NKikimr::NKqp::TEvKqpBuffer::TEvFlush>();
            event->ExecuterActorId = SelfId();
            Send<ESendingType::Tail>(
                BufferActorId,
                event.release(),
                IEventHandle::FlagTrackDelivery,
                0,
                ExecuterSpan.GetTraceId());
            return;
        } else {
            Become(&TKqpDataExecuter::FinalizeState);
            MakeResponseAndPassAway();
            return;
        }
    }

    STATEFN(FinalizeState) {
        try {
            switch(ev->GetTypeRewrite()) {
                hFunc(TEvKqp::TEvAbortExecution, HandleFinalize);
                hFunc(TEvKqpBuffer::TEvError, Handle);
                hFunc(TEvKqpBuffer::TEvResult, HandleFinalize);
                hFunc(TEvents::TEvUndelivered, HandleFinalize);

                IgnoreFunc(TEvDqCompute::TEvState);
                IgnoreFunc(TEvDqCompute::TEvNodeState);
                IgnoreFunc(TEvKqp::TEvSendCsScanStats);
                IgnoreFunc(TEvDqCompute::TEvChannelData);
                IgnoreFunc(TEvDqCompute::TEvResumeExecution);
                IgnoreFunc(TEvents::TEvWakeup);
                IgnoreFunc(TEvKqpExecuter::TEvStreamDataAck);
                IgnoreFunc(TEvInterconnect::TEvNodeDisconnected);
                IgnoreFunc(TEvKqpNode::TEvStartKqpTasksResponse);
                IgnoreFunc(TEvInterconnect::TEvNodeConnected);
                default:
                    if (StreamingQuery && StreamingQuery->IsOwnEvent(*ev)) {
                        break;
                    }
                    UnexpectedEvent("FinalizeState", ev->GetTypeRewrite());
            }
        } catch (const yexception& e) {
            InternalError(e.what());
        }
        ReportEventElapsedTime();
    }

    void HandleFinalize(TEvKqp::TEvAbortExecution::TPtr& ev) {
        if (IsCancelAfterAllowed(ev)) {
            TBase::HandleAbortExecution(ev);
        } else {
            YDB_LOG_DEBUG("Got TEvAbortExecution, but cancellation is not allowed",
                {"marker", "KQPDATA"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"sender", ev->Sender},
                {"traceId", TraceId()});
        }
    }

    void HandleFinalize(TEvKqpBuffer::TEvResult::TPtr& ev) {
        if (ev->Get()->Stats && Stats) {
            Stats->AddBufferStats(std::move(*ev->Get()->Stats));
        }
        ResponseEv->CommitTimestamp = std::move(ev->Get()->CommitTimestamp);
        MakeResponseAndPassAway();
    }

    void HandleFinalize(TEvents::TEvUndelivered::TPtr& ev) {
        YDB_LOG_ENSURE(ev->Sender == BufferActorId);
        YDB_LOG_WARN("Got Undelivered from BufferActor",
            {"marker", "KQPDATA"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"sender", ev->Sender},
            {"sourceType", ev->Get()->SourceType},
            {"traceId", TraceId()});

        switch (ev->Get()->SourceType) {
            case TEvKqpBuffer::TEvCommit::EventType:
            case TEvKqpBuffer::TEvRollback::EventType:
            case TEvKqpBuffer::TEvFlush::EventType:
                // No result will arrive from the missing buffer. Cleanup has no
                // deadline, and write finalization may have ignored CancelAfter.
                ReplyErrorAndDie(Ydb::StatusIds::UNAVAILABLE,
                    NYql::TIssue("Cannot deliver finalization request to the transaction buffer actor"));
                break;
        }
    }

    void MakeResponseAndPassAway() {
        ResponseEv->Record.MutableResponse()->SetStatus(Ydb::StatusIds::SUCCESS);
        Counters->TxProxyMon->ReportStatusOK->Inc();

        ResponseEv->Snapshot = GetSnapshot();

        if (LockHandle) {
            // Keep LockHandle even if locks are empty.
            ResponseEv->LockHandle = std::move(LockHandle);
        }

        for (const ui64& shardId : TxManager->GetShards()) {
            Stats->AffectedShards.insert(shardId);
        }

        auto resultSize = ResponseEv->GetByteSize();
        if (resultSize > (int)ReplySizeLimit) {
            TString message;
            if (ResponseEv->TxResults.size() == 1 && !ResponseEv->TxResults[0].QueryResultIndex.Defined()) {
                message = TStringBuilder() << "Intermediate data materialization exceeded size limit"
                    << " (" << resultSize << " > " << ReplySizeLimit << ")."
                    << " This usually happens when trying to write large amounts of data or to perform lookup"
                    << " by big collection of keys in single query. Consider using smaller batches of data.";
            } else {
                message = TStringBuilder() << "Query result size limit exceeded. ("
                    << resultSize << " > " << ReplySizeLimit << ")";
            }

            auto issue = YqlIssue({}, TIssuesIds::KIKIMR_RESULT_UNAVAILABLE, message);
            ReplyErrorAndDie(Ydb::StatusIds::PRECONDITION_FAILED, issue);
            Counters->Counters->TxReplySizeExceededError->Inc();
            return;
        }

        LWTRACK(KqpDataExecuterFinalize, ResponseEv->Orbit, TxId, ResponseEv->ResultsSize(), ResponseEv->GetByteSize());


        AlreadyReplied = true;
        PassAway();
    }

    STATEFN(WaitResolveState) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvKqpExecuter::TEvTableResolveStatus, HandleResolve);
                hFunc(NShardResolver::TEvShardsResolveStatus, HandleResolve);
                hFunc(TEvPrivate::TEvResourcesSnapshot, HandleResolve);
                hFunc(TEvSaveScriptExternalEffectResponse, HandleResolve);
                hFunc(TEvSaveScriptPhysicalGraphResponse, HandleResolve);
                hFunc(TEvDescribeSecretsResponse, HandleResolve);
                hFunc(TEvStreamingQueryPrepared, HandleResolve);
                hFunc(TEvKqp::TEvAbortExecution, HandleAbortExecution);
                hFunc(TEvKqpBuffer::TEvError, Handle);
                IgnoreFunc(TEvents::TEvWakeup);
                default:
                    UnexpectedEvent("WaitResolveState", ev->GetTypeRewrite());
            }

        } catch (const yexception& e) {
            InternalError(e.what());
        } catch (const TMemoryLimitExceededException&) {
            RuntimeError(Ydb::StatusIds::PRECONDITION_FAILED, NYql::TIssues({NYql::TIssue(BuildMemoryLimitExceptionMessage())}));
        }
        ReportEventElapsedTime();
    }

private:
    bool IsCancelAfterAllowed(const TEvKqp::TEvAbortExecution::TPtr& ev) const {
        return ReadOnlyTx || ev->Get()->Record.GetStatusCode() != NYql::NDqProto::StatusIds::CANCELLED;
    }

    TString CurrentStateFuncName() const override {
        const auto& func = CurrentStateFunc();
        if (func == &TThis::VectorExecuteState) {
            return "VectorExecuteState";
        } else if (func == &TThis::ExecuteState) {
            return "ExecuteState";
        } else if (func == &TThis::WaitSnapshotState) {
            return "WaitSnapshotState";
        } else if (func == &TThis::WaitResolveState) {
            return "WaitResolveState";
        } else if (func == &TThis::WaitShutdownState) {
            return "WaitShutdownState";
        } else if (func == &TThis::FinalizeState) {
            return "FinalizeState";
        } else {
            return TBase::CurrentStateFuncName();
        }
    }

private:
    STATEFN(ExecuteState) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvUndelivered, HandleUndelivered);
                hFunc(TEvPrivate::TEvRetry, HandleRetry);
                hFunc(TEvInterconnect::TEvNodeDisconnected, HandleDisconnected);
                hFunc(TEvKqpNode::TEvStartKqpTasksResponse, HandleExecute);
                hFunc(TEvDqCompute::TEvState, HandleComputeState);
                hFunc(TEvDqCompute::TEvNodeState, HandleNodeState);
                hFunc(TEvKqp::TEvSendCsScanStats, HandleCsScanStats);
                hFunc(TEvDqCompute::TEvChannelData, HandleChannelData);
                hFunc(TEvDqCompute::TEvResumeExecution, HandleResultData); // from Fast Channels
                hFunc(TEvKqpExecuter::TEvStreamDataAck, HandleStreamAck);
                hFunc(TEvKqp::TEvAbortExecution, HandleExecute);
                hFunc(TEvKqpBuffer::TEvError, Handle);
                hFunc(NActors::NMon::TEvHttpInfo, HandleHttpInfo);
                IgnoreFunc(TEvents::TEvWakeup);
                IgnoreFunc(TEvInterconnect::TEvNodeConnected);
                default:
                    if (StreamingQuery && StreamingQuery->IsOwnEvent(*ev)) {
                        StreamingQuery->Handle(ev);
                        break;
                    }
                    UnexpectedEvent("ExecuteState", ev->GetTypeRewrite());
            }
        } catch (const yexception& e) {
            InternalError(e.what());
        } catch (const TMemoryLimitExceededException) {
            if (ReadOnlyTx) {
                RuntimeError(Ydb::StatusIds::PRECONDITION_FAILED, NYql::TIssues({NYql::TIssue(BuildMemoryLimitExceptionMessage())}));
            } else {
                RuntimeError(Ydb::StatusIds::UNDETERMINED, NYql::TIssues({NYql::TIssue(BuildMemoryLimitExceptionMessage())}));
            }
        }
        ReportEventElapsedTime();
    }

    void HandleExecute(TEvKqpNode::TEvStartKqpTasksResponse::TPtr& ev) {
        HandleStartKqpTasksResponse(ev);
        if (CurrentStateFunc() == &TThis::WaitShutdownState) {
            // A failed start can both initiate shutdown and report which tasks started.
            HandleShutdown(ev);
        }
    }

    void HandleExecute(TEvKqp::TEvAbortExecution::TPtr& ev) {
        if (IsCancelAfterAllowed(ev)) {
            TBase::HandleAbortExecution(ev);
        } else {
            YDB_LOG_DEBUG("Got TEvAbortExecution, but cancellation is not allowed",
                {"marker", "KQPDATA"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"sender", ev->Sender},
                {"traceId", TraceId()});
        }
    }

    void Handle(TEvKqpBuffer::TEvError::TPtr& ev) {
        auto& msg = *ev->Get();
        if (msg.Stats && Stats) {
            Stats->AddBufferStats(std::move(*msg.Stats));
        }
        TBase::HandleAbortExecution(msg.StatusCode, msg.Issues, false);
    }

private:
    bool IsReadOnlyTx() const {
        if (Request.LocksOp == ELocksOp::Commit || TxManager->GetTopicOperations().HasOperations()) {
            YQL_ENSURE(!Request.FlushEffects);
            return false;
        }

        for (const auto& tx : Request.Transactions) {
            for (const auto& stage : tx.Body->GetStages()) {
                if (stage.GetIsEffectsStage()) {
                    return false;
                }
            }
        }

        if (Request.FlushEffects) {
            return false;
        }

        return true;
    }

    bool WaitRequired() const {
        return SecretSnapshotRequired || ResourceSnapshotRequired
            || SaveScriptExternalEffectRequired || StreamingQueryPrepareRequired;
    }

    void HandleResolve(TEvDescribeSecretsResponse::TPtr& ev) {
        const auto& description = ev->Get()->Description;
        if (description.Status != Ydb::StatusIds::SUCCESS) {
            TBase::ReplyErrorAndDie(description.Status, description.Issues);
            return;
        }

        YQL_ENSURE(description.SecretValues.size() == SecretNames.size());
        for (size_t i = 0; i < SecretNames.size(); ++i) {
            TasksGraph.GetMeta().SecureParams.emplace(SecretNames[i], description.SecretValues[i]);
        }

        SecretSnapshotRequired = false;
        // SecureParams is now populated — streaming query preparation may need resolved tokens.
        if (StreamingQueryPrepareRequired) {
            StartStreamingQueryPrepare();
        }
        if (!WaitRequired()) {
            Execute();
        }
    }

    void HandleResolve(TEvPrivate::TEvResourcesSnapshot::TPtr& ev) {
        if (ev->Get()->Snapshot.empty()) {
            YDB_LOG_ERROR("Can not find default state storage group for database",
                {"marker", "KQPDATA"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"database", Database},
                {"traceId", TraceId()});
        }
        ResourcesSnapshot = std::move(ev->Get()->Snapshot);
        ResourceSnapshotRequired = false;
        if (!WaitRequired()) {
            Execute();
        }
    }

    void HandleResolve(TEvStreamingQueryPrepared::TPtr& ev) {
        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR("Streaming query preparation finished with error",
                {"marker", "KQPDATA"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"issues", ev->Get()->Issues.ToOneLineString()},
                {"traceId", TraceId()});
            ReplyErrorAndDie(ev->Get()->Status, ev->Get()->Issues);
            return;
        }

        StreamingQueryPrepareRequired = false;
        if (!WaitRequired()) {
            Execute();
        }
    }

    void HandleResolve(TEvSaveScriptExternalEffectResponse::TPtr& ev) {
        YQL_ENSURE(ev->Get()->Status == Ydb::StatusIds::SUCCESS, "failed to save script external effect with issues: " << ev->Get()->Issues.ToOneLineString());

        SaveScriptExternalEffectRequired = false;
        if (!WaitRequired()) {
            Execute();
        }
    }

    void DoExecute() {
        const auto& requestContext = GetUserRequestContext();
        CreateStreamingQueryController();

        auto scriptExternalEffect = NActors::MakeEventUnique<TEvSaveScriptExternalEffectRequest>(requestContext->CustomerSuppliedId);
        for (const auto& transaction : Request.Transactions) {
            for (const auto& secretName : transaction.Body->GetSecretNames()) {
                SecretSnapshotRequired = true;
                SecretNames.push_back(secretName);
            }
            for (const auto& stage : transaction.Body->GetStages()) {
                if (stage.SourcesSize() > 0 && stage.GetSources(0).GetTypeCase() == NKqpProto::TKqpSource::kExternalSource) {
                    ResourceSnapshotRequired = true;
                    HasExternalSources = true;
                }
                if (requestContext->CurrentExecutionId) {
                    for (const auto& sink : stage.GetSinks()) {
                        if (sink.GetTypeCase() == NKqpProto::TKqpSink::kExternalSink) {
                            SaveScriptExternalEffectRequired = true;
                            scriptExternalEffect->Description.Sinks.push_back(sink.GetExternalSink());
                        }
                    }
                }
            }
        }
        scriptExternalEffect->Description.SecretNames = SecretNames;
        StreamingQueryPrepareRequired = StreamingQuery && StreamingQuery->NeedsPrepare();

        if (!WaitRequired()) {
            return Execute();
        }
        if (SecretSnapshotRequired) {
            GetSecretsSnapshot();
        } else if (StreamingQueryPrepareRequired) {
            StartStreamingQueryPrepare();
        }
        if (ResourceSnapshotRequired) {
            GetResourcesSnapshot();
        }
        if (SaveScriptExternalEffectRequired) {
            SaveScriptExternalEffect(std::move(scriptExternalEffect));
        }
    }

    bool HasDmlOperationOnOlap(NKqpProto::TKqpPhyTx_EType queryType, const NKqpProto::TKqpPhyStage& stage) {
        if (queryType == NKqpProto::TKqpPhyTx::TYPE_DATA && !TasksGraph.GetMeta().AllowOlapDataQuery) {
            return true;
        }

        for (const auto& input : stage.GetInputs()) {
            if (input.GetTypeCase() == NKqpProto::TKqpPhyConnection::kStreamLookup) {
                return true;
            }
        }

        for (const auto &tableOp : stage.GetTableOps()) {
            if (tableOp.GetTypeCase() != NKqpProto::TKqpPhyTableOperation::kReadOlapRange) {
                return true;
            }
        }

        return false;
    }

    void Execute() {
        LWTRACK(KqpDataExecuterStartExecute, ResponseEv->Orbit, TxId);

        const auto& pool = GetUserRequestContext()->PoolId;
        if (Request.Transactions.size() == 1 && Request.Transactions.front().Body->GetVectorExecution()
                && (pool.empty() || pool == NResourcePool::DEFAULT_POOL_ID)) {
            if (Query) {
                VectorScheduling.emplace(NScheduler::TSchedulableOptions{.Query = Query, .IsSchedulable = true});
                VectorScheduling->RegisterForResume(SelfId());
            }
            Become(&TThis::VectorExecuteState);
            RunVectorWork(&TThis::PrepareVectorExecution);
        } else {
            ExecuteDq();
        }
    }

    void PrepareVectorExecution() {
        VectorExecution = TKqpVectorExecution::Prepare(Request, TasksGraph, GetUserRequestContext(), bool(BufferActorId));
        if (VectorExecution) {
            // The search actor resolves posting shards at runtime.
            TasksGraph.GetMeta().UnknownAffectedShardCount = true;
            ImmediateTx = GetSnapshot().IsValid() || (VectorExecution->IsHnswSearch()
                && AppData()->FeatureFlags.GetEnableHnswIndex());
            OnShardsResolve();
            return;
        }
        StopVectorScheduling();
        ExecuteDq();
    }

    void ExecuteDq() {
        if (Request.Transactions.size() == 1 && Request.Transactions.front().Body->GetVectorExecution()) {
            Counters->Counters->VectorSpecializedFallback->Inc();
        }

        // TODO: move graph restoration outside of executer
        if (StreamingQuery && Request.QueryPhysicalGraph) {
            Request.QueryPhysicalGraph = StreamingQuery->GetGraphToRestore(ResourcesSnapshot, TStagePredictor::GetUsableThreads());
        }
        const bool graphRestored = RestoreTasksGraph();

        NDq::TTxId dqTxId = TxId;
        if (GetUserRequestContext() && GetUserRequestContext()->StreamingQueryPath) {
            dqTxId = GetUserRequestContext()->StreamingQueryPath;
        }

        for (ui32 txIdx = 0; txIdx < Request.Transactions.size(); ++txIdx) {
            const auto& tx = Request.Transactions[txIdx];
            for (ui32 stageIdx = 0; stageIdx < tx.Body->StagesSize(); ++stageIdx) {
                const auto& stage = tx.Body->GetStages(stageIdx);
                auto& stageInfo = TasksGraph.GetStageInfo(TasksGraph.MakeStageId(txIdx, stageIdx));

                if (stageInfo.Meta.ShardKind == NSchemeCache::ETableKind::KindAsyncIndexTable) {
                    TMaybe<TString> error;

                    if (stageInfo.Meta.ShardKey->RowOperation != TKeyDesc::ERowOperation::Read) {
                        error = TStringBuilder() << "Non-read operations can't be performed on async index table"
                            << ": " << stageInfo.Meta.ShardKey->TableId;
                    } else if (Request.IsolationLevel != NKqpProto::ISOLATION_LEVEL_READ_STALE) {
                        error = TStringBuilder() << "Read operation can be performed on async index table"
                            << ": " << stageInfo.Meta.ShardKey->TableId << " only with StaleRO isolation level";
                    }

                    if (error) {
                        YDB_LOG_ERROR("Rejected operation on async index table",
                            {"marker", "KQPDATA"},
                            {"actorId", SelfId()},
                            {"txId", TxId},
                            {"ctx", *GetUserRequestContext()},
                            {"error", *error},
                            {"traceId", TraceId()});
                        ReplyErrorAndDie(Ydb::StatusIds::PRECONDITION_FAILED,
                            YqlIssue({}, NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED, *error));
                        return;
                    }
                }

                if ((stageInfo.Meta.IsOlap() && HasDmlOperationOnOlap(tx.Body->GetType(), stage))) {
                    auto error = TStringBuilder()
                        << "Data manipulation queries with column-oriented tables are supported only by API QueryService.";
                    YDB_LOG_ERROR("DML on column-oriented table is not supported via this API",
                        {"marker", "KQPDATA"},
                        {"actorId", SelfId()},
                        {"txId", TxId},
                        {"ctx", *GetUserRequestContext()},
                        {"error", error},
                        {"traceId", TraceId()});
                    ReplyErrorAndDie(Ydb::StatusIds::PRECONDITION_FAILED,
                        YqlIssue({}, NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED, error));
                    return;
                }

                if (!stage.GetStageControlPlaneActors().empty()) {
                    THashMap<TString, TString> secureParams;
                    TasksGraph.FillExternalSourceSecureParams(secureParams, stage);
                    for (const auto& [taskParam, controlPlaneSettings] : stage.GetStageControlPlaneActors()) {
                        YQL_ENSURE(stageInfo.Meta.ControlPlaneActors.emplace(taskParam, Register(AsyncIoFactory->CreateDqControlPlane({
                            .Type = controlPlaneSettings.GetType(),
                            .TxId = dqTxId,
                            .SecureParams = secureParams,
                        }))).second, "Duplicate control-plane actor task parameter: " << taskParam);
                    }
                }
            }
        }

        size_t sourceScanPartitionsCount = 0;

        if (!graphRestored) {
            sourceScanPartitionsCount = TasksGraph.BuildAllTasks({}, ResourcesSnapshot, Stats.get(), BuildPlacementParams(CanRunTasksLocally()));
        }

        TIssue validateIssue;
        if (!ValidateTasks(TasksGraph, EExecType::Data, TasksGraph.GetMeta().AllowWithSpilling, validateIssue)) {
            ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, validateIssue);
            return;
        }

        if (Stats) {
            Stats->Prepare();
        }

        TVector<ui64> computeTasks;

        for (const auto& task : TasksGraph.GetTasks()) {
            const auto& stageInfo = TasksGraph.GetStageInfo(task.StageId);
            if (stageInfo.Meta.IsSysView()) {
                computeTasks.emplace_back(task.Id);
            }
        }

        if (computeTasks.size() > Request.MaxComputeActors) {
            YDB_LOG_NOTICE("Too many compute actors",
                {"marker", "KQPDATA"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"count", computeTasks.size()},
                {"traceId", TraceId()});
            ReplyErrorAndDie(Ydb::StatusIds::PRECONDITION_FAILED,
                YqlIssue({}, TIssuesIds::KIKIMR_PRECONDITION_FAILED, TStringBuilder()
                    << "Requested too many execution units: " << computeTasks.size()));
            return;
        }

        ui32 shardsLimit = Request.MaxAffectedShards;
        if (i64 msc = (i64) Request.MaxShardCount; msc > 0) {
            shardsLimit = std::min(shardsLimit, (ui32) msc);
        }

        // Even if total number of affected shards may be unknown - check the known shards count against limit.
        const size_t shards = sourceScanPartitionsCount;

        if (shardsLimit > 0 && shards > shardsLimit) {
            YDB_LOG_WARN("Too many affected shards",
                {"marker", "KQPDATA"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"datashardTasks", shards},
                {"limit", shardsLimit},
                {"traceId", TraceId()});
            Counters->TxProxyMon->TxResultError->Inc();
            ReplyErrorAndDie(Ydb::StatusIds::PRECONDITION_FAILED,
                YqlIssue({}, TIssuesIds::KIKIMR_PRECONDITION_FAILED, TStringBuilder()
                    << "Affected too many shards: " << shards));
            return;
        }

        // Single-shard datashard transactions are always immediate
        ImmediateTx = (TxManager->GetTopicOperations().GetSize() + sourceScanPartitionsCount) <= 1
                    && !TasksGraph.GetMeta().UnknownAffectedShardCount
                    && !HasOlapTable;

        switch (Request.IsolationLevel) {
            // OnlineRO with AllowInconsistentReads = true
            case NKqpProto::ISOLATION_LEVEL_INCONSISTENT_ONLINE_RO:
                YQL_ENSURE(ReadOnlyTx);
                TasksGraph.GetMeta().AllowInconsistentReads = true;
                ImmediateTx = true;
                break;

            default:
                break;
        }

        if ((ReadOnlyTx || Request.FlushEffects) && GetSnapshot().IsValid()) {
            // Snapshot reads are always immediate
            // Uncommitted writes are executed without coordinators, so they can be immediate
            ImmediateTx = true;
        }

        ComputeTasks = std::move(computeTasks);
        TasksGraph.GetMeta().UseFollowers = GetUseFollowers();

        // TODO: use coroutines here.
        if (Request.SaveQueryPhysicalGraph) {
            SavePhysicalGraph();
        } else {
            OnShardsResolve();
        }
    }

    void SavePhysicalGraph() {
        YQL_ENSURE(Request.Transactions.size() == 1);

        if (!Request.QueryPhysicalGraph) {
            const auto preparedQuery = Request.Transactions[0].Body->GetPreparedQuery();
            YQL_ENSURE(preparedQuery);
            NKikimrKqp::TQueryPhysicalGraph physicalGraph;
            *physicalGraph.MutablePreparedQuery() = *preparedQuery;
            physicalGraph.SetCompiledWithPgCompatibilityDisabled(Request.CompiledWithPgCompatibilityDisabled);
            TasksGraph.PersistTasksGraphInfo(physicalGraph);
            Request.QueryPhysicalGraph = std::make_shared<NKikimrKqp::TQueryPhysicalGraph>(std::move(physicalGraph));
        }

        const auto runScriptActorId = GetUserRequestContext()->RunScriptActorId;
        Y_ENSURE(runScriptActorId);
        this->Send(runScriptActorId, NActors::NewEvent<TEvSaveScriptPhysicalGraphRequest>(*Request.QueryPhysicalGraph));
        Become(&TKqpDataExecuter::WaitResolveState);
    }

    void HandleResolve(TEvSaveScriptPhysicalGraphResponse::TPtr& ev) {
        // TODO: replace with coroutine to flawlessly break executer workflow without additional states.
        YQL_ENSURE(ev->Get()->Status == Ydb::StatusIds::SUCCESS, "failed to save script physical graph with issues: " << ev->Get()->Issues.ToOneLineString());
        OnShardsResolve();
    }

    void HandleResolve(TEvKqpExecuter::TEvTableResolveStatus::TPtr& ev) {
        if (TasksGraph.GetMeta().StreamResult || TasksGraph.GetMeta().AllowOlapDataQuery) {
            for (const auto& [stageId, stageInfo] : TasksGraph.GetStagesInfo()) {
                if (stageInfo.Meta.IsOlap()) {
                    HasOlapTable = true;
                    ResourceSnapshotRequired = true;
                }
            }
        }

        auto resolveStatus = TBase::HandleResolve(ev);

        if (resolveStatus == ERROR) {
            return;
        }

        if (IsEnabledReadsMerge()) {
            for (const auto& [stageId, stageInfo] : TasksGraph.GetStagesInfo()) {
                const auto& stage = stageInfo.Meta.GetStage(stageInfo.Id);
                if (stage.SourcesSize() > 0 && stage.GetSources(0).GetTypeCase() == NKqpProto::TKqpSource::kReadRangesSource) {
                    HasDatashardSourceScan = true;
                }

                if (stage.SourcesSize() > 0 && stage.GetSources(0).GetTypeCase() == NKqpProto::TKqpSource::kFullTextSource) {
                    HasDatashardSourceScan = true;
                }
            }

            if (HasDatashardSourceScan) {
                TSet<ui64> shardIds;

                for (const auto& [stageId, stageInfo] : TasksGraph.GetStagesInfo()) {
                    YQL_ENSURE(stageId == stageInfo.Id);
                    const auto& stage = stageInfo.Meta.GetStage(stageInfo.Id);
                    if (stage.SourcesSize() > 0 && stage.GetSources(0).GetTypeCase() == NKqpProto::TKqpSource::kReadRangesSource) {
                        const auto& partitions = stageInfo.Meta.PrunedPartitions.at(0);
                        for (const auto& [shardId, _] : partitions) {
                            shardIds.insert(shardId);
                        }
                    }
                }

                if (shardIds.size() <= 1) {
                    HasDatashardSourceScan = false; // nothing to merge
                }
            }
        }

        if (resolveStatus == CONTINUE) {
            DoExecute();
        }
    }

    void HandleResolve(NShardResolver::TEvShardsResolveStatus::TPtr& ev) {
        if (TBase::HandleResolve(ev)) {
            DoExecute();
        }
    }

    void OnShardsResolve() {
        if (const auto* search = FindSnapshotlessHnswSearch()) {
            BuildPlanner();
            // An older remote worker may lack the shared-snapshot fallback.
            // Only defer the snapshot after admitting the query on this node.
            if (Planner->TryReserveLocalCompute()) {
                ContinueExecute(/* snapshotDeferredForLocalHnswSearch */ true);
                return;
            }

            const auto& posting = search->GetPostingTable();
            const auto& tableId = posting.GetTableId();
            HnswSnapshotTable = TTableId(tableId.GetOwnerId(), tableId.GetTableId(), posting.GetSchemaVersion());
            if (Database.empty()) {
                Become(&TKqpDataExecuter::WaitSnapshotState);
                NavigateSnapshotPath(*HnswSnapshotTable, /* databasePath */ false);
            } else {
                AcquireSnapshot(Database);
            }
            return;
        }

        if (ForceAcquireSnapshot()) {
            AcquireSnapshot(Database);
            return;
        }

        ContinueExecute();
    }

private:
    void AcquireSnapshot(const TString& database) {
        ExecuterStateSpan = MakeQueryPhaseTraceSpan(TWilsonKqp::DataExecuterAcquireSnapshot,
            ExecuterSpan.GetTraceId(), {
                .Name = "Acquire snapshot",
                .Phase = "Snapshot",
                .ActorType = "TKqpDataExecuter",
                .Component = "KqpExecuter.Prepare",
                .PeerActorType = "TLongTxService",
            });
        if (HnswSnapshotTable && !IsIn(TableIdsForSnapshot, *HnswSnapshotTable)) {
            TableIdsForSnapshot.push_back(*HnswSnapshotTable);
        }
        Send(NLongTxService::MakeLongTxServiceID(SelfId().NodeId()),
            NActors::NewEvent<NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot>(
                database, TableIdsForSnapshot, GetUserRequestContext()->SessionId),
            0, 0, ExecuterStateSpan.GetTraceId());

        YDB_LOG_TRACE("Create temporary mvcc snapshot, become WaitSnapshotState",
            {"marker", "KQPDATA"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"traceId", TraceId()});
        Become(&TKqpDataExecuter::WaitSnapshotState);
    }

    void NavigateSnapshotPath(const TTableId& id, bool databasePath) {
        auto request = std::make_unique<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = AppData()->DomainsInfo->GetDomain()->Name;
        auto& entry = request->ResultSet.emplace_back();
        entry.TableId = id;
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
        entry.Operation = databasePath ? NSchemeCache::TSchemeCacheNavigate::OpPath : NSchemeCache::TSchemeCacheNavigate::OpTable;
        entry.ShowPrivatePath = true;
        entry.RedirectRequired = false;
        Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(request.release()), 0, databasePath);
    }

    void HandleSnapshotPath(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& request = *ev->Get()->Request;
        const auto* entry = request.ResultSet.empty() ? nullptr : &request.ResultSet.front();
        const bool databasePath = ev->Cookie;
        if (request.ErrorCount || !entry || (databasePath ? entry->Path.empty() : !entry->DomainInfo)) {
            NYql::TIssues issues;
            issues.AddIssue("Cannot resolve the database for the HNSW posting read");
            ReplyErrorAndDie(Ydb::StatusIds::SCHEME_ERROR, issues);
            return;
        }
        if (databasePath) {
            AcquireSnapshot(CanonizePath(entry->Path));
        } else {
            NavigateSnapshotPath(TTableId(entry->DomainInfo->DomainKey), /* databasePath */ true);
        }
    }

    STATEFN(WaitSnapshotState) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(NLongTxService::TEvLongTxService::TEvAcquireReadSnapshotResult, Handle);
                hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleSnapshotPath);
                hFunc(TEvKqp::TEvAbortExecution, HandleAbortExecution);
                hFunc(TEvKqpBuffer::TEvError, Handle);
                IgnoreFunc(TEvents::TEvWakeup);
                default:
                    UnexpectedEvent("WaitSnapshotState", ev->GetTypeRewrite());
            }
        } catch (const TMemoryLimitExceededException&) {
            RuntimeError(Ydb::StatusIds::PRECONDITION_FAILED, NYql::TIssues({NYql::TIssue(BuildMemoryLimitExceptionMessage())}));
        } catch (const yexception& e) {
            InternalError(e.what());
        }
        ReportEventElapsedTime();
    }

    void Handle(NLongTxService::TEvLongTxService::TEvAcquireReadSnapshotResult::TPtr& ev) {
        auto* msg = ev->Get();

        if (GetUserRequestContext()->IsStreamingQuery) {
            // Streaming queries are long-running: the snapshot must not be pinned
            // for their whole lifetime. Reads at the acquired step stay valid via
            // the datashard KeepSnapshotTimeout grace window and are executed
            // right away.
            msg->SnapshotHandle = NKqp::TSnapshotHandle();
        }

        YDB_LOG_TRACE("Read snapshot result",
            {"marker", "KQPDATA"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"status", msg->Status},
            {"step", msg->Snapshot.Step},
            {"snapshotTxId", msg->Snapshot.TxId},
            {"traceId", TraceId()});

        if (msg->Status != Ydb::StatusIds::SUCCESS) {
            ExecuterStateSpan.EndError(TStringBuilder() << Ydb::StatusIds::StatusCode_Name(msg->Status));
            ReplyErrorAndDie(msg->Status, msg->Issues);
            return;
        }
        ExecuterStateSpan.EndOk();

        SetSnapshot(msg->Snapshot.Step, msg->Snapshot.TxId);
        if (HnswSnapshotTable) {
            HnswSnapshotHandle = std::move(msg->SnapshotHandle);
        }
        ImmediateTx = true;

        ContinueExecute();
    }

    using TVectorWork = void (TThis::*)();

    void RunVectorWork(TVectorWork work) {
        // Preparation can lead straight to Start if the transaction already has
        // a snapshot. Nested work then shares the current CPU reservation.
        if (!VectorScheduling || VectorScheduling->IsExecuting()) {
            (this->*work)();
            return;
        }
        if (auto delay = VectorScheduling->TryStartExecution(TMonotonic::Now())) {
            PendingVectorWork = work;
            Schedule(*delay, NScheduler::TSchedulableTask::GetResumeEvent().release());
            return;
        }
        Y_DEFER {
            if (VectorScheduling) {
                VectorScheduling->StopExecution();
            }
        };
        (this->*work)();
    }

    void StopVectorScheduling() {
        PendingVectorWork = nullptr;
        if (VectorScheduling && (VectorScheduling->IsExecuting() || VectorScheduling->IsThrottled())) {
            VectorScheduling->StopExecution();
        }
        VectorScheduling.reset();
    }

    void StartVectorExecution() {
        ExecuterStateSpan = MakeQueryPhaseTraceSpan(TWilsonKqp::DataExecuterRunTasks,
            ExecuterSpan.GetTraceId(), {
                .Name = "Vector search",
                .Phase = "VectorSearch",
                .Component = "VectorExecution",
            }, NWilson::EFlags::AUTO_END);
        if (auto failure = VectorExecution->Start(SelfId(), *AsyncIoFactory, GetSnapshot(),
                Request.QuerySpanId, ExecuterStateSpan.GetTraceId(), Query)) {
            ExecuterStateSpan.EndError(*failure);
            VectorExecution.reset();
            StopVectorScheduling();
            ExecuteDq();
            return;
        }
        ResponseEv->InitTxResult(Request.Transactions.front().Body);
        Counters->Counters->VectorSpecializedStarted->Inc();
        Become(&TKqpDataExecuter::VectorExecuteState);
        ScheduleVectorStats();
        PollVectorExecution();
    }

    STATEFN(VectorExecuteState) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(IDqComputeActorAsyncInput::TEvNewAsyncInputDataArrived, HandleVectorInput);
                hFunc(IDqComputeActorAsyncInput::TEvAsyncInputError, HandleVectorError);
                hFunc(TEvents::TEvWakeup, HandleVectorWakeup);
                hFunc(TEvKqp::TEvAbortExecution, HandleAbortExecution);
                hFunc(TEvKqpBuffer::TEvError, Handle);
                IgnoreFunc(TEvKqpExecuter::TEvStreamDataAck);
                default:
                    UnexpectedEvent("VectorExecuteState", ev->GetTypeRewrite());
            }
        } catch (const TMemoryLimitExceededException&) {
            RuntimeError(Ydb::StatusIds::PRECONDITION_FAILED, NYql::TIssues({NYql::TIssue("Vector execution memory limit exceeded")}));
        } catch (const yexception& e) {
            InternalError(e.what());
        }
        ReportEventElapsedTime();
    }

    void HandleVectorInput(IDqComputeActorAsyncInput::TEvNewAsyncInputDataArrived::TPtr&) {
        if (!PendingVectorWork) {
            RunVectorWork(&TThis::PollVectorExecution);
        }
    }

    void HandleVectorError(IDqComputeActorAsyncInput::TEvAsyncInputError::TPtr& ev) {
        RuntimeError(NYql::NDq::DqStatusToYdbStatus(ev->Get()->FatalCode), ev->Get()->Issues);
    }

    void ScheduleVectorStats() {
        if (StatsReportingSettings.CollectCurrentQueryStats) {
            Schedule(GetUserRequestContext()->CurrentQueryStatsInterval, new TEvents::TEvWakeup());
        }
    }

    void HandleVectorWakeup(TEvents::TEvWakeup::TPtr& ev) {
        if (NScheduler::TSchedulableTask::IsResumeEvent(ev)) {
            if (auto work = std::exchange(PendingVectorWork, nullptr)) {
                VectorScheduling->NotifyResumed(ev->Sender != SelfId());
                RunVectorWork(work);
            }
            return;
        }
        auto report = Stats->TakeCurrentStats();
        VectorExecution->FillCurrentStats(report.Stats);
        Send(Target, new TEvKqpExecuter::TEvCurrentExecutionStats(std::move(report)));
        ScheduleVectorStats();
    }

    void PollVectorExecution() {
        NYql::NDq::TDqSerializedBatch result;
        if (!VectorExecution->Poll(result)) {
            return;
        }
        Stats->ResultRows += result.RowCount();
        Stats->ResultBytes += result.Size();
        auto& txResult = ResponseEv->TxResults.front();
        if (TasksGraph.GetMeta().StreamResult && txResult.IsStream && txResult.QueryResultIndex.Defined()
                && !Request.IsTrailingResultsAllowed()) {
            TVector<NYql::NDq::TDqSerializedBatch> batches;
            batches.emplace_back(std::move(result));
            SendStreamData(txResult, std::move(batches), Max<ui32>(), 1, true);
        } else {
            ResponseEv->TakeResult(0, std::move(result));
            txResult.HasTrailingResult = TasksGraph.GetMeta().StreamResult && txResult.IsStream
                && txResult.QueryResultIndex.Defined();
        }
        Counters->Counters->VectorSpecializedCompleted->Inc();
        Finalize();
    }

    using TDatashardTxs = THashMap<ui64, NKikimrTxDataShard::TKqpTransaction*>;
    using TEvWriteTxs = THashMap<ui64, NKikimrDataEvents::TEvWrite*>;
    using TTopicTabletTxs = NTopic::TTopicOperationTransactions;

    void ContinueExecute(bool snapshotDeferredForLocalHnswSearch = false) {
        if (VectorExecution) {
            Become(&TThis::VectorExecuteState);
            RunVectorWork(&TThis::StartVectorExecution);
            return;
        }
        TasksGraph.GetMeta().UseFollowers = snapshotDeferredForLocalHnswSearch || GetUseFollowers();
        OnEmptyResult();

        StartStreamingQueryActors();
        ExecuterStateSpan = MakeQueryPhaseTraceSpan(TWilsonKqp::DataExecuterRunTasks,
            ExecuterSpan.GetTraceId(), {
                .Name = "Run tasks",
                .Phase = "RunTasks",
                .Component = "DqExecution",
            }, NWilson::EFlags::AUTO_END);

        if (!ExecuteTasks()) {
            return;
        }

        if (CheckExecutionComplete()) {
            return;
        }

        YDB_LOG_DEBUG("Become ExecuteState",
            {"marker", "KQPDATA"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"currentState", CurrentStateFuncName()},
            {"immediate", true},
            {"traceId", TraceId()});
        Become(&TKqpDataExecuter::ExecuteState);
    }

    [[nodiscard]] bool ExecuteTasks() {
        auto lockTxId = Request.AcquireLocksTxId;
        if (lockTxId.Defined() && *lockTxId == 0) {
            lockTxId = TxId;
            LockHandle = TLockHandle(TxId, TActivationContext::ActorSystem(), AppData()->TimeProvider->Now());
        }

        LWTRACK(KqpDataExecuterStartTasksAndTxs, ResponseEv->Orbit, TxId, ComputeTasks.size());

        TasksGraph.GetMeta().SinglePartitionOptAllowed = !HasOlapTable && !TasksGraph.GetMeta().UnknownAffectedShardCount && !HasExternalSources;
        TasksGraph.GetMeta().MayRunTasksLocally = CanRunTasksLocally();

        bool isSubmitSuccessful = BuildPlannerAndSubmitTasks();
        if (!isSubmitSuccessful) {
            return false;
        }

        YDB_LOG_INFO("Total tasks",
            {"marker", "KQPDATA"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"totalTasks", TasksGraph.GetTasks().size()},
            {"readOnly", ReadOnlyTx},
            {"immediate", ImmediateTx},
            {"pendingComputeTasks", Planner ? Planner->GetPendingComputeTasks().size() : 0},
            {"useFollowers", TasksGraph.GetMeta().UseFollowers},
            {"traceId", TraceId()});

        // error
        YDB_LOG_TRACE("Updating channels after the creation of compute actors",
            {"marker", "KQPDATA"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"traceId", TraceId()});
        Y_ENSURE(Planner);
        THashMap<TActorId, THashSet<ui64>> updates;
        for (ui64 taskId : ComputeTasks) {
            const auto& task = TasksGraph.GetTask(taskId);
            if (task.ComputeActorId) {
                Planner->CollectTaskChannelsUpdates(task, updates);
            }
        }
        Planner->PropagateChannelsUpdates(updates);

        return true;
    }

    void Shutdown() override {
        if (Planner) {
            Planner->BeginShutdown();
            if (Planner->GetPendingComputeTasks().empty() && Planner->GetPendingComputeActors().empty()) {
                YDB_LOG_INFO("Shutdown immediately - nothing to wait",
                    {"marker", "KQPDATA"},
                    {"actorId", SelfId()},
                    {"txId", TxId},
                    {"ctx", *GetUserRequestContext()},
                    {"traceId", TraceId()});
                PassAway();
            } else {
                this->Become(&TThis::WaitShutdownState);
                YDB_LOG_INFO("Waiting for shutdown",
                    {"marker", "KQPDATA"},
                    {"actorId", SelfId()},
                    {"txId", TxId},
                    {"ctx", *GetUserRequestContext()},
                    {"pendingTasks", Planner->GetPendingComputeTasks().size()},
                    {"pendingComputeActors", Planner->GetPendingComputeActors().size()},
                    {"traceId", TraceId()});
                TActivationContext::Schedule(WaitCAStatsTimeout, new IEventHandle(SelfId(), SelfId(), new TEvents::TEvPoison));
            }
        } else {
            PassAway();
        }
    }

    void PassAway() override {
        // Stop same-mailbox reads before the base releases transaction holders
        // and the cached descriptor referenced by the specialized coordinator.
        StopVectorScheduling();
        if (VectorExecution) {
            VectorExecution->FinishStats(*Stats);
        }
        VectorExecution.reset();
        auto totalTime = TInstant::Now() - StartTime;
        Counters->Counters->DataTxTotalTimeHistogram->Collect(totalTime.MilliSeconds());

        // TxProxyMon compatibility
        Counters->TxProxyMon->TxTotalTimeHgram->Collect(totalTime.MilliSeconds());
        Counters->TxProxyMon->TxExecuteTimeHgram->Collect(totalTime.MilliSeconds());

        Send(MakePipePerNodeCacheID(false), NActors::NewEvent<TEvPipeCache::TEvUnlink>(0));

        if (TasksGraph.GetMeta().UseFollowers) {
            Send(MakePipePerNodeCacheID(true), NActors::NewEvent<TEvPipeCache::TEvUnlink>(0));
        }

        TBase::PassAway();
    }

    STATEFN(WaitShutdownState) {
        switch(ev->GetTypeRewrite()) {
            hFunc(TEvDqCompute::TEvState, HandleShutdown);
            hFunc(TEvDqCompute::TEvNodeState, HandleShutdown);
            IgnoreFunc(TEvKqp::TEvSendCsScanStats);
            hFunc(TEvKqpNode::TEvStartKqpTasksResponse, HandleShutdown);
            hFunc(TEvents::TEvUndelivered, HandleShutdown);
            hFunc(TEvPrivate::TEvRetry, HandleShutdown);
            hFunc(TEvInterconnect::TEvNodeDisconnected, HandleShutdown);
            hFunc(TEvents::TEvPoison, HandleShutdown);
            hFunc(TEvDq::TEvAbortExecution, HandleShutdown);
            IgnoreFunc(TEvents::TEvWakeup);
            default:
                YDB_LOG_ERROR("Unexpected event while waiting for shutdown",
                    {"marker", "KQPDATA"},
                    {"actorId", SelfId()},
                    {"txId", TxId},
                    {"ctx", *GetUserRequestContext()},
                    {"eventType", ev->GetTypeName()},
                    {"traceId", TraceId()});
        }
    }

    void HandleShutdown(TEvDqCompute::TEvState::TPtr& ev) {
        if (HandleComputeStats(ev) && Planner->GetPendingComputeActors().contains(ev->Sender)) {
            AbortLateComputeActor(ev->Sender);
        }
        TryFinishShutdown();
    }

    void HandleShutdown(TEvDqCompute::TEvNodeState::TPtr&) {
        TryFinishShutdown();
    }

    void HandleShutdown(TEvKqpNode::TEvStartKqpTasksResponse::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        if (record.GetTxId() != TxId) {
            return;
        }

        for (const auto& task : record.GetStartedTasks()) {
            const auto computeActor = ActorIdFromProto(task.GetActorId());
            if (Planner->AcknowledgeCA(task.GetTaskId(), computeActor, nullptr)) {
                AbortLateComputeActor(computeActor);
            }
        }
        for (const auto& task : record.GetNotStartedTasks()) {
            Planner->TaskNotStarted(task.GetTaskId());
        }
        TryFinishShutdown();
    }

    void HandleShutdown(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == TEvKqpNode::TEvStartKqpTasksRequest::EventType) {
            Planner->RequestNotStarted(ev->Cookie);
            TryFinishShutdown();
        }
    }

    void HandleShutdown(TEvPrivate::TEvRetry::TPtr& ev) {
        Planner->RequestNotStarted(ev->Get()->RequestId);
        TryFinishShutdown();
    }

    void AbortLateComputeActor(const TActorId& computeActor) {
        const auto status = ResponseEv->Record.GetResponse().GetStatus();
        Send(computeActor, new TEvKqp::TEvAbortExecution(YdbStatusToDqStatus(status), "Terminate execution"));
    }

    void TryFinishShutdown() {
        if (Planner->GetPendingComputeTasks().empty() && Planner->GetPendingComputeActors().empty()) {
            FillLocksFromExtraData();
            PassAway();
        }
    }

    void HandleShutdown(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
        const auto nodeId = ev->Get()->NodeId;
        YDB_LOG_NOTICE("Node has disconnected while shutdown",
            {"marker", "KQPDATA"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"nodeId", nodeId},
            {"traceId", TraceId()});

        YQL_ENSURE(Planner);

        for (const auto& task : TasksGraph.GetTasks()) {
            // TODO: is Meta.NodeId assigned real NodeId where task is executed?
            if (task.Meta.ExpectedNodeId == nodeId && !task.Meta.Completed) {
                if (task.ComputeActorId) {
                    Planner->CompletedCA(task.Id, task.ComputeActorId);
                } else {
                    Planner->TaskNotStarted(task.Id);
                }
            }
        }

        TryFinishShutdown();
    }

    void HandleShutdown(TEvents::TEvPoison::TPtr& ev) {
        // Self-poison means timeout - don't wait anymore.
        YDB_LOG_INFO("Timed out on waiting for Compute Actors to finish - forcing shutdown",
            {"marker", "KQPDATA"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"sender", ev->Sender},
            {"traceId", TraceId()});

        if (ev->Sender == SelfId()) {
            FillLocksFromExtraData();
            PassAway();
        }
    }

    void HandleShutdown(TEvDq::TEvAbortExecution::TPtr& ev) {
        auto statusCode = NYql::NDq::DqStatusToYdbStatus(ev->Get()->Record.GetStatusCode());

        // TODO(ISSUE-12128): if wait stats timeout is less than 1% of the original query timeout, then still wait for stats.

        // In case of external timeout the response is already sent to the client - no need to wait for stats.
        if (statusCode == Ydb::StatusIds::TIMEOUT) {
            FillLocksFromExtraData();
            YDB_LOG_INFO("External timeout while waiting for Compute Actors to finish - forcing shutdown",
                {"marker", "KQPDATA"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"sender", ev->Sender},
                {"traceId", TraceId()});
            PassAway();
        }
    }

    void StartStreamingQueryActors() {
        if (!StreamingQuery) {
            return;
        }

        const auto actors = StreamingQuery->Start(Request.QueryPhysicalGraph, TasksGraph);
        StreamingQueryNodesManagerId = actors.NodesManager;
        CheckpointCoordinatorId = actors.CheckpointCoordinator;
        TasksGraph.GetMeta().AllowCheckpoints = static_cast<bool>(CheckpointCoordinatorId);
    }

private:
    void ReplyTxStateUnknown(ui64 shardId) {
        auto message = TStringBuilder() << "Tx state unknown for shard " << shardId << ", txid " << TxId;
        if (ReadOnlyTx) {
            auto issue = YqlIssue({}, TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE);
            issue.AddSubIssue(new TIssue(message));
            issue.GetSubIssues()[0]->SetCode(NKikimrIssues::TIssuesIds::TX_STATE_UNKNOWN, TSeverityIds::S_ERROR);
            ReplyErrorAndDie(Ydb::StatusIds::UNAVAILABLE, issue);
        } else {
            auto issue = YqlIssue({}, TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN);
            issue.AddSubIssue(new TIssue(message));
            issue.GetSubIssues()[0]->SetCode(NKikimrIssues::TIssuesIds::TX_STATE_UNKNOWN, TSeverityIds::S_ERROR);
            ReplyErrorAndDie(Ydb::StatusIds::UNDETERMINED, issue);
        }
    }

    void FillLocksFromExtraData() {
        auto addLocks = [this](const ui64 taskId, const auto& data) {
            if (data.GetData().template Is<NKikimrTxDataShard::TEvKqpInputActorResultInfo>()) {
                NKikimrTxDataShard::TEvKqpInputActorResultInfo info;
                YQL_ENSURE(data.GetData().UnpackTo(&info), "Failed to unpack settings");
                NDataIntegrity::LogIntegrityTrails("InputActorResult", Request.UserTraceId, TxId, info, TlsActivationContext->AsActorContext());
                ui64 deferredVictimSpanId = info.HasDeferredVictimQuerySpanId()
                    ? info.GetDeferredVictimQuerySpanId() : 0;
                const auto& task = TasksGraph.GetTask(taskId);
                const auto& stageInfo = TasksGraph.GetStageInfo(task.StageId);
                THashMap<ui64, TShardMeta> shardMetas;
                for (const auto& shardInfo : info.GetShardPartitioningInfo()) {
                    // A lookup may resolve a different table from the stage's sink.
                    // Keep the table id supplied by the actor that resolved these borders.
                    shardMetas.emplace(shardInfo.GetShardId(), ToShardMeta(shardInfo));
                }
                for (const auto& lock : info.GetLocks()) {
                    const bool isOlap = stageInfo.Meta.TableKind == ETableKind::Olap;
                    ShardIdToTableInfo->Add(lock.GetDataShard(), isOlap, stageInfo.Meta.TablePath);

                    // Partitioning metadata is shipped by the input actor for the
                    // shards it sent EvLocks to; other shards (e.g. locked by plain
                    // reads) are registered without it.
                    if (const auto* meta = shardMetas.FindPtr(lock.GetDataShard())) {
                        YDB_LOG_ENSURE(Request.IsolationLevel == NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW);
                        // Older producers omit the table id from partitioning metadata.
                        const auto& pathId = meta->PathId ? meta->PathId : stageInfo.Meta.TableId.PathId;
                        TxManager->AddShard(lock.GetDataShard(), isOlap, stageInfo.Meta.TablePath, pathId, *meta);
                        TxManager->AddAction(lock.GetDataShard(), IKqpTransactionManager::EAction::PESSIMISTIC_LOCK | IKqpTransactionManager::EAction::READ, Request.QuerySpanId);
                    } else {
                        TxManager->AddShard(lock.GetDataShard(), isOlap, stageInfo.Meta.TablePath);
                        TxManager->AddAction(lock.GetDataShard(), IKqpTransactionManager::EAction::READ);
                    }
                    TxManager->AddLock(lock.GetDataShard(), lock, Request.QuerySpanId, deferredVictimSpanId);
                }

                if (!BatchOperationSettings.Empty() && info.HasBatchOperationMaxKey()) {
                    if (ResponseEv->BatchOperationMaxKeys.empty()) {
                        for (auto keyId : info.GetBatchOperationKeyIds()) {
                            ResponseEv->BatchOperationKeyIds.push_back(keyId);
                        }
                    }

                    ResponseEv->BatchOperationMaxKeys.emplace_back(info.GetBatchOperationMaxKey());
                }
                // Collect deferred breaker info for TLI logging at SessionActor level
                {
                    const auto& traceIds = info.GetDeferredBreakerQuerySpanIds();
                    const auto& nodeIds = info.GetDeferredBreakerNodeIds();
                    for (int i = 0; i < traceIds.size(); ++i) {
                        ResponseEv->DeferredBreakers.push_back({
                            traceIds[i],
                            i < nodeIds.size() ? nodeIds[i] : 0u
                        });
                    }
                }
            } else if (data.GetData().template Is<NKikimrKqp::TEvKqpOutputActorResultInfo>()) {
                NKikimrKqp::TEvKqpOutputActorResultInfo info;
                YQL_ENSURE(data.GetData().UnpackTo(&info), "Failed to unpack settings");
                NDataIntegrity::LogIntegrityTrails("OutputActorResult", Request.UserTraceId, TxId, info, TlsActivationContext->AsActorContext());
                for (const auto& lock : info.GetLocks()) {
                    const auto& task = TasksGraph.GetTask(taskId);
                    const auto& stageInfo = TasksGraph.GetStageInfo(task.StageId);
                    ShardIdToTableInfo->Add(lock.GetDataShard(), stageInfo.Meta.TableKind == ETableKind::Olap, stageInfo.Meta.TablePath);
                    YQL_ENSURE(stageInfo.Meta.TableKind == ETableKind::Olap);
                    IKqpTransactionManager::TActionFlags flags = IKqpTransactionManager::EAction::WRITE;
                    if (info.GetHasRead()) {
                        flags |= IKqpTransactionManager::EAction::READ;
                    }

                    // At current time don't add shard partitioning metadata here. (Read Committed doesn't work for OLAP.)
                    TxManager->AddShard(lock.GetDataShard(), stageInfo.Meta.TableKind == ETableKind::Olap, stageInfo.Meta.TablePath);
                    TxManager->AddAction(lock.GetDataShard(), flags, Request.QuerySpanId);
                    TxManager->AddLock(lock.GetDataShard(), lock, Request.QuerySpanId);
                }
            }
        };

        for (auto& [_, extraData] : ExtraData) {
            for (const auto& source : extraData.Data.GetSourcesExtraData()) {
                addLocks(extraData.TaskId, source);
            }
            for (const auto& transform : extraData.Data.GetInputTransformsData()) {
                addLocks(extraData.TaskId, transform);
            }
            for (const auto& sink : extraData.Data.GetSinksExtraData()) {
                addLocks(extraData.TaskId, sink);
            }
            if (extraData.Data.HasComputeExtraData()) {
                addLocks(extraData.TaskId, extraData.Data.GetComputeExtraData());
            }
        }
    }

    void CreateStreamingQueryController() {
        if (!FederatedQuerySetup || !FederatedQuerySetup->StreamingQueryControllerFactory) {
            return;
        }

        bool hasPqSources = false;
        for (const auto& transaction : Request.Transactions) {
            hasPqSources |= transaction.Body->GetHasPqSources();
        }

        StreamingQuery = FederatedQuerySetup->StreamingQueryControllerFactory->Create({
            .ExecuterId = SelfId(),
            .TxId = TxId,
            .Database = Database,
            .UserToken = UserToken,
            .UserRequestContext = GetUserRequestContext(),
            .KqpCounters = Counters->Counters->GetKqpCounters(),
            .Graph = Request.QueryPhysicalGraph,
            .SaveGraph = Request.SaveQueryPhysicalGraph,
            .HasPqSources = hasPqSources,
        });
    }

    void StartStreamingQueryPrepare() {
        THashMap<TString, TString> secureParams;
        for (const auto& transaction : Request.Transactions) {
            for (const auto& stage : transaction.Body->GetStages()) {
                TasksGraph.FillExternalSourceSecureParams(secureParams, stage);
            }
        }
        StreamingQuery->StartPrepare(CollectPqSources(Request.Transactions, Database), std::move(secureParams));
    }

private:

    TShardIdToTableInfoPtr ShardIdToTableInfo;
    TVector<NKikimr::TTableId> TableIdsForSnapshot;
    std::optional<TTableId> HnswSnapshotTable;
    TSnapshotHandle HnswSnapshotHandle;

    bool HasExternalSources = false;
    bool SecretSnapshotRequired = false;
    bool ResourceSnapshotRequired = false;
    bool SaveScriptExternalEffectRequired = false;
    bool StreamingQueryPrepareRequired = false;

    const bool ReadOnlyTx;
    bool ImmediateTx = false;

    std::unique_ptr<TKqpVectorExecution> VectorExecution;
    std::optional<NScheduler::TSchedulableBase> VectorScheduling;
    TVectorWork PendingVectorWork = nullptr;
    TInstant FirstPrepareReply;
    TInstant LastPrepareReply;

    bool HasPersistentChannels = false;

    TVector<ui64> ComputeTasks;

    // Lock handle for a newly acquired lock
    TLockHandle LockHandle;

    const TDuration WaitCAStatsTimeout;

    NKikimrConfig::TQueryServiceConfig QueryServiceConfig;
};

} // namespace

IActor* CreateKqpDataExecuter(IKqpGateway::TExecPhysicalRequest&& request, const TString& database, const TIntrusiveConstPtr<NACLib::TUserToken>& userToken,
    NFormats::TFormatsSettings formatsSettings, TKqpRequestCounters::TPtr counters, const TExecuterConfig& executerConfig,
    NYql::NDq::IDqAsyncIoFactory::TPtr asyncIoFactory, const TActorId& creator,
    const TIntrusivePtr<TUserRequestContext>& userRequestContext,
    const std::optional<TKqpFederatedQuerySetup>& federatedQuerySetup, const TGUCSettings::TPtr& GUCSettings,
    TPartitionPrunerConfig partitionPrunerConfig, const TShardIdToTableInfoPtr& shardIdToTableInfo,
    const IKqpTransactionManagerPtr& txManager, const TActorId bufferActorId,
    TMaybe<NBatchOperations::TSettings> batchOperationSettings, const NKikimrConfig::TQueryServiceConfig& queryServiceConfig,
    std::shared_ptr<NYql::NDq::IDqChannelService> channelService, bool useKqpTasksGraphV2,
    TVector<NKikimr::TTableId> tableIdsForSnapshot)
{
    return new TKqpDataExecuter(std::move(request), database, userToken, std::move(formatsSettings), counters, executerConfig,
        std::move(asyncIoFactory), creator, userRequestContext, federatedQuerySetup, GUCSettings,
        std::move(partitionPrunerConfig), shardIdToTableInfo, txManager, bufferActorId, std::move(batchOperationSettings), queryServiceConfig,
        channelService, useKqpTasksGraphV2, std::move(tableIdsForSnapshot));
}

} // namespace NKqp
} // namespace NKikimr
