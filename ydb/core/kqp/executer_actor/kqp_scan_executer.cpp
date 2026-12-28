#include "kqp_executer.h"
#include "kqp_executer_impl.h"
#include "kqp_tasks_graph.h"
#include "kqp_tasks_validate.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/client/minikql_compile/db_key_resolver.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/compute_actor/kqp_compute_actor.h>
#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/kqp/predictor/kqp_predictor.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/kqp/opt/kqp_query_plan.h>
#include <ydb/core/ydb_convert/ydb_convert.h>

#include <ydb/library/yql/dq/runtime/dq_columns_resolve.h>
#include <ydb/library/yql/dq/tasks/dq_connection_builder.h>
#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_EXECUTER

namespace NKikimr {
namespace NKqp {

using namespace NYql;
using namespace NYql::NDq;

namespace {

class TKqpScanExecuter : public TKqpExecuterBase<TKqpScanExecuter, EExecType::Scan> {
    using TBase = TKqpExecuterBase<TKqpScanExecuter, EExecType::Scan>;
    std::optional<TLlvmSettings> LlvmSettings;
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_EXECUTER_ACTOR;
    }

    TKqpScanExecuter(IKqpGateway::TExecPhysicalRequest&& request, const TString& database,
        const TIntrusiveConstPtr<NACLib::TUserToken>& userToken,
        NFormats::TFormatsSettings formatsSettings,
        TKqpRequestCounters::TPtr counters,
        const TExecuterConfig& executerConfig,
        NYql::NDq::IDqAsyncIoFactory::TPtr asyncIoFactory,
        const TIntrusivePtr<TUserRequestContext>& userRequestContext,
        const std::optional<TKqpFederatedQuerySetup>& federatedQuerySetup, const TGUCSettings::TPtr& GUCSettings,
        const std::optional<TLlvmSettings>& llvmSettings,
        std::shared_ptr<NYql::NDq::IDqChannelService> channelService,
        const IKqpTransactionManagerPtr& txManager,
        bool useKqpTasksGraphV2)
        : TBase(std::move(request), std::move(asyncIoFactory), federatedQuerySetup, GUCSettings, {}, database,
            userToken, std::move(formatsSettings), counters, executerConfig,
            userRequestContext, TWilsonKqp::ScanExecuter, "ScanExecuter",
            {}, txManager, Nothing(), channelService, useKqpTasksGraphV2)
        , LlvmSettings(llvmSettings)
    {
        YQL_ENSURE(Request.Transactions.size() == 1);
        YQL_ENSURE(Request.LocksOp == ELocksOp::Unspecified);
        YQL_ENSURE(Request.IsolationLevel == NKqpProto::ISOLATION_LEVEL_UNDEFINED);
        YQL_ENSURE(Request.Snapshot.IsValid());
    }

    bool GetSimplifiedUseFollowers() const {
        return false;
    }

public:
    STATEFN(WaitResolveState) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvKqpExecuter::TEvTableResolveStatus, HandleResolve);
                hFunc(NShardResolver::TEvShardsResolveStatus, HandleResolve);
                hFunc(TEvPrivate::TEvResourcesSnapshot, HandleResolve);
                hFunc(TEvDescribeSecretsResponse, HandleResolve);
                hFunc(TEvKqp::TEvAbortExecution, HandleAbortExecution);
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
    TString CurrentStateFuncName() const override {
        const auto& func = CurrentStateFunc();
        if (func == &TThis::ExecuteState) {
            return "ExecuteState";
        } else if (func == &TThis::WaitResolveState) {
            return "WaitResolveState";
        } else {
            return TBase::CurrentStateFuncName();
        }
    }

    STATEFN(ExecuteState) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvDqCompute::TEvState, HandleComputeState);
                hFunc(TEvDqCompute::TEvNodeState, HandleNodeState);
                hFunc(TEvKqp::TEvSendCsScanStats, HandleCsScanStats);
                hFunc(TEvDqCompute::TEvChannelData, HandleChannelData);    // from CA
                hFunc(TEvDqCompute::TEvResumeExecution, HandleResultData); // from Fast Channels
                hFunc(TEvKqpExecuter::TEvStreamDataAck, HandleStreamAck);
                hFunc(TEvKqp::TEvAbortExecution, HandleAbortExecution);
                hFunc(TEvents::TEvUndelivered, HandleUndelivered);
                hFunc(TEvPrivate::TEvRetry, HandleRetry);
                hFunc(TEvKqpNode::TEvStartKqpTasksResponse, HandleStartKqpTasksResponse);
                IgnoreFunc(TEvKqpNode::TEvCancelKqpTasksResponse);
                hFunc(TEvInterconnect::TEvNodeDisconnected, HandleDisconnected);
                hFunc(NActors::NMon::TEvHttpInfo, HandleHttpInfo);
                IgnoreFunc(TEvInterconnect::TEvNodeConnected);
                default:
                    UnexpectedEvent("ExecuteState", ev->GetTypeRewrite());
            }
        } catch (const yexception& e) {
            InternalError(e.what());
        } catch (const TMemoryLimitExceededException&) {
            RuntimeError(Ydb::StatusIds::PRECONDITION_FAILED, NYql::TIssues({NYql::TIssue(BuildMemoryLimitExceptionMessage())}));
        }
        ReportEventElapsedTime();
    }

private:
    void HandleResolve(TEvKqpExecuter::TEvTableResolveStatus::TPtr& ev) {
        if (TBase::HandleResolve(ev) == CONTINUE) {
            GetResourcesSnapshot();
        }
    }

    void HandleResolve(NShardResolver::TEvShardsResolveStatus::TPtr& ev) {
        if (!TBase::HandleResolve(ev)) return;
        GetResourcesSnapshot();
    }

    void HandleResolve(TEvPrivate::TEvResourcesSnapshot::TPtr& ev) {
        if (ev->Get()->Snapshot.empty()) {
            YDB_LOG_ERROR("Can not find default state storage group for database",
                {"marker", "KQPSCAN"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"database", Database},
                {"traceId", TraceId()});
        }

        ResourcesSnapshot = std::move(ev->Get()->Snapshot);
        const auto& names = Request.Transactions.front().Body->GetSecretNames();
        if (!names.empty()) {
            SecretNames.assign(names.begin(), names.end());
            GetSecretsSnapshot();
            return;
        }
        Execute();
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
        Execute();
    }

    void Execute() {
        LWTRACK(KqpScanExecuterStartExecute, ResponseEv->Orbit, TxId);

        for (ui32 txIdx = 0; txIdx < Request.Transactions.size(); ++txIdx) {
            const auto& tx = Request.Transactions[txIdx];
            for (ui32 stageIdx = 0; stageIdx < tx.Body->StagesSize(); ++stageIdx) {
                const auto& stage = tx.Body->GetStages(stageIdx);
                Y_DEBUG_ABORT_UNLESS(!stage.GetIsEffectsStage());
            }
        }

        // Scan queries never take the data-query "run locally" path, so mayRunTasksLocally is false.
        TasksGraph.BuildAllTasks(LlvmSettings, ResourcesSnapshot, Stats.get(), BuildPlacementParams(false));
        OnEmptyResult();

        TIssue validateIssue;
        if (!ValidateTasks(TasksGraph, EExecType::Scan, TasksGraph.GetMeta().AllowWithSpilling, validateIssue)) {
            TBase::ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, validateIssue);
            return;
        }

        if (Stats) {
            Stats->Prepare();
        }

        ui32 nShardScans = 0;
        TVector<ui64> computeTasks;

        // calc stats
        for (const auto& task : TasksGraph.GetTasks()) {
            const auto& stageInfo = TasksGraph.GetStageInfo(task.StageId);

            if (task.Meta.ExpectedNodeId || stageInfo.Meta.IsSysView()) {
                // TODO: YQL_ENSURE(task.Meta.Type == TTaskMeta::TTaskType::Scan);
                // Task with source
                if (!task.Meta.Reads) {
                    continue;
                }

                nShardScans += task.Meta.Reads->size();
                if (Stats) {
                    for(const auto& read: *task.Meta.Reads) {
                        Stats->AffectedShards.insert(read.ShardId);
                    }
                }

            }
        }

        if (TasksGraph.GetTasks().size() > Request.MaxComputeActors) {
            // LOG_N("Too many compute actors: computeTasks=" << computeTasks.size() << ", scanTasks=" << nScanTasks);
            YDB_LOG_NOTICE("Too many compute actors",
                {"marker", "KQPSCAN"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"totalTasks", TasksGraph.GetTasks().size()},
                {"traceId", TraceId()});
            TBase::ReplyErrorAndDie(Ydb::StatusIds::PRECONDITION_FAILED,
                YqlIssue({}, TIssuesIds::KIKIMR_PRECONDITION_FAILED, TStringBuilder()
                    << "Requested too many execution units: " << TasksGraph.GetTasks().size()));
            return;
        }

        YDB_LOG_DEBUG("TotalShardScans",
            {"marker", "KQPSCAN"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"count", nShardScans},
            {"traceId", TraceId()});

        ExecuterStateSpan = MakeQueryPhaseTraceSpan(TWilsonKqp::ScanExecuterRunTasks,
            ExecuterSpan.GetTraceId(), {
                .Name = "Run tasks",
                .Phase = "RunTasks",
                .Component = "DqExecution",
            }, NWilson::EFlags::AUTO_END);

        if (!ExecuteScanTx()) {
            return;
        }

        if (CheckExecutionComplete()) {
            return;
        }

        Become(&TKqpScanExecuter::ExecuteState);
    }

public:

    void Finalize() {
        YQL_ENSURE(!AlreadyReplied);
        AlreadyReplied = true;

        ResponseEv->Record.MutableResponse()->SetStatus(Ydb::StatusIds::SUCCESS);
        EndQueryTraceSpan(ExecuterStateSpan, Ydb::StatusIds::SUCCESS);

        LWTRACK(KqpScanExecuterFinalize, ResponseEv->Orbit, TxId, LastTaskId, LastComputeActorId, ResponseEv->ResultsSize());

        PassAway();
    }

private:
    [[nodiscard]] bool ExecuteScanTx() {
        if (!BuildPlannerAndSubmitTasks()) {
            return false;
        }

        LWTRACK(KqpScanExecuterStartTasksAndTxs, ResponseEv->Orbit, TxId, Planner->GetUnassignedTasksCount(), Planner->GetUnassignedTasksCount());
        return true;
    }

private:
    void ReplyErrorAndDie(Ydb::StatusIds::StatusCode status,
        google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage>* issues) override
    {
        if (Planner) {
            if (!Planner->GetPendingComputeTasks().empty()) {
                YDB_LOG_DEBUG("Terminate pending resources request",
                    {"marker", "KQPSCAN"},
                    {"actorId", SelfId()},
                    {"txId", TxId},
                    {"ctx", *GetUserRequestContext()},
                    {"status", Ydb::StatusIds::StatusCode_Name(status)},
                    {"traceId", TraceId()});

                auto ev = MakeHolder<TEvKqpNode::TEvCancelKqpTasksRequest>();
                ev->Record.SetTxId(TxId);
                ev->Record.SetReason(Ydb::StatusIds::StatusCode_Name(status));

                Send(MakeKqpNodeServiceID(SelfId().NodeId()), ev.Release());
            }
        }

        TBase::ReplyErrorAndDie(status, issues);
    }

    void PassAway() override {
        auto totalTime = TInstant::Now() - StartTime;
        Counters->Counters->ScanTxTotalTimeHistogram->Collect(totalTime.MilliSeconds());

        TBase::PassAway();
    }
};

} // namespace

IActor* CreateKqpScanExecuter(IKqpGateway::TExecPhysicalRequest&& request, const TString& database,
    const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, NFormats::TFormatsSettings formatsSettings, TKqpRequestCounters::TPtr counters,
    const TExecuterConfig& executerConfig, NYql::NDq::IDqAsyncIoFactory::TPtr asyncIoFactory,
    const TIntrusivePtr<TUserRequestContext>& userRequestContext,
    const std::optional<TKqpFederatedQuerySetup>& federatedQuerySetup, const TGUCSettings::TPtr& GUCSettings,
    const std::optional<TLlvmSettings>& llvmSettings, std::shared_ptr<NYql::NDq::IDqChannelService> channelService,
    const IKqpTransactionManagerPtr& txManager, bool useKqpTasksGraphV2)
{
    return new TKqpScanExecuter(std::move(request), database, userToken, std::move(formatsSettings),
        counters, executerConfig, std::move(asyncIoFactory), userRequestContext,
        federatedQuerySetup, GUCSettings, llvmSettings, channelService, txManager, useKqpTasksGraphV2);
}

} // namespace NKqp
} // namespace NKikimr
