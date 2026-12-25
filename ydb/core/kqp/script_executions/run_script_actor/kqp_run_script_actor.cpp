#include "kqp_run_script_actor.h"
#include "kqp_run_script_actor_impl.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/fq/libs/common/util.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/events/script_executions.h>
#include <ydb/core/kqp/common/kqp_timeouts.h>
#include <ydb/core/kqp/common/pg_policy/pg_policy.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/script_executions/common/kqp_script_executions.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/protos/table_service_config.pb.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/yql/providers/pq/proto/dq_io.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/string.h>
#include <util/string/builder.h>
#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/minikql/mkql_node_visitor.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <exception>
#include <forward_list>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_EXECUTER

namespace NKikimr::NKqp {

bool CanRunSavedGraphWithoutPg(const NKikimrKqp::TQueryPhysicalGraph& graph) {
    if (graph.GetCompiledWithPgCompatibilityDisabled()) {
        return true;
    }

    const auto hasPgKeyRange = [](const NKqpProto::TKqpPhyKeyRange& range) {
        const auto hasPgLiteral = [](const NKqpProto::TKqpPhyValue& value) {
            return value.HasLiteralValue() && value.GetLiteralValue().type().has_pg_type();
        };
        return AnyOf(range.GetFrom().GetValues(), hasPgLiteral) || AnyOf(range.GetTo().GetValues(), hasPgLiteral);
    };

    THashSet<TStringBuf> checkedPrograms;
    const auto hasPg = [&](const auto& program) {
        const auto& raw = program.GetRaw();
        if (raw.empty() || !checkedPrograms.insert(raw).second) {
            return false;
        }

        NMiniKQL::TScopedAlloc alloc(__LOCATION__);
        NMiniKQL::TTypeEnvironment env(alloc);
        const auto root = NMiniKQL::DeserializeRuntimeNode(raw, env);
        NMiniKQL::TExploringNodeVisitor visitor;
        visitor.Walk(root.GetNode(), env);
        return AnyOf(visitor.GetNodes(), [](const NMiniKQL::TNode* node) {
            const auto* type = node->GetType();
            if (type->IsType()) {
                return static_cast<const NMiniKQL::TType*>(node)->IsPg();
            }
            return type->IsCallable() && IsPgCallable(static_cast<const NMiniKQL::TCallableType*>(type)->GetName());
        });
    };

    for (const auto& tx : graph.GetPreparedQuery().GetPhysicalQuery().GetTransactions()) {
        for (const auto& stage : tx.GetStages()) {
            for (const auto& source : stage.GetSources()) {
                if ((source.HasReadRangesSource() && hasPgKeyRange(source.GetReadRangesSource().GetKeyRange())) ||
                    (source.HasSysViewSource() && hasPgKeyRange(source.GetSysViewSource().GetKeyRange()))) {
                    return false;
                }
            }
            for (const auto& op : stage.GetTableOps()) {
                if (op.HasReadRange() && hasPgKeyRange(op.GetReadRange().GetKeyRange())) {
                    return false;
                }
            }
            if (hasPg(stage.GetProgram())) {
                return false;
            }
        }
    }
    for (const auto& task : graph.GetTasks()) {
        if (hasPg(task.GetDqTask().GetProgram())) {
            return false;
        }
    }
    return true;
}

namespace {

using namespace NPrivate;

class TRunScriptActor final: public NActors::TActorWithExceptionHandler<TActorBootstrapped<TRunScriptActor>> {
    struct TSessionState {
        bool WaitCreation = false;
        bool SessionOpen = false;

        void Close(const TActorIdentity& actor, const TScriptExecutionContext& ctx) {
            if (!SessionOpen) {
                return;
            }

            auto ev = std::make_unique<TEvKqp::TEvCloseSessionRequest>();
            ev->Record.MutableRequest()->SetSessionId(ctx.UserRequestContext->SessionId);
            actor.Send(MakeKqpProxyID(actor.NodeId()), ev.release());
            SessionOpen = false;
        }
    };

    struct TActorState {
        bool WaitStop = false;
        TActorId Id;

        void Stop(const TActorIdentity& actor) {
            if (!Id || WaitStop) {
                return;
            }

            actor.Send(Id, new TEvents::TEvPoison());
            WaitStop = true;
        }
    };

public:
    static constexpr char ActorName[] = "KQP_RUN_SCRIPT_ACTOR";

    TRunScriptActor(
        const NKikimrKqp::TEvQueryRequest& request, TKqpRunScriptActorSettings&& settings, NKikimrConfig::TQueryServiceConfig queryServiceConfig)
        : Ctx(CreateExecutionContext(request, settings, queryServiceConfig))
        , QueryRequest(CreateQueryRequest(request, settings, queryServiceConfig))
        , QueryServiceConfig(std::move(queryServiceConfig))
        , TraceId(std::move(settings.TraceId))
    {
    }

    void Bootstrap() {
        YDB_LOG_INFO_CTX(TActivationContext::AsActorContext(), "Bootstrap",
            {"logPrefix", LogPrefix()},
            {"streamingDisposition", (Ctx->UserRequestContext->StreamingDisposition ? Ctx->UserRequestContext->StreamingDisposition->DebugString() : "null")},
            {"checkpointInterval", Ctx->UserRequestContext->CheckpointInterval ? ToString(*Ctx->UserRequestContext->CheckpointInterval) : "null"});
        Become(&TThis::StateFuncCreating);
    }

private:
    static TScriptExecutionContext::TPtr CreateExecutionContext(const NKikimrKqp::TEvQueryRequest& request,
        const TKqpRunScriptActorSettings& settings, const NKikimrConfig::TQueryServiceConfig& queryServiceConfig) {
        const auto& traceId = request.GetTraceId();
        auto userRequestContext =
            MakeIntrusive<TUserRequestContext>(traceId, settings.Database, /* SessionId*/ "",   // Will be set after session creation
                settings.ExecutionId, settings.CustomerSuppliedId ? settings.CustomerSuppliedId : traceId,
                TActorId{}   // Will be set in actor bootstrap
            );
        userRequestContext->IsStreamingQuery = settings.SaveQueryPhysicalGraph;
        userRequestContext->CheckpointId = settings.CheckpointId;
        userRequestContext->StreamingQueryPath = settings.StreamingQueryPath;
        userRequestContext->WatermarkLateEventsPolicy = settings.WatermarkLateEventsPolicy;
        userRequestContext->StreamingDisposition = settings.StreamingDisposition;
        userRequestContext->CurrentExecutionGeneration = settings.LeaseGeneration;
        userRequestContext->CheckpointInterval = settings.CheckpointInterval;

        return std::make_shared<TScriptExecutionContext>(TScriptExecutionContext{
            .UserRequestContext = std::move(userRequestContext),
            .Counters = settings.Counters,
            .LeaseGeneration = settings.LeaseGeneration,
            .LeaseDuration = settings.LeaseDuration,
            .ResultsTtl = settings.ResultsTtl,
            .Timeout = GetQueryTimeout(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT, request.GetRequest().GetTimeoutMs(), {}, queryServiceConfig,
                settings.DisableDefaultTimeout),
        });
    }

    static std::unique_ptr<TEvKqp::TEvQueryRequest> CreateQueryRequest(const NKikimrKqp::TEvQueryRequest& request,
        const TKqpRunScriptActorSettings& settings, const NKikimrConfig::TQueryServiceConfig& queryServiceConfig) {
        auto ev = std::make_unique<TEvKqp::TEvQueryRequest>();
        ev->Record = request;
        ev->SetSaveQueryPhysicalGraph(settings.SaveQueryPhysicalGraph);
        ev->DisablePgCompatibility = settings.DisablePgCompatibility;
        ev->SetDisableDefaultTimeout(settings.DisableDefaultTimeout);

        if (settings.PhysicalGraph) {
            ev->SetQueryPhysicalGraph(std::move(*settings.PhysicalGraph));
        }

        if (request.GetRequest().GetCollectStats() >= Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL) {
            ev->SetProgressStatsPeriod(settings.ProgressStatsPeriod ? settings.ProgressStatsPeriod
                                                                    : TDuration::MilliSeconds(queryServiceConfig.GetProgressStatsPeriodMs()));
        }

        return ev;
    }

    bool OnUnhandledException(const std::exception& e) final {
        Finish(Ydb::StatusIds::INTERNAL_ERROR, TStringBuilder() << "Got unexpected exception: " << e.what());
        return true;
    }

    // Wait notification that script execution metadata was stored into `script_executions` table
    STRICT_STFUNC(StateFuncCreating,
        sFunc(TEvents::TEvWakeup, HandleCreatingFinished);
        sFunc(TEvents::TEvPoison, HandleCreatingFailed);
        hFunc(TEvKqp::TEvCancelScriptExecutionRequest, HandleCancellation);
        hFunc(TEvCheckAliveRequest, HandleCheckAlive);
    )

    void HandleCreatingFinished() {
        CreationFinished = true;

        if (FinishInfo.IsFinished()) {
            YDB_LOG_NOTICE_CTX(TActivationContext::AsActorContext(), "Script execution metadata saved after failure, continue finishing",
                {"logPrefix", LogPrefix()});
            Finish();   // Continue finishing
            return;
        }

        // Explicit starts choose the policy before creating the execution. A retry
        // chooses it after acquiring its lease, before creating a session.
        const auto& physicalGraph = QueryRequest->GetQueryPhysicalGraph();
        if (physicalGraph && !QueryRequest->DisablePgCompatibility.has_value()) {
            const bool disablePgCompatibility = AppData()->FeatureFlags.GetDisablePgCompatibility();
            QueryRequest->DisablePgCompatibility = disablePgCompatibility;
            if (disablePgCompatibility && !CanRunSavedGraphWithoutPg(*physicalGraph)) {
                Finish(Ydb::StatusIds::UNSUPPORTED, "PostgreSQL compatibility is disabled for the saved plan");
                return;
            }
        }

        YDB_LOG_INFO_CTX(TActivationContext::AsActorContext(), "Script execution metadata saved, creating new session",
            {"logPrefix", LogPrefix()});
        Become(&TThis::StateFuncInitialize);

        ScriptLeaseWatcherActor.Id = RegisterWithSameMailbox(CreateScriptLeaseWatcherActor(Ctx));
        YDB_LOG_INFO_CTX(TActivationContext::AsActorContext(), "Started script lease watcher actor",
            {"logPrefix", LogPrefix()},
            {"scriptLeaseWatcherActor", ScriptLeaseWatcherActor.Id});

        auto ev = std::make_unique<TEvKqp::TEvCreateSessionRequest>();
        ev->Record.SetTraceId(Ctx->UserRequestContext->TraceId);
        ev->Record.MutableRequest()->SetDatabase(Ctx->UserRequestContext->Database);
        Send(MakeKqpProxyID(SelfId().NodeId()), ev.release());
        SessionState.WaitCreation = true;
    }

    void HandleCreatingFailed() {
        if (!CreationFinished) {
            // Failed to save script execution entry into database
            YDB_LOG_WARN_CTX(TActivationContext::AsActorContext(), "Failed to save script execution entry",
                {"logPrefix", LogPrefix()});
            PassAway();
        } else {
            Finish(Ydb::StatusIds::INTERNAL_ERROR, "Failed to save script execution entry");
        }
    }

    void HandleCancellation(TEvKqp::TEvCancelScriptExecutionRequest::TPtr& ev) {
        YDB_LOG_INFO_CTX(TActivationContext::AsActorContext(), "Got cancel request",
            {"logPrefix", LogPrefix()},
            {"sender", ev->Sender});

        CancelRequests.emplace_front(std::move(ev));

        if (!FinishInfo.IsSuccess()) {
            Finish(Ydb::StatusIds::CANCELLED);
        }
    }

    void HandleCheckAlive(TEvCheckAliveRequest::TPtr& ev) {
        YDB_LOG_WARN_CTX(TActivationContext::AsActorContext(), "Lease was expired in database",
            {"logPrefix", LogPrefix()},
            {"sender", ev->Sender});
        Send(ev->Sender, new TEvCheckAliveResponse());
    }

    // Create new kqp session
    STRICT_STFUNC(StateFuncInitialize,
        hFunc(TEvKqp::TEvCreateSessionResponse, HandleCreateSession);
        hFunc(TEvRunScriptPrivate::TEvScriptLeaseWatcherFinished, HandleLeaseWatcherFinished);
        hFunc(TEvKqp::TEvCancelScriptExecutionRequest, HandleCancellation);
        hFunc(TEvCheckAliveRequest, HandleCheckAlive);
    )

    void HandleCreateSession(TEvKqp::TEvCreateSessionResponse::TPtr& ev) {
        SessionState.WaitCreation = false;

        const auto& record = ev->Get()->Record;
        if (const auto status = record.GetYdbStatus(); status != Ydb::StatusIds::SUCCESS) {
            const auto resourceExhausted = record.GetResourceExhausted();
            YDB_LOG_ERROR_CTX(TActivationContext::AsActorContext(), "Create new session failed",
                {"logPrefix", LogPrefix()},
                {"status", status},
                {"resourceExhausted", resourceExhausted});

            auto error = TStringBuilder() << "Create new session failed with " << status;

            if (resourceExhausted) {
                Finish(Ydb::StatusIds::OVERLOADED, error << " (resource exhausted)");
            } else {
                Finish(Ydb::StatusIds::INTERNAL_ERROR, error);
            }

            return;
        }

        SessionState.SessionOpen = true;
        const auto& session = record.GetResponse();
        Ctx->UserRequestContext->SessionId = session.GetSessionId();
        QueryRequest->Record.MutableRequest()->SetSessionId(Ctx->UserRequestContext->SessionId);

        if (FinishInfo.IsFinished()) {
            YDB_LOG_NOTICE_CTX(TActivationContext::AsActorContext(), "Session created after finish, continue finishing",
                {"logPrefix", LogPrefix()});
            Finish();
            return;
        }

        if (session.GetNodeId() != SelfId().NodeId()) {
            YDB_LOG_ERROR_CTX(TActivationContext::AsActorContext(), "New session started on unexpected node",
                {"logPrefix", LogPrefix()},
                {"node", session.GetNodeId()});
            Finish(Ydb::StatusIds::INTERNAL_ERROR, TStringBuilder() << "Session created on wrong node " << session.GetNodeId()
                                                                    << ", expected local session on node " << SelfId().NodeId());
            return;
        }

        Become(&TThis::StateFuncExecute);

        const auto& physicalGraph = QueryRequest->GetQueryPhysicalGraph();
        ScriptResultHandlerActor.Id = RegisterWithSameMailbox(
            CreateScriptResultHandlerActor(Ctx, physicalGraph ? std::optional(*physicalGraph) : std::nullopt, QueryServiceConfig));
        YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "Started query",
            {"logPrefix", LogPrefix()},
            {"scriptResultHandlerActor", ScriptResultHandlerActor.Id},
            {"hasPhysicalGraph", (physicalGraph ? "YES" : "NO")});

        Ctx->UserRequestContext->RunScriptActorId = ScriptResultHandlerActor.Id;
        QueryRequest->SetUserRequestContext(
            MakeIntrusive<TUserRequestContext>(*Ctx->UserRequestContext));   // Make copy of context, because it may be changed
        ActorIdToProto(ScriptResultHandlerActor.Id, QueryRequest->Record.MutableRequestActorId());
        Send(MakeKqpProxyID(SelfId().NodeId()), QueryRequest.release(), 0, 0, NWilson::TTraceId(TraceId));
    }

    void HandleLeaseWatcherFinished(TEvRunScriptPrivate::TEvScriptLeaseWatcherFinished::TPtr& ev) {
        ScriptLeaseWatcherActor.Id = {};

        if (const auto status = ev->Get()->Status; status != Ydb::StatusIds::SUCCESS || !FinishInfo.IsFinished()) {
            const auto& issues = ev->Get()->Issues;
            YDB_LOG_ERROR_CTX(TActivationContext::AsActorContext(), "Got lease watcher fail",
                {"logPrefix", LogPrefix()},
                {"sender", ev->Sender},
                {"status", status},
                {"issues", issues.ToOneLineString()});
            Finish(
                status == Ydb::StatusIds::SUCCESS ? Ydb::StatusIds::INTERNAL_ERROR : status, AddRootIssue("Script lease watcher error", issues));
        } else {
            YDB_LOG_INFO_CTX(TActivationContext::AsActorContext(), "Got lease watcher finish",
                {"logPrefix", LogPrefix()},
                {"sender", ev->Sender});
            Finish();
        }
    }

    // Wait query execution
    STRICT_STFUNC(StateFuncExecute,
        IgnoreFunc(TEvKqp::TEvCloseSessionResponse);
        hFunc(TEvKqp::TEvQueryResponse, HandleExecute);
        hFunc(TEvRunScriptPrivate::TEvScriptLeaseWatcherFinished, HandleLeaseWatcherFinished);
        hFunc(TEvRunScriptPrivate::TEvScriptResultHandlerFinished, HandleResultHandlerFinished);
        hFunc(TEvKqp::TEvCancelScriptExecutionRequest, HandleCancellation);
        hFunc(TEvCheckAliveRequest, HandleCheckAlive);
    )

    void HandleExecute(TEvKqp::TEvQueryResponse::TPtr& ev) {
        if (!ScriptResultHandlerActor.Id) {
            const auto& record = ev->Get()->Record;
            const auto& response = record.GetResponse();
            NYql::TIssues issues;
            NYql::IssuesFromMessage(response.GetQueryIssues(), issues);
            YDB_LOG_WARN_CTX(TActivationContext::AsActorContext(), "Ignored query response, execution already finished",
                {"logPrefix", LogPrefix()},
                {"sender", ev->Sender},
                {"status", record.GetYdbStatus()},
                {"issues", issues.ToOneLineString()});
            return;
        }

        YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "Forward query response to result handler",
            {"logPrefix", LogPrefix()},
            {"sender", ev->Sender});
        Forward(ev, ScriptResultHandlerActor.Id);
    }

    void HandleResultHandlerFinished(TEvRunScriptPrivate::TEvScriptResultHandlerFinished::TPtr& ev) {
        ScriptResultHandlerActor.Id = {};

        if (const auto status = ev->Get()->Status; status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR_CTX(TActivationContext::AsActorContext(), "Got result handler fail",
                {"logPrefix", LogPrefix()},
                {"sender", ev->Sender},
                {"status", status},
                {"issues", ev->Get()->Issues.ToOneLineString()});
        } else {
            YDB_LOG_INFO_CTX(TActivationContext::AsActorContext(), "Got result handler finish",
                {"logPrefix", LogPrefix()},
                {"sender", ev->Sender});
        }

        ExecutionInfo = std::move(ev->Get()->Info);
        Finish(ev->Get()->Status, std::move(ev->Get()->Issues));
    }

    // Wait query finalization
    STRICT_STFUNC(StateFuncFinalize,
        IgnoreFunc(TEvKqp::TEvCloseSessionResponse);
        IgnoreFunc(TEvKqp::TEvQueryResponse); // Ignored because result handler either not started or already finished
        sFunc(TEvents::TEvWakeup, HandleCreatingFinished);
        sFunc(TEvents::TEvPoison, HandleCreatingFailed);
        hFunc(TEvKqp::TEvCreateSessionResponse, HandleCreateSession);
        hFunc(TEvScriptExecutionFinished, HandleFinalize);
        hFunc(TEvKqp::TEvCancelScriptExecutionRequest, HandleCancellation);
        hFunc(TEvCheckAliveRequest, HandleCheckAlive);
    )

    void HandleFinalize(TEvScriptExecutionFinished::TPtr& ev) {
        auto guard = PassAwayGuard();

        const auto status = ev->Get()->Status;
        const auto& issues = ev->Get()->Issues;
        const auto& info = ev->Get()->Info;
        if (status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR_CTX(TActivationContext::AsActorContext(), "Got script execution finalization fail",
                {"logPrefix", LogPrefix()},
                {"finalize", ev->Sender},
                {"status", status},
                {"issues", ev->Get()->Issues.ToOneLineString()});
        } else {
            YDB_LOG_INFO_CTX(TActivationContext::AsActorContext(), "Got script execution finalization finish",
                {"logPrefix", LogPrefix()},
                {"finalize", ev->Sender},
                {"finished", info.AlreadyStopped},
                {"exists", info.ExecutionEntryExists});
        }

        const auto alreadyStopped = info.AlreadyStopped || FinishInfo.IsSuccess();

        for (auto& request : CancelRequests) {
            Send(request->Sender,
                new TEvKqp::TEvCancelScriptExecutionResponse(status,
                    {
                        .ExecutionEntryExists = info.ExecutionEntryExists,
                        .AlreadyStopped = alreadyStopped,
                    }, issues), /* flags */ 0, request->Cookie);
        }

        YDB_LOG_INFO_CTX(TActivationContext::AsActorContext(), "Exit",
            {"logPrefix", LogPrefix()},
            {"finishStatus", FinishInfo.Status.value_or(Ydb::StatusIds::STATUS_CODE_UNSPECIFIED)},
            {"issues", FinishInfo.Issues.ToOneLineString()},
            {"transientIssues", FinishInfo.TransientIssues.ToOneLineString()});
    }

    void Finish() {
        Finish(Ydb::StatusIds::SUCCESS);
    }

    void Finish(const Ydb::StatusIds::StatusCode status, const TString& message) {
        Finish(status, { NYql::TIssue(message) });
    }

    void Finish(const Ydb::StatusIds::StatusCode status, NYql::TIssues issues = {}) {
        if (status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR_CTX(TActivationContext::AsActorContext(), "Finish with error",
                {"logPrefix", LogPrefix()},
                {"status", status},
                {"issues", issues.ToOneLineString()});
        } else if (!FinishInfo.IsFailed()) {
            YDB_LOG_INFO_CTX(TActivationContext::AsActorContext(), "Finish successfully",
                {"logPrefix", LogPrefix()});
        }

        FinishInfo.Update(status, std::move(issues));

        if (ScriptResultHandlerActor.Id) {
            YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "Stopping script result handler",
                {"logPrefix", LogPrefix()},
                {"scriptResultHandlerActorId", ScriptResultHandlerActor.Id});
            ScriptResultHandlerActor.Stop(SelfId());
            return;
        }

        if (SessionState.WaitCreation) {
            YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "Wait for session creation before exit",
                {"logPrefix", LogPrefix()});
            return;
        }

        if (SessionState.SessionOpen) {
            YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "Close session",
                {"logPrefix", LogPrefix()});
            SessionState.Close(SelfId(), *Ctx);
        }

        if (ScriptLeaseWatcherActor.Id) {
            YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "Stopping script lease watcher",
                {"logPrefix", LogPrefix()},
                {"scriptLeaseWatcherActorId", ScriptLeaseWatcherActor.Id});
            ScriptLeaseWatcherActor.Stop(SelfId());
            return;
        }

        if (!WaitFinalizationRequest) {
            YDB_LOG_INFO_CTX(TActivationContext::AsActorContext(), "Start script execution finalization",
                {"logPrefix", LogPrefix()});
            Become(&TThis::StateFuncFinalize);

            const auto cancelledByUser = !CancelRequests.empty();
            if (FinishInfo.IsFailed() && cancelledByUser) {
                NYql::TIssue cancelIssue("Request was canceled by user");
                cancelIssue.SetCode(NYql::DEFAULT_ERROR, NYql::TSeverityIds::S_INFO);
                FinishInfo.Issues.AddIssue(cancelIssue);
                FinishInfo.Status = Ydb::StatusIds::CANCELLED;
            }

            const auto finalizationStatus =
                FinishInfo.IsSuccess() || cancelledByUser ? EFinalizationStatus::FS_COMMIT : EFinalizationStatus::FS_ROLLBACK;

            auto execStatus = Ydb::Query::EXEC_STATUS_COMPLETED;
            if ((FinishInfo.IsFailed() && cancelledByUser) || *FinishInfo.Status == Ydb::StatusIds::CANCELLED) {
                execStatus = Ydb::Query::EXEC_STATUS_CANCELLED;
            } else if (FinishInfo.IsFailed()) {
                execStatus = Ydb::Query::EXEC_STATUS_FAILED;
            }

            auto scriptFinalizeRequest =
                std::make_unique<TEvScriptFinalizeRequest>(finalizationStatus, Ctx->UserRequestContext->CurrentExecutionId,
                    Ctx->UserRequestContext->Database, *FinishInfo.Status, execStatus, FinishInfo.Issues, std::move(ExecutionInfo.QueryStats),
                    std::move(ExecutionInfo.QueryPlan), std::move(ExecutionInfo.QueryAst), Ctx->LeaseGeneration, cancelledByUser);
            Send(MakeKqpFinalizeScriptServiceId(SelfId().NodeId()), scriptFinalizeRequest.release());
            WaitFinalizationRequest = true;
        } else {
            YDB_LOG_NOTICE_CTX(TActivationContext::AsActorContext(), "Skipping finish with error because finalization is already in progress",
                {"logPrefix", LogPrefix()},
                {"finishStatus", *FinishInfo.Status},
                {"issues", FinishInfo.Issues.ToOneLineString()},
                {"transientIssues", FinishInfo.TransientIssues.ToOneLineString()});
        }
    }

    TString LogPrefix() const {
        return TStringBuilder() << "[" << ActorName << "] " << SelfId() << ". Ctx: " << *Ctx->UserRequestContext
                                << ". LeaseGeneration: " << Ctx->LeaseGeneration << ". ";
    }

    const TScriptExecutionContext::TPtr Ctx;
    std::unique_ptr<TEvKqp::TEvQueryRequest> QueryRequest;
    const NKikimrConfig::TQueryServiceConfig QueryServiceConfig;
    const NWilson::TTraceId TraceId;
    TFinishInfo FinishInfo;
    TExecutionInfo ExecutionInfo;
    TSessionState SessionState;
    TActorState ScriptLeaseWatcherActor;
    TActorState ScriptResultHandlerActor;
    std::forward_list<TEvKqp::TEvCancelScriptExecutionRequest::TPtr> CancelRequests;
    bool CreationFinished = false;
    bool WaitFinalizationRequest = false;
};

}   // namespace

IActor* CreateRunScriptActor(
    const NKikimrKqp::TEvQueryRequest& request, TKqpRunScriptActorSettings&& settings, NKikimrConfig::TQueryServiceConfig queryServiceConfig) {
    return new TRunScriptActor(request, std::move(settings), std::move(queryServiceConfig));
}

}   // namespace NKikimr::NKqp
