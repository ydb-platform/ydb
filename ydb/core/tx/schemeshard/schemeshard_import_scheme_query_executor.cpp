#include "schemeshard_import_scheme_query_executor.h"

#include "schemeshard_import_helpers.h"
#include "schemeshard_private.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/backup/common/workload_manager.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>
#include <yql/essentials/public/issue/yql_issue_message.h>
#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/time_provider/time_provider.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::IMPORT

using namespace NKikimr::NKqp;

namespace NKikimr::NSchemeShard {

class TSchemeQueryExecutor: public TActorBootstrapped<TSchemeQueryExecutor> {

    std::unique_ptr<NPrivateEvents::TEvCompileRequest> BuildCompileRequest() {
        UserToken.Reset(MakeIntrusive<NACLib::TUserToken>(""));

        TKqpQuerySettings querySettings(NKikimrKqp::EQueryType::QUERY_TYPE_SQL_GENERIC_QUERY);
        querySettings.IsInternalCall = true;

        GUCSettings = std::make_shared<TGUCSettings>();

        TKqpQueryId query(
            TString(DefaultKikimrPublicClusterName), // cluster
            Database, // database
            "", // database id
            UserToken->GetUserSID(), // user sid
            SchemeQuery, // query text
            querySettings, // query settings
            nullptr, // query parameter types
            *GUCSettings // GUC settings
        );

        // TO DO: get default query timeout from the app config
        auto deadline = TAppData::TimeProvider->Now() + TDuration::Minutes(1);
        IsInterestedInResult = std::make_shared<std::atomic<bool>>(true);
        UserRequestContext.Reset(MakeIntrusive<TUserRequestContext>());

        return std::make_unique<NPrivateEvents::TEvCompileRequest>(
            UserToken, // user token
            "", // client address
            Nothing(), // query uid in query cache
            query, // TKqpQueryId
            false, // keep in query cache
            true, // is query action prepare?
            deadline, // deadline
            nullptr, // db counters are supplied by the compile service
            GUCSettings, // GUC settings
            Nothing(), // application name
            IsInterestedInResult, // is still interested in result?
            UserRequestContext // user request context
        );
    }

    void PrepareSchemeQuery(bool waitForProxy = true) {
        if (!Send(MakeKqpCompileServiceID(SelfId().NodeId()), BuildCompileRequest().release())) {
            // The local KQP proxy registers its compile service during bootstrap.
            if (waitForProxy && Send(MakeKqpProxyID(SelfId().NodeId()), new TEvKqp::TEvProxyPingRequest(),
                    IEventHandle::FlagTrackDelivery)) {
                Become(&TThis::StateWaitForProxy);
                return;
            }
            return Finish(Ydb::StatusIds::INTERNAL_ERROR, "cannot send query request");
        }
        Become(&TThis::StateExecute);
    }

    void HandleCompileResponse(const NPrivateEvents::TEvCompileResponse::TPtr& ev) {
        const auto* result = ev->Get()->CompileResult.get();
        if (!result) {
            return Finish(Ydb::StatusIds::GENERIC_ERROR, "empty compile response");
        }

        YDB_LOG_DEBUG("TSchemeQueryExecutor HandleCompileResponse",
            {"self", SelfId()},
            {"status", result->Status},
        );

        if (result->Status != Ydb::StatusIds::SUCCESS) {
            return Finish(result->Status, result->Issues.ToOneLineString());
        }
        if (!result->PreparedQuery) {
            return Finish(Ydb::StatusIds::GENERIC_ERROR, "no prepared query");
        }
        const auto& transactions = result->PreparedQuery->GetPhysicalQuery().GetTransactions();
        if (transactions.empty()) {
            return Finish(Ydb::StatusIds::GENERIC_ERROR, "empty transactions");
        }
        if (!transactions[0].HasSchemeOperation()) {
            return Finish(Ydb::StatusIds::GENERIC_ERROR, "no scheme operations");
        }

        if (WorkloadKind != NBackup::EWorkloadObject::None) {
            const auto& operation = transactions[0].GetSchemeOperation();
            const auto name = TStringBuf(WorkloadPath).RAfter('/');
            if (WorkloadKind == NBackup::EWorkloadObject::Pool && operation.HasCreateResourcePool()) {
                auto create = operation.GetCreateResourcePool();
                if (create.GetCreateResourcePool().GetName() == name) {
                    create.SetFailOnExist(true);
                    create.SetWorkingDir(WorkloadPath.substr(0, WorkloadPath.rfind('/')));
                    if (EnsurePoolDirectory) {
                        PoolCreation = std::move(create);
                        Become(&TThis::StateEnsurePoolDirectory);
                        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
                        return;
                    }
                    return Finish(result->Status, std::move(create));
                }
            }
            if (WorkloadKind == NBackup::EWorkloadObject::Classifier && transactions.size() == 1
                && operation.HasCreateObject() && operation.GetObjectType() == "RESOURCE_POOL_CLASSIFIER") {
                for (const auto& column : operation.GetCreateObject().GetColumnValues()) {
                    if (column.GetColumn() == "name" && column.GetValue().text_value() == name) {
                        return ExecuteClassifier();
                    }
                }
            }
            return Finish(Ydb::StatusIds::BAD_REQUEST, "Expected CREATE for " + WorkloadPath);
        }

        if (transactions[0].GetSchemeOperation().HasCreateView()) {
            const auto& createView = transactions[0].GetSchemeOperation().GetCreateView();
            return Finish(result->Status, createView);
        } else if (transactions[0].GetSchemeOperation().HasCreateReplication()) {
            const auto& createReplication = transactions[0].GetSchemeOperation().GetCreateReplication();
            return Finish(result->Status, createReplication);
        } else if (transactions[0].GetSchemeOperation().HasCreateTransfer()) {
            const auto& createTransfer = transactions[0].GetSchemeOperation().GetCreateTransfer();
            return Finish(result->Status, createTransfer);
        } else if (transactions[0].GetSchemeOperation().HasCreateExternalDataSource()) {
            const auto& createExternalDataSource = transactions[0].GetSchemeOperation().GetCreateExternalDataSource();
            return Finish(result->Status, createExternalDataSource);
        } else if (transactions[0].GetSchemeOperation().HasCreateExternalTable()) {
            const auto& createExternalTable = transactions[0].GetSchemeOperation().GetCreateExternalTable();
            return Finish(result->Status, createExternalTable);
        }

        return Finish(Ydb::StatusIds::GENERIC_ERROR, "no supported create operation");
    }

    void CreatePoolDirectory(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>();
        auto& record = request->Record;
        record.SetTxId(ev->Get()->TxId);
        record.SetOwner(BUILTIN_ACL_METADATA);
        record.SetUserToken(NACLib::TSystemUsers::Metadata().SerializeAsString());
        auto& mkdir = *record.AddTransaction();
        mkdir.SetWorkingDir(Database);
        mkdir.SetOperationType(NKikimrSchemeOp::ESchemeOpMkDir);
        mkdir.SetInternal(true);
        mkdir.SetFailOnExist(false);
        mkdir.MutableMkDir()->SetName(TStringBuilder() << NBackup::WorkloadDatabaseRoot << "pools");
        Send(ReplyTo, std::move(request));
    }

    void HandlePoolDirectory(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        switch (record.GetStatus()) {
            case NKikimrScheme::StatusAccepted:
                Send(ReplyTo, new TEvSchemeShard::TEvNotifyTxCompletion(record.GetTxId()));
                return;
            case NKikimrScheme::StatusAlreadyExists:
            case NKikimrScheme::StatusSuccess:
                return Finish(Ydb::StatusIds::SUCCESS, std::move(*PoolCreation));
            case NKikimrScheme::StatusMultipleModifications:
                if (record.GetPathCreateTxId()) {
                    Send(ReplyTo, new TEvSchemeShard::TEvNotifyTxCompletion(record.GetPathCreateTxId()));
                    return;
                }
                break;
            default:
                break;
        }
        Finish(Ydb::StatusIds::SCHEME_ERROR, TStringBuilder() << "Cannot create pools directory: "
            << NKikimrScheme::EStatus_Name(record.GetStatus()) << " " << record.GetReason());
    }

    STATEFN(StateEnsurePoolDirectory) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, CreatePoolDirectory);
            hFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, HandlePoolDirectory);
            IgnoreFunc(TEvSchemeShard::TEvNotifyTxCompletionRegistered);
            case TEvSchemeShard::TEvNotifyTxCompletionResult::EventType:
                return Finish(Ydb::StatusIds::SUCCESS, std::move(*PoolCreation));
            default:
                return StateBase(ev);
        }
    }

    void ExecuteClassifier() {
        auto request = MakeHolder<TEvKqp::TEvQueryRequest>();
        auto& query = *request->Record.MutableRequest();
        query.SetDatabase(Database);
        query.SetType(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
        query.SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        query.SetIsInternalCall(true);
        query.SetQuery(SchemeQuery);
        query.SetTimeoutMs(60000);
        if (Identity) {
            request->Record.SetUserToken(Identity);
        }
        ActorIdToProto(SelfId(), request->Record.MutableRequestActorId());
        Send(MakeKqpProxyID(SelfId().NodeId()), request.Release(), IEventHandle::FlagTrackDelivery);
        Become(&TThis::StateExecute);
    }

    void Finish(Ydb::StatusIds::StatusCode status, std::variant<TString, NKikimrSchemeOp::TModifyScheme> result) {
        YDB_LOG_INFO("TSchemeQueryExecutor Reply",
            {"self", SelfId()},
            {"status", status},
        );

        std::visit([&]<typename T>(T& value) {
            if constexpr (std::is_same_v<T, TString>) {
                YDB_LOG_DEBUG("TSchemeQueryExecutor Reply",
                    {"self", SelfId()},
                    {"status", status},
                    {"error", value},
                );
            } else if constexpr (std::is_same_v<T, NKikimrSchemeOp::TModifyScheme>) {
                YDB_LOG_DEBUG("TSchemeQueryExecutor Reply",
                    {"self", SelfId()},
                    {"status", status},
                    {"preparedQuery", value.ShortDebugString().Quote()},
                );
            }
            Send(ReplyTo, new TEvPrivate::TEvImportSchemeQueryResult(ImportId, ItemIdx, status, std::move(value)));
        }, result);

        PassAway();
    }

public:

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::IMPORT_SCHEME_QUERY_EXECUTOR;
    }

    TSchemeQueryExecutor(
        TActorId replyTo,
        ui64 importId,
        ui32 itemIdx,
        const TString& schemeQuery,
        const TString& database, NBackup::EWorkloadObject workloadKind, const TString& workloadPath, const TString& identity, bool ensurePoolDirectory
    )
        : ReplyTo(replyTo)
        , ImportId(importId)
        , ItemIdx(itemIdx)
        , SchemeQuery(schemeQuery)
        , Database(database)
        , WorkloadKind(workloadKind)
        , WorkloadPath(workloadPath)
        , Identity(identity)
        , EnsurePoolDirectory(ensurePoolDirectory)
    {
    }

    void Bootstrap() {
        if (WorkloadKind == NBackup::EWorkloadObject::Classifier) {
            NYql::TIssues issues;
            if (!NYdb::NDump::ExtractCreateResourcePoolClassifier(SchemeQuery, issues)) {
                return Finish(Ydb::StatusIds::BAD_REQUEST, issues.ToOneLineString());
            }
        }
        PrepareSchemeQuery();
    }

    STATEFN(StateBase) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateWaitForProxy) {
        switch (ev->GetTypeRewrite()) {
            case TEvKqp::TEvProxyPingResponse::EventType:
                return PrepareSchemeQuery(false);
            case TEvents::TEvUndelivered::EventType:
                return Finish(Ydb::StatusIds::UNAVAILABLE, "KQP proxy is unavailable");
            default:
                return StateBase(ev);
        }
    }

    STATEFN(StateExecute) {
        switch (ev->GetTypeRewrite()) {
            case TEvKqp::TEvQueryResponse::EventType: {
                const auto& record = ev->Get<TEvKqp::TEvQueryResponse>()->Record;
                NYql::TIssues issues;
                NYql::IssuesFromMessage(record.GetResponse().GetQueryIssues(), issues);
                return Finish(record.GetYdbStatus(), issues.ToOneLineString());
            }
            case TEvents::TEvUndelivered::EventType:
                return Finish(Ydb::StatusIds::UNAVAILABLE, "Query processor unavailable");
            hFunc(NPrivateEvents::TEvCompileResponse, HandleCompileResponse);
        default:
            return StateBase(ev);
        }
    }

private:

    TActorId ReplyTo;
    ui64 ImportId;
    ui32 ItemIdx;
    TString SchemeQuery;
    TString Database;
    NBackup::EWorkloadObject WorkloadKind;
    TString WorkloadPath;
    TString Identity;
    const bool EnsurePoolDirectory;
    std::optional<NKikimrSchemeOp::TModifyScheme> PoolCreation;

    // The following pointer-type event arguments are necessary for constructing the compile request.
    // These pointers must remain valid until the compilation response is received.
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    TGUCSettings::TPtr GUCSettings;
    std::shared_ptr<std::atomic<bool>> IsInterestedInResult;
    TIntrusivePtr<TUserRequestContext> UserRequestContext;

}; // TSchemeQueryExecutor

IActor* CreateSchemeQueryExecutor(NActors::TActorId replyTo, ui64 importId, ui32 itemIdx, const TString& schemeQuery, const TString& database, NBackup::EWorkloadObject workloadKind, const TString& workloadPath, const TString& identity, bool ensurePoolDirectory) {
    return new TSchemeQueryExecutor(replyTo, importId, itemIdx, schemeQuery, database, workloadKind, workloadPath, identity, ensurePoolDirectory);
}

} // NKikimr::NSchemeShard

#undef YDB_LOG_THIS_FILE_COMPONENT
