#include "kqp_executer.h"
#include "kqp_executer_impl.h"

#include <ydb/core/base/auth.h>
#include <ydb/core/kqp/gateway/actors/analyze_actor.h>
#include <ydb/core/kqp/gateway/actors/scheme.h>
#include <ydb/core/kqp/gateway/local_rpc/helper.h>
#include <ydb/core/kqp/gateway/utils/scheme_helpers.h>
#include <ydb/core/kqp/query_data/kqp_query_data.h>
#include <ydb/core/kqp/session_actor/kqp_worker_common.h>
#include <ydb/core/protos/auth.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/schemeshard_forced_compaction.h>
#include <ydb/core/tx/schemeshard/schemeshard_set_column_constraint.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/services/metadata/abstract/kqp_common.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/public/udf/udf_data_type.h>

#include <util/generic/algorithm.h>

#include <functional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_EXECUTER


namespace NKikimr::NKqp {

using namespace NThreading;

namespace {

TMaybe<TString> ResolveSecretValueFromParam(
    const TString& operationDesc,
    TQueryData::TPtr queryData,
    const TString& paramName,
    std::function<void(Ydb::StatusIds::StatusCode, const NYql::TIssue&)> onErrorCallback
) {
    if (!queryData) {
        onErrorCallback(Ydb::StatusIds::INTERNAL_ERROR,
            NYql::TIssue(TStringBuilder() << "Parameter " << paramName << " is required for " << operationDesc
                << " but query has no parameters"));
        return Nothing();
    }
    TString value;
    TString error;
    if (!queryData->TryGetParameterAsString(paramName, value, error)) {
        onErrorCallback(
            Ydb::StatusIds::BAD_REQUEST,
            NYql::TIssue(TStringBuilder() << error << " for " << operationDesc)
        );
        return Nothing();
    }
    return value;
}

bool CheckAlterAccess(const NACLib::TUserToken& userToken, const NSchemeCache::TSchemeCacheNavigate* navigate) {
    bool isDatabaseEntry = true; // first entry is always database

    using TEntry = NSchemeCache::TSchemeCacheNavigate::TEntry;

    for (const TEntry& entry : navigate->ResultSet) {
        if (!entry.SecurityObject) {
            continue;
        }
        if (isDatabaseEntry) { // first entry is always database
            isDatabaseEntry = false;
            continue;
        }

        const ui32 access = NACLib::AlterSchema | NACLib::DescribeSchema;
        if (!entry.SecurityObject->CheckAccess(access, userToken)) {
            return false;
        }
    }

    return true;
}

using TSchemeEntry = NSchemeCache::TSchemeCacheNavigate::TEntry;

bool MatchesGeneratedAlterDependency(const NKqpProto::TKqpGeneratedAlterSchema::TDependency& expected,
    const TSysTables::TTableColumnInfo& actual, bool notNull)
{
    const auto type = NScheme::TypeInfoModFromProtoColumnType(expected.GetTypeId(), expected.HasTypeInfo() ? &expected.GetTypeInfo() : nullptr);
    return (!expected.GetId() || actual.Id == expected.GetId())
        && actual.PType == type.TypeInfo && actual.PTypeMod == type.TypeMod
        && notNull == expected.GetNotNull()
        && !(actual.DefaultExpression && actual.DefaultExpression->IsGenerated());
}

bool MatchesGeneratedAlterSchema(const NKqpProto::TKqpGeneratedAlterSchema& expected, const TSchemeEntry& entry) {
    THashMap<TString, const TSysTables::TTableColumnInfo*> columns;
    size_t keyCount = 0;
    for (const auto& [id, column] : entry.Columns) {
        columns.emplace(column.Name, &column);
        if (column.KeyOrder < 0) {
            continue;
        }
        const auto keyOrder = static_cast<size_t>(column.KeyOrder);
        if (keyOrder >= expected.KeyColumnNamesSize() || expected.GetKeyColumnNames(keyOrder) != column.Name) {
            return false;
        }
        ++keyCount;
    }
    if (keyCount != expected.KeyColumnNamesSize()) {
        return false;
    }

    // Earlier ALTERs may change columns outside the expression dependencies.
    for (const auto& dependency : expected.GetDependencies()) {
        const auto* actual = columns.Value(dependency.GetName(), nullptr);
        if (!actual || !MatchesGeneratedAlterDependency(dependency, *actual, entry.NotNullColumns.contains(dependency.GetName()))) {
            return false;
        }
    }
    return true;
}

struct TGeneratedAlterTarget {
    TString Path;
    std::optional<TPathId> PathId;
    ui64 CreateTxId = 0;

    bool Matches(const TSchemeEntry& entry) const {
        return PathId ? *PathId == entry.TableId.PathId : CreateTxId && entry.Self && entry.Self->Info.GetCreateTxId() == CreateTxId;
    }
};

class TKqpSchemeExecuter : public TActorBootstrapped<TKqpSchemeExecuter> {
    struct TEvPrivate {
        enum EEv {
            EvResult = EventSpaceBegin(TEvents::ES_PRIVATE),
            EvMakeTempDirResult,
            EvMakeSessionDirResult,
            EvMakeCTASDirResult,
        };

        struct TEvResult : public TEventLocal<TEvResult, EEv::EvResult> {
            IKqpGateway::TGenericResult Result;
        };

        struct TEvMakeTempDirResult : public TEventLocal<TEvMakeTempDirResult, EEv::EvMakeTempDirResult> {
            IKqpGateway::TGenericResult Result;
        };

        struct TEvMakeSessionDirResult : public TEventLocal<TEvMakeSessionDirResult, EEv::EvMakeSessionDirResult> {
            IKqpGateway::TGenericResult Result;
        };

        struct TEvMakeCTASDirResult : public TEventLocal<TEvMakeCTASDirResult, EEv::EvMakeCTASDirResult> {
            IKqpGateway::TGenericResult Result;
        };
    };
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_EXECUTER_ACTOR;
    }

    TKqpSchemeExecuter(
        TKqpPhyTxHolder::TConstPtr phyTx, NKikimrKqp::EQueryType queryType, TQueryData::TPtr queryData, const TActorId& target, const TMaybe<TString>& requestType,
        const TString& database, TIntrusiveConstPtr<NACLib::TUserToken> userToken, const TString& clientAddress,
        bool temporary, bool createTmpDir, bool isCreateTableAs, TString tempDirName, TIntrusivePtr<TUserRequestContext> ctx,
        bool expectsResult, TTxAllocatorState::TPtr txAlloc,
        const TActorId& kqpTempTablesAgentActor, NWilson::TTraceId traceId, TInstant deadline)
        : PhyTx(phyTx)
        , QueryType(queryType)
        , QueryData(queryData)
        , Target(target)
        , Database(database)
        , UserToken(userToken)
        , ClientAddress(clientAddress)
        , Temporary(temporary)
        , CreateTmpDir(createTmpDir)
        , IsCreateTableAs(isCreateTableAs)
        , TempDirName(tempDirName)
        , RequestContext(std::move(ctx))
        , RequestType(requestType)
        , ExpectsResult(expectsResult)
        , TxAlloc(std::move(txAlloc))
        , KqpTempTablesAgentActor(kqpTempTablesAgentActor)
        , TraceId(std::move(traceId))
        , Deadline(deadline)
    {
        YQL_ENSURE(RequestContext);
        YQL_ENSURE(PhyTx);
        YQL_ENSURE(PhyTx->GetType() == NKqpProto::TKqpPhyTx::TYPE_SCHEME);

        ResponseEv = std::make_unique<TEvKqpExecuter::TEvTxResponse>(
            TxAlloc,
            TEvKqpExecuter::TEvTxResponse::EExecutionType::Scheme);
    }

    void StartAlterOperation() {
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId, 0, 0, NWilson::TTraceId(TraceId));
        Become(&TKqpSchemeExecuter::ExecuteState);
    }

    void CreateTmpDirectory() {
        auto ev = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto& record = ev->Record;

        record.SetDatabaseName(Database);
        record.SetUserToken(NACLib::TSystemUsers::Tmp().SerializeAsString());
        record.SetPeerName(ClientAddress);

        auto* modifyScheme = record.MutableTransaction()->MutableModifyScheme();
        modifyScheme->SetWorkingDir(GetTmpDirPath(Database));
        modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpMkDir);
        modifyScheme->SetAllowCreateInTempDir(false);
        modifyScheme->SetInternal(true);

        auto* makeDir = modifyScheme->MutableMkDir();
        makeDir->SetName(GetSessionDirName());

        NACLib::TDiffACL diffAcl;
        diffAcl.SetInterruptInheritance(true);
        auto* modifyAcl = modifyScheme->MutableModifyACL();
        modifyAcl->SetDiffACL(diffAcl.SerializeAsString());

        auto promise = NewPromise<IKqpGateway::TGenericResult>();
        IActor* requestHandler = new TSchemeOpRequestHandler(ev.Release(), promise, false, NWilson::TTraceId(TraceId));
        RegisterWithSameMailbox(requestHandler);

        auto actorSystem = TActivationContext::ActorSystem();
        auto selfId = SelfId();
        promise.GetFuture().Subscribe([actorSystem, selfId](const TFuture<IKqpGateway::TGenericResult>& future) {
            auto ev = MakeHolder<TEvPrivate::TEvMakeTempDirResult>();
            ev->Result = future.GetValue();
            actorSystem->Send(selfId, ev.Release());
        });
        Become(&TKqpSchemeExecuter::ExecuteState);
    }

    void CreateSessionDirectory() {
        auto ev = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto& record = ev->Record;

        record.SetDatabaseName(Database);
        record.SetUserToken(NACLib::TSystemUsers::Tmp().SerializeAsString());
        record.SetPeerName(ClientAddress);

        auto* modifyScheme = record.MutableTransaction()->MutableModifyScheme();
        modifyScheme->SetWorkingDir(GetSessionDirsBasePath(Database));
        modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpMkDir);
        modifyScheme->SetAllowCreateInTempDir(false);
        modifyScheme->SetFailOnExist(true);

        auto* makeDir = modifyScheme->MutableMkDir();
        makeDir->SetName(TempDirName);
        ActorIdToProto(KqpTempTablesAgentActor, modifyScheme->MutableTempDirOwnerActorId());

        if (UserToken) {
            constexpr ui32 access = NACLib::EAccessRights::CreateDirectory
                | NACLib::EAccessRights::CreateTable
                | NACLib::EAccessRights::RemoveSchema
                | NACLib::EAccessRights::DescribeSchema;

            NACLib::TDiffACL diffAcl;
            diffAcl.AddAccess(
                NACLib::EAccessType::Allow,
                access,
                UserToken->GetUserSID());
            diffAcl.SetInterruptInheritance(true);
            auto* modifyAcl = modifyScheme->MutableModifyACL();
            modifyAcl->SetDiffACL(diffAcl.SerializeAsString());
        }

        auto promise = NewPromise<IKqpGateway::TGenericResult>();
        IActor* requestHandler = new TSchemeOpRequestHandler(ev.Release(), promise, false, NWilson::TTraceId(TraceId));
        RegisterWithSameMailbox(requestHandler);

        auto actorSystem = TlsActivationContext->ActorSystem();
        auto selfId = SelfId();
        promise.GetFuture().Subscribe([actorSystem, selfId](const TFuture<IKqpGateway::TGenericResult>& future) {
            auto ev = MakeHolder<TEvPrivate::TEvMakeSessionDirResult>();
            ev->Result = future.GetValue();
            actorSystem->Send(selfId, ev.Release());
        });
    }

    void FindWorkingDirForCTAS() {
        const auto& schemeOp = PhyTx->GetSchemeOperation();

        YDB_LOG_ENSURE(schemeOp.GetOperationCase() == NKqpProto::TKqpSchemeOperation::kAlterTable);
        const auto& alterTableModifyScheme = schemeOp.GetAlterTable();
        YDB_LOG_ENSURE(alterTableModifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpMoveTable);

        const auto dirPath = SplitPath(alterTableModifyScheme.GetMoveTable().GetDstPath());
        YDB_LOG_ENSURE(dirPath.size() >= 2);

        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = Database;
        TVector<TString> path;

        for (const auto& part : dirPath) {
            path.emplace_back(part);

            NSchemeCache::TSchemeCacheNavigate::TEntry entry;
            entry.Path = path;
            entry.Operation = NSchemeCache::TSchemeCacheNavigate::EOp::OpPath;
            entry.SyncVersion = true;
            entry.RedirectRequired = false;
            request->ResultSet.emplace_back(entry);
        }
        request->ResultSet.pop_back();

        auto ev = std::make_unique<TEvTxProxySchemeCache::TEvNavigateKeySet>(request);

        Send(MakeSchemeCacheID(), ev.release(), 0, 0, NWilson::TTraceId(TraceId));
        Become(&TKqpSchemeExecuter::ExecuteState);
    }

    void HandleCTASWorkingDir(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& resultSet = ev->Get()->Request->ResultSet;

        const TVector<TString>* workingDir = nullptr;
        for (auto it = resultSet.rbegin(); it != resultSet.rend(); ++it) {
            if (it->Status == NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
                workingDir = &it->Path;
                break;
            }
        }

        const auto& schemeOp = PhyTx->GetSchemeOperation();
        YDB_LOG_ENSURE(schemeOp.GetOperationCase() == NKqpProto::TKqpSchemeOperation::kAlterTable);
        const auto& alterTableModifyScheme = schemeOp.GetAlterTable();
        YDB_LOG_ENSURE(alterTableModifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpMoveTable);
        const auto dirPath = SplitPath(alterTableModifyScheme.GetMoveTable().GetDstPath());

        if (!workingDir) {
            const auto errText = TStringBuilder()
                << "Cannot resolve working dir."
                << " path# " << JoinPath(dirPath);
            YDB_LOG_DEBUG("Cannot resolve working dir for CTAS move table",
                {"marker", "KQPSCHEME"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"errText", errText});

            const auto issue = MakeIssue(NKikimrIssues::TIssuesIds::RESOLVE_LOOKUP_ERROR, errText);
            return ReplyErrorAndDie(Ydb::StatusIds::BAD_REQUEST, issue);
        }
        YDB_LOG_ENSURE(!workingDir->empty() && workingDir->size() < dirPath.size());
        YDB_LOG_ENSURE(std::equal(
            workingDir->begin(),
            workingDir->end(),
            dirPath.begin(),
            dirPath.begin() + workingDir->size()));

        CreateCTASDirectory(
            TConstArrayRef<TString>(
                workingDir->begin(),
                workingDir->end()),
            TConstArrayRef<TString>(
                dirPath.begin() + workingDir->size(),
                dirPath.end()));
    }

    void CreateCTASDirectory(const TConstArrayRef<TString> workingDir, const TConstArrayRef<TString> dirPath) {
        YDB_LOG_ENSURE(!dirPath.empty());
        YDB_LOG_ENSURE(!workingDir.empty());

        auto ev = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto& record = ev->Record;

        auto actorSystem = TActivationContext::ActorSystem();
        auto selfId = SelfId();

        record.SetDatabaseName(Database);
        if (UserToken) {
            record.SetUserToken(UserToken->GetSerializedToken());
        }
        record.SetPeerName(ClientAddress);

        const auto& schemeOp = PhyTx->GetSchemeOperation();

        YDB_LOG_ENSURE(schemeOp.GetOperationCase() == NKqpProto::TKqpSchemeOperation::kAlterTable);
        const auto& alterTableModifyScheme = schemeOp.GetAlterTable();
        YDB_LOG_ENSURE(alterTableModifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpMoveTable);

        if (dirPath.size() == 1) {
            auto ev = MakeHolder<TEvPrivate::TEvMakeCTASDirResult>();
            ev->Result.SetSuccess();
            actorSystem->Send(selfId, ev.Release());
            Become(&TKqpSchemeExecuter::ExecuteState);
            return;
        }

        auto* modifyScheme = record.MutableTransaction()->MutableModifyScheme();
        modifyScheme->SetWorkingDir(CombinePath(workingDir.begin(), workingDir.end()));
        modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpMkDir);

        auto* makeDir = modifyScheme->MutableMkDir();
        makeDir->SetName(CombinePath(dirPath.begin(), std::prev(dirPath.end()), false));

        auto promise = NewPromise<IKqpGateway::TGenericResult>();
        IActor* requestHandler = new TSchemeOpRequestHandler(ev.Release(), promise, false, NWilson::TTraceId(TraceId));
        RegisterWithSameMailbox(requestHandler);

        promise.GetFuture().Subscribe([actorSystem, selfId](const TFuture<IKqpGateway::TGenericResult>& future) {
            auto ev = MakeHolder<TEvPrivate::TEvMakeCTASDirResult>();
            ev->Result = future.GetValue();
            actorSystem->Send(selfId, ev.Release());
        });
        Become(&TKqpSchemeExecuter::ExecuteState);
    }

    TGeneratedAlterTarget ResolveGeneratedAlterTarget(const NKqpProto::TKqpGeneratedAlterSchema& expected) const {
        const auto& path = expected.GetTablePath();
        if (expected.HasPathId()) {
            return {path, TPathId::FromProto(expected.GetPathId())};
        }

        const auto actualPath = expected.GetPendingTemporaryTable() ? GetTempTablePath(Database, TempDirName, path) : CanonizePath(path);
        if (const auto* createTxId = QueryData ? QueryData->FindCreatedTableTxId(actualPath) : nullptr) {
            return {actualPath, {}, *createTxId};
        }
        return {path, {}};
    }

    void RequestGeneratedAlterSchema(const NKqpProto::TKqpGeneratedAlterSchema& expected) {
        GeneratedAlterTarget = ResolveGeneratedAlterTarget(expected);

        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = Database;
        if (UserToken && !UserToken->GetSerializedToken().empty()) {
            request->UserToken = UserToken;
        }

        auto& entry = request->ResultSet.emplace_back();
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpTable;
        entry.Path = SplitPath(GeneratedAlterTarget.Path);
        entry.ShowPrivatePath = IsSessionsDirPath(Database, GeneratedAlterTarget.Path);
        entry.SyncVersion = true;

        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()), 0, 0, NWilson::TTraceId(TraceId));
        Become(&TKqpSchemeExecuter::ResolveGeneratedAlterState);
    }

    using TSchemeRequest = TEvTxUserProxy::TEvProposeTransaction;

    THolder<TSchemeRequest> CreateSchemeRequest() const {
        auto ev = MakeHolder<TSchemeRequest>();
        ev->Record.SetDatabaseName(Database);
        if (UserToken) {
            ev->Record.SetUserToken(UserToken->GetSerializedToken());
        }
        ev->Record.SetPeerName(ClientAddress);
        if (RequestType) {
            ev->Record.SetRequestType(*RequestType);
        }
        return ev;
    }

    NKikimrSchemeOp::TModifyScheme PrepareCreateTable(NKikimrSchemeOp::TModifyScheme create) {
        YDB_LOG_ENSURE(!IsCreateTableAs || Temporary);
        if (auto* table = GetRowTableCreateDescription(create)) {
            const auto logicalPath = CanonizePath(JoinPath({create.GetWorkingDir(), table->GetName()}));
            CreatedRowTablePath = Temporary ? GetTempTablePath(Database, TempDirName, logicalPath) : logicalPath;
            if (Temporary) {
                const auto fullPath = JoinPath({table->GetPath(), table->GetName()});
                YQL_ENSURE(fullPath.size() > 1);
                table->SetName(GetCreateTempTablePath(Database, TempDirName, fullPath));
                table->SetPath(Database);
            }
        } else if (Temporary) {
            YQL_ENSURE(create.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateColumnTable, "Unexpected operation type");
            auto* table = create.MutableCreateColumnTable();
            table->SetName(GetCreateTempTablePath(Database, TempDirName, table->GetName()));
        }
        if (Temporary) {
            create.SetAllowCreateInTempDir(true);
        }
        return create;
    }

    void MakeSchemeOperationRequest() {
        const auto& schemeOp = PhyTx->GetSchemeOperation();
        if (schemeOp.HasAlterTable() && schemeOp.HasGeneratedAlterSchema()) {
            return RequestGeneratedAlterSchema(schemeOp.GetGeneratedAlterSchema());
        }

        auto ev = CreateSchemeRequest();

        switch (schemeOp.GetOperationCase()) {
            case NKqpProto::TKqpSchemeOperation::kCreateTable: {
                *ev->Record.MutableTransaction()->MutableModifyScheme() = PrepareCreateTable(schemeOp.GetCreateTable());
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kDropTable: {
                const auto& modifyScheme = schemeOp.GetDropTable();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAlterTable: {
                const auto& modifyScheme = schemeOp.GetAlterTable();
                YDB_LOG_ENSURE(!IsCreateTableAs || modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpMoveTable);
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kBuildOperation: {
                return StartAlterOperation();
            }

            case NKqpProto::TKqpSchemeOperation::kSetColumnConstraint: {
                return StartAlterOperation();
            }

            case NKqpProto::TKqpSchemeOperation::kCreateUser: {
                const auto& modifyScheme = schemeOp.GetCreateUser();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                ev->Record.SetDatabaseName(NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(), Database));
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAlterUser: {
                const auto& modifyScheme = schemeOp.GetAlterUser();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                ev->Record.SetDatabaseName(NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(), Database));
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kDropUser: {
                const auto& modifyScheme = schemeOp.GetDropUser();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                ev->Record.SetDatabaseName(NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(), Database));
                break;
            }
            case NKqpProto::TKqpSchemeOperation::kCreateExternalTable: {
                const auto& modifyScheme = schemeOp.GetCreateExternalTable();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }
            case NKqpProto::TKqpSchemeOperation::kAlterExternalTable: {
                const auto& modifyScheme = schemeOp.GetAlterExternalTable();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }
            case NKqpProto::TKqpSchemeOperation::kDropExternalTable: {
                const auto& modifyScheme = schemeOp.GetDropExternalTable();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kCreateGroup: {
                const auto& modifyScheme = schemeOp.GetCreateGroup();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                ev->Record.SetDatabaseName(NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(), Database));
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAddGroupMembership: {
                const auto& modifyScheme = schemeOp.GetAddGroupMembership();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                ev->Record.SetDatabaseName(NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(), Database));
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kRemoveGroupMembership: {
                const auto& modifyScheme = schemeOp.GetRemoveGroupMembership();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                ev->Record.SetDatabaseName(NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(), Database));
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kRenameGroup: {
                const auto& modifyScheme = schemeOp.GetRenameGroup();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                ev->Record.SetDatabaseName(NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(), Database));
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kDropGroup: {
                const auto& modifyScheme = schemeOp.GetDropGroup();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                ev->Record.SetDatabaseName(NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(), Database));
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kModifyPermissions: {
                const auto& modifyScheme = schemeOp.GetModifyPermissions();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kCreateColumnTable: {
                const auto& modifyScheme = schemeOp.GetCreateColumnTable();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAlterColumnTable: {
                const auto& modifyScheme = schemeOp.GetAlterColumnTable();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kCreateTableStore: {
                const auto& modifyScheme = schemeOp.GetCreateTableStore();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAlterTableStore: {
                const auto& modifyScheme = schemeOp.GetAlterTableStore();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kDropTableStore: {
                const auto& modifyScheme = schemeOp.GetDropTableStore();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kCreateSequence: {
                const auto& modifyScheme = schemeOp.GetCreateSequence();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kDropSequence: {
                const auto& modifyScheme = schemeOp.GetDropSequence();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kCreateReplication: {
                const auto& modifyScheme = schemeOp.GetCreateReplication();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAlterReplication: {
                const auto& modifyScheme = schemeOp.GetAlterReplication();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kDropReplication: {
                const auto& modifyScheme = schemeOp.GetDropReplication();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kCreateTransfer: {
                const auto& modifyScheme = schemeOp.GetCreateTransfer();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAlterTransfer: {
                const auto& modifyScheme = schemeOp.GetAlterTransfer();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kDropTransfer: {
                const auto& modifyScheme = schemeOp.GetDropTransfer();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAlterSequence: {
                const auto& modifyScheme = schemeOp.GetAlterSequence();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kCreateTopic: {
                const auto& modifyScheme = schemeOp.GetCreateTopic();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAlterTopic: {
                const auto& modifyScheme = schemeOp.GetAlterTopic();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kDropTopic: {
                const auto& modifyScheme = schemeOp.GetDropTopic();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAnalyzeTable: {
                const auto& analyzeOperation = schemeOp.GetAnalyzeTable();

                // Older plans omit the rate, which defaults to zero in proto3.
                const double sampleRate = analyzeOperation.GetSampleRate() == 0.0 ? 1.0 : analyzeOperation.GetSampleRate();

                auto analyzePromise = NewPromise<IKqpGateway::TGenericResult>();

                TVector<TString> columns{analyzeOperation.columns().begin(), analyzeOperation.columns().end()};
                IActor* analyzeActor = new TAnalyzeActor(Database, analyzeOperation.GetTablePath(), columns, analyzePromise,
                    sampleRate, NWilson::TTraceId(TraceId));

                auto actorSystem = TActivationContext::ActorSystem();
                AnalyzeActorId = RegisterWithSameMailbox(analyzeActor);

                auto selfId = SelfId();
                analyzePromise.GetFuture().Subscribe([actorSystem, selfId](const TFuture<IKqpGateway::TGenericResult>& future) {
                    auto ev = MakeHolder<TEvPrivate::TEvResult>();
                    ev->Result = future.GetValue();

                    actorSystem->Send(selfId, ev.Release());
                });

                Become(&TKqpSchemeExecuter::ExecuteState);
                return;

            }

            case NKqpProto::TKqpSchemeOperation::kCreateBackupCollection: {
                const auto& modifyScheme = schemeOp.GetCreateBackupCollection();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAlterBackupCollection: {
                const auto& modifyScheme = schemeOp.GetAlterBackupCollection();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kDropBackupCollection: {
                const auto& modifyScheme = schemeOp.GetDropBackupCollection();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kBackup: {
                const auto& modifyScheme = schemeOp.GetBackup();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kBackupIncremental: {
                const auto& modifyScheme = schemeOp.GetBackupIncremental();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kRestore: {
                const auto& modifyScheme = schemeOp.GetRestore();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAlterDatabase: {
                const auto& modifyScheme = schemeOp.GetAlterDatabase();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kCreateSecret: {
                auto modifyScheme = schemeOp.GetCreateSecret();
                if (modifyScheme.GetCreateSecret().HasValueParamName()) {
                    const auto paramValue = ResolveSecretValueFromParam(
                        "CREATE SECRET", QueryData, modifyScheme.GetCreateSecret().GetValueParamName(),
                        [this](Ydb::StatusIds::StatusCode status, const NYql::TIssue& issue) { ReplyErrorAndDie(status, issue); });
                    if (!paramValue) {
                        return;
                    }
                    modifyScheme.MutableCreateSecret()->SetValue(*paramValue);
                    // Need to clear ValueParamName so schemeshard will see only the value itself
                    modifyScheme.MutableCreateSecret()->ClearValueParamName();
                }
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kAlterSecret: {
                auto modifyScheme = schemeOp.GetAlterSecret();
                if (modifyScheme.GetAlterSecret().HasValueParamName()) {
                    const auto paramValue = ResolveSecretValueFromParam(
                        "ALTER SECRET", QueryData, modifyScheme.GetAlterSecret().GetValueParamName(),
                        [this](Ydb::StatusIds::StatusCode status, const NYql::TIssue& issue) { ReplyErrorAndDie(status, issue); });
                    if (!paramValue) {
                        return;
                    }
                    modifyScheme.MutableAlterSecret()->SetValue(*paramValue);
                    // Need to clear ValueParamName so schemeshard will see only the value itself
                    modifyScheme.MutableAlterSecret()->ClearValueParamName();
                }
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kDropSecret: {
                const auto& modifyScheme = schemeOp.GetDropSecret();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kTruncateTable: {
                const auto& modifyScheme = schemeOp.GetTruncateTable();
                ev->Record.MutableTransaction()->MutableModifyScheme()->CopyFrom(modifyScheme);
                break;
            }

            case NKqpProto::TKqpSchemeOperation::kCompactTable: {
                return StartAlterOperation();
            }

            default:
                InternalError(TStringBuilder() << "Unexpected scheme operation: "
                    << (ui32) schemeOp.GetOperationCase());
                return;
        }

        const bool abortOnSchemaChange = HasGeneratedAlterVersionGuard(ev->Record.GetTransaction().GetModifyScheme());
        SendSchemeOperation(std::move(ev), abortOnSchemaChange);
    }

    static bool HasGeneratedAlterVersionGuard(const NKikimrSchemeOp::TModifyScheme& scheme) {
        return scheme.GetAlterTable().HasPathId()
            && AnyOf(scheme.GetApplyIf(), [](const auto& condition) {
                return condition.HasPathVersion() && condition.GetCheckEntityVersion();
            })
            && AnyOf(scheme.GetAlterTable().GetColumns(), [](const auto& column) {
                return column.HasDefaultFromExpression();
            });
    }

    void SendSchemeOperation(THolder<TSchemeRequest> ev, bool abortOnSchemaChange) {
        auto promise = NewPromise<IKqpGateway::TGenericResult>();

        bool successOnNotExist = false;
        bool failedOnAlreadyExists = false;
        // exists/not exists semantics supported only in the query service.
        if (IsQueryService()) {
            successOnNotExist = ev->Record.GetTransaction().GetModifyScheme().GetSuccessOnNotExist();
            failedOnAlreadyExists = ev->Record.GetTransaction().GetModifyScheme().GetFailedOnAlreadyExists();
        }

        const auto operationType = ev->Record.GetTransaction().GetModifyScheme().GetOperationType();

        IActor* requestHandler = new TSchemeOpRequestHandler(
            ev.Release(),
            promise,
            failedOnAlreadyExists,
            successOnNotExist,
            NWilson::TTraceId(TraceId),
            abortOnSchemaChange
        );
        RegisterWithSameMailbox(requestHandler);

        auto actorSystem = TActivationContext::ActorSystem();
        auto selfId = SelfId();
        promise.GetFuture().Subscribe([actorSystem, selfId, operationType](const TFuture<IKqpGateway::TGenericResult>& future) {
            const auto& value = future.GetValue();
            auto ev = MakeHolder<TEvPrivate::TEvResult>();
            ev->Result.SetStatus(value.Status());
            ev->Result.OperationId = value.OperationId;
            ev->Result.PathCreateTxId = value.PathCreateTxId;

            if (value.Issues()) {
                NYql::TIssue rootIssue(TStringBuilder() << "Executing " << NKikimrSchemeOp::EOperationType_Name(operationType));
                rootIssue.SetCode(ev->Result.Status(), NYql::TSeverityIds::S_INFO);
                for (const auto& issue : value.Issues()) {
                    rootIssue.AddSubIssue(MakeIntrusive<NYql::TIssue>(issue));
                }
                ev->Result.AddIssue(rootIssue);
            }

            actorSystem->Send(selfId, ev.Release());
        });

        Become(&TKqpSchemeExecuter::ExecuteState);
    }

    void MakeObjectRequest() {
        const auto& schemeOp = PhyTx->GetSchemeOperation();
        NMetadata::IClassBehaviour::TPtr cBehaviour(NMetadata::IClassBehaviour::TFactory::Construct(schemeOp.GetObjectType()));
        if (!cBehaviour) {
            InternalError(TStringBuilder() << "Unsupported object type: \"" << schemeOp.GetObjectType() << "\"");
            return;
        }

        if (!cBehaviour->GetOperationsManager()) {
            InternalError(TStringBuilder() << "Object type \"" << schemeOp.GetObjectType() << "\" does not have manager for operations");
        }

        auto* actorSystem = TActivationContext::ActorSystem();
        auto selfId = SelfId();

        NMetadata::NModifications::IOperationsManager::TExternalModificationContext context;
        context.SetDatabase(Database);
        context.SetDatabaseId(RequestContext->DatabaseId);
        context.SetActorSystem(actorSystem);
        if (UserToken) {
            context.SetUserToken(*UserToken);
        }

        auto resultFuture = cBehaviour->GetOperationsManager()->ExecutePrepared(schemeOp, SelfId().NodeId(), cBehaviour, context);

        using TResultFuture = NThreading::TFuture<NMetadata::NModifications::IOperationsManager::TYqlConclusionStatus>;
        resultFuture.Subscribe([actorSystem, selfId, objectType = schemeOp.GetObjectType()](const TResultFuture& f) {
            const auto& status = f.GetValue();
            auto ev = MakeHolder<TEvPrivate::TEvResult>();
            if (status.Ok()) {
                ev->Result.SetSuccess();
            } else {
                ev->Result.SetStatus(status.GetStatus());
                if (TString message = status.GetErrorMessage()) {
                    const auto createIssue = [status = status.GetStatus()](const TString& message) {
                        return NYql::TIssue(message).SetCode(status, NYql::TSeverityIds::S_ERROR);
                    };
                    ev->Result.AddIssue(createIssue(TStringBuilder() << "Executing operation with object \"" << objectType << "\"")
                        .AddSubIssue(MakeIntrusive<NYql::TIssue>(createIssue(status.GetErrorMessage())))
                    );
                }
            }
            actorSystem->Send(selfId, ev.Release());
        });

        Become(&TKqpSchemeExecuter::ObjectExecuteState);
    }

    void StartKillSession() {
        if (!AppData()->FeatureFlags.GetEnableKillSession()) {
            return ReplyErrorAndDie(Ydb::StatusIds::UNSUPPORTED, "KILL SESSION is disabled");
        }
        const auto& operation = PhyTx->GetSchemeOperation().GetKillSession();
        switch (operation.GetTargetCase()) {
            case NKqpProto::TKqpKillSession::kSessionId:
                KillSessionId = operation.GetSessionId();
                break;
            case NKqpProto::TKqpKillSession::kSessionIdParameter: {
                const auto& name = operation.GetSessionIdParameter();
                auto* parameter = QueryData ? QueryData->GetParameterUnboxedValuePtr(name) : nullptr;
                if (!parameter || !parameter->first->IsData()
                    || static_cast<NMiniKQL::TDataType*>(parameter->first)->GetSchemeType() != NUdf::TDataType<NUdf::TUtf8>::Id)
                {
                    return ReplyErrorAndDie(Ydb::StatusIds::BAD_REQUEST,
                        TStringBuilder() << "KILL SESSION requires a non-NULL Utf8 parameter: " << name);
                }
                KillSessionId = TString(parameter->second.AsStringRef());
                break;
            }
            default:
                return ReplyErrorAndDie(Ydb::StatusIds::BAD_REQUEST, "KILL SESSION requires a session ID");
        }

        auto request = std::make_unique<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = Database;
        auto& entry = request->ResultSet.emplace_back();
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.Path = SplitPath(Database);
        entry.SyncVersion = true;
        entry.RedirectRequired = false;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.release()));
        Become(&TKqpSchemeExecuter::KillSessionState);
        if (Deadline != TInstant::Max()) {
            const auto now = TAppData::TimeProvider->Now();
            if (Deadline <= now) {
                return ReplyErrorAndDie(Ydb::StatusIds::TIMEOUT, "KILL SESSION deadline exceeded");
            }
            Schedule(Deadline - now, new TEvents::TEvWakeup());
        }
    }

    void HandleKillSession(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& entries = ev->Get()->Request->ResultSet;
        if (ev->Get()->Request->ErrorCount || entries.size() != 1 || !entries.front().SecurityObject) {
            return ReplyErrorAndDie(Ydb::StatusIds::UNAUTHORIZED, "Cannot authorize KILL SESSION for this database");
        }

        const auto& security = *entries.front().SecurityObject;
        const bool isAdmin = IsAdministrator(AppData(), UserToken.Get())
            || (AppData()->FeatureFlags.GetEnableDatabaseAdmin()
                && IsDatabaseAdministrator(UserToken.Get(), security.GetOwnerSID()));
        if (!isAdmin && (!UserToken || !security.CheckAccess(NACLib::ConnectDatabase, *UserToken))) {
            return ReplyErrorAndDie(Ydb::StatusIds::UNAUTHORIZED, "Access denied for KILL SESSION");
        }
        const bool canKillAnySession = isAdmin
            || (UserToken && security.CheckAccess(NACLib::UpdateRow, *UserToken));

        auto request = std::make_unique<TEvKqp::TEvKillSessionRequest>();
        auto& record = request->Record;
        record.SetSessionId(KillSessionId);
        record.SetDatabase(Database);
        if (UserToken) {
            record.SetUserToken(UserToken->SerializeAsString());
        }
        record.SetCanKillAnySession(canKillAnySession);
        record.SetSourceSessionId(RequestContext->SessionId);
        record.SetDeadlineUs(Deadline.MicroSeconds());
        record.SetTraceId(RequestContext->TraceId);
        Send(MakeKqpProxyID(SelfId().NodeId()), request.release(), IEventHandle::FlagTrackDelivery);
    }

    void HandleKillSession(TEvKqp::TEvKillSessionResponse::TPtr& ev) {
        auto& record = ev->Get()->Record;
        ReplyErrorAndDie(record.GetStatus(), record.MutableIssues());
    }

    STATEFN(KillSessionState) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleKillSession);
                hFunc(TEvKqp::TEvKillSessionResponse, HandleKillSession);
                hFunc(TEvKqp::TEvAbortExecution, HandleAbortExecution);
                case TEvents::TEvWakeup::EventType:
                    ReplyErrorAndDie(Ydb::StatusIds::TIMEOUT, "Timed out waiting for session termination");
                    break;
                case TEvents::TEvUndelivered::EventType:
                    ReplyErrorAndDie(Ydb::StatusIds::UNAVAILABLE, "Failed to deliver KILL SESSION request");
                    break;
                default:
                    UnexpectedEvent("KillSessionState", ev->GetTypeRewrite());
                    break;
            }
        } catch (const yexception& e) {
            InternalError(e.what());
        }
    }

    void Bootstrap() {
        const auto& schemeOp = PhyTx->GetSchemeOperation();
        if (schemeOp.HasKillSession()) {
            StartKillSession();
        } else if (schemeOp.GetObjectType()) {
            MakeObjectRequest();
        } else if (IsCreateTableAs && schemeOp.GetOperationCase() == NKqpProto::TKqpSchemeOperation::kAlterTable) {
            FindWorkingDirForCTAS();
        } else {
            if (CreateTmpDir) {
                YDB_LOG_ENSURE(Temporary);
                CreateTmpDirectory();
            } else {
                MakeSchemeOperationRequest();
            }
        }
    }

public:
    STATEFN(ExecuteState) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvPrivate::TEvResult, HandleExecute);
                hFunc(TEvPrivate::TEvMakeTempDirResult, Handle);
                hFunc(TEvPrivate::TEvMakeSessionDirResult, Handle);
                hFunc(TEvPrivate::TEvMakeCTASDirResult, Handle);
                hFunc(TEvKqp::TEvAbortExecution, HandleAbortExecution);
                hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
                hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
                hFunc(NSchemeShard::TEvIndexBuilder::TEvCreateResponse, Handle);
                hFunc(NSchemeShard::TEvForcedCompaction::TEvCreateResponse, Handle);
                hFunc(NSchemeShard::TEvSetColumnConstraint::TEvCreateResponse, Handle);
                hFunc(TEvTabletPipe::TEvClientConnected, Handle);
                hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
                hFunc(NSchemeShard::TEvIndexBuilder::TEvGetResponse, Handle);
                hFunc(NSchemeShard::TEvForcedCompaction::TEvGetResponse, Handle);
                hFunc(NSchemeShard::TEvSetColumnConstraint::TEvGetResponse, Handle);
                hFunc(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionRegistered, Handle);
                hFunc(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult, Handle);
                default:
                    UnexpectedEvent("ExecuteState", ev->GetTypeRewrite());
            }
        } catch (const yexception& e) {
            InternalError(e.what());
        }
    }

    STATEFN(ResolveGeneratedAlterState) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleGeneratedAlterSchema);
                hFunc(TEvKqp::TEvAbortExecution, HandleAbortExecution);
                default:
                    UnexpectedEvent("ResolveGeneratedAlterState", ev->GetTypeRewrite());
            }
        } catch (const yexception& e) {
            InternalError(e.what());
        }
    }

    STATEFN(ObjectExecuteState) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvPrivate::TEvResult, HandleExecute);
                hFunc(TEvKqp::TEvAbortExecution, HandleAbortExecution);
                default:
                    UnexpectedEvent("ObjectExecuteState", ev->GetTypeRewrite());
            }
        } catch (const yexception& e) {
            InternalError(e.what());
        }
    }

    void Handle(TEvPrivate::TEvMakeTempDirResult::TPtr& result) {
        if (!result->Get()->Result.Success()) {
            InternalError(TStringBuilder()
                << "Error creating temporary directory: "
                << result->Get()->Result.Issues().ToString(true));
        }

        CreateSessionDirectory();
    }

    void Handle(TEvPrivate::TEvMakeSessionDirResult::TPtr& result) {
        if (!result->Get()->Result.Success()) {
            InternalError(TStringBuilder()
                << "Error creating directory for session " << TempDirName
                << ": " << result->Get()->Result.Issues().ToString(true));
        }
        MakeSchemeOperationRequest();
    }

    void Handle(TEvPrivate::TEvMakeCTASDirResult::TPtr& result) {
        if (!result->Get()->Result.Success()) {
            InternalError(TStringBuilder()
                << "Error creating directory:"
                << result->Get()->Result.Issues().ToString(true));
        }
        MakeSchemeOperationRequest();
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        const auto* msg = ev->Get();
        TxId = msg->TxId;

        Navigate(msg->Services.SchemeCache);
    }

    void Navigate(const TActorId& schemeCache) {
        const auto& schemeOp = PhyTx->GetSchemeOperation();

        TString path;
        switch (schemeOp.GetOperationCase()) {
            case NKqpProto::TKqpSchemeOperation::kBuildOperation: {
                const auto& buildOp = schemeOp.GetBuildOperation();
                path = buildOp.source_path();
                break;
            }
            case NKqpProto::TKqpSchemeOperation::kCompactTable: {
                const auto& compactOp = schemeOp.GetCompactTable();
                path = compactOp.source_path();
                break;
            }
            case NKqpProto::TKqpSchemeOperation::kSetColumnConstraint: {
                path = schemeOp.GetSetColumnConstraint().GetTablePath();
                break;
            }
            default:
                InternalError(TStringBuilder() << "Unexpected scheme operation when Navigate: "
                    << (ui32) schemeOp.GetOperationCase());
                break;
        }

        const auto paths = NKikimr::SplitPath(path);
        if (paths.empty()) {
            TString error = TStringBuilder() << "Failed to split table path " << path;
            return ReplyErrorAndDie(Ydb::StatusIds::BAD_REQUEST, NYql::TIssue(error));
        }

        auto request = std::make_unique<NSchemeCache::TSchemeCacheNavigate>();

        request->DatabaseName = Database;
        auto& entry = request->ResultSet.emplace_back();
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.Path = ::NKikimr::SplitPath(path);
        entry.RedirectRequired = false;

        {
            auto& entry = request->ResultSet.emplace_back();
            entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpTable;
            entry.Path = paths;
        }

        auto ev = std::make_unique<TEvTxProxySchemeCache::TEvNavigateKeySet>(request.release());
        Send(schemeCache, ev.release(), 0, 0, NWilson::TTraceId(TraceId));
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionRegistered::TPtr&) {
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        YDB_LOG_DEBUG("Handle TEvTxProxySchemeCache::TEvNavigateKeySetResult",
            {"marker", "KQPSCHEME"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"errorCount", ev->Get()->Request.Get()->ErrorCount});

        NSchemeCache::TSchemeCacheNavigate* resp = ev->Get()->Request.Get();

        if (IsCreateTableAs) {
            YDB_LOG_ENSURE(std::all_of(resp->ResultSet.begin(), resp->ResultSet.end(), [](const auto& entry) {
                return entry.Operation == NSchemeCache::TSchemeCacheNavigate::OpPath;
            }));
            HandleCTASWorkingDir(ev);
            return;
        }

        if (resp->ErrorCount > 0 || resp->ResultSet.empty()) {
            TStringBuilder builder;
            builder << "Unable to navigate:";

            for (const auto& entry : resp->ResultSet) {
                if (entry.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
                    builder << " " << JoinPath(entry.Path) << " status: " << entry.Status;
                }
            }

            TString error(builder);
            YDB_LOG_ERROR("Unable to navigate scheme paths",
                {"marker", "KQPSCHEME"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()},
                {"error", error});
            return ReplyErrorAndDie(Ydb::StatusIds::SCHEME_ERROR, NYql::TIssue(error));
        }

        YDB_LOG_ENSURE(resp->ResultSet.size() <= 2);

        if (UserToken && !UserToken->GetSerializedToken().empty() && !CheckAlterAccess(*UserToken, resp)) {
            YDB_LOG_ERROR("Access check failed",
                {"marker", "KQPSCHEME"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()});
            return ReplyErrorAndDie(Ydb::StatusIds::UNAUTHORIZED, NYql::TIssue("Unauthorized"));
        }

        auto domainInfo = resp->ResultSet.front().DomainInfo;
        if (!domainInfo) {
            YDB_LOG_ERROR("Got empty domain info",
                {"marker", "KQPSCHEME"},
                {"actorId", SelfId()},
                {"txId", TxId},
                {"ctx", *GetUserRequestContext()});
            return ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, NYql::TIssue("empty domain info"));
        }

        SetSchemeShardId(domainInfo->ExtractSchemeShard());

        const auto& schemeOp = PhyTx->GetSchemeOperation();
        switch (schemeOp.GetOperationCase()) {
            case NKqpProto::TKqpSchemeOperation::kBuildOperation: {
                const auto& buildOp = schemeOp.GetBuildOperation();
                auto req = std::make_unique<NSchemeShard::TEvIndexBuilder::TEvCreateRequest>(TxId, Database, buildOp);
                if (UserToken) {
                    req->Record.SetUserSID(UserToken->GetUserSID());
                }
                ForwardToSchemeShard(std::move(req));
                break;
            }
            case NKqpProto::TKqpSchemeOperation::kCompactTable: {
                const auto& compactOp = schemeOp.GetCompactTable();
                auto req = std::make_unique<NSchemeShard::TEvForcedCompaction::TEvCreateRequest>(TxId, Database, compactOp);
                if (UserToken) {
                    req->Record.SetUserSID(UserToken->GetUserSID());
                }
                ForwardToSchemeShard(std::move(req));
                break;
            }
            case NKqpProto::TKqpSchemeOperation::kSetColumnConstraint: {
                const auto& constraintSettings = schemeOp.GetSetColumnConstraint();
                auto req = std::make_unique<NSchemeShard::TEvSetColumnConstraint::TEvCreateRequest>(TxId, Database, constraintSettings);
                if (UserToken) {
                    req->Record.SetUserSID(UserToken->GetUserSID());
                }
                ForwardToSchemeShard(std::move(req));
                break;
            }
            default:
                InternalError(TStringBuilder() << "Unexpected scheme operation when handle TEvNavigateKeySetResult: "
                    << (ui32) schemeOp.GetOperationCase());
                break;
        }
    }

    void PassAway() override {
        if (SchemePipeActorId_) {
            NTabletPipe::CloseClient(this->SelfId(), SchemePipeActorId_);
        }

        IActor::PassAway();
    }

    const TIntrusivePtr<TUserRequestContext>& GetUserRequestContext() const {
        return RequestContext;
    }

    void Handle(NSchemeShard::TEvIndexBuilder::TEvCreateResponse::TPtr& ev) {
        const auto& response = ev->Get()->Record;
        const auto status = response.GetStatus();
        auto issuesProto = response.GetIssues();

        YDB_LOG_DEBUG("Handle TEvIndexBuilder::TEvCreateResponse",
            {"marker", "KQPSCHEME"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"response", response.ShortUtf8DebugString()});

        if (status == Ydb::StatusIds::SUCCESS) {
            if (response.HasSchemeStatus() && response.GetSchemeStatus() == NKikimrScheme::EStatus::StatusAlreadyExists) {
                return ReplyErrorAndDie(status, &issuesProto);
            } else {
                DoSubscribe();
            }
        } else {
            ReplyErrorAndDie(status, &issuesProto);
        }
    }

    void Handle(NSchemeShard::TEvForcedCompaction::TEvCreateResponse::TPtr& ev) {
        const auto& response = ev->Get()->Record;
        const auto status = response.GetStatus();
        auto issuesProto = response.GetIssues();

        YDB_LOG_DEBUG("Handle TEvForcedCompaction::TEvCreateResponse",
            {"marker", "KQPSCHEME"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"response", response.ShortUtf8DebugString()});

        if (status == Ydb::StatusIds::SUCCESS) {
            DoSubscribe();
        } else {
            ReplyErrorAndDie(status, &issuesProto);
        }
    }

    void Handle(NSchemeShard::TEvSetColumnConstraint::TEvCreateResponse::TPtr& ev) {
        const auto& response = ev->Get()->Record;
        const auto status = response.GetStatus();
        auto issuesProto = response.GetIssues();

        YDB_LOG_DEBUG("Handle TEvSetColumnConstraint::TEvCreateResponse",
            {"marker", "KQPSCHEME"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"response", response.ShortUtf8DebugString()});

        if (status == Ydb::StatusIds::SUCCESS) {
            DoSubscribe();
        } else {
            ReplyErrorAndDie(status, &issuesProto);
        }
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev) {
        if (ev->Get()->Status != NKikimrProto::OK) {
            NYql::TIssues issues;
            issues.AddIssue(MakeIssue(NKikimrIssues::TIssuesIds::DEFAULT_ERROR,
                TStringBuilder() << "Tablet not available, status: " << (ui32)ev->Get()->Status));
            return ReplyErrorAndDie(Ydb::StatusIds::UNAVAILABLE, issues);
        }
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr&) {
        NYql::TIssues issues;
        issues.AddIssue(MakeIssue(NKikimrIssues::TIssuesIds::DEFAULT_ERROR,
            TStringBuilder() << "Connection to tablet was lost."));
        return ReplyErrorAndDie(Ydb::StatusIds::UNAVAILABLE, issues);
    }

    void GetIndexStatus() {
        auto request = std::make_unique<NSchemeShard::TEvIndexBuilder::TEvGetRequest>(Database, TxId);
        ForwardToSchemeShard(std::move(request));
    }

    void GetCompactionStatus() {
        auto request = std::make_unique<NSchemeShard::TEvForcedCompaction::TEvGetRequest>(Database, TxId);
        ForwardToSchemeShard(std::move(request));
    }

    void GetSetColumnConstraintStatus() {
        auto request = std::make_unique<NSchemeShard::TEvSetColumnConstraint::TEvGetRequest>(Database, TxId);
        ForwardToSchemeShard(std::move(request));
    }

    void DoSubscribe() {
        auto request = std::make_unique<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion>(TxId);
        ForwardToSchemeShard(std::move(request));
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr&) {
        const auto& schemeOp = PhyTx->GetSchemeOperation();
        switch (schemeOp.GetOperationCase()) {
            case NKqpProto::TKqpSchemeOperation::kBuildOperation: {
                return GetIndexStatus();
            }
            case NKqpProto::TKqpSchemeOperation::kCompactTable: {
                return GetCompactionStatus();
            }
            case NKqpProto::TKqpSchemeOperation::kSetColumnConstraint: {
                return GetSetColumnConstraintStatus();
            }
            default: {
                return InternalError(TStringBuilder() << "Unexpected scheme operation when handle TEvNotifyTxCompletionResult: "
                    << (ui32) schemeOp.GetOperationCase());
            }
        }
    }

    void SetSchemeShardId(ui64 schemeShardTabletId) {
        SchemeShardTabletId = schemeShardTabletId;
    }

    void Handle(NSchemeShard::TEvIndexBuilder::TEvGetResponse::TPtr& ev) {
        auto& record = ev->Get()->Record;
        YDB_LOG_DEBUG("Handle TEvIndexBuilder::TEvGetResponse",
            {"marker", "KQPSCHEME"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"record", record.ShortDebugString()});
        if (record.GetStatus() != Ydb::StatusIds::SUCCESS) {
            // Internal error: we made incorrect request to get status of index build operation
            NYql::TIssues responseIssues;
            NYql::IssuesFromMessage(record.GetIssues(), responseIssues);

            NYql::TIssue issue(TStringBuilder() << "Failed to get index build status. Status: " << record.GetStatus());
            for (const NYql::TIssue& i : responseIssues) {
                issue.AddSubIssue(MakeIntrusive<NYql::TIssue>(i));
            }

            NYql::TIssues issues;
            issues.AddIssue(std::move(issue));
            return InternalError(issues);
        }

        NKikimrIndexBuilder::TIndexBuild& indexBuildResult = *record.MutableIndexBuild();
        const Ydb::Table::IndexBuildState::State state = indexBuildResult.GetState();
        const Ydb::StatusIds::StatusCode buildStatus = state == Ydb::Table::IndexBuildState::STATE_DONE ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::PRECONDITION_FAILED;
        return ReplyErrorAndDie(buildStatus, indexBuildResult.MutableIssues());
    }

    void Handle(NSchemeShard::TEvForcedCompaction::TEvGetResponse::TPtr& ev) {
        auto& record = ev->Get()->Record;
        YDB_LOG_DEBUG("Handle TEvForcedCompaction::TEvGetResponse",
            {"marker", "KQPSCHEME"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"record", record.ShortDebugString()});
        if (record.GetStatus() != Ydb::StatusIds::SUCCESS) {
            // Internal error: we made incorrect request to get status of compaction operation
            NYql::TIssues responseIssues;
            NYql::IssuesFromMessage(record.GetIssues(), responseIssues);

            NYql::TIssue issue(TStringBuilder() << "Failed to get compaction status. Status: " << record.GetStatus());
            for (const NYql::TIssue& i : responseIssues) {
                issue.AddSubIssue(MakeIntrusive<NYql::TIssue>(i));
            }

            NYql::TIssues issues;
            issues.AddIssue(std::move(issue));
            return InternalError(issues);
        }

        auto& compaction = *record.MutableForcedCompaction();
        const Ydb::Table::CompactState::State state = compaction.GetState();
        if (state == Ydb::Table::CompactState::STATE_DONE) {
            return ReplyErrorAndDie(Ydb::StatusIds::SUCCESS, NYql::TIssues{});
        } else {
            return ReplyErrorAndDie(Ydb::StatusIds::PRECONDITION_FAILED, TStringBuilder() << "Unexpected state: " << state);
        }
    }

    void Handle(NSchemeShard::TEvSetColumnConstraint::TEvGetResponse::TPtr& ev) {
        auto& record = ev->Get()->Record;
        YDB_LOG_DEBUG("Handle TEvSetColumnConstraint::TEvGetResponse",
            {"marker", "KQPSCHEME"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"record", record.ShortDebugString()});
        if (record.GetStatus() != Ydb::StatusIds::SUCCESS) {
            NYql::TIssues responseIssues;
            NYql::IssuesFromMessage(record.GetIssues(), responseIssues);

            NYql::TIssue issue(TStringBuilder() << "Failed to get set column constraint status. Status: " << record.GetStatus());
            for (const NYql::TIssue& i : responseIssues) {
                issue.AddSubIssue(MakeIntrusive<NYql::TIssue>(i));
            }

            NYql::TIssues issues;
            issues.AddIssue(std::move(issue));
            return InternalError(issues);
        }

        auto& constraintResult = *record.MutableSetColumnConstraint();
        const Ydb::Table::SetNotNullState::State state = constraintResult.GetState();

        if (state == Ydb::Table::SetNotNullState::STATE_DONE) {
            return ReplyErrorAndDie(Ydb::StatusIds::SUCCESS, record.MutableIssues());
        } else if (state == Ydb::Table::SetNotNullState::STATE_CANCELLED ||
                   state == Ydb::Table::SetNotNullState::STATE_REJECTED) {
            return ReplyErrorAndDie(Ydb::StatusIds::PRECONDITION_FAILED, record.MutableIssues());
        } else {
            return ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, record.MutableIssues());
        }
    }

    template<typename TEv>
    void ForwardToSchemeShard(std::unique_ptr<TEv>&& ev) {
        if (!SchemePipeActorId_) {
            Y_ABORT_UNLESS(SchemeShardTabletId);
            NTabletPipe::TClientConfig clientConfig;
            clientConfig.RetryPolicy = {.RetryLimitCount = 3};
            SchemePipeActorId_ = RegisterWithSameMailbox(NTabletPipe::CreateClient(SelfId(), SchemeShardTabletId));
        }

        Y_ABORT_UNLESS(SchemePipeActorId_);
        NTabletPipe::SendData(SelfId(), SchemePipeActorId_, ev.release(), 0, NWilson::TTraceId(TraceId));
    }

    void ReplyGeneratedAlterSchemaChanged() {
        ReplyErrorAndDie(Ydb::StatusIds::ABORTED, NYql::YqlIssue({}, NYql::TIssuesIds::KIKIMR_OPERATION_ABORTED,
            "Table schema changed while adding a generated column; retry the ALTER TABLE."));
    }

    void HandleGeneratedAlterSchema(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        using EStatus = NSchemeCache::TSchemeCacheNavigate::EStatus;
        const auto& entries = ev->Get()->Request->ResultSet;
        if (entries.size() != 1) {
            return ReplyGeneratedAlterSchemaChanged();
        }

        const auto& entry = entries.front();
        switch (entry.Status) {
            case EStatus::AccessDenied:
                return ReplyErrorAndDie(Ydb::StatusIds::UNAUTHORIZED, NYql::TIssue("Unauthorized"));
            case EStatus::LookupError:
            case EStatus::RedirectLookupError:
                return ReplyErrorAndDie(Ydb::StatusIds::UNAVAILABLE, NYql::YqlIssue({}, NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                    "Table schema is temporarily unavailable while adding a generated column."));
            case EStatus::Ok:
                break;
            default:
                return ReplyGeneratedAlterSchemaChanged();
        }

        const auto& schemeOp = PhyTx->GetSchemeOperation();
        const auto& expected = schemeOp.GetGeneratedAlterSchema();
        if (entry.Kind != NSchemeCache::TSchemeCacheNavigate::KindTable || !GeneratedAlterTarget.Matches(entry)
            || !MatchesGeneratedAlterSchema(expected, entry))
        {
            return ReplyGeneratedAlterSchemaChanged();
        }

        auto request = CreateSchemeRequest();
        auto& alter = *request->Record.MutableTransaction()->MutableModifyScheme();
        alter.CopyFrom(schemeOp.GetAlterTable());
        if (GeneratedAlterTarget.Path != expected.GetTablePath()) {
            alter.SetWorkingDir(TString(ExtractParent(GeneratedAlterTarget.Path)));
            alter.MutableAlterTable()->SetName(TString(ExtractBase(GeneratedAlterTarget.Path)));
        }

        NSchemeHelpers::SetAlterTableVersionGuard(alter, entry.TableId.PathId, entry.TableId.SchemaVersion);
        SendSchemeOperation(std::move(request), /*abortOnSchemaChange=*/true);
    }

    void HandleExecute(TEvPrivate::TEvResult::TPtr& ev) {
        auto& response = *ResponseEv->Record.MutableResponse();

        const auto& result = ev->Get()->Result;
        response.SetStatus(GetYdbStatus(result));
        IssuesToMessage(result.Issues(), response.MutableIssues());

        if (response.GetStatus() == Ydb::StatusIds::SUCCESS && QueryData && !CreatedRowTablePath.empty() && result.PathCreateTxId) {
            QueryData->RememberCreatedTable(std::move(CreatedRowTablePath), result.PathCreateTxId);
        }

        if (ExpectsResult && response.GetStatus() == Ydb::StatusIds::SUCCESS && result.OperationId) {
            YQL_ENSURE(TxAlloc);
            auto guard = TxAlloc->TypeEnv.BindAllocator();

            auto* utf8Type = NMiniKQL::TDataType::Create(
                NUdf::TDataType<NUdf::TUtf8>::Id, TxAlloc->TypeEnv);
            std::pair<TString, NMiniKQL::TType*> members[] = {
                {"operation_id", utf8Type}
            };
            auto* structType = NMiniKQL::TStructType::Create(
                members, 1, TxAlloc->TypeEnv);

            const TString& opIdStr = *result.OperationId;
            NUdf::TUnboxedValue* items = nullptr;
            auto row = TxAlloc->HolderFactory.CreateDirectArrayHolder(1, items);
            items[0] = NMiniKQL::MakeString(NUdf::TStringRef(opIdStr.data(), opIdStr.size()));

            TKqpExecuterTxResult txResult(
                /*isStream=*/false,
                structType,
                /*columnOrder=*/nullptr,
                /*columnHints=*/nullptr,
                /*queryResultIndex=*/TMaybe<ui32>(0));
            NMiniKQL::TUnboxedValueBatch batch(structType);
            batch.emplace_back(std::move(row));
            txResult.Rows.swap(batch);
            txResult.HasTrailingResult = true;

            TVector<TKqpExecuterTxResult> results;
            results.emplace_back(std::move(txResult));
            ResponseEv->TxResults = std::move(results);
        }

        Send(Target, ResponseEv.release());
        PassAway();
    }

    void HandleAbortExecution(TEvKqp::TEvAbortExecution::TPtr& ev) {
        auto& msg = ev->Get()->Record;
        NYql::TIssues issues = ev->Get()->GetIssues();
        YDB_LOG_DEBUG("Got EvAbortExecution",
            {"marker", "KQPSCHEME"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"status", NYql::NDqProto::StatusIds_StatusCode_Name(msg.GetStatusCode())},
            {"issues", issues.ToOneLineString()});

        if (AnalyzeActorId) {
            auto abortEv = MakeHolder<TEvKqp::TEvAbortExecution>(msg.GetStatusCode(), issues);
            Send(AnalyzeActorId, abortEv.Release());
        }

        ReplyErrorAndDie(NYql::NDq::DqStatusToYdbStatus(msg.GetStatusCode()), issues);
    }

private:

    void ReplyErrorAndDie(Ydb::StatusIds::StatusCode status, const NYql::TIssues& issues) {
        google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage> protoIssues;
        IssuesToMessage(issues, &protoIssues);
        ReplyErrorAndDie(status, &protoIssues);
    }

    void ReplyErrorAndDie(Ydb::StatusIds::StatusCode status, const NYql::TIssue& issue) {
        google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage> issues;
        IssueToMessage(issue, issues.Add());
        ReplyErrorAndDie(status, &issues);
    }

    void ReplyErrorAndDie(Ydb::StatusIds::StatusCode status, const TString& message) {
        google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage> issues;
        IssueToMessage(NYql::TIssue(message), issues.Add());
        ReplyErrorAndDie(status, &issues);
    }

    void UnexpectedEvent(const TString& state, ui32 eventType) {
        YDB_LOG_CRIT("TKqpSchemeExecuter, unexpected event",
            {"marker", "KQPSCHEME"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"eventType", eventType},
            {"state", state},
            {"selfId", SelfId()});

        InternalError(TStringBuilder() << "Unexpected event at TKqpSchemeExecuter, state: " << state
            << ", event: " << eventType);
    }

    bool IsQueryService() const {

        switch(QueryType) {
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY:
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY:
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT:
                return true;
            default:
                return false;
        }

    }

    void InternalError(const NYql::TIssues& issues) {
        YDB_LOG_ERROR("Internal error during scheme operation",
            {"marker", "KQPSCHEME"},
            {"actorId", SelfId()},
            {"txId", TxId},
            {"ctx", *GetUserRequestContext()},
            {"issues", issues.ToOneLineString()});
        auto issue = NYql::YqlIssue({}, NYql::TIssuesIds::UNEXPECTED,
            "Internal error while executing scheme operation.");

        for (const NYql::TIssue& i : issues) {
            issue.AddSubIssue(MakeIntrusive<NYql::TIssue>(i));
        }

        ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, issue);
    }

    void InternalError(const TString& message) {
        InternalError(NYql::TIssues({NYql::TIssue(message)}));
    }

    void ReplyErrorAndDie(Ydb::StatusIds::StatusCode status,
        google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage>* issues)
    {
        auto& response = *ResponseEv->Record.MutableResponse();

        response.SetStatus(status);
        response.MutableIssues()->Swap(issues);

        Send(Target, ResponseEv.release());
        PassAway();
    }

private:
    TKqpPhyTxHolder::TConstPtr PhyTx;
    TGeneratedAlterTarget GeneratedAlterTarget;
    TString CreatedRowTablePath;
    const NKikimrKqp::EQueryType QueryType;
    const TQueryData::TPtr QueryData;
    const TActorId Target;
    const TString Database;
    const TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    const TString ClientAddress;
    std::unique_ptr<TEvKqpExecuter::TEvTxResponse> ResponseEv;
    bool Temporary;
    bool CreateTmpDir;
    bool IsCreateTableAs;
    TString TempDirName;
    ui64 TxId = 0;
    TActorId SchemePipeActorId_;
    ui64 SchemeShardTabletId = 0;
    TIntrusivePtr<TUserRequestContext> RequestContext;
    const TMaybe<TString> RequestType;
    bool ExpectsResult = false;
    TTxAllocatorState::TPtr TxAlloc;
    const TActorId KqpTempTablesAgentActor;
    const NWilson::TTraceId TraceId;
    const TInstant Deadline;
    TString KillSessionId;
    TActorId AnalyzeActorId;
};

} // namespace

IActor* CreateKqpSchemeExecuter(
    TKqpPhyTxHolder::TConstPtr phyTx, NKikimrKqp::EQueryType queryType, TQueryData::TPtr queryData, const TActorId& target,
    const TMaybe<TString>& requestType, const TString& database,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken, const TString& clientAddress,
    bool temporary, bool createTmpDir, bool isCreateTableAs,
    TString tempDirName, TIntrusivePtr<TUserRequestContext> ctx,
    bool expectsResult, TTxAllocatorState::TPtr txAlloc, const TActorId& kqpTempTablesAgentActor,
    NWilson::TTraceId traceId, TInstant deadline)
{
    return new TKqpSchemeExecuter(
        phyTx, queryType, queryData, target, requestType, database, userToken, clientAddress,
        temporary, createTmpDir, isCreateTableAs, tempDirName, std::move(ctx),
        expectsResult, std::move(txAlloc), kqpTempTablesAgentActor, std::move(traceId), deadline);
}

} // namespace NKikimr::NKqp
