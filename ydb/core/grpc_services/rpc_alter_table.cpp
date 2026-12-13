#include "service_table.h"
#include <ydb/core/grpc_services/base/base.h>

#include "rpc_scheme_base.h"
#include "rpc_common/rpc_common.h"
#include "operation_helpers.h"
#include "table_settings.h"
#include "service_table.h"

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>
#include <ydb/core/protos/console_config.pb.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/schemeshard_forced_compaction.h>
#include <ydb/core/tx/schemeshard/schemeshard_set_column_constraint.h>
#include <ydb/core/engine/mkql_proto.h>
#include <ydb/core/ydb_convert/column_families.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/library/sql_identifier/sql_identifier.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>

namespace NKikimr {
namespace NGRpcService {

using namespace NActors;
using namespace NConsole;
using namespace Ydb;

using TEvAlterTableRequest = TGrpcRequestOperationCall<Ydb::Table::AlterTableRequest,
    Ydb::Table::AlterTableResponse>;

class TAlterTableRPC : public TRpcSchemeRequestActor<TAlterTableRPC, TEvAlterTableRequest> {
    using TBase = TRpcSchemeRequestActor<TAlterTableRPC, TEvAlterTableRequest>;
    using EOp = NKikimr::EAlterOperationKind;

public:
    TAlterTableRPC(IRequestOpCtx* msg)
        : TBase(msg)
        , DatabaseName(Request_->GetDatabaseName().GetOrElse(""))
        , TablePath(Request_->NormalizePath(GetProtoRequest()->path()))
    {}

    void Bootstrap(const TActorContext &ctx) {
        TBase::Bootstrap(ctx);

        const auto* req = GetProtoRequest();
        if (req->operation_params().has_forget_after() && req->operation_params().operation_mode() != Ydb::Operations::OperationParams::SYNC) {
            return Reply(StatusIds::UNSUPPORTED, "forget_after is not supported for this type of operation", NKikimrIssues::TIssuesIds::DEFAULT_ERROR, ctx);
        }

        if (!Request_->GetSerializedToken().empty()) {
            UserToken = Request_->GetInternalToken();
        }

        auto ops = GetAlterOperationKinds(req);
        if (!ops) {
            return Reply(StatusIds::BAD_REQUEST, "Empty alter",
                NKikimrIssues::TIssuesIds::DEFAULT_ERROR, ctx);
        }
        if (ops.size() != 1) {
            return Reply(StatusIds::UNSUPPORTED, "Mixed alter is unsupported",
                NKikimrIssues::TIssuesIds::DEFAULT_ERROR, ctx);
        }

        OpType = *ops.begin();

        Ydb::StatusIds::StatusCode code;
        TString error;

        switch (OpType) {
        case EOp::Common:
            // Altering table settings will need table profiles
            SendConfigRequest(ctx);
            ctx.Schedule(TDuration::Seconds(15), new TEvents::TEvWakeup(WakeupTagGetConfig));
            Become(&TAlterTableRPC::AlterStateGetConfig);
            return;

        case EOp::AddIndex:
        case EOp::RebuildIndex:
            if (!BuildAlterTableAddIndexRequest(req, &IndexBuildSettings, 0, code, error)) {
                Reply(code, error, NKikimrIssues::TIssuesIds::DEFAULT_ERROR, ctx);
                return;
            }
            IndexBuildSettings.set_source_path(TablePath);

            PrepareAlterTableWithTxId();
            break;

        case EOp::Attribute:
        case EOp::AddChangefeed:
        case EOp::DropChangefeed:
            Navigate(TablePath);
            break;

        case EOp::DropIndex:
        case EOp::RenameIndex:
            AlterTable(ctx);
            break;
        case EOp::Compact:
            if (!BuildAlterTableCompactRequest(req, &ForcedCompactionSettings, code, error)) {
                Reply(code, error, NKikimrIssues::TIssuesIds::DEFAULT_ERROR, ctx);
                return;
            }
            ForcedCompactionSettings.set_source_path(TablePath);

            PrepareAlterTableWithTxId();
            break;
        case EOp::SetColumnConstraint:
            if (!BuildAlterTableSetColumnConstraintRequest(req, &SetColumnConstraintSettings, code, error)) {
                Reply(code, error, NKikimrIssues::TIssuesIds::DEFAULT_ERROR, ctx);
                return;
            }
            SetColumnConstraintSettings.SetTablePath(TablePath);

            PrepareAlterTableWithTxId();
            break;
        }

        Become(&TAlterTableRPC::AlterStateWork);
    }

private:
    void AlterStateWork(TAutoPtr<IEventHandle>& ev) {
        switch (ev->GetTypeRewrite()) {
           hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
           HFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
           HFunc(NSchemeShard::TEvIndexBuilder::TEvCreateResponse, Handle);
           HFunc(NSchemeShard::TEvIndexBuilder::TEvGetResponse, Handle);
           HFunc(NSchemeShard::TEvForcedCompaction::TEvCreateResponse, Handle);
           HFunc(NSchemeShard::TEvForcedCompaction::TEvGetResponse, Handle);
           HFunc(NKqp::TEvKqp::TEvCompileResponse, Handle);
           HFunc(NSchemeShard::TEvSetColumnConstraint::TEvCreateResponse, Handle);
           HFunc(NSchemeShard::TEvSetColumnConstraint::TEvGetResponse, Handle);
           default: TBase::StateWork(ev);
        }
    }

    void AlterStateGetConfig(TAutoPtr<IEventHandle>& ev) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvConfigsDispatcher::TEvGetConfigResponse, Handle);
            HFunc(TEvents::TEvUndelivered, Handle);
            HFunc(TEvents::TEvWakeup, HandleWakeup);
        default: TBase::StateFuncBase(ev);
        }
    }

    void Handle(TEvents::TEvUndelivered::TPtr &/*ev*/, const TActorContext &ctx)
    {
        YDB_LOG_CRIT_CTX_COMP(ctx, NKikimrServices::GRPC_PROXY, "TAlterTableRPC: cannot deliver config request to Configs Dispatcher (empty default profile is available only)");
        AlterTable(ctx);
        Become(&TAlterTableRPC::AlterStateWork);
    }

    void Handle(TEvConfigsDispatcher::TEvGetConfigResponse::TPtr &ev, const TActorContext &ctx) {
        auto &config = ev->Get()->Config->GetTableProfilesConfig();
        Profiles.Load(config);

        AlterTable(ctx);
        Become(&TAlterTableRPC::AlterStateWork);
    }

    void HandleWakeup(TEvents::TEvWakeup::TPtr &ev, const TActorContext &ctx) {
        switch (ev->Get()->Tag) {
        case WakeupTagGetConfig: {
            YDB_LOG_CRIT_CTX_COMP(ctx, NKikimrServices::GRPC_PROXY, "TAlterTableRPC: cannot get table profiles (timeout)");
            NYql::TIssues issues;
            issues.AddIssue(NYql::TIssue("Tables profiles config not available."));
            return Reply(StatusIds::UNAVAILABLE, issues, ctx);
        }
        default:
            TBase::HandleWakeup(ev, ctx);
        }
    }

    void SendConfigRequest(const TActorContext &ctx) {
        ui32 configKind = (ui32)NKikimrConsole::TConfigItem::TableProfilesConfigItem;
        ctx.Send(MakeConfigsDispatcherID(ctx.SelfID.NodeId()),
            new TEvConfigsDispatcher::TEvGetConfigRequest(configKind),
            IEventHandle::FlagTrackDelivery);
    }

    void PrepareAlterTableWithTxId() {
        using namespace NTxProxy;
        LogPrefix = TStringBuilder() << "[AlterTable" << OpType << ' ' << SelfId() << "] ";
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_PROXY, "Handle TEvTxUserProxy::TEvAllocateTxIdResult",
            {"logPrefix", LogPrefix});

        const auto* msg = ev->Get();
        TxId = msg->TxId;
        LogPrefix = TStringBuilder() << "[AlterTable" << OpType << ' ' << SelfId() << " TxId# " << TxId << "] ";

        Navigate(TablePath);
    }

    void Navigate(const TString& path) {
        auto paths = NKikimr::SplitPath(path);
        if (paths.empty()) {
            auto& ctx = TlsActivationContext->AsActorContext();
            TString error = TStringBuilder() << "Failed to split table path " << path;
            Request_->RaiseIssue(NYql::TIssue(error));
            return Reply(Ydb::StatusIds::BAD_REQUEST, ctx);
        }

        auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        navigate->DatabaseName = DatabaseName;

        auto& entry = navigate->ResultSet.emplace_back();
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.SyncVersion = OpType == EOp::SetColumnConstraint;
        entry.Path = std::move(paths);

        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate));
    }

    void Navigate(const TTableId& pathId) {
        auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        navigate->DatabaseName = DatabaseName;

        auto& entry = navigate->ResultSet.emplace_back();
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpList;
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
        entry.TableId = pathId;
        entry.ShowPrivatePath = true;

        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate));
    }

    static bool IsChangefeedOperation(EOp type) {
        switch (type) {
        case EOp::AddChangefeed:
        case EOp::DropChangefeed:
            return true;
        default:
            return false;
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext& ctx) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_PROXY, "Handle TEvTxProxySchemeCache::TEvNavigateKeySetResult",
            {"logPrefix", LogPrefix},
            {"errors", ev->Get()->Request.Get()->ErrorCount});

        NSchemeCache::TSchemeCacheNavigate* resp = ev->Get()->Request.Get();

        if (resp->ErrorCount > 0 || resp->ResultSet.empty()) {
            TStringBuilder builder;
            builder << "Unable to navigate:";

            for (const auto& entry : resp->ResultSet) {
                if (entry.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
                    builder << " " << JoinPath(entry.Path) << " status: " << entry.Status;
                }
            }

            TString error(builder);
            YDB_LOG_ERROR_COMP(NKikimrServices::TX_PROXY, error,
                {"logPrefix", LogPrefix});
            Request_->RaiseIssue(MakeIssue(NKikimrIssues::TIssuesIds::GENERIC_RESOLVE_ERROR, error));
            return Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
        }

        Y_ABORT_UNLESS(resp->ResultSet.size() == 1);
        const auto& entry = resp->ResultSet.front();

        switch (entry.Kind) {
        case NSchemeCache::TSchemeCacheNavigate::KindTable:
        case NSchemeCache::TSchemeCacheNavigate::KindColumnTable:
        case NSchemeCache::TSchemeCacheNavigate::KindExternalTable:
        case NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource:
        case NSchemeCache::TSchemeCacheNavigate::KindView:
            break; // table
        case NSchemeCache::TSchemeCacheNavigate::KindIndex:
            if (IsChangefeedOperation(OpType)) {
                break;
            }
            [[fallthrough]];
        default:
            Request_->RaiseIssue(MakeIssue(NKikimrIssues::TIssuesIds::GENERIC_RESOLVE_ERROR, TStringBuilder()
                << "Unable to nagivate: " << JoinPath(entry.Path) << " status: PathNotTable"));
            return Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
        }

        switch (OpType) {
        case EOp::AddIndex:
            return AlterTableOp(entry, ctx, [this]() {
                return std::make_unique<NSchemeShard::TEvIndexBuilder::TEvCreateRequest>(TxId, DatabaseName, std::move(IndexBuildSettings));
            });
        case EOp::Attribute:
            ResolvedPathId = resp->ResultSet.back().TableId.PathId;
            return AlterTable(ctx);
        case EOp::AddChangefeed:
        case EOp::DropChangefeed:
            if (entry.Kind != NSchemeCache::TSchemeCacheNavigate::KindIndex) {
                AlterTable(ctx);
            } else if (auto list = entry.ListNodeEntry) {
                if (list->Children.size() != 1) {
                    return Reply(Ydb::StatusIds::SCHEME_ERROR, ctx);
                }

                const auto& child = list->Children.at(0);
                AlterTable(ctx, CanonizePath(ChildPath(NKikimr::SplitPath(TablePath), child.Name)));
            } else {
                Navigate(entry.TableId);
            }
            break;
        case EOp::Compact:
            return AlterTableOp(entry, ctx, [this]() {
                return std::make_unique<NSchemeShard::TEvForcedCompaction::TEvCreateRequest>(TxId, DatabaseName, std::move(ForcedCompactionSettings));
            });
        case EOp::SetColumnConstraint:
            return SetColumnConstraint(entry, ctx);
        default:
            YDB_LOG_ERROR_COMP(NKikimrServices::TX_PROXY, "Got unexpected cache response",
                {"logPrefix", LogPrefix});
            return Reply(Ydb::StatusIds::INTERNAL_ERROR, ctx);
        }
    }

    bool CheckAlterAccess(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry, const TActorContext& ctx) {
        if (!UserToken || !entry.SecurityObject) {
            return true;
        }

        const ui32 access = NACLib::AlterSchema | NACLib::DescribeSchema;
        if (entry.SecurityObject->CheckAccess(access, *UserToken)) {
            return true;
        }

        YDB_LOG_WARN_COMP(NKikimrServices::TX_PROXY, "Access check failed",
            {"logPrefix", LogPrefix});
        Reply(Ydb::StatusIds::UNAUTHORIZED,
            TStringBuilder() << "Access denied"
                << " for# " << UserToken->GetUserSID()
                << ", path# " << CanonizePath(entry.Path)
                << ", access# " << NACLib::AccessRightsToString(access),
            NKikimrIssues::TIssuesIds::ACCESS_DENIED, ctx);
        return false;
    }

    void AlterTableOp(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry, const TActorContext& ctx, auto createEventFn) {
        if (!CheckAlterAccess(entry, ctx)) {
            return;
        }

        const auto& domainInfo = entry.DomainInfo;
        if (!domainInfo) {
            YDB_LOG_ERROR_COMP(NKikimrServices::TX_PROXY, "Got empty domain info",
                {"logPrefix", LogPrefix});
            return Reply(Ydb::StatusIds::INTERNAL_ERROR, ctx);
        }

        SendOpToSS(ctx, domainInfo->ExtractSchemeShard(), createEventFn);
    }

    void SendOpToSS(const TActorContext& ctx, ui64 schemeShardId, auto createEventFn) {
        SetSchemeShardId(schemeShardId);
        auto ev = createEventFn();
        if (UserToken) {
            ev->Record.SetUserSID(UserToken->GetUserSID());
        }
        ForwardToSchemeShard(ctx, std::move(ev));
    }

    void Handle(NSchemeShard::TEvIndexBuilder::TEvCreateResponse::TPtr& ev, const TActorContext& ctx) {
        const auto& response = ev->Get()->Record;
        const auto status = response.GetStatus();
        auto issuesProto = response.GetIssues();

        auto getDebugIssues = [issuesProto]() {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(issuesProto, issues);
            return issues.ToString();
        };

        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_PROXY, "Handle TEvIndexBuilder::TEvCreateResponse",
            {"logPrefix", LogPrefix},
            {"status", status},
            {"issues", getDebugIssues()},
            {"id", response.GetIndexBuild().GetId()});

        if (status == Ydb::StatusIds::SUCCESS) {
            if (response.HasSchemeStatus() && response.GetSchemeStatus() == NKikimrScheme::EStatus::StatusAlreadyExists) {
                Reply(status, issuesProto, ctx);
            } else if (GetOperationMode() == Ydb::Operations::OperationParams::SYNC) {
                DoSubscribe(ctx);
            } else {
                auto op = response.GetIndexBuild();
                Ydb::Operations::Operation operation;
                operation.set_id(NOperationId::ProtoToString(ToOperationId(op)));
                operation.set_ready(false);
                ReplyOperation(operation);
            }
        } else {
            Reply(status, issuesProto, ctx);
        }
    }

    void Handle(NSchemeShard::TEvForcedCompaction::TEvCreateResponse::TPtr& ev, const TActorContext& ctx) {
        const auto& response = ev->Get()->Record;
        const auto status = response.GetStatus();
        auto issuesProto = response.GetIssues();

        auto getDebugIssues = [issuesProto]() {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(issuesProto, issues);
            return issues.ToString();
        };

        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_PROXY, "Handle TEvForcedCompaction::TEvCreateResponse",
            {"logPrefix", LogPrefix},
            {"status", status},
            {"issues", getDebugIssues()},
            {"id", response.GetForcedCompaction().GetId()});

        if (status == Ydb::StatusIds::SUCCESS) {
            if (GetOperationMode() == Ydb::Operations::OperationParams::SYNC) {
                DoSubscribe(ctx);
            } else {
                auto op = response.GetForcedCompaction();
                Ydb::Operations::Operation operation;
                operation.set_id(NOperationId::ProtoToString(ToOperationId(op)));
                operation.set_ready(false);
                ReplyOperation(operation);
            }
        } else {
            Reply(status, issuesProto, ctx);
        }
    }

    void SetColumnConstraint(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry, const TActorContext& ctx) {
        if (!CheckAlterAccess(entry, ctx)) {
            return;
        }
        if (!entry.DomainInfo) {
            return Reply(Ydb::StatusIds::INTERNAL_ERROR, ctx);
        }

        SetSchemeShardId(entry.DomainInfo->ExtractSchemeShard());
        entry.TableId.PathId.ToProto(SetColumnConstraintSettings.MutableExpectedTableId());
        SetColumnConstraintSettings.SetExpectedSchemaVersion(entry.TableId.SchemaVersion);

        const auto& columns = SetColumnConstraintSettings.GetNotNullColumns();
        const bool hasExpressionDefault = AnyOf(entry.Columns, [&](const auto& pair) {
            const auto& column = pair.second;
            return column.DefaultExpression && !column.DefaultExpression->IsGenerated()
                && Find(columns.begin(), columns.end(), column.Name) != columns.end();
        });
        if (!hasExpressionDefault) {
            return StartSetColumnConstraint(ctx);
        }

        // Compile the same DDL as YQL so existing defaults are checked with the same type rules.
        TStringBuilder sql;
        sql << "ALTER TABLE " << QuoteYqlIdentifier(TablePath);
        const char* separator = " ";
        for (const auto& column : columns) {
            sql << separator << "ALTER COLUMN " << QuoteYqlIdentifier(column) << " SET NOT NULL";
            separator = ", ";
        }

        auto token = UserToken;
        if (!token) {
            token = MakeIntrusive<NACLib::TUserToken>(TString{}, TVector<TString>{});
        }
        auto guc = std::make_shared<TGUCSettings>();
        NKqp::TKqpQuerySettings querySettings(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
        querySettings.DocumentApiRestricted = false;
        NKqp::TKqpQueryId query(TString(NKqp::DefaultKikimrPublicClusterName), DatabaseName, "", sql,
            querySettings, nullptr, *guc);
        const auto userContext = MakeIntrusive<NKqp::TUserRequestContext>(
            Request_->GetTraceId().GetOrElse(TString{}), DatabaseName, GetProtoRequest()->session_id());
        ctx.Send(NKqp::MakeKqpCompileServiceID(ctx.SelfID.NodeId()), new NKqp::TEvKqp::TEvCompileRequest(
            token, Request_->GetPeerName(), Nothing(), TMaybe<NKqp::TKqpQueryId>(std::move(query)),
            /*keepInCache*/ false, /*isQueryActionPrepare*/ false, Request_->GetDeadline(), nullptr, guc,
            Nothing(), std::make_shared<std::atomic<bool>>(true), userContext));
    }

    void Handle(NKqp::TEvKqp::TEvCompileResponse::TPtr& ev, const TActorContext& ctx) {
        const auto& result = *ev->Get()->CompileResult;
        if (result.Status != Ydb::StatusIds::SUCCESS) {
            return Reply(result.Status, result.Issues, ctx);
        }

        if (!result.PreparedQuery) {
            return Reply(Ydb::StatusIds::INTERNAL_ERROR, ctx);
        }
        const auto& transactions = result.PreparedQuery->GetPhysicalQuery().GetTransactions();
        if (transactions.size() != 1 || !transactions[0].GetSchemeOperation().HasSetColumnConstraint()) {
            return Reply(Ydb::StatusIds::INTERNAL_ERROR, ctx);
        }
        const auto& validated = transactions[0].GetSchemeOperation().GetSetColumnConstraint();
        if (!validated.HasExpectedTableId()
            || TPathId::FromProto(validated.GetExpectedTableId()) != TPathId::FromProto(SetColumnConstraintSettings.GetExpectedTableId())
            || validated.GetExpectedSchemaVersion() != SetColumnConstraintSettings.GetExpectedSchemaVersion())
        {
            return Reply(Ydb::StatusIds::PRECONDITION_FAILED, "Table changed while checking SET NOT NULL",
                NKikimrIssues::TIssuesIds::DEFAULT_ERROR, ctx);
        }

        StartSetColumnConstraint(ctx);
    }

    void StartSetColumnConstraint(const TActorContext& ctx) {
        auto request = std::make_unique<NSchemeShard::TEvSetColumnConstraint::TEvCreateRequest>(
            TxId, DatabaseName, std::move(SetColumnConstraintSettings));
        if (UserToken) {
            request->Record.SetUserSID(UserToken->GetUserSID());
        }
        ForwardToSchemeShard(ctx, std::move(request));
    }

    void Handle(NSchemeShard::TEvSetColumnConstraint::TEvCreateResponse::TPtr& ev, const TActorContext& ctx) {
        const auto& response = ev->Get()->Record;
        if (response.GetStatus() != Ydb::StatusIds::SUCCESS) {
            return Reply(response.GetStatus(), response.GetIssues(), ctx);
        }
        if (GetOperationMode() == Ydb::Operations::OperationParams::SYNC) {
            return DoSubscribe(ctx);
        }

        NKikimrSetColumnConstraint::TSetColumnConstraint constraint;
        constraint.SetId(TxId);
        Ydb::Operations::Operation operation;
        operation.set_id(NOperationId::ProtoToString(ToOperationId(constraint)));
        operation.set_ready(false);
        ReplyOperation(operation);
    }

    void Handle(NSchemeShard::TEvSetColumnConstraint::TEvGetResponse::TPtr& ev, const TActorContext& ctx) {
        const auto& record = ev->Get()->Record;
        if (record.GetStatus() != Ydb::StatusIds::SUCCESS) {
            return Reply(record.GetStatus(), record.GetIssues(), ctx);
        }

        Ydb::Operations::Operation operation;
        ToOperation(record.GetSetColumnConstraint(), &operation);
        if (operation.issues().empty()) {
            operation.mutable_issues()->CopyFrom(record.GetIssues());
        }
        if (!operation.ready()) {
            return Reply(Ydb::StatusIds::INTERNAL_ERROR, ctx);
        }
        ReplyOperation(operation);
    }

    void GetIndexStatus(const TActorContext& ctx) {
        auto request = std::make_unique<NSchemeShard::TEvIndexBuilder::TEvGetRequest>(DatabaseName, TxId);
        ForwardToSchemeShard(ctx, std::move(request));
    }

    void GetCompactionStatus(const TActorContext& ctx) {
        auto request = std::make_unique<NSchemeShard::TEvForcedCompaction::TEvGetRequest>(DatabaseName, TxId);
        ForwardToSchemeShard(ctx, std::move(request));
    }

    void DoSubscribe(const TActorContext& ctx) {
        auto request = std::make_unique<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion>(TxId);
        ForwardToSchemeShard(ctx, std::move(request));
    }

    void OnNotifyTxCompletionResult(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev, const TActorContext& ctx) override {
        if (OpType == EOp::AddIndex) {
            GetIndexStatus(ctx);
        } else if (OpType == EOp::Compact) {
            GetCompactionStatus(ctx);
        } else if (OpType == EOp::SetColumnConstraint) {
            ForwardToSchemeShard(ctx, std::make_unique<NSchemeShard::TEvSetColumnConstraint::TEvGetRequest>(DatabaseName, TxId));
        } else {
            TBase::OnNotifyTxCompletionResult(ev, ctx);
        }
    }

    void Handle(NSchemeShard::TEvIndexBuilder::TEvGetResponse::TPtr& ev, const TActorContext& ctx) {
        const auto& record = ev->Get()->Record;

        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_PROXY, "Handle TEvIndexBuilder::TEvGetResponse",
            {"logPrefix", LogPrefix},
            {"record", record.ShortDebugString()});

        if (record.GetStatus() != Ydb::StatusIds::SUCCESS) {
            Request_->ReplyWithYdbStatus(record.GetStatus());
        } else {
            Ydb::Operations::Operation op;
            ::NKikimr::NGRpcService::ToOperation(record.GetIndexBuild(), &op);
            Request_->SendOperation(op);
        }
        Die(ctx);
    }

    void Handle(NSchemeShard::TEvForcedCompaction::TEvGetResponse::TPtr& ev, const TActorContext& ctx) {
        const auto& record = ev->Get()->Record;

        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_PROXY, "Handle TEvForcedCompaction::TEvGetResponse",
            {"logPrefix", LogPrefix},
            {"record", record.ShortDebugString()});

        if (record.GetStatus() != Ydb::StatusIds::SUCCESS) {
            Request_->ReplyWithYdbStatus(record.GetStatus());
        } else {
            Ydb::Operations::Operation op;
            ::NKikimr::NGRpcService::ToOperation(record.GetForcedCompaction(), &op);
            Request_->SendOperation(op);
        }
        Die(ctx);
    }

    void AlterTable(const TActorContext &ctx, const TMaybe<TString>& overridePath = {}) {
        const auto* req = GetProtoRequest();
        Ydb::Table::AlterTableRequest requestWithNormalizedPaths;
        if ((req->has_set_ttl_settings() && req->set_ttl_settings().has_tiered_ttl())
            || req->add_columns_size() || req->alter_columns_size()) {
            requestWithNormalizedPaths.CopyFrom(*req);
            if (req->has_set_ttl_settings() && req->set_ttl_settings().has_tiered_ttl()) {
                NormalizeTtlStoragePaths(*requestWithNormalizedPaths.mutable_set_ttl_settings(), *Request_);
            }
            const auto normalizeSequences = [this](auto& columns) {
                for (auto& column : columns) {
                    if (column.has_from_sequence()) {
                        auto* sequence = column.mutable_from_sequence();
                        sequence->set_name(Request_->NormalizePath(sequence->name()));
                    }
                }
            };
            normalizeSequences(*requestWithNormalizedPaths.mutable_add_columns());
            normalizeSequences(*requestWithNormalizedPaths.mutable_alter_columns());
            req = &requestWithNormalizedPaths;
        }

        std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposeRequest = CreateProposeTransaction();
        auto modifyScheme = proposeRequest->Record.MutableTransaction()->MutableModifyScheme();
        modifyScheme->SetAllowAccessToPrivatePaths(overridePath.Defined());
        Ydb::StatusIds::StatusCode code;
        TString error;
        if (!BuildAlterTableModifyScheme(overridePath.GetOrElse(TablePath), req, modifyScheme, Profiles, ResolvedPathId, code, error)) {
            NYql::TIssues issues;
            issues.AddIssue(NYql::TIssue(error));
            return Reply(code, issues, ctx);
        }

        ctx.Send(MakeTxProxyID(), proposeRequest.release());
    }

    ui64 TxId = 0;
    const TString DatabaseName;
    const TString TablePath;
    TString LogPrefix;
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    TPathId ResolvedPathId;
    TTableProfiles Profiles;
    EOp OpType;
    NKikimrIndexBuilder::TIndexBuildSettings IndexBuildSettings;
    NKikimrForcedCompaction::TForcedCompactionSettings ForcedCompactionSettings;
    NKikimrSetColumnConstraint::TSetColumnConstraintSettings SetColumnConstraintSettings;
};

void DoAlterTableRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TAlterTableRPC(p.release()));
}

template<>
IActor* TEvAlterTableRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return new TAlterTableRPC(msg);
}


} // namespace NKikimr
} // namespace NGRpcService
