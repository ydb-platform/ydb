#include "rpc_table_expression_preparation.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/discovery/discovery.h>
#include <ydb/core/kqp/common/compilation/column_expressions.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/gateway/utils/scheme_helpers.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/scheme_type_info.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/library/yql/public/ydb_issue/ydb_issue_message.h>

#include <util/generic/algorithm.h>
#include <util/random/random.h>

#include <iterator>
#include <type_traits>

namespace NKikimr::NGRpcService {
namespace {

using namespace NKqp;
using namespace NKqp::NPrivateEvents;
using Ydb::StatusIds;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;

template <typename TOperation>
auto GetRowTable(TOperation& operation) -> std::conditional_t<std::is_const_v<TOperation>,
    const NKikimrSchemeOp::TTableDescription*, NKikimrSchemeOp::TTableDescription*>
{
    switch (operation.GetOperationType()) {
        case NKikimrSchemeOp::ESchemeOpCreateTable:
            if constexpr (std::is_const_v<TOperation>) {
                return &operation.GetCreateTable();
            } else {
                return operation.MutableCreateTable();
            }
        case NKikimrSchemeOp::ESchemeOpCreateIndexedTable:
            if constexpr (std::is_const_v<TOperation>) {
                return &operation.GetCreateIndexedTable().GetTableDescription();
            } else {
                return operation.MutableCreateIndexedTable()->MutableTableDescription();
            }
        case NKikimrSchemeOp::ESchemeOpAlterTable:
            if constexpr (std::is_const_v<TOperation>) {
                return &operation.GetAlterTable();
            } else {
                return operation.MutableAlterTable();
            }
        default:
            return nullptr;
    }
}

class TTableExpressionPreparation : public TActorBootstrapped<TTableExpressionPreparation> {
public:
    TTableExpressionPreparation(const TActorId& replyTo, std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposal,
        TString tablePath, TIntrusiveConstPtr<NACLib::TUserToken> userToken, TInstant deadline)
        : ReplyTo(replyTo)
        , Proposal(std::move(proposal))
        , TablePath(std::move(tablePath))
        , UserToken(std::move(userToken))
        , Deadline(deadline)
    {}

    void Bootstrap() {
        const auto now = TActivationContext::Now();
        if (now >= Deadline) {
            return Finish(StatusIds::TIMEOUT, "Column expression validation timed out");
        }
        const auto& database = Proposal->Record.GetDatabaseName();
        Database = NSchemeHelpers::CanonizePath(database.empty() ? AppData()->DomainsInfo->GetDomain()->Name : database);
        Become(&TThis::StateWork);
        Schedule(Deadline - now, new TEvents::TEvWakeup());

        if (IsAlterTable()) {
            auto navigate = MakeHolder<TNavigate>();
            navigate->DatabaseName = Database;
            navigate->UserToken = UserToken;
            auto& entry = navigate->ResultSet.emplace_back();
            entry.Path = NKikimr::SplitPath(TablePath);
            entry.Operation = TNavigate::OpTable;
            entry.SyncVersion = true;
            entry.Access = NACLib::AlterSchema;
            Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()), IEventHandle::FlagTrackDelivery);
            return;
        }
        StartValidation();
    }

    void PassAway() override {
        if (Discoverer) {
            Send(Discoverer, new TEvents::TEvPoisonPill());
        }
        TActorBootstrapped<TTableExpressionPreparation>::PassAway();
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvDiscovery::TEvDiscoveryData, Handle);
            hFunc(TEvDiscovery::TEvError, Handle);
            hFunc(TEvValidateColumnExpressionsResponse, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            cFunc(TEvents::TSystem::Wakeup, HandleTimeout);
            cFunc(TEvents::TSystem::Poison, PassAway);
        }
    }

    const auto& ModifyScheme() const {
        return Proposal->Record.GetTransaction().GetModifyScheme();
    }

    auto& MutableModifyScheme() {
        return *Proposal->Record.MutableTransaction()->MutableModifyScheme();
    }

    bool IsAlterTable() const {
        return ModifyScheme().GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable;
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& result = ev->Get()->Request->ResultSet;
        Y_ENSURE(result.size() == 1);
        const auto& entry = result.front();
        if (entry.Status == TNavigate::EStatus::AccessDenied) {
            return Finish(StatusIds::UNAUTHORIZED, "Access denied to table schema");
        }
        if (entry.Status == TNavigate::EStatus::LookupError || entry.Status == TNavigate::EStatus::RedirectLookupError) {
            return Finish(StatusIds::UNAVAILABLE, "Cannot load the table schema for validation");
        }
        if (entry.Status != TNavigate::EStatus::Ok) {
            return Finish(StatusIds::SCHEME_ERROR, "Cannot resolve the table for column expression validation");
        }
        if (entry.Kind != TNavigate::KindTable || !entry.TableId.SysViewInfo.empty()) {
            return Finish(StatusIds::UNSUPPORTED, "Column expressions are supported only in row tables");
        }
        if (!entry.TableId.SchemaVersion) {
            return Finish(StatusIds::UNAVAILABLE, "Table schema version is unavailable");
        }

        const auto& changes = GetRowTable(ModifyScheme())->GetColumns();
        THashMap<TStringBuf, const NKikimrSchemeOp::TColumnDescription*> expressions;
        THashMap<TStringBuf, bool> notNullOverrides;
        bool hasGenerated = false;
        for (const auto& change : changes) {
            if (!change.HasType() && change.HasNotNull()) {
                notNullOverrides[change.GetName()] = change.GetNotNull();
            }
            if (change.HasDefaultFromExpression()) {
                if (!expressions.emplace(change.GetName(), &change).second) {
                    return Finish(StatusIds::BAD_REQUEST, TStringBuilder() << "Duplicate column: " << change.GetName());
                }
                ColumnsToValidate.insert(change.GetName());
                hasGenerated |= !change.GetDefaultFromExpression().GetWritable();
            }
        }

        for (const auto& [_, column] : entry.Columns) {
            const auto* change = expressions.FindPtr(column.Name);
            if (!change && !hasGenerated) {
                continue;
            }
            if (change && (*change)->HasType()) {
                return Finish(StatusIds::SCHEME_ERROR, TStringBuilder() << "Column already exists: " << column.Name);
            }

            auto& description = *AlterSchema.AddColumns();
            description.SetName(column.Name);
            description.SetType(NScheme::TypeName(column.PType, column.PTypeMod));
            if (auto type = NScheme::ProtoColumnTypeFromTypeInfoMod(column.PType, column.PTypeMod); type.TypeInfo) {
                *description.MutableTypeInfo() = *type.TypeInfo;
            }
            description.SetNotNull(entry.NotNullColumns.contains(column.Name));
            if (change) {
                const auto& expression = (*change)->GetDefaultFromExpression();
                if (expression.GetWritable()) {
                    if (const auto* notNull = notNullOverrides.FindPtr(column.Name)) {
                        description.SetNotNull(*notNull);
                    }
                }
                *description.MutableDefaultFromExpression() = expression;
                expressions.erase(column.Name);
            } else if (column.IsDefaultFromExpression() && !column.DefaultExpression->Writable) {
                description.MutableDefaultFromExpression()->SetWritable(false);
            }
        }

        for (const auto& [name, change] : expressions) {
            if (!change->HasType()) {
                return Finish(StatusIds::SCHEME_ERROR, TStringBuilder() << "Unknown column: " << name);
            }
            *AlterSchema.AddColumns() = *change;
        }

        NSchemeHelpers::SetAlterTableVersionGuard(MutableModifyScheme(), entry.TableId.PathId, entry.TableId.SchemaVersion);
        StartValidation();
    }

    void StartValidation() {
        const auto& tenant = AppData()->TenantName;
        if (NSchemeHelpers::CanonizePath(tenant) == Database || (tenant.empty() && NKikimr::SplitPath(Database).size() == 1)) {
            return SendValidation(SelfId().NodeId(), Database);
        }
        Discover(/*preferLocal=*/true);
    }

    void Discover(bool preferLocal = false) {
        TriedDiscovery = !preferLocal;
        const auto preferredLocalService = preferLocal ? MakeKqpCompileServiceID(SelfId().NodeId()) : TActorId{};
        Discoverer = Register(CreateDiscoverer(MakeKqpResourceExchangeBoardPath, Database, SelfId(), preferredLocalService));
    }

    void Handle(TEvDiscovery::TEvDiscoveryData::TPtr& ev) {
        if (ev->Sender != Discoverer) {
            return;
        }
        Discoverer = {};
        const auto& result = *ev->Get();
        if (result.LocalNodeId) {
            return SendValidation(result.LocalNodeId, result.Database);
        }
        TriedDiscovery = true;
        if (result.InfoEntries.empty()) {
            return Finish(StatusIds::UNAVAILABLE, "No KQP node found for column expression validation");
        }
        const auto node = std::next(result.InfoEntries.begin(), RandomNumber(result.InfoEntries.size()))->first.NodeId();
        SendValidation(node, result.Database);
    }

    void Handle(TEvDiscovery::TEvError::TPtr& ev) {
        if (ev->Sender == Discoverer) {
            Discoverer = {};
            Finish(StatusIds::UNAVAILABLE, ev->Get()->Error);
        }
    }

    void SendValidation(ui32 node, const TString& computeDatabase) {
        if (TActivationContext::Now() >= Deadline) {
            return HandleTimeout();
        }
        const bool isAlter = IsAlterTable();
        const auto& schema = isAlter ? AlterSchema : *GetRowTable(ModifyScheme());
        auto request = MakeHolder<TEvValidateColumnExpressionsRequest>(schema, Deadline,
            isAlter ? &ColumnsToValidate : nullptr);
        request->Record.SetLogicalDatabase(Database);
        request->Record.SetExpectedComputeDatabase(computeDatabase);
        const auto compiler = node == SelfId().NodeId() ? MakeKqpCompileServiceID(node) : MakeKqpColumnExpressionValidationID(node);
        ValidationInFlight = true;
        Send(compiler, request.Release(), IEventHandle::FlagTrackDelivery, ++Cookie);
    }

    void Handle(TEvValidateColumnExpressionsResponse::TPtr& ev) {
        if (!ValidationInFlight || ev->Cookie != Cookie) {
            return;
        }
        ValidationInFlight = false;
        if (TActivationContext::Now() >= Deadline) {
            return HandleTimeout();
        }

        const auto& result = ev->Get()->Record;
        if (result.GetStatus() == StatusIds::UNAVAILABLE && !TriedDiscovery) {
            return Discover();
        }
        if (result.GetStatus() != StatusIds::SUCCESS) {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(result.GetIssues(), issues);
            return Finish(result.GetStatus(), std::move(issues));
        }
        if (!result.HasResult()) {
            return Finish(StatusIds::INTERNAL_ERROR, "Missing column expression validation result");
        }

        auto& table = *GetRowTable(MutableModifyScheme());
        TString error;
        if (!ApplyColumnExpressionValidationResult(table, result.GetResult(), error)) {
            return Finish(StatusIds::INTERNAL_ERROR, std::move(error));
        }
        if (!IsAlterTable()) {
            const auto sequenceColumns = GetSequenceBackedColumns(table);
            for (const auto& column : table.GetColumns()) {
                if (auto error = CheckStoredGeneratedSequenceDependency(column, sequenceColumns)) {
                    return Finish(StatusIds::BAD_REQUEST, std::move(error));
                }
            }
        }
        Finish(StatusIds::SUCCESS);
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == TEvTxProxySchemeCache::TEvNavigateKeySet::EventType) {
            return Finish(StatusIds::UNAVAILABLE, "Cannot request the table schema for validation");
        }
        if (ValidationInFlight && ev->Cookie == Cookie && ev->Get()->SourceType == TEvValidateColumnExpressionsRequest::EventType) {
            ValidationInFlight = false;
            if (!TriedDiscovery) {
                return Discover();
            }
            Finish(StatusIds::UNAVAILABLE, "Cannot deliver column expression validation request");
        }
    }

    void HandleTimeout() {
        Finish(StatusIds::TIMEOUT, "Column expression validation timed out");
    }

    void Finish(StatusIds::StatusCode status, TString error) {
        Finish(status, NYql::TIssues{MakeIssue(NKikimrIssues::TIssuesIds::DEFAULT_ERROR, std::move(error))});
    }

    void Finish(StatusIds::StatusCode status, NYql::TIssues issues = {}) {
        Send(ReplyTo, new TEvTableExpressionsPrepared(std::move(Proposal), status, std::move(issues)));
        PassAway();
    }

    const TActorId ReplyTo;
    std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> Proposal;
    const TString TablePath;
    const TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    const TInstant Deadline;
    TString Database;
    TActorId Discoverer;
    ui64 Cookie = 0;
    bool ValidationInFlight = false;
    bool TriedDiscovery = false;
    NKikimrSchemeOp::TTableDescription AlterSchema;
    THashSet<TString> ColumnsToValidate;
};

} // namespace

bool TableProposalHasExpressions(const TEvTxUserProxy::TEvProposeTransaction& proposal) {
    const auto* table = GetRowTable(proposal.Record.GetTransaction().GetModifyScheme());
    return table && AnyOf(table->GetColumns(), [](const auto& column) {
        return column.HasDefaultFromExpression();
    });
}

IActor* CreateTableExpressionPreparation(const TActorId& replyTo,
    std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposal, TString tablePath,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken, TInstant deadline)
{
    return new TTableExpressionPreparation(replyTo, std::move(proposal), std::move(tablePath), std::move(userToken), deadline);
}

} // namespace NKikimr::NGRpcService
