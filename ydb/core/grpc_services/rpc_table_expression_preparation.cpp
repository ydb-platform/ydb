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

namespace NKikimr::NGRpcService {
namespace {

using namespace NKqp;
using namespace NKqp::NPrivateEvents;
using Ydb::StatusIds;
using NKikimrSchemeOp::TColumnDescription;
using NKikimrSchemeOp::TModifyScheme;
using NKikimrSchemeOp::TTableDescription;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;

const TTableDescription* FindRowTable(const TModifyScheme& operation) {
    switch (operation.GetOperationType()) {
        case NKikimrSchemeOp::ESchemeOpCreateTable:
            return &operation.GetCreateTable();
        case NKikimrSchemeOp::ESchemeOpCreateIndexedTable:
            return &operation.GetCreateIndexedTable().GetTableDescription();
        case NKikimrSchemeOp::ESchemeOpAlterTable:
            return &operation.GetAlterTable();
        default:
            return nullptr;
    }
}

TTableDescription* MutableRowTable(TModifyScheme& operation) {
    switch (operation.GetOperationType()) {
        case NKikimrSchemeOp::ESchemeOpCreateTable:
            return operation.MutableCreateTable();
        case NKikimrSchemeOp::ESchemeOpCreateIndexedTable:
            return operation.MutableCreateIndexedTable()->MutableTableDescription();
        case NKikimrSchemeOp::ESchemeOpAlterTable:
            return operation.MutableAlterTable();
        default:
            return nullptr;
    }
}

TString FindSequenceDependencyError(const TTableDescription& table) {
    const auto sequenceColumns = GetSequenceBackedColumns(table);
    for (const auto& column : table.GetColumns()) {
        if (auto error = CheckStoredGeneratedSequenceDependency(column, sequenceColumns)) {
            return error;
        }
    }
    return {};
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
            return HandleTimeout();
        }

        if (const auto& database = Proposal->Record.GetDatabaseName(); !database.empty()) {
            Database = NSchemeHelpers::CanonizePath(database);
        }
        Become(&TThis::StateWork);
        Schedule(Deadline - now, new TEvents::TEvWakeup());

        if (IsAlterTable()) {
            return RequestAlterTableSchema();
        }
        if (Database.empty()) {
            return StartCreateDirectoryLookup();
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
    enum class EDiscoveryMode {
        PreferLocal,
        BoardOnly,
    };

    enum class ESchemaLookup : ui64 {
        AlterTable,
        CreateDirectory,
        ValidationDatabase,
    };

    struct TAlterChanges {
        THashMap<TStringBuf, const TColumnDescription*> Expressions;
        THashMap<TStringBuf, bool> NotNullOverrides;
        bool NeedsRowContext = false;
    };

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleSchemaLookup);
            hFunc(TEvDiscovery::TEvDiscoveryData, HandleDiscoveryResult);
            hFunc(TEvDiscovery::TEvError, HandleDiscoveryError);
            hFunc(TEvValidateColumnExpressionsResponse, HandleValidationResponse);
            hFunc(TEvents::TEvUndelivered, HandleUndelivered);
            cFunc(TEvents::TSystem::Wakeup, HandleTimeout);
            cFunc(TEvents::TSystem::Poison, PassAway);
        }
    }

    const TModifyScheme& ModifyScheme() const {
        return Proposal->Record.GetTransaction().GetModifyScheme();
    }

    TModifyScheme& MutableModifyScheme() {
        return *Proposal->Record.MutableTransaction()->MutableModifyScheme();
    }

    bool IsAlterTable() const {
        return ModifyScheme().GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable;
    }

    void SendSchemaLookup(THolder<TNavigate> navigate, ESchemaLookup purpose) {
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()),
            IEventHandle::FlagTrackDelivery, static_cast<ui64>(purpose));
    }

    void RequestAlterTableSchema() {
        auto navigate = MakeHolder<TNavigate>();
        navigate->DatabaseName = Proposal->Record.GetDatabaseName();
        navigate->UserToken = UserToken;

        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = NKikimr::SplitPath(TablePath);
        entry.Operation = TNavigate::OpTable;
        entry.SyncVersion = true;
        entry.Access = NACLib::AlterSchema;
        SendSchemaLookup(std::move(navigate), ESchemaLookup::AlterTable);
    }

    void StartCreateDirectoryLookup() {
        const auto& scheme = ModifyScheme();
        // Without a database header, the table name holds the full path relative to the scheme root.
        CreateDirectoryPath = NKikimr::SplitPath(JoinPath({scheme.GetWorkingDir(), FindRowTable(scheme)->GetName()}));
        if (!CreateDirectoryPath.empty()) {
            CreateDirectoryPath.pop_back();
        }
        RequestCreateDirectoryBatch();
    }

    void RequestCreateDirectoryBatch() {
        if (TActivationContext::Now() >= Deadline) {
            return HandleTimeout();
        }
        if (CreateDirectoryPath.empty()) {
            return Finish(StatusIds::SCHEME_ERROR, "Cannot resolve the table directory for column expression validation");
        }

        constexpr size_t BatchSize = 8;
        const size_t count = Min(BatchSize, CreateDirectoryPath.size());
        auto navigate = MakeHolder<TNavigate>();
        navigate->ResultSet.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            auto& entry = navigate->ResultSet.emplace_back();
            entry.Path = CreateDirectoryPath;
            entry.Operation = TNavigate::OpPath;
            entry.RedirectRequired = false;
            entry.SyncVersion = true;
            CreateDirectoryPath.pop_back();
        }

        SendSchemaLookup(std::move(navigate), ESchemaLookup::CreateDirectory);
    }

    void RequestValidationDatabase(const TNavigate::TEntry& source) {
        if (!source.DomainInfo) {
            return Finish(StatusIds::UNAVAILABLE, "Database information is unavailable for column expression validation");
        }

        auto navigate = MakeHolder<TNavigate>();
        auto& entry = navigate->ResultSet.emplace_back();
        entry.TableId = source.DomainInfo->DomainKey;
        entry.RequestType = TNavigate::TEntry::ERequestType::ByTableId;
        entry.Operation = TNavigate::OpPath;
        entry.RedirectRequired = false;
        SendSchemaLookup(std::move(navigate), ESchemaLookup::ValidationDatabase);
    }

    void HandleSchemaLookup(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& entries = ev->Get()->Request->ResultSet;
        const auto purpose = static_cast<ESchemaLookup>(ev->Cookie);
        if (purpose == ESchemaLookup::CreateDirectory) {
            return HandleCreateDirectory(entries);
        }

        Y_ENSURE(entries.size() == 1);
        if (purpose == ESchemaLookup::AlterTable) {
            return HandleAlterTableSchema(entries.front());
        }
        HandleValidationDatabase(entries.front());
    }

    void HandleCreateDirectory(const TVector<TNavigate::TEntry>& entries) {
        // TxProxy can create missing directories along the requested table path.
        for (const auto& entry : entries) {
            switch (entry.Status) {
                case TNavigate::EStatus::Ok:
                    return RequestValidationDatabase(entry);
                case TNavigate::EStatus::PathErrorUnknown:
                    continue;
                case TNavigate::EStatus::LookupError:
                case TNavigate::EStatus::RedirectLookupError:
                    return Finish(StatusIds::UNAVAILABLE, "Cannot load the table directory for validation");
                default:
                    return Finish(StatusIds::SCHEME_ERROR, "Cannot resolve the table directory for column expression validation");
            }
        }
        RequestCreateDirectoryBatch();
    }

    void HandleValidationDatabase(const TNavigate::TEntry& entry) {
        if (entry.Status != TNavigate::EStatus::Ok || entry.Path.empty()) {
            return Finish(StatusIds::UNAVAILABLE, "Cannot resolve the database for column expression validation");
        }
        Database = NKikimr::CanonizePath(entry.Path);
        StartValidation();
    }

    void HandleAlterTableSchema(const TNavigate::TEntry& entry) {
        switch (entry.Status) {
            case TNavigate::EStatus::Ok:
                break;
            case TNavigate::EStatus::AccessDenied:
                return Finish(StatusIds::UNAUTHORIZED, "Access denied to table schema");
            case TNavigate::EStatus::LookupError:
            case TNavigate::EStatus::RedirectLookupError:
                return Finish(StatusIds::UNAVAILABLE, "Cannot load the table schema for validation");
            default:
                return Finish(StatusIds::SCHEME_ERROR, "Cannot resolve the table for column expression validation");
        }

        const auto& tableId = entry.TableId;
        if (entry.Kind != TNavigate::KindTable || !tableId.SysViewInfo.empty()) {
            return Finish(StatusIds::UNSUPPORTED, "Column expressions are supported only in row tables");
        }
        if (!tableId.SchemaVersion) {
            return Finish(StatusIds::UNAVAILABLE, "Table schema version is unavailable");
        }
        if (!BuildAlterValidationSchema(entry)) {
            return;
        }

        NSchemeHelpers::SetAlterTableVersionGuard(MutableModifyScheme(), tableId.PathId, tableId.SchemaVersion);
        if (Database.empty()) {
            return RequestValidationDatabase(entry);
        }
        StartValidation();
    }

    bool CollectAlterChanges(TAlterChanges& changes) {
        for (const auto& column : ModifyScheme().GetAlterTable().GetColumns()) {
            const auto& name = column.GetName();
            if (!column.HasType() && column.HasNotNull()) {
                changes.NotNullOverrides[name] = column.GetNotNull();
            }
            if (!column.HasDefaultFromExpression()) {
                continue;
            }

            if (!changes.Expressions.emplace(name, &column).second) {
                Finish(StatusIds::BAD_REQUEST, TStringBuilder() << "Duplicate column: " << name);
                return false;
            }
            ColumnsToValidate.insert(name);
            changes.NeedsRowContext |= !column.GetDefaultFromExpression().GetWritable();
        }
        return true;
    }

    bool AddExistingColumns(const TNavigate::TEntry& entry, TAlterChanges& changes) {
        for (const auto& [_, column] : entry.Columns) {
            const auto* change = changes.Expressions.Value(column.Name, nullptr);
            if (!change && !changes.NeedsRowContext) {
                continue;
            }
            if (change && change->HasType()) {
                Finish(StatusIds::SCHEME_ERROR, TStringBuilder() << "Column already exists: " << column.Name);
                return false;
            }

            auto& description = *AlterValidationSchema.AddColumns();
            description.SetName(column.Name);
            description.SetType(NScheme::TypeName(column.PType, column.PTypeMod));
            if (auto type = NScheme::ProtoColumnTypeFromTypeInfoMod(column.PType, column.PTypeMod); type.TypeInfo) {
                *description.MutableTypeInfo() = *type.TypeInfo;
            }
            description.SetNotNull(entry.NotNullColumns.contains(column.Name));

            if (!change) {
                if (column.IsDefaultFromExpression() && !column.DefaultExpression->Writable) {
                    description.MutableDefaultFromExpression()->SetWritable(false);
                }
                continue;
            }

            const auto& expression = change->GetDefaultFromExpression();
            // Generated expressions use the existing row schema. SET DEFAULT uses the new nullability.
            if (expression.GetWritable()) {
                if (const auto* notNull = changes.NotNullOverrides.FindPtr(column.Name)) {
                    description.SetNotNull(*notNull);
                }
            }
            *description.MutableDefaultFromExpression() = expression;
            changes.Expressions.erase(column.Name);
        }
        return true;
    }

    bool BuildAlterValidationSchema(const TNavigate::TEntry& entry) {
        TAlterChanges changes;
        if (!CollectAlterChanges(changes) || !AddExistingColumns(entry, changes)) {
            return false;
        }

        for (const auto& [name, column] : changes.Expressions) {
            if (!column->HasType()) {
                Finish(StatusIds::SCHEME_ERROR, TStringBuilder() << "Unknown column: " << name);
                return false;
            }
            *AlterValidationSchema.AddColumns() = *column;
        }
        return true;
    }

    void StartValidation() {
        const auto& tenant = AppData()->TenantName;
        const bool sameDatabase = NSchemeHelpers::CanonizePath(tenant) == Database;
        if (sameDatabase || (tenant.empty() && NKikimr::SplitPath(Database).size() == 1)) {
            return SendValidation(SelfId().NodeId(), Database);
        }
        StartDiscovery(EDiscoveryMode::PreferLocal);
    }

    void StartDiscovery(EDiscoveryMode mode) {
        CanRetryViaBoard = mode == EDiscoveryMode::PreferLocal;
        const auto localService = CanRetryViaBoard ? MakeKqpCompileServiceID(SelfId().NodeId()) : TActorId{};
        Discoverer = Register(CreateDiscoverer(MakeKqpResourceExchangeBoardPath, Database, SelfId(), localService));
    }

    bool TryRetryViaBoard() {
        if (!CanRetryViaBoard) {
            return false;
        }
        StartDiscovery(EDiscoveryMode::BoardOnly);
        return true;
    }

    void HandleDiscoveryResult(TEvDiscovery::TEvDiscoveryData::TPtr& ev) {
        if (ev->Sender != Discoverer) {
            return;
        }
        Discoverer = {};

        const auto& result = *ev->Get();
        if (result.LocalNodeId) {
            return SendValidation(result.LocalNodeId, result.Database);
        }

        CanRetryViaBoard = false;
        if (result.InfoEntries.empty()) {
            return Finish(StatusIds::UNAVAILABLE, "No KQP node found for column expression validation");
        }
        const auto candidate = std::next(result.InfoEntries.begin(), RandomNumber(result.InfoEntries.size()));
        SendValidation(candidate->first.NodeId(), result.Database);
    }

    void HandleDiscoveryError(TEvDiscovery::TEvError::TPtr& ev) {
        if (ev->Sender != Discoverer) {
            return;
        }
        Discoverer = {};
        Finish(StatusIds::UNAVAILABLE, ev->Get()->Error);
    }

    void SendValidation(ui32 node, const TString& computeDatabase) {
        if (TActivationContext::Now() >= Deadline) {
            return HandleTimeout();
        }

        auto request = IsAlterTable()
            ? MakeHolder<TEvValidateColumnExpressionsRequest>(AlterValidationSchema, Deadline, &ColumnsToValidate)
            : MakeHolder<TEvValidateColumnExpressionsRequest>(*FindRowTable(ModifyScheme()), Deadline);
        request->Record.SetLogicalDatabase(Database);
        request->Record.SetExpectedComputeDatabase(computeDatabase);

        const auto compiler = node == SelfId().NodeId() ? MakeKqpCompileServiceID(node) : MakeKqpColumnExpressionValidationID(node);
        ValidationInFlight = true;
        Send(compiler, request.Release(), IEventHandle::FlagTrackDelivery, ++ValidationCookie);
    }

    bool TakeValidationReply(ui64 cookie) {
        if (!ValidationInFlight || cookie != ValidationCookie) {
            return false;
        }
        ValidationInFlight = false;
        return true;
    }

    void HandleValidationResponse(TEvValidateColumnExpressionsResponse::TPtr& ev) {
        if (!TakeValidationReply(ev->Cookie)) {
            return;
        }
        if (TActivationContext::Now() >= Deadline) {
            return HandleTimeout();
        }

        const auto& response = ev->Get()->Record;
        const auto status = response.GetStatus();
        if (status == StatusIds::UNAVAILABLE && TryRetryViaBoard()) {
            return;
        }
        if (status != StatusIds::SUCCESS) {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(response.GetIssues(), issues);
            return Finish(status, std::move(issues));
        }
        if (!response.HasResult()) {
            return Finish(StatusIds::INTERNAL_ERROR, "Missing column expression validation result");
        }

        ApplyValidationResult(response.GetResult());
    }

    void ApplyValidationResult(const TTableDescription& validatedColumns) {
        auto& table = *MutableRowTable(MutableModifyScheme());
        TString error;
        if (!ApplyColumnExpressionValidationResult(table, validatedColumns, error)) {
            return Finish(StatusIds::INTERNAL_ERROR, std::move(error));
        }

        if (!IsAlterTable()) {
            if (auto error = FindSequenceDependencyError(table)) {
                return Finish(StatusIds::BAD_REQUEST, std::move(error));
            }
        }
        Finish(StatusIds::SUCCESS);
    }

    void HandleUndelivered(TEvents::TEvUndelivered::TPtr& ev) {
        const auto eventType = ev->Get()->SourceType;
        if (eventType == TEvTxProxySchemeCache::TEvNavigateKeySet::EventType) {
            return Finish(StatusIds::UNAVAILABLE, "Cannot request the table schema for validation");
        }
        if (eventType != TEvValidateColumnExpressionsRequest::EventType || !TakeValidationReply(ev->Cookie)) {
            return;
        }
        if (TryRetryViaBoard()) {
            return;
        }
        Finish(StatusIds::UNAVAILABLE, "Cannot deliver column expression validation request");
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
    TVector<TString> CreateDirectoryPath;
    TActorId Discoverer;
    ui64 ValidationCookie = 0;
    bool ValidationInFlight = false;
    bool CanRetryViaBoard = true;
    TTableDescription AlterValidationSchema;
    THashSet<TString> ColumnsToValidate;
};

} // namespace

bool TableProposalHasExpressions(const TEvTxUserProxy::TEvProposeTransaction& proposal) {
    const auto* table = FindRowTable(proposal.Record.GetTransaction().GetModifyScheme());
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
