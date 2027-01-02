#include "rpc_table_expression_preparation.h"

#include "alter_expression_validation/schema.h"
#include "base/base.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/kqp/common/column_expression_validation/client.h>
#include <ydb/core/kqp/gateway/utils/scheme_helpers.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/array_ref.h>
#include <util/string/builder.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::GRPC_SERVER

namespace NKikimr::NGRpcService {
namespace {

using TValidationClient = NKqp::TColumnExpressionValidationClient;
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
        TIntrusiveConstPtr<NACLib::TUserToken> userToken, TInstant deadline)
        : ReplyTo(replyTo)
        , Proposal(std::move(proposal))
        , UserToken(std::move(userToken))
        , Deadline(deadline)
    {}

    void Bootstrap() {
        const auto now = TActivationContext::Now();
        if (now >= Deadline) {
            return HandleTimeout();
        }

        if (const auto& database = Proposal->Record.GetDatabaseName(); !database.empty()) {
            Database = NKikimr::CanonizePath(database);
        }
        Become(&TThis::StateWork);
        Schedule(Deadline - now, new TEvents::TEvWakeup());

        if (IsAlterTable()) {
            return RequestAlterTableSchema();
        }
        if (Database.empty()) {
            return StartCreateDirectoryLookup();
        }
        // A nested path below the root database can cross into a tenant.
        if (FindRowTable(ModifyScheme())->GetName().find('/') != TString::npos) {
            const auto* appData = AppData();
            if (!appData || !appData->DomainsInfo || !appData->DomainsInfo->Domain) {
                return Finish(StatusIds::INTERNAL_ERROR, "Root database is unavailable for column expression validation");
            }
            if (Database == DatabaseFromDomain(appData)) {
                return StartCreateDirectoryLookup();
            }
        }
        StartValidation();
    }

    void PassAway() override {
        Validation.Stop(TActivationContext::AsActorContext());
        TActorBootstrapped<TTableExpressionPreparation>::PassAway();
    }

private:
    enum class ESchemaLookup : ui64 {
        AlterTable,
        CreateDirectory,
        ValidationDatabase,
    };

    static TStringBuf SchemaLookupName(ESchemaLookup purpose) {
        switch (purpose) {
            case ESchemaLookup::AlterTable:
                return "AlterTable";
            case ESchemaLookup::CreateDirectory:
                return "CreateDirectory";
            case ESchemaLookup::ValidationDatabase:
                return "ValidationDatabase";
        }
        return "Unknown";
    }

    void LogSchemaLookupFailure(ESchemaLookup purpose, TNavigate::EStatus status, TStringBuf reason) const {
        YDB_LOG_WARN("Column expression preparation schema lookup failed",
            {"actor", SelfId()}, {"database", Database}, {"purpose", SchemaLookupName(purpose)},
            {"status", static_cast<int>(status)}, {"reason", reason});
    }

    STFUNC(StateWork) {
        const auto& ctx = TActivationContext::AsActorContext();
        auto step = Validation.Handle(ctx, *ev);
        if (!std::holds_alternative<TValidationClient::TNotHandled>(step)) {
            return HandleValidationStep(ctx, std::move(step));
        }

        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleSchemaLookup);
            hFunc(TEvents::TEvUndelivered, HandleUndelivered);
            cFunc(TEvents::TSystem::Wakeup, HandleDeadline);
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

    TVector<TString> GetTablePath() const {
        const auto& scheme = ModifyScheme();
        return NKikimr::SplitPath(JoinPath({scheme.GetWorkingDir(), FindRowTable(scheme)->GetName()}));
    }

    void SendSchemaLookup(THolder<TNavigate> navigate, ESchemaLookup purpose) {
        navigate->DatabaseName = Proposal->Record.GetDatabaseName();
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()),
            IEventHandle::FlagTrackDelivery, static_cast<ui64>(purpose));
    }

    void RequestAlterTableSchema() {
        auto navigate = MakeHolder<TNavigate>();
        navigate->UserToken = UserToken;

        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = GetTablePath();
        entry.Operation = TNavigate::OpTable;
        entry.SyncVersion = true;
        entry.Access = NACLib::AlterSchema;
        SendSchemaLookup(std::move(navigate), ESchemaLookup::AlterTable);
    }

    void StartCreateDirectoryLookup() {
        CreateTablePath = GetTablePath();
        if (CreateTablePath.size() < 2) {
            return Finish(StatusIds::SCHEME_ERROR, "Cannot resolve the table directory for column expression validation");
        }
        RequestCreateDirectoryBatch(1, CreateTablePath.size() - 1);
    }

    void RequestCreateDirectoryBatch(size_t minDepth, size_t maxDepth) {
        if (TActivationContext::Now() >= Deadline) {
            return HandleTimeout();
        }

        // Resolve all parents together, deepest first. For oversized paths, include
        // the immediate parent and a bounded range from the root to avoid quadratic copies.
        constexpr size_t MaxPrefixes = 32;
        const size_t count = Min(MaxPrefixes, maxDepth - minDepth + 1);
        auto navigate = MakeHolder<TNavigate>();
        navigate->ResultSet.reserve(count);
        auto addPrefix = [&](size_t depth) {
            auto& entry = navigate->ResultSet.emplace_back();
            entry.Path.assign(CreateTablePath.begin(), CreateTablePath.begin() + depth);
            entry.Operation = TNavigate::OpPath;
            entry.RedirectRequired = false;
            entry.SyncVersion = true;
        };
        addPrefix(maxDepth);
        for (size_t i = count - 1; i > 0; --i) {
            addPrefix(minDepth + i - 1);
        }

        SendSchemaLookup(std::move(navigate), ESchemaLookup::CreateDirectory);
    }

    void RequestValidationDatabase(const TNavigate::TEntry& source, ESchemaLookup purpose,
        TConstArrayRef<TNavigate::TEntry> prefixes = {}) {
        if (!source.DomainInfo) {
            LogSchemaLookupFailure(purpose, source.Status, "Missing domain information");
            return Finish(StatusIds::UNAVAILABLE, "Database information is unavailable for column expression validation");
        }

        const auto& domainKey = source.DomainInfo->DomainKey;
        if (purpose == ESchemaLookup::CreateDirectory) {
            domainKey.ToProto(MutableModifyScheme().AddApplyIf()->MutableSubDomainKey());
            // Only database roots carry DomainDescription. An external database's
            // local path id can differ from its key in the parent SchemeShard.
            for (const auto& entry : prefixes) {
                if (entry.Status == TNavigate::EStatus::Ok && entry.DomainDescription
                    && entry.DomainInfo && entry.DomainInfo->DomainKey == domainKey) {
                    return HandleValidationDatabase(entry);
                }
            }
        }

        auto navigate = MakeHolder<TNavigate>();
        auto& entry = navigate->ResultSet.emplace_back();
        entry.TableId = domainKey;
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

        if (entries.size() != 1) {
            return Finish(StatusIds::INTERNAL_ERROR, "Unexpected schema lookup result count for column expression validation");
        }
        if (purpose == ESchemaLookup::AlterTable) {
            return HandleAlterTableSchema(entries.front());
        }
        HandleValidationDatabase(entries.front());
    }

    void HandleCreateDirectory(const TVector<TNavigate::TEntry>& entries) {
        // TxProxy creates the missing suffix below the deepest existing directory.
        size_t missingDepth = 0;
        for (const auto& entry : entries) {
            switch (entry.Status) {
                case TNavigate::EStatus::Ok:
                    if (missingDepth > entry.Path.size() + 1) {
                        // The whole bounded range exists. Continue only across the unprobed gap.
                        return RequestCreateDirectoryBatch(entry.Path.size(), missingDepth - 1);
                    }
                    return RequestValidationDatabase(entry, ESchemaLookup::CreateDirectory, entries);
                case TNavigate::EStatus::PathErrorUnknown:
                    missingDepth = entry.Path.size();
                    continue;
                case TNavigate::EStatus::LookupError:
                case TNavigate::EStatus::RedirectLookupError:
                    LogSchemaLookupFailure(ESchemaLookup::CreateDirectory, entry.Status, "Lookup error");
                    return Finish(StatusIds::UNAVAILABLE, "Cannot load the table directory for validation");
                default:
                    return Finish(StatusIds::SCHEME_ERROR, "Cannot resolve the table directory for column expression validation");
            }
        }
        if (missingDepth > 1) {
            LogSchemaLookupFailure(ESchemaLookup::CreateDirectory, TNavigate::EStatus::PathErrorUnknown,
                "Previously resolved table directory disappeared");
            return Finish(StatusIds::UNAVAILABLE, "Table directory changed during column expression validation");
        }
        Finish(StatusIds::SCHEME_ERROR, "Cannot resolve the table directory for column expression validation");
    }

    void HandleValidationDatabase(const TNavigate::TEntry& entry) {
        if (entry.Status != TNavigate::EStatus::Ok || entry.Path.empty()) {
            LogSchemaLookupFailure(ESchemaLookup::ValidationDatabase, entry.Status,
                entry.Status == TNavigate::EStatus::Ok ? "Missing database path" : "Lookup error");
            return Finish(StatusIds::UNAVAILABLE, "Cannot resolve the database for column expression validation");
        }
        if (!IsAlterTable() && entry.DomainDescription && entry.Path.size() < CreateTablePath.size()) {
            const auto& limits = entry.DomainDescription->Description.GetSchemeLimits();
            // SchemeShard counts the root of the database as one path element.
            const size_t depth = 1 + CreateTablePath.size() - entry.Path.size();
            if (limits.HasMaxDepth() && depth > limits.GetMaxDepth()) {
                return Finish(StatusIds::SCHEME_ERROR, TStringBuilder() << "Table path depth limit exceeded, limit: "
                    << limits.GetMaxDepth() << ", depth: " << depth);
            }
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
                LogSchemaLookupFailure(ESchemaLookup::AlterTable, entry.Status, "Lookup error");
                return Finish(StatusIds::UNAVAILABLE, "Cannot load the table schema for validation");
            default:
                return Finish(StatusIds::SCHEME_ERROR, "Cannot resolve the table for column expression validation");
        }

        const auto& tableId = entry.TableId;
        if (entry.Kind != TNavigate::KindTable || !tableId.SysViewInfo.empty()) {
            return Finish(StatusIds::UNSUPPORTED, "Column expressions are supported only in row tables");
        }
        if (!tableId.SchemaVersion) {
            LogSchemaLookupFailure(ESchemaLookup::AlterTable, entry.Status, "Missing schema version");
            return Finish(StatusIds::UNAVAILABLE, "Table schema version is unavailable");
        }

        auto projected = BuildAlterValidationInput(entry, ModifyScheme().GetAlterTable());
        if (auto* error = std::get_if<TAlterValidationError>(&projected)) {
            return Finish(error->Status, std::move(error->Issues));
        }

        AlterValidation = std::get<TAlterValidationInput>(std::move(projected));

        // SET DEFAULT also uses the column type and nullability from this schema snapshot.
        // Reject concurrent schema changes so the expression is applied against the schema we validated.
        NKqp::NSchemeHelpers::SetAlterTableVersionGuard(MutableModifyScheme(), tableId.PathId, tableId.SchemaVersion);
        if (Database.empty()) {
            return RequestValidationDatabase(entry, ESchemaLookup::AlterTable);
        }
        StartValidation();
    }

    void StartValidation(TValidationClient::ERouteMode mode = TValidationClient::ERouteMode::PreferLocal) {
        const auto& ctx = TActivationContext::AsActorContext();
        const auto& schema = AlterValidation ? AlterValidation->Schema : *FindRowTable(ModifyScheme());
        const auto* targets = AlterValidation ? &AlterValidation->ColumnsToValidate : nullptr;
        HandleValidationStep(ctx, Validation.Begin(ctx, {Database, Deadline, ++ValidationCookie, mode}, schema, targets));
    }

    void HandleValidationStep(const TActorContext& ctx, TValidationClient::TStep step) {
        if (std::holds_alternative<TValidationClient::TReadyToSend>(step)) {
            step = Validation.Dispatch(ctx);
        }

        if (auto* success = std::get_if<TValidationClient::TSuccess>(&step)) {
            return ApplyValidationResult(success->Columns);
        }

        if (auto* failure = std::get_if<TValidationClient::TFailure>(&step)) {
            HandleValidationFailure(std::move(*failure));
        }
    }

    void HandleValidationFailure(TValidationClient::TFailure failure) {
        using EFailure = TValidationClient::EFailure;
        if (failure.Kind == EFailure::Expired || failure.Kind == EFailure::LateSuccess
            || (failure.Kind == EFailure::KqpError && failure.DeadlineExpired)) {
            return HandleTimeout();
        }

        if (!RetriedViaBoard && failure.IsLocalKqpUnavailable() && failure.Route->Origin != TValidationClient::ERouteOrigin::Board) {
            YDB_LOG_DEBUG("Local KQP unavailable for column expression validation, retrying via board",
                {"actor", SelfId()}, {"database", Database}, {"attempt", failure.Cookie},
                {"node", failure.Route->NodeId}, {"failure", static_cast<int>(failure.Kind)});
            RetriedViaBoard = true;
            return StartValidation(TValidationClient::ERouteMode::BoardOnly);
        }

        if (failure.Status == StatusIds::UNAVAILABLE) {
            const auto message = failure.Kind == EFailure::MissingResult
                ? "KQP returned success without a column expression validation result"
                : "KQP unavailable for column expression validation";
            YDB_LOG_WARN(message,
                {"actor", SelfId()}, {"database", Database}, {"attempt", failure.Cookie},
                {"node", failure.Route ? failure.Route->NodeId : 0}, {"failure", static_cast<int>(failure.Kind)});
        }

        switch (failure.Kind) {
            case EFailure::KqpError:
                return Finish(failure.Status, std::move(failure.Issues));
            case EFailure::MissingResult:
                return Finish(StatusIds::INTERNAL_ERROR, "Missing column expression validation result");
            case EFailure::EmptyBoard:
                return Finish(StatusIds::UNAVAILABLE, "No KQP node found for column expression validation");
            default:
                return Finish(failure.Status, std::move(failure.Message));
        }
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
        if (ev->Get()->SourceType == TEvTxProxySchemeCache::TEvNavigateKeySet::EventType) {
            YDB_LOG_WARN("Column expression preparation schema lookup was undelivered",
                {"actor", SelfId()}, {"database", Database},
                {"purpose", SchemaLookupName(static_cast<ESchemaLookup>(ev->Cookie))},
                {"reason", static_cast<int>(ev->Get()->Reason)});
            Finish(StatusIds::UNAVAILABLE, "Cannot request the table schema for validation");
        }
    }

    void HandleDeadline() {
        if (!Validation.IsActive()) {
            return HandleTimeout();
        }
        const auto& ctx = TActivationContext::AsActorContext();
        HandleValidationStep(ctx, Validation.OnTimeout(ctx, ValidationCookie));
    }

    void HandleTimeout() {
        YDB_LOG_WARN("Column expression preparation timed out",
            {"actor", SelfId()}, {"database", Database.empty() ? Proposal->Record.GetDatabaseName() : Database},
            {"attempt", ValidationCookie}, {"deadline", Deadline});
        Finish(StatusIds::TIMEOUT, "Column expression validation timed out");
    }

    void Finish(StatusIds::StatusCode status, TString error) {
        Finish(status, NYql::TIssues{MakeIssue(NKikimrIssues::TIssuesIds::DEFAULT_ERROR, std::move(error))});
    }

    void Finish(StatusIds::StatusCode status, NYql::TIssues issues = {}) {
        Send(ReplyTo, new TEvTableExpressionsPrepared(std::move(Proposal), status, std::move(issues), Deadline));
        PassAway();
    }

    const TActorId ReplyTo;
    std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> Proposal;
    const TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    const TInstant Deadline;
    TString Database;
    TVector<TString> CreateTablePath;
    TValidationClient Validation;
    ui64 ValidationCookie = 0;
    bool RetriedViaBoard = false;
    std::optional<TAlterValidationInput> AlterValidation;
};

} // namespace

bool TableProposalHasExpressions(const TEvTxUserProxy::TEvProposeTransaction& proposal) {
    const auto* table = FindRowTable(proposal.Record.GetTransaction().GetModifyScheme());
    return table && AnyOf(table->GetColumns(), [](const auto& column) {
        return column.HasDefaultFromExpression();
    });
}

IActor* CreateTableExpressionPreparation(const TActorId& replyTo,
    std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposal,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken, TInstant deadline)
{
    return new TTableExpressionPreparation(replyTo, std::move(proposal), std::move(userToken), deadline);
}

} // namespace NKikimr::NGRpcService
