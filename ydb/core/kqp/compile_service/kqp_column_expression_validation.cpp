#include "kqp_column_expression_validation.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/host/kqp_host.h>
#include <ydb/core/kqp/provider/generated_columns/default_column.h>
#include <ydb/core/kqp/provider/generated_columns/generated_column.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/scheme/scheme_type_info.h>
#include <ydb/core/scheme/scheme_type_registry.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <yql/essentials/core/yql_gc_transformer.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/minikql/mkql_type_ops.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>

#include <util/generic/algorithm.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPILE_SERVICE

namespace NKikimr::NKqp {

namespace {

using namespace NKikimrConfig;
using namespace NYql;

constexpr char ValidationTimeout[] = "KQP column expression validation timed out";

using TValidationInput = NKikimrKqp::TColumnExpressionValidationInput;
using TColumn = NKikimrSchemeOp::TColumnDescription;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;

struct TExpressionToValidate {
    const TColumn& Column;
    const TTypeAnnotationNode& Type;
};

struct TRowColumnTypes {
    TVector<const TItemExprType*> Items;
    TVector<TExpressionToValidate> Expressions;
    THashSet<TString> GeneratedColumnNames;
};

TString CollectRowColumnTypes(const TValidationInput& input, const TKikimrConfiguration& config,
    TExprContext& ctx, TRowColumnTypes& result, TInstant deadline)
{
    const auto* typeRegistry = AppData()->TypeRegistry;
    THashSet<TString> columnNames;

    const auto addColumn = [&](const TColumn& column, bool validate) -> TString {
        if (TActivationContext::Now() >= deadline) {
            return ValidationTimeout;
        }
        const auto& name = column.GetName();
        if (!columnNames.insert(name).second) {
            return "Duplicate column: " + name;
        }

        const auto typeName = NMiniKQL::AdaptLegacyYqlType(column.GetType());
        NScheme::TTypeInfo typeInfo;
        TString error;
        if (!NScheme::GetTypeInfo(typeRegistry->GetType(typeName), column.GetTypeInfo(), typeName, name, typeInfo, error)) {
            return error;
        }

        const auto* type = MakeKikimrColumnType(typeInfo, column.GetNotNull(), ctx);
        if (input.GeneratedSize()) {
            result.Items.push_back(ctx.MakeType<TItemExprType>(name, type));
        }
        if (column.HasDefaultFromExpression() && !column.GetDefaultFromExpression().GetWritable()) {
            result.GeneratedColumnNames.insert(name);
        }
        if (validate) {
            result.Expressions.push_back({column, *type});
        }
        return {};
    };

    const auto addExpression = [&](const TColumn& column, bool writable) -> TString {
        const auto& expression = column.GetDefaultFromExpression();
        const auto& name = column.GetName();
        if (!expression.HasExprText() || expression.GetWritable() != writable) {
            return TStringBuilder() << "Invalid expression definition for column: " << name;
        }
        if (writable && !expression.GetStored()) {
            return TStringBuilder() << "Writable expression column '" << name << "' must be stored";
        }
        if (writable && expression.DependencyColumnNamesSize()) {
            return TStringBuilder() << "DEFAULT expression column '" << name << "' cannot have dependencies";
        }
        if (const auto reason = config.GetColumnExpressionConfigError(writable); !reason.empty()) {
            return TStringBuilder() << reason << ". Column: " << name;
        }
        if (!writable) {
            if (const auto reason = config.GetGeneratedColumnModeError(expression.GetStored()); !reason.empty()) {
                return TStringBuilder() << reason << ". Column: " << name;
            }
        }
        return addColumn(column, /*validate=*/true);
    };

    for (const auto& column : input.GetArbitraryDefaults()) {
        if (auto error = addExpression(column, /*writable=*/true)) {
            return error;
        }
    }
    for (const auto& column : input.GetGenerated()) {
        if (auto error = addExpression(column, /*writable=*/false)) {
            return error;
        }
    }
    for (const auto& column : input.GetContextColumns()) {
        if (auto error = addColumn(column, /*validate=*/false)) {
            return error;
        }
    }

    return {};
}

bool ValidateColumnExpression(const TExpressionToValidate& expression,
    const TColumnExpressionSql& sql, const TGeneratedColumnValidation& validation, TExprContext& ctx, TColumn& result)
{
    const auto& name = expression.Column.GetName();
    const auto& definition = expression.Column.GetDefaultFromExpression();
    const auto& text = definition.GetExprText();
    const auto version = definition.GetExprTextVersion();
    result.SetName(name);
    auto& resultExpression = *result.MutableDefaultFromExpression();

    if (text.size() > ctx.StringsAllocationLimit) {
        ctx.AddError(TIssue(TStringBuilder() << "SQL text for column " << name
            << " exceeds the column expression byte limit of " << ctx.StringsAllocationLimit));
        return false;
    }

    if (definition.GetWritable()) {
        return ValidateDefaultColumnDefinition(text, version, name, expression.Type,
            ctx, sql, validation.Types, validation.DisablePgCompatibility);
    }

    const auto compiled = ValidateGeneratedColumn({name, text, &expression.Type, version}, sql, validation, ctx);
    if (!compiled) {
        return false;
    }

    resultExpression.MutableDependencyColumnNames()->Assign(compiled->Dependencies.begin(), compiled->Dependencies.end());
    return true;
}

class TColumnExpressionValidationWorker : public TActorBootstrapped<TColumnExpressionValidationWorker> {
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_COMPILE_ACTOR;
    }

    TColumnExpressionValidationWorker(NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr request,
        const TTableServiceConfig& tableServiceConfig, TKqpSettings::TConstPtr settings,
        TIntrusivePtr<TModuleResolverState> modules)
        : Request(std::move(request))
        , TableServiceConfig(tableServiceConfig)
        , Settings(std::move(settings))
        , Modules(std::move(modules))
        , Deadline(TInstant::MicroSeconds(Request->Get()->Record.GetDeadlineMicros()))
    {}

    void Bootstrap(const TActorId& parent) {
        Parent = parent;
        const auto& record = Request->Get()->Record;
        const auto& database = record.GetLogicalDatabase();
        const auto& computeDatabase = record.GetExpectedComputeDatabase();
        const auto& root = AppData()->DomainsInfo->GetDomain()->Name;
        if (record.HasLogicalDatabase() && (database != computeDatabase || database != CanonizePath(root))) {
            const auto now = TActivationContext::Now();
            if (now >= Deadline) {
                return ReplyTimeout();
            }
            Schedule(Deadline - now, new TEvents::TEvWakeup());
            if (database == computeDatabase) {
                // Dedicated databases and Exclusive serverless databases both use their own path.
                return NavigateComputeRoute(/*syncVersion=*/false);
            }
            // Discovery routes a database to another database's compute pool in Shared serverless mode.
            RecheckComputeRoute = true;
        }
        StartValidation();
    }

private:
    void StartValidation() {
        Become(&TThis::StateWork);
        RunBatch();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TEvWakeup::EventType, RunBatch);
        }
    }

    void RunBatch() {
        bool valid = false;
        bool internalError = false;
        if (TActivationContext::Now() < Deadline) {
            try {
                valid = ValidateBatch();
            } catch (const std::exception& e) {
                YDB_LOG_ERROR("Unexpected column expression validation exception",
                    {"sender", Request->Sender}, {"cookie", Request->Cookie}, {"error", e.what()});
                internalError = true;
            }
        }

        if (TActivationContext::Now() >= Deadline) {
            return ReplyTimeout();
        }
        if (internalError) {
            return Reply(Ydb::StatusIds::INTERNAL_ERROR, {TIssue("Internal column expression validation failure")});
        }
        if (!valid) {
            return FinishValidation(Ydb::StatusIds::BAD_REQUEST);
        }

        if (NextExpression < Columns.Expressions.size()) {
            Send(SelfId(), new TEvents::TEvWakeup());
            return;
        }
        FinishValidation(Ydb::StatusIds::SUCCESS);
    }

    bool ValidateBatch() {
        bool progressed = false;
        if (!Validation) {
            if (!Prepare()) {
                return false;
            }
            progressed = true;
        }

        const auto quantum = TActivationContext::GetOverwrittenTimePerMailboxTs();
        while (NextExpression < Columns.Expressions.size() && TActivationContext::Now() < Deadline) {
            // Return to the executor at a column boundary after using one mailbox quantum.
            if (progressed && static_cast<ui64>(TActivationContext::GetCurrentEventTicks()) >= quantum) {
                break;
            }
            if (!ValidateNextColumn()) {
                return false;
            }
            progressed = true;
        }
        return true;
    }

    void FinishValidation(Ydb::StatusIds::StatusCode status) {
        if (!RecheckComputeRoute) {
            return Reply(status, Ctx.IssueManager.GetIssues());
        }

        // A serverless compute mode switch can invalidate both a result and a config error.
        ValidationStatus = status;
        NavigateComputeRoute(/*syncVersion=*/true);
    }

    void NavigateComputeRoute(bool syncVersion) {
        if (TActivationContext::Now() >= Deadline) {
            return ReplyTimeout();
        }

        const auto& record = Request->Get()->Record;
        const auto& database = record.GetLogicalDatabase();
        const auto& computeDatabase = record.GetExpectedComputeDatabase();
        auto navigate = MakeHolder<TNavigate>();
        navigate->DatabaseName = AppData()->DomainsInfo->GetDomain()->Name;
        const auto addEntry = [&](const TString& path) {
            auto& entry = navigate->ResultSet.emplace_back();
            entry.Path = SplitPath(path);
            entry.Operation = TNavigate::OpPath;
            entry.RedirectRequired = false;
            entry.SyncVersion = syncVersion;
        };
        addEntry(database);
        if (computeDatabase != database) {
            addEntry(computeDatabase);
        }

        Become(&TThis::StateCheckComputeRoute);
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()), IEventHandle::FlagTrackDelivery);
    }

    STATEFN(StateCheckComputeRoute) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleComputeRoute);
            cFunc(TEvents::TEvUndelivered::EventType, ReplyRouteUnavailable);
            cFunc(TEvents::TEvWakeup::EventType, ReplyTimeout);
        }
    }

    void HandleComputeRoute(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        if (TActivationContext::Now() >= Deadline) {
            return ReplyTimeout();
        }
        const auto& result = *ev->Get()->Request;
        if (result.ErrorCount || result.ResultSet.empty() || AnyOf(result.ResultSet, [](const auto& entry) {
                return entry.Status != TNavigate::EStatus::Ok || !entry.DomainInfo
                    || (entry.Path.size() != 1 && entry.Kind != TNavigate::KindSubdomain && entry.Kind != TNavigate::KindExtSubdomain);
            })) {
            return ReplyRouteUnavailable();
        }

        const auto& logicalEntry = result.ResultSet.front();
        const auto& logical = *logicalEntry.DomainInfo;
        if (!logicalEntry.SyncVersion) {
            RecheckComputeRoute = logical.IsServerless();
            return StartValidation();
        }

        const auto& compiler = *result.ResultSet.back().DomainInfo;
        if (logical.GetComputeDomainKey() != compiler.DomainKey) {
            return Reply(Ydb::StatusIds::UNAVAILABLE, {TIssue("Database compute mapping changed during column expression validation")});
        }
        Reply(ValidationStatus, Ctx.IssueManager.GetIssues());
    }

    void ReplyRouteUnavailable() {
        if (TActivationContext::Now() >= Deadline) {
            return ReplyTimeout();
        }
        Reply(Ydb::StatusIds::UNAVAILABLE, {TIssue("Database compute route could not be resolved")});
    }

    void ReplyTimeout() {
        Reply(Ydb::StatusIds::TIMEOUT, {TIssue(ValidationTimeout)});
    }

    void Reply(Ydb::StatusIds::StatusCode status, const TIssues& issues = {}) {
        auto response = MakeHolder<NPrivateEvents::TEvValidateColumnExpressionsResponse>();
        auto& record = response->Record;
        record.SetStatus(status);
        if (status == Ydb::StatusIds::SUCCESS) {
            record.MutableResult()->Swap(&Result);
        } else {
            IssuesToMessage(issues, record.MutableIssues());
        }

        Send(Parent, new TEvColumnExpressionValidationDone(Request->Sender, std::move(response)));
        PassAway();
    }

    bool Prepare() {
        const TString cluster(DefaultKikimrPublicClusterName);
        auto config = MakeIntrusive<TKikimrConfiguration>();
        config->Init(Settings->DefaultSettings.GetDefaultSettings(), cluster, Settings->Settings, false);
        config->ApplyServiceConfig(TableServiceConfig);
        config->FreezeDefaults();
        if (TActivationContext::Now() >= Deadline) {
            return false;
        }

        Ctx.GcConfig.Settings.NodeCountThreshold = 0;

        const auto* appData = AppData();
        config->FeatureFlags = appData->FeatureFlags;
        const auto* registry = appData->FunctionRegistry;
        Types = MakeIntrusive<TTypeAnnotationContext>();
        InitKqpCompilationContexts(Ctx, *Types, *config, Modules->ModuleResolver, registry);

        Sql = MakeColumnExpressionSql(EKikimrQueryType::Query, cluster, *config, Ctx, Types->Modules);
        Sql.CheckStandaloneGeneratedExpression = true;
        Sql.EnforceMemoryBudget = true;
        Sql.DeadlineExpired = [this] { return TActivationContext::Now() >= Deadline; };

        if (TActivationContext::Now() >= Deadline) {
            return false;
        }
        if (auto error = CollectRowColumnTypes(Request->Get()->Record.GetInput(), *config, Ctx, Columns, Deadline); error) {
            Ctx.AddError(TIssue(std::move(error)));
            return false;
        }

        if (TActivationContext::Now() >= Deadline) {
            return false;
        }
        const auto* row = Ctx.MakeType<TStructExprType>(Columns.Items);
        Validation.emplace(*row, Columns.GeneratedColumnNames, *Types, registry,
            appData->FeatureFlags.GetDisablePgCompatibility());
        return true;
    }

    bool ValidateNextColumn() {
        const auto& expression = Columns.Expressions[NextExpression++];
        auto& resultColumn = *Result.AddColumns();

        if (ValidateColumnExpression(expression, Sql, *Validation, Ctx, resultColumn)
            && TActivationContext::Now() < Deadline)
        {
            // Start the collector at the configured zero threshold for each completed column.
            Gc->Rewind();
            TExprNode::TPtr output;
            if (Gc->Transform({}, output, Ctx) == IGraphTransformer::TStatus::Ok) {
                return true;
            }
        }

        if (Ctx.IssueManager.GetIssues().Empty()) {
            Ctx.AddError(TIssue(TStringBuilder() << "Invalid expression for column: " << expression.Column.GetName()));
        }
        return false;
    }

    NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr Request;
    const TTableServiceConfig TableServiceConfig;
    const TKqpSettings::TConstPtr Settings;
    const TIntrusivePtr<TModuleResolverState> Modules;
    const TInstant Deadline;
    TActorId Parent;
    TExprContext Ctx;
    TAutoPtr<IGraphTransformer> Gc = CreateGcNodeTransformer();
    TRowColumnTypes Columns;
    TIntrusivePtr<TTypeAnnotationContext> Types;
    TColumnExpressionSql Sql;
    std::optional<TGeneratedColumnValidation> Validation;
    NKikimrSchemeOp::TTableDescription Result;
    size_t NextExpression = 0;
    bool RecheckComputeRoute = false;
    Ydb::StatusIds::StatusCode ValidationStatus = Ydb::StatusIds::SUCCESS;
};

} // namespace

IActor* CreateColumnExpressionValidationWorker(
    NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr request,
    const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
    std::shared_ptr<const TKqpSettings> settings,
    TIntrusivePtr<TModuleResolverState> modules)
{
    return new TColumnExpressionValidationWorker(std::move(request), tableServiceConfig, std::move(settings),
        std::move(modules));
}

} // namespace NKikimr::NKqp
