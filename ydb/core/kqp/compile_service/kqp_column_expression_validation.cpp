#include "kqp_column_expression_validation.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/host/kqp_translate.h>
#include <ydb/core/kqp/provider/generated_columns/default_column.h>
#include <ydb/core/kqp/provider/generated_columns/generated_column.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/scheme/scheme_type_info.h>
#include <ydb/core/scheme/scheme_type_registry.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/core/yql_user_data_storage.h>
#include <yql/essentials/minikql/mkql_type_ops.h>
#include <yql/essentials/providers/common/udf_resolve/yql_simple_udf_resolver.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>

namespace NKikimr::NKqp {

namespace {

using namespace NKikimrConfig;
using namespace NYql;

constexpr char ValidationTimeout[] = "KQP column expression validation timed out";

const TTypeAnnotationNode* MakeColumnType(const NKikimrSchemeOp::TColumnDescription& column,
    const NScheme::TTypeInfo& typeInfo, TExprContext& ctx)
{
    const TTypeAnnotationNode* type = nullptr;
    switch (typeInfo.GetTypeId()) {
        case NScheme::NTypeIds::Pg:
            return ctx.MakeType<TPgExprType>(NPg::PgTypeIdFromTypeDesc(typeInfo.GetPgTypeDesc()));
        case NScheme::NTypeIds::Decimal: {
            const auto& decimal = typeInfo.GetDecimalType();
            type = ctx.MakeType<TDataExprParamsType>(EDataSlot::Decimal,
                ToString(decimal.GetPrecision()), ToString(decimal.GetScale()));
            break;
        }
        default:
            type = ctx.MakeType<TDataExprType>(NUdf::GetDataSlot(typeInfo.GetTypeId()));
            break;
    }
    return column.GetNotNull() ? type : ctx.MakeType<TOptionalExprType>(type);
}

struct TRowColumnTypes {
    TVector<const TItemExprType*> Items;
    THashSet<TString> GeneratedColumnNames;
};

TString CollectRowColumnTypes(const NKikimrSchemeOp::TTableDescription& schema, TExprContext& ctx, TRowColumnTypes& result) {
    const auto* typeRegistry = AppData()->TypeRegistry;
    THashSet<TString> columnNames;

    for (const auto& column : schema.GetColumns()) {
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

        result.Items.push_back(ctx.MakeType<TItemExprType>(name, MakeColumnType(column, typeInfo, ctx)));
        if (column.HasDefaultFromExpression() && !column.GetDefaultFromExpression().GetWritable()) {
            result.GeneratedColumnNames.insert(name);
        }
    }

    return {};
}

TIntrusivePtr<TTypeAnnotationContext> MakeValidationTypeContext(
    const TKikimrConfiguration& config,
    const IModuleResolver::TPtr& modules,
    const NMiniKQL::IFunctionRegistry* registry)
{
    auto types = MakeIntrusive<TTypeAnnotationContext>();
    types->LangVer = config.GetDefaultLangVer();
    types->BackportMode = config.GetYqlBackportMode();
    types->Modules = modules;
    if (registry) {
        types->UdfResolver = NCommon::CreateSimpleUdfResolver(registry);
    }

    types->UserDataStorage = MakeIntrusive<TUserDataStorage>(nullptr, TUserDataTable{}, nullptr, nullptr);
    types->JsonQueryReturnsJsonDocument = true;
    return types;
}

bool ValidateColumnExpression(NKikimrSchemeOp::TColumnDescription& column, const TTypeAnnotationNode& type,
    const TColumnExpressionSql& sql, const TGeneratedColumnValidation& validation, TExprContext& ctx)
{
    const auto& name = column.GetName();
    auto& expression = *column.MutableDefaultFromExpression();
    const auto& text = expression.GetExprText();
    const auto version = expression.GetExprTextVersion();

    if (expression.GetWritable()) {
        return ValidateDefaultColumnDefinition(text, version, name, type, ctx, sql, validation.Types, validation.DisablePgCompatibility);
    }

    const auto compiled = ValidateGeneratedColumn({name, text, &type, version}, sql, validation, ctx);
    if (!compiled) {
        return false;
    }

    expression.MutableDependencyColumnNames()->Assign(compiled->Dependencies.begin(), compiled->Dependencies.end());
    return true;
}

TString ValidateColumnExpressions(NKikimrSchemeOp::TTableDescription& schema, const TKikimrConfiguration& config,
    const IModuleResolver::TPtr& modules, const TString& cluster, TInstant deadline, const std::atomic<bool>& cancelled)
{
    const auto* appData = AppData();
    const auto* registry = appData->FunctionRegistry;
    TExprContext ctx;
    const auto types = MakeValidationTypeContext(config, modules, registry);

    TKqpTranslationSettingsBuilder builder(EKikimrQueryType::Query, cluster, {}, config.GetYqlBindingsMode(), nullptr);
    builder.SetFromConfig(config);
    const TColumnExpressionSql sql{builder.Build(ctx), builder.GetIsAmbiguityError(), modules};

    TRowColumnTypes columns;
    if (auto error = CollectRowColumnTypes(schema, ctx, columns); error) {
        return error;
    }

    const auto* row = ctx.MakeType<TStructExprType>(columns.Items);
    const TGeneratedColumnValidation validation{*row, columns.GeneratedColumnNames, *types, registry,
        appData->FeatureFlags.GetDisablePgCompatibility()};

    for (ui32 i = 0; i < schema.ColumnsSize(); ++i) {
        if (cancelled.load(std::memory_order_relaxed)) {
            return {};
        }
        if (TActivationContext::Now() >= deadline) {
            return ValidationTimeout;
        }

        auto& column = *schema.MutableColumns(i);
        if (!column.HasDefaultFromExpression() || ValidateColumnExpression(column, *columns.Items[i]->GetItemType(), sql, validation, ctx)) {
            continue;
        }

        const auto error = ctx.IssueManager.GetIssues().ToOneLineString();
        return error.empty() ? TString("Invalid expression for column: ") + column.GetName() : error;
    }

    return {};
}

class TColumnExpressionValidationWorker : public TActorBootstrapped<TColumnExpressionValidationWorker> {
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_COMPILE_ACTOR;
    }

    TColumnExpressionValidationWorker(NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr request,
        const TTableServiceConfig& tableServiceConfig, TKqpSettings::TConstPtr settings,
        TIntrusivePtr<TModuleResolverState> modules, TActorId owner,
        std::shared_ptr<const std::atomic<bool>> cancelled)
        : Request(std::move(request))
        , TableServiceConfig(tableServiceConfig)
        , Settings(std::move(settings))
        , Modules(std::move(modules))
        , Owner(owner)
        , Cancelled(std::move(cancelled))
    {}

    void Bootstrap(const TActorId& parent) {
        auto response = Cancelled->load(std::memory_order_relaxed) ? nullptr : Validate();
        Send(parent, new TEvColumnExpressionValidationDone(Owner, std::move(response)));
        PassAway();
    }

private:
    THolder<NPrivateEvents::TEvValidateColumnExpressionsResponse> Validate() {
        auto response = MakeHolder<NPrivateEvents::TEvValidateColumnExpressionsResponse>();
        auto& record = response->Record;
        const auto deadline = TInstant::MicroSeconds(Request->Get()->Record.GetDeadlineMicros());
        TString error;
        if (TActivationContext::Now() < deadline) {
            try {
                error = ValidateSchema(deadline);
            } catch (const std::exception& e) {
                error = TStringBuilder() << "Cannot validate column expressions: " << e.what();
            }
        }

        if (Cancelled->load(std::memory_order_relaxed)) {
            return nullptr;
        }
        if (TActivationContext::Now() >= deadline) {
            record.SetStatus(Ydb::StatusIds::UNAVAILABLE);
            record.SetError(ValidationTimeout);
        } else if (error) {
            record.SetStatus(Ydb::StatusIds::BAD_REQUEST);
            record.SetError(std::move(error));
        } else {
            record.SetStatus(Ydb::StatusIds::SUCCESS);
            record.MutableSchema()->Swap(Request->Get()->Record.MutableSchema());
        }

        return response;
    }

    TString ValidateSchema(TInstant deadline) {
        const TString cluster(DefaultKikimrPublicClusterName);
        auto config = MakeIntrusive<TKikimrConfiguration>();
        config->Init(Settings->DefaultSettings.GetDefaultSettings(), cluster, Settings->Settings, false);
        config->ApplyServiceConfig(TableServiceConfig);
        config->FreezeDefaults();

        return ValidateColumnExpressions(*Request->Get()->Record.MutableSchema(),
            *config, Modules->ModuleResolver, cluster, deadline, *Cancelled);
    }

    NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr Request;
    const TTableServiceConfig TableServiceConfig;
    const TKqpSettings::TConstPtr Settings;
    const TIntrusivePtr<TModuleResolverState> Modules;
    const TActorId Owner;
    const std::shared_ptr<const std::atomic<bool>> Cancelled;
};

} // namespace

IActor* CreateColumnExpressionValidationWorker(
    NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr request,
    const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
    std::shared_ptr<const TKqpSettings> settings,
    TIntrusivePtr<TModuleResolverState> modules,
    TActorId owner,
    std::shared_ptr<const std::atomic<bool>> cancelled)
{
    return new TColumnExpressionValidationWorker(std::move(request), tableServiceConfig, std::move(settings),
        std::move(modules), owner, std::move(cancelled));
}

} // namespace NKikimr::NKqp
