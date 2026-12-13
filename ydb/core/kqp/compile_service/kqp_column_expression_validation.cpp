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
#include <yql/essentials/core/yql_gc_transformer.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/core/yql_user_data_storage.h>
#include <yql/essentials/minikql/mkql_type_ops.h>
#include <yql/essentials/providers/common/udf_resolve/yql_simple_udf_resolver.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <optional>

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
    TVector<ui32> ExpressionColumnIndices;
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
        if (column.HasDefaultFromExpression()) {
            result.ExpressionColumnIndices.push_back(result.Items.size() - 1);
            if (!column.GetDefaultFromExpression().GetWritable()) {
                result.GeneratedColumnNames.insert(name);
            }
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

class TColumnExpressionValidationWorker : public TActorBootstrapped<TColumnExpressionValidationWorker> {
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_COMPILE_ACTOR;
    }

    TColumnExpressionValidationWorker(NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr request,
        const TTableServiceConfig& tableServiceConfig, TKqpSettings::TConstPtr settings,
        TIntrusivePtr<TModuleResolverState> modules, TActorId owner)
        : Request(std::move(request))
        , TableServiceConfig(tableServiceConfig)
        , Settings(std::move(settings))
        , Modules(std::move(modules))
        , Owner(owner)
        , Deadline(TInstant::MicroSeconds(Request->Get()->Record.GetDeadlineMicros()))
    {}

    void Bootstrap(const TActorId& parent) {
        Parent = parent;
        Become(&TThis::StateWork);
        Send(SelfId(), new TEvColumnExpressionValidationContinue());
    }

private:
    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvColumnExpressionValidationContinue, Handle);
            sFunc(TEvCancelColumnExpressionValidationWorker, Cancel);
        }
    }

    void Handle(TEvColumnExpressionValidationContinue::TPtr&) {
        TString error;
        if (TActivationContext::Now() < Deadline) {
            try {
                error = Validation ? ValidateNextColumn() : Prepare();
            } catch (const std::exception& e) {
                error = TStringBuilder() << "Cannot validate column expressions: " << e.what();
            }
        }

        if (TActivationContext::Now() >= Deadline) {
            Reply(Ydb::StatusIds::UNAVAILABLE, ValidationTimeout);
        } else if (error) {
            Reply(Ydb::StatusIds::BAD_REQUEST, std::move(error));
        } else if (NextExpression < Columns.ExpressionColumnIndices.size()) {
            Send(SelfId(), new TEvColumnExpressionValidationContinue());
        } else {
            Reply(Ydb::StatusIds::SUCCESS);
        }
    }

    void Cancel() {
        Finish(nullptr);
    }

    void Reply(Ydb::StatusIds::StatusCode status, TString error = {}) {
        auto response = MakeHolder<NPrivateEvents::TEvValidateColumnExpressionsResponse>();
        auto& record = response->Record;
        record.SetStatus(status);
        if (status == Ydb::StatusIds::SUCCESS) {
            record.MutableSchema()->Swap(Request->Get()->Record.MutableSchema());
        } else {
            record.SetError(std::move(error));
        }
        Finish(std::move(response));
    }

    void Finish(THolder<NPrivateEvents::TEvValidateColumnExpressionsResponse> response) {
        Send(Parent, new TEvColumnExpressionValidationDone(Owner, std::move(response)));
        PassAway();
    }

    TString Prepare() {
        const TString cluster(DefaultKikimrPublicClusterName);
        auto config = MakeIntrusive<TKikimrConfiguration>();
        config->Init(Settings->DefaultSettings.GetDefaultSettings(), cluster, Settings->Settings, false);
        config->ApplyServiceConfig(TableServiceConfig);
        config->FreezeDefaults();
        Ctx.NodesAllocationLimit = config->_KqpExprNodesAllocationLimit.Get().GetRef();
        Ctx.StringsAllocationLimit = config->_KqpExprStringsAllocationLimit.Get().GetRef();

        const auto* appData = AppData();
        const auto* registry = appData->FunctionRegistry;
        Types = MakeValidationTypeContext(*config, Modules->ModuleResolver, registry);
        TKqpTranslationSettingsBuilder builder(EKikimrQueryType::Query, cluster, {}, config->GetYqlBindingsMode(), nullptr);
        builder.SetFromConfig(*config);
        Sql = {builder.Build(Ctx), builder.GetIsAmbiguityError(), Modules->ModuleResolver,
            /*CheckStandaloneGeneratedExpression=*/true};

        if (auto error = CollectRowColumnTypes(Request->Get()->Record.GetSchema(), Ctx, Columns); error) {
            return error;
        }

        const auto* row = Ctx.MakeType<TStructExprType>(Columns.Items);
        Validation.emplace(*row, Columns.GeneratedColumnNames, *Types, registry,
            appData->FeatureFlags.GetDisablePgCompatibility());
        return {};
    }

    TString ValidateNextColumn() {
        const auto index = Columns.ExpressionColumnIndices[NextExpression++];
        auto& column = *Request->Get()->Record.MutableSchema()->MutableColumns(index);
        if (ValidateColumnExpression(column, *Columns.Items[index]->GetItemType(), Sql, *Validation, Ctx)
            && CheckMemoryBudget())
        {
            return {};
        }

        const auto error = Ctx.IssueManager.GetIssues().ToOneLineString();
        return error.empty() ? TString("Invalid expression for column: ") + column.GetName() : error;
    }

    bool CheckMemoryBudget() {
        // The column graph is gone and the dependency names are already in the response schema.
        TExprNode::TPtr output;
        if (Gc->Transform({}, output, Ctx) != IGraphTransformer::TStatus::Ok) {
            return false;
        }

        // A single literal can exceed the string budget before the node GC threshold is reached.
        const auto poolSize = Ctx.StringPool.MemoryAllocated() + Ctx.StringPool.MemoryWaste();
        if (poolSize > Ctx.StringsAllocationLimit) {
            Ctx.AddError(YqlIssue(TPosition(), TIssuesIds::CORE_GC_STRINGS_LIMIT_EXCEEDED,
                TStringBuilder() << "Too large string pool, allowed: " << Ctx.StringsAllocationLimit << ", current: " << poolSize));
            return false;
        }
        return true;
    }

    NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr Request;
    const TTableServiceConfig TableServiceConfig;
    const TKqpSettings::TConstPtr Settings;
    const TIntrusivePtr<TModuleResolverState> Modules;
    const TActorId Owner;
    const TInstant Deadline;
    TActorId Parent;
    TExprContext Ctx;
    TAutoPtr<IGraphTransformer> Gc = CreateGcNodeTransformer();
    TRowColumnTypes Columns;
    TIntrusivePtr<TTypeAnnotationContext> Types;
    TColumnExpressionSql Sql;
    std::optional<TGeneratedColumnValidation> Validation;
    size_t NextExpression = 0;
};

} // namespace

IActor* CreateColumnExpressionValidationWorker(
    NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr request,
    const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
    std::shared_ptr<const TKqpSettings> settings,
    TIntrusivePtr<TModuleResolverState> modules,
    TActorId owner)
{
    return new TColumnExpressionValidationWorker(std::move(request), tableServiceConfig, std::move(settings),
        std::move(modules), owner);
}

} // namespace NKikimr::NKqp
