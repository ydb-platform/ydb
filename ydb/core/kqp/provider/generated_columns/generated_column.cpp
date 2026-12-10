#include "generated_column.h"
#include "column_expression_impl.h"
#include "row_expression_dependencies.h"
#include "row_expression_determinism.h"

#include <ydb/core/kqp/common/pg_policy/pg_policy.h>
#include <ydb/services/udf_store/wasm/module_catalog.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/providers/common/schema/expr/yql_expr_schema.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/string/builder.h>

namespace NYql {
namespace {

// Type annotations are interned per TExprContext. A schema supplied by a separate
// caller must not leave pointers to its arena in the compiled expression.
const TTypeAnnotationNode* InternColumnType(const TTypeAnnotationNode& type, TExprContext& ctx) {
    const auto local = ctx.TypeSet.find(&type);
    if (local != ctx.TypeSet.end()) {
        return *local;
    }
    return NCommon::ParseTypeFromYson(NCommon::TypeToYsonNode(&type), ctx);
}

TAutoPtr<IGraphTransformer> MakeColumnCallableAnnotator(const TGeneratedColumnValidation& validation, TRowUdfChecks& udfs) {
    auto& types = validation.Types;
    auto factory = NKikimr::NKqp::CreateKqpTypeAnnCallableFactory(types, validation.DisablePgCompatibility);
    auto inner = factory ? factory() : CreateExtCallableTypeAnnotationTransformer(types, /*instantOnly=*/true);
    const bool hasStorage = bool(types.UserDataStorage);
    const bool canAnnotateUdfs = types.UdfResolver && hasStorage;
    if (canAnnotateUdfs && !udfs.FirstUncheckedName()) {
        return inner;
    }

    // Annotation may introduce a Udf, including while inferring the operand of TypeOf.
    return CreateFunctorTransformer([inner, &udfs, canAnnotateUdfs, hasStorage](
        const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        if (!canAnnotateUdfs && input->IsCallable({"SqlCall", "Udf", "ScriptUdf"})) {
            ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), "UDF type annotation requires a UDF resolver and user data storage"));
            return IGraphTransformer::TStatus(IGraphTransformer::TStatus::Error);
        }
        if (!hasStorage && input->IsCallable({"FileContent", "FilePath", "FolderPath"})) {
            ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), "File type annotation requires user data storage"));
            return IGraphTransformer::TStatus(IGraphTransformer::TStatus::Error);
        }
        udfs.CheckDeferredArguments(*input);
        return inner->Transform(input, output, ctx);
    }).Release();
}

bool ExpandGeneratedColumnLambdas(TExprNode::TPtr& lambda, TTypeAnnotationContext& types, TExprContext& ctx) {
    TIssueScopeGuard scope(ctx.IssueManager, [&] {
        return MakeIntrusive<TIssue>(ctx.GetPosition(lambda->Pos()), "Expanding lambdas in the generated expression");
    });
    auto expand = CreateFunctorTransformer([&types](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        return ExpandApply(input, output, ctx, types);
    });
    return InstantTransform(*expand, lambda, ctx) == IGraphTransformer::TStatus::Ok;
}

bool AnnotateGeneratedColumn(TExprNode::TPtr& lambda, const TGeneratedColumnValidation& validation, TRowUdfChecks& udfs, TExprContext& ctx)
{
    // A row lambda has no provider I/O or query-level expression evaluation stages.
    // Run lambda expansion and scalar annotation with their own traversal state.
    const auto steps = ctx.Step;
    const auto repeats = ctx.RepeatTransformCounter;
    auto cycleDetector = ctx.CycleDetector;
    auto expectedTypes = std::exchange(validation.Types.ExpectedTypes, {});
    auto expectedOrders = std::exchange(validation.Types.ExpectedColumnOrders, {});
    Y_DEFER {
        validation.Types.ExpectedTypes = std::move(expectedTypes);
        validation.Types.ExpectedColumnOrders = std::move(expectedOrders);
        ctx.Step = steps;
        ctx.RepeatTransformCounter = repeats;
        if (cycleDetector) {
            ctx.CycleDetector.ConstructInPlace(std::move(*cycleDetector));
        }
    };
    ctx.Step.Reset();
    ctx.RepeatTransformCounter = 0;

    // Expanding a nested lambda can replace the outer row argument.
    // Bind the schema to the expanded lambda before annotating its body.
    if (!ExpandGeneratedColumnLambdas(lambda, validation.Types, ctx)) {
        return false;
    }
    const auto* row = InternColumnType(validation.RowType, ctx);
    if (!row || !UpdateLambdaAllArgumentsTypes(lambda, {row}, ctx)) {
        return false;
    }
    auto annotator = CreateTypeAnnotationTransformer(MakeColumnCallableAnnotator(validation, udfs), validation.Types);
    return InstantTransform(*annotator, lambda, ctx) == IGraphTransformer::TStatus::Ok;
}

bool CheckBackfillFunctions(const TExprNode::TPtr& body, TExprContext& ctx) {
    if (const auto unsupported = FindNode(body, [](const TExprNode::TPtr& node) {
            return node->IsCallable({"SqlIn", "CurrentActorId"});
        }))
    {
        const auto name = unsupported->IsCallable("SqlIn") ? "IN" : "Yql::CurrentActorId";
        ctx.AddError(TIssue(ctx.GetPosition(unsupported->Pos()), TStringBuilder()
            << name << " is not supported in ADD GENERATED STORED expressions"));
        return false;
    }

    if (const auto wasmUdf = FindNode(body, [](const TExprNode::TPtr& node) {
            if (!node->IsCallable({"SqlCall", "Udf", "ScriptUdf"})) {
                return false;
            }
            TStringBuf module;
            TStringBuf function;
            return NKikimr::NMiniKQL::SplitModuleAndFuncName(GetUdfName(*node), module, function)
                && bool(NKikimr::NUdfStore::NWasm::GetWasmModuleCatalog().FindByModuleName(TString(module)));
        }))
    {
        ctx.AddError(TIssue(ctx.GetPosition(wasmUdf->Pos()), "WASM UDFs are not supported in ADD GENERATED STORED expressions"));
        return false;
    }

    return true;
}

bool CheckGeneratedColumnDependencies(const TString& name, const THashSet<TString>& refs,
    const TGeneratedColumnValidation& validation, TPosition pos, TExprContext& ctx)
{
    for (const auto& ref : refs) {
        TStringBuilder message;
        message << "Generated column " << name;
        if (ref == name) {
            message << " can not reference itself";
        } else if (!validation.RowType.FindItem(ref)) {
            message << " references an unknown column: " << ref;
        } else if (validation.GeneratedColumns.contains(ref)) {
            message << " references another generated column: " << ref;
        } else {
            continue;
        }
        ctx.AddError(TIssue(pos, message));
        return false;
    }
    return true;
}

bool CheckGeneratedColumnType(const TGeneratedColumnDefinition& column, const TExprNode& lambda,
    const TGeneratedColumnValidation& validation, TRowUdfChecks& udfs, TExprContext& ctx)
{
    if (!column.DeclaredType) {
        return true;
    }
    const auto* localType = InternColumnType(*column.DeclaredType, ctx);
    if (!localType) {
        return false;
    }
    const auto& declared = *localType;
    const auto* inferred = lambda.GetTypeAnn().Get();
    const auto& target = RemoveOptionality(declared);
    const auto& source = RemoveOptionality(*inferred);
    if (!IsSameAnnotation(target, source)) {
        auto body = lambda.TailPtr();
        if (source.GetKind() != target.GetKind() || TryConvertTo(body, declared, ctx, validation.Types) == IGraphTransformer::TStatus::Error) {
            ctx.AddError(TIssue(ctx.GetPosition(lambda.Pos()), TStringBuilder() << "Generated column " << column.Name
                << " expression type mismatch, expected: " << target << ", actual: " << source));
            return false;
        }

        // Check the coercion used at write time on a separate lambda. Keep the original projection.
        auto probe = ctx.DeepCopyLambda(lambda, std::move(body));
        if (!AnnotateGeneratedColumn(probe, validation, udfs, ctx)) {
            return false;
        }
        const auto resolved = CheckResolvedRowExpression(probe->Tail(), udfs);
        if (!ReportGeneratedColumnDeterminism(resolved, column.Name, ctx)) {
            return false;
        }
        inferred = probe->GetTypeAnn().Get();
        if (!inferred || !IsSameAnnotation(RemoveOptionality(*inferred), target)) {
            ctx.AddError(TIssue(ctx.GetPosition(lambda.Pos()), TStringBuilder() << "Generated column " << column.Name
                << " expression cannot be implicitly converted to " << declared));
            return false;
        }
    }
    if (declared.GetKind() != ETypeAnnotationKind::Pg && !declared.IsOptionalOrNull() && inferred->IsOptionalOrNull()) {
        ctx.AddError(TIssue(ctx.GetPosition(lambda.Pos()), TStringBuilder() << "Generated column " << column.Name
            << " is declared NOT NULL, but its expression can evaluate to NULL (type " << *inferred
            << "). Make the expression non-nullable, for example with COALESCE, or declare the column nullable"));
        return false;
    }
    return true;
}

} // namespace

TMaybe<TCompiledGeneratedColumn> ValidateGeneratedColumn(const TGeneratedColumnDefinition& column,
    const TColumnExpressionSql& sql, const TGeneratedColumnValidation& validation, TExprContext& ctx)
{
    TIssueScopeGuard scope(ctx.IssueManager, [&] {
        return MakeIntrusive<TIssue>(TStringBuilder() << "Validating generated column " << column.Name);
    });
    auto lambda = NColumnExpression::CompileGeneratedProjection(column, sql, ctx);
    if (!lambda || (validation.ForBackfill && !CheckBackfillFunctions(lambda->TailPtr(), ctx))) {
        return Nothing();
    }

    // Annotation can erase value expressions (e.g. TypeOf) and their named dependencies.
    const auto& row = lambda->Head().Head();
    TRowUdfChecks udfs(&validation.Types, validation.Registry);
    const auto original = AnalyzeRowExpression(lambda->Tail(), row, udfs, /*allowDeferred=*/true);
    if (!ReportGeneratedColumnDeterminism(original, column.Name, ctx)) {
        return Nothing();
    }
    THashSet<TString> refs;
    CollectColumnRefs(lambda->Tail(), &row, refs);
    if (!CheckGeneratedColumnDependencies(column.Name, refs, validation, ctx.GetPosition(lambda->Pos()), ctx)) {
        return Nothing();
    }

    if (!AnnotateGeneratedColumn(lambda, validation, udfs, ctx)) {
        return Nothing();
    }
    if (const auto* name = udfs.FirstUncheckedName()) {
        const TRowExpressionFinding finding{ERowExpressionDeterminism::Unknown, name, TStringBuilder() << "UDF " << name->Content()};
        ReportGeneratedColumnDeterminism(finding, column.Name, ctx);
        return Nothing();
    }
    if (!lambda->GetTypeAnn()) {
        ctx.AddError(TIssue(ctx.GetPosition(lambda->Pos()), TStringBuilder()
            << "Failed to infer the type of generated column " << column.Name));
        return Nothing();
    }
    if (validation.ForBackfill && !CheckBackfillFunctions(lambda->TailPtr(), ctx)) {
        return Nothing();
    }
    const auto resolved = CheckResolvedRowExpression(lambda->Tail(), udfs);
    if (!ReportGeneratedColumnDeterminism(resolved, column.Name, ctx) || !CheckGeneratedColumnType(column, *lambda, validation, udfs, ctx)) {
        return Nothing();
    }

    TVector<TString> dependencies(refs.begin(), refs.end());
    Sort(dependencies);
    return TCompiledGeneratedColumn{std::move(lambda), std::move(dependencies)};
}

TMaybe<TVector<TCompiledGeneratedColumn>> CompileGeneratedColumns(TConstArrayRef<TGeneratedColumnDefinition> columns,
    const TColumnExpressionSql& sql, TExprContext& ctx, bool validate,
    const TGeneratedColumnValidation* schema)
{
    if (columns.empty()) {
        ctx.AddError(TIssue("Column expression batch must not be empty"));
        return Nothing();
    }
    TVector<TCompiledGeneratedColumn> result;
    result.reserve(columns.size());
    if (validate) {
        if (!schema) {
            ctx.AddError(TIssue("A row schema is required to validate generated columns"));
            return Nothing();
        }
        for (const auto& column : columns) {
            auto checked = ValidateGeneratedColumn(column, sql, *schema, ctx);
            if (!checked) {
                return Nothing();
            }
            result.push_back(std::move(*checked));
        }
        return result;
    }

    auto lambdas = NColumnExpression::CompileStoredProjections(columns, sql, ctx);
    if (!lambdas) {
        return Nothing();
    }
    for (auto& lambda : *lambdas) {
        result.push_back({std::move(lambda), {}});
    }
    return result;
}

} // namespace NYql
