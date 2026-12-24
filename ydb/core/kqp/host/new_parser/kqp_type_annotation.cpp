#include "kqp_type_annotation.h"
#include "kqp_new_parser.h"
#include "kqp_ast_visit.h"

#include <ydb/core/kqp/tracing/kqp_compile_trace.h>
#include <library/cpp/time_provider/monotonic.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_constraint.h>
#include <yql/essentials/core/yql_expr_csee.h>

#include <util/generic/scope.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>

#include <algorithm>

namespace NKikimr::NKqp::NNewYql {
namespace {

using namespace NYql;
using TNode = TExprNode::TPtr;
using TType = const TTypeAnnotationNode*;

struct TAnnotationError {};
// The enclosing SQL clause imposes requirements beyond the scalar return type:
// predicates must be Bool, sort keys comparable, and counts coercible to Uint64.
enum class EUse { Value, Predicate, SortKey, Limit, Offset };

// Aggregate fine-grained timings instead of emitting a span for every scalar
// comparison. Expression and column timings include their YQL annotation calls.
struct TAnnotationProfile {
    struct TCounter {
        ui64 Calls = 0;
        TDuration Elapsed;
    };
    struct TScope {
        TCounter* Counter;
        TMonotonic Start;

        TScope(TCounter& counter, bool enabled)
            : Counter(enabled ? &counter : nullptr)
            , Start(enabled ? TMonotonic::Now() : TMonotonic())
        {}

        ~TScope() {
            if (Counter) {
                ++Counter->Calls;
                Counter->Elapsed += TMonotonic::Now() - Start;
            }
        }
    };

    NWilson::TSpan Span;
    TCounter Expressions;
    TCounter Annotations;
    TCounter ScalarLowering;
    TCounter ExpandApply;
    TCounter AnnotationSetup;
    TCounter AnnotationRun;
    TCounter Comparisons;
    TCounter Columns;
    ui64 VisibleInputs = 0;
    ui64 BoundInputs = 0;

    explicit TAnnotationProfile(TCompileTrace* trace) {
        if (trace && trace->IsEnabled(TCompileTraceLevels::Detail)) {
            Span = trace->StartSpan(TCompileTraceLevels::Detail, "Native annotation profile");
        }
    }

    ~TAnnotationProfile() {
        if (!Span) { return; }
        const auto record = [&](TStringBuf name, const TCounter& counter) {
            Span.Attribute(TStringBuilder() << name << ".calls", static_cast<i64>(counter.Calls));
            Span.Attribute(TStringBuilder() << name << ".us", static_cast<i64>(counter.Elapsed.MicroSeconds()));
        };
        record("scalar_expression", Expressions);
        record("yql_annotation", Annotations);
        record("scalar_lowering", ScalarLowering);
        record("expand_apply", ExpandApply);
        record("annotation_setup", AnnotationSetup);
        record("annotation_run", AnnotationRun);
        record("group_comparison", Comparisons);
        record("stored_column_type", Columns);
        Span.Attribute("scalar_visible_inputs", static_cast<i64>(VisibleInputs));
        Span.Attribute("scalar_bound_inputs", static_cast<i64>(BoundInputs));
        Span.EndOk();
    }
};

class TAnnotator {
public:
    TAnnotator(const TScriptAST& script, const TResolvedNames& names, TExprContext& ctx,
        TTypeAnnotationContext& types, const TAstTypeAnnotationSettings& settings)
        : Profile(settings.CompileTrace), Script(script), Names(names), Ctx(ctx), Types(types), Settings(settings)
    {
        Parameters = settings.Parameters;
        Result.Columns.resize(names.Columns.size());
        for (TColumnId id = 0; id < names.Columns.size(); ++id) {
            if (names.Columns[id].Source) { SourceColumns[names.Columns[id].Source].push_back(id); }
        }
    }

    std::unique_ptr<TAnnotatedAst> Run() {
        for (const auto& statement : Script.Statements) {
            if (const auto* query = std::get_if<TQueryStatement>(&statement.Value)) {
                Query(*query->Query);
            } else if (const auto* binding = std::get_if<TNamedBinding>(&statement.Value)) {
                // Scalar definitions (especially polymorphic lambdas) acquire
                // types at their uses. Query producers must establish column
                // types before any named-source consumer follows their IDs.
                if (const auto* query = Names.NamedQueries.FindPtr(&binding->Name)) {
                    Query(**query);
                } else if (!std::holds_alternative<TLambda>(binding->Value->Value)) {
                    // Resolve closed scalar definitions once. Volatile values
                    // still require materialization across relational roots;
                    // deterministic definitions can reuse their typed body.
                    bool needsSharedValue = false;
                    VisitScalar(*binding->Value, [&](const TExpression& expression) {
                        needsSharedValue |= std::holds_alternative<TCall>(expression.Value)
                            || std::holds_alternative<TLambda>(expression.Value)
                            || std::holds_alternative<TSubquery>(expression.Value)
                            || std::holds_alternative<TExists>(expression.Value);
                        return !needsSharedValue;
                    });
                    if (needsSharedValue) {
                        bool relational = false;
                        VisitScalar(*binding->Value, [&](const TExpression& expression) {
                            relational |= std::holds_alternative<TSubquery>(expression.Value)
                                || std::holds_alternative<TExists>(expression.Value);
                            return !relational;
                        });
                        if (relational) { Unsupported(binding->Range, "shared relational value bindings"); }
                        Expression(*binding->Value, {});
                        const auto& annotated = Result.Expressions.at(binding->Value.get());
                        const auto& body = annotated.Lambda->TailPtr();
                        const auto unsafe = FindNode(body, [](const TExprNode::TPtr& node) {
                            return node->IsWorld() || !node->IsCseeSafe()
                                || NNodes::TCoNonDeterministicBase::Match(node.Get())
                                || node->IsCallable({"Udf", "ScriptUdf", "SqlCall", "KqlSequencer"});
                        });
                        if (unsafe || !annotated.Inputs.empty()) { Unsupported(binding->Range, "shared scalar value bindings"); }
                        // Retain the typed definition, including settings at its
                        // declaration, for every subsequent scalar use.
                        ScalarDefinitions.emplace(binding->Value.get(), body);
                    }
                }
            } else if (const auto* declaration = std::get_if<TDeclareStatement>(&statement.Value)) {
                if (!Names.DeclarationNames.contains(declaration)) { continue; }
                auto type = LowerType(declaration->Type, Script, Ctx, Settings.Expressions);
                if (!type) { throw TAnnotationError{}; }
                Annotate(type, statement.Range);
                Parameters[Names.DeclarationNames.at(declaration)] = type->GetTypeAnn()->Cast<TTypeExprType>()->GetType();
            } else if (const auto* write = std::get_if<TWriteStatement>(&statement.Value)) {
                Write(*write);
            } else {
                const auto& pragma = std::get<TPragmaStatement>(statement.Value);
                if (const auto* setting = Names.ExpressionPragmas.FindPtr(&pragma)) {
                    const auto& [name, enabled] = *setting;
                    if (name == "ansiinforemptyornullableitemscollections") { Settings.Expressions.AnsiIn = enabled; }
                    else if (name == "ansilike") { Settings.Expressions.AnsiLike = enabled; }
                    else if (name == "optimizesimpleilike") { Settings.Expressions.OptimizeSimpleIlike = enabled; }
                    else if (name == "unicodeliterals") { Settings.Expressions.UnicodeLiterals = enabled; }
                    else if (name == "flexibletypes") { Settings.Expressions.FlexibleTypes = enabled; }
                    else if (name == "classicdivision") { Settings.Expressions.ClassicDivision = enabled; }
                    else if (name == "checkedops") { Settings.Expressions.CheckedOps = enabled; }
                    continue;
                }
                // The caller applies provider settings before annotation.
                if (Names.ProviderPragmas.contains(&pragma)) {
                    continue;
                }
                // Enabling comma joins affects syntax acceptance, not scalar
                // types; their Cross nodes use the ordinary join typing below.
                if (!pragma.Namespace && AsciiEqualsIgnoreCase(pragma.Name.Spelling, "AnsiImplicitCrossJoin")
                    && pragma.ValueForm == EPragmaValueForm::None) {
                    continue;
                }
                if (pragma.Namespace || (!AsciiEqualsIgnoreCase(pragma.Name.Spelling, "TablePathPrefix")
                    && !AsciiEqualsIgnoreCase(pragma.Name.Spelling, "YqlSelect")
                    && !AsciiEqualsIgnoreCase(pragma.Name.Spelling, "YqlSelectAllowUnnamedGroupByExpr"))) {
                    Unsupported(statement.Range, "this pragma's type semantics");
                }
            }
        }
        // Include aliases not referenced by a subsequent query (e.g. CTE
        // column lists); their input types have already been established.
        for (TColumnId id = 0; id < Names.Columns.size(); ++id) { Column(id); }
        // CSEE only sees nodes reachable from its root. Give the typed scalar
        // lambdas one temporary forest so constants and equivalent functions can
        // also be shared across clauses. Inputs remain attached to each use;
        // sharing a function never merges its resolved column bindings.
        TVector<TNode*> scalars;
        for (auto& [expression, annotated] : Result.Expressions) {
            Y_UNUSED(expression);
            scalars.push_back(&annotated.Lambda);
        }
        for (auto& [source, conditions] : Result.JoinConditions) {
            Y_UNUSED(source);
            for (auto& condition : conditions) { scalars.push_back(&condition.Lambda); }
        }
        for (auto& [id, expression] : Result.JoinColumns) {
            Y_UNUSED(id);
            scalars.push_back(&expression.Lambda);
        }
        for (auto& [write, columns] : Result.Writes) {
            Y_UNUSED(write);
            for (auto& [name, annotated] : columns) {
                Y_UNUSED(name);
                scalars.push_back(&annotated.Lambda);
            }
        }
        for (auto& [query, conversions] : Result.SetConversions) {
            Y_UNUSED(query);
            for (auto& [left, right] : conversions) {
                if (left.Lambda) { scalars.push_back(&left.Lambda); }
                if (right.Lambda) { scalars.push_back(&right.Lambda); }
            }
        }
        TExprNode::TListType roots;
        TVector<TType> types;
        for (const auto* scalar : scalars) {
            roots.push_back(*scalar);
            types.push_back((*scalar)->GetTypeAnn());
        }
        if (!roots.empty()) {
            const auto steps = Ctx.Step;
            const auto repeats = Ctx.RepeatTransformCounter;
            Y_DEFER { Ctx.Step = steps; Ctx.RepeatTransformCounter = repeats; };
            const auto pos = roots.front()->Pos();
            auto forest = Ctx.NewList(pos, std::move(roots));
            forest->SetTypeAnn(Ctx.MakeType<TTupleExprType>(types));
            auto constraints = CreateConstraintTransformer(Types, false, true);
            if (InstantTransform(*constraints, forest, Ctx) != IGraphTransformer::TStatus::Ok
                || UpdateCompletness(forest, forest, Ctx) != IGraphTransformer::TStatus::Ok
                || EliminateCommonSubExpressions(forest, forest, Ctx, true, *Types.ColumnOrderStorage)
                    != IGraphTransformer::TStatus::Ok) {
                throw TAnnotationError{};
            }
            for (size_t i = 0; i < scalars.size(); ++i) { *scalars[i] = forest->ChildPtr(i); }
        }
        return std::make_unique<TAnnotatedAst>(std::move(Result));
    }

private:
    TPositionHandle Pos(const TSourceRange& range) {
        return Ctx.AppendPosition(TPosition(range.Column + 1, range.Line, Script.File));
    }

    [[noreturn]] void Unsupported(const TSourceRange& range, TStringBuf feature) const {
        ythrow TNewYqlParserFallback() << "New YQL type annotation does not support " << feature
            << " at " << Script.File << ":" << range.Line << ":" << range.Column + 1;
    }

    [[noreturn]] void Error(const TSourceRange& range, TStringBuf message) {
        Ctx.AddError(TIssue(Ctx.GetPosition(Pos(range)), TStringBuilder() << "New YQL type annotation: " << message));
        throw TAnnotationError{};
    }

    TNode Call(TPositionHandle pos, TStringBuf name, TExprNode::TListType args) {
        return Ctx.NewCallable(pos, name, std::move(args));
    }

    TType Optional(TType type) {
        // YQL outer joins do not nest an existing optional. Pg values are
        // intrinsically nullable and do not use Optional wrappers.
        return type->GetKind() == ETypeAnnotationKind::Optional || type->GetKind() == ETypeAnnotationKind::Pg
            || type->GetKind() == ETypeAnnotationKind::Null ? type : Ctx.MakeType<TOptionalExprType>(type);
    }

    // Memoize stored-column and alias types by resolved identity. Projection
    // types are supplied by Query in dependency order; recursively following
    // Input handles renames without looking up ambiguous SQL names again.
    TType Column(TColumnId id) {
        Y_ENSURE(id < Names.Columns.size());
        if (Result.Columns[id]) { return Result.Columns[id]; }
        const auto& column = Names.Columns[id];
        TType type = nullptr;
        if (column.Input) {
            type = Column(*column.Input);
        } else if (column.Table && column.MetadataColumnId) {
            TAnnotationProfile::TScope profile(Profile.Columns, bool(Profile.Span));
            const auto it = std::find_if(column.Table->Columns.begin(), column.Table->Columns.end(),
                [&](const auto& metadata) { return metadata.Id == *column.MetadataColumnId; });
            Y_ENSURE(it != column.Table->Columns.end());
            if (const auto* cached = StoredTypes.FindPtr(it->Type)) {
                type = *cached;
            } else {
                const auto pos = Pos(column.Source->Range);
                auto parsedType = Call(pos, "ParseType", {Ctx.NewAtom(pos, it->Type)});
                Annotate(parsedType, column.Source->Range);
                type = parsedType->GetTypeAnn()->Cast<TTypeExprType>()->GetType();
                StoredTypes.emplace(it->Type, type);
            }
            // Nullability belongs to the column occurrence, not the cached
            // type spelling. Outer-join null extension is applied later.
            if (!it->NotNull) { type = Optional(type); }
        } else {
            // Projection expression types must be established by Query before
            // a derived table or ORDER BY consumes their column IDs.
            Y_ENSURE(false, "Projection type is not available for column " << id);
        }
        Result.Columns[id] = type;
        return type;
    }

    // Each scalar lambda is a fresh annotation job. Isolate its repeat counter
    // from the surrounding host compilation, but preserve the caller's completed
    // transform stages. The transformer may replace root as it inserts coercions.
    void Annotate(TNode& root, const TSourceRange& range) {
        TAnnotationProfile::TScope profile(Profile.Annotations, bool(Profile.Span));
        const auto repeats = Ctx.RepeatTransformCounter;
        const auto steps = Ctx.Step;
        Y_DEFER { Ctx.RepeatTransformCounter = repeats; Ctx.Step = steps; };
        Ctx.RepeatTransformCounter = 0;
        TIssueScopeGuard issue(Ctx.IssueManager, [&] {
            return MakeIntrusive<TIssue>(Ctx.GetPosition(Pos(range)), "New YQL type annotation");
        });
        // The host may have expanded its legacy graph already. This is a fresh
        // scalar graph, so run the existing lambda-application expansion locally
        // and restore the caller's stage state on both success and error.
        std::vector<TType> argumentTypes;
        if (root->IsLambda()) {
            for (const auto& argument : root->Head().Children()) { argumentTypes.push_back(argument->GetTypeAnn()); }
        }
        Ctx.Step.Repeat(TExprStep::ExpandApplyForLambdas);
        {
            TAnnotationProfile::TScope expandProfile(Profile.ExpandApply, bool(Profile.Span));
            if (ExpandApplyNoRepeat(root, root, Ctx, Types) != IGraphTransformer::TStatus::Ok) {
                throw TAnnotationError{};
            }
        }
        // Type parameters in polymorphic lambdas become literals only after Apply
        // expansion. Resolve literal atoms locally; arbitrary compile-time evaluation
        // still belongs to the legacy pipeline.
        TOptimizeExprSettings atomSettings(nullptr);
        bool deferredAtom = false;
        if (OptimizeExpr(root, root, [&](const TNode& node, TExprContext&) -> TNode {
            if (!node->IsCallable("EvaluateAtom")) { return node; }
            if (node->ChildrenSize() == 1 && node->Head().IsCallable("String")
                && node->Head().ChildrenSize() == 1 && node->Head().Head().IsAtom()) {
                return node->Head().HeadPtr();
            }
            deferredAtom = true;
            return node;
        }, Ctx, atomSettings).Level == IGraphTransformer::TStatus::Error) {
            throw TAnnotationError{};
        }
        // OptimizeExpr converts callback exceptions into issues, so request frontend
        // fallback outside the callback to preserve the enclosing host contract.
        if (deferredAtom) { Unsupported(range, "non-literal bound Decimal parameters"); }
        // Expansion rebuilds enclosing lambdas and can clear their argument
        // annotations. Restore the relational scope on the rewritten root.
        if (root->IsLambda()) { UpdateLambdaAllArgumentsTypes(root, argumentTypes, Ctx); }
        TAutoPtr<IGraphTransformer> transformer;
        {
            TAnnotationProfile::TScope setupProfile(Profile.AnnotationSetup, bool(Profile.Span));
            transformer = CreateTypeAnnotationTransformer(CreateExtCallableTypeAnnotationTransformer(Types, true), Types);
        }
        TAnnotationProfile::TScope runProfile(Profile.AnnotationRun, bool(Profile.Span));
        if (InstantTransform(*transformer, root, Ctx) != IGraphTransformer::TStatus::Ok) {
            throw TAnnotationError{};
        }
        if (root->IsLambda()) {
            // Match YQL's post-annotation scalar preparation. Resolved inputs
            // retain their argument order; no relational operators participate
            // in CSEE. Its existing scope and effect rules decide sharing.
            TVector<TConstraintNode::TListType> constraints(root->Head().ChildrenSize());
            UpdateLambdaConstraints(root, Ctx, constraints);
            auto constraintTransformer = CreateConstraintTransformer(Types, false, true);
            if (InstantTransform(*constraintTransformer, root, Ctx) != IGraphTransformer::TStatus::Ok
                || UpdateCompletness(root, root, Ctx) != IGraphTransformer::TStatus::Ok
                || EliminateCommonSubExpressions(root, root, Ctx, true, *Types.ColumnOrderStorage)
                    != IGraphTransformer::TStatus::Ok) {
                throw TAnnotationError{};
            }
        }
    }

    // Wrap the lowered body in a closed, typed lambda before calling the YQL
    // annotator. Bind inputs lazily so each lambda carries only the columns and
    // relational values referenced by its body, including expanded definitions.
    TType Expression(const TExpression& expression, const TColumnTypes& scope, EUse use = EUse::Value) {
        TAnnotationProfile::TScope profile(Profile.Expressions, bool(Profile.Span));
        TColumnTypes subqueryTypes;
        PrepareSubqueries(expression, scope, subqueryTypes);
        const auto pos = Pos(expression.Range);
        TExpressionBindings bindings;
        bindings.Names = &Names;
        bindings.Expressions = ScalarDefinitions;
        TAnnotatedExpression annotated;
        const auto bindColumn = [&](TColumnId id) -> TNode {
            if (const auto* bound = bindings.Columns.FindPtr(id)) { return *bound; }
            const auto* type = subqueryTypes.FindPtr(id);
            if (!type) { type = scope.FindPtr(id); }
            if (!type) { return {}; }
            auto argument = Ctx.NewArgument(pos, TStringBuilder() << "column" << id);
            argument->SetTypeAnn(*type);
            bindings.Columns[id] = argument;
            if (Outer.contains(id)) { Result.Captures[CurrentQuery][id] = *type; }
            return argument;
        };
        bindings.ResolveColumn = bindColumn;
        bindings.ResolveExpression = [&](const TExpression& node) -> TNode {
            if (const auto* id = Result.Values.FindPtr(&node)) {
                if (auto value = bindColumn(*id)) {
                    if (const auto* in = std::get_if<TIn>(&node.Value); in && in->Negated) { value = Call(pos, "Not", {value}); }
                    return value;
                }
            }
            return {};
        };
        for (const auto& [name, type] : Parameters) {
            auto& parameter = ParameterNodes[name];
            if (!parameter) { parameter = Call(pos, "Parameter", {Ctx.NewAtom(pos, name), ExpandType(pos, *type, Ctx)}); }
            bindings.Parameters[name] = parameter;
        }
        TNode body;
        if (const auto* star = Names.Stars.FindPtr(&expression)) {
            TExprNode::TListType items;
            const auto* coalesces = Names.StarCoalesces.FindPtr(&expression);
            for (const auto id : *star) {
                if (const auto* inputs = coalesces ? coalesces->FindPtr(id) : nullptr) {
                    TExprNode::TListType arguments;
                    for (const auto input : *inputs) {
                        auto argument = bindColumn(input);
                        Y_ENSURE(argument, "Missing star column " << input);
                        arguments.push_back(std::move(argument));
                    }
                    items.push_back(Call(pos, "Coalesce", std::move(arguments)));
                } else {
                    auto argument = bindColumn(id);
                    Y_ENSURE(argument, "Missing star column " << id);
                    items.push_back(std::move(argument));
                }
            }
            body = Ctx.NewList(pos, std::move(items));
        } else {
            TAnnotationProfile::TScope loweringProfile(Profile.ScalarLowering, bool(Profile.Span));
            body = LowerExpression(expression, Script, bindings, Ctx, Settings.Expressions);
            if (!body) { throw TAnnotationError{}; }
        }
        if (use == EUse::Predicate) {
            body = Call(pos, "Coalesce", {body, Call(pos, "Bool", {Ctx.NewAtom(pos, "false")})});
        } else if (use == EUse::Limit || use == EUse::Offset) {
            // Match the SQL translator's defaults, then let Take's existing
            // type rule validate and coerce the count to Uint64.
            body = Call(pos, "Coalesce", {body, Call(pos, "Uint64", {
                Ctx.NewAtom(pos, use == EUse::Limit ? "18446744073709551615" : "0")})});
            body = Call(pos, "Take", {Call(pos, "AsList", {Call(pos, "Bool", {Ctx.NewAtom(pos, "true")})}), body});
        }
        // Preserve deterministic argument order without sorting the full scope.
        for (const auto& [id, argument] : bindings.Columns) { Y_UNUSED(argument); annotated.Inputs.push_back(id); }
        std::sort(annotated.Inputs.begin(), annotated.Inputs.end());
        Profile.VisibleInputs += scope.size() + subqueryTypes.size();
        Profile.BoundInputs += annotated.Inputs.size();
        TExprNode::TListType arguments;
        std::vector<TType> argumentTypes;
        for (const auto id : annotated.Inputs) {
            arguments.push_back(bindings.Columns.at(id));
            argumentTypes.push_back(arguments.back()->GetTypeAnn());
        }
        annotated.Lambda = Ctx.NewLambda(pos, Ctx.NewArguments(pos, std::move(arguments)), std::move(body));
        // The YQL annotator requires the Arguments node to be initialized even
        // for a zero-argument lambda (constants and LIMIT/OFFSET expressions).
        UpdateLambdaAllArgumentsTypes(annotated.Lambda, argumentTypes, Ctx);
        Annotate(annotated.Lambda, expression.Range);
        if (use == EUse::Limit || use == EUse::Offset) {
            // Take was only a vehicle for its count-validation rule. Retain the
            // rewritten count (including coercions/defaults), then annotate the
            // replacement lambda so its result type describes the count itself.
            auto count = annotated.Lambda->Tail().TailPtr();
            annotated.Lambda = Ctx.NewLambda(pos, annotated.Lambda->HeadPtr(), std::move(count));
            Annotate(annotated.Lambda, expression.Range);
        }
        const auto& value = annotated.Lambda->Tail();
        if (!value.GetTypeAnn()) { Error(expression.Range, "Unable to infer scalar expression type"); }
        if (!EnsureComputable(value, Ctx)) { throw TAnnotationError{}; }
        if (use == EUse::Predicate && !EnsureSpecificDataType(value, EDataSlot::Bool, Ctx)) {
            Error(expression.Range, "Predicate must have Bool or Optional<Bool> type");
        }
        if (use == EUse::SortKey && !EnsureComparableType(pos, *value.GetTypeAnn(), Ctx)) {
            throw TAnnotationError{};
        }
        const auto type = value.GetTypeAnn();
        Result.Expressions[&expression] = std::move(annotated);
        return type;
    }

    // Synthetic identities have the same binding contract as resolved columns,
    // but belong to this typed AST rather than to name resolution.
    TColumnId Value(TType type) {
        const auto id = Result.Columns.size();
        Result.Columns.push_back(type);
        return id;
    }

    TString AggregateName(const TExpression& expression) const {
        const auto* call = std::get_if<TCall>(&expression.Value);
        if (!call || call->Over) { return {}; }
        const auto* name = std::get_if<TName>(&call->Callable->Value);
        if (!name || name->Module) { return {}; }
        const auto function = to_lower(name->Name.Spelling);
        if (function == "sum" || function == "min" || function == "max" || function == "avg"
            || function == "count" || function == "some") { return function; }
        if (function == "stddev_samp" || function == "stddev_sample") { return "variance_1_1"; }
        if (function == "min_by" || function == "minby") { return "min_by"; }
        if (function == "max_by" || function == "maxby") { return "max_by"; }
        return {};
    }

    // Comparison trees depend only on the immutable AST, resolved identities
    // and lowering settings. Keep them separate from annotated scalar lambdas:
    // annotation rewrites those trees and specializes their argument types.
    TNode GroupExpression(const TExpression& expression) {
        if (const auto* cached = GroupExpressions.FindPtr(&expression)) { return *cached; }
        if (!GroupBindings.Names) {
            GroupBindings.Names = &Names;
            for (TColumnId id = 0; id < Names.Columns.size(); ++id) {
                GroupBindings.Columns[id] = Ctx.NewAtom(Pos(expression.Range), ToString(id));
            }
        }
        for (const auto& [name, type] : Parameters) {
            Y_UNUSED(type);
            GroupBindings.Parameters[name] = Ctx.NewAtom(Pos(expression.Range), name);
        }
        GroupBindings.Expressions = ScalarDefinitions;
        auto lowered = LowerExpression(expression, Script, GroupBindings, Ctx, Settings.Expressions);
        if (!lowered) { throw TAnnotationError{}; }
        GroupExpressions.emplace(&expression, lowered);
        return lowered;
    }

    // Compare group expressions after ordinary scalar lowering. Binding every
    // column to a stable atom makes aliases/qualification irrelevant, without
    // treating merely similar text (or differently bound names) as equal.
    bool SameGroup(const TExpression& a, const TExpression& b) {
        if (&a == &b) { return true; }
        if (const auto* left = Names.ColumnReferences.FindPtr(&a)) {
            const auto* right = Names.ColumnReferences.FindPtr(&b);
            const auto sourceIdentity = [&](TColumnId id) {
                // Follow projection aliases, but stop at a source occurrence:
                // two references to one CTE still denote different joined rows.
                while (!Names.Columns[id].Source && Names.Columns[id].Input) { id = *Names.Columns[id].Input; }
                return id;
            };
            return right && sourceIdentity(*left) == sourceIdentity(*right);
        }
        if (a.Value.index() != b.Value.index()) { return false; }
        bool relational = false;
        for (const auto* expression : {&a, &b}) {
            VisitScalar(*expression, [&](const auto& node) {
                if (!AggregateName(node).empty() || std::holds_alternative<TSubquery>(node.Value)
                    || std::holds_alternative<TExists>(node.Value)) { relational = true; return false; }
                if (const auto* call = std::get_if<TCall>(&node.Value); call && call->Over) { relational = true; return false; }
                return true;
            });
        }
        if (relational) { return false; }
        TAnnotationProfile::TScope profile(Profile.Comparisons, bool(Profile.Span));
        auto left = GroupExpression(a);
        auto right = GroupExpression(b);
        const auto* x = left.Get();
        const auto* y = right.Get();
        return CompareExprTrees(x, y);
    }

    const TQuery* ScalarQuery(const TExpression& expression) const {
        if (const auto* subquery = std::get_if<TSubquery>(&expression.Value)) { return subquery->Query.get(); }
        if (const auto* binding = Names.BindingReferences.FindPtr(&expression)) {
            if (const auto* query = Names.NamedQueries.FindPtr(*binding)) { return *query; }
        }
        return nullptr;
    }

    // Subquery results are local scalar inputs, not part of the lexical scope
    // captured by sibling subqueries. Keep them separate from the shared map.
    void PrepareSubqueries(const TExpression& expression, const TColumnTypes& scope, TColumnTypes& subqueryTypes) {
        VisitScalar(expression, [&](const TExpression& node) {
            if (const auto* id = Result.Values.FindPtr(&node); id && (scope.contains(*id) || subqueryTypes.contains(*id))) { return false; }
            const TQuery* query = ScalarQuery(node);
            EAstSubquery kind = EAstSubquery::Scalar;
            const TExpression* comparison = nullptr;
            if (const auto* exists = std::get_if<TExists>(&node.Value)) { query = exists->Query.get(); kind = EAstSubquery::Exists; }
            if (const auto* in = std::get_if<TIn>(&node.Value)) {
                if (const auto* collection = ScalarQuery(*in->Collection)) {
                    query = collection; kind = EAstSubquery::In; comparison = in->Value.get();
                }
            }
            if (!query) { return true; }
            if (comparison) { Expression(*comparison, scope); }
            Query(*query, scope);
            const auto& outputs = Result.QueryOutputs.at(query);
            if (kind != EAstSubquery::Exists && outputs.size() != 1) { Error(node.Range, "A scalar/IN subquery must return one column"); }
            auto type = kind == EAstSubquery::Scalar ? Optional(outputs.front())
                : Ctx.MakeType<TDataExprType>(EDataSlot::Bool);
            if (kind == EAstSubquery::In) {
                const auto* lookupType = Result.Expressions.at(comparison).GetType();
                if (lookupType->HasOptionalOrNull()
                    || (Settings.Expressions.AnsiIn.value_or(false)
                        && IsSqlInCollectionItemsNullable(lookupType, outputs.front()))) {
                    type = Optional(type);
                }
            }
            const auto id = Value(type);
            Result.Values[&node] = id;
            Result.Subqueries.emplace(id, TAnnotatedSubquery{query, kind, comparison});
            subqueryTypes[id] = type;
            // A grandparent dependency must be available to this query before
            // its nested subplan can capture it in turn.
            for (const auto& [captured, capturedType] : Result.Captures[query]) {
                if (Outer.contains(captured)) { Result.Captures[CurrentQuery][captured] = capturedType; }
            }
            return false;
        });
    }

    void Grouping(const TQuery& query, const TSelect& select, TColumnTypes& scope) {
        TAnnotatedGrouping grouping;
        const auto input = scope;
        // Enumerate the grouping tree. Concatenation is a cartesian product;
        // ROLLUP emits prefixes and CUBE emits the power set, including ().
        using TSets = TVector<TVector<TColumnId>>;
        const auto product = [](const TSets& left, const TSets& right) {
            TSets result;
            for (const auto& a : left) { for (const auto& b : right) {
                auto keys = a;
                for (const auto key : b) { if (std::find(keys.begin(), keys.end(), key) == keys.end()) { keys.push_back(key); } }
                result.push_back(std::move(keys));
            } }
            return result;
        };
        std::function<TSets(const TGroupingElement&)> expand = [&](const TGroupingElement& element) -> TSets {
            if (element.Expression.Expression) {
                const auto& expression = *element.Expression.Expression;
                for (const auto& [id, key] : grouping.Keys) { if (SameGroup(expression, *key)) { return {{id}}; } }
                const auto type = Expression(expression, scope);
                const auto* alias = Names.GroupAliases.FindPtr(&expression);
                const auto* column = Names.ColumnReferences.FindPtr(&expression);
                const auto id = alias ? *alias : column ? *column : Value(type);
                Result.Columns[id] = type;
                grouping.Keys.emplace_back(id, &expression);
                return {{id}};
            }
            TSets result = {{}};
            if (element.Kind == EGroupingKind::Sets) { result.clear(); }
            for (const auto& child : element.Elements) {
                const auto next = expand(child);
                if (element.Kind == EGroupingKind::Sets) { result.insert(result.end(), next.begin(), next.end()); }
                else if (element.Kind == EGroupingKind::Cube) {
                    auto added = product(result, next); result.insert(result.end(), added.begin(), added.end());
                } else { result = product(result, next); }
            }
            if (element.Kind == EGroupingKind::Rollup) {
                const auto full = result.front(); result.clear();
                // Match YqlGroupingSet's prefix order, starting with the grand total.
                for (size_t n = 0; n <= full.size(); ++n) { result.emplace_back(full.begin(), full.begin() + n); }
            }
            return result;
        };
        TSets sets = {{}};
        for (const auto& group : select.GroupBy) { sets = product(sets, expand(group)); }
        const bool scalar = std::any_of(sets.begin(), sets.end(), [](const auto& set) { return set.empty(); });
        TColumnTypes grouped = Outer;
        for (const auto& [id, key] : grouping.Keys) {
            Y_UNUSED(key);
            auto type = Result.Columns[id];
            if (std::any_of(sets.begin(), sets.end(), [&](const auto& set) { return std::find(set.begin(), set.end(), id) == set.end(); })) {
                type = Optional(type);
            }
            grouped[id] = type;
        }
        // Each aggregate is collected in its own query scope. Its argument is
        // typed against input rows; enclosing arithmetic is typed against the
        // aggregate result, so nested aggregate arguments cannot slip through.
        const auto collect = [&](const TExpression& root) {
            const auto firstAggregate = grouping.Aggregates.size();
            VisitScalar(root, [&](const TExpression& node) {
                const auto function = AggregateName(node);
                if (function.empty()) { return true; }
                if (Result.Values.contains(&node)) { return false; }
                const auto& call = std::get<TCall>(node.Value);
                if (call.Filter || call.NullTreatment != ENullTreatment::Default) { Unsupported(node.Range, "aggregate FILTER/null treatment"); }
                const bool by = function == "min_by" || function == "max_by";
                if (by && (call.Arguments.size() == 3 || call.Quantifier == ESetQuantifier::Distinct)) {
                    Unsupported(node.Range, "MIN_BY/MAX_BY with limit or DISTINCT");
                }
                if ((call.StarArgument && function != "count") || (!call.StarArgument && call.Arguments.size() != (by ? 2 : 1))
                    || (call.StarArgument && call.Quantifier == ESetQuantifier::Distinct)) {
                    Error(node.Range, "Invalid aggregate arguments");
                }
                const auto* argument = call.StarArgument ? nullptr : call.Arguments.front().Expression.get();
                const auto* key = by ? call.Arguments[1].Expression.get() : nullptr;
                // SQL v1 shares repeated aggregate references inside one scalar
                // clause. Separate clauses keep separate result bindings until
                // the existing RBO duplicate-aggregation rule processes them.
                for (size_t i = firstAggregate; i < grouping.Aggregates.size(); ++i) {
                    const auto& previous = grouping.Aggregates[i];
                    if (previous.Function == function && previous.Distinct == (call.Quantifier == ESetQuantifier::Distinct)
                        && ((!argument && !previous.Argument) || (argument && previous.Argument && SameGroup(*argument, *previous.Argument)))
                        && ((!key && !previous.Key) || (key && previous.Key && SameGroup(*key, *previous.Key)))) {
                        Result.Values[&node] = previous.Output;
                        return false;
                    }
                }
                TType type = argument ? Expression(*argument, input) : Ctx.MakeType<TDataExprType>(EDataSlot::Uint64);
                bool optionalState = scalar;
                if (function == "count") { type = Ctx.MakeType<TDataExprType>(EDataSlot::Uint64); }
                else if (by) {
                    const auto keyType = Expression(*key, input);
                    if (!EnsureComparableType(Pos(node.Range), *keyType, Ctx)) { throw TAnnotationError{}; }
                    optionalState |= keyType->IsOptionalOrNull();
                    if (optionalState) { type = Optional(type); }
                }
                else if (function == "sum") {
                    if (!GetSumResultType(Pos(node.Range), *type, type, Ctx)) { throw TAnnotationError{}; }
                } else if (function == "avg" || function == "variance_1_1") {
                    if (!GetAvgResultType(Pos(node.Range), *type, type, Ctx)) { throw TAnnotationError{}; }
                } else if (!EnsureComparableType(Pos(node.Range), *type, Ctx)) { throw TAnnotationError{}; }
                if (scalar && function != "count") { type = Optional(type); }
                const auto id = Value(type);
                grouping.Aggregates.push_back({id, argument, function, call.Quantifier == ESetQuantifier::Distinct, key, optionalState});
                Result.Values[&node] = id;
                grouped[id] = type;
                return false;
            });
        };
        // SQL initializes HAVING and window specifications before projection
        // terms. RBO keeps the first aggregate when eliminating duplicates, so
        // preserve that order and the direction of the resulting copy bindings.
        if (select.Having) { collect(*select.Having); }
        TVector<const TWindowSpecification*> windows;
        THashSet<const TWindowSpecification*> seenWindows;
        const auto addWindow = [&](const TWindowSpecification* window) {
            if (seenWindows.insert(window).second) { windows.push_back(window); }
        };
        for (const auto& window : select.Windows) { addWindow(&window.Specification); }
        for (const auto& projection : select.Columns) {
            VisitScalar(*projection.Expression, [&](const TExpression& node) {
                const auto* call = std::get_if<TCall>(&node.Value);
                if (call && call->Over) {
                    const auto* window = std::get_if<TWindowSpecification>(&call->Over->Value);
                    if (!window) { window = &Names.WindowReferences.at(&*call->Over)->Specification; }
                    addWindow(window);
                }
                return true;
            });
        }
        for (const auto* window : windows) {
            for (const auto& key : window->PartitionBy) { collect(*key.Expression); }
        }
        for (const auto* window : windows) {
            for (const auto& key : window->OrderBy) { collect(*key.Expression); }
        }
        for (const auto& projection : select.Columns) { collect(*projection.Expression); }
        for (const auto& sort : select.OrderBy) {
            // ORDER BY can refer to an existing projection by expression, just
            // as by alias. Bind it to that output instead of adding an aggregate
            // occurrence used only to compute the same sort key again.
            size_t index = 0;
            for (const auto& projection : select.Columns) {
                if (const auto* star = Names.Stars.FindPtr(projection.Expression.get())) { index += star->size(); continue; }
                const auto& expression = *projection.Expression;
                const auto function = AggregateName(expression);
                bool same = false;
                if (!function.empty() && function == AggregateName(*sort.Expression)) {
                    const auto& a = std::get<TCall>(expression.Value);
                    const auto& b = std::get<TCall>(sort.Expression->Value);
                    same = a.Quantifier == b.Quantifier && a.StarArgument == b.StarArgument
                        && a.Arguments.size() == b.Arguments.size();
                    for (size_t i = 0; same && i < a.Arguments.size(); ++i) {
                        same = SameGroup(*a.Arguments[i].Expression, *b.Arguments[i].Expression);
                    }
                } else {
                    same = SameGroup(expression, *sort.Expression);
                }
                if (same) {
                    Result.Values[sort.Expression.get()] = Names.QueryOutputs.at(&query)[index];
                    break;
                }
                ++index;
            }
            collect(*sort.Expression);
        }
        if (grouping.Keys.empty() && grouping.Aggregates.empty() && select.GroupBy.empty()) { return; }
        const auto bindKeys = [&](const TExpression& root) {
            VisitScalar(root, [&](const TExpression& node) {
                if (Result.Values.contains(&node)) { return false; }
                if (const auto* call = std::get_if<TCall>(&node.Value)) {
                    const auto* name = std::get_if<TName>(&call->Callable->Value);
                    if (name && !name->Module && AsciiEqualsIgnoreCase(name->Name.Spelling, "Grouping")) {
                        if (call->Arguments.size() != 1) { Unsupported(node.Range, "multi-key GROUPING masks"); }
                        for (const auto& [keyId, key] : grouping.Keys) {
                            if (SameGroup(*call->Arguments.front().Expression, *key)) {
                                // GROUPING denotes the indicator of a key,
                                // not a separate aggregate occurrence. Bind all
                                // uses (including window keys) to that indicator.
                                for (const auto& [id, key] : grouping.Indicators) {
                                    if (key == keyId) { Result.Values[&node] = id; return false; }
                                }
                                const auto type = Ctx.MakeType<TDataExprType>(EDataSlot::Uint64);
                                const auto id = Value(type);
                                grouping.Indicators[id] = keyId;
                                Result.Values[&node] = id; grouped[id] = type;
                                return false;
                            }
                        }
                        Error(node.Range, "GROUPING argument is not a grouping key");
                    }
                }
                for (const auto& [id, key] : grouping.Keys) {
                    if (!SameGroup(node, *key)) { continue; }
                    const auto& annotated = Result.Expressions.at(key);
                    // A scalar expression over directly grouped columns remains
                    // an expression in SQL v1, even if it is also listed as an
                    // unnamed grouping key. Otherwise bind the materialized key.
                    // Grouping sets and volatile expressions must keep that value.
                    bool repeatable = true;
                    VisitExpr(annotated.Lambda->TailPtr(), [&](const TExprNode::TPtr& value) {
                        if (!value->IsCseeSafe() || NNodes::TCoNonDeterministicBase::Match(value.Get())
                            || value->IsCallable({"Udf", "ScriptUdf", "SqlCall"})) { repeatable = false; }
                        return repeatable;
                    });
                    const bool groupedInputs = !annotated.Inputs.empty()
                        && std::all_of(annotated.Inputs.begin(), annotated.Inputs.end(), [&](auto input) { return grouped.contains(input); });
                    if (!Names.ColumnReferences.contains(key) && sets.size() == 1
                        && sets.front().size() == grouping.Keys.size() && repeatable && groupedInputs) { return true; }
                    Result.Values[&node] = id;
                    return false;
                }
                return true;
            });
        };
        for (const auto& projection : select.Columns) { bindKeys(*projection.Expression); }
        if (select.Having) { bindKeys(*select.Having); }
        for (const auto& sort : select.OrderBy) { bindKeys(*sort.Expression); }
        if (sets.size() > 1 || (sets.size() == 1 && sets.front().size() != grouping.Keys.size())) { grouping.Sets = std::move(sets); }
        Result.Groupings[&query] = std::move(grouping);
        scope = std::move(grouped);
    }

    // Window arguments consume grouped rows when grouping is present. Collect
    // the inner aggregates first, then type partitions, ordering and arguments
    // against that scope before publishing the window result identity.
    void Windows(const TQuery& query, const TSelect& select, TColumnTypes& scope) {
        const auto collect = [&](const TExpression& root) {
            VisitScalar(root, [&](const TExpression& node) {
                const auto* call = std::get_if<TCall>(&node.Value);
                if (!call || !call->Over) { return true; }
                if (Result.Values.contains(&node)) { return false; }
                const auto* name = std::get_if<TName>(&call->Callable->Value);
                if (!name || name->Module || call->Filter || call->Quantifier == ESetQuantifier::Distinct
                    || call->NullTreatment != ENullTreatment::Default) { Unsupported(node.Range, "this window function modifier"); }
                auto function = to_lower(name->Name.Spelling);
                if (function == "dense_rank") { function = "denserank"; }
                if (function == "row_number") { function = "rownumber"; }
                const bool native = function == "rank" || function == "denserank" || function == "rownumber";
                if (!native && function != "count" && function != "sum" && function != "avg" && function != "min" && function != "max") {
                    Unsupported(node.Range, "this window function");
                }
                if ((native && !call->Arguments.empty()) || (!native && !call->StarArgument && call->Arguments.size() != 1)
                    || (call->StarArgument && function != "count")) { Error(node.Range, "Invalid window arguments"); }
                const auto* window = std::get_if<TWindowSpecification>(&call->Over->Value);
                if (!window) { window = &Names.WindowReferences.at(&*call->Over)->Specification; }
                if (window->BaseWindow) { Unsupported(window->Range, "window inheritance"); }
                for (const auto& key : window->PartitionBy) { Expression(*key.Expression, scope); }
                for (const auto& key : window->OrderBy) { Expression(*key.Expression, scope, EUse::SortKey); }
                bool nullable = false;
                if (window->Frame) {
                    const auto& frame = *window->Frame;
                    if (frame.Exclusion != EWindowExclusion::Default && frame.Exclusion != EWindowExclusion::NoOthers) {
                        Unsupported(frame.Range, "window frame exclusions");
                    }
                    if (frame.Begin.Offset) { Expression(*frame.Begin.Offset, {}, EUse::Offset); }
                    if (frame.End && frame.End->Offset) { Expression(*frame.End->Offset, {}, EUse::Offset); }
                    nullable = frame.Begin.Kind == EWindowBoundKind::Following || frame.Begin.Kind == EWindowBoundKind::UnboundedFollowing
                        || (frame.End && (frame.End->Kind == EWindowBoundKind::Preceding || frame.End->Kind == EWindowBoundKind::UnboundedPreceding));
                }
                const auto* argument = call->Arguments.empty() ? nullptr : call->Arguments.front().Expression.get();
                TType type = argument ? Expression(*argument, scope) : Ctx.MakeType<TDataExprType>(EDataSlot::Uint64);
                if (native || function == "count") { type = Ctx.MakeType<TDataExprType>(EDataSlot::Uint64); }
                else if (function == "sum") { if (!GetSumResultType(Pos(node.Range), *type, type, Ctx)) { throw TAnnotationError{}; } }
                else if (function == "avg") { if (!GetAvgResultType(Pos(node.Range), *type, type, Ctx)) { throw TAnnotationError{}; } }
                if (!native && function != "count" && nullable) { type = Optional(type); }
                const auto id = Value(type);
                Result.Values[&node] = id;
                Result.Windows[&query].push_back({id, argument, window, function, native});
                scope[id] = type;
                return false;
            });
        };
        for (const auto& projection : select.Columns) { collect(*projection.Expression); }
        for (const auto& sort : select.OrderBy) { collect(*sort.Expression); }
    }

    // A source has its own output schema. ON is typed against the original
    // input schemas before outer-join null extension; enclosing clauses consume
    // the nullable output schema stored for the join, not the child read schema.
    void Write(const TWriteStatement& write) {
        const auto& range = write.Target->Range;
        const auto pos = Pos(range);
        const auto scope = Source(*write.Target);
        const auto& table = *Names.Tables.at(write.Target.get());
        if (table.Kind == ETableKind::External || table.Kind == ETableKind::SysView || !table.SysView.empty()) {
            Unsupported(range, "provider-specific write targets");
        }
        // Generated expressions must be evaluated from the final written row.
        // Until native writes carry that contract, retain the legacy frontend's
        // generated-column validation and recomputation (including indexes).
        if (write.Kind != EWriteKind::Delete && table.HasGeneratedColumns) {
            Unsupported(range, "writes with generated columns");
        }
        THashMap<TString, TColumnId> targetColumns;
        for (const auto& [id, type] : scope) {
            Y_UNUSED(type);
            if (!Names.Columns[id].System) { targetColumns[Names.Columns[id].Name] = id; }
        }
        THashSet<TString> returned;
        for (const auto& name : Names.ReturningColumns.at(&write)) {
            if (!targetColumns.contains(name)) { Error(range, "Column not found: " + name); }
            if (!returned.insert(name).second) { Error(range, "Duplicate RETURNING column: " + name); }
        }
        auto& output = Result.Writes[&write];
        THashSet<TString> written;
        const auto columnValue = [&](TColumnId id, TType inputType = nullptr) {
            auto argument = Ctx.NewArgument(pos, "value");
            auto arguments = Ctx.NewArguments(pos, {argument});
            auto lambda = Ctx.NewLambda(pos, std::move(arguments), std::move(argument));
            UpdateLambdaAllArgumentsTypes(lambda, {inputType ? inputType : Column(id)}, Ctx);
            Annotate(lambda, range);
            return TAnnotatedExpression{std::move(lambda), {id}};
        };
        const auto add = [&](const TString& name, TAnnotatedExpression value) {
            const auto* target = targetColumns.FindPtr(name);
            if (!target) { Error(range, "Unknown write column: " + name); }
            if (!written.insert(name).second) { Error(range, "Duplicate write column: " + name); }
            // The converted value is another lambda in the scalar forest.
            // Lambda arguments must have a single lexical owner for YQL CSEE.
            value.Lambda = Ctx.CopyLambdaWithTypes(*value.Lambda);
            auto body = value.Lambda->TailPtr();
            if (TryConvertTo(body, *scope.at(*target), Ctx, Types) == IGraphTransformer::TStatus::Error) {
                Error(range, "Write column type mismatch: " + name);
            }
            value.Lambda = Ctx.NewLambda(pos, value.Lambda->HeadPtr(), std::move(body));
            Annotate(value.Lambda, range);
            output.emplace_back(name, std::move(value));
        };
        if (write.Input || !write.Rows.empty()) {
            const auto& labels = Names.WriteColumns.at(&write);
            if (write.Input) {
                Query(*write.Input);
                const auto& inputs = Names.QueryOutputs.at(write.Input.get());
                if (!labels.empty() && labels.size() != inputs.size()) {
                    Error(range, "Write column count does not match SELECT output");
                }
                for (size_t i = 0; i < inputs.size(); ++i) {
                    add(labels.empty() ? Names.Columns[inputs[i]].Name : labels[i], columnValue(inputs[i]));
                }
            } else {
                // Preserve SQL VALUES' source types and row layout. Destination
                // coercions belong in the write projection, as for INSERT SELECT.
                TExprNode::TListType rows;
                for (const auto& row : write.Rows) {
                    if (labels.size() != row.size()) { Error(range, "Write column count does not match VALUES row"); }
                    TExprNode::TListType items;
                    for (size_t i = 0; i < row.size(); ++i) {
                        if (!targetColumns.contains(labels[i])) { Error(range, "Unknown write column: " + labels[i]); }
                        Expression(*row[i], {});
                        const auto& value = Result.Expressions.at(row[i].get());
                        if (!value.Inputs.empty()) { Unsupported(row[i]->Range, "relational subqueries in VALUES"); }
                        items.push_back(value.Lambda->TailPtr());
                    }
                    rows.push_back(Ctx.NewList(pos, std::move(items)));
                }
                auto values = Call(pos, "AsList", std::move(rows));
                auto row = Ctx.NewArgument(pos, "row");
                TExprNode::TListType members, columnOrder;
                for (size_t i = 0; i < labels.size(); ++i) {
                    auto name = Ctx.NewAtom(pos, labels[i]);
                    members.push_back(Ctx.NewList(pos, {name,
                        Call(pos, "Nth", {row, Ctx.NewAtom(pos, ToString(i))})}));
                    columnOrder.push_back(std::move(name));
                }
                auto body = Call(pos, "AsStruct", std::move(members));
                auto lambda = Ctx.NewLambda(pos, Ctx.NewArguments(pos, {row}), std::move(body));
                auto list = Call(pos, "AssumeColumnOrder", {
                    Call(pos, "OrderedMap", {values, lambda}), Ctx.NewList(pos, std::move(columnOrder))});
                // VALUES is a closed value expression. Prepare its coercions
                // together, including repeated typed NULLs introduced by AsList.
                auto scalar = Ctx.NewLambda(pos, Ctx.NewArguments(pos, {}), std::move(list));
                Annotate(scalar, range);
                list = scalar->TailPtr();
                const auto* rowType = list->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
                Result.WriteRows[&write] = std::move(list);
                for (const auto& name : labels) {
                    add(name, columnValue(targetColumns.at(name), rowType->FindItemType(name)));
                }
            }
            if (write.Kind == EWriteKind::Insert) {
                for (const auto& column : table.Columns) {
                    if (column.System || written.contains(column.Name) || !column.HasSequenceDefault) { continue; }
                    // The conflict branches cannot yet share sequence allocation.
                    if (write.OnConflict == "revert") { Unsupported(range, "sequenced INSERT OR REVERT"); }
                    Result.WriteSequences[&write].push_back(column.Name);
                    written.insert(column.Name);
                }
            }
            for (const auto& key : table.KeyColumns) {
                if (!written.contains(key)) {
                    for (const auto& column : table.Columns) {
                        if (column.Name == key && column.HasDefault) {
                            Unsupported(range, "omitted default key expressions in writes");
                        }
                    }
                    Error(range, "Missing key column in input: " + key);
                }
            }
            // Match ordinary INSERT defaults: omitted nullable columns are NULL;
            // non-nullable columns must have an explicitly supplied value.
            if (write.Kind == EWriteKind::Insert || write.Kind == EWriteKind::Replace) {
                for (const auto& column : table.Columns) {
                    if (column.System) { continue; }
                    if (written.contains(column.Name)) { continue; }
                    if (column.HasDefault) { Unsupported(range, "omitted default expressions in writes"); }
                    const auto* type = scope.at(targetColumns.at(column.Name));
                    if (type->GetKind() != ETypeAnnotationKind::Optional) {
                        Error(range, "Missing non-nullable write column: " + column.Name);
                    }
                    // INSERT normally leaves omitted nullable values to the
                    // sink, but RETURNING needs those fields in the write row.
                    // REPLACE always explicitly clears omitted columns.
                    if (write.Kind == EWriteKind::Insert && !returned.contains(column.Name)) { continue; }
                    auto nothing = Call(pos, "Nothing", {ExpandType(pos, *type, Ctx)});
                    auto lambda = Ctx.NewLambda(pos, Ctx.NewArguments(pos, {}), std::move(nothing));
                    UpdateLambdaAllArgumentsTypes(lambda, {}, Ctx);
                    Annotate(lambda, range);
                    add(column.Name, {std::move(lambda), {}});
                }
            } else if (write.Kind == EWriteKind::Upsert) {
                for (const auto& column : table.Columns) {
                    if (column.System) { continue; }
                    if (!written.contains(column.Name) && column.HasDefault) {
                        Unsupported(range, "omitted default expressions in UPSERT");
                    }
                }
            }
        } else {
            if (write.Where) { Expression(*write.Where, scope, EUse::Predicate); }
            for (const auto& key : table.KeyColumns) { add(key, columnValue(targetColumns.at(key))); }
            const auto& labels = Names.WriteColumns.at(&write);
            for (size_t i = 0; i < write.Assignments.size(); ++i) {
                if (written.contains(labels[i])) { Error(range, "UPDATE cannot change a primary key: " + labels[i]); }
                const auto& expression = *write.Assignments[i].Expression;
                Expression(expression, scope, EUse::Value);
                add(labels[i], Result.Expressions.at(&expression));
            }
        }
    }

    void NormalizeJoinKeys(TAnnotatedExpression& annotated, const TSourceRange& range,
        const TColumnTypes& left, const TColumnTypes& right) {
        THashMap<const TExprNode*, ui32> sides;
        std::vector<TType> argumentTypes;
        for (size_t i = 0; i < annotated.Inputs.size(); ++i) {
            const auto id = annotated.Inputs[i];
            sides[annotated.Lambda->Head().Child(i)] = left.contains(id) ? 1 : right.contains(id) ? 2 : 4;
            argumentTypes.push_back(annotated.Lambda->Head().Child(i)->GetTypeAnn());
        }
        const auto side = [&](const TNode& expression) {
            ui32 result = 0;
            VisitExpr(expression, [&](const TNode& node) {
                if (const auto* value = sides.FindPtr(node.Get())) { result |= *value; }
                return true;
            });
            return result;
        };
        TNodeOnNodeOwnedMap replacements;
        VisitExpr(annotated.Lambda->TailPtr(), [&](const TNode& node) {
            if (!node->IsCallable("==")) { return true; }
            const auto a = side(node->HeadPtr()), b = side(node->TailPtr());
            if (!((a == 1 && b == 2) || (a == 2 && b == 1))) { return true; }
            const auto aType = node->Head().GetTypeAnn();
            const auto bType = node->Tail().GetTypeAnn();
            if (IsSameAnnotation(RemoveOptionality(*aType), RemoveOptionality(*bType))) { return true; }
            const auto& aDry = RemoveOptionality(*aType);
            const auto& bDry = RemoveOptionality(*bType);
            // Integer shuffle hashes are independent of width. Preserve the
            // original keys and let the physical join widen them, as it does
            // for legacy plans. Other representations (e.g. Decimal scales)
            // still need normalization before shuffling.
            if (aDry.GetKind() == ETypeAnnotationKind::Data && bDry.GetKind() == ETypeAnnotationKind::Data) {
                const auto aSlot = aDry.Cast<TDataExprType>()->GetSlot();
                const auto bSlot = bDry.Cast<TDataExprType>()->GetSlot();
                if (IsDataTypeIntegral(aSlot) && IsDataTypeIntegral(bSlot)
                    && IsDataTypeSigned(aSlot) == IsDataTypeSigned(bSlot)) {
                    return true;
                }
            }
            const auto* common = JoinCommonDryKeyType(node->Pos(), true, aType, bType, Ctx, Types);
            if (!common) { Unsupported(range, "join keys without a common comparison type"); }
            const auto cast = [&](TNode value) {
                return IsSameAnnotation(*value->GetTypeAnn(), *common) ? value
                    : Call(node->Pos(), "StrictCast", {value, ExpandType(node->Pos(), *common, Ctx)});
            };
            // Key values must have the same representation before RBO assigns
            // hash shuffles. Casting only inside the physical join is too late:
            // e.g. different Decimal scales send equal keys to different tasks.
            replacements[node.Get()] = Call(node->Pos(), "==", {cast(node->HeadPtr()), cast(node->TailPtr())});
            return true;
        });
        if (!replacements.empty()) {
            annotated.Lambda = Ctx.ReplaceNodes(std::move(annotated.Lambda), replacements);
            UpdateLambdaAllArgumentsTypes(annotated.Lambda, argumentTypes, Ctx);
            Annotate(annotated.Lambda, range);
        }
    }

    TColumnTypes Source(const TSource& source) {
        if (source.Sampling) { Unsupported(source.Range, "sampling"); }
        TColumnTypes scope;
        if (const auto* join = std::get_if<TJoin>(&source.Value)) {
            auto left = Source(*join->Left);
            auto right = Source(*join->Right);
            scope = left;
            scope.insert(right.begin(), right.end());
            if (join->On) {
                Expression(*join->On, scope, EUse::Predicate);
                NormalizeJoinKeys(Result.Expressions.at(join->On.get()), join->On->Range, left, right);
            }
            if (const auto* keys = Names.JoinUsing.FindPtr(&source)) {
                for (const auto& key : *keys) {
                    auto a = Ctx.NewArgument(Pos(source.Range), "left");
                    auto b = Ctx.NewArgument(Pos(source.Range), "right");
                    TAnnotatedExpression equality;
                    equality.Inputs = {key.Left, key.Right};
                    equality.Lambda = Ctx.NewLambda(Pos(source.Range), Ctx.NewArguments(Pos(source.Range), {a, b}),
                        Call(Pos(source.Range), "==", {a, b}));
                    UpdateLambdaAllArgumentsTypes(equality.Lambda, {left.at(key.Left), right.at(key.Right)}, Ctx);
                    Annotate(equality.Lambda, source.Range);
                    NormalizeJoinKeys(equality, source.Range, left, right);
                    Result.JoinConditions[&source].push_back(std::move(equality));
                }
            }
            const auto nullable = [&](TColumnTypes& columns) {
                for (auto& [id, type] : columns) { Y_UNUSED(id); type = Optional(type); }
            };
            switch (join->Kind) {
                case EJoinKind::Left: nullable(right); break;
                case EJoinKind::Right: nullable(left); break;
                case EJoinKind::Full:
                case EJoinKind::Exclusion: nullable(left); nullable(right); break;
                case EJoinKind::LeftSemi:
                case EJoinKind::LeftOnly: right.clear(); break;
                case EJoinKind::RightSemi:
                case EJoinKind::RightOnly: left.clear(); break;
                case EJoinKind::Inner:
                case EJoinKind::Cross: break;
            }
            scope = std::move(left);
            scope.insert(right.begin(), right.end());
            if (const auto* keys = Names.JoinUsing.FindPtr(&source)) {
                for (const auto& key : *keys) {
                    TAnnotatedExpression merged;
                    const bool full = join->Kind == EJoinKind::Full || join->Kind == EJoinKind::Exclusion;
                    const bool fromRight = join->Kind == EJoinKind::Right || join->Kind == EJoinKind::RightSemi
                        || join->Kind == EJoinKind::RightOnly;
                    merged.Inputs = full ? TVector<TColumnId>{key.Left, key.Right}
                        : TVector<TColumnId>{fromRight ? key.Right : key.Left};
                    TExprNode::TListType arguments;
                    TVector<TType> types;
                    for (const auto id : merged.Inputs) {
                        arguments.push_back(Ctx.NewArgument(Pos(source.Range), "key"));
                        types.push_back(scope.at(id));
                    }
                    auto body = full ? Call(Pos(source.Range), "Coalesce", arguments) : arguments.front();
                    merged.Lambda = Ctx.NewLambda(Pos(source.Range), Ctx.NewArguments(Pos(source.Range), std::move(arguments)), std::move(body));
                    UpdateLambdaAllArgumentsTypes(merged.Lambda, types, Ctx);
                    Annotate(merged.Lambda, source.Range);
                    scope[key.Output] = merged.GetType();
                    Result.JoinColumns[key.Output] = std::move(merged);
                }
            }
        } else if (const auto* expression = std::get_if<TExpressionSource>(&source.Value)) {
            const auto* type = Expression(*expression->Expression, {}, EUse::Value);
            if (type->GetKind() != ETypeAnnotationKind::List) {
                // Computed inputs can retain optional/empty-list wrappers.
                // Leave their ToList conversion to the legacy frontend.
                Unsupported(source.Range, "AS_TABLE sources without a list type");
            }
            if (type->Cast<TListExprType>()->GetItemType()->GetKind() != ETypeAnnotationKind::Struct) {
                Error(source.Range, "AS_TABLE expects a list of structs");
            }
            const auto* row = type->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
            for (const auto* field : row->GetItems()) {
                // FIXME: support untyped NULL fields in native AS_TABLE sources.
                // Typed nullable fields already have a concrete item type.
                if (field->GetItemType()->GetKind() == ETypeAnnotationKind::Null) {
                    Unsupported(source.Range, "AS_TABLE fields with Null type");
                }
            }
            for (const auto id : SourceColumns[&source]) {
                const auto& column = Names.Columns[id];
                auto field = column.Input ? Column(*column.Input) : row->FindItemType(column.Name);
                if (!field) { Error(source.Range, "AS_TABLE field is missing: " + column.Name); }
                scope[id] = field;
                Result.Columns[id] = field;
            }
        } else {
            if (const auto* derived = std::get_if<TDerivedTable>(&source.Value)) { Query(*derived->Query); }
            if (const auto* query = Names.NamedSources.FindPtr(&source)) { Query(**query); }
            if (const auto* columns = SourceColumns.FindPtr(&source)) {
                for (const auto id : *columns) { scope[id] = Column(id); }
            }
        }
        for (const auto& [id, type] : scope) { Result.Columns[id] = type; }
        Result.Sources[&source] = scope;
        return scope;
    }

    // Visit CTE/derived producers before their consumers so every referenced
    // output has an established type. Cache by query identity for shared uses.
    // Grouping/windows require scope rules that this scalar subset does not supply.
    void Query(const TQuery& query, const TColumnTypes& outer = {}) {
        if (Result.QueryOutputs.contains(&query)) { return; }
        const auto* previous = CurrentQuery;
        auto previousOuter = std::move(Outer);
        CurrentQuery = &query;
        Outer = outer;
        Y_DEFER { CurrentQuery = previous; Outer = std::move(previousOuter); };
        for (const auto& cte : query.With) { Query(*cte.Query); }
        const auto* select = std::get_if<TSelect>(&query.Body);
        if (!select) {
            const auto& set = std::get<TSetOperation>(query.Body);
            Query(*set.Left, outer); Query(*set.Right, outer);
            const auto& [leftIds, rightIds] = Names.SetInputs.at(&query);
            TVector<TType> left, right;
            for (const auto id : leftIds) { left.push_back(Column(id)); }
            for (const auto id : rightIds) { right.push_back(Column(id)); }
            TVector<TType> outputs;
            // Preserve positional indexing; matching columns need no conversion
            // lambdas because RBO already forwards inputs of the target type.
            auto& conversions = Result.SetConversions[&query];
            conversions.resize(left.size());
            for (size_t i = 0; i < left.size(); ++i) {
                if (IsSameAnnotation(*left[i], *right[i])) {
                    outputs.push_back(left[i]);
                    Result.Columns[Names.QueryOutputs.at(&query)[i]] = left[i];
                    continue;
                }
                // AsList's existing coercion rule computes the common column
                // type; branch maps will apply these same target types in RBO.
                auto a = Ctx.NewArgument(Pos(query.Range), "left"); a->SetTypeAnn(left[i]);
                auto b = Ctx.NewArgument(Pos(query.Range), "right"); b->SetTypeAnn(right[i]);
                auto lambda = Ctx.NewLambda(Pos(query.Range), Ctx.NewArguments(Pos(query.Range), {a, b}), Call(Pos(query.Range), "AsList", {a, b}));
                UpdateLambdaAllArgumentsTypes(lambda, {left[i], right[i]}, Ctx);
                Annotate(lambda, query.Range);
                outputs.push_back(lambda->Tail().GetTypeAnn()->Cast<TListExprType>()->GetItemType());
                Result.Columns[Names.QueryOutputs.at(&query)[i]] = outputs.back();
                const auto conversion = [&](size_t branch) {
                    TAnnotatedExpression expression;
                    expression.Inputs = {leftIds[i], rightIds[i]};
                    auto copy = Ctx.CopyLambdaWithTypes(*lambda);
                    expression.Lambda = Ctx.NewLambda(Pos(query.Range), copy->HeadPtr(), copy->Tail().ChildPtr(branch));
                    Annotate(expression.Lambda, query.Range);
                    return expression;
                };
                conversions[i] = {conversion(0), conversion(1)};
            }
            TColumnTypes orderScope;
            for (const auto id : Names.QueryOutputs.at(&query)) { orderScope[id] = Result.Columns[id]; }
            for (const auto& sort : query.OrderBy) { Expression(*sort.Expression, orderScope, EUse::SortKey); }
            if (query.Limit) { Expression(*query.Limit, {}, EUse::Limit); }
            if (query.Offset) { Expression(*query.Offset, {}, EUse::Offset); }
            Result.QueryOutputs[&query] = std::move(outputs);
            return;
        }
        auto scope = select->From ? Source(*select->From) : TColumnTypes{};
        scope.insert(outer.begin(), outer.end());
        if (select->Where) { Expression(*select->Where, scope, EUse::Predicate); }
        Grouping(query, *select, scope);
        Windows(query, *select, scope);
        const auto& outputIds = Names.QueryOutputs.at(&query);
        TVector<TType> outputs;
        for (const auto& projection : select->Columns) {
            const auto& expression = *projection.Expression;
            const auto type = Expression(expression, scope);
            if (Names.Stars.contains(&expression)) {
                for (const auto item : type->Cast<TTupleExprType>()->GetItems()) { outputs.push_back(item); }
            } else {
                outputs.push_back(type);
            }
        }
        Y_ENSURE(outputIds.size() == outputs.size());
        // Publish projection types before ORDER BY, retaining input types for
        // hidden sort expressions. Name resolution has already decided which
        // IDs each reference denotes, including output-alias precedence.
        for (size_t i = 0; i < outputs.size(); ++i) {
            Result.Columns[outputIds[i]] = outputs[i];
            scope[outputIds[i]] = outputs[i];
        }
        if (select->Having) { Expression(*select->Having, scope, EUse::Predicate); }
        for (const auto& sort : select->OrderBy) { Expression(*sort.Expression, scope, EUse::SortKey); }
        if (query.Limit) { Expression(*query.Limit, {}, EUse::Limit); }
        if (query.Offset) { Expression(*query.Offset, {}, EUse::Offset); }
        Result.QueryOutputs[&query] = std::move(outputs);
    }

    TAnnotationProfile Profile;
    TExpressionBindings GroupBindings;
    THashMap<const TExpression*, TNode> ScalarDefinitions;
    THashMap<TString, TType> Parameters;
    // Parameter identity must be shared across independently annotated scalars;
    // DQ collects stage parameters by node identity.
    THashMap<TString, TNode> ParameterNodes;
    THashMap<const TExpression*, TNode> GroupExpressions;
    THashMap<TString, TType> StoredTypes;
    const TScriptAST& Script;
    const TResolvedNames& Names;
    TExprContext& Ctx;
    TTypeAnnotationContext& Types;
    TAstTypeAnnotationSettings Settings;
    TAnnotatedAst Result;
    const TQuery* CurrentQuery = nullptr;
    TColumnTypes Outer;
    THashMap<const TSource*, TVector<TColumnId>> SourceColumns;
};

} // namespace

std::unique_ptr<TAnnotatedAst> AnnotateAst(const TScriptAST& script, const TResolvedNames& names,
    TExprContext& ctx, TTypeAnnotationContext& types, const TAstTypeAnnotationSettings& settings)
{
    try {
        return TAnnotator(script, names, ctx, types, settings).Run();
    } catch (const TAnnotationError&) {
        return {};
    }
}

} // namespace NKikimr::NKqp::NNewYql
