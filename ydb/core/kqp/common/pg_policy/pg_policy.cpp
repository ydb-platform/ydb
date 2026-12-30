#include "pg_policy.h"

#include <yql/essentials/core/issue/yql_issue.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/parser/pg_catalog/catalog.h>

#include <util/generic/hash_set.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>

namespace NKikimr::NKqp {
namespace {

class TPgTypeVisitor: public NYql::TDefaultTypeAnnotationVisitor {
public:
    bool ContainsPg(const NYql::TTypeAnnotationNode& type) {
        type.Accept(*this);
        return HasPg;
    }

private:
    void Visit(const NYql::TPgExprType&) final {
        HasPg = true;
    }

#define VISIT_COMPOSITE_TYPE(Type) \
    void Visit(const NYql::T##Type##ExprType& type) final { \
        if (!HasPg && Visited.insert(&type).second) { \
            TDefaultTypeAnnotationVisitor::Visit(type); \
        } \
    }

    VISIT_COMPOSITE_TYPE(Multi)
    VISIT_COMPOSITE_TYPE(Tuple)
    VISIT_COMPOSITE_TYPE(Struct)
    VISIT_COMPOSITE_TYPE(Item)
    VISIT_COMPOSITE_TYPE(List)
    VISIT_COMPOSITE_TYPE(Stream)
    VISIT_COMPOSITE_TYPE(Flow)
    VISIT_COMPOSITE_TYPE(Optional)
    VISIT_COMPOSITE_TYPE(Callable)
    VISIT_COMPOSITE_TYPE(Type)
    VISIT_COMPOSITE_TYPE(Dict)
    VISIT_COMPOSITE_TYPE(Tagged)
    VISIT_COMPOSITE_TYPE(Variant)
    VISIT_COMPOSITE_TYPE(Block)
    VISIT_COMPOSITE_TYPE(Scalar)
    VISIT_COMPOSITE_TYPE(Linear)
    VISIT_COMPOSITE_TYPE(DynamicLinear)

#undef VISIT_COMPOSITE_TYPE

    THashSet<const NYql::TTypeAnnotationNode*> Visited;
    bool HasPg = false;
};

bool IsPgValue(const NYql::TTypeAnnotationNode& type) {
    const auto* item = &type;
    while (item->GetKind() == NYql::ETypeAnnotationKind::Optional) {
        item = item->Cast<NYql::TOptionalExprType>()->GetItemType();
    }
    return item->GetKind() == NYql::ETypeAnnotationKind::Pg;
}

bool IsExpandedType(const NYql::TExprNode& node, const NYql::TExprContext& ctx) {
    const auto* type = node.GetTypeAnn().Get();
    if (!type || type->GetKind() != NYql::ETypeAnnotationKind::Type) {
        return false;
    }
    const auto it = ctx.TypeAsNodeCache.find(type->Cast<NYql::TTypeExprType>()->GetType());
    return it != ctx.TypeAsNodeCache.end() && it->second.Get() == &node;
}

void AddPgCompatibilityIssue(const NYql::TExprNode& node, NYql::TExprContext& ctx, NYql::EYqlIssueCode code) {
    ctx.AddError(NYql::YqlIssue(ctx.GetPosition(node.Pos()), code, "PostgreSQL compatibility is disabled"));
}

class TKqpTypeAnnCallableTransformer: public NYql::IGraphTransformer {
public:
    explicit TKqpTypeAnnCallableTransformer(NYql::TTypeAnnotationContext& types)
        : Inner_(NYql::CreateExtCallableTypeAnnotationTransformer(types))
    {
    }

    TStatus Transform(NYql::TExprNode::TPtr input, NYql::TExprNode::TPtr& output, NYql::TExprContext& ctx) final {
        const auto name = input->Content();
        const bool pgType = input->IsCallable("PgType");
        // YQL rewrites can emit FromPg as an identity on native values.
        const bool convertsPg = input->IsCallable("FromPg") && input->ChildrenSize() == 1 && input->Head().GetTypeAnn() &&
                                input->Head().GetTypeAnn()->GetKind() == NYql::ETypeAnnotationKind::Pg;
        if (input->IsCallable() && (convertsPg || (!pgType && IsPgCallable(name)))) {
            output = input;
            AddPgCompatibilityIssue(*input, ctx, NYql::TIssuesIds::KIKIMR_BAD_REQUEST);
            return TStatus::Error;
        }

        auto status = Inner_->Transform(input, output, ctx);
        // PgType only resolves type metadata. ExpandType can emit it for unused input columns.
        if (pgType && (status != TStatus::Ok || !IsExpandedType(*input, ctx))) {
            AddPgCompatibilityIssue(*input, ctx, NYql::TIssuesIds::KIKIMR_BAD_REQUEST);
            return TStatus::Error;
        }
        if (status == TStatus::Ok && output && output->GetTypeAnn()) {
            const auto& type = *output->GetTypeAnn();
            // An initial read contains the full row. Composite value types
            // are checked after unused fields have been pruned.
            if (IsPgValue(type) || (name == "ParseType" && TPgTypeVisitor().ContainsPg(type))) {
                AddPgCompatibilityIssue(*output, ctx, NYql::TIssuesIds::KIKIMR_UNSUPPORTED);
                return TStatus::Error;
            }
        }
        return status;
    }

    NThreading::TFuture<void> GetAsyncFuture(const NYql::TExprNode& input) final {
        return Inner_->GetAsyncFuture(input);
    }

    TStatus ApplyAsyncChanges(NYql::TExprNode::TPtr input, NYql::TExprNode::TPtr& output, NYql::TExprContext& ctx) final {
        return Inner_->ApplyAsyncChanges(input, output, ctx);
    }

    void Rewind() final {
        Inner_->Rewind();
    }

    TStatistics GetStatistics() const final {
        return Inner_->GetStatistics();
    }

private:
    TAutoPtr<NYql::IGraphTransformer> Inner_;
};

} // namespace

bool IsPgCallable(TStringBuf name) {
    return name.StartsWith("Pg") || name.StartsWith("BlockPg") || name == "ToPg" ||
        name == "BlockToPg" || name == "BlockFromPg" || name == "RangeToPg";
}

bool ValidateOptimizedKqpPgTypes(const NYql::TExprNode::TPtr& root, NYql::TExprContext& ctx) {
    TPgTypeVisitor visitor;
    if (const auto node = NYql::FindNode(root, [&](const NYql::TExprNode::TPtr& node) {
            return node->GetTypeAnn() && visitor.ContainsPg(*node->GetTypeAnn());
        }))
    {
        AddPgCompatibilityIssue(*node, ctx, NYql::TIssuesIds::KIKIMR_UNSUPPORTED);
        return false;
    }
    return true;
}

namespace {

bool ProcUsesInternal(const NYql::NPg::TProcDesc& proc, ui32 internalId) {
    if (proc.ResultType == internalId || proc.VariadicType == internalId || proc.VariadicArgType == internalId) {
        return true;
    }
    for (const auto argType : proc.ArgTypes) {
        if (argType == internalId) {
            return true;
        }
    }
    for (const auto argType : proc.OutputArgTypes) {
        if (argType == internalId) {
            return true;
        }
    }
    return false;
}

const THashSet<TString>& InternalPgProcNames() {
    static const THashSet<TString> names = [] {
        THashSet<TString> result;
        const ui32 internalId = NYql::NPg::LookupType("internal").TypeId;
        NYql::NPg::EnumProc([&](ui32, const NYql::NPg::TProcDesc& proc) {
            if (ProcUsesInternal(proc, internalId)) {
                result.insert(to_lower(proc.Name));
            }
        });
        return result;
    }();
    return names;
}

bool IsPgCallNode(const NYql::TExprNode& node) {
    return node.IsCallable({"PgCall", "PgRangeCall", "PgResolvedCall", "PgResolvedCallCtx", "BlockPgResolvedCall"});
}

TMaybe<TStringBuf> GetPgCallName(const NYql::TExprNode& node) {
    if (!node.ChildrenSize()) {
        return {};
    }
    const auto& head = node.Head();
    if (head.IsAtom()) {
        return head.Content();
    }
    return {};
}

bool IsInternalPgTypeNode(const NYql::TExprNode& node) {
    if (node.IsCallable("PgType") && node.ChildrenSize() && node.Head().IsAtom()) {
        return AsciiEqualsIgnoreCase(node.Head().Content(), "internal");
    }
    if (node.IsAtom()) {
        return AsciiEqualsIgnoreCase(node.Content(), "internal");
    }
    return false;
}

bool IsInternalPgTypeName(TStringBuf name) {
    const TString typeName(name);
    return NYql::NPg::HasType(typeName)
        && NYql::NPg::LookupType(typeName).TypeId == NYql::NPg::LookupType("internal").TypeId;
}

bool PgCastUsesInternal(const NYql::TExprNode& node) {
    for (const auto& child : node.Children()) {
        if (IsInternalPgTypeNode(*child)) {
            return true;
        }
    }
    return false;
}

void AddUserPgInternalIssue(const NYql::TExprNode& node, NYql::TExprContext& ctx, const TString& message) {
    ctx.AddError(NYql::YqlIssue(ctx.GetPosition(node.Pos()), NYql::TIssuesIds::KIKIMR_BAD_REQUEST, message));
}

} // namespace

bool ValidateUserPgInternalCalls(const NYql::TExprNode::TPtr& root, NYql::TExprContext& ctx) {
    if (const auto node = NYql::FindNode(root, [&](const NYql::TExprNode::TPtr& current) {
            if (current->IsCallable("PgInternal0")) {
                AddUserPgInternalIssue(*current, ctx, "PostgreSQL internal state cannot be constructed directly");
                return true;
            }
            if (current->IsCallable("PgCast") && PgCastUsesInternal(*current)) {
                AddUserPgInternalIssue(*current, ctx, "PostgreSQL type internal cannot be used in a cast");
                return true;
            }
            if (current->IsCallable("PgConst") && current->ChildrenSize() >= 2 && IsInternalPgTypeNode(*current->Child(1))) {
                AddUserPgInternalIssue(*current, ctx, "PostgreSQL internal state cannot be constructed directly");
                return true;
            }
            if (!IsPgCallNode(*current)) {
                return false;
            }

            const auto name = GetPgCallName(*current);
            if (!name) {
                AddUserPgInternalIssue(*current, ctx, "PostgreSQL function name must be a constant");
                return true;
            }
            if (InternalPgProcNames().contains(to_lower(TString(*name)))) {
                AddUserPgInternalIssue(*current, ctx,
                    TStringBuilder() << "PostgreSQL function " << *name << " cannot be called directly");
                return true;
            }
            if (IsInternalPgTypeName(*name)) {
                AddUserPgInternalIssue(*current, ctx, "PostgreSQL type internal cannot be used in a cast");
                return true;
            }
            return false;
        }))
    {
        Y_UNUSED(node);
        return false;
    }
    return true;
}

NYql::TTypeAnnCallableFactory CreateKqpTypeAnnCallableFactory(NYql::TTypeAnnotationContext& types, bool disablePgCompatibility) {
    if (!disablePgCompatibility) {
        return {};
    }
    return [&types]() -> TAutoPtr<NYql::IGraphTransformer> {
        return new TKqpTypeAnnCallableTransformer(types);
    };
}

bool InstantAnnotateKqpTypes(NYql::TExprNode::TPtr& root, NYql::TExprContext& ctx, NYql::TTypeAnnotationContext& types, bool disablePgCompatibility) {
    if (!disablePgCompatibility) {
        return NYql::InstantAnnotateTypes(root, ctx, false, types);
    }
    auto transformer = NYql::TTransformationPipeline(&types, CreateKqpTypeAnnCallableFactory(types, disablePgCompatibility))
        .AddPreTypeAnnotation()
        .Add(NYql::CreateFunctorTransformer([](const NYql::TExprNode::TPtr& input, NYql::TExprNode::TPtr& output, NYql::TExprContext& ctx) {
            output = input;
            ctx.Step.Done(NYql::TExprStep::ExprEval);
            return NYql::IGraphTransformer::TStatus::Ok;
        }), "EvaluateExpression", NYql::TIssuesIds::CORE_PRE_TYPE_ANN)
        .AddIOAnnotation()
        .AddTypeAnnotationTransformer()
        .Build();
    return NYql::InstantTransform(*transformer, root, ctx) == NYql::IGraphTransformer::TStatus::Ok;
}

} // namespace NKikimr::NKqp
