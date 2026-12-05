#pragma once

#include <ydb/core/kqp/host/kqp_translate.h>

#include <yql/essentials/ast/yql_expr.h>

#include <util/generic/array_ref.h>
#include <util/generic/hash_set.h>
#include <util/generic/maybe.h>
#include <util/generic/vector.h>

namespace NYql {

// SQL emits (context, expression, storage). Type annotation appends dependencies.
class TGeneratedColumnConstraint {
public:
    explicit TGeneratedColumnConstraint(const TExprNode& value)
        : Value(value)
    {}

    bool HasParsedExpression() const {
        return Value.ChildrenSize() >= ParsedSize;
    }

    TStringBuf Expression() const {
        return Value.Child(1)->Content();
    }

    bool IsStored() const {
        return Value.Child(2)->Content() == "stored";
    }

    bool HasDependencies() const {
        return Value.ChildrenSize() == ParsedSize + 1;
    }

    TExprNode::TChildrenType Dependencies() const {
        YQL_ENSURE(HasDependencies());
        return Value.Child(ParsedSize)->Children();
    }

    TExprNode::TPtr WithDependencies(TPositionHandle pos, const TVector<TString>& names, TExprContext& ctx) const {
        TExprNode::TListType dependencies;
        for (const auto& name : names) {
            dependencies.push_back(ctx.NewAtom(pos, name));
        }

        auto children = Value.ChildrenList();
        children.resize(ParsedSize);
        children.push_back(ctx.NewList(pos, std::move(dependencies)));
        return ctx.NewList(pos, std::move(children));
    }

private:
    static constexpr size_t ParsedSize = 3;
    const TExprNode& Value;
};

// Wraps a raw GENERATED expression body in the SELECT envelope.
TString AssembleGeneratedQuery(const TString& exprBody);

// Wraps raw GENERATED expression bodies in one SELECT, using a tuple for batches.
TString AssembleGeneratedQuery(TConstArrayRef<TString> exprBodies);

// Wraps a raw DEFAULT expression body in a FROM-less SELECT envelope.
TString AssembleDefaultQuery(const TString& exprBody);

// Wraps raw DEFAULT expression bodies in one FROM-less SELECT, using a tuple for batches.
TString AssembleDefaultQuery(TConstArrayRef<TString> exprBodies);

// Checks whether a closed DEFAULT expression can be evaluated as a schema literal.
bool CanEvaluateDefaultAtCompileTime(const TExprNode& expression);

// Identifies callables that require table, file or session context.
bool IsNonRowColumnNode(const TExprNode& node);

// Collects named reads from a scalar column expression's row argument.
void CollectColumnRefs(const TExprNode& body, const TExprNode* rowArg, THashSet<TString>& refs);

// Compiles the stored SQL text of a GENERATED column into a normalized
// `(lambda '(row) <expr>)` whose single argument is the table row.
TExprNode::TPtr CompileGeneratedExpr(const TString& sqlText, const TString& columnName, TExprContext& ctx,
    NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver);

// Compiles an assembled GENERATED query into one row lambda per column, in columnNames order.
TMaybe<TVector<TExprNode::TPtr>> CompileGeneratedExprs(const TString& sqlText, TConstArrayRef<TString> columnNames, TExprContext& ctx,
    NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver);

bool CheckDefaultExpressionPragmas(TStringBuf prefix, const NSQLTranslation::TTranslationSettings& settings,
    TPositionHandle pos, TExprContext& ctx);

// Compiles the stored SQL text of a DEFAULT column into `(lambda '(row) <expr>)`.
// The lambda argument is an unused empty struct: a DEFAULT expression cannot reference columns.
TExprNode::TPtr CompileDefaultExpr(const TString& sqlText, const TString& columnName, TExprContext& ctx,
    NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver);

// Compiles an assembled DEFAULT query into one empty-row lambda per column, in columnNames order.
TMaybe<TVector<TExprNode::TPtr>> CompileDefaultExprs(const TString& sqlText, TConstArrayRef<TString> columnNames, TExprContext& ctx,
    NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver);

}   // namespace NYql
