#pragma once

#include <yql/essentials/ast/yql_expr.h>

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

} // namespace NYql
