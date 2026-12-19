#pragma once

#include <yql/essentials/ast/yql_expr.h>

namespace NYql {

// SQL emits (context, expression, storage). Type annotation appends dependencies
// and, for STORED column builds, the compiled row program.
class TGeneratedColumnConstraint {
public:
    explicit TGeneratedColumnConstraint(const TExprNode& value)
        : Value(value)
    {}

    bool HasParsedExpression() const {
        return Value.IsList() && Value.ChildrenSize() >= ParsedSize && Value.ChildrenSize() <= ProgramIndex + 1
            && Value.Child(0)->IsAtom() && Value.Child(1)->IsAtom() && Value.Child(2)->IsAtom();
    }

    TStringBuf Expression() const {
        return Value.Child(1)->Content();
    }

    bool IsStored() const {
        return Value.Child(2)->Content() == "stored";
    }

    bool HasDependencies() const {
        if (!HasParsedExpression() || Value.ChildrenSize() <= DependenciesIndex || !Value.Child(DependenciesIndex)->IsList()) {
            return false;
        }
        for (const auto& dependency : Value.Child(DependenciesIndex)->Children()) {
            if (!dependency->IsAtom()) {
                return false;
            }
        }
        return true;
    }

    TExprNode::TChildrenType Dependencies() const {
        YQL_ENSURE(HasDependencies());
        return Value.Child(DependenciesIndex)->Children();
    }

    bool HasProgram() const {
        return HasDependencies() && Value.ChildrenSize() == ProgramIndex + 1
            && Value.Child(ProgramIndex)->IsAtom() && !Value.Child(ProgramIndex)->Content().empty();
    }

    TStringBuf Program() const {
        YQL_ENSURE(HasProgram());
        return Value.Child(ProgramIndex)->Content();
    }

    TExprNode::TPtr WithDependenciesAndProgram(TPositionHandle pos, const TVector<TString>& names, TStringBuf program,
        TExprContext& ctx) const
    {
        auto value = WithDependencies(pos, names, ctx);
        auto children = value->ChildrenList();
        children.push_back(ctx.NewAtom(pos, program));
        return ctx.NewList(pos, std::move(children));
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
    static constexpr size_t DependenciesIndex = ParsedSize;
    static constexpr size_t ProgramIndex = DependenciesIndex + 1;
    const TExprNode& Value;
};

} // namespace NYql
