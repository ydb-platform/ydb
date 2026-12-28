#pragma once

#include "type_ann_impl.h"

namespace NYql::NTypeAnnImpl {

////////////////////////////////////////////////////////////////////////////////

struct TInput {
    enum EInputPriority {
        External,
        Current,
        Projection
    };

    TString Alias;
    const TStructExprType* Type = nullptr;
    TMaybe<TColumnOrder> Order;
    EInputPriority Priority = External;
    TSet<TString> UsedExternalColumns;
    bool CaseSensitive = false;
    bool AllowSystemColumns = false;

    TMaybe<ui32> FindColumn(TStringBuf name, bool* isVirtual = nullptr) const;
};

using TInputs = TVector<TInput>;

struct TUsingColumn {
    TString Name;
    const TTypeAnnotationNode* Type = nullptr;
    size_t Order = Max<size_t>();
    THashSet<TString> InputColumns = {};
    TString PhysicalName;
    // Repeated keys retain input identity; FULL JOIN creates a distinct coalesce for each key.
    TString ValueIdentity;
    // Aliases supplying the key in coalesce order for correlated predicates.
    TVector<TString> ValueAliases;

    bool Contains(TStringBuf alias, TStringBuf physicalName) const;
};

using TUsingColumns = THashMap<TString, TUsingColumn>;
using TJoinInputRange = std::pair<ui32, ui32>;
using TJoinUsingScopes = THashMap<TJoinInputRange, TUsingColumns>;

const TUsingColumn* FindUsingColumn(const TUsingColumns& columns, TStringBuf name, TStringBuf alias, TStringBuf physicalName);

TStringBuf ResolveUnqualifiedColumnSource(const TExprNode& reference, const TInputs& inputs);

bool MatchesCurrentInputColumn(const TExprNode& reference, const TInputs& inputs);

bool ScanSqlLambdaColumns(
    const TExprNode::TPtr& lambda, TInputs& inputs, const THashSet<TString>& aliases,
    TNodeSet& sublinks, bool& isUniversal, bool& rebuildSublinks, TExtContext& ctx);

IGraphTransformer::TStatus RebuildSubLinks(
    const TExprNode::TPtr& root, TExprNode::TPtr& newRoot, const TNodeSet& sublinks,
    const TInputs& inputs, const TExprNode::TPtr& rowType, TExtContext& ctx, const TUsingColumns& usingColumns = {},
    const TJoinUsingScopes& joinUsingScopes = {});

TExprNode::TPtr BuildSqlColumnRefMember(
    const TExprNode::TPtr& node, const TExprNode::TPtr& argument,
    const TInputs& inputs, const THashSet<TString>& aliases, TExprContext& ctx);

////////////////////////////////////////////////////////////////////////////////

bool IsPlainMemberOverArg(const TExprNode& expr, TStringBuf& memberName);

////////////////////////////////////////////////////////////////////////////////

// Reserve the first free columnN starting at the item's position in the SELECT list.
TString AllocateSqlColumnName(size_t position, THashSet<TString>& usedNames);

TString MakeAliasedColumn(TStringBuf alias, TStringBuf column);

const TItemExprType* AddAlias(const TString& alias, const TItemExprType* item, TExprContext& ctx);

TStringBuf RemoveAlias(TStringBuf column);

TStringBuf RemoveAlias(TStringBuf column, TString& alias);

const TItemExprType* RemoveAlias(const TItemExprType* item, TExprContext& ctx);

////////////////////////////////////////////////////////////////////////////////

TMap<TString, ui32> ExtractExternalColumns(const TExprNode& select);

////////////////////////////////////////////////////////////////////////////////

IGraphTransformer::TStatus AddSqlSelectWarning(
    const TExprNode::TPtr& input,
    TExprNode::TPtr& output,
    TExprContext& ctx,
    TStringBuf name);

////////////////////////////////////////////////////////////////////////////////

IGraphTransformer::TStatus SqlSelfWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlIterateWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlStarWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);
IGraphTransformer::TStatus SqlRegexStarWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlQualifiedStarWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlColumnRefWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlResultItemWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlReplaceUnknownWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlWhereWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlSortWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlSetItemWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx);

IGraphTransformer::TStatus SqlValuesListWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx);

IGraphTransformer::TStatus SqlSelectWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx);

IGraphTransformer::TStatus SqlSubLinkWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlGroupRefWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlGroupingWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlGroupingSetWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus SqlWindowWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

} // namespace NYql::NTypeAnnImpl
