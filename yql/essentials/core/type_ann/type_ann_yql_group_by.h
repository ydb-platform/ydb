#pragma once

#include "type_ann_sql.h"

#include <util/generic/hash_set.h>
#include <util/generic/map.h>

namespace NYql::NTypeAnnImpl {

struct TSqlGroupingKey {
    TExprNode::TPtr Expression;
    const TExprNode* Alias;
    ui32 Index = 0;
};

// Plain keys form one set. For ROLLUP/CUBE, each list is one component to expand.
using TSqlGroupingKeys = TVector<TVector<TSqlGroupingKey>>;

bool HasGroupByAlias(const TExprNode& group);
bool HasAnyGroupByAlias(const TExprNode& groups);

bool ReadSqlGroupingKeys(const TExprNode& group, TSqlGroupingKeys& keys, TExprContext& ctx);

TMaybe<IGraphTransformer::TStatus> CollectYqlGroupAliases(
    const TExprNode::TPtr& input, THashSet<TStringBuf>& aliases, TExprContext& ctx);

struct TGroupedColumns {
    TMap<std::pair<TString, TString>, TExprNode::TPtr> Columns; // (name, source) in projection order
    bool HasGroupingSets = false;
};

TMaybe<TGroupedColumns> CollectYqlGroupedColumns(const TExprNode& groups, const TInputs& inputs, TExprContext& ctx);

bool ValidateWhereGroupAliases(const TExprNode::TPtr& where, const THashSet<TStringBuf>& groupAliases,
                              const TInputs& inputs, const THashSet<TString>& sourceAliases, TExprContext& ctx);

TExprNode::TPtr ResolveYqlGroupAliases(const TExprNode& options, const THashSet<TStringBuf>& aliases, TStringBuf sourceAlias, const THashSet<TString>& sourceAliases, TExprContext& ctx);

bool AnnotateYqlGroupAliasRefs(TExprNode::TPtr& settings, const TExprNode& groupSets,
                               const THashMap<TString, ui32>& aliasIndices, TArrayRef<const TExprNode*> keyRoots, TExprContext& ctx);

TExprNode::TPtr BindYqlGroupAliasRef(const TExprNode& node, const TExprNode::TPtr& row, TExprContext& ctx);

IGraphTransformer::TStatus YqlGroupAliasRefWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

} // namespace NYql::NTypeAnnImpl
