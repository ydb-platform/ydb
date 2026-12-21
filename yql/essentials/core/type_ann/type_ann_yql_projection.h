#pragma once

#include "type_ann_sql.h"

namespace NYql::NTypeAnnImpl {

bool IsYqlSyntheticResultItem(const TExprNode& item);

// A result slot owns its SQL name and the ordered physical reads for its value.
struct TStarProjectionColumn {
    TString LogicalName;
    TVector<TString> Coalesce;
    const TUsingColumn* UsingGroup = nullptr;
};

struct TStarProjection {
    TMaybe<TString> SourceAlias; // Absent for a bare star.
    TVector<TStarProjectionColumn> Expansion;
};

struct TInputColumn {
    TString SourceAlias;
    TInput::EInputPriority Priority;
    TString LogicalName;
    const TTypeAnnotationNode* Type;
    const TUsingColumn* UsingGroup;
    TExprNode::TPtr GroupExpression = {};
};

struct TProjectionInputs {
    THashMap<TString, TInputColumn> Columns;
    THashSet<TStringBuf> CurrentAliases;
    THashSet<TStringBuf> ExternalAliases;
    THashMap<TStringBuf, const TUsingColumn*> MergedKeys;
    THashMap<const TUsingColumn*, TVector<TString>> KeyMembers; // Members in FROM order.
    bool IsJoin = false;
};

// Reserve star outputs and explicit labels before assigning names by SELECT-list position.
TExprNode::TPtr AssignYqlSyntheticNames(const TExprNode& result, THashSet<TString> starNames, TExprContext& ctx);

// Nothing means a projection error was reported. A null pointer means no rewrite.
TMaybe<TExprNode::TPtr> RewriteYqlProjection(
    const TExprNode& settings,
    const TExprNode& result,
    const TInputs& inputs,
    const TUsingColumns& usingColumns,
    TExprContext& ctx,
    const TExprNode* groups = nullptr);

} // namespace NYql::NTypeAnnImpl
