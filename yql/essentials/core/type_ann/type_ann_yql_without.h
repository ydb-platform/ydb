#pragma once

#include "type_ann_impl.h"

namespace NYql::NTypeAnnImpl {

struct TProjectionInputs;
struct TStarProjection;

// The input scope owns the names borrowed by this set.
using TExcludedMembers = THashSet<TStringBuf>;

bool ValidateYqlWithoutSetting(TExprNode& setting, TExprContext& ctx);

TMaybe<TExcludedMembers> ResolveWithoutMembers(
    const TExprNode* without,
    const TProjectionInputs& inputs,
    const TVector<TStarProjection>& stars,
    bool caseSensitive,
    TExprContext& ctx);

} // namespace NYql::NTypeAnnImpl
