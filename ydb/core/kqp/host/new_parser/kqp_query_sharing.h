#pragma once

#include "kqp_type_annotation.h"

namespace NKikimr::NKqp::NNewYql {

// An exact, length-delimited description of a deterministic, uncorrelated
// SELECT producer. Column occurrences and lambda arguments use local slots;
// table/schema identities, types and output names remain significant.
// Unsupported or potentially non-repeatable producers have no key.
// The cache using this key must be scoped to one compilation/settings snapshot.
std::optional<TString> QuerySharingKey(const TQuery& query,
    const TResolvedNames& names, const TAnnotatedAst& annotations);

} // namespace NKikimr::NKqp::NNewYql
