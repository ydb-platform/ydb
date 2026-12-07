#pragma once

#include "kqp_operator.h"

#include <ydb/core/kqp/opt/rbo/protos/kqp_rbo_snapshot.pb.h>

namespace NKikimr::NKqp {

/**
 * PreCboSnapshot: the plan after the early logical rewrites and before range and index selection.
 *
 * A root keeps its operators, information-unit registry, subplans and every
 * expression they hold. Derived state (types, metadata, statistics, lineage,
 * liveness, cached output sets, parent edges) is recomputed after restore.
 */

// Throws if the plan holds state a snapshot does not carry: operators created
// only at or after CBO, or physical properties.
NKikimrKqpRbo::TPlanRoot SerializePlanRoot(TOpRoot& root, TExprContext& ctx);

// Rebuilds a root in the current context. Expressions typed at serialization are
// annotated again with ctx.TypeAnnTransformer. Throws if the root is malformed.
TIntrusivePtr<TOpRoot> DeserializePlanRoot(const NKikimrKqpRbo::TPlanRoot& proto, TRBOContext& ctx);

// For a supplied snapshot, return null if a table reference cannot be verified against current metadata.
TIntrusivePtr<TOpRoot> TryRestorePlanRoot(const NKikimrKqpRbo::TPlanRoot& proto, TRBOContext& ctx);

// Diagnostics: the fields that differ and the first differing expression; empty if equal.
TString DescribePlanRootDifference(const NKikimrKqpRbo::TPlanRoot& expected, const NKikimrKqpRbo::TPlanRoot& actual,
                                   TExprContext& ctx);

} // namespace NKikimr::NKqp
