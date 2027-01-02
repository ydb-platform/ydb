#pragma once

#include "../kqp_cbo_trees.h"

#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_join_search_trace.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_context.h>

#include <memory>
#include <optional>
#include <string>
#include <util/generic/ptr.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

namespace NKikimr::NKqp {

struct TCboRunTrace {
    TJoinSearchTrace Search;
    // The rebuilt join tree lives until the rule snapshot binds its operators.
    TIntrusivePtr<IOperator> Result;
    std::optional<ui64> RuntimeNs;
};

void AddCboWarning(TRBOContext& ctx, const TString& message);

std::shared_ptr<TCboRunTrace> AddCboRunTrace(
    TRBOContext& ctx,
    const TVector<TCBOLeaf>& leaves,
    const TCBOSettings& settings,
    const TOptimizerHints& hints,
    const TSimpleSharedPtr<TOrderingsStateMachine>& shuffleFsm);

} // namespace NKikimr::NKqp
