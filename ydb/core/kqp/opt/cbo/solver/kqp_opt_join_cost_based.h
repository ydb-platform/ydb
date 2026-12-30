#pragma once

#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>

namespace NKikimr::NKqp {

IOptimizerNew* MakeNativeOptimizerNew(
    IProviderContext& ctx,
    const TCBOSettings& settings,
    NYql::TExprContext& ectx,
    bool enableShuffleElimination,
    TSimpleSharedPtr<TOrderingsStateMachine> orderingsFSM = nullptr,
    TTableAliasMap* tableAliases = nullptr
);

} // namespace NKikimr::NKqp
