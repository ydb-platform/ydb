#pragma once

#include <ydb/library/yql/dq/comp_nodes/dq_native_aggregation.h>
#include <yql/essentials/ast/yql_expr.h>

namespace NYql::NDq {

inline constexpr ui32 DqNativeAggregationMetadataIndex = 7;

TString MatchNativeAggregationFinalizer(const TExprNode& result, const TExprNode& state, bool avg, bool optional);

TExprNode::TPtr BuildNativeAggregationMetadata(const NKikimr::NMiniKQL::TDqNativeAggregationParams& native,
    TPositionHandle pos, TExprContext& ctx);
bool ParseNativeAggregationMetadata(const TExprNode& node, NKikimr::NMiniKQL::TDqNativeAggregationParams& native,
    TString& error);
NKikimr::NMiniKQL::TDqNativeAggregationParams FilterNativeAggregations(const TExprNode& node,
    const NKikimr::NMiniKQL::TDqNativeAggregationParams& native);

}
