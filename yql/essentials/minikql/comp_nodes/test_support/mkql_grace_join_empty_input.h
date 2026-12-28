#pragma once

#include "mkql_counting_test_stream.h"
#include "mkql_test_setup.h"

#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/mkql_program_builder.h>
#include <yql/essentials/public/udf/udf_ptr.h>
#include <yql/essentials/public/udf/udf_value.h>

#include <util/generic/noncopyable.h>
#include <util/system/types.h>

namespace NKikimr::NMiniKQL::NTest {

inline constexpr ui32 GraceJoinNonEmptyInputRowCount = 5;

enum class EEmptySide {
    Left,
    Right,
};

struct TCountedJoinResult {
    NUdf::TUnboxedValue Rows;
    // Include the Fetch call that reports the end of the stream.
    ui64 LeftFetches = 0;
    ui64 RightFetches = 0;
};

class TCountingGraceJoin: private TNonCopyable {
public:
    TCountingGraceJoin(EJoinKind kind, EEmptySide emptySide);

    TCountedJoinResult Run();

private:
    TSetup<false> Setup_;
    THolder<IComputationGraph> Graph_;
    TComputationContext& Context_;
    IComputationExternalNode* const LeftInput_;
    IComputationExternalNode* const RightInput_;
    const NUdf::TRefCountedPtr<TCountingStream> LeftStream_;
    const NUdf::TRefCountedPtr<TCountingStream> RightStream_;
};

} // namespace NKikimr::NMiniKQL::NTest
