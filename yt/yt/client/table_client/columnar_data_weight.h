#pragma once

#include "row_batch.h"

#include <library/cpp/yt/memory/non_null_ptr.h>

namespace NYT::NTableClient {

////////////////////////////////////////////////////////////////////////////////

//! Adds the weight of each referenced value to |weights|, without decoding its payload.
//! Stores the largest referenced value weight in |maxValueWeight|. Requires #ValidateColumnForWrite().
void AccumulateColumnarDataWeights(
    const IUnversionedColumnarRowBatch::TColumn& column,
    TMutableRange<i64> weights,
    TNonNullPtr<i64> maxValueWeight);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableClient
