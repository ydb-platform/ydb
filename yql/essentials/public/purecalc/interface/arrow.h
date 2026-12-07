#pragma once

#include <yql/essentials/public/udf/udf_value.h>
#include <util/generic/fwd.h>

namespace arrow { // NOLINT(readability-identifier-naming): external Arrow namespace.
struct Datum;
} // namespace arrow

namespace NYql::NPureCalc {
class IWorker;

extern const TStringBuf PurecalcBlockColumnLength;

// The worker allocator must be attached while creating or accessing blocks.
NKikimr::NUdf::TUnboxedValue MakeArrowBlock(IWorker& worker, arrow::Datum datum);
// Untracking allows returned buffers to outlive the worker that allocated them.
arrow::Datum ExportArrowBlock(NKikimr::NUdf::TUnboxedValuePod value, bool untrack = false);
} // namespace NYql::NPureCalc
