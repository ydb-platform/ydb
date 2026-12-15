#include "worker.h"

#include <type_traits>

static_assert(std::is_standard_layout_v<NYql::NPureCalc::NAbi::TWorkerV1>);
static_assert(std::is_trivially_copyable_v<NYql::NPureCalc::NAbi::TWorkerV1>);
