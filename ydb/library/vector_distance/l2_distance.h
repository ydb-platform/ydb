#pragma once

#include <util/system/types.h>

namespace NVectorDistance {

float L2SqrDistance(const float* lhs, const float* rhs, size_t length);
ui32 L2SqrDistance(const ui8* lhs, const ui8* rhs, size_t length);

} // namespace NVectorDistance
