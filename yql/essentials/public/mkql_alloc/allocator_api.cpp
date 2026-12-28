#include "allocator_api.h"

#include <type_traits>

static_assert(std::is_standard_layout_v<NKikimr::NMiniKQL::TAllocatorApiV1>);
static_assert(std::is_trivially_copyable_v<NKikimr::NMiniKQL::TAllocatorApiV1>);
