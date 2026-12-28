#pragma once

namespace NYT::NBacktrace {

////////////////////////////////////////////////////////////////////////////////

//! Configures Abseil to use a libunwind-based stack unwinder in builds
//! without frame pointers.
//! This is useful, e.g., for collecting TCMalloc heap dumps.
void SetAbslStackUnwinder();

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NBacktrace
