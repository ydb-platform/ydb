#include "absl_unwinder.h"

#ifndef YT_HAS_FRAME_POINTERS
#include <library/cpp/yt/backtrace/cursors/libunwind/libunwind_cursor.h>

#include <absl/debugging/stacktrace.h>
#endif

namespace NYT::NBacktrace {

////////////////////////////////////////////////////////////////////////////////

#ifndef YT_HAS_FRAME_POINTERS

namespace {

int AbslStackUnwinder(
    void** frames,
    int* /*framesSizes*/,
    int maxFrames,
    int skipFrames,
    const void* /*uc*/,
    int* /*minDroppedFrames*/)
{
    unw_context_t context;
    if (unw_getcontext(&context) != 0) {
        return 0;
    }
    TLibunwindCursor cursor(context);

    for (int i = 0; i < skipFrames + 1; ++i) {
        cursor.MoveNext();
    }

    int count = 0;
    for (int i = 0; i < maxFrames; ++i) {
        if (cursor.IsFinished()) {
            return count;
        }

        // IP point's to return address. Subtract 1 to get accurate line information for profiler.
        frames[i] = reinterpret_cast<void*>(reinterpret_cast<uintptr_t>(cursor.GetCurrentIP()) - 1);
        count++;

        cursor.MoveNext();
    }
    return count;
}

} // namespace

void SetAbslStackUnwinder()
{
    absl::SetStackUnwinder(AbslStackUnwinder);
}

#else

void SetAbslStackUnwinder()
{ }

#endif

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NBacktrace
