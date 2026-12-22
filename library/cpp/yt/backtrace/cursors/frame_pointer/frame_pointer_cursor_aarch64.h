#pragma once

#include <library/cpp/yt/memory/safe_memory_reader.h>

namespace NYT::NBacktrace {

////////////////////////////////////////////////////////////////////////////////

struct TFramePointerCursorContext
{
    ui64 PC = 0;
    ui64 SP = 0;
    ui64 FP = 0;
    ui64 LR = 0;
};

class TFramePointerCursor
{
public:
    TFramePointerCursor(
        TSafeMemoryReader* memoryReader,
        const TFramePointerCursorContext& context);

    bool IsFinished() const;
    const void* GetCurrentIP() const;
    void MoveNext();

private:
    TSafeMemoryReader* const MemoryReader_ = nullptr;
    const ui64 StartSP_ = 0;
    const ui64 LR_ = 0;

    ui64 PC_ = 0;
    ui64 FP_ = 0;
    bool Finished_ = false;
    bool First_ = true;

    bool IsFramePointerValid(ui64 framePointer) const;
    bool IsReturnAddressValid(ui64 programCounter) const;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NBacktrace
