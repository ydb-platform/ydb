#include "frame_pointer_cursor_aarch64.h"

#include <util/generic/size_literals.h>

#include <limits>

namespace NYT::NBacktrace {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

using TInstruction = ui32;

struct TFrameRecord
{
    ui64 PreviousFP = 0;
    ui64 SavedLR = 0;
};

ui64 StripPointerAuthentication(ui64 address)
{
    // XPACLRI is in HINT space, so it is a NOP on CPUs without PAC.
    register ui64 linkRegister asm("x30") = address;
    asm("hint #7" : "+r"(linkRegister));
    return linkRegister;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TFramePointerCursor::TFramePointerCursor(
    TSafeMemoryReader* memoryReader,
    const TFramePointerCursorContext& context)
    : MemoryReader_(memoryReader)
    , StartSP_(context.SP)
    , LR_(StripPointerAuthentication(context.LR))
    , PC_(context.PC)
    , FP_(context.FP)
    , Finished_(PC_ == 0 || (PC_ & (alignof(TInstruction) - 1)) != 0)
{ }

bool TFramePointerCursor::IsFinished() const
{
    return Finished_;
}

const void* TFramePointerCursor::GetCurrentIP() const
{
    return reinterpret_cast<const void*>(PC_);
}

bool TFramePointerCursor::IsFramePointerValid(ui64 framePointer) const
{
    // Match the x86 cursor's stack-size bound. Subtraction avoids address overflow.
    return framePointer != 0 &&
        (framePointer & (alignof(TFrameRecord) - 1)) == 0 &&
        framePointer >= StartSP_ &&
        framePointer - StartSP_ <= 4_MB - sizeof(TFrameRecord) &&
        framePointer <= std::numeric_limits<ui64>::max() - sizeof(TFrameRecord);
}

bool TFramePointerCursor::IsReturnAddressValid(ui64 programCounter) const
{
    // A return address can be just past the end of a readable code mapping.
    TInstruction instruction;
    return programCounter >= sizeof(TInstruction) &&
        (programCounter & (alignof(TInstruction) - 1)) == 0 &&
        MemoryReader_->Read(reinterpret_cast<const void*>(programCounter - sizeof(TInstruction)), &instruction);
}

void TFramePointerCursor::MoveNext()
{
    if (Finished_) {
        return;
    }

    if (First_) {
        First_ = false;

        // For the first frame there are prologue and epilogue boundary instructions
        // where FP points to the caller's frame and LR holds the return address:
        //
        //   1) Function entry before linking FP (BTI c, PACIASP/PACIBSP, STP x29/x30, MOV/ADD x29 from SP).
        //   2) Function exit after restoring FP (AUTIASP/AUTIBSP, RETAA/RETAB, RET).
        TInstruction instruction;
        if (!MemoryReader_->Read(reinterpret_cast<const void*>(PC_), &instruction)) {
            Finished_ = true;
            return;
        }

        if (instruction == 0xd503245f || // BTI c.
            instruction == 0xd503233f || // PACIASP.
            instruction == 0xd503237f || // PACIBSP.
            (instruction & 0xff407fff) == 0xa9007bfd || // STP x29, x30, [sp, ...].
            (instruction & 0xffc003ff) == 0x910003fd || // MOV x29, sp / ADD x29, sp, #imm.
            instruction == 0xd50323bf || // AUTIASP.
            instruction == 0xd50323ff || // AUTIBSP.
            instruction == 0xd65f0bff || // RETAA.
            instruction == 0xd65f0fff || // RETAB.
            instruction == 0xd65f03c0) // RET.
        {
            if (!IsReturnAddressValid(LR_)) {
                Finished_ = true;
                return;
            }

            PC_ = LR_;
            return;
        }
    }

    TFrameRecord frame;
    if (!IsFramePointerValid(FP_) ||
        !MemoryReader_->Read(reinterpret_cast<const void*>(FP_), &frame))
    {
        Finished_ = true;
        return;
    }

    auto programCounter = StripPointerAuthentication(frame.SavedLR);
    if (!IsReturnAddressValid(programCounter) ||
        (frame.PreviousFP != 0 &&
            (!IsFramePointerValid(frame.PreviousFP) || frame.PreviousFP <= FP_)))
    {
        Finished_ = true;
        return;
    }

    PC_ = programCounter;
    FP_ = frame.PreviousFP;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NBacktrace
