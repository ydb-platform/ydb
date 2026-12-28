#include "interop.h"

#include <library/cpp/yt/assert/assert.h>

#include <cstring>

namespace NYT::NBacktrace {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

// Keep in sync with util/system/context_aarch64.S (__mysetjmp).
struct TMachineContextRegisters
{
    ui64 X19ToX30[12]{};
    ui64 Reserved = 0;
    ui64 SP = 0;
    ui64 D8ToD15[8]{};
};

// Keep in sync with the bundled LLVM libunwind's Registers_arm64::GPRs and
// UnwindRegistersSave.S. This is an unw_context_t, not a Linux ucontext_t.
struct TUnwindContextRegisters
{
    ui64 X[31]{};
    ui64 SP = 0;
    ui64 PC = 0;
    ui64 ReturnAddressSignState = 0;
    ui64 D[32]{};
};

static_assert(sizeof(TContMachineContext) >= sizeof(TMachineContextRegisters));
static_assert(sizeof(unw_context_t) >= sizeof(TUnwindContextRegisters));

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TFramePointerCursorContext FramePointerCursorContextFromUcontext(const ucontext_t& ucontext)
{
    return {
        .PC = ucontext.uc_mcontext.pc,
        .SP = ucontext.uc_mcontext.sp,
        .FP = ucontext.uc_mcontext.regs[29],
        .LR = ucontext.uc_mcontext.regs[30],
    };
}

std::optional<unw_context_t> TrySynthesizeLibunwindContextFromMachineContext(
    const TContMachineContext& machineContext)
{
    TMachineContextRegisters saved;
    std::memcpy(&saved, &machineContext, sizeof(saved));

    TUnwindContextRegisters registers{};
    std::memcpy(registers.X + 19, saved.X19ToX30, sizeof(saved.X19ToX30));
    registers.SP = saved.SP;

    // __mylongjmp resumes with BR X30; the saved LR is also the resume PC.
    registers.PC = saved.X19ToX30[11];

    std::memcpy(registers.D + 8, saved.D8ToD15, sizeof(saved.D8ToD15));

    unw_context_t context{};
    std::memcpy(&context, &registers, sizeof(registers));
    return context;
}

TFramePointerCursorContext FramePointerCursorContextFromLibunwindCursor(
    const unw_cursor_t& cursor)
{
    TFramePointerCursorContext context{};
    auto& mutableCursor = const_cast<unw_cursor_t&>(cursor);

    YT_VERIFY(unw_get_reg(&mutableCursor, UNW_REG_IP, &context.PC) == 0);
    YT_VERIFY(unw_get_reg(&mutableCursor, UNW_REG_SP, &context.SP) == 0);
    YT_VERIFY(unw_get_reg(&mutableCursor, UNW_AARCH64_FP, &context.FP) == 0);
    YT_VERIFY(unw_get_reg(&mutableCursor, UNW_AARCH64_LR, &context.LR) == 0);

    return context;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NBacktrace
