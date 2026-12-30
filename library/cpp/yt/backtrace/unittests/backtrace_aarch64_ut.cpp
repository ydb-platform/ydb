#include <library/cpp/yt/backtrace/cursors/frame_pointer/frame_pointer_cursor.h>

#include <library/cpp/yt/backtrace/cursors/interop/interop.h>

#include <library/cpp/yt/assert/assert.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <util/generic/size_literals.h>

#include <util/system/compiler.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <csignal>
#include <vector>

namespace NYT::NBacktrace {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr int StackDepth = 32;
constexpr int MaxFrameCount = 128;

template <int Depth, class TCallback>
Y_NO_INLINE void RunInDeepStack(std::vector<const void*>* returnAddresses, TCallback callback)
{
    auto* returnAddress = __builtin_return_address(0);
    if (returnAddresses) {
        returnAddresses->push_back(returnAddress);
    }

    if constexpr (Depth == 0) {
        callback();
    } else {
        RunInDeepStack<Depth - 1>(returnAddresses, callback);
    }

    DoNotOptimizeAway(returnAddress);
}

unw_word_t ReadRegister(unw_cursor_t* cursor, int registerIndex)
{
    unw_word_t value = 0;
    EXPECT_EQ(unw_get_reg(cursor, registerIndex, &value), 0);
    return value;
}

////////////////////////////////////////////////////////////////////////////////

TEST(TAarch64BacktraceTest, CurrentStackMatchesLibunwind)
{
    TSafeMemoryReader reader;
    RunInDeepStack<StackDepth>(/*returnAddresses*/ nullptr, [&] {
        unw_context_t context;
        ASSERT_EQ(unw_getcontext(&context), 0);

        unw_cursor_t referenceCursor;
        ASSERT_EQ(unw_init_local(&referenceCursor, &context), 0);

        auto cursorContext = FramePointerCursorContextFromLibunwindCursor(referenceCursor);
        TFramePointerCursor cursor(&reader, cursorContext);
        for (int frameIndex = 0; frameIndex < StackDepth; ++frameIndex) {
            ASSERT_FALSE(cursor.IsFinished());
            EXPECT_EQ(
                cursor.GetCurrentIP(),
                reinterpret_cast<const void*>(ReadRegister(&referenceCursor, UNW_REG_IP)));

            cursor.MoveNext();
            ASSERT_GT(unw_step(&referenceCursor), 0);
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

struct TSignalCaptureState
{
    TSafeMemoryReader Reader;
    std::array<const void*, MaxFrameCount> Frames{};
    int FrameCount = 0;
    bool Captured = false;
    bool IsFinished = false;
};

TSignalCaptureState* CurrentSignalCapture = nullptr;

void OnSignal(int /*signal*/, siginfo_t* /*info*/, void* context)
{
    int savedErrno = errno;
    auto* ucontext = static_cast<ucontext_t*>(context);

    if (auto* state = CurrentSignalCapture) {
        auto cursorContext = FramePointerCursorContextFromUcontext(*ucontext);
        TFramePointerCursor cursor(&state->Reader, cursorContext);
        while (!cursor.IsFinished() && state->FrameCount < MaxFrameCount) {
            state->Frames[state->FrameCount++] = cursor.GetCurrentIP();
            cursor.MoveNext();
        }

        state->IsFinished = cursor.IsFinished();
        state->Captured = true;
    }

    // Advance past the trapping BRK instruction so execution resumes normally.
    ucontext->uc_mcontext.pc += sizeof(ui32);

    errno = savedErrno;
}

TEST(TAarch64BacktraceTest, SignalContext)
{
    std::vector<const void*> returnAddresses;
    returnAddresses.reserve(StackDepth + 1);

    TSignalCaptureState state;
    {
        struct TSignalGuard
        {
            struct sigaction OldAction{};
            bool Installed = false;

            ~TSignalGuard()
            {
                if (Installed) {
                    sigaction(SIGTRAP, &OldAction, /*oldact*/ nullptr);
                }

                CurrentSignalCapture = nullptr;
            }
        };

        TSignalGuard guard;
        CurrentSignalCapture = &state;

        struct sigaction action{};
        action.sa_sigaction = &OnSignal;
        action.sa_flags = SA_SIGINFO;
        sigemptyset(&action.sa_mask);
        ASSERT_EQ(sigaction(SIGTRAP, &action, &guard.OldAction), 0);
        guard.Installed = true;

        RunInDeepStack<StackDepth>(&returnAddresses, [&] {
            asm volatile("brk #0" ::: "memory");
        });
    }

    ASSERT_TRUE(state.Captured);
    EXPECT_TRUE(state.IsFinished);

    auto framesEnd = state.Frames.begin() + state.FrameCount;
    EXPECT_NE(
        std::search(
            state.Frames.begin(),
            framesEnd,
            returnAddresses.rbegin(),
            returnAddresses.rend()),
        framesEnd);
}

////////////////////////////////////////////////////////////////////////////////

class TTestFiber
    : public ITrampoLine
{
public:
    TTestFiber()
        : Stack_(64_KB)
        , Context_(TContClosure{
            .TrampoLine = this,
            .Stack = TArrayRef(Stack_.data(), Stack_.size()),
        })
    { }

    void Run()
    {
        Caller_.SwitchTo(&Context_);
    }

    bool IsFinished() const
    {
        return Finished_;
    }

    const TContMachineContext& GetMachineContext() const
    {
        return Context_;
    }

    const unw_context_t& GetReferenceContext() const
    {
        return ReferenceContext_;
    }

    void DoRun() override
    {
        RunInDeepStack<StackDepth>(/*returnAddresses*/ nullptr, [&] {
            CaptureAndSuspend();
        });

        Finished_ = true;
        Context_.SwitchTo(&Caller_);

        YT_ABORT();
    }

private:
    std::vector<char> Stack_;
    TContMachineContext Caller_;
    TContMachineContext Context_;
    unw_context_t ReferenceContext_{};
    bool Finished_ = false;

    Y_NO_INLINE void CaptureAndSuspend()
    {
        YT_VERIFY(unw_getcontext(&ReferenceContext_) == 0);

        Context_.SwitchTo(&Caller_);
        DoNotOptimizeAway(this);
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST(TAarch64BacktraceTest, SuspendedFiberMatchesCapturedContext)
{
    TTestFiber fiber;
    fiber.Run();
    ASSERT_FALSE(fiber.IsFinished());

    auto referenceContext = fiber.GetReferenceContext();
    unw_cursor_t referenceCursor;
    ASSERT_EQ(unw_init_local(&referenceCursor, &referenceContext), 0);
    ASSERT_GT(unw_step(&referenceCursor), 0);
    auto referencePC = ReadRegister(&referenceCursor, UNW_REG_IP);

    auto context = TrySynthesizeLibunwindContextFromMachineContext(fiber.GetMachineContext());
    ASSERT_TRUE(context);

    unw_cursor_t cursor;
    ASSERT_EQ(unw_init_local(&cursor, &*context), 0);

    int frameCount = 0;
    while (ReadRegister(&cursor, UNW_REG_IP) != referencePC && frameCount < MaxFrameCount) {
        ASSERT_GT(unw_step(&cursor), 0);
        ++frameCount;
    }

    ASSERT_LT(frameCount, MaxFrameCount);

    for (int registerIndex = UNW_AARCH64_X19; registerIndex <= UNW_AARCH64_FP; ++registerIndex) {
        SCOPED_TRACE(registerIndex);
        EXPECT_EQ(
            ReadRegister(&cursor, registerIndex),
            ReadRegister(&referenceCursor, registerIndex));
    }

    EXPECT_EQ(ReadRegister(&cursor, UNW_REG_SP), ReadRegister(&referenceCursor, UNW_REG_SP));

    for (int frameIndex = 0; frameIndex < MaxFrameCount; ++frameIndex) {
        EXPECT_EQ(
            ReadRegister(&cursor, UNW_REG_IP),
            ReadRegister(&referenceCursor, UNW_REG_IP));

        int result = unw_step(&cursor);
        EXPECT_EQ(result, unw_step(&referenceCursor));
        ASSERT_GE(result, 0);

        if (result == 0) {
            break;
        }

        EXPECT_LT(frameIndex + 1, MaxFrameCount);
    }

    fiber.Run();
    EXPECT_TRUE(fiber.IsFinished());
}

TEST(TAarch64BacktraceTest, FirstFrameBoundaryInstructions)
{
    struct TFrameRecord
    {
        ui64 PreviousFP = 0;
        ui64 SavedLR = 0;
    };

    static constexpr ui32 Code[] = {
        0xd503245f, // BTI c.
        0xd503233f, // PACIASP.
        0xd503237f, // PACIBSP.
        0xa9bf7bfd, // STP x29, x30, [sp, #-16]!.
        0x910003fd, // MOV x29, sp.
        0xd50323bf, // AUTIASP.
        0xd50323ff, // AUTIBSP.
        0xd65f0bff, // RETAA.
        0xd65f0fff, // RETAB.
        0xd65f03c0, // RET.
        0xd503201f, // NOP.
    };

    constexpr int boundaryCount = static_cast<int>(std::ssize(Code)) - 1;
    auto callerLR = reinterpret_cast<ui64>(&Code[boundaryCount]) + sizeof(ui32);
    auto grandCallerLR = reinterpret_cast<ui64>(&Code[boundaryCount - 1]) + sizeof(ui32);

    TFrameRecord frames[2] = {
        {.PreviousFP = reinterpret_cast<ui64>(&frames[1]), .SavedLR = grandCallerLR},
        {.PreviousFP = 0, .SavedLR = 0},
    };

    TSafeMemoryReader reader;
    for (int index = 0; index < boundaryCount; ++index) {
        TFramePointerCursorContext context{
            .PC = reinterpret_cast<ui64>(&Code[index]),
            .SP = reinterpret_cast<ui64>(&frames[0]),
            .FP = reinterpret_cast<ui64>(&frames[0]),
            .LR = callerLR,
        };

        TFramePointerCursor cursor(&reader, context);
        ASSERT_FALSE(cursor.IsFinished());
        EXPECT_EQ(cursor.GetCurrentIP(), &Code[index]);

        cursor.MoveNext();
        ASSERT_FALSE(cursor.IsFinished());
        EXPECT_EQ(cursor.GetCurrentIP(), reinterpret_cast<const void*>(callerLR));

        cursor.MoveNext();
        ASSERT_FALSE(cursor.IsFinished());
        EXPECT_EQ(cursor.GetCurrentIP(), reinterpret_cast<const void*>(grandCallerLR));

        cursor.MoveNext();
        EXPECT_TRUE(cursor.IsFinished());
    }
}

TEST(TAarch64BacktraceTest, FirstFrameBoundaryInstructionWithEqualPCAndLR)
{
    struct TFrameRecord
    {
        ui64 PreviousFP = 0;
        ui64 SavedLR = 0;
    };

    // Simulate a [[noreturn]] BL at the end of a caller placed immediately before
    // the callee's prologue, so PC and LR both equal the callee's entry address.
    static constexpr ui32 Code[] = {
        0x94000001, // BL #4.
        0xa9bf7bfd, // STP x29, x30, [sp, #-16]!.
        0xd503201f, // NOP.
    };

    auto calleeEntry = reinterpret_cast<ui64>(&Code[1]);
    auto grandCallerLR = reinterpret_cast<ui64>(&Code[2]) + sizeof(ui32);

    TFrameRecord frames[2] = {
        {.PreviousFP = reinterpret_cast<ui64>(&frames[1]), .SavedLR = grandCallerLR},
        {.PreviousFP = 0, .SavedLR = 0},
    };

    TSafeMemoryReader reader;
    TFramePointerCursorContext context{
        .PC = calleeEntry,
        .SP = reinterpret_cast<ui64>(&frames[0]),
        .FP = reinterpret_cast<ui64>(&frames[0]),
        .LR = calleeEntry,
    };

    TFramePointerCursor cursor(&reader, context);
    ASSERT_FALSE(cursor.IsFinished());
    EXPECT_EQ(cursor.GetCurrentIP(), &Code[1]);

    cursor.MoveNext();
    ASSERT_FALSE(cursor.IsFinished());
    EXPECT_EQ(cursor.GetCurrentIP(), &Code[1]);

    cursor.MoveNext();
    ASSERT_FALSE(cursor.IsFinished());
    EXPECT_EQ(cursor.GetCurrentIP(), reinterpret_cast<const void*>(grandCallerLR));

    cursor.MoveNext();
    EXPECT_TRUE(cursor.IsFinished());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NBacktrace
