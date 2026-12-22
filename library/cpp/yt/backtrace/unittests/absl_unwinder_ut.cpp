#include <gtest/gtest.h>

#include <library/cpp/yt/backtrace/absl_unwinder/absl_unwinder.h>

#include <absl/debugging/stacktrace.h>

#include <array>

namespace NYT::NBacktrace {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TAbslUnwinder, PreservesDefaultFramePointerUnwinder)
{
    struct TResetUnwinder
    {
        ~TResetUnwinder()
        {
            absl::SetStackUnwinder(nullptr);
        }
    };

    TResetUnwinder resetUnwinder;

    SetAbslStackUnwinder();

    std::array<void*, 64> frames = {};
    std::array<int, 64> frameSizes;
    frameSizes.fill(-1);

    auto frameCount = absl::GetStackFrames(
        frames.data(),
        frameSizes.data(),
        static_cast<int>(frames.size()),
        /*skipCount*/ 0);

    ASSERT_GT(frameCount, 0);
    for (int index = 0; index < frameCount; ++index) {
        EXPECT_GE(frameSizes[index], 0);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NBacktrace
