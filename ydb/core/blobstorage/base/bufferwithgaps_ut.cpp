#include "bufferwithgaps.h"
#include <library/cpp/testing/gtest/gtest.h>
#include <ydb/library/testlib/unittest_gtest_macro_subst.h>

using NKikimr::TBufferWithGaps;

namespace {

    TEST(BufferWithGaps, Basic) {
        TBufferWithGaps buffer(0);
        TString data = "Hello!";
        buffer.SetData(TRcBuf::Copy(data));
        UNIT_ASSERT_STRINGS_EQUAL(data, buffer.Substr(0, buffer.Size()));
    }

    TEST(BufferWithGaps, IsReadable) {
        TBufferWithGaps buffer(0);
        TString data = "Hello! How are you? I'm fine, and you? Me too, thanks!";
        TString gaps = "G           GGGG           GG              GGG G     G";
        buffer.SetData(TRcBuf::Copy(data));
        for (size_t k = 0; k < gaps.size(); ++k) {
            if (gaps[k] != ' ') {
                buffer.AddGap(k, k + 1);
            }
        }
        UNIT_ASSERT_EQUAL(buffer.Size(), data.size());
        for (size_t k = 0; k < buffer.Size(); ++k) {
            for (size_t len = 1; len <= buffer.Size() - k; ++len) {
                bool haveGaps = false;
                for (size_t i = k; i < k + len; ++i) {
                    if (gaps[i] != ' ') {
                        haveGaps = true;
                        break;
                    }
                }
                UNIT_ASSERT_EQUAL(!haveGaps, buffer.IsReadable(k, len));
                if (!haveGaps) {
                    UNIT_ASSERT_STRINGS_EQUAL(buffer.Substr(k, len), data.substr(k, len));
                }
            }
        }
    }
    TEST(BufferWithGaps, RangeChecksAndOverflow) {
        TBufferWithGaps buffer(0);
        TString data(32, 'a');
        buffer.SetData(TRcBuf::Copy(data));

        // 1. Both in range (valid boundaries)
        UNIT_ASSERT(buffer.IsReadable(0, 32));
        UNIT_ASSERT(buffer.IsReadable(20, 12));
        UNIT_ASSERT(buffer.IsReadable(32, 0));

        // 2. Offset in range, len pushes past end (no wraparound)
        UNIT_ASSERT(!buffer.IsReadable(20, 13));
        UNIT_ASSERT(!buffer.IsReadable(0, 33));

        // 3. Offset itself out of range (even with len == 0)
        UNIT_ASSERT(!buffer.IsReadable(33, 0));
        UNIT_ASSERT(!buffer.IsReadable(50, 1));

        // 4. Offset in range, huge len wraps offset + len around ui32
        UNIT_ASSERT(!buffer.IsReadable(32, 0xfffffff0u));
        UNIT_ASSERT(!buffer.IsReadable(16, 0xfffffff0u));

        // 5. Huge offset + small len wraps around ui32
        UNIT_ASSERT(!buffer.IsReadable(0xfffffff0u, 32));
        UNIT_ASSERT(!buffer.IsReadable(0xffffffffu, 1));

        // 6. Both huge, wraps around ui32
        UNIT_ASSERT(!buffer.IsReadable(0x80000000u, 0x80000000u));

        // 7. Non-empty Gaps still rejects overflow
        buffer.AddGap(0, 1);
        UNIT_ASSERT(!buffer.IsReadable(0xfffffff0u, 32));
        UNIT_ASSERT(!buffer.IsReadable(33, 0));
    }

    TEST(BufferWithGaps, RawDataPtrRangeAndOverflow) {
        TBufferWithGaps buffer(0, 32);
        const ui32 total = buffer.SizeWithTail();

        // Valid boundaries
        UNIT_ASSERT(buffer.RawDataPtr(0, total) != nullptr);
        UNIT_ASSERT(buffer.RawDataPtr(total, 0) != nullptr);

        // Out of range without wraparound
        EXPECT_DEATH(buffer.RawDataPtr(total - 2, 3), "Buffer has size");
        EXPECT_DEATH(buffer.RawDataPtr(total + 1, 0), "Buffer has size");
        EXPECT_DEATH(buffer.RawDataPtr(0, total + 1), "Buffer has size");

        // ui32 wraparound cases (including sum <= total)
        EXPECT_DEATH(buffer.RawDataPtr(0xfffffff0u, 32), "Buffer has size");
        EXPECT_DEATH(buffer.RawDataPtr(16, 0xfffffff0u), "Buffer has size");
        EXPECT_DEATH(buffer.RawDataPtr(0x80000000u, 0x80000000u), "Buffer has size");
    }


}
