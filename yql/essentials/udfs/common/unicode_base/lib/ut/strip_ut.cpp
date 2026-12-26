#include <yql/essentials/udfs/common/unicode_base/lib/unicode_base_udf.h>

#include <yql/essentials/minikql/computation/mkql_value_builder.h>
#include <yql/essentials/minikql/mkql_alloc.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr::NMiniKQL;

Y_UNIT_TEST_SUITE(TUnicodeStrip) {
Y_UNIT_TEST(ScalarTrimsOnlyTheEdges) {
    TScopedAlloc alloc(__LOCATION__);
    TMemoryUsageHolder memory("Strip");
    THolderFactory factory(alloc.Ref(), memory, /*functionRegistry=*/nullptr);
    TDefaultValueBuilder builder(factory);

    const auto check = [&](TStringBuf input, TStringBuf expected) {
        const auto arg = builder.NewString(input);
        const auto result = TStripper::DoExecute(&builder, &arg);
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), expected);
    };
    check("", "");
    check(" \t\n\v\f\r ", "");
    check("\u3000 \u00a0\u2009", "");
    check(" \u00a0\t\u2009Я\u3000x\u0301😃\r\u202f ", "Я\u3000x\u0301😃");
    check("😃\u00a0", "😃");
    check("\u3000é", "é");
    // YDB treats U+200B as space, but not U+0085 or U+FEFF.
    check("\u0085\u200b\ufeff\u2028", "\u0085\u200b\ufeff");
    check("\u200b\u0085\ufeff\u2028", "\u0085\ufeff");
    check(" \0 x \0 "_sb, "\0 x \0"_sb);
}

Y_UNIT_TEST(ScalarFitsWithRoomForOnlyTheResult) {
    TScopedAlloc alloc(__LOCATION__);
    TMemoryUsageHolder memory("Strip");
    THolderFactory factory(alloc.Ref(), memory, /*functionRegistry=*/nullptr);
    TDefaultValueBuilder builder(factory);

    const TString body = TString(512 * 1024, 'x') + "é" + TString(512 * 1024, 'y');
    const auto arg = builder.NewString("\u2009" + body + "\u00a0");
    const auto before = alloc.GetUsed();
    alloc.SetLimit(alloc.GetAllocated() + body.size() + 64 * 1024);
    {
        const auto result = TStripper::DoExecute(&builder, &arg);
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), TStringBuf(body));
        UNIT_ASSERT_GE(alloc.GetUsed(), before + body.size());
    }
    UNIT_ASSERT_VALUES_EQUAL(alloc.GetUsed(), before);
}

Y_UNIT_TEST(AsciiMatchesUnicodeWhitespace) {
    for (unsigned c = 0; c < 128; ++c) {
        const char ch = static_cast<char>(c);
        const char data[] = {ch, 'x', ch};
        const TStringBuf input(data, sizeof(data));
        const auto result = TStripper::Execute(TStringRef(input));
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result), IsSpace(c) ? TStringBuf("x") : input);
    }
}

Y_UNIT_TEST(MultibyteEdgesAtDifferentOffsets) {
    TScopedAlloc alloc(__LOCATION__);
    for (size_t n = 0; n < 32; ++n) {
        const TString prefix = TString(n, ' ') + "\u3000\t";
        const TString body = "🙂" + TString(n, 'x') + "\u2005Ы";
        const TString input = prefix + body + "\u00a0\u2009\n";
        const auto result = TStripper::Execute(TStringRef(input));
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result), TStringBuf(body));
        UNIT_ASSERT(TStringBuf(result).data() == input.data() + prefix.size());
    }
}

Y_UNIT_TEST(BlockReturnsInputSliceUnderSmallQuota) {
    TScopedAlloc alloc(__LOCATION__);
    const auto before = alloc.GetAllocated();
    alloc.SetLimit(before + 64 * 1024);
    const TString body(1024 * 1024, 'x');
    const auto check = [&](const TString& input, size_t offset) {
        bool consumed = false;
        TStripper::BlockDoExecute(TBlockItem(TStringRef(input)), [&](TBlockItem item) {
            const auto value = item.AsStringRef();
            UNIT_ASSERT(value.Data() == input.data() + offset);
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(value), TStringBuf(body));
            consumed = true;
        });
        UNIT_ASSERT(consumed);
    };
    check(" " + body + "\t", 1);
    check("\u2009" + body + "\u00a0", 3);
    UNIT_ASSERT_VALUES_EQUAL(alloc.GetPeakAllocated(), before);
}

Y_UNIT_TEST(MalformedMatchesRobustDecoder) {
    TScopedAlloc alloc(__LOCATION__);
    // Exercise Execute directly: the Utf8 entry points assert validity in debug builds.
    for (TStringBuf input : {"x\xFFy", "\xF0\x9F", "\xED\xA0\x80", " \u3000\x80 😃\t",
                             "x \x80", "x\u3000\x80 ", "\u00a0\xFF\u00a0",
                             " \xE0\x80\x80"
                             "abcdefghijklmnop ", "abcdefghijklmnop\xFF"}) {
        const auto wide = UTF8ToUTF32<true>(input);
        const auto expected = WideToUTF8(StripString(wide, [](auto it) { return IsSpace(*it); }));
        const auto result = TStripper::Execute(TStringRef(input));
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result), TStringBuf(expected));
    }
}

Y_UNIT_TEST(MalformedUsesOneQuotaBoundBuffer) {
    TScopedAlloc alloc(__LOCATION__);
    const TString input(256 * 1024, '\xFF');
    const auto before = alloc.GetUsed();
    const auto bytes = input.size() * sizeof(wchar32);
    alloc.SetLimit(alloc.GetAllocated() + bytes / 2);
    UNIT_ASSERT_EXCEPTION(TStripper::Execute(TStringRef(input)), NKikimr::TMemoryLimitExceededException);
    UNIT_ASSERT_VALUES_EQUAL(alloc.GetUsed(), before);

    alloc.SetLimit(alloc.GetAllocated() + bytes + 64 * 1024);
    {
        const auto result = TStripper::Execute(TStringRef(input));
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result).size(), 3 * input.size());
        UNIT_ASSERT_GE(alloc.GetUsed(), before + bytes);
    }
    UNIT_ASSERT_VALUES_EQUAL(alloc.GetUsed(), before);
}
} // Y_UNIT_TEST_SUITE(TUnicodeStrip)
