#include <ydb/core/io_formats/cell_maker/cell_maker.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NFormats {

namespace {

template <typename T>
void CheckIntegerToken(TStringBuf text, NScheme::TTypeId typeId, T expected) {
    NJson::TJsonValue json;
    UNIT_ASSERT_C(NJson::ReadJsonTree(text, &json), text);
    TMemoryPool pool(256);
    TCell cell;
    TString error;
    UNIT_ASSERT_C(MakeCell(cell, json, NScheme::TTypeInfo(typeId), pool, error), text << ": " << error);
    UNIT_ASSERT_VALUES_EQUAL_C(cell.AsValue<T>(), expected, text);
}

} // namespace

Y_UNIT_TEST_SUITE(JsonFloatingPointCell) {
    Y_UNIT_TEST(FloatFromIntegerTokens) {
        CheckIntegerToken("18014398509481984", NScheme::NTypeIds::Float, 0x1p54f);
        CheckIntegerToken("-18014398509481984", NScheme::NTypeIds::Float, -0x1p54f);
        // Just above the midpoint between two floats. Rounding via double would round down.
        CheckIntegerToken("9223372586610589697", NScheme::NTypeIds::Float, 0x1.000002p63f);
    }

    Y_UNIT_TEST(DoubleFromIntegerTokens) {
        const std::pair<TStringBuf, double> cases[] = {
            {"9007199254740992", 0x1p53},
            {"9007199254740993", 0x1p53},
            {"9007199254740994", 9007199254740994.0},
            {"-9007199254740994", -9007199254740994.0},
            {"-9223372036854775808", -0x1p63},
            {"9223372036854775808", 0x1p63},
            {"18446744073709549568", 0x1p64 - 2048},
            {"18446744073709551615", 0x1p64},
        };
        for (const auto& [text, expected] : cases) {
            CheckIntegerToken(text, NScheme::NTypeIds::Double, expected);
        }
    }
}

} // namespace NKikimr::NFormats
