#include <ydb/core/io_formats/cell_maker/cell_maker.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NFormats {

Y_UNIT_TEST_SUITE(JsonDoubleCell) {
    Y_UNIT_TEST(ExactlyRepresentableIntegers) {
        const std::pair<TStringBuf, double> cases[] = {
            {"9007199254740992", 0x1p53},
            {"9007199254740994", 9007199254740994.0},
            {"-9007199254740994", -9007199254740994.0},
            {"-9223372036854775808", -0x1p63},
            {"9223372036854775808", 0x1p63},
            {"18446744073709549568", 0x1p64 - 2048},
        };
        for (const auto& [text, expected] : cases) {
            NJson::TJsonValue json;
            UNIT_ASSERT_C(NJson::ReadJsonTree(text, &json), text);
            TMemoryPool pool(256);
            TCell cell;
            TString error;
            UNIT_ASSERT_C(MakeCell(cell, json, NScheme::TTypeInfo(NScheme::NTypeIds::Double), pool, error), text << ": " << error);
            UNIT_ASSERT_VALUES_EQUAL_C(cell.AsValue<double>(), expected, text);
        }
    }

    Y_UNIT_TEST(RejectInexactIntegers) {
        for (const TStringBuf text : {"9007199254740993", "-9007199254740993", "9223372036854775807", "18446744073709551615"}) {
            NJson::TJsonValue json;
            UNIT_ASSERT_C(NJson::ReadJsonTree(text, &json), text);
            TMemoryPool pool(256);
            TCell cell;
            TString error;
            UNIT_ASSERT_C(!MakeCell(cell, json, NScheme::TTypeInfo(NScheme::NTypeIds::Double), pool, error), text);
        }
    }
}

} // namespace NKikimr::NFormats
