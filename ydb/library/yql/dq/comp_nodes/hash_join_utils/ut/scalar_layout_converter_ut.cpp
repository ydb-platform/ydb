#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/block_layout_converter.h>
#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/scalar_layout_converter.h>

#include <library/cpp/testing/unittest/registar.h>

#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_program_builder.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_pack.h>
#include <yql/essentials/minikql/computation/mkql_block_reader.h>
#include <yql/essentials/minikql/computation/mkql_value_builder.h>
#include <yql/essentials/public/decimal/yql_decimal.h>
#include <yql/essentials/public/udf/arrow/block_builder.h>
#include <yql/essentials/public/udf/arrow/memory_pool.h>

#include <util/generic/guid.h>
#include <util/generic/serialized_enum.h>
#include <util/system/unaligned_mem.h>

#include <cstring>

#include "scalar_layout_converter_test_enums.h"
#include "scalar_layout_converter_utils.h"
using namespace NYql::NUdf;
using namespace NKikimr;
using namespace NKikimr::NMiniKQL;

constexpr int TestSize = 128;

namespace {

constexpr ui8 DecimalPrecision = 22;
constexpr ui8 DecimalScale = 9;

NKikimr::NMiniKQL::TType* MakeFixedSizeScalarType(TProgramBuilder& builder, EFixedSizeScalarType type, bool optional) {
    NKikimr::NMiniKQL::TType* dataType = nullptr;
    switch (type) {
        case EFixedSizeScalarType::INT64:
            dataType = builder.NewDataType(NUdf::EDataSlot::Int64, false);
            break;
        case EFixedSizeScalarType::UUID:
            dataType = builder.NewDataType(NUdf::EDataSlot::Uuid, false);
            break;
        case EFixedSizeScalarType::DECIMAL:
            dataType = builder.NewDecimalType(DecimalPrecision, DecimalScale);
            break;
    }

    return optional ? builder.NewOptionalType(dataType) : dataType;
}

TGUID MakeTestGuid(ui8 byte) {
    TGUID guid;
    std::memset(&guid, byte, sizeof(guid));
    return guid;
}

NYql::NUdf::TUnboxedValue MakeFixedSizeTestValue(EFixedSizeScalarType type, size_t index) {
    switch (type) {
        case EFixedSizeScalarType::INT64:
            return NYql::NUdf::TUnboxedValuePod(static_cast<i64>(index));
        case EFixedSizeScalarType::UUID: {
            const auto guid = MakeTestGuid(static_cast<ui8>(index));
            return MakeString(NUdf::TStringRef(reinterpret_cast<const char*>(&guid), sizeof(TGUID)));
        }
        case EFixedSizeScalarType::DECIMAL:
            return NYql::NUdf::TUnboxedValuePod(static_cast<NYql::NDecimal::TInt128>(index));
    }
}

void AssertFixedSizeValuesEqual(EFixedSizeScalarType type, const NYql::NUdf::TUnboxedValue& actual, const NYql::NUdf::TUnboxedValue& expected) {
    switch (type) {
        case EFixedSizeScalarType::INT64:
            UNIT_ASSERT(actual.Get<i64>() == expected.Get<i64>());
            return;
        case EFixedSizeScalarType::UUID: {
            const auto actualRef = actual.AsStringRef();
            const auto expectedRef = expected.AsStringRef();
            UNIT_ASSERT(actualRef.Size() == sizeof(TGUID));
            UNIT_ASSERT(expectedRef.Size() == sizeof(TGUID));
            UNIT_ASSERT(std::memcmp(actualRef.Data(), expectedRef.Data(), sizeof(TGUID)) == 0);
            return;
        }
        case EFixedSizeScalarType::DECIMAL:
            UNIT_ASSERT(actual.GetInt128() == expected.GetInt128());
            return;
    }
}

} // namespace

Y_UNIT_TEST_SUITE(TScalarLayoutConverterTest) {
    Y_UNIT_TEST(TestCompositeLayoutCompatibility) {
        TScalarLayoutConverterTestData data;
        auto& pb = data.PgmBuilder;
        auto* number = pb.NewDataType(NUdf::EDataSlot::Int64);
        auto* text = pb.NewDataType(NUdf::EDataSlot::String);
        auto* tz = pb.NewDataType(NUdf::EDataSlot::TzDatetime);
        auto* record = pb.NewStructType({{"a", text}, {"b", number}});
        auto* tuple = pb.NewTupleType({record, tz, pb.NewOptionalType(number)});
        auto* key = pb.NewOptionalType(pb.NewOptionalType(tuple));
        auto* payload = pb.NewOptionalType(number);
        const TVector<NMiniKQL::TType*> types{key, payload};
        using ERole = NPackedTuple::EColumnRole;
        const TVector<ERole> roles{ERole::Key, ERole::Payload};

        auto array = [&](TVector<NUdf::TUnboxedValue> fields) -> NUdf::TUnboxedValue {
            return data.HolderFactory.RangeAsArray(fields.begin(), fields.end());
        };
        auto date = NUdf::TUnboxedValuePod(ui32(123));
        date.SetTimezoneId(7);
        const NUdf::TUnboxedValue n = NUdf::TUnboxedValuePod(i64(42));
        const auto item = array({MakeString(TString(100, 'x')), n});
        const TVector<NUdf::TUnboxedValue> keys = {
            {}, NUdf::TUnboxedValuePod().MakeOptional(), array({item, date, {}}), array({item, date, n})};
        constexpr ui32 count = 17;
        TVector<NUdf::TUnboxedValue> input;
        for (ui32 i = 0; i < count; ++i) {
            input.push_back(keys[i % keys.size()]);
            input.push_back(i % 2 ? NUdf::TUnboxedValue() : n);
        }

        NMiniKQL::TTypeInfoHelper helper;
        auto* pool = GetYqlMemoryPool();
        auto scalar = MakeScalarLayoutConverter(helper, types, roles, data.HolderFactory);
        auto block = MakeBlockLayoutConverter(helper, types, roles, pool);
        UNIT_ASSERT_VALUES_EQUAL(scalar->GetTupleLayout()->OrigColumns.size(), block->GetTupleLayout()->OrigColumns.size());
        UNIT_ASSERT_VALUES_EQUAL(scalar->GetTupleLayout()->TotalRowSize, block->GetTupleLayout()->TotalRowSize);

        TPackResult fromScalar, fromBlock;
        scalar->PackBatch(input.data(), count, fromScalar);
        TVector<arrow::Datum> blocks;
        block->Unpack(fromScalar, blocks);
        TDefaultValueBuilder builder(data.HolderFactory);
        TVector<arrow::Datum> original;
        for (size_t col = 0; col < types.size(); ++col) {
            auto reader = MakeBlockReader(helper, types[col]);
            auto converter = MakeBlockItemConverter(helper, types[col], builder.GetPgBuilder());
            auto comparator = NMiniKQL::TBlockTypeHelper().MakeComparator(types[col]);
            auto column = MakeArrayBuilder(helper, types[col], *pool, count, nullptr);
            for (ui32 row = 0; row < count; ++row) {
                auto expected = converter->MakeItem(input[row * types.size() + col]);
                UNIT_ASSERT_C(comparator->Equals(expected, reader->GetItem(*blocks[col].array(), row)), "row " << row);
                column->Add(expected);
            }
            original.push_back(column->Build(true));
        }
        block->Pack(original, fromBlock);
        TVector<NUdf::TUnboxedValue> output(input.size());
        scalar->UnpackBatch(fromBlock, output.data());
        TValuePacker packer(false, key);
        const auto* layout = block->GetTupleLayout();
        for (ui32 row = 0; row < count; ++row) {
            const auto* lhs = fromScalar.PackedTuples.data() + row * layout->TotalRowSize;
            const auto* rhs = fromBlock.PackedTuples.data() + row * layout->TotalRowSize;
            UNIT_ASSERT_VALUES_EQUAL_C(std::memcmp(lhs + layout->BitmaskOffset, rhs + layout->BitmaskOffset,
                                                   layout->BitmaskSize), 0, "row " << row);
            const bool matches = row % keys.size() == 3;
            if (matches) {
                UNIT_ASSERT_VALUES_EQUAL(ReadUnaligned<ui32>(lhs), ReadUnaligned<ui32>(rhs));
            }
            UNIT_ASSERT_VALUES_EQUAL(layout->KeysEqual(lhs, fromScalar.Overflow.data(), rhs, fromBlock.Overflow.data()), matches);
            const size_t i = row * types.size();
            UNIT_ASSERT_VALUES_EQUAL(TString(packer.Pack(input[i])), TString(packer.Pack(output[i])));
            UNIT_ASSERT_VALUES_EQUAL(bool(input[i + 1]), bool(output[i + 1]));
            if (input[i + 1]) {
                UNIT_ASSERT_VALUES_EQUAL(input[i + 1].Get<i64>(), output[i + 1].Get<i64>());
            }
        }
    }

    Y_UNIT_TEST(TestSingularLayoutCompatibility) {
        TScalarLayoutConverterTestData data;
        auto& pb = data.PgmBuilder;
        auto* voidType = data.Env.GetTypeOfVoidLazy();
        auto* list = data.Env.GetTypeOfEmptyListLazy();
        auto* dict = data.Env.GetTypeOfEmptyDictLazy();
        const TVector<NMiniKQL::TType*> types{
            voidType, list, dict, pb.NewOptionalType(voidType), pb.NewOptionalType(list),
            pb.NewOptionalType(dict), pb.NewDataType(NUdf::EDataSlot::Int64)};
        const auto roles = MakeColumnRoles(types.size(), TVector<ui32>{0, 1, 3, 4});
        NMiniKQL::TTypeInfoHelper helper;
        auto scalar = MakeScalarLayoutConverter(helper, types, roles, data.HolderFactory);
        auto block = MakeBlockLayoutConverter(helper, types, roles, GetYqlMemoryPool());
        UNIT_ASSERT_VALUES_EQUAL(scalar->GetTupleLayout()->TotalRowSize, block->GetTupleLayout()->TotalRowSize);
        UNIT_ASSERT_VALUES_EQUAL(scalar->GetTupleLayout()->OrigColumns.size(), block->GetTupleLayout()->OrigColumns.size());

        const NUdf::TUnboxedValue empty = data.HolderFactory.GetEmptyContainerLazy();
        const NUdf::TUnboxedValue unit = NUdf::TUnboxedValuePod::Void();
        const TVector<NUdf::TUnboxedValue> input{
            unit, empty, empty, unit, empty, empty, NUdf::TUnboxedValuePod(i64(42)),
            unit, empty, empty, {}, {}, {}, NUdf::TUnboxedValuePod(i64(43))};
        TPackResult fromScalar, fromBlock;
        scalar->PackBatch(input.data(), 2, fromScalar);
        TVector<arrow::Datum> blocks;
        block->Unpack(fromScalar, blocks);
        block->Pack(blocks, fromBlock);
        TVector<NUdf::TUnboxedValue> output(input.size());
        scalar->UnpackBatch(fromBlock, output.data());
        for (size_t i = 0; i < input.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(bool(output[i]), bool(input[i]), "item " << i);
        }
        UNIT_ASSERT_VALUES_EQUAL(output[1].GetListLength(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(output[2].GetDictLength(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(output[4].GetListLength(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(output[5].GetDictLength(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(output[6].Get<i64>(), 42);
        UNIT_ASSERT_VALUES_EQUAL(output.back().Get<i64>(), 43);
    }

    Y_UNIT_TEST(TestNestedSerializedColumns) {
        TScalarLayoutConverterTestData data;
        auto& pb = data.PgmBuilder;
        auto* number = pb.NewDataType(NUdf::EDataSlot::Int64);
        const TVector<NMiniKQL::TType*> fields{
            pb.NewListType(number), pb.NewDictType(number, number, false),
            pb.NewVariantType(pb.NewTupleType({number, number}))};
        const TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Payload};
        NMiniKQL::TTypeInfoHelper helper;
        for (auto* field : fields) {
            auto* record = pb.NewStructType({{"items", field}});
            auto* type = pb.NewOptionalType(pb.NewTupleType({number, record}));
            UNIT_ASSERT_EXCEPTION_CONTAINS(MakeBlockLayoutConverter(helper, {type}, roles, GetYqlMemoryPool()),
                                           yexception, "Unsupported block hash join column type");
        }
    }

    Y_UNIT_TEST(TestFixedSize) {
        TScalarLayoutConverterTestData data;

        const auto int64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, false);
        TVector<NKikimr::NMiniKQL::TType*> types{int64Type};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data
        TVector<NYql::NUdf::TUnboxedValue> testValues;
        for (size_t i = 0; i < TestSize; i++) {
            testValues.push_back(NYql::NUdf::TUnboxedValuePod(static_cast<i64>(i)));
        }

        // Pack all values
        TPackResult packRes;
        for (size_t i = 0; i < TestSize; i++) {
            converter->Pack(testValues.data() + i, packRes);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, TestSize, "Expected all tuples to be packed");

        // Unpack and verify
        for (size_t i = 0; i < TestSize; i++) {
            NYql::NUdf::TUnboxedValue unpacked[1];
            converter->Unpack(packRes, i, unpacked);
            UNIT_ASSERT_VALUES_EQUAL_C(unpacked[0].Get<i64>(), testValues[i].Get<i64>(), 
                "Expected the same value after pack/unpack");
        }
    }

    Y_UNIT_TEST(TestMultipleFixedSize) {
        TScalarLayoutConverterTestData data;

        const auto int64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, false);
        TVector<NKikimr::NMiniKQL::TType*> types{int64Type, int64Type, int64Type, int64Type};
        TVector<NPackedTuple::EColumnRole> roles{
            NPackedTuple::EColumnRole::Key, NPackedTuple::EColumnRole::Key,
            NPackedTuple::EColumnRole::Payload, NPackedTuple::EColumnRole::Payload};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data
        TVector<TVector<NYql::NUdf::TUnboxedValue>> testValues;
        for (size_t i = 0; i < TestSize; i++) {
            TVector<NYql::NUdf::TUnboxedValue> tuple;
            for (size_t j = 0; j < types.size(); j++) {
                tuple.push_back(NYql::NUdf::TUnboxedValuePod(static_cast<i64>(i + j * 1000)));
            }
            testValues.push_back(tuple);
        }

        // Pack all values
        TPackResult packRes;
        for (size_t i = 0; i < TestSize; i++) {
            converter->Pack(testValues[i].data(), packRes);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, TestSize, "Expected all tuples to be packed");

        // Unpack and verify
        for (size_t i = 0; i < TestSize; i++) {
            NYql::NUdf::TUnboxedValue unpacked[4];
            converter->Unpack(packRes, i, unpacked);
            for (size_t j = 0; j < types.size(); j++) {
                UNIT_ASSERT_VALUES_EQUAL_C(unpacked[j].Get<i64>(), testValues[i][j].Get<i64>(), 
                    "Expected the same value after pack/unpack");
            }
        }
    }

    Y_UNIT_TEST(TestString) {
        TScalarLayoutConverterTestData data;

        const auto stringType = data.PgmBuilder.NewDataType(NUdf::EDataSlot::String, false);
        TVector<NKikimr::NMiniKQL::TType*> types{stringType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data
        TVector<NYql::NUdf::TUnboxedValue> testValues;
        TVector<TString> testStrings;
        for (size_t i = 0; i < TestSize; i++) {
            TString str;
            for (size_t j = 0; j <= i; j++) {
                str += static_cast<char>('a' + (j % 26));
            }
            testStrings.push_back(str);
            testValues.push_back(MakeString(NUdf::TStringRef(str)));
        }

        // Pack all values
        TPackResult packRes;
        for (size_t i = 0; i < TestSize; i++) {
            converter->Pack(testValues.data() + i, packRes);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, TestSize, "Expected all tuples to be packed");

        // Unpack and verify
        for (size_t i = 0; i < TestSize; i++) {
            NYql::NUdf::TUnboxedValue unpacked[1];
            converter->Unpack(packRes, i, unpacked);
            auto unpackedStr = unpacked[0].AsStringRef();
            UNIT_ASSERT_VALUES_EQUAL_C(TString(unpackedStr), testStrings[i], 
                "Expected the same string after pack/unpack");
        }
    }

    Y_UNIT_TEST(TestMixedTypes) {
        TScalarLayoutConverterTestData data;

        const auto int64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, false);
        const auto stringType = data.PgmBuilder.NewDataType(NUdf::EDataSlot::String, false);
        TVector<NKikimr::NMiniKQL::TType*> types{int64Type, stringType, int64Type, stringType};
        TVector<NPackedTuple::EColumnRole> roles{
            NPackedTuple::EColumnRole::Key, NPackedTuple::EColumnRole::Key,
            NPackedTuple::EColumnRole::Payload, NPackedTuple::EColumnRole::Payload};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data
        TVector<TVector<NYql::NUdf::TUnboxedValue>> testValues;
        TVector<TVector<TString>> testStrings;
        for (size_t i = 0; i < TestSize; i++) {
            TVector<NYql::NUdf::TUnboxedValue> tuple;
            TVector<TString> strings;
            
            tuple.push_back(NYql::NUdf::TUnboxedValuePod(static_cast<i64>(i)));
            
            TString str1;
            for (size_t k = 0; k <= i % 20; k++) {
                str1 += static_cast<char>('a' + (k % 26));
            }
            strings.push_back(str1);
            tuple.push_back(MakeString(NUdf::TStringRef(str1)));
            
            tuple.push_back(NYql::NUdf::TUnboxedValuePod(static_cast<i64>(i * 2)));
            
            TString str2;
            for (size_t k = 0; k <= i % 15; k++) {
                str2 += static_cast<char>('A' + (k % 26));
            }
            strings.push_back(str2);
            tuple.push_back(MakeString(NUdf::TStringRef(str2)));
            
            testStrings.push_back(strings);
            testValues.push_back(tuple);
        }

        // Pack all values
        TPackResult packRes;
        for (size_t i = 0; i < TestSize; i++) {
            converter->Pack(testValues[i].data(), packRes);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, TestSize, "Expected all tuples to be packed");

        // Unpack and verify
        for (size_t i = 0; i < TestSize; i++) {
            NYql::NUdf::TUnboxedValue unpacked[4];
            converter->Unpack(packRes, i, unpacked);
            
            UNIT_ASSERT_VALUES_EQUAL_C(unpacked[0].Get<i64>(), testValues[i][0].Get<i64>(), 
                "Expected the same int value after pack/unpack");
            
            auto unpackedStr1 = unpacked[1].AsStringRef();
            UNIT_ASSERT_VALUES_EQUAL_C(TString(unpackedStr1), testStrings[i][0], 
                "Expected the same string after pack/unpack");
            
            UNIT_ASSERT_VALUES_EQUAL_C(unpacked[2].Get<i64>(), testValues[i][2].Get<i64>(), 
                "Expected the same int value after pack/unpack");
            
            auto unpackedStr2 = unpacked[3].AsStringRef();
            UNIT_ASSERT_VALUES_EQUAL_C(TString(unpackedStr2), testStrings[i][1], 
                "Expected the same string after pack/unpack");
        }
    }

    Y_UNIT_TEST(TestOptional) {
        TScalarLayoutConverterTestData data;

        const auto optionalInt64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, true);
        TVector<NKikimr::NMiniKQL::TType*> types{optionalInt64Type};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data with nulls
        TVector<NYql::NUdf::TUnboxedValue> testValues;
        for (size_t i = 0; i < TestSize; i++) {
            if (i % 2 == 0) {
                testValues.push_back(NYql::NUdf::TUnboxedValuePod(static_cast<i64>(i)));
            } else {
                testValues.push_back(NYql::NUdf::TUnboxedValuePod()); // null
            }
        }

        // Pack all values
        TPackResult packRes;
        for (size_t i = 0; i < TestSize; i++) {
            converter->Pack(testValues.data() + i, packRes);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, TestSize, "Expected all tuples to be packed");

        // Unpack and verify
        for (size_t i = 0; i < TestSize; i++) {
            NYql::NUdf::TUnboxedValue unpacked[1];
            converter->Unpack(packRes, i, unpacked);
            
            bool expectedHasValue = (i % 2 == 0);
            bool actualHasValue = unpacked[0].HasValue();
            UNIT_ASSERT_VALUES_EQUAL_C(actualHasValue, expectedHasValue, 
                "Expected the same optionality after pack/unpack");
            
            if (expectedHasValue) {
                UNIT_ASSERT_VALUES_EQUAL_C(unpacked[0].Get<i64>(), testValues[i].Get<i64>(), 
                    "Expected the same value after pack/unpack");
            }
        }
    }

    Y_UNIT_TEST(TestOptionalString) {
        TScalarLayoutConverterTestData data;

        const auto optionalStringType = data.PgmBuilder.NewDataType(NUdf::EDataSlot::String, true);
        TVector<NKikimr::NMiniKQL::TType*> types{optionalStringType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data
        TVector<NYql::NUdf::TUnboxedValue> testValues;
        TVector<TMaybe<TString>> testStrings;
        for (size_t i = 0; i < TestSize; i++) {
            if (i % 3 == 0) {
                testStrings.push_back(Nothing());
                testValues.push_back(NYql::NUdf::TUnboxedValuePod()); // null
            } else {
                TString str;
                for (size_t j = 0; j <= i % 10; j++) {
                    str += static_cast<char>('a' + (j % 26));
                }
                testStrings.push_back(str);
                testValues.push_back(MakeString(NUdf::TStringRef(str)));
            }
        }

        // Pack all values
        TPackResult packRes;
        for (size_t i = 0; i < TestSize; i++) {
            converter->Pack(testValues.data() + i, packRes);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, TestSize, "Expected all tuples to be packed");

        // Unpack and verify
        for (size_t i = 0; i < TestSize; i++) {
            NYql::NUdf::TUnboxedValue unpacked[1];
            converter->Unpack(packRes, i, unpacked);
            
            bool expectedHasValue = testStrings[i].Defined();
            bool actualHasValue = unpacked[0].HasValue();
            UNIT_ASSERT_VALUES_EQUAL_C(actualHasValue, expectedHasValue, 
                "Expected the same optionality after pack/unpack");
            
            if (expectedHasValue) {
                auto unpackedStr = unpacked[0].AsStringRef();
                UNIT_ASSERT_VALUES_EQUAL_C(TString(unpackedStr), *testStrings[i], 
                    "Expected the same string after pack/unpack");
            }
        }
    }

    Y_UNIT_TEST(TestEmptyStrings) {
        TScalarLayoutConverterTestData data;

        const auto stringType = data.PgmBuilder.NewDataType(NUdf::EDataSlot::String, false);
        TVector<NKikimr::NMiniKQL::TType*> types{stringType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data with empty strings
        TVector<NYql::NUdf::TUnboxedValue> testValues;
        for (size_t i = 0; i < TestSize; i++) {
            testValues.push_back(MakeString(NUdf::TStringRef("", 0)));
        }

        // Pack all values
        TPackResult packRes;
        for (size_t i = 0; i < TestSize; i++) {
            converter->Pack(testValues.data() + i, packRes);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, TestSize, "Expected all tuples to be packed");

        // Unpack and verify
        for (size_t i = 0; i < TestSize; i++) {
            NYql::NUdf::TUnboxedValue unpacked[1];
            converter->Unpack(packRes, i, unpacked);
            auto unpackedStr = unpacked[0].AsStringRef();
            UNIT_ASSERT_VALUES_EQUAL_C(unpackedStr.Size(), 0, 
                "Expected empty string after pack/unpack");
        }
    }

    Y_UNIT_TEST(TestLargeStrings) {
        TScalarLayoutConverterTestData data;

        const auto stringType = data.PgmBuilder.NewDataType(NUdf::EDataSlot::String, false);
        TVector<NKikimr::NMiniKQL::TType*> types{stringType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data with large strings (trigger overflow)
        constexpr size_t LargeSize = 256; // Larger than inline threshold
        TVector<NYql::NUdf::TUnboxedValue> testValues;
        TVector<TString> testStrings;
        for (size_t i = 0; i < 32; i++) {
            TString str;
            str.reserve(LargeSize);
            for (size_t j = 0; j < LargeSize; j++) {
                str += static_cast<char>('a' + ((i + j) % 26));
            }
            testStrings.push_back(str);
            testValues.push_back(MakeString(NUdf::TStringRef(str)));
        }

        // Pack all values
        TPackResult packRes;
        for (size_t i = 0; i < testValues.size(); i++) {
            converter->Pack(testValues.data() + i, packRes);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, testValues.size(), "Expected all tuples to be packed");
        UNIT_ASSERT_C(packRes.Overflow.size() > 0, "Expected overflow buffer to be used");

        // Unpack and verify
        for (size_t i = 0; i < testValues.size(); i++) {
            NYql::NUdf::TUnboxedValue unpacked[1];
            converter->Unpack(packRes, i, unpacked);
            auto unpackedStr = unpacked[0].AsStringRef();
            UNIT_ASSERT_VALUES_EQUAL_C(TString(unpackedStr), testStrings[i], 
                "Expected the same large string after pack/unpack");
        }
    }

    Y_UNIT_TEST(TestBatchPackFixedSize) {
        TScalarLayoutConverterTestData data;

        const auto int64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, false);
        TVector<NKikimr::NMiniKQL::TType*> types{int64Type};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data as flat array
        constexpr ui32 numTuples = TestSize;
        TVector<NYql::NUdf::TUnboxedValue> testValues;
        testValues.reserve(numTuples);
        for (size_t i = 0; i < numTuples; i++) {
            testValues.push_back(NYql::NUdf::TUnboxedValuePod(static_cast<i64>(i)));
        }

        // Pack all values using batch method
        TPackResult packRes;
        converter->PackBatch(testValues.data(), numTuples, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, numTuples, "Expected all tuples to be packed");

        // Unpack and verify
        for (size_t i = 0; i < numTuples; i++) {
            NYql::NUdf::TUnboxedValue unpacked[1];
            converter->Unpack(packRes, i, unpacked);
            UNIT_ASSERT_VALUES_EQUAL_C(unpacked[0].Get<i64>(), testValues[i].Get<i64>(), 
                "Expected the same value after batch pack/unpack");
        }
    }

    Y_UNIT_TEST(TestBatchPackMultipleColumns) {
        TScalarLayoutConverterTestData data;

        const auto int64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, false);
        TVector<NKikimr::NMiniKQL::TType*> types{int64Type, int64Type, int64Type};
        TVector<NPackedTuple::EColumnRole> roles{
            NPackedTuple::EColumnRole::Key, 
            NPackedTuple::EColumnRole::Key,
            NPackedTuple::EColumnRole::Payload};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data as flat array
        constexpr ui32 numTuples = 64;
        const ui32 numColumns = types.size();
        TVector<NYql::NUdf::TUnboxedValue> testValues;
        testValues.reserve(numTuples * numColumns);
        
        for (ui32 i = 0; i < numTuples; i++) {
            for (ui32 j = 0; j < numColumns; j++) {
                testValues.push_back(NYql::NUdf::TUnboxedValuePod(static_cast<i64>(i * 100 + j)));
            }
        }

        // Pack using batch method
        TPackResult packRes;
        converter->PackBatch(testValues.data(), numTuples, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, numTuples, "Expected all tuples to be packed");

        // Unpack and verify
        for (ui32 i = 0; i < numTuples; i++) {
            NYql::NUdf::TUnboxedValue unpacked[numColumns];
            converter->Unpack(packRes, i, unpacked);
            for (ui32 j = 0; j < numColumns; j++) {
                UNIT_ASSERT_VALUES_EQUAL_C(unpacked[j].Get<i64>(), 
                    testValues[i * numColumns + j].Get<i64>(), 
                    "Expected the same value after batch pack/unpack");
            }
        }
    }

    Y_UNIT_TEST(TestBatchPackStrings) {
        TScalarLayoutConverterTestData data;

        const auto stringType = data.PgmBuilder.NewDataType(NUdf::EDataSlot::String, false);
        TVector<NKikimr::NMiniKQL::TType*> types{stringType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data
        constexpr ui32 numTuples = 64;
        TVector<NYql::NUdf::TUnboxedValue> testValues;
        TVector<TString> testStrings;
        testValues.reserve(numTuples);
        testStrings.reserve(numTuples);
        
        for (size_t i = 0; i < numTuples; i++) {
            TString str;
            for (size_t j = 0; j <= i % 15; j++) {
                str += static_cast<char>('a' + (j % 26));
            }
            testStrings.push_back(str);
            testValues.push_back(MakeString(NUdf::TStringRef(str)));
        }

        // Pack using batch method
        TPackResult packRes;
        converter->PackBatch(testValues.data(), numTuples, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, numTuples, "Expected all tuples to be packed");

        // Unpack and verify
        for (size_t i = 0; i < numTuples; i++) {
            NYql::NUdf::TUnboxedValue unpacked[1];
            converter->Unpack(packRes, i, unpacked);
            auto unpackedStr = unpacked[0].AsStringRef();
            UNIT_ASSERT_VALUES_EQUAL_C(TString(unpackedStr), testStrings[i], 
                "Expected the same string after batch pack/unpack");
        }
    }

    Y_UNIT_TEST(TestBatchPackMixedTypes) {
        TScalarLayoutConverterTestData data;

        const auto int64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, false);
        const auto stringType = data.PgmBuilder.NewDataType(NUdf::EDataSlot::String, false);
        TVector<NKikimr::NMiniKQL::TType*> types{int64Type, stringType, int64Type};
        TVector<NPackedTuple::EColumnRole> roles{
            NPackedTuple::EColumnRole::Key, 
            NPackedTuple::EColumnRole::Key,
            NPackedTuple::EColumnRole::Payload};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data
        constexpr ui32 numTuples = 64;
        const ui32 numColumns = types.size();
        TVector<NYql::NUdf::TUnboxedValue> testValues;
        TVector<TString> testStrings;
        testValues.reserve(numTuples * numColumns);
        testStrings.reserve(numTuples);
        
        for (ui32 i = 0; i < numTuples; i++) {
            // Column 0: int64
            testValues.push_back(NYql::NUdf::TUnboxedValuePod(static_cast<i64>(i)));
            
            // Column 1: string
            TString str;
            for (size_t j = 0; j <= i % 10; j++) {
                str += static_cast<char>('a' + (j % 26));
            }
            testStrings.push_back(str);
            testValues.push_back(MakeString(NUdf::TStringRef(str)));
            
            // Column 2: int64
            testValues.push_back(NYql::NUdf::TUnboxedValuePod(static_cast<i64>(i * 2)));
        }

        // Pack using batch method
        TPackResult packRes;
        converter->PackBatch(testValues.data(), numTuples, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, numTuples, "Expected all tuples to be packed");

        // Unpack and verify
        for (ui32 i = 0; i < numTuples; i++) {
            NYql::NUdf::TUnboxedValue unpacked[numColumns];
            converter->Unpack(packRes, i, unpacked);
            
            UNIT_ASSERT_VALUES_EQUAL_C(unpacked[0].Get<i64>(), 
                testValues[i * numColumns].Get<i64>(), 
                "Expected the same int value after batch pack/unpack");
            
            auto unpackedStr = unpacked[1].AsStringRef();
            UNIT_ASSERT_VALUES_EQUAL_C(TString(unpackedStr), testStrings[i], 
                "Expected the same string after batch pack/unpack");
            
            UNIT_ASSERT_VALUES_EQUAL_C(unpacked[2].Get<i64>(), 
                testValues[i * numColumns + 2].Get<i64>(), 
                    "Expected the same int value after batch pack/unpack");
        }
    }

    Y_UNIT_TEST(TestBucketPack) {
        TScalarLayoutConverterTestData data;

        const auto int64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, false);
        TVector<NKikimr::NMiniKQL::TType*> types{int64Type, int64Type};
        TVector<NPackedTuple::EColumnRole> roles{
            NPackedTuple::EColumnRole::Key,  // First column is key - will be used for bucketing
            NPackedTuple::EColumnRole::Payload};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        // Create test data
        constexpr ui32 numTuples = 128;
        const ui32 numColumns = types.size();
        TVector<NYql::NUdf::TUnboxedValue> testValues;
        testValues.reserve(numTuples * numColumns);
        
        for (ui32 i = 0; i < numTuples; i++) {
            testValues.push_back(NYql::NUdf::TUnboxedValuePod(static_cast<i64>(i)));      // Key column
            testValues.push_back(NYql::NUdf::TUnboxedValuePod(static_cast<i64>(i * 10))); // Payload column
        }

        // Pack into buckets
        constexpr ui32 bucketsLogNum = 4;  // 16 buckets
        constexpr ui32 numBuckets = 1u << bucketsLogNum;
        std::array<TPackResult, numBuckets> packResults;
        
        converter->BucketPack(testValues.data(), numTuples, packResults.data(), bucketsLogNum);

        // Verify that all tuples are distributed across buckets
        ui32 totalTuples = 0;
        for (ui32 bucketIdx = 0; bucketIdx < numBuckets; ++bucketIdx) {
            totalTuples += packResults[bucketIdx].NTuples;
        }
        UNIT_ASSERT_VALUES_EQUAL_C(totalTuples, numTuples, "All tuples should be distributed across buckets");

        // Verify each bucket separately
        for (ui32 bucketIdx = 0; bucketIdx < numBuckets; ++bucketIdx) {
            const auto& packRes = packResults[bucketIdx];
            
            // Unpack all tuples from this bucket
            for (ui32 tupleIdx = 0; tupleIdx < static_cast<ui32>(packRes.NTuples); ++tupleIdx) {
                NYql::NUdf::TUnboxedValue unpacked[2];
                converter->Unpack(packRes, tupleIdx, unpacked);
                
                // Verify values are valid (not garbage)
                i64 key = unpacked[0].Get<i64>();
                i64 payload = unpacked[1].Get<i64>();
                
                UNIT_ASSERT_C(key >= 0 && key < static_cast<i64>(numTuples),
                    "Bucket " << bucketIdx << ", tuple " << tupleIdx << ": key=" << key << " out of range");
                
                // Verify payload matches key relationship
                i64 expectedPayload = key * 10;
                UNIT_ASSERT_VALUES_EQUAL_C(payload, expectedPayload,
                    "Bucket " << bucketIdx << ", tuple " << tupleIdx << ": payload mismatch");
            }
        }
    }

    Y_UNIT_TEST(TestFixedSizePackUnpack, EFixedSizeScalarType, EFixedSizePackMode) {
        const auto scalarType = Arg<0>();
        const auto packMode = Arg<1>();

        TScalarLayoutConverterTestData data;
        const auto mkqlType = MakeFixedSizeScalarType(data.PgmBuilder, scalarType, false);
        TVector<NKikimr::NMiniKQL::TType*> types{mkqlType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        TVector<NYql::NUdf::TUnboxedValue> testValues;
        testValues.reserve(TestSize);
        for (size_t i = 0; i < TestSize; ++i) {
            testValues.push_back(MakeFixedSizeTestValue(scalarType, i));
        }

        TPackResult packRes;
        if (packMode == EFixedSizePackMode::SINGLE) {
            for (size_t i = 0; i < TestSize; ++i) {
                converter->Pack(testValues.data() + i, packRes);
            }
        } else {
            converter->PackBatch(testValues.data(), TestSize, packRes);
        }

        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, TestSize, "Expected all tuples to be packed");

        for (size_t i = 0; i < TestSize; ++i) {
            NYql::NUdf::TUnboxedValue unpacked[1];
            converter->Unpack(packRes, i, unpacked);
            AssertFixedSizeValuesEqual(scalarType, unpacked[0], testValues[i]);
        }
    }

    Y_UNIT_TEST(TestFixedSizeOptional, EFixedSizeScalarType) {
        const auto scalarType = Arg<0>();

        TScalarLayoutConverterTestData data;
        const auto mkqlType = MakeFixedSizeScalarType(data.PgmBuilder, scalarType, true);
        TVector<NKikimr::NMiniKQL::TType*> types{mkqlType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        TVector<NYql::NUdf::TUnboxedValue> testValues;
        for (size_t i = 0; i < TestSize; ++i) {
            if (i % 2 == 0) {
                testValues.push_back(MakeFixedSizeTestValue(scalarType, i));
            } else {
                testValues.push_back(NYql::NUdf::TUnboxedValuePod());
            }
        }

        TPackResult packRes;
        for (size_t i = 0; i < TestSize; ++i) {
            converter->Pack(testValues.data() + i, packRes);
        }

        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, TestSize, "Expected all tuples to be packed");

        for (size_t i = 0; i < TestSize; ++i) {
            NYql::NUdf::TUnboxedValue unpacked[1];
            converter->Unpack(packRes, i, unpacked);

            const bool expectedHasValue = (i % 2 == 0);
            UNIT_ASSERT_VALUES_EQUAL_C(unpacked[0].HasValue(), expectedHasValue,
                "Expected the same optionality after pack/unpack");

            if (expectedHasValue) {
                AssertFixedSizeValuesEqual(scalarType, unpacked[0], testValues[i]);
            }
        }
    }

    Y_UNIT_TEST(TestSingularNullKeyPackedAsNull) {
        TScalarLayoutConverterTestData data;

        auto* const nullType = data.Env.GetTypeOfNullLazy();
        TVector<NKikimr::NMiniKQL::TType*> types{nullType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        constexpr size_t testSize = 17;
        auto converter = MakeScalarLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.HolderFactory);

        NYql::NUdf::TUnboxedValue nullValue;
        TPackResult packRes;
        for (size_t i = 0; i < testSize; ++i) {
            converter->Pack(&nullValue, packRes);
        }
        UNIT_ASSERT_VALUES_EQUAL(packRes.NTuples, testSize);

        const auto* layout = converter->GetTupleLayout();
        UNIT_ASSERT_VALUES_EQUAL(layout->KeyColumnsNum, 1u);
        UNIT_ASSERT_VALUES_EQUAL(layout->Columns[0].DataSize, 0u);

        for (size_t row = 0; row < testSize; ++row) {
            const ui8* tuple = packRes.PackedTuples.data() + row * layout->TotalRowSize;
            const ui8 bit = (tuple[layout->BitmaskOffset] >> 0) & 1u;
            UNIT_ASSERT_VALUES_EQUAL_C(bit, 0u, "Null key column must be packed as NULL");

            NYql::NUdf::TUnboxedValue unpacked[1];
            converter->Unpack(packRes, row, unpacked);
            UNIT_ASSERT_C(!unpacked[0].HasValue(), "Unpack must restore Null, not Void");
        }

        const ui8* row0 = packRes.PackedTuples.data();
        const ui8* row1 = packRes.PackedTuples.data() + layout->TotalRowSize;
        UNIT_ASSERT_C(
            !layout->KeysEqual(row0, packRes.Overflow.data(), row1, packRes.Overflow.data()),
            "Null keys must not compare equal");
    }
}
