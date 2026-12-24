#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/block_layout_converter.h>

#include <library/cpp/testing/unittest/registar.h>

#include <arrow/util/bit_util.h>

#include <yql/essentials/public/udf/arrow/block_builder.h>
#include <yql/essentials/public/udf/arrow/block_reader.h>
#include <yql/essentials/public/udf/arrow/memory_pool.h>
#include <yql/essentials/public/udf/arrow/util.h>
#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_program_builder.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>

using namespace NYql::NUdf;
using namespace NKikimr;
using namespace NKikimr::NMiniKQL;

struct TBlockLayoutConverterTestData {
    TBlockLayoutConverterTestData()
        : FunctionRegistry(NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry()))
        , Alloc(__LOCATION__)
        , Env(Alloc)
        , PgmBuilder(Env, *FunctionRegistry)
        , MemInfo("Memory")
        , ArrowPool(GetYqlMemoryPool())
    {
    }

    TIntrusivePtr<NMiniKQL::IFunctionRegistry> FunctionRegistry;
    NMiniKQL::TScopedAlloc Alloc;
    NMiniKQL::TTypeEnvironment Env;
    NMiniKQL::TProgramBuilder PgmBuilder;
    NMiniKQL::TMemoryUsageHolder MemInfo;
    arrow::MemoryPool* const ArrowPool;
};

constexpr int TestSize = 128 * 3 * sizeof(i64);

Y_UNIT_TEST_SUITE(TBlockLayoutConverterTest) {
    Y_UNIT_TEST(TestFixedSize) {
        TBlockLayoutConverterTestData data;

        const auto int64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, false);
        TVector< NKikimr::NMiniKQL::TType*> types{int64Type};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        size_t itemSize = NMiniKQL::CalcMaxBlockItemSize(int64Type);
        size_t blockLen = NMiniKQL::CalcBlockLen(itemSize);
        Y_ENSURE(blockLen > 8);

        constexpr auto testSize = TestSize / sizeof(i64);

        auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), int64Type, *data.ArrowPool, blockLen, nullptr);
        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);

        for (size_t i = 0; i < testSize; i++) {
            builder->Add(TBlockItem(i));
        }
        auto datum = builder->Build(true);
        Y_ENSURE(datum.is_array());
        TVector<arrow::Datum> columns{datum};

        TPackResult packRes;
        converter->Pack(columns, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, testSize, "Expected the same dataset sizes after conversion");

        TVector<arrow::Datum> columnsAfterConversion;
        converter->Unpack(packRes, columnsAfterConversion);
        UNIT_ASSERT_VALUES_EQUAL_C(columnsAfterConversion.size(), 1, "Expected the one column after conversion");
        Y_ENSURE(columnsAfterConversion.front().is_array());

        const auto& columnBefore = columns.front().array();
        const auto& columnAfter = columnsAfterConversion.front().array();
        auto reader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), int64Type);

        for (size_t elemIdx = 0; elemIdx < testSize; elemIdx++) {
            TBlockItem lhs = reader->GetItem(*columnBefore, elemIdx);
            TBlockItem rhs = reader->GetItem(*columnAfter, elemIdx);
            UNIT_ASSERT_VALUES_EQUAL_C(lhs.Get<i64>(), rhs.Get<i64>(), "Expected the same data after conversion");
        }
    }

    Y_UNIT_TEST(TestMultipleFixedSize) {
        TBlockLayoutConverterTestData data;

        const auto int64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, false);
        TVector< NKikimr::NMiniKQL::TType*> types{int64Type, int64Type, int64Type, int64Type};
        TVector<NPackedTuple::EColumnRole> roles{
            NPackedTuple::EColumnRole::Key, NPackedTuple::EColumnRole::Key,
            NPackedTuple::EColumnRole::Payload, NPackedTuple::EColumnRole::Payload};

        size_t itemSize = 4 * NMiniKQL::CalcMaxBlockItemSize(int64Type);
        size_t blockLen = NMiniKQL::CalcBlockLen(itemSize);
        Y_ENSURE(blockLen > 8);

        constexpr auto testSize = TestSize / 4;

        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);
        TVector<arrow::Datum> columns;

        for (size_t i = 0; i < types.size(); ++i) {
            auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), int64Type, *data.ArrowPool, blockLen, nullptr);
            for (size_t j = 0; j < testSize; j++) {
                builder->Add(TBlockItem(i + j));
            }
            auto datum = builder->Build(true);
            columns.emplace_back(std::move(datum));
            Y_ENSURE(datum.is_array());
        }

        TPackResult packRes;
        converter->Pack(columns, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, testSize, "Expected the same dataset sizes after conversion");

        TVector<arrow::Datum> columnsAfterConversion;
        converter->Unpack(packRes, columnsAfterConversion);
        UNIT_ASSERT_VALUES_EQUAL_C(columnsAfterConversion.size(), columns.size(), "Expected same columns count after conversion");
        Y_ENSURE(columnsAfterConversion.front().is_array());

        for (size_t colIdx = 0; colIdx < columns.size(); ++colIdx) {
            const auto& columnBefore = columns[colIdx].array();
            const auto& columnAfter = columnsAfterConversion[colIdx].array();
            auto reader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), int64Type);

            for (size_t elemIdx = 0; elemIdx < testSize; elemIdx++) {
                TBlockItem lhs = reader->GetItem(*columnBefore, elemIdx);
                TBlockItem rhs = reader->GetItem(*columnAfter, elemIdx);
                UNIT_ASSERT_VALUES_EQUAL_C(lhs.Get<i64>(), rhs.Get<i64>(), "Expected the same data after conversion");
            }
        }
    }

    Y_UNIT_TEST(TestString) {
        TBlockLayoutConverterTestData data;

        const auto stringType = data.PgmBuilder.NewDataType(NUdf::EDataSlot::String, false);
        TVector< NKikimr::NMiniKQL::TType*> types{stringType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        size_t itemSize = NMiniKQL::CalcMaxBlockItemSize(stringType);
        size_t blockLen = NMiniKQL::CalcBlockLen(itemSize);
        Y_ENSURE(blockLen > 8);

        // To fit all strings into single block
        constexpr auto testSize = 512;

        auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), stringType, *data.ArrowPool, blockLen, nullptr);
        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);

        std::string testString;
        testString.resize(testSize);
        for (size_t i = 0; i < testSize; i++) {
            testString[i] = static_cast<char>(i);
            if (i % 2) {
                builder->Add(TBlockItem(TStringRef(testString.data(), i + 1)));
            } else {
                // Empty string
                builder->Add(TBlockItem(TStringRef()));
            }
        }
        auto datum = builder->Build(true);
        Y_ENSURE(datum.is_array());
        TVector<arrow::Datum> columns{datum};

        TPackResult packRes;
        converter->Pack(columns, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, testSize, "Expected the same dataset sizes after conversion");

        TVector<arrow::Datum> columnsAfterConversion;
        converter->Unpack(packRes, columnsAfterConversion);
        UNIT_ASSERT_VALUES_EQUAL_C(columnsAfterConversion.size(), 1, "Expected the one column after conversion");
        Y_ENSURE(columnsAfterConversion.front().is_array());

        const auto& columnBefore = columns.front().array();
        const auto& columnAfter = columnsAfterConversion.front().array();
        auto reader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), stringType);

        for (size_t elemIdx = 0; elemIdx < testSize; elemIdx++) {
            TBlockItem lhs = reader->GetItem(*columnBefore, elemIdx);
            TBlockItem rhs = reader->GetItem(*columnAfter, elemIdx);
            UNIT_ASSERT_VALUES_EQUAL_C(lhs.AsStringRef(), rhs.AsStringRef(), "Expected the same data after conversion");
        }
    }

    Y_UNIT_TEST(TestMultipleStrings) {
        TBlockLayoutConverterTestData data;

        const auto stringType = data.PgmBuilder.NewDataType(NUdf::EDataSlot::String, false);
        TVector< NKikimr::NMiniKQL::TType*> types{stringType, stringType, stringType, stringType};
        TVector<NPackedTuple::EColumnRole> roles{
            NPackedTuple::EColumnRole::Key, NPackedTuple::EColumnRole::Key,
            NPackedTuple::EColumnRole::Payload, NPackedTuple::EColumnRole::Payload};

        size_t itemSize = 4 * NMiniKQL::CalcMaxBlockItemSize(stringType);
        size_t blockLen = NMiniKQL::CalcBlockLen(itemSize);
        Y_ENSURE(blockLen > 8);

        // To fit all strings into single block
        constexpr auto testSize = 128;

        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);
        TVector<arrow::Datum> columns;

        for (size_t i = 0; i < types.size(); ++i) {
            auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), stringType, *data.ArrowPool, blockLen, nullptr);
            std::string testString;
            testString.resize(testSize);
            for (size_t j = 0; j < testSize; j++) {
                testString[j] = static_cast<char>(j % 256);
                if (j % 2) {
                    builder->Add(TBlockItem(TStringRef(testString.data(), i * 2 + j / 2 + 1)));
                } else {
                    // Empty string
                    builder->Add(TBlockItem(TStringRef()));
                }
            }
            auto datum = builder->Build(true);
            columns.emplace_back(std::move(datum));
            Y_ENSURE(datum.is_array());
        }

        TPackResult packRes;
        converter->Pack(columns, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, testSize, "Expected the same dataset sizes after conversion");

        TVector<arrow::Datum> columnsAfterConversion;
        converter->Unpack(packRes, columnsAfterConversion);
        UNIT_ASSERT_VALUES_EQUAL_C(columnsAfterConversion.size(), columns.size(), "Expected same columns count after conversion");
        Y_ENSURE(columnsAfterConversion.front().is_array());

        for (size_t colIdx = 0; colIdx < columns.size(); ++colIdx) {
            const auto& columnBefore = columns[colIdx].array();
            const auto& columnAfter = columnsAfterConversion[colIdx].array();
            auto reader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), stringType);

            for (size_t elemIdx = 0; elemIdx < testSize; elemIdx++) {
                TBlockItem lhs = reader->GetItem(*columnBefore, elemIdx);
                TBlockItem rhs = reader->GetItem(*columnAfter, elemIdx);
                UNIT_ASSERT_VALUES_EQUAL_C(lhs.AsStringRef(), rhs.AsStringRef(), "Expected the same data after conversion");
            }
        }
    }

    Y_UNIT_TEST(TestMultipleVariousTypes) {
        TBlockLayoutConverterTestData data;

        const auto int64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, false);
        const auto stringType = data.PgmBuilder.NewDataType(NUdf::EDataSlot::String, false);

        TVector< NKikimr::NMiniKQL::TType*> types{int64Type, stringType, int64Type, stringType};
        TVector<NPackedTuple::EColumnRole> roles{
            NPackedTuple::EColumnRole::Payload, NPackedTuple::EColumnRole::Key,
            NPackedTuple::EColumnRole::Key, NPackedTuple::EColumnRole::Payload};

        size_t itemSize = 2 * NMiniKQL::CalcMaxBlockItemSize(stringType) + 2 * NMiniKQL::CalcMaxBlockItemSize(int64Type);
        size_t blockLen = NMiniKQL::CalcBlockLen(itemSize);
        Y_ENSURE(blockLen > 8);

        constexpr auto testSize = 128;

        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);
        TVector<arrow::Datum> columns;

        for (size_t i = 0; i < types.size(); ++i) {
            if (i % 2 == 0) {
                auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), int64Type, *data.ArrowPool, blockLen, nullptr);
                for (size_t j = 0; j < testSize; j++) {
                    builder->Add(TBlockItem(i + j));
                }
                auto datum = builder->Build(true);
                columns.emplace_back(std::move(datum));
            } else {
                auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), stringType, *data.ArrowPool, blockLen, nullptr);
                std::string testString;
                testString.resize(testSize);
                for (size_t j = 0; j < testSize; j++) {
                    testString[j] = static_cast<char>(j % 256);
                    if (j % 2) {
                        builder->Add(TBlockItem(TStringRef(testString.data(), i * 2 + j / 2 + 1)));
                    } else {
                        // Empty string
                        builder->Add(TBlockItem(TStringRef()));
                    }
                }
                auto datum = builder->Build(true);
                columns.emplace_back(std::move(datum));
            }
        }

        TPackResult packRes;
        converter->Pack(columns, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, testSize, "Expected the same dataset sizes after conversion");

        TVector<arrow::Datum> columnsAfterConversion;
        converter->Unpack(packRes, columnsAfterConversion);
        UNIT_ASSERT_VALUES_EQUAL_C(columnsAfterConversion.size(), columns.size(), "Expected same columns count after conversion");
        Y_ENSURE(columnsAfterConversion.front().is_array());

        for (size_t colIdx = 0; colIdx < columns.size(); ++colIdx) {
            const auto& columnBefore = columns[colIdx].array();
            const auto& columnAfter = columnsAfterConversion[colIdx].array();

            if (colIdx % 2 == 0) {
                auto reader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), int64Type);
                for (size_t elemIdx = 0; elemIdx < testSize; elemIdx++) {
                    TBlockItem lhs = reader->GetItem(*columnBefore, elemIdx);
                    TBlockItem rhs = reader->GetItem(*columnAfter, elemIdx);
                    UNIT_ASSERT_VALUES_EQUAL_C(lhs.Get<i64>(), rhs.Get<i64>(), "Expected the same data after conversion");
                }
            } else {
                auto reader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), stringType);
                for (size_t elemIdx = 0; elemIdx < testSize; elemIdx++) {
                    TBlockItem lhs = reader->GetItem(*columnBefore, elemIdx);
                    TBlockItem rhs = reader->GetItem(*columnAfter, elemIdx);
                    UNIT_ASSERT_VALUES_EQUAL_C(lhs.AsStringRef(), rhs.AsStringRef(), "Expected the same data after conversion");
                }
            }
        }
    }

    Y_UNIT_TEST(TestOptional) {
        TBlockLayoutConverterTestData data;

        const auto optionalInt64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, true);
        TVector< NKikimr::NMiniKQL::TType*> types{optionalInt64Type};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        size_t itemSize = NMiniKQL::CalcMaxBlockItemSize(optionalInt64Type);
        size_t blockLen = NMiniKQL::CalcBlockLen(itemSize);
        Y_ENSURE(blockLen > 8);

        constexpr auto testSize = TestSize / sizeof(i64);

        auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), optionalInt64Type, *data.ArrowPool, blockLen, nullptr);
        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);

        for (size_t i = 0; i < testSize; i++) {
            if (i % 2) {
                builder->Add(TBlockItem());
            } else {
                builder->Add(TBlockItem(i));
            }
        }
        auto datum = builder->Build(true);
        Y_ENSURE(datum.is_array());
        TVector<arrow::Datum> columns{datum};

        TPackResult packRes;
        converter->Pack(columns, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, testSize, "Expected the same dataset sizes after conversion");

        TVector<arrow::Datum> columnsAfterConversion;
        converter->Unpack(packRes, columnsAfterConversion);
        UNIT_ASSERT_VALUES_EQUAL_C(columnsAfterConversion.size(), 1, "Expected the one column after conversion");
        Y_ENSURE(columnsAfterConversion.front().is_array());

        const auto& columnBefore = columns.front().array();
        const auto& columnAfter = columnsAfterConversion.front().array();
        auto reader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), optionalInt64Type);

        for (size_t elemIdx = 0; elemIdx < testSize; elemIdx++) {
            TBlockItem lhs = reader->GetItem(*columnBefore, elemIdx);
            TBlockItem rhs = reader->GetItem(*columnAfter, elemIdx);
            UNIT_ASSERT_VALUES_EQUAL_C(bool(lhs), bool(rhs), "Expected the same optionality after conversion");

            if (lhs) {
                UNIT_ASSERT_VALUES_EQUAL_C(lhs.Get<i64>(), rhs.Get<i64>(), "Expected the same data after conversion");
            }
        }
    }

    Y_UNIT_TEST(TestTuple) {
        TBlockLayoutConverterTestData data;

        std::vector<NMiniKQL::TType*> t;
        t.push_back(data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64));
        t.push_back(data.PgmBuilder.NewDataType(NUdf::EDataSlot::String));
        t.push_back(data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, true));
        const auto tupleType = data.PgmBuilder.NewTupleType(t);
        TVector< NKikimr::NMiniKQL::TType*> types{tupleType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        size_t itemSize = NMiniKQL::CalcMaxBlockItemSize(tupleType);
        size_t blockLen = NMiniKQL::CalcBlockLen(itemSize);
        Y_ENSURE(blockLen > 8);

        constexpr auto testSize = 512;

        auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), tupleType, *data.ArrowPool, blockLen, nullptr);
        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);

        std::string testString;
        testString.resize(testSize);
        std::vector<TBlockItem*> testTuples(testSize);
        for (size_t i = 0; i < testSize; i++) {
            testString[i] = static_cast<char>(i);

            TBlockItem* tupleItems = new TBlockItem[3];
            testTuples.push_back(tupleItems);
            tupleItems[0] = TBlockItem(i);
            tupleItems[1] = TBlockItem(TStringRef(testString.data(), i + 1));
            tupleItems[2] = i % 2 ? TBlockItem(i) : TBlockItem();

            builder->Add(TBlockItem(tupleItems));
        }
        auto datum = builder->Build(true);
        Y_ENSURE(datum.is_array());
        TVector<arrow::Datum> columns{datum};

        TPackResult packRes;
        converter->Pack(columns, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, testSize, "Expected the same dataset sizes after conversion");

        TVector<arrow::Datum> columnsAfterConversion;
        converter->Unpack(packRes, columnsAfterConversion);
        UNIT_ASSERT_VALUES_EQUAL_C(columnsAfterConversion.size(), columns.size(), "Expected the one column after conversion");
        Y_ENSURE(columnsAfterConversion.front().is_array());

        const auto& columnBefore = columns.front().array();
        const auto& columnAfter = columnsAfterConversion.front().array();
        auto reader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), tupleType);

        for (size_t elemIdx = 0; elemIdx < testSize; elemIdx++) {
            TBlockItem lhs = reader->GetItem(*columnBefore, elemIdx);
            TBlockItem rhs = reader->GetItem(*columnAfter, elemIdx);

            UNIT_ASSERT_VALUES_EQUAL_C(lhs.GetElement(0).Get<i64>(), rhs.GetElement(0).Get<i64>(), "Expected the same data after conversion");
            UNIT_ASSERT_VALUES_EQUAL_C(lhs.GetElement(1).AsStringRef(), rhs.GetElement(1).AsStringRef(), "Expected the same data after conversion");
            UNIT_ASSERT_VALUES_EQUAL_C(bool(lhs.GetElement(2)), bool(rhs.GetElement(2)), "Expected the same optionality after conversion");
            if (bool(lhs.GetElement(2))) {
                UNIT_ASSERT_VALUES_EQUAL_C(lhs.GetElement(2).Get<i64>(), rhs.GetElement(2).Get<i64>(), "Expected the same data after conversion");
            }
        }

        for (auto tupleItems : testTuples) {
            delete[] tupleItems;
        }
    }

    Y_UNIT_TEST(TestOptionalTuple) {
        TBlockLayoutConverterTestData data;

        auto* optInt32 = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int32, true);
        auto* tupleType = data.PgmBuilder.NewTupleType({optInt32, optInt32});
        auto* optTupleType = data.PgmBuilder.NewOptionalType(tupleType);
        TVector<NKikimr::NMiniKQL::TType*> types{optTupleType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        size_t blockLen = NMiniKQL::CalcBlockLen(NMiniKQL::CalcMaxBlockItemSize(optTupleType));
        auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), optTupleType, *data.ArrowPool, blockLen, nullptr);
        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);

        TBlockItem row0[2] = {TBlockItem(i32(10)), TBlockItem(i32(1))};
        TBlockItem row1[2] = {TBlockItem(), TBlockItem(i32(2))};
        builder->Add(TBlockItem(row0));
        builder->Add(TBlockItem(row1));
        builder->Add(TBlockItem());
        auto datum = builder->Build(true);

        TPackResult packRes;
        converter->Pack({datum}, packRes);
        UNIT_ASSERT_VALUES_EQUAL(packRes.NTuples, 3);

        const auto* layout = converter->GetTupleLayout();
        const ui8* r0 = packRes.PackedTuples.data() + 0 * layout->TotalRowSize;
        const ui8* r1 = packRes.PackedTuples.data() + 1 * layout->TotalRowSize;
        const ui8* r2 = packRes.PackedTuples.data() + 2 * layout->TotalRowSize;
        UNIT_ASSERT(layout->KeysEqual(r0, packRes.Overflow.data(), r0, packRes.Overflow.data()));
        UNIT_ASSERT(!layout->KeysEqual(r1, packRes.Overflow.data(), r1, packRes.Overflow.data()));
        UNIT_ASSERT(!layout->KeysEqual(r2, packRes.Overflow.data(), r2, packRes.Overflow.data()));

        TVector<arrow::Datum> unpacked;
        converter->Unpack(packRes, unpacked);
        auto reader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), optTupleType);

        const auto item0 = reader->GetItem(*unpacked[0].array(), 0);
        UNIT_ASSERT(bool(item0));
        UNIT_ASSERT_VALUES_EQUAL(item0.GetElement(0).Get<i32>(), 10);
        UNIT_ASSERT_VALUES_EQUAL(item0.GetElement(1).Get<i32>(), 1);

        const auto item1 = reader->GetItem(*unpacked[0].array(), 1);
        UNIT_ASSERT(bool(item1));
        UNIT_ASSERT(!bool(item1.GetElement(0)));
        UNIT_ASSERT_VALUES_EQUAL(item1.GetElement(1).Get<i32>(), 2);

        const auto item2 = reader->GetItem(*unpacked[0].array(), 2);
        UNIT_ASSERT(!bool(item2));
    }

    Y_UNIT_TEST(TestEqualNullsIgnoresHiddenTupleFields) {
        TBlockLayoutConverterTestData data;
        auto& pb = data.PgmBuilder;
        auto* tuple = pb.NewTupleType({pb.NewDataType(NUdf::EDataSlot::Int32),
                                       pb.NewDataType(NUdf::EDataSlot::String, true)});
        auto* optionalTuple = pb.NewOptionalType(tuple);
        auto* nestedTuple = pb.NewOptionalType(optionalTuple);
        TBlockItem firstFields[] = {TBlockItem(i32(10)), TBlockItem()};
        TBlockItem secondFields[] = {TBlockItem(i32(42)), TBlockItem(TStringRef("hidden", 6))};
        for (auto* type : {optionalTuple, nestedTuple}) {
            auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), type, *data.ArrowPool, 16, nullptr);
            builder->Add(TBlockItem()); // Sliced away.
            builder->Add(TBlockItem(firstFields));
            builder->Add(TBlockItem(secondFields));
            builder->Add(TBlockItem(secondFields));
            if (type == nestedTuple) {
                builder->Add(TBlockItem().MakeOptional());
            }
            auto datum = builder->Build(true);
            // Hide different child values and validity bits under two outer NULLs.
            auto& array = *datum.array();
            arrow::BitUtil::ClearBit(array.buffers[0]->mutable_data(), 1);
            arrow::BitUtil::ClearBit(array.buffers[0]->mutable_data(), 2);
            array.SetNullCount(arrow::kUnknownNullCount);
            auto slice = arrow::Datum(DeepSlice(array, 1, array.length - 1));
            auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), {type},
                                                       {NPackedTuple::EColumnRole::Key}, data.ArrowPool);
            converter->ApplyEqualNulls({0});
            TPackResult packed;
            converter->Pack({slice}, packed);
            const auto* layout = converter->GetTupleLayout();
            const auto* first = packed.PackedTuples.data();
            const auto* overflow = packed.Overflow.data();
            const auto* second = first + layout->TotalRowSize;
            UNIT_ASSERT_VALUES_EQUAL(ReadUnaligned<ui32>(first), ReadUnaligned<ui32>(second));
            UNIT_ASSERT(layout->KeysEqual(first, overflow, second, overflow));
            UNIT_ASSERT(!layout->KeysEqual(first, overflow, first + 2 * layout->TotalRowSize, overflow));
            if (type == nestedTuple) {
                // Nothing and Just(Nothing) are distinct even with EqualNulls.
                UNIT_ASSERT(!layout->KeysEqual(first, overflow, first + 3 * layout->TotalRowSize, overflow));
            }
        }
    }

    Y_UNIT_TEST(TestNestedOptional) {
        TBlockLayoutConverterTestData data;

        auto* optInt32 = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int32, true);
        auto* tupleType = data.PgmBuilder.NewTupleType({optInt32, optInt32});
        auto* nestedIntType = data.PgmBuilder.NewOptionalType(optInt32);
        auto* nestedTupleType = data.PgmBuilder.NewOptionalType(data.PgmBuilder.NewOptionalType(tupleType));

        TBlockItem tuple0[2] = {TBlockItem(i32(10)), TBlockItem(i32(1))};
        TBlockItem tuple1[2] = {TBlockItem(), TBlockItem(i32(2))};
        TBlockItem tuple2[2] = {TBlockItem(i32(10)), TBlockItem(i32(1))};

        struct TCase {
            NMiniKQL::TType* Type;
            TVector<TBlockItem> Items;
            TVector<bool> SelfMatch;
        };
        const TVector<TCase> cases = {
            {nestedIntType,
             {TBlockItem(), TBlockItem().MakeOptional(), TBlockItem(i32(5)).MakeOptional().MakeOptional(),
              TBlockItem(i32(5)).MakeOptional().MakeOptional(), TBlockItem()},
             {false, false, true, true, false}},
            {nestedTupleType,
             {TBlockItem(), TBlockItem().MakeOptional(), TBlockItem(tuple1).MakeOptional().MakeOptional(),
              TBlockItem(tuple0).MakeOptional().MakeOptional(), TBlockItem(tuple2).MakeOptional().MakeOptional()},
             {false, false, false, true, true}},
        };

        for (const auto& test : cases) {
            for (bool slice : {false, true}) {
                for (bool asKey : {true, false}) {
                    TVector<NKikimr::NMiniKQL::TType*> types{test.Type};
                    TVector<NPackedTuple::EColumnRole> roles{asKey ? NPackedTuple::EColumnRole::Key : NPackedTuple::EColumnRole::Payload};
                    size_t blockLen = NMiniKQL::CalcBlockLen(NMiniKQL::CalcMaxBlockItemSize(test.Type));
                    auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), test.Type, *data.ArrowPool, blockLen, nullptr);
                    for (const auto& item : test.Items) {
                        builder->Add(item);
                    }
                    auto datum = builder->Build(true);
                    if (slice) {
                        datum = arrow::Datum(DeepSlice(*datum.array(), 1, test.Items.size() - 2));
                    }
                    const size_t count = datum.array()->length;
                    const size_t shift = slice ? 1 : 0;

                    auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);
                    TPackResult packRes;
                    converter->Pack({datum}, packRes);
                    UNIT_ASSERT_VALUES_EQUAL(packRes.NTuples, count);

                    if (asKey) {
                        const auto* layout = converter->GetTupleLayout();
                        for (size_t i = 0; i < count; ++i) {
                            const ui8* row = packRes.PackedTuples.data() + i * layout->TotalRowSize;
                            UNIT_ASSERT_VALUES_EQUAL_C(layout->KeysEqual(row, packRes.Overflow.data(), row, packRes.Overflow.data()),
                                                       test.SelfMatch[i + shift], "row " << i);
                        }
                    }

                    TVector<arrow::Datum> unpacked;
                    converter->Unpack(packRes, unpacked);
                    UNIT_ASSERT_VALUES_EQUAL(unpacked.size(), 1);
                    // Each tuple reader reuses its own storage for the returned fields.
                    auto expectedReader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), test.Type);
                    auto actualReader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), test.Type);
                    for (size_t i = 0; i < count; ++i) {
                        const auto expected = expectedReader->GetItem(*datum.array(), i);
                        const auto actual = actualReader->GetItem(*unpacked[0].array(), i);
                        UNIT_ASSERT_VALUES_EQUAL_C(bool(expected), bool(actual), "row " << i);
                        if (!expected) {
                            continue;
                        }
                        const auto expectedInner = expected.GetOptionalValue();
                        const auto actualInner = actual.GetOptionalValue();
                        UNIT_ASSERT_VALUES_EQUAL_C(bool(expectedInner), bool(actualInner), "row " << i);
                        if (!expectedInner) {
                            continue;
                        }
                        if (test.Type == nestedIntType) {
                            UNIT_ASSERT_VALUES_EQUAL(expectedInner.Get<i32>(), actualInner.Get<i32>());
                        } else {
                            for (ui32 e = 0; e < 2; ++e) {
                                UNIT_ASSERT_VALUES_EQUAL_C(bool(expectedInner.GetElement(e)), bool(actualInner.GetElement(e)), "row " << i);
                                if (expectedInner.GetElement(e)) {
                                    UNIT_ASSERT_VALUES_EQUAL(expectedInner.GetElement(e).Get<i32>(), actualInner.GetElement(e).Get<i32>());
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(TestTzDate) {
        TBlockLayoutConverterTestData data;
        using TDtLayout = NUdf::TDataType<TTzDatetime>::TLayout;

        const auto tzDatetimeType = data.PgmBuilder.NewDataType(NUdf::EDataSlot::TzDatetime, false);
        TVector< NKikimr::NMiniKQL::TType*> types{tzDatetimeType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        size_t itemSize = NMiniKQL::CalcMaxBlockItemSize(tzDatetimeType);
        size_t blockLen = NMiniKQL::CalcBlockLen(itemSize);
        Y_ENSURE(blockLen > 8);

        constexpr auto testSize = TestSize / (sizeof(TDtLayout) + sizeof(ui16));

        auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), tzDatetimeType, *data.ArrowPool, blockLen, nullptr);
        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);

        for (size_t i = 0; i < testSize; i++) {
            TBlockItem dt = TBlockItem(i);
            dt.SetTimezoneId(i * 2);
            builder->Add(dt);
        }
        auto datum = builder->Build(true);
        Y_ENSURE(datum.is_array());
        TVector<arrow::Datum> columns{datum};

        TPackResult packRes;
        converter->Pack(columns, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, testSize, "Expected the same dataset sizes after conversion");

        TVector<arrow::Datum> columnsAfterConversion;
        converter->Unpack(packRes, columnsAfterConversion);
        UNIT_ASSERT_VALUES_EQUAL_C(columnsAfterConversion.size(), columns.size(), "Expected the one column after conversion");
        Y_ENSURE(columnsAfterConversion.front().is_array());

        const auto& columnBefore = columns.front().array();
        const auto& columnAfter = columnsAfterConversion.front().array();
        auto reader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), tzDatetimeType);

        for (size_t elemIdx = 0; elemIdx < testSize; elemIdx++) {
            TBlockItem lhs = reader->GetItem(*columnBefore, elemIdx);
            TBlockItem rhs = reader->GetItem(*columnAfter, elemIdx);

            UNIT_ASSERT_VALUES_EQUAL_C(lhs.Get<TDtLayout>(), rhs.Get<TDtLayout>(), "Expected the same data after conversion");
            UNIT_ASSERT_VALUES_EQUAL_C(lhs.GetTimezoneId(), rhs.GetTimezoneId(), "Expected the same data after conversion");
        }
    }

    Y_UNIT_TEST(TestNullBitmapPreservationAcrossMultiplePacks) {
        TBlockLayoutConverterTestData data;

        const auto optStringType = data.PgmBuilder.NewDataType(NUdf::EDataSlot::String, true);
        TVector<NKikimr::NMiniKQL::TType*> types{optStringType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Payload};

        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);

        // array has a non-null validity bitmap
        TPackResult packWithNulls;
        {
            auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), optStringType,
                                            *data.ArrowPool, 1024, nullptr);
            builder->Add(TBlockItem());                             // NULL
            builder->Add(TBlockItem(TStringRef("hello", 5)));      // valid
            builder->Add(TBlockItem());                             // NULL
            auto datum = builder->Build(true);

            TVector<arrow::Datum> columns{datum};
            converter->Pack(columns, packWithNulls);
        }

        // arrow omits the bitmap for fully-valid blocks
        {
            auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), optStringType,
                                            *data.ArrowPool, 1024, nullptr);
            builder->Add(TBlockItem(TStringRef("world", 5)));
            builder->Add(TBlockItem(TStringRef("test", 4)));
            auto datum = builder->Build(true);

            auto arrayData = datum.array()->Copy();
            arrayData->buffers[0] = nullptr;
            arrayData->null_count = 0;

            TVector<arrow::Datum> columns{arrow::Datum(arrayData)};
            TPackResult packRes;
            converter->Pack(columns, packRes);
        }

        TVector<arrow::Datum> unpacked;
        converter->Unpack(packWithNulls, unpacked);
        UNIT_ASSERT_VALUES_EQUAL(unpacked.size(), 1u);

        auto reader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), optStringType);
        const auto& col = *unpacked[0].array();

        TBlockItem item0 = reader->GetItem(col, 0);
        UNIT_ASSERT_C(!item0, "Row 0 must be NULL");

        TBlockItem item1 = reader->GetItem(col, 1);
        UNIT_ASSERT_C(item1, "Row 1 must be non-NULL");
        UNIT_ASSERT_VALUES_EQUAL(item1.AsStringRef(), TStringRef("hello", 5));

        TBlockItem item2 = reader->GetItem(col, 2);
        UNIT_ASSERT_C(!item2, "Row 2 must be NULL");
    }

    Y_UNIT_TEST(TestSingularColumns) {
        TBlockLayoutConverterTestData data;

        const auto int64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, false);
        auto* const voidType = data.Env.GetTypeOfVoidLazy();
        TVector<NKikimr::NMiniKQL::TType*> types{int64Type, voidType, voidType};
        TVector<NPackedTuple::EColumnRole> roles{
            NPackedTuple::EColumnRole::Key, NPackedTuple::EColumnRole::Key,
            NPackedTuple::EColumnRole::Payload};

        constexpr size_t testSize = 137;

        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);

        auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), int64Type, *data.ArrowPool, testSize, nullptr);
        for (size_t i = 0; i < testSize; i++) {
            builder->Add(TBlockItem(i));
        }
        auto keyDatum = builder->Build(true);
        Y_ENSURE(keyDatum.is_array());

        TVector<arrow::Datum> columns{
            keyDatum,
            arrow::Datum(NYql::NUdf::MakeSingularArray(/*isNull=*/false, testSize)),
            arrow::Datum(NYql::NUdf::MakeSingularArray(/*isNull=*/false, testSize))};

        TPackResult packRes;
        converter->Pack(columns, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, testSize, "Expected the same dataset sizes after conversion");

        TVector<arrow::Datum> columnsAfterConversion;
        converter->Unpack(packRes, columnsAfterConversion);
        UNIT_ASSERT_VALUES_EQUAL_C(columnsAfterConversion.size(), columns.size(), "Expected same columns count after conversion");

        auto reader = MakeBlockReader(NMiniKQL::TTypeInfoHelper(), int64Type);
        const auto& keyBefore = columns.front().array();
        const auto& keyAfter = columnsAfterConversion.front().array();
        for (size_t elemIdx = 0; elemIdx < testSize; elemIdx++) {
            TBlockItem lhs = reader->GetItem(*keyBefore, elemIdx);
            TBlockItem rhs = reader->GetItem(*keyAfter, elemIdx);
            UNIT_ASSERT_VALUES_EQUAL_C(lhs.Get<i64>(), rhs.Get<i64>(), "Expected the same data after conversion");
        }

        for (size_t colIdx = 1; colIdx < columns.size(); ++colIdx) {
            const auto& before = columns[colIdx].array();
            const auto& after = columnsAfterConversion[colIdx].array();
            UNIT_ASSERT_VALUES_EQUAL_C(after->length, before->length, "Expected the same length after conversion");
            UNIT_ASSERT_C(after->type->Equals(*before->type), "Expected the same arrow type after conversion");
        }
    }

    // singular null has DataSize == 0
    // without packing its allnull validity bitmap
    // two Null keys compare equal and would match in the join.
    Y_UNIT_TEST(TestSingularNullKeyPackedAsNull) {
        TBlockLayoutConverterTestData data;

        auto* const nullType = data.Env.GetTypeOfNullLazy();
        TVector<NKikimr::NMiniKQL::TType*> types{nullType};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        constexpr size_t testSize = 17;

        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);
        TVector<arrow::Datum> columns{
            arrow::Datum(NYql::NUdf::MakeSingularArray(/*isNull=*/true, testSize))};

        TPackResult packRes;
        converter->Pack(columns, packRes);
        UNIT_ASSERT_VALUES_EQUAL(packRes.NTuples, testSize);

        const auto* layout = converter->GetTupleLayout();
        UNIT_ASSERT_VALUES_EQUAL(layout->KeyColumnsNum, 1u);
        UNIT_ASSERT_VALUES_EQUAL(layout->Columns[0].DataSize, 0u);

        for (size_t row = 0; row < testSize; ++row) {
            const ui8* tuple = packRes.PackedTuples.data() + row * layout->TotalRowSize;
            const ui8 bit = (tuple[layout->BitmaskOffset] >> 0) & 1u;
            UNIT_ASSERT_VALUES_EQUAL_C(bit, 0u, "Null key column must be packed as NULL");
        }

        const ui8* row0 = packRes.PackedTuples.data();
        const ui8* row1 = packRes.PackedTuples.data() + layout->TotalRowSize;
        UNIT_ASSERT_C(
            !layout->KeysEqual(row0, packRes.Overflow.data(), row1, packRes.Overflow.data()),
            "Null keys must not compare equal");

        converter->ApplyEqualNulls({0});
        UNIT_ASSERT_C(
            layout->KeysEqual(row0, packRes.Overflow.data(), row1, packRes.Overflow.data()),
            "Null keys must compare equal when EqualNulls is set");
    }

    Y_UNIT_TEST(TestBuckets) {
        TBlockLayoutConverterTestData data;

        const auto int64Type = data.PgmBuilder.NewDataType(NUdf::EDataSlot::Int64, false);
        TVector< NKikimr::NMiniKQL::TType*> types{int64Type};
        TVector<NPackedTuple::EColumnRole> roles{NPackedTuple::EColumnRole::Key};

        size_t itemSize = NMiniKQL::CalcMaxBlockItemSize(int64Type);
        size_t blockLen = NMiniKQL::CalcBlockLen(itemSize);
        Y_ENSURE(blockLen > 8);

        constexpr auto testSize = TestSize / sizeof(i64);

        auto builder = MakeArrayBuilder(NMiniKQL::TTypeInfoHelper(), int64Type, *data.ArrowPool, blockLen, nullptr);
        auto converter = MakeBlockLayoutConverter(NMiniKQL::TTypeInfoHelper(), types, roles, data.ArrowPool);

        for (size_t i = 0; i < testSize; i++) {
            builder->Add(TBlockItem(i));
        }
        auto datum = builder->Build(true);
        Y_ENSURE(datum.is_array());
        TVector<arrow::Datum> columns{datum};

        TPackResult packRes;
        converter->Pack(columns, packRes);
        UNIT_ASSERT_VALUES_EQUAL_C(packRes.NTuples, testSize, "Expected the same dataset sizes after conversion");

        static constexpr ui32 bucketsLogNum = 5;
        auto packReses = std::array<TPackResult, 1u << bucketsLogNum>{};
        converter->BucketPack(columns, packReses.data(), bucketsLogNum);
        
        const ui32 bucketedTuplesNum = std::accumulate(packReses.begin(), packReses.end(), 0, [](size_t lhs, const TPackResult& rhs) {
            return lhs + rhs.NTuples;
        });
        UNIT_ASSERT_EQUAL(testSize, bucketedTuplesNum);

        const size_t totalRowSize = converter->GetTupleLayout()->TotalRowSize;

        ui32 hashsum = 0;
        for (size_t i = 0; i < packRes.PackedTuples.size(); i += totalRowSize) {
            hashsum += ReadUnaligned<ui32>(packRes.PackedTuples.data() + i);
        }
        ui32 bhashsum = 0;
        for (const auto& packRes : packReses) {
            for (size_t i = 0; i < packRes.PackedTuples.size(); i += totalRowSize) {
                bhashsum += ReadUnaligned<ui32>(packRes.PackedTuples.data() + i);
            }
        }
        UNIT_ASSERT_EQUAL(hashsum, bhashsum);
    }
}
