#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/accessor/dictionary/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/filter/filter.h>

#include <library/cpp/testing/unittest/registar.h>

#include <regex>

Y_UNIT_TEST_SUITE(CompositeArrayAccessor) {
    using namespace NKikimr::NArrow::NAccessor;
    using namespace NKikimr::NArrow;

    std::string PrepareToCompare(const std::string& str) {
        return std::regex_replace(str, std::regex(" |\\n"), "");
    }

    static std::shared_ptr<IChunkedArray> BuildCompositeArray() {
        TCompositeChunkedArray::TBuilder builder(arrow::utf8());
        {
            TTrivialArray::TPlainBuilder arrBuilder;
            arrBuilder.AddRecord(1, "a1");
            arrBuilder.AddRecord(3, "a3");
            arrBuilder.AddRecord(7, "a7");
            builder.AddChunk(arrBuilder.Finish(10));
        }
        {
            TTrivialArray::TPlainBuilder arrBuilder;
            arrBuilder.AddRecord(1, "b1");
            arrBuilder.AddRecord(2, "b2");
            arrBuilder.AddRecord(3, "b3");
            builder.AddChunk(arrBuilder.Finish(5));
        }
        {
            TTrivialArray::TPlainBuilder arrBuilder;
            arrBuilder.AddRecord(0, "c0");
            arrBuilder.AddRecord(2, "c2");
            arrBuilder.AddRecord(3, "c3");
            builder.AddChunk(arrBuilder.Finish(4));
        }
        return builder.Finish();
    }

    Y_UNIT_TEST(SlicesSimple) {
        auto arr = BuildCompositeArray();
        Cerr << PrepareToCompare(arr->GetChunkedArray()->ToString()) << Endl;
        {
            auto slice = arr->ISlice(0, 10);
            const TString arrString = PrepareToCompare(slice->GetChunkedArray()->ToString());
            YDB_LOG_VERIFY(arrString == R"([[null,"a1",null,"a3",null,null,null,"a7",null,null]])",
                {"string", arrString});
        }
        {
            auto slice = arr->ISlice(3, 8);
            const TString arrString = PrepareToCompare(slice->GetChunkedArray()->ToString());
            YDB_LOG_VERIFY(arrString == R"([["a3",null,null,null,"a7",null,null],[null]])",
                {"string", arrString});
        }
        {
            auto slice = arr->ISlice(3, 16);
            const TString arrString = PrepareToCompare(slice->GetChunkedArray()->ToString());
            YDB_LOG_VERIFY(arrString == R"([["a3",null,null,null,"a7",null,null],[null,"b1","b2","b3",null],["c0",null,"c2","c3"]])",
                {"string", arrString});
        }
        {
            auto slice = arr->ISlice(8, 11);
            const TString arrString = PrepareToCompare(slice->GetChunkedArray()->ToString());
            YDB_LOG_VERIFY(arrString == R"([[null,null],[null,"b1","b2","b3",null],["c0",null,"c2","c3"]])",
                {"string", arrString});
        }
        {
            auto slice = arr->ISlice(8, 2);
            const TString arrString = PrepareToCompare(slice->GetChunkedArray()->ToString());
            YDB_LOG_VERIFY(arrString == R"([[null,null]])",
                {"string", arrString});
        }
        {
            auto slice = arr->ISlice(9, 3);
            const TString arrString = PrepareToCompare(slice->GetChunkedArray()->ToString());
            YDB_LOG_VERIFY(arrString == R"([[null],[null,"b1"]])",
                {"string", arrString});
        }
    }

    Y_UNIT_TEST(SliceStartingAtChunkBoundary) {
        TCompositeChunkedArray::TBuilder builder(arrow::utf8());
        {
            TTrivialArray::TPlainBuilder chunk;
            chunk.AddRecord(0, "a");
            chunk.AddRecord(1, "b");
            builder.AddChunk(chunk.Finish(2));
        }
        {
            TTrivialArray::TPlainBuilder chunk;
            chunk.AddRecord(0, "c");
            chunk.AddRecord(1, "d");
            builder.AddChunk(chunk.Finish(2));
        }

        const auto slice = builder.Finish()->ISlice(2, 2);
        UNIT_ASSERT_VALUES_EQUAL(PrepareToCompare(slice->GetChunkedArray()->ToString()), R"([["c","d"]])");
    }

    Y_UNIT_TEST(EmptySliceAtEndBoundary) {
        const auto slice = BuildCompositeArray()->ISlice(19, 0);
        UNIT_ASSERT_VALUES_EQUAL(slice->GetRecordsCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(slice->GetChunkedArray()->length(), 0);
    }

    Y_UNIT_TEST(EmptySliceInsideChunk) {
        const auto slice = BuildCompositeArray()->ISlice(1, 0);
        UNIT_ASSERT_VALUES_EQUAL(slice->GetRecordsCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(slice->GetChunkedArray()->length(), 0);
    }

    Y_UNIT_TEST(SliceFromBoundaryThroughPartialChunk) {
        const auto slice = BuildCompositeArray()->ISlice(10, 7);
        UNIT_ASSERT_VALUES_EQUAL(PrepareToCompare(slice->GetChunkedArray()->ToString()),
            R"([[null,"b1","b2","b3",null],["c0",null]])");
    }

    Y_UNIT_TEST(FilterSimple) {
        auto arr = BuildCompositeArray();
        {
            const TColumnFilter filter = TColumnFilter::BuildConstFilter(true, { 1, 2, 3, 4, 5, 4 });

            auto filtered = arr->ApplyFilter(filter, arr);
            const TString arrString = PrepareToCompare(filtered->GetChunkedArray()->ToString());
            YDB_LOG_VERIFY(arrString == R"([[null,"a3",null,null],[null,"b1","b2","b3",null]])",
                {"string", arrString});
        }
        {
            const TColumnFilter filter = TColumnFilter::BuildConstFilter(false, { 1, 2, 3, 4, 5, 4 });

            auto filtered = arr->ApplyFilter(filter, arr);
            const TString arrString = PrepareToCompare(filtered->GetChunkedArray()->ToString());
            YDB_LOG_VERIFY(arrString == R"([["a1",null,null,"a7",null,null],["c0",null,"c2","c3"]])",
                {"string", arrString});
        }
        {
            const TColumnFilter filter = TColumnFilter::BuildConstFilter(false, { 3, 1, 3, 1, 3, 1, 3, 1, 3 });

            auto filtered = arr->ApplyFilter(filter, arr);
            const TString arrString = PrepareToCompare(filtered->GetChunkedArray()->ToString());
            YDB_LOG_VERIFY(arrString == R"([["a3","a7"],["b1"],["c0"]])",
                {"string", arrString});
        }
    }

    Y_UNIT_TEST(EmptyChunksAfterFiltering) {
        auto arr = BuildCompositeArray();
        auto filter = std::make_shared<TColumnFilter>(TColumnFilter::BuildConstFilter(false, { 19 }));

        TColumnConstructionContext context;
        context.SetStartIndex(0).SetRecordsCount(19).SetFilter(filter);

        auto chunkedArray = arr->GetChunkedArray(context);
        UNIT_ASSERT(chunkedArray != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(chunkedArray->length(), 0);
        UNIT_ASSERT(chunkedArray->type()->Equals(arrow::utf8()));
    }

    Y_UNIT_TEST(EmptyChunksDirectCall) {
        auto arr = BuildCompositeArray();
        TColumnConstructionContext context;
        context.SetStartIndex(19).SetRecordsCount(0);

        auto chunkedArray = arr->GetChunkedArray(context);
        UNIT_ASSERT(chunkedArray != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(chunkedArray->length(), 0);
        UNIT_ASSERT(chunkedArray->type()->Equals(arrow::utf8()));
    }

    static std::shared_ptr<IChunkedArray> BuildCompositeFromScalars(
        const std::shared_ptr<arrow::Scalar>& first, const std::shared_ptr<arrow::Scalar>& second) {
        TCompositeChunkedArray::TBuilder builder(first->type);
        builder.AddChunk(std::make_shared<TTrivialArray>(first));
        builder.AddChunk(std::make_shared<TTrivialArray>(second));
        return builder.Finish();
    }

    Y_UNIT_TEST(DifferentScalarChunksAreNotOneValue) {
        auto composite = BuildCompositeFromScalars(
            std::make_shared<arrow::StringScalar>("Ada"), std::make_shared<arrow::StringScalar>("Bobby"));
        std::shared_ptr<arrow::Scalar> value;
        const auto oneValue = composite->CheckOneValueAccessor(value);
        UNIT_ASSERT(oneValue && !*oneValue);
    }

    Y_UNIT_TEST(EqualScalarChunksAreOneValue) {
        auto composite = BuildCompositeFromScalars(
            std::make_shared<arrow::StringScalar>("Ada"), std::make_shared<arrow::StringScalar>("Ada"));
        std::shared_ptr<arrow::Scalar> value;
        const auto oneValue = composite->CheckOneValueAccessor(value);
        UNIT_ASSERT(oneValue && *oneValue);
        UNIT_ASSERT(value->Equals(arrow::StringScalar("Ada")));
    }

    Y_UNIT_TEST(NullStringScalarChunksAreOneValue) {
        auto composite = BuildCompositeFromScalars(
            arrow::MakeNullScalar(arrow::utf8()), arrow::MakeNullScalar(arrow::utf8()));
        std::shared_ptr<arrow::Scalar> value;
        const auto oneValue = composite->CheckOneValueAccessor(value);
        UNIT_ASSERT(oneValue && *oneValue);
        UNIT_ASSERT(value && !value->is_valid);
    }

    Y_UNIT_TEST(NullAndZeroScalarChunksAreNotOneValue) {
        auto composite = BuildCompositeFromScalars(
            arrow::MakeNullScalar(arrow::uint8()), std::make_shared<arrow::UInt8Scalar>(0));
        std::shared_ptr<arrow::Scalar> value;
        const auto oneValue = composite->CheckOneValueAccessor(value);
        UNIT_ASSERT(oneValue && !*oneValue);
    }

    Y_UNIT_TEST(CompositeHasNoNulls) {
        auto composite = BuildCompositeFromScalars(
            std::make_shared<arrow::UInt8Scalar>(0), std::make_shared<arrow::UInt8Scalar>(1));
        UNIT_ASSERT(composite->HasNulls() == false);
    }

    static std::shared_ptr<IChunkedArray> BuildCompositeWithUnusedNullDictionaryEntry(const std::shared_ptr<arrow::Scalar>& second) {
        TTrivialArray::TPlainBuilder<arrow::UInt8Type> dictionaryBuilder;
        dictionaryBuilder.AddValue(0, 0);
        dictionaryBuilder.AddNull(1);
        auto dictionary = dictionaryBuilder.Finish(2)->GetChunkedArray()->chunk(0);
        TTrivialArray::TPlainBuilder<arrow::UInt8Type> positionsBuilder;
        positionsBuilder.AddValue(0, 0);
        auto positions = positionsBuilder.Finish(1)->GetChunkedArray()->chunk(0);

        TCompositeChunkedArray::TBuilder builder(arrow::uint8());
        builder.AddChunk(std::make_shared<TDictionaryArray>(dictionary, positions));
        builder.AddChunk(std::make_shared<TTrivialArray>(second));
        return builder.Finish();
    }

    Y_UNIT_TEST(CompositeIgnoresUnusedNullDictionaryEntry) {
        auto composite = BuildCompositeWithUnusedNullDictionaryEntry(std::make_shared<arrow::UInt8Scalar>(1));
        UNIT_ASSERT(composite->HasNulls() == false);
    }

    Y_UNIT_TEST(CompositeFindsNullsAfterDictionaryChunk) {
        auto composite = BuildCompositeWithUnusedNullDictionaryEntry(arrow::MakeNullScalar(arrow::uint8()));
        UNIT_ASSERT(composite->HasNulls() == true);
    }
};
