#include <ydb/library/yql/udfs/common/knn/knn-distance.h>
#include <ydb/library/yql/udfs/common/knn/knn-serializer.h>

#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_value_builder.h>

#include <library/cpp/testing/unittest/registar.h>

Y_UNIT_TEST_SUITE(TKnnBitVector) {
    Y_UNIT_TEST(RejectsInvalidPadding) {
        using namespace NKnnVectorSerialization;

        TString data(3, '\0');
        data.back() = Format<bool>;
        data[1] = 7;
        UNIT_ASSERT(IsExpectedFormat(data, EFormat::BitVector, 1, 1));

        data[1] = 8;
        UNIT_ASSERT(!IsExpectedFormat(data, EFormat::BitVector, 0, 1));
        UNIT_ASSERT_VALUES_EQUAL(FormatError(data, EFormat::BitVector, 0, 1), "Invalid bit vector payload or padding");
        UNIT_ASSERT_EXCEPTION((TDeserializer<bool>{data}), yexception);

        data.erase(0, 1);
        data[0] = 1;
        size_t count = 0;
        UNIT_ASSERT(!TryGetBitElementCount(data, count));
    }

    Y_UNIT_TEST(DistinguishesEmptyVectorFromTruncatedTrailer) {
        using namespace NKikimr::NMiniKQL;

        const TString truncated(1, Format<bool>);
        TString empty(2, '\0');
        empty.back() = Format<bool>;

        UNIT_ASSERT_VALUES_EQUAL(NKnnVectorSerialization::TDeserializer<bool>(empty).GetElementCount(), 0);
        UNIT_ASSERT(KnnDistance<>::DotProduct(empty, empty) == 0.0f);
        UNIT_ASSERT(!KnnDistance<>::DotProduct(empty, truncated));
        UNIT_ASSERT(!KnnDistance<>::DotProduct(truncated, empty));

        TScopedAlloc alloc(__LOCATION__);
        TMemoryUsageHolder memory("KnnBitVectorTest");
        THolderFactory holders(alloc.Ref(), memory);
        TDefaultValueBuilder builder(holders, NUdf::EValidatePolicy::Exception);
        UNIT_ASSERT(!TKnnSerializerFacade::Deserialize(&builder, truncated));
        UNIT_ASSERT(!TKnnSerializerFacade::Deserialize(&builder, empty));
    }
}
