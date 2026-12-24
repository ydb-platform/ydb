#include <ydb/public/lib/ydb_cli/import/cli_arrow_helpers.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb_cli::NArrow {
namespace {

template <typename TArrowType>
void CheckBinaryArrayDataSize() {
    typename arrow::TypeTraits<TArrowType>::BuilderType builder;
    for (const auto* value : {"abc", "defgh", "", "z"}) {
        const auto status = builder.Append(value);
        UNIT_ASSERT_C(status.ok(), status.ToString());
    }

    std::shared_ptr<arrow::Array> array;
    const auto status = builder.Finish(&array);
    UNIT_ASSERT_C(status.ok(), status.ToString());

    UNIT_ASSERT_VALUES_EQUAL(GetArrayDataSize(array), 9);
    UNIT_ASSERT_VALUES_EQUAL(GetArrayDataSize(array->Slice(0, 1)), 3);
    UNIT_ASSERT_VALUES_EQUAL(GetArrayDataSize(array->Slice(1, 2)), 5);
    UNIT_ASSERT_VALUES_EQUAL(GetArrayDataSize(array->Slice(2, 2)), 1);
    UNIT_ASSERT_VALUES_EQUAL(GetArrayDataSize(array->Slice(4, 0)), 0);

    const auto batch = arrow::RecordBatch::Make(
        arrow::schema({arrow::field("value", array->type())}), array->length(), {array});
    UNIT_ASSERT_VALUES_EQUAL(GetBatchDataSize(batch), 9);
    UNIT_ASSERT_VALUES_EQUAL(GetBatchDataSize(batch->Slice(0, 1)), 3);
    UNIT_ASSERT_VALUES_EQUAL(GetBatchDataSize(batch->Slice(1, 2)), 5);
}

} // namespace

Y_UNIT_TEST_SUITE(CliArrowHelpers) {
    Y_UNIT_TEST(NullArrayDataSize) {
        const auto array = std::make_shared<arrow::NullArray>(9);
        // NullType uses an estimate of eight bytes per value and has no bitmap.
        UNIT_ASSERT_VALUES_EQUAL(GetArrayDataSize(array), 72);
        UNIT_ASSERT_VALUES_EQUAL(GetArrayDataSize(array->Slice(2, 3)), 24);
        UNIT_ASSERT_VALUES_EQUAL(GetArrayDataSize(array->Slice(9, 0)), 0);

        const auto batch = arrow::RecordBatch::Make(
            arrow::schema({arrow::field("value", arrow::null())}), array->length(), {array});
        UNIT_ASSERT_VALUES_EQUAL(GetBatchDataSize(batch), 72);
        UNIT_ASSERT_VALUES_EQUAL(GetBatchDataSize(batch->Slice(9, 0)), 0);
    }

    Y_UNIT_TEST(PaymentBatchSizeAfterSplit) {
        arrow::FixedSizeBinaryBuilder currencies(arrow::fixed_size_binary(3));
        arrow::Decimal128Builder amounts(arrow::decimal128(12, 2));
        arrow::TimestampBuilder paidAt(arrow::timestamp(arrow::TimeUnit::MICRO), arrow::default_memory_pool());
        for (int i = 0; i < 9; ++i) {
            UNIT_ASSERT(currencies.Append("USD").ok());
            UNIT_ASSERT(amounts.Append(arrow::Decimal128(100 + i)).ok());
            UNIT_ASSERT((i % 2 ? paidAt.Append(1700000000000000LL + i) : paidAt.AppendNull()).ok());
        }

        std::shared_ptr<arrow::Array> currency, amount, paid;
        UNIT_ASSERT(currencies.Finish(&currency).ok());
        UNIT_ASSERT(amounts.Finish(&amount).ok());
        UNIT_ASSERT(paidAt.Finish(&paid).ok());
        const auto batch = arrow::RecordBatch::Make(arrow::schema({
            arrow::field("currency", currency->type()), arrow::field("amount", amount->type()),
            arrow::field("paid_at", paid->type()),
        }), 9, {currency, amount, paid});

        // A split must account for the slice's values and the validity bitmap of paid_at.
        constexpr ui64 rowBytes = 3 + 16 + 8;
        UNIT_ASSERT_VALUES_EQUAL(GetBatchDataSize(batch), 9 * rowBytes + 2);
        UNIT_ASSERT_VALUES_EQUAL(GetBatchDataSize(batch->Slice(6, 3)), 3 * rowBytes + 1);
    }

    Y_UNIT_TEST(StringArrayDataSize) {
        CheckBinaryArrayDataSize<arrow::StringType>();
    }

    Y_UNIT_TEST(BinaryArrayDataSize) {
        CheckBinaryArrayDataSize<arrow::BinaryType>();
    }

    Y_UNIT_TEST(LargeStringArrayDataSize) {
        CheckBinaryArrayDataSize<arrow::LargeStringType>();
    }

    Y_UNIT_TEST(LargeBinaryArrayDataSize) {
        CheckBinaryArrayDataSize<arrow::LargeBinaryType>();
    }
}

} // namespace NYdb_cli::NArrow
