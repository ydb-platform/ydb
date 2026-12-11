#include "utils/dq_setup.h"

#include <ydb/library/yql/dq/comp_nodes/dq_hash_combine_block_hash.h>
#include <ydb/library/yql/dq/comp_nodes/type_utils.h>

#include <yql/essentials/minikql/comp_nodes/ut/mkql_computation_node_ut.h>
#include <yql/essentials/minikql/computation/mkql_block_builder.h>
#include <yql/essentials/minikql/computation/mkql_block_reader.h>
#include <yql/essentials/minikql/mkql_string_util.h>

#include <bit>
#include <limits>

namespace NKikimr::NMiniKQL {
namespace {

void CheckHashes(NUdf::EDataSlot slot, const std::vector<NUdf::TUnboxedValue>& samples) {
    TDqSetup<false> setup;
    auto& pb = *setup.PgmBuilder;
    auto graph = setup.BuildGraph(pb.NewDataLiteral<ui32>(0));
    auto& ctx = graph->GetContext();
    const auto* type = pb.NewOptionalType(pb.NewDataType(slot));
    TTypeInfoHelper helper;
    auto converter = MakeBlockItemConverter(helper, type, ctx.Builder->GetPgBuilder());
    const auto update = GetAggregationBlockHashUpdater(slot);
    UNIT_ASSERT(update);

    for (ui32 nullMode = 0; nullMode < 3; ++nullMode) {
        std::vector<NUdf::TUnboxedValue> values;
        auto builder = MakeArrayBuilder(helper, type, ctx.ArrowMemoryPool, 147, &ctx.Builder->GetPgBuilder());
        for (size_t i = 0; i < 147; ++i) {
            auto value = samples[i % samples.size()];
            if (nullMode == 2 || (nullMode == 1 && i % 3 == 0)) {
                value = {};
            }
            builder->Add(converter->MakeItem(value));
            values.push_back(value);
        }
        const auto datum = builder->Build(true);
        const auto slice = datum.array()->Slice(3, 139);
        for (size_t width : {1, 2}) {
            TKeyTypes types(width, {slot, true});
            constexpr ui64 seed = 0x123456789abcdef0ULL;
            const TWideUnboxedHasherFib<true> reference(types, seed);
            std::vector<ui64> hashes(129, seed);
            for (size_t key = 0; key < width; ++key) {
                for (size_t start = 0; start < hashes.size(); start += 17) {
                    update(*slice, 5 + start + key, std::min<size_t>(17, hashes.size() - start),
                        hashes.data() + start, width == 1);
                }
            }
            for (size_t i = 0; i < hashes.size(); ++i) {
                const NUdf::TUnboxedValuePod row[] = {values[8 + i], values[9 + i]};
                UNIT_ASSERT_VALUES_EQUAL_C(hashes[i] * 11400714819323198485ull, reference(row),
                    "slot=" << ui32(slot) << " nullMode=" << nullMode << " width=" << width << " row=" << i);
            }
        }
    }
}

template <typename T>
void CheckNumbers(NUdf::EDataSlot slot) {
    using NUdf::TUnboxedValuePod;
    CheckHashes(slot, {TUnboxedValuePod(T(0)), TUnboxedValuePod(T(1)),
        TUnboxedValuePod(std::numeric_limits<T>::lowest()), TUnboxedValuePod(std::numeric_limits<T>::max())});
}

template <typename T>
void CheckFloats(NUdf::EDataSlot slot, T otherNan) {
    using NUdf::TUnboxedValuePod;
    CheckHashes(slot, {TUnboxedValuePod(T(0.0)), TUnboxedValuePod(T(-0.0)), TUnboxedValuePod(T(1.25)),
        TUnboxedValuePod(T(-2.5)), TUnboxedValuePod(std::numeric_limits<T>::infinity()),
        TUnboxedValuePod(-std::numeric_limits<T>::infinity()), TUnboxedValuePod(std::numeric_limits<T>::quiet_NaN()),
        TUnboxedValuePod(otherNan), TUnboxedValuePod(std::numeric_limits<T>::denorm_min())});
}

}

Y_UNIT_TEST_SUITE(TDqAggregationBlockHashTest) {
    Y_UNIT_TEST(Numbers) {
        using NUdf::EDataSlot;
        CheckNumbers<bool>(EDataSlot::Bool);
        CheckNumbers<i8>(EDataSlot::Int8);
        CheckNumbers<ui8>(EDataSlot::Uint8);
        CheckNumbers<i16>(EDataSlot::Int16);
        CheckNumbers<ui16>(EDataSlot::Uint16);
        CheckNumbers<i32>(EDataSlot::Int32);
        CheckNumbers<ui32>(EDataSlot::Uint32);
        CheckNumbers<i64>(EDataSlot::Int64);
        CheckNumbers<ui64>(EDataSlot::Uint64);
        CheckNumbers<ui16>(EDataSlot::Date);
        CheckNumbers<ui32>(EDataSlot::Datetime);
        CheckNumbers<ui64>(EDataSlot::Timestamp);
        CheckNumbers<i64>(EDataSlot::Interval);
        CheckNumbers<i32>(EDataSlot::Date32);
        CheckNumbers<i64>(EDataSlot::Datetime64);
        CheckNumbers<i64>(EDataSlot::Timestamp64);
        CheckNumbers<i64>(EDataSlot::Interval64);
    }

    Y_UNIT_TEST(Floats) {
        CheckFloats<float>(NUdf::EDataSlot::Float, std::bit_cast<float>(ui32(0xffc00001)));
        CheckFloats<double>(NUdf::EDataSlot::Double, std::bit_cast<double>(ui64(0xfff8000000000001)));
    }

    Y_UNIT_TEST(Strings) {
        TScopedAlloc alloc(__LOCATION__);
        const std::vector<NUdf::TUnboxedValue> samples = {
            MakeString(""), MakeString("short"), MakeString(TStringBuf("embedded\0zero", 13)),
            MakeString("a string too long to fit in an embedded unboxed value")};
        CheckHashes(NUdf::EDataSlot::String, samples);
        CheckHashes(NUdf::EDataSlot::Utf8, samples);
    }

    Y_UNIT_TEST(UnsupportedTypes) {
        UNIT_ASSERT(!GetAggregationBlockHashUpdater(NUdf::EDataSlot::Decimal));
        UNIT_ASSERT(!GetAggregationBlockHashUpdater(NUdf::EDataSlot::TzTimestamp));
        UNIT_ASSERT(!GetAggregationBlockHashUpdater(NUdf::EDataSlot::Uuid));
    }
}

}
