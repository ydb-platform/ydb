#include <benchmark/benchmark.h>

#include <library/cpp/yt/misc/static_initializer.h>

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_test_setup.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_pack.h>
#include <yql/essentials/minikql/computation/test_support/mkql_pack_utf8_uint64_fields.h>

namespace NKikimr::NMiniKQL::NBenchmarks {
namespace {

constexpr ui64 IntegerValue = 123'456'789;
constexpr ui32 SmallIntegerValue = 12'345;
constexpr ui32 SecondPairValue = 67'890;

enum class EPackValue {
    Integer,
    ShortString,
    Pair,
    Tuple,
};

class TPackInput {
public:
    TPackInput()
        : Registry_(CreateFunctionRegistry(CreateBuiltinRegistry()))
        , Alloc_(__LOCATION__)
        , Env_(Alloc_)
        , Builder_(Env_, *Registry_)
        , Memory_("Memory")
        , HolderFactory_(Alloc_.Ref(), Memory_, Registry_.Get())
    {
    }

    std::pair<TType*, NUdf::TUnboxedValue> Make(EPackValue kind) {
        switch (kind) {
            case EPackValue::Integer:
                return {NTest::ConvertToMinikqlType<ui64>(Builder_), NUdf::TUnboxedValuePod(IntegerValue)};
            case EPackValue::ShortString:
                return {NTest::ConvertToMinikqlType<NTest::TUtf8>(Builder_), NUdf::TUnboxedValuePod::Embedded("01234")};
            case EPackValue::Pair:
                return MakePair();
            case EPackValue::Tuple:
                return MakeTuple();
        }
        Y_ENSURE(false, "Unknown pack input");
    }

    const THolderFactory& GetHolderFactory() const {
        return HolderFactory_;
    }

private:
    std::pair<TType*, NUdf::TUnboxedValue> MakePair() {
        auto* type = Builder_.NewDataType(NUdf::TDataType<ui32>::Id);
        auto* tuple = Builder_.NewTupleType({type, type});
        TUnboxedValueVector values;
        values.emplace_back(NUdf::TUnboxedValuePod(SmallIntegerValue));
        values.emplace_back(NUdf::TUnboxedValuePod(SecondPairValue));
        return {tuple, HolderFactory_.VectorAsArray(values)};
    }

    std::pair<TType*, NUdf::TUnboxedValue> MakeTuple() {
        const auto types = NTest::MakeUtf8AndUint64FieldTypes(Builder_);
        auto elements = NTest::MakeUtf8AndUint64FieldValues();
        return {Builder_.NewTupleType(types), HolderFactory_.VectorAsArray(elements)};
    }

    TIntrusivePtr<IFunctionRegistry> Registry_;
    TScopedAlloc Alloc_;
    TTypeEnvironment Env_;
    TProgramBuilder Builder_;
    TMemoryUsageHolder Memory_;
    THolderFactory HolderFactory_;
};

void CheckPackedString(const NUdf::TUnboxedValue& value, TStringBuf expected) {
    const auto actual = value.AsStringRef();
    Y_ENSURE(TStringBuf(actual.Data(), actual.Size()) == expected, "Incorrect packed string");
}

void CheckPackedValue(EPackValue kind, const NUdf::TUnboxedValue& value) {
    switch (kind) {
        case EPackValue::Integer:
            Y_ENSURE(value.Get<ui64>() == IntegerValue, "Incorrect packed integer");
            break;
        case EPackValue::ShortString:
            CheckPackedString(value, "01234");
            break;
        case EPackValue::Pair:
            Y_ENSURE(value.GetElement(0).Get<ui32>() == SmallIntegerValue, "Incorrect first packed element");
            Y_ENSURE(value.GetElement(1).Get<ui32>() == SecondPairValue, "Incorrect second packed element");
            break;
        case EPackValue::Tuple:
            CheckPackedString(value.GetElement(0), "01234567890123456789");
            CheckPackedString(value.GetElement(1), "01234567890");
            Y_ENSURE(!value.GetElement(2).HasValue(), "Packed empty string optional became present");
            Y_ENSURE(value.GetElement(3).Get<ui64>() == SmallIntegerValue, "Incorrect packed tuple integer");
            Y_ENSURE(!value.GetElement(4).HasValue(), "Packed empty integer optional became present");
            Y_ENSURE(value.GetElement(5).Get<ui64>() == SmallIntegerValue, "Incorrect packed optional integer");
            break;
    }
}

template <bool Fast, bool Transport>
void Pack(benchmark::State& state, EPackValue kind) {
    TPackInput input;
    const auto [type, value] = input.Make(kind);
    auto packer = [&] {
        if constexpr (Transport) {
            return TValuePackerTransport<Fast>(/*stable=*/false, type, EValuePackerVersion::V0, NYql::DefaultDatumTestValidationMode);
        } else {
            return TValuePackerGeneric<Fast>(/*stable=*/false, type);
        }
    }();
    auto sample = packer.Pack(value);
    CheckPackedValue(kind, packer.Unpack(std::move(sample), input.GetHolderFactory()));
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        auto packed = packer.Pack(value);
        benchmark::DoNotOptimize(packed);
    }
}

// The ya test runner reserves "::" for the separator between the suite and the benchmark.
void RegisterPackValues(const TString& prefix, void (*pack)(benchmark::State&, EPackValue)) {
    benchmark::RegisterBenchmark((prefix + "/Integer").c_str(), pack, EPackValue::Integer);
    benchmark::RegisterBenchmark((prefix + "/ShortString").c_str(), pack, EPackValue::ShortString);
    benchmark::RegisterBenchmark((prefix + "/Pair").c_str(), pack, EPackValue::Pair);
    benchmark::RegisterBenchmark((prefix + "/Tuple").c_str(), pack, EPackValue::Tuple);
}

YT_STATIC_INITIALIZER({
    RegisterPackValues("Pack/Generic", Pack<false, false>);
    RegisterPackValues("Pack/GenericFast", Pack<true, false>);
    RegisterPackValues("Pack/Transport", Pack<false, true>);
    RegisterPackValues("Pack/TransportFast", Pack<true, true>);
});

} // namespace
} // namespace NKikimr::NMiniKQL::NBenchmarks
