#include "utils/dq_setup.h"
#include "utils/preallocated_spiller.h"

#include <ydb/library/yql/dq/comp_nodes/dq_hash_combine.h>
#include <ydb/library/yql/dq/comp_nodes/dq_hash_operator_serdes.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/minikql/mkql_terminator.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/public/decimal/yql_decimal.h>

#include <util/generic/size_literals.h>
#include <util/generic/scope.h>
#include <util/system/unaligned_mem.h>

#include <bit>
#include <cmath>
#include <limits>
#include <map>

namespace NKikimr::NMiniKQL {
namespace {

using NUdf::TUnboxedValue;
using NUdf::TUnboxedValuePod;
using TRow = std::vector<TUnboxedValue>;

struct TAggregationScenario {
    std::vector<TType*> InputTypes;
    TProgramBuilder::TWideLambda Keys;
    TProgramBuilder::TBinaryWideLambda Init;
    TProgramBuilder::TTernaryWideLambda Update;
    TProgramBuilder::TBinaryWideLambda Finish;
    TDqNativeAggregationParams Native;
    std::function<TRow(TComputationContext&, size_t)> Generate;
    std::function<void()> VerifyTeardown;
    TTestStateSnapshotCallback Snapshot;
    size_t Rows = 0;
    size_t Groups = 0;
};

class TScenarioStream final: public NUdf::TBoxedValue {
public:
    TScenarioStream(const TAggregationScenario& scenario, TComputationContext& ctx, std::function<void(size_t)> beforeRow)
        : Scenario(scenario)
        , Ctx(ctx)
        , BeforeRow(std::move(beforeRow))
    {}

    NUdf::EFetchStatus WideFetch(TUnboxedValue* output, ui32 width) final {
        if (Row == Scenario.Rows) {
            return NUdf::EFetchStatus::Finish;
        }
        if (!Yielded && Row % 37 == 0) {
            Yielded = true;
            return NUdf::EFetchStatus::Yield;
        }
        Yielded = false;
        BeforeRow(Row);
        auto values = Scenario.Generate(Ctx, Row++);
        UNIT_ASSERT_VALUES_EQUAL(width, values.size());
        std::move(values.begin(), values.end(), output);
        return NUdf::EFetchStatus::Ok;
    }

private:
    const TAggregationScenario& Scenario;
    TComputationContext& Ctx;
    std::function<void(size_t)> BeforeRow;
    size_t Row = 0;
    bool Yielded = false;
};

TRuntimeNode AvgOperand(TDqProgramBuilder& pb, TRuntimeNode value, TDataDecimalType* decimal) {
    return decimal ? pb.ToDecimal(value, NYql::NDecimal::MaxPrecision, decimal->GetParams().second) :
        pb.Convert(value, pb.NewDataType(NUdf::TDataType<double>::Id));
}

TRuntimeNode AvgInit(TDqProgramBuilder& pb, TRuntimeNode input, bool merge, TDataDecimalType* decimal = nullptr) {
    if (merge) {
        return input;
    }
    const auto pair = [&](TRuntimeNode value) {
        return pb.NewTuple({AvgOperand(pb, value, decimal), pb.NewDataLiteral<ui64>(1)});
    };
    if (!input.GetStaticType()->IsOptional()) {
        return pair(input);
    }
    TType* sum = decimal ? TDataDecimalType::Create(NYql::NDecimal::MaxPrecision, decimal->GetParams().second, pb.GetTypeEnvironment()) :
        pb.NewDataType(NUdf::TDataType<double>::Id);
    auto* type = pb.NewOptionalType(pb.NewTupleType({sum, pb.NewDataType(NUdf::TDataType<ui64>::Id)}));
    return pb.IfPresent({input}, [&](TRuntimeNode::TList args) { return pb.NewOptional(pair(args[0])); }, pb.NewEmptyOptional(type));
}

TRuntimeNode AvgUpdate(TDqProgramBuilder& pb, TRuntimeNode input, TRuntimeNode state, bool merge, TDataDecimalType* decimal = nullptr) {
    const auto pair = [&](TRuntimeNode value, TRuntimeNode previous) {
        return pb.NewTuple({pb.AggrAdd(pb.Nth(previous, 0), merge ? pb.Nth(value, 0) : AvgOperand(pb, value, decimal)),
            merge ? pb.AggrAdd(pb.Nth(previous, 1), pb.Nth(value, 1)) : pb.Increment(pb.Nth(previous, 1))});
    };
    if (!state.GetStaticType()->IsOptional()) {
        return pair(input, state);
    }
    return pb.IfPresent({state}, [&](TRuntimeNode::TList args) {
        const auto previous = args[0];
        return pb.IfPresent({input}, [&](TRuntimeNode::TList args) { return pb.NewOptional(pair(args[0], previous)); }, pb.NewOptional(previous));
    }, AvgInit(pb, input, merge, decimal));
}

TRuntimeNode AvgFinish(TDqProgramBuilder& pb, TRuntimeNode state, TDataDecimalType* decimal = nullptr) {
    const auto divide = [&](TRuntimeNode pair) {
        const auto sum = pb.Nth(pair, 0);
        const auto count = pb.Nth(pair, 1);
        return decimal ? pb.ToDecimal(pb.DecimalDiv(sum, count), decimal->GetParams().first, decimal->GetParams().second) :
            pb.Div(sum, count);
    };
    if (!state.GetStaticType()->IsOptional()) {
        return divide(state);
    }
    return pb.IfPresent({state}, [&](TRuntimeNode::TList args) { return pb.NewOptional(divide(args[0])); },
        pb.NewEmptyOptional(pb.NewOptionalType(decimal ? decimal : pb.NewDataType(NUdf::TDataType<double>::Id))));
}

enum class EFinish { Average, Partial, Wrapped, UnwrappedAverage, Pruned };

struct TNumericScenario {
    bool Optional = true;
    bool Merge = false;
    bool InputFirst = true;
    EFinish Finish = EFinish::Average;
    size_t Rows = 17 * 8;
};

template <typename T>
TAggregationScenario NumericScenario(TDqProgramBuilder& pb, TNumericScenario options) {
    TAggregationScenario result;
    auto* data = pb.NewDataType(NUdf::TDataType<T>::Id);
    auto* pair = pb.NewTupleType({pb.NewDataType(NUdf::TDataType<double>::Id), pb.NewDataType(NUdf::TDataType<ui64>::Id)});
    result.InputTypes = {pb.NewDataType(NUdf::TDataType<ui32>::Id), options.Optional ? pb.NewOptionalType(data) : data,
        pb.NewDataType(NUdf::TDataType<char*>::Id), options.Optional ? pb.NewOptionalType(pair) : pair};
    result.Keys = [](TRuntimeNode::TList items) -> TRuntimeNode::TList { return {items[0]}; };
    result.Init = [&, options](TRuntimeNode::TList, TRuntimeNode::TList items) -> TRuntimeNode::TList {
        return {AvgInit(pb, items[options.Merge ? 3 : 1], options.Merge), items[1], items[1], items[1],
            AvgInit(pb, items[0], false), items[2]};
    };
    result.Update = [&, options](TRuntimeNode::TList, TRuntimeNode::TList items, TRuntimeNode::TList state) -> TRuntimeNode::TList {
        return {AvgUpdate(pb, items[options.Merge ? 3 : 1], state[0], options.Merge),
            options.InputFirst ? pb.AggrMin(items[1], state[1]) : pb.AggrMin(state[1], items[1]),
            options.InputFirst ? pb.AggrMax(items[1], state[2]) : pb.AggrMax(state[2], items[1]),
            options.Optional ? pb.Coalesce(state[3], items[1]) : state[3], AvgUpdate(pb, items[0], state[4], false), state[5]};
    };
    result.Finish = [&, options](TRuntimeNode::TList keys, TRuntimeNode::TList state) -> TRuntimeNode::TList {
        TRuntimeNode value = options.Finish == EFinish::Partial ? state[0] : AvgFinish(pb, state[0]);
        if (options.Finish == EFinish::Wrapped) {
            value = options.Optional ? pb.Unwrap(value, pb.NewDataLiteral<NUdf::EDataSlot::String>("native AVG unwrap"), __FILE__, __LINE__, 0) :
                pb.NewOptional(value);
        }
        if (options.Finish == EFinish::UnwrappedAverage) {
            value = AvgFinish(pb, pb.Unwrap(state[0], pb.NewDataLiteral<NUdf::EDataSlot::String>("native AVG unwrap"), __FILE__, __LINE__, 0));
        }
        TRuntimeNode::TList output = {keys[0], value, state[1], state[2], state[3], AvgFinish(pb, state[4]), state[5]};
        if (options.Finish == EFinish::Pruned) {
            output.erase(output.begin() + 1);
        }
        return output;
    };
    const bool pruned = options.Finish == EFinish::Pruned;
    const TString finalizer = options.Finish == EFinish::UnwrappedAverage ? "avg_unwrap" :
        options.Finish == EFinish::Partial ? "identity" : options.Finish == EFinish::Wrapped ?
        (options.Optional ? "avg_unwrap" : "avg_just") : "avg";
    result.Native = {1, {
        {options.Merge ? "avg_merge" : "avg", finalizer, {options.Merge ? 3U : 1U}, pruned ? std::vector<ui32>{} : std::vector<ui32>{1}, {0}},
        {"min", "identity", {1}, {pruned ? 1U : 2U}, {1}},
        {"max", "identity", {1}, {pruned ? 2U : 3U}, {2}},
        {"some", "identity", {1}, {pruned ? 3U : 4U}, {3}},
        {"avg", "avg", {0}, {pruned ? 4U : 5U}, {4}},
    }};
    result.Rows = options.Rows;
    result.Groups = std::min<size_t>(17, options.Rows);
    result.Generate = [options](TComputationContext& ctx, size_t row) {
        const ui32 group = row % 17;
        const size_t iteration = row / 17;
        T value = static_cast<T>(iteration * 7 + group);
        if constexpr (std::is_signed_v<T>) {
            value = static_cast<T>(i64(iteration * 7 + group) - 29);
        }
        if constexpr (std::is_integral_v<T>) {
            if (group == 1) {
                value = iteration % 2 ? std::numeric_limits<T>::lowest() : std::numeric_limits<T>::max();
            }
        } else {
            if (group == 1) {
                value = std::numeric_limits<T>::quiet_NaN();
            } else if (group == 2) {
                value = iteration % 2 ? T(-0.0) : T(0.0);
            } else if (group == 3 && iteration % 2) {
                value = std::numeric_limits<T>::quiet_NaN();
            } else if (group == 4) {
                value = iteration % 2 ? -std::numeric_limits<T>::infinity() : std::numeric_limits<T>::infinity();
            }
        }
        const bool present = !options.Optional || (group && iteration % 3 != 0);
        TUnboxedValue partial;
        if (present) {
            TUnboxedValue* fields = nullptr;
            partial = ctx.HolderFactory.CreateDirectArrayHolder(2, fields);
            fields[0] = TUnboxedValuePod(static_cast<double>(value));
            fields[1] = TUnboxedValuePod(group == 5 ? (iteration % 2 ? ui64{1} : Max<ui64>()) : ui64{iteration % 3});
        }
        return TRow{TUnboxedValuePod(group), present ? TUnboxedValuePod(value) : TUnboxedValuePod{},
            TUnboxedValuePod(NUdf::TStringValue("a residual string owned by the aggregation state")), std::move(partial)};
    };
    return result;
}

struct TDecimalScenario {
    ui8 Precision = 9;
    ui8 Scale = 2;
    bool Optional = true;
    EFinish Finish = EFinish::Average;
    size_t Rows = 17 * 8;
    bool UniqueKeys = false;
};

TAggregationScenario DecimalScenario(TDqProgramBuilder& pb, TDecimalScenario options) {
    using namespace NYql::NDecimal;
    auto* decimal = TDataDecimalType::Create(options.Precision, options.Scale, pb.GetTypeEnvironment());
    auto* sum = TDataDecimalType::Create(MaxPrecision, options.Scale, pb.GetTypeEnvironment());
    auto* pair = pb.NewTupleType({sum, pb.NewDataType(NUdf::TDataType<ui64>::Id)});
    TAggregationScenario result;
    result.InputTypes = {pb.NewDataType(NUdf::TDataType<ui32>::Id), options.Optional ? pb.NewOptionalType(decimal) : decimal,
        pb.NewDataType(NUdf::TDataType<char*>::Id), options.Optional ? pb.NewOptionalType(pair) : pair};
    result.Keys = [](TRuntimeNode::TList items) -> TRuntimeNode::TList { return {items[0]}; };
    result.Init = [&, decimal](TRuntimeNode::TList, TRuntimeNode::TList items) -> TRuntimeNode::TList {
        return {AvgOperand(pb, items[1], decimal), pb.AggrCountInit(items[1]), items[1], items[1], items[1], items[2],
            AvgInit(pb, items[1], false, decimal), items[3]};
    };
    result.Update = [&, decimal, options](TRuntimeNode::TList, TRuntimeNode::TList items, TRuntimeNode::TList state) -> TRuntimeNode::TList {
        return {pb.AggrAdd(state[0], AvgOperand(pb, items[1], decimal)), pb.AggrCountUpdate(items[1], state[1]),
            pb.AggrMin(items[1], state[2]), pb.AggrMax(items[1], state[3]), options.Optional ? pb.Coalesce(state[4], items[1]) : state[4],
            state[5], AvgUpdate(pb, items[1], state[6], false, decimal), AvgUpdate(pb, items[3], state[7], true, decimal)};
    };
    result.Finish = [&, decimal, options](TRuntimeNode::TList keys, TRuntimeNode::TList state) {
        for (ui32 i : {6U, 7U}) {
            if (options.Finish == EFinish::Partial) {
                continue;
            }
            if (options.Finish == EFinish::UnwrappedAverage) {
                state[i] = pb.Unwrap(state[i], pb.NewDataLiteral<NUdf::EDataSlot::String>("Decimal AVG"), __FILE__, __LINE__, 0);
            }
            state[i] = AvgFinish(pb, state[i], decimal);
            if (options.Finish == EFinish::Wrapped) {
                state[i] = options.Optional ?
                    pb.Unwrap(state[i], pb.NewDataLiteral<NUdf::EDataSlot::String>("Decimal AVG"), __FILE__, __LINE__, 0) :
                    pb.NewOptional(state[i]);
            }
        }
        keys.insert(keys.end(), state.begin(), state.end());
        return keys;
    };
    const TString finalizer = options.Finish == EFinish::Partial ? "identity" : options.Finish == EFinish::Average ? "avg" :
        options.Optional ? "avg_unwrap" : "avg_just";
    result.Native = {1, {
        {"sum", "identity", {1}, {1}, {0}},
        {options.Optional ? "count_present" : "count_rows", "identity", options.Optional ? std::vector<ui32>{1} : std::vector<ui32>{}, {2}, {1}},
        {"min", "identity", {1}, {3}, {2}}, {"max", "identity", {1}, {4}, {3}}, {"some", "identity", {1}, {5}, {4}},
        {"avg", finalizer, {1}, {7}, {6}}, {"avg_merge", finalizer, {3}, {8}, {7}},
    }};
    result.Rows = options.Rows;
    result.Groups = options.UniqueKeys ? options.Rows : std::min<size_t>(17, options.Rows);
    result.Generate = [options](TComputationContext& ctx, size_t row) {
        const ui32 group = row % 17;
        const ui32 key = options.UniqueKeys ? row : group;
        const size_t iteration = row / 17;
        const bool present = !options.Optional || (group && (group != 1 || iteration % 3));
        const TInt128 largest = GetBounds(options.Precision).second - 1;
        TInt128 value = 0;
        ui64 count = 1;
        switch (group) {
            case 1: value = iteration % 2 ? -1 : 1; break;
            case 2: value = 2 + iteration % 2; break;
            case 3: value = 3 + iteration % 2; break;
            case 4: value = -TInt128(2 + iteration % 2); break;
            case 5: value = -TInt128(3 + iteration % 2); break;
            case 6: value = largest; break;
            case 7: value = -largest; break;
            case 8: value = iteration % 2 ? Nan() : Inf(); break;
            case 9: value = iteration % 2 ? Inf() : -Inf(); break;
            case 10: value = iteration % 2 ? -largest : Nan(); break;
            case 11: value = largest; count = iteration % 2; break;
            case 12: value = -largest; count = iteration % 2; break;
            case 13: value = 1; count = iteration % 2 ? Max<ui64>() : 1; break;
            case 14: count = 0; break;
            case 15: value = -1; count = 0; break;
            case 16: value = 7; count = iteration % 3 + 1; break;
        }
        TUnboxedValue partial;
        if (present) {
            TUnboxedValue* fields = nullptr;
            partial = ctx.HolderFactory.CreateDirectArrayHolder(2, fields);
            fields[0] = TUnboxedValuePod(value);
            fields[1] = TUnboxedValuePod(count);
        }
        return TRow{TUnboxedValuePod(key), present ? TUnboxedValuePod(value) : TUnboxedValuePod{},
            TUnboxedValuePod(NUdf::TStringValue("a residual string owned by the aggregation state")), std::move(partial)};
    };
    return result;
}

TString CanonicalValue(const TUnboxedValuePod& value, TType* type) {
    if (type->IsOptional()) {
        if (!value) {
            return "null";
        }
        type = AS_TYPE(TOptionalType, type)->GetItemType();
    }
    if (type->IsTuple()) {
        TString result = "(";
        const auto* tuple = AS_TYPE(TTupleType, type);
        for (ui32 i = 0; i < tuple->GetElementsCount(); ++i) {
            result += CanonicalValue(value.GetElement(i), tuple->GetElementType(i)) + ";";
        }
        return result + ")";
    }
    const auto slot = *AS_TYPE(TDataType, type)->GetDataSlot();
    switch (slot) {
        case NUdf::EDataSlot::String: return TString(value.AsStringRef());
        case NUdf::EDataSlot::Decimal: return NYql::NDecimal::ToString(value.GetInt128(), NYql::NDecimal::MaxPrecision);
        case NUdf::EDataSlot::Double:
            return std::isnan(value.Get<double>()) ? TString("nan") : ToString(std::bit_cast<ui64>(value.Get<double>()));
        case NUdf::EDataSlot::Float:
            return std::isnan(value.Get<float>()) ? TString("nan") : ToString(std::bit_cast<ui32>(value.Get<float>()));
#define INTEGER_VALUE(slot, type) case NUdf::EDataSlot::slot: return ToString(value.Get<type>())
        INTEGER_VALUE(Int8, i8); INTEGER_VALUE(Uint8, ui8); INTEGER_VALUE(Int16, i16); INTEGER_VALUE(Uint16, ui16);
        INTEGER_VALUE(Int32, i32); INTEGER_VALUE(Uint32, ui32); INTEGER_VALUE(Int64, i64); INTEGER_VALUE(Uint64, ui64);
#undef INTEGER_VALUE
        default: UNIT_FAIL("Unexpected scenario result type");
    }
    Y_UNREACHABLE();
}

enum class EOperator { Reference, Aggregate, Combine };
enum class EMerge { None, Generic, Native };

struct TRunOptions {
    EOperator Operator = EOperator::Aggregate;
    bool Blocks = false;
    bool Flow = false;
    bool Spilling = false;
    bool Bypass = false;
    bool EarlyStop = false;
    bool Native = true;
    EMerge Merge = EMerge::None;
};

using TResults = std::map<ui32, std::vector<TString>>;

template <bool LLVM, typename TFactory>
TResults RunScenario(TFactory makeScenario, TRunOptions options) {
    TDqSetup<LLVM, true> setup;
    setup.Alloc.Ref().ForcefullySetMemoryYellowZone(false);
    Y_DEFER { setup.Alloc.Ref().ForcefullySetMemoryYellowZone(false); };
    auto& pb = setup.GetDqProgramBuilder();
    auto scenario = makeScenario(pb);
    Y_DEFER {
        if (scenario.VerifyTeardown) {
            scenario.VerifyTeardown();
        }
    };
    const auto source = TCallableBuilder(pb.GetTypeEnvironment(), "ExternalNode", pb.NewStreamType(pb.NewMultiType(scenario.InputTypes))).Build();
    TRuntimeNode root(source, false);
    if (options.Operator == EOperator::Reference) {
        // A negative limit retains groups across input yields
        root = pb.FromFlow(pb.WideCombiner(pb.ToFlow(root, {}), -i64(128_MB), scenario.Keys, scenario.Init, scenario.Update, scenario.Finish));
    } else {
        if (options.Blocks) {
            root = pb.WideToBlocks(root);
        }
        if (options.Flow) {
            root = pb.ToFlow(root, {});
        }
        const auto native = options.Native ? scenario.Native : TDqNativeAggregationParams{};
        root = options.Operator == EOperator::Combine ? pb.DqHashCombine(root, 128_MB, scenario.Keys, scenario.Init, scenario.Update, scenario.Finish, native) :
            pb.DqHashAggregate(root, options.Spilling, scenario.Keys, scenario.Init, scenario.Update, scenario.Finish, native);
        if (options.Merge != EMerge::None) {
            UNIT_ASSERT(options.Operator == EOperator::Combine);
            root = pb.DqHashAggregate(root, options.Spilling, scenario.Keys, scenario.Init, scenario.Update, scenario.Finish,
                options.Merge == EMerge::Native ? scenario.Native : TDqNativeAggregationParams{});
        }
        if (options.Flow) {
            root = pb.FromFlow(root);
        }
        if (options.Blocks) {
            root = pb.WideFromBlocks(root);
        }
    }
    const auto* resultType = AS_TYPE(TMultiType, AS_TYPE(TStreamType, root.GetStaticType())->GetItemType());
    bool bypassActivated = false;
    bool readSpilledBuckets = false;
    auto graph = setup.BuildGraph(root, {source});
    if (options.Operator != EOperator::Reference) {
        for (const auto& node : graph->GetNodes()) {
            if (auto* test = dynamic_cast<TDqHashCombineTestPoints*>(node.Get())) {
                test->SetTestStateCallback([&](const TDqHashCombineTestState& state) {
                    bypassActivated |= state.BypassActivated;
                    readSpilledBuckets |= state.SpillingBucketsRead > 0;
                });
                test->SetStateSnapshotOnDestroy(scenario.Snapshot);
            }
        }
    }
    if (options.Spilling) {
        graph->GetContext().SpillerFactory = std::make_shared<TSlowSpillerFactory>(std::make_shared<TPreallocatedSpillerFactory>(4_MB));
    }
    graph->GetEntryPoint(0, true)->SetValue(graph->GetContext(), TUnboxedValuePod(new TScenarioStream(scenario, graph->GetContext(), [&](size_t row) {
        // Trigger the first drain while the combiner is still inserting distinct keys
        if ((options.Bypass && row == scenario.Rows / 3) || (options.Spilling && row == scenario.Rows / 2)) {
            setup.Alloc.Ref().ForcefullySetMemoryYellowZone(true);
        }
    })));
    auto stream = graph->GetValue();
    TRow row(resultType->GetElementsCount());
    TResults results;
    for (;;) {
        const auto status = stream.WideFetch(row.data(), row.size());
        if (status == NUdf::EFetchStatus::Finish) {
            break;
        }
        if (status == NUdf::EFetchStatus::Yield) {
            Sleep(TDuration::MilliSeconds(1));
            continue;
        }
        std::vector<TString> values;
        for (ui32 i = 1; i < row.size(); ++i) {
            values.push_back(CanonicalValue(row[i], resultType->GetElementType(i)));
        }
        UNIT_ASSERT(results.emplace(row[0].Get<ui32>(), std::move(values)).second);
        if (options.EarlyStop && (!options.Spilling || readSpilledBuckets)) {
            break;
        }
    }
    if (!options.EarlyStop) {
        UNIT_ASSERT_VALUES_EQUAL(results.size(), scenario.Groups);
    }
    UNIT_ASSERT_VALUES_EQUAL(readSpilledBuckets, options.Spilling);
    UNIT_ASSERT_VALUES_EQUAL(bypassActivated, options.Bypass);
    return results;
}

template <bool LLVM, typename TFactory>
void CompareScenario(TFactory factory, TRunOptions options = {}) {
    const auto expected = RunScenario<LLVM>(factory, {.Operator = EOperator::Reference});
    const auto actual = RunScenario<LLVM>(factory, options);
    for (const auto& [key, row] : actual) {
        UNIT_ASSERT_C(expected.contains(key), key);
        UNIT_ASSERT_VALUES_EQUAL_C(row.size(), expected.at(key).size(), key);
        for (ui32 i = 0; i < row.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(row[i], expected.at(key)[i], "key=" << key << " column=" << i);
        }
    }
    if (!options.EarlyStop) {
        UNIT_ASSERT_VALUES_EQUAL(actual.size(), expected.size());
    }
}

template <typename T>
void CheckNumericType() {
    for (const bool optional : {false, true}) {
        const auto factory = [=](TDqProgramBuilder& pb) { return NumericScenario<T>(pb, {.Optional = optional}); };
        CompareScenario<false>(factory);
        CompareScenario<false>(factory, {.Operator = EOperator::Combine, .Flow = true});
        CompareScenario<false>(factory, {.Blocks = true});
    }
}

} // namespace

Y_UNIT_TEST_SUITE(TDqNativeAggregationTest) {
    Y_UNIT_TEST(OversizedDecimalAvgState) {
        const auto factory = [](TDqProgramBuilder& pb) {
            // The packed state needs 65,504 bytes including the key
            constexpr ui32 width = 2729;
            auto scenario = DecimalScenario(pb, {.Optional = false, .Rows = 34});
            scenario.Init = [](TRuntimeNode::TList, TRuntimeNode::TList items) {
                TRuntimeNode::TList result;
                for (ui32 i = 0; i < width; ++i) {
                    result.push_back(items[3]);
                }
                return result;
            };
            scenario.Update = [&pb](TRuntimeNode::TList, TRuntimeNode::TList items, TRuntimeNode::TList state) {
                for (auto& pair : state) {
                    pair = AvgUpdate(pb, items[3], pair, true);
                }
                return state;
            };
            scenario.Finish = [](TRuntimeNode::TList keys, TRuntimeNode::TList state) {
                keys.insert(keys.end(), state.begin(), state.end());
                return keys;
            };
            scenario.Native.Descriptors.clear();
            for (ui32 i = 0; i < width; ++i) {
                scenario.Native.Descriptors.push_back({"avg_merge", "identity", {3}, {i + 1}, {i}});
            }
            return scenario;
        };
        const auto expected = RunScenario<false>(factory, {.Native = false});
        UNIT_ASSERT(expected == RunScenario<false>(factory, {.Operator = EOperator::Combine, .Flow = true}));
        UNIT_ASSERT(expected == RunScenario<false>(factory, {.Spilling = true}));
    }

    Y_UNIT_TEST(OversizedSpillInput) {
        CompareScenario<false>([](TDqProgramBuilder& pb) {
            constexpr ui32 width = 64_KB / sizeof(TUnboxedValuePod);
            TAggregationScenario scenario;
            scenario.InputTypes.assign(width, pb.NewDataType(NUdf::TDataType<ui64>::Id));
            scenario.InputTypes.front() = pb.NewDataType(NUdf::TDataType<ui32>::Id);
            scenario.Keys = [](TRuntimeNode::TList items) -> TRuntimeNode::TList { return {items.front()}; };
            scenario.Init = [](TRuntimeNode::TList, TRuntimeNode::TList items) -> TRuntimeNode::TList { return {items.back()}; };
            scenario.Update = [&pb](TRuntimeNode::TList, TRuntimeNode::TList items, TRuntimeNode::TList state) -> TRuntimeNode::TList {
                return {pb.AggrAdd(state[0], items.back())};
            };
            scenario.Finish = [](TRuntimeNode::TList keys, TRuntimeNode::TList state) -> TRuntimeNode::TList { return {keys[0], state[0]}; };
            scenario.Native = {1, {{"sum", "identity", {width - 1}, {1}, {0}}}};
            scenario.Rows = 16;
            scenario.Groups = 2;
            scenario.Generate = [](TComputationContext&, size_t row) {
                TRow values(width, TUnboxedValuePod(ui64{0}));
                values.front() = TUnboxedValuePod(ui32(row % 2));
                values.back() = TUnboxedValuePod(ui64(row + 1));
                return values;
            };
            return scenario;
        }, {.Spilling = true});
    }

    Y_UNIT_TEST_TWIN(BypassAndMergeNullableStates, Blocks) {
        const auto factory = [](TDqProgramBuilder& pb) {
            // Alternate native SUM and residual MIN across two validity words
            constexpr ui32 width = 34;
            constexpr ui32 groups = 1536;
            TAggregationScenario scenario;
            scenario.InputTypes.push_back(pb.NewDataType(NUdf::TDataType<ui32>::Id));
            scenario.Native.Version = 1;
            for (ui32 i = 0; i < width; ++i) {
                scenario.InputTypes.push_back(pb.NewOptionalType(pb.NewDataType(NUdf::TDataType<i64>::Id)));
                if (i % 2 == 0) {
                    scenario.Native.Descriptors.push_back({"sum", "identity", {i + 1}, {i + 1}, {i}});
                }
            }
            scenario.Keys = [](TRuntimeNode::TList items) -> TRuntimeNode::TList { return {items[0]}; };
            scenario.Init = [](TRuntimeNode::TList, TRuntimeNode::TList items) {
                items.erase(items.begin());
                return items;
            };
            scenario.Update = [&pb](TRuntimeNode::TList, TRuntimeNode::TList items, TRuntimeNode::TList state) {
                for (ui32 i = 0; i < width; ++i) {
                    state[i] = i % 2 == 0 ? pb.AggrAdd(state[i], items[i + 1]) : pb.AggrMin(state[i], items[i + 1]);
                }
                return state;
            };
            scenario.Finish = [](TRuntimeNode::TList keys, TRuntimeNode::TList state) {
                keys.insert(keys.end(), state.begin(), state.end());
                return keys;
            };
            scenario.Groups = groups;
            scenario.Rows = 2 * groups;
            scenario.Generate = [](TComputationContext&, size_t row) {
                const ui32 key = row % groups;
                TRow values{TUnboxedValuePod(key)};
                for (ui32 i = 0; i < width; ++i) {
                    const auto pattern = (key + i) % 5;
                    const bool present = pattern && pattern != 1 + row / groups;
                    values.push_back(present ? TUnboxedValuePod(i64(i + 1) - i64(row)) : TUnboxedValuePod{});
                }
                return values;
            };
            return scenario;
        };
        for (const auto& [native, merge] : {std::pair{true, EMerge::Native}, {true, EMerge::Generic}, {false, EMerge::Native}}) {
            CompareScenario<false>(factory, {.Operator = EOperator::Combine, .Blocks = Blocks, .Flow = !Blocks,
                .Bypass = true, .Native = native, .Merge = merge});
        }
        CompareScenario<false>(factory, {.Blocks = Blocks, .Spilling = true});
    }

    Y_UNIT_TEST(DecimalTypes) {
        for (const bool optional : {false, true}) {
            for (const auto& [precision, scale] : {std::pair{1U, 0U}, {9U, 2U}, {35U, 0U}, {35U, 35U}}) {
                const auto factory = [=](TDqProgramBuilder& pb) {
                    return DecimalScenario(pb, {.Precision = ui8(precision), .Scale = ui8(scale), .Optional = optional});
                };
                CompareScenario<false>(factory, {.Native = false});
                CompareScenario<false>(factory, {.Operator = EOperator::Combine, .Flow = true});
                CompareScenario<false>(factory, {.Blocks = true});
            }
        }
        for (const size_t rows : {0U, 1U, 17U}) {
            CompareScenario<false>([=](TDqProgramBuilder& pb) { return DecimalScenario(pb, {.Rows = rows}); });
        }
        CompareScenario<true>([](TDqProgramBuilder& pb) { return DecimalScenario(pb, {}); }, {.Flow = true});
    }

    Y_UNIT_TEST(DecimalSpilling) {
        for (const auto finish : {EFinish::Average, EFinish::Partial}) {
            TDecimalScenario options{.Precision = 30, .Scale = 2, .Finish = finish, .Rows = 17 * 128};
            const auto factory = [&](TDqProgramBuilder& pb) { return DecimalScenario(pb, options); };
            CompareScenario<false>(factory, {.Spilling = true});
            CompareScenario<false>(factory, {.Blocks = true, .Spilling = true});
            CompareScenario<false>(factory, {.Spilling = true, .EarlyStop = true});

            options.UniqueKeys = finish == EFinish::Partial;
            CompareScenario<false>(factory, {.Operator = EOperator::Combine, .Blocks = true, .Bypass = options.UniqueKeys});
        }
    }

    Y_UNIT_TEST(DecimalWrappers) {
        CompareScenario<false>([](TDqProgramBuilder& pb) { return DecimalScenario(pb, {.Optional = false, .Finish = EFinish::Wrapped}); });
        TThrowingBindTerminator terminator;
        for (const auto finish : {EFinish::Wrapped, EFinish::UnwrappedAverage}) {
            const auto factory = [=](TDqProgramBuilder& pb) { return DecimalScenario(pb, {.Finish = finish}); };
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunScenario<false>(factory, {}), TTerminateException, "Decimal AVG");
            CompareScenario<false>([=](TDqProgramBuilder& pb) {
                auto scenario = factory(pb);
                scenario.Generate = DecimalScenario(pb, {.Optional = false}).Generate;
                return scenario;
            });
        }
    }

    Y_UNIT_TEST(RejectDecimalAccumulatorMismatch) {
        for (const bool rescale : {false, true}) {
            const auto factory = [=](TDqProgramBuilder& pb) {
                auto scenario = DecimalScenario(pb, {.Optional = false});
                const auto cast = [&, rescale](TRuntimeNode value) {
                    return rescale ? pb.ToDecimal(value, 35, 3) : pb.ToDecimal(value, 14, 2);
                };
                scenario.Init = [cast](TRuntimeNode::TList, TRuntimeNode::TList items) -> TRuntimeNode::TList {
                    return {cast(items[1])};
                };
                scenario.Update = [&, cast](TRuntimeNode::TList, TRuntimeNode::TList items, TRuntimeNode::TList state) -> TRuntimeNode::TList {
                    return {pb.AggrAdd(state[0], cast(items[1]))};
                };
                scenario.Finish = [](TRuntimeNode::TList keys, TRuntimeNode::TList state) -> TRuntimeNode::TList {
                    return {keys[0], state[0]};
                };
                scenario.Native.Descriptors.resize(1);
                return scenario;
            };
            CompareScenario<false>(factory, {.Native = false});
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunScenario<false>(factory, {}), yexception, "Invalid native sum accumulator type");
        }
    }

    Y_UNIT_TEST(RejectDecimalRescaling) {
        const auto factory = [](TDqProgramBuilder& pb) {
            auto scenario = DecimalScenario(pb, {.Optional = false});
            const auto finish = scenario.Finish;
            scenario.Finish = [&, finish](TRuntimeNode::TList keys, TRuntimeNode::TList state) {
                auto result = finish(keys, state);
                result[7] = pb.ToDecimal(pb.DecimalDiv(pb.Nth(state[6], 0), pb.Nth(state[6], 1)), 9, 1);
                return result;
            };
            return scenario;
        };
        CompareScenario<false>(factory, {.Native = false});
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunScenario<false>(factory, {}), yexception, "Native AVG finalizer mismatch");
    }

    Y_UNIT_TEST(NumericTypes) {
        CheckNumericType<i8>();
        CheckNumericType<ui8>();
        CheckNumericType<i16>();
        CheckNumericType<ui16>();
        CheckNumericType<i32>();
        CheckNumericType<ui32>();
        CheckNumericType<i64>();
        CheckNumericType<ui64>();
        CheckNumericType<float>();
        CheckNumericType<double>();
    }

    Y_UNIT_TEST(SelectionDirectFinalization) {
        const auto factory = [](TDqProgramBuilder& pb) {
            auto scenario = NumericScenario<i8>(pb, {});
            scenario.Init = [](TRuntimeNode::TList, TRuntimeNode::TList items) -> TRuntimeNode::TList {
                return {items[1], items[1], items[1], items[2]};
            };
            scenario.Update = [&](TRuntimeNode::TList, TRuntimeNode::TList items, TRuntimeNode::TList state) -> TRuntimeNode::TList {
                return {pb.AggrMin(items[1], state[0]), pb.AggrMax(items[1], state[1]), pb.Coalesce(state[2], items[1]), state[3]};
            };
            scenario.Finish = [](TRuntimeNode::TList keys, TRuntimeNode::TList state) {
                keys.insert(keys.end(), state.begin(), state.end());
                return keys;
            };
            scenario.Native = {1, {{"min", "identity", {1}, {1}, {0}}, {"max", "identity", {1}, {2}, {1}},
                {"some", "identity", {1}, {3}, {2}}}};
            return scenario;
        };
        CompareScenario<false>(factory);
        CompareScenario<false>(factory, {.Operator = EOperator::Combine, .Flow = true});
        CompareScenario<false>(factory, {.Spilling = true});
    }

    Y_UNIT_TEST(OperandOrder) {
        for (const bool optional : {false, true}) {
            CompareScenario<false>([=](TDqProgramBuilder& pb) { return NumericScenario<double>(pb, {.Optional = optional, .InputFirst = false}); });
        }
    }

    Y_UNIT_TEST(AvgBoundaries) {
        for (const bool merge : {false, true}) {
            for (const bool optional : {false, true}) {
                for (const auto finish : {EFinish::Average, EFinish::Partial, EFinish::Pruned}) {
                    const auto factory = [=](TDqProgramBuilder& pb) {
                        return NumericScenario<i32>(pb, {.Optional = optional, .Merge = merge, .Finish = finish});
                    };
                    CompareScenario<false>(factory);
                    CompareScenario<false>(factory, {.Operator = EOperator::Combine});
                    CompareScenario<false>(factory, {.Native = false});
                }
            }
        }
        CompareScenario<false>([](TDqProgramBuilder& pb) { return NumericScenario<i32>(pb, {.Optional = false, .Finish = EFinish::Wrapped}); });
        for (const size_t rows : {0U, 1U, 17U}) {
            CompareScenario<false>([=](TDqProgramBuilder& pb) { return NumericScenario<double>(pb, {.Rows = rows}); });
        }
    }

    Y_UNIT_TEST(SpillingAndEarlyStop) {
        for (const bool merge : {false, true}) {
            for (const auto finish : {EFinish::Average, EFinish::Partial}) {
                for (const bool blocks : {false, true}) {
                    const auto factory = [=](TDqProgramBuilder& pb) {
                        return NumericScenario<i16>(pb, {.Merge = merge, .Finish = finish, .Rows = 17 * 128});
                    };
                    CompareScenario<false>(factory, {.Blocks = blocks, .Flow = !blocks, .Spilling = true});
                    CompareScenario<false>(factory, {.Blocks = blocks, .Spilling = true, .EarlyStop = true});
                }
            }
        }
    }

    Y_UNIT_TEST(LLVM) {
        CompareScenario<true>([](TDqProgramBuilder& pb) { return NumericScenario<double>(pb, {}); }, {.Flow = true});
        CompareScenario<true>([](TDqProgramBuilder& pb) { return NumericScenario<ui64>(pb, {.Merge = true}); }, {.Blocks = true});
    }

    Y_UNIT_TEST_TWIN(RejectMalformedWireDescriptors, Combine) {
        using namespace NDqHashOperatorParams;
        TDqSetup<false> writer;
        auto& pb = writer.GetDqProgramBuilder();
        const auto scenario = NumericScenario<i32>(pb, {});
        const auto& env = pb.GetTypeEnvironment();
        const TRuntimeNode source(TCallableBuilder(env, "ExternalNode", pb.NewStreamType(pb.NewMultiType(scenario.InputTypes))).Build(), false);
        const auto root = Combine ? pb.DqHashCombine(source, 128_MB, scenario.Keys, scenario.Init, scenario.Update, scenario.Finish, scenario.Native) :
            pb.DqHashAggregate(source, false, scenario.Keys, scenario.Init, scenario.Update, scenario.Finish, scenario.Native);
        const auto* call = static_cast<TCallable*>(root.GetNode());
        const auto param = AS_VALUE(TTupleLiteral, call->GetInput(OperatorParams))->GetValue(0);
        const auto descriptors = call->GetInput(NativeDescriptors);
        const auto read = [&](TRuntimeNode params, TRuntimeNode tail) {
            TCallableBuilder builder(env, call->GetType()->GetName(), root.GetStaticType());
            for (ui32 i = 0; i < NativeDescriptors; ++i) {
                builder.Add(i == OperatorParams ? params : call->GetInput(i));
            }
            if (tail) {
                builder.Add(tail);
            }
            const auto wire = SerializeRuntimeNode(TRuntimeNode(builder.Build(), false), env);
            TDqSetup<false> reader;
            const auto program = DeserializeRuntimeNode(wire, reader.GetDqProgramBuilder().GetTypeEnvironment());
            auto* input = static_cast<TCallable*>(program.GetNode())->GetInput(Input).GetNode();
            reader.BuildGraph(program, {input});
        };
        const auto versionOne = pb.NewDataLiteral<ui32>(1);
        const auto disabled = pb.NewDataLiteral<bool>(false);
        read(pb.NewTuple({param, versionOne, disabled, pb.NewDataLiteral<ui32>(42)}), descriptors);
        UNIT_ASSERT_EXCEPTION_CONTAINS(read(pb.NewTuple({}), descriptors), yexception, "Invalid hash operator parameters");
        if (!Combine) {
            const auto enabled = pb.NewDataLiteral<bool>(true);
            UNIT_ASSERT_EXCEPTION_CONTAINS(read(pb.NewTuple({enabled, versionOne, enabled}), descriptors),
                yexception, "Conflicting hash aggregate spilling flags");
            UNIT_ASSERT_EXCEPTION_CONTAINS(read(pb.NewTuple({param, versionOne, versionOne}), descriptors),
                yexception, "Invalid hash operator literal type");
        }
        const auto reject = [&](const char* error, ui32 version, TRuntimeNode tail) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(read(pb.NewTuple({param, pb.NewDataLiteral<ui32>(version)}), tail), yexception, error);
        };
        reject("Version zero must not carry native descriptors", 0, descriptors);
        reject("Unsupported native aggregation version or argument count", 2, descriptors);
        reject("Unsupported native aggregation version or argument count", 1, {});
        reject("Positive native version requires descriptors", 1, pb.NewTuple({}));

        const auto* list = AS_VALUE(TTupleLiteral, descriptors);
        const auto* second = AS_VALUE(TTupleLiteral, list->GetValue(1));
        const auto rejectField = [&](const char* error, ui32 field, TRuntimeNode value) {
            TRuntimeNode::TList fields;
            for (ui32 i = 0; i < second->GetValuesCount(); ++i) {
                if (i != field || value) {
                    fields.push_back(i == field ? value : second->GetValue(i));
                }
            }
            reject(error, 1, pb.NewTuple({list->GetValue(0), pb.NewTuple(fields)}));
        };
        rejectField("Native descriptor must have five fields", 4, {});
        const auto unknown = pb.NewDataLiteral<NUdf::EDataSlot::String>("unknown");
        rejectField("Unknown native aggregation", 0, unknown);
        rejectField("Unknown native finalizer", 1, unknown);
        rejectField("Wrong native input count", 2, pb.AsTuple({0, 1}));
        rejectField("Native v1 requires one state", 3, pb.AsTuple({1, 2}));
        rejectField("Native v1 requires one state", 4, pb.NewTuple({}));
        for (const auto& [field, arg] : {std::pair{2u, ItemArgs}, {3u, Finish}, {4u, StateArgs}}) {
            const auto width = AS_VALUE(TTupleLiteral, call->GetInput(arg))->GetValuesCount();
            rejectField("Native descriptor index out of bounds", field, pb.AsTuple({width}));
        }
        rejectField("Overlapping native output ownership", 3, pb.AsTuple({1}));
        rejectField("Overlapping native state ownership", 4, pb.AsTuple({0}));
    }

    Y_UNIT_TEST(RejectMismatchedDescriptors) {
        for (const ui32 mutation : {0U, 1U, 2U}) {
            const auto factory = [=](TDqProgramBuilder& pb) {
                auto scenario = NumericScenario<i32>(pb, {});
                if (mutation == 0) {
                    scenario.Native.Descriptors[0].Aggregation = "avg_merge";
                } else if (mutation == 1) {
                    scenario.Native.Descriptors[0].Finalizer = "identity";
                } else {
                    scenario.Native.Descriptors[1].Aggregation = "some";
                }
                return scenario;
            };
            UNIT_ASSERT_EXCEPTION(RunScenario<false>(factory, {}), yexception);
        }
    }

    Y_UNIT_TEST(RejectResidualNativeDependencies) {
        const auto consumeState = [](TDqProgramBuilder& pb) {
            auto scenario = NumericScenario<i32>(pb, {});
            const auto finish = scenario.Finish;
            scenario.Finish = [finish](TRuntimeNode::TList keys, TRuntimeNode::TList state) {
                auto result = finish(keys, state);
                result.push_back(state[1]);
                return result;
            };
            return scenario;
        };
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunScenario<false>(consumeState, {}), yexception, "Native state has another consumer");
        const auto consumeInit = [](TDqProgramBuilder& pb) {
            auto scenario = DecimalScenario(pb, {});
            const auto init = scenario.Init;
            scenario.Init = [init](TRuntimeNode::TList keys, TRuntimeNode::TList items) {
                auto result = init(keys, items);
                result.push_back(result[1]);
                return result;
            };
            const auto update = scenario.Update;
            scenario.Update = [update](TRuntimeNode::TList keys, TRuntimeNode::TList items, TRuntimeNode::TList state) {
                auto result = update(keys, items, state);
                result.push_back(state.back());
                return result;
            };
            return scenario;
        };
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunScenario<false>(consumeInit, {}), yexception, "Residual expression consumes native init result");
    }

    Y_UNIT_TEST(IncompleteDecimalAvgSnapshot) {
        size_t snapshots = 0;
        bool validAvg = false;
        const auto factory = [&](TDqProgramBuilder& pb) {
            auto scenario = DecimalScenario(pb, {.Optional = false, .Rows = 2});
            scenario.InputTypes.push_back(pb.NewOptionalType(scenario.InputTypes[2]));
            const auto generate = scenario.Generate;
            scenario.Generate = [generate](TComputationContext& ctx, size_t row) {
                auto values = generate(ctx, row);
                values.push_back(row == 0 ? values[2] : TUnboxedValue{});
                return values;
            };
            const auto init = scenario.Init;
            scenario.Init = [init, &pb](TRuntimeNode::TList keys, TRuntimeNode::TList items) {
                auto state = init(keys, items);
                state[5] = pb.Unwrap(items.back(), pb.NewDataLiteral<NUdf::EDataSlot::String>("failed residual init"), __FILE__, __LINE__, 0);
                return state;
            };
            scenario.Snapshot = [&](TRow state) {
                ++snapshots;
                validAvg = state[6].GetElement(1).Get<ui64>() == 1;
            };
            return scenario;
        };
        TThrowingBindTerminator terminator;
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunScenario<false>(factory, {}), TTerminateException, "failed residual init");
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 1);
        UNIT_ASSERT(validAvg);
    }

    Y_UNIT_TEST(ResidualExceptionCleanup) {
        for (const bool failInit : {false, true}) {
            for (const bool spilling : {false, true}) {
                const auto factory = [=](TDqProgramBuilder& pb) {
                    auto scenario = NumericScenario<i32>(pb, {.Rows = failInit ? 1U : 17U * 128U});
                    auto owner = std::make_shared<TUnboxedValue>(TUnboxedValuePod(NUdf::TStringValue("tracked heap string for AVG exception cleanup")));
                    const auto generate = scenario.Generate;
                    const auto rows = scenario.Rows;
                    scenario.Generate = [=](TComputationContext& ctx, size_t row) {
                        auto values = generate(ctx, row);
                        values[1] = row + 1 == rows ? TUnboxedValuePod{} : TUnboxedValuePod(i32{17});
                        values[2] = *owner;
                        return values;
                    };
                    const auto throwing = [&](TRuntimeNode input, TRuntimeNode value) {
                        return pb.If(pb.Exists(input), value, pb.Unwrap(pb.NewEmptyOptional(pb.NewOptionalType(value.GetStaticType())),
                            pb.NewDataLiteral<NUdf::EDataSlot::String>("residual AVG cleanup"), __FILE__, __LINE__, 0));
                    };
                    if (failInit) {
                        const auto init = scenario.Init;
                        scenario.Init = [=](TRuntimeNode::TList keys, TRuntimeNode::TList items) {
                            auto state = init(keys, items);
                            state[5] = throwing(items[1], state[5]);
                            return state;
                        };
                    } else {
                        const auto update = scenario.Update;
                        scenario.Update = [=](TRuntimeNode::TList keys, TRuntimeNode::TList items, TRuntimeNode::TList state) {
                            auto next = update(keys, items, state);
                            next[5] = throwing(items[1], next[5]);
                            return next;
                        };
                    }
                    scenario.VerifyTeardown = [owner] { UNIT_ASSERT_VALUES_EQUAL(owner->RefCount(), 1); };
                    return scenario;
                };
                TThrowingBindTerminator terminator;
                UNIT_ASSERT_EXCEPTION_CONTAINS(RunScenario<false>(factory, {.Spilling = spilling}), TTerminateException, "residual AVG cleanup");
            }
        }
    }

    Y_UNIT_TEST(UnwrapException) {
        TThrowingBindTerminator terminator;
        for (const auto finish : {EFinish::Wrapped, EFinish::UnwrappedAverage}) {
            const auto factory = [=](TDqProgramBuilder& pb) { return NumericScenario<i32>(pb, {.Finish = finish}); };
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunScenario<false>(factory, {.Operator = EOperator::Reference}), TTerminateException, "native AVG unwrap");
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunScenario<false>(factory, {}), TTerminateException, "native AVG unwrap");
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunScenario<false>(factory, {.Spilling = true}), TTerminateException, "native AVG unwrap");
            CompareScenario<false>([=](TDqProgramBuilder& pb) {
                auto scenario = factory(pb);
                const auto generate = scenario.Generate;
                scenario.Generate = [=](TComputationContext& ctx, size_t row) {
                    auto values = generate(ctx, row);
                    if (!values[1]) {
                        values[1] = TUnboxedValuePod(i32{0});
                    }
                    return values;
                };
                return scenario;
            });
        }
    }
}

} // namespace NKikimr::NMiniKQL
