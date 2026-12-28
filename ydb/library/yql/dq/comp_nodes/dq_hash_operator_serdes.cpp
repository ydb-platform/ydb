#include "dq_hash_operator_serdes.h"
#include "dq_hash_set_spilling.h"
#include "dq_native_aggregation.h"
#include "dq_native_aggregation_match.h"

#include <yql/essentials/minikql/mkql_node_visitor.h>
#include <yql/essentials/public/decimal/yql_decimal.h>
#include <yql/essentials/public/udf/udf_type_builder.h>

#include <util/string/builder.h>

#include <algorithm>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace NKikimr {
namespace NMiniKQL {

using NDqHashOperatorCommon::IterateInputNodes;
using NDqHashOperatorCommon::NodesFromInputTuple;
using NDqHashOperatorCommon::ExternalNodesFromInputTuple;

namespace {

TType* UnwrapBlockType(TType* type)
{
    if (type->GetKind() == TType::EKind::Block) {
        return static_cast<const TBlockType*>(type)->GetItemType();
    }
    return type;
}

std::vector<TRuntimeNode> GetTupleNodes(TCallable& callable, ui32 inputIndex)
{
    const auto* tuple = AS_VALUE(TTupleLiteral, callable.GetInput(inputIndex));
    std::vector<TRuntimeNode> result;
    result.reserve(tuple->GetValuesCount());
    for (ui32 i = 0; i < tuple->GetValuesCount(); ++i) {
        result.push_back(tuple->GetValue(i));
    }
    return result;
}

class TArgumentUsage final: public TEmptyNodeVisitor {
public:
    void Add(TRuntimeNode root) {
        Pending.push_back(root.GetNode());
        while (!Pending.empty()) {
            auto* node = Pending.back();
            Pending.pop_back();
            if (Visited.insert(node).second) {
                node->Accept(*this);
            }
        }
    }

    const auto& GetNodes() const {
        return Visited;
    }

    bool Contains(TRuntimeNode node) const {
        return Visited.contains(node.GetNode());
    }

private:
    void Push(TRuntimeNode node) { Pending.push_back(node.GetNode()); }

    void Visit(TCallable& node) override {
        for (ui32 i = 0; i < node.GetInputsCount(); ++i) {
            Push(node.GetInput(i));
        }
        if (node.HasResult()) {
            Push(node.GetResult());
        }
    }

    void Visit(TTupleLiteral& node) override {
        for (ui32 i = 0; i < node.GetValuesCount(); ++i) {
            Push(node.GetValue(i));
        }
    }

    void Visit(TStructLiteral& node) override {
        for (ui32 i = 0; i < node.GetValuesCount(); ++i) {
            Push(node.GetValue(i));
        }
    }

    void Visit(TListLiteral& node) override {
        for (ui32 i = 0; i < node.GetItemsCount(); ++i) {
            Push(node.GetItems()[i]);
        }
    }

    void Visit(TOptionalLiteral& node) override {
        if (node.HasItem()) {
            Push(node.GetItem());
        }
    }

    void Visit(TDictLiteral& node) override {
        for (ui32 i = 0; i < node.GetItemsCount(); ++i) {
            const auto item = node.GetItem(i);
            Push(item.first);
            Push(item.second);
        }
    }

    void Visit(TAny& node) override {
        if (node.HasItem()) {
            Push(node.GetItem());
        }
    }

    void Visit(TVariantLiteral& node) override { Push(node.GetItem()); }

    std::vector<TNode*> Pending;
    std::unordered_set<TNode*> Visited;
};

TType* GetSetItemType(TRuntimeNode init, const TResourceType* resource) {
    // Generic sets and parameterized data types cannot be reconstructed from the tag alone
    TArgumentUsage usage;
    usage.Add(init);
    TType* itemType = nullptr;
    for (auto* node : usage.GetNodes()) {
        if (!node->GetType()->IsCallable()) {
            continue;
        }
        const auto* udf = static_cast<TCallable*>(node);
        if (udf->GetType()->GetName() != "Udf" || udf->GetInputsCount() < 2) {
            continue;
        }
        const auto name = TStringBuf(AS_VALUE(TDataLiteral, udf->GetInput(0))->AsValue().AsStringRef());
        if (name != "Set.Create" && name != "Set.Deserialize") {
            continue;
        }
        const auto* function = AS_TYPE(TCallableType, udf->GetType()->GetReturnType());
        if (!function->GetReturnType()->IsSameType(*resource)) {
            continue;
        }
        const auto userTypeNode = udf->GetInput(1);
        if (!userTypeNode.IsImmediate() || !userTypeNode.GetStaticType()->IsType()) {
            return nullptr;
        }
        auto* userType = static_cast<TType*>(userTypeNode.GetNode());
        if (!userType->IsTuple() || AS_TYPE(TTupleType, userType)->GetElementsCount() != 3) {
            return nullptr;
        }
        auto* current = AS_TYPE(TTupleType, userType)->GetElementType(2);
        if (itemType && !itemType->IsSameType(*current)) {
            return nullptr;
        }
        itemType = current;
    }
    return itemType;
}

bool ParseSetSpilling(TCallable& callable, NDqHashOperatorCommon::TCombinerNodes& nodes) {
    std::vector<NDqHashOperatorCommon::TCombinerNodes::TSetState> sets;
    const auto* init = AS_VALUE(TTupleLiteral, callable.GetInput(NDqHashOperatorParams::InitState));
    for (ui32 i = 0; i < init->GetValuesCount(); ++i) {
        const auto state = init->GetValue(i);
        if (const auto* resource = GetDqHashSetResource(state.GetStaticType())) {
            auto* itemType = GetSetItemType(state, resource);
            if (!itemType) {
                return false;
            }
            sets.push_back({i, itemType});
        }
    }
    nodes.SetStates = std::move(sets);
    return !nodes.SetStates.empty();
}

void ParseNativeStringKeys(TCallable& callable, NDqHashOperatorCommon::TCombinerNodes& nodes) {
    const auto keys = GetTupleNodes(callable, NDqHashOperatorParams::GetKey);
    const auto keyArgs = GetTupleNodes(callable, NDqHashOperatorParams::KeyArgs);
    const auto items = GetTupleNodes(callable, NDqHashOperatorParams::ItemArgs);
    const auto finishKeys = GetTupleNodes(callable, NDqHashOperatorParams::FinishKeyArgs);
    const auto outputs = GetTupleNodes(callable, NDqHashOperatorParams::Finish);

    nodes.NativeStringKeys.resize(keys.size(), false);
    nodes.NativeStringKeySources.resize(keys.size());
    nodes.DirectFinishKeys.resize(outputs.size());

    TArgumentUsage stateUsage;
    for (const auto phase : {NDqHashOperatorParams::InitState, NDqHashOperatorParams::UpdateState}) {
        for (const auto result : GetTupleNodes(callable, phase)) {
            stateUsage.Add(result);
        }
    }

    TArgumentUsage finishUsage;
    for (size_t i = 0; i < outputs.size(); ++i) {
        for (ui32 k = 0; k < finishKeys.size(); ++k) {
            if (outputs[i].GetNode() == finishKeys[k].GetNode()) {
                nodes.DirectFinishKeys[i] = k;
                break;
            }
        }
        if (!nodes.DirectFinishKeys[i]) {
            finishUsage.Add(outputs[i]);
        }
    }

    std::vector<ui32> sourceUses(items.size());
    for (size_t k = 0; k < keys.size(); ++k) {
        const auto source = std::find_if(items.begin(), items.end(), [&](TRuntimeNode item) {
            return item.GetNode() == keys[k].GetNode();
        });
        if (source == items.end()) {
            std::fill(nodes.NativeStringKeys.begin(), nodes.NativeStringKeys.end(), false);
            return;
        }
        nodes.NativeStringKeySources[k] = source - items.begin();
        ++sourceUses[nodes.NativeStringKeySources[k]];
        auto* type = keys[k].GetStaticType();
        if (type->IsOptional()) {
            type = AS_TYPE(TOptionalType, type)->GetItemType();
        }
        const auto slot = type->IsData() ? AS_TYPE(TDataType, type)->GetDataSlot() : TMaybe<NUdf::EDataSlot>{};
        nodes.NativeStringKeys[k] = slot && (*slot == NUdf::EDataSlot::String || *slot == NUdf::EDataSlot::Utf8) &&
            !stateUsage.Contains(keyArgs[k]) && !stateUsage.Contains(*source) && !finishUsage.Contains(finishKeys[k]);
    }
    // Repeated keys share the backing buffer of the unboxed input
    for (size_t k = 0; k < keys.size(); ++k) {
        if (sourceUses[nodes.NativeStringKeySources[k]] > 1) {
            nodes.NativeStringKeys[k] = false;
        }
    }
}

TTupleLiteral* LiteralTuple(TRuntimeNode node) {
    MKQL_ENSURE(node.IsImmediate() && node.GetStaticType()->IsTuple(), "Expected hash operator tuple literal");
    return AS_VALUE(TTupleLiteral, node);
}

template <typename T>
const NUdf::TUnboxedValuePod& Literal(TRuntimeNode node) {
    MKQL_ENSURE(node.IsImmediate() && node.GetStaticType()->IsData() &&
        AS_TYPE(TDataType, node)->GetSchemeType() == NUdf::TDataType<T>::Id,
        "Invalid hash operator literal type");
    return AS_VALUE(TDataLiteral, node)->AsValue();
}

std::vector<ui32> Indices(TRuntimeNode node, size_t bound) {
    auto* tuple = LiteralTuple(node);
    std::vector<ui32> result;
    for (ui32 i = 0; i < tuple->GetValuesCount(); ++i) {
        auto index = Literal<ui32>(tuple->GetValue(i)).Get<ui32>();
        MKQL_ENSURE(index < bound, "Native descriptor index out of bounds");
        result.push_back(index);
    }
    return result;
}

TCallable* RuntimeCall(TRuntimeNode node, TStringBuf name, ui32 arity) {
    if (node.IsImmediate()) {
        return nullptr;
    }
    auto* call = static_cast<TCallable*>(node.GetNode());
    return call->GetType()->GetName() == name && call->GetInputsCount() == arity ? call : nullptr;
}

TCallable* Builtin(TRuntimeNode node, TStringBuf name, ui32 arity) {
    auto* call = RuntimeCall(node, "Invoke", arity + 1);
    return call && TStringBuf(Literal<char*>(call->GetInput(0)).AsStringRef()) == name ? call : nullptr;
}

bool Same(TRuntimeNode lhs, TRuntimeNode rhs) {
    return lhs.GetNode() == rhs.GetNode();
}

const TDataDecimalType* DecimalType(TType* type) {
    if (type->IsOptional()) {
        type = AS_TYPE(TOptionalType, type)->GetItemType();
    }
    return type->IsData() && AS_TYPE(TDataType, type)->GetSchemeType() == NUdf::TDataType<NUdf::TDecimal>::Id ?
        static_cast<const TDataDecimalType*>(type) : nullptr;
}

bool DecimalAccumulator(TType* sum, TType* operand) {
    const auto* accumulator = DecimalType(sum);
    const auto* input = DecimalType(operand);
    return accumulator && input && accumulator->GetParams().first == NYql::NDecimal::MaxPrecision &&
        input->GetParams().first <= NYql::NDecimal::MaxPrecision && accumulator->GetParams().second == input->GetParams().second;
}

bool IsOperand(TRuntimeNode node, TRuntimeNode input, TType* stateType) {
    if (!node.GetStaticType()->IsSameType(*stateType)) {
        return false;
    }
    if (Same(node, input)) {
        return true;
    }
    auto* convert = Builtin(node, DecimalType(stateType) ? "Plus" : "Convert", 1);
    return convert && Same(convert->GetInput(1), input);
}

std::pair<NUdf::EDataSlot, bool> NumericType(TType* type) {
    const bool optional = type->IsOptional();
    if (optional) {
        type = static_cast<TOptionalType*>(type)->GetItemType();
    }
    MKQL_ENSURE(type->IsData(), "Native aggregation requires a numeric primitive or optional numeric primitive");
    const auto slot = *static_cast<TDataType*>(type)->GetDataSlot();
    switch (slot) {
        case NUdf::EDataSlot::Int8: case NUdf::EDataSlot::Int16:
        case NUdf::EDataSlot::Int32: case NUdf::EDataSlot::Int64:
        case NUdf::EDataSlot::Uint8: case NUdf::EDataSlot::Uint16:
        case NUdf::EDataSlot::Uint32: case NUdf::EDataSlot::Uint64:
        case NUdf::EDataSlot::Float: case NUdf::EDataSlot::Double:
            return {slot, optional};
        case NUdf::EDataSlot::Decimal:
            MKQL_ENSURE(DecimalType(type)->GetParams().first <= NYql::NDecimal::MaxPrecision, "Invalid native Decimal precision");
            return {slot, optional};
        default: MKQL_ENSURE(false, "Unsupported native aggregation numeric type");
    }
}

bool SignedSlot(NUdf::EDataSlot slot) {
    return slot == NUdf::EDataSlot::Int8 || slot == NUdf::EDataSlot::Int16 ||
        slot == NUdf::EDataSlot::Int32 || slot == NUdf::EDataSlot::Int64;
}

TType* AvgSumType(TType* type, bool& optional) {
    optional = type->IsOptional();
    if (optional) {
        type = AS_TYPE(TOptionalType, type)->GetItemType();
    }
    if (!type->IsTuple()) {
        return nullptr;
    }
    const auto* tuple = AS_TYPE(TTupleType, type);
    if (tuple->GetElementsCount() != 2 || !tuple->GetElementType(0)->IsData() || !tuple->GetElementType(1)->IsData() ||
        AS_TYPE(TDataType, tuple->GetElementType(1))->GetSchemeType() != NUdf::TDataType<ui64>::Id) {
        return nullptr;
    }
    auto* sum = tuple->GetElementType(0);
    return AS_TYPE(TDataType, sum)->GetSchemeType() == NUdf::TDataType<double>::Id || DecimalType(sum) ? sum : nullptr;
}

struct TNativeRuntimeGraph {
    using TNode = TRuntimeNode;

    static bool Same(TNode left, TNode right) {
        return left.GetNode() == right.GetNode();
    }

    static bool Call(TNode node, TStringBuf name, ui32 arity) {
        if (name == "AggrAdd" || name == "Div" || name == "Inc") {
            return Builtin(node, name == "Inc" ? "Increment" : name, arity);
        }
        return RuntimeCall(node, name, arity);
    }

    static TNode Child(TNode node, ui32 index) {
        const auto* call = static_cast<TCallable*>(node.GetNode());
        return call->GetInput(index + (call->GetType()->GetName() == "Invoke"));
    }

    static bool Tuple(TNode node) {
        return node.IsImmediate() && node.GetStaticType()->IsTuple() &&
            AS_VALUE(TTupleLiteral, node)->GetValuesCount() == 2;
    }

    static TNode Element(TNode node, ui32 index) {
        return AS_VALUE(TTupleLiteral, node)->GetValue(index);
    }

    static bool Just(TNode node) {
        return node.IsImmediate() && node.GetStaticType()->IsOptional() && AS_VALUE(TOptionalLiteral, node)->HasItem();
    }

    static bool Nothing(TNode node) {
        return node.IsImmediate() && node.GetStaticType()->IsOptional() && !AS_VALUE(TOptionalLiteral, node)->HasItem();
    }

    static TNode OptionalItem(TNode node) {
        return AS_VALUE(TOptionalLiteral, node)->GetItem();
    }

    static bool One(TNode node) {
        return node.IsImmediate() && node.GetStaticType()->IsData() &&
            AS_TYPE(TDataType, node)->GetSchemeType() == NUdf::TDataType<ui64>::Id && Literal<ui64>(node).Get<ui64>() == 1;
    }

    static bool Nth(TNode node, TNode tuple, ui32 index) {
        return Call(node, "Nth", 2) && Same(Child(node, 0), tuple) && Literal<ui32>(Child(node, 1)).Get<ui32>() == index;
    }

    static bool SumOperand(TNode value, TNode input, TNode state, bool unpacked) {
        auto* type = state.GetStaticType();
        return IsOperand(value, input, unpacked ? AS_TYPE(TOptionalType, type)->GetItemType() : type);
    }

    static bool SumAdd(TNode node) {
        return Builtin(node, DecimalType(node.GetStaticType()) ? "AggrAdd_35" : "AggrAdd", 2);
    }

    static bool AvgOperand(TNode node, TNode input) {
        auto* type = node.GetStaticType();
        return type->IsData() && IsOperand(node, input, type) &&
            (AS_TYPE(TDataType, type)->GetSchemeType() == NUdf::TDataType<double>::Id || DecimalAccumulator(type, input.GetStaticType()));
    }

    static bool Unwrap(TNode node, TNode input) {
        return Call(node, "Unwrap", 5) && Same(Child(node, 0), input);
    }

    static bool AvgNth(TNode node, TNode tuple) {
        if (Nth(node, tuple, 0)) {
            return true;
        }
        const auto* convert = Builtin(node, DecimalType(node.GetStaticType()) ? "Plus" : "Convert", 1);
        return convert && AvgOperand(node, convert->GetInput(1)) && Nth(convert->GetInput(1), tuple, 0);
    }

    static bool AvgDivision(TNode& node) {
        auto* type = node.GetStaticType();
        const auto* result = DecimalType(type);
        if (!result) {
            return Call(node, "Div", 2) && !DecimalType(Child(node, 0).GetStaticType());
        }
        const auto precision = result->GetParams().first;
        if (precision < NYql::NDecimal::MaxPrecision) {
            const auto* cast = Builtin(node, "CheckBounds_" + ToString(precision), 1);
            if (!cast) {
                return false;
            }
            node = cast->GetInput(1);
        }
        return Call(node, "DecimalDiv", 2) && DecimalAccumulator(node.GetStaticType(), type) &&
            node.GetStaticType()->IsSameType(*Child(node, 0).GetStaticType());
    }

    static bool IfPresent(TNode node, TNode input) {
        return Call(node, "IfPresent", 4) && Same(Child(node, 0), input);
    }

    static TNode Argument(TNode node) { return Child(node, 1); }
    static TNode Present(TNode node) { return Child(node, 2); }
    static TNode Absent(TNode node) { return Child(node, 3); }
};

void ParseNativeAggregations(TCallable& callable, const TTupleLiteral& params, NDqHashOperatorCommon::TCombinerNodes& nodes) {
    using namespace NDqHashOperatorCommon;
    using namespace NDqHashOperatorParams;
    const ui32 version = params.GetValuesCount() > NativeDescriptorVersion ?
        Literal<ui32>(params.GetValue(NativeDescriptorVersion)).Get<ui32>() : 0;
    if (!version) {
        MKQL_ENSURE(callable.GetInputsCount() == 11, "Version zero must not carry native descriptors");
        return;
    }
    MKQL_ENSURE(version == DqNativeAggregationVersion && callable.GetInputsCount() == 12,
        "Unsupported native aggregation version or argument count");
    auto* descriptors = LiteralTuple(callable.GetInput(NativeDescriptors));
    MKQL_ENSURE(descriptors->GetValuesCount(), "Positive native version requires descriptors");
    const auto items = GetTupleNodes(callable, ItemArgs);
    const auto states = GetTupleNodes(callable, StateArgs);
    const auto init = GetTupleNodes(callable, InitState);
    const auto update = GetTupleNodes(callable, UpdateState);
    const auto finishStates = GetTupleNodes(callable, FinishStateArgs);
    const auto finish = GetTupleNodes(callable, Finish);
    MKQL_ENSURE(states.size() == init.size() && states.size() == update.size() && states.size() == finishStates.size(),
        "Inconsistent native aggregation state width");
    std::vector<bool> ownedStates(states.size());
    std::vector<std::optional<ui32>> outputOwners(finish.size());
    nodes.NativeInputs.resize(items.size());
    for (ui32 i = 0; i < descriptors->GetValuesCount(); ++i) {
        auto* d = LiteralTuple(descriptors->GetValue(i));
        MKQL_ENSURE(d->GetValuesCount() == 5, "Native descriptor must have five fields");
        TString aggregation(TStringBuf(Literal<char*>(d->GetValue(0)).AsStringRef()));
        TString finalizer(TStringBuf(Literal<char*>(d->GetValue(1)).AsStringRef()));
        auto inputs = Indices(d->GetValue(2), items.size());
        auto outputs = Indices(d->GetValue(3), finish.size());
        auto slots = Indices(d->GetValue(4), states.size());
        MKQL_ENSURE(slots.size() == 1 && outputs.size() <= 1, "Native v1 requires one state and at most one output");
        TNativeAggregationPlan plan;
        if (aggregation == "sum") {
            plan.Aggregation = ENativeAggregation::Sum;
        } else if (aggregation == "count_rows") {
            plan.Aggregation = ENativeAggregation::CountRows;
        } else if (aggregation == "count_present") {
            plan.Aggregation = ENativeAggregation::CountPresent;
        } else if (aggregation == "min") {
            plan.Aggregation = ENativeAggregation::Min;
        } else if (aggregation == "max") {
            plan.Aggregation = ENativeAggregation::Max;
        } else if (aggregation == "some") {
            plan.Aggregation = ENativeAggregation::Some;
        } else if (aggregation == "avg") {
            plan.Aggregation = ENativeAggregation::Avg;
        } else if (aggregation == "avg_merge") {
            plan.Aggregation = ENativeAggregation::AvgMerge;
        } else {
            MKQL_ENSURE(false, "Unknown native aggregation: " << aggregation);
        }
        if (finalizer == "identity") {
            plan.Finalizer = ENativeFinalizer::Identity;
        } else if (finalizer == "just") {
            plan.Finalizer = ENativeFinalizer::Just;
        } else if (finalizer == "unwrap") {
            plan.Finalizer = ENativeFinalizer::Unwrap;
        } else if (finalizer == "avg") {
            plan.Finalizer = ENativeFinalizer::Avg;
        } else if (finalizer == "avg_just") {
            plan.Finalizer = ENativeFinalizer::AvgJust;
        } else if (finalizer == "avg_unwrap") {
            plan.Finalizer = ENativeFinalizer::AvgUnwrap;
        } else {
            MKQL_ENSURE(false, "Unknown native finalizer: " << finalizer);
        }
        MKQL_ENSURE(inputs.size() == (plan.Aggregation == ENativeAggregation::CountRows ? 0 : 1), "Wrong native input count");
        plan.State = slots[0];
        MKQL_ENSURE(!ownedStates[plan.State], "Overlapping native state ownership");
        ownedStates[plan.State] = true;
        auto state = states[plan.State];
        auto first = init[plan.State];
        auto next = update[plan.State];
        MKQL_ENSURE(first.GetStaticType()->IsSameType(*state.GetStaticType()) &&
            next.GetStaticType()->IsSameType(*state.GetStaticType()) &&
            finishStates[plan.State].GetStaticType()->IsSameType(*state.GetStaticType()), "Native state type mismatch");
        const bool avg = IsNativeAvg(plan.Aggregation);
        bool optional;
        auto* sumType = avg ? AvgSumType(state.GetStaticType(), optional) : state.GetStaticType();
        MKQL_ENSURE(sumType, "Native AVG requires a Double or Decimal sum and Uint64 count");
        NUdf::EDataSlot stateSlot;
        if (avg) {
            stateSlot = *AS_TYPE(TDataType, sumType)->GetDataSlot();
        } else {
            std::tie(stateSlot, optional) = NumericType(sumType);
        }
        plan.Optional = optional;
        if (!inputs.empty()) {
            plan.Input = inputs[0];
            nodes.NativeInputs[plan.Input] = true;
            const auto input = items[plan.Input];
            bool inputOptional = optional;
            if (plan.Aggregation == ENativeAggregation::AvgMerge) {
                MKQL_ENSURE(input.GetStaticType()->IsSameType(*state.GetStaticType()), "Native AVG merge input type mismatch");
                plan.InputSlot = stateSlot;
            } else {
                std::tie(plan.InputSlot, inputOptional) = NumericType(input.GetStaticType());
            }
            if (avg) {
                using TMatch = TNativeAvgMatcher<TNativeRuntimeGraph>;
                const bool merge = plan.Aggregation == ENativeAggregation::AvgMerge;
                const bool decimal = plan.InputSlot == NUdf::EDataSlot::Decimal;
                MKQL_ENSURE(decimal == (stateSlot == NUdf::EDataSlot::Decimal) &&
                    (!decimal || DecimalAccumulator(sumType, merge ? sumType : input.GetStaticType())), "Invalid native AVG accumulator type");
                MKQL_ENSURE(optional == inputOptional && TMatch::Init(first, input, merge, optional) &&
                    TMatch::Update(next, state, input, merge, optional), "Native AVG lambda mismatch");
            } else if (plan.Aggregation == ENativeAggregation::Sum) {
                const auto slot = plan.InputSlot;
                const bool validAccumulator = slot == NUdf::EDataSlot::Decimal ? DecimalAccumulator(sumType, input.GetStaticType()) :
                    stateSlot == (SignedSlot(slot) ? NUdf::EDataSlot::Int64 : NUdf::EDataSlot::Uint64);
                MKQL_ENSURE(slot != NUdf::EDataSlot::Float && slot != NUdf::EDataSlot::Double && optional == inputOptional &&
                    validAccumulator, "Invalid native sum accumulator type");
                MKQL_ENSURE(MatchNativeSum<TNativeRuntimeGraph>(first, input, next, input, state, optional), "Native sum lambda mismatch");
            } else if (plan.Aggregation == ENativeAggregation::CountPresent) {
                MKQL_ENSURE(inputOptional, "Native count_present requires optional input");
                auto* countInit = RuntimeCall(first, "AggrCountInit", 1);
                auto* countUpdate = RuntimeCall(next, "AggrCountUpdate", 2);
                MKQL_ENSURE(countInit && Same(countInit->GetInput(0), input) && countUpdate &&
                    Same(countUpdate->GetInput(0), input) && Same(countUpdate->GetInput(1), state), "Native count_present lambda mismatch");
            } else {
                MKQL_ENSURE(input.GetStaticType()->IsSameType(*state.GetStaticType()) && Same(first, input),
                    "Native selection init mismatch");
                if (plan.Aggregation == ENativeAggregation::Some) {
                    const auto* coalesce = RuntimeCall(next, "Coalesce", 2);
                    MKQL_ENSURE(optional ? coalesce && Same(coalesce->GetInput(0), state) && Same(coalesce->GetInput(1), input) :
                        Same(next, state), "Native SOME update mismatch");
                } else {
                    const auto* compare = Builtin(next, plan.Aggregation == ENativeAggregation::Min ? "AggrMin" : "AggrMax", 2);
                    MKQL_ENSURE(compare, "Native MIN/MAX update mismatch");
                    plan.InputFirst = Same(compare->GetInput(1), input);
                    MKQL_ENSURE((plan.InputFirst && Same(compare->GetInput(2), state)) ||
                        (Same(compare->GetInput(1), state) && Same(compare->GetInput(2), input)), "Native MIN/MAX operands mismatch");
                }
            }
        } else {
            bool firstMatches = first.IsImmediate() && first.GetStaticType()->IsData() && Literal<ui64>(first).Get<ui64>() == 1;
            if (auto* countInit = RuntimeCall(first, "AggrCountInit", 1)) {
                firstMatches = !countInit->GetInput(0).GetStaticType()->IsOptional();
            }
            auto* inc = Builtin(next, "Increment", 1);
            bool nextMatches = inc && Same(inc->GetInput(1), state);
            if (auto* countUpdate = RuntimeCall(next, "AggrCountUpdate", 2)) {
                nextMatches = !countUpdate->GetInput(0).GetStaticType()->IsOptional() && Same(countUpdate->GetInput(1), state);
            }
            MKQL_ENSURE(firstMatches && nextMatches, "Native count_rows lambda mismatch");
        }
        if (plan.Aggregation == ENativeAggregation::CountRows || plan.Aggregation == ENativeAggregation::CountPresent) {
            MKQL_ENSURE(!optional && stateSlot == NUdf::EDataSlot::Uint64, "Native count requires Uint64 state");
        }
        const bool averageResult = plan.Finalizer == ENativeFinalizer::Avg || plan.Finalizer == ENativeFinalizer::AvgJust ||
            plan.Finalizer == ENativeFinalizer::AvgUnwrap;
        const bool just = plan.Finalizer == ENativeFinalizer::Just || plan.Finalizer == ENativeFinalizer::AvgJust;
        const bool unwrapResult = plan.Finalizer == ENativeFinalizer::Unwrap || plan.Finalizer == ENativeFinalizer::AvgUnwrap;
        MKQL_ENSURE(!averageResult || avg, "Average finalizer requires AVG state");
        MKQL_ENSURE(!just || !optional, "Native Just requires nonoptional state");
        MKQL_ENSURE(!unwrapResult || optional, "Native Unwrap requires optional state");
        if (!outputs.empty()) {
            plan.Output = outputs[0];
            MKQL_ENSURE(!outputOwners[*plan.Output], "Overlapping native output ownership");
            outputOwners[*plan.Output] = plan.State;
            auto out = finish[*plan.Output];
            const auto arg = finishStates[plan.State];
            TRuntimeNode nestedUnwrap;
            const bool unwrappedAverage = averageResult && unwrapResult &&
                TNativeAvgMatcher<TNativeRuntimeGraph>::FinishUnwrapped(out, arg, nestedUnwrap);
            if (just) {
                MKQL_ENSURE(TNativeRuntimeGraph::Just(out), "Native Just must be an optional literal");
                out = TNativeRuntimeGraph::OptionalItem(out);
            } else if (unwrapResult) {
                auto* unwrap = RuntimeCall(unwrappedAverage ? nestedUnwrap : out, "Unwrap", 5);
                MKQL_ENSURE(unwrap, "Native Unwrap finalizer mismatch");
                TString message(TStringBuf(Literal<char*>(unwrap->GetInput(1)).AsStringRef()));
                TString file(TStringBuf(Literal<char*>(unwrap->GetInput(2)).AsStringRef()));
                auto row = Literal<ui32>(unwrap->GetInput(3)).Get<ui32>();
                auto column = Literal<ui32>(unwrap->GetInput(4)).Get<ui32>();
                TStringBuilder error;
                error << NUdf::TSourcePosition(row, column, file) << " Failed to unwrap empty optional";
                if (!message.empty()) {
                    error << ":\n\n" << message << "\n\n";
                }
                plan.UnwrapError = error;
                if (!unwrappedAverage) {
                    out = unwrap->GetInput(0);
                }
            }
            if (averageResult) {
                MKQL_ENSURE(unwrappedAverage || TNativeAvgMatcher<TNativeRuntimeGraph>::Finish(out, arg, optional), "Native AVG finalizer mismatch");
                if (stateSlot == NUdf::EDataSlot::Decimal) {
                    MKQL_ENSURE(DecimalAccumulator(sumType, out.GetStaticType()), "Invalid native Decimal AVG result type");
                    plan.ResultPrecision = DecimalType(out.GetStaticType())->GetParams().first;
                }
            } else {
                MKQL_ENSURE(Same(out, arg), "Native identity finalizer mismatch");
            }
        }
        nodes.NativeAggregations.push_back(std::move(plan));
    }
    std::unordered_multimap<TNode*, ui32> argumentOwners;
    std::unordered_set<TNode*> nativeInits;
    std::unordered_multimap<TNode*, ui32> residualFinishArgs;
    for (ui32 i = 0; i < states.size(); ++i) {
        if (ownedStates[i]) {
            argumentOwners.emplace(states[i].GetNode(), i);
            argumentOwners.emplace(finishStates[i].GetNode(), i);
            if (!init[i].IsImmediate() && static_cast<TCallable*>(init[i].GetNode())->GetInputsCount()) {
                nativeInits.insert(init[i].GetNode());
            }
        } else {
            residualFinishArgs.emplace(finishStates[i].GetNode(), i);
        }
    }
    nodes.ResidualFinishStates.resize(states.size());
    const auto check = [&](TRuntimeNode root, std::optional<ui32> owner, bool finishOutput = false) {
        TArgumentUsage dependencies;
        dependencies.Add(root);
        for (auto* dependency : dependencies.GetNodes()) {
            const auto [begin, end] = argumentOwners.equal_range(dependency);
            for (auto it = begin; it != end; ++it) {
                MKQL_ENSURE(owner == it->second, "Native state has another consumer");
            }
            if (!owner) {
                MKQL_ENSURE(!nativeInits.contains(dependency), "Residual expression consumes native init result");
                if (finishOutput) {
                    const auto [first, last] = residualFinishArgs.equal_range(dependency);
                    for (auto it = first; it != last; ++it) {
                        nodes.ResidualFinishStates[it->second] = true;
                    }
                }
            }
        }
    };
    for (ui32 i = 0; i < states.size(); ++i) {
        check(init[i], ownedStates[i] ? std::optional<ui32>(i) : std::nullopt);
        check(update[i], ownedStates[i] ? std::optional<ui32>(i) : std::nullopt);
    }
    for (auto key : GetTupleNodes(callable, GetKey)) {
        check(key, std::nullopt);
    }
    for (ui32 i = 0; i < finish.size(); ++i) {
        check(finish[i], outputOwners[i], true);
    }
}

void ParseFastFinalize(TCallable& callable, NDqHashOperatorCommon::TCombinerNodes& nodes)
{
    using namespace NDqHashOperatorCommon;

    const auto outputs = GetTupleNodes(callable, NDqHashOperatorParams::Finish);
    const auto keys = GetTupleNodes(callable, NDqHashOperatorParams::FinishKeyArgs);
    const auto states = GetTupleNodes(callable, NDqHashOperatorParams::FinishStateArgs);

    if (outputs.empty()) {
        nodes.FastFinalizeError = "Finalize has no outputs";
        return;
    }

    nodes.FastFinalize.reserve(outputs.size());
    for (ui32 outputIndex = 0; outputIndex < outputs.size(); ++outputIndex) {
        const auto output = outputs[outputIndex];
        bool found = false;
        for (ui32 keyIndex = 0; keyIndex < keys.size(); ++keyIndex) {
            if (output.GetNode() == keys[keyIndex].GetNode()) {
                nodes.FastFinalize.push_back({
                    .Source = EFastFinalizeSource::Key,
                    .SourceIndex = keyIndex,
                });
                found = true;
                break;
            }
        }
        if (found) {
            continue;
        }

        for (ui32 stateIndex = 0; stateIndex < states.size(); ++stateIndex) {
            if (output.GetNode() == states[stateIndex].GetNode()) {
                nodes.FastFinalize.push_back({
                    .Source = EFastFinalizeSource::State,
                    .SourceIndex = stateIndex,
                });
                found = true;
                break;
            }
        }
        if (!found) {
            nodes.FastFinalize.clear();
            nodes.FastFinalizeError = TStringBuilder()
                << "Finalize output " << outputIndex << " is not a direct key/state argument";
            return;
        }
    }
}

}

TDqHashOperatorParams ParseCommonDqHashOperatorParams(TCallable& callable, const TComputationNodeFactoryContext& ctx)
{
    MKQL_ENSURE(callable.GetInputsCount() >= 11U, "Expected more arguments.");

    TDqHashOperatorParams result;

    const TType* inputType = callable.GetInput(NDqHashOperatorParams::Input).GetStaticType();
    const TType* outputType = callable.GetType()->GetReturnType();

    result.IsStream = inputType->IsStream();

    const auto inputWidth = GetWideComponentsCount(inputType);
    const auto outputWidth = GetWideComponentsCount(outputType);

    const auto keysSize = AS_VALUE(TTupleLiteral, callable.GetInput(NDqHashOperatorParams::KeyArgs))->GetValuesCount();
    const auto stateSize = AS_VALUE(TTupleLiteral, callable.GetInput(NDqHashOperatorParams::StateArgs))->GetValuesCount();

    MKQL_ENSURE(result.IsStream == outputType->IsStream(), "Both the input and output types must be of the same kind (stream or flow)");

    result.InputWidth = inputWidth;
    result.KeyTypes.reserve(keysSize);
    result.KeyItemTypes.reserve(keysSize);
    result.StateItemTypes.reserve(stateSize);

    // extract types of the getKey and getInitialState lambdas
    IterateInputNodes(callable, NDqHashOperatorParams::GetKey, [&](TRuntimeNode rtNode) {
        TType *type = rtNode.GetStaticType();
        result.KeyItemTypes.push_back(type);
        bool optional;
        result.KeyTypes.emplace_back(*UnpackOptionalData(UnwrapBlockType(rtNode.GetStaticType()), optional)->GetDataSlot(), optional);
    });
    IterateInputNodes(callable, NDqHashOperatorParams::InitState, [&](TRuntimeNode rtNode) {
        TType *type = rtNode.GetStaticType();
        result.StateItemTypes.push_back(type);
    });

    NDqHashOperatorCommon::TCombinerNodes& nodes = result.Nodes;

    const auto* params = LiteralTuple(callable.GetInput(NDqHashOperatorParams::OperatorParams));
    MKQL_ENSURE(params->GetValuesCount() >= 1, "Invalid hash operator parameters");
    ParseNativeAggregations(callable, *params, nodes);
    if (callable.GetType()->GetName() == "DqHashAggregate") {
        using namespace NDqHashOperatorParams;
        const bool spill = Literal<bool>(params->GetValue(AggregateParamEnableSpilling)).Get<bool>();
        const bool spillSets = params->GetValuesCount() > AggregateParamEnableSetSpilling &&
            Literal<bool>(params->GetValue(AggregateParamEnableSetSpilling)).Get<bool>();
        MKQL_ENSURE(!spill || !spillSets, "Conflicting hash aggregate spilling flags");
        result.EnableSpilling = spill || (spillSets && ParseSetSpilling(callable, nodes));
    }
    ParseFastFinalize(callable, nodes);
    ParseNativeStringKeys(callable, nodes);

    // extract result nodes of the all the input lambdas (getKey, initState, updateState, finish)
    nodes.KeyResultNodes.reserve(keysSize);
    NodesFromInputTuple(ctx, callable, NDqHashOperatorParams::GetKey, nodes.KeyResultNodes);

    nodes.InitResultNodes.reserve(stateSize);
    NodesFromInputTuple(ctx, callable, NDqHashOperatorParams::InitState, nodes.InitResultNodes);

    nodes.UpdateResultNodes.reserve(stateSize);
    NodesFromInputTuple(ctx, callable, NDqHashOperatorParams::UpdateState, nodes.UpdateResultNodes);

    nodes.FinishResultNodes.reserve(outputWidth);
    NodesFromInputTuple(ctx, callable, NDqHashOperatorParams::Finish, nodes.FinishResultNodes);

    // extract arguments of the input lambdas (input row item args, key args, state args, keys+state arguments to the final output lambda)
    nodes.KeyNodes.reserve(keysSize);
    ExternalNodesFromInputTuple(ctx, callable, NDqHashOperatorParams::KeyArgs, nodes.KeyNodes);

    nodes.StateNodes.reserve(stateSize);
    ExternalNodesFromInputTuple(ctx, callable, NDqHashOperatorParams::StateArgs, nodes.StateNodes);

    nodes.ItemNodes.reserve(inputWidth);
    ExternalNodesFromInputTuple(ctx, callable, NDqHashOperatorParams::ItemArgs, nodes.ItemNodes);

    nodes.FinishKeyNodes.reserve(keysSize);
    ExternalNodesFromInputTuple(ctx, callable, NDqHashOperatorParams::FinishKeyArgs, nodes.FinishKeyNodes);

    nodes.FinishStateNodes.reserve(keysSize);
    ExternalNodesFromInputTuple(ctx, callable, NDqHashOperatorParams::FinishStateArgs, nodes.FinishStateNodes);

    nodes.BuildMaps();

    return result;
}

}
}
