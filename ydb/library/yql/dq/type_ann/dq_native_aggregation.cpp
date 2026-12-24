#include "dq_native_aggregation.h"
#include <ydb/library/yql/dq/comp_nodes/dq_native_aggregation_match.h>

#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_type_helpers.h>
#include <yql/essentials/public/decimal/yql_decimal.h>

#include <util/generic/hash.h>
#include <util/generic/hash_multi_map.h>
#include <util/generic/hash_set.h>
#include <util/string/cast.h>

#include <optional>

namespace NYql::NDq {
namespace {

using namespace NKikimr::NMiniKQL;

bool SameType(const TTypeAnnotationNode* left, const TTypeAnnotationNode* right) {
    return left && right && IsSameAnnotation(*left, *right);
}

std::optional<EDataSlot> NumericType(const TTypeAnnotationNode* type, bool& optional) {
    optional = type && type->GetKind() == ETypeAnnotationKind::Optional;
    if (optional) {
        type = type->Cast<TOptionalExprType>()->GetItemType();
    }
    if (!type || type->GetKind() != ETypeAnnotationKind::Data) {
        return {};
    }
    const auto slot = type->Cast<TDataExprType>()->GetSlot();
    switch (slot) {
        case EDataSlot::Int8: case EDataSlot::Int16: case EDataSlot::Int32: case EDataSlot::Int64:
        case EDataSlot::Uint8: case EDataSlot::Uint16: case EDataSlot::Uint32: case EDataSlot::Uint64:
        case EDataSlot::Float: case EDataSlot::Double: case EDataSlot::Decimal:
            return slot;
        default: return {};
    }
}

bool Operand(const TExprNode* value, const TExprNode* input, const TTypeAnnotationNode* type) {
    return SameType(value->GetTypeAnn(), type) && (value == input ||
        (value->IsCallable({"SafeCast", "StrictCast"}) && value->ChildrenSize() == 2 && value->Child(0) == input));
}

const TDataExprParamsType* DecimalType(const TTypeAnnotationNode* type) {
    if (type && type->GetKind() == ETypeAnnotationKind::Optional) {
        type = type->Cast<TOptionalExprType>()->GetItemType();
    }
    return type && type->GetKind() == ETypeAnnotationKind::Data && type->Cast<TDataExprType>()->GetSlot() == EDataSlot::Decimal ?
        static_cast<const TDataExprParamsType*>(type) : nullptr;
}

bool DecimalAccumulator(const TTypeAnnotationNode* sum, const TTypeAnnotationNode* operand) {
    const auto* accumulator = DecimalType(sum);
    const auto* input = DecimalType(operand);
    return accumulator && input && FromString<ui8>(accumulator->GetParamOne()) == NDecimal::MaxPrecision &&
        accumulator->GetParamTwo() == input->GetParamTwo();
}

const TDataExprType* AvgSumType(const TTypeAnnotationNode* type, bool& optional) {
    optional = type && type->GetKind() == ETypeAnnotationKind::Optional;
    if (optional) {
        type = type->Cast<TOptionalExprType>()->GetItemType();
    }
    if (!type || type->GetKind() != ETypeAnnotationKind::Tuple) {
        return nullptr;
    }
    const auto& items = type->Cast<TTupleExprType>()->GetItems();
    if (items.size() != 2 || items[0]->GetKind() != ETypeAnnotationKind::Data ||
        items[1]->GetKind() != ETypeAnnotationKind::Data || items[1]->Cast<TDataExprType>()->GetSlot() != EDataSlot::Uint64) {
        return nullptr;
    }
    const auto* sum = items[0]->Cast<TDataExprType>();
    return sum->GetSlot() == EDataSlot::Double || sum->GetSlot() == EDataSlot::Decimal ? sum : nullptr;
}

struct TNativeExprGraph {
    using TNode = const TExprNode*;

    static bool Same(TNode left, TNode right) { return left == right; }
    static bool Call(TNode node, TStringBuf name, ui32 arity) {
        return node->IsCallable(name) && node->ChildrenSize() == arity;
    }
    static TNode Child(TNode node, ui32 index) { return node->Child(index); }
    static bool Tuple(TNode node) { return node->IsList() && node->ChildrenSize() == 2; }
    static TNode Element(TNode node, ui32 index) { return node->Child(index); }
    static bool Just(TNode node) { return Call(node, "Just", 1); }
    static bool Nothing(TNode node) { return Call(node, "Nothing", 1); }
    static TNode OptionalItem(TNode node) { return node->Child(0); }
    static bool One(TNode node) { return Call(node, "Uint64", 1) && node->Head().IsAtom("1"); }
    static bool Nth(TNode node, TNode tuple, ui32 index) {
        ui32 actual;
        return Call(node, "Nth", 2) && node->Child(0) == tuple && node->Child(1)->IsAtom() &&
            TryFromString(node->Child(1)->Content(), actual) && actual == index;
    }
    static bool SumOperand(TNode value, TNode input, TNode state, bool unpacked) {
        const TTypeAnnotationNode* type = state->GetTypeAnn();
        return Operand(value, input, unpacked ? type->Cast<TOptionalExprType>()->GetItemType() : type);
    }
    static bool SumAdd(TNode node) { return Call(node, "AggrAdd", 2); }
    static bool AvgOperand(TNode node, TNode input) {
        const TTypeAnnotationNode* type = node->GetTypeAnn();
        return type && type->GetKind() == ETypeAnnotationKind::Data && Operand(node, input, type) &&
            (type->Cast<TDataExprType>()->GetSlot() == EDataSlot::Double || DecimalAccumulator(type, input->GetTypeAnn()));
    }
    static bool Unwrap(TNode node, TNode input) {
        return node->IsCallable("Unwrap") && node->ChildrenSize() >= 1 && node->ChildrenSize() <= 2 && node->Child(0) == input &&
            (node->ChildrenSize() == 1 || (Call(node->Child(1), "String", 1) && node->Child(1)->Head().IsAtom()));
    }
    static bool AvgNth(TNode node, TNode tuple) {
        return Nth(node, tuple, 0) || (node->IsCallable({"SafeCast", "StrictCast"}) && node->ChildrenSize() == 2 &&
            AvgOperand(node, node->Child(0)) && Nth(node->Child(0), tuple, 0));
    }
    static bool AvgDivision(TNode& node) {
        if (Call(node, "Div", 2)) {
            return !DecimalType(node->Child(0)->GetTypeAnn());
        }
        const TTypeAnnotationNode* result = node->GetTypeAnn();
        if (Call(node, "SafeCast", 2) || Call(node, "StrictCast", 2)) {
            node = node->Child(0);
        }
        // NewRBO also matches the untyped finish lambda when proposing candidates
        return Call(node, "DecimalDiv", 2) && (!result || DecimalAccumulator(node->GetTypeAnn(), result));
    }
    static bool IfPresent(TNode node, TNode input) {
        return Call(node, "IfPresent", 3) && node->Child(0) == input && node->Child(1)->IsLambda() &&
            node->Child(1)->ChildrenSize() == 2 && node->Child(1)->Head().ChildrenSize() == 1;
    }
    static TNode Argument(TNode node) { return node->Child(1)->Head().Child(0); }
    static TNode Present(TNode node) { return node->Child(1)->Child(1); }
    static TNode Absent(TNode node) { return node->Child(2); }
};

using TAvgMatch = TNativeAvgMatcher<TNativeExprGraph>;

template <typename TVisit>
void VisitDependencies(const TExprNode* root, TVisit&& visit) {
    THashSet<const TExprNode*> visited;
    TVector<const TExprNode*> pending{root};
    while (!pending.empty()) {
        const auto* node = pending.back();
        pending.pop_back();
        if (!visited.insert(node).second) {
            continue;
        }
        visit(node);
        for (const auto& child : node->Children()) {
            pending.push_back(child.Get());
        }
    }
}

bool Matches(const TExprNode& node, const TDqNativeAggregationDescriptor& descriptor) {
    const auto* keys = node.Child(2);
    const auto* init = node.Child(3);
    const auto* update = node.Child(4);
    const auto* finish = node.Child(5);
    const ui32 keyCount = keys->ChildrenSize() - 1;
    const ui32 inputCount = keys->Head().ChildrenSize();
    const ui32 stateCount = init->ChildrenSize() - 1;
    const ui32 state = descriptor.States[0];
    if (state >= stateCount) {
        return false;
    }
    const auto* first = init->Child(state + 1);
    const auto* next = update->Child(state + 1);
    const auto* stateArg = update->Head().Child(keyCount + inputCount + state);
    const auto* finishArg = finish->Head().Child(keyCount + state);
    const TTypeAnnotationNode* stateType = first->GetTypeAnn();
    if (!SameType(stateType, next->GetTypeAnn()) || !SameType(stateType, stateArg->GetTypeAnn()) ||
        !SameType(stateType, finishArg->GetTypeAnn())) {
        return false;
    }
    const bool avg = descriptor.Aggregation == "avg" || descriptor.Aggregation == "avg_merge";
    bool optional;
    const auto* avgSum = avg ? AvgSumType(stateType, optional) : nullptr;
    const auto slot = avgSum ? std::optional<EDataSlot>(avgSum->GetSlot()) : NumericType(stateType, optional);
    if (!slot || (avg && !avgSum)) {
        return false;
    }

    if (descriptor.Aggregation == "count_rows") {
        const bool firstMatches = TNativeExprGraph::One(first) ||
            (TNativeExprGraph::Call(first, "AggrCountInit", 1) &&
                first->Head().GetTypeAnn()->GetKind() != ETypeAnnotationKind::Optional);
        const bool nextMatches = (TNativeExprGraph::Call(next, "Inc", 1) && next->Child(0) == stateArg) ||
            (TNativeExprGraph::Call(next, "AggrCountUpdate", 2) && next->Child(1) == stateArg &&
                next->Head().GetTypeAnn()->GetKind() != ETypeAnnotationKind::Optional);
        if (!firstMatches || !nextMatches) {
            return false;
        }
    } else {
        const auto input = descriptor.Inputs[0];
        if (input >= inputCount) {
            return false;
        }
        const auto* initInput = init->Head().Child(keyCount + input);
        const auto* updateInput = update->Head().Child(keyCount + input);
        bool inputOptional = optional;
        const bool merge = descriptor.Aggregation == "avg_merge";
        const auto inputSlot = merge ? slot : NumericType(initInput->GetTypeAnn(), inputOptional);
        if (!inputSlot || !SameType(initInput->GetTypeAnn(), updateInput->GetTypeAnn()) ||
            (merge && !SameType(initInput->GetTypeAnn(), stateType))) {
            return false;
        }
        if (avg) {
            const bool decimal = *inputSlot == EDataSlot::Decimal;
            if (optional != inputOptional || decimal != (*slot == EDataSlot::Decimal) ||
                (decimal && !DecimalAccumulator(avgSum, merge ? avgSum : initInput->GetTypeAnn())) ||
                !TAvgMatch::Init(first, initInput, merge, optional) ||
                !TAvgMatch::Update(next, stateArg, updateInput, merge, optional)) {
                return false;
            }
        } else if (descriptor.Aggregation == "sum") {
            const bool validAccumulator = *inputSlot == EDataSlot::Decimal ? DecimalAccumulator(stateType, initInput->GetTypeAnn()) :
                *slot == (IsDataTypeSigned(*inputSlot) ? EDataSlot::Int64 : EDataSlot::Uint64);
            if (*inputSlot == EDataSlot::Float || *inputSlot == EDataSlot::Double || !validAccumulator ||
                optional != inputOptional || !MatchNativeSum<TNativeExprGraph>(first, initInput, next, updateInput, stateArg, optional)) {
                return false;
            }
        } else if (descriptor.Aggregation == "count_present") {
            if (!inputOptional || !TNativeExprGraph::Call(first, "AggrCountInit", 1) || first->Child(0) != initInput ||
                !TNativeExprGraph::Call(next, "AggrCountUpdate", 2) || next->Child(0) != updateInput || next->Child(1) != stateArg) {
                return false;
            }
        } else {
            if (!SameType(initInput->GetTypeAnn(), stateType) || first != initInput) {
                return false;
            }
            if (descriptor.Aggregation == "some") {
                if (optional ? !TNativeExprGraph::Call(next, "Coalesce", 2) || next->Child(0) != stateArg || next->Child(1) != updateInput :
                    next != stateArg) {
                    return false;
                }
            } else {
                if (!TNativeExprGraph::Call(next, descriptor.Aggregation == "min" ? "AggrMin" : "AggrMax", 2) ||
                    !((next->Child(0) == stateArg && next->Child(1) == updateInput) ||
                      (next->Child(1) == stateArg && next->Child(0) == updateInput))) {
                    return false;
                }
            }
        }
    }
    if ((descriptor.Aggregation == "count_rows" || descriptor.Aggregation == "count_present") &&
        (optional || *slot != EDataSlot::Uint64)) {
        return false;
    }
    const bool averageResult = descriptor.Finalizer == "avg" || descriptor.Finalizer == "avg_just" || descriptor.Finalizer == "avg_unwrap";
    if ((averageResult && !avg) || ((descriptor.Finalizer == "just" || descriptor.Finalizer == "avg_just") && optional) ||
        ((descriptor.Finalizer == "unwrap" || descriptor.Finalizer == "avg_unwrap") && !optional)) {
        return false;
    }
    if (!descriptor.Outputs.empty()) {
        const ui32 output = descriptor.Outputs[0];
        if (output >= finish->ChildrenSize() - 1 ||
            MatchNativeAggregationFinalizer(*finish->Child(output + 1), *finishArg, avg, optional) != descriptor.Finalizer) {
            return false;
        }
    }

    return true;
}

}

TString MatchNativeAggregationFinalizer(const TExprNode& result, const TExprNode& state, bool avg, bool optional) {
    const auto* value = &result;
    const TExprNode* unwrap = nullptr;
    if (avg && optional && TAvgMatch::FinishUnwrapped(value, &state, unwrap)) {
        return "avg_unwrap";
    }
    TString wrapper;
    if (value->IsCallable("Just")) {
        if (optional || value->ChildrenSize() != 1) {
            return {};
        }
        wrapper = "just";
        value = value->Child(0);
    } else if (value->IsCallable("Unwrap")) {
        if (!optional || value->ChildrenSize() < 1 || value->ChildrenSize() > 2 ||
            (value->ChildrenSize() == 2 && (!value->Child(1)->IsCallable("String") ||
                value->Child(1)->ChildrenSize() != 1 || !value->Child(1)->Head().IsAtom()))) {
            return {};
        }
        wrapper = "unwrap";
        value = value->Child(0);
    }
    if (value == &state) {
        return wrapper.empty() ? TString("identity") : wrapper;
    }
    if (avg && TAvgMatch::Finish(value, &state, optional)) {
        return wrapper.empty() ? TString("avg") : TString("avg_") + wrapper;
    }
    return {};
}

TExprNode::TPtr BuildNativeAggregationMetadata(const TDqNativeAggregationParams& native, TPositionHandle pos, TExprContext& ctx) {
    const auto indices = [&](const std::vector<ui32>& values) {
        TExprNodeList result;
        for (const ui32 value : values) {
            result.push_back(ctx.NewAtom(pos, ToString(value)));
        }
        return ctx.NewList(pos, std::move(result));
    };
    TExprNodeList descriptors;
    for (const auto& d : native.Descriptors) {
        descriptors.push_back(ctx.NewList(pos, {ctx.NewAtom(pos, d.Aggregation), ctx.NewAtom(pos, d.Finalizer),
            indices(d.Inputs), indices(d.Outputs), indices(d.States)}));
    }
    return ctx.NewList(pos, {ctx.NewAtom(pos, ToString(native.Version)), ctx.NewList(pos, std::move(descriptors))});
}

bool ParseNativeAggregationMetadata(const TExprNode& node, TDqNativeAggregationParams& native, TString& error) {
    native = {};
    if (node.ChildrenSize() <= DqNativeAggregationMetadataIndex) {
        return true;
    }
    const auto fail = [&]() { error = "Invalid DqPhyHashCombine native aggregation metadata"; return false; };
    if (node.ChildrenSize() != DqNativeAggregationMetadataIndex + 1) {
        return fail();
    }
    const auto* metadata = node.Child(DqNativeAggregationMetadataIndex);
    if (!metadata->IsList() || metadata->ChildrenSize() != 2 || !metadata->Head().IsAtom() ||
        !TryFromString(metadata->Head().Content(), native.Version) || native.Version != DqNativeAggregationVersion ||
        !metadata->Child(1)->IsList() || !metadata->Child(1)->ChildrenSize()) {
        return fail();
    }
    THashSet<ui32> states, outputs;
    for (const auto& value : metadata->Child(1)->Children()) {
        if (!value->IsList() || value->ChildrenSize() != 5 || !value->Child(0)->IsAtom() || !value->Child(1)->IsAtom()) {
            return fail();
        }
        TDqNativeAggregationDescriptor d;
        d.Aggregation = value->Child(0)->Content();
        d.Finalizer = value->Child(1)->Content();
        if ((d.Aggregation != "sum" && d.Aggregation != "count_rows" && d.Aggregation != "count_present" &&
             d.Aggregation != "min" && d.Aggregation != "max" && d.Aggregation != "some" &&
             d.Aggregation != "avg" && d.Aggregation != "avg_merge") ||
            (d.Finalizer != "identity" && d.Finalizer != "just" && d.Finalizer != "unwrap" &&
             d.Finalizer != "avg" && d.Finalizer != "avg_just" && d.Finalizer != "avg_unwrap")) {
            return fail();
        }
        std::vector<ui32>* lists[] = {&d.Inputs, &d.Outputs, &d.States};
        for (ui32 i = 0; i < 3; ++i) {
            const auto* list = value->Child(i + 2);
            if (!list->IsList()) {
                return fail();
            }
            for (const auto& atom : list->Children()) {
                ui32 index;
                if (!atom->IsAtom() || !TryFromString(atom->Content(), index)) {
                    return fail();
                }
                lists[i]->push_back(index);
            }
        }
        if (d.States.size() != 1 || d.Outputs.size() > 1 || d.Inputs.size() != (d.Aggregation == "count_rows" ? 0 : 1) ||
            !states.insert(d.States[0]).second || (!d.Outputs.empty() && !outputs.insert(d.Outputs[0]).second)) {
            return fail();
        }
        native.Descriptors.push_back(std::move(d));
    }
    return true;
}

TDqNativeAggregationParams FilterNativeAggregations(const TExprNode& node, const TDqNativeAggregationParams& native) {
    if (native.Descriptors.empty()) {
        return {};
    }
    const auto* keys = node.Child(2);
    const auto* init = node.Child(3);
    const auto* update = node.Child(4);
    const auto* finish = node.Child(5);
    const ui32 keyCount = keys->ChildrenSize() - 1;
    const ui32 inputCount = keys->Head().ChildrenSize();
    const ui32 stateCount = init->ChildrenSize() - 1;

    if (update->ChildrenSize() != init->ChildrenSize() ||
        init->Head().ChildrenSize() != keyCount + inputCount ||
        update->Head().ChildrenSize() != keyCount + inputCount + stateCount ||
        finish->Head().ChildrenSize() != keyCount + stateCount) {
        return {};
    }
    TVector<bool> nativeStates(stateCount);
    TVector<std::optional<ui32>> outputOwners(finish->ChildrenSize() - 1);
    THashMultiMap<const TExprNode*, ui32> argumentOwners;
    THashMap<const TExprNode*, TVector<ui32>> initOwners;
    for (const auto& descriptor : native.Descriptors) {
        if (!Matches(node, descriptor)) {
            continue;
        }
        const ui32 state = descriptor.States[0];
        nativeStates[state] = true;
        if (!descriptor.Outputs.empty()) {
            outputOwners[descriptor.Outputs[0]] = state;
        }
        argumentOwners.emplace(update->Head().Child(keyCount + inputCount + state), state);
        argumentOwners.emplace(finish->Head().Child(keyCount + state), state);
        const auto* first = init->Child(state + 1);
        if (first->IsCallable() && !first->IsCallable("Uint64") && first->ChildrenSize()) {
            initOwners[first].push_back(state);
        }
    }
    if (argumentOwners.empty()) {
        return {};
    }

    TVector<TVector<const TExprNode*>> consumedInits(stateCount);
    TVector<const TExprNode*> rejectedInits;
    const auto check = [&](const TExprNode* root, std::optional<ui32> owner, bool isInit = false) {
        VisitDependencies(root, [&](const TExprNode* dependency) {
            const auto [begin, end] = argumentOwners.equal_range(dependency);
            for (auto it = begin; it != end; ++it) {
                if (it->second != owner) {
                    nativeStates[it->second] = false;
                }
            }
            if (const auto* owners = initOwners.FindPtr(dependency)) {
                if (isInit) {
                    consumedInits[*owner].push_back(dependency);
                } else if (owners->size() != 1 || owners->front() != owner) {
                    rejectedInits.push_back(dependency);
                }
            }
        });
    };
    for (ui32 i = 0; i < stateCount; ++i) {
        check(init->Child(i + 1), i, true);
        check(update->Child(i + 1), i);
    }
    for (ui32 i = 1; i < keys->ChildrenSize(); ++i) {
        check(keys->Child(i), std::nullopt);
    }
    for (ui32 i = 0; i < outputOwners.size(); ++i) {
        check(finish->Child(i + 1), outputOwners[i]);
    }

    // Shared init expressions can stay native only while every consumer stays native
    const auto rejectInputs = [&](ui32 state) {
        const auto& inputs = consumedInits[state];
        rejectedInits.insert(rejectedInits.end(), inputs.begin(), inputs.end());
    };
    for (ui32 i = 0; i < stateCount; ++i) {
        if (!nativeStates[i]) {
            rejectInputs(i);
        }
    }
    while (!rejectedInits.empty()) {
        const auto* first = rejectedInits.back();
        rejectedInits.pop_back();
        if (auto it = initOwners.find(first); it != initOwners.end()) {
            for (const ui32 state : it->second) {
                if (nativeStates[state]) {
                    nativeStates[state] = false;
                    rejectInputs(state);
                }
            }
            initOwners.erase(it);
        }
    }
    TDqNativeAggregationParams result;
    for (const auto& descriptor : native.Descriptors) {
        if (descriptor.States[0] < stateCount && nativeStates[descriptor.States[0]]) {
            result.Descriptors.push_back(descriptor);
        }
    }
    if (!result.Descriptors.empty()) {
        result.Version = native.Version;
    }
    return result;
}

}
