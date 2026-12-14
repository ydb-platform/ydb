#include "dq_hash_operator_serdes.h"

#include <yql/essentials/minikql/mkql_node_visitor.h>

#include <util/string/builder.h>

#include <algorithm>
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

    for (size_t k = 0; k < keys.size(); ++k) {
        const auto source = std::find_if(items.begin(), items.end(), [&](TRuntimeNode item) {
            return item.GetNode() == keys[k].GetNode();
        });
        if (source == items.end()) {
            std::fill(nodes.NativeStringKeys.begin(), nodes.NativeStringKeys.end(), false);
            return;
        }
        nodes.NativeStringKeySources[k] = source - items.begin();
        auto* type = keys[k].GetStaticType();
        if (type->IsOptional()) {
            type = AS_TYPE(TOptionalType, type)->GetItemType();
        }
        const auto slot = type->IsData() ? AS_TYPE(TDataType, type)->GetDataSlot() : TMaybe<NUdf::EDataSlot>{};
        nodes.NativeStringKeys[k] = slot && (*slot == NUdf::EDataSlot::String || *slot == NUdf::EDataSlot::Utf8) &&
            !stateUsage.Contains(keyArgs[k]) && !stateUsage.Contains(*source) && !finishUsage.Contains(finishKeys[k]);
    }
    // Aliases of an input must agree before its owning value can be omitted
    std::vector<bool> materialized(items.size(), false);
    for (size_t k = 0; k < keys.size(); ++k) {
        if (!nodes.NativeStringKeys[k]) {
            materialized[nodes.NativeStringKeySources[k]] = true;
        }
    }
    for (size_t k = 0; k < keys.size(); ++k) {
        if (materialized[nodes.NativeStringKeySources[k]]) {
            nodes.NativeStringKeys[k] = false;
        }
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
