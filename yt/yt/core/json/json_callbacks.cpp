#include "json_callbacks.h"
#include "helpers.h"

#include <yt/yt/core/ytree/ephemeral_node_factory.h>
#include <yt/yt/core/ytree/node.h>
#include <yt/yt/core/ytree/tree_builder.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NJson {

using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

namespace {

// Errors are thrown out of line to keep the frames of the recursive ConsumeNode small.

[[noreturn]] Y_NO_INLINE void ThrowNestingLevelLimitExceeded(int nestingLevelLimit)
{
    THROW_ERROR_EXCEPTION("JSON nesting level limit exceeded")
        .With("nesting_level_limit", nestingLevelLimit);
}

[[noreturn]] Y_NO_INLINE void ThrowSingleDollarKey(TStringBuf key)
{
    THROW_ERROR_EXCEPTION(
        "Key \"%v\" starts with single \"$\"; use \"$%v\" "
        "to encode this key in JSON format",
        key,
        key);
}

[[noreturn]] Y_NO_INLINE void ThrowAttributesWithoutValue()
{
    THROW_ERROR_EXCEPTION("Found key \"$attributes\" without key \"$value\"");
}

[[noreturn]] Y_NO_INLINE void ThrowAttributesNotMap()
{
    THROW_ERROR_EXCEPTION("Value of \"$attributes\" must be a map");
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TJsonCallbacksBuildingNodesImpl::TJsonCallbacksBuildingNodesImpl(
    IYsonConsumer* consumer,
    NYson::EYsonType ysonType,
    const TUtf8Transcoder& utf8Transcoder,
    i64 memoryLimit,
    int nestingLevelLimit,
    NJson::EJsonAttributesMode attributesMode)
    : Consumer_(consumer)
    , YsonType_(ysonType)
    , Utf8Transcoder_(utf8Transcoder)
    , MemoryLimit_(memoryLimit)
    , NestingLevelLimit_(nestingLevelLimit)
    , AttributesMode_(attributesMode)
    , TreeBuilder_(CreateBuilderFromFactory(GetEphemeralNodeFactory()))
{
    TreeBuilder_->BeginTree();
}

void TJsonCallbacksBuildingNodesImpl::OnStringScalar(TStringBuf value)
{
    AccountMemory(value.size());
    OnItemStarted();
    TreeBuilder_->OnStringScalar(Utf8Transcoder_.Decode(value));
    OnItemFinished();
}

void TJsonCallbacksBuildingNodesImpl::OnInt64Scalar(i64 value)
{
    AccountMemory(sizeof(value));
    OnItemStarted();
    TreeBuilder_->OnInt64Scalar(value);
    OnItemFinished();
}

void TJsonCallbacksBuildingNodesImpl::OnUint64Scalar(ui64 value)
{
    AccountMemory(sizeof(value));
    OnItemStarted();
    TreeBuilder_->OnUint64Scalar(value);
    OnItemFinished();
}

void TJsonCallbacksBuildingNodesImpl::OnDoubleScalar(double value)
{
    AccountMemory(sizeof(value));
    OnItemStarted();
    TreeBuilder_->OnDoubleScalar(value);
    OnItemFinished();
}

void TJsonCallbacksBuildingNodesImpl::OnBooleanScalar(bool value)
{
    AccountMemory(sizeof(value));
    OnItemStarted();
    TreeBuilder_->OnBooleanScalar(value);
    OnItemFinished();
}

void TJsonCallbacksBuildingNodesImpl::OnEntity()
{
    AccountMemory(0);
    OnItemStarted();
    TreeBuilder_->OnEntity();
    OnItemFinished();
}

void TJsonCallbacksBuildingNodesImpl::OnBeginList()
{
    AccountMemory(0);
    ValidateRawNestingLevel();
    OnItemStarted();
    TreeBuilder_->OnBeginList();
    Stack_.push_back(EJsonCallbacksNodeType::List);
}

void TJsonCallbacksBuildingNodesImpl::OnEndList()
{
    TreeBuilder_->OnEndList();
    Stack_.pop_back();
    OnItemFinished();
}

void TJsonCallbacksBuildingNodesImpl::OnBeginMap()
{
    AccountMemory(0);
    ValidateRawNestingLevel();
    OnItemStarted();
    TreeBuilder_->OnBeginMap();
    Stack_.push_back(EJsonCallbacksNodeType::Map);
}

void TJsonCallbacksBuildingNodesImpl::OnKeyedItem(TStringBuf key)
{
    AccountMemory(key.size());
    TreeBuilder_->OnKeyedItem(Utf8Transcoder_.Decode(key));
}

void TJsonCallbacksBuildingNodesImpl::OnEndMap()
{
    TreeBuilder_->OnEndMap();
    Stack_.pop_back();
    OnItemFinished();
}

void TJsonCallbacksBuildingNodesImpl::AccountMemory(i64 memory)
{
    memory += sizeof(NYTree::INodePtr);
    if (ConsumedMemory_ + memory > MemoryLimit_) {
        THROW_ERROR_EXCEPTION(
            "Memory limit exceeded while parsing JSON: allocated %v, limit %v",
            ConsumedMemory_ + memory,
            MemoryLimit_);
    }
    ConsumedMemory_ += memory;
}

void TJsonCallbacksBuildingNodesImpl::ValidateRawNestingLevel() const
{
    // The logical nesting level is checked in ConsumeNode, but only after the whole tree
    // has been built; destroying a tree that is too deep overflows the stack. Bound the raw
    // JSON depth early. Each "$attributes" map adds one raw level without adding a logical
    // one, so a document without ignored keys never has more than
    // 2 * (NestingLevelLimit_ + 1) - 1 enclosing containers.
    if (std::ssize(Stack_) >= 2 * (static_cast<i64>(NestingLevelLimit_) + 1)) {
        ThrowNestingLevelLimitExceeded(NestingLevelLimit_);
    }
}

void TJsonCallbacksBuildingNodesImpl::OnItemStarted()
{
    if (!Stack_.empty() && Stack_.back() == EJsonCallbacksNodeType::List)
    {
        TreeBuilder_->OnListItem();
    }
}

void TJsonCallbacksBuildingNodesImpl::OnItemFinished()
{
    if (Stack_.empty()) {
        if (YsonType_ == EYsonType::ListFragment) {
            Consumer_->OnListItem();
        }
        ConsumeNode(TreeBuilder_->EndTree(), Stack_.size());
        TreeBuilder_->BeginTree();
        ConsumedMemory_ = 0;
    }
}

void TJsonCallbacksBuildingNodesImpl::ConsumeNode(INodePtr node, int nestingLevel)
{
    if (NestingLevelLimit_ > 0 && nestingLevel > NestingLevelLimit_) {
        ThrowNestingLevelLimitExceeded(NestingLevelLimit_);
    }
    switch (node->GetType()) {
        case ENodeType::Int64:
            Consumer_->OnInt64Scalar(node->AsInt64()->GetValue());
            break;
        case ENodeType::Uint64:
            Consumer_->OnUint64Scalar(node->AsUint64()->GetValue());
            break;
        case ENodeType::Double:
            Consumer_->OnDoubleScalar(node->AsDouble()->GetValue());
            break;
        case ENodeType::Boolean:
            Consumer_->OnBooleanScalar(node->AsBoolean()->GetValue());
            break;
        case ENodeType::Entity:
            Consumer_->OnEntity();
            break;
        case ENodeType::String:
            Consumer_->OnStringScalar(node->AsString()->GetValue());
            break;
        case ENodeType::Map:
            ConsumeNode(node->AsMap(), nestingLevel + 1);
            break;
        case ENodeType::List:
            ConsumeNode(node->AsList(), nestingLevel + 1);
            break;
        default:
            YT_ABORT();
            break;
    };
}

void TJsonCallbacksBuildingNodesImpl::ConsumeMapFragment(IMapNodePtr map, int nestingLevel)
{
    for (const auto& [key, value] : map->GetChildren()) {
        auto adjustedKey = TStringBuf(key);
        if (AttributesMode_ != EJsonAttributesMode::Never && IsSpecialJsonKey(adjustedKey)) {
            if (adjustedKey.size() < 2 || key[1] != '$') {
                ThrowSingleDollarKey(adjustedKey);
            }
            adjustedKey = adjustedKey.substr(1);
        }
        Consumer_->OnKeyedItem(adjustedKey);
        ConsumeNode(value, nestingLevel);
    }
}

void TJsonCallbacksBuildingNodesImpl::ConsumeNode(IMapNodePtr map, int nestingLevel)
{
    auto node = map->FindChild("$value");
    if (node) {
        auto attributes = map->FindChild("$attributes");
        if (attributes) {
            if (attributes->GetType() != ENodeType::Map) {
                ThrowAttributesNotMap();
            }
            Consumer_->OnBeginAttributes();
            ConsumeMapFragment(attributes->AsMap(), nestingLevel);
            Consumer_->OnEndAttributes();
        }

        auto type = map->FindChild("$type");

        if (type) {
            ConsumeTypedValue(node, type, nestingLevel);
        } else {
            ConsumeNode(node, nestingLevel);
        }
    } else {
        if (map->FindChild("$attributes")) {
            ThrowAttributesWithoutValue();
        }
        Consumer_->OnBeginMap();
        ConsumeMapFragment(map, nestingLevel);
        Consumer_->OnEndMap();
    }
}

// Kept out of line: typed values are scalars, so this function is not a part of the deep recursion.
Y_NO_INLINE void TJsonCallbacksBuildingNodesImpl::ConsumeTypedValue(const INodePtr& node, const INodePtr& type, int nestingLevel)
{
    if (type->GetType() != ENodeType::String) {
        THROW_ERROR_EXCEPTION("Value of \"$type\" must be a string");
    }
    auto typeString = type->AsString()->GetValue();
    ENodeType expectedType;
    if (typeString == "string") {
        expectedType = ENodeType::String;
    } else if (typeString == "int64") {
        expectedType = ENodeType::Int64;
    } else if (typeString == "uint64") {
        expectedType = ENodeType::Uint64;
    } else if (typeString == "double") {
        expectedType = ENodeType::Double;
    } else if (typeString == "boolean") {
        expectedType = ENodeType::Boolean;
    } else {
        THROW_ERROR_EXCEPTION("Unexpected \"$type\" value %Qv", typeString);
    }

    if (node->GetType() == expectedType) {
        ConsumeNode(node, nestingLevel);
    } else if (node->GetType() == ENodeType::String) {
        auto nodeAsString = node->AsString()->GetValue();
        switch (expectedType) {
            case ENodeType::Int64:
                Consumer_->OnInt64Scalar(FromString<i64>(nodeAsString));
                break;
            case ENodeType::Uint64:
                Consumer_->OnUint64Scalar(FromString<ui64>(nodeAsString));
                break;
            case ENodeType::Double:
                Consumer_->OnDoubleScalar(FromString<double>(nodeAsString));
                break;
            case ENodeType::Boolean: {
                if (nodeAsString == "true") {
                    Consumer_->OnBooleanScalar(true);
                } else if (nodeAsString == "false") {
                    Consumer_->OnBooleanScalar(false);
                } else {
                    THROW_ERROR_EXCEPTION("Invalid boolean string %Qv", nodeAsString);
                }
                break;
            }
            default:
                YT_ABORT();
                break;
        }
    } else if (node->GetType() == ENodeType::Int64) {
        auto nodeAsInt = node->AsInt64()->GetValue();
        switch (expectedType) {
            case ENodeType::Int64:
                Consumer_->OnInt64Scalar(nodeAsInt);
                break;
            case ENodeType::Uint64:
                Consumer_->OnUint64Scalar(nodeAsInt);
                break;
            case ENodeType::Double:
                Consumer_->OnDoubleScalar(nodeAsInt);
                break;
            case ENodeType::Boolean:
            case ENodeType::String:
                THROW_ERROR_EXCEPTION("Type mismatch in JSON")
                    .With("expected_type", expectedType)
                    .With("actual_type", node->GetType());
                break;
            default:
                YT_ABORT();
                break;
        }
    } else {
        THROW_ERROR_EXCEPTION("Type mismatch in JSON")
            .With("expected_type", expectedType)
            .With("actual_type", node->GetType());
    }
}

void TJsonCallbacksBuildingNodesImpl::ConsumeNode(IListNodePtr list, int nestingLevel)
{
    Consumer_->OnBeginList();
    for (int i = 0; i < list->GetChildCount(); ++i) {
        Consumer_->OnListItem();
        ConsumeNode(list->GetChildOrThrow(i), nestingLevel);
    }
    Consumer_->OnEndList();
}

////////////////////////////////////////////////////////////////////////////////

TJsonCallbacksForwardingImpl::TJsonCallbacksForwardingImpl(
    IYsonConsumer* consumer,
    NYson::EYsonType ysonType,
    const TUtf8Transcoder& utf8Transcoder)
    : Consumer_(consumer)
    , YsonType_(ysonType)
    , Utf8Transcoder_(utf8Transcoder)
{ }

void TJsonCallbacksForwardingImpl::OnStringScalar(TStringBuf value)
{
    OnItemStarted();
    Consumer_->OnStringScalar(Utf8Transcoder_.Decode(value));
    OnItemFinished();
}

void TJsonCallbacksForwardingImpl::OnInt64Scalar(i64 value)
{
    OnItemStarted();
    Consumer_->OnInt64Scalar(value);
    OnItemFinished();
}

void TJsonCallbacksForwardingImpl::OnUint64Scalar(ui64 value)
{
    OnItemStarted();
    Consumer_->OnUint64Scalar(value);
    OnItemFinished();
}

void TJsonCallbacksForwardingImpl::OnDoubleScalar(double value)
{
    OnItemStarted();
    Consumer_->OnDoubleScalar(value);
    OnItemFinished();
}

void TJsonCallbacksForwardingImpl::OnBooleanScalar(bool value)
{
    OnItemStarted();
    Consumer_->OnBooleanScalar(value);
    OnItemFinished();
}

void TJsonCallbacksForwardingImpl::OnEntity()
{
    OnItemStarted();
    Consumer_->OnEntity();
    OnItemFinished();
}

void TJsonCallbacksForwardingImpl::OnBeginList()
{
    OnItemStarted();
    Stack_.push_back(EJsonCallbacksNodeType::List);
    Consumer_->OnBeginList();
}

void TJsonCallbacksForwardingImpl::OnEndList()
{
    Consumer_->OnEndList();
    Stack_.pop_back();
    OnItemFinished();
}

void TJsonCallbacksForwardingImpl::OnBeginMap()
{
    OnItemStarted();
    Stack_.push_back(EJsonCallbacksNodeType::Map);
    Consumer_->OnBeginMap();
}

void TJsonCallbacksForwardingImpl::OnKeyedItem(TStringBuf key)
{
    Consumer_->OnKeyedItem(Utf8Transcoder_.Decode(key));
}

void TJsonCallbacksForwardingImpl::OnEndMap()
{
    Consumer_->OnEndMap();
    Stack_.pop_back();
    OnItemFinished();
}

void TJsonCallbacksForwardingImpl::OnItemStarted()
{
    if ((Stack_.empty() && YsonType_ == EYsonType::ListFragment) || (!Stack_.empty() && Stack_.back() == EJsonCallbacksNodeType::List))
    {
        Consumer_->OnListItem();
    }
}

void TJsonCallbacksForwardingImpl::OnItemFinished()
{ }

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJson
