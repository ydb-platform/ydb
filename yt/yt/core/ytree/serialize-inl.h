#ifndef SERIALIZE_INL_H_
#error "Direct inclusion of this file is not allowed, include serialize.h"
// For the sake of sane code completion.
#include "serialize.h"
#endif

#include "node.h"

#include <yt/yt/core/misc/error.h>
#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/yson/stream.h>
#include <yt/yt/core/yson/string.h>
#include <yt/yt/core/yson/protobuf_interop.h>
#include <yt/yt/core/yson/pull_parser_deserialize.h>

#include <library/cpp/yt/misc/cast.h>

#include <optional>

namespace NYT::NYTree {

////////////////////////////////////////////////////////////////////////////////

template <class T>
struct TDefaultAssociativeContainerKeyTraits
{
    static bool Compare(const T& lhs, const T& rhs)
    {
        return lhs < rhs;
    }

    static std::string Serialize(const T& value)
    {
        return ToString(value);
    }

    static T Deserialize(TStringBuf key)
    {
        return FromString<T>(key);
    }
};

template <class T>
struct TAssociativeContainerKeyTraits
    : public TDefaultAssociativeContainerKeyTraits<T>
{ };

template <class T>
    requires(TEnumTraits<T>::IsEnum)
struct TAssociativeContainerKeyTraits<T>
    : public TDefaultAssociativeContainerKeyTraits<T>
{
    static std::string Serialize(const T& value)
    {
        return FormatEnum(value);
    }

    static T Deserialize(TStringBuf key)
    {
        return ParseEnum<T>(key);
    }
};

template <>
struct TAssociativeContainerKeyTraits<TGuid>
    : public TDefaultAssociativeContainerKeyTraits<TGuid>
{
    static std::string Serialize(TGuid value)
    {
        return ToString(value);
    }

    static TGuid Deserialize(TStringBuf key)
    {
        return TGuid::FromString(key);
    }
};

template <class T, class TTag, TStrongTypedefOptions Options>
struct TAssociativeContainerKeyTraits<TStrongTypedef<T, TTag, Options>>
    : public TDefaultAssociativeContainerKeyTraits<TStrongTypedef<T, TTag, Options>>
{
    using TValue = TStrongTypedef<T, TTag, Options>;

    static std::string Serialize(const TValue& value)
    {
        return TAssociativeContainerKeyTraits<T>::Serialize(value.Underlying());
    }

    static TValue Deserialize(TStringBuf key)
    {
        return TValue(TAssociativeContainerKeyTraits<T>::Deserialize(key));
    }
};

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

// All types. Return false_type to indicate at compile time that the result is always false.
inline std::false_type CanOmitValue(const void* /*parameter*/, const void* /*defaultValue*/)
{
    return {};
}

// TIntrusivePtr.
template <class T>
bool CanOmitValue(const TIntrusivePtr<T>* parameter, const TIntrusivePtr<T>* defaultValue)
{
    if (!defaultValue) {
        return !parameter->operator bool();
    }
    if (!*parameter && !*defaultValue) {
        return true;
    }
    return false;
}

// std::optional.
template <class T>
bool CanOmitValue(const std::optional<T>* parameter, const std::optional<T>* defaultValue)
{
    if (!defaultValue) {
        return !*parameter;
    }
    if (!*parameter && !*defaultValue) {
        return true;
    }
    return false;
}

// TYsonString.
inline bool CanOmitValue(const NYson::TYsonString* parameter, const NYson::TYsonString* defaultValue)
{
    if (!defaultValue) {
        return !*parameter;
    }
    if (!*parameter && !*defaultValue) {
        return true;
    }
    return false;
}

////////////////////////////////////////////////////////////////////////////////

template <class T>
void SerializeVector(const T& items, NYson::IYsonConsumer* consumer)
{
    consumer->OnBeginList();
    for (const auto& item : items) {
        consumer->OnListItem();
        Serialize(item, consumer);
    }
    consumer->OnEndList();
}

template <class T>
void SerializeSet(const T& items, NYson::IYsonConsumer* consumer)
{
    consumer->OnBeginList();
    for (auto it : GetSortedIterators(items)) {
        consumer->OnListItem();
        Serialize(*it, consumer);
    }
    consumer->OnEndList();
}

template <class T>
void SerializeMap(const T& items, NYson::IYsonConsumer* consumer)
{
    using TKeyTraits = TAssociativeContainerKeyTraits<typename T::key_type>;

    auto sortedIts = GetSortedIterators(items, [] (const auto& lhs, const auto& rhs) {
        return TKeyTraits::Compare(lhs.first, rhs.first);
    });
    consumer->OnBeginMap();
    for (auto it : sortedIts) {
        consumer->OnKeyedItem(TKeyTraits::Serialize(it->first));
        Serialize(it->second, consumer);
    }
    consumer->OnEndMap();
}

template <class T>
void DeserializeVector(T& value, INodePtr node)
{
    auto listNode = node->AsList();
    auto size = listNode->GetChildCount();
    value.resize(size);
    for (int i = 0; i < size; ++i) {
        Deserialize(value[i], listNode->GetChildOrThrow(i));
    }
}

template <class T>
void DeserializeProtobufRepeated(T& value, INodePtr node)
{
    auto listNode = node->AsList();
    auto size = listNode->GetChildCount();
    value.Clear();
    value.Reserve(size);
    for (int i = 0; i < size; ++i) {
        Deserialize(*value.Add(), listNode->GetChildOrThrow(i));
    }
}

template <class T>
void DeserializeSet(T& value, INodePtr node)
{
    auto listNode = node->AsList();
    auto size = listNode->GetChildCount();
    value.clear();
    if constexpr (requires {value.reserve(size);}) {
        value.reserve(size);
    }
    for (int i = 0; i < size; ++i) {
        typename T::value_type item;
        Deserialize(item, listNode->GetChildOrThrow(i));
        value.insert(std::move(item));
    }
}

template <class T>
void DeserializeMap(T& value, INodePtr node)
{
    auto mapNode = node->AsMap();
    value.clear();
    if constexpr (requires {value.reserve(mapNode->GetChildCount());}) {
        value.reserve(mapNode->GetChildCount());
    }
    for (const auto& [serializedKey, serializedItem] : mapNode->GetChildren()) {
        auto key = TAssociativeContainerKeyTraits<typename T::key_type>::Deserialize(serializedKey);
        typename T::mapped_type item;
        Deserialize(item, serializedItem);
        value.emplace(std::move(key), std::move(item));
    }
}

template <class T, bool IsSet = std::is_same<typename T::key_type, typename T::value_type>::value>
struct TAssociativeHelper;

template <class T>
struct TAssociativeHelper<T, true>
{
    static void Serialize(const T& value, NYson::IYsonConsumer* consumer)
    {
        SerializeSet(value, consumer);
    }

    static void Deserialize(T& value, INodePtr consumer)
    {
        DeserializeSet(value, consumer);
    }
};

template <class T>
struct TAssociativeHelper<T, false>
{
    static void Serialize(const T& value, NYson::IYsonConsumer* consumer)
    {
        SerializeMap(value, consumer);
    }

    static void Deserialize(T& value, INodePtr consumer)
    {
        DeserializeMap(value, consumer);
    }
};

template <class T>
void SerializeAssociative(const T& items, NYson::IYsonConsumer* consumer)
{
    TAssociativeHelper<T>::Serialize(items, consumer);
}

template <class T>
void DeserializeAssociative(T& value, INodePtr node)
{
    TAssociativeHelper<T>::Deserialize(value, node);
}

template <class T, size_t Size = std::tuple_size<T>::value>
struct TTupleHelper;

template <class T>
struct TTupleHelper<T, 0U>
{
    static void SerializeItem(const T&, NYson::IYsonConsumer*) {}
    static void DeserializeItem(T&, IListNodePtr) {}
};

template <class T, size_t Size>
struct TTupleHelper
{
    static void SerializeItem(const T& value, NYson::IYsonConsumer* consumer)
    {
        TTupleHelper<T, Size - 1U>::SerializeItem(value, consumer);
        consumer->OnListItem();
        Serialize(std::get<Size - 1U>(value), consumer);
    }

    static void DeserializeItem(T& value, IListNodePtr list)
    {
        TTupleHelper<T, Size - 1U>::DeserializeItem(value, list);
        if (list->GetChildCount() >= static_cast<int>(Size)) {
            Deserialize(std::get<Size - 1U>(value), list->GetChildOrThrow(Size - 1U));
        }
    }
};

template <class T>
void SerializeTuple(const T& items, NYson::IYsonConsumer* consumer)
{
    consumer->OnBeginList();
    TTupleHelper<T>::SerializeItem(items, consumer);
    consumer->OnEndList();
}

template <class T>
void DeserializeTuple(T& value, INodePtr node)
{
    TTupleHelper<T>::DeserializeItem(value, node->AsList());
}

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

template <class T>
NYson::EYsonType GetYsonType(const T&)
{
    return NYson::EYsonType::Node;
}

template <class T>
void WriteYson(
    IZeroCopyOutput* output,
    const T& value,
    NYson::EYsonType type,
    NYson::EYsonFormat format,
    int indent)
{
    NYson::TBufferedYsonWriter writer(output, format, type, /*enableRaw*/ false, indent);
    Serialize(value, &writer);
    writer.Flush();
}

template <class T>
void WriteYson(
    IZeroCopyOutput* output,
    const T& value,
    NYson::EYsonFormat format)
{
    WriteYson(output, value, GetYsonType(value), format);
}

template <class T>
void WriteYson(
    const NYson::TYsonOutput& output,
    const T& value,
    NYson::EYsonFormat format)
{
    WriteYson(output.GetStream(), value, output.GetType(), format);
}

////////////////////////////////////////////////////////////////////////////////

template <class T>
void Serialize(T* value, NYson::IYsonConsumer* consumer)
{
    if (value) {
        Serialize(*value, consumer);
    } else {
        consumer->OnEntity();
    }
}

template <class T>
void Serialize(const TIntrusivePtr<T>& value, NYson::IYsonConsumer* consumer)
{
    Serialize(value.Get(), consumer);
}

template <class T, class D>
    requires (!std::is_array_v<T>)
void Serialize(const std::unique_ptr<T, D>& value, NYson::IYsonConsumer* consumer)
{
    Serialize(value.get(), consumer);
}

template <class T>
    requires (!std::is_array_v<T>)
void Serialize(const std::shared_ptr<T>& value, NYson::IYsonConsumer* consumer)
{
    Serialize(value.get(), consumer);
}

template <class... Ts>
void Serialize(const std::variant<Ts...>& value, NYson::IYsonConsumer* consumer)
{
    std::visit([&] (const auto& item) {
        Serialize(item, consumer);
    }, value);
}

template <class T>
void Serialize(const TIndexedVector<T>& value, NYson::IYsonConsumer* consumer)
{
    NDetail::SerializeVector(value, consumer);
}

template <class TItem>
void Serialize(const TFenwickTree<TItem>& tree, NYson::IYsonConsumer* consumer)
{
    consumer->OnBeginList();
    for (int index = 0; index < tree.Size(); ++index) {
        consumer->OnListItem();
        Serialize(tree.GetCumulativeSum(index + 1), consumer);
    }
    consumer->OnEndList();
}

template <std::unsigned_integral T>
void Serialize(TMaybeInf<T> value, NYson::IYsonConsumer* consumer)
{
    consumer->OnStringScalar(ToString(value));
}

// Enums
template <class T>
    requires TEnumTraits<T>::IsEnum
void Serialize(T value, NYson::IYsonConsumer* consumer)
{
    if constexpr (TEnumTraits<T>::IsBitEnum) {
        consumer->OnBeginList();
        for (auto scalarValue : TEnumTraits<T>::template GetDomainValues</*AllowAmbiguousValues*/ true>()) {
            if (Any(value & scalarValue)) {
                consumer->OnListItem();
                consumer->OnStringScalar(FormatEnum(scalarValue));
            }
        }
        consumer->OnEndList();
    } else {
        consumer->OnStringScalar(FormatEnum(value));
    }
}

template <class T>
    requires (!TEnumTraits<T>::IsEnum) && std::is_enum_v<T>
void Serialize(T value, NYson::IYsonConsumer* consumer)
{
    if constexpr (std::is_signed_v<std::underlying_type_t<T>>) {
        static_assert(CanFitSubtype<i64, std::underlying_type_t<T>>());
        consumer->OnInt64Scalar(static_cast<i64>(value));
    } else {
        static_assert(CanFitSubtype<ui64, std::underlying_type_t<T>>());
        consumer->OnUint64Scalar(static_cast<ui64>(value));
    }
}

// std::optional
template <class T>
void Serialize(const std::optional<T>& value, NYson::IYsonConsumer* consumer)
{
    if (value) {
        Serialize(*value, consumer);
    } else {
        consumer->OnEntity();
    }
}

// std::vector
template <class T, class A>
void Serialize(const std::vector<T, A>& items, NYson::IYsonConsumer* consumer)
{
    NDetail::SerializeVector(items, consumer);
}

template <class T, class A>
void Serialize(const std::list<T, A>& items, NYson::IYsonConsumer* consumer)
{
    NDetail::SerializeVector(items, consumer);
}

// std::deque
template <class T, class A>
void Serialize(const std::deque<T, A>& items, NYson::IYsonConsumer* consumer)
{
    NDetail::SerializeVector(items, consumer);
}

// TCompactVector
template <class T, size_t N>
void Serialize(const TCompactVector<T, N>& items, NYson::IYsonConsumer* consumer)
{
    NDetail::SerializeVector(items, consumer);
}

// RepeatedPtrField
template <class T>
void Serialize(const google::protobuf::RepeatedPtrField<T>& items, NYson::IYsonConsumer* consumer)
{
    NDetail::SerializeVector(items, consumer);
}

// RepeatedField
template <class T>
void Serialize(const google::protobuf::RepeatedField<T>& items, NYson::IYsonConsumer* consumer)
{
    NDetail::SerializeVector(items, consumer);
}

// TErrorOr
template <class T>
void Serialize(const TErrorOr<T>& error, NYson::IYsonConsumer* consumer)
{
    const TError& justError = error;
    if (error.IsOK()) {
        std::function<void(NYson::IYsonConsumer*)> valueProducer = [&error] (NYson::IYsonConsumer* consumer) {
            Serialize(error.Value(), consumer);
        };
        Serialize(justError, consumer, &valueProducer);
    } else {
        Serialize(justError, consumer);
    }
}

template <class F, class S>
void Serialize(const std::pair<F, S>& value, NYson::IYsonConsumer* consumer)
{
    NDetail::SerializeTuple(value, consumer);
}

template <class T, size_t N>
void Serialize(const std::array<T, N>& value, NYson::IYsonConsumer* consumer)
{
    NDetail::SerializeTuple(value, consumer);
}

template <class... T>
void Serialize(const std::tuple<T...>& value, NYson::IYsonConsumer* consumer)
{
    NDetail::SerializeTuple(value, consumer);
}

// TODO(eshcherbin): Add a concept for associative containers.
// Any associative container (except TCompactFlatMap).
template <NMpl::CAssociative TContainer>
void Serialize(const TContainer& value, NYson::IYsonConsumer* consumer)
{
    NDetail::SerializeAssociative(value, consumer);
}

template <class E, class T, E Min, E Max>
void Serialize(const TEnumIndexedArray<E, T, Min, Max>& vector, NYson::IYsonConsumer* consumer)
{
    consumer->OnBeginMap();
    for (auto key : TEnumTraits<E>::template GetDomainValues</*AllowAmbiguousValues*/ true>()) {
        if (!vector.IsValidIndex(key)) {
            continue;
        }
        const auto& value = vector[key];
        if (!NDetail::CanOmitValue(&value, static_cast<T*>(nullptr))) {
            consumer->OnKeyedItem(FormatEnum(key));
            Serialize(value, consumer);
        }
    }
    consumer->OnEndMap();
}

void SerializeProtobufMessage(
    const google::protobuf::Message& message,
    const NYson::TProtobufMessageType* type,
    NYson::IYsonConsumer* consumer);

template <CProtobufMessageAsYson T>
void Serialize(
    const T& message,
    NYson::IYsonConsumer* consumer)
{
    SerializeProtobufMessage(message, NYson::ReflectProtobufMessageType<T>(), consumer);
}

template <CProtobufMessageAsString T>
void Serialize(
    const T& message,
    NYson::IYsonConsumer* consumer)
{
    consumer->OnStringScalar(SerializeProtoToString(message));
}

template <class T, class TTag, TStrongTypedefOptions Options>
void Serialize(const TStrongTypedef<T, TTag, Options>& value, NYson::IYsonConsumer* consumer)
{
    Serialize(value.Underlying(), consumer);
}

////////////////////////////////////////////////////////////////////////////////

template <class T>
void Deserialize(TIntrusivePtr<T>& value, INodePtr node)
{
    if (!value) {
        value = New<T>();
    }
    if (node->GetType() != ENodeType::Entity) {
        Deserialize(*value, node);
    }
}

template <class T>
void Deserialize(std::unique_ptr<T>& value, INodePtr node)
{
    if (!value) {
        value = std::make_unique<T>();
    }
    if (node->GetType() != ENodeType::Entity) {
        Deserialize(*value, node);
    }
}

// Enums
template <class T>
    requires TEnumTraits<T>::IsEnum
void Deserialize(T& value, INodePtr node)
{
    if constexpr (TEnumTraits<T>::IsBitEnum) {
        switch (node->GetType()) {
            case ENodeType::List:
                value = T();
                for (const auto& item : node->AsList()->GetChildren()) {
                    value |= ParseEnum<T>(item->GetValue<std::string>());
                }
                break;
            case ENodeType::String:
                value = ParseEnum<T>(node->AsString()->GetValue());
                break;
            default:
                THROW_ERROR_EXCEPTION("Cannot deserialize bit enum from %Qlv node",
                    node->GetType());
        }
    } else {
        switch (node->GetType()) {
            case ENodeType::String: {
                value = ParseEnum<T>(node->GetValue<std::string>());
                break;
            }
            case ENodeType::Int64: {
                value = CheckedEnumCast<T>(node->AsInt64()->GetValue());
                break;
            }
            default:
                THROW_ERROR_EXCEPTION("Cannot deserialize enum from %Qlv node",
                    node->GetType());
        }
    }
}

template <class T>
    requires (!TEnumTraits<T>::IsEnum) && std::is_enum_v<T>
void Deserialize(T& value, INodePtr node)
{
    switch (node->GetType()) {
        case ENodeType::Int64: {
            // TODO(dgolear): CheckedEnumCast via __PRETTY_FUNCTION__?
            i64 serialized = node->AsInt64()->GetValue();
            value = static_cast<T>(CheckedIntegralCast<std::underlying_type_t<T>>(serialized));
            break;
        }
        case ENodeType::Uint64: {
            ui64 serialized = node->AsUint64()->GetValue();
            value = static_cast<T>(CheckedIntegralCast<std::underlying_type_t<T>>(serialized));
            break;
        }
        default:
            THROW_ERROR_EXCEPTION("Cannot deserialize enum from %Qlv node",
                node->GetType());
    }
}

// std::optional
template <class T>
void Deserialize(std::optional<T>& value, INodePtr node)
{
    if (node->GetType() == ENodeType::Entity) {
        value = std::nullopt;
    } else {
        if (!value) {
            value = T();
        }
        Deserialize(*value, node);
    }
}

// std::vector
template <class T, class A>
void Deserialize(std::vector<T, A>& value, INodePtr node)
{
    NDetail::DeserializeVector(value, node);
}

// std::deque
template <class T, class A>
void Deserialize(std::deque<T, A>& value, INodePtr node)
{
    NDetail::DeserializeVector(value, node);
}

// TCompactVector
template <class T, size_t N>
void Deserialize(TCompactVector<T, N>& value, INodePtr node)
{
    NDetail::DeserializeVector(value, node);
}

// RepeatedPtrField
template <class T>
void Deserialize(google::protobuf::RepeatedPtrField<T>& value, INodePtr node)
{
    NDetail::DeserializeProtobufRepeated(value, node);
}

// RepeatedField
template <class T>
void Deserialize(google::protobuf::RepeatedField<T>& value, INodePtr node)
{
    NDetail::DeserializeProtobufRepeated(value, node);
}

// TErrorOr
template <class T>
void Deserialize(TErrorOr<T>& error, NYTree::INodePtr node)
{
    TError justError = error;
    Deserialize(justError, node);
    if (justError.IsOK()) {
        error = TErrorOr(T());
        auto mapNode = node->AsMap();
        auto valueNode = mapNode->FindChild("value");
        if (valueNode) {
            Deserialize(error.Value(), std::move(valueNode));
        }
    } else {
        error = std::move(justError);
    }
}

template <class T>
void Deserialize(TErrorOr<T>& error, NYson::TYsonPullParserCursor* cursor)
{
    Deserialize(error, NYson::ExtractTo<NYTree::INodePtr>(cursor));
}

template <class F, class S>
void Deserialize(std::pair<F, S>& value, INodePtr node)
{
    NDetail::DeserializeTuple(value, node);
}

template <class T, size_t N>
void Deserialize(std::array<T, N>& value, INodePtr node)
{
    NDetail::DeserializeTuple(value, node);
}

template <class... T>
void Deserialize(std::tuple<T...>& value, INodePtr node)
{
    NDetail::DeserializeTuple(value, node);
}

// For any associative container.
template <NMpl::CAssociative TContainer>
void Deserialize(TContainer& value, INodePtr node)
{
    NDetail::DeserializeAssociative(value, node);
}

template <class E, class T, E Min, E Max>
void Deserialize(TEnumIndexedArray<E, T, Min, Max>& vector, INodePtr node)
{
    vector = {};
    auto mapNode = node->AsMap();
    for (const auto& [stringKey, child] : mapNode->GetChildren()) {
        auto key = ParseEnum<E>(stringKey);
        if (!vector.IsValidIndex(key)) {
            THROW_ERROR_EXCEPTION("Enum value %Qlv is out of supported range",
                key);
        }
        Deserialize(vector[key], child);
    }
}

void DeserializeProtobufMessage(
    google::protobuf::Message& message,
    const NYson::TProtobufMessageType* type,
    const INodePtr& node,
    const NYson::TProtobufWriterOptions& options = {});

template <CProtobufMessageAsYson T>
void Deserialize(
    T& message,
    const INodePtr& node)
{
    if (node->GetType() == ENodeType::String) {
        std::string string;
        Deserialize(string, node);
        if (!TryDeserializeProto(&message, TRef::FromString(string))) {
            THROW_ERROR_EXCEPTION("Error parsing protobuf message from string")
                .With("protobuf_type", message.GetTypeName());
        }
        return;
    }

    NYson::TProtobufWriterOptions options;
    options.UnknownYsonFieldModeResolver = NYson::TProtobufWriterOptions::CreateConstantUnknownYsonFieldModeResolver(
        NYson::EUnknownYsonFieldsMode::Keep);
    DeserializeProtobufMessage(message, NYson::ReflectProtobufMessageType<T>(), node, options);
}

template <CProtobufMessageAsString T>
void Deserialize(
    T& message,
    const INodePtr& node)
{
    using TMessage = std::remove_cvref_t<decltype(T::default_instance())>;
    Deserialize(static_cast<TMessage&>(message), node);
}

template <class T, class TTag, TStrongTypedefOptions Options>
void Deserialize(TStrongTypedef<T, TTag, Options>& value, INodePtr node)
{
    Deserialize(value.Underlying(), node);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYTree
