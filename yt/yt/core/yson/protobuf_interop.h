#pragma once

#include "public.h"

#include "protobuf_interop_options.h"

#include <library/cpp/yt/yson/consumer.h>

#include <library/cpp/yt/memory/range.h>

#include <library/cpp/yt/mpl/concepts.h>
#include <library/cpp/yt/mpl/type_traits.h>

#include <yt/yt/core/ypath/public.h>

#include <yt/yt/core/ytree/public.h>
#include <yt/yt/core/ytree/yson_schema_options.h>

#include <library/cpp/yt/misc/variant.h>

#include <variant>

namespace NYT::NYson {

////////////////////////////////////////////////////////////////////////////////

//! Reflects ::google::protobuf::Descriptor.
/*!
 *  The call caches its result in a static variable and is thus efficient.
 */
template <class T>
const TProtobufMessageType* ReflectProtobufMessageType();

//! Reflects ::google::protobuf::Descriptor.
/*!
 *  The call invokes the internal reflection registry and takes spinlocks.
 *  Should not be assumed to be efficient.
 */
const TProtobufMessageType* ReflectProtobufMessageType(const ::google::protobuf::Descriptor* descriptor);

//! Reflects ::google::protobuf::EnumDescriptor.
/*!
 *  The call invokes the internal reflection registry and takes spinlocks.
 *  Should not be assumed to be efficient.
 */
const TProtobufEnumType* ReflectProtobufEnumType(const ::google::protobuf::EnumDescriptor* descriptor);

//! Extracts the underlying ::google::protobuf::Descriptor from a reflected instance.
const ::google::protobuf::Descriptor* UnreflectProtobufMessageType(const TProtobufMessageType* type);

//! Extracts the underlying ::google::protobuf::EnumDescriptor from a reflected instance.
const ::google::protobuf::EnumDescriptor* UnreflectProtobufEnumType(const TProtobufEnumType* type);

////////////////////////////////////////////////////////////////////////////////

struct TProtobufMessageElement;
struct TProtobufScalarElement;
struct TProtobufAttributeDictionaryElement;
struct TProtobufRepeatedElement;
struct TProtobufMapElement;
struct TProtobufAnyElement;

using TProtobufElement = std::variant<
    std::unique_ptr<TProtobufMessageElement>,
    std::unique_ptr<TProtobufScalarElement>,
    std::unique_ptr<TProtobufAttributeDictionaryElement>,
    std::unique_ptr<TProtobufRepeatedElement>,
    std::unique_ptr<TProtobufMapElement>,
    std::unique_ptr<TProtobufAnyElement>
>;

template <class T>
concept CProtobufElement = NMpl::COneOf<T,
    TProtobufMessageElement,
    TProtobufScalarElement,
    TProtobufAttributeDictionaryElement,
    TProtobufRepeatedElement,
    TProtobufMapElement,
    TProtobufAnyElement>;

struct TProtobufMessageElement
{
    const TProtobufMessageType* Type;
};

struct TProtobufScalarElement
{
    TProtobufElementType Type;

    // Meaningful only when TYPE == TYPE_ENUM.
    EEnumYsonStorageType EnumStorageType;
    const TProtobufEnumType* EnumType;
    bool StrictEnumChecks;
};

struct TProtobufAttributeDictionaryElement
{
    // The actual message type containing attribute_dictionary extension.
    const TProtobufMessageType* Type;
};

struct TProtobufRepeatedElement
{
    TProtobufElement Element;

    //! Non-null if the entire list is encoded as one message annotated with yson_list.
    const TProtobufMessageType* YsonListMessage = nullptr;
};

struct TProtobufMapElement
{
    TProtobufScalarElement KeyElement;
    TProtobufElement Element;
};

struct TProtobufAnyElement
{
};

struct TProtobufElementResolveResult
{
    TProtobufElement Element;
    TStringBuf HeadPath;
    TStringBuf TailPath;
};

//! Introspects a given #rootType and locates an element (represented
//! by TProtobufElement discriminated union) at a given #path.
//! Throws if some definite error occurs during resolve (i.e. a malformed
//! YPath or a reference to a non-existing field).
TProtobufElementResolveResult ResolveProtobufElementByYPath(
    const TProtobufMessageType* rootType,
    const NYPath::TYPathBuf path,
    const TResolveProtobufElementByYPathOptions& options = {});

////////////////////////////////////////////////////////////////////////////////

template <CProtobufElement TElementType>
consteval std::string_view GetProtobufElementTypeName();

std::string_view GetProtobufElementTypeName(const TProtobufElement& element);

// Version of `NYT::Visit` for `TProtobufElement` which skips `std::unique_ptr` wrappers.
template <class... U>
auto VisitProtobufElement(const TProtobufElement& element, U&&... visitorOverloads);

TProtobufElementType GetProtobufElementType(const TProtobufElement& protobufElement);

NYTree::ENodeType GetNodeTypeByProtobufScalarElement(const TProtobufScalarElement& scalarElement);

template <CProtobufElement TElementType>
const TElementType& GetProtobufElementOrThrow(const TProtobufElement& element);

////////////////////////////////////////////////////////////////////////////////

struct IProtobufWriter
    : public virtual IYsonConsumer
{
    //! Returns false without consuming the value when YSON events are required.
    //! Parts are concatenated for a singular message; each part is an element for a repeated field.
    //! Bytes are copied without parsing or validation.
    virtual bool TryOnProtobufMessage(TRange<TStringBuf> parts) = 0;

    //! Same fallback contract for a single message, including a repeated field item.
    virtual bool TryOnProtobufMessage(const ::google::protobuf::Message& message) = 0;
};

//! Creates a YSON consumer that converts IYsonConsumer calls into
//! a byte sequence in protobuf wire format.
/*!
 *  The resulting sequence of bytes is actually fed into the output stream
 *  only at the very end since constructing it involves an additional pass
 *  to compute lengths of nested submessages.
 */
std::unique_ptr<IProtobufWriter> CreateProtobufWriter(
    ::google::protobuf::io::ZeroCopyOutputStream* outputStream,
    const TProtobufMessageType* rootType,
    TProtobufWriterOptions options = TProtobufWriterOptions());

////////////////////////////////////////////////////////////////////////////////

//! Parses a byte sequence and translates it into IYsonConsumer calls.
/*!
 *  IMPORTANT! Due to performance reasons the implementation currently assumes
 *  that the byte sequence obeys the following additional condition (not enforced
 *  by protobuf wire format as it is): for each repeated field, its occurrences
 *  are sequential. This property is always true for byte sequences produced
 *  from message classes.
 *
 *  In case you need to handle generic protobuf sequences, you should extend the
 *  code appropriately and provide a fallback flag (since zero-overhead support
 *  does not seem possible).
 */
void ParseProtobuf(
    IYsonConsumer* consumer,
    ::google::protobuf::io::ZeroCopyInputStream* inputStream,
    const TProtobufMessageType* rootType,
    const TProtobufParserOptions& options = TProtobufParserOptions());

//! Invokes #ParseProtobuf to write #message into #consumer.
void WriteProtobufMessage(
    IYsonConsumer* consumer,
    const ::google::protobuf::Message& message,
    const TProtobufParserOptions& options = TProtobufParserOptions());


//! Given a enum type T, tries to convert a string literal to T.
//! Returns null if the literal is not known.
template <class T>
std::optional<T> FindProtobufEnumValueByLiteral(
    const TProtobufEnumType* type,
    TStringBuf literal);

//! Given a enum type T, tries to convert a value of T to string literals.
//! Returns null if no literal is known for this value.
template <class T>
TStringBuf FindProtobufEnumLiteralByValue(
    const TProtobufEnumType* type,
    T value);

//! Converts a string or integral #node to enum underlying value type T.
//! Throws if #node is not of string or integral type or if #node corresponds to an unknown enum value.
template <class T>
T ConvertToProtobufEnumValue(
    const TProtobufEnumType* type,
    const NYTree::INodePtr& node);

////////////////////////////////////////////////////////////////////////////////

//! This method is assumed to be called during static initialization only.
//! We defer running actions until static protobuf descriptors are ready.
//! Accessing type descriptors during static initialization phase may break
//! descriptors (at least under darwin).
void AddProtobufConverterRegisterAction(std::function<void()> action);

////////////////////////////////////////////////////////////////////////////////

struct TProtobufMessageConverter
{
    std::function<void(IYsonConsumer* consumer, const google::protobuf::Message* message, const TProtobufParserOptions& parserOptions)> Serializer;
    std::function<void(google::protobuf::Message* message, const NYTree::INodePtr& node)> Deserializer;
};

//! This method is called during static initialization and not assumed to be called during runtime.
void RegisterCustomProtobufConverter(
    const google::protobuf::Descriptor* descriptor,
    const TProtobufMessageConverter& converter);

#define REGISTER_INTERMEDIATE_PROTO_INTEROP_REPRESENTATION(ProtoType, Type) \
    YT_STATIC_INITIALIZER({ \
        ::NYT::NYson::DoRegisterIntermediateProtoInteropRepresentation<ProtoType, Type, false>(); \
    })

#define REGISTER_INTERMEDIATE_PROTO_INTEROP_REPRESENTATION_WITH_OPTIONS(ProtoType, Type) \
    YT_STATIC_INITIALIZER({ \
        ::NYT::NYson::DoRegisterIntermediateProtoInteropRepresentation<ProtoType, Type, true>(); \
    })

////////////////////////////////////////////////////////////////////////////////

struct TProtobufMessageBytesFieldConverter
{
    std::function<void(IYsonConsumer* consumer, TStringBuf bytes)> Serializer;
    // TODO(babenko): migrate to std::string
    std::function<void(TString* bytes, const NYTree::INodePtr& node)> Deserializer;
};

struct TProtobufIntFieldConverter
{
    std::function<void(IYsonConsumer* consumer, i64 value)> Serializer;
    std::function<void(i64* value, const NYTree::INodePtr& node)> Deserializer;
};

struct TProtobufUintFieldConverter
{
    std::function<void(IYsonConsumer* consumer, ui64 value)> Serializer;
    std::function<void(ui64* value, const NYTree::INodePtr& node)> Deserializer;
};

//! This method is called during static initialization and not assumed to be called during runtime.
void RegisterCustomProtobufBytesFieldConverter(
    const google::protobuf::Descriptor* descriptor,
    int fieldNumber,
    const TProtobufMessageBytesFieldConverter& converter);

void RegisterCustomProtobufIntFieldConverter(
    const google::protobuf::Descriptor* descriptor,
    int fieldNumber,
    const TProtobufIntFieldConverter& serializer);

void RegisterCustomProtobufUIntFieldConverter(
    const google::protobuf::Descriptor* descriptor,
    int fieldNumber,
    const TProtobufUintFieldConverter& serializer);

#define REGISTER_INTERMEDIATE_PROTO_INTEROP_BYTES_FIELD_REPRESENTATION(ProtoType, FieldNumber, Type)             \
    YT_STATIC_INITIALIZER({                                                                                      \
        ::NYT::NYson::AddProtobufConverterRegisterAction([] {                                                    \
            const auto* descriptor = ProtoType::default_instance().GetDescriptor();                              \
            ::NYT::NYson::TProtobufMessageBytesFieldConverter converter;                                         \
            converter.Serializer = [] (NYT::NYson::IYsonConsumer* consumer, TStringBuf bytes) {                  \
                Type value;                                                                                      \
                FromBytes(&value, bytes);                                                                        \
                Serialize(value, consumer);                                                                      \
            };                                                                                                   \
            converter.Deserializer = [] (TString* bytes, const NYT::NYTree::INodePtr& node) {                    \
                Type value;                                                                                      \
                Deserialize(value, node);                                                                        \
                ToBytes(bytes, value);                                                                           \
            };                                                                                                   \
            ::NYT::NYson::RegisterCustomProtobufBytesFieldConverter(descriptor, FieldNumber, converter);         \
        });                                                                                                      \
    })

////////////////////////////////////////////////////////////////////////////////

std::string YsonStringToProto(
    const TYsonString& ysonString,
    const TProtobufMessageType* payloadType,
    EUnknownYsonFieldsMode unknownFieldsMode);

std::string YsonStringToProto(
    const TYsonString& ysonString,
    const TProtobufMessageType* payloadType,
    TProtobufWriterOptions options);

////////////////////////////////////////////////////////////////////////////////

TProtobufInteropConfigPtr GetProtobufInteropConfig();
void SetProtobufInteropConfig(TProtobufInteropConfigPtr config);

////////////////////////////////////////////////////////////////////////////////

//! Returns type v3 schema for protobuf message type.
//! Note: Recursive types (message has field with self type) are not supported.
void WriteSchema(const TProtobufMessageType* type, IYsonConsumer* consumer, const NYTree::TYsonStructWriteSchemaOptions& options = {});

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYson

////////////////////////////////////////////////////////////////////////////////

namespace NYT {

// Generic formatter for protobuf enums. Formats strings for valid values and
// raw numbers otherwise. Placed under NYT namespace to work with all enums under NYT with ADL.
template <CArcadiaEnum TProtobufEnum>
    requires google::protobuf::is_proto_enum<TProtobufEnum>::value
void FormatValue(TStringBuilderBase* builder, TProtobufEnum enumValue, TStringBuf format);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT

#define PROTOBUF_INTEROP_INL_H_
#include "protobuf_interop-inl.h"
#undef PROTOBUF_INTEROP_INL_H_
