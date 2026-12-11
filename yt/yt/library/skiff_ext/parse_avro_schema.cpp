#include "parse_avro_schema.h"

#include <yt/yt/core/ytree/node.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <library/cpp/skiff/skiff_schema.h>

#include <library/cpp/yt/misc/strong_typedef.h>

#include <util/digest/multi.h>

#include <util/string/ascii.h>

#include <variant>

namespace NYT::NSkiffExt {
namespace {

////////////////////////////////////////////////////////////////////////////////

struct TFullName
{
    std::string Namespace;
    std::string SimpleName;

    bool operator==(const TFullName&) const = default;
};

void FormatValue(TStringBuilderBase* builder, const TFullName& name, const TStringBuf spec)
{
    auto fullName = name.Namespace.empty() ? name.SimpleName : name.Namespace + "." + name.SimpleName;
    FormatValue(builder, fullName, spec);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NSkiffExt

template <>
struct THash<NYT::NSkiffExt::TFullName>
{
    size_t operator()(const NYT::NSkiffExt::TFullName& name) const
    {
        return MultiHash(name.Namespace, name.SimpleName);
    }
};

namespace NYT::NSkiffExt {

using namespace NYTree;
using namespace NSkiff;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EComplexTypeKind,
    ((Record) (0) ("record"))
    ((Enum)   (1) ("enum"))
    ((Array)  (2) ("array"))
    ((Map)    (3) ("map"))
    ((Fixed)  (4) ("fixed"))
);

struct TNamedTypeRepresentation
    : public TYsonStruct
{
    std::string Name;
    std::optional<std::string> Namespace;

    REGISTER_YSON_STRUCT(TNamedTypeRepresentation);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("name", &TThis::Name);
        registrar.Parameter("namespace", &TThis::Namespace)
            .Default();
    }
};

DECLARE_REFCOUNTED_TYPE(TNamedTypeRepresentation)
DEFINE_REFCOUNTED_TYPE(TNamedTypeRepresentation)

struct TRecordRepresentation
    : public TNamedTypeRepresentation
{
    std::vector<INodePtr> Fields;

    REGISTER_YSON_STRUCT(TRecordRepresentation);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("fields", &TThis::Fields);
    }
};

DECLARE_REFCOUNTED_TYPE(TRecordRepresentation)
DEFINE_REFCOUNTED_TYPE(TRecordRepresentation)

struct TEnumRepresentation
    : public TNamedTypeRepresentation
{
    std::vector<std::string> Symbols;

    REGISTER_YSON_STRUCT(TEnumRepresentation);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("symbols", &TThis::Symbols);
    }
};

DECLARE_REFCOUNTED_TYPE(TEnumRepresentation)
DEFINE_REFCOUNTED_TYPE(TEnumRepresentation)

struct TArrayRepresentation
    : public TYsonStruct
{
    INodePtr Items;

    REGISTER_YSON_STRUCT(TArrayRepresentation);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("items", &TThis::Items);
    }
};

DECLARE_REFCOUNTED_TYPE(TArrayRepresentation)
DEFINE_REFCOUNTED_TYPE(TArrayRepresentation)

struct TMapRepresentation
    : public TYsonStruct
{
    INodePtr Values;

    REGISTER_YSON_STRUCT(TMapRepresentation);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("values", &TThis::Values);
    }
};

DECLARE_REFCOUNTED_TYPE(TMapRepresentation)
DEFINE_REFCOUNTED_TYPE(TMapRepresentation)

struct TFixedRepresentation
    : public TNamedTypeRepresentation
{
    i64 Size;

    REGISTER_YSON_STRUCT(TFixedRepresentation);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("size", &TThis::Size);
    }
};

DECLARE_REFCOUNTED_TYPE(TFixedRepresentation)
DEFINE_REFCOUNTED_TYPE(TFixedRepresentation)

struct TRecordFieldRepresentation
    : public TYsonStruct
{
    std::string Name;
    INodePtr Type;

    REGISTER_YSON_STRUCT(TRecordFieldRepresentation);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("name", &TThis::Name);
        registrar.Parameter("type", &TThis::Type);
    }
};

DECLARE_REFCOUNTED_TYPE(TRecordFieldRepresentation)
DEFINE_REFCOUNTED_TYPE(TRecordFieldRepresentation)

////////////////////////////////////////////////////////////////////////////////

const THashMap<std::string, EWireType> PrimitiveTypeNameToWireType = {
    {"null", EWireType::Nothing},
    {"boolean", EWireType::Boolean},
    {"int", EWireType::VarInt32},
    {"long", EWireType::VarInt64},
    {"float", EWireType::Float},
    {"double", EWireType::Double},
    {"bytes", EWireType::StringVar},
    {"string", EWireType::Utf8Var},
};

void ValidateNameByte(const TStringBuf value, const TStringBuf role, const i64 offset, const bool isFirst)
{
    char byte = value[offset];
    if (byte != '_' && !(isFirst ? IsAsciiAlpha(byte) : IsAsciiAlnum(byte))) {
        THROW_ERROR_EXCEPTION("Invalid %v %Qv at byte offset %v: expected %v, got %Qv",
            role,
            value,
            offset,
            isFirst ? "[A-Za-z_]" : "[A-Za-z0-9_]",
            byte);
    }
}

void ValidateSimpleName(const TStringBuf name, const TStringBuf role)
{
    if (name.empty()) {
        THROW_ERROR_EXCEPTION("Invalid %v %Qv: expected a nonempty name",
            role,
            name);
    }
    for (i64 offset = 0; offset < std::ssize(name); ++offset) {
        ValidateNameByte(name, role, offset, /*isFirst*/ offset == 0);
    }
}

TFullName ParseFullName(const TStringBuf name, const TStringBuf role)
{
    if (name.empty()) {
        THROW_ERROR_EXCEPTION("Invalid %v %Qv: expected a nonempty name",
            role,
            name);
    }

    i64 componentStart;
    i64 componentEnd = -1;
    do {
        componentStart = componentEnd + 1;
        componentEnd = componentStart;
        while (componentEnd < std::ssize(name) && name[componentEnd] != '.') {
            ValidateNameByte(name, role, componentEnd, /*isFirst*/ componentEnd == componentStart);
            ++componentEnd;
        }
        if (componentStart == componentEnd) {
            THROW_ERROR_EXCEPTION("Invalid %v %Qv: empty name component at byte offset %v",
                role,
                name,
                componentStart);
        }
    } while (componentEnd < std::ssize(name));

    return {
        .Namespace = componentStart == 0 ? std::string() : std::string(name.Head(componentStart - 1)),
        .SimpleName = std::string(name.Tail(componentStart)),
    };
}

TFullName ResolveReferencedTypeName(const TStringBuf name, const TStringBuf enclosingNamespace)
{
    auto fullName = ParseFullName(name, "type reference");
    if (fullName.Namespace.empty()) {
        fullName.Namespace = enclosingNamespace;
    }
    return fullName;
}

TFullName ResolveDeclaredTypeName(
    const TNamedTypeRepresentation& namedTypeRepresentation,
    const TStringBuf enclosingNamespace)
{
    auto fullName = ParseFullName(namedTypeRepresentation.Name, "type name");
    if (PrimitiveTypeNameToWireType.contains(fullName.SimpleName)) {
        THROW_ERROR_EXCEPTION("Cannot declare type %Qv: %Qv is a reserved primitive type name",
            namedTypeRepresentation.Name,
            fullName.SimpleName);
    }
    if (fullName.Namespace.empty()) {
        if (namedTypeRepresentation.Namespace) {
            if (!namedTypeRepresentation.Namespace->empty()) {
                // The result is discarded because we only need to validate the namespace.
                ParseFullName(*namedTypeRepresentation.Namespace, "namespace");
            }
            fullName.Namespace = *namedTypeRepresentation.Namespace;
        } else {
            fullName.Namespace = enclosingNamespace;
        }
    }
    return fullName;
}

template <class TTo>
TTo ConvertToWithNodePath(const INodePtr& node)
{
    auto result = New<typename TTo::TUnderlying>();
    result->Load(
        node,
        /*postprocess*/ true,
        /*setDefaults*/ false,
        [&] {
            return node->GetPath();
        });
    return result;
}

std::string FormatSchemaLocation(const INodePtr& node)
{
    auto path = node->GetPath();
    return path.empty() ? "the schema root" : path;
}

YT_DEFINE_STRONG_TYPEDEF(TTypeKind, std::string);

using TTypeIdentityForUnionValidation = std::variant<TTypeKind, TFullName>;

const TTypeIdentityForUnionValidation UnionTypeIdentity = TTypeKind{"union"};

struct TParsedAvroSchema
{
    TSkiffSchemaPtr SkiffSchema;
    TTypeIdentityForUnionValidation TypeIdentityForUnionValidation;
};

class TAvroSchemaParser
{
public:
    TParsedAvroSchema ParseSchema(const INodePtr& schemaNode, TStringBuf enclosingNamespace);

private:
    THashMap<TFullName, TSkiffSchemaPtr> NamedTypes_;
    THashSet<TFullName> ParseInProgressNames_;

    TFullName DeclareType(
        const TNamedTypeRepresentation& namedTypeRepresentation,
        TStringBuf enclosingNamespace,
        EComplexTypeKind kind,
        const IMapNodePtr& schemaMapNode);
    TParsedAvroSchema ParseSchemaFromMapNode(
        const IMapNodePtr& schemaMapNode,
        TStringBuf enclosingNamespace);
};

TFullName TAvroSchemaParser::DeclareType(
    const TNamedTypeRepresentation& namedTypeRepresentation,
    const TStringBuf enclosingNamespace,
    const EComplexTypeKind kind,
    const IMapNodePtr& schemaMapNode)
{
    try {
        auto fullName = ResolveDeclaredTypeName(namedTypeRepresentation, enclosingNamespace);
        if (NamedTypes_.contains(fullName) || !ParseInProgressNames_.insert(fullName).second) {
            THROW_ERROR_EXCEPTION("Avro type %Qv is already defined",
                fullName);
        }
        return fullName;
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Error declaring type %Qv of kind %Qlv at %v",
            namedTypeRepresentation.Name,
            kind,
            FormatSchemaLocation(schemaMapNode))
            .With(TError(ex));
    }
}

TParsedAvroSchema TAvroSchemaParser::ParseSchemaFromMapNode(
    const IMapNodePtr& schemaMapNode,
    const TStringBuf enclosingNamespace)
{
    auto typeNode = schemaMapNode->GetChildOrThrow("type");
    const auto& type = typeNode->AsString()->GetValue();
    if (auto it = PrimitiveTypeNameToWireType.find(type); it != PrimitiveTypeNameToWireType.end()) {
        return {CreateSimpleTypeSchema(it->second), TTypeKind{it->first}};
    }

    auto kind = TryParseEnum<EComplexTypeKind>(type);
    if (!kind) {
        THROW_ERROR_EXCEPTION("Invalid type %Qv at %v: expected a primitive or complex type "
            "keyword; use the string %Qv for a named type reference",
            type,
            typeNode->GetPath(),
            type);
    }

    auto parseNestedSchema = [&] (const INodePtr& node, const TStringBuf role) {
        try {
            return ParseSchema(node, enclosingNamespace).SkiffSchema;
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Error parsing %v at %v",
                role,
                node->GetPath())
                .With(TError(ex));
        }
    };

    TFullName fullName;
    TSkiffSchemaPtr schema;
    switch (*kind) {
        case EComplexTypeKind::Record: {
            auto recordRepresentation = ConvertToWithNodePath<TRecordRepresentationPtr>(
                schemaMapNode);
            fullName = DeclareType(
                *recordRepresentation,
                enclosingNamespace,
                *kind,
                schemaMapNode);

            THashSet<TStringBuf> fieldNames;
            TSkiffSchemaList children;
            for (const auto& fieldNode : recordRepresentation->Fields) {
                try {
                    auto fieldRepresentation =
                        ConvertToWithNodePath<TRecordFieldRepresentationPtr>(fieldNode);
                    auto fieldName = std::move(fieldRepresentation->Name);
                    ValidateSimpleName(fieldName, "field name");
                    if (fieldNames.contains(fieldName)) {
                        THROW_ERROR_EXCEPTION("Record field names must be unique: "
                            "duplicate field %Qv",
                            fieldName);
                    }

                    auto fieldType = ParseSchema(
                        fieldRepresentation->Type,
                        fullName.Namespace).SkiffSchema;
                    // Clone the shared type schema so each field can have its own name.
                    auto child = fieldType->Clone();
                    child->SetName(std::move(fieldName));
                    fieldNames.insert(child->GetName());
                    children.push_back(std::move(child));
                } catch (const std::exception& ex) {
                    THROW_ERROR_EXCEPTION("Error parsing record field at %v",
                        fieldNode->GetPath())
                        .With(TError(ex));
                }
            }
            schema = CreateTupleSchema(std::move(children));
            break;
        }

        case EComplexTypeKind::Enum: {
            auto enumRepresentation = ConvertToWithNodePath<TEnumRepresentationPtr>(schemaMapNode);
            fullName = DeclareType(
                *enumRepresentation,
                enclosingNamespace,
                *kind,
                schemaMapNode);

            THashSet<TStringBuf> symbols;
            TSkiffSchemaList children;
            for (int index = 0; index < std::ssize(enumRepresentation->Symbols); ++index) {
                const auto& symbol = enumRepresentation->Symbols[index];
                try {
                    ValidateSimpleName(symbol, "enum symbol");
                    if (!symbols.insert(symbol).second) {
                        THROW_ERROR_EXCEPTION("Enum symbols must be unique: duplicate symbol %Qv",
                            symbol);
                    }
                } catch (const std::exception& ex) {
                    THROW_ERROR_EXCEPTION("Error validating enum symbols at %v/symbols/%v",
                        schemaMapNode->GetPath(),
                        index)
                        .With(TError(ex));
                }
                children.push_back(CreateSimpleTypeSchema(EWireType::Nothing));
            }
            schema = CreateVariantVarSchema(std::move(children));
            break;
        }

        case EComplexTypeKind::Array: {
            auto arrayRepresentation = ConvertToWithNodePath<TArrayRepresentationPtr>(
                schemaMapNode);
            auto itemSchema = parseNestedSchema(arrayRepresentation->Items, "array item schema");
            return {CreateRepeatedBlockVarSchema(std::move(itemSchema)), TTypeKind{"array"}};
        }

        case EComplexTypeKind::Map: {
            auto mapRepresentation = ConvertToWithNodePath<TMapRepresentationPtr>(schemaMapNode);
            return {
                CreateRepeatedBlockVarSchema(CreateTupleSchema({
                    CreateSimpleTypeSchema(EWireType::Utf8Var),
                    parseNestedSchema(mapRepresentation->Values, "map value schema"),
                })),
                TTypeKind{"map"},
            };
        }

        case EComplexTypeKind::Fixed: {
            auto fixedRepresentation = ConvertToWithNodePath<TFixedRepresentationPtr>(
                schemaMapNode);
            fullName = DeclareType(
                *fixedRepresentation,
                enclosingNamespace,
                *kind,
                schemaMapNode);
            try {
                schema = CreateStringFixedSchema(fixedRepresentation->Size);
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Error parsing fixed at %v",
                    schemaMapNode->GetPath())
                    .With(TError(ex));
            }
            break;
        }
    }

    // Only named complex types reach this point: Record, Enum and Fixed.
    ParseInProgressNames_.erase(fullName);
    NamedTypes_.emplace(fullName, schema);
    return {std::move(schema), std::move(fullName)};
}

TParsedAvroSchema TAvroSchemaParser::ParseSchema(
    const INodePtr& schemaNode,
    const TStringBuf enclosingNamespace)
{
    auto schemaNodeType = schemaNode->GetType();
    switch (schemaNodeType) {
        case ENodeType::String: {
            const auto& name = schemaNode->AsString()->GetValue();
            if (auto it = PrimitiveTypeNameToWireType.find(name);
                it != PrimitiveTypeNameToWireType.end())
            {
                return {CreateSimpleTypeSchema(it->second), TTypeKind{it->first}};
            }

            try {
                auto fullName = ResolveReferencedTypeName(name, enclosingNamespace);
                if (auto it = NamedTypes_.find(fullName); it != NamedTypes_.end()) {
                    return {it->second, std::move(fullName)};
                }

                if (ParseInProgressNames_.contains(fullName)) {
                    THROW_ERROR_EXCEPTION("Cannot convert recursive Avro type %Qv to Skiff",
                        fullName);
                }

                THROW_ERROR_EXCEPTION("Unknown Avro type %Qv",
                    fullName);
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Error resolving type reference at %v",
                    FormatSchemaLocation(schemaNode))
                    .With(TError(ex));
            }
        }

        case ENodeType::Map:
            return ParseSchemaFromMapNode(schemaNode->AsMap(), enclosingNamespace);

        case ENodeType::List: {
            THashSet<TTypeIdentityForUnionValidation> typeIdentities;
            TSkiffSchemaList children;
            for (const auto& elementNode : schemaNode->AsList()->GetChildren()) {
                try {
                    auto [elementSchema, elementTypeIdentity] = ParseSchema(
                        elementNode,
                        enclosingNamespace);
                    if (elementTypeIdentity == UnionTypeIdentity) {
                        THROW_ERROR_EXCEPTION("Unions may not immediately contain other unions");
                    }
                    auto [it, inserted] = typeIdentities.insert(std::move(elementTypeIdentity));
                    if (!inserted) {
                        THROW_ERROR_EXCEPTION("Union element types must be unique: "
                            "duplicate type %Qv",
                            *it);
                    }
                    children.push_back(std::move(elementSchema));
                } catch (const std::exception& ex) {
                    THROW_ERROR_EXCEPTION("Error parsing union element at %v",
                        elementNode->GetPath())
                        .With(TError(ex));
                }
            }
            return {CreateVariantVarSchema(std::move(children)), UnionTypeIdentity};
        }

        default: {
            auto path = schemaNode->GetPath();
            THROW_ERROR_EXCEPTION("%v has invalid type: expected %Qlv, %Qlv or %Qlv, actual %Qlv",
                path.empty() ? "Root node" : Format("Node %v", path),
                ENodeType::String,
                ENodeType::Map,
                ENodeType::List,
                schemaNodeType);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TSkiffSchemaPtr ParseAvroSchema(const INodePtr& schemaNode)
{
    return TAvroSchemaParser().ParseSchema(schemaNode, /*enclosingNamespace*/ "").SkiffSchema;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSkiffExt
