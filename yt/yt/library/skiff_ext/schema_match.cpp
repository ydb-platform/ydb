#include "schema_match.h"

#include "parse_avro_schema.h"
#include "serialize.h"

#include <yt/yt/core/ytree/node.h>
#include <yt/yt/core/ytree/serialize.h>
#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NSkiffExt {

using namespace NYson;
using namespace NYTree;
using namespace NSkiff;

////////////////////////////////////////////////////////////////////////////////

const std::string KeySwitchColumnName = "$key_switch";
const std::string OtherColumnsName = "$other_columns";
const std::string SparseColumnsName = "$sparse_columns";
const std::string RemainingRowBytesColumnName = "$remaining_row_bytes";

////////////////////////////////////////////////////////////////////////////////

static void ThrowInvalidSkiffTypeError(const std::string& columnName, std::shared_ptr<TSkiffSchema> expectedType, std::shared_ptr<TSkiffSchema> actualType)
{
    THROW_ERROR_EXCEPTION("Column %Qv has unexpected Skiff type: expected %Qv, found type %Qv",
        columnName,
        GetShortDebugString(expectedType),
        GetShortDebugString(actualType));
}

static ERowRangeIndexMode GetRowRangeIndexMode(const std::shared_ptr<TSkiffSchema>& skiffSchema, TStringBuf columnName)
{
    auto throwRowRangeIndexError = [&] {
        THROW_ERROR_EXCEPTION("Column %Qv has unsupported Skiff type %Qv",
            columnName,
            GetShortDebugString(skiffSchema));
    };

    if (skiffSchema->GetWireType() != EWireType::Variant8) {
        throwRowRangeIndexError();
    }

    std::vector<EWireType> children;
    for (const auto& child : skiffSchema->GetChildren()) {
        children.emplace_back(child->GetWireType());
    }

    if (children == std::vector{EWireType::Nothing, EWireType::Int64}) {
        return ERowRangeIndexMode::Incremental;
    } else if (children == std::vector{EWireType::Nothing, EWireType::Int64, EWireType::Nothing}) {
        return ERowRangeIndexMode::IncrementalWithError;
    }
    throwRowRangeIndexError();
    Y_UNREACHABLE();
}

static bool IsSkiffSpecialColumn(
    TStringBuf columnName,
    const std::string& rangeIndexColumnName,
    const std::string& rowIndexColumnName)
{
    static const THashSet<std::string, THash<TStringBuf>, TEqualTo<>> specialColumns{
        KeySwitchColumnName,
        OtherColumnsName,
        RemainingRowBytesColumnName,
        SparseColumnsName,
    };
    return specialColumns.contains(columnName) || columnName == rangeIndexColumnName || columnName == rowIndexColumnName;
}

TStripOptionalResult StripOptional(TSkiffSchemaPtr skiffSchema)
{
    auto wireType = skiffSchema->GetWireType();
    if (wireType == EWireType::Variant8 || wireType == EWireType::VariantVar) {
        const auto& children = skiffSchema->GetChildren();
        if (children.size() == 2 && children[0]->GetWireType() == EWireType::Nothing) {
            return {
                .StrippedSchema = children[1],
                .OptionalKind = wireType == EWireType::Variant8 ? EOptionalKind::Variant8 : EOptionalKind::VariantVar,
            };
        }
    }
    return {.StrippedSchema = skiffSchema, .OptionalKind = EOptionalKind::None};
}

bool MatchesOptionalSingular(TSkiffSchemaPtr skiffSchema)
{
    auto [strippedSchema, optionalKind] = StripOptional(skiffSchema);
    return optionalKind != EOptionalKind::None && strippedSchema->GetWireType() == EWireType::Nothing;
}

void ValidateDoesNotMatchOptionalSingular(TSkiffSchemaPtr skiffSchema)
{
    if (MatchesOptionalSingular(skiffSchema)) {
        THROW_ERROR_EXCEPTION("Skiff type %Qv cannot represent a v1 logical type",
            GetShortDebugString(skiffSchema));
    }
}

static TSkiffTableDescription CreateTableDescription(
    const std::shared_ptr<TSkiffSchema>& skiffSchema,
    const std::string& rangeIndexColumnName,
    const std::string& rowIndexColumnName)
{
    TSkiffTableDescription result;
    THashSet<std::string> topLevelNames;
    std::shared_ptr<TSkiffSchema> otherColumnsField;
    std::shared_ptr<TSkiffSchema> sparseColumnsField;

    if (skiffSchema->GetWireType() != EWireType::Tuple) {
        THROW_ERROR_EXCEPTION("Invalid wire type for table row: expected %Qlv, found %Qlv",
            EWireType::Tuple,
            skiffSchema->GetWireType());
    }

    auto children = skiffSchema->GetChildren();

    if (!children.empty() && children.back()->GetName() == OtherColumnsName) {
        otherColumnsField = children.back();
        result.HasOtherColumns = true;
        children.pop_back();

        if (otherColumnsField->GetWireType() != EWireType::Yson32) {
            THROW_ERROR_EXCEPTION("Invalid wire type for column %Qv: expected %Qlv, found %Qlv",
                OtherColumnsName,
                EWireType::Yson32,
                otherColumnsField->GetWireType());
        }
    }

    if (!children.empty() && children.back()->GetName() == SparseColumnsName) {
        sparseColumnsField = children.back();
        children.pop_back();
        if (sparseColumnsField->GetWireType() != EWireType::RepeatedVariant16) {
            THROW_ERROR_EXCEPTION("Invalid wire type for column %Qv: expected %Qlv, found %Qlv",
                SparseColumnsName,
                EWireType::RepeatedVariant16,
                sparseColumnsField->GetWireType());
        }
    }

    // Dense fields.
    for (size_t i = 0; i != children.size(); ++i) {
        const auto& child = children[i];
        const auto& childName = child->GetName();
        if (childName.empty()) {
            THROW_ERROR_EXCEPTION("Element #%v of row Skiff schema must have a name",
                i);
        } else if (childName == OtherColumnsName || childName == SparseColumnsName) {
            THROW_ERROR_EXCEPTION("Invalid placement of special column %Qv",
                childName);
        }
        auto res = topLevelNames.emplace(childName);
        if (!res.second) {
            THROW_ERROR_EXCEPTION("Name %Qv is found multiple times",
                childName);
        }
        if (childName == KeySwitchColumnName) {
            if (child->GetWireType() != EWireType::Boolean) {
                ThrowInvalidSkiffTypeError(
                    childName,
                    CreateSimpleTypeSchema(EWireType::Boolean),
                    child);
            }
            result.KeySwitchFieldIndex = i;
        } else if (childName == rowIndexColumnName) {
            result.RowIndexFieldIndex = i;
            result.RowIndexMode = GetRowRangeIndexMode(child, childName);
        } else if (childName == rangeIndexColumnName) {
            result.RangeIndexFieldIndex = i;
            result.RangeIndexMode = GetRowRangeIndexMode(child, childName);
        } else if (childName == RemainingRowBytesColumnName) {
            result.RemainingRowBytesFieldIndex = i;
        }
        result.DenseFieldDescriptionList.emplace_back(childName, child);
    }

    // Sparse fields.
    if (sparseColumnsField) {
        for (const auto& child : sparseColumnsField->GetChildren()) {
            const auto& name = child->GetName();
            if (name.empty()) {
                THROW_ERROR_EXCEPTION("Children of %Qv must have nonempty name",
                    SparseColumnsName);
            }
            if (IsSkiffSpecialColumn(name, rangeIndexColumnName, rowIndexColumnName)) {
                THROW_ERROR_EXCEPTION("Skiff special column %Qv cannot be a child of %Qv",
                    name,
                    SparseColumnsName);
            }
            auto res = topLevelNames.emplace(name);
            if (!res.second) {
                THROW_ERROR_EXCEPTION("Name %Qv is found multiple times",
                    name);
            }
            result.SparseFieldDescriptionList.emplace_back(name, child);
        }
    }

    return result;
}

std::vector<TSkiffTableDescription> CreateTableDescriptionList(
    const std::vector<std::shared_ptr<TSkiffSchema>>& skiffSchemas,
    const std::string& rangeIndexColumnName,
    const std::string& rowIndexColumnName)
{
    std::vector<TSkiffTableDescription> result;
    for (ui16 index = 0; index < skiffSchemas.size(); ++index) {
        result.emplace_back(CreateTableDescription(
            skiffSchemas[index],
            rangeIndexColumnName,
            rowIndexColumnName));
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

static constexpr char ReferencePrefix = '$';

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TSkiffSchemaRepresentation)

struct TSkiffSchemaRepresentation
    : public TYsonStruct
{
    TString Name;
    EWireType WireType;
    std::optional<std::vector<INodePtr>> Children;
    std::optional<i64> Size;

    REGISTER_YSON_STRUCT(TSkiffSchemaRepresentation);

    static void Register(TRegistrar registrar) {
        registrar.Parameter("name", &TThis::Name)
            .Default();
        registrar.Parameter("wire_type", &TThis::WireType);
        registrar.Parameter("children", &TThis::Children)
            .Default();
        registrar.Parameter("size", &TThis::Size)
            .Default();
    }
};

DEFINE_REFCOUNTED_TYPE(TSkiffSchemaRepresentation)

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

TSkiffSchemaPtr ParseSkiffSchema(
    const INodePtr& schemaNode,
    const IMapNodePtr& registry,
    THashMap<std::string, TSkiffSchemaPtr>* parsedRegistry,
    THashSet<std::string>* parseInProgressNames);

////////////////////////////////////////////////////////////////////////////////

std::string StripReferencePrefix(const std::string& reference)
{
    if (!reference.starts_with(ReferencePrefix)) {
        THROW_ERROR_EXCEPTION("Invalid reference %Qv, reference must start with %Qv",
            reference,
            ReferencePrefix);
    }

    return reference.substr(1);
}

TSkiffSchemaPtr TryGetSkiffSchema(
    const std::string& name,
    const IMapNodePtr& registry,
    THashMap<std::string, TSkiffSchemaPtr>* parsedRegistry,
    THashSet<std::string>* parseInProgressNames)
{
    if (auto it = parsedRegistry->find(name); it != parsedRegistry->end()) {
        return it->second;
    }

    auto schemaNode = registry ? registry->FindChild(name) : nullptr;
    if (!schemaNode) {
        return nullptr;
    }
    if (!parseInProgressNames->insert(name).second) {
        THROW_ERROR_EXCEPTION("Type %Qv is recursive, recursive types are forbidden",
            name);
    }

    auto schema = ParseSkiffSchema(schemaNode, registry, parsedRegistry, parseInProgressNames);
    parseInProgressNames->erase(name);
    parsedRegistry->emplace(name, schema);
    return schema;
}

////////////////////////////////////////////////////////////////////////////////

TSkiffSchemaPtr ParseSkiffSchema(
    const INodePtr& schemaNode,
    const IMapNodePtr& registry,
    THashMap<std::string, TSkiffSchemaPtr>* parsedRegistry,
    THashSet<std::string>* parseInProgressNames)
{
    auto schemaNodeType = schemaNode->GetType();
    if (schemaNodeType == ENodeType::String) {
        auto name = StripReferencePrefix(schemaNode->AsString()->GetValue());
        if (!registry) {
            THROW_ERROR_EXCEPTION("Cannot resolve type reference %Qv, "
                "because \"skiff_schema_registry\" is not provided",
                name);
        }

        if (auto schema = TryGetSkiffSchema(name, registry, parsedRegistry, parseInProgressNames)) {
            return schema;
        }

        THROW_ERROR_EXCEPTION("Cannot resolve type reference %Qv",
            name);
    } else if (schemaNodeType == ENodeType::Map) {
        auto schemaMapNode = schemaNode->AsMap();
        auto schemaRepresentation = ConvertTo<TSkiffSchemaRepresentationPtr>(schemaMapNode);
        switch (GetSchemaKind(schemaRepresentation->WireType)) {
            case ESchemaKind::Simple:
                return CreateSimpleTypeSchema(schemaRepresentation->WireType)->SetName(schemaRepresentation->Name);
            case ESchemaKind::StringFixed:
                if (!schemaRepresentation->Size) {
                    THROW_ERROR_EXCEPTION(
                        "Wire type %Qlv must have a \"size\" key",
                        schemaRepresentation->WireType);
                }

                return CreateStringFixedSchema(*schemaRepresentation->Size)->SetName(schemaRepresentation->Name);
            case ESchemaKind::Complex: {
                if (!schemaRepresentation->Children) {
                    THROW_ERROR_EXCEPTION(
                        "Complex wire type %Qlv must have a \"children\" key",
                        schemaRepresentation->WireType);
                }

                std::vector<std::shared_ptr<TSkiffSchema>> childSchemaList;
                for (const auto& childNode : *schemaRepresentation->Children) {
                    auto childSchema = ParseSkiffSchema(
                        childNode,
                        registry,
                        parsedRegistry,
                        parseInProgressNames);
                    childSchemaList.push_back(childSchema);
                }

                switch (schemaRepresentation->WireType) {
                    case EWireType::Variant8:
                        return CreateVariant8Schema(childSchemaList)->SetName(schemaRepresentation->Name);
                    case EWireType::Variant16:
                        return CreateVariant16Schema(childSchemaList)->SetName(schemaRepresentation->Name);
                    case EWireType::VariantVar:
                        return CreateVariantVarSchema(childSchemaList)->SetName(schemaRepresentation->Name);
                    case EWireType::RepeatedVariant8:
                        return CreateRepeatedVariant8Schema(childSchemaList)->SetName(schemaRepresentation->Name);
                    case EWireType::RepeatedVariant16:
                        return CreateRepeatedVariant16Schema(childSchemaList)->SetName(schemaRepresentation->Name);
                    case EWireType::RepeatedBlockVar:
                        if (childSchemaList.size() != 1) {
                            THROW_ERROR_EXCEPTION("Wire type %Qlv must have exactly one child",
                                schemaRepresentation->WireType);
                        }
                        return CreateRepeatedBlockVarSchema(childSchemaList.front())
                            ->SetName(schemaRepresentation->Name);
                    case EWireType::Tuple:
                        return CreateTupleSchema(childSchemaList)->SetName(schemaRepresentation->Name);
                    default:
                        YT_ABORT();
                }
            }
        }
    } else {
        THROW_ERROR_EXCEPTION(
            "Invalid type for Skiff schema description; expected %Qlv or %Qlv, found %Qlv",
            ENodeType::Map,
            ENodeType::String,
            schemaNodeType);
    }
}

////////////////////////////////////////////////////////////////////////////////

TSkiffSchemaPtr ParseSchema(
    const INodePtr& schemaNode,
    const IMapNodePtr& skiffRegistry,
    const IMapNodePtr& avroRegistry,
    THashMap<std::string, TSkiffSchemaPtr>* parsedSkiffRegistry,
    THashMap<std::string, TSkiffSchemaPtr>* parsedAvroRegistry)
{
    THashSet<std::string> parseInProgressNames;
    auto schemaNodeType = schemaNode->GetType();
    if (schemaNodeType == ENodeType::String) {
        auto name = StripReferencePrefix(schemaNode->AsString()->GetValue());
        if (!skiffRegistry && !avroRegistry) {
            THROW_ERROR_EXCEPTION("Cannot resolve type reference %Qv, because neither "
                "\"skiff_schema_registry\" nor \"avro_schema_registry\" was provided",
                name);
        }

        if (auto schema = TryGetSkiffSchema(
            name,
            skiffRegistry,
            parsedSkiffRegistry,
            &parseInProgressNames))
        {
            return schema;
        }

        if (auto it = parsedAvroRegistry->find(name); it != parsedAvroRegistry->end()) {
            return it->second;
        }

        if (avroRegistry) {
            auto avroSchemaFromRegistry = avroRegistry->FindChild(name);
            if (avroSchemaFromRegistry) {
                TSkiffSchemaPtr result;
                try {
                    result = ParseAvroSchema(avroSchemaFromRegistry);
                } catch (const std::exception& ex) {
                    THROW_ERROR_EXCEPTION("Error parsing Avro schema %Qv",
                        name)
                        .With(TError(ex));
                }
                parsedAvroRegistry->emplace(name, result);
                return result;
            }
        }

        THROW_ERROR_EXCEPTION("Cannot resolve type reference %Qv",
            name);
    } else if (schemaNodeType == ENodeType::Map) {
        auto result = ParseSkiffSchema(
            schemaNode,
            skiffRegistry,
            parsedSkiffRegistry,
            &parseInProgressNames);
        return result;
    } else {
        THROW_ERROR_EXCEPTION("Invalid schema entry at %v: expected %Qlv or %Qlv, got %Qlv",
            schemaNode->GetPath(),
            ENodeType::Map,
            ENodeType::String,
            schemaNodeType);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::vector<std::shared_ptr<TSkiffSchema>> ParseSkiffSchemas(
    const IMapNodePtr& skiffSchemaRegistry,
    const IMapNodePtr& avroSchemaRegistry,
    const IListNodePtr& tableSkiffSchemas)
{
    if (skiffSchemaRegistry && avroSchemaRegistry) {
        for (const auto& name : avroSchemaRegistry->GetKeys()) {
            if (skiffSchemaRegistry->FindChild(name)) {
                THROW_ERROR_EXCEPTION("Schema %Qv is defined in both schema registries",
                    name);
            }
        }
    }

    THashMap<std::string, TSkiffSchemaPtr> parsedSkiffRegistry;
    THashMap<std::string, TSkiffSchemaPtr> parsedAvroRegistry;
    std::vector<std::shared_ptr<TSkiffSchema>> result;
    for (const auto& schemaNode : tableSkiffSchemas->GetChildren()) {
        auto skiffSchema = ParseSchema(
            schemaNode,
            skiffSchemaRegistry,
            avroSchemaRegistry,
            &parsedSkiffRegistry,
            &parsedAvroRegistry);
        result.push_back(skiffSchema);
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

TFieldDescription::TFieldDescription(std::string name, std::shared_ptr<TSkiffSchema> schema)
    : Name_(std::move(name))
    , Schema_(std::move(schema))
{ }

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSkiffExt
