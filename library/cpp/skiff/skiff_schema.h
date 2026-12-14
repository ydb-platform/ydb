#pragma once

#include "public.h"

#include <util/generic/string.h>
#include <util/string/cast.h>

#include <vector>

namespace NSkiff {

////////////////////////////////////////////////////////////////////////////////

template <EWireType WireType>
class TComplexSchema;

using TTupleSchema = TComplexSchema<EWireType::Tuple>;
using TVariant8Schema = TComplexSchema<EWireType::Variant8>;
using TVariant16Schema = TComplexSchema<EWireType::Variant16>;
using TVariantVarSchema = TComplexSchema<EWireType::VariantVar>;
using TRepeatedVariant8Schema = TComplexSchema<EWireType::RepeatedVariant8>;
using TRepeatedVariant16Schema = TComplexSchema<EWireType::RepeatedVariant16>;
using TRepeatedBlockVarSchema = TComplexSchema<EWireType::RepeatedBlockVar>;

using TTupleSchemaPtr = std::shared_ptr<TTupleSchema>;
using TVariant8SchemaPtr = std::shared_ptr<TVariant8Schema>;
using TVariant16SchemaPtr = std::shared_ptr<TVariant16Schema>;
using TVariantVarSchemaPtr = std::shared_ptr<TVariantVarSchema>;
using TRepeatedVariant8SchemaPtr = std::shared_ptr<TRepeatedVariant8Schema>;
using TRepeatedVariant16SchemaPtr = std::shared_ptr<TRepeatedVariant16Schema>;
using TRepeatedBlockVarSchemaPtr = std::shared_ptr<TRepeatedBlockVarSchema>;

////////////////////////////////////////////////////////////////////////////////

class TSkiffSchema
    : public std::enable_shared_from_this<TSkiffSchema>
{
public:
    virtual ~TSkiffSchema() = default;

    EWireType GetWireType() const;
    std::shared_ptr<TSkiffSchema> SetName(TString name);
    const TString& GetName() const;

    virtual const TSkiffSchemaList& GetChildren() const;
    virtual i64 GetSize() const;

    virtual TSkiffSchemaPtr Clone() const = 0;

protected:
    explicit TSkiffSchema(EWireType type);

private:
    const EWireType Type_;
    TString Name_;
};

bool operator==(const TSkiffSchema& lhs, const TSkiffSchema& rhs);
bool operator!=(const TSkiffSchema& lhs, const TSkiffSchema& rhs);

////////////////////////////////////////////////////////////////////////////////

class TSimpleTypeSchema
    : public TSkiffSchema
{
public:
    explicit TSimpleTypeSchema(EWireType type);

    TSkiffSchemaPtr Clone() const override;
};

////////////////////////////////////////////////////////////////////////////////

template <EWireType WireType>
class TComplexSchema
    : public TSkiffSchema
{
public:
    explicit TComplexSchema(TSkiffSchemaList elements);

    const TSkiffSchemaList& GetChildren() const override;

    TSkiffSchemaPtr Clone() const override;

private:
    const TSkiffSchemaList Elements_;
};

////////////////////////////////////////////////////////////////////////////////

class TStringFixedSchema
    : public TSkiffSchema
{
public:
    explicit TStringFixedSchema(i64 size);

    i64 GetSize() const override;

    TSkiffSchemaPtr Clone() const override;

private:
    const i64 Size_;
};

////////////////////////////////////////////////////////////////////////////////

enum class ESchemaKind
{
    Simple,
    StringFixed,
    Complex,
};

////////////////////////////////////////////////////////////////////////////////

ESchemaKind GetSchemaKind(EWireType type);
TString GetShortDebugString(const std::shared_ptr<const TSkiffSchema>& schema, bool includeNames = false);
void PrintShortDebugString(const std::shared_ptr<const TSkiffSchema>& schema, IOutputStream* out, bool includeNames = false);

std::shared_ptr<TSimpleTypeSchema> CreateSimpleTypeSchema(EWireType type);
std::shared_ptr<TStringFixedSchema> CreateStringFixedSchema(i64 size);
std::shared_ptr<TTupleSchema> CreateTupleSchema(TSkiffSchemaList children);
std::shared_ptr<TVariant8Schema> CreateVariant8Schema(TSkiffSchemaList children);
std::shared_ptr<TVariant16Schema> CreateVariant16Schema(TSkiffSchemaList children);
std::shared_ptr<TVariantVarSchema> CreateVariantVarSchema(TSkiffSchemaList children);
std::shared_ptr<TRepeatedVariant8Schema> CreateRepeatedVariant8Schema(TSkiffSchemaList children);
std::shared_ptr<TRepeatedVariant16Schema> CreateRepeatedVariant16Schema(TSkiffSchemaList children);
std::shared_ptr<TRepeatedBlockVarSchema> CreateRepeatedBlockVarSchema(TSkiffSchemaPtr child);

////////////////////////////////////////////////////////////////////////////////

struct TSkiffSchemaPtrHasher
{
    size_t operator()(const std::shared_ptr<TSkiffSchema>& schema) const;
};

struct TSkiffSchemaPtrEqual
{
    size_t operator()(
        const std::shared_ptr<TSkiffSchema>& lhs,
        const std::shared_ptr<TSkiffSchema>& rhs) const;
};

} // namespace NSkiff

////////////////////////////////////////////////////////////////////////////////

template <>
struct THash<NSkiff::TSkiffSchema>
{
    size_t operator()(const NSkiff::TSkiffSchema& schema) const;
};

////////////////////////////////////////////////////////////////////////////////

#define SKIFF_SCHEMA_H
#include "skiff_schema-inl.h"
#undef SKIFF_SCHEMA_H
