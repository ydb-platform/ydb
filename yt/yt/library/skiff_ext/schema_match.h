#pragma once

#include "public.h"

#include <yt/yt/core/yson/public.h>

#include <yt/yt/core/ytree/public.h>

#include <library/cpp/yt/misc/property.h>

#include <library/cpp/skiff/skiff_schema.h>

namespace NYT::NSkiffExt {

////////////////////////////////////////////////////////////////////////////////

extern const std::string SparseColumnsName;
extern const std::string OtherColumnsName;
extern const std::string KeySwitchColumnName;
extern const std::string RemainingRowBytesColumnName;

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(ERowRangeIndexMode,
    (Incremental)
    (IncrementalWithError)
);

DEFINE_ENUM(EOptionalKind,
    (None)
    (Variant8)
    (VariantVar)
);

class TFieldDescription
{
public:
    DEFINE_BYREF_RO_PROPERTY(std::string, Name);
    DEFINE_BYREF_RO_PROPERTY(std::shared_ptr<NSkiff::TSkiffSchema>, Schema);

public:
    TFieldDescription(std::string name, std::shared_ptr<NSkiff::TSkiffSchema> schema);
};

////////////////////////////////////////////////////////////////////////////////

struct TSkiffTableDescription
{
    // Dense fields of the row.
    std::vector<TFieldDescription> DenseFieldDescriptionList;

    // Sparse fields of the row.
    std::vector<TFieldDescription> SparseFieldDescriptionList;

    // Indexes of $key_switch/$row_index/$range_index field inside dense part of the row.
    std::optional<size_t> KeySwitchFieldIndex;

    std::optional<size_t> RowIndexFieldIndex;
    std::optional<size_t> RangeIndexFieldIndex;
    std::optional<size_t> RemainingRowBytesFieldIndex;

    // $row_index/$range_index field can be written in several modes.
    ERowRangeIndexMode RowIndexMode = ERowRangeIndexMode::Incremental;
    ERowRangeIndexMode RangeIndexMode = ERowRangeIndexMode::Incremental;

    // Whether or not row contains $other_columns field.
    bool HasOtherColumns = false;
};

////////////////////////////////////////////////////////////////////////////////

struct TSkiffTableColumnIds
{
    std::vector<ui16> DenseFieldColumnIds;
    std::vector<ui16> SparseFieldColumnIds;
};

////////////////////////////////////////////////////////////////////////////////

std::vector<TSkiffTableDescription> CreateTableDescriptionList(
    const std::vector<std::shared_ptr<NSkiff::TSkiffSchema>>& skiffSchema,
    const std::string& rangeIndexColumnName,
    const std::string& rowIndexColumnName);

std::vector<std::shared_ptr<NSkiff::TSkiffSchema>> ParseSkiffSchemas(
    const NYTree::IMapNodePtr& skiffSchemaRegistry,
    const NYTree::IMapNodePtr& avroSchemaRegistry,
    const NYTree::IListNodePtr& tableSkiffSchemas);

////////////////////////////////////////////////////////////////////////////////

struct TStripOptionalResult
{
    NSkiff::TSkiffSchemaPtr StrippedSchema;
    EOptionalKind OptionalKind;
};

TStripOptionalResult StripOptional(NSkiff::TSkiffSchemaPtr skiffSchema);

bool MatchesOptionalSingular(NSkiff::TSkiffSchemaPtr skiffSchema);
void ValidateDoesNotMatchOptionalSingular(NSkiff::TSkiffSchemaPtr skiffSchema);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSkiffExt
