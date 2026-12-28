#include "schema.h"

#include "column_sort_schema.h"
#include "comparator.h"
#include "logical_type.h"
#include "private.h"
#include "unversioned_row.h"
#include "versioned_io_options.h"

#include <yt/yt/client/tablet_client/public.h>

#include <yt/yt/core/yson/public.h>
#include <yt/yt/core/yson/pull_parser_deserialize.h>

#include <yt/yt/core/ytree/serialize.h>
#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/core/actions/new_with_offloaded_dtor.h>

#include <yt/yt_proto/yt/client/table_chunk_format/proto/chunk_meta.pb.h>
#include <yt/yt_proto/yt/client/table_chunk_format/proto/wire_protocol.pb.h>

#include <yt/yt_proto/yt/client/tablet_client/proto/lock_mask.pb.h>

#include <optional>
#include <ranges>

namespace NYT::NTableClient {

using namespace NChunkClient;
using namespace NObjectClient;
using namespace NTabletClient;
using namespace NYson;
using namespace NYTree;

using NYT::ToProto;
using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

int GetLockPriority(ELockType lockType)
{
    switch (lockType) {
        case ELockType::None:
            return 0;
        case ELockType::SharedWeak:
            return 1;
        case ELockType::SharedStrong:
            return 2;
        case ELockType::SharedWrite:
            return 3;
        case ELockType::Exclusive:
            return 4;
        default:
            YT_ABORT();
    }
}

i64 GetHashMapMemoryUsage(const THashMap<TStringBuf, int>& map)
{
    // Bucket array plus per-node overhead. Keys are TStringBuf views into
    // column names that are already accounted for by TColumnSchema.
    return
        map.bucket_count() * sizeof(void*) +
        map.size() * (sizeof(void*) + sizeof(std::pair<const TStringBuf, int>));
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

bool IsReadLock(ELockType lock)
{
    return lock == ELockType::SharedWeak || lock == ELockType::SharedStrong;
}

bool IsWriteLock(ELockType lock)
{
    return lock == ELockType::Exclusive || lock == ELockType::SharedWrite;
}

ELockType GetStrongestLock(ELockType lhs, ELockType rhs)
{
    if (lhs == ELockType::None) {
        return rhs;
    }

    if (rhs == ELockType::None) {
        return lhs;
    }

    if (IsReadLock(lhs) && IsWriteLock(rhs) ||
        IsReadLock(rhs) && IsWriteLock(lhs))
    {
        return ELockType::Exclusive;
    }

    return GetLockPriority(lhs) > GetLockPriority(rhs) ? lhs : rhs;
}

////////////////////////////////////////////////////////////////////////////////

bool operator==(const TLockMask& lhs, const TLockMask& rhs)
{
    int lockCount = std::max(lhs.GetSize(), rhs.GetSize());
    for (int index = 0; index < lockCount; ++index) {
        if (lhs.Get(index) != rhs.Get(index)) {
            return false;
        }
    }

    return true;
}

TLockMask MaxMask(TLockMask lhs, TLockMask rhs)
{
    int size = std::max<int>(lhs.GetSize(), rhs.GetSize());
    for (int index = 0; index < size; ++index) {
        lhs.Set(index, GetStrongestLock(lhs.Get(index), rhs.Get(index)));
    }

    return lhs;
}

void ToProto(NTabletClient::NProto::TLockMask* protoLockMask, const TLockMask& lockMask)
{
    auto size = lockMask.GetSize();
    YT_VERIFY(size <= TLockMask::MaxSize);

    protoLockMask->set_size(size);

    const auto& bitmap = lockMask.GetBitmap();
    auto wordCount = DivCeil(size, TLockMask::LocksPerWord);
    YT_VERIFY(std::ssize(bitmap) >= wordCount);

    protoLockMask->clear_bitmap();
    for (int index = 0; index < wordCount; ++index) {
        protoLockMask->add_bitmap(bitmap[index]);
    }
}

void FromProto(TLockMask* lockMask, const NTabletClient::NProto::TLockMask& protoLockMask)
{
    auto size = protoLockMask.size();
    auto wordCount = DivCeil<int>(size, TLockMask::LocksPerWord);

    TLockBitmap bitmap;
    bitmap.reserve(wordCount);
    for (int index = 0; index < wordCount; ++index) {
        bitmap.push_back(protoLockMask.bitmap(index));
    }

    *lockMask = TLockMask(bitmap, size);
}

void FormatValue(TStringBuilderBase* builder, const TLockMask& lockMask, TStringBuf /*spec*/)
{
    builder->AppendFormat(
        "%v",
        MakeFormattableView(std::views::iota(0, lockMask.GetSize()), [&] (TStringBuilderBase* itemBuilder, int index) {
            itemBuilder->AppendFormat("%v", lockMask.Get(index));
        }));
}

////////////////////////////////////////////////////////////////////////////////

TColumnSchema::TColumnSchema()
    : TColumnSchema(
        std::string(),
        NullLogicalType(),
        std::nullopt)
{ }

TColumnSchema::TColumnSchema(
    TStringBuf name,
    EValueType type,
    std::optional<ESortOrder> sortOrder)
    : TColumnSchema(
        name,
        MakeLogicalType(GetLogicalType(type), /*required*/ false),
        sortOrder)
{ }

TColumnSchema::TColumnSchema(
    TStringBuf name,
    ESimpleLogicalValueType type,
    std::optional<ESortOrder> sortOrder)
    : TColumnSchema(
        name,
        MakeLogicalType(type, /*required*/ false),
        sortOrder)
{ }

TColumnSchema::TColumnSchema(
    TStringBuf name,
    TLogicalTypePtr type,
    std::optional<ESortOrder> sortOrder)
    : StableName_(std::string(name))
    , Name_(std::string(name))
    , SortOrder_(sortOrder)
{
    SetLogicalType(std::move(type));
}

TColumnSchema& TColumnSchema::SetStableName(const TColumnStableName& value)
{
    StableName_ = value;
    return *this;
}

TColumnSchema& TColumnSchema::SetName(const std::string& value)
{
    Name_ = value;
    return *this;
}

TColumnSchema& TColumnSchema::SetSortOrder(std::optional<ESortOrder> value)
{
    SortOrder_ = value;
    return *this;
}

TColumnSchema& TColumnSchema::SetLock(const std::optional<std::string>& value)
{
    Lock_ = value;
    return *this;
}

TColumnSchema& TColumnSchema::SetGroup(const std::optional<std::string>& value)
{
    Group_ = value;
    return *this;
}

TColumnSchema& TColumnSchema::SetExpression(const std::optional<std::string>& value)
{
    Expression_ = value;
    return *this;
}

TColumnSchema& TColumnSchema::SetMaterialized(std::optional<bool> value)
{
    Materialized_ = std::move(value);
    return *this;
}

TColumnSchema& TColumnSchema::SetAggregate(const std::optional<std::string>& value)
{
    Aggregate_ = value;
    return *this;
}

TColumnSchema& TColumnSchema::SetRequired(bool value)
{
    if (!IsOfV1Type_) {
        THROW_ERROR_EXCEPTION("Cannot set required flag for non-v1 typed column");
    }
    SetLogicalType(MakeLogicalType(V1Type_, value));
    return *this;
}

TColumnSchema& TColumnSchema::SetMaxInlineHunkSize(std::optional<i64> value)
{
    MaxInlineHunkSize_ = value;
    return *this;
}

TColumnSchema& TColumnSchema::SetLogicalType(TLogicalTypePtr type)
{
    LogicalType_ = std::move(type);
    const auto typeInfo = GetTypeV3Info(LogicalType_);
    WireType_ = typeInfo.WireType;
    IsOfV1Type_ = typeInfo.IsPureV1Type;
    V1Type_ = typeInfo.V1Type;
    Required_ = typeInfo.Required;
    return *this;
}

TColumnSchema& TColumnSchema::SetSimpleLogicalType(ESimpleLogicalValueType type)
{
    SetLogicalType(MakeLogicalType(type, /*required*/ false));
    return *this;
}

EValueType TColumnSchema::GetWireType() const
{
    return WireType_;
}

i64 TColumnSchema::GetMemoryUsage() const
{
    return
        sizeof(TColumnSchema) +
        StableName_.Underlying().size() +
        Name_.size() +
        (LogicalType_ ? LogicalType_->GetMemoryUsage() : 0) +
        (Lock_ ? Lock_->size() : 0) +
        (Expression_ ? Expression_->size() : 0) +
        (Aggregate_ ? Aggregate_->size() : 0) +
        (Group_ ? Group_->size() : 0);
}

i64 TColumnSchema::GetMemoryUsage(i64 threshold) const
{
    YT_ASSERT(threshold > 0);

    auto usage = static_cast<i64>(
        sizeof(TColumnSchema) +
        StableName_.Underlying().size() +
        Name_.size() +
        (Lock_ ? Lock_->size() : 0) +
        (Expression_ ? Expression_->size() : 0) +
        (Aggregate_ ? Aggregate_->size() : 0) +
        (Group_ ? Group_->size() : 0));

    if (usage >= threshold) {
        return usage;
    }

    return usage + LogicalType_->GetMemoryUsage(threshold - usage);
}

bool TColumnSchema::IsOfV1Type() const
{
    return IsOfV1Type_;
}

bool TColumnSchema::IsOfV1Type(ESimpleLogicalValueType type) const
{
    return IsOfV1Type_ && V1Type_ == type;
}

ESimpleLogicalValueType TColumnSchema::CastToV1Type() const
{
    return V1Type_;
}

bool TColumnSchema::IsRenamed() const
{
    return Name() != StableName().Underlying();
}

std::string TColumnSchema::GetDiagnosticNameString() const
{
    if (IsRenamed()) {
        return Format("%Qv (stable name %Qv)", Name(), StableName().Underlying());
    } else {
        return Format("%Qv", Name());
    }
}

////////////////////////////////////////////////////////////////////////////////

TDeletedColumn::TDeletedColumn(TColumnStableName stableName)
    : StableName_(std::move(stableName))
{ }

////////////////////////////////////////////////////////////////////////////////

void FormatValue(TStringBuilderBase* builder, const TColumnSchema& schema, TStringBuf /*spec*/)
{
    builder->AppendChar('{');

    builder->AppendFormat("name=%Qv", schema.Name());

    if (schema.IsRenamed()) {
        builder->AppendFormat("; stable_name=%Qv", schema.StableName());
    }

    if (const auto& logicalType = schema.LogicalType()) {
        builder->AppendFormat("; type=%v", *logicalType);
    }

    if (const auto& sortOrder = schema.SortOrder()) {
        builder->AppendFormat("; sort_order=%v", *sortOrder);
    }

    if (const auto& lock = schema.Lock()) {
        builder->AppendFormat("; lock=%v", *lock);
    }

    if (const auto& expression = schema.Expression()) {
        builder->AppendFormat("; expression=%Qv", *expression);
    }

    if (const auto& materialized = schema.Materialized()) {
        builder->AppendFormat("; materialized=%v", *materialized);
    }

    if (const auto& aggregate = schema.Aggregate()) {
        builder->AppendFormat("; aggregate=%v", *aggregate);
    }

    if (const auto& group = schema.Group()) {
        builder->AppendFormat("; group=%v", *group);
    }

    builder->AppendFormat("; physical_type=%v", CamelCaseToUnderscoreCase(ToString(schema.CastToV1Type())));

    builder->AppendFormat("; required=%v", schema.Required());

    if (auto maxInlineHunkSize = schema.MaxInlineHunkSize()) {
        builder->AppendFormat("; max_inline_hunk_size=%v", *maxInlineHunkSize);
    }

    builder->AppendChar('}');
}

void FormatValue(TStringBuilderBase* builder, const TDeletedColumn& schema, TStringBuf spec)
{
    builder->AppendChar('{');

    FormatValue(builder, schema.StableName(), spec);
    builder->AppendFormat("; deleted=true");

    builder->AppendChar('}');
}

void ToProto(NProto::TColumnSchema* protoSchema, const TColumnSchema& schema)
{
    protoSchema->set_name(ToProto(schema.Name()));
    if (schema.IsRenamed()) {
        protoSchema->set_stable_name(ToProto(schema.StableName()));
    }

    protoSchema->set_type(ToProto(GetPhysicalType(schema.CastToV1Type())));

    if (schema.IsOfV1Type()) {
        protoSchema->set_simple_logical_type(ToProto(schema.CastToV1Type()));
    } else {
        protoSchema->clear_simple_logical_type();
    }
    if (schema.Required()) {
        protoSchema->set_required(true);
    } else {
        protoSchema->clear_required();
    }
    ToProto(protoSchema->mutable_logical_type(), schema.LogicalType());
    YT_OPTIONAL_SET_PROTO(protoSchema, lock, schema.Lock());
    YT_OPTIONAL_TO_PROTO(protoSchema, expression, schema.Expression());
    YT_OPTIONAL_SET_PROTO(protoSchema, materialized, schema.Materialized());
    YT_OPTIONAL_SET_PROTO(protoSchema, aggregate, schema.Aggregate());
    YT_OPTIONAL_SET_PROTO(protoSchema, sort_order, schema.SortOrder());
    YT_OPTIONAL_SET_PROTO(protoSchema, group, schema.Group());
    YT_OPTIONAL_SET_PROTO(protoSchema, max_inline_hunk_size, schema.MaxInlineHunkSize());
}

void ToProto(NProto::TDeletedColumn* protoSchema, const TDeletedColumn& schema)
{
    protoSchema->set_stable_name(ToProto(schema.StableName()));
}

void FromProto(TColumnSchema* schema, const NProto::TColumnSchema& protoSchema)
{
    schema->SetName(protoSchema.name());
    schema->SetStableName(protoSchema.has_stable_name()
        ? TColumnStableName(protoSchema.stable_name())
        : TColumnStableName(protoSchema.name()));

    if (protoSchema.has_logical_type()) {
        TLogicalTypePtr logicalType;
        FromProto(&logicalType, protoSchema.logical_type());
        schema->SetLogicalType(logicalType);
    } else if (protoSchema.has_simple_logical_type()) {
        schema->SetLogicalType(
            MakeLogicalType(
                FromProto<ESimpleLogicalValueType>(protoSchema.simple_logical_type()),
                protoSchema.required()));
    } else {
        auto physicalType = FromProto<EValueType>(protoSchema.type());
        schema->SetLogicalType(MakeLogicalType(GetLogicalType(physicalType), protoSchema.required()));
    }

    schema->SetLock(YT_OPTIONAL_FROM_PROTO(protoSchema, lock));
    schema->SetExpression(YT_OPTIONAL_FROM_PROTO(protoSchema, expression));
    schema->SetMaterialized(YT_OPTIONAL_FROM_PROTO(protoSchema, materialized));
    schema->SetAggregate(YT_OPTIONAL_FROM_PROTO(protoSchema, aggregate));
    schema->SetSortOrder(YT_APPLY_PROTO_OPTIONAL(protoSchema, sort_order, FromProto<ESortOrder>));
    schema->SetGroup(YT_OPTIONAL_FROM_PROTO(protoSchema, group));
    schema->SetMaxInlineHunkSize(YT_OPTIONAL_FROM_PROTO(protoSchema, max_inline_hunk_size));
}

void FromProto(TDeletedColumn* schema, const NProto::TDeletedColumn& protoSchema)
{
    schema->StableName() = TColumnStableName{protoSchema.stable_name()};
}

void PrintTo(const TColumnSchema& columnSchema, std::ostream* os)
{
    *os << Format("%v", columnSchema);
}

////////////////////////////////////////////////////////////////////////////////

TTableSchema::TNameMapping::TNameMapping(const TTableSchema& schema)
    : Schema_(schema)
{ }

bool TTableSchema::TNameMapping::IsDeleted(const TColumnStableName& stableName) const
{
    return Schema_.FindDeletedColumn(stableName) != nullptr;
}

std::string TTableSchema::TNameMapping::StableNameToName(const TColumnStableName& stableName) const
{
    auto* column = Schema_.FindColumnByStableName(stableName);
    if (!column) {
        if (Schema_.IsStrict()) {
            THROW_ERROR_EXCEPTION("No column with stable name %Qv in strict schema", stableName);
        }
        return stableName.Underlying();
    }
    return column->Name();
}

TColumnStableName TTableSchema::TNameMapping::NameToStableName(TStringBuf name) const
{
    auto* column = Schema_.FindColumn(name);
    if (!column) {
        if (Schema_.IsStrict()) {
            if (auto originalColumnName = GetTimestampColumnOriginalNameOrNull(name);
                !originalColumnName || !Schema_.FindColumn(*originalColumnName))
            {
                THROW_ERROR_EXCEPTION("No column with name %Qv in strict schema", name);
            }
        }
        return TColumnStableName(std::string(name));
    }
    return column->StableName();
}

////////////////////////////////////////////////////////////////////////////////

const std::vector<TColumnSchema>& TTableSchema::Columns() const
{
    if (ColumnInfo_) [[likely]] {
        return ColumnInfo_->Columns;
    } else {
        static const std::vector<TColumnSchema> empty;
        return empty;
    }
}

const std::vector<TDeletedColumn>& TTableSchema::DeletedColumns() const
{
    if (ColumnInfo_) [[likely]] {
        return ColumnInfo_->DeletedColumns;
    } else {
        static std::vector<TDeletedColumn> empty;
        return empty;
    }
}

TTableSchema::TTableSchema(
    std::vector<TColumnSchema> columns,
    bool strict,
    bool uniqueKeys,
    ETableSchemaModification schemaModification,
    std::vector<TDeletedColumn> deletedColumns)
    : Strict_(strict)
    , UniqueKeys_(uniqueKeys)
    , SchemaModification_(schemaModification)
    , ColumnInfo_(std::make_shared<const TColumnInfo>(std::move(columns), std::move(deletedColumns)))
{
    const auto& info = *ColumnInfo_;
    for (int index = 0; index < std::ssize(Columns()); ++index) {
        const auto& column = info.Columns[index];
        if (column.SortOrder()) {
            ++KeyColumnCount_;
        }
        if (column.Expression()) {
            if (column.Materialized().value_or(true)) {
                HasMaterializedComputedColumns_ = true;
            } else {
                HasNonMaterializedComputedColumns_ = true;
            }
        }
        if (column.Aggregate()) {
            HasAggregateColumns_ = true;
        }
        if (column.MaxInlineHunkSize()) {
            HunkColumnsIds_.push_back(index);
        }
        // NB(levysotsky): We ignore duplicates in both maps, they will be
        // accounted for in consequent validation.
        NameToColumnIndex_.emplace(column.Name(), index);
        StableNameToColumnIndex_.emplace(column.StableName().Underlying(), index);
    }
    for (int index = 0; index < std::ssize(DeletedColumns()); ++index) {
        const auto& deletedColumn = info.DeletedColumns[index];
        StableNameToDeletedColumnIndex_.emplace(deletedColumn.StableName().Underlying(), index);
    }
}

const TColumnSchema* TTableSchema::FindColumnByStableName(const TColumnStableName& stableName) const
{
    auto it = StableNameToColumnIndex_.find(stableName.Underlying());
    if (it == StableNameToColumnIndex_.end()) {
        return nullptr;
    }
    return &Columns()[it->second];
}

const TDeletedColumn* TTableSchema::FindDeletedColumn(const TColumnStableName& stableName) const
{
    auto it = StableNameToDeletedColumnIndex_.find(stableName.Underlying());
    if (it == StableNameToDeletedColumnIndex_.end()) {
        return nullptr;
    }
    return &DeletedColumns()[it->second];
}

const TColumnSchema* TTableSchema::FindColumn(TStringBuf name) const
{
    auto it = NameToColumnIndex_.find(name);
    if (it == NameToColumnIndex_.end()) {
        return nullptr;
    }
    return &Columns()[it->second];
}

const TColumnSchema& TTableSchema::GetColumn(TStringBuf name) const
{
    auto* column = FindColumn(name);
    YT_VERIFY(column);
    return *column;
}

const TColumnSchema& TTableSchema::GetColumnOrThrow(TStringBuf name) const
{
    auto* column = FindColumn(name);
    if (!column) {
        THROW_ERROR_EXCEPTION("Missing schema column with name %Qv", name);
    }
    return *column;
}

int TTableSchema::GetColumnIndex(const TColumnSchema& column) const
{
    auto begin = Columns().data();
    auto end = begin + Columns().size();
    YT_VERIFY(begin <= &column && &column < end);

    return &column - begin;
}

int TTableSchema::GetColumnIndex(TStringBuf name) const
{
    return GetColumnIndex(GetColumn(name));
}

int TTableSchema::GetColumnIndexOrThrow(TStringBuf name) const
{
    return GetColumnIndex(GetColumnOrThrow(name));
}

TTableSchema::TNameMapping TTableSchema::GetNameMapping() const
{
    return TNameMapping(*this);
}

TTableSchemaPtr TTableSchema::Filter(const TColumnFilter& columnFilter, bool discardSortOrder) const
{
    int newKeyColumnCount = 0;
    std::vector<TColumnSchema> columns;
    if (columnFilter.IsUniversal()) {
        if (!discardSortOrder) {
            return New<TTableSchema>(*this);
        } else {
            columns = Columns();
            for (auto& column : columns) {
                column.SetSortOrder(std::nullopt);
            }
        }
    } else {
        bool inKeyColumns = !discardSortOrder;
        const auto& schemaColumns = Columns();
        for (int id : columnFilter.GetIndexes()) {
            if (id < 0 || id >= std::ssize(schemaColumns)) {
                THROW_ERROR_EXCEPTION("Invalid column during schema filtering: expected in range [0, %v), got %v",
                    schemaColumns.size(),
                    id);
            }

            if (id != std::ssize(columns) || !schemaColumns[id].SortOrder()) {
                inKeyColumns = false;
            }

            columns.push_back(schemaColumns[id]);

            if (!inKeyColumns) {
                columns.back().SetSortOrder(std::nullopt);
            }

            if (columns.back().SortOrder()) {
                ++newKeyColumnCount;
            }
        }
    }

    return New<TTableSchema>(
        std::move(columns),
        Strict_,
        UniqueKeys_ && (newKeyColumnCount == GetKeyColumnCount()),
        ETableSchemaModification::None,
        DeletedColumns());
}

TTableSchemaPtr TTableSchema::Filter(const THashSet<std::string>& columnNames, bool discardSortOrder) const
{
    TColumnFilter::TIndexes indexes;
    for (const auto& column : Columns()) {
        if (columnNames.find(column.Name()) != columnNames.end()) {
            indexes.push_back(GetColumnIndex(column));
        }
    }
    return Filter(TColumnFilter(std::move(indexes)), discardSortOrder);
}

TTableSchemaPtr TTableSchema::Filter(const std::optional<std::vector<std::string>>& columnNames, bool discardSortOrder) const
{
    if (!columnNames) {
        return Filter(TColumnFilter(), discardSortOrder);
    }

    return Filter(THashSet<std::string>(columnNames->begin(), columnNames->end()), discardSortOrder);
}

bool TTableSchema::HasMaterializedComputedColumns() const
{
    return HasMaterializedComputedColumns_;
}

bool TTableSchema::HasNonMaterializedComputedColumns() const
{
    return HasNonMaterializedComputedColumns_;
}

bool TTableSchema::HasComputedColumns() const
{
    return HasMaterializedComputedColumns() || HasNonMaterializedComputedColumns();
}

bool TTableSchema::HasAggregateColumns() const
{
    return HasAggregateColumns_;
}

bool TTableSchema::HasHunkColumns() const
{
    return !HunkColumnsIds_.empty();
}

bool TTableSchema::HasTimestampColumn() const
{
    return FindColumn(TimestampColumnName);
}

bool TTableSchema::HasTtlColumn() const
{
    return FindColumn(TtlColumnName);
}

bool TTableSchema::IsSorted() const
{
    return KeyColumnCount_ > 0;
}

bool TTableSchema::HasRenamedColumns() const
{
    return std::any_of(Columns().begin(), Columns().end(), [] (const TColumnSchema& column) {
        return column.IsRenamed();
    });
}

bool TTableSchema::IsEmpty() const
{
    return Columns().empty();
}

bool TTableSchema::IsCGComparatorApplicable(std::optional<int> keyColumnCount) const
{
    auto keyTypes = GetKeyColumnTypes();
    auto checkCount = keyColumnCount.value_or(std::ssize(keyTypes));

    if (checkCount > std::ssize(keyTypes)) {
        return false;
    }

    if (checkCount > MaxKeyColumnCountInDynamicTable) {
        return false;
    }

    return std::none_of(keyTypes.begin(), keyTypes.begin() + checkCount, [](const auto& type) {
        return type == EValueType::Any || type == EValueType::Null;
    });
}

std::optional<int> TTableSchema::GetTtlColumnIndex() const
{
    auto* column = FindColumn(TtlColumnName);
    if (!column) {
        return std::nullopt;
    }
    return GetColumnIndex(*column);
}

TKeyColumns TTableSchema::GetKeyColumnNames() const
{
    TKeyColumns keyColumns;
    for (const auto& column : Columns()) {
        if (column.SortOrder()) {
            keyColumns.push_back(column.Name());
        }
    }
    return keyColumns;
}

std::vector<TColumnStableName> TTableSchema::GetKeyColumnStableNames() const
{
    std::vector<TColumnStableName> keyColumns;
    for (const auto& column : Columns()) {
        if (column.SortOrder()) {
            keyColumns.push_back(column.StableName());
        }
    }
    return keyColumns;
}

TKeyColumns TTableSchema::GetKeyColumns() const
{
    return GetKeyColumnNames();
}

int TTableSchema::GetColumnCount() const
{
    return ssize(Columns());
}

std::vector<std::string> TTableSchema::GetColumnNames() const
{
    if (!ColumnInfo_) {
        return std::vector<std::string>();
    }
    std::vector<std::string> result;
    const auto& info = *ColumnInfo_;
    result.reserve(info.Columns.size());
    for (const auto& column : info.Columns) {
        result.push_back(column.Name());
    }
    return result;
}

std::vector<TColumnStableName> TTableSchema::GetColumnStableNames() const
{
    if (!ColumnInfo_) {
        return std::vector<TColumnStableName>();
    }
    std::vector<TColumnStableName> result;
    const auto& info = *ColumnInfo_;
    result.reserve(info.Columns.size());
    for (const auto& column : info.Columns) {
        result.push_back(column.StableName());
    }
    return result;
}

const THunkColumnIds& TTableSchema::GetHunkColumnIds() const
{
    return HunkColumnsIds_;
}

std::vector<TColumnStableName> MapNamesToStableNames(
    const TTableSchema& schema,
    const std::vector<std::string>& names,
    std::optional<TStringBuf> missingColumnReplacement)
{
    std::vector<TColumnStableName> stableNames;
    stableNames.reserve(names.size());
    for (const auto& name : names) {
        const auto* column = schema.FindColumn(name);
        if (column) {
            stableNames.push_back(column->StableName());
        } else if (!schema.IsStrict()) {
            stableNames.push_back(TColumnStableName(name));
        } else if (missingColumnReplacement) {
            stableNames.push_back(TColumnStableName(std::string(*missingColumnReplacement)));
        } else {
            THROW_ERROR_EXCEPTION("Column %Qv is missing in strict schema",
                name);
        }
    }
    return stableNames;
}

int TTableSchema::GetKeyColumnCount() const
{
    return KeyColumnCount_;
}

int TTableSchema::GetValueColumnCount() const
{
    return GetColumnCount() - GetKeyColumnCount();
}

TSortColumns TTableSchema::GetSortColumns(const std::optional<TNameMapping>& nameMapping) const
{
    auto actualNameMapping = nameMapping
        ? *nameMapping
        : GetNameMapping();

    TSortColumns sortColumns;
    sortColumns.reserve(GetKeyColumnCount());

    for (const auto& column : Columns()) {
        if (column.SortOrder()) {
            const auto& name = actualNameMapping.StableNameToName(column.StableName());
            sortColumns.push_back(TColumnSortSchema{
                .Name = std::string(name),
                .SortOrder = *column.SortOrder(),
            });
        }
    }

    return sortColumns;
}

TTableSchemaPtr TTableSchema::SetUniqueKeys(bool uniqueKeys) const
{
    auto schema = *this;
    schema.UniqueKeys_ = uniqueKeys;
    return New<TTableSchema>(std::move(schema));
}

TTableSchemaPtr TTableSchema::SetSchemaModification(ETableSchemaModification schemaModification) const
{
    auto schema = *this;
    schema.SchemaModification_ = schemaModification;
    return New<TTableSchema>(std::move(schema));
}

bool TTableSchema::HasNontrivialSchemaModification() const
{
    return GetSchemaModification() != ETableSchemaModification::None;
}

TTableSchemaPtr TTableSchema::FromKeyColumns(const TKeyColumns& keyColumns)
{
    TTableSchema schema;
    std::vector<TColumnSchema> columns;
    for (const auto& columnName : keyColumns) {
        columns.push_back(
            TColumnSchema(columnName, ESimpleLogicalValueType::Any)
                .SetSortOrder(ESortOrder::Ascending));
    }
    schema.ColumnInfo_ = std::make_shared<const TColumnInfo>(
        std::move(columns),
        std::vector<TDeletedColumn>{});
    schema.KeyColumnCount_ = keyColumns.size();
    ValidateTableSchema(schema);
    return New<TTableSchema>(std::move(schema));
}

TTableSchemaPtr TTableSchema::FromSortColumns(const TSortColumns& sortColumns)
{
    std::vector<TColumnSchema> columns;
    for (const auto& sortColumn : sortColumns) {
        columns.push_back(
            TColumnSchema(sortColumn.Name, ESimpleLogicalValueType::Any)
                .SetSortOrder(sortColumn.SortOrder));
    }

    auto schema = New<TTableSchema>(std::move(columns), /*strict*/ false);
    ValidateTableSchema(*schema);
    return schema;
}

TTableSchemaPtr TTableSchema::ToQuery() const
{
    if (!ColumnInfo_) {
        return New<TTableSchema>(
            std::vector<TColumnSchema>(),
            /*strict*/ true,
            /*uniqueKeys*/ false,
            ETableSchemaModification::None,
            std::vector<TDeletedColumn>());
    }
    const auto& info = *ColumnInfo_;
    if (IsSorted()) {
        return New<TTableSchema>(*this);
    } else {
        std::vector<TColumnSchema> columns {
            TColumnSchema(TabletIndexColumnName, ESimpleLogicalValueType::Int64)
                .SetSortOrder(ESortOrder::Ascending),
            TColumnSchema(RowIndexColumnName, ESimpleLogicalValueType::Int64)
                .SetSortOrder(ESortOrder::Ascending)
        };
        columns.insert(columns.end(), info.Columns.begin(), info.Columns.end());
        return New<TTableSchema>(std::move(columns), true, false,
            ETableSchemaModification::None, DeletedColumns());
    }
}

TTableSchemaPtr TTableSchema::WithSystemColumns(const TSystemColumnOptions& options) const
{
    std::vector<TColumnSchema> columns;
    columns.reserve(Columns().size() + options.EnableTableIndex + options.EnableRowIndex + options.EnableRangeIndex);
    columns = Columns();

    auto safeAdd = [&] (const std::string& name, const ESimpleLogicalValueType type) {
        const auto existing = FindColumn(name);
        if (!existing) {
            columns.push_back(TColumnSchema(name, type));
        } else if (!existing->IsOfV1Type(type)) {
            THROW_ERROR_EXCEPTION("Cannot add column %Qv because of type mismatch", name);
        }
    };

    if (options.EnableTableIndex) {
        safeAdd(TableIndexColumnName, ESimpleLogicalValueType::Int64);
    }

    if (options.EnableRowIndex) {
        safeAdd(RowIndexColumnName, ESimpleLogicalValueType::Int64);
    }

    if (options.EnableRangeIndex) {
        safeAdd(RangeIndexColumnName, ESimpleLogicalValueType::Int64);
    }

    return New<TTableSchema>(
        std::move(columns),
        Strict_,
        UniqueKeys_,
        SchemaModification_,
        DeletedColumns());
}

TTableSchemaPtr TTableSchema::ToWriteViaQueueProducer() const
{
    std::vector<TColumnSchema> columns;
    if (IsSorted()) {
        for (const auto& column : Columns()) {
            if (!column.Expression()) {
                columns.push_back(column);
            }
        }
    } else {
        columns.push_back(TColumnSchema(TabletIndexColumnName, ESimpleLogicalValueType::Int64)
            .SetSortOrder(ESortOrder::Ascending));
        columns.push_back(TColumnSchema(SequenceNumberColumnName, ESimpleLogicalValueType::Int64));
        for (const auto& column : Columns()) {
            if (column.StableName().Underlying() != TimestampColumnName &&
                column.StableName().Underlying() != CumulativeDataWeightColumnName)
            {
                columns.push_back(column);
            }
        }
    }
    return New<TTableSchema>(
        std::move(columns),
        Strict_,
        UniqueKeys_,
        ETableSchemaModification::None,
        DeletedColumns());
}

TTableSchemaPtr TTableSchema::ToWrite() const
{
    std::vector<TColumnSchema> columns;
    if (IsSorted()) {
        for (const auto& column : Columns()) {
            if (!column.Expression()) {
                columns.push_back(column);
            }
        }
    } else {
        columns.push_back(TColumnSchema(TabletIndexColumnName, ESimpleLogicalValueType::Int64)
            .SetSortOrder(ESortOrder::Ascending));
        for (const auto& column : Columns()) {
            if (column.StableName().Underlying() != TimestampColumnName &&
                column.StableName().Underlying() != CumulativeDataWeightColumnName)
            {
                columns.push_back(column);
            }
        }
    }
    return New<TTableSchema>(
        std::move(columns),
        Strict_,
        UniqueKeys_,
        ETableSchemaModification::None,
        DeletedColumns());
}

TTableSchemaPtr TTableSchema::ToCreate() const
{
    std::vector<TColumnSchema> columns;
    for (const auto& column : Columns()) {
        if (column.StableName().Underlying() != TabletIndexColumnName &&
            column.StableName().Underlying() != RowIndexColumnName)
        {
            columns.push_back(column);
        }
    }
    return New<TTableSchema>(
        std::move(columns),
        Strict_,
        UniqueKeys_,
        ETableSchemaModification::None,
        DeletedColumns());
}

TTableSchemaPtr TTableSchema::WithTabletIndex() const
{
    if (IsSorted()) {
        return New<TTableSchema>(*this);
    } else {
        auto columns = Columns();
        // XXX: Is it ok? $tablet_index is usually a key column.
        columns.push_back(TColumnSchema(TabletIndexColumnName, ESimpleLogicalValueType::Int64));
        return New<TTableSchema>(
            std::move(columns),
            Strict_,
            UniqueKeys_,
            ETableSchemaModification::None,
            DeletedColumns());
    }
}

TTableSchemaPtr TTableSchema::ToVersionedWrite() const
{
    if (IsSorted()) {
        return New<TTableSchema>(*this);
    } else {
        auto columns = Columns();
        columns.insert(columns.begin(), TColumnSchema(TabletIndexColumnName, ESimpleLogicalValueType::Int64)
            .SetSortOrder(ESortOrder::Ascending));
        return New<TTableSchema>(
            std::move(columns),
            Strict_,
            UniqueKeys_,
            ETableSchemaModification::None,
            DeletedColumns());
    }
}

TTableSchemaPtr TTableSchema::ToLookup() const
{
    std::vector<TColumnSchema> columns;
    for (const auto& column : Columns()) {
        if (column.SortOrder() && !column.Expression()) {
            columns.push_back(column);
        }
    }
    return New<TTableSchema>(
        std::move(columns),
        Strict_,
        UniqueKeys_,
        ETableSchemaModification::None,
        DeletedColumns());
}

TTableSchemaPtr TTableSchema::ToDelete() const
{
    return ToLookup();
}

TTableSchemaPtr TTableSchema::ToLock() const
{
    return ToLookup();
}

TTableSchemaPtr TTableSchema::ToKeys() const
{
    if (!ColumnInfo_) {
        return New<TTableSchema>(
            std::vector<TColumnSchema>(),
            Strict_,
            UniqueKeys_,
            ETableSchemaModification::None,
            std::vector<TDeletedColumn>());
    }
    const auto& info = *ColumnInfo_;
    std::vector<TColumnSchema> columns(info.Columns.begin(), info.Columns.begin() + KeyColumnCount_);
    return New<TTableSchema>(
        std::move(columns),
        Strict_,
        UniqueKeys_,
        ETableSchemaModification::None,
        info.DeletedColumns);
}

TTableSchemaPtr TTableSchema::ToUniqueKeys() const
{
    if (!ColumnInfo_) {
        return New<TTableSchema>(
            std::vector<TColumnSchema>(),
            Strict_,
            /*uniqueKeys*/ true,
            ETableSchemaModification::None,
            std::vector<TDeletedColumn>());
    }
    const auto& info = *ColumnInfo_;
    return New<TTableSchema>(
        info.Columns,
        Strict_,
        /*uniqueKeys*/ true,
        ETableSchemaModification::None,
        info.DeletedColumns);
}

TTableSchemaPtr TTableSchema::ToStrippedColumnAttributes() const
{
    if (!ColumnInfo_) {
        return New<TTableSchema>(
            std::vector<TColumnSchema>(),
            Strict_,
            /*uniqueKeys*/ false,
            ETableSchemaModification::None,
            std::vector<TDeletedColumn>());
    }
    const auto& info = *ColumnInfo_;
    std::vector<TColumnSchema> strippedColumns;
    for (const auto& column : info.Columns) {
        auto& strippedColumn = strippedColumns.emplace_back(column.Name(), column.LogicalType());
        strippedColumn.SetStableName(column.StableName());
    }
    return New<TTableSchema>(
        std::move(strippedColumns),
        Strict_,
        /*uniqueKeys*/ false,
        ETableSchemaModification::None,
        info.DeletedColumns);
}

TTableSchemaPtr TTableSchema::ToSortedStrippedColumnAttributes() const
{
    if (!ColumnInfo_) {
        return New<TTableSchema>(
            std::vector<TColumnSchema>(),
            Strict_,
            UniqueKeys_,
            ETableSchemaModification::None,
            std::vector<TDeletedColumn>());
    }
    const auto& info = *ColumnInfo_;
    std::vector<TColumnSchema> strippedColumns;
    for (const auto& column : info.Columns) {
        auto& strippedColumn = strippedColumns.emplace_back(column.Name(), column.LogicalType(), column.SortOrder());
        strippedColumn.SetStableName(column.StableName());
    }
    return New<TTableSchema>(
        std::move(strippedColumns),
        Strict_,
        UniqueKeys_,
        ETableSchemaModification::None,
        info.DeletedColumns);
}

TTableSchemaPtr TTableSchema::ToCanonical() const
{
    if (!ColumnInfo_) {
        return New<TTableSchema>(
            std::vector<TColumnSchema>(),
            Strict_,
            UniqueKeys_,
            ETableSchemaModification::None,
            std::vector<TDeletedColumn>());
    }
    const auto& info = *ColumnInfo_;
    auto columns = info.Columns;
    std::sort(
        columns.begin() + KeyColumnCount_,
        columns.end(),
        [] (const TColumnSchema& lhs, const TColumnSchema& rhs) {
            return lhs.Name() < rhs.Name();
        });
    return New<TTableSchema>(
        columns,
        Strict_,
        UniqueKeys_,
        ETableSchemaModification::None,
        info.DeletedColumns);
}

TTableSchemaPtr TTableSchema::ToSorted(const TKeyColumns& keyColumns) const
{
    TSortColumns sortColumns;
    sortColumns.reserve(keyColumns.size());
    for (const auto& keyColumn : keyColumns) {
        sortColumns.push_back(TColumnSortSchema{
            .Name = keyColumn,
            .SortOrder = ESortOrder::Ascending,
        });
    }

    return TTableSchema::ToSorted(sortColumns);
}

TTableSchemaPtr TTableSchema::ToSorted(const TSortColumns& sortColumns) const
{
    int oldKeyColumnCount = 0;
    auto columns = Columns();
    for (int index = 0; index < std::ssize(sortColumns); ++index) {
        auto it = std::find_if(
            columns.begin() + index,
            columns.end(),
            [&] (const TColumnSchema& column) {
                return column.Name() == sortColumns[index].Name;
            });

        if (it == columns.end()) {
            if (Strict_) {
                THROW_ERROR_EXCEPTION(
                    EErrorCode::IncompatibleKeyColumns,
                    "Column %Qv is not found in strict schema",
                    sortColumns[index].Name)
                    .With("schema", *this)
                    .With("sort_columns", sortColumns);
            } else {
                columns.push_back(TColumnSchema(sortColumns[index].Name, EValueType::Any));
                it = columns.end();
                --it;
            }
        }

        if (it->SortOrder()) {
            ++oldKeyColumnCount;
        }

        std::swap(columns[index], *it);
        columns[index].SetSortOrder(sortColumns[index].SortOrder);
    }

    auto uniqueKeys = UniqueKeys_ && oldKeyColumnCount == GetKeyColumnCount();

    for (auto it = columns.begin() + sortColumns.size(); it != columns.end(); ++it) {
        it->SetSortOrder(std::nullopt);
    }

    return New<TTableSchema>(
        std::move(columns),
        Strict_,
        uniqueKeys,
        GetSchemaModification(),
        DeletedColumns());
}

TTableSchemaPtr TTableSchema::ToReplicationLog() const
{
    const auto& schemaColumns = Columns();
    std::vector<TColumnSchema> columns;
    columns.push_back(TColumnSchema(TimestampColumnName, ESimpleLogicalValueType::Uint64));
    if (IsSorted()) {
        columns.push_back(TColumnSchema(TReplicationLogTable::ChangeTypeColumnName, ESimpleLogicalValueType::Int64));
        for (const auto& column : schemaColumns) {
            if (column.SortOrder()) {
                columns.push_back(
                    TColumnSchema(
                        TReplicationLogTable::KeyColumnNamePrefix + column.Name(),
                        column.LogicalType()));
            } else {
                columns.push_back(
                    TColumnSchema(
                        TReplicationLogTable::ValueColumnNamePrefix + column.Name(),
                        MakeOptionalIfNot(column.LogicalType()))
                    .SetMaxInlineHunkSize(column.MaxInlineHunkSize()));
                columns.push_back(
                    TColumnSchema(TReplicationLogTable::FlagsColumnNamePrefix + column.Name(), ESimpleLogicalValueType::Uint64));
            }
        }
    } else {
        for (const auto& column : schemaColumns) {
            columns.push_back(
                TColumnSchema(
                    TReplicationLogTable::ValueColumnNamePrefix + column.Name(),
                    MakeOptionalIfNot(column.LogicalType()))
                .SetMaxInlineHunkSize(column.MaxInlineHunkSize()));
        }
        columns.push_back(TColumnSchema(TReplicationLogTable::ValueColumnNamePrefix + TabletIndexColumnName, ESimpleLogicalValueType::Int64));
    }
    return New<TTableSchema>(
        std::move(columns),
        /* strict */ true,
        /* uniqueKeys */ false,
        ETableSchemaModification::None,
        DeletedColumns());
}

int TTableSchema::GetReplicationLogColumnCount() const
{
    if (IsSorted()) {
        constexpr int TimestampAndChangeTypeColumnCount = 2;
        constexpr int ReplicationLogColumnsPerValueColumn = 2;
        return TimestampAndChangeTypeColumnCount + GetKeyColumnCount() +
            ReplicationLogColumnsPerValueColumn * GetValueColumnCount();
    }

    constexpr int TimestampAndTabletIndexColumnCount = 2;
    return TimestampAndTabletIndexColumnCount + GetColumnCount();
}

TTableSchemaPtr TTableSchema::ToUnversionedUpdate(bool sorted) const
{
    YT_VERIFY(IsSorted());
    const auto& info = *ColumnInfo_;

    std::vector<TColumnSchema> columns;
    columns.reserve(GetKeyColumnCount() + 1 + GetValueColumnCount() * 2);

    // Keys.
    for (int columnIndex = 0; columnIndex < GetKeyColumnCount(); ++columnIndex) {
        auto column = Columns()[columnIndex];
        if (!sorted) {
            column.SetSortOrder(std::nullopt);
        }
        columns.push_back(column);
    }

    // Modification type.
    columns.emplace_back(
        TUnversionedUpdateSchema::ChangeTypeColumnName,
        MakeLogicalType(ESimpleLogicalValueType::Uint64, /*required*/ true));

    // Values.
    for (int columnIndex = GetKeyColumnCount(); columnIndex < GetColumnCount(); ++columnIndex) {
        const auto& column = info.Columns[columnIndex];
        YT_VERIFY(!column.SortOrder());
        columns.emplace_back(
            TUnversionedUpdateSchema::ValueColumnNamePrefix + column.Name(),
            MakeOptionalIfNot(column.LogicalType()));
        columns.emplace_back(
            TUnversionedUpdateSchema::FlagsColumnNamePrefix + column.Name(),
            MakeLogicalType(ESimpleLogicalValueType::Uint64, /*required*/ false));
    }

    return New<TTableSchema>(
        std::move(columns),
        /*strict*/ true,
        /*uniqueKeys*/ sorted,
        ETableSchemaModification::None,
        info.DeletedColumns);
}

TTableSchemaPtr TTableSchema::ToModifiedSchema(ETableSchemaModification schemaModification) const
{
    if (HasNontrivialSchemaModification()) {
        THROW_ERROR_EXCEPTION("Cannot apply schema modification because schema is already modified")
            .With("existing_modification", GetSchemaModification())
            .With("requested_modification", schemaModification);
    }
    YT_VERIFY(GetSchemaModification() == ETableSchemaModification::None);

    switch (schemaModification) {
        case ETableSchemaModification::None:
            return New<TTableSchema>(*this);

        case ETableSchemaModification::UnversionedUpdate:
            return ToUnversionedUpdate(/*sorted*/ true)
                ->SetSchemaModification(schemaModification);

        case ETableSchemaModification::UnversionedUpdateUnsorted:
            return ToUnversionedUpdate(/*sorted*/ false)
                ->SetSchemaModification(schemaModification);

        default:
            YT_ABORT();
    }
}

TComparator TTableSchema::ToComparator(TCallback<TUUComparerSignature> cgComparator) const
{
    std::vector<ESortOrder> sortOrders;
    if (ColumnInfo_) {
        const auto& info = *ColumnInfo_;
        sortOrders.resize(KeyColumnCount_);
        for (int index = 0; index < KeyColumnCount_; ++index) {
            YT_VERIFY(info.Columns[index].SortOrder());
            sortOrders[index] = *info.Columns[index].SortOrder();
        }
    }

    return TComparator(std::move(sortOrders), std::move(cgComparator));
}

void TTableSchema::Save(TStreamSaveContext& context) const
{
    using NYT::Save;
    Save(context, ToProto<NTableClient::NProto::TTableSchemaExt>(*this));
}

void TTableSchema::Load(TStreamLoadContext& context)
{
    using NYT::Load;
    auto protoSchema = NYT::Load<NTableClient::NProto::TTableSchemaExt>(context);
    *this = FromProto<TTableSchema>(protoSchema);
}

i64 TTableSchema::GetMemoryUsage() const
{
    auto usage = static_cast<i64>(sizeof(TTableSchema));
    for (const auto& column : Columns()) {
        usage += column.GetMemoryUsage();
    }
    usage += GetHashMapMemoryUsage(StableNameToColumnIndex_);
    usage += GetHashMapMemoryUsage(NameToColumnIndex_);
    usage += GetHashMapMemoryUsage(StableNameToDeletedColumnIndex_);
    return usage;
}

i64 TTableSchema::GetMemoryUsage(i64 threshold) const
{
    YT_ASSERT(threshold > 0);

    auto usage = static_cast<i64>(sizeof(TTableSchema));
    for (const auto& column : Columns()) {
        if (usage >= threshold) {
            return usage;
        }

        usage += column.GetMemoryUsage(threshold - usage);
    }
    usage += GetHashMapMemoryUsage(StableNameToColumnIndex_);
    usage += GetHashMapMemoryUsage(NameToColumnIndex_);
    usage += GetHashMapMemoryUsage(StableNameToDeletedColumnIndex_);
    return usage;
}

TKeyColumnTypes TTableSchema::GetKeyColumnTypes() const
{
    TKeyColumnTypes result(KeyColumnCount_);
    for (int index = 0; index < KeyColumnCount_; ++index) {
        result[index] = Columns()[index].GetWireType();
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

void FormatValue(TStringBuilderBase* builder, const TTableSchema& schema, TStringBuf /*spec*/)
{
    builder->AppendFormat("<strict=%v;unique_keys=%v", schema.IsStrict(), schema.IsUniqueKeys());
    if (schema.HasNontrivialSchemaModification()) {
        builder->AppendFormat(";schema_modification=%v", schema.GetSchemaModification());
    }
    builder->AppendChar('>');
    builder->AppendChar('[');
    bool first = true;
    for (const auto& column : schema.Columns()) {
        if (!first) {
            builder->AppendString(TStringBuf("; "));
        }
        builder->AppendFormat("%v", column);
        first = false;
    }
    for (const auto& deletedColumn : schema.DeletedColumns()) {
        if (!first) {
            builder->AppendString(TStringBuf("; "));
        }
        builder->AppendFormat("%v", deletedColumn);
        first = false;
    }
    builder->AppendChar(']');
}

void FormatValue(TStringBuilderBase* builder, const TTableSchemaPtr& schema, TStringBuf spec)
{
    if (schema) {
        FormatValue(builder, *schema, spec);
    } else {
        builder->AppendString(TStringBuf("<null>"));
    }
}

std::string SerializeToWireProto(const TTableSchemaPtr& schema)
{
    return schema ? SerializeToWireProto(*schema) : "";
}

std::string SerializeToWireProto(const TTableSchema& schema)
{
    NTableClient::NProto::TTableSchemaExt protoSchema;
    ToProto(&protoSchema, schema);
    if (protoSchema.IsInitialized()) {
        return protoSchema.SerializeAsString();
    }
    THROW_ERROR_EXCEPTION("Table schema is not initialized");
}

void DeserializeFromWireProto(TTableSchemaPtr* schema, const std::string& serializedProto)
{
    NTableClient::NProto::TTableSchemaExt protoSchema;
    if (!protoSchema.ParseFromString(serializedProto)) {
        THROW_ERROR_EXCEPTION("Failed to deserialize table schema from wire proto");
    }
    FromProto(schema, protoSchema);
}

void ToProto(NProto::TTableSchemaExt* protoSchema, const TTableSchema& schema)
{
    ToProto(protoSchema->mutable_columns(), schema.Columns());
    ToProto(protoSchema->mutable_deleted_columns(), schema.DeletedColumns());
    protoSchema->set_strict(schema.IsStrict());
    protoSchema->set_unique_keys(schema.IsUniqueKeys());
    protoSchema->set_schema_modification(ToProto(schema.GetSchemaModification()));
}

void FromProto(TTableSchema* schema, const NProto::TTableSchemaExt& protoSchema)
{
    *schema = TTableSchema(
        FromProto<std::vector<TColumnSchema>>(protoSchema.columns()),
        protoSchema.strict(),
        protoSchema.unique_keys(),
        FromProto<ETableSchemaModification>(protoSchema.schema_modification()),
        FromProto<std::vector<TDeletedColumn>>(protoSchema.deleted_columns()));
}

void FromProto(
    TTableSchema* schema,
    const NProto::TTableSchemaExt& protoSchema,
    const NProto::TKeyColumnsExt& protoKeyColumns)
{
    auto columns = FromProto<std::vector<TColumnSchema>>(protoSchema.columns());
    for (int columnIndex = 0; columnIndex < protoKeyColumns.names_size(); ++columnIndex) {
        auto& columnSchema = columns[columnIndex];
        YT_VERIFY(columnSchema.Name() == protoKeyColumns.names(columnIndex));
        // TODO(gritukan): YT-14155
        if (!columnSchema.SortOrder()) {
            columnSchema.SetSortOrder(ESortOrder::Ascending);
        }
    }
    for (int columnIndex = protoKeyColumns.names_size(); columnIndex < std::ssize(columns); ++columnIndex) {
        auto& columnSchema = columns[columnIndex];
        YT_VERIFY(!columnSchema.SortOrder());
    }

    auto deletedColumns = FromProto<std::vector<TDeletedColumn>>(protoSchema.deleted_columns());

    *schema = TTableSchema(
        std::move(columns),
        protoSchema.strict(),
        protoSchema.unique_keys(),
        ETableSchemaModification::None,
        deletedColumns);
}

void ToProto(NProto::TTableSchemaExt* protoSchema, const TTableSchemaPtr& schema)
{
    ToProto(protoSchema, *schema);
}

void FromProto(TTableSchemaPtr* schema, const NProto::TTableSchemaExt& protoSchema)
{
    *schema = New<TTableSchema>();
    FromProto(schema->Get(), protoSchema);
}

void FromProto(
    TTableSchemaPtr* schema,
    const NProto::TTableSchemaExt& protoSchema,
    const NProto::TKeyColumnsExt& keyColumnsExt)
{
    *schema = New<TTableSchema>();
    FromProto(schema->Get(), protoSchema, keyColumnsExt);
}

void PrintTo(const TTableSchema& tableSchema, std::ostream* os)
{
    *os << Format("%v", tableSchema);
}

////////////////////////////////////////////////////////////////////////////////

TTableSchemaTruncatedFormatter::TTableSchemaTruncatedFormatter(
    const TTableSchemaPtr& schema,
    i64 memoryThreshold)
    : Schema_(schema.Get())
    , Threshold_(memoryThreshold)
{
    YT_ASSERT(Threshold_ >= 0);
}

void TTableSchemaTruncatedFormatter::operator()(TStringBuilderBase* builder) const
{
    if (!Schema_) {
        builder->AppendString(ToString(nullptr));
    } else if (Threshold_ > 0 && Schema_->GetMemoryUsage(Threshold_) < Threshold_) {
        FormatValue(builder, *Schema_, "v");
    } else {
        builder->AppendString("<schema memory usage is over the logging threshold>");
    }
}

TFormatterWrapper<TTableSchemaTruncatedFormatter> MakeTableSchemaTruncatedFormatter(
    const TTableSchemaPtr& schema,
    i64 memoryLimit)
{
    return {TTableSchemaTruncatedFormatter(schema, memoryLimit)};
}

////////////////////////////////////////////////////////////////////////////////

static bool IsEqualIgnoringRequirednessAndType(const TColumnSchema& lhs, const TColumnSchema& rhs)
{
    return
        lhs.StableName() == rhs.StableName() &&
        lhs.Name() == rhs.Name() &&
        lhs.SortOrder() == rhs.SortOrder() &&
        lhs.Lock() == rhs.Lock() &&
        lhs.Expression() == rhs.Expression() &&
        lhs.Materialized() == rhs.Materialized() &&
        lhs.Aggregate() == rhs.Aggregate() &&
        lhs.Group() == rhs.Group() &&
        lhs.MaxInlineHunkSize() == rhs.MaxInlineHunkSize();
}

bool operator==(const TColumnSchema& lhs, const TColumnSchema& rhs)
{
    return
        IsEqualIgnoringRequirednessAndType(lhs, rhs) &&
        *lhs.LogicalType() == *rhs.LogicalType() &&
        lhs.Required() == rhs.Required();
}

bool operator==(const TDeletedColumn& lhs, const TDeletedColumn& rhs)
{
    return lhs.StableName() == rhs.StableName();
}

bool operator==(const TTableSchema& lhs, const TTableSchema& rhs)
{
    return
        lhs.Columns() == rhs.Columns() &&
        lhs.IsStrict() == rhs.IsStrict() &&
        lhs.IsUniqueKeys() == rhs.IsUniqueKeys() &&
        lhs.GetSchemaModification() == rhs.GetSchemaModification() &&
        lhs.DeletedColumns() == rhs.DeletedColumns();
}

// Compat code for https://st.yandex-team.ru/YT-10668 workaround.
bool IsEqualIgnoringRequiredness(const TTableSchema& lhs, const TTableSchema& rhs)
{
    if (lhs.IsStrict() != rhs.IsStrict() ||
        lhs.IsUniqueKeys() != rhs.IsUniqueKeys() ||
        lhs.Columns().size() != rhs.Columns().size())
    {
        return false;
    }

    auto stripOptional = [] (const TLogicalTypePtr& type) -> const TLogicalType& {
        if (type->GetMetatype() == ELogicalMetatype::Optional) {
            return *type->UncheckedAsOptionalTypeRef().GetElement();
        }
        return *type;
    };

    for (int index = 0; index < std::ssize(lhs.Columns()); ++index) {
        const auto& lhsColumn = lhs.Columns()[index];
        const auto& rhsColumn = rhs.Columns()[index];
        if (!IsEqualIgnoringRequirednessAndType(lhsColumn, rhsColumn)) {
            return false;
        }
        if (stripOptional(lhsColumn.LogicalType()) != stripOptional(rhsColumn.LogicalType())) {
            return false;
        }
    }

    return true;
}

////////////////////////////////////////////////////////////////////////////////

// Parses description of the following form nested_key.name or nested_value.name or nested_value.name.sum
std::optional<TNestedColumn> TryParseNestedAggregate(TStringBuf description)
{
    if (!description.starts_with("nested")) {
        return std::nullopt;
    }

    const char* ptr = description.data();
    const char* ptrEnd = ptr + description.size();

    auto skipSpace = [&] () {
        while (ptr != ptrEnd) {
            if (!IsSpace(*ptr)) {
                break;
            }

            ++ptr;
        }
    };

    auto parseName = [&] () {
        auto start = ptr;
        while (ptr != ptrEnd) {
            auto ch = *ptr;
            if (!isalpha(ch) && !isdigit(ch) && ch != '_' && ch != '-' && ch != '%' && ch != '.') {
                break;
            }

            ++ptr;
        }

        return TStringBuf(start, ptr);
    };

    auto parseToken = [&] (TStringBuf token) {
        if (TStringBuf(ptr, ptrEnd).starts_with(token)) {
            ptr += token.size();
            return true;
        }

        return false;
    };

    auto throwError = [&] (TStringBuf message) {
        int location = ptr - description.data();

        THROW_ERROR_EXCEPTION("Error while parsing nested aggregate description: %v", message)
            .With("position", Format("%v", location))
            .With("description", description);
    };

    auto nestedFunction = parseName();

    skipSpace();

    if (!parseToken("(")) {
        throwError("expected \"(\"");
    }

    if (nestedFunction == "nested_key") {
        skipSpace();
        auto nestedTableName = parseName();
        skipSpace();

        if (parseToken(")")) {
            return TNestedColumn{
                .NestedTableName = nestedTableName,
                .IsKey = true
            };
        }

        throwError("expected \")\"");
    } else if (nestedFunction == "nested_value") {
        skipSpace();
        auto nestedTableName = parseName();
        skipSpace();

        if (parseToken(")")) {
            return TNestedColumn{
                .NestedTableName = nestedTableName,
                .IsKey = false
            };
        }

        if (parseToken(",")) {
            skipSpace();
            auto aggregateFunction = parseName();
            skipSpace();

            if (parseToken(")")) {
                return TNestedColumn{
                    .NestedTableName = nestedTableName,
                    .IsKey = false,
                    .Aggregate = aggregateFunction
                };
            }

            throwError("expected \")\"");
        }

        throwError("expected \")\" or \",\" ");
    }

    THROW_ERROR_EXCEPTION("Error while parsing nested aggregate description: expected \"nested_key\" or \"nested_value\"");
}

EValueType GetNestedColumnElementType(const TLogicalType* logicalType)
{
    if (logicalType->GetMetatype() == ELogicalMetatype::Optional) {
        logicalType = logicalType->GetElement().Get();
    }

    if (logicalType->GetMetatype() != ELogicalMetatype::List) {
        THROW_ERROR_EXCEPTION("Invalid nested column type %Qv",
            *logicalType);
    }

    return GetWireType(logicalType->GetElement());
}

////////////////////////////////////////////////////////////////////////////////

void ValidateKeyColumns(const TKeyColumns& keyColumns)
{
    ValidateKeyColumnCount(keyColumns.size());

    THashSet<std::string> names;
    for (const auto& name : keyColumns) {
        if (!names.insert(name).second) {
            THROW_ERROR_EXCEPTION("Duplicate key column name %Qv",
                name);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

void ValidateDynamicTableKeyColumnCount(int count)
{
    THROW_ERROR_EXCEPTION_IF(count > MaxKeyColumnCountInDynamicTable,
        "Too many key columns: expected <= %v, got %v",
        MaxKeyColumnCountInDynamicTable,
        count);
}

////////////////////////////////////////////////////////////////////////////////

void ValidateSystemColumnSchema(
    const TColumnSchema& columnSchema,
    bool isTableSorted,
    const TSchemaValidationOptions& options)
{
    static const auto allowedOperationSystemColumns = THashMap<std::string, ESimpleLogicalValueType>{
        // Operation system columns are appended in context of job input query.
        // Table index column is intentionally disabled in the result of input query, since it can be arbitrarily
        // changed by the query itself, and final values would violate assumptions about the possible values of
        // $table_index inside format writers.
        {RowIndexColumnName, ESimpleLogicalValueType::Int64},
        {RangeIndexColumnName, ESimpleLogicalValueType::Int64},
    };

    static const auto allowedSortedTablesSystemColumns = THashMap<std::string, ESimpleLogicalValueType>{
        {EmptyValueColumnName, ESimpleLogicalValueType::Int64},
        {TtlColumnName, ESimpleLogicalValueType::Uint64},
    };

    static const auto allowedOrderedTablesSystemColumns = THashMap<std::string, ESimpleLogicalValueType>{
        {TimestampColumnName, ESimpleLogicalValueType::Uint64},
        {CumulativeDataWeightColumnName, ESimpleLogicalValueType::Int64},
    };

    auto validateType = [&] (ESimpleLogicalValueType expected) {
        if (!columnSchema.IsOfV1Type(expected)) {
            THROW_ERROR_EXCEPTION("Invalid type of column %Qv: expected %Qlv, got %Qlv",
                columnSchema.GetDiagnosticNameString(),
                expected,
                *columnSchema.LogicalType());
        }
    };

    const auto& name = columnSchema.Name();

    if (columnSchema.IsRenamed()) {
        THROW_ERROR_EXCEPTION("System column schema must have equal name and stable name")
            .With("name", name)
            .With("stable_name", columnSchema.StableName().Underlying());
    }

    const auto& allowedSystemColumns = isTableSorted
        ? allowedSortedTablesSystemColumns
        : allowedOrderedTablesSystemColumns;
    auto it = allowedSystemColumns.find(name);

    // Ordinary system column.
    if (it != allowedSystemColumns.end()) {
        validateType(it->second);
        return;
    }

    if (options.AllowShuffleColumns) {
        if (name == ShuffleProducerIdColumnName || name == ShuffleRowIdColumnName) {
            validateType(ESimpleLogicalValueType::Int64);
            return;
        }
    }

    if (options.AllowOperationColumns) {
        auto it = allowedOperationSystemColumns.find(name);
        if (it != allowedOperationSystemColumns.end()) {
            validateType(it->second);
            return;
        }
    }

    if (options.AllowUnversionedUpdateColumns) {
        // Unversioned update schema system column.
        if (name == TUnversionedUpdateSchema::ChangeTypeColumnName) {
            validateType(ESimpleLogicalValueType::Uint64);
            return;
        } else if (name.starts_with(TUnversionedUpdateSchema::FlagsColumnNamePrefix)) {
            validateType(ESimpleLogicalValueType::Uint64);
            return;
        } else if (name.starts_with(TUnversionedUpdateSchema::ValueColumnNamePrefix)) {
            // Value can have any type.
            return;
        }
    }

    if (options.AllowTimestampColumns) {
        if (name.starts_with(TimestampColumnPrefix)) {
            validateType(ESimpleLogicalValueType::Uint64);
            return;
        }
    }

    // Unexpected system column.
    THROW_ERROR_EXCEPTION("System column name %Qv is not allowed here",
        name);
}

void ValidateColumnName(const std::string& name)
{
    if (name.empty()) {
        THROW_ERROR_EXCEPTION("Column name cannot be empty");
    }

    if (name.size() > MaxColumnNameLength) {
        THROW_ERROR_EXCEPTION("Column name %Qv is longer than maximum allowed: %v > %v",
            name,
            name.size(),
            MaxColumnNameLength);
    }
}

void ValidateColumnSchema(
    const TColumnSchema& columnSchema,
    bool isTableSorted,
    bool isTableDynamic,
    const TSchemaValidationOptions& options)
{
    static const auto allowedAggregates = THashSet<std::string, THash<TStringBuf>, TEqualTo<>>{
        "sum",
        "min",
        "max",
        "first",
        "xdelta",
        "dict_sum",
        // YT internals
        "_yt_stored_replica_set",
        "_yt_last_seen_replica_set",
        // Inferrum internals
        "_inferrum_kv_cache_replica_set",
    };

    static const auto allowedNestedAggregates = THashSet<std::string, THash<TStringBuf>, TEqualTo<>>{
        "sum",
        "max",
    };

    try {
        const auto& stableName = columnSchema.StableName();
        ValidateColumnName(stableName.Underlying());

        const auto& name = columnSchema.Name();
        ValidateColumnName(name);

        if (stableName.Underlying().starts_with(SystemColumnNamePrefix) || name.starts_with(SystemColumnNamePrefix)) {
            ValidateSystemColumnSchema(
                columnSchema,
                isTableSorted,
                options);
        }

        ValidateLogicalType(
            TComplexTypeFieldDescriptor(name, columnSchema.LogicalType()),
            TLogicalTypeValidationOptions{
                .DepthLimit = MaxSchemaDepth,
            });

        if (!IsComparable(columnSchema.LogicalType()) &&
            columnSchema.SortOrder() &&
            !columnSchema.IsOfV1Type(ESimpleLogicalValueType::Any))
        {
            THROW_ERROR_EXCEPTION("Key column cannot be of %Qv type",
                *columnSchema.LogicalType());
        }

        if (*DetagLogicalType(columnSchema.LogicalType()) == *SimpleLogicalType(ESimpleLogicalValueType::Any)) {
            THROW_ERROR_EXCEPTION("Column of type %Qlv cannot be required",
                ESimpleLogicalValueType::Any);
        }

        if (columnSchema.Lock()) {
            if (columnSchema.Lock()->empty()) {
                THROW_ERROR_EXCEPTION("Column lock name cannot be empty");
            }
            if (columnSchema.Lock()->size() > MaxColumnLockLength) {
                THROW_ERROR_EXCEPTION("Column lock name is longer than maximum allowed: %v > %v",
                    columnSchema.Lock()->size(),
                    MaxColumnLockLength);
            }
            if (columnSchema.SortOrder()) {
                THROW_ERROR_EXCEPTION("Column lock cannot be set on a key column");
            }
        }

        if (columnSchema.Group()) {
            if (columnSchema.Group()->empty()) {
                THROW_ERROR_EXCEPTION("Column group should either be unset or be non-empty");
            }
            if (columnSchema.Group()->size() > MaxColumnGroupLength) {
                THROW_ERROR_EXCEPTION("Column group name is longer than maximum allowed: %v > %v",
                    columnSchema.Group()->size(),
                    MaxColumnGroupLength);
            }
        }

        ValidateSchemaValueType(columnSchema.GetWireType());
        if (columnSchema.Expression()) {
            auto materialized = columnSchema.Materialized().value_or(true);
            if (materialized && !columnSchema.SortOrder() && isTableDynamic) {
                THROW_ERROR_EXCEPTION("Non-key column cannot be computed in materializable way");
            } else if (!materialized && columnSchema.SortOrder()) {
                THROW_ERROR_EXCEPTION("Key column cannot be computed in non-materializable way");
            }
        }

        if (columnSchema.Aggregate() && columnSchema.SortOrder()) {
            THROW_ERROR_EXCEPTION("Key column cannot be aggregated");
        }

        if (columnSchema.LogicalType()->GetMetatype() == ELogicalMetatype::AggregateState) {
            if (columnSchema.SortOrder()) {
                THROW_ERROR_EXCEPTION("Column with AggregateState type cannot be key column");
            }

            if (columnSchema.Aggregate()) {
                THROW_ERROR_EXCEPTION("Column with AggregateState type cannot be aggregated");
            }
        }

        if (columnSchema.Aggregate()) {
            auto aggregateName = *columnSchema.Aggregate();

            if (auto nested = TryParseNestedAggregate(aggregateName)) {
                if (nested->NestedTableName.empty()) {
                    THROW_ERROR_EXCEPTION("Invalid nested table name for aggregate %Qv",
                        aggregateName);
                }

                GetNestedColumnElementType(columnSchema.LogicalType().Get());

                if (!nested->IsKey) {
                    auto aggregateName = nested->Aggregate;
                    if (!aggregateName.empty() && allowedNestedAggregates.find(aggregateName) == allowedNestedAggregates.end()) {
                        THROW_ERROR_EXCEPTION("Invalid aggregate function %Qv",
                            aggregateName);
                    }
                }
            } else if (allowedAggregates.find(aggregateName) == allowedAggregates.end()) {
                THROW_ERROR_EXCEPTION("Invalid aggregate function %Qv",
                    aggregateName);
            }
        }

        if (columnSchema.Expression() && columnSchema.Required()) {
            THROW_ERROR_EXCEPTION("Computed column cannot be required");
        }

        if (columnSchema.MaxInlineHunkSize()) {
            if (columnSchema.MaxInlineHunkSize() <= 0) {
                THROW_ERROR_EXCEPTION("Max inline hunk size must be positive");
            }
            if (!IsStringLikeType(columnSchema.GetWireType())) {
                THROW_ERROR_EXCEPTION("Max inline hunk size can only be set for string-like columns, not %Qlv",
                    columnSchema.GetWireType());
            }
            if (columnSchema.SortOrder()) {
                THROW_ERROR_EXCEPTION("Max inline hunk size cannot be set for key column");
            }
            if (columnSchema.Aggregate()) {
                THROW_ERROR_EXCEPTION("Max inline hunk size cannot be set for aggregate column");
            }
        }
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Error validating schema of column %v",
            columnSchema.GetDiagnosticNameString())
            .With(ex);
    }
}

void ValidateDynamicTableConstraints(const TTableSchema& schema)
{
    if (!schema.IsStrict()) {
        THROW_ERROR_EXCEPTION("\"strict\" cannot be \"false\" for a dynamic table");
    }

    if (schema.IsSorted() && !schema.IsUniqueKeys()) {
        THROW_ERROR_EXCEPTION("\"unique_keys\" cannot be \"false\" for a sorted dynamic table");
    }

    if (schema.GetKeyColumnCount() == std::ssize(schema.Columns())) {
        THROW_ERROR_EXCEPTION("There must be at least one non-key column");
    }

    ValidateDynamicTableKeyColumnCount(schema.GetKeyColumnCount());

    for (const auto& column : schema.Columns()) {
        try {
            auto logicalType = column.LogicalType();
            if (!IsComparable(logicalType) &&
                column.SortOrder() &&
                !column.IsOfV1Type(ESimpleLogicalValueType::Any))
            {
                THROW_ERROR_EXCEPTION("Dynamic table cannot have key column of type %Qv",
                    *logicalType);
            }
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Error validating column %v in dynamic table schema",
                column.GetDiagnosticNameString())
                .With(ex);
        }
    }
}

//! Validates that there are no duplicates among the column names.
void ValidateColumnUniqueness(const TTableSchema& schema)
{
    THashSet<TStringBuf> columnNames;
    THashSet<TStringBuf> columnStableNames;
    for (const auto& column : schema.Columns()) {
        if (!columnStableNames.insert(column.StableName().Underlying()).second) {
            THROW_ERROR_EXCEPTION("Duplicate column stable name %Qv in table schema",
                column.StableName());
        }
        if (!columnNames.insert(column.Name()).second) {
            THROW_ERROR_EXCEPTION("Duplicate column name %Qv in table schema",
                column.Name());
        }
    }
    for (const auto& deletedColumn : schema.DeletedColumns()) {
        if (!columnStableNames.insert(deletedColumn.StableName().Underlying()).second) {
            THROW_ERROR_EXCEPTION("Duplicate column stable name %Qv in table schema",
                deletedColumn.StableName());
        }
    }
}

void ValidatePivotKey(
    TUnversionedRow pivotKey,
    const TTableSchema& schema,
    TStringBuf keyType,
    bool validateRequired)
{
    if (static_cast<int>(pivotKey.GetCount()) > schema.GetKeyColumnCount()) {
        auto titleKeyType = TString(keyType);
        titleKeyType.to_title();
        THROW_ERROR_EXCEPTION(NTableClient::EErrorCode::SchemaViolation, "%v key must form a prefix of key", titleKeyType);
    }

    for (int index = 0; index < static_cast<int>(pivotKey.GetCount()); ++index) {
        if (pivotKey[index].Type != EValueType::Null && pivotKey[index].Type != schema.Columns()[index].GetWireType()) {
            THROW_ERROR_EXCEPTION(
                NTableClient::EErrorCode::SchemaViolation,
                "Mismatched type of column %v in %v key: expected %Qlv, found %Qlv",
                schema.Columns()[index].GetDiagnosticNameString(),
                keyType,
                schema.Columns()[index].GetWireType(),
                pivotKey[index].Type);
        }
        if (validateRequired && pivotKey[index].Type == EValueType::Null && !schema.Columns()[index].LogicalType()->IsNullable()) {
            THROW_ERROR_EXCEPTION(
                NTableClient::EErrorCode::SchemaViolation,
                "Unexpected null for required column %v in %v key",
                schema.Columns()[index].GetDiagnosticNameString(),
                keyType);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

//! Validates that number of locks doesn't exceed #MaxColumnLockCount.
void ValidateLocks(const TTableSchema& schema)
{
    THashSet<std::string> lockNames;
    YT_VERIFY(lockNames.insert(PrimaryLockName).second);
    for (const auto& column : schema.Columns()) {
        if (column.Lock()) {
            lockNames.insert(*column.Lock());
        }
    }

    if (lockNames.size() > MaxColumnLockCount) {
        THROW_ERROR_EXCEPTION("Too many column locks in table schema: actual %v, limit %v",
            lockNames.size(),
            MaxColumnLockCount);
    }
}

//! Validates that key columns form a prefix of a table schema.
void ValidateKeyColumnsFormPrefix(const TTableSchema& schema)
{
    for (int index = 0; index < schema.GetKeyColumnCount(); ++index) {
        if (!schema.Columns()[index].SortOrder()) {
            THROW_ERROR_EXCEPTION("Key columns must form a prefix of schema");
        }
    }
    // The fact that first GetKeyColumnCount() columns have SortOrder automatically
    // implies that the rest of columns don't have SortOrder, so we don't need to check it.
}

//! Validates |$timestamp| column, if any.
/*!
 *  Validate that:
 *  - |$timestamp| column cannot be a part of key.
 *  - |$timestamp| column can only be present in ordered tables.
 *  - |$timestamp| column has type |uint64|.
 */
void ValidateTimestampColumn(const TTableSchema& schema)
{
    auto* column = schema.FindColumn(TimestampColumnName);
    if (!column) {
        return;
    }

    if (column->SortOrder()) {
        THROW_ERROR_EXCEPTION("Column %Qv cannot be a part of key",
            TimestampColumnName);
    }

    if (!column->IsOfV1Type(ESimpleLogicalValueType::Uint64)) {
        THROW_ERROR_EXCEPTION("Column %Qv must have %Qlv type",
            TimestampColumnName,
            EValueType::Uint64);
    }

    if (schema.IsSorted()) {
        THROW_ERROR_EXCEPTION("Column %Qv cannot appear in a sorted table",
            TimestampColumnName);
    }
}

//! Validates |$ttl| column, if any.
/*!
 *  Validate that:
 *  - |$ttl| column cannot be a part of key.
 *  - |$ttl| column can only be present in sorted tables.
 *  - |$ttl| column has type |uint64|.
 */
void ValidateTtlColumn(const TTableSchema& schema)
{
    auto* column = schema.FindColumn(TtlColumnName);
    if (!column) {
        return;
    }

    if (column->SortOrder()) {
        THROW_ERROR_EXCEPTION("Column %Qv cannot be a part of key",
            TtlColumnName);
    }

    if (!column->IsOfV1Type(ESimpleLogicalValueType::Uint64)) {
        THROW_ERROR_EXCEPTION("Column %Qv must have %Qlv type",
            TtlColumnName,
            EValueType::Uint64);
    }

    if (!schema.IsSorted()) {
        THROW_ERROR_EXCEPTION("Column %Qv cannot appear in an ordered table",
            TtlColumnName);
    }
}

//! Validates |$cumulative_data_weight| column, if any.
/*!
 *  Validate that:
 *  - |$cumulative_data_weight| column cannot be a part of key.
 *  - |$cumulative_data_weight| column can only be present in ordered tables.
 *  - |$cumulative_data_weight| column has type |int64|.
 */
void ValidateCumulativeDataWeightColumn(const TTableSchema& schema)
{
    auto* column = schema.FindColumn(CumulativeDataWeightColumnName);
    if (!column) {
        return;
    }

    if (column->SortOrder()) {
        THROW_ERROR_EXCEPTION(
            "Column %Qv cannot be a part of key",
            CumulativeDataWeightColumnName);
    }

    if (!column->IsOfV1Type(ESimpleLogicalValueType::Int64)) {
        THROW_ERROR_EXCEPTION(
            "Column %Qv must have %Qlv type",
            CumulativeDataWeightColumnName,
            EValueType::Int64);
    }

    if (schema.IsSorted()) {
        THROW_ERROR_EXCEPTION(
            "Column %Qv cannot appear in a sorted table",
            CumulativeDataWeightColumnName);
    }
}

// Validate schema attributes.
void ValidateSchemaAttributes(const TTableSchema& schema)
{
    if (schema.IsUniqueKeys() && schema.GetKeyColumnCount() == 0) {
        THROW_ERROR_EXCEPTION("\"unique_keys\" can only be true if key columns are present");
    }
}

void ValidateTableSchema(
    const TTableSchema& schema,
    bool isTableDynamic,
    const TSchemaValidationOptions& options)
{
    int totalTypeComplexity = 0;
    for (const auto& column : schema.Columns()) {
        ValidateColumnSchema(
            column,
            schema.IsSorted(),
            isTableDynamic,
            options);
        if (!schema.IsStrict() && column.IsRenamed()) {
            THROW_ERROR_EXCEPTION("Renamed column %v in non-strict schema",
                column.GetDiagnosticNameString());
        }
        totalTypeComplexity += column.LogicalType()->GetTypeComplexity();
    }
    if (totalTypeComplexity >= MaxSchemaTotalTypeComplexity) {
        THROW_ERROR_EXCEPTION("Table schema is too complex, reduce number of columns or simplify their types");
    }
    ValidateColumnUniqueness(schema);
    ValidateLocks(schema);
    ValidateKeyColumnsFormPrefix(schema);
    ValidateTimestampColumn(schema);
    ValidateTtlColumn(schema);
    ValidateCumulativeDataWeightColumn(schema);
    ValidateSchemaAttributes(schema);
    if (isTableDynamic) {
        ValidateDynamicTableConstraints(schema);
    }

    // Validate nested table names.
    std::vector<TStringBuf> definedNestedTableNames;
    std::vector<TStringBuf> usedNestedTableNames;

    for (const auto& columnSchema : schema.Columns()) {
        if (columnSchema.Aggregate()) {
            const auto& aggregateName = *columnSchema.Aggregate();

            if (auto nested = TryParseNestedAggregate(aggregateName)) {
                // Already validated.
                YT_VERIFY(!nested->NestedTableName.empty());

                if (nested->IsKey) {
                    definedNestedTableNames.push_back(nested->NestedTableName);
                } else {
                    usedNestedTableNames.push_back(nested->NestedTableName);
                }
            }
        }
    }

    std::sort(definedNestedTableNames.begin(), definedNestedTableNames.end());
    definedNestedTableNames.erase(
        std::unique(definedNestedTableNames.begin(), definedNestedTableNames.end()),
        definedNestedTableNames.end());

    std::sort(usedNestedTableNames.begin(), usedNestedTableNames.end());
    usedNestedTableNames.erase(
        std::unique(usedNestedTableNames.begin(), usedNestedTableNames.end()),
        usedNestedTableNames.end());

    for (auto nestedName : usedNestedTableNames) {
        if (!std::binary_search(definedNestedTableNames.begin(), definedNestedTableNames.end(), nestedName)) {
            THROW_ERROR_EXCEPTION("No key columns for nested table %Qv",
                nestedName);
        }
    }
}

void ValidateNoDescendingSortOrder(const TTableSchema& schema)
{
    for (const auto& column : schema.Columns()) {
        if (column.SortOrder() == ESortOrder::Descending) {
            THROW_ERROR_EXCEPTION(
                NTableClient::EErrorCode::InvalidSchemaValue,
                "Descending sort order is not available in this context yet")
                .With("column_name", column.Name());
        }
    }
}

void ValidateNoDescendingSortOrder(
    const std::vector<ESortOrder>& sortOrders,
    const TKeyColumns& keyColumns)
{
    YT_VERIFY(keyColumns.size() == sortOrders.size());

    for (int index = 0; index < std::ssize(sortOrders); ++index) {
        auto sortOrder = sortOrders[index];
        const auto& column = keyColumns[index];
        if (sortOrder == ESortOrder::Descending) {
            THROW_ERROR_EXCEPTION(
                NTableClient::EErrorCode::InvalidSchemaValue,
                "Descending sort order is not available in this context yet")
                .With("column_name", column);
        }
    }
}

void ValidateNoRenamedColumns(const TTableSchema& schema)
{
    for (const auto& column : schema.Columns()) {
        if (column.IsRenamed()) {
            THROW_ERROR_EXCEPTION(
                NTableClient::EErrorCode::InvalidSchemaValue,
                "Table column renaming is not available yet")
                .With("renamed_column", column.GetDiagnosticNameString());
        }
    }
}

void ValidateNoAggregateStateType(const TTableSchema& schema)
{
    for (const auto& column : schema.Columns()) {
        if (HasAggregateStateType(column.LogicalType())) {
            THROW_ERROR_EXCEPTION(
                NTableClient::EErrorCode::InvalidSchemaValue,
                "AggregateState type is not available yet")
                .With("column_name", column.GetDiagnosticNameString());
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

THashMap<std::string, int> GetLocksMapping(
    const NTableClient::TTableSchema& schema,
    bool fullAtomicity,
    std::vector<int>* columnIndexToLockIndex,
    std::vector<std::string>* lockIndexToName)
{
    if (columnIndexToLockIndex) {
        // Assign dummy lock indexes to key components.
        columnIndexToLockIndex->assign(schema.Columns().size(), -1);
    }

    if (lockIndexToName) {
        lockIndexToName->push_back(PrimaryLockName);
    }

    THashMap<std::string, int> groupToIndex;
    if (fullAtomicity) {
        // Assign lock indexes to data components.
        for (int index = schema.GetKeyColumnCount(); index < std::ssize(schema.Columns()); ++index) {
            const auto& columnSchema = schema.Columns()[index];
            int lockIndex = PrimaryLockIndex;

            if (columnSchema.Lock()) {
                auto emplaced = groupToIndex.emplace(*columnSchema.Lock(), groupToIndex.size() + 1);
                if (emplaced.second && lockIndexToName) {
                    lockIndexToName->push_back(*columnSchema.Lock());
                }
                lockIndex = emplaced.first->second;
            }

            if (columnIndexToLockIndex) {
                (*columnIndexToLockIndex)[index] = lockIndex;
            }
        }
    } else if (columnIndexToLockIndex) {
        // No locking supported for non-atomic tablets, however we still need the primary
        // lock descriptor to maintain last commit timestamps.
        for (int index = schema.GetKeyColumnCount(); index < std::ssize(schema.Columns()); ++index) {
            (*columnIndexToLockIndex)[index] = PrimaryLockIndex;
        }
    }
    return groupToIndex;
}

TLockMask GetLockMask(
    const NTableClient::TTableSchema& schema,
    bool fullAtomicity,
    const std::vector<std::string>& locks,
    ELockType lockType)
{
    auto groupToIndex = GetLocksMapping(schema, fullAtomicity);

    TLockMask lockMask;
    for (const auto& lock : locks) {
        auto it = groupToIndex.find(lock);
        if (it != groupToIndex.end()) {
            lockMask.Set(it->second, lockType);
        } else {
            THROW_ERROR_EXCEPTION("Lock group %Qv not found in schema", lock);
        }
    }
    return lockMask;
}

////////////////////////////////////////////////////////////////////////////////

namespace NProto {

using NYT::ToProto;
using NYT::FromProto;

void ToProto(TKeyColumnsExt* protoKeyColumns, const TKeyColumns& keyColumns)
{
    ToProto(protoKeyColumns->mutable_names(), keyColumns);
}

void FromProto(TKeyColumns* keyColumns, const TKeyColumnsExt& protoKeyColumns)
{
    *keyColumns = FromProto<TKeyColumns>(protoKeyColumns.names());
}

void ToProto(TColumnFilter* protoColumnFilter, const NTableClient::TColumnFilter& columnFilter)
{
    if (!columnFilter.IsUniversal()) {
        for (auto index : columnFilter.GetIndexes()) {
            protoColumnFilter->add_indexes(index);
        }
    }
}

void FromProto(NTableClient::TColumnFilter* columnFilter, const TColumnFilter& protoColumnFilter)
{
    *columnFilter = protoColumnFilter.indexes().empty()
        ? NTableClient::TColumnFilter()
        : NTableClient::TColumnFilter(FromProto<NTableClient::TColumnFilter::TIndexes>(protoColumnFilter.indexes()));
}

} // namespace NProto

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableClient

size_t THash<NYT::NTableClient::TColumnStableName>::operator()(const NYT::NTableClient::TColumnStableName& stableName) const
{
    return THash<std::string>()(stableName.Underlying());
}

size_t THash<NYT::NTableClient::TColumnSchema>::operator()(const NYT::NTableClient::TColumnSchema& columnSchema) const
{
    return MultiHash(
        columnSchema.StableName(),
        columnSchema.Name(),
        *columnSchema.LogicalType(),
        columnSchema.SortOrder(),
        columnSchema.Lock(),
        columnSchema.Expression(),
        columnSchema.Materialized(),
        columnSchema.Aggregate(),
        columnSchema.Group(),
        columnSchema.MaxInlineHunkSize());
}

size_t THash<NYT::NTableClient::TDeletedColumn>::operator()(const NYT::NTableClient::TDeletedColumn& columnSchema) const
{
    return THash<NYT::NTableClient::TColumnStableName>()(columnSchema.StableName());
}

size_t THash<NYT::NTableClient::TTableSchema>::operator()(const NYT::NTableClient::TTableSchema& tableSchema) const
{
    size_t result = CombineHashes(THash<bool>()(tableSchema.IsUniqueKeys()), THash<bool>()(tableSchema.IsStrict()));
    if (tableSchema.HasNontrivialSchemaModification()) {
        result = CombineHashes(
            result,
            THash<NYT::NTableClient::ETableSchemaModification>()(tableSchema.GetSchemaModification()));
    }
    for (const auto& columnSchema : tableSchema.Columns()) {
        result = CombineHashes(result, THash<NYT::NTableClient::TColumnSchema>()(columnSchema));
    }
    for (const auto& deletedColumnSchema : tableSchema.DeletedColumns()) {
        result = CombineHashes(result, THash<NYT::NTableClient::TDeletedColumn>()(
            deletedColumnSchema));
    }
    return result;
}
