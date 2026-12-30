#include "process_columns.h"

#include <ydb/core/formats/arrow/common/adapter.h>

#include <ydb/library/formats/arrow/modifier/schema.h>
#include <ydb/library/formats/arrow/modifier/subset.h>

#include <util/string/join.h>
#include <ydb/library/conclusion/verify/verify.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::ARROW_HELPER

namespace NKikimr::NArrow {

namespace {

template <class T>
class TColumnNameAccessor {
public:
    static const std::string& GetFieldName(const T& val) {
        return val;
    }
    static TString DebugString(const std::vector<T>& items) {
        return JoinSeq(",", items);
    }
};

template <>
class TColumnNameAccessor<std::shared_ptr<arrow::Field>> {
public:
    static const std::string& GetFieldName(const std::shared_ptr<arrow::Field>& val) {
        return val->name();
    }
    static TString DebugString(const std::vector<std::shared_ptr<arrow::Field>>& items) {
        TStringBuilder sb;
        for (auto&& i : items) {
            sb << i->name() << ",";
        }
        return sb;
    }
};

template <class TDataContainer, class TStringContainer>
std::shared_ptr<TDataContainer> ExtractColumnsValidateImpl(
    const std::shared_ptr<TDataContainer>& srcBatch, const std::vector<TStringContainer>& columnNames) {
    std::vector<std::shared_ptr<arrow::Field>> fields;
    fields.reserve(columnNames.size());
    std::vector<std::shared_ptr<typename NAdapter::TDataBuilderPolicy<TDataContainer>::TColumn>> columns;
    columns.reserve(columnNames.size());

    auto srcSchema = srcBatch->schema();
    for (auto& name : columnNames) {
        const int pos = srcSchema->GetFieldIndex(TColumnNameAccessor<TStringContainer>::GetFieldName(name));
        if (Y_LIKELY(pos > -1)) {
            fields.push_back(srcSchema->field(pos));
            columns.push_back(srcBatch->column(pos));
        }
    }

    return NAdapter::TDataBuilderPolicy<TDataContainer>::Build(std::move(fields), std::move(columns), srcBatch->num_rows());
}

template <class TDataContainer, class TSchemaImpl>
TConclusion<std::shared_ptr<TDataContainer>> AdaptColumnsImpl(
    const std::shared_ptr<TDataContainer>& srcBatch, const std::shared_ptr<TSchemaImpl>& dstSchema, TSchemaSubset* subset) {
<<<<<<< HEAD
    AFL_VERIFY(srcBatch);
    AFL_VERIFY(dstSchema);
=======
    YDB_LOG_VERIFY_OR_THROW(srcBatch);
    YDB_LOG_VERIFY_OR_THROW(dstSchema);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    std::vector<std::shared_ptr<typename NAdapter::TDataBuilderPolicy<TDataContainer>::TColumn>> columns;
    columns.reserve(dstSchema->num_fields());
    std::vector<std::shared_ptr<arrow::Field>> fields;
    fields.reserve(dstSchema->num_fields());
    std::set<ui32> fieldIdx;
    ui32 idx = 0;
    for (auto& field : dstSchema->fields()) {
        const int index = srcBatch->schema()->GetFieldIndex(field->name());
        if (index > -1) {
            if (subset) {
                fieldIdx.emplace(idx);
            }
            columns.push_back(srcBatch->column(index));
            fields.emplace_back(field);
            auto srcField = srcBatch->schema()->field(index);
            if (!field->type()->Equals(srcField->type())) {
                YDB_LOG_ERROR("",
                    {"event", "cannot_use_incoming_batch"},
                    {"reason", "invalid_column_type"},
                    {"column", field->name()},
                    {"columnType", field->ToString(true)},
                    {"incomingType", srcField->ToString(true)});
                return TConclusionStatus::Fail("incompatible column types");
            }
        } else if (!subset) {
            YDB_LOG_ERROR("",
                {"event", "not_found_column"},
                {"column", field->name()},
                {"columnType", field->type()->ToString()},
                {"columns", JoinSeq(",", srcBatch->schema()->field_names())});
            return TConclusionStatus::Fail("not found column '" + field->name() + "'");
        }
        ++idx;
    }
    if (subset) {
        *subset = TSchemaSubset(fieldIdx, dstSchema->num_fields());
    }
    return NAdapter::TDataBuilderPolicy<TDataContainer>::Build(std::make_shared<arrow::Schema>(fields), std::move(columns), srcBatch->num_rows());
}

template <class TDataContainer, class TStringContainer>
std::shared_ptr<TDataContainer> ExtractImpl(const TColumnOperator::EAbsentFieldPolicy& policy,
    const std::shared_ptr<TDataContainer>& incoming, const std::vector<TStringContainer>& columnNames) {
<<<<<<< HEAD
    AFL_VERIFY(incoming);
    AFL_VERIFY(columnNames.size());
    auto result = ExtractColumnsValidateImpl(incoming, columnNames);
    switch (policy) {
        case TColumnOperator::EAbsentFieldPolicy::Verify:
            AFL_VERIFY((ui32)result->num_columns() == columnNames.size())("schema", incoming->schema()->ToString())(
                                                          "required", TColumnNameAccessor<TStringContainer>::DebugString(columnNames));
=======
    YDB_LOG_VERIFY_OR_THROW(incoming);
    YDB_LOG_VERIFY_OR_THROW(columnNames.size());
    auto result = ExtractColumnsValidateImpl(incoming, columnNames);
    switch (policy) {
        case TColumnOperator::EAbsentFieldPolicy::Verify:
            YDB_LOG_VERIFY_OR_THROW((ui32)result->num_columns() == columnNames.size(),
                {"schema", incoming->schema()->ToString()},
                {"required", TColumnNameAccessor<TStringContainer>::DebugString(columnNames)});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            break;
        case TColumnOperator::EAbsentFieldPolicy::Error:
            if ((ui32)result->num_columns() != columnNames.size()) {
                return nullptr;
            }
            break;
        case TColumnOperator::EAbsentFieldPolicy::Skip:
            break;
    }
    return result;
}

template <class TDataContainer, class TStringType>
TConclusion<std::shared_ptr<TDataContainer>> ReorderImpl(
    const std::shared_ptr<TDataContainer>& incoming, const std::vector<TStringType>& columnNames) {
<<<<<<< HEAD
    AFL_VERIFY(!!incoming);
    AFL_VERIFY(columnNames.size());
=======
    YDB_LOG_VERIFY_OR_THROW(!!incoming);
    YDB_LOG_VERIFY_OR_THROW(columnNames.size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    if ((ui32)incoming->num_columns() < columnNames.size()) {
        return TConclusionStatus::Fail("not enough columns for exact reordering");
    }
    if ((ui32)incoming->num_columns() > columnNames.size()) {
        return TConclusionStatus::Fail("need extraction before reorder call");
    }
    auto result = ExtractColumnsValidateImpl(incoming, columnNames);
<<<<<<< HEAD
    AFL_VERIFY(result);
=======
    YDB_LOG_VERIFY_OR_THROW(result);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    if ((ui32)result->num_columns() != columnNames.size()) {
        return TConclusionStatus::Fail("not enough fields for exact reordering");
    }
    return result;
}

}   // namespace

TOrderedColumnIndexesImpl::TOrderedColumnIndexesImpl(const std::vector<ui32>& columnIndexes)
    : ColumnIndexes(columnIndexes) {
    for (ui32 i = 0; i + 1 < columnIndexes.size(); ++i) {
<<<<<<< HEAD
        AFL_VERIFY(ColumnIndexes[i] < ColumnIndexes[i + 1]);
=======
        YDB_LOG_VERIFY_OR_THROW(ColumnIndexes[i] < ColumnIndexes[i + 1]);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
}

TOrderedColumnIndexesImpl::TOrderedColumnIndexesImpl(std::vector<ui32>&& columnIndexes)
    : ColumnIndexes(std::move(columnIndexes)) {
    for (ui32 i = 0; i + 1 < ColumnIndexes.size(); ++i) {
<<<<<<< HEAD
        AFL_VERIFY(ColumnIndexes[i] < ColumnIndexes[i + 1]);
=======
        YDB_LOG_VERIFY_OR_THROW(ColumnIndexes[i] < ColumnIndexes[i + 1]);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
}

TOrderedColumnIndexesImpl::TOrderedColumnIndexesImpl(const ui32 columnsCount) {
    ColumnIndexes.reserve(columnsCount);
    for (ui32 i = 0; i < columnsCount; ++i) {
        ColumnIndexes.emplace_back(i);
    }
}

std::shared_ptr<arrow::RecordBatch> TColumnOperator::Extract(
    const std::shared_ptr<arrow::RecordBatch>& incoming, const std::vector<std::string>& columnNames) {
    return ExtractImpl(AbsentColumnPolicy, incoming, columnNames);
}

std::shared_ptr<arrow::Table> TColumnOperator::Extract(
    const std::shared_ptr<arrow::Table>& incoming, const std::vector<std::string>& columnNames) {
    return ExtractImpl(AbsentColumnPolicy, incoming, columnNames);
}

std::shared_ptr<arrow::Table> TColumnOperator::Extract(
    const std::shared_ptr<arrow::Table>& incoming, const std::vector<std::shared_ptr<arrow::Field>>& columns) {
    return ExtractImpl(AbsentColumnPolicy, incoming, columns);
}

std::shared_ptr<arrow::RecordBatch> TColumnOperator::Extract(
    const std::shared_ptr<arrow::RecordBatch>& incoming, const std::vector<std::shared_ptr<arrow::Field>>& columns) {
    return ExtractImpl(AbsentColumnPolicy, incoming, columns);
}

std::shared_ptr<arrow::RecordBatch> TColumnOperator::Extract(
    const std::shared_ptr<arrow::RecordBatch>& incoming, const std::vector<TString>& columnNames) {
    return ExtractImpl(AbsentColumnPolicy, incoming, columnNames);
}

std::shared_ptr<arrow::Table> TColumnOperator::Extract(const std::shared_ptr<arrow::Table>& incoming, const std::vector<TString>& columnNames) {
    return ExtractImpl(AbsentColumnPolicy, incoming, columnNames);
}

NKikimr::TConclusion<std::shared_ptr<arrow::RecordBatch>> TColumnOperator::Adapt(
    const std::shared_ptr<arrow::RecordBatch>& incoming, const std::shared_ptr<arrow::Schema>& dstSchema, TSchemaSubset* subset) {
    return AdaptColumnsImpl(incoming, dstSchema, subset);
}

NKikimr::TConclusion<std::shared_ptr<arrow::Table>> TColumnOperator::Adapt(
    const std::shared_ptr<arrow::Table>& incoming, const std::shared_ptr<arrow::Schema>& dstSchema, TSchemaSubset* subset) {
    return AdaptColumnsImpl(incoming, dstSchema, subset);
}

NKikimr::TConclusion<std::shared_ptr<arrow::RecordBatch>> TColumnOperator::Adapt(
    const std::shared_ptr<arrow::RecordBatch>& incoming, const std::shared_ptr<NArrow::TSchemaLite>& dstSchema, TSchemaSubset* subset) {
    return AdaptColumnsImpl(incoming, dstSchema, subset);
}

NKikimr::TConclusion<std::shared_ptr<arrow::Table>> TColumnOperator::Adapt(
    const std::shared_ptr<arrow::Table>& incoming, const std::shared_ptr<NArrow::TSchemaLite>& dstSchema, TSchemaSubset* subset) {
    return AdaptColumnsImpl(incoming, dstSchema, subset);
}

NKikimr::TConclusion<std::shared_ptr<arrow::RecordBatch>> TColumnOperator::Reorder(
    const std::shared_ptr<arrow::RecordBatch>& incoming, const std::vector<std::string>& columnNames) {
    return ReorderImpl(incoming, columnNames);
}

NKikimr::TConclusion<std::shared_ptr<arrow::Table>> TColumnOperator::Reorder(
    const std::shared_ptr<arrow::Table>& incoming, const std::vector<std::string>& columnNames) {
    return ReorderImpl(incoming, columnNames);
}

NKikimr::TConclusion<std::shared_ptr<arrow::RecordBatch>> TColumnOperator::Reorder(
    const std::shared_ptr<arrow::RecordBatch>& incoming, const std::vector<TString>& columnNames) {
    return ReorderImpl(incoming, columnNames);
}

NKikimr::TConclusion<std::shared_ptr<arrow::Table>> TColumnOperator::Reorder(
    const std::shared_ptr<arrow::Table>& incoming, const std::vector<TString>& columnNames) {
    return ReorderImpl(incoming, columnNames);
}
namespace {
template <class TDataContainer>
TConclusion<TSchemaSubset> BuildSequentialSubsetImpl(const std::shared_ptr<TDataContainer>& srcBatch, const TSchemaLiteView& dstSchema,
    const TColumnOperator::ECheckFieldTypesPolicy checkFieldTypesPolicy) {
    AFL_VERIFY(srcBatch);
    if (dstSchema.num_fields() < srcBatch->schema()->num_fields()) {
        YDB_LOG_ERROR("",
            {"event", "incorrect columns set: destination must been wider than source"},
            {"source", srcBatch->schema()->ToString()},
            {"destination", dstSchema});
        return TConclusionStatus::Fail("incorrect columns set: destination must been wider than source");
    }
    std::set<ui32> fieldIdx;
    auto itSrc = srcBatch->schema()->fields().begin();
    auto itDst = dstSchema.begin();
    while (itSrc != srcBatch->schema()->fields().end() && itDst != dstSchema.end()) {
        if ((*itSrc)->name() != (*itDst)->name()) {
            ++itDst;
        } else {
            fieldIdx.emplace(itDst - dstSchema.begin());
            if (checkFieldTypesPolicy != TColumnOperator::ECheckFieldTypesPolicy::Ignore && (*itDst)->Equals(*itSrc)) {
                switch (checkFieldTypesPolicy) {
                    case TColumnOperator::ECheckFieldTypesPolicy::Error: {
                        YDB_LOG_ERROR("",
                            {"event", "cannot_use_incoming_batch"},
                            {"reason", "invalid_column_type"},
                            {"columnType", (*itDst)->ToString(true)},
                            {"incomingType", (*itSrc)->ToString(true)});
                        return TConclusionStatus::Fail("incompatible column types");
                    }
                    case TColumnOperator::ECheckFieldTypesPolicy::Verify: {
                        AFL_VERIFY(false)("event", "cannot_use_incoming_batch")("reason", "invalid_column_type")(
                            "column_type", (*itDst)->ToString(true))("incoming_type", (*itSrc)->ToString(true));
                    }
                    case TColumnOperator::ECheckFieldTypesPolicy::Ignore:
                        AFL_VERIFY(false);
                }
            }

            ++itDst;
            ++itSrc;
        }
    }
    if (itDst == dstSchema.end() && itSrc != srcBatch->schema()->fields().end()) {
        YDB_LOG_ERROR("",
            {"event", "incorrect columns order in source set"},
            {"source", srcBatch->schema()->ToString()},
            {"destination", dstSchema});
        return TConclusionStatus::Fail("incorrect columns order in source set");
    }
    return TSchemaSubset(fieldIdx, dstSchema.num_fields());
}
}   // namespace

TConclusion<TSchemaSubset> TColumnOperator::BuildSequentialSubset(
    const std::shared_ptr<arrow::RecordBatch>& incoming, const NArrow::TSchemaLiteView& dstSchema) {
    return BuildSequentialSubsetImpl(incoming, dstSchema, DifferentColumnTypesPolicy);
}
namespace {
template <class TDataContainer>
TConclusion<TContainerWithIndexes<TDataContainer>> AdaptIncomingToDestinationExtImpl(const std::shared_ptr<TDataContainer>& incoming,
    const TSchemaLiteView& dstSchema, const std::function<TConclusionStatus(const ui32, const i32)>& checker,
    const std::function<i32(const std::string&)>& nameResolver, const TColumnOperator::ECheckFieldTypesPolicy differentColumnTypesPolicy,
    const TColumnOperator::EAbsentFieldPolicy absentColumnPolicy) {
    struct TFieldData {
        ui32 Index;
        std::shared_ptr<typename NAdapter::TDataBuilderPolicy<TDataContainer>::TColumn> Column;
        bool operator<(const TFieldData& item) const {
            return Index < item.Index;
        }
    };
<<<<<<< HEAD
    AFL_VERIFY(incoming);
=======
    YDB_LOG_VERIFY_OR_THROW(incoming);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    std::vector<TFieldData> resultColumns;
    resultColumns.reserve(incoming->num_columns());
    ui32 idx = 0;
    for (auto& srcField : incoming->schema()->fields()) {
        const int dstIndex = nameResolver(srcField->name());
        if (dstIndex > -1) {
            const auto& dstField = dstSchema.GetFieldByIndexVerified(dstIndex);
            switch (differentColumnTypesPolicy) {
                case TColumnOperator::ECheckFieldTypesPolicy::Verify:
<<<<<<< HEAD
                    AFL_VERIFY(dstField->type()->Equals(srcField->type()))("event", "cannot_use_incoming_batch")("reason", "invalid_column_type")(
                        "dst_column", dstField->ToString(true))("src_column", srcField->ToString(true));
=======
                    YDB_LOG_VERIFY_OR_THROW(dstField->type()->Equals(srcField->type()),
                        {"event", "cannot_use_incoming_batch"},
                        {"reason", "invalid_column_type"},
                        {"dstColumn", dstField->ToString(true)},
                        {"srcColumn", srcField->ToString(true)});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                    break;
                case TColumnOperator::ECheckFieldTypesPolicy::Error:
                    if (!dstField->type()->Equals(srcField->type())) {
                        YDB_LOG_ERROR("",
                            {"event", "cannot_use_incoming_batch"},
                            {"reason", "invalid_column_type"},
                            {"dstColumn", dstField->type()->ToString()},
                            {"srcColumn", srcField->type()->ToString()},
                            {"name", srcField->name()});
                        return TConclusionStatus::Fail("incompatible column types for '" + dstField->name() + "'");
                    }
                    break;
                case TColumnOperator::ECheckFieldTypesPolicy::Ignore:
                    break;
            }
            auto resultCheck = checker(idx, dstIndex);
            if (resultCheck.IsFail()) {
                return resultCheck;
            }
            resultColumns.emplace_back(TFieldData{ .Index = (ui32)dstIndex, .Column = incoming->column(idx) });
        } else if (absentColumnPolicy == TColumnOperator::EAbsentFieldPolicy::Skip) {
        } else if (absentColumnPolicy == TColumnOperator::EAbsentFieldPolicy::Verify) {
<<<<<<< HEAD
            AFL_VERIFY(false)("event", "cannot_use_incoming_batch")("reason", "absent_field")("dst_column", srcField->ToString(true));
=======
            YDB_LOG_VERIFY_OR_THROW(false,
                {"event", "cannot_use_incoming_batch"},
                {"reason", "absent_field"},
                {"dstColumn", srcField->ToString(true)});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        } else if (absentColumnPolicy == TColumnOperator::EAbsentFieldPolicy::Error) {
            YDB_LOG_ERROR("",
                {"event", "cannot_use_incoming_batch"},
                {"reason", "absent_field"},
                {"dstColumn", srcField->ToString(true)});
            return TConclusionStatus::Fail("not found column '" + srcField->name() + "'");
        } else {
<<<<<<< HEAD
            AFL_VERIFY(false);
=======
            YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
        ++idx;
    }
    if (resultColumns.empty()) {
        return TConclusionStatus::Fail("not found any column");
    }
    std::sort(resultColumns.begin(), resultColumns.end());
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<typename NAdapter::TDataBuilderPolicy<TDataContainer>::TColumn>> columns;
    columns.reserve(resultColumns.size());
    fields.reserve(resultColumns.size());
    std::vector<ui32> indexes;
    for (auto&& i : resultColumns) {
        fields.emplace_back(dstSchema.field(i.Index));
        columns.emplace_back(i.Column);
        indexes.emplace_back(i.Index);
    }
    return TContainerWithIndexes<TDataContainer>(indexes,
        NAdapter::TDataBuilderPolicy<TDataContainer>::Build(std::make_shared<arrow::Schema>(fields), std::move(columns), incoming->num_rows()));
}
}   // namespace
TConclusion<TContainerWithIndexes<arrow::RecordBatch>> TColumnOperator::AdaptIncomingToDestinationExt(
    const std::shared_ptr<arrow::RecordBatch>& incoming, const TSchemaLiteView& dstSchema,
    const std::function<TConclusionStatus(const ui32, const i32)>& checker, const std::function<i32(const std::string&)>& nameResolver) const {
    return AdaptIncomingToDestinationExtImpl(incoming, dstSchema, checker, nameResolver, DifferentColumnTypesPolicy, AbsentColumnPolicy);
}

}   // namespace NKikimr::NArrow
