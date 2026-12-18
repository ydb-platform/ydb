#include "container.h"

#include <ydb/core/formats/arrow/accessor/plain/accessor.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/formats/arrow/common/vector_operations.h>
#include <ydb/library/formats/arrow/simple_arrays_cache.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow {

TConclusionStatus TGeneralContainer::MergeColumnsStrictly(const TGeneralContainer& container) {
    if (!container.RecordsCount) {
        return TConclusionStatus::Success();
    }
    if (!RecordsCount) {
        RecordsCount = container.RecordsCount;
    }
    if (*RecordsCount != *container.RecordsCount) {
        return TConclusionStatus::Fail(TStringBuilder()
                                       << "inconsistency records count in additional container: " << container.GetSchema()->ToString()
                                       << ". expected: " << RecordsCount << ", reality: " << container.GetRecordsCount());
    }
    for (i32 i = 0; i < container.Schema->num_fields(); ++i) {
        auto addFieldResult = AddField(container.Schema->field(i), container.Columns[i]);
        if (addFieldResult.IsFail()) {
            return addFieldResult;
        }
    }
    return TConclusionStatus::Success();
}

TConclusionStatus TGeneralContainer::AddField(const std::shared_ptr<arrow::Field>& f, const std::shared_ptr<NAccessor::IChunkedArray>& data) {
<<<<<<< HEAD
    AFL_VERIFY(f);
    AFL_VERIFY(data);
=======
    YDB_LOG_VERIFY_OR_THROW(f);
    YDB_LOG_VERIFY_OR_THROW(data);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    if (RecordsCount && data->GetRecordsCount() != *RecordsCount) {
        return TConclusionStatus::Fail(TStringBuilder() << "inconsistency records count in new column: " << f->name()
                                                        << ". expected: " << RecordsCount << ", reality: " << data->GetRecordsCount());
    }
    if (!data->GetDataType()->Equals(f->type())) {
        return TConclusionStatus::Fail(
            "schema and data type are not equals: " + data->GetDataType()->ToString() + " vs " + f->type()->ToString());
    }
    {
        auto conclusion = Schema->AddField(f);
        if (conclusion.IsFail()) {
            return conclusion;
        }
    }
    RecordsCount = data->GetRecordsCount();
    Columns.emplace_back(data);
    return TConclusionStatus::Success();
}

TConclusionStatus TGeneralContainer::AddField(const std::shared_ptr<arrow::Field>& f, const std::shared_ptr<arrow::ChunkedArray>& data) {
    return AddField(f, std::make_shared<NAccessor::TTrivialChunkedArray>(data));
}

TConclusionStatus TGeneralContainer::AddField(const std::shared_ptr<arrow::Field>& f, const std::shared_ptr<arrow::Array>& data) {
    return AddField(f, std::make_shared<NAccessor::TTrivialArray>(data));
}

void TGeneralContainer::DeleteFieldsByIndex(const std::vector<ui32>& idxs) {
    Schema->DeleteFieldsByIndex(idxs);
    NUtil::EraseItems(Columns, idxs);
}

void TGeneralContainer::Initialize() {
    std::optional<ui64> recordsCount;
    if (Schema->num_fields() == 0) {
        recordsCount = 0;
    }
<<<<<<< HEAD
    AFL_VERIFY(Schema->num_fields() == (i32)Columns.size())("schema", Schema->num_fields())("columns", Columns.size());
    for (i32 i = 0; i < Schema->num_fields(); ++i) {
        AFL_VERIFY(Columns[i]);
        AFL_VERIFY(Schema->field(i)->type()->Equals(Columns[i]->GetDataType()));
        if (!recordsCount) {
            recordsCount = Columns[i]->GetRecordsCount();
        } else {
            AFL_VERIFY(*recordsCount == Columns[i]->GetRecordsCount())
            ("event", "inconsistency_records_count")("expect", *recordsCount)("real", Columns[i]->GetRecordsCount())(
                "field_name", Schema->field(i)->name());
        }
    }
    AFL_VERIFY(recordsCount);
    AFL_VERIFY(!RecordsCount || *RecordsCount == *recordsCount);
=======
    YDB_LOG_VERIFY_OR_THROW(Schema->num_fields() == (i32)Columns.size(),
        {"schema", Schema->num_fields()},
        {"columns", Columns.size()});
    for (i32 i = 0; i < Schema->num_fields(); ++i) {
        YDB_LOG_VERIFY_OR_THROW(Columns[i]);
        YDB_LOG_VERIFY_OR_THROW(Schema->field(i)->type()->Equals(Columns[i]->GetDataType()));
        if (!recordsCount) {
            recordsCount = Columns[i]->GetRecordsCount();
        } else {
            YDB_LOG_VERIFY_OR_THROW(*recordsCount == Columns[i]->GetRecordsCount(),
                {"event", "inconsistency_records_count"},
                {"expect", *recordsCount},
                {"real", Columns[i]->GetRecordsCount()},
                {"fieldName", Schema->field(i)->name()});
        }
    }
    YDB_LOG_VERIFY_OR_THROW(recordsCount);
    YDB_LOG_VERIFY_OR_THROW(!RecordsCount || *RecordsCount == *recordsCount);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    RecordsCount = *recordsCount;
}

TGeneralContainer::TGeneralContainer(
    const std::vector<std::shared_ptr<arrow::Field>>& fields, std::vector<std::shared_ptr<NAccessor::IChunkedArray>>&& columns)
    : Schema(std::make_shared<NModifier::TSchema>(fields))
    , Columns(std::move(columns)) {
    Initialize();
}

TGeneralContainer::TGeneralContainer(
    const std::shared_ptr<NModifier::TSchema>& schema, std::vector<std::shared_ptr<NAccessor::IChunkedArray>>&& columns)
    : Schema(std::make_shared<NModifier::TSchema>(schema))
    , Columns(std::move(columns)) {
    Initialize();
}

TGeneralContainer::TGeneralContainer(
    const std::shared_ptr<arrow::Schema>& schema, std::vector<std::shared_ptr<NAccessor::IChunkedArray>>&& columns)
    : Schema(std::make_shared<NModifier::TSchema>(schema))
    , Columns(std::move(columns)) {
    Initialize();
}

TGeneralContainer::TGeneralContainer(const std::shared_ptr<arrow::Table>& table)
    : RecordsCount(TValidator::CheckNotNull(table)->num_rows())
    , Schema(std::make_shared<NModifier::TSchema>(TValidator::CheckNotNull(table)->schema())) {
<<<<<<< HEAD
    AFL_VERIFY(table);
=======
    YDB_LOG_VERIFY_OR_THROW(table);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    for (auto&& i : table->columns()) {
        if (i->num_chunks() == 1) {
            Columns.emplace_back(std::make_shared<NAccessor::TTrivialArray>(i->chunk(0)));
        } else {
            Columns.emplace_back(std::make_shared<NAccessor::TTrivialChunkedArray>(i));
        }
    }
    Initialize();
}

TGeneralContainer::TGeneralContainer(const std::shared_ptr<arrow::RecordBatch>& table)
    : RecordsCount(TValidator::CheckNotNull(table)->num_rows())
    , Schema(std::make_shared<NModifier::TSchema>(TValidator::CheckNotNull(table)->schema())) {
<<<<<<< HEAD
    AFL_VERIFY(table);
=======
    YDB_LOG_VERIFY_OR_THROW(table);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    for (auto&& i : table->columns()) {
        Columns.emplace_back(std::make_shared<NAccessor::TTrivialArray>(i));
    }
    Initialize();
}

TGeneralContainer::TGeneralContainer(const ui32 recordsCount)
    : RecordsCount(recordsCount)
    , Schema(std::make_shared<NModifier::TSchema>()) {
}

std::shared_ptr<NAccessor::IChunkedArray> TGeneralContainer::GetAccessorByNameVerified(const std::string& fieldId) const {
    auto result = GetAccessorByNameOptional(fieldId);
<<<<<<< HEAD
    AFL_VERIFY(result)("event", "cannot_find_accessor_in_general_container")("field_id", fieldId)("schema", Schema->ToString());
=======
    YDB_LOG_VERIFY_OR_THROW(result,
        {"event", "cannot_find_accessor_in_general_container"},
        {"fieldId", fieldId},
        {"schema", Schema->ToString()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return result;
}

std::shared_ptr<NKikimr::NArrow::TGeneralContainer> TGeneralContainer::BuildEmptySame() const {
    std::vector<std::shared_ptr<NAccessor::IChunkedArray>> columns;
    for (auto&& c : Columns) {
        columns.emplace_back(std::make_shared<NAccessor::TTrivialArray>(NArrow::TThreadSimpleArraysCache::GetNull(c->GetDataType(), 0)));
    }
    return std::make_shared<TGeneralContainer>(Schema, std::move(columns));
}

std::shared_ptr<arrow::Table> TGeneralContainer::BuildTableOptional(const TTableConstructionContext& context) const {
    std::vector<std::shared_ptr<arrow::ChunkedArray>> columns;
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::optional<ui32> count;
    for (i32 i = 0; i < Schema->num_fields(); ++i) {
        if (context.GetColumnNames() && !context.GetColumnNames()->contains(Schema->field(i)->name())) {
            continue;
        }
        columns.emplace_back(Columns[i]->GetChunkedArray(context));
        if (!count) {
            count = columns.back()->length();
        } else {
<<<<<<< HEAD
            AFL_VERIFY(*count == columns.back()->length())("count", count)("local", columns.back()->length());
=======
            YDB_LOG_VERIFY_OR_THROW(*count == columns.back()->length(),
                {"count", count},
                {"local", columns.back()->length()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
        fields.emplace_back(Schema->field(i));
    }
    if (fields.empty()) {
        return nullptr;
    }
<<<<<<< HEAD
    AFL_VERIFY(count);
=======
    YDB_LOG_VERIFY_OR_THROW(count);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return arrow::Table::Make(std::make_shared<arrow::Schema>(fields), columns, *count);
}

std::shared_ptr<arrow::Table> TGeneralContainer::BuildTableVerified(const TTableConstructionContext& context) const {
    auto result = BuildTableOptional(context);
<<<<<<< HEAD
    AFL_VERIFY(result);
    AFL_VERIFY(!context.GetColumnNames() || result->schema()->num_fields() == (i32)context.GetColumnNames()->size());
=======
    YDB_LOG_VERIFY_OR_THROW(result);
    YDB_LOG_VERIFY_OR_THROW(!context.GetColumnNames() || result->schema()->num_fields() == (i32)context.GetColumnNames()->size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return result;
}

std::shared_ptr<NArrow::NAccessor::IChunkedArray> TGeneralContainer::GetAccessorByNameOptional(const std::string& fieldId) const {
    int idx = Schema->GetFieldIndex(fieldId);
    if (idx == -1) {
        return nullptr;
    }
<<<<<<< HEAD
    AFL_VERIFY((ui32)idx < Columns.size())("idx", idx)("count", Columns.size());
=======
    YDB_LOG_VERIFY_OR_THROW((ui32)idx < Columns.size(),
        {"idx", idx},
        {"count", Columns.size()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return Columns[idx];
}

TConclusionStatus TGeneralContainer::SyncSchemaTo(
    const std::shared_ptr<arrow::Schema>& schema, const IFieldsConstructor* defaultFieldsConstructor, const bool forceDefaults) {
    std::shared_ptr<NModifier::TSchema> schemaNew = std::make_shared<NModifier::TSchema>();
    std::vector<std::shared_ptr<NAccessor::IChunkedArray>> columnsNew;
    if (!RecordsCount) {
        return TConclusionStatus::Fail("original container has not data");
    }
    for (auto&& i : schema->fields()) {
        const int idx = Schema->GetFieldIndex(i->name());
        if (idx == -1) {
            if (!defaultFieldsConstructor) {
                return TConclusionStatus::Fail("haven't field for sync: '" + i->name() + "'");
            } else {
                schemaNew->AddField(i).Validate();
                auto defConclusion = defaultFieldsConstructor->GetDefaultColumnElementValue(i, forceDefaults);
                if (defConclusion.IsFail()) {
                    return defConclusion;
                }
                columnsNew.emplace_back(
                    std::make_shared<NAccessor::TTrivialArray>(NArrow::TThreadSimpleArraysCache::Get(i->type(), *defConclusion, *RecordsCount)));
            }
        } else {
            const auto& fOwned = Schema->GetFieldVerified(idx);
            if (!fOwned->type()->Equals(i->type())) {
                return TConclusionStatus::Fail(
                    "different field types for '" + i->name() + "'. Have " + fOwned->type()->ToString() + ", need " + i->type()->ToString());
            }
            schemaNew->AddField(fOwned).Validate();
            columnsNew.emplace_back(Columns[idx]);
        }
    }
    std::swap(Schema, schemaNew);
    std::swap(columnsNew, Columns);
    return TConclusionStatus::Success();
}

NJson::TJsonValue TGeneralContainer::DebugJson(const bool withData) const {
    NJson::TJsonValue result;
    if (RecordsCount) {
        result.InsertValue("records_count", *RecordsCount);
    }
    result.InsertValue("schema", Schema->ToString());
    if (withData) {
        auto& arrData = result.InsertValue("data", NJson::JSON_ARRAY);
        for (auto&& i : Columns) {
            arrData.AppendValue(i->DebugJson());
        }
    }
    return result;
}

TConclusion<std::shared_ptr<arrow::Scalar>> IFieldsConstructor::GetDefaultColumnElementValue(
    const std::shared_ptr<arrow::Field>& field, const bool force) const {
<<<<<<< HEAD
    AFL_VERIFY(field);
=======
    YDB_LOG_VERIFY_OR_THROW(field);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    auto result = DoGetDefaultColumnElementValue(field->name());
    if (result) {
        return result;
    }
    if (force) {
        return NArrow::DefaultScalar(field->type());
    }
    return TConclusionStatus::Fail("have not default value for column " + field->name());
}

}   // namespace NKikimr::NArrow
