#include "position.h"
#include "result_builder.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/formats/arrow/validation/validation.h>
#include <ydb/library/services/services.pb.h>

#include <util/string/builder.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NMerger {

void TRecordBatchBuilder::ValidateDataSchema(const std::shared_ptr<arrow::Schema>& schema) const  {
    YDB_LOG_VERIFY_OR_THROW(IsSameFieldsSequence(schema->fields(), Fields));
}

void TRecordBatchBuilder::AddRecord(const TBatchIterator& cursor) {
    AddRecord(cursor.GetKeyColumns());
}

void TRecordBatchBuilder::SkipRecord(const TBatchIterator& /*cursor*/) {
}

void TRecordBatchBuilder::AddRecord(const TCursor& position) {
    //    YDB_LOG_VERIFY_DEBUG(IsSameFieldsSequence(position.GetData().GetFields(), Fields));
    //    YDB_LOG_TRACE("",
    //          {"event", "record_add_on_read"},
    //          {"record", position.DebugJson()});
    position.AppendPositionTo(Builders, MemoryBufferLimit ? &CurrentBytesUsed : nullptr);
    ++RecordsCount;
}

void TRecordBatchBuilder::AddRecord(const TRWSortableBatchPosition& position) {
    YDB_LOG_VERIFY_DEBUG(position.GetData().GetColumns().size() == Builders.size());
    YDB_LOG_VERIFY_DEBUG(IsSameFieldsSequence(position.GetData().GetFields(), Fields));
    //    YDB_LOG_TRACE("",
    //          {"event", "record_add_on_read"},
    //          {"record", position.DebugJson()});
    position.GetData().AppendPositionTo(Builders, position.GetPosition(), MemoryBufferLimit ? &CurrentBytesUsed : nullptr);
    ++RecordsCount;
}

bool TRecordBatchBuilder::IsSameFieldsSequence(
    const std::vector<std::shared_ptr<arrow::Field>>& f1, const std::vector<std::shared_ptr<arrow::Field>>& f2) {
    if (f1.size() != f2.size()) {
        return false;
    }
    for (ui32 i = 0; i < f1.size(); ++i) {
        if (f1[i]->name() != f2[i]->name()) {
            return false;
        }
        if (!f1[i]->type()->Equals(f2[i]->type())) {
            return false;
        }
    }
    return true;
}

TRecordBatchBuilder::TRecordBatchBuilder(const std::vector<std::shared_ptr<arrow::Field>>& fields,
    const std::optional<ui32> rowsCountExpectation /*= {}*/, const THashMap<std::string, ui64>& fieldDataSizePreallocated /*= {}*/)
    : Fields(fields) {
    YDB_LOG_VERIFY_OR_THROW(Fields.size());
    for (auto&& f : fields) {
        Builders.emplace_back(NArrow::MakeBuilder(f));
        auto it = fieldDataSizePreallocated.find(f->name());
        if (it != fieldDataSizePreallocated.end()) {
            NArrow::ReserveData(*Builders.back(), it->second);
        }
        if (rowsCountExpectation) {
            NArrow::TStatusValidator::ValidateOrThrow(Builders.back()->Reserve(*rowsCountExpectation));
        }
    }
    YDB_LOG_VERIFY_OR_THROW(Fields.size() == Builders.size());
}

std::shared_ptr<arrow::RecordBatch> TRecordBatchBuilder::Finalize() {
    auto schema = std::make_shared<arrow::Schema>(Fields);
    std::vector<std::shared_ptr<arrow::Array>> columns;
    for (auto&& i : Builders) {
        columns.emplace_back(NArrow::TStatusValidator::GetValidOrThrow(i->Finish()));
    }
    auto result = arrow::RecordBatch::Make(schema, columns.front()->length(), std::move(columns));
#ifndef NDEBUG
    NArrow::TStatusValidator::ValidateOrThrow(result->ValidateFull());
#endif
    return result;
}

TString TRecordBatchBuilder::GetColumnNames() const {
    TStringBuilder result;
    for (auto&& f : Fields) {
        result << f->name() << ",";
    }
    return result;
}

}   // namespace NKikimr::NArrow::NMerger
