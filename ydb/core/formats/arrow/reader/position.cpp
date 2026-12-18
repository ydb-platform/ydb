#include "position.h"

#include <ydb/core/formats/arrow/accessor/plain/accessor.h>

#include <util/string/join.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NMerger {

NJson::TJsonValue TSortableBatchPosition::DebugJson() const {
    NJson::TJsonValue result;
    result["reverse"] = ReverseSort;
    result["records_count"] = RecordsCount;
    result["position"] = Position;
    result["sorting"] = Sorting->DebugJson(Position);
    if (Data) {
        result["data"] = Data->DebugJson(Position);
    }
    return result;
}

TString TSortableBatchPosition::DebugString() const {
    auto json = DebugJson();
    NJsonWriter::TBuf valueWriter;
    valueWriter.SetIndentSpaces(2);
    valueWriter.WriteJsonValue(&json);
    return valueWriter.Str();
}

TConclusion<std::optional<TSortableBatchPosition::TFoundPosition>> TSortableBatchPosition::FindBound(TRWSortableBatchPosition& position,
    const ui64 posStartExt, const ui64 posFinishExt, const TSortableBatchPosition& forFound, const bool upper) try {
    ui64 posStart = posStartExt;
    ui64 posFinish = posFinishExt;
    const auto finish = [&](std::optional<TFoundPosition> result) -> TConclusion<std::optional<TFoundPosition>> {
        YDB_LOG_VERIFY_OR_FAIL_COMP(NKikimrServices::ARROW_HELPER, position.InitPosition(position.GetPosition()),
            {"event", "seek_data_position_unavailable"});
        return result;
    };
    const auto cond = upper ?
        [](const std::partial_ordering cmp) {
            return cmp == std::partial_ordering::greater;
        } :
        [](const std::partial_ordering cmp) {
            return cmp == std::partial_ordering::greater || cmp == std::partial_ordering::equivalent;
        };

    {
<<<<<<< HEAD
        AFL_VERIFY(guard.InitSortingPosition(posStart))("start", posStart)("finish", posFinish);
=======
        YDB_LOG_VERIFY_OR_THROW(position.InitSortingPosition(posStart),
            {"start", posStart},
            {"finish", posFinish});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        auto cmp = position.Compare(forFound);
        if (cond(cmp)) {
            return finish(TFoundPosition(posStart, cmp));
        }
    }
    {
<<<<<<< HEAD
        AFL_VERIFY(guard.InitSortingPosition(posFinish))("start", posStart)("finish", posFinish);
=======
        YDB_LOG_VERIFY_OR_THROW(position.InitSortingPosition(posFinish),
            {"start", posStart},
            {"finish", posFinish});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        auto cmp = position.Compare(forFound);
        if (!cond(cmp)) {
            return finish(std::nullopt);
        }
    }

    const auto checkBoundIsFound = position.ReverseSort ?
        [](const ui64 start, const ui64 finish) -> bool {
            if (finish + 1 == start) {
                return true;
            }
<<<<<<< HEAD
            AFL_VERIFY(finish + 1 < start)("finish", finish)("start", start);
=======
            YDB_LOG_VERIFY_OR_THROW(finish + 1 < start,
                {"finish", finish},
                {"start", start});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return false;
        } :
        [](const ui64 start, const ui64 finish) -> bool {
            if (start + 1 == finish) {
                return true;
            }
<<<<<<< HEAD
            AFL_VERIFY(start + 1 < finish)("start", start)("finish", finish);
=======
            YDB_LOG_VERIFY_OR_THROW(start + 1 < finish,
                {"start", start},
                {"finish", finish});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return false;
        };

    while (!checkBoundIsFound(posStart, posFinish)) {
<<<<<<< HEAD
        AFL_VERIFY(guard.InitSortingPosition(0.5 * (posStart + posFinish)));
=======
        YDB_LOG_VERIFY_OR_THROW(position.InitSortingPosition(0.5 * (posStart + posFinish)));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        const auto comparision = position.Compare(forFound);
        if (cond(comparision)) {
            posFinish = position.Position;
        } else {
            posStart = position.Position;
        }
    }
<<<<<<< HEAD
    AFL_VERIFY(checkBoundIsFound(posStart, posFinish))("finish", posFinish)("start", posStart)("reverse", position.ReverseSort);
    AFL_VERIFY(guard.InitSortingPosition(posFinish));
    const auto comparision = position.Compare(forFound);
    AFL_VERIFY(cond(comparision));
    return TFoundPosition(posFinish, comparision);
=======
    YDB_LOG_VERIFY_OR_THROW(checkBoundIsFound(posStart, posFinish),
        {"finish", posFinish},
        {"start", posStart},
        {"reverse", position.ReverseSort});
    YDB_LOG_VERIFY_OR_THROW(position.InitSortingPosition(posFinish));
    const auto comparision = position.Compare(forFound);
    YDB_LOG_VERIFY_OR_THROW(cond(comparision));
    return finish(TFoundPosition(posFinish, comparision));
} catch (const NConclusion::TVerifyFailedException& e) {
    return TConclusionStatus::Fail(e.what());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
}

TConclusion<std::optional<TSortableBatchPosition::TFoundPosition>> TSortableBatchPosition::FindBound(const std::shared_ptr<arrow::RecordBatch>& batch,
    const TSortableBatchPosition& forFound, const bool greater, const std::optional<ui32> includedStartPosition) try {
    if (!batch || !batch->num_rows()) {
        return std::optional<TFoundPosition>();
    }
    i64 posStart = 0;
    i64 posFinish = batch->num_rows() - 1;
    if (forFound.IsReverseSort()) {
        std::swap(posStart, posFinish);
    }
    if (includedStartPosition) {
        posStart = *includedStartPosition;
    }

    TRWSortableBatchPosition position = forFound.BuildRWPosition(batch, posStart);
    return FindBound(position, posStart, posFinish, forFound, greater);
} catch (const NConclusion::TVerifyFailedException& e) {
    return TConclusionStatus::Fail(e.what());
}

NKikimr::NArrow::NMerger::TRWSortableBatchPosition TSortableBatchPosition::BuildRWPosition(const bool needData, const bool deepCopy) const {
    return TRWSortableBatchPosition(Position, RecordsCount, ReverseSort, deepCopy ? Sorting->BuildCopy() : Sorting,
        (needData && Data) ? (deepCopy ? Data->BuildCopy() : Data) : nullptr);
}

NKikimr::NArrow::NMerger::TRWSortableBatchPosition TSortableBatchPosition::BuildRWPosition(
    std::shared_ptr<arrow::RecordBatch> batch, const ui32 position) const {
    std::vector<std::string> dataColumns;
    if (Data) {
        dataColumns = Data->GetFieldNames();
    }
    return TRWSortableBatchPosition(batch, position, Sorting->GetFieldNames(), dataColumns, ReverseSort);
}

<<<<<<< HEAD
TSortableBatchPosition::TFoundPosition TRWSortableBatchPosition::SkipToLower(const TSortableBatchPosition& forFound) {
    AFL_VERIFY(RecordsCount);
=======
TConclusion<TSortableBatchPosition::TFoundPosition> TRWSortableBatchPosition::SkipToLower(const TSortableBatchPosition& forFound) try {
    YDB_LOG_VERIFY_OR_THROW(RecordsCount);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    const ui32 posStart = Position;
    std::optional<TSortableBatchPosition::TFoundPosition> pos;
    std::optional<ui64> overrideFound;
    if (ReverseSort) {
        auto found = FindBound(*this, posStart, 0, forFound, false);
        if (found.IsFail()) {
            return found.GetError();
        }
        pos = found.DetachResult();
        if (pos) {
            overrideFound = pos->GetPosition();
        } else {
            overrideFound = posStart;
        }
    } else {
        auto found = FindBound(*this, posStart, RecordsCount - 1, forFound, false);
        if (found.IsFail()) {
            return found.GetError();
        }
        pos = found.DetachResult();
        if (pos) {
            overrideFound = pos->GetPosition();
        } else {
            overrideFound = RecordsCount - 1;
        }
    }
    if (overrideFound) {
<<<<<<< HEAD
        auto guard = CreateAsymmetricAccessGuard();
        AFL_VERIFY(guard.InitSortingPosition(*overrideFound));
        pos = TFoundPosition(*overrideFound, Compare(forFound));
    }
    AFL_VERIFY(pos)("has_override", !!overrideFound);
    if (ReverseSort) {
        AFL_VERIFY(Position <= posStart)("pos", Position)("pos_skip", pos->GetPosition())("reverse", true);
    } else {
        AFL_VERIFY(posStart <= Position)("pos", Position)("pos_skip", pos->GetPosition())("reverse", false);
=======
        YDB_LOG_VERIFY_OR_THROW(InitPosition(*overrideFound));
        pos = TFoundPosition(*overrideFound, Compare(forFound));
    }
    YDB_LOG_VERIFY_OR_THROW(pos,
        {"hasOverride", !!overrideFound});
    if (ReverseSort) {
        YDB_LOG_VERIFY_OR_THROW(Position <= posStart,
            {"pos", Position},
            {"posSkip", pos->GetPosition()},
            {"reverse", true});
    } else {
        YDB_LOG_VERIFY_OR_THROW(posStart <= Position,
            {"pos", Position},
            {"posSkip", pos->GetPosition()},
            {"reverse", false});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
    return *pos;
} catch (const NConclusion::TVerifyFailedException& e) {
    return TConclusionStatus::Fail(e.what());
}

TSortableScanData::TSortableScanData(
    const ui64 position, const std::shared_ptr<TGeneralContainer>& batch, const std::vector<std::string>& columns) {
    for (auto&& i : columns) {
        auto c = batch->GetAccessorByNameOptional(i);
<<<<<<< HEAD
        AFL_VERIFY(c)("column_name", i)("columns", JoinSeq(",", columns))("batch", batch->DebugString());
        Columns.emplace_back(c);
        auto f = batch->GetSchema()->GetFieldByName(i);
        AFL_VERIFY(f);
=======
        YDB_LOG_VERIFY_OR_THROW(c,
            {"columnName", i},
            {"columns", JoinSeq(",", columns)},
            {"batch", batch->DebugString()});
        Columns.emplace_back(c);
        auto f = batch->GetSchema()->GetFieldByName(i);
        YDB_LOG_VERIFY_OR_THROW(f);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        Fields.emplace_back(f);
    }
    BuildPosition(position);
}

TSortableScanData::TSortableScanData(const ui64 position, const std::shared_ptr<TGeneralContainer>& batch) {
    Fields = batch->GetSchema()->GetFields();
    Columns = batch->GetColumns();
    BuildPosition(position);
}

TSortableScanData::TSortableScanData(
    const ui64 position, const std::shared_ptr<arrow::RecordBatch>& batch, const std::vector<std::string>& columns) {
    for (auto&& i : columns) {
        auto c = batch->GetColumnByName(i);
<<<<<<< HEAD
        AFL_VERIFY(c)("column_name", i)("columns", JoinSeq(",", columns));
        Columns.emplace_back(std::make_shared<NAccessor::TTrivialArray>(c));
        auto f = batch->schema()->GetFieldByName(i);
        AFL_VERIFY(f);
=======
        YDB_LOG_VERIFY_OR_THROW(c,
            {"columnName", i},
            {"columns", JoinSeq(",", columns)});
        Columns.emplace_back(std::make_shared<NAccessor::TTrivialArray>(c));
        auto f = batch->schema()->GetFieldByName(i);
        YDB_LOG_VERIFY_OR_THROW(f);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        Fields.emplace_back(f);
    }
    BuildPosition(position);
}

TSortableScanData::TSortableScanData(const ui64 position, const std::shared_ptr<arrow::RecordBatch>& batch) {
    for (auto&& c : batch->columns()) {
        Columns.emplace_back(std::make_shared<NAccessor::TTrivialArray>(c));
    }
    Fields = batch->schema()->fields();
    BuildPosition(position);
}

TSortableScanData::TSortableScanData(const ui64 position, const std::shared_ptr<arrow::Table>& batch, const std::vector<std::string>& columns) {
    for (auto&& i : columns) {
        auto c = batch->GetColumnByName(i);
<<<<<<< HEAD
        AFL_VERIFY(c)("batch_names", JoinSeq(",", batch->schema()->field_names()))("column_name", i)("columns", JoinSeq(",", columns));
        Columns.emplace_back(std::make_shared<NAccessor::TTrivialChunkedArray>(c));
        auto f = batch->schema()->GetFieldByName(i);
        AFL_VERIFY(f);
=======
        YDB_LOG_VERIFY_OR_THROW(c,
            {"batchNames", JoinSeq(",", batch->schema()->field_names())},
            {"columnName", i},
            {"columns", JoinSeq(",", columns)});
        Columns.emplace_back(std::make_shared<NAccessor::TTrivialChunkedArray>(c));
        auto f = batch->schema()->GetFieldByName(i);
        YDB_LOG_VERIFY_OR_THROW(f);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        Fields.emplace_back(f);
    }
    BuildPosition(position);
}

TSortableScanData::TSortableScanData(const ui64 position, const ui64 recordsCount, const std::vector<std::shared_ptr<arrow::Array>>& columns,
    const std::vector<std::shared_ptr<arrow::Field>>& fields)
    : RecordsCount(recordsCount)
    , Fields(fields) {
    for (auto&& i : columns) {
        Columns.emplace_back(std::make_shared<NAccessor::TTrivialArray>(i));
    }
    BuildPosition(position);
}

void TSortableScanData::AppendPositionTo(
    const std::vector<std::unique_ptr<arrow::ArrayBuilder>>& builders, const ui64 position, ui64* recordSize) const {
<<<<<<< HEAD
    AFL_VERIFY(builders.size() == PositionAddress.size());
    for (ui32 i = 0; i < PositionAddress.size(); ++i) {
        AFL_VERIFY(NArrow::Append(*builders[i], *PositionAddress[i].GetArray(), PositionAddress[i].GetAddress().GetLocalIndex(position), recordSize));
=======
    YDB_LOG_VERIFY_OR_THROW(builders.size() == PositionAddress.size());
    for (ui32 i = 0; i < PositionAddress.size(); ++i) {
        YDB_LOG_VERIFY_OR_THROW(NArrow::Append(*builders[i], *PositionAddress[i].GetArray(), PositionAddress[i].GetAddress().GetLocalIndex(position), recordSize));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
}

void TSortableScanData::BuildPosition(const ui64 position) {
    PositionAddress.clear();
    std::optional<ui64> recordsCount;
    FinishPosition = Max<ui64>();
    StartPosition = 0;
    LastInit = position;
    for (auto&& i : Columns) {
        PositionAddress.emplace_back(i->GetChunkSlow(position));
        StartPosition = std::max<ui64>(StartPosition, PositionAddress.back().GetAddress().GetGlobalStartPosition());
        FinishPosition = std::min<ui64>(FinishPosition, PositionAddress.back().GetAddress().GetGlobalFinishPosition());
        if (!recordsCount) {
            recordsCount = i->GetRecordsCount();
        } else {
<<<<<<< HEAD
            AFL_VERIFY(*recordsCount == i->GetRecordsCount());
        }
    }
    AFL_VERIFY(StartPosition < FinishPosition);
    AFL_VERIFY(recordsCount);
    RecordsCount = *recordsCount;
    AFL_VERIFY(position < RecordsCount);
}

bool TSortableScanData::InitPosition(const ui64 position) {
    AFL_VERIFY(position < RecordsCount);
=======
            YDB_LOG_VERIFY_OR_THROW(*recordsCount == i->GetRecordsCount());
        }
    }
    YDB_LOG_VERIFY_OR_THROW(StartPosition < FinishPosition);
    YDB_LOG_VERIFY_OR_THROW(recordsCount);
    RecordsCount = *recordsCount;
    YDB_LOG_VERIFY_OR_THROW(position < RecordsCount);
}

bool TSortableScanData::InitPosition(const ui64 position) {
    YDB_LOG_VERIFY_OR_THROW(position < RecordsCount);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    if (position < FinishPosition && StartPosition <= position) {
        return true;
    }
    LastInit = position;
    ui32 idx = 0;
    FinishPosition = Max<ui64>();
    StartPosition = 0;
    for (auto&& i : PositionAddress) {
        if (!i.GetAddress().Contains(position)) {
            i = Columns[idx]->GetChunk(i.GetAddress(), position);
        }
        StartPosition = std::max<ui64>(StartPosition, i.GetAddress().GetGlobalStartPosition());
        FinishPosition = std::min<ui64>(FinishPosition, i.GetAddress().GetGlobalFinishPosition());
<<<<<<< HEAD
        AFL_VERIFY(i.GetAddress().Contains(position));
        ++idx;
    }
    AFL_VERIFY(StartPosition < FinishPosition);
=======
        YDB_LOG_VERIFY_OR_THROW(i.GetAddress().Contains(position));
        ++idx;
    }
    YDB_LOG_VERIFY_OR_THROW(StartPosition < FinishPosition);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return true;
}

std::shared_ptr<arrow::RecordBatch> TSortableScanData::MakeRecordBatch(const i64 position) const {
<<<<<<< HEAD
    AFL_VERIFY(Fields.size() == Columns.size());
=======
    YDB_LOG_VERIFY_OR_THROW(Fields.size() == Columns.size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    if (Columns.empty()) {
        return {};
    }

    std::vector<std::shared_ptr<arrow::Array>> arrays;

    for (size_t i = 0; i < Columns.size(); ++i) {
        auto scalar = Columns[i]->GetScalar(GetPositionInChunk(i, position));
<<<<<<< HEAD
        AFL_VERIFY(scalar && Fields[i]->type()->Equals(scalar->type));
=======
        YDB_LOG_VERIFY_OR_THROW(scalar && Fields[i]->type()->Equals(scalar->type));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))

        auto scalarArr = arrow::MakeArrayFromScalar(*scalar, 1);
        if (!scalarArr.ok()) {
            return {};
        }
        arrays.push_back(scalarArr.ValueOrDie());
    }

    auto schema = arrow::schema(Fields);
    auto batch = arrow::RecordBatch::Make(schema, 1, arrays);

    AFL_VERIFY_DEBUG(batch && batch->ValidateFull().ok());

    return batch;
}

std::partial_ordering TCursor::Compare(const TSortableScanData& item, const ui64 itemPosition) const {
<<<<<<< HEAD
    AFL_VERIFY(PositionAddress.size() == item.GetPositionAddress().size());
=======
    YDB_LOG_VERIFY_OR_THROW(PositionAddress.size() == item.GetPositionAddress().size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    for (ui32 idx = 0; idx < PositionAddress.size(); ++idx) {
        auto cmp = PositionAddress[idx].Compare(Position, item.GetPositionAddress()[idx], itemPosition);
        if (std::is_neq(cmp)) {
            return cmp;
        }
    }

    return std::partial_ordering::equivalent;
}

std::partial_ordering TCursor::Compare(const TCursor& item) const {
<<<<<<< HEAD
    AFL_VERIFY(PositionAddress.size() == item.PositionAddress.size());
=======
    YDB_LOG_VERIFY_OR_THROW(PositionAddress.size() == item.PositionAddress.size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    for (ui32 idx = 0; idx < PositionAddress.size(); ++idx) {
        auto cmp = PositionAddress[idx].Compare(Position, item.PositionAddress[idx], item.Position);
        if (std::is_neq(cmp)) {
            return cmp;
        }
    }

    return std::partial_ordering::equivalent;
}

void TCursor::ValidateSchema(const TSortableScanData& position) const {
<<<<<<< HEAD
    AFL_VERIFY(position.GetFields().size() == PositionAddress.size());
    for (ui64 i = 0; i < PositionAddress.size(); ++i) {
        const auto& posType = position.GetFields()[i]->type();
        const auto& cursorType = PositionAddress[i].GetArray()->type();
        AFL_VERIFY(posType->Equals(cursorType))("pos", posType->ToString())("cursor", cursorType->ToString());
=======
    YDB_LOG_VERIFY_OR_THROW(position.GetFields().size() == PositionAddress.size());
    for (ui64 i = 0; i < PositionAddress.size(); ++i) {
        const auto& posType = position.GetFields()[i]->type();
        const auto& cursorType = PositionAddress[i].GetArray()->type();
        YDB_LOG_VERIFY_OR_THROW(posType->Equals(cursorType),
            {"pos", posType->ToString()},
            {"cursor", cursorType->ToString()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
}

void TCursor::AppendPositionTo(const std::vector<std::unique_ptr<arrow::ArrayBuilder>>& builders, ui64* recordSize) const {
<<<<<<< HEAD
    AFL_VERIFY(builders.size() == PositionAddress.size());
    for (ui32 i = 0; i < PositionAddress.size(); ++i) {
        AFL_VERIFY_DEBUG(builders[i]->type()->Equals(PositionAddress[i].GetArray()->type()));
        AFL_VERIFY(NArrow::Append(*builders[i], *PositionAddress[i].GetArray(), PositionAddress[i].GetAddress().GetLocalIndex(Position), recordSize));
=======
    YDB_LOG_VERIFY_OR_THROW(builders.size() == PositionAddress.size());
    for (ui32 i = 0; i < PositionAddress.size(); ++i) {
        YDB_LOG_VERIFY_DEBUG(builders[i]->type()->Equals(PositionAddress[i].GetArray()->type()));
        YDB_LOG_VERIFY_OR_THROW(NArrow::Append(*builders[i], *PositionAddress[i].GetArray(), PositionAddress[i].GetAddress().GetLocalIndex(Position), recordSize));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
}

TCursor::TCursor(const std::shared_ptr<arrow::Table>& table, const ui64 position, const std::vector<std::string>& columns)
    : Position(position) {
    PositionAddress = TSortableScanData(position, table, columns).GetPositionAddress();
}

}   // namespace NKikimr::NArrow::NMerger
