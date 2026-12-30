#include "merger.h"
#include "result_builder.h"
#include <ydb/library/formats/arrow/permutations.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/conclusion/verify/verify.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::ARROW_HELPER

namespace NKikimr::NArrow::NMerger {

void TMergePartialStream::PutControlPoint(const TSortableBatchPosition& point, const bool deepCopy) {
<<<<<<< HEAD
    AFL_VERIFY(point.IsSameSortingSchema(*SortSchema))("point", point.DebugJson())("schema", SortSchema->ToString());
    Y_ABORT_UNLESS(point.IsReverseSort() == Reverse);
    Y_ABORT_UNLESS(++ControlPoints == 1);
=======
    YDB_LOG_VERIFY_OR_THROW(point.IsSameSortingSchema(*SortSchema),
        {"point", point.DebugJson()},
        {"schema", SortSchema->ToString()});
    YDB_ABORT_UNLESS_OR_THROW(point.IsReverseSort() == Reverse);
    YDB_ABORT_UNLESS_OR_THROW(++ControlPoints == 1);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))

    SortHeap.Push(TBatchIterator(point.BuildRWPosition(false, deepCopy)));
}

void TMergePartialStream::RemoveControlPoint() {
    YDB_ABORT_UNLESS_OR_THROW(ControlPoints == 1);
    YDB_ABORT_UNLESS_OR_THROW(ControlPointEnriched());
    YDB_ABORT_UNLESS_OR_THROW(--ControlPoints == 0);
    YDB_ABORT_UNLESS_OR_THROW(SortHeap.Current().IsControlPoint());
    SortHeap.RemoveTop();
}

void TMergePartialStream::CheckSequenceInDebug(const TRWSortableBatchPosition& nextKeyColumnsPosition) {
#ifndef NDEBUG
    if (CurrentKeyColumns) {
        const bool linearExecutionCorrectness = nextKeyColumnsPosition.Compare(*CurrentKeyColumns) == std::partial_ordering::greater;
        if (!linearExecutionCorrectness) {
            const bool newSegmentScan = nextKeyColumnsPosition.GetPosition() == 0;
<<<<<<< HEAD
            AFL_VERIFY(newSegmentScan && nextKeyColumnsPosition.Compare(*CurrentKeyColumns) == std::partial_ordering::less)
                ("merge_debug", DebugJson())("current_ext", nextKeyColumnsPosition.DebugJson())("newSegmentScan", newSegmentScan);
=======
            YDB_LOG_VERIFY_OR_THROW(newSegmentScan && nextKeyColumnsPosition.Compare(*CurrentKeyColumns) == std::partial_ordering::less,
                {"mergeDebug", DebugJson()},
                {"currentExt", nextKeyColumnsPosition.DebugJson()},
                {"newSegmentScan", newSegmentScan});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
    }
    CurrentKeyColumns = nextKeyColumnsPosition.BuildSortingCursor();
#else
    Y_UNUSED(nextKeyColumnsPosition);
#endif
}

TConclusion<std::shared_ptr<arrow::Table>> TMergePartialStream::SingleSourceDrain(const TSortableBatchPosition& readTo, const bool includeFinish, std::optional<TCursor>* lastResultPosition) try {
    std::shared_ptr<arrow::Table> result;
    if (SortHeap.Empty()) {
        return result;
    }
    const ui32 startPos = SortHeap.Current().GetKeyColumns().GetPosition();
    const auto posConclusion = SortHeap.MutableCurrent().SkipToLower(readTo);
    if (posConclusion.IsFail()) {
        return posConclusion.GetError();
    }
    const auto& pos = *posConclusion;
    bool finished = false;
    const i32 delta = Reverse ? startPos - pos.GetPosition() : pos.GetPosition() - startPos;
    if (delta == 0 && pos.IsGreater()) {
        return std::shared_ptr<arrow::Table>();
    }
    bool include = false;
<<<<<<< HEAD
    AFL_VERIFY(delta >= 0);
=======
    YDB_LOG_VERIFY_OR_THROW(delta >= 0);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    if (pos.IsEqual()) {
        if (includeFinish) {
            finished = !SortHeap.MutableCurrent().Next();
            include = true;
        } else {
            finished = false;
        }
    } else if (pos.IsGreater()) {
        finished = false;
    } else {
        finished = true;
        include = true;
    }
    const ui32 resultSize = delta + (include ? 1 : 0);
    if (Reverse) {
        result = SortHeap.Current().GetKeyColumns().SliceData(pos.GetPosition() + (include ? 0 : 1), resultSize);
        if (lastResultPosition && resultSize) {
            auto keys = SortHeap.Current().GetKeyColumns().SliceKeys(pos.GetPosition() + (include ? 0 : 1), resultSize);
            *lastResultPosition = TCursor(keys, 0, SortSchema->field_names());
        }
        if (SortHeap.Current().GetFilter()) {
            SortHeap.Current().GetFilter()->Apply(result, TColumnFilter::TApplyContext(pos.GetPosition() + (include ? 0 : 1), resultSize));
        }
    } else {
        result = SortHeap.Current().GetKeyColumns().SliceData(startPos, resultSize);
        if (lastResultPosition && resultSize) {
            auto keys = SortHeap.Current().GetKeyColumns().SliceKeys(startPos, resultSize);
            *lastResultPosition = TCursor(keys, keys->num_rows() - 1, SortSchema->field_names());
        }
        if (SortHeap.Current().GetFilter()) {
            SortHeap.Current().GetFilter()->Apply(result, TColumnFilter::TApplyContext(startPos, resultSize));
        }
    }
    if (!result || !result->num_rows()) {
        if (lastResultPosition) {
            *lastResultPosition = {};
        }
    }
#ifndef NDEBUG
    NArrow::TStatusValidator::ValidateOrThrow(result->ValidateFull());
#endif

    if (Reverse) {
        result = NArrow::ReverseRecords(result);
    }

    if (finished) {
        SortHeap.RemoveTop();
    } else {
        SortHeap.UpdateTop();
    }
    if (SortHeap.Empty()) {
        YDB_LOG_DEBUG("",
            {"pos", readTo.DebugJson().GetStringRobust()},
            {"heap", "EMPTY"});
    } else {
        YDB_LOG_DEBUG("",
            {"pos", readTo.DebugJson().GetStringRobust()},
            {"heap", SortHeap.Current().GetKeyColumns().DebugJson().GetStringRobust()});
    }
    return result;
} catch (const NConclusion::TVerifyFailedException& e) {
    return TConclusionStatus::Fail(e.what());
}

std::vector<std::shared_ptr<arrow::RecordBatch>> TMergePartialStream::DrainAllParts(const TIntervalPositions& positions,
    const std::vector<std::shared_ptr<arrow::Field>>& resultFields)
{
    std::vector<std::shared_ptr<arrow::RecordBatch>> result;
    for (auto&& i : positions) {
        TRecordBatchBuilder indexesBuilder(resultFields);
        if (SortHeap.Empty() || i.GetPosition().Compare(SortHeap.Current().GetKeyColumns()) == std::partial_ordering::less) {
            continue;
        }
        DrainCurrentTo(indexesBuilder, i.GetPosition(), i.IsIncludedToLeftInterval());
        result.emplace_back(indexesBuilder.Finalize());
        if (result.back()->num_rows() == 0) {
            result.pop_back();
        }
    }
    TRecordBatchBuilder indexesBuilder(resultFields);
    DrainAll(indexesBuilder);
    result.emplace_back(indexesBuilder.Finalize());
    if (result.back()->num_rows() == 0) {
        result.pop_back();
    }
    return result;
}

TConclusion<ui64> TMergePartialStream::SkipToBound(const TSortableBatchPosition& pos, const bool lower) try {
    if (SortHeap.Empty()) {
        return ui64(0);
    }
    YDB_LOG_DEBUG("",
        {"pos", pos.DebugJson().GetStringRobust()},
        {"heap", SortHeap.Current().GetKeyColumns().DebugJson().GetStringRobust()});
    ui64 recordsSkipped = 0;
    while (!SortHeap.Empty()) {
        const auto cmpResult = SortHeap.Current().GetKeyColumns().Compare(pos);
        if (cmpResult == std::partial_ordering::greater) {
            break;
        }
        if (cmpResult == std::partial_ordering::equivalent && lower) {
            break;
        }

        const ui64 currentPosIndex = SortHeap.Current().GetPositionIndex();
        const ui64 sourceId = SortHeap.Current().GetSourceId();
<<<<<<< HEAD
        const TSortableBatchPosition::TFoundPosition skipPos = SortHeap.MutableCurrent().SkipToLower(pos);
        AFL_VERIFY(SortHeap.Current().GetSourceId() == sourceId);
=======
        const auto skipConclusion = SortHeap.MutableCurrent().SkipToLower(pos);
        if (skipConclusion.IsFail()) {
            return skipConclusion.GetError();
        }
        const auto& skipPos = *skipConclusion;
        YDB_LOG_VERIFY_OR_THROW(SortHeap.Current().GetSourceId() == sourceId);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        recordsSkipped += SortHeap.Current().GetPositionIndex() - currentPosIndex;
        YDB_LOG_DEBUG("",
            {"pos", pos.DebugJson().GetStringRobust()},
            {"heap", SortHeap.Current().GetKeyColumns().DebugJson().GetStringRobust()});

        if (skipPos.IsEqual()) {
            if (!lower) {
                ++recordsSkipped;
                if (!SortHeap.MutableCurrent().Next()) {
                    SortHeap.RemoveTop();
                } else {
                    SortHeap.UpdateTop();
                }
            } else {
                SortHeap.UpdateTop();
            }
        } else if (skipPos.IsLess()) {
            ++recordsSkipped;
            SortHeap.RemoveTop();
        } else {
            SortHeap.UpdateTop();
        }
    }
    return recordsSkipped;
} catch (const NConclusion::TVerifyFailedException& e) {
    return TConclusionStatus::Fail(e.what());
}
}
