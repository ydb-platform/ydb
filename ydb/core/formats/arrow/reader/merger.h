#pragma once
#include "batch_iterator.h"
#include "heap.h"
#include "position.h"

#include <ydb/core/formats/arrow/filter/filter.h>

namespace NKikimr::NArrow::NMerger {

template <typename T>
concept MergeResultBuilder = requires(const T& constT, T& mutT, const std::shared_ptr<arrow::Schema>& schema, const TBatchIterator& cursor) {
    { constT.IsBufferExhausted() } -> std::same_as<bool>;
    { constT.ValidateDataSchema(schema) } -> std::same_as<void>;
    { mutT.AddRecord(cursor) } -> std::same_as<void>;
    { mutT.SkipRecord(cursor) } -> std::same_as<void>;
    { mutT.RevokeLastAdded() } -> std::same_as<void>;
};

class TMergePartialStream {
private:
#ifndef NDEBUG
    std::optional<TCursor> CurrentKeyColumns;
#endif
    bool PossibleSameVersionFlag = true;

    std::shared_ptr<arrow::Schema> SortSchema;
    std::shared_ptr<arrow::Schema> DataSchema;
    const bool Reverse;
    const std::vector<std::string> VersionColumnNames;
    std::optional<TCursor> MaxVersion;
    std::optional<TCursor> MinUncommittedVersion;
    ui32 ControlPoints = 0;

    TSortingHeap<TBatchIterator> SortHeap;

    NJson::TJsonValue DebugJson() const {
        NJson::TJsonValue result = NJson::JSON_MAP;
#ifndef NDEBUG
        if (CurrentKeyColumns) {
            result["current"] = CurrentKeyColumns->DebugJson();
        }
#endif
        result.InsertValue("heap", SortHeap.DebugJson());
        return result;
    }

    template <MergeResultBuilder TBuilder>
    [[nodiscard]] bool DrainCurrentPosition(TBuilder* builder, std::shared_ptr<TSortableScanData>* resultScanData, ui64* resultPosition) {
        Y_ABORT_UNLESS(SortHeap.Size());
        Y_ABORT_UNLESS(!SortHeap.Current().IsControlPoint());
        CheckSequenceInDebug(SortHeap.Current().GetKeyColumns());

        const ui64 startKeyPosition = SortHeap.Current().GetKeyColumns().GetPosition();
        ui64 winnerVersionPosition = SortHeap.Current().GetVersionColumns().GetPosition();
        const TSortableScanData* startSorting = SortHeap.Current().GetKeyColumns().GetSorting().get();
        const TSortableScanData* startVersion = SortHeap.Current().GetVersionColumns().GetSorting().get();

        if (MaxVersion) {
            YDB_LOG_VERIFY(MinUncommittedVersion.has_value());
            bool skippedPk = false;
            while (SortHeap.Size() && !SortHeap.Current().IsControlPoint() &&
                   SortHeap.Current().GetVersionColumns().Compare(*MaxVersion) == std::partial_ordering::greater && SortHeap.Current().GetVersionColumns().Compare(*MinUncommittedVersion) == std::partial_ordering::less && !skippedPk) {
                if (builder) {
                    builder->SkipRecord(SortHeap.Current());
                }
                SortHeap.Next();
                if (SortHeap.Empty() ||
                    SortHeap.Current().GetKeyColumns().Compare(*startSorting, startKeyPosition) != std::partial_ordering::equivalent) {
                    skippedPk = true;
                }
            }
            if (!SortHeap.Size() || SortHeap.Current().IsControlPoint() || skippedPk) {
                SortHeap.CleanFinished();
                return false;
            }
        }

        bool foundResult = false;
        if (!SortHeap.Current().IsDeleted()) {
            foundResult = true;
            if (builder) {
                builder->AddRecord(SortHeap.Current());
            }
            if (resultScanData && resultPosition) {
                *resultScanData = SortHeap.Current().GetKeyColumns().GetSorting();
                *resultPosition = SortHeap.Current().GetKeyColumns().GetPosition();
            }
        } else {
            if (builder) {
                builder->SkipRecord(SortHeap.Current());
            }
        }
        SortHeap.Next();

        while (
            SortHeap.Size() && !SortHeap.Current().IsControlPoint() &&
            (SortHeap.Current().GetKeyColumns().Compare(*startSorting, startKeyPosition) == std::partial_ordering::equivalent)) {
            auto& anotherIterator = SortHeap.Current();
            const std::partial_ordering versionCmp = anotherIterator.GetVersionColumns().Compare(*startVersion, winnerVersionPosition);
            if (versionCmp == std::partial_ordering::greater) {
                // The portion is ordered by key, not by snapshot. A later duplicate can be the newest version.
                if (foundResult && builder) {
                    builder->RevokeLastAdded();
                }
                foundResult = false;
                if (!anotherIterator.IsDeleted()) {
                    foundResult = true;
                    if (builder) {
                        builder->AddRecord(anotherIterator);
                    }
                    if (resultScanData && resultPosition) {
                        *resultScanData = anotherIterator.GetKeyColumns().GetSorting();
                        *resultPosition = anotherIterator.GetKeyColumns().GetPosition();
                    }
                } else if (builder) {
                    builder->SkipRecord(anotherIterator);
                }
                winnerVersionPosition = anotherIterator.GetVersionColumns().GetPosition();
                startVersion = anotherIterator.GetVersionColumns().GetSorting().get();
            } else {
                if (builder) {
                    builder->SkipRecord(anotherIterator);
                }
                if (!PossibleSameVersionFlag) {
                    YDB_LOG_VERIFY(versionCmp == std::partial_ordering::less,
                        {"r", startVersion->BuildCursor(winnerVersionPosition).DebugJson()},
                        {"a", anotherIterator.GetVersionColumns().DebugJson()},
                        {"key", startSorting->BuildCursor(startKeyPosition).DebugJson()});
                }
            }
            SortHeap.Next();
        }
        SortHeap.CleanFinished();
        return foundResult;
    }

    void CheckSequenceInDebug(const TRWSortableBatchPosition& nextKeyColumnsPosition);

    template <MergeResultBuilder TBuilder>
    bool DrainCurrentTo(TBuilder& builder, const TSortableBatchPosition& readTo, const bool includeFinish,
        std::optional<TCursor>* lastResultPosition = nullptr) {
        PutControlPoint(readTo, false);
        return DrainToControlPoint(builder, includeFinish, lastResultPosition);
    }

public:
    TMergePartialStream(std::shared_ptr<arrow::Schema> sortSchema, std::shared_ptr<arrow::Schema> dataSchema, const bool reverse,
        const std::vector<std::string>& versionColumnNames, const std::optional<TCursor>& maxVersion, const std::optional<TCursor>& minUncommittedVersion)
        : SortSchema(sortSchema)
        , DataSchema(dataSchema)
        , Reverse(reverse)
        , VersionColumnNames(versionColumnNames)
        , MaxVersion(maxVersion)
        , MinUncommittedVersion(minUncommittedVersion) {
        YDB_LOG_VERIFY(maxVersion.has_value() == minUncommittedVersion.has_value());
        Y_ABORT_UNLESS(SortSchema);
        Y_ABORT_UNLESS(SortSchema->num_fields());
        Y_ABORT_UNLESS(!DataSchema || DataSchema->num_fields());
    }

    void PutControlPoint(const TSortableBatchPosition& point, const bool deepCopy);
    ui64 SkipToBound(const TSortableBatchPosition& pos, const bool lower);

    void SetPossibleSameVersion(const bool value) {
        PossibleSameVersionFlag = value;
    }

    bool IsValid() const {
        return SortHeap.Size();
    }

    ui32 GetSourcesCount() const {
        return SortHeap.Size();
    }

    TString DebugString() const {
        return TStringBuilder() << "sort_heap=" << SortHeap.DebugJson();
    }

    void RemoveControlPoint();

    bool ControlPointEnriched() const {
        return SortHeap.Size() && SortHeap.Current().IsControlPoint();
    }

    template <class TDataContainer>
    void AddSource(const std::shared_ptr<TDataContainer>& batch, const std::shared_ptr<NArrow::TColumnFilter>& filter,
        const TIterationOrder& order, const std::optional<ui64> sourceIdExt = std::nullopt) {
        YDB_LOG_VERIFY(order.GetIsReversed() == Reverse);
        const ui64 sourceId = sourceIdExt.value_or(SortHeap.Size());
        if (!batch || (i64)batch->num_rows() == (i64)order.GetStart()) {
            return;
        }
        YDB_LOG_VERIFY((i64)order.GetStart() < (i64)batch->num_rows(),
            {"start", order.GetStart()},
            {"numRows", batch->num_rows()});
        //        Y_DEBUG_ABORT_UNLESS(NArrow::IsSorted(batch, SortSchema));
        const bool isDenyFilter = filter && filter->IsTotalDenyFilter();
        auto filterImpl = (!filter || filter->IsTotalAllowFilter()) ? nullptr : filter;
        static const arrow::Schema emptySchema = arrow::Schema(arrow::FieldVector());
        TBatchIterator iterator(batch, filterImpl, *SortSchema, (!isDenyFilter && DataSchema) ? *DataSchema : emptySchema, VersionColumnNames,
            sourceId, TIterationOrder(Reverse, order.GetStart()));
        if (MaxVersion) {
            MaxVersion->ValidateSchema(*iterator.GetVersionColumns().GetSorting());
        }
        SortHeap.Push(std::move(iterator));
    }

    bool IsEmpty() const {
        return !SortHeap.Size();
    }

    template <MergeResultBuilder TBuilder>
    void DrainAll(TBuilder& builder) {
        builder.ValidateDataSchema(DataSchema);
        while (SortHeap.Size()) {
            Y_UNUSED(DrainCurrentPosition(&builder, nullptr, nullptr));
        }
    }
    std::shared_ptr<arrow::Table> SingleSourceDrain(
        const TSortableBatchPosition& readTo, const bool includeFinish, std::optional<TCursor>* lastResultPosition = nullptr);
    std::vector<std::shared_ptr<arrow::RecordBatch>> DrainAllParts(
        const TIntervalPositions& positions, const std::vector<std::shared_ptr<arrow::Field>>& resultFields);

    template <MergeResultBuilder TBuilder>
    bool DrainToControlPoint(TBuilder& builder, const bool includeFinish, std::optional<TCursor>* lastResultPosition = nullptr) {
        YDB_LOG_VERIFY(ControlPoints == 1);
        builder.ValidateDataSchema(DataSchema);
        bool cpReachedFlag = false;
        std::shared_ptr<TSortableScanData> resultScanData;
        ui64 resultPosition;
        while (SortHeap.Size() && !cpReachedFlag && !builder.IsBufferExhausted()) {
            if (SortHeap.Current().IsControlPoint()) {
                auto keyColumns = SortHeap.Current().GetKeyColumns().BuildSortingCursor();
                RemoveControlPoint();
                cpReachedFlag = true;
                if (SortHeap.Empty() || !includeFinish ||
                    SortHeap.Current().GetKeyColumns().Compare(keyColumns) == std::partial_ordering::greater) {
                    if (lastResultPosition && resultScanData) {
                        *lastResultPosition = resultScanData->BuildCursor(resultPosition);
                    }
                    return true;
                }
            }
            Y_UNUSED(DrainCurrentPosition(&builder, &resultScanData, &resultPosition));
        }
        if (lastResultPosition && resultScanData) {
            *lastResultPosition = resultScanData->BuildCursor(resultPosition);
        }
        return cpReachedFlag;
    }
};

}   // namespace NKikimr::NArrow::NMerger
