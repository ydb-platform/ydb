#pragma once
#include "context.h"
#include "fetched_data.h"

#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/program/execution.h>
#include <ydb/core/formats/arrow/program/visitor.h>
#include <ydb/core/formats/arrow/reader/position.h>
#include <ydb/core/tx/columnshard/blob.h>
#include <ydb/core/tx/columnshard/blobs_action/abstract/action.h>
#include <ydb/core/tx/columnshard/common/snapshot.h>
#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>
#include <ydb/core/tx/columnshard/engines/predicate/range.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/common/columns_set.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/common/script_counters.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/common/script_cursor.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/filtered_scheme.h>
#include <ydb/core/tx/columnshard/resource_subscriber/task.h>
#include <ydb/core/tx/limiter/grouped_memory/usage/abstract.h>
#include <ydb/core/util/evlog/log.h>

#include <library/cpp/lwtrace/shuttle.h>
#include <util/string/join.h>

namespace NKikimr::NOlap {
class IDataReader;
}

namespace NKikimr::NOlap::NReader::NCommon {

using TPKSortPermutation = std::vector<ui64>;

class TFetchingScriptCursor;
class TDataSourceLease;

class TExecutionContext {
private:
    std::shared_ptr<NArrow::NSSA::NGraph::NExecution::TCompiledGraph::TIterator> ProgramIterator;
    std::shared_ptr<NArrow::NSSA::NGraph::NExecution::TExecutionVisitor> ExecutionVisitor;

    std::optional<ui32> CurrentProgramNodeId;
    std::shared_ptr<TFetchingStepSignals> CurrentStepSignals;
    std::optional<TMonotonic> CurrentNodeStart;

    std::optional<TFetchingScriptCursor> CursorStep;

public:
    struct TPrevNodeTracing {
        TString CategoryName;
        TString ExecutionResult;
    };

private:
    TPrevNodeTracing PrevNode;

public:
    void SetPrevNodeTracing(const TString& categoryName, const TString& executionResult) {
        PrevNode = TPrevNodeTracing{ .CategoryName = categoryName, .ExecutionResult = executionResult };
    }

    const TString& GetPrevCategoryName() const {
        return PrevNode.CategoryName;
    }

    const TPrevNodeTracing& GetPrevNodeTracing() const {
        return PrevNode;
    }

    void OnStartProgramStepExecution(const ui32 nodeId, const std::shared_ptr<TFetchingStepSignals>& signals);

    void OnFinishProgramStepExecution();

    void OnFailedProgramStepExecution() {
        OnFinishProgramStepExecution();
    }

    void Start(IDataSource& source, const std::shared_ptr<NArrow::NSSA::NGraph::NExecution::TCompiledGraph>& program,
        const TFetchingScriptCursor& step);

    void Stop();

    const TFetchingStepSignals& GetCurrentStepSignalsVerified() const;

    const TFetchingStepSignals* GetCurrentStepSignalsOptional() const;

    bool HasProgramIterator() const {
        return !!ProgramIterator;
    }

    void SetProgramIterator(const std::shared_ptr<NArrow::NSSA::NGraph::NExecution::TCompiledGraph::TIterator>& it,
        const std::shared_ptr<NArrow::NSSA::NGraph::NExecution::TExecutionVisitor>& visitor);

    void SetCursorStep(const TFetchingScriptCursor& step);

    const TFetchingScriptCursor& GetCursorStep() const;

    const std::shared_ptr<NArrow::NSSA::NGraph::NExecution::TCompiledGraph::TIterator>& GetProgramIteratorVerified() const;

    const std::shared_ptr<NArrow::NSSA::NGraph::NExecution::TExecutionVisitor>& GetExecutionVisitorVerified() const;
};

// Shrinks an already granted volume. Growing a granted ticket would skip the limiter queue, so a larger read is a new allocation.
inline ui64 ShrinkReserveVolume(const ui64 current, const ui64 reservedPart, const ui64 actualPart) {
    if (actualPart >= reservedPart) {
        return current;
    }
    const ui64 delta = reservedPart - actualPart;
    if (current < delta) {
        return current;
    }
    return current - delta;
}

class IDataSource: public ICursorEntity, public NArrow::NSSA::IDataSource {
public:
    enum class EType {
        Undefined,
        SimpleSysInfo,
        SimplePortion,
        SimpleAggregation,
        PlainPortion
    };

private:
    TAtomic SyncSectionFlag = 1;
    YDB_READONLY(EType, Type, EType::Undefined);
    ui32 SourceIdx = 0;
    YDB_READONLY_DEF(ui64, SourceId);
    static inline TAtomicCounter MemoryGroupCounter = 0;
    YDB_READONLY(ui64, SequentialMemoryGroupIdx, MemoryGroupCounter.Inc());
    YDB_READONLY(TSnapshot, RecordSnapshotMin, TSnapshot::Zero());
    YDB_READONLY(TSnapshot, RecordSnapshotMax, TSnapshot::Zero());
    YDB_READONLY_DEF(std::shared_ptr<TSpecialReadContext>, Context);
    std::optional<ui32> RecordsCountImpl;
    YDB_READONLY_DEF(std::optional<ui64>, ShardingVersionOptional);
    YDB_READONLY(bool, HasDeletions, false);
    // A conflicting source is scanned only so TConflictDetector can detect a conflict and break the lock: it yields no
    // rows and takes no part in the ordered stream
    const bool ConflictingFlag;
    std::optional<ui64> MemoryGroupId;
    TExecutionContext ExecutionContext;
    virtual bool DoAddTxConflict() = 0;

    virtual ui32 DoGetSourceIdx() const override {
        return SourceIdx;
    }

    virtual ui64 DoGetSourceId() const override {
        return SourceId;
    }

    virtual ui64 DoGetSourceRecordsCount() const override;

    std::optional<bool> IsSourceInMemoryFlag;
    bool InFlightReleasedFlag = false;
    TAtomic SourceFinishedSafeFlag = 0;
    TAtomic StageResultBuiltFlag = 0;
    virtual void DoOnSourceFetchingFinishedSafe(IDataReader& owner, std::unique_ptr<TDataSourceLease> self) = 0;
    virtual void DoBuildStageResult() = 0;
    virtual void DoOnEmptyStageData() = 0;

    virtual TConclusion<TExecutionResult> DoStartFetchImpl(
        const NArrow::NSSA::TProcessorContext& context, const std::vector<std::shared_ptr<IKernelFetchLogic>>& fetchersExt) = 0;

    virtual TConclusion<TExecutionResult> DoStartFetch(const NArrow::NSSA::TProcessorContext& context,
        const std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>& fetchersExt) override final;

    virtual TExecutionResult DoStartFetchingColumns(const TFetchingScriptCursor& step, const TColumnsSetIds& columns) = 0;
    virtual void DoAssembleColumns(const std::shared_ptr<TColumnsSet>& columns, const bool sequential) = 0;

    std::optional<NEvLog::TLogsThread> Events;
    std::unique_ptr<TFetchedData> StageData;
    std::shared_ptr<TPortionDataAccessor> Accessor;

protected:
    virtual TConclusionStatus DoApplyPendingFetcher(const NArrow::NSSA::TProcessorContext& context, const ui32 entityId) override;

    std::vector<std::shared_ptr<NGroupedMemoryManager::TAllocationGuard>> ResourceGuards;
    // The latest fetching-stage ticket. The data-slice allocation is registered separately and does not replace it.
    std::weak_ptr<NGroupedMemoryManager::TAllocationGuard> FetchingAllocationGuard;
    NLWTrace::TOrbit DataSourceOrbit;
    TMonotonic LastProbeTimestamp;
    TMonotonic SourcesAheadQueueEnterTime;
    ui32 SourcesAhead = 0;
    TMonotonic SourceCreatedTimestamp;
    TDuration TotalExecutionDuration;
    ui64 TotalBytesRead = 0;
    std::unique_ptr<TFetchedResult> StageResult;
    virtual ui32 GetRecordsCountVirtual() const;

public:
    ui64 GetReservedMemory() const;

    TDuration GetAndResetWaitDuration() {
        const TMonotonic now = TMonotonic::Now();
        const TDuration result = LastProbeTimestamp ? (now - LastProbeTimestamp) : TDuration::Zero();
        LastProbeTimestamp = now;
        return result;
    }

    void SetSourcesAheadQueueEnterTime(const TMonotonic t) {
        SourcesAheadQueueEnterTime = t;
    }

    TDuration GetSourcesAheadQueueWaitDuration() const {
        if (!SourcesAhead || !SourcesAheadQueueEnterTime) {
            return TDuration::Zero();
        }
        return TMonotonic::Now() - SourcesAheadQueueEnterTime;
    }

    void SetSourcesAhead(const ui32 count) {
        SourcesAhead = count;
    }

    ui32 GetSourcesAhead() const {
        return SourcesAhead;
    }

    ui32 GetFilteredRowsCount() const {
        if (!HasStageResult() || GetStageResult().IsEmpty()) {
            return 0;
        }
        const auto& notAppliedFilter = GetStageResult().GetNotAppliedFilter();
        return notAppliedFilter ? notAppliedFilter->GetFilteredCount().value_or(GetStageResult().GetBatch()->num_rows())
                                : GetStageResult().GetBatch()->num_rows();
    }

    void AddExecutionDuration(const TDuration d) {
        TotalExecutionDuration += d;
    }

    void AddBytesRead(const ui64 bytes) {
        TotalBytesRead += bytes;
    }

    void OnStartProcessing();

    TDuration GetTotalDuration() const {
        return SourceCreatedTimestamp ? (TMonotonic::Now() - SourceCreatedTimestamp) : TDuration::Zero();
    }

    TDuration GetTotalExecutionDuration() const {
        return TotalExecutionDuration;
    }

    ui64 GetTotalBytesRead() const {
        return TotalBytesRead;
    }

    ui64 ExtractTotalBytesRead() {
        const ui64 result = TotalBytesRead;
        TotalBytesRead = 0;
        return result;
    }

    NLWTrace::TOrbit& GetDataSourceOrbit() {
        return DataSourceOrbit;
    }

    const NLWTrace::TOrbit& GetDataSourceOrbit() const {
        return DataSourceOrbit;
    }

    const TPortionDataAccessor& GetPortionAccessor() const;

    std::shared_ptr<TPortionDataAccessor> ExtractPortionAccessor();

    bool HasPortionAccessor() const {
        return !!Accessor;
    }

    void SetPortionAccessor(std::shared_ptr<TPortionDataAccessor>&& acc);

    template <class T>
    const T* GetAs() const {
        YDB_LOG_VERIFY(T::CheckTypeCast(Type),
            {"type", Type});
        return static_cast<const T*>(this);
    }

    template <class T>
    T* MutableAs() {
        YDB_LOG_VERIFY(T::CheckTypeCast(Type),
            {"type", Type});
        return static_cast<T*>(this);
    }

    template <class T>
    const T* GetOptionalAs() const {
        if (!T::CheckTypeCast(Type)) {
            return nullptr;
        }
        return static_cast<const T*>(this);
    }

    template <class T>
    T* MutableOptionalAs() {
        if (!T::CheckTypeCast(Type)) {
            return nullptr;
        }
        return static_cast<T*>(this);
    }

    virtual bool NeedPortionData() const {
        return true;
    }

    std::optional<ui32> GetRecordsCountOptional() const {
        return RecordsCountImpl;
    }

    virtual void InitRecordsCount(const ui32 recordsCount);

    ui32 GetRecordsCount() const;

    void StartAsyncSection();

    void CheckAsyncSection();

    void StartSyncSection();

    bool IsSyncSection() const {
        return AtomicGet(SyncSectionFlag) == 1;
    }

    void AddEvent(const TString& evDescription);

    TString GetEventsReport() const;

    TExecutionContext& MutableExecutionContext() {
        return ExecutionContext;
    }

    const TExecutionContext& GetExecutionContext() const {
        return ExecutionContext;
    }

    virtual const std::shared_ptr<ISnapshotSchema>& GetSourceSchema() const;

    virtual const std::shared_ptr<ISnapshotSchema>& GetSourceSchemaOptional() const {
        static std::shared_ptr<ISnapshotSchema> defaultValue;
        return defaultValue;
    }

    virtual ui64 GetUsedRawBytesOptional() const {
        return 0;
    }

    virtual TString GetColumnStorageId(const ui32 /*columnId*/) const;

    virtual TString GetEntityStorageId(const ui32 /*entityId*/) const;

    virtual TString GetIndexStorageId(const ui32 /*indexId*/) const;

    virtual TBlobRange RestoreBlobRange(const TBlobRangeLink16& /*rangeLink*/) const;

    IDataSource(const EType type, const ui32 sourceIdx, const std::shared_ptr<TSpecialReadContext>& context, const bool isConflicting,
        const TSnapshot& recordSnapshotMin, const TSnapshot& recordSnapshotMax, const std::optional<ui32> recordsCount,
        const std::optional<ui64> shardingVersion, const bool hasDeletions, const ui64 deprecatedPortionId);

    virtual ~IDataSource() = default;

    const std::vector<std::shared_ptr<NGroupedMemoryManager::TAllocationGuard>>& GetResourceGuards() const {
        return ResourceGuards;
    }

    std::vector<std::shared_ptr<NGroupedMemoryManager::TAllocationGuard>> ExtractResourceGuards();

    virtual THashMap<TChunkAddress, TString> DecodeBlobAddresses(NBlobOperations::NRead::TCompositeReadBlobs&& blobsOriginal) const = 0;

    bool IsConflicting() const {
        return ConflictingFlag;
    }

    bool IsSourceInMemory() const;

    bool HasSourceInMemoryFlag() const {
        return !!IsSourceInMemoryFlag;
    }

    void SetSourceInMemory(const bool value);

    void SetMemoryGroupId(const ui64 groupId);

    ui64 GetMemoryGroupId() const;

    virtual ui64 GetColumnsVolume(const std::set<ui32>& columnIds, const EMemType type) const = 0;

    ui64 GetResourceGuardsMemory() const;

    void RegisterAllocationGuard(const std::shared_ptr<NGroupedMemoryManager::TAllocationGuard>& guard) {
        ResourceGuards.emplace_back(guard);
    }

    void RememberFetchingAllocation(const std::shared_ptr<NGroupedMemoryManager::TAllocationGuard>& guard) {
        FetchingAllocationGuard = guard;
    }

    // Drops the unused part of the header prefetch. Does not increase the ticket.
    void ShrinkFetchingAllocation(const ui64 reservedPart, const ui64 actualPart) {
        const auto guard = FetchingAllocationGuard.lock();
        if (!guard) {
            return;
        }
        const ui64 next = ShrinkReserveVolume(guard->GetMemory(), reservedPart, actualPart);
        if (next < guard->GetMemory()) {
            guard->Update(next);
        }
    }

    virtual ui64 GetColumnRawBytes(const std::set<ui32>& columnIds) const = 0;
    virtual ui64 GetColumnBlobBytes(const std::set<ui32>& columnsIds) const = 0;

    static ui64 GetAbsentColumnsRawBytes(const TPortionDataAccessor& accessor, const ISnapshotSchema& sourceSchema,
        const ISnapshotSchema& resultSchema, const std::set<ui32>& columnIds);

    void AssembleColumns(const std::shared_ptr<TColumnsSet>& columns, const bool sequential = false);

    TExecutionResult StartFetchingColumns(const TFetchingScriptCursor& step, const TColumnsSetIds& columns) {
        return DoStartFetchingColumns(step, columns);
    }

    bool IsInFlightReleased() const {
        return InFlightReleasedFlag;
    }

    void SetInFlightReleased() {
        YDB_LOG_VERIFY(!InFlightReleasedFlag);
        InFlightReleasedFlag = true;
    }

    void ResetSourceFinishedFlag();

    void OnSourceFetchingFinishedSafe(IDataReader& owner, std::unique_ptr<TDataSourceLease> self);

    void OnEmptyStageData();

    void BuildStageResult();

    bool AddTxConflict();

    void InitStageData(std::unique_ptr<TFetchedData>&& data);

    std::unique_ptr<TFetchedData> ExtractStageData();

    void ClearStageData() {
        StageData.reset();
    }

    const TFetchedData& GetStageData() const;

    bool HasStageData() const {
        return !!StageData;
    }

    TFetchedData& MutableStageData();

    bool HasStageResult() const {
        return !!StageResult;
    }

    const TFetchedResult& GetStageResult() const;

    TFetchedResult& MutableStageResult();

    virtual std::optional<ui64> GetPortionIdOptional() const = 0;

    virtual NColumnShard::TInternalPathId GetPathId() const = 0;

    ui64 GetRawPathId() const {
        return GetPathId().GetRawValue();
    }

    ui64 GetTabletId() const {
        return GetContext()->GetCommonContext()->GetReadMetadata()->GetTabletId();
    }

    ui64 GetTxId() const {
        return GetContext()->GetCommonContext()->GetReadMetadata()->GetTxId();
    }
};

class TDataSourceLease: TNonCopyable {
private:
    const std::shared_ptr<IDataSource> Source;

public:
    explicit TDataSourceLease(std::shared_ptr<IDataSource>&& source)
        : Source(std::move(source))
    {
        YDB_LOG_VERIFY(Source);
    }

    IDataSource& GetSource() const {
        return *Source;
    }

    std::shared_ptr<const IDataSource> ShareReadOnly() const {
        return Source;
    }

    template <class T>
    std::shared_ptr<const T> ShareReadOnlyAs() const {
        YDB_LOG_VERIFY(T::CheckTypeCast(Source->GetType()),
            {"type", Source->GetType()});
        return std::static_pointer_cast<const T>(Source);
    }
};

}   // namespace NKikimr::NOlap::NReader::NCommon
