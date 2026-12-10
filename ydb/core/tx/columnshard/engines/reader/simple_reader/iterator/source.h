#pragma once
#include "context.h"
#include "fetched_data.h"

#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/reader/position.h>
#include <ydb/core/tx/columnshard/blob.h>
#include <ydb/core/tx/columnshard/blobs_action/abstract/action.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/common/snapshot.h>
#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>
#include <ydb/core/tx/columnshard/engines/predicate/range.h>
#include <ydb/core/tx/columnshard/engines/reader/common/comparable.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/common/columns_set.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/iterator/source.h>
#include <ydb/core/tx/columnshard/engines/scheme/indexes/abstract/collection.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/filtered_scheme.h>
#include <ydb/core/tx/columnshard/resource_subscriber/task.h>
#include <ydb/core/tx/limiter/grouped_memory/usage/abstract.h>

#include <util/string/join.h>

namespace NKikimr::NOlap {
class IDataReader;
}

namespace NKikimr::NOlap::NReader::NSimple {

using TCompareKeyForScanSequence = NCommon::TCompareKeyForScanSequence;
using TReplaceKeyAdapter = NCommon::TReplaceKeyAdapter;

class TFetchingInterval;
class TPlainReadData;
class IFetchTaskConstructor;
class IFetchingStep;
class TBuildFakeSpec;

class TPortionPage {
private:
    YDB_READONLY(ui32, StartIndex, 0);
    YDB_READONLY(ui32, RecordsCount, 0);
    YDB_READONLY(ui64, MemoryBytes, 0);
    YDB_ACCESSOR_DEF(std::shared_ptr<arrow::Table>, Result);

public:
    TPortionPage(const ui32 startIndex, const ui32 recordsCount, const ui64 memoryBytes)
        : StartIndex(startIndex)
        , RecordsCount(recordsCount)
        , MemoryBytes(memoryBytes)
    {
    }
};

class IDataSource: public NCommon::IDataSource {
private:
    using TBase = NCommon::IDataSource;
    virtual NJson::TJsonValue DoDebugJson() const = 0;
    std::shared_ptr<TFetchingScript> FetchingPlan;
    YDB_ACCESSOR(ui32, ResultRecordsCount, 0);
    bool ProcessingStarted = false;
    bool IsStartedByCursor = false;
    friend class TBuildFakeSpec;

    std::optional<TFetchingScriptCursor> ScriptCursor;
    std::shared_ptr<NGroupedMemoryManager::TGroupGuard> SourceGroupGuard;

    virtual void DoOnSourceFetchingFinishedSafe(IDataReader& owner, std::unique_ptr<NCommon::TDataSourceLease> self) override;
    virtual void DoBuildStageResult() override;
    virtual void DoOnEmptyStageData() override;

    void Finalize(const std::optional<ui64> memoryLimit);
    std::optional<ui32> PurposeSyncPointIndex;

protected:
    std::optional<ui64> UsedRawBytes;

    virtual void DoAbort() = 0;

    virtual NJson::TJsonValue DoDebugJsonForMemory() const {
        return NJson::JSON_MAP;
    }

    virtual NCommon::TExecutionResult DoStartFetchingAccessor(const TFetchingScriptCursor& step) = 0;

public:
    static bool CheckTypeCast(const EType type) {
        return type == NCommon::IDataSource::EType::SimplePortion || type == NCommon::IDataSource::EType::SimpleAggregation ||
               type == NCommon::IDataSource::EType::SimpleSysInfo;
    }

    void ActualizeAggregatedMemoryGuards() {
        const ui64 originalRecordsCount = GetRecordsCount();
        YDB_LOG_VERIFY(originalRecordsCount);
        if (!HasStageData()) {
            return;
        }
        const ui64 resultRecordsCount = GetStageData().HasTable() ? GetStageData().GetTable().GetRecordsCountActualOptional().value_or(0) : 0;
        if (!resultRecordsCount) {
            ClearMemoryGuards();
            return;
        }
        if (originalRecordsCount <= resultRecordsCount) {
            return;
        }

        const double kffCorrection = resultRecordsCount * 1.0 / originalRecordsCount;
        for (auto&& i : ResourceGuards) {
            i->Update(kffCorrection * i->GetMemory(), false);
        }
    }

    void ClearMemoryGuards();

    ui32 GetPurposeSyncPointIndex() const {
        YDB_LOG_VERIFY(PurposeSyncPointIndex);
        return *PurposeSyncPointIndex;
    }

    void ResetPurposeSyncPointIndex() {
        YDB_LOG_VERIFY(PurposeSyncPointIndex);
        PurposeSyncPointIndex.reset();
    }

    void SetPurposeSyncPointIndex(const ui32 value) {
        if (!PurposeSyncPointIndex) {
            YDB_LOG_VERIFY(value == 0);
        } else {
            YDB_LOG_VERIFY(*PurposeSyncPointIndex + 1 == value);
        }
        PurposeSyncPointIndex = value;
    }

    void InitPurposeSyncPointIndex(const ui32 value) {
        YDB_LOG_VERIFY(!PurposeSyncPointIndex);
        PurposeSyncPointIndex = value;
    }

    virtual void InitUsedRawBytes() = 0;

    ui64 GetUsedRawBytes() const {
        YDB_LOG_VERIFY(UsedRawBytes);
        return *UsedRawBytes;
    }

    virtual ui64 GetUsedRawBytesOptional() const override {
        return UsedRawBytes.value_or(0);
    }

    void SetUsedRawBytes(const ui64 value) {
        YDB_LOG_VERIFY(!UsedRawBytes);
        UsedRawBytes = value;
    }

    bool GetIsStartedByCursor() const {
        return IsStartedByCursor;
    }

    const std::shared_ptr<NGroupedMemoryManager::TGroupGuard>& GetGroupGuard() const {
        YDB_LOG_VERIFY(SourceGroupGuard);
        return SourceGroupGuard;
    }

    std::shared_ptr<NGroupedMemoryManager::TGroupGuard> ExtractGroupGuard() {
        YDB_LOG_VERIFY(SourceGroupGuard);
        auto result = std::move(SourceGroupGuard);
        SourceGroupGuard = nullptr;
        return std::move(result);
    }

    ui64 GetMemoryGroupId() const {
        YDB_LOG_VERIFY(SourceGroupGuard);
        return SourceGroupGuard->GetGroupId();
    }

    virtual void ClearResult() {
        ClearStageData();
        MutableExecutionContext().Stop();
        StageResult.reset();
        ClearMemoryGuards();
    }

    void SetIsStartedByCursor() {
        IsStartedByCursor = true;
    }

    void SetCursor(TFetchingScriptCursor&& scriptCursor) {
        YDB_LOG_VERIFY(!ScriptCursor);
        ScriptCursor = std::move(scriptCursor);
    }

    static void ContinueCursor(std::unique_ptr<NCommon::TDataSourceLease> sourceLease);

    virtual NArrow::TSimpleRow GetFirstPK() const = 0;
    virtual NArrow::TSimpleRow GetLastPK() const = 0;

    static void StartProcessing(std::unique_ptr<NCommon::TDataSourceLease> sourceLease);
    virtual void InitializeProcessing();
    virtual ui64 PredictAccessorsSize(const std::set<ui32>& entityIds) const = 0;

    NCommon::TExecutionResult StartFetchingAccessor(const TFetchingScriptCursor& step) {
        return DoStartFetchingAccessor(step);
    }

    virtual TInternalPathId GetPathId() const override = 0;
    virtual bool HasIndexes(const std::set<ui32>& indexIds) const = 0;

    void InitFetchingPlan(const std::shared_ptr<TFetchingScript>& fetching);

    bool HasFetchingPlan() const {
        return !!FetchingPlan;
    }

    virtual ui64 GetIndexRawBytes(const std::set<ui32>& indexIds) const = 0;

    void Abort() {
        DoAbort();
    }

    NJson::TJsonValue DebugJsonForMemory() const {
        NJson::TJsonValue result = NJson::JSON_MAP;
        result.InsertValue("details", DoDebugJsonForMemory());
        result.InsertValue("count", GetRecordsCount());
        return result;
    }

    NJson::TJsonValue DebugJson() const {
        NJson::TJsonValue result = NJson::JSON_MAP;
        result.InsertValue("source_idx", GetSourceIdx());
        result.InsertValue("specific", DoDebugJson());
        return result;
    }

    bool OnIntervalFinished(const ui32 intervalIdx);

    IDataSource(const EType type, const ui32 sourceIdx, const std::shared_ptr<NCommon::TSpecialReadContext>& context, const bool isConflicting,
        const TSnapshot& recordSnapshotMin, const TSnapshot& recordSnapshotMax, const std::optional<ui32> recordsCount,
        const std::optional<ui64> shardingVersion, const bool hasDeletions, const ui64 deprecatedPortionId)
        : TBase(type, sourceIdx, context, isConflicting, recordSnapshotMin, recordSnapshotMax, recordsCount, shardingVersion, hasDeletions,
              deprecatedPortionId)
    {
    }

    virtual ~IDataSource() = default;
};

class TPortionDataSource: public IDataSource {
private:
    using TBase = IDataSource;
    const TPortionInfo::TConstPtr Portion;
    std::shared_ptr<ISnapshotSchema> Schema;
    const TReplaceKeyAdapter Start;
    const TReplaceKeyAdapter Finish;

    YDB_READONLY(TPKRangeFilter::EUsageClass, UsageClass, TPKRangeFilter::EUsageClass::PartialUsage);

    void NeedFetchColumns(const std::set<ui32>& columnIds, TBlobsAction& blobsAction,
        THashMap<TChunkAddress, TPortionDataAccessor::TAssembleBlobInfo>& nullBlocks, const std::shared_ptr<NArrow::TColumnFilter>& filter);

    virtual NCommon::TExecutionResult DoStartFetchingColumns(const TFetchingScriptCursor& step, const TColumnsSetIds& columns) override;
    void DoAssembleColumns(
        const std::shared_ptr<TColumnsSet>& columns, bool sequential, NColumnShard::TAssembleDetails* assemblerStats) override;

    std::shared_ptr<NIndexes::TSkipIndex> SelectOptimalIndex(
        const std::vector<std::shared_ptr<NIndexes::TSkipIndex>>& indexes, const NArrow::NSSA::TIndexCheckOperation& op) const;
    // Resolves the index meta (nullptr if there is no suitable index) for every check operation of the fetch context.
    THashMap<TCheckIndexContext, std::shared_ptr<NIndexes::IIndexMeta>> SelectIndexesForFetch(const TFetchIndexContext& indexContext) const;
    // Stored bytes of the indexes selected for the given contexts. Inplace payload is included: the scan copies it.
    ui64 GetIndexesDataSizeForFetch(const THashMap<ui32, TFetchIndexContext>& indexes) const;

    virtual TConclusion<NArrow::NSSA::TExecutionResult> DoStartDeduplication(
        const NArrow::NSSA::TProcessorContext& context, const ui32 outputId) override;

    virtual TConclusion<NCommon::TExecutionResult> DoStartFetchImpl(
        const NArrow::NSSA::TProcessorContext& context, const std::vector<std::shared_ptr<NCommon::IKernelFetchLogic>>& fetchersExt) override;

    virtual TConclusion<NCommon::TExecutionResult> DoStartReserveMemory(const NArrow::NSSA::TProcessorContext& context,
        const THashMap<ui32, IDataSource::TDataAddress>& columns, const THashMap<ui32, IDataSource::TFetchIndexContext>& indexes,
        const THashMap<ui32, IDataSource::TFetchHeaderContext>& headers,
        const std::shared_ptr<NArrow::NSSA::IMemoryCalculationPolicy>& policy) override;
    virtual TConclusion<std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>> DoStartFetchIndex(
        const NArrow::NSSA::TProcessorContext& context, const TFetchIndexContext& fetchContext) override;
    virtual TConclusion<NArrow::TColumnFilter> DoCheckIndex(const NArrow::NSSA::TProcessorContext& context,
        const TCheckIndexContext& fetchContext, const std::shared_ptr<arrow::Scalar>& value) override;
    virtual TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> DoStartFetchHeader(
        const NArrow::NSSA::TProcessorContext& context, const TFetchHeaderContext& fetchContext) override;
    virtual TConclusion<NArrow::TColumnFilter> DoCheckHeader(
        const NArrow::NSSA::TProcessorContext& context, const TCheckHeaderContext& fetchContext) override;
    virtual TConclusionStatus DoAssembleAccessor(
        const NArrow::NSSA::TProcessorContext& context, const ui32 columnId, const TString& subColumnName) override;
    virtual TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> DoStartFetchData(
        const NArrow::NSSA::TProcessorContext& context, const TDataAddress& addr) override;

    virtual NJson::TJsonValue DoDebugJson() const override {
        NJson::TJsonValue result = NJson::JSON_MAP;
        result.InsertValue("type", "portion");
        result.InsertValue("info", Portion->DebugString());
        result.InsertValue("start", Start.DebugString());
        result.InsertValue("finish", Finish.DebugString());
        return result;
    }

    virtual NJson::TJsonValue DoDebugJsonForMemory() const override {
        NJson::TJsonValue result = TBase::DoDebugJsonForMemory();
        if (HasPortionAccessor()) {
            auto columns = GetPortionAccessor().GetColumnIds();
            //        result.InsertValue("sequential_columns", JoinSeq(",", SequentialEntityIds));
            result.InsertValue("in_mem", GetPortionAccessor().GetColumnRawBytes(columns, false));
            result.InsertValue("columns_in_mem", JoinSeq(",", columns));
        }
        result.InsertValue("portion_id", Portion->GetPortionId());
        result.InsertValue("raw", Portion->GetTotalRawBytes());
        result.InsertValue("blob", Portion->GetTotalBlobBytes());
        result.InsertValue("read_memory", GetColumnRawBytes(GetPortionAccessor().GetColumnIds()));
        return result;
    }

    virtual void DoAbort() override;

    virtual TInternalPathId GetPathId() const override {
        return Portion->GetPathId();
    }

    virtual NCommon::TExecutionResult DoStartFetchingAccessor(const TFetchingScriptCursor& step) override;

public:
    virtual void InitUsedRawBytes() override {
        YDB_LOG_VERIFY(!UsedRawBytes);
        const auto& columnIds = GetContext()->GetAllUsageColumns()->GetColumnIds();
        UsedRawBytes = GetPortionAccessor().GetColumnRawBytes(columnIds, false) +
                       GetAbsentColumnsRawBytes(GetPortionAccessor(), *Schema, *GetContext()->GetReadMetadata()->GetResultSchema(), columnIds);
    }

    static bool CheckTypeCast(const EType type) {
        return type == NCommon::IDataSource::EType::SimplePortion;
    }

    virtual TString GetEntityStorageId(const ui32 entityId) const override {
        return Portion->GetEntityStorageId(entityId, Schema->GetIndexInfo());
    }

    virtual TString GetIndexStorageId(const ui32 indexId) const override {
        return Portion->GetIndexStorageId(indexId, Schema->GetIndexInfo());
    }

    virtual TString GetColumnStorageId(const ui32 columnId) const override {
        return Portion->GetColumnStorageId(columnId, Schema->GetIndexInfo());
    }

    virtual TBlobRange RestoreBlobRange(const TBlobRangeLink16& rangeLink) const override {
        return GetPortionAccessor().RestoreBlobRange(rangeLink);
    }

    virtual const std::shared_ptr<ISnapshotSchema>& GetSourceSchema() const override {
        return Schema;
    }

    virtual const std::shared_ptr<ISnapshotSchema>& GetSourceSchemaOptional() const override {
        return Schema;
    }

    const TReplaceKeyAdapter& GetStart() const {
        return Start;
    }

    const TReplaceKeyAdapter& GetFinish() const {
        return Finish;
    }

    virtual ui64 PredictAccessorsSize(const std::set<ui32>& entityIds) const override {
        return Portion->GetApproxChunksCount(entityIds.size()) * sizeof(TColumnRecord);
    }

    virtual void InitializeProcessing() override {
        YDB_LOG_VERIFY(HasPortionAccessor(),
            {"type", GetType()});
        TBase::InitializeProcessing();
    }

    virtual NArrow::TSimpleRow GetFirstPK() const override {
        if (GetContext()->GetReadMetadata()->IsDescSorted()) {
            return Portion->IndexKeyEnd();
        } else {
            return Portion->IndexKeyStart();
        }
    }

    virtual NArrow::TSimpleRow GetLastPK() const override {
        if (GetContext()->GetReadMetadata()->IsDescSorted()) {
            return Portion->IndexKeyStart();
        } else {
            return Portion->IndexKeyEnd();
        }
    }

    virtual bool DoAddTxConflict() override;

    virtual bool HasIndexes(const std::set<ui32>& indexIds) const override {
        return Schema->GetIndexInfo().HasIndexes(indexIds);
    }

    virtual THashMap<TChunkAddress, TString> DecodeBlobAddresses(NBlobOperations::NRead::TCompositeReadBlobs&& blobsOriginal) const override {
        return GetPortionAccessor().DecodeBlobAddresses(std::move(blobsOriginal), Schema->GetIndexInfo());
    }

    virtual ui64 GetColumnsVolume(const std::set<ui32>& columnIds, const EMemType type) const override {
        YDB_LOG_VERIFY(columnIds.size());
        switch (type) {
            case EMemType::Raw:
                return GetColumnRawBytes(columnIds);
            case EMemType::Blob:
                return GetPortionAccessor().GetColumnBlobBytes(columnIds, false);
            case EMemType::RawSequential:
                return GetPortionAccessor().GetMinMemoryForReadColumns(columnIds);
        }
    }

    virtual ui64 GetColumnRawBytes(const std::set<ui32>& columnsIds) const override {
        YDB_LOG_VERIFY(columnsIds.size());
        return GetPortionAccessor().GetColumnRawBytes(columnsIds, false) +
               GetAbsentColumnsRawBytes(GetPortionAccessor(), *Schema, *GetContext()->GetReadMetadata()->GetResultSchema(), columnsIds);
    }

    virtual ui64 GetColumnBlobBytes(const std::set<ui32>& columnsIds) const override {
        return GetPortionAccessor().GetColumnBlobBytes(columnsIds, false);
    }

    virtual ui64 GetIndexRawBytes(const std::set<ui32>& indexIds) const override {
        return GetPortionAccessor().GetIndexRawBytes(indexIds, false);
    }

    const TPortionInfo& GetPortionInfo() const {
        return *Portion;
    }

    const TPortionInfo::TConstPtr& GetPortionInfoPtr() const {
        return Portion;
    }

    std::optional<ui64> GetPortionIdOptional() const override {
        return Portion->GetPortionId();
    }

    TPortionDataSource(const ui32 sourceIdx, const std::shared_ptr<TPortionInfo>& portion,
        const std::shared_ptr<NCommon::TSpecialReadContext>& context, const bool isConflicting);
};

class TAggregationDataSource: public IDataSource {
private:
    using TBase = IDataSource;
    YDB_READONLY_DEF(std::vector<std::unique_ptr<NCommon::TDataSourceLease>>, Sources);
    const ui32 LastSourceIdx;
    const ui64 LastSourceRecordsCount;
    const std::optional<ui64> LastPortionIdOptional;

    void DoBuildStageResult() override {
        const ui32 recordsCount = GetStageData().GetTable().GetRecordsCountActualVerified();
        StageResult = std::make_unique<TFetchedResult>(ExtractStageData(), *GetContext()->GetCommonContext()->GetResolver());
        StageResult->SetPages({ TPortionDataAccessor::TReadPage(0, recordsCount, 0) });
        StageResult->SetResultChunk(StageResult->GetBatch()->BuildTableVerified(), 0, recordsCount);
    }

    virtual void InitUsedRawBytes() override {
        YDB_LOG_VERIFY(false);
    }

    virtual NCommon::TExecutionResult DoStartFetchingColumns(const TFetchingScriptCursor& /*step*/, const TColumnsSetIds& /*columns*/) override {
        YDB_LOG_VERIFY(false);
        return NCommon::TExecutionResult::Done();
    }

    void DoAssembleColumns(const std::shared_ptr<TColumnsSet>&, bool, NColumnShard::TAssembleDetails*) override {
        YDB_LOG_VERIFY(false);
    }

    virtual TConclusion<NCommon::TExecutionResult> DoStartFetchImpl(const NArrow::NSSA::TProcessorContext& /*context*/,
        const std::vector<std::shared_ptr<NCommon::IKernelFetchLogic>>& /*fetchersExt*/) override {
        return TConclusionStatus::Fail("not implemented DoStartFetchImpl for TAggregationDataSource");
    }

    virtual TConclusion<NCommon::TExecutionResult> DoStartReserveMemory(const NArrow::NSSA::TProcessorContext& /*context*/,
        const THashMap<ui32, IDataSource::TDataAddress>& /*columns*/, const THashMap<ui32, IDataSource::TFetchIndexContext>& /*indexes*/,
        const THashMap<ui32, IDataSource::TFetchHeaderContext>& /*headers*/,
        const std::shared_ptr<NArrow::NSSA::IMemoryCalculationPolicy>& /*policy*/) override {
        return TConclusionStatus::Fail("not implemented DoStartReserveMemory for TAggregationDataSource");
    }

    virtual TConclusion<std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>> DoStartFetchIndex(
        const NArrow::NSSA::TProcessorContext& /*context*/, const TFetchIndexContext& /*fetchContext*/) override {
        return TConclusionStatus::Fail("not implemented DoStartFetchIndex for TAggregationDataSource");
    }

    virtual TConclusion<NArrow::TColumnFilter> DoCheckIndex(const NArrow::NSSA::TProcessorContext& /*context*/,
        const TCheckIndexContext& /*fetchContext*/, const std::shared_ptr<arrow::Scalar>& /*value*/) override {
        return TConclusionStatus::Fail("not implemented DoCheckIndex for TAggregationDataSource");
    }

    virtual TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> DoStartFetchHeader(
        const NArrow::NSSA::TProcessorContext& /*context*/, const TFetchHeaderContext& /*fetchContext*/) override {
        return TConclusionStatus::Fail("not implemented DoStartFetchHeader for TAggregationDataSource");
    }

    virtual TConclusion<NArrow::TColumnFilter> DoCheckHeader(
        const NArrow::NSSA::TProcessorContext& /*context*/, const TCheckHeaderContext& /*fetchContext*/) override {
        return TConclusionStatus::Fail("not implemented DoCheckHeader for TAggregationDataSource");
    }

    virtual TConclusionStatus DoAssembleAccessor(
        const NArrow::NSSA::TProcessorContext& /*context*/, const ui32 /*columnId*/, const TString& /*subColumnName*/) override {
        YDB_LOG_VERIFY(false);
        return TConclusionStatus::Fail("not implemented DoAssembleAccessor for TAggregationDataSource");
    }

    virtual TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> DoStartFetchData(
        const NArrow::NSSA::TProcessorContext& /*context*/, const TDataAddress& /*addr*/) override {
        return TConclusionStatus::Fail("not implemented DoStartFetchData for TAggregationDataSource");
    }

    virtual NJson::TJsonValue DoDebugJson() const override {
        NJson::TJsonValue result = NJson::JSON_MAP;
        result.InsertValue("type", "aggregation");
        return result;
    }

    virtual void DoAbort() override {
    }

    virtual TInternalPathId GetPathId() const override {
        return Sources.front()->GetSource().GetAs<IDataSource>()->GetPathId();
    }

    virtual NCommon::TExecutionResult DoStartFetchingAccessor(const TFetchingScriptCursor& /*step*/) override {
        YDB_LOG_VERIFY(false);
        return NCommon::TExecutionResult::Done();
    }

    static ui32 CalcInputRecordsCount(const std::vector<std::unique_ptr<NCommon::TDataSourceLease>>& sources) {
        ui32 recordsCount = 0;
        for (auto&& i : sources) {
            recordsCount += i->GetSource().GetStageData().GetTable().GetRecordsCountActualVerified();
        }
        return recordsCount;
    }

    std::optional<ui64> GetPortionIdOptional() const override {
        return std::nullopt;
    }

public:
    static bool CheckTypeCast(const EType type) {
        return type == NCommon::IDataSource::EType::SimpleAggregation;
    }

    ui64 GetLastSourceIdx() const {
        return LastSourceIdx;
    }

    ui64 GetLastSourceRecordsCount() const {
        return LastSourceRecordsCount;
    }

    const std::optional<ui64>& GetLastPortionIdOptional() const {
        return LastPortionIdOptional;
    }

    virtual TString GetEntityStorageId(const ui32 /*entityId*/) const override {
        YDB_LOG_VERIFY(false);
        return "";
    }

    virtual TString GetIndexStorageId(const ui32 /*indexId*/) const override {
        YDB_LOG_VERIFY(false);
        return "";
    }

    virtual TString GetColumnStorageId(const ui32 /*columnId*/) const override {
        YDB_LOG_VERIFY(false);
        return "";
    }

    virtual TBlobRange RestoreBlobRange(const TBlobRangeLink16& /*rangeLink*/) const override {
        YDB_LOG_VERIFY(false);
        return TBlobRange();
    }

    virtual const std::shared_ptr<ISnapshotSchema>& GetSourceSchema() const override {
        YDB_LOG_VERIFY(false);
        return Default<std::shared_ptr<ISnapshotSchema>>();
    }

    virtual ui64 PredictAccessorsSize(const std::set<ui32>& /*entityIds*/) const override {
        YDB_LOG_VERIFY(false);
        return 0;
    }

    virtual NArrow::TSimpleRow GetFirstPK() const override {
        YDB_LOG_VERIFY(false);
        return NArrow::TSimpleRow(nullptr, 0);
    }

    virtual NArrow::TSimpleRow GetLastPK() const override {
        YDB_LOG_VERIFY(false,
            {"error", "GetLastPK not implemented"});
        return NArrow::TSimpleRow(nullptr, 0);
    }

    virtual bool DoAddTxConflict() override {
        YDB_LOG_VERIFY(false);
        return false;
    }

    virtual bool HasIndexes(const std::set<ui32>& /*indexIds*/) const override {
        YDB_LOG_VERIFY(false);
        return false;
    }

    virtual THashMap<TChunkAddress, TString> DecodeBlobAddresses(
        NBlobOperations::NRead::TCompositeReadBlobs&& /*blobsOriginal*/) const override {
        YDB_LOG_VERIFY(false);
        return {};
    }

    virtual ui64 GetColumnsVolume(const std::set<ui32>& /*columnIds*/, const EMemType /*type*/) const override {
        YDB_LOG_VERIFY(false);
        return 0;
    }

    virtual ui64 GetColumnRawBytes(const std::set<ui32>& /*columnsIds*/) const override {
        YDB_LOG_VERIFY(false);
        return 0;
    }

    virtual ui64 GetColumnBlobBytes(const std::set<ui32>& /*columnsIds*/) const override {
        YDB_LOG_VERIFY(false);
        return 0;
    }

    virtual ui64 GetIndexRawBytes(const std::set<ui32>& /*indexIds*/) const override {
        YDB_LOG_VERIFY(false);
        return 0;
    }

    TAggregationDataSource(
        std::vector<std::unique_ptr<NCommon::TDataSourceLease>>&& sources, const std::shared_ptr<NCommon::TSpecialReadContext>& context)
        : TAggregationDataSource(std::move(sources), LastOf(sources), context)
    {
    }

private:
    static const NCommon::IDataSource& LastOf(const std::vector<std::unique_ptr<NCommon::TDataSourceLease>>& sources) {
        YDB_LOG_VERIFY(sources.size());
        return sources.back()->GetSource();
    }

    TAggregationDataSource(std::vector<std::unique_ptr<NCommon::TDataSourceLease>>&& sources, const NCommon::IDataSource& last,
        const std::shared_ptr<NCommon::TSpecialReadContext>& context)
        : TBase(EType::SimpleAggregation, last.GetSourceIdx(), context, /*isConflicting*/ false, TSnapshot::Zero(), TSnapshot::Zero(),
              CalcInputRecordsCount(sources), std::nullopt, false, last.GetSourceId())
        , Sources(std::move(sources))
        , LastSourceIdx(last.GetSourceIdx())
        , LastSourceRecordsCount(last.GetRecordsCount())
        , LastPortionIdOptional(last.GetPortionIdOptional())
    {
    }
};

}   // namespace NKikimr::NOlap::NReader::NSimple
