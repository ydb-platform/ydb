#pragma once
#include <ydb/core/tx/columnshard/counters/scan.h>
#include <ydb/core/tx/columnshard/engines/reader/abstract/read_metadata.h>
#include <ydb/core/tx/columnshard/engines/reader/common/conveyor_task.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/common/columns_set.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/iterator/fetching.h>
#include <ydb/core/tx/columnshard/engines/reader/trivial_reader/duplicates/events.h>
#include <ydb/core/tx/columnshard/engines/scheme/abstract_scheme.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/limiter/grouped_memory/usage/abstract.h>

#include <ydb/library/accessor/accessor.h>

namespace NKikimr::NOlap::NReader::NTrivial {

class IDataSource;
using TColumnsSet = NCommon::TColumnsSet;
using TIndexesSet = NCommon::TIndexesSet;
using TColumnsSetIds = NCommon::TColumnsSetIds;
using EMemType = NCommon::EMemType;
using TFetchingScriptCursor = NCommon::TFetchingScriptCursor;
using TStepAction = NCommon::TStepAction;
using TExecutionResult = NCommon::TExecutionResult;

class IFetchingStep: public NCommon::IFetchingStep {
private:
    using TBase = NCommon::IFetchingStep;

public:
    using TBase::TBase;
};

class IDataSource;

class TStepAggregationSources: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    const std::shared_ptr<NArrow::NSSA::IResourcesAggregator> Aggregator;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const;

public:
    TStepAggregationSources(const std::shared_ptr<NArrow::NSSA::IResourcesAggregator>& proc)
        : TBase("AGGREGATION")
        , Aggregator(proc)
    {
    }

    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;
};

class TCleanAggregationSources: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    const std::shared_ptr<NArrow::NSSA::IResourcesAggregator> Aggregator;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const;

public:
    TCleanAggregationSources(const std::shared_ptr<NArrow::NSSA::IResourcesAggregator>& proc)
        : TBase("CLEAN_AGGREGATION")
        , Aggregator(proc)
    {
    }

    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;
};

class TDetectInMemStep: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    const TColumnsSetIds Columns;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const;

protected:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    virtual TString DoDebugString() const override {
        return TStringBuilder() << "columns=" << Columns.DebugString() << ";";
    }

public:
    virtual ui64 GetProcessingDataSize(const NCommon::IDataSource& source) const override;

    TDetectInMemStep(const TColumnsSetIds& columns)
        : TBase("FETCHING_COLUMNS")
        , Columns(columns)
    {
        YDB_LOG_VERIFY(Columns.GetColumnsCount());
    }
};

class TPrepareResultStep: public IFetchingStep {
    void BuildStatisticsDetails(NColumnShard::TStep& step, const NCommon::TSpecialReadContext*) const override {
        step.MutablePrepareResult()->AddStartResultBuildingInplace(StartResultBuildingInplace);
    }

private:
    using TBase = IFetchingStep;
    const bool StartResultBuildingInplace;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step, const TDuration executionDurationMs) const;

protected:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    virtual TString DoDebugString() const override {
        return TStringBuilder();
    }

public:
    virtual ui64 GetProcessingDataSize(const NCommon::IDataSource& /*source*/) const override {
        return 0;
    }

    TPrepareResultStep(const bool startResultBuildingInplace, NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("PREPARE_RESULT", kind)
        , StartResultBuildingInplace(startResultBuildingInplace)
    {
    }
};

class TBuildResultStep: public IFetchingStep {
    void BuildStatisticsDetails(NColumnShard::TStep& step, const NCommon::TSpecialReadContext*) const override {
        auto* bounds = step.MutableBuildResult()->MutablePageBounds();
        bounds->SetMinStartIndex(StartIndex);
        bounds->SetMaxStartIndex(StartIndex);
        bounds->SetMinRecordsCount(RecordsCount);
        bounds->SetMaxRecordsCount(RecordsCount);
    }

private:
    using TBase = IFetchingStep;
    const ui32 StartIndex;
    const ui32 RecordsCount;
    bool IsPageSkippedByFilter(NCommon::IDataSource& source) const;
    std::shared_ptr<arrow::Table> BuildPageResultBatch(NCommon::IDataSource& source) const;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step, const TDuration executionDurationMs) const;

protected:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    virtual TString DoDebugString() const override {
        return TStringBuilder();
    }

public:
    virtual ui64 GetProcessingDataSize(const NCommon::IDataSource& /*source*/) const override {
        return 0;
    }

    TBuildResultStep(const ui32 startIndex, const ui32 recordsCount, NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("BUILD_RESULT", kind)
        , StartIndex(startIndex)
        , RecordsCount(recordsCount)
    {
    }
};

class TColumnBlobsFetchingStep: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    TColumnsSetIds Columns;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const;

protected:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    virtual TString DoDebugString() const override {
        return TStringBuilder() << "columns=" << Columns.DebugString() << ";";
    }

public:
    virtual ui64 GetProcessingDataSize(const NCommon::IDataSource& source) const override;

    TColumnBlobsFetchingStep(const TColumnsSetIds& columns)
        : TBase("FETCHING_COLUMNS")
        , Columns(columns)
    {
        YDB_LOG_VERIFY(Columns.GetColumnsCount());
    }
};

class TPortionAccessorFetchedStep: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const;

protected:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    virtual TString DoDebugString() const override {
        return TStringBuilder();
    }

public:
    TPortionAccessorFetchedStep()
        : TBase("PORTION_ACCESSOR_FETCHED")
    {
    }
};

class TFilterCutLimit: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    const ui32 Limit;
    const bool Reverse;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const;

public:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    TFilterCutLimit(const ui32 limit, const bool reverse)
        : TBase("LIMIT")
        , Limit(limit)
        , Reverse(reverse)
    {
        YDB_LOG_VERIFY(Limit);
    }
};

class TPredicateFilter: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step, const ui32 filteredRows) const;

public:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    TPredicateFilter(NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("PREDICATE", kind)
    {
    }
};

class TConflictDetector: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const;

public:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    TConflictDetector(NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("CONFLICT_DETECTOR", kind)
    {
    }
};

class TInitializeSourceStep: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const;

public:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    TInitializeSourceStep(NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("INITIALIZE_SOURCE", kind)
    {
    }
};

class TDetectInMemFlag: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    TColumnsSetIds Columns;
    void ReportTracing(
        NCommon::IDataSource& source, const TFetchingScriptCursor& step, const ui64 columnRawBytes, const ui64 columnBlobBytes) const;

public:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    TDetectInMemFlag(const TColumnsSetIds& columns, NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("DETECT_IN_MEM_FLAG", kind)
        , Columns(columns)
    {
    }
};

class TDeletionFilter: public IFetchingStep {
    void BuildStatisticsDetails(NColumnShard::TStep& step, const NCommon::TSpecialReadContext* context) const override {
        NCommon::FillStatisticsColumns(
            *step.MutableDeletionFilter()->MutableColumns(), { static_cast<ui32>(IIndexInfo::ESpecialColumn::DELETE_FLAG) }, context);
    }

private:
    using TBase = IFetchingStep;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const;

public:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    TDeletionFilter(NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("DELETION", kind)
    {
    }
};

// Leaves only the requested columns in the requested order when a read has no program to build the result:
// service columns fetched for filtering (e.g. the deletion flag) must not leak into the result.
class TProjectionStep: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    const std::vector<ui32> ColumnIds;

public:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    TProjectionStep(const std::vector<ui32>& columnIds)
        : TBase("PROJECTION")
        , ColumnIds(columnIds)
    {
        YDB_LOG_VERIFY(ColumnIds.size());
    }
};

class TShardingFilter: public IFetchingStep {
    void BuildStatisticsDetails(NColumnShard::TStep& step, const NCommon::TSpecialReadContext* context) const override {
        if (context) {
            NCommon::FillStatisticsColumns(
                *step.MutableShardingFilter()->MutableColumns(), context->GetShardingColumns()->GetColumnIds(), context);
        }
    }

private:
    using TBase = IFetchingStep;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const;

public:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    TShardingFilter(NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("SHARDING", kind)
    {
    }
};

class TDuplicateFilter: public IFetchingStep {
private:
    using TBase = IFetchingStep;

    class TFilterSubscriber: public NDuplicateFiltering::IFilterSubscriber {
    private:
        std::unique_ptr<NCommon::TDataSourceLease> SourceLease;
        TFetchingScriptCursor Step;
        const std::optional<ui32> OutputResourceId;
        NColumnShard::TCounterGuard TaskGuard;

        void ReportTracing(NCommon::IDataSource& source) const;
        virtual void OnFilterReady(NArrow::TColumnFilter&& filter) override;
        virtual void OnFailure(const TString& reason) override;

    public:
        class TStartJob: public NCommon::IAsyncJob {
        private:
            const NActors::TActorId DuplicatesManager;
            const TFetchingScriptCursor Step;
            const std::optional<ui32> OutputResourceId;

        public:
            TStartJob(const NActors::TActorId& duplicatesManager, const TFetchingScriptCursor& step, const std::optional<ui32> outputResourceId)
                : DuplicatesManager(duplicatesManager)
                , Step(step)
                , OutputResourceId(outputResourceId)
            {
            }

            virtual void Start(std::unique_ptr<NCommon::TDataSourceLease> sourceLease) override;
        };

        TFilterSubscriber(std::unique_ptr<NCommon::TDataSourceLease> sourceLease, const TFetchingScriptCursor& step,
            const std::optional<ui32> outputResourceId);
    };

    static TConclusion<TExecutionResult> Start(
        NCommon::IDataSource& source, const TFetchingScriptCursor& step, const std::optional<ui32> outputResourceId);

public:
    static TConclusion<TExecutionResult> StartInProgram(NCommon::IDataSource& source, const ui32 outputResourceId);

    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    TDuplicateFilter(NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("DUPLICATE", kind)
    {
    }
};

class TUpdateAggregatedMemoryStep: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    void ReportTracing(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const;

public:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(NCommon::IDataSource& source, const TFetchingScriptCursor& step) const override;

    TUpdateAggregatedMemoryStep()
        : TBase("ACTUALIZE_MEMORY_AGGR")
    {
    }
};
}   // namespace NKikimr::NOlap::NReader::NTrivial
