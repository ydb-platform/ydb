#pragma once
#include "fetching.h"

#include <ydb/core/tx/limiter/grouped_memory/usage/abstract.h>

namespace NKikimr::NOlap::NReader::NCommon {

class TAllocateMemoryStep: public IFetchingStep {
    void BuildStatisticsDetails(NColumnShard::TStep& step, const TSpecialReadContext*) const override;

private:
    using TBase = IFetchingStep;

    class TColumnsPack {
    private:
        YDB_READONLY_DEF(TColumnsSetIds, Columns);
        YDB_READONLY(EMemType, MemType, EMemType::Blob);

    public:
        TColumnsPack(const TColumnsSetIds& columns, const EMemType memType)
            : Columns(columns)
            , MemType(memType)
        {
        }
    };

    std::vector<TColumnsPack> Packs;
    THashMap<ui32, THashSet<EMemType>> Control;
    const NArrow::NSSA::IMemoryCalculationPolicy::EStage StageIndex;
    const std::optional<ui64> PredefinedSize;

    void ReportTracing(IDataSource& source, const TFetchingScriptCursor& step, const TDuration executionDurationMs, const ui64 size) const;

protected:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(IDataSource& source, const TFetchingScriptCursor& step) const override;
    virtual ui64 GetProcessingDataSize(const IDataSource& source) const override;

    virtual TString DoDebugString() const override {
        std::vector<TString> columns;
        for (const auto& pack : Packs) {
            for (const ui32 columnId : pack.GetColumns().GetColumnIds()) {
                columns.emplace_back(TStringBuilder() << pack.GetMemType() << ':' << columnId);
            }
        }
        return TStringBuilder() << "stage=" << StageIndex << ";column_ids=[" << JoinSeq(',', columns) << "];";
    }

public:
    class TFetchingStepAllocation: public NGroupedMemoryManager::IAllocation {
    private:
        using TBase = NGroupedMemoryManager::IAllocation;
        std::unique_ptr<TDataSourceLease> SourceLease;
        TFetchingScriptCursor Step;
        NColumnShard::TCounterGuard TasksGuard;
        const NArrow::NSSA::IMemoryCalculationPolicy::EStage StageIndex;
        const bool NeedNextStep;
        virtual bool DoOnAllocated(std::shared_ptr<NGroupedMemoryManager::TAllocationGuard>&& guard,
            const std::shared_ptr<NGroupedMemoryManager::IAllocation>& allocation) override;
        virtual void DoOnAllocationImpossible(const TString& errorMessage) override;

    public:
        class TStartJob: public IAsyncJob {
        private:
            const ui64 Memory;
            const TFetchingScriptCursor Step;
            const NArrow::NSSA::IMemoryCalculationPolicy::EStage StageIndex;
            const bool NeedNextStep;

        public:
            TStartJob(const ui64 memory, const TFetchingScriptCursor& step, const NArrow::NSSA::IMemoryCalculationPolicy::EStage stageIndex,
                const bool needNextStep)
                : Memory(memory)
                , Step(step)
                , StageIndex(stageIndex)
                , NeedNextStep(needNextStep)
            {
            }

            ui64 GetMemory() const {
                return Memory;
            }

            virtual void Start(std::unique_ptr<TDataSourceLease> sourceLease) override;
        };

        TFetchingStepAllocation(std::unique_ptr<TDataSourceLease> sourceLease, const ui64 mem, const TFetchingScriptCursor& step,
            const NArrow::NSSA::IMemoryCalculationPolicy::EStage stageIndex, const bool needNextStep);
    };

    void AddAllocation(const TColumnsSetIds& ids, const EMemType memType) {
        if (!ids.GetColumnsCount()) {
            return;
        }
        for (auto&& i : ids.GetColumnIds()) {
            YDB_LOG_VERIFY(Control[i].emplace(memType).second);
        }
        Packs.emplace_back(ids, memType);
    }

    NArrow::NSSA::IMemoryCalculationPolicy::EStage GetStage() const {
        return StageIndex;
    }

    TAllocateMemoryStep(const TColumnsSetIds& columns, const EMemType memType, const NArrow::NSSA::IMemoryCalculationPolicy::EStage stageIndex,
        NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("ALLOCATE_MEMORY::" + ::ToString(stageIndex), kind)
        , StageIndex(stageIndex)
    {
        AddAllocation(columns, memType);
    }

    TAllocateMemoryStep(const ui64 memSize, const NArrow::NSSA::IMemoryCalculationPolicy::EStage stageIndex)
        : TBase("ALLOCATE_MEMORY::" + ::ToString(stageIndex))
        , StageIndex(stageIndex)
        , PredefinedSize(memSize)
    {
    }
};

class TAssemblerStep: public IFetchingStep {
    void BuildStatisticsDetails(NColumnShard::TStep& step, const NCommon::TSpecialReadContext* context) const override {
        FillStatisticsColumns(*step.MutableAssemble()->MutableColumns(), Columns->GetColumnIds(), context);
    }

private:
    using TBase = IFetchingStep;
    YDB_READONLY_DEF(std::shared_ptr<TColumnsSet>, Columns);

    virtual TString DoDebugString() const override {
        return TStringBuilder() << "columns=" << Columns->DebugString() << ";";
    }

    void ReportTracing(
        IDataSource& source, const TFetchingScriptCursor& step, const TDuration executionDurationMs, const ui64 bytesAssembled) const;

public:
    virtual ui64 GetProcessingDataSize(const IDataSource& source) const override;
    virtual TConclusion<TExecutionResult> DoExecuteInplace(IDataSource& source, const TFetchingScriptCursor& step) const override;

    TAssemblerStep(const std::shared_ptr<TColumnsSet>& columns, const TString& specName = Default<TString>(),
        NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("ASSEMBLER" + (specName ? "::" + specName : ""), kind)
        , Columns(columns)
    {
        YDB_LOG_VERIFY(Columns);
        YDB_LOG_VERIFY(Columns->GetColumnsCount());
    }
};

class TBuildStageResultStep: public IFetchingStep {
private:
    using TBase = IFetchingStep;

public:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(IDataSource& source, const TFetchingScriptCursor& /*step*/) const override;

    TBuildStageResultStep(NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("BUILD_STAGE_RESULT", kind)
    {
    }
};

class TOptionalAssemblerStep: public IFetchingStep {
private:
    using TBase = IFetchingStep;
    YDB_READONLY_DEF(std::shared_ptr<TColumnsSet>, Columns);

    virtual TString DoDebugString() const override {
        return TStringBuilder() << "columns=" << Columns->DebugString() << ";";
    }

public:
    virtual ui64 GetProcessingDataSize(const IDataSource& source) const override;

    virtual TConclusion<TExecutionResult> DoExecuteInplace(IDataSource& source, const TFetchingScriptCursor& step) const override;

    TOptionalAssemblerStep(const std::shared_ptr<TColumnsSet>& columns, const TString& specName = Default<TString>(),
        NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("OPTIONAL_ASSEMBLER" + (specName ? "::" + specName : ""), kind)
        , Columns(columns)
    {
        YDB_LOG_VERIFY(Columns);
        YDB_LOG_VERIFY(Columns->GetColumnsCount());
    }
};

class TColumnBlobsFetchingStep: public IFetchingStep {
    void BuildStatisticsDetails(NColumnShard::TStep& step, const NCommon::TSpecialReadContext* context) const override {
        FillStatisticsColumns(*step.MutableFetchColumns()->MutableColumns(), Columns.GetColumnIds(), context);
    }

private:
    using TBase = IFetchingStep;
    YDB_READONLY_DEF(TColumnsSetIds, Columns);
    void ReportTracing(IDataSource& source, const TFetchingScriptCursor& step, const TDuration executionDurationMs, const ui64 blobBytes,
        const ui64 rawBytes) const;

protected:
    virtual TConclusion<TExecutionResult> DoExecuteInplace(IDataSource& source, const TFetchingScriptCursor& step) const override;

    virtual TString DoDebugString() const override {
        return TStringBuilder() << "columns=" << Columns.DebugString() << ";";
    }

public:
    virtual ui64 GetProcessingDataSize(const IDataSource& source) const override;

    TColumnBlobsFetchingStep(const TColumnsSetIds& columns, NColumnShard::EMetastepKind kind = NColumnShard::UNSPECIFIED)
        : TBase("FETCHING_COLUMNS", kind)
        , Columns(columns)
    {
        YDB_LOG_VERIFY(Columns.GetColumnsCount());
    }
};

TExecutionResult StartProgramStepReserveMemory(
    const IDataSource& source, const ui64 sizeToReserve, const NArrow::NSSA::IMemoryCalculationPolicy::EStage stage);

}   // namespace NKikimr::NOlap::NReader::NCommon
