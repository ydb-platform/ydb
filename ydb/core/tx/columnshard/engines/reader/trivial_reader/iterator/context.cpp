#include "context.h"
#include "source.h"

#include <ydb/core/tx/columnshard/engines/reader/common_reader/common/accessors_ordering.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/constructor/read_metadata.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/iterator/fetch_steps.h>
#include <ydb/core/tx/columnshard/engines/reader/trivial_reader/duplicates/manager.h>
#include <ydb/core/tx/columnshard/engines/reader/trivial_reader/iterator/collections/constructors.h>
#include <ydb/core/tx/limiter/grouped_memory/usage/service.h>

namespace NKikimr::NOlap::NReader::NTrivial {

std::shared_ptr<TFetchingScript> TSpecialReadContext::DoGetColumnsFetchingPlan(
    const NCommon::IDataSource& sourceExt, const bool isFinalSyncPoint) {
    const bool partialUsageByPK = [&]() {
        if (const auto* source = sourceExt.GetOptionalAs<TPortionDataSource>()) {
            switch (source->GetUsageClass()) {
                case TPKRangeFilter::EUsageClass::PartialUsage:
                    return true;
                case TPKRangeFilter::EUsageClass::NoUsage:
                    return true;
                case TPKRangeFilter::EUsageClass::FullUsage:
                    return false;
            }
        }
        return false;
    }();

    const auto* source = sourceExt.GetAs<IDataSource>();

    const bool needConflictDetector = source->IsConflicting();

    const bool useIndexes = false;
    const bool hasDeletions = source->GetHasDeletions();
    bool needShardingFilter = false;
    if (!!GetReadMetadata()->GetRequestShardingInfo()) {
        auto ver = source->GetShardingVersionOptional();
        if (!ver || *ver < GetReadMetadata()->GetRequestShardingInfo()->GetSnapshotVersion()) {
            needShardingFilter = true;
        }
    }

    const bool preventDuplicates = NeedDuplicateFiltering() && !source->IsConflicting();
    {
        auto& result = CacheFetchingScripts[needConflictDetector ? 1 : 0][partialUsageByPK ? 1 : 0][useIndexes ? 1 : 0]
                                           [needShardingFilter ? 1 : 0][hasDeletions ? 1 : 0][preventDuplicates ? 1 : 0];
        if (result.NeedInitialization()) {
            TGuard<TMutex> g(Mutex);
            if (auto gInit = result.StartInitialization()) {
                gInit->InitializationFinished(BuildColumnsFetchingPlan(
                    needConflictDetector, partialUsageByPK, useIndexes, needShardingFilter, hasDeletions, preventDuplicates, isFinalSyncPoint));
            }
            YDB_LOG_VERIFY(!result.NeedInitialization());
        }
        return result.GetScriptVerified();
    }
}

std::shared_ptr<TFetchingScript> TSpecialReadContext::BuildColumnsFetchingPlan(const bool needConflictDetector,
    const bool partialUsageByPredicateExt, const bool /*useIndexes*/, const bool needFilterSharding, const bool needFilterDeletion,
    const bool preventDuplicates, const bool isFinalSyncPoint) const {
    using EStage = NArrow::NSSA::IMemoryCalculationPolicy::EStage;

    const bool partialUsageByPredicate = partialUsageByPredicateExt && GetPredicateColumns()->GetColumnsCount();
    // conflicting portions produce no rows, so no aggregation for them
    const bool aggregateSources = !needConflictDetector && !!GetSourcesAggregationScript();

    NCommon::TFetchingScriptBuilder acc(*this);
    acc.AddStep(std::make_shared<TInitializeSourceStep>(NColumnShard::PREPARE_SOURCE));
    acc.AddStep(std::make_shared<TDetectInMemFlag>(*GetFFColumns(), NColumnShard::PREPARE_SOURCE));
    if (needFilterSharding && !GetShardingColumns()->IsEmpty()) {
        const TColumnsSetIds columnsFetch = *GetShardingColumns();
        acc.AddFetchingStep(columnsFetch, EStage::Filter, NColumnShard::SHARDING_FILTER);
        acc.AddAssembleStep(columnsFetch, "SPEC_SHARDING", EStage::Filter, false, NColumnShard::SHARDING_FILTER);
        acc.AddStep(std::make_shared<TShardingFilter>(NColumnShard::SHARDING_FILTER));
    }
    {
        acc.SetBranchName("exclusive");
        if (needFilterDeletion) {
            acc.AddFetchingStep(*GetDeletionColumns(), EStage::Filter, NColumnShard::FETCH_FILTER_INPUTS);
        }
        if (partialUsageByPredicate) {
            acc.AddFetchingStep(*GetPredicateColumns(), EStage::Filter, NColumnShard::FETCH_FILTER_INPUTS);
        }
        if (needFilterDeletion) {
            acc.AddAssembleStep(*GetDeletionColumns(), "SPEC_DELETION", EStage::Filter, false, NColumnShard::DELETION_FILTER);
            acc.AddStep(std::make_shared<TDeletionFilter>(NColumnShard::DELETION_FILTER));
        }
        if (partialUsageByPredicate) {
            acc.AddAssembleStep(*GetPredicateColumns(), "PREDICATE", EStage::Filter, false, NColumnShard::PK_FILTER);
            acc.AddStep(std::make_shared<TPredicateFilter>(NColumnShard::PK_FILTER));
        }
        if (needConflictDetector) {
            // A conflicting portion is invisible at the request snapshot: registering the conflict is the only
            // product of scanning it. So no need to do anything after TConflictDetector.
            acc.AddStep(std::make_shared<TConflictDetector>(NColumnShard::CONFLICT_CHECK));
        } else {
            if (preventDuplicates && !GetReadMetadata()->GetProgram().HasDeduplication()) {
                acc.AddStep(std::make_shared<TDuplicateFilter>(NColumnShard::DUPLICATE_FILTER));
            }
            if (const auto& chainProgram = GetReadMetadata()->GetProgram().GetGraphOptional()) {
                acc.AddStep(std::make_shared<NCommon::TProgramStep>(chainProgram, NColumnShard::PROGRAM));
            } else {
                acc.AddFetchingStep(*GetFFColumns(), EStage::Fetching, NColumnShard::FETCH_PROJECTION_COLUMNS);
                acc.AddAssembleStep(*GetFFColumns(), "LAST", EStage::Fetching, false, NColumnShard::FETCH_PROJECTION_COLUMNS);
                if (const auto& resultColumns = GetReadMetadata()->GetProgram().GetOverrideProcessingColumnsVector()) {
                    acc.AddStep(std::make_shared<TProjectionStep>(*resultColumns));
                }
            }
        }
    }
    if (aggregateSources) {
        acc.AddStep(std::make_shared<TUpdateAggregatedMemoryStep>());
    } else {
        acc.AddStep(std::make_shared<NCommon::TBuildStageResultStep>(NColumnShard::BUILD_RESULT));
        acc.AddStep(std::make_shared<TPrepareResultStep>(isFinalSyncPoint, NColumnShard::BUILD_RESULT));
    }
    return std::move(acc).Build();
}

void TSpecialReadContext::RegisterActors(NCommon::ISourcesConstructor& sources) {
    TGuard<TSpinLock> g(DuplicatesManagerLock);
    YDB_LOG_VERIFY(!DuplicatesManager);
    if (NeedDuplicateFiltering()) {
        auto* casted_sources = dynamic_cast<TPortionsSources*>(&sources);
        YDB_LOG_VERIFY(casted_sources);
        auto portionsToDuplicateFilter = casted_sources->ExtractDuplicateFilterPortions();
        DuplicateFilterPortionCount = portionsToDuplicateFilter.size();
        DuplicatesManager = NActors::TActivationContext::Register(new NDuplicateFiltering::TDuplicateManager(*this, portionsToDuplicateFilter));
    }
}

void TSpecialReadContext::UnregisterActors() {
    DuplicatesAbortionFlag->Inc();
    if (NActors::TActorSystem::IsStopped()) {
        return;
    }

    NActors::TActorId duplicatesManager;
    {
        TGuard<TSpinLock> g(DuplicatesManagerLock);
        duplicatesManager = DuplicatesManager;
        DuplicatesManager = NActors::TActorId();
    }

    if (duplicatesManager) {
        NActors::TActivationContext::AsActorContext().Send(duplicatesManager, new NActors::TEvents::TEvPoison);
    }
}

TString TSpecialReadContext::ProfileDebugString() const {
    TStringBuilder sb;
    const auto GetBit = [](const ui32 val, const ui32 pos) -> ui32 {
        return (val & (1 << pos)) ? 1 : 0;
    };

    for (ui32 i = 0; i < (1 << 6); ++i) {
        auto& script = CacheFetchingScripts[GetBit(i, 0)][GetBit(i, 1)][GetBit(i, 2)][GetBit(i, 3)][GetBit(i, 4)][GetBit(i, 5)];
        if (script.HasScript()) {
            sb << script.ProfileDebugString() << ";";
        }
    }
    return sb;
}

}   // namespace NKikimr::NOlap::NReader::NTrivial
