#include "yql_kikimr_settings.h"

#include <ydb/core/base/kmeans_clusters.h>
#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/table_service_config.pb.h>
#include <ydb/library/yql/providers/dq/common/yql_dq_settings.h>

#include <util/generic/size_literals.h>
#include <util/generic/yexception.h>
#include <util/string/split.h>

#include <cmath>

namespace NYql {

using namespace NCommon;

namespace {

template <typename TType>
EOptionalFlag GetOptionalFlagValue(const TMaybe<TType>& flag) {
    if (!flag) {
        return EOptionalFlag::Auto;
    }

    if (flag.GetRef()) {
        return EOptionalFlag::Enabled;
    }

    return EOptionalFlag::Disabled;
}

ui64 ParseEnableSpillingNodes(const TString &v) {
    ui64 res = 0;
    TVector<TString> vec;
    StringSplitter(v).SplitBySet(",;| ").AddTo(&vec);
    for (auto& s: vec) {
        if (s.empty()) {
            throw yexception() << "Empty value item";
        }
        auto value = FromString<NDq::EEnabledSpillingNodes>(s);
        res |= ui64(value);
    }
    return res;
}

static inline bool GetFlagValue(const TMaybe<bool>& flag) {
    return flag ? flag.GetRef() : false;
}

} // anonymous namespace

TKikimrConfiguration::TKikimrConfiguration() {
    /* KQP */
    REGISTER_SETTING(*this, _KqpSessionIdleTimeoutSec);
    REGISTER_SETTING(*this, _KqpMaxActiveTxPerSession);
    REGISTER_SETTING(*this, _KqpTxIdleTimeoutSec);
    REGISTER_SETTING(*this, _KqpExprNodesAllocationLimit);
    REGISTER_SETTING(*this, _KqpExprStringsAllocationLimit);
    REGISTER_SETTING(*this, _KqpTablePathPrefix);
    REGISTER_SETTING(*this, _KqpSlowLogWarningThresholdMs);
    REGISTER_SETTING(*this, _KqpSlowLogNoticeThresholdMs);
    REGISTER_SETTING(*this, _KqpSlowLogTraceThresholdMs);
    REGISTER_SETTING(*this, _KqpYqlSyntaxVersion).Deprecated("ignored: YQL v1 is always used");
    REGISTER_SETTING(*this, _KqpYqlAntlr4Parser).Deprecated("ignored: ANTLR4 parser is always used");
    REGISTER_SETTING(*this, _KqpAllowUnsafeCommit);
    REGISTER_SETTING(*this, _KqpMaxComputeActors);
    REGISTER_SETTING(*this, _KqpEnableSpilling);
    REGISTER_SETTING(*this, _KqpEnableHnswScoreTransport);
    REGISTER_SETTING(*this, _KqpShuffleEliminationBothSides);
    REGISTER_SETTING(*this, _KqpDisableLlvmForUdfStages);
    REGISTER_SETTING(*this, _KqpYqlCombinerMemoryLimit).Lower(0ULL).Upper(1_GB);
    REGISTER_SETTING(*this, _KqpYqlConstraintsTransformerEnabled);

    REGISTER_SETTING(*this, KqpPushOlapProcess);
    REGISTER_SETTING(*this, KqpForceImmediateEffectsExecution);
    REGISTER_SETTING(*this, KqpDisablePessimisticLocks);

    /* Compile time */
    REGISTER_SETTING(*this, _CommitPerShardKeysSizeLimitBytes);
    REGISTER_SETTING(*this, _DefaultCluster);
    REGISTER_SETTING(*this, _ResultRowsLimit);
    REGISTER_SETTING(*this, EnableSystemColumns);
    REGISTER_SETTING(*this, EnableUnsafeTruncateTable);
    REGISTER_SETTING(*this, UseLlvm);
    REGISTER_SETTING(*this, EnableLlvm);
    REGISTER_SETTING(*this, HashJoinMode).Parser([](const TString& v) { return FromString<NDq::EHashJoinMode>(v); });

    REGISTER_SETTING(*this, OptDisableTopSort);
    REGISTER_SETTING(*this, OptDisableAutoIndexSelection);
    REGISTER_SETTING(*this, EnableAutoIndexSelectionForIndexLookupJoin);
    REGISTER_SETTING(*this, OptDisableSqlInToJoin);
    REGISTER_SETTING(*this, OptEnableInplaceUpdate);
    REGISTER_SETTING(*this, OptEnablePredicateExtract);
    REGISTER_SETTING(*this, OptEnableOlapPushdown);
    REGISTER_SETTING(*this, OptEnableOlapSortedRead);
    REGISTER_SETTING(*this, OptEnableOlapPushdownAggregate);
    REGISTER_SETTING(*this, OptForceOlapPushdownDistinct);
    REGISTER_SETTING(*this, OptForceOlapPushdownDistinctLimit);
    REGISTER_SETTING(*this, OptEnableOlapPushdownProjections);
    REGISTER_SETTING(*this, OptEnableOlapPushdownRegexp);
    REGISTER_SETTING(*this, OptEnableOlapFastAsciiIgnoreCase);
    REGISTER_SETTING(*this, OptEnableOlapProvideComputeSharding);
    REGISTER_SETTING(*this, OptOverrideStatistics);
    REGISTER_SETTING(*this, OptimizerHints).Parser([](const TString& v) { return NKikimr::NKqp::TOptimizerHints::Parse(v); });
    REGISTER_SETTING(*this, TableBindings).Parser([](const TString& v) {
        TString error;
        auto bindings = NKikimr::NKqp::TTableBindings::Parse(v, error);
        if (!bindings) {
            throw yexception() << error;
        }
        return bindings;
    });
    REGISTER_SETTING(*this, OptShuffleElimination);
    REGISTER_SETTING(*this, OptOrderedIndexLookupStream);
    REGISTER_SETTING(*this, OptShuffleEliminationWithMap);
    REGISTER_SETTING(*this, OptShuffleEliminationForAggregation);
    REGISTER_SETTING(*this, WindowFunctionsV2);
    REGISTER_SETTING(*this, EnableNarrowWindowAggregateInput);
    REGISTER_SETTING(*this, OptDisallowFuseJoins);
    REGISTER_SETTING(*this, OptCreateStageForAggregation);
    REGISTER_SETTING(*this, OptValidateStreamingConstraints);
    REGISTER_SETTING(*this, OptValidateStreamingCheckpoints);
    REGISTER_SETTING(*this, OptFallbackToLegacyOptimizer);
    REGISTER_SETTING(*this, OptRboSnapshotRoundTrip);
    REGISTER_SETTING(*this, OverridePlanner);
    REGISTER_SETTING(*this, UseGraceJoinCoreForMap);
    REGISTER_SETTING(*this, UseBlockHashJoin);
    REGISTER_SETTING(*this, UseBlockHashJoinForCross);
    REGISTER_SETTING(*this, EnableNewRBOPhysicalStagePeephole);
    REGISTER_SETTING(*this, BlockHashJoinSwapLeftJoinSides);
    REGISTER_SETTING(*this, EnableBlockHashJoinEqualNulls);
    REGISTER_SETTING(*this, EnableBlockHashJoinMark);
    REGISTER_SETTING(*this, UseScalarHashJoin);
    REGISTER_SETTING(*this, UseScalarHashJoinForMap);
    REGISTER_SETTING(*this, EnableHashJoinAny);
    REGISTER_SETTING(*this, EnableLookupJoinPointPrefixes);
    REGISTER_SETTING(*this, EnableOrderPreservingLookupJoin);
    REGISTER_SETTING(*this, OptEnableParallelUnionAllConnectionsForExtend);
    REGISTER_SETTING(*this, EnablePartialQueryExecution)
        .Parser([](const TString& value) {
            using TExecution = NKqpProto::TPartialQueryExecution;
            // Preserve boolean and bare pragmas from the original setting.
            bool enabled = true;
            if (value.empty() || TryFromString<bool>(value, enabled)) {
                return enabled ? TExecution::PIPELINED : TExecution::DEFAULT;
            }
            TExecution::EMode mode;
            if (!TExecution::EMode_Parse(to_upper(value), &mode)) {
                throw yexception() << "Expected default, pipelined or lookahead for EnablePartialQueryExecution";
            }
            return mode;
        })
        .Serializer([](NKqpProto::TPartialQueryExecution::EMode mode) {
            return TString(NKqpProto::TPartialQueryExecution::EMode_Name(mode));
        });
    REGISTER_SETTING(*this, StageParallelism)
        .Parser([](const TString& value) {
            using TParallelism = NKqpProto::TStageParallelism;
            const auto name = to_upper(value);
            if (name == "MAXED-1") {
                return TParallelism::MAXED_MINUS_ONE;
            }
            if (name == "MAXED-2") {
                return TParallelism::MAXED_MINUS_TWO;
            }
            TParallelism::EMode mode;
            if (!TParallelism::EMode_Parse(name, &mode)) {
                throw yexception() << "Expected default, maxed, maxed-1 or maxed-2 for StageParallelism";
            }
            return mode;
        })
        .Serializer([](NKqpProto::TStageParallelism::EMode mode) {
            return TString(NKqpProto::TStageParallelism::EMode_Name(mode));
        });
    REGISTER_SETTING(*this, DqChannelVersion);

    REGISTER_SETTING(*this, DisableBlockExecution);
    REGISTER_SETTING(*this, UseDqHashCombine);
    REGISTER_SETTING(*this, UseDqHashAggregate);
    REGISTER_SETTING(*this, DqHashOperatorsUseBlocks);
    REGISTER_SETTING(*this, DqHashAggregationDescriptorVersion);
    REGISTER_SETTING(*this, DqHashCombineExportTypeInfo);

    REGISTER_SETTING(*this, OptUseFinalizeByKey);
    REGISTER_SETTING(*this, CostBasedOptimizationLevel);
    REGISTER_SETTING(*this, EnableSpillingNodes)
        .Parser([](const TString& v) { return ParseEnableSpillingNodes(v); });
    REGISTER_SETTING(*this, CostBasedOptimization)
        .Parser(
            [&](TString val) {
                for (char& c: val) { c = ToLower(c); }

                if (val == "on") {
                    CostBasedOptimizationLevel = Max<ui32>();
                } else if (val == "off") {
                    CostBasedOptimizationLevel = 0;
                } else if (val == "auto") {
                    CostBasedOptimizationLevel = GetDefaultCostBasedOptimizationLevel();
                } else {
                    Y_ENSURE(false, "undefined cbo setting, available: [on, off, auto]");
                }

                return val;
            }
    );
    REGISTER_SETTING(*this, UseBlockReader);

    REGISTER_SETTING(*this, CBOTimeout);
    REGISTER_SETTING(*this, CBOHardTimeout);
    REGISTER_SETTING(*this, ShuffleEliminationJoinNumCutoff);

    REGISTER_SETTING(*this, MaxTasksPerStage);
    REGISTER_SETTING(*this, DataSizePerPartition);
    REGISTER_SETTING(*this, MaxSequentialReadsInFlight);

    REGISTER_SETTING(*this, KMeansTreeSearchTopSize);
    REGISTER_SETTING(*this, HNSWEfSearch).Lower(1U).Upper(NKikimr::NKMeans::MaxHnswEfSearch);
    REGISTER_SETTING(*this, HNSWAdaptiveProbeRatio).Validator([](const TKikimrSettings&, const TString&, double value) {
        if (!std::isfinite(value) || (value != 0 && (value < 1 || value > 1000000))) {
            throw yexception() << "HNSWAdaptiveProbeRatio must be 0 or in 1..1000000";
        }
    });
    REGISTER_SETTING(*this, HNSWAdaptiveOneProbeEfSearch).Upper(NKikimr::NKMeans::MaxHnswEfSearch);
    REGISTER_SETTING(*this, HNSWFuseTopSort);
    REGISTER_SETTING(*this, HybridSearchFactor);
    REGISTER_SETTING(*this, HybridSearchK);
    REGISTER_SETTING(*this, DisableCheckpoints);
    REGISTER_SETTING(*this, UseInMemoryStreamingAggregation);
    REGISTER_SETTING(*this, StreamingAggregationStateTablePath);

    REGISTER_SETTING(*this, DefaultTxMode).Parser(
        [](const TString& mode) {
            if (mode == "SerializableRW") {
                return NKqpProto::ISOLATION_LEVEL_SERIALIZABLE;
            } else if (mode == "SnapshotRW") {
                return NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RW;
            } else if (mode == "SnapshotRO") {
                return NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RO;
            } else if (mode == "StaleRO") {
                return NKqpProto::ISOLATION_LEVEL_READ_STALE;
            } else if (mode == "ReadCommittedRW") {
                return NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW;
            } else if (mode == "StrictSerializableRW") {
                return NKqpProto::ISOLATION_LEVEL_STRICT_SERIALIZABLE;
            } else {
                throw yexception() << "Unknown DefaultTxMode, available: [SerializableRW, SnapshotRW, SnapshotRO, StaleRO, ReadCommittedRW, StrictSerializableRW]";
            }
        });
    REGISTER_SETTING(*this, UseKqpTasksGraphV2);
    REGISTER_SETTING(*this, EnableCsWriteAffinity);

    /* CBO internal constants for tuning */
    REGISTER_SETTING(*this, OptCBOConstsMaxDepth);

    REGISTER_SETTING(*this, OptCBOConstsCrossJoinMult);
    REGISTER_SETTING(*this, OptCBOConstsCrossJoinPow);

    REGISTER_SETTING(*this, OptCBOConstsSelMult);
    REGISTER_SETTING(*this, OptCBOConstsSelPow);

    REGISTER_SETTING(*this, OptCBOConstsShuffleLeftSideMult);
    REGISTER_SETTING(*this, OptCBOConstsShuffleLeftSidePow);
    REGISTER_SETTING(*this, OptCBOConstsShuffleRightSideMult);
    REGISTER_SETTING(*this, OptCBOConstsShuffleRightSidePow);

    REGISTER_SETTING(*this, OptCBOConstsRightSideCostMult);
    REGISTER_SETTING(*this, OptCBOConstsByteSizeMult);

    REGISTER_SETTING(*this, OptCBOConstsLeftSideByteSizeFactor);
    REGISTER_SETTING(*this, OptCBOConstsRightSideByteSizeFactor);
    REGISTER_SETTING(*this, OptCBOConstsOutputSideByteSizeFactor);

    REGISTER_SETTING(*this, OptCBOConstsMapJoinLeftSideMult);
    REGISTER_SETTING(*this, OptCBOConstsMapJoinLeftSidePow);
    REGISTER_SETTING(*this, OptCBOConstsMapJoinRightSideMult);
    REGISTER_SETTING(*this, OptCBOConstsMapJoinRightSidePow);
    REGISTER_SETTING(*this, OptCBOConstsMapJoinOutputMult);
    REGISTER_SETTING(*this, OptCBOConstsMapJoinOutputPow);
    REGISTER_SETTING(*this, OptCBOConstsMapJoinMaxRightBytes);

    REGISTER_SETTING(*this, OptCBOConstsGraceJoinLeftSideMult);
    REGISTER_SETTING(*this, OptCBOConstsGraceJoinLeftSidePow);
    REGISTER_SETTING(*this, OptCBOConstsGraceJoinRightSideMult);
    REGISTER_SETTING(*this, OptCBOConstsGraceJoinRightSidePow);
    REGISTER_SETTING(*this, OptCBOConstsGraceJoinOutputMult);
    REGISTER_SETTING(*this, OptCBOConstsGraceJoinOutputPow);

    /* Runtime */
    REGISTER_SETTING(*this, ScanQuery);
}

bool TKikimrSettings::HasAllowKqpUnsafeCommit() const {
    return GetFlagValue(_KqpAllowUnsafeCommit.Get());
}

bool TKikimrSettings::HasDefaultCluster() const {
    return _DefaultCluster.Get() && !_DefaultCluster.Get().GetRef().empty();
}

bool TKikimrSettings::SystemColumnsEnabled() const {
    return GetFlagValue(EnableSystemColumns.Get());
}

bool TKikimrSettings::SpillingEnabled() const {
    return GetFlagValue(_KqpEnableSpilling.Get());
}

bool TKikimrSettings::OrderPreservingLookupJoinEnabled() const {
    return GetFlagValue(EnableOrderPreservingLookupJoin.Get());
}

bool TKikimrSettings::DisableLlvmForUdfStages() const {
    return GetFlagValue(_KqpDisableLlvmForUdfStages.Get());
}

bool TKikimrSettings::HasOptDisableTopSort() const {
    return GetFlagValue(OptDisableTopSort.Get());
}

bool TKikimrSettings::HasOptDisableSqlInToJoin() const {
    return GetFlagValue(OptDisableSqlInToJoin.Get());
}

bool TKikimrSettings::HasOptEnableInplaceUpdate() const {
    return GetFlagValue(OptEnableInplaceUpdate.Get());
}

bool TKikimrSettings::HasOptEnableOlapPushdown() const {
    return GetOptionalFlagValue(OptEnableOlapPushdown.Get()) != EOptionalFlag::Disabled;
}

bool TKikimrSettings::HasOptEnableOlapProvideComputeSharding() const {
    return GetOptionalFlagValue(OptEnableOlapProvideComputeSharding.Get()) == EOptionalFlag::Enabled;
}

bool TKikimrSettings::HasOptUseFinalizeByKey() const {
    return GetFlagValue(OptUseFinalizeByKey.Get().GetOrElse(true)) != EOptionalFlag::Disabled;
}

bool TKikimrSettings::HasMaxSequentialReadsInFlight() const {
    return !MaxSequentialReadsInFlight.Get().Empty();
}

EOptionalFlag TKikimrSettings::GetOptPredicateExtract() const {
    return GetOptionalFlagValue(OptEnablePredicateExtract.Get());
}

EOptionalFlag TKikimrSettings::GetUseLlvm() const {
    auto optionalFlag = GetOptionalFlagValue(UseLlvm.Get());
    if (optionalFlag == EOptionalFlag::Auto) {
        optionalFlag = GetOptionalFlagValue(EnableLlvm.Get());
    }
    return optionalFlag;
}

NDq::EHashJoinMode TKikimrSettings::GetHashJoinMode() const {
    auto maybeHashJoinMode = HashJoinMode.Get();
    return maybeHashJoinMode ? *maybeHashJoinMode : NDq::EHashJoinMode::Off;
}

void TKikimrConfiguration::ApplyServiceConfig(const TTableServiceConfig& serviceConfig) {
    if (serviceConfig.GetQueryLimits().HasResultRowsLimit()) {
        _ResultRowsLimit = serviceConfig.GetQueryLimits().GetResultRowsLimit();
    }

    CopyFrom(serviceConfig);

    if (const auto limit = serviceConfig.GetResourceManager().GetMkqlHeavyProgramMemoryLimit()) {
        _KqpYqlCombinerMemoryLimit = std::max(1_GB, limit - (limit >> 2U));
    }
}

TKikimrSettings::TConstPtr TKikimrConfiguration::Snapshot() const {
    return std::make_shared<const TKikimrSettings>(*this);
}

ui64 TKikimrConfiguration::GetEnabledSpillingNodes() const {
    ui64 mask = EnableSpillingNodes.Get().GetOrElse(ParseEnableSpillingNodes(TTableServiceConfig::GetEnableSpillingNodes()));
    if (!GetWindowFunctionsV2()) {
        mask &= ~ui64(NYql::NDq::EEnabledSpillingNodes::WideSort);
    }
    return mask;
}

bool TKikimrConfiguration::GetEnableOlapPushdownProjections() const {
    return ((GetOptionalFlagValue(OptEnableOlapPushdownProjections.Get()) == EOptionalFlag::Enabled) ||
        TTableServiceConfig::GetEnableOlapPushdownProjections());
}

bool TKikimrConfiguration::GetEnableParallelUnionAllConnectionsForExtend() const {
    return ((GetOptionalFlagValue(OptEnableParallelUnionAllConnectionsForExtend.Get()) == EOptionalFlag::Enabled) ||
        TTableServiceConfig::GetEnableParallelUnionAllConnectionsForExtend());
}

bool TKikimrConfiguration::GetEnableOlapPushdownAggregate() const {
    return ((GetOptionalFlagValue(OptEnableOlapPushdownAggregate.Get()) == EOptionalFlag::Enabled) ||
        TTableServiceConfig::GetEnableOlapPushdownAggregate());
}

bool TKikimrConfiguration::GetEnableOlapPushdownRegexp() const {
    return ((GetOptionalFlagValue(OptEnableOlapPushdownRegexp.Get()) == EOptionalFlag::Enabled) ||
        TTableServiceConfig::GetEnableOlapPushdownRegexp());
}

bool TKikimrConfiguration::GetEnableOlapFastAsciiIgnoreCase() const {
    return GetOptionalFlagValue(OptEnableOlapFastAsciiIgnoreCase.Get()) == EOptionalFlag::Enabled;
}

bool TKikimrConfiguration::GetUseDqHashCombine() const {
    return UseDqHashCombine.Get().GetOrElse(TTableServiceConfig::GetEnableDqHashCombineByDefault());
}

bool TKikimrConfiguration::IsAutoIndexSelectionDisabled() const {
    return OptDisableAutoIndexSelection.Get().GetOrElse(false);
}

bool TKikimrConfiguration::IsAutoIndexSelectionForIndexLookupJoinEnabled() const {
    return EnableAutoIndexSelectionForIndexLookupJoin.Get()
        .GetOrElse(TTableServiceConfig::GetEnableAutoIndexSelectionForIndexLookupJoin());
}

NSQLTranslation::EBindingsMode TKikimrConfiguration::GetYqlBindingsMode() const {
    switch (GetBindingsMode()) {
        case NKikimrConfig::TTableServiceConfig::BM_ENABLED:
            return NSQLTranslation::EBindingsMode::ENABLED;
        case NKikimrConfig::TTableServiceConfig::BM_DISABLED:
            return NSQLTranslation::EBindingsMode::DISABLED;
        case NKikimrConfig::TTableServiceConfig::BM_DROP_WITH_WARNING:
            return NSQLTranslation::EBindingsMode::DROP_WITH_WARNING;
        case NKikimrConfig::TTableServiceConfig::BM_DROP:
            return NSQLTranslation::EBindingsMode::DROP;
    }

    return NSQLTranslation::EBindingsMode::ENABLED;
}

bool TKikimrConfiguration::GetEnableShuffleElimination() const {
    return OptShuffleElimination.Get().GetOrElse(GetDefaultEnableShuffleElimination());
}

NDq::EHashShuffleFuncType TKikimrConfiguration::GetDqDefaultHashShuffleFuncType() const {
    switch(GetDefaultHashShuffleFuncType()) {
        case NKikimrConfig::TTableServiceConfig_EHashKind_HASH_V1:
            return NYql::NDq::EHashShuffleFuncType::HashV1;
        case NKikimrConfig::TTableServiceConfig_EHashKind_HASH_V2:
            return NYql::NDq::EHashShuffleFuncType::HashV2;
    }

    return NYql::NDq::EHashShuffleFuncType::HashV1;
}

NYql::EBackportCompatibleFeaturesMode TKikimrConfiguration::GetYqlBackportMode() const {
    switch(GetBackportMode()) {
        case NKikimrConfig::TTableServiceConfig_EBackportMode_Released:
            return NYql::EBackportCompatibleFeaturesMode::Released;
        case NKikimrConfig::TTableServiceConfig_EBackportMode_All:
            return NYql::EBackportCompatibleFeaturesMode::All;
    }
}

bool TKikimrConfiguration::GetUseDqHashAggregate() const {
    return UseDqHashAggregate.Get().GetOrElse(TTableServiceConfig::GetEnableDqHashAggregateByDefault());
}

bool TKikimrConfiguration::GetDqHashCombineExportTypeInfo() const {
    return GetFlagValue(DqHashCombineExportTypeInfo.Get());
}

bool TKikimrConfiguration::GetDqHashOperatorsUseBlocks() const {
    return DqHashOperatorsUseBlocks.Get().GetOrElse(TTableServiceConfig::GetDqHashOperatorsUseBlocks());
}

ui32 TKikimrConfiguration::GetDqHashAggregationDescriptorVersion() const {
    return DqHashAggregationDescriptorVersion.Get().GetOrElse(TTableServiceConfig::GetDqHashAggregationDescriptorVersion());
}

bool TKikimrConfiguration::GetUseBlockHashJoin() const {
    return UseBlockHashJoin.Get().GetOrElse(TTableServiceConfig::GetUseBlockHashJoin());
}

bool TKikimrConfiguration::GetUseBlockHashJoinForCross() const {
    return UseBlockHashJoinForCross.Get().GetOrElse(TTableServiceConfig::GetUseBlockHashJoinForCross());
}

bool TKikimrConfiguration::GetEnableLookupJoinPointPrefixes() const {
    return EnableLookupJoinPointPrefixes.Get().GetOrElse(TTableServiceConfig::GetEnableLookupJoinPointPrefixes());
}

bool TKikimrConfiguration::GetEnableBlockHashJoinEqualNulls() const {
    return EnableBlockHashJoinEqualNulls.Get().GetOrElse(TTableServiceConfig::GetEnableBlockHashJoinEqualNulls());
}

bool TKikimrConfiguration::GetEnableBlockHashJoinMark() const {
    return EnableBlockHashJoinMark.Get().GetOrElse(TTableServiceConfig::GetEnableBlockHashJoinMark());
}

bool TKikimrConfiguration::GetUseScalarHashJoin() const {
    return UseScalarHashJoin.Get().GetOrElse(TTableServiceConfig::GetUseScalarHashJoin());
}

bool TKikimrConfiguration::GetUseScalarHashJoinForMap() const {
    return UseScalarHashJoinForMap.Get().GetOrElse(TTableServiceConfig::GetUseScalarHashJoinForMap());
}

bool TKikimrConfiguration::GetEnableHashJoinAny() const {
    return EnableHashJoinAny.Get().GetOrElse(TTableServiceConfig::GetEnableHashJoinAny());
}

bool TKikimrConfiguration::GetEnableNewRBOPhysicalStagePeephole() const {
    return EnableNewRBOPhysicalStagePeephole.Get().GetOrElse(
        TTableServiceConfig::GetEnableNewRBOPhysicalStagePeephole());
}

bool TKikimrConfiguration::GetUseKqpTasksGraphV2() const {
    return UseKqpTasksGraphV2.Get().GetOrElse(TTableServiceConfig::GetUseKqpTasksGraphV2());
}

bool TKikimrConfiguration::GetWindowFunctionsV2() const {
    return WindowFunctionsV2.Get().GetOrElse(TTableServiceConfig::GetEnableWindowFunctionsV2());
}

bool TKikimrConfiguration::GetEnableNarrowWindowAggregateInput() const {
    return EnableNarrowWindowAggregateInput.Get().GetOrElse(TTableServiceConfig::GetEnableNarrowWindowAggregateInput());
}

TStringBuf TKikimrConfiguration::GetColumnExpressionConfigError(bool writable) const {
    if (!writable) {
        return GetEnableIndexStreamWrite() ? TStringBuf{} : TStringBuf("Generated columns require EnableIndexStreamWrite");
    }

    if (!FeatureFlags.GetEnableDefaultFromExpression()) {
        return "DEFAULT expressions are disabled";
    }
    if (!GetEnableIndexStreamWrite() || !GetEnableCompileTimeDefaults()) {
        return "DEFAULT expressions require EnableIndexStreamWrite and EnableCompileTimeDefaults";
    }

    return {};
}

TStringBuf TKikimrConfiguration::GetGeneratedColumnModeError(bool stored) const {
    if (stored && !FeatureFlags.GetEnableGeneratedStored()) {
        return "STORED GENERATED columns are disabled";
    }
    if (!stored && !FeatureFlags.GetEnableGeneratedVirtual()) {
        return "VIRTUAL GENERATED columns are disabled";
    }

    return {};
}

bool TKikimrConfiguration::GetEnableCsWriteAffinity() const {
    return EnableCsWriteAffinity.Get().GetOrElse(false);
}

} // namespace NYql
