#pragma once

#include <ydb/core/kqp/common/simple/table_bindings.h>
#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>
#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/core/protos/kqp_physical.pb.h>
#include <ydb/core/protos/table_service_config.pb.h>
#include <ydb/library/yql/dq/common/dq_common.h>

#include <yql/essentials/providers/common/config/yql_dispatch.h>
#include <yql/essentials/providers/common/config/yql_setting.h>
#include <yql/essentials/sql/settings/translation_settings.h>

#include <functional>
#include <memory>

namespace NKikimrKqp {
class TQueryReplay;
class TReplayColumnStatistics;
}

namespace NYql {

enum EOptionalFlag {
    Disabled = 0,
    Enabled = 1,
    Auto = 2
};

struct TKikimrSettings {
    using TConstPtr = std::shared_ptr<const TKikimrSettings>;
    std::function<TString(TStringBuf)> NormalizePath;
private:
    static constexpr NCommon::EConfSettingType Static = NCommon::EConfSettingType::Static;
    static constexpr NCommon::EConfSettingType Dynamic = NCommon::EConfSettingType::Dynamic;
public:
    /* KQP */
    NCommon::TConfSetting<ui32, Static> _KqpSessionIdleTimeoutSec;
    NCommon::TConfSetting<ui32, Static> _KqpMaxActiveTxPerSession;
    NCommon::TConfSetting<ui32, Static> _KqpTxIdleTimeoutSec;
    NCommon::TConfSetting<ui64, Static> _KqpExprNodesAllocationLimit;
    NCommon::TConfSetting<ui64, Static> _KqpExprStringsAllocationLimit;
    NCommon::TConfSetting<TString, Static> _KqpTablePathPrefix;
    NCommon::TConfSetting<ui32, Static> _KqpSlowLogWarningThresholdMs;
    NCommon::TConfSetting<ui32, Static> _KqpSlowLogNoticeThresholdMs;
    NCommon::TConfSetting<ui32, Static> _KqpSlowLogTraceThresholdMs;
    NCommon::TConfSetting<ui32, Static> _KqpYqlSyntaxVersion;
    NCommon::TConfSetting<bool, Static> _KqpYqlAntlr4Parser;
    NCommon::TConfSetting<bool, Static> _KqpAllowUnsafeCommit;
    NCommon::TConfSetting<ui32, Static> _KqpMaxComputeActors;
    NCommon::TConfSetting<bool, Static> _KqpEnableSpilling;
    // Enable only after all KQP compute nodes support the HNSW score column layout.
    NCommon::TConfSetting<bool, Static> _KqpEnableHnswScoreTransport;
    // Internal until the executor supports multiple map inputs per stage.
    NCommon::TConfSetting<bool, Static> _KqpShuffleEliminationBothSides;
    NCommon::TConfSetting<bool, Static> _KqpDisableLlvmForUdfStages;
    NCommon::TConfSetting<ui64, Static> _KqpYqlCombinerMemoryLimit;
    NCommon::TConfSetting<bool, Static> _KqpYqlConstraintsTransformerEnabled;

    /* No op just to avoid errors in Cloud Logging until they remove this from their queries */
    NCommon::TConfSetting<bool, Static> KqpPushOlapProcess;

    NCommon::TConfSetting<bool, Static> KqpForceImmediateEffectsExecution;

    NCommon::TConfSetting<bool, Static> KqpDisablePessimisticLocks;

    /* Compile time */
    NCommon::TConfSetting<ui64, Static> _CommitPerShardKeysSizeLimitBytes;
    NCommon::TConfSetting<TString, Static> _DefaultCluster;
    NCommon::TConfSetting<ui32, Static> _ResultRowsLimit;
    NCommon::TConfSetting<bool, Static> EnableSystemColumns;
    NCommon::TConfSetting<bool, Static> EnableUnsafeTruncateTable;
    NCommon::TConfSetting<bool, Static> UseLlvm;
    NCommon::TConfSetting<bool, Static> EnableLlvm;
    NCommon::TConfSetting<NDq::EHashJoinMode, Static> HashJoinMode;
    NCommon::TConfSetting<ui64, Static> EnableSpillingNodes;
    NCommon::TConfSetting<TString, Static> OverridePlanner;
    NCommon::TConfSetting<bool, Static> UseGraceJoinCoreForMap;
    NCommon::TConfSetting<bool, Static> UseBlockHashJoin;
    NCommon::TConfSetting<bool, Static> UseBlockHashJoinForCross;
    NCommon::TConfSetting<bool, Static> EnableNewRBOPhysicalStagePeephole;
    NCommon::TConfSetting<bool, Static> BlockHashJoinSwapLeftJoinSides;
    NCommon::TConfSetting<bool, Static> EnableBlockHashJoinEqualNulls;
    NCommon::TConfSetting<bool, Static> EnableBlockHashJoinMark;
    NCommon::TConfSetting<bool, Static> UseScalarHashJoin;
    NCommon::TConfSetting<bool, Static> UseScalarHashJoinForMap;
    NCommon::TConfSetting<bool, Static> EnableHashJoinAny;
    NCommon::TConfSetting<bool, Static> EnableLookupJoinPointPrefixes;
    NCommon::TConfSetting<bool, Static> EnableOrderPreservingLookupJoin;
    NCommon::TConfSetting<bool, Static> OptEnableParallelUnionAllConnectionsForExtend;
    NCommon::TConfSetting<ui32, Static> DqChannelVersion;

    NCommon::TConfSetting<bool, Static> DisableBlockExecution;
    NCommon::TConfSetting<bool, Static> UseDqHashCombine;
    NCommon::TConfSetting<bool, Static> UseDqHashAggregate;
    NCommon::TConfSetting<bool, Static> DqHashOperatorsUseBlocks;
    NCommon::TConfSetting<ui32, Static> DqHashAggregationDescriptorVersion;
    NCommon::TConfSetting<bool, Static> DqHashCombineExportTypeInfo;

    NCommon::TConfSetting<TString, Static> OptOverrideStatistics;
    NCommon::TConfSetting<NKikimr::NKqp::TOptimizerHints, Static> OptimizerHints;
    // Logical table names of this request bound to physical paths; see TTableBindings.
    NCommon::TConfSetting<NKikimr::NKqp::TTableBindings::TPtr, Static> TableBindings;

    /* Disable optimizer rules */
    NCommon::TConfSetting<bool, Static> OptDisableTopSort;
    NCommon::TConfSetting<bool, Static> OptOrderedIndexLookupStream;
    NCommon::TConfSetting<bool, Static> OptDisableAutoIndexSelection;
    NCommon::TConfSetting<bool, Static> EnableAutoIndexSelectionForIndexLookupJoin;
    NCommon::TConfSetting<bool, Static> OptDisableSqlInToJoin;
    NCommon::TConfSetting<bool, Static> OptEnableInplaceUpdate;
    NCommon::TConfSetting<bool, Static> OptEnablePredicateExtract;
    NCommon::TConfSetting<bool, Static> OptEnableOlapPushdown;
    NCommon::TConfSetting<bool, Static> OptEnableOlapSortedRead;
    NCommon::TConfSetting<bool, Static> OptEnableOlapPushdownAggregate;
    NCommon::TConfSetting<TString, Static> OptForceOlapPushdownDistinct;
    NCommon::TConfSetting<ui64, Static> OptForceOlapPushdownDistinctLimit;
    NCommon::TConfSetting<bool, Static> OptEnableOlapPushdownProjections;
    NCommon::TConfSetting<bool, Static> OptEnableOlapPushdownRegexp;
    NCommon::TConfSetting<bool, Static> OptEnableOlapFastAsciiIgnoreCase;
    NCommon::TConfSetting<bool, Static> OptEnableOlapProvideComputeSharding;
    NCommon::TConfSetting<bool, Static> OptUseFinalizeByKey;
    NCommon::TConfSetting<bool, Static> OptShuffleElimination;
    NCommon::TConfSetting<bool, Static> OptShuffleEliminationWithMap;
    NCommon::TConfSetting<bool, Static> OptShuffleEliminationForAggregation;
    NCommon::TConfSetting<bool, Static> WindowFunctionsV2;
    NCommon::TConfSetting<bool, Static> EnableNarrowWindowAggregateInput;
    NCommon::TConfSetting<ui32, Static> CostBasedOptimizationLevel;
    NCommon::TConfSetting<bool, Static> OptDisallowFuseJoins;
    NCommon::TConfSetting<bool, Static> OptCreateStageForAggregation;
    NCommon::TConfSetting<bool, Static> OptValidateStreamingConstraints;
    NCommon::TConfSetting<bool, Static> OptValidateStreamingCheckpoints;
    NCommon::TConfSetting<bool, Static> OptFallbackToLegacyOptimizer;
    // Testing: the new RBO continues every plan from its own pre-CBO snapshot.
    NCommon::TConfSetting<bool, Static> OptRboSnapshotRoundTrip;

    // Use CostBasedOptimizationLevel for internal usage. This is a dummy flag that is mapped to the optimization level during parsing.
    NCommon::TConfSetting<TString, Static> CostBasedOptimization;

    NCommon::TConfSetting<bool, Static> UseBlockReader;

    NCommon::TConfSetting<NDq::EHashShuffleFuncType , Static> HashShuffleFuncType;
    NCommon::TConfSetting<NDq::EHashShuffleFuncType , Static> ColumnShardHashShuffleFuncType;

    NCommon::TConfSetting<ui32, Static> CBOTimeout;
    NCommon::TConfSetting<ui32, Static> CBOHardTimeout;
    NCommon::TConfSetting<ui32, Static> ShuffleEliminationJoinNumCutoff;

    NCommon::TConfSetting<ui32, Static> MaxTasksPerStage;
    NCommon::TConfSetting<ui64, Static> DataSizePerPartition;
    NCommon::TConfSetting<ui32, Static> MaxSequentialReadsInFlight;

    NCommon::TConfSetting<ui32, Static> KMeansTreeSearchTopSize;
    NCommon::TConfSetting<ui32, Static> HNSWEfSearch;
    NCommon::TConfSetting<double, Static> HNSWAdaptiveProbeRatio;
    NCommon::TConfSetting<ui32, Static> HNSWAdaptiveOneProbeEfSearch;
    NCommon::TConfSetting<bool, Static> HNSWFuseTopSort;
    NCommon::TConfSetting<ui64, Static> HybridSearchFactor;
    NCommon::TConfSetting<double, Static> HybridSearchK;
    NCommon::TConfSetting<bool, Static> DisableCheckpoints;
    NCommon::TConfSetting<bool, Static> UseInMemoryStreamingAggregation;
    NCommon::TConfSetting<TString, Static> StreamingAggregationStateTablePath;

    NCommon::TConfSetting<NKqpProto::EIsolationLevel, Static> DefaultTxMode;
    NCommon::TConfSetting<bool, Static> UseKqpTasksGraphV2;
    NCommon::TConfSetting<bool, Static> EnableCsWriteAffinity;

    /* Internal CBO constants for tuning */
    NCommon::TConfSetting<ui32, Static> OptCBOConstsMaxDepth;

    NCommon::TConfSetting<double, Static> OptCBOConstsCrossJoinMult;
    NCommon::TConfSetting<double, Static> OptCBOConstsCrossJoinPow;

    NCommon::TConfSetting<double, Static> OptCBOConstsSelMult;
    NCommon::TConfSetting<double, Static> OptCBOConstsSelPow;

    NCommon::TConfSetting<double, Static> OptCBOConstsShuffleLeftSideMult;
    NCommon::TConfSetting<double, Static> OptCBOConstsShuffleLeftSidePow;
    NCommon::TConfSetting<double, Static> OptCBOConstsShuffleRightSideMult;
    NCommon::TConfSetting<double, Static> OptCBOConstsShuffleRightSidePow;

    NCommon::TConfSetting<double, Static> OptCBOConstsRightSideCostMult;
    NCommon::TConfSetting<double, Static> OptCBOConstsByteSizeMult;

    NCommon::TConfSetting<double, Static> OptCBOConstsLeftSideByteSizeFactor;
    NCommon::TConfSetting<double, Static> OptCBOConstsRightSideByteSizeFactor;
    NCommon::TConfSetting<double, Static> OptCBOConstsOutputSideByteSizeFactor;

    NCommon::TConfSetting<double, Static> OptCBOConstsMapJoinLeftSideMult;
    NCommon::TConfSetting<double, Static> OptCBOConstsMapJoinLeftSidePow;
    NCommon::TConfSetting<double, Static> OptCBOConstsMapJoinRightSideMult;
    NCommon::TConfSetting<double, Static> OptCBOConstsMapJoinRightSidePow;
    NCommon::TConfSetting<double, Static> OptCBOConstsMapJoinOutputMult;
    NCommon::TConfSetting<double, Static> OptCBOConstsMapJoinOutputPow;
    NCommon::TConfSetting<double, Static> OptCBOConstsMapJoinMaxRightBytes;

    NCommon::TConfSetting<double, Static> OptCBOConstsGraceJoinLeftSideMult;
    NCommon::TConfSetting<double, Static> OptCBOConstsGraceJoinLeftSidePow;
    NCommon::TConfSetting<double, Static> OptCBOConstsGraceJoinRightSideMult;
    NCommon::TConfSetting<double, Static> OptCBOConstsGraceJoinRightSidePow;
    NCommon::TConfSetting<double, Static> OptCBOConstsGraceJoinOutputMult;
    NCommon::TConfSetting<double, Static> OptCBOConstsGraceJoinOutputPow;

    /* Runtime */
    NCommon::TConfSetting<bool, Dynamic> ScanQuery;

    /* Accessors */
    bool HasDefaultCluster() const;
    bool HasAllowKqpUnsafeCommit() const;
    bool SystemColumnsEnabled() const;
    bool SpillingEnabled() const;
    bool DisableLlvmForUdfStages() const;

    bool HasOptDisableTopSort() const;
    bool HasOptDisableSqlInToJoin() const;
    bool HasOptEnableOlapPushdown() const;
    bool HasOptEnableOlapPushdownAggregate() const;
    bool HasOptEnableOlapPushdownProjections() const;
    bool HasOptEnableOlapProvideComputeSharding() const;
    bool HasOptUseFinalizeByKey() const;
    bool HasMaxSequentialReadsInFlight() const;
    bool OrderPreservingLookupJoinEnabled() const;
    EOptionalFlag GetOptPredicateExtract() const;
    EOptionalFlag GetUseLlvm() const;
    NDq::EHashJoinMode GetHashJoinMode() const;

    // WARNING: For testing purposes only, inplace update is not ready for production usage.
    bool HasOptEnableInplaceUpdate() const;
};

struct TKikimrConfiguration : public NCommon::TDispatcherAndSettings<TKikimrSettings>, public NKikimrConfig::TTableServiceConfig {
    using TPtr = TIntrusivePtr<TKikimrConfiguration>;

    TKikimrConfiguration();
    TKikimrConfiguration(const TKikimrConfiguration&) = delete;

    template <typename TProtoConfig>
    void Init(const TProtoConfig& config)
    {
        TMaybe<TString> defaultCluster;
        TVector<TString> clusters(Reserve(config.ClusterMappingSize()));
        for (auto& cluster: config.GetClusterMapping()) {
            clusters.push_back(cluster.GetName());
            if (cluster.HasDefault() && cluster.GetDefault()) {
                defaultCluster = cluster.GetName();
            }
        }

        this->SetValidClusters(clusters);

        if (defaultCluster) {
            this->Dispatch(NCommon::ALL_CLUSTERS, "_DefaultCluster", *defaultCluster, EStage::CONFIG, NCommon::GetDefaultErrorCallback());
        }

        // Init settings from config
        this->Dispatch(config.GetDefaultSettings());
        for (auto& cluster: config.GetClusterMapping()) {
            this->Dispatch(cluster.GetName(), cluster.GetSettings());
        }
        this->FreezeDefaults();
    }

    template <typename TDefultSettingsContainer, typename TSettingsContainer>
    void Init(const TDefultSettingsContainer& defaultSettings, const TString& cluster,
        const TSettingsContainer& settings, bool freezeDefaults)
    {
        this->SetValidClusters(TVector<TString>{cluster});

        this->Dispatch(NCommon::ALL_CLUSTERS, "_DefaultCluster", cluster, EStage::CONFIG, NCommon::GetDefaultErrorCallback());
        this->Dispatch(defaultSettings);
        this->Dispatch(NCommon::ALL_CLUSTERS, settings);

        if (freezeDefaults) {
            this->FreezeDefaults();
        }
    }

    void ApplyServiceConfig(const TTableServiceConfig& serviceConfig);

    TKikimrSettings::TConstPtr Snapshot() const;

    NKikimrConfig::TFeatureFlags FeatureFlags;

    // Per compilation attempt. Offline replay never contacts the statistics service.
    std::shared_ptr<const NKikimrKqp::TQueryReplay> ReplayInput;
    std::shared_ptr<NKikimrKqp::TReplayColumnStatistics> ReplayStatisticsOutput;

    TStringBuf GetColumnExpressionConfigError(bool writable) const;
    TStringBuf GetGeneratedColumnModeError(bool stored) const;

    NYql::EBackportCompatibleFeaturesMode GetYqlBackportMode() const;
    NSQLTranslation::EBindingsMode GetYqlBindingsMode() const;
    NDq::EHashShuffleFuncType GetDqDefaultHashShuffleFuncType() const;
    bool GetEnableShuffleElimination() const;

    ui64 GetEnabledSpillingNodes() const;
    bool GetEnableOlapPushdownProjections() const;
    bool GetEnableParallelUnionAllConnectionsForExtend() const;
    bool GetEnableOlapPushdownAggregate() const;
    bool GetEnableOlapPushdownRegexp() const;
    bool GetEnableOlapFastAsciiIgnoreCase() const;
    bool GetUseDqHashCombine() const;
    bool GetUseDqHashAggregate() const;
    bool GetDqHashOperatorsUseBlocks() const;
    ui32 GetDqHashAggregationDescriptorVersion() const;
    bool GetDqHashCombineExportTypeInfo() const;
    bool GetUseBlockHashJoin() const;
    bool GetUseBlockHashJoinForCross() const;
    bool GetEnableBlockHashJoinEqualNulls() const;
    bool GetEnableBlockHashJoinMark() const;
    bool GetUseScalarHashJoin() const;
    bool GetUseScalarHashJoinForMap() const;
    bool GetEnableHashJoinAny() const;
    bool GetEnableLookupJoinPointPrefixes() const;
    bool GetEnableNewRBOPhysicalStagePeephole() const;
    bool GetUseKqpTasksGraphV2() const;
    bool GetWindowFunctionsV2() const;
    bool GetEnableNarrowWindowAggregateInput() const;
    bool IsAutoIndexSelectionDisabled() const;
    bool IsAutoIndexSelectionForIndexLookupJoinEnabled() const;
    bool GetEnableCsWriteAffinity() const;
};

} // namespace NYql
