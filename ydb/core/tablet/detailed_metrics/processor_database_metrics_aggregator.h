#pragma once

#include "detailed_metrics_binding.h"
#include "detailed_metrics_tree.h"

#include <ydb/core/base/tablet_types.h>
#include <ydb/core/protos/sys_view.pb.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/ptr.h>
#include <util/generic/string.h>

namespace NKikimr {

    class TProcessorDatabaseMetricsAggregator: public TThrRefBase {
    public:
        virtual void ApplyFromNode(
            ui32 nodeId,
            bool isFollowerRole,
            const NProtoBuf::RepeatedPtrField<NKikimrSysView::TDetailedTableCounters>& tables) = 0;

        // Publish the shared estimate after applying every role in one node report.
        virtual void FinishNodeReport() = 0;
        virtual void DropNode(ui32 nodeId) = 0;

        virtual void RecalculateAllCounters(ui64 outputLimit = Max<ui64>()) = 0;
        // An empty path detaches the database from the shared budget.
        virtual void SetOutputPrefix(const NDetailedMetrics::TSubgroupPath& labels) = 0;
        // Unfolded bytes of public series, including prefix labels.
        virtual ui64 GetEstimatedOutputBytes() const = 0;
    };

    // RecalculateAllCounters calls with leaves in a row that fit, before a folded database publishes its leaves
    constexpr ui32 DETAILED_OUTPUT_RESTORE_TICKS = 12;

    using TProcessorDatabaseMetricsAggregatorPtr = TIntrusivePtr<TProcessorDatabaseMetricsAggregator>;

    using TDetailedMetricsDescriptorGetter = const TDetailedMetricsDescriptor* (*)(TTabletTypes::EType);

    /**
     * Creates an aggregator that publishes rolled-up and per-partition detailed metrics.
     *
     * The targetCounterGroup is attached under the SysView Processor's host="" / [monitoring_project_id] /
     * database and filled with the public counters, by metric name:
     *
     *     name=table.datashard.<m>
     *       table=T                                        rollup: leaders at TABLE, leaders + followers
     *                                                      at PARTITION, leader-only metrics from leaders only
     *     name=table.datashard.partition.<m>
     *       table=T / tablet_id=N / follower_id=0          every metric
     *       table=T / tablet_id=N / follower_id=F (F>0)    leader-only metrics absent
     *
     * Every TABLE partial and leaf feeds the public rollup, and leaves are published under tablet_id/follower_id.
     *
     * @param[in] budgetScope The node's ydb_detailed group. Its processors share a byte budget and fold
     * the largest leaf outputs first. Rollups always publish. A null scope is private and starts unfolded.
     * @param[in] getDescriptor Replaced by the tests only
     */
    TProcessorDatabaseMetricsAggregatorPtr CreateProcessorDatabaseMetricsAggregator(
        NMonitoring::TDynamicCounterPtr targetCounterGroup,
        const TString& databasePath,
        TDetailedMetricsDescriptorGetter getDescriptor = &GetDetailedMetricsDescriptor,
        NMonitoring::TDynamicCounterPtr budgetScope = nullptr);

} // namespace NKikimr
