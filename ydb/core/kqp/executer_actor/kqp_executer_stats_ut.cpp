#include <ydb/core/kqp/executer_actor/kqp_executer_stats.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

namespace {

NYql::NDqProto::TDqTaskStats TaskStats(ui64 taskId) {
    NYql::NDqProto::TDqTaskStats stats;
    stats.SetTaskId(taskId);
    return stats;
}

void Report(TStageExecutionStats& stage, ui32 nodeId, ui64 taskId, NYql::NDqProto::EComputeState state) {
    stage.UpdateStats(nodeId, TaskStats(taskId), state, 0, 0, 0);
}

TStageExecutionStats PreparedStage(ui32 taskCount) {
    TStageExecutionStats stage;
    for (ui64 taskId = 1; taskId <= taskCount; ++taskId) {
        stage.Task2Index.emplace(taskId, stage.Task2Index.size());
    }
    stage.TaskCount = (taskCount + 3) & ~3;
    stage.Resize(stage.TaskCount);
    return stage;
}

} // namespace

Y_UNIT_TEST_SUITE(KqpExecuterStats) {

    Y_UNIT_TEST(CurrentAndPeakMemoryUsage) {
        TQueryExecutionStats query(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_PROFILE, nullptr, nullptr, 0);
        auto& stage = query.StageStats[1];
        stage = PreparedStage(2);
        TNodeExecutionStats node;
        stage.SetHistorySampleCount(32);
        node.SetHistorySampleCount(32);

        auto report = [&](ui64 taskId, ui64 bytes, ui64 peakBytes) {
            auto task = TaskStats(taskId);
            stage.UpdateStats(7, task, NYql::NDqProto::COMPUTE_STATE_EXECUTING, bytes, peakBytes, 0);
            node.UpdateStats(task, NYql::NDqProto::COMPUTE_STATE_EXECUTING, bytes, peakBytes);
        };
        auto check = [&](ui64 bytes, ui64 minMB, ui64 maxMB) {
            TAggExecStat metrics;
            query.ExportAggExecStats(&metrics);
            UNIT_ASSERT_VALUES_EQUAL(metrics.MemoryUsageBytes, bytes);
            for (auto* memory : {&stage.MemoryUsage, &node.MemoryUsage}) {
                NYql::NDqProto::TDqStatsAggr stats;
                memory->ExportAggStats(0, stats);
                UNIT_ASSERT_VALUES_EQUAL(stats.GetCnt(), 2);
                UNIT_ASSERT_VALUES_EQUAL(stats.GetMin(), minMB);
                UNIT_ASSERT_VALUES_EQUAL(stats.GetMax(), maxMB);
                UNIT_ASSERT_VALUES_EQUAL(stats.GetSum(), bytes / 1_MB);
                UNIT_ASSERT(!stats.GetHistory().empty());
                UNIT_ASSERT_VALUES_EQUAL(stats.GetHistory().rbegin()->GetValue(), bytes / 1_MB);
            }
        };

        report(1, 2_MB, 2_MB);
        report(2, 4_MB, 4_MB);
        check(6_MB, 2, 4);
        report(1, 8_MB, 8_MB);
        check(12_MB, 4, 8);
        report(1, 1_MB + 512_KB, 8_MB);
        check(5_MB + 512_KB, 1, 4);

        for (auto* peak : {&stage.MaxMemoryUsage, &node.MaxMemoryUsage}) {
            NYql::NDqProto::TDqStatsAggr stats;
            peak->ExportAggStats(stats);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetSum(), 12_MB);
            UNIT_ASSERT(stats.GetHistory().empty());
        }
    }

    Y_UNIT_TEST(StageNodeCountedOnFirstReport) {
        auto stage = PreparedStage(3);
        Report(stage, 7, 1, NYql::NDqProto::COMPUTE_STATE_EXECUTING);
        Report(stage, 7, 2, NYql::NDqProto::COMPUTE_STATE_EXECUTING);
        Report(stage, 3, 3, NYql::NDqProto::COMPUTE_STATE_EXECUTING);
        // Repeated reports do not count the task again.
        Report(stage, 7, 1, NYql::NDqProto::COMPUTE_STATE_EXECUTING);

        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(7).Tasks, 2);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(7).Finished, 0);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(3).Tasks, 1);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(3).Finished, 0);
        UNIT_ASSERT_VALUES_EQUAL(stage.FinishedCount, 0);
    }

    Y_UNIT_TEST(StageNodeFinishedCountedOnce) {
        auto stage = PreparedStage(2);
        Report(stage, 7, 1, NYql::NDqProto::COMPUTE_STATE_EXECUTING);
        Report(stage, 7, 1, NYql::NDqProto::COMPUTE_STATE_FINISHED);
        Report(stage, 7, 1, NYql::NDqProto::COMPUTE_STATE_FINISHED);
        // The first and only report of a task may already be the final one.
        Report(stage, 3, 2, NYql::NDqProto::COMPUTE_STATE_FINISHED);

        UNIT_ASSERT_VALUES_EQUAL(stage.FinishedCount, 2);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(7).Tasks, 1);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(7).Finished, 1);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(3).Tasks, 1);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(3).Finished, 1);
    }

    Y_UNIT_TEST(StageNodeFailureIsNotFinished) {
        auto stage = PreparedStage(1);
        Report(stage, 7, 1, NYql::NDqProto::COMPUTE_STATE_FAILURE);

        UNIT_ASSERT_VALUES_EQUAL(stage.FinishedCount, 0);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(7).Tasks, 1);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(7).Finished, 0);
    }

    Y_UNIT_TEST(StageNodeUnknownUntilReported) {
        auto stage = PreparedStage(2);
        // Node 0 means "unknown": the task stays outside Nodes and the first real node wins later.
        Report(stage, 0, 1, NYql::NDqProto::COMPUTE_STATE_EXECUTING);
        UNIT_ASSERT(stage.Nodes.empty());

        Report(stage, 7, 1, NYql::NDqProto::COMPUTE_STATE_EXECUTING);
        Report(stage, 3, 1, NYql::NDqProto::COMPUTE_STATE_FINISHED);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(7).Tasks, 1);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(7).Finished, 1);

        // A task never heard from is not attributed to any node.
        UNIT_ASSERT_VALUES_EQUAL(stage.Task2Index.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(stage.TaskNodeId[stage.Task2Index.at(2)], 0);
    }

    Y_UNIT_TEST(StageNodeAttributedAfterFinish) {
        auto stage = PreparedStage(1);
        Report(stage, 0, 1, NYql::NDqProto::COMPUTE_STATE_FINISHED);
        UNIT_ASSERT_VALUES_EQUAL(stage.FinishedCount, 1);
        UNIT_ASSERT(stage.Nodes.empty());

        // Late attribution (export time) of an already finished task counts it as finished on that node.
        stage.SetTaskNode(stage.Task2Index.at(1), 5);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(5).Tasks, 1);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(5).Finished, 1);

        // Once attributed, the node does not change.
        stage.SetTaskNode(stage.Task2Index.at(1), 6);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stage.TaskNodeId[stage.Task2Index.at(1)], 5);
    }

    Y_UNIT_TEST(StageNodeGrowsWithTasks) {
        auto stage = PreparedStage(4);
        UNIT_ASSERT_VALUES_EQUAL(stage.TaskCount, 4);

        // A task unknown to the prepared graph grows all per-task vectors.
        Report(stage, 7, 5, NYql::NDqProto::COMPUTE_STATE_FINISHED);
        UNIT_ASSERT_VALUES_EQUAL(stage.TaskCount, 8);
        UNIT_ASSERT_VALUES_EQUAL(stage.TaskNodeId.size(), 8);
        UNIT_ASSERT_VALUES_EQUAL(stage.TaskNodeId[stage.Task2Index.at(5)], 7);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(7).Tasks, 1);
        UNIT_ASSERT_VALUES_EQUAL(stage.Nodes.at(7).Finished, 1);
    }

    Y_UNIT_TEST(QueryMemoryByManager) {
        TQueryMemoryStats memory;
        memory.Usage.HistorySampleCount = 32;
        const NActors::TActorId first(1, 0, 1, 0);
        const NActors::TActorId second(2, 0, 1, 0);
        const NActors::TActorId replacement(1, 0, 2, 0);
        NYql::NDqProto::TDqQueryMemory report;
        report.SetTaskMemoryBytes(2_MB);
        report.SetExtraMemoryBytes(256_KB);
        report.SetChannelMemoryBytes(3_MB);
        report.SetArrowMemoryBytes(4_MB);
        memory.Update(first, report, 100);
        memory.Update(second, report, 100);
        memory.Update(second, report, 101);

        NYql::NDqProto::TDqExecutionStats stats;
        memory.Export(100, stats);
        UNIT_ASSERT_VALUES_EQUAL(stats.QueryMemoryUsageMBSize(), 2);
        for (const auto& sample : stats.GetQueryMemoryUsageMB()) {
            UNIT_ASSERT_VALUES_EQUAL(sample.GetTaskMemoryMB(), 4);
            UNIT_ASSERT_VALUES_EQUAL(sample.GetExtraMemoryMB(), 1);
            UNIT_ASSERT_VALUES_EQUAL(sample.GetChannelMemoryMB(), 6);
            UNIT_ASSERT_VALUES_EQUAL(sample.GetArrowMemoryMB(), 8);
        }

        report.Clear();
        report.SetTaskMemoryBytes(1_MB);
        memory.Update(second, report, 102);
        memory.Update(replacement, report, 103);
        memory.Update(first, {}, 104);
        memory.Update(second, {}, 105);
        memory.Update(replacement, {}, 106);
        memory.Export(100, stats);
        UNIT_ASSERT_VALUES_EQUAL(stats.QueryMemoryUsageMBSize(), 7);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetQueryMemoryUsageMB(2).GetTaskMemoryMB(), 3);
        const auto& released = stats.GetQueryMemoryUsageMB(4);
        UNIT_ASSERT_VALUES_EQUAL(released.GetTimeMs(), 4);
        UNIT_ASSERT_VALUES_EQUAL(released.GetTaskMemoryMB(), 2);
        UNIT_ASSERT_VALUES_EQUAL(released.GetExtraMemoryMB(), 0);
        UNIT_ASSERT_VALUES_EQUAL(released.GetChannelMemoryMB(), 0);
        UNIT_ASSERT_VALUES_EQUAL(released.GetArrowMemoryMB(), 0);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetQueryMemoryUsageMB(5).GetTaskMemoryMB(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetQueryMemoryUsageMB(6).GetTaskMemoryMB(), 0);
    }

    Y_UNIT_TEST(QueryMemoryShortAndPackedHistory) {
        TQueryMemoryStats memory;
        memory.Usage.HistorySampleCount = 4;
        const NActors::TActorId manager(1, 0, 1, 0);
        NYql::NDqProto::TDqQueryMemory report;
        report.SetTaskMemoryBytes(2_MB);
        memory.Update(manager, report, 99);
        memory.Update(manager, {}, 99);
        memory.Update(manager, {}, 100);
        NYql::NDqProto::TDqExecutionStats stats;
        memory.Export(100, stats);
        UNIT_ASSERT_VALUES_EQUAL(stats.QueryMemoryUsageMBSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetQueryMemoryUsageMB(0).GetTimeMs(), 0);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetQueryMemoryUsageMB(0).GetTaskMemoryMB(), 2);

        for (ui64 t = 101; t <= 125; ++t) {
            report.SetArrowMemoryBytes(t * 1_MB);
            memory.Update(manager, report, t);
        }
        memory.Export(100, stats);
        UNIT_ASSERT_VALUES_EQUAL(stats.QueryMemoryUsageMBSize(), 4);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetQueryMemoryUsageMB(0).GetTimeMs(), 0);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetQueryMemoryUsageMB(3).GetTimeMs(), 25);
        for (const auto& sample : stats.GetQueryMemoryUsageMB()) {
            UNIT_ASSERT_VALUES_EQUAL(sample.GetTaskMemoryMB(), 2);
            UNIT_ASSERT_VALUES_EQUAL(sample.GetArrowMemoryMB(), sample.GetTimeMs() ? sample.GetTimeMs() + 100 : 0);
        }
    }

    Y_UNIT_TEST(NodeStateMemQueryAllocated) {
        TNodeExecutionStats node;
        node.SetHistorySampleCount(32);

        NYql::NDqProto::TEvNodeState state;
        state.SetLocalInflightBytes(1_MB);
        state.SetMemQueryAllocated(3_MB);
        node.UpdateStats(state);

        UNIT_ASSERT_VALUES_EQUAL(node.GlobalMemoryUsage.Value.LocalInflightBytes, 1_MB);
        UNIT_ASSERT_VALUES_EQUAL(node.GlobalMemoryUsage.Value.MemQueryAllocated, 3_MB);
        UNIT_ASSERT(!node.GlobalMemoryUsage.History.empty());
        UNIT_ASSERT_VALUES_EQUAL(node.GlobalMemoryUsage.History.back().second.MemQueryAllocated, 3_MB);
    }
}

} // namespace NKikimr::NKqp
