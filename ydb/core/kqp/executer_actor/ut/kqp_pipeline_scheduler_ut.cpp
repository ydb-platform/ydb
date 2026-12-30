#include <ydb/core/kqp/executer_actor/kqp_pipeline_scheduler.h>
#include <ydb/core/kqp/executer_actor/kqp_tasks_graph.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>
#include <ydb/core/protos/kqp_physical_types.pb.h>

#include <ydb/library/testlib/helpers.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NKqp {
namespace {

using TStage = NKqpProto::TKqpPhyStage;
using TMode = NKqpProto::TPartialQueryExecution;

struct TGraph {
    NKqpProto::TKqpPhyTx Proto;
    NKikimrConfig::TTableServiceConfig Config;
    TVector<IKqpGateway::TPhysicalTxData> Transactions;
    TKqpTasksGraph Graph{"/Root", Transactions, nullptr, Config.GetResourceManager(),
        Config.GetAggregationConfig(), nullptr, {}, nullptr, false};
    TKqpPipelineScheduler Scheduler;

    explicit TGraph(TMode::EMode mode = TMode::PIPELINED) {
        Proto.SetEnablePartialQueryExecution(mode);
    }

    TStage* Add(std::initializer_list<ui32> inputs = {}, TStage::EPipelineBreaker breaker = TStage::NONE) {
        auto* stage = Proto.AddStages();
        stage->SetPipelineBreaker(breaker);
        for (auto index : inputs) {
            auto* input = stage->AddInputs();
            input->SetStageIndex(index);
            input->SetInputIndex(stage->InputsSize() - 1);
        }
        return stage;
    }

    void AddScan() {
        Add()->AddTableOps()->MutableReadOlapRange();
    }

    bool Prepare(std::initializer_list<ui32> counts) {
        Transactions.emplace_back(std::make_shared<TKqpPhyTxHolder>(nullptr, &Proto, nullptr, nullptr), nullptr);
        // Only the result connection is needed, without MiniKQL result type allocation.
        Proto.AddResults()->MutableConnection()->SetStageIndex(Proto.StagesSize() - 1);
        ui32 index = 0;
        for (ui32 count : counts) {
            const NYql::NDq::TStageId id(0, index);
            Graph.AddStageInfo(TStageInfo(id, Proto.GetStages(index).InputsSize(), 1, TStageInfoMeta(Transactions.front())));
            for (ui32 i = 0; i < count; ++i) {
                Graph.AddTask(Graph.GetStageInfo(id)).Meta.ScanTask = Proto.GetStages(index).TableOpsSize() != 0;
            }
            ++index;
        }
        return Scheduler.Prepare(Graph);
    }

    void CheckSuspended(std::initializer_list<ui64> ids) {
        THashSet<ui64> expected(ids);
        for (const auto& task : Graph.GetTasks()) {
            UNIT_ASSERT_VALUES_EQUAL_C(task.Meta.CreateSuspended, expected.contains(task.Id), task.Id);
        }
    }
};

} // namespace

Y_UNIT_TEST_SUITE(KqpPipelineScheduler) {
    Y_UNIT_TEST_TWIN(AggregateThenJoin, BuildLeft) {
        TGraph g;
        g.Add();
        g.Add({0}, TStage::FINAL_AGGREGATION);
        g.Add();
        auto* join = BuildLeft ? g.Add({1, 2}, TStage::JOIN_BUILD) : g.Add({2, 1}, TStage::JOIN_BUILD);
        join->AddBuildInputIndices(BuildLeft ? 0 : 1);
        g.Add({3});
        UNIT_ASSERT(g.Prepare({2, 1, 1, 1, 1}));
        g.CheckSuspended({4, 5, 6});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(2) == TVector<ui64>{5});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(1).empty());
        UNIT_ASSERT(!g.Scheduler.IsReady(4));
        auto ready = g.Scheduler.OnTaskFinished(3);
        Sort(ready);
        UNIT_ASSERT_VALUES_EQUAL(ready.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ready[0], 4);
        UNIT_ASSERT_VALUES_EQUAL(ready[1], 6);
    }

    Y_UNIT_TEST(FirstDirectInputTaskReleasesContinuationOnce) {
        TGraph g;
        g.Add();
        g.Add({0});
        g.Add({1}, TStage::FINAL_AGGREGATION);
        g.Add({2});
        UNIT_ASSERT(g.Prepare({2, 2, 1, 1}));
        g.CheckSuspended({6});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(1).empty());
        UNIT_ASSERT(!g.Scheduler.IsReady(6));
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(4) == TVector<ui64>{6});
        UNIT_ASSERT(g.Scheduler.IsReady(6));
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(3).empty());
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(2).empty());
    }

    Y_UNIT_TEST(IndependentBuilds) {
        TGraph g;
        g.Add();
        g.Add();
        g.Add();
        g.Add({0, 1}, TStage::JOIN_BUILD)->AddBuildInputIndices(1);
        g.Add({3, 2}, TStage::JOIN_BUILD)->AddBuildInputIndices(1);
        g.Add({4});
        UNIT_ASSERT(g.Prepare({1, 1, 1, 1, 1, 1}));
        g.CheckSuspended({1, 6});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(2).empty());
        UNIT_ASSERT_VALUES_EQUAL(g.Scheduler.OnTaskFinished(3).size(), 2);
        UNIT_ASSERT(g.Scheduler.IsReady(1));
        UNIT_ASSERT(g.Scheduler.IsReady(6));
    }

    Y_UNIT_TEST_TWIN(OnlyLookaheadStartsProbeScanWithBuild, Lookahead) {
        TGraph g(Lookahead ? TMode::LOOKAHEAD : TMode::PIPELINED);
        g.AddScan(); // probe, tasks 1 and 2
        g.AddScan(); // build, tasks 3 and 4
        g.Add({0, 1}, TStage::JOIN_BUILD)->AddBuildInputIndices(1); // task 5
        g.Add({2}); // task 6
        UNIT_ASSERT(g.Prepare({2, 2, 1, 1}));
        if (Lookahead) {
            g.CheckSuspended({6});
            UNIT_ASSERT(g.Scheduler.OnTaskFinished(1).empty());
            UNIT_ASSERT(!g.Scheduler.IsReady(6));
            UNIT_ASSERT(g.Scheduler.OnTaskFinished(3) == TVector<ui64>{6});
        } else {
            g.CheckSuspended({1, 2, 6});
            auto ready = g.Scheduler.OnTaskFinished(3);
            Sort(ready);
            UNIT_ASSERT(ready == (TVector<ui64>{1, 2, 6}));
        }
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(4).empty());
    }

    Y_UNIT_TEST_TWIN(LookaheadStopsAtOnePipeline, JoinFinishesEarly) {
        TGraph g(TMode::LOOKAHEAD);
        g.AddScan(); // lineitem, task 1
        g.AddScan(); // orders, task 2
        g.AddScan(); // customer, task 3
        g.Add({1, 2}, TStage::JOIN_BUILD)->AddBuildInputIndices(1); // task 4
        g.Add({0, 3}, TStage::JOIN_BUILD)->AddBuildInputIndices(1); // task 5
        g.Add({4}); // task 6
        UNIT_ASSERT(g.Prepare({1, 1, 1, 1, 1, 1}));
        g.CheckSuspended({1, 5, 6});
        // Even if orders finishes early, the outer probe still waits for the
        // orders/customer pipeline to become ready.
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(2).empty());
        if (JoinFinishesEarly) {
            // Completion notifications from different actors can arrive out of order.
            UNIT_ASSERT(g.Scheduler.OnTaskFinished(4).empty());
            UNIT_ASSERT(!g.Scheduler.IsReady(6));
        }
        UNIT_ASSERT(!g.Scheduler.IsReady(1));
        auto ready = g.Scheduler.OnTaskFinished(3);
        Sort(ready);
        if (JoinFinishesEarly) {
            UNIT_ASSERT(ready == (TVector<ui64>{1, 5, 6}));
        } else {
            UNIT_ASSERT(ready == (TVector<ui64>{1, 5}));
            UNIT_ASSERT(!g.Scheduler.IsReady(6));
            UNIT_ASSERT(g.Scheduler.OnTaskFinished(4) == TVector<ui64>{6});
        }
        UNIT_ASSERT(g.Scheduler.IsReady(1));
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(1).empty());
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(4).empty());
    }

    Y_UNIT_TEST_TWIN(LookaheadStartsOnceWithFirstRunnableBuild, SecondReadyFirst) {
        TGraph g(TMode::LOOKAHEAD);
        g.AddScan(); // probe, tasks 1 and 2
        g.Add(); // task 3
        g.Add({1}, TStage::FINAL_AGGREGATION); // task 4
        g.Add({2}); // first build, task 5
        g.Add(); // task 6
        g.Add({4}, TStage::FINAL_AGGREGATION); // task 7
        g.Add({5}); // second build, task 8
        auto* join = g.Add({0, 3, 6}, TStage::JOIN_BUILD); // task 9
        join->AddBuildInputIndices(1);
        join->AddBuildInputIndices(2);
        g.Add({7}); // task 10
        UNIT_ASSERT(g.Prepare({2, 1, 1, 1, 1, 1, 1, 1, 1}));
        g.CheckSuspended({1, 2, 5, 8, 10});
        const ui64 first = SecondReadyFirst ? 6 : 3;
        const ui64 second = SecondReadyFirst ? 3 : 6;
        auto ready = g.Scheduler.OnTaskFinished(first);
        Sort(ready);
        UNIT_ASSERT(ready == (TVector<ui64>{1, 2, first + 2}));
        UNIT_ASSERT(g.Scheduler.IsReady(2));
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(1).empty());
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(first + 1).empty());
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(first + 2).empty());
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(second) == TVector<ui64>{second + 2});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(second + 1).empty());
        UNIT_ASSERT(!g.Scheduler.IsReady(10));
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(second + 2) == TVector<ui64>{10});
    }

    Y_UNIT_TEST(LookaheadStartsOnlyTheLeafOfAProbeChain) {
        TGraph g(TMode::LOOKAHEAD);
        g.Add()->AddSources()->MutableReadRangesSource();
        g.Add({0});
        g.AddScan();
        g.Add({1, 2}, TStage::JOIN_BUILD)->AddBuildInputIndices(1);
        g.Add({3});
        UNIT_ASSERT(g.Prepare({1, 1, 1, 1, 1}));
        g.CheckSuspended({2, 5});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(1).empty());
        auto ready = g.Scheduler.OnTaskFinished(3);
        Sort(ready);
        UNIT_ASSERT(ready == (TVector<ui64>{2, 5}));
    }

    Y_UNIT_TEST(LookaheadKeepsNonScanProbeSuspended) {
        TGraph g(TMode::LOOKAHEAD);
        g.Add();
        g.AddScan();
        g.Add({0, 1}, TStage::JOIN_BUILD)->AddBuildInputIndices(1);
        UNIT_ASSERT(g.Prepare({1, 1, 1}));
        g.CheckSuspended({1});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(2) == TVector<ui64>{1});
    }

    Y_UNIT_TEST_TWIN(FusedJoinsWaitForEachBuild, NationFirst) {
        TGraph g;
        g.Add(); // lineitem, task 1
        g.Add(); // customer, task 2
        g.Add(); // orders, tasks 3 and 4
        g.Add(); // nation, tasks 5 and 6
        auto* join = g.Add({1, 2, 3}, TStage::JOIN_BUILD); // tasks 7 and 8
        join->AddBuildInputIndices(1);
        join->AddBuildInputIndices(2);
        g.Add({0, 4}, TStage::JOIN_BUILD)->AddBuildInputIndices(1); // task 9
        g.Add({5}); // task 10
        UNIT_ASSERT(g.Prepare({1, 1, 2, 2, 2, 1, 1}));
        g.CheckSuspended({1, 2, 9, 10});

        const ui64 first = NationFirst ? 5 : 3;
        const ui64 second = NationFirst ? 3 : 5;
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(first).empty());
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(first + 1).empty());
        UNIT_ASSERT(!g.Scheduler.IsReady(2));
        auto ready = g.Scheduler.OnTaskFinished(second);
        Sort(ready);
        UNIT_ASSERT(ready == (TVector<ui64>{2, 9}));
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(second + 1).empty());
        UNIT_ASSERT(!g.Scheduler.IsReady(1));
        ready = g.Scheduler.OnTaskFinished(8);
        Sort(ready);
        UNIT_ASSERT(ready == (TVector<ui64>{1, 10}));
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(7).empty());
    }

    Y_UNIT_TEST(FusedConsumerStartsWhileOneBuildIsSuspended) {
        TGraph g;
        g.Add();
        g.Add();
        g.Add();
        g.Add({2}, TStage::FINAL_AGGREGATION);
        g.Add({3});
        auto* join = g.Add({1, 4, 0}, TStage::JOIN_BUILD);
        join->AddBuildInputIndices(0);
        join->AddBuildInputIndices(1);
        UNIT_ASSERT(g.Prepare({1, 1, 1, 1, 1, 1}));
        g.CheckSuspended({1, 5});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(2).empty());
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(3) == TVector<ui64>{5});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(4).empty());
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(5) == TVector<ui64>{1});
    }

    Y_UNIT_TEST(EmptyBuildInFusedJoin) {
        TGraph g;
        g.Add();
        g.Add();
        g.Add();
        auto* join = g.Add({0, 1, 2}, TStage::JOIN_BUILD);
        join->AddBuildInputIndices(0);
        join->AddBuildInputIndices(2);
        UNIT_ASSERT(g.Prepare({0, 1, 1, 1}));
        g.CheckSuspended({1});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(2) == TVector<ui64>{1});
    }

    Y_UNIT_TEST_TWIN(JoinWithEmbeddedProbe, Lookahead) {
        TGraph g(Lookahead ? TMode::LOOKAHEAD : TMode::PIPELINED);
        g.Add();
        g.Add({0}, TStage::FINAL_AGGREGATION);
        auto* join = g.Add({1}, TStage::JOIN_BUILD);
        join->AddTableOps()->MutableReadOlapRange();
        join->AddBuildInputIndices(0);
        g.Add({2});
        UNIT_ASSERT(g.Prepare({2, 1, 1, 1}));
        g.CheckSuspended({4, 5});
        for (const auto& task : g.Graph.GetTasks()) {
            UNIT_ASSERT_VALUES_EQUAL(task.Meta.DeferProbeScan, !Lookahead && task.Id == 4);
        }
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(1) == TVector<ui64>{4});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(2).empty());
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(3) == TVector<ui64>{5});
    }

    Y_UNIT_TEST(EmbeddedProbeWithRunnableBuild) {
        TGraph g;
        g.AddScan();
        auto* join = g.Add({0}, TStage::JOIN_BUILD);
        join->AddBuildInputIndices(0);
        join->AddTableOps()->MutableReadOlapRange();
        UNIT_ASSERT(g.Prepare({2, 2}));
        g.CheckSuspended({});
        for (const auto& task : g.Graph.GetTasks()) {
            UNIT_ASSERT_VALUES_EQUAL(task.Meta.DeferProbeScan, task.Id > 2);
        }
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(1).empty());
    }

    Y_UNIT_TEST_TWIN(EmbeddedBuildScanReleasesOnlyItsProbe, Lookahead) {
        TGraph g(Lookahead ? TMode::LOOKAHEAD : TMode::PIPELINED);
        g.AddScan(); // probe, task 1
        g.Add({0}, TStage::JOIN_SCAN_BUILD)->AddTableOps()->MutableReadOlapRange(); // tasks 2 and 3
        g.Add({1}, TStage::FINAL_AGGREGATION); // task 4
        g.Add({2}); // task 5
        UNIT_ASSERT(g.Prepare({1, 2, 1, 1}));
        for (const auto& task : g.Graph.GetTasks()) {
            UNIT_ASSERT_VALUES_EQUAL(task.Meta.NotifyScanFinished, task.Id == 2 || task.Id == 3);
        }
        UNIT_ASSERT(g.Scheduler.OnScanFinished(1).empty());
        if (Lookahead) {
            g.CheckSuspended({4, 5});
            UNIT_ASSERT(g.Scheduler.OnScanFinished(3) == TVector<ui64>{4});
        } else {
            g.CheckSuspended({1, 4, 5});
            auto ready = g.Scheduler.OnScanFinished(3);
            Sort(ready);
            UNIT_ASSERT(ready == (TVector<ui64>{1, 4}));
        }
        UNIT_ASSERT(g.Scheduler.OnScanFinished(3).empty());
        UNIT_ASSERT(g.Scheduler.OnScanFinished(2).empty());
        UNIT_ASSERT(!g.Scheduler.IsReady(5));
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(2) == TVector<ui64>{5});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(3).empty());
    }

    Y_UNIT_TEST_TWIN(EmbeddedBuildAndExternalBuildBothGateProbe, OrdersFirst) {
        TGraph g;
        g.AddScan(); // lineitem, task 1
        g.AddScan(); // partsupp, task 2
        g.Add({1}, TStage::JOIN_SCAN_BUILD)->AddTableOps()->MutableReadOlapRange(); // part, task 3
        g.Add(); // supplier and nation, task 4
        g.Add({2, 3}, TStage::JOIN_BUILD)->AddBuildInputIndices(1); // task 5
        g.Add({0, 4}, TStage::JOIN_BUILD)->AddBuildInputIndices(1); // task 6
        g.Add({5}, TStage::JOIN_SCAN_BUILD)->AddTableOps()->MutableReadOlapRange(); // orders, task 7
        g.Add({6}); // task 8
        UNIT_ASSERT(g.Prepare({1, 1, 1, 1, 1, 1, 1, 1}));
        g.CheckSuspended({1, 2, 6, 8});
        UNIT_ASSERT(g.Scheduler.OnScanFinished(3).empty());
        auto ready = g.Scheduler.OnTaskFinished(4);
        Sort(ready);
        UNIT_ASSERT(ready == (TVector<ui64>{2, 6}));
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(3).empty());

        ready = OrdersFirst ? g.Scheduler.OnScanFinished(7) : g.Scheduler.OnTaskFinished(5);
        UNIT_ASSERT(ready.empty());
        UNIT_ASSERT(!g.Scheduler.IsReady(1));
        ready = OrdersFirst ? g.Scheduler.OnTaskFinished(5) : g.Scheduler.OnScanFinished(7);
        Sort(ready);
        UNIT_ASSERT(ready == (TVector<ui64>{1, 8}));
    }

    Y_UNIT_TEST(EmbeddedBuildFinishesWithoutScanNotification) {
        TGraph g;
        g.AddScan();
        g.Add({0}, TStage::JOIN_SCAN_BUILD)->AddTableOps()->MutableReadOlapRange();
        g.Add({1}, TStage::FINAL_AGGREGATION);
        g.Add({2});
        UNIT_ASSERT(g.Prepare({1, 1, 1, 1}));
        g.CheckSuspended({1, 3, 4});
        auto ready = g.Scheduler.OnTaskFinished(2);
        Sort(ready);
        UNIT_ASSERT(ready == (TVector<ui64>{1, 3, 4}));
        UNIT_ASSERT(g.Scheduler.OnScanFinished(2).empty());
    }

    Y_UNIT_TEST(EmptyEmbeddedBuild) {
        TGraph g;
        g.AddScan();
        g.Add({0}, TStage::JOIN_SCAN_BUILD)->AddTableOps()->MutableReadOlapRange();
        g.Add({1});
        UNIT_ASSERT(g.Prepare({1, 0, 1}));
        g.CheckSuspended({});
    }

    Y_UNIT_TEST(InvalidEmbeddedBuildFallsBack) {
        TGraph g;
        g.AddScan();
        g.Add({0}, TStage::JOIN_SCAN_BUILD); // Missing the local scan.
        g.Add({1}, TStage::JOIN_SCAN_BUILD)->AddTableOps()->MutableReadOlapRange();
        UNIT_ASSERT(!g.Prepare({1, 1, 1}));
        g.CheckSuspended({});
        UNIT_ASSERT(!g.Graph.GetTask(3).Meta.NotifyScanFinished);
    }

    Y_UNIT_TEST(InvalidJoinInputsFallBack) {
        auto check = [](std::initializer_list<ui32> builds, bool duplicateInput = false) {
            TGraph g;
            g.Add();
            g.Add();
            g.Add();
            auto* join = g.Add({0, 1, 2}, TStage::JOIN_BUILD);
            for (ui32 build : builds) {
                join->AddBuildInputIndices(build);
            }
            if (duplicateInput) {
                join->MutableInputs(2)->SetInputIndex(1);
            }
            UNIT_ASSERT(!g.Prepare({1, 1, 1, 1}));
            g.CheckSuspended({});
        };
        check({});
        check({0});
        check({0, 0});
        check({0, 3});
        check({0, 1}, true);
    }

    Y_UNIT_TEST(EmptyPrerequisite) {
        TGraph g;
        g.Add();
        g.Add({0}, TStage::FINAL_AGGREGATION);
        g.Add({1});
        UNIT_ASSERT(g.Prepare({0, 1, 1}));
        g.CheckSuspended({});
    }

    Y_UNIT_TEST_TWIN(WholeGraphFallback, SharedInput) {
        for (auto mode : {TMode::PIPELINED, TMode::LOOKAHEAD}) {
            TGraph g(mode);
            g.AddScan();
            g.Add({0}, TStage::FINAL_AGGREGATION);
            if (SharedInput) {
                g.Add({0, 1}, TStage::JOIN_BUILD)->AddBuildInputIndices(0);
            } else {
                g.Add({1}, TStage::UNSUPPORTED);
            }
            g.Add({2});
            UNIT_ASSERT(!g.Prepare({1, 1, 1, 1}));
            g.CheckSuspended({});
        }
    }

    Y_UNIT_TEST_TWIN(DisabledOrNoBreaker, Enabled) {
        TGraph g(Enabled ? TMode::PIPELINED : TMode::DEFAULT);
        g.Add();
        g.Add({0}, Enabled ? TStage::NONE : TStage::FINAL_AGGREGATION);
        g.Add({1});
        UNIT_ASSERT(!g.Prepare({1, 1, 1}));
        g.CheckSuspended({});
    }
}

} // namespace NKikimr::NKqp
