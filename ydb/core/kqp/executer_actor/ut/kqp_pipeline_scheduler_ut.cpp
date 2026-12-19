#include <ydb/core/kqp/executer_actor/kqp_pipeline_scheduler.h>
#include <ydb/core/kqp/executer_actor/kqp_tasks_graph.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>

#include <ydb/library/testlib/helpers.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NKqp {
namespace {

using TStage = NKqpProto::TKqpPhyStage;

struct TGraph {
    NKqpProto::TKqpPhyTx Proto;
    NKikimrConfig::TTableServiceConfig Config;
    TVector<IKqpGateway::TPhysicalTxData> Transactions;
    TKqpTasksGraph Graph{"/Root", Transactions, nullptr, Config.GetResourceManager(),
        Config.GetAggregationConfig(), nullptr, {}, nullptr, false};
    TKqpPipelineScheduler Scheduler;

    TGraph() {
        Proto.SetEnablePartialQueryExecution(true);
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

    bool Prepare(std::initializer_list<ui32> counts) {
        Transactions.emplace_back(std::make_shared<TKqpPhyTxHolder>(nullptr, &Proto, nullptr, nullptr), nullptr);
        // Only the result connection is needed, without MiniKQL result type allocation.
        Proto.AddResults()->MutableConnection()->SetStageIndex(Proto.StagesSize() - 1);
        ui32 index = 0;
        for (ui32 count : counts) {
            const NYql::NDq::TStageId id(0, index);
            Graph.AddStageInfo(TStageInfo(id, Proto.GetStages(index).InputsSize(), 1, TStageInfoMeta(Transactions.front())));
            for (ui32 i = 0; i < count; ++i) {
                Graph.AddTask(Graph.GetStageInfo(id));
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
        join->SetBuildInputIndex(BuildLeft ? 0 : 1);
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
        g.Add({0, 1}, TStage::JOIN_BUILD)->SetBuildInputIndex(1);
        g.Add({3, 2}, TStage::JOIN_BUILD)->SetBuildInputIndex(1);
        g.Add({4});
        UNIT_ASSERT(g.Prepare({1, 1, 1, 1, 1, 1}));
        g.CheckSuspended({1, 6});
        UNIT_ASSERT(g.Scheduler.OnTaskFinished(2).empty());
        UNIT_ASSERT_VALUES_EQUAL(g.Scheduler.OnTaskFinished(3).size(), 2);
        UNIT_ASSERT(g.Scheduler.IsReady(1));
        UNIT_ASSERT(g.Scheduler.IsReady(6));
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
        TGraph g;
        g.Add();
        g.Add({0}, TStage::FINAL_AGGREGATION);
        if (SharedInput) {
            g.Add({0, 1}, TStage::JOIN_BUILD)->SetBuildInputIndex(0);
        } else {
            g.Add({1}, TStage::UNSUPPORTED);
        }
        g.Add({2});
        UNIT_ASSERT(!g.Prepare({1, 1, 1, 1}));
        g.CheckSuspended({});
    }

    Y_UNIT_TEST_TWIN(DisabledOrNoBreaker, Enabled) {
        TGraph g;
        g.Proto.SetEnablePartialQueryExecution(Enabled);
        g.Add();
        g.Add({0}, Enabled ? TStage::NONE : TStage::FINAL_AGGREGATION);
        g.Add({1});
        UNIT_ASSERT(!g.Prepare({1, 1, 1}));
        g.CheckSuspended({});
    }
}

} // namespace NKikimr::NKqp
