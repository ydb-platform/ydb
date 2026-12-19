#include <ydb/core/kqp/executer_actor/kqp_planner.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash_set.h>
#include <util/generic/size_literals.h>
#include <util/generic/scope.h>
#include <util/generic/vector.h>
#include <util/generic/ylimits.h>

namespace NKikimr::NKqp {
namespace {

void FillRequest(TEvKqpNode::TEvStartKqpTasksRequest& request, ui32 taskCount, ui32 payloadSize) {
    request.Record.SetTxId(1);
    request.Record.SetDatabase("/Root");
    for (ui32 i = 0; i < taskCount; ++i) {
        auto* task = request.Record.AddTasks();
        task->SetId(10 + i);
        (*task->MutableTaskParams())["payload"] = TString(payloadSize, 'x');
    }
}

ui32 FreshSerializedSize(const NKikimrKqp::TEvStartKqpTasksRequest& record) {
    TEvKqpNode::TEvStartKqpTasksRequest fresh;
    fresh.Record.CopyFrom(record);
    return fresh.CalculateSerializedSize();
}

} // namespace

Y_UNIT_TEST_SUITE(KqpStartRequestSize) {

    Y_UNIT_TEST(OnePassMatchesWireSizeAndIsReused) {
        TEvKqpNode::TEvStartKqpTasksRequest request;
        FillRequest(request, 3, 4096);
        const ui32 measured = request.CalculateSerializedSize();
        UNIT_ASSERT_VALUES_EQUAL(measured, FreshSerializedSize(request.Record));

        // The second call must not walk the tasks again: the value stays at the
        // first measurement even if the record grows afterwards.
        (*request.Record.MutableTasks(0)->MutableTaskParams())["payload"] = TString(8192, 'y');
        UNIT_ASSERT_VALUES_EQUAL(request.CalculateSerializedSize(), measured);
        UNIT_ASSERT(FreshSerializedSize(request.Record) > measured);

        for (const auto& task : request.Record.GetTasks()) {
            NYql::NDqProto::TDqTask copy;
            copy.CopyFrom(task);
            // Cached during the first measurement, before the mutation above.
            // Task 0 was mutated, so only the untouched tasks still match.
            if (task.GetId() != 10) {
                UNIT_ASSERT_VALUES_EQUAL(task.GetCachedSize(), copy.ByteSize());
            }
        }
    }

    Y_UNIT_TEST(AggregateOverLimitFailsWithoutFailingASingleTask) {
        TEvKqpNode::TEvStartKqpTasksRequest request;
        FillRequest(request, 4, 2048);
        const ui32 wire = FreshSerializedSize(request.Record);
        UNIT_ASSERT(wire > 2048u);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(wire), request.Record.ByteSizeLong());

        const auto withinTasks = CheckStartRequestSize(request, true, wire, wire);
        UNIT_ASSERT(!withinTasks.TaskLimitExceeded);
        UNIT_ASSERT(!withinTasks.InterconnectLimitExceeded);
        UNIT_ASSERT_VALUES_EQUAL(withinTasks.SerializedSize, static_cast<ui64>(wire));
        UNIT_ASSERT_VALUES_EQUAL(request.CalculateSerializedSize(), wire);

        TEvKqpNode::TEvStartKqpTasksRequest again;
        FillRequest(again, 4, 2048);
        const auto over = CheckStartRequestSize(again, true, wire, wire - 1);
        UNIT_ASSERT(!over.TaskLimitExceeded);
        UNIT_ASSERT(over.InterconnectLimitExceeded);
        UNIT_ASSERT_VALUES_EQUAL(over.SerializedSize, wire);
        UNIT_ASSERT(over.LargestTaskSize > 0);
        UNIT_ASSERT(over.LargestTaskSize <= wire);
    }

    Y_UNIT_TEST(LocalDeliveryIgnoresInterconnectLimit) {
        TEvKqpNode::TEvStartKqpTasksRequest request;
        FillRequest(request, 2, 1024);
        const auto check = CheckStartRequestSize(request, false, 48_MB, 1);
        UNIT_ASSERT(!check.TaskLimitExceeded);
        UNIT_ASSERT(!check.InterconnectLimitExceeded);
        UNIT_ASSERT(check.SerializedSize > 1);
    }

    Y_UNIT_TEST(SingleTaskOverLimitKeepsProgramSizeError) {
        TEvKqpNode::TEvStartKqpTasksRequest request;
        FillRequest(request, 2, 3000);
        const auto check = CheckStartRequestSize(request, true, 100, Max<ui64>());
        UNIT_ASSERT(check.TaskLimitExceeded);
        UNIT_ASSERT(!check.InterconnectLimitExceeded);
        UNIT_ASSERT_VALUES_EQUAL(check.OffendingTaskId, 10u);
        UNIT_ASSERT(check.OffendingTaskSize > 100);
    }

    Y_UNIT_TEST(ExhaustedRetriesReserveEachFallbackNode) {
        const THashSet<ui32> planned = {1, 2};
        const TVector<ui32> remoteThenLocal = {3, 4};
        THashSet<ui32> tracked = planned;

        auto first = SelectKqpStartRequestNode(0, 0, 1, remoteThenLocal, tracked);
        UNIT_ASSERT(first);
        UNIT_ASSERT_VALUES_EQUAL(*first, 3u);
        tracked.insert(*first);

        auto second = SelectKqpStartRequestNode(0, 0, 2, remoteThenLocal, tracked);
        UNIT_ASSERT(second);
        UNIT_ASSERT_VALUES_EQUAL(*second, 4u);

        const TVector<ui32> localThenRemote = {4, 3};
        tracked = planned;
        first = SelectKqpStartRequestNode(0, 0, 1, localThenRemote, tracked);
        UNIT_ASSERT(first);
        UNIT_ASSERT_VALUES_EQUAL(*first, 4u);
        tracked.insert(*first);
        second = SelectKqpStartRequestNode(0, 0, 2, localThenRemote, tracked);
        UNIT_ASSERT(second);
        UNIT_ASSERT_VALUES_EQUAL(*second, 3u);

        // Without reserving the first fallback, both requests would pick node 3.
        const auto unreserved = SelectKqpStartRequestNode(0, 0, 2, remoteThenLocal, planned);
        UNIT_ASSERT(unreserved);
        UNIT_ASSERT_VALUES_EQUAL(*unreserved, 3u);

        const auto normal = SelectKqpStartRequestNode(0, 10, 2, remoteThenLocal, planned);
        UNIT_ASSERT(normal);
        UNIT_ASSERT_VALUES_EQUAL(*normal, 2u);
    }

    Y_UNIT_TEST(TestLimitRestoresToInterconnectMaximum) {
        const ui64 saved = GetMaxSerializedStartRequestSize();
        Y_DEFER {
            SetMaxSerializedStartRequestSizeForTest(saved);
        };
        UNIT_ASSERT_VALUES_EQUAL(saved, static_cast<ui64>(NActors::EventMaxByteSize));
        SetMaxSerializedStartRequestSizeForTest(32);
        UNIT_ASSERT_VALUES_EQUAL(GetMaxSerializedStartRequestSize(), 32u);
    }

} // Y_UNIT_TEST_SUITE

} // namespace NKikimr::NKqp
