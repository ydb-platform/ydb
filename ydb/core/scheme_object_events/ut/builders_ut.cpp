#include <ydb/core/scheme_object_events/external/coro/scheme_cache/actions.h>
#include <ydb/core/scheme_object_events/external/coro/schemeshard/actions.h>
#include <ydb/core/scheme_object_events/publisher/builders/login_builder.h>
#include <ydb/core/scheme_object_events/publisher/builders/move_table_builder.h>
#include <ydb/core/scheme_object_events/publisher/builders/resource_pool_builder.h>
#include <ydb/core/scheme_object_events/publisher/dispatcher.h>
#include <ydb/core/scheme_object_events/ut_helpers/fake_coro_context.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSchemeObjectEvents {

namespace {

TSchemeTxCompletion MakeResourcePoolCompletion() {
    return TSchemeTxCompletion{
        .SeqNo = 42,
        .TxId = 1001,
        .PlanStep = 500,
        .OperationType = NKikimrSchemeOp::ESchemeOpAlterResourcePool,
        .Target = TSchemeTxPath{
            .PathId = TPathId(72075186224037888ULL, 15),
            .Path = "/Root/.metadata/workload_manager/pools/olap",
            .Version = 3,
        },
        .CreatedAtUs = 1700000000000000ULL,
    };
}

}

Y_UNIT_TEST_SUITE(SchemeObjectEventsBuilders) {

Y_UNIT_TEST(ShouldBuildResourcePoolAlteredWhenDescribeSucceeds) {
    // given
    TFakeCoroContext fakeContext;
    std::optional<NCoro::TSchemeCache::TDescribePath::TRequest> capturedRequest;
    fakeContext.RegisterHandler<NCoro::TSchemeCache::TDescribePath>(
        [&](const NCoro::TSchemeCache::TDescribePath::TRequest& request)
            -> NCoro::TSchemeCache::TDescribePath::TResult
        {
            capturedRequest = request;
            NKikimrSchemeOp::TResourcePoolDescription poolDescription;
            poolDescription.SetName("olap");
            poolDescription.SetVersion(4);
            (*poolDescription.MutableProperties()->MutableProperties())["concurrent_query_limit"] = "20";
            (*poolDescription.MutableProperties()->MutableProperties())["query_cpu_limit_percent_per_node"] = "50";

            return NCoro::TSchemeCache::TDescribePath::TResponse{
                .PathId = request.PathId,
                .Path = request.Path,
                .GeneralVersion = 4,
                .Kind = NSchemeCache::TSchemeCacheNavigate::KindResourcePool,
                .ResourcePool = std::move(poolDescription),
            };
        });

    const auto dispatcher = CreateDefaultPublishDispatcher();
    const TSchemeTxCompletion completion = MakeResourcePoolCompletion();

    // when
    const TBuildResult buildResult = dispatcher->BuildEvent(completion, fakeContext);

    // then
    UNIT_ASSERT(capturedRequest.has_value());
    UNIT_ASSERT_VALUES_EQUAL(capturedRequest->PathId, completion.Target.PathId);
    UNIT_ASSERT_VALUES_EQUAL(capturedRequest->MinVersion, 3u);
    UNIT_ASSERT_VALUES_EQUAL(fakeContext.GetCallCount(), 1u);

    const auto* event = std::get_if<NKikimrSchemeObjectEvents::TEvent>(&buildResult);
    UNIT_ASSERT(event != nullptr);
    UNIT_ASSERT_VALUES_EQUAL(event->GetEventId(), 42u);
    UNIT_ASSERT_VALUES_EQUAL(
        static_cast<int>(event->GetEventType()),
        static_cast<int>(NKikimrSchemeObjectEvents::EVENT_TYPE_RESOURCE_POOL_ALTERED));
    UNIT_ASSERT_VALUES_EQUAL(
        static_cast<int>(event->GetEntity().GetKind()),
        static_cast<int>(NKikimrSchemeObjectEvents::ENTITY_KIND_RESOURCE_POOL));
    UNIT_ASSERT_VALUES_EQUAL(event->GetEntity().GetPath(), completion.Target.Path);
    UNIT_ASSERT_VALUES_EQUAL(event->GetEntity().GetPathOwnerId(), completion.Target.PathId.OwnerId);
    UNIT_ASSERT_VALUES_EQUAL(event->GetEntity().GetLocalPathId(), completion.Target.PathId.LocalPathId);
    UNIT_ASSERT_VALUES_EQUAL(event->GetCreatedTsUs(), completion.CreatedAtUs);
    UNIT_ASSERT_VALUES_EQUAL(event->GetCreatedVersion().GetTxId(), 1001u);
    UNIT_ASSERT_VALUES_EQUAL(event->GetCreatedVersion().GetPlanStep(), 500u);
    UNIT_ASSERT_VALUES_EQUAL(event->GetCreatedVersion().GetObjectVersion(), 4u);
    UNIT_ASSERT_VALUES_EQUAL(event->GetResourcePoolAltered().GetName(), "olap");
    UNIT_ASSERT_VALUES_EQUAL(
        event->GetResourcePoolAltered().GetProperties().at("concurrent_query_limit"),
        "20");
    UNIT_ASSERT_VALUES_EQUAL(
        event->GetResourcePoolAltered().GetProperties().at("query_cpu_limit_percent_per_node"),
        "50");
}

Y_UNIT_TEST(ShouldSkipResourcePoolWhenPathNotFound) {
    // given
    TFakeCoroContext fakeContext;
    fakeContext.RegisterHandler<NCoro::TSchemeCache::TDescribePath>(
        [](const NCoro::TSchemeCache::TDescribePath::TRequest&)
            -> NCoro::TSchemeCache::TDescribePath::TResult
        {
            return TNotFound{.Reason = "already dropped"};
        });

    TResourcePoolBuilder builder;
    const TSchemeTxCompletion completion = MakeResourcePoolCompletion();

    // when
    const TBuildResult buildResult = builder.BuildEvent(completion, fakeContext);

    // then
    const auto* skipped = std::get_if<TSkip>(&buildResult);
    UNIT_ASSERT(skipped != nullptr);
    UNIT_ASSERT_VALUES_EQUAL(skipped->Reason, "already dropped");
}

Y_UNIT_TEST(ShouldReturnTimeoutWhenResourcePoolDescribeTimesOut) {
    // given
    TFakeCoroContext fakeContext;
    fakeContext.RegisterHandler<NCoro::TSchemeCache::TDescribePath>(
        [](const NCoro::TSchemeCache::TDescribePath::TRequest&)
            -> NCoro::TSchemeCache::TDescribePath::TResult
        {
            return TTimeout{.Reason = "deadline exceeded"};
        });

    TResourcePoolBuilder builder;
    const TSchemeTxCompletion completion = MakeResourcePoolCompletion();

    // when
    const TBuildResult buildResult = builder.BuildEvent(completion, fakeContext);

    // then
    const auto* timedOut = std::get_if<TTimeout>(&buildResult);
    UNIT_ASSERT(timedOut != nullptr);
    UNIT_ASSERT_VALUES_EQUAL(timedOut->Reason, "deadline exceeded");
}

Y_UNIT_TEST(ShouldBuildTableMovedWithoutExternalCalls) {
    // given
    TFakeCoroContext fakeContext;
    const auto dispatcher = CreateDefaultPublishDispatcher();
    const TSchemeTxCompletion completion{
        .SeqNo = 77,
        .TxId = 2002,
        .PlanStep = 600,
        .OperationType = NKikimrSchemeOp::ESchemeOpMoveTable,
        .Target = TSchemeTxPath{
            .PathId = TPathId(72075186224037888ULL, 22),
            .Path = "/Root/orders_v2",
            .Version = 2,
        },
        .Source = TSchemeTxPath{
            .PathId = TPathId(72075186224037888ULL, 21),
            .Path = "/Root/orders_v1",
            .Version = 1,
        },
        .CreatedAtUs = 1700000000123456ULL,
    };

    // when
    const TBuildResult buildResult = dispatcher->BuildEvent(completion, fakeContext);

    // then
    UNIT_ASSERT_VALUES_EQUAL(fakeContext.GetCallCount(), 0u);
    const auto* event = std::get_if<NKikimrSchemeObjectEvents::TEvent>(&buildResult);
    UNIT_ASSERT(event != nullptr);
    UNIT_ASSERT_VALUES_EQUAL(event->GetEventId(), 77u);
    UNIT_ASSERT_VALUES_EQUAL(
        static_cast<int>(event->GetEventType()),
        static_cast<int>(NKikimrSchemeObjectEvents::EVENT_TYPE_TABLE_MOVED));
    UNIT_ASSERT_VALUES_EQUAL(event->GetTableMoved().GetSourcePath(), "/Root/orders_v1");
    UNIT_ASSERT_VALUES_EQUAL(event->GetTableMoved().GetTargetPath(), "/Root/orders_v2");
    UNIT_ASSERT_VALUES_EQUAL(event->GetCreatedVersion().GetPlanStep(), 600u);
}

Y_UNIT_TEST(ShouldReturnErrorWhenMoveTableMissingSource) {
    // given
    TFakeCoroContext fakeContext;
    TMoveTableBuilder builder;
    const TSchemeTxCompletion completion{
        .SeqNo = 78,
        .TxId = 2003,
        .OperationType = NKikimrSchemeOp::ESchemeOpMoveTable,
        .Target = TSchemeTxPath{
            .PathId = TPathId(72075186224037888ULL, 22),
            .Path = "/Root/orders_v2",
        },
    };

    // when
    const TBuildResult buildResult = builder.BuildEvent(completion, fakeContext);

    // then
    const auto* error = std::get_if<TError>(&buildResult);
    UNIT_ASSERT(error != nullptr);
    UNIT_ASSERT(!error->Retriable);
}

Y_UNIT_TEST(ShouldBuildLoginAlteredWithSortedUsersWhenListUsersSucceeds) {
    // given
    TFakeCoroContext fakeContext;
    ui64 requestedTabletId = 0;
    fakeContext.RegisterHandler<NCoro::TSchemeShard::TDescribeLogin>(
        [&](const NCoro::TSchemeShard::TDescribeLogin::TRequest& request)
            -> NCoro::TSchemeShard::TDescribeLogin::TResult
        {
            requestedTabletId = request.TabletId;
            return NCoro::TSchemeShard::TDescribeLogin::TResponse{
                .Users = {
                    {
                        .Name = "bob",
                        .IsEnabled = false,
                        .IsLockedOut = true,
                        .PasswordHashes = "hash_bob",
                    },
                    {
                        .Name = "alice",
                        .IsEnabled = true,
                        .IsLockedOut = false,
                        .PasswordHashes = "hash_alice",
                    },
                },
            };
        });

    const auto dispatcher = CreateDefaultPublishDispatcher();
    const TSchemeTxCompletion completion{
        .SeqNo = 99,
        .TxId = 3003,
        .OperationType = NKikimrSchemeOp::ESchemeOpAlterLogin,
        .Target = TSchemeTxPath{
            .PathId = TPathId(72075186224037888ULL, 1),
            .Path = "/Root",
            .Version = 9,
        },
        .CreatedAtUs = 1700000000999999ULL,
    };

    // when
    const TBuildResult buildResult = dispatcher->BuildEvent(completion, fakeContext);

    // then
    UNIT_ASSERT_VALUES_EQUAL(requestedTabletId, 72075186224037888ULL);
    const auto* event = std::get_if<NKikimrSchemeObjectEvents::TEvent>(&buildResult);
    UNIT_ASSERT(event != nullptr);
    UNIT_ASSERT_VALUES_EQUAL(
        static_cast<int>(event->GetEventType()),
        static_cast<int>(NKikimrSchemeObjectEvents::EVENT_TYPE_LOGIN_ALTERED));
    UNIT_ASSERT_VALUES_EQUAL(event->GetLoginAltered().UsersSize(), 2);
    UNIT_ASSERT_VALUES_EQUAL(event->GetLoginAltered().GetUsers(0).GetName(), "alice");
    UNIT_ASSERT(event->GetLoginAltered().GetUsers(0).GetIsEnabled());
    UNIT_ASSERT_VALUES_EQUAL(event->GetLoginAltered().GetUsers(1).GetName(), "bob");
    UNIT_ASSERT(event->GetLoginAltered().GetUsers(1).GetIsLockedOut());
}

Y_UNIT_TEST(ShouldSkipUnregisteredOperationInDispatcher) {
    // given
    TFakeCoroContext fakeContext;
    const auto dispatcher = CreateDefaultPublishDispatcher();
    const TSchemeTxCompletion completion{
        .SeqNo = 100,
        .TxId = 4004,
        .OperationType = NKikimrSchemeOp::ESchemeOpBackup,
    };

    // when
    const TBuildResult buildResult = dispatcher->BuildEvent(completion, fakeContext);

    // then
    UNIT_ASSERT(std::holds_alternative<TSkip>(buildResult));
    UNIT_ASSERT_VALUES_EQUAL(fakeContext.GetCallCount(), 0u);
}

}

}
