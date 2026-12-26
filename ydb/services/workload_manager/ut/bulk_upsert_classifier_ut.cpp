#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>

#include <ydb/library/testlib/helpers.h>
#include <ydb/services/workload_manager/bulk_upsert_classifier.h>
#include <ydb/services/workload_manager/events.h>
#include <ydb/services/workload_manager/gateway_internal.h>
#include <ydb/services/workload_manager/ut/common/query_classifier_ut_common.h>

namespace NKikimr::NWorkloadManager {
namespace {

TClassifyResult Classify(const TString& poolId, TResourcePoolMapPtr pools = {}, TIntrusiveConstPtr<NACLib::TUserToken> token = {}) {
    return CreateBulkUpsertClassifier(std::move(pools), TEST_DB, TBulkUpsertContext{ .PoolId = poolId, .UserToken = std::move(token) })
        ->Classify();
}

TResourcePoolMapPtr WithPool(TResourcePoolEntry pool, const TString& poolId = "target", const TString& databaseId = TEST_DB) {
    return MakeResourcePoolMap({ { _JoinPath(databaseId, poolId), std::move(pool) } });
}

TIntrusiveConstPtr<NACLib::TUserToken> UserToken() {
    auto token = MakeIntrusive<NACLib::TUserToken>("alice", TVector<NACLib::TSID>{});
    token->SaveSerializationInfo();
    return token;
}

TResourcePoolEntry PrivatePool() {
    auto pool = MakePoolEntry(1);
    pool.SecurityObject.emplace("owner", false);
    return pool;
}

TResolvedPoolId AssertResolved(const TClassifyResult& result, const TString& poolId, bool skipAdmission) {
    UNIT_ASSERT(std::holds_alternative<TResolvedPoolId>(result));
    const auto& resolved = std::get<TResolvedPoolId>(result);
    UNIT_ASSERT_VALUES_EQUAL(resolved.PoolId, poolId);
    UNIT_ASSERT_VALUES_EQUAL(resolved.SkipAdmission, skipAdmission);
    return resolved;
}

struct TBulkGatewayFixture: public NUnitTest::TBaseFixture {
    TTestBasicRuntime Runtime{ 1 };
    NPrivate::TWorkloadManagerGateway Gateway;
    TActorId StateActor;

    void SetUp(NUnitTest::TTestContext&) override {
        TAppPrepare app;
        Runtime.Initialize(app.Unwrap());
        StateActor = Runtime.AllocateEdgeActor();
    }

    void Publish(bool enabled = true, bool serverless = false) {
        NPrivate::TSnapshotPtr snapshot(new NPrivate::TSnapshot());
        snapshot->StateActorId = StateActor;
        snapshot->EnableResourcePools = enabled;
        snapshot->EnableResourcePoolsOnServerless = serverless;
        snapshot->Pools = WithPool(MakePoolEntry(1));
        snapshot->Classifiers = MakeClassifierSnapshot({ MakeClassifierConfig(TEST_DB, "match_all", 1, "target") });
        Gateway.PublishSnapshot(std::move(snapshot));
    }

    IClassifierPtr TryCreate(const TString& databaseId, const TString& poolId = {}) {
        return Runtime.RunCall([&] {
            return Gateway.TryCreateBulkUpsertClassifier(databaseId, TBulkUpsertContext{ .PoolId = poolId });
        });
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(BulkUpsertClassifier) {
    Y_UNIT_TEST(ShouldBypassWhenPoolIdIsEmpty) {
        UNIT_ASSERT(std::holds_alternative<TBypass>(Classify("")));
    }

    Y_UNIT_TEST_F(ShouldIgnoreWhenPoolIdIsEmpty, TBulkGatewayFixture) {
        Publish();
        const auto classifier = TryCreate(TEST_DB);
        UNIT_ASSERT(classifier);
        UNIT_ASSERT(std::holds_alternative<TBypass>(classifier->Classify()));
    }

    Y_UNIT_TEST(ShouldRequireAdmissionForUnknownPool) {
        AssertResolved(Classify("unknown", WithPool(MakePoolEntry())), "unknown", false);
    }

    Y_UNIT_TEST(ShouldReturnNotFoundWithoutDescribePermission) {
        auto pool = PrivatePool();
        pool.SecurityObject->AddAccess(NACLib::EAccessType::Allow, NACLib::SelectRow, "alice");
        const auto result = Classify("target", WithPool(std::move(pool)), UserToken());
        UNIT_ASSERT(std::holds_alternative<TReject>(result));
        UNIT_ASSERT_VALUES_EQUAL(std::get<TReject>(result).Code, Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(ShouldReturnUnauthorizedWithoutSelectPermission) {
        auto pool = PrivatePool();
        pool.SecurityObject->AddAccess(NACLib::EAccessType::Allow, NACLib::DescribeSchema, "alice");
        const auto result = Classify("target", WithPool(std::move(pool)), UserToken());
        UNIT_ASSERT(std::holds_alternative<TReject>(result));
        UNIT_ASSERT_VALUES_EQUAL(std::get<TReject>(result).Code, Ydb::StatusIds::UNAUTHORIZED);
    }

    Y_UNIT_TEST(ShouldResolvePoolWithAclForAnonymousUser) {
        AssertResolved(Classify("target", WithPool(PrivatePool())), "target", false);
    }

    Y_UNIT_TEST_TWIN(ShouldRejectDisabledPool, ZeroCpu) {
        auto pool = MakePoolEntry();
        if (ZeroCpu) {
            pool.Config.TotalCpuLimitPercentPerNode = 0;
        } else {
            pool.Config.ConcurrentQueryLimit = 0;
        }
        const auto result = Classify("target", WithPool(std::move(pool)));
        UNIT_ASSERT(std::holds_alternative<TReject>(result));
        UNIT_ASSERT_VALUES_EQUAL(std::get<TReject>(result).Code, Ydb::StatusIds::PRECONDITION_FAILED);
    }

    Y_UNIT_TEST(ShouldBypassPoolWithoutSettings) {
        UNIT_ASSERT(std::holds_alternative<TBypass>(Classify("target", WithPool(MakePoolEntry()))));
    }

    Y_UNIT_TEST(ShouldSkipAdmissionAndReturnConfigForPoolWithOnlyCaps) {
        auto pool = MakePoolEntry();
        pool.Config.TotalCpuLimitPercentPerNode = 25;
        pool.Config.TotalMemoryLimitPercentPerNode = 40;
        const auto resolved = AssertResolved(Classify("target", WithPool(pool)), "target", true);
        UNIT_ASSERT(resolved.PoolConfig == pool.Config);
    }

    Y_UNIT_TEST(ShouldRequireAdmissionForPoolWithConcurrencyLimit) {
        AssertResolved(Classify("target", WithPool(MakePoolEntry(1))), "target", false);
    }

    Y_UNIT_TEST(ShouldRequireAdmissionForPoolWithOnlyCancelAfter) {
        auto pool = MakePoolEntry();
        pool.Config.QueryCancelAfter = TDuration::Seconds(2);
        AssertResolved(Classify("target", WithPool(std::move(pool))), "target", false);
    }

    Y_UNIT_TEST(ShouldUseSettingsOfExplicitDefaultPool) {
        auto pool = MakePoolEntry();
        pool.Config.TotalCpuLimitPercentPerNode = 25;
        AssertResolved(Classify("default", WithPool(std::move(pool), "default")), "default", true);
    }

    Y_UNIT_TEST(ShouldTreatPoolFromAnotherDatabaseAsUnknown) {
        auto pool = MakePoolEntry();
        // Matching the CPU-limited pool in the other database would skip admission.
        pool.Config.TotalCpuLimitPercentPerNode = 25;
        AssertResolved(Classify("target", WithPool(std::move(pool), "target", "/Root/other")), "target", false);
    }

    Y_UNIT_TEST_F(ShouldCreateClassifierOnlyWhenSnapshotEnablesPoolsForDatabase, TBulkGatewayFixture) {
        const TString serverlessId = "72075186224037888:5:/Root/serverless";
        UNIT_ASSERT(!TryCreate(TEST_DB));
        Publish(false);
        UNIT_ASSERT(!TryCreate(TEST_DB));
        Publish();
        UNIT_ASSERT(!TryCreate(""));
        UNIT_ASSERT(!TryCreate(serverlessId));
        UNIT_ASSERT(TryCreate(TEST_DB));
        Publish(true, true);
        UNIT_ASSERT(TryCreate(serverlessId));
    }

    Y_UNIT_TEST_F(ShouldSubscribeOnlyToMissingExplicitPool, TBulkGatewayFixture) {
        Publish();
        UNIT_ASSERT(TryCreate(TEST_DB));
        UNIT_ASSERT(TryCreate(TEST_DB, "target"));
        UNIT_ASSERT(TryCreate(TEST_DB, "unknown"));

        // The missing pool is sent last. Any subscription for the earlier calls reaches the same mailbox first.
        const auto event = Runtime.GrabEdgeEvent<TEvEnsurePoolSubscribed>(StateActor, TDuration::Seconds(2));
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->PoolId, "unknown");
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->DatabaseId, TEST_DB);
    }
}

}   // namespace NKikimr::NWorkloadManager
