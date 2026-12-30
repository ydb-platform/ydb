#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/statistics/ut_common/ut_common.h>

#include <ydb/public/api/grpc/ydb_scripting_v1.grpc.pb.h>
#include <ydb/services/workload_manager/events.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

namespace NKikimr::NWorkloadManager {

Y_UNIT_TEST_SUITE(CompactionServerless) {
    // The registry and the scheduler know a serverless database by its domain key and its path.
    // A column shard has to ask for its compaction pool in exactly that database: the pool of any other one is never registered.
    Y_UNIT_TEST(ShouldTrackCompactionPoolByServerlessDatabaseId) {
        NStat::TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            auto* flags = settings.AppConfig->MutableFeatureFlags();
            flags->SetEnableResourcePools(true);
            flags->SetEnableResourcePoolsOnServerless(true);
            flags->SetEnableColumnStore(true);
            flags->SetEnableCompositeConveyorScheduling(true);
            settings.FeatureFlags.MergeFrom(*flags);
            settings.AppConfig->MutableColumnShardConfig()->SetDefaultCompactionResourcePool("maintenance");
        });
        env.GetController()->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        const TString shared = NStat::CreateDatabase(env, "Shared", 1, true);
        const TString database = NStat::CreateServerlessDatabase(env, "Serverless", shared);
        const ui32 nodeIndex = env.GetTenants().List(shared).at(0);
        auto& runtime = *env.GetServer().GetRuntime();
        auto* actorSystem = runtime.GetActorSystem(nodeIndex);

        THashSet<TString> tracked;
        const auto observer = runtime.AddObserver<TEvTrackPool>([&](auto& ev) {
            if (ev->Get()->PoolId == "maintenance") {
                tracked.emplace(ev->Get()->DatabaseId);
            }
        });

        using TScript = NGRpcService::TGrpcRequestOperationCall<Ydb::Scripting::ExecuteYqlRequest, Ydb::Scripting::ExecuteYqlResponse>;
        const auto execute = [&](const TString& query) {
            Ydb::Scripting::ExecuteYqlRequest request;
            request.set_script(query);
            const auto response = runtime.WaitFuture(NRpcService::DoLocalRpc<TScript>(std::move(request), database, Nothing(), actorSystem));
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.operation().DebugString());
        };
        execute("CREATE RESOURCE POOL maintenance WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE = 50)");
        execute("CREATE TABLE ColumnTable (Key Uint64 NOT NULL, PRIMARY KEY (Key)) PARTITION BY HASH(Key) WITH (STORE = COLUMN)");

        TPathId domainKey;
        NStat::ResolvePathId(runtime, database + "/ColumnTable", &domainKey);
        const TString databaseId = TStringBuilder() << domainKey.OwnerId << ':' << domainKey.LocalPathId << ':' << database;

        runtime.WaitFor("the column shard asks to track its compaction pool", [&] {
            return !tracked.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(tracked.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(*tracked.begin(), databaseId);

        // The scheduler of the node gets the policy of the pool for the same database, so the compaction can run in it.
        const auto hasPoolPolicy = [&] {
            using namespace NKqp::NScheduler::NHdrf;
            for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
                const auto& scheduler = runtime.GetAppData(node).KqpComputeScheduler;
                if (scheduler && NStatic::GetPool(NStatic::GetDatabase(scheduler->GetStaticTree(), databaseId), "maintenance")) {
                    return true;
                }
            }
            return false;
        };
        runtime.WaitFor("the scheduler registers the tracked pool", hasPoolPolicy, TDuration::Seconds(30));
    }
}

}   // namespace NKikimr::NWorkloadManager
