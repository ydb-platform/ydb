#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/statistics/ut_common/ut_common.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/datashard/datashard.h>

#include <ydb/public/api/grpc/ydb_scripting_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/string/builder.h>

namespace NKikimr::NWorkloadManager {

Y_UNIT_TEST_SUITE(BulkUpsertServerless) {
    Y_UNIT_TEST(ShouldPassServerlessDatabaseIdToBothShardKinds) {
        NStat::TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            auto* flags = settings.AppConfig->MutableFeatureFlags();
            flags->SetEnableResourcePools(true);
            flags->SetEnableResourcePoolsForBulkUpsert(true);
            flags->SetEnableResourcePoolsOnServerless(true);
            flags->SetEnableColumnStore(true);
            settings.FeatureFlags.MergeFrom(*flags);
        });
        const TString shared = NStat::CreateDatabase(env, "Shared", 1, true);
        const TString database = NStat::CreateServerlessDatabase(env, "Serverless", shared);
        const ui32 nodeIndex = env.GetTenants().List(shared).at(0);
        auto& runtime = *env.GetServer().GetRuntime();
        auto* actorSystem = runtime.GetActorSystem(nodeIndex);

        using TScript = NGRpcService::TGrpcRequestOperationCall<Ydb::Scripting::ExecuteYqlRequest, Ydb::Scripting::ExecuteYqlResponse>;
        auto execute = [&](const TString& query) {
            Ydb::Scripting::ExecuteYqlRequest request;
            request.set_script(query);
            auto response = runtime.WaitFuture(NRpcService::DoLocalRpc<TScript>(std::move(request), database, Nothing(), actorSystem));
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.operation().DebugString());
        };
        execute("CREATE RESOURCE POOL bulk_pool WITH (CONCURRENT_QUERY_LIMIT = 1)");
        execute("CREATE TABLE RowTable (Key Uint64 NOT NULL, PRIMARY KEY (Key))");
        execute("CREATE TABLE ColumnTable (Key Uint64 NOT NULL, PRIMARY KEY (Key)) PARTITION BY HASH(Key) WITH (STORE = COLUMN)");

        const TString rowPath = database + "/RowTable";
        const TString columnPath = database + "/ColumnTable";
        TPathId domainKey;
        const auto rowId = NStat::ResolvePathId(runtime, rowPath, &domainKey);
        const auto columnId = NStat::ResolvePathId(runtime, columnPath);
        const TString expectedDatabaseId = TStringBuilder() << domainKey.OwnerId << ':' << domainKey.LocalPathId << ':' << database;

        bool sawRowWrite = false;
        auto rowObserver = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTableId() == rowId.LocalPathId) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetDatabaseId(), expectedDatabaseId);
                UNIT_ASSERT_VALUES_EQUAL(record.GetPoolId(), "bulk_pool");
                sawRowWrite = true;
            }
        });
        bool sawColumnWrite = false;
        auto columnObserver = runtime.AddObserver<NEvents::TDataEvents::TEvWrite>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            for (const auto& operation : record.GetOperations()) {
                if (operation.GetIsBulk() && operation.GetTableId().GetTableId() == columnId.LocalPathId) {
                    UNIT_ASSERT_VALUES_EQUAL(record.GetDatabaseId(), expectedDatabaseId);
                    UNIT_ASSERT_VALUES_EQUAL(record.GetPoolId(), "bulk_pool");
                    sawColumnWrite = true;
                }
            }
        });

        using TBulkUpsert = NGRpcService::TGrpcRequestOperationCall<Ydb::Table::BulkUpsertRequest, Ydb::Table::BulkUpsertResponse>;
        for (const auto& path : { rowPath, columnPath }) {
            Ydb::Table::BulkUpsertRequest request;
            request.set_table(path);
            request.set_pool_id("bulk_pool");
            request.mutable_csv_settings()->set_header(true);
            request.set_data("Key\n1\n");
            auto response = runtime.WaitFuture(NRpcService::DoLocalRpc<TBulkUpsert>(std::move(request), database, Nothing(), actorSystem));
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.operation().DebugString());
        }
        UNIT_ASSERT(sawRowWrite);
        UNIT_ASSERT(sawColumnWrite);
    }
}

}   // namespace NKikimr::NWorkloadManager
