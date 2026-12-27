#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>
#include <ydb/services/workload_manager/ut/common/workload_service_ut_common.h>

#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>

#include <chrono>
#include <future>

namespace NKikimr::NWorkloadManager {

Y_UNIT_TEST_SUITE(BulkUpsertRpc) {
    Y_UNIT_TEST_TWIN(ShouldRemoveQueuedRequestWhenClientCancels, columnTable) {
        auto ydb = TYdbSetupSettings()
                       .ConcurrentQueryLimit(1)
                       .QueueSize(1)
                       .DatabaseLoadCpuThreshold(90)
                       .QueryCancelAfter(TDuration::Zero())
                       .Create([](Tests::TServerSettings& settings) {
                           settings.FeatureFlags.SetEnableColumnStore(true);
                           settings.FeatureFlags.SetEnableResourcePoolsForBulkUpsert(true);
                           settings.AppConfig->MutableColumnShardConfig()->SetDisabledOnSchemeShard(false);
                       });
        ydb->ExecuteSchemeQuery(
            TStringBuilder() << "CREATE TABLE rows (id Uint64 NOT NULL, PRIMARY KEY (id))" << (columnTable ? " WITH (STORE = COLUMN)" : ""));
        ydb->UpdateNodeCpuInfo(1.0, 1);

        auto stub = Ydb::Table::V1::TableService::NewStub(
            grpc::CreateChannel(TStringBuilder() << "localhost:" << ydb->GetGrpcPort(), grpc::InsecureChannelCredentials()));
        Ydb::Table::BulkUpsertRequest request;
        request.set_table("/Root/rows");
        request.set_pool_id(ydb->GetSettings().PoolId_);
        auto* member = request.mutable_rows()->mutable_type()->mutable_list_type()->mutable_item()->mutable_struct_type()->add_members();
        member->set_name("id");
        member->mutable_type()->set_type_id(Ydb::Type::UINT64);
        request.mutable_rows()->mutable_value()->add_items()->add_items()->set_uint64_value(1);

        grpc::ClientContext context;
        context.AddMetadata("x-ydb-database", "/Root");
        context.AddMetadata("x-ydb-auth-ticket", "user@" BUILTIN_SYSTEM_DOMAIN);
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::minutes(2));
        auto rpc = std::async(std::launch::async, [&] {
            Ydb::Table::BulkUpsertResponse response;
            return stub->BulkUpsert(&context, request, &response);
        });
        ydb->WaitPoolState({ .DelayedRequests = 1, .RunningRequests = 0 });
        context.TryCancel();
        UNIT_ASSERT_VALUES_EQUAL(rpc.get().error_code(), grpc::StatusCode::CANCELLED);
        ydb->WaitPoolState({ .DelayedRequests = 0, .RunningRequests = 0 });
    }
}

}   // namespace NKikimr::NWorkloadManager
