#include "common/workload_service_ut_common.h"

#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/datashard/datashard.h>

#include <ydb/public/api/grpc/ydb_scripting_v1.grpc.pb.h>
#include <ydb/services/workload_manager/actors/actors.h>
#include <ydb/services/workload_manager/gateway.h>
#include <ydb/services/workload_manager/tables/table_queries.h>

#include <yql/essentials/public/udf/udf_data_type.h>

#include <limits>

namespace NKikimr::NWorkloadManager {
namespace {

using TBulkUpsertRpc = NGRpcService::TGrpcRequestOperationCall<Ydb::Table::BulkUpsertRequest, Ydb::Table::BulkUpsertResponse>;
using TResponse = NThreading::TFuture<Ydb::Table::BulkUpsertResponse>;
using TDataEvents = NEvents::TDataEvents;

struct TShardPool {
    std::optional<TString> Database;
    std::optional<TString> Pool;
};

struct TUploadOptions {
    bool EnablePools = true;
    bool EnableBulkUpsertPools = true;
    bool FlowControl = false;
    ui32 ColumnShards = 1;
    bool SubscriptionRetries = true;
};

class TUploadFixture {
public:
    TUploadFixture(bool column, TUploadOptions options = {})
        : Column(column)
    {
        Tests::TServerSettings settings(Ports.GetPort());
        settings.SetDomainName("Root").SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableResourcePools(options.EnablePools);
        if (options.EnableBulkUpsertPools) {
            settings.FeatureFlags.SetEnableResourcePoolsForBulkUpsert(true);
        }
        settings.FeatureFlags.SetEnableResourcePoolsCounters(true);
        settings.FeatureFlags.SetEnableCsFlowControl(options.FlowControl);
        settings.FeatureFlags.SetEnableCsOverloadsSubscriptionRetries(options.SubscriptionRetries);
        *settings.AppConfig->MutableFeatureFlags() = settings.FeatureFlags;
        Server = new Tests::TServer(settings);
        NKqp::InitRoot(Server, Runtime().AllocateEdgeActor());
        TStringBuilder ddl;
        ddl << "CREATE TABLE `/Root/uploads` (id Uint64 NOT NULL, PRIMARY KEY (id))";
        if (Column) {
            ddl << " PARTITION BY HASH(id) WITH (STORE=COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT=" << options.ColumnShards << ")";
        }
        Ddl(ddl);

        PlaceObserver = Runtime().AddObserver<TEvPlaceRequestIntoPool>([this](auto& ev) {
            if (ev->Get()->SessionId.StartsWith("bulk-upsert/")) {
                Sessions.push_back(ev->Get()->SessionId);
                Workers.insert(ev->Sender);
            }
        });
        CleanupObserver = Runtime().AddObserver<TEvCleanupRequest>([this](auto& ev) {
            if (ev->Recipient == MakeServiceId(Runtime().GetNodeId()) && ev->Get()->SessionId.StartsWith("bulk-upsert/")) {
                CleanupSessions.push_back(ev->Get()->SessionId);
            }
        });
        RowObserver = Runtime().AddObserver<TEvDataShard::TEvUploadRowsRequest>([this](auto& ev) {
            ObserveWrite(ev->Get()->Record);
        });
        ColumnObserver = Runtime().AddObserver<TDataEvents::TEvWrite>([this](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.OperationsSize() && record.GetOperations(0).GetIsBulk()) {
                UNIT_ASSERT(!record.HasTxId());
                UNIT_ASSERT_VALUES_EQUAL(record.HasSchedulerQueryId(), record.HasPoolId());
                if (record.HasSchedulerQueryId()) {
                    UNIT_ASSERT(record.GetSchedulerQueryId());
                    SchedulerQueryIds.push_back(record.GetSchedulerQueryId());
                }
                ColumnWriters.insert(ev->Sender);
                ObserveWrite(record);
            }
        });
    }

    TTestActorRuntime& Runtime() {
        return *Server->GetRuntime();
    }

    void Ddl(const TString& sql) {
        using TScript = NGRpcService::TGrpcRequestOperationCall<Ydb::Scripting::ExecuteYqlRequest, Ydb::Scripting::ExecuteYqlResponse>;
        Ydb::Scripting::ExecuteYqlRequest request;
        request.set_script(sql);
        auto response =
            Runtime().WaitFuture(NRpcService::DoLocalRpc<TScript>(std::move(request), "/Root", Nothing(), Runtime().GetActorSystem(0)));
        UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.operation().DebugString());
    }

    void CreatePool(const TString& settings = "CONCURRENT_QUERY_LIMIT=1, QUEUE_SIZE=1") {
        Ddl(TStringBuilder() << "CREATE RESOURCE POOL uploads WITH (" << settings << ")");
    }

    void CreatePoolWithDeadline() {
        // QueryCancelAfter is an internal pool setting, unavailable through DDL.
        NResourcePool::TPoolSettings settings;
        settings.ConcurrentQueryLimit = 1;
        settings.QueueSize = 1;
        settings.QueryCancelAfter = TDuration::Seconds(10);
        auto edge = Runtime().AllocateEdgeActor();
        Runtime().Register(CreatePoolCreatorActor(edge, "/Root", "uploads", settings, nullptr, {}));
        auto created = Runtime().GrabEdgeEvent<TEvPrivate::TEvCreatePoolResponse>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(created);
        UNIT_ASSERT_VALUES_EQUAL_C(created->Get()->Status, Ydb::StatusIds::SUCCESS, created->Get()->Issues.ToOneLineString());
    }

    Ydb::Table::BulkUpsertRequest Request(const TString& poolId = "uploads") const {
        Ydb::Table::BulkUpsertRequest request;
        request.set_pool_id(poolId);
        request.set_table("/Root/uploads");
        if (Column) {
            request.mutable_csv_settings()->set_header(true);
            request.set_data("id\n1\n");
        } else {
            auto* rows = request.mutable_rows();
            auto* member = rows->mutable_type()->mutable_list_type()->mutable_item()->mutable_struct_type()->add_members();
            member->set_name("id");
            member->mutable_type()->set_type_id(Ydb::Type::UINT64);
            rows->mutable_value()->add_items()->add_items()->set_uint64_value(1);
        }
        return request;
    }

    TResponse Upload(Ydb::Table::BulkUpsertRequest request, TMaybe<TString> token = Nothing()) {
        return NRpcService::DoLocalRpc<TBulkUpsertRpc>(std::move(request), "/Root", token, Runtime().GetActorSystem(0));
    }

    void Expect(const TResponse& future, Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS) {
        Runtime().WaitFor("BulkUpsert response", [&] {
            return future.HasValue();
        }, TDuration::Minutes(6));
        const auto& operation = future.GetValueSync().operation();
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), status, operation.ShortDebugString());
    }

    void ExpectShardPool(const TString& poolId = {}) const {
        UNIT_ASSERT_C(!Writes.empty(), "no BulkUpsert shard write");
        for (const auto& write : Writes) {
            UNIT_ASSERT_VALUES_EQUAL(write.Database.has_value(), !poolId.empty());
            UNIT_ASSERT_VALUES_EQUAL(write.Pool.has_value(), !poolId.empty());
            if (poolId) {
                UNIT_ASSERT_VALUES_EQUAL(*write.Database, "/Root");
                UNIT_ASSERT_VALUES_EQUAL(*write.Pool, poolId);
            }
        }
    }

    void WaitPool(ui64 running, ui64 delayed) {
        const auto edge = Runtime().AllocateEdgeActor();
        const auto deadline = Runtime().GetCurrentTime() + FUTURE_WAIT_TIMEOUT;
        TPoolStateDescription last;
        while (Runtime().GetCurrentTime() < deadline) {
            Runtime().Register(CreateRefreshPoolStateActor(edge, "/Root", "uploads", TDuration::Zero(), Runtime().GetAppData().Counters));
            const auto response = Runtime().GrabEdgeEvent<TEvPrivate::TEvRefreshPoolStateResponse>(edge, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::SUCCESS, response->Get()->Issues.ToString());
            last = response->Get()->PoolState;
            if (last.RunningRequests == running && last.DelayedRequests == delayed) {
                return;
            }
            Runtime().SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("pool still has " << last.RunningRequests << " running and " << last.DelayedRequests << " delayed requests");
    }

    void ExpectNoCleanup() {
        // The RPC response can reach the caller before the event emitted by Die.
        Runtime().SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(CleanupSessions.empty());
    }

    auto ReplaceMissingPoolReply(Ydb::StatusIds::StatusCode status, NYql::TIssues issues = {}) {
        return Runtime().AddObserver<TEvContinueRequest>([this, status, issues = std::move(issues)](auto& ev) {
            if (!Workers.contains(ev->GetRecipientRewrite()) || ev->Get()->Status != Ydb::StatusIds::NOT_FOUND) {
                return;
            }
            // The real missing-pool reply holds no slot.
            Runtime().Send(
                ev->GetRecipientRewrite(), ev->Sender, new TEvContinueRequest(ev->Get()->QueryId, status, ev->Get()->PoolId, {}, issues));
            ev.Reset();
        });
    }

    void WaitCapsSnapshot() {
        const auto deadline = Runtime().GetCurrentTime() + FUTURE_WAIT_TIMEOUT;
        while (Runtime().GetCurrentTime() < deadline) {
            if (Runtime().RunCall([&] {
                    auto classifier = Runtime().GetAppData().WorkloadManagerGateway->TryCreateBulkUpsertClassifier(
                        "/Root", TBulkUpsertContext{ .PoolId = "uploads" });
                    if (!classifier) {
                        return false;
                    }
                    auto result = classifier->Classify();
                    auto* resolved = std::get_if<TResolvedPoolId>(&result);
                    return resolved && resolved->SkipAdmission;
                })) {
                return;
            }
            Runtime().SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("caps-only pool did not reach gateway snapshot");
    }

    bool Column;
    TVector<TString> Sessions;
    TVector<TString> CleanupSessions;
    THashSet<TActorId> Workers;
    THashSet<TActorId> ColumnWriters;
    TVector<TShardPool> Writes;
    TVector<ui64> SchedulerQueryIds;

private:
    template <class TRecord>
    void ObserveWrite(const TRecord& record) {
        TShardPool write;
        if (record.HasDatabaseId()) {
            write.Database = record.GetDatabaseId();
        }
        if (record.HasPoolId()) {
            write.Pool = record.GetPoolId();
        }
        Writes.push_back(std::move(write));
    }

    TPortManager Ports;
    Tests::TServer::TPtr Server;
    TTestActorRuntime::TEventObserverHolder PlaceObserver;
    TTestActorRuntime::TEventObserverHolder CleanupObserver;
    TTestActorRuntime::TEventObserverHolder RowObserver;
    TTestActorRuntime::TEventObserverHolder ColumnObserver;
};

// Hold the first upload's actual reply at the shard boundary. Pool bookkeeping
// continues to write its own tables while the client occupies the slot.
struct THeldUpload {
    TUploadFixture& Fixture;
    NActors::TBlockEvents<TEvDataShard::TEvUploadRowsResponse> RowReplies;
    NActors::TBlockEvents<TDataEvents::TEvWriteResult> ColumnReplies;
    TResponse First;

    explicit THeldUpload(TUploadFixture& f)
        : Fixture(f)
        , RowReplies(f.Runtime(),
              [&](const auto& ev) {
                  return !f.Column && f.Workers.contains(ev->GetRecipientRewrite());
              })
        , ColumnReplies(f.Runtime(),
              [&](const auto& ev) {
                  return f.Column && f.ColumnWriters.contains(ev->GetRecipientRewrite());
              })
        , First(f.Upload(f.Request()))
    {
        f.Runtime().WaitFor("first shard reply", [&] {
            return !RowReplies.empty() || !ColumnReplies.empty();
        }, FUTURE_WAIT_TIMEOUT);
        f.WaitPool(1, 0);
    }

    void Release() {
        RowReplies.Stop().Unblock();
        ColumnReplies.Stop().Unblock();
        Fixture.Expect(First);
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(BulkUpsertWorkloadManager) {
    Y_UNIT_TEST(ShouldRejectDateOverflowBeforeShardWrite) {
        TUploadFixture f(false);
        f.Ddl("ALTER TABLE `/Root/uploads` ADD COLUMN d Date");
        f.CreatePool();

        auto request = f.Request();
        auto* rows = request.mutable_rows();
        auto* dateMember = rows->mutable_type()->mutable_list_type()->mutable_item()->mutable_struct_type()->add_members();
        dateMember->set_name("d");
        dateMember->mutable_type()->set_type_id(Ydb::Type::DATE);
        auto* date = rows->mutable_value()->mutable_items(0)->add_items();

        date->set_uint32_value(std::numeric_limits<ui16>::max() + 1);
        f.Expect(f.Upload(request), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT(f.Writes.empty());
        f.WaitPool(0, 0);

        date->set_uint32_value(NYql::NUdf::MAX_DATE - 1);
        f.Expect(f.Upload(request));
        date->set_uint32_value(NYql::NUdf::MAX_DATE);
        f.Expect(f.Upload(request), Ydb::StatusIds::BAD_REQUEST);
        date->set_uint32_value(std::numeric_limits<ui16>::min());
        f.Expect(f.Upload(std::move(request)));
        f.ExpectShardPool("uploads");
    }

    Y_UNIT_TEST(ShouldRejectSmallIntegerOverflowBeforeShardWrite) {
        TUploadFixture f(false);
        f.Ddl("ALTER TABLE `/Root/uploads` ADD COLUMN i8 Int8");
        f.Ddl("ALTER TABLE `/Root/uploads` ADD COLUMN u8 Uint8");
        f.Ddl("ALTER TABLE `/Root/uploads` ADD COLUMN i16 Int16");
        f.Ddl("ALTER TABLE `/Root/uploads` ADD COLUMN u16 Uint16");
        f.CreatePool();

        auto request = f.Request();
        auto* rows = request.mutable_rows();
        auto* structType = rows->mutable_type()->mutable_list_type()->mutable_item()->mutable_struct_type();
        auto* i8Member = structType->add_members();
        i8Member->set_name("i8");
        i8Member->mutable_type()->set_type_id(Ydb::Type::INT8);
        auto* u8Member = structType->add_members();
        u8Member->set_name("u8");
        u8Member->mutable_type()->set_type_id(Ydb::Type::UINT8);
        auto* i16Member = structType->add_members();
        i16Member->set_name("i16");
        i16Member->mutable_type()->set_type_id(Ydb::Type::INT16);
        auto* u16Member = structType->add_members();
        u16Member->set_name("u16");
        u16Member->mutable_type()->set_type_id(Ydb::Type::UINT16);
        auto* values = rows->mutable_value()->mutable_items(0);
        auto* i8Value = values->add_items();
        auto* u8Value = values->add_items();
        auto* i16Value = values->add_items();
        auto* u16Value = values->add_items();
        i8Value->set_int32_value(0);
        u8Value->set_uint32_value(0);
        i16Value->set_int32_value(0);
        u16Value->set_uint32_value(0);

        i8Value->set_int32_value(std::numeric_limits<i8>::max() + 1);
        f.Expect(f.Upload(request), Ydb::StatusIds::BAD_REQUEST);
        i8Value->set_int32_value(std::numeric_limits<i8>::min() - 1);
        f.Expect(f.Upload(request), Ydb::StatusIds::BAD_REQUEST);
        i8Value->set_int32_value(0);

        u8Value->set_uint32_value(std::numeric_limits<ui8>::max() + 1);
        f.Expect(f.Upload(request), Ydb::StatusIds::BAD_REQUEST);
        u8Value->set_uint32_value(0);

        i16Value->set_int32_value(std::numeric_limits<i16>::max() + 1);
        f.Expect(f.Upload(request), Ydb::StatusIds::BAD_REQUEST);
        i16Value->set_int32_value(std::numeric_limits<i16>::min() - 1);
        f.Expect(f.Upload(request), Ydb::StatusIds::BAD_REQUEST);
        i16Value->set_int32_value(0);

        u16Value->set_uint32_value(std::numeric_limits<ui16>::max() + 1);
        f.Expect(f.Upload(request), Ydb::StatusIds::BAD_REQUEST);
        u16Value->set_uint32_value(0);
        UNIT_ASSERT(f.Writes.empty());

        i8Value->set_int32_value(std::numeric_limits<i8>::max());
        u8Value->set_uint32_value(std::numeric_limits<ui8>::max());
        i16Value->set_int32_value(std::numeric_limits<i16>::max());
        u16Value->set_uint32_value(std::numeric_limits<ui16>::max());
        f.Expect(f.Upload(request));

        i8Value->set_int32_value(std::numeric_limits<i8>::min());
        i16Value->set_int32_value(std::numeric_limits<i16>::min());
        f.Expect(f.Upload(request));
    }

    Y_UNIT_TEST_TWIN(ShouldBypassWithoutPool, Column) {
        TUploadFixture f(Column);
        f.Expect(f.Upload(f.Request("")));
        UNIT_ASSERT(f.Sessions.empty());
        f.ExpectShardPool();
        f.ExpectNoCleanup();
    }

    Y_UNIT_TEST_TWIN(ShouldBypassMissingPoolWhenBulkUpsertResourcePoolsDisabled, Column) {
        TUploadFixture f(Column, { .EnableBulkUpsertPools = false });
        f.Expect(f.Upload(f.Request("missing")));
        UNIT_ASSERT(f.Sessions.empty());
        f.ExpectShardPool();
        f.ExpectNoCleanup();
    }

    Y_UNIT_TEST_TWIN(ShouldBypassWhenResourcePoolsDisabled, Column) {
        TUploadFixture f(Column, { .EnablePools = false });
        f.Expect(f.Upload(f.Request()));
        UNIT_ASSERT(f.Sessions.empty());
        f.ExpectShardPool();
        f.ExpectNoCleanup();
    }

    Y_UNIT_TEST_TWIN(ShouldRunQueuedUploadAfterSlotReleasedAndRejectOverflow, Column) {
        TUploadFixture f(Column);
        f.CreatePool();
        THeldUpload hold(f);
        auto second = f.Upload(f.Request());
        f.WaitPool(1, 1);
        UNIT_ASSERT(!second.HasValue());
        f.Expect(f.Upload(f.Request()), Ydb::StatusIds::OVERLOADED);
        UNIT_ASSERT(!second.HasValue());
        hold.Release();
        f.Expect(second);
        f.WaitPool(0, 0);
        f.ExpectShardPool("uploads");
        UNIT_ASSERT_VALUES_EQUAL(f.Sessions.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(f.CleanupSessions.size(), 2);
    }

    Y_UNIT_TEST_TWIN(ShouldCleanUpTimedOutQueuedUpload, Column) {
        TUploadFixture f(Column);
        f.CreatePool();
        THeldUpload hold(f);
        auto request = f.Request();
        request.mutable_operation_params()->mutable_operation_timeout()->set_seconds(10);
        auto second = f.Upload(std::move(request));
        f.WaitPool(1, 1);
        f.Expect(second, Ydb::StatusIds::TIMEOUT);
        f.WaitPool(1, 0);
        UNIT_ASSERT_VALUES_EQUAL(f.CleanupSessions.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.CleanupSessions.front(), f.Sessions.back());
        hold.Release();
        f.WaitPool(0, 0);
    }

    Y_UNIT_TEST_TWIN(ShouldSkipKqpCancellationForAdmittedUploadOnPoolDeadline, Column) {
        TUploadFixture f(Column);
        f.CreatePoolWithDeadline();
        THeldUpload hold(f);
        NActors::TBlockEvents<NKqp::TEvKqp::TEvCancelQueryRequest> cancellations(f.Runtime(), [&](const auto& ev) {
            return ev->Get()->Record.GetRequest().GetSessionId() == f.Sessions.front();
        });

        f.WaitPool(0, 0);
        UNIT_ASSERT(!hold.First.HasValue());
        hold.Release();
        UNIT_ASSERT(cancellations.empty());
    }

    Y_UNIT_TEST_TWIN(ShouldCancelQueuedUploadOnPoolDeadline, Column) {
        TUploadFixture f(Column);
        f.CreatePoolWithDeadline();
        THeldUpload hold(f);
        // Keep the older request occupying its slot until the queued request's own deadline.
        NActors::TBlockEvents<TEvPrivate::TEvCancelRequest> firstDeadline(f.Runtime(), [&](const auto& ev) {
            return ev->Get()->SessionId == f.Sessions.front();
        });
        auto second = f.Upload(f.Request());
        f.WaitPool(1, 1);
        f.Expect(second, Ydb::StatusIds::CANCELLED);
        f.WaitPool(1, 0);
        f.ExpectNoCleanup();
        hold.Release();
        f.WaitPool(0, 0);
        firstDeadline.Stop().Unblock();
    }

    Y_UNIT_TEST_TWIN(ShouldRejectMissingPoolWithoutCleanup, Column) {
        TUploadFixture f(Column);
        f.Expect(f.Upload(f.Request("missing")), Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(f.Sessions.size(), 1);
        UNIT_ASSERT(f.Writes.empty());
        f.ExpectNoCleanup();
    }

    // A user without UpdateRow must never take a place in the pool.
    Y_UNIT_TEST_TWIN(ShouldRejectBeforePlacement, Column) {
        TUploadFixture f(Column);
        f.CreatePool();
        f.Ddl("GRANT DESCRIBE SCHEMA, SELECT ROW ON `/Root/.metadata/workload_manager/pools/uploads` TO `writer@test`");
        NACLib::TUserToken token("writer@test", TVector<NACLib::TSID>{});
        token.SaveSerializationInfo();

        f.Expect(f.Upload(f.Request(), token.GetSerializedToken()), Ydb::StatusIds::UNAUTHORIZED);
        UNIT_ASSERT(f.Sessions.empty());
        UNIT_ASSERT(f.Writes.empty());
        f.ExpectNoCleanup();
    }

    // Revoking UpdateRow while the upload waits must prevent the shard write.
    Y_UNIT_TEST_TWIN(ShouldRejectAfterWriteAccessRevoked, Column) {
        TUploadFixture f(Column);
        f.CreatePool();
        f.Ddl("GRANT DESCRIBE SCHEMA, SELECT ROW ON `/Root/.metadata/workload_manager/pools/uploads` TO `writer@test`");
        f.Ddl("GRANT UPDATE ROW ON `/Root/uploads` TO `writer@test`");
        NACLib::TUserToken token("writer@test", TVector<NACLib::TSID>{});
        token.SaveSerializationInfo();

        THeldUpload hold(f);
        auto queued = f.Upload(f.Request(), token.GetSerializedToken());
        f.WaitPool(1, 1);
        f.Writes.clear();
        f.Ddl("REVOKE UPDATE ROW ON `/Root/uploads` FROM `writer@test`");
        f.Expect(f.Upload(f.Request(""), token.GetSerializedToken()), Ydb::StatusIds::UNAUTHORIZED);

        hold.Release();
        f.Expect(queued, Ydb::StatusIds::UNAUTHORIZED);
        f.WaitPool(0, 0);
        UNIT_ASSERT(f.Writes.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Sessions.size(), 2);
    }

    Y_UNIT_TEST_TWIN(ShouldRejectPoolWithoutSelectPermission, Column) {
        TUploadFixture f(Column);
        f.CreatePool();
        f.Ddl("GRANT UPDATE ROW ON `/Root/uploads` TO `reader@test`");
        f.Ddl("GRANT DESCRIBE SCHEMA ON `/Root/.metadata/workload_manager/pools/uploads` TO `reader@test`");
        NACLib::TUserToken token("reader@test", TVector<NACLib::TSID>{});
        token.SaveSerializationInfo();
        f.Expect(f.Upload(f.Request(""), token.GetSerializedToken()));
        f.ExpectShardPool();
        f.Writes.clear();
        f.Expect(f.Upload(f.Request(), token.GetSerializedToken()), Ydb::StatusIds::UNAUTHORIZED);
        UNIT_ASSERT(f.Writes.empty());
        f.ExpectNoCleanup();
    }

    Y_UNIT_TEST_TWIN(ShouldPassCapsOnlyPoolToShardWithoutAdmission, Column) {
        TUploadFixture f(Column);
        f.CreatePool("TOTAL_CPU_LIMIT_PERCENT_PER_NODE=20");
        f.WaitCapsSnapshot();
        f.Expect(f.Upload(f.Request()));
        UNIT_ASSERT(f.Sessions.empty());
        f.ExpectShardPool("uploads");
        f.ExpectNoCleanup();
    }

    Y_UNIT_TEST_TWIN(ShouldRejectDiskFullAdmissionReply, Column) {
        TUploadFixture f(Column);
        NYql::TIssue issue("disk quota exceeded");
        issue.SetCode(NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED, NYql::TSeverityIds::S_ERROR);
        auto replace = f.ReplaceMissingPoolReply(Ydb::StatusIds::UNAVAILABLE, { issue });
        auto response = f.Upload(f.Request("missing"));
        f.Expect(response, Ydb::StatusIds::UNAVAILABLE);
        const auto& operation = response.GetValueSync().operation();
        UNIT_ASSERT_VALUES_EQUAL(operation.issues_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(operation.issues(0).issue_code(), issue.GetCode());
        f.ExpectNoCleanup();
    }

    Y_UNIT_TEST_TWIN(ShouldContinueWithoutPoolWhenAdmissionIsUnsupported, Column) {
        TUploadFixture f(Column);
        auto replace = f.ReplaceMissingPoolReply(Ydb::StatusIds::UNSUPPORTED);
        f.Expect(f.Upload(f.Request("missing")));
        UNIT_ASSERT_VALUES_EQUAL(f.Sessions.size(), 1);
        f.ExpectShardPool();
        f.ExpectNoCleanup();
    }

    Y_UNIT_TEST_TWIN(ShouldContinueWhenPlacementIsUndelivered, Column) {
        TUploadFixture f(Column);
        auto& runtime = f.Runtime();
        runtime.Send(MakeServiceId(runtime.GetNodeId()), runtime.AllocateEdgeActor(), new TEvents::TEvPoison());
        runtime.SimulateSleep(TDuration::Seconds(1));
        const auto cleanupReceiver = runtime.AllocateEdgeActor();
        bool undelivered = false;
        // Undelivered placement never gets dispatched at the service. Observe its
        // source type at the worker instead of depending on service-side delivery.
        auto failedPlacement = runtime.AddObserver<TEvents::TEvUndelivered>([&](auto& ev) {
            if (ev->Get()->SourceType == TEvPlaceRequestIntoPool::EventType) {
                runtime.RegisterService(MakeServiceId(runtime.GetNodeId()), cleanupReceiver);
                undelivered = true;
            }
        });
        f.Expect(f.Upload(f.Request()));
        UNIT_ASSERT(undelivered);
        f.ExpectShardPool();
        f.ExpectNoCleanup();
    }

    Y_UNIT_TEST_TWIN(ShouldReleaseAdmissionAfterPayloadError, Column) {
        TUploadFixture f(Column);
        f.CreatePool();
        auto request = f.Request();
        request.clear_rows();
        request.mutable_csv_settings()->set_header(true);
        request.set_data("id\ninvalid-uint64\n");
        f.Expect(f.Upload(std::move(request)), Ydb::StatusIds::BAD_REQUEST);
        f.Runtime().WaitFor("cleanup after CSV parse failure", [&] {
            return !f.CleanupSessions.empty();
        }, FUTURE_WAIT_TIMEOUT);
        f.WaitPool(0, 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Sessions.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Sessions.front(), f.CleanupSessions.front());
        UNIT_ASSERT(f.Writes.empty());
    }

    Y_UNIT_TEST_TWIN(ShouldRejectInvalidTargetBeforePlacement, Column) {
        TUploadFixture f(Column);
        for (const auto* path : { "/Root/missing", "/Root/.sys/partition_stats" }) {
            auto request = f.Request();
            request.set_table(path);
            f.Expect(f.Upload(std::move(request)), Ydb::StatusIds::SCHEME_ERROR);
        }
        UNIT_ASSERT(f.Sessions.empty());
        UNIT_ASSERT(f.Writes.empty());
    }

    Y_UNIT_TEST_TWIN(ShouldOmitDefaultPoolAtShard, Column) {
        TUploadFixture f(Column);
        f.Expect(f.Upload(f.Request("default")));
        f.ExpectShardPool();
    }

    Y_UNIT_TEST(ShouldPreservePoolOnDataShardRetry) {
        TUploadFixture f(false);
        f.CreatePool();
        bool retry = false;
        auto observer = f.Runtime().AddObserver<TEvDataShard::TEvUploadRowsResponse>([&](auto& ev) {
            if (!retry && f.Workers.contains(ev->GetRecipientRewrite())) {
                auto& record = ev->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), static_cast<ui32>(NKikimrTxDataShard::TError::OK));
                record.SetStatus(NKikimrTxDataShard::TError::WRONG_SHARD_STATE);
                record.ClearOverloadSubscribed();
                retry = true;
            }
        });
        f.Expect(f.Upload(f.Request()));
        UNIT_ASSERT(retry);
        UNIT_ASSERT_VALUES_EQUAL(f.Writes.size(), 2);
        f.ExpectShardPool("uploads");
    }

    Y_UNIT_TEST_TWIN(ShouldShareSchedulerQueryIdAcrossColumnShards, FlowControl) {
        TUploadFixture f(true, { .FlowControl = FlowControl, .ColumnShards = 2 });
        f.CreatePool("TOTAL_CPU_LIMIT_PERCENT_PER_NODE=50");
        f.WaitCapsSnapshot();
        for (ui64 batch = 0; batch < 2; ++batch) {
            auto request = f.Request();
            TStringBuilder data;
            data << "id\n";
            for (ui64 i = 0; i < 128; ++i) {
                data << batch * 128 + i << "\n";
            }
            request.set_data(TString(data));
            f.Expect(f.Upload(std::move(request)));
            UNIT_ASSERT_VALUES_EQUAL(f.SchedulerQueryIds.size(), (batch + 1) * 2);
            UNIT_ASSERT_VALUES_EQUAL(f.SchedulerQueryIds[batch * 2], f.SchedulerQueryIds[batch * 2 + 1]);
        }
        UNIT_ASSERT(f.SchedulerQueryIds.front() != f.SchedulerQueryIds.back());
        f.ExpectShardPool("uploads");
    }

    Y_UNIT_TEST_TWIN(ShouldPreserveSchedulerQueryIdOnColumnShardRetry, FlowControl) {
        TUploadFixture f(true, { .FlowControl = FlowControl, .SubscriptionRetries = false });
        f.CreatePool();
        bool retry = false;
        auto observer = f.Runtime().AddObserver<TDataEvents::TEvWriteResult>([&](auto& ev) {
            if (!retry && f.ColumnWriters.contains(ev->GetRecipientRewrite())) {
                auto& record = ev->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
                record.SetStatus(NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
                retry = true;
            }
        });
        f.Expect(f.Upload(f.Request()));
        UNIT_ASSERT(retry);
        UNIT_ASSERT_VALUES_EQUAL(f.SchedulerQueryIds.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(f.SchedulerQueryIds.front(), f.SchedulerQueryIds.back());
    }

    Y_UNIT_TEST_TWIN(ShouldPassAdmittedPoolToColumnShard, FlowControl) {
        TUploadFixture f(true, { .FlowControl = FlowControl });
        f.CreatePool();
        f.Expect(f.Upload(f.Request()));
        UNIT_ASSERT_VALUES_EQUAL(f.Sessions.size(), 1);
        f.ExpectShardPool("uploads");
    }
}

}   // namespace NKikimr::NWorkloadManager
