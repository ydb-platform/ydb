#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <ydb/core/base/table_index.h>
#include <ydb/core/metering/metering.h>
#include <ydb/core/protos/counters_schemeshard.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/actors/wait_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <ydb/core/tx/scheme_board/events_schemeshard.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/tx/schemeshard/schemeshard_billing_helpers.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/tx_allocator_client/actor_client.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/mon_helpers.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/library/aclib/aclib.h>

#include <util/generic/algorithm.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

static void WriteRows(TTestActorRuntime& runtime, ui64 tabletId, ui32 key, ui32 index) {
    TString writeQuery = Sprintf(R"(
        (
            (let keyNull   '( '('key   (Null) ) ) )
            (let row0   '( '('index (Uint32 '%u ) )  '('value (Utf8 'aaaa) ) ) )
            (let key0   '( '('key   (Uint32 '%u ) ) ) )
            (let row0   '( '('index (Uint32 '%u ) )  '('value (Utf8 'aaaa) ) ) )
            (let key1   '( '('key   (Uint32 '%u ) ) ) )
            (let row1   '( '('index (Uint32 '%u ) )  '('value (Utf8 'aaaa) ) ) )
            (let key2   '( '('key   (Uint32 '%u ) ) ) )
            (let row2   '( '('index (Uint32 '%u ) )  '('value (Utf8 'aaaa) ) ) )
            (let key3   '( '('key   (Uint32 '%u ) ) ) )
            (let row3   '( '('index (Uint32 '%u ) )  '('value (Utf8 'aaaa) ) ) )
            (let key4   '( '('key   (Uint32 '%u ) ) ) )
            (let row4   '( '('index (Uint32 '%u ) )  '('value (Utf8 'aaaa) ) ) )
            (let key5   '( '('key   (Uint32 '%u ) ) ) )
            (let row5   '( '('index (Uint32 '%u ) )  '('value (Utf8 'aaaa) ) ) )
            (let key6   '( '('key   (Uint32 '%u ) ) ) )
            (let row6   '( '('index (Uint32 '%u ) )  '('value (Utf8 'aaaa) ) ) )
            (let key7   '( '('key   (Uint32 '%u ) ) ) )
            (let row7   '( '('index (Uint32 '%u ) )  '('value (Utf8 'aaaa) ) ) )
            (let key8   '( '('key   (Uint32 '%u ) ) ) )
            (let row8   '( '('index (Uint32 '%u ) )  '('value (Utf8 'aaaa) ) ) )
            (let key9   '( '('key   (Uint32 '%u ) ) ) )
            (let row9   '( '('index (Uint32 '%u ) )  '('value (Utf8 'aaaa) ) ) )

            (return (AsList
                        (UpdateRow '__user__Table keyNull row0)
                        (UpdateRow '__user__Table key0 row0)
                        (UpdateRow '__user__Table key1 row1)
                        (UpdateRow '__user__Table key2 row2)
                        (UpdateRow '__user__Table key3 row3)
                        (UpdateRow '__user__Table key4 row4)
                        (UpdateRow '__user__Table key5 row5)
                        (UpdateRow '__user__Table key6 row6)
                        (UpdateRow '__user__Table key7 row7)
                        (UpdateRow '__user__Table key8 row8)
                        (UpdateRow '__user__Table key9 row9)
                     )
            )
        )
    )",
         1000*index + 0,
         1000*key + 0, 1000*index + 0,
         1000*key + 1, 1000*index + 1,
         1000*key + 2, 1000*index + 2,
         1000*key + 3, 1000*index + 3,
         1000*key + 4, 1000*index + 4,
         1000*key + 5, 1000*index + 5,
         1000*key + 6, 1000*index + 6,
         1000*key + 7, 1000*index + 7,
         1000*key + 8, 1000*index + 8,
         1000*key + 9, 1000*index + 9);

    NKikimrMiniKQL::TResult result;
    TString err;
    NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, writeQuery, result, err);
    UNIT_ASSERT_VALUES_EQUAL(err, "");
    UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::EReplyStatus::OK);
}

Y_UNIT_TEST_SUITE(IndexBuildTest) {
    Y_UNIT_TEST(ShadowDataNotAllowedByDefault) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "IndexTable"
              Columns { Name: "index"   Type: "Uint32" }
              Columns { Name: "key"     Type: "Uint32" }
              KeyColumnNames: ["index", "key"]
              PartitionConfig {
                  CompactionPolicy {
                      KeepEraseMarkers: true
                  }
                  ShadowData: true
              }
        )", {NKikimrScheme::StatusInvalidParameter});
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "IndexTable"
              Columns { Name: "index"   Type: "Uint32" }
              Columns { Name: "key"     Type: "Uint32" }
              KeyColumnNames: ["index", "key"]
              PartitionConfig {
                  CompactionPolicy {
                      KeepEraseMarkers: true
                  }
                  ShadowData: false
              }
        )", {NKikimrScheme::StatusInvalidParameter});
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "IndexTable"
              Columns { Name: "index"   Type: "Uint32" }
              Columns { Name: "key"     Type: "Uint32" }
              KeyColumnNames: ["index", "key"]
              PartitionConfig {
                  CompactionPolicy {
                      KeepEraseMarkers: true
                  }
              }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "IndexTable"
              PartitionConfig {
                  ShadowData: false
              }
        )", {NKikimrScheme::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "IndexTable"
              PartitionConfig {
                  ShadowData: true
              }
        )", {NKikimrScheme::StatusInvalidParameter});
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "CopyTable"
              CopyFromTable: "/MyRoot/IndexTable"
              PartitionConfig {
                  ShadowData: true
              }
        )", {NKikimrScheme::StatusInvalidParameter});
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "CopyTable"
              CopyFromTable: "/MyRoot/IndexTable"
              PartitionConfig {
                  ShadowData: false
              }
        )", {NKikimrScheme::StatusInvalidParameter});
    }

    Y_UNIT_TEST(ShadowDataEdgeCases) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // Allow manipulating shadow data using normal schemeshard operations
        runtime.GetAppData().AllowShadowDataInSchemeShardForTests = true;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "IndexTable"
              Columns { Name: "index"   Type: "Uint32" }
              Columns { Name: "key"     Type: "Uint32" }
              KeyColumnNames: ["index", "key"]
              PartitionConfig {
                  CompactionPolicy {
                      KeepEraseMarkers: true
                  }
                  ShadowData: true
              }
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "CopyTable"
              CopyFromTable: "/MyRoot/IndexTable"
        )", {NKikimrScheme::StatusPreconditionFailed});

        // This is basically a no-op alter, not filtered at the moment
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "IndexTable"
              PartitionConfig {
                  ShadowData: true
              }
        )");
        env.TestWaitNotification(runtime, txId);

        // This removes shadow data, should be allowed
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "IndexTable"
              PartitionConfig {
                  ShadowData: false
              }
        )");
        env.TestWaitNotification(runtime, txId);

        // Shadow data cannot be re-enabled
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "IndexTable"
              PartitionConfig {
                  ShadowData: true
              }
        )", {NKikimrScheme::StatusInvalidParameter});

        // This is basically a no-op alter, not filtered at the moment
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "IndexTable"
              PartitionConfig {
                  ShadowData: false
              }
        )");
        env.TestWaitNotification(runtime, txId);

        // Copy should work after shadow data is disabled
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "CopyTable1"
              CopyFromTable: "/MyRoot/IndexTable"
        )");
        env.TestWaitNotification(runtime, txId);

        // Should we prohibit creation of shadow data in a copy?
        // Technically it's safe, even if not backwards compatible.
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "CopyTable2"
              CopyFromTable: "/MyRoot/IndexTable"
              PartitionConfig {
                  ShadowData: true
              }
        )");
        env.TestWaitNotification(runtime, txId);

        // This should remove shadow data correctly
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "CopyTable2"
              PartitionConfig {
                  ShadowData: false
              }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(Metering_Documentation_Formula) {
        for (ui64 dataSizeMB : {1500, 500, 100, 0}) {
            const ui64 rowCount = 500'000;

            TMeteringStats stats;
            stats.SetReadRows(rowCount);
            stats.SetReadBytes(dataSizeMB * 1_MB);
            stats.SetUploadRows(rowCount);
            stats.SetUploadBytes(dataSizeMB * 1_MB);

            TString explain;
            const ui64 result = TRUCalculator::Calculate(stats, explain);

            // Note: in case of any cost changes, documentation is needed to be updated correspondingly.
            // https://yandex.cloud/ru/docs/ydb/pricing/ru-special#secondary-index
            UNIT_ASSERT_VALUES_EQUAL_C(result, Max<ui64>(dataSizeMB * 640, dataSizeMB * 128 + rowCount * 0.5), explain);
        }
    }

    Y_UNIT_TEST(BillingTxType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "index" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // with no progress from the shard the build stays in Filling and is billed every ReBillPeriod (10s)
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> progressBlocker(runtime);
        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table",
            TBuildIndexConfig{"index1", NKikimrSchemeOp::EIndexTypeGlobal, {"index"}, {}, {}});
        env.SimulateSleep(runtime, TDuration::Seconds(15));

        UNIT_ASSERT_GT(GetTabletTxCompleted(runtime, TTestTxConfig::SchemeShard, "SchemeShard/TxBillingIndexBuild"), 0);
    }

    void BaseCase(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        // Just create main table
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32" }
              Columns { Name: "index"   Type: "Uint32" }
              Columns { Name: "value"   Type: "Utf8"   }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        auto fnWriteRow = [&] (ui64 tabletId, ui32 key, ui32 index, TString value, const char* table) {
            // What is __user__?
            TString writeQuery = Sprintf(R"(
                (
                    (let key   '( '('key   (Uint32 '%u ) ) ) )
                    (let row   '( '('index (Uint32 '%u ) )  '('value (Utf8 '%s) ) ) )
                    (return (AsList (UpdateRow '__user__%s key row) ))
                )
            )", key, index, value.c_str(), table);
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, writeQuery, result, err);
            UNIT_ASSERT_VALUES_EQUAL(err, "");
            UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::EReplyStatus::OK);;
        };
        for (ui32 delta = 0; delta < 101; ++delta) {
            // What is TTestTxConfig::FakeHiveTablets + 6?
            fnWriteRow(TTestTxConfig::FakeHiveTablets + 6, 1 + delta, 1000 + delta, "aaaa", "Table");
        }

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(0),
                            NLs::PathVersionEqual(3)});

        TStringBuilder meteringMessages;
        auto grabMeteringMessage = [&meteringMessages](TAutoPtr<IEventHandle>& ev) -> auto {
            if (ev->Type == NMetering::TEvMetering::TEvWriteMeteringJson::EventType) {
                auto *msg = ev->Get<NMetering::TEvMetering::TEvWriteMeteringJson>();
                Cerr << "grabMeteringMessage has happened" << Endl;
                meteringMessages << msg->MeteringJson;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };

        runtime.SetObserverFunc(grabMeteringMessage);

        TestBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{"index1", indexType, {"index"}, {}, {}});
        ui64 buildIndexId = txId;

        auto listing = TestListBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 1);

        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        auto descr = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", txId);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        // Note: in case of any cost changes, documentation is needed to be updated correspondingly.
        // https://yandex.cloud/ru/docs/ydb/pricing/ru-special#secondary-index
        const TString meteringId = indexType == NKikimrSchemeOp::EIndexTypeGlobalUnique ? "106-72075186233409549-2-0-0-0-0-101-202-1818-3030" : "106-72075186233409549-2-0-0-0-0-101-101-1818-1818";
        const TString expectedMetering = Sprintf(R"({"usage":{"start":0,"quantity":179,"finish":0,"unit":"request_unit","type":"delta"},"tags":{},"id":"%s","cloud_id":"CLOUD_ID_VAL","source_wt":0,"source_id":"sless-docapi-ydb-ss","resource_id":"DATABASE_ID_VAL","schema":"ydb.serverless.requests.v1","folder_id":"FOLDER_ID_VAL","version":"1.0.0"})",
            meteringId.c_str()
        );
        MeteringDataEqual(meteringMessages, expectedMetering);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(1),
                            NLs::PathVersionEqual(6)});

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table/index1", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexId);
        listing = TestListBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 0);

        TestDropTableIndex(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
            TableName: "Table"
            IndexName: "index1"
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(0),
                            NLs::PathVersionEqual(8)});

        // Test that index build succeeds on recreated columns

        TestAlterTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
              Name: "Table"
              DropColumns { Name: "index" }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestAlterTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
              Name: "Table"
              Columns { Name: "index"   Type: "Uint32" }
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        TestBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{"index2", indexType, {"index"}, {}, {}});
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        // CommonDB
        TestCreateExtSubDomain(runtime, ++txId,  "/MyRoot",
                               "Name: \"CommonDB\"");
        env.TestWaitNotification(runtime, txId);

        TestAlterExtSubDomain(runtime, ++txId,  "/MyRoot",
                              "StoragePools { "
                              "  Name: \"pool-3\" "
                              "  Kind: \"pool-kind-3\" "
                              "} "
                              "PlanResolution: 50 "
                              "Coordinators: 1 "
                              "Mediators: 1 "
                              "TimeCastBucketsPerMediator: 2 "
                              "ExternalSchemeShard: true "
                              "Name: \"CommonDB\"");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/CommonDB"),
                           {NLs::PathExist,
                            NLs::IsExternalSubDomain("CommonDB"),
                            NLs::ExtractTenantSchemeshard(&tenantSchemeShard)});

        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/CommonDB", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32" }
              Columns { Name: "index"   Type: "Uint32" }
              Columns { Name: "value"   Type: "Utf8"   }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        for (ui32 delta = 0; delta < 101; ++delta) {
            // What is TTestTxConfig::FakeHiveTablets + 12?
            fnWriteRow(TTestTxConfig::FakeHiveTablets + 12, 1 + delta, 1000 + delta, "aaaa", "Table");
        }

        TVector<TString> billRecords;
        TVector<bool> shadowData;
        TVector<bool> keepEraseMarkers;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->Type == NMetering::TEvMetering::TEvWriteMeteringJson::EventType) {
                auto* msg = ev->Get<NMetering::TEvMetering::TEvWriteMeteringJson>();
                billRecords.push_back(msg->MeteringJson);
            } else if (ev->Type == TSchemeBoardEvents::TEvNotifyUpdate::EventType) {
                auto* msg = ev->Get<TSchemeBoardEvents::TEvNotifyUpdate>();
                if (msg->Path.EndsWith(NTableIndex::ImplTable)) {
                    auto& desc = msg->DescribeSchemeResult.GetPathDescription().GetTable().GetPartitionConfig();
                    shadowData.push_back(desc.GetShadowData());
                    keepEraseMarkers.push_back(desc.GetCompactionPolicy().GetKeepEraseMarkers());
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/CommonDB", "/MyRoot/CommonDB/Table", TBuildIndexConfig{"index1", indexType, {"index"}, {}, {}});
        buildIndexId = txId;

        listing = TestListBuildIndex(runtime, tenantSchemeShard, "/MyRoot/CommonDB");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 1);

        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        descr = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/CommonDB", txId);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        UNIT_ASSERT_VALUES_EQUAL(billRecords.size(), 0);

        UNIT_ASSERT_VALUES_EQUAL(shadowData.size(), indexType == NKikimrSchemeOp::EIndexType::EIndexTypeGlobal ? 2 : 3);
        UNIT_ASSERT_VALUES_EQUAL(shadowData[0], true);
        UNIT_ASSERT_VALUES_EQUAL(shadowData[1], false);
        UNIT_ASSERT(shadowData.size() < 3 || shadowData[2] == false);

        UNIT_ASSERT_VALUES_EQUAL(keepEraseMarkers.size(), indexType == NKikimrSchemeOp::EIndexType::EIndexTypeGlobal ? 2 : 3);
        UNIT_ASSERT_VALUES_EQUAL(keepEraseMarkers[0], true);
        UNIT_ASSERT_VALUES_EQUAL(keepEraseMarkers[1], false);
        UNIT_ASSERT(keepEraseMarkers.size() < 3 || keepEraseMarkers[2] == false);
    }

    Y_UNIT_TEST(BaseCase) {
        BaseCase(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(BaseCaseUniq) {
        BaseCase(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    Y_UNIT_TEST(AllocateTxIdIsNotDuplicatedWhileInFlight) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "index" Type: "Uint32" }
              Columns { Name: "value" Type: "Utf8"   }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        WriteRows(runtime, TTestTxConfig::FakeHiveTablets, 1, 100);

        const ui64 buildIndexId = ++txId;

        TBlockEvents<TEvTxAllocatorClient::TEvAllocateResult> allocateBlocker(runtime,
            [buildIndexId](const auto& ev) {
                return ev->Cookie == buildIndexId;
            });

        // Cannot use TestBuildIndex here: TEvCreateResponse is sent only after Locking completes.
        AsyncBuildIndex(runtime, buildIndexId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table",
            TBuildIndexConfig{"index1", NKikimrSchemeOp::EIndexTypeGlobal, {"index"}, {}, {}});

        runtime.WaitFor("locking allocate result", [&] {
            return allocateBlocker.size() >= 1;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(allocateBlocker.size(), 1u);

        // This calls Progress in Locking while the allocate request is still in flight.
        auto duplicateStats = MakeHolder<TEvIndexBuilder::TEvGetIndexStatsResponse>();
        duplicateStats->BuildId = buildIndexId;
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor(), duplicateStats.Release());
        env.SimulateSleep(runtime, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL_C(allocateBlocker.size(), 1u,
            "Duplicate TEvAllocateResult arrived while previous allocation request is in flight");

        allocateBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, buildIndexId);

        auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexId);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
    }

    void CancellationNotEnoughRetries(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        SetSplitMergePartCountLimit(&runtime, -1);

        // Just create main table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32" }
              Columns { Name: "value"   Type: "Utf8"   }
              Columns { Name: "index"   Type: "Uint32" }
              KeyColumnNames: ["key", "value"]
        )");
        env.TestWaitNotification(runtime, txId);

        auto fnWriteRow = [&](ui64 tabletId, ui32 key, ui32 index, const TString& value, const char *table) {
            TString writeQuery = Sprintf(R"(
                (
                    (let key   '( '('key   (Uint32 '%u ) ) '('value (Utf8 '%s) ) ) )
                    (let row   '( '('index (Uint32 '%u ) ) ) )
                    (return (AsList (UpdateRow '__user__%s key row) ))
                )
            )", key, value.c_str(), index, table);
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, writeQuery, result, err);
            UNIT_ASSERT_VALUES_EQUAL(err, "");
            UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::EReplyStatus::OK);;
        };
        TVector<char> longStrData(100000, 'a');
        TString longString(longStrData.begin(), longStrData.end());
        for (ui32 delta = 0; delta < 1000; ++delta) {
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 1 + delta, 1000 + delta, longString, "Table");
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(0),
                            NLs::PathVersionEqual(3)});

        // Force stats reporting without delays
        runtime.GetAppData().DataShardConfig.SetStatsReportIntervalSeconds(0);
        NDataShard::gDbStatsDataSizeResolution = 80000;

        auto upgradeEvent = [&](TAutoPtr<IEventHandle>& ev) -> auto {
            if (ev->Type == TEvSchemeShard::EvModifySchemeTransaction) {
                auto *msg = ev->Get<TEvSchemeShard::TEvModifySchemeTransaction>();
                if (msg->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpCreateIndexBuild) {
                    auto& tx = *msg->Record.MutableTransaction(0);
                    auto& config = *tx.MutableInitiateIndexBuild();
                    NKikimrSchemeOp::TIndexCreationConfig& indexConfig = *config.MutableIndex();
                    NKikimrSchemeOp::TTableDescription& indexTableDescr = indexConfig.MutableIndexImplTableDescriptions()->at(0);

                    indexTableDescr.MutablePartitionConfig()->MutablePartitioningPolicy()->SetSizeToSplit(10);
                    indexTableDescr.MutablePartitionConfig()->MutablePartitioningPolicy()->SetMaxPartitionsCount(10);

                    Cerr << "upgradeEvent has happened" << Endl;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };

        runtime.SetObserverFunc(upgradeEvent);

        {
            NKikimrIndexBuilder::TIndexBuildSettings settings;
            settings.set_source_path("/MyRoot/Table");
            settings.MutableScanSettings()->SetMaxBatchRows(0); // row by row
            settings.MutableScanSettings()->SetMaxBatchBytes(1<<10);
            settings.MutableScanSettings()->SetMaxBatchRetries(0);
            settings.set_max_shards_in_flight(1);

            Ydb::Table::TableIndex& index = *settings.mutable_index();
            index.set_name("index1");
            index.add_index_columns("index");
            if (indexType == NKikimrSchemeOp::EIndexTypeGlobalUnique) {
                *index.mutable_global_unique_index() = Ydb::Table::GlobalUniqueIndex();
            } else {
                *index.mutable_global_index() = Ydb::Table::GlobalIndex();
            }

            auto request = new TEvIndexBuilder::TEvCreateRequest(++txId, "/MyRoot", std::move(settings));
            auto sender = runtime.AllocateEdgeActor();

            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request);

            TAutoPtr<IEventHandle> handle;
            TEvIndexBuilder::TEvCreateResponse* event = runtime.GrabEdgeEvent<TEvIndexBuilder::TEvCreateResponse>(handle);
            UNIT_ASSERT(event);

            Cerr << "BUILDINDEX RESPONSE CREATE: " << event->ToString() << Endl;
            UNIT_ASSERT_EQUAL_C(event->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
                                "status mismatch"
                                        << " got " << Ydb::StatusIds::StatusCode_Name(event->Record.GetStatus())
                                        << " expected "  << Ydb::StatusIds::StatusCode_Name(Ydb::StatusIds::SUCCESS));
        }
        ui64 buildIndexId = txId;

        auto listing = TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 1);

        env.TestWaitNotification(runtime, txId);

        auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(0),
                            NLs::PathVersionEqual(6)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/index1", true, true, true),
                           {NLs::PathNotExist});

        TestForgetBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexId);
        listing = TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 0);
    }

    Y_UNIT_TEST(CancellationNotEnoughRetries) {
        CancellationNotEnoughRetries(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(CancellationNotEnoughRetriesUniq) {
        CancellationNotEnoughRetries(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    void CancellationNoTable(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"index1", indexType, {"index"}, {}, {}}, Ydb::StatusIds::BAD_REQUEST);
        env.TestWaitNotification(runtime, txId);

        NKikimrIndexBuilder::TEvListResponse listing = TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 0);
    }

    Y_UNIT_TEST(CancellationNoTable) {
        CancellationNoTable(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(CancellationNoTableUniq) {
        CancellationNoTable(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    void WithFollowers(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "WithFollowers"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value0" Type: "Utf8" }
            Columns { Name: "value1" Type: "Utf8" }
            Columns { Name: "valueFloat" Type: "Float" }
            KeyColumnNames: ["key"]
            PartitionConfig {
              FollowerGroups {
                FollowerCount: 1
              }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/WithFollowers", TBuildIndexConfig{"UserDefinedIndexByValue0", indexType, {"value0"}, {}, {}});
        env.TestWaitNotification(runtime, txId);

        ui64 buildId = txId;

        auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT(descr.GetIndexBuild().HasStartTime());
        UNIT_ASSERT(descr.GetIndexBuild().HasEndTime());

        TestDescribeResult(DescribePath(runtime, "/MyRoot/WithFollowers"),
                           {NLs::PathExist,
                            NLs::IndexesCount(1),
                            NLs::PathVersionEqual(6)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/WithFollowers/UserDefinedIndexByValue0", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        TestForgetBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        auto listing = TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 0);

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "WithFollowers"
            IndexName: "UserDefinedIndexByValue0"
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/WithFollowers"),
                           {NLs::PathExist,
                            NLs::IndexesCount(0),
                            NLs::PathVersionEqual(8)});
    }

    Y_UNIT_TEST(WithFollowers) {
        WithFollowers(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(WithFollowersUniq) {
        WithFollowers(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    void RejectsCreate(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/NotExist", TBuildIndexConfig{"index1", indexType, {"index"}, {}, {}}, Ydb::StatusIds::BAD_REQUEST);
        env.TestWaitNotification(runtime, txId);

        TestMkDir(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot", "DIR");
        env.TestWaitNotification(runtime, txId);

        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/DIR", TBuildIndexConfig{"index1", indexType, {"index"}, {}, {}}, Ydb::StatusIds::BAD_REQUEST);
        env.TestWaitNotification(runtime, txId);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              Columns { Name: "valueFloat" Type: "Float" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              Type: %s
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue1"
              Type: %s
              KeyColumnNames: ["value1"]
            }
        )", NKikimrSchemeOp::EIndexType_Name(indexType).c_str(), NKikimrSchemeOp::EIndexType_Name(indexType).c_str()));
        env.TestWaitNotification(runtime, txId);

        // should not affect index limits
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Stream"
              Mode: ECdcStreamModeKeysOnly
              Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"UserDefinedIndexByValue0", indexType, {"value0"}, {}, {}}, Ydb::StatusIds::BAD_REQUEST);
        env.TestWaitNotification(runtime, txId);

        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"UserDefinedIndexByValue0", indexType, {"value1"}, {}, {}}, Ydb::StatusIds::BAD_REQUEST);
        env.TestWaitNotification(runtime, txId);

        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"nameOK", indexType, {"NotExist"}, {}, {}}, Ydb::StatusIds::BAD_REQUEST);
        env.TestWaitNotification(runtime, txId);

        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"nameOK", indexType, {"valueFloat"}, {}, {}}, Ydb::StatusIds::BAD_REQUEST);
        env.TestWaitNotification(runtime, txId);

        TSchemeLimits lowLimits;

        lowLimits.ExtraPathSymbolsAllowed = "_-.";
        lowLimits.MaxTableIndices = 2;
        SetSchemeshardSchemaLimits(runtime, lowLimits);
        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"!name!", indexType, {"value0"}, {}, {}}, Ydb::StatusIds::BAD_REQUEST);
        env.TestWaitNotification(runtime, txId);

        lowLimits.MaxTableIndices = 2;
        SetSchemeshardSchemaLimits(runtime, lowLimits);
        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"nameOK", indexType, {"value0", "value1"}, {}, {}}, Ydb::StatusIds::PRECONDITION_FAILED);
        env.TestWaitNotification(runtime, txId);

        lowLimits.MaxTableIndices = 3;
        lowLimits.MaxChildrenInDir = 3;
        SetSchemeshardSchemaLimits(runtime, lowLimits);
        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"nameOK", indexType, {"value0", "value1"}, {}, {}}, Ydb::StatusIds::PRECONDITION_FAILED);
        env.TestWaitNotification(runtime, txId);

        lowLimits.MaxTableIndices = 3;
        lowLimits.MaxChildrenInDir = 4;
        SetSchemeshardSchemaLimits(runtime, lowLimits);
        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"nameOK", indexType, {"value0", "value1"}, {}, {}}, Ydb::StatusIds::SUCCESS);
        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"nameOK", indexType, {"value0", "value1"}, {}, {}}, Ydb::StatusIds::OVERLOADED);
        env.TestWaitNotification(runtime, {txId, txId - 1});
    }

    Y_UNIT_TEST(RejectsCreate) {
        RejectsCreate(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(RejectsCreateUniq) {
        RejectsCreate(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    void CheckLimitWithDroppedIndex(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TSchemeLimits lowLimits;
        lowLimits.MaxTableIndices = 1;
        SetSchemeshardSchemaLimits(runtime, lowLimits);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"Index1", indexType, {"value"}, {}, {}}, Ydb::StatusIds::SUCCESS);
        env.TestWaitNotification(runtime, txId);

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            IndexName: "Index1"
        )");
        env.TestWaitNotification(runtime, txId);

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"Index2", indexType, {"value"}, {}, {}}, Ydb::StatusIds::SUCCESS);
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(CheckLimitWithDroppedIndex) {
        CheckLimitWithDroppedIndex(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(CheckLimitWithDroppedIndexUniq) {
        CheckLimitWithDroppedIndex(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    void Lock(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        // Just create main table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32" }
              Columns { Name: "index"   Type: "Uint32" }
              Columns { Name: "value"   Type: "Utf8"   }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TWaitForFirstEvent<TEvSchemeShard::TEvModifySchemeTransaction> lockWaiter(runtime,
            [](const auto& ev) {
                const auto& record = ev->Get()->Record;
                if (record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock && record.GetTransaction(0).GetWorkingDir() == "/MyRoot" && record.GetTransaction(0).GetLockConfig().GetName() == "Table") {
                    return true;
                }
                return false;
            }
        );

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> dropLockBlocker(runtime, [](const auto& ev) {
            const auto& modifyScheme = ev->Get()->Record.GetTransaction(0);
            return modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpDropLock;
        });

        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"nameOK", indexType, {"index"}, {}, {}});
        ui64 buildIndexId = txId;

        lockWaiter.Wait();

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                Name: "Table"
                                DropColumns { Name: "index" }
                           )",
                       {NKikimrScheme::StatusMultipleModifications});
        env.TestWaitNotification(runtime, txId);

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            IndexName: "nameOK"
        )", {NKikimrScheme::StatusMultipleModifications});
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table",
                      {NKikimrScheme::StatusMultipleModifications});
        env.TestWaitNotification(runtime, txId);

        dropLockBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, buildIndexId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(1)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/nameOK", true, true, true),
                           {NLs::PathExist,
                            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)});

        NKikimrIndexBuilder::TEvGetResponse descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexId);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

//        KIKIMR-9945
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
                                Name: "Table"
                                DropColumns { Name: "index" }
                           )",
                       {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(Lock) {
        Lock(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(LockUniq) {
        Lock(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    void MergeIndexTableShardsOnlyWhenReady(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;

        TTestEnvOptions opts;
        opts.EnableBackgroundCompaction(false);
        opts.DisableStatsBatching(true);
        opts.DataShardStatsReportIntervalSeconds(0);
        TTestEnv env(runtime, opts);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        Ydb::Table::GlobalIndexSettings settings;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
            partition_at_keys {
                split_points {
                    type { tuple_type { elements { optional_type { item { type_id: UINT64 } } } } }
                    value { items { uint64_value: 10 } }
                }
                split_points {
                    type { tuple_type { elements { optional_type { item { type_id: UINT64 } } } } }
                    value { items { uint64_value: 20 } }
                }
                split_points {
                    type { tuple_type { elements { optional_type { item { type_id: UINT64 } } } } }
                    value { items { uint64_value: 30 } }
                }
            }
        )", &settings));

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> indexApplicationBlocker(runtime, [](const auto& ev) {
            const auto& modifyScheme = ev->Get()->Record.GetTransaction(0);
            return modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpApplyIndexBuild;
        });

        ui64 indexInitializationTx = 0;
        TWaitForFirstEvent<TEvSchemeShard::TEvModifySchemeTransaction> indexInitializationWaiter(runtime,
            [&indexInitializationTx](const auto& ev){
                const auto& record = ev->Get()->Record;
                if (record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexBuild) {
                    indexInitializationTx = record.GetTxId();
                    return true;
                }
                return false;
            }
        );

        // we lock index impl table in case of unique index
        TWaitForFirstEvent<TEvSchemeShard::TEvModifySchemeTransaction> indexImplTableLockWaiter(runtime,
            [](const auto& ev) {
                const auto& record = ev->Get()->Record;
                if (record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock && record.GetTransaction(0).GetWorkingDir() == "/MyRoot/Table/ByValue" && record.GetTransaction(0).GetLockConfig().GetName() == "indexImplTable") {
                    return true;
                }
                return false;
            }
        );

        const ui64 buildIndexTx = ++txId;
        TestBuildIndex(runtime,  buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{
            "ByValue", indexType, { "value" }, {},
            { NYdb::NTable::TGlobalIndexSettings::FromProto(settings) }
        });

        indexInitializationWaiter.Wait();
        UNIT_ASSERT_VALUES_UNEQUAL(indexInitializationTx, 0);
        env.TestWaitNotification(runtime, indexInitializationTx);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/ByValue"), {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexStateWriteOnly)
        });

        TVector<ui64> indexShards;
        auto shardCollector = [&indexShards](const NKikimrScheme::TEvDescribeSchemeResult& record) {
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrScheme::StatusSuccess);
            const auto& partitions = record.GetPathDescription().GetTablePartitions();
            indexShards.clear();
            indexShards.reserve(partitions.size());
            for (const auto& partition : partitions) {
                indexShards.emplace_back(partition.GetDatashardId());
            }
        };
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/ByValue/indexImplTable", true), {
            NLs::PathExist,
            NLs::PartitionCount(4),
            shardCollector
        });
        UNIT_ASSERT_VALUES_EQUAL(indexShards.size(), 4);

        {
            // make sure no shards are merged
            TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> mergeBlocker(runtime, [](const auto& ev) {
                const auto& modifyScheme = ev->Get()->Record.GetTransaction(0);
                return modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions;
            });

            {
                // wait for all index shards to send statistics
                THashSet<ui64> shardsWithStats;
                using TEvType = TEvDataShard::TEvPeriodicTableStats;
                auto statsObserver = runtime.AddObserver<TEvType>([&shardsWithStats](const TEvType::TPtr& ev) {
                    shardsWithStats.emplace(ev->Get()->Record.GetDatashardId());
                });

                runtime.WaitFor("all index shards to send statistics", [&]{
                    return AllOf(indexShards, [&shardsWithStats](ui64 indexShard) {
                        return shardsWithStats.contains(indexShard);
                    });
                });
            }

            // we expect to not have observed any attempts to merge
            UNIT_ASSERT(mergeBlocker.empty());

            // wait for 1 minute to ensure that no merges have been started by SchemeShard
            env.SimulateSleep(runtime, TDuration::Minutes(1));
            UNIT_ASSERT(mergeBlocker.empty());
        }

        TVector<TExpectedResult> expectedSplitTableResult;
        if (indexType == NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique) {
            // unique index locks index table before validating
            expectedSplitTableResult.emplace_back(NKikimrScheme::StatusMultipleModifications);

            indexImplTableLockWaiter.Wait();
            // We don't need to wait for transaction result explicitly, because the Scheme Shard will order them according to it's queue
        } else {
            // splits are allowed even if the index is not ready
            expectedSplitTableResult.emplace_back(NKikimrScheme::StatusAccepted);
        }

        auto runSplit = [&](const TVector<TExpectedResult>& expectedResults) {
            TestSplitTable(runtime, ++txId, "/MyRoot/Table/ByValue/indexImplTable", Sprintf(R"(
                        SourceTabletId: %lu
                        SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: 5 } } } }
                    )",
                    indexShards.front()
                ),
                expectedResults
            );
            env.TestWaitNotification(runtime, txId);
        };

        runSplit(expectedSplitTableResult);

        indexApplicationBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, buildIndexTx);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/ByValue"), {
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)
        });

        if (indexType == NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique) {
            runSplit({{NKikimrScheme::StatusAccepted}});
        }

        // wait until all index impl table shards are merged into one
        while (true) {
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/ByValue/indexImplTable", true), {
                shardCollector
            });
            if (indexShards.size() > 1) {
                // If a merge happens, old shards are deleted and replaced with a new one.
                // That is why we need to wait for * all * the shards to be deleted.
                env.TestWaitTabletDeletion(runtime, indexShards);
            } else {
                break;
            }
        }
    }

    Y_UNIT_TEST(MergeIndexTableShardsOnlyWhenReady) {
        MergeIndexTableShardsOnlyWhenReady(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(MergeIndexTableShardsOnlyWhenReadyUniq) {
        MergeIndexTableShardsOnlyWhenReady(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    void IndexPartitioningIsPersisted(NKikimrSchemeOp::EIndexType indexType, bool alwaysSetSystemOwner = false) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.GetAppData().AlwaysSetSystemOwner = alwaysSetSystemOwner;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: [ "key" ]
        )");
        env.TestWaitNotification(runtime, txId);

        Ydb::Table::GlobalIndexSettings settings;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
            partition_at_keys {
                split_points {
                    type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                    value { items { text_value: "alice" } }
                }
                split_points {
                    type { tuple_type { elements { optional_type { item { type_id: UTF8 } } } } }
                    value { items { text_value: "bob" } }
                }
            }
            partitioning_settings {
                min_partitions_count: 3
                max_partitions_count: 3
            }
        )", &settings));

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> indexCreationBlocker(runtime, [](const auto& ev) {
            const auto& modifyScheme = ev->Get()->Record.GetTransaction(0);
            return modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexBuild;
        });

        const ui64 buildIndexTx = ++txId;
        TestBuildIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{
            "Index", indexType, { "value" }, {},
            { NYdb::NTable::TGlobalIndexSettings::FromProto(settings) }
        });

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        indexCreationBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, buildIndexTx);

        auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL_C(
            buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
            buildIndexOperation.DebugString()
        );

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
            NLs::IsTable,
            NLs::IndexesCount(1)
        });

        TVector<NLs::TCheckFunc> indexChecks = {
            NLs::PathExist,
            NLs::IndexState(NKikimrSchemeOp::EIndexState::EIndexStateReady)
        };
        TVector<NLs::TCheckFunc> indexImplTableChecks = {
            NLs::IsTable,
            NLs::PartitionCount(3),
            NLs::MinPartitionsCountEqual(3),
            NLs::MaxPartitionsCountEqual(3),
            NLs::PartitionKeys({"alice", "bob", ""})
        };
        if (alwaysSetSystemOwner) {
            // When AlwaysSetSystemOwner is enabled the owner of the index
            // and its implementation table is the system user.
            indexChecks.push_back(NLs::HasOwner(BUILTIN_ACL_BASIC_OWNER));
            indexImplTableChecks.push_back(NLs::HasOwner(BUILTIN_ACL_BASIC_OWNER));
        }

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index"), indexChecks);
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable", true, true), indexImplTableChecks);
    }

    Y_UNIT_TEST_FLAG(IndexPartitioningIsPersisted, AlwaysSetSystemOwner) {
        IndexPartitioningIsPersisted(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal, AlwaysSetSystemOwner);
    }

    Y_UNIT_TEST_FLAG(IndexPartitioningIsPersistedUniq, AlwaysSetSystemOwner) {
        IndexPartitioningIsPersisted(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique, AlwaysSetSystemOwner);
    }

    // The index impl table is created with ShadowData and KeepEraseMarkers for the build.
    // Both must stay turned off after the build is done, including after a SchemeShard restart.
    void ShadowDataClearedAfterReboot(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        WriteRow(runtime, ++txId, "/MyRoot/Table", 0, 1, "value1");

        const ui64 buildIndexTx = ++txId;
        TestBuildIndex(runtime, buildIndexTx, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table",
            TBuildIndexConfig{"Index", indexType, {"value"}, {}, {}});
        env.TestWaitNotification(runtime, buildIndexTx);

        auto buildIndexOperation = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexTx);
        UNIT_ASSERT_VALUES_EQUAL_C(
            buildIndexOperation.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
            buildIndexOperation.DebugString()
        );

        const auto checkIndex = [&](const TString& stage) {
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index"), {
                NLs::PathExist,
                NLs::IndexType(indexType),
                NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)
            });

            const auto desc = DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable", true);
            TestDescribeResult(desc, {NLs::IsTable});
            UNIT_ASSERT_C(desc.GetPathDescription().GetTable().HasPartitionConfig(), stage);
            const auto& config = desc.GetPathDescription().GetTable().GetPartitionConfig();
            UNIT_ASSERT_C(!config.HasShadowData(),
                "ShadowData is present " << stage << ": " << config.ShortDebugString());
            UNIT_ASSERT_C(!config.GetCompactionPolicy().GetKeepEraseMarkers(),
                "KeepEraseMarkers is set " << stage << ": " << config.ShortDebugString());
        };

        checkIndex("before SchemeShard reboot");
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        checkIndex("after SchemeShard reboot");
    }

    Y_UNIT_TEST(ShadowDataClearedAfterReboot) {
        ShadowDataClearedAfterReboot(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(ShadowDataClearedAfterRebootUniq) {
        ShadowDataClearedAfterReboot(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    void EnableGlobalSyncRebuild(TTestBasicRuntime& runtime) {
        auto config = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        config->Record.MutableConfig()->MutableFeatureFlags()->SetEnableRebuildGlobalSyncIndexes(true);
        SetConfig(runtime, TTestTxConfig::SchemeShard, std::move(config));
    }

    void CreateGlobalSyncRebuildTestTable(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId,
        TStringBuf indexImplSettings = {}, const TString& database = "/MyRoot")
    {
        EnableGlobalSyncRebuild(runtime);
        TestCreateIndexedTable(runtime, ++txId, database, TStringBuilder() << R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "Index"
              Type: EIndexTypeGlobal
              KeyColumnNames: ["value"]
        )" << indexImplSettings << R"(
            }
        )");
        env.TestWaitNotification(runtime, txId);
        WriteRow(runtime, ++txId, database + "/Table", 0, 1, "value1");
    }

    void AsyncStartGlobalSyncRebuild(TTestBasicRuntime& runtime, ui64 buildId, const TString& database = "/MyRoot") {
        NKikimrIndexBuilder::TIndexBuildSettings settings;
        settings.set_source_path(database + "/Table");
        settings.set_is_rebuild(true);
        settings.mutable_index()->set_name("Index");
        settings.mutable_index()->mutable_global_index();
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor(),
            new TEvIndexBuilder::TEvCreateRequest(buildId, database, std::move(settings)));
    }

    void StartGlobalSyncRebuild(TTestBasicRuntime& runtime, ui64 buildId, const TString& database = "/MyRoot") {
        AsyncStartGlobalSyncRebuild(runtime, buildId, database);
        TAutoPtr<IEventHandle> handle;
        const auto* response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(handle);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Record.GetStatus(), Ydb::StatusIds::SUCCESS, response->Record.DebugString());
    }

    NKikimrIndexBuilder::TEvGetResponse RebuildGlobalSyncIndex(TTestBasicRuntime& runtime, TTestEnv& env, ui64 buildId) {
        StartGlobalSyncRebuild(runtime, buildId);
        env.TestWaitNotification(runtime, buildId);
        return TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
    }

    NKikimrScheme::TEvDescribeSchemeResult DescribeGlobalSyncImplTable(TTestBasicRuntime& runtime) {
        auto result = DescribePrivatePath(runtime, "/MyRoot/Table/Index/indexImplTable", true);
        TestDescribeResult(result, {NLs::PathExist, NLs::IsTable});
        return result;
    }

    Y_UNIT_TEST(RebuildGlobalSyncRejectsDefinitionOverrides) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto schemeShard = TTestTxConfig::SchemeShard;
        ui64 txId = 100;
        CreateGlobalSyncRebuildTestTable(runtime, env, txId);
        const auto originalId = DescribeGlobalSyncImplTable(runtime).GetPathId();

        NKikimrIndexBuilder::TIndexBuildSettings rebuild;
        rebuild.set_source_path("/MyRoot/Table");
        rebuild.set_is_rebuild(true);
        rebuild.mutable_index()->set_name("Index");
        rebuild.mutable_index()->mutable_global_index();

        const auto reject = [&](NKikimrIndexBuilder::TIndexBuildSettings settings, Ydb::StatusIds::StatusCode status, TStringBuf reason) {
            const auto requestId = ++txId;
            ForwardToTablet(runtime, schemeShard, runtime.AllocateEdgeActor(),
                new TEvIndexBuilder::TEvCreateRequest(requestId, "/MyRoot", std::move(settings)));
            TAutoPtr<IEventHandle> handle;
            const auto* response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(handle);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Record.GetStatus(), status, response->Record.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(response->Record.DebugString(), reason);
            UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), originalId);
        };
        const TStringBuf overrideReason = "does not support column or settings overrides for GLOBAL SYNC";
        const auto checkOverride = [&](auto change) {
            auto settings = rebuild;
            change(*settings.mutable_index());
            reject(std::move(settings), Ydb::StatusIds::BAD_REQUEST, overrideReason);
        };
        checkOverride([](auto& index) { index.add_index_columns("value"); });
        checkOverride([](auto& index) { index.add_data_columns("key"); });
        checkOverride([](auto& index) { index.mutable_global_index()->mutable_settings(); });
        checkOverride([](auto& index) { index.set_parallel(1); });

        auto add = rebuild;
        add.set_is_rebuild(false);
        add.mutable_index()->set_name("EmptyIndex");
        reject(std::move(add), Ydb::StatusIds::BAD_REQUEST, "No key columns in index creation config");

        TestBuildIndex(runtime, ++txId, schemeShard, "/MyRoot", "/MyRoot/Table",
            TBuildIndexConfig{"AsyncIndex", NKikimrSchemeOp::EIndexTypeGlobalAsync, {"value"}, {}, {}});
        env.TestWaitNotification(runtime, txId);
        rebuild.mutable_index()->set_name("AsyncIndex");
        reject(std::move(rebuild), Ydb::StatusIds::BAD_REQUEST, "REBUILD INDEX cannot change index type");
    }

    Y_UNIT_TEST(RebuildGlobalSyncAfterDetachingReplica) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto schemeShard = TTestTxConfig::SchemeShard;
        ui64 txId = 100;
        CreateGlobalSyncRebuildTestTable(runtime, env, txId);
        const auto originalId = DescribeGlobalSyncImplTable(runtime).GetPathId();
        const auto setReplication = [&](TStringBuf config) {
            AsyncSend(runtime, schemeShard, InternalTransaction(AlterTableRequest(++txId, "/MyRoot/Table/Index",
                TStringBuilder() << "Name: \"indexImplTable\" ReplicationConfig { " << config << " }")));
            TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
            env.TestWaitNotification(runtime, txId);
        };
        const auto checkRefusal = [&] {
            const auto result = RebuildGlobalSyncIndex(runtime, env, ++txId);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED, result.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(result.DebugString(), "unsupported implementation table metadata");
            UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), originalId);
        };
        setReplication("Mode: REPLICATION_MODE_READ_ONLY ConsistencyLevel: CONSISTENCY_LEVEL_ROW");
        checkRefusal();
        setReplication("Mode: REPLICATION_MODE_NONE SnapshotSourceDatabase: \"/Source\"");
        checkRefusal();
        setReplication("Mode: REPLICATION_MODE_NONE");

        const auto result = RebuildGlobalSyncIndex(runtime, env, ++txId);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, result.DebugString());
        const auto rebuilt = DescribeGlobalSyncImplTable(runtime);
        UNIT_ASSERT_UNEQUAL(rebuilt.GetPathId(), originalId);
        const auto& config = rebuilt.GetPathDescription().GetTable().GetReplicationConfig();
        UNIT_ASSERT(config.HasMode());
        UNIT_ASSERT_VALUES_EQUAL(config.GetMode(), NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
    }

    Y_UNIT_TEST_FLAG(RebuildGlobalSyncPreservesDetailedMetrics, Configured) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto schemeShard = TTestTxConfig::SchemeShard;
        ui64 txId = 100;
        CreateGlobalSyncRebuildTestTable(runtime, env, txId);
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableDataShardDetailedMetrics(true);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            DetailedMetricsSettings { Configured { MetricsLevel: MetricsLevelTable } }
        )");
        env.TestWaitNotification(runtime, txId);
        runtime.GetAppData().AdministrationAllowedSIDs = {"admin@builtin"};
        auto* alter = AlterTableRequest(++txId, "/MyRoot/Table/Index", Configured
            ? R"(Name: "indexImplTable" DetailedMetricsSettings { Configured { MetricsLevel: MetricsLevelPartition } })"
            : R"(Name: "indexImplTable" DetailedMetricsSettings { NotConfigured {} })");
        alter->Record.SetUserToken(NACLib::TUserToken("admin@builtin", {}).SerializeAsString());
        AsyncSend(runtime, schemeShard, alter);
        TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        const auto original = DescribeGlobalSyncImplTable(runtime);
        const auto getSettings = [](const auto& result) -> const auto& {
            return result.GetPathDescription().GetTable().GetDetailedMetricsSettings();
        };
        UNIT_ASSERT_VALUES_EQUAL(getSettings(original).HasConfigured(), Configured);
        if constexpr (Configured) {
            UNIT_ASSERT_C(getSettings(original).GetConfigured().GetMetricsLevel()
                == NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition, getSettings(original).ShortDebugString());
            flags.SetEnableDataShardDetailedMetrics(false);
            const auto rejected = RebuildGlobalSyncIndex(runtime, env, ++txId);
            UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED, rejected.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(rejected.DebugString(), "Cannot preserve index detailed metrics settings");
            const auto unchanged = DescribeGlobalSyncImplTable(runtime);
            UNIT_ASSERT_VALUES_EQUAL(unchanged.GetPathId(), original.GetPathId());
            UNIT_ASSERT_VALUES_EQUAL(unchanged.GetPathDescription().GetSelf().GetOwner(), original.GetPathDescription().GetSelf().GetOwner());
            flags.SetEnableDataShardDetailedMetrics(true);
            UNIT_ASSERT_VALUES_EQUAL(getSettings(DescribeGlobalSyncImplTable(runtime)).SerializeAsString(), getSettings(original).SerializeAsString());
        }

        const auto result = RebuildGlobalSyncIndex(runtime, env, ++txId);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, result.DebugString());
        const auto rebuilt = DescribeGlobalSyncImplTable(runtime);
        UNIT_ASSERT_UNEQUAL(rebuilt.GetPathId(), original.GetPathId());
        UNIT_ASSERT_VALUES_EQUAL(getSettings(rebuilt).SerializeAsString(), getSettings(original).SerializeAsString());
    }

    Y_UNIT_TEST(RebuildGlobalSyncAfterUnfreeze) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto schemeShard = TTestTxConfig::SchemeShard;
        ui64 txId = 100;
        CreateGlobalSyncRebuildTestTable(runtime, env, txId, R"(
            IndexImplTableDescriptions {
                SplitBoundary { KeyPrefix { Tuple { Optional { Text: "middle" } } } }
                PartitionConfig { PartitioningPolicy { MinPartitionsCount: 2 MaxPartitionsCount: 7 } }
            }
        )");
        runtime.GetAppData().AdministrationAllowedSIDs = {"admin@builtin"};

        TestAlterTable(runtime, ++txId, "/MyRoot/Table/Index", R"(
            Name: "indexImplTable"
            PartitionConfig { FollowerCount: 1 }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto source = DescribeGlobalSyncImplTable(runtime);
        const auto& original = source.GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(original.GetTable().GetPartitionConfig().GetFollowerCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(original.TablePartitionsSize(), 2);
        UNIT_ASSERT(!original.GetTablePartitions(0).GetEndOfRangeKeyPrefix().empty());
        const auto sourceId = source.GetPathId();
        const auto setFreezeState = [&](NKikimrSchemeOp::EFreezeState state) {
            auto* request = AlterTableRequest(++txId, "/MyRoot/Table/Index", R"(Name: "indexImplTable")");
            request->Record.SetUserToken(NACLib::TUserToken("admin@builtin", {}).SerializeAsString());
            request->Record.MutableTransaction(0)->MutableAlterTable()->MutablePartitionConfig()->SetFreezeState(state);
            AsyncSend(runtime, schemeShard, request);
            TestModificationResults(runtime, txId, {NKikimrScheme::StatusAccepted});
            env.TestWaitNotification(runtime, txId);
            const auto description = DescribeGlobalSyncImplTable(runtime);
            UNIT_ASSERT_VALUES_EQUAL(description.GetPathDescription().GetTable().GetPartitionConfig().GetFreezeState(), state);
        };

        setFreezeState(NKikimrSchemeOp::EFreezeState::Freeze);
        const auto buildId = ++txId;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> refusal(runtime, [buildId](const auto& ev) {
            return ev->Cookie == buildId && ev->Get()->Record.GetStatus() == NKikimrScheme::StatusPreconditionFailed;
        });
        StartGlobalSyncRebuild(runtime, buildId);
        runtime.WaitFor("rebuild initiation refusal", [&] { return !refusal.empty(); }, TDuration::Seconds(30));
        auto duplicate = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>();
        duplicate->Record = refusal.front()->Get()->Record;
        const auto schemeShardActor = refusal.front()->GetRecipientRewrite();
        refusal.Stop().Unblock();
        runtime.Send(new IEventHandle(schemeShardActor, schemeShardActor, duplicate.Release(), 0, buildId), 0, true);
        env.TestWaitNotification(runtime, buildId);

        const auto rejected = TestGetBuildIndex(runtime, schemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED, rejected.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(rejected.DebugString(), "cannot replace a frozen implementation table");
        UNIT_ASSERT_C(!rejected.DebugString().Contains("Unhandled exception"), rejected.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), sourceId);

        setFreezeState(NKikimrSchemeOp::EFreezeState::Unfreeze);
        const auto rebuilt = RebuildGlobalSyncIndex(runtime, env, ++txId);
        UNIT_ASSERT_VALUES_EQUAL_C(rebuilt.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, rebuilt.DebugString());
        const auto replacement = DescribeGlobalSyncImplTable(runtime);
        const auto& current = replacement.GetPathDescription();
        UNIT_ASSERT_UNEQUAL(replacement.GetPathId(), sourceId);
        UNIT_ASSERT_VALUES_EQUAL(current.TablePartitionsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(current.GetTablePartitions(0).GetEndOfRangeKeyPrefix(), original.GetTablePartitions(0).GetEndOfRangeKeyPrefix());
        const auto& config = current.GetTable().GetPartitionConfig();
        UNIT_ASSERT_VALUES_EQUAL(config.GetPartitioningPolicy().GetMaxPartitionsCount(), 7);
        UNIT_ASSERT_VALUES_EQUAL(config.GetFollowerCount(), 1);
        UNIT_ASSERT(!config.GetShadowData());
        UNIT_ASSERT(!config.GetCompactionPolicy().GetKeepEraseMarkers());
    }

    Y_UNIT_TEST(RebuildGlobalSyncAtPathDepthLimit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableRebuildGlobalSyncIndexes(true);
        ui64 txId = 100;
        TSchemeLimits limits;
        limits.MaxDepth = 2;
        limits.MaxTableIndices = 1;
        SetSchemeshardSchemaLimits(runtime, limits);
        CreateGlobalSyncRebuildTestTable(runtime, env, txId, R"(
            IndexImplTableDescriptions {
                SplitBoundary { KeyPrefix { Tuple { Optional { Text: "middle" } } } }
            }
        )");

        const auto sourceId = DescribeGlobalSyncImplTable(runtime).GetPathId();
        limits.MaxChildrenInDir = 1;
        SetSchemeshardSchemaLimits(runtime, limits);
        const auto rejected = RebuildGlobalSyncIndex(runtime, env, ++txId);
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED, rejected.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(rejected.DebugString(), "children count limit exceeded");
        UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), sourceId);

        limits.MaxChildrenInDir = 2;
        limits.MaxShardsInPath = 1;
        SetSchemeshardSchemaLimits(runtime, limits);
        const auto tooManyShards = RebuildGlobalSyncIndex(runtime, env, ++txId);
        UNIT_ASSERT_VALUES_EQUAL_C(tooManyShards.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED, tooManyShards.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(tooManyShards.DebugString(), "shards count limit exceeded (in dir)");
        UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), sourceId);

        limits.MaxShardsInPath = 2;
        SetSchemeshardSchemaLimits(runtime, limits);
        const auto rebuilt = RebuildGlobalSyncIndex(runtime, env, ++txId);
        UNIT_ASSERT_VALUES_EQUAL_C(rebuilt.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, rebuilt.DebugString());
        UNIT_ASSERT_UNEQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), sourceId);
    }

    Y_UNIT_TEST(RebuildGlobalSyncAfterDroppingIndexChangefeed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChangefeedsOnIndexTables(true));
        ui64 txId = 100;
        CreateGlobalSyncRebuildTestTable(runtime, env, txId);
        const auto sourceId = DescribeGlobalSyncImplTable(runtime).GetPathId();

        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Table/Index", R"(
            TableName: "indexImplTable"
            StreamDescription {
                Name: "Stream"
                Mode: ECdcStreamModeKeysOnly
                Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const TString streamPath = "/MyRoot/Table/Index/indexImplTable/Stream";
        TestDescribeResult(DescribePrivatePath(runtime, streamPath), {NLs::PathExist});
        TBlockEvents<TEvPrivate::TEvCleanDroppedPaths> cleanup(runtime);
        TestDropCdcStream(runtime, ++txId, "/MyRoot/Table/Index", R"(
            TableName: "indexImplTable"
            StreamName: "Stream"
        )");
        env.TestWaitNotification(runtime, txId);
        runtime.WaitFor("dropped path cleanup", [&] { return !cleanup.empty(); }, TDuration::Seconds(30));
        TestDescribeResult(DescribePrivatePath(runtime, streamPath), {NLs::PathNotExist});

        const auto rebuilt = RebuildGlobalSyncIndex(runtime, env, ++txId);
        UNIT_ASSERT_VALUES_EQUAL_C(rebuilt.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, rebuilt.DebugString());
        UNIT_ASSERT_UNEQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), sourceId);
        cleanup.Stop().Unblock();
    }

    void ReplayIndexBuildTxReplies(TTestBasicRuntime& runtime, const TActorId& schemeShardActor,
        ui64 buildId, TTxId applyTxId, NKikimrScheme::EStatus status)
    {
        auto* result = new TEvSchemeShard::TEvModifySchemeTransactionResult(
            status, ui64(applyTxId), TTestTxConfig::SchemeShard);
        runtime.Send(new IEventHandle(schemeShardActor, schemeShardActor, result, 0, buildId));
        runtime.Send(schemeShardActor, schemeShardActor, new TEvSchemeShard::TEvNotifyTxCompletionResult(ui64(applyTxId)));
    }

    auto BlockIndexBuildUnlock(TTestBasicRuntime& runtime, ui64 buildId) {
        return TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction>(runtime, [buildId](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return ev->Cookie == buildId && record.TransactionSize() == 1 &&
                record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropLock;
        });
    }

    TTxId UnblockIndexBuildUnlockWithDelayedApplyTxReplies(TTestBasicRuntime& runtime, const TSchemeShard& ss,
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction>& unlock, ui64 buildId, TTxId applyTxId)
    {
        runtime.WaitFor("rebuild unlock", [&] { return !unlock.empty(); }, TDuration::Seconds(30));
        const auto unlockTxId = TTxId(unlock.front()->Get()->Record.GetTxId());
        UNIT_ASSERT(ss.TxIdToIndexBuilds.contains(unlockTxId));
        UNIT_ASSERT(!ss.TxIdToIndexBuilds.contains(applyTxId));
        ReplayIndexBuildTxReplies(runtime, unlock.front()->Sender, buildId, applyTxId, NKikimrScheme::StatusAccepted);
        unlock.Stop().Unblock();
        return unlockTxId;
    }

    struct TGlobalSyncRebuildTest {
        TSchemeShard* SchemeShard = nullptr;
        TTestBasicRuntime Runtime;
        TTestEnv Env;
        ui64 TxId = 100;
        ui64 BuildId = 0;
        ui64 OriginalImplId = 0;

        explicit TGlobalSyncRebuildTest(const TTestEnvOptions& options = {})
            : Env(Runtime, options, [this](const TActorId& tablet, TTabletStorageInfo* info) {
                SchemeShard = new TSchemeShard(tablet, info);
                return SchemeShard;
            })
        {
            CreateGlobalSyncRebuildTestTable(Runtime, Env, TxId);
            OriginalImplId = DescribeGlobalSyncImplTable(Runtime).GetPathId();
            BuildId = ++TxId;
        }

        const TIndexBuildInfo& Build() const {
            return *SchemeShard->IndexBuilds.at(TIndexBuildId(BuildId));
        }
    };

    struct TGlobalSyncRebuildCleanupTest : TGlobalSyncRebuildTest {
        using TGlobalSyncRebuildTest::TGlobalSyncRebuildTest;

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> Proposals{Runtime, [this](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (ev->Cookie != BuildId || record.TransactionSize() != 1) {
                return false;
            }
            const auto& op = record.GetTransaction(0);
            return op.HasCancelIndexBuild() || op.HasMoveIndex() || op.HasDropIndex();
        }};

        void StartCancellation() {
            TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scan(Runtime);
            StartGlobalSyncRebuild(Runtime, BuildId);
            Runtime.WaitFor("rebuild scan request", [&] { return !scan.empty(); }, TDuration::Seconds(30));
            TestCancelBuildIndex(Runtime, ++TxId, TTestTxConfig::SchemeShard, "/MyRoot", BuildId);
            scan.Stop().Unblock();
            WaitForProposal(NKikimrSchemeOp::ESchemeOpCancelIndexBuild);
        }

        void WaitForProposal(NKikimrSchemeOp::EOperationType type) {
            Runtime.WaitFor("rebuild proposal", [&] { return !Proposals.empty(); }, TDuration::Seconds(30));
            const auto operation = Proposals.front()->Get()->Record.GetTransaction(0).GetOperationType();
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(operation), static_cast<int>(type));
        }

        void FinishCancellation() {
            Proposals.Stop().Unblock();
            Env.TestWaitNotification(Runtime, BuildId);
            const auto& build = Build();
            UNIT_ASSERT_VALUES_EQUAL(build.State, TIndexBuildInfo::EState::Cancelled);
            UNIT_ASSERT(!SchemeShard->LockedPaths.contains(build.TablePathId));
            UNIT_ASSERT(!SchemeShard->HasTableSnapshot(build.TablePathId, build.InitiateTxId));
            TestDescribeResult(DescribePrivatePath(Runtime, "/MyRoot/Table/" + build.RebuildIndexName), {NLs::PathNotExist});
            UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(Runtime).GetPathId(), OriginalImplId);
        }
    };

    Y_UNIT_TEST(RebuildGlobalSyncRemovesRejectedMoveTxRoute) {
        TGlobalSyncRebuildCleanupTest test;
        auto& runtime = test.Runtime;
        auto& env = test.Env;
        const auto buildId = test.BuildId;
        const auto schemeShard = TTestTxConfig::SchemeShard;
        auto unlock = BlockIndexBuildUnlock(runtime, buildId);

        StartGlobalSyncRebuild(runtime, buildId);
        test.WaitForProposal(NKikimrSchemeOp::ESchemeOpMoveIndex);
        auto& moveRecord = test.Proposals.front()->Get()->Record;
        const auto moveTxId = TTxId(moveRecord.GetTxId());
        const auto schemeShardActor = test.Proposals.front()->Sender;
        const TString replacement = moveRecord.GetTransaction(0).GetMoveIndex().GetSrcPath();
        UNIT_ASSERT(test.SchemeShard->TxIdToIndexBuilds.contains(moveTxId));
        moveRecord.MutableTransaction(0)->MutableMoveIndex()->SetAllowOverwrite(false);
        test.Proposals.Unblock(1);

        test.WaitForProposal(NKikimrSchemeOp::ESchemeOpDropIndex);
        const auto dropTxId = TTxId(test.Proposals.front()->Get()->Record.GetTxId());
        UNIT_ASSERT_UNEQUAL(moveTxId, dropTxId);
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(moveTxId));
        UNIT_ASSERT(test.SchemeShard->TxIdToIndexBuilds.contains(dropTxId));
        ReplayIndexBuildTxReplies(runtime, schemeShardActor, buildId, moveTxId, NKikimrScheme::StatusSchemeError);

        test.Proposals.Stop().Unblock();
        const auto unlockTxId = UnblockIndexBuildUnlockWithDelayedApplyTxReplies(runtime, *test.SchemeShard, unlock, buildId, dropTxId);
        env.TestWaitNotification(runtime, buildId);
        const auto rejected = TestGetBuildIndex(runtime, schemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED, rejected.DebugString());
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/" + replacement), {NLs::PathNotExist});
        UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), test.OriginalImplId);

        // Reuse the replacement path while the rejected build record is still present.
        TestBuildIndex(runtime, ++test.TxId, schemeShard, "/MyRoot", "/MyRoot/Table", replacement, {"value", "key"});
        env.TestWaitNotification(runtime, test.TxId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::IndexesCount(2)});

        TestForgetBuildIndex(runtime, ++test.TxId, schemeShard, "/MyRoot", buildId);
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(moveTxId));
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(dropTxId));
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(unlockTxId));
    }

    Y_UNIT_TEST(RebuildGlobalSyncRemovesStaleTxRoutesWhileWaitingForCopy) {
        TGlobalSyncRebuildTest test;
        auto& runtime = test.Runtime;
        auto& env = test.Env;
        const auto buildId = test.BuildId;
        TTxId applyTxId;
        auto observeApply = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (ev->Cookie == buildId && record.TransactionSize() == 1 && record.GetTransaction(0).HasApplyIndexBuild()) {
                applyTxId = TTxId(record.GetTxId());
                UNIT_ASSERT(test.SchemeShard->TxIdToIndexBuilds.contains(applyTxId));
            }
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> move(runtime, [buildId](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return ev->Cookie == buildId && record.TransactionSize() == 1 && record.GetTransaction(0).HasMoveIndex();
        });
        auto unlock = BlockIndexBuildUnlock(runtime, buildId);
        StartGlobalSyncRebuild(runtime, buildId);
        runtime.WaitFor("first replacement move", [&] { return !move.empty(); }, TDuration::Seconds(30));
        const auto moveTxId = TTxId(move.front()->Get()->Record.GetTxId());
        const auto schemeShardActor = move.front()->Sender;
        UNIT_ASSERT(applyTxId);
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(applyTxId));
        UNIT_ASSERT(test.SchemeShard->TxIdToIndexBuilds.contains(moveTxId));

        auto retryAfterCopy = [&](auto& proposal, const char* destination) {
            const auto staleTxId = TTxId(proposal.front()->Get()->Record.GetTxId());
            const auto copyTxId = ++test.TxId;
            TBlockEvents<TEvTxProcessing::TEvPlanStep> copyPlan(runtime, [copyTxId](const auto& ev) {
                return AnyOf(ev->Get()->Record.GetTransactions(), [copyTxId](const auto& tx) {
                    return tx.GetTxId() == copyTxId;
                });
            });
            TestConsistentCopyTables(runtime, copyTxId, "/MyRoot", Sprintf(R"(
                CopyTableDescriptions {
                    SrcPath: "/MyRoot/Table"
                    DstPath: "%s"
                    IsBackup: true
                    OmitIndexes: true
                }
            )", destination));
            runtime.WaitFor("table copy ready to plan", [&] { return !copyPlan.empty(); }, TDuration::Seconds(30));
            TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletion> copyCompletion(runtime, [copyTxId](const auto& ev) {
                return ev->Get()->Record.GetTxId() == copyTxId;
            });
            proposal.Unblock(1);
            runtime.WaitFor("rebuild waiting for copy completion", [&] { return !copyCompletion.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(staleTxId));
            UNIT_ASSERT(proposal.empty());

            copyCompletion.Stop().Unblock();
            copyPlan.Stop().Unblock();
            env.TestWaitNotification(runtime, copyTxId);
            runtime.WaitFor("retried rebuild proposal", [&] { return !proposal.empty(); }, TDuration::Seconds(30));
            const auto retryTxId = TTxId(proposal.front()->Get()->Record.GetTxId());
            UNIT_ASSERT_UNEQUAL(staleTxId, retryTxId);
            UNIT_ASSERT(test.SchemeShard->TxIdToIndexBuilds.contains(retryTxId));
            ReplayIndexBuildTxReplies(runtime, schemeShardActor, buildId, staleTxId, NKikimrScheme::StatusMultipleModifications);
            return retryTxId;
        };

        const auto retryTxId = retryAfterCopy(move, "/MyRoot/TableBackupBeforeMove");
        move.Stop().Unblock();
        runtime.WaitFor("first rebuild unlock", [&] { return !unlock.empty(); }, TDuration::Seconds(30));
        const auto staleUnlockTxId = TTxId(unlock.front()->Get()->Record.GetTxId());
        retryAfterCopy(unlock, "/MyRoot/TableBackupBeforeUnlock");
        const auto unlockTxId = UnblockIndexBuildUnlockWithDelayedApplyTxReplies(runtime, *test.SchemeShard, unlock, buildId, retryTxId);
        env.TestWaitNotification(runtime, buildId);
        const auto schemeShard = TTestTxConfig::SchemeShard;
        const auto rebuilt = TestGetBuildIndex(runtime, schemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(rebuilt.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, rebuilt.DebugString());
        UNIT_ASSERT_UNEQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), test.OriginalImplId);

        TestForgetBuildIndex(runtime, ++test.TxId, schemeShard, "/MyRoot", buildId);
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(moveTxId));
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(retryTxId));
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(staleUnlockTxId));
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(unlockTxId));
    }

    Y_UNIT_TEST(RebuildGlobalSyncCleansUpAfterBackfillError) {
        TGlobalSyncRebuildTest test;
        auto& runtime = test.Runtime;
        const auto schemeShard = TTestTxConfig::SchemeShard;
        const auto buildId = test.BuildId;
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scanBlocker(runtime);
        StartGlobalSyncRebuild(runtime, buildId);
        runtime.WaitFor("rebuild scan request", [&] { return !scanBlocker.empty(); }, TDuration::Seconds(30));
        const auto& build = *test.SchemeShard->IndexBuilds.at(TIndexBuildId(buildId));
        UNIT_ASSERT_VALUES_EQUAL(build.State, TIndexBuildInfo::EState::Filling);
        const TString replacementPath = "/MyRoot/Table/" + build.RebuildIndexName;
        TestDescribeResult(DescribePrivatePath(runtime, replacementPath), {NLs::PathExist});

        auto failBackfill = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.GetId() == buildId) {
                record.SetStatus(NKikimrIndexBuilder::EBuildStatus::BUILD_ERROR);
            }
        });

        scanBlocker.Stop().Unblock();
        test.Env.TestWaitNotification(runtime, buildId);

        const auto failed = TestGetBuildIndex(runtime, schemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(failed.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED, failed.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(failed.DebugString(), "at Filling stage");

        TestDescribeResult(DescribePrivatePath(runtime, replacementPath), {NLs::PathNotExist});
        UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), test.OriginalImplId);

        const auto rebuilt = RebuildGlobalSyncIndex(runtime, test.Env, ++test.TxId);
        UNIT_ASSERT_VALUES_EQUAL_C(rebuilt.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, rebuilt.DebugString());
    }

    Y_UNIT_TEST(RebuildGlobalSyncCancelsAfterPartialBackfill) {
        TGlobalSyncRebuildTest test;
        auto& runtime = test.Runtime;
        const auto schemeShard = TTestTxConfig::SchemeShard;
        const auto source = GetTableShards(runtime, schemeShard, "/MyRoot/Table").front();
        TestSplitTable(runtime, ++test.TxId, "/MyRoot/Table", Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 5 } } } }
        )", source));
        test.Env.TestWaitNotification(runtime, test.TxId);
        WriteRow(runtime, ++test.TxId, "/MyRoot/Table", 1, 10, "value2");

        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        StartGlobalSyncRebuild(runtime, test.BuildId);
        runtime.WaitFor("both rebuild scans", [&] { return scans.size() == 2; }, TDuration::Seconds(30));
        scans.Unblock(1);
        runtime.WaitFor("one completed rebuild scan", [&] { return test.Build().DoneShards.size() == 1; }, TDuration::Seconds(30));
        const auto replacementPath = "/MyRoot/Table/" + test.Build().RebuildIndexName;
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, TIndexBuildInfo::EState::Filling);
        TestCancelBuildIndex(runtime, ++test.TxId, schemeShard, "/MyRoot", test.BuildId);
        scans.Stop().Unblock();
        test.Env.TestWaitNotification(runtime, test.BuildId);

        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, TIndexBuildInfo::EState::Cancelled);
        UNIT_ASSERT(!test.SchemeShard->HasTableSnapshot(test.Build().TablePathId, test.Build().InitiateTxId));
        UNIT_ASSERT(!test.SchemeShard->LockedPaths.contains(test.Build().TablePathId));
        TestDescribeResult(DescribePrivatePath(runtime, replacementPath), {NLs::PathNotExist});
        UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), test.OriginalImplId);
    }

    Y_UNIT_TEST_FLAG(RebuildGlobalSyncRetriesRejectedCleanup, Cancel) {
        TGlobalSyncRebuildCleanupTest test;
        auto& runtime = test.Runtime;
        const auto schemeShard = TTestTxConfig::SchemeShard;
        const TString originalImplPath = "/MyRoot/Table/Index/indexImplTable";
        const auto original = DescribeGlobalSyncImplTable(runtime);
        const auto& keyIds = original.GetPathDescription().GetTable().GetKeyColumnIds();
        const TStringBuf value = "value1";
        UploadRow(runtime, original, 0, {keyIds.begin(), keyIds.end()}, {},
            {TCell(value.data(), value.size()), TCell::Make(ui32{1})}, {});
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, originalImplPath), 1);
        const auto operation = Cancel ? NKikimrSchemeOp::ESchemeOpCancelIndexBuild : NKikimrSchemeOp::ESchemeOpDropIndex;
        const auto applying = Cancel ? TIndexBuildInfo::EState::Cancellation_Applying : TIndexBuildInfo::EState::Rejection_Applying;
        if constexpr (Cancel) {
            test.StartCancellation();
        } else {
            StartGlobalSyncRebuild(runtime, test.BuildId);
            test.WaitForProposal(NKikimrSchemeOp::ESchemeOpMoveIndex);
            test.Proposals.front()->Get()->Record.MutableTransaction(0)->MutableMoveIndex()->SetAllowOverwrite(false);
            test.Proposals.Unblock(1);
            test.WaitForProposal(operation);
        }

        const auto tableId = test.Build().TablePathId;
        const auto initiateId = test.Build().InitiateTxId;
        const auto replacementPath = "/MyRoot/Table/" + test.Build().RebuildIndexName;
        for (const auto delay : {TDuration::Seconds(1), TDuration::Seconds(2)}) {
            const auto rejectedId = test.Build().ApplyTxId;
            const auto actor = test.Proposals.front()->Sender;
            test.Proposals.pop_front();
            const auto rejectedAt = runtime.GetCurrentTime();
            ReplayIndexBuildTxReplies(runtime, actor, test.BuildId, rejectedId, NKikimrScheme::StatusResourceExhausted);
            test.WaitForProposal(operation);
            UNIT_ASSERT_GE(runtime.GetCurrentTime() - rejectedAt, delay);
            UNIT_ASSERT_UNEQUAL(test.Build().ApplyTxId, rejectedId);
            UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(rejectedId));
        }
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, applying);
        UNIT_ASSERT_VALUES_EQUAL(test.SchemeShard->HasTableSnapshot(tableId, initiateId), Cancel);
        UNIT_ASSERT_VALUES_EQUAL(test.SchemeShard->LockedPaths.at(tableId), test.Build().LockTxId);
        UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), test.OriginalImplId);

        if constexpr (Cancel) {
            const auto readOnlyTxId = test.Build().ApplyTxId;
            const auto readOnly = SendSchemeShardMonRequest(runtime, schemeShard,
                "/app?Page=AdminRequest&IsReadOnlyMode=1", HTTP_METHOD_POST);
            UNIT_ASSERT_STRING_CONTAINS(readOnly.Body, "IsReadOnlyMode changed from 0 to 1");
            test.Proposals.Unblock(1);
            runtime.WaitFor("read-only cleanup rejection", [&] {
                return !test.SchemeShard->TxIdToIndexBuilds.contains(readOnlyTxId);
            }, TDuration::Seconds(30));
            const auto writable = SendSchemeShardMonRequest(runtime, schemeShard,
                "/app?Page=AdminRequest&IsReadOnlyMode=0", HTTP_METHOD_POST);
            UNIT_ASSERT_STRING_CONTAINS(writable.Body, "IsReadOnlyMode changed from 1 to 0");
            test.WaitForProposal(operation);
            UNIT_ASSERT_UNEQUAL(test.Build().ApplyTxId, readOnlyTxId);
        } else {
            const auto pendingCleanupId = test.Build().ApplyTxId;
            test.Proposals.clear();
            RebootTablet(runtime, schemeShard, runtime.AllocateEdgeActor());
            test.WaitForProposal(operation);
            UNIT_ASSERT_VALUES_EQUAL(test.Build().ApplyTxId, pendingCleanupId);
        }
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, applying);

        const auto cleanupId = test.Build().ApplyTxId;
        test.Proposals.Stop().Unblock();
        test.Env.TestWaitNotification(runtime, test.BuildId);

        const auto terminal = Cancel ? TIndexBuildInfo::EState::Cancelled : TIndexBuildInfo::EState::Rejected;
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, terminal);
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(cleanupId));
        UNIT_ASSERT(!test.SchemeShard->HasTableSnapshot(tableId, initiateId));
        UNIT_ASSERT(!test.SchemeShard->LockedPaths.contains(tableId));
        TestDescribeResult(DescribePrivatePath(runtime, replacementPath), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Index"), {NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
        UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), test.OriginalImplId);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(runtime, originalImplPath), 1);
        TestForgetBuildIndex(runtime, ++test.TxId, schemeShard, "/MyRoot", test.BuildId);
    }

    Y_UNIT_TEST_FLAG(RebuildGlobalSyncKeepsOwnershipAfterRejectedCleanup, Cancel) {
        TGlobalSyncRebuildCleanupTest test(TTestEnvOptions().MaxStoredIndexBuilds(1).EnableChangefeedsOnIndexTables(true));
        auto& runtime = test.Runtime;
        const auto schemeShard = TTestTxConfig::SchemeShard;
        if constexpr (Cancel) {
            test.StartCancellation();
            test.Proposals.front()->Get()->Record.MutableTransaction(0)->MutableCancelIndexBuild()->SetTablePath("/MyRoot/Missing");
        } else {
            StartGlobalSyncRebuild(runtime, test.BuildId);
            test.WaitForProposal(NKikimrSchemeOp::ESchemeOpMoveIndex);
            test.Proposals.front()->Get()->Record.MutableTransaction(0)->MutableMoveIndex()->SetAllowOverwrite(false);
            test.Proposals.Unblock(1);
            test.WaitForProposal(NKikimrSchemeOp::ESchemeOpDropIndex);
            test.Proposals.front()->Get()->Record.MutableTransaction(0)->MutableDropIndex()->SetIndexName("Index");
        }
        const auto tableId = test.Build().TablePathId;
        const auto initiateId = test.Build().InitiateTxId;
        const auto rejectedCleanupId = test.Build().ApplyTxId;
        const auto replacement = test.Build().RebuildIndexName;
        const auto replacementPath = "/MyRoot/Table/" + replacement;
        const auto applying = Cancel ? TIndexBuildInfo::EState::Cancellation_Applying : TIndexBuildInfo::EState::Rejection_Applying;
        const auto terminalState = Cancel ? TIndexBuildInfo::EState::Cancelled : TIndexBuildInfo::EState::Rejected;
        const auto checkOriginal = [&] {
            const auto description = DescribePath(runtime, "/MyRoot/Table");
            const auto& table = description.GetPathDescription().GetTable();
            UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 1);
            const auto& index = table.GetTableIndexes(0);
            UNIT_ASSERT_VALUES_EQUAL(index.GetName(), "Index");
            UNIT_ASSERT_VALUES_EQUAL(index.GetState(), NKikimrSchemeOp::EIndexStateReady);
            UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), test.OriginalImplId);
        };

        test.Proposals.Unblock(1);
        runtime.WaitFor("cleanup rejection", [&] { return !test.SchemeShard->TxIdToIndexBuilds.contains(rejectedCleanupId); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, applying);
        UNIT_ASSERT_STRING_CONTAINS(test.Build().GetIssue(), "GLOBAL SYNC rebuild cleanup paused");
        if constexpr (!Cancel) {
            UNIT_ASSERT_STRING_CONTAINS(test.Build().GetIssue(), "Cleanup does not match the GLOBAL SYNC rebuild");
        }
        UNIT_ASSERT_VALUES_EQUAL(test.SchemeShard->LockedPaths.at(tableId), test.Build().LockTxId);
        UNIT_ASSERT_VALUES_EQUAL(test.SchemeShard->HasTableSnapshot(tableId, initiateId), Cancel);
        checkOriginal();

        TestDescribeResult(DescribePrivatePath(runtime, replacementPath), {NLs::IndexState(NKikimrSchemeOp::EIndexStateWriteOnly)});
        TestCreateTable(runtime, ++test.TxId, "/MyRoot", R"(
            Name: "Other"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        test.Env.TestWaitNotification(runtime, test.TxId);
        TestBuildIndex(runtime, ++test.TxId, schemeShard, "/MyRoot", "/MyRoot/Other", replacement, {"value"});
        test.Env.TestWaitNotification(runtime, test.TxId);
        const auto other = DescribePath(runtime, "/MyRoot/Other");
        const auto& otherTable = other.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(otherTable.TableIndexesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(otherTable.GetTableIndexes(0).GetName(), replacement);
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, applying);
        checkOriginal();

        TestForgetBuildIndex(runtime, ++test.TxId, schemeShard, "/MyRoot", test.BuildId, Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT(!test.Build().ApplyTxId);
        UNIT_ASSERT(test.Proposals.empty());

        const auto legacyCleanupId = Cancel ? ++test.TxId : 0;
        if constexpr (Cancel) {
            // Older SchemeShards persisted cleanup launched by Forget in the terminal state.
            const auto unlockId = ++test.TxId;
            TestUnlock(runtime, schemeShard, unlockId, ui64(test.Build().LockTxId), "/MyRoot", "Table");
            test.Env.TestWaitNotification(runtime, unlockId);

            const TVector<TExpectedResult> cannotPublish{{NKikimrScheme::StatusPreconditionFailed,
                "A GLOBAL SYNC rebuild replacement can only be published by MoveIndex"}};
            TestCreateCdcStream(runtime, ++test.TxId, replacementPath, R"(
                TableName: "indexImplTable"
                StreamDescription { Name: "Stream" Mode: ECdcStreamModeKeysOnly Format: ECdcStreamFormatProto }
            )", cannotPublish);
            TestAlterTable(runtime, ++test.TxId, replacementPath, R"(
                Name: "indexImplTable" PartitionConfig { FollowerCount: 1 }
            )", cannotPublish);

            LocalMiniKQL(runtime, schemeShard, Sprintf(R"(
                ((let key '('('Id (Uint64 '%lu))))
                 (let value '('('State (Uint32 '%u)) '('ApplyTxId (Uint64 '%lu))
                              '('UnlockTxId (Uint64 '%lu)) '('UnlockTxStatus (Uint32 '%u))
                              '('UnlockTxDone (Bool 'true)) '('EndTime (Uint64 '1))))
                 (return (AsList (UpdateRow 'IndexBuild key value))))
            )", test.BuildId, ui32(terminalState), legacyCleanupId, unlockId, ui32(NKikimrScheme::StatusAccepted)));
        }
        RebootTablet(runtime, schemeShard, runtime.AllocateEdgeActor());
        test.WaitForProposal(Cancel ? NKikimrSchemeOp::ESchemeOpCancelIndexBuild : NKikimrSchemeOp::ESchemeOpDropIndex);
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, applying);
        UNIT_ASSERT_UNEQUAL(test.Build().ApplyTxId, rejectedCleanupId);
        if (legacyCleanupId) {
            UNIT_ASSERT_VALUES_EQUAL(test.Build().ApplyTxId, TTxId(legacyCleanupId));
            UNIT_ASSERT(!TestGetBuildIndex(runtime, schemeShard, "/MyRoot", test.BuildId).GetIndexBuild().HasEndTime());
        }
        test.Proposals.Stop().Unblock();
        test.Env.TestWaitNotification(runtime, test.BuildId);
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, terminalState);
        UNIT_ASSERT(TestGetBuildIndex(runtime, schemeShard, "/MyRoot", test.BuildId).GetIndexBuild().HasEndTime());
        UNIT_ASSERT(!test.SchemeShard->HasTableSnapshot(tableId, initiateId));
        UNIT_ASSERT(!test.SchemeShard->LockedPaths.contains(tableId));
        TestDescribeResult(DescribePrivatePath(runtime, replacementPath), {NLs::PathNotExist});
        TestForgetBuildIndex(runtime, ++test.TxId, schemeShard, "/MyRoot", test.BuildId);
        checkOriginal();

        EnableGlobalSyncRebuild(runtime);
        const auto rebuilt = RebuildGlobalSyncIndex(runtime, test.Env, ++test.TxId);
        UNIT_ASSERT_VALUES_EQUAL_C(rebuilt.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, rebuilt.DebugString());
    }

    Y_UNIT_TEST(RebuildGlobalSyncCleanupRefusesConcurrentSplit) {
        TGlobalSyncRebuildCleanupTest test;
        auto& runtime = test.Runtime;
        const auto schemeShard = TTestTxConfig::SchemeShard;
        test.StartCancellation();
        const auto cleanupId = test.Build().ApplyTxId;

        TBlockEvents<TEvDataShard::TEvSplit> split(runtime);
        const auto source = GetTableShards(runtime, schemeShard, "/MyRoot/Table").front();
        const auto splitId = ++test.TxId;
        auto* request = SplitTableRequest(splitId, "/MyRoot/Table", Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 5 } } } }
        )", source));
        request->Record.MutableTransaction(0)->MutableLockGuard()->SetOwnerTxId(ui64(test.Build().LockTxId));
        AsyncSend(runtime, schemeShard, request);
        TestModificationResult(runtime, splitId);
        runtime.WaitFor("table split in flight", [&] { return !split.empty(); }, TDuration::Seconds(30));
        test.Proposals.Unblock(1);
        runtime.WaitFor("rebuild waiting for split completion", [&] {
            return test.Build().DependencyTxIds.contains(TTxId(splitId));
        }, TDuration::Seconds(30));
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(cleanupId));
        UNIT_ASSERT(test.Proposals.empty());
        UNIT_ASSERT(test.SchemeShard->HasTableSnapshot(test.Build().TablePathId, test.Build().InitiateTxId));

        split.Stop().Unblock();
        test.WaitForProposal(NKikimrSchemeOp::ESchemeOpCancelIndexBuild);
        test.FinishCancellation();
        TestForgetBuildIndex(runtime, ++test.TxId, schemeShard, "/MyRoot", test.BuildId);
        UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), test.OriginalImplId);
    }

    Y_UNIT_TEST(RebuildGlobalSyncRejectsUnrelatedMoveSource) {
        TGlobalSyncRebuildCleanupTest test;
        auto& runtime = test.Runtime;
        const auto schemeShard = TTestTxConfig::SchemeShard;
        TestBuildIndex(runtime, ++test.TxId, schemeShard, "/MyRoot", "/MyRoot/Table", "Other", {"value", "key"});
        test.Env.TestWaitNotification(runtime, test.TxId);
        const auto otherPathId = DescribePrivatePath(runtime, "/MyRoot/Table/Other").GetPathId();

        StartGlobalSyncRebuild(runtime, test.BuildId);
        test.WaitForProposal(NKikimrSchemeOp::ESchemeOpMoveIndex);
        test.Proposals.front()->Get()->Record.MutableTransaction(0)->MutableMoveIndex()->SetSrcPath("Other");
        test.Proposals.Stop().Unblock();
        test.Env.TestWaitNotification(runtime, test.BuildId);
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, TIndexBuildInfo::EState::Rejected);
        UNIT_ASSERT_STRING_CONTAINS(test.Build().GetIssue(), "Move does not match the GLOBAL SYNC rebuild");
        UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), test.OriginalImplId);
        UNIT_ASSERT_VALUES_EQUAL(DescribePrivatePath(runtime, "/MyRoot/Table/Other").GetPathId(), otherPathId);
    }

    Y_UNIT_TEST_FLAG(RebuildGlobalSyncRejectsMismatchedPublication, Move) {
        TGlobalSyncRebuildTest test;
        constexpr auto operation = Move ? NKikimrSchemeOp::ESchemeOpMoveIndex : NKikimrSchemeOp::ESchemeOpApplyIndexBuild;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> propose(test.Runtime, [&](const auto& ev) {
            return ev->Cookie == test.BuildId && ev->Get()->Record.GetTransaction(0).GetOperationType() == operation;
        });
        StartGlobalSyncRebuild(test.Runtime, test.BuildId);
        test.Runtime.WaitFor("rebuild proposal", [&] { return !propose.empty(); }, TDuration::Seconds(30));
        auto& transaction = *propose.front()->Get()->Record.MutableTransaction(0);
        if constexpr (Move) {
            transaction.MutableMoveIndex()->SetDstPath("Unexpected");
        } else {
            transaction.MutableApplyIndexBuild()->ClearBuildIndexId();
        }
        propose.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, test.BuildId);
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, TIndexBuildInfo::EState::Rejected);
        UNIT_ASSERT_STRING_CONTAINS(test.Build().GetIssue(), "does not match the GLOBAL SYNC rebuild");
        TestDescribeResult(DescribePrivatePath(test.Runtime, "/MyRoot/Table/Unexpected"), {NLs::PathNotExist});
        UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(test.Runtime).GetPathId(), test.OriginalImplId);
    }

    Y_UNIT_TEST(RebuildGlobalSyncBlocksMigrationWithPendingCleanup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto schemeShard = TTestTxConfig::SchemeShard;
        const TString database = "/MyRoot/Tenant";
        ui64 txId = 100;
        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
        )");
        env.TestWaitNotification(runtime, txId);
        CreateGlobalSyncRebuildTestTable(runtime, env, txId, {}, database);

        const auto implPath = database + "/Table/Index/indexImplTable";
        const auto oldIndexId = DescribePrivatePath(runtime, implPath).GetPathId();
        StartGlobalSyncRebuild(runtime, ++txId, database);
        env.TestWaitNotification(runtime, txId);
        const auto completed = TestGetBuildIndex(runtime, schemeShard, database, txId);
        UNIT_ASSERT_VALUES_EQUAL_C(completed.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, completed.DebugString());
        UNIT_ASSERT_UNEQUAL(DescribePrivatePath(runtime, implPath).GetPathId(), oldIndexId);

        const auto buildId = ++txId;
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scan(runtime);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> cleanup(runtime, [buildId](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return ev->Cookie == buildId && record.TransactionSize() == 1 && record.GetTransaction(0).HasCancelIndexBuild();
        });
        StartGlobalSyncRebuild(runtime, buildId, database);
        runtime.WaitFor("rebuild scan request", [&] { return !scan.empty(); }, TDuration::Seconds(30));
        TestCancelBuildIndex(runtime, ++txId, schemeShard, database, buildId);
        runtime.WaitFor("rebuild cleanup", [&] { return !cleanup.empty(); }, TDuration::Seconds(30));
        auto* cancel = cleanup.front()->Get()->Record.MutableTransaction(0)->MutableCancelIndexBuild();
        const auto cleanupTxId = cleanup.front()->Get()->Record.GetTxId();
        const auto replacement = cancel->GetIndexName();
        cancel->SetTablePath(database + "/Missing");
        TWaitForFirstEvent<TEvSchemeShard::TEvModifySchemeTransactionResult> rejected(runtime, [cleanupTxId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == cleanupTxId;
        });
        cleanup.Stop().Unblock();
        rejected.Wait(TDuration::Seconds(30));
        const auto result = TestGetBuildIndex(runtime, schemeShard, database, buildId);
        UNIT_ASSERT_VALUES_EQUAL(result.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLATION);
        TestDescribeResult(DescribePrivatePath(runtime, database + "/Table/" + replacement), {NLs::PathExist});
        TestUpgradeSubDomain(runtime, ++txId, "/MyRoot", "Tenant", {{NKikimrScheme::StatusMultipleModifications,
            "Cannot migrate a GLOBAL SYNC rebuild replacement before cleanup"}});
    }

    ui64 LoseRebuildUnlockReply(TGlobalSyncRebuildCleanupTest& test) {
        auto& runtime = test.Runtime;
        auto unlock = BlockIndexBuildUnlock(runtime, test.BuildId);
        test.Proposals.Stop().Unblock();
        runtime.WaitFor("rebuild unlock", [&] { return !unlock.empty(); }, TDuration::Seconds(30));
        const auto txId = unlock.front()->Get()->Record.GetTxId();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> accepted(runtime, [txId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == txId;
        });
        unlock.Stop().Unblock();
        runtime.WaitFor("accepted unlock reply", [&] { return !accepted.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(accepted.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        accepted.Stop();
        accepted.clear();
        UNIT_ASSERT(!test.SchemeShard->LockedPaths.contains(test.Build().TablePathId));
        UNIT_ASSERT_VALUES_EQUAL(test.Build().UnlockTxStatus, NKikimrScheme::StatusSuccess);
        return txId;
    }

    Y_UNIT_TEST_FLAG(GlobalSyncRebuildRecoversCleanupUnlock, Cancel) {
        TGlobalSyncRebuildCleanupTest test;
        if constexpr (Cancel) {
            test.StartCancellation();
        } else {
            StartGlobalSyncRebuild(test.Runtime, test.BuildId);
            test.WaitForProposal(NKikimrSchemeOp::ESchemeOpMoveIndex);
            test.Proposals.front()->Get()->Record.MutableTransaction(0)->MutableMoveIndex()->SetAllowOverwrite(false);
        }
        const auto unlockId = LoseRebuildUnlockReply(test);
        test.Env.TestWaitNotification(test.Runtime, unlockId);
        const auto laterLockId = ++test.TxId;
        TestLock(test.Runtime, laterLockId, "/MyRoot", "Table");
        test.Env.TestWaitNotification(test.Runtime, laterLockId);
        const auto issue = test.Build().GetIssue();
        RebootTablet(test.Runtime, TTestTxConfig::SchemeShard, test.Runtime.AllocateEdgeActor());
        test.Env.TestWaitNotification(test.Runtime, test.BuildId);
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, Cancel ? TIndexBuildInfo::EState::Cancelled : TIndexBuildInfo::EState::Rejected);
        UNIT_ASSERT_VALUES_EQUAL(test.Build().GetIssue(), issue);
        UNIT_ASSERT(test.Build().UnlockTxDone);
        UNIT_ASSERT_VALUES_EQUAL(test.SchemeShard->LockedPaths.at(test.Build().TablePathId), TTxId(laterLockId));
        UNIT_ASSERT_VALUES_EQUAL(DescribeGlobalSyncImplTable(test.Runtime).GetPathId(), test.OriginalImplId);
    }

    Y_UNIT_TEST_FLAG(RebuildGlobalSyncRejectsDroppedTableDuringLocking, Proposed) {
        TGlobalSyncRebuildTest test;
        auto& runtime = test.Runtime;
        TBlockEvents<TEvTxAllocatorClient::TEvAllocateResult> allocated(runtime, [&](const auto& ev) {
            return !Proposed && ev->Cookie == test.BuildId;
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposed(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return Proposed && ev->Cookie == test.BuildId && record.TransactionSize() == 1
                && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock;
        });
        AsyncStartGlobalSyncRebuild(runtime, test.BuildId);
        runtime.WaitFor("initial lock allocation or proposal", [&] { return !allocated.empty() || !proposed.empty(); }, TDuration::Seconds(30));
        const auto lockTxId = TTxId(Proposed ? proposed.front()->Get()->Record.GetTxId() : allocated.front()->Get()->TxIds.front());
        const auto oldPathId = test.Build().TablePathId;

        TestDropTable(runtime, ++test.TxId, "/MyRoot", "Table");
        test.Env.TestWaitNotification(runtime, test.TxId);
        runtime.WaitFor("dropped table path cleanup", [&] { return !test.SchemeShard->PathsById.contains(oldPathId); }, TDuration::Seconds(30));
        CreateGlobalSyncRebuildTestTable(runtime, test.Env, test.TxId);
        const auto newPathId = TPath::Resolve("/MyRoot/Table", test.SchemeShard).Base()->PathId;
        UNIT_ASSERT_UNEQUAL(newPathId, oldPathId);

        allocated.Stop().Unblock();
        proposed.Stop().Unblock();
        TAutoPtr<IEventHandle> handle;
        const auto* response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(handle, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL_C(response->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED, response->Record.DebugString());
        UNIT_ASSERT(!test.SchemeShard->LockedPaths.contains(newPathId));
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(lockTxId));
        UNIT_ASSERT(!test.SchemeShard->IndexBuilds.contains(TIndexBuildId(test.BuildId)));
    }

    Y_UNIT_TEST(GlobalSyncRebuildRecoversUnlockAfterTableDrop) {
        TGlobalSyncRebuildCleanupTest test;
        StartGlobalSyncRebuild(test.Runtime, test.BuildId);
        test.WaitForProposal(NKikimrSchemeOp::ESchemeOpMoveIndex);
        const auto unlockId = LoseRebuildUnlockReply(test);
        test.Env.TestWaitNotification(test.Runtime, unlockId);

        const auto tableId = test.Build().TablePathId;
        TestDropTable(test.Runtime, ++test.TxId, "/MyRoot", "Table");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        test.Runtime.WaitFor("dropped table path cleanup", [&] {
            return !test.SchemeShard->PathsById.contains(tableId);
        }, TDuration::Seconds(30));
        RebootTablet(test.Runtime, TTestTxConfig::SchemeShard, test.Runtime.AllocateEdgeActor());
        test.Env.TestWaitNotification(test.Runtime, test.BuildId);
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, TIndexBuildInfo::EState::Done);
        UNIT_ASSERT(test.Build().UnlockTxDone);
    }

    Y_UNIT_TEST(GlobalSyncRebuildWaitsForUnlockPlanAfterRestart) {
        TGlobalSyncRebuildCleanupTest test;
        auto& runtime = test.Runtime;
        test.StartCancellation();
        ui64 unlockId = 0;
        TBlockEvents<TEvTxProcessing::TEvPlanStep> plan(runtime, [&](const auto& ev) {
            const auto target = unlockId ? unlockId : ui64(test.Build().UnlockTxId);
            return AnyOf(ev->Get()->Record.GetTransactions(), [target](const auto& tx) {
                return tx.GetTxId() == target;
            });
        });
        unlockId = LoseRebuildUnlockReply(test);
        runtime.WaitFor("DropLock at planning", [&] { return !plan.empty(); }, TDuration::Seconds(30));

        TWaitForFirstEvent<TEvSchemeShard::TEvNotifyTxCompletionRegistered> subscribed(runtime, [unlockId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == unlockId;
        });
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        subscribed.Wait(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, TIndexBuildInfo::EState::Cancellation_Unlocking);
        UNIT_ASSERT(!test.Build().UnlockTxDone);

        plan.Stop().Unblock();
        test.Env.TestWaitNotification(runtime, test.BuildId);
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, TIndexBuildInfo::EState::Cancelled);
    }

    Y_UNIT_TEST(GlobalSyncRebuildCleanupSkipsCompletedProposalAfterRestart) {
        TGlobalSyncRebuildCleanupTest test;
        test.StartCancellation();
        const auto cleanupTxId = ui64(test.Build().ApplyTxId);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> cleanupResult(test.Runtime, [cleanupTxId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == cleanupTxId;
        });
        test.Proposals.Unblock(1);
        test.Runtime.WaitFor("accepted cleanup reply", [&] { return !cleanupResult.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(cleanupResult.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        test.Env.TestWaitNotification(test.Runtime, cleanupTxId);
        UNIT_ASSERT_VALUES_EQUAL(test.Build().ApplyTxStatus, NKikimrScheme::StatusSuccess);
        UNIT_ASSERT(!test.SchemeShard->HasTableSnapshot(test.Build().TablePathId, test.Build().InitiateTxId));

        auto unlock = BlockIndexBuildUnlock(test.Runtime, test.BuildId);
        RebootTablet(test.Runtime, TTestTxConfig::SchemeShard, test.Runtime.AllocateEdgeActor());
        test.Runtime.WaitFor("unlock after restart", [&] { return !unlock.empty() || !test.Proposals.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(test.Proposals.empty());
        UNIT_ASSERT(!test.SchemeShard->TxIdToIndexBuilds.contains(TTxId(cleanupTxId)));
        unlock.Stop().Unblock();
        test.FinishCancellation();
    }

    void CheckGlobalSyncRebuildWaitsForPublicationAfterRestart(bool cancel) {
        TGlobalSyncRebuildCleanupTest test;
        auto& runtime = test.Runtime;
        if (cancel) {
            test.StartCancellation();
        } else {
            StartGlobalSyncRebuild(runtime, test.BuildId);
            test.WaitForProposal(NKikimrSchemeOp::ESchemeOpMoveIndex);
            TestCancelBuildIndex(runtime, ++test.TxId, TTestTxConfig::SchemeShard, "/MyRoot", test.BuildId,
                {Ydb::StatusIds::PRECONDITION_FAILED});
            // Replacement identity must survive retirement of a completed phase's route.
            UNIT_ASSERT(test.SchemeShard->TxIdToIndexBuilds.erase(test.Build().InitiateTxId));
        }

        const auto* replacement = test.Build().FindRebuildReplacementPath(*test.SchemeShard);
        UNIT_ASSERT(replacement);
        const auto replacementId = replacement->PathId;
        const auto txId = test.Build().ApplyTxId;
        const auto tableId = test.Build().TablePathId;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> accepted(runtime, [txId](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.GetTxId() == ui64(txId) && record.GetStatus() == NKikimrScheme::StatusAccepted;
        });
        TBlockEvents<NSchemeBoard::NSchemeshardEvents::TEvUpdateAck> publication(runtime, [txId, tableId](const auto& ev) {
            return ev->Cookie == ui64(txId) && ev->Get()->GetPathId() == tableId;
        });
        TBlockEvents<TEvPrivate::TEvProgressOperation> beforeBarrier(runtime, [&](const auto& ev) {
            const auto& progress = *ev->Get();
            if (cancel || progress.TxId != ui64(txId)) {
                return false;
            }
            const auto* part = test.SchemeShard->FindTx(TOperationId(txId, progress.TxPartId));
            return part && part->TxType == TTxState::TxUpdateMainTableOnIndexMove && part->State == TTxState::DeletePathBarrier;
        });
        test.Proposals.Stop().Unblock();
        if (!cancel) {
            runtime.WaitFor("planned MoveIndex before rename barrier", [&] { return !beforeBarrier.empty(); }, TDuration::Seconds(30));
            beforeBarrier.clear();
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            beforeBarrier.Stop().Unblock();
        }
        runtime.WaitFor("local completion with pending publication", [&] {
            return !accepted.empty() && test.SchemeShard->Publications.contains(txId);
        }, TDuration::Seconds(30));
        UNIT_ASSERT(!test.SchemeShard->Operations.contains(txId));
        accepted.Stop();
        accepted.clear();

        bool subscribed = false;
        auto observer = runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletionRegistered>([&](const auto& ev) {
            subscribed |= ev->Get()->Record.GetTxId() == ui64(txId);
        });
        auto unlock = BlockIndexBuildUnlock(runtime, test.BuildId);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("publication subscription or unlock", [&] {
            return subscribed || !unlock.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT(subscribed);
        UNIT_ASSERT(unlock.empty());
        UNIT_ASSERT(test.SchemeShard->LockedPaths.contains(tableId));
        UNIT_ASSERT_VALUES_EQUAL(test.Build().ApplyTxId, txId);
        UNIT_ASSERT(!test.Build().ApplyTxDone);

        publication.Stop().Unblock();
        unlock.Stop().Unblock();
        if (cancel) {
            test.FinishCancellation();
        } else {
            test.Env.TestWaitNotification(runtime, test.BuildId);
            UNIT_ASSERT_VALUES_EQUAL(test.Build().State, TIndexBuildInfo::EState::Done);
            UNIT_ASSERT(!test.SchemeShard->LockedPaths.contains(tableId));
            UNIT_ASSERT(!test.SchemeShard->Indexes.contains(replacementId));
            runtime.WaitFor("published replacement path cleanup", [&] {
                return !test.SchemeShard->PathsById.contains(replacementId);
            }, TDuration::Seconds(30));
            UNIT_ASSERT_UNEQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), test.OriginalImplId);
            const auto current = DescribePath(runtime, "/MyRoot/Table");
            UNIT_ASSERT_VALUES_EQUAL(current.GetPathDescription().GetTable().GetTableIndexes(0).GetState(),
                NKikimrSchemeOp::EIndexStateReady);
        }
    }

    Y_UNIT_TEST(GlobalSyncRebuildWaitsForMovePublicationAfterRestart) {
        CheckGlobalSyncRebuildWaitsForPublicationAfterRestart(false);
    }

    Y_UNIT_TEST(GlobalSyncRebuildCleanupWaitsForPublicationAfterRestart) {
        CheckGlobalSyncRebuildWaitsForPublicationAfterRestart(true);
    }

    Y_UNIT_TEST(RebuildGlobalSyncIgnoresCompletedPhaseRepliesDuringBackfill) {
        TGlobalSyncRebuildTest test;
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scan(test.Runtime);
        StartGlobalSyncRebuild(test.Runtime, test.BuildId);
        test.Runtime.WaitFor("rebuild scan request", [&] { return !scan.empty(); }, TDuration::Seconds(30));

        const auto schemeShardActor = test.SchemeShard->SelfId();
        ReplayIndexBuildTxReplies(test.Runtime, schemeShardActor, test.BuildId, test.Build().LockTxId, NKikimrScheme::StatusAccepted);
        ReplayIndexBuildTxReplies(test.Runtime, schemeShardActor, test.BuildId, test.Build().InitiateTxId, NKikimrScheme::StatusAccepted);

        scan.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, test.BuildId);
        UNIT_ASSERT_VALUES_EQUAL(test.Build().State, TIndexBuildInfo::EState::Done);
    }

    void CheckGlobalSyncRebuildWithLostProposalReply(NKikimrSchemeOp::EOperationType phase) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto schemeShard = TTestTxConfig::SchemeShard;
        const bool lockPhase = phase == NKikimrSchemeOp::ESchemeOpCreateLock;
        if (lockPhase) {
            auto* limit = runtime.GetAppData().SchemeShardConfig.AddInFlightCounterConfig();
            limit->SetType(COUNTER_IN_FLIGHT_OPS_TxCreateLock);
            limit->SetInFlightLimit(1);
            RebootTablet(runtime, schemeShard, runtime.AllocateEdgeActor());
        }
        ui64 txId = 100;
        CreateGlobalSyncRebuildTestTable(runtime, env, txId);
        if (lockPhase) {
            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "OtherTable"
                Columns { Name: "key" Type: "Uint64" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);
        }
        const auto originalId = DescribeGlobalSyncImplTable(runtime).GetPathId();
        const auto buildId = ++txId;

        ui64 completedTxId = 0;
        auto observeProposals = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (!completedTxId && ev->Cookie == buildId && record.TransactionSize() == 1 && record.GetTransaction(0).GetOperationType() == phase) {
                completedTxId = record.GetTxId();
            }
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> accepted(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return completedTxId && record.GetTxId() == completedTxId && record.GetStatus() == NKikimrScheme::StatusAccepted;
        });

        AsyncStartGlobalSyncRebuild(runtime, buildId);
        runtime.WaitFor("accepted rebuild proposal", [&] { return !accepted.empty(); }, TDuration::Seconds(30));
        env.TestWaitNotification(runtime, completedTxId);
        accepted.Stop();
        accepted.clear();

        const auto competingLock = ++txId;
        TBlockEvents<TEvTxProcessing::TEvPlanStep> competingPlan(runtime, [competingLock](const auto& ev) {
            return AnyOf(ev->Get()->Record.GetTransactions(), [competingLock](const auto& tx) {
                return tx.GetTxId() == competingLock;
            });
        });
        if (lockPhase) {
            TestLock(runtime, competingLock, "/MyRoot", "OtherTable");
            runtime.WaitFor("other table lock at planning", [&] { return !competingPlan.empty(); }, TDuration::Seconds(30));
        }

        TWaitForFirstEvent<TEvSchemeShard::TEvModifySchemeTransaction> initiate(runtime, [buildId](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return ev->Cookie == buildId && record.TransactionSize() == 1 && record.GetTransaction(0).HasInitiateIndexBuild();
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> replay(runtime, [lockPhase, buildId, completedTxId](const auto& ev) {
            return lockPhase && ev->Cookie == buildId && ev->Get()->Record.GetTxId() == completedTxId;
        });
        RebootTablet(runtime, schemeShard, runtime.AllocateEdgeActor());
        if (lockPhase) {
            runtime.WaitFor("replayed lock result", [&] { return !replay.empty(); }, TDuration::Seconds(30));
            const auto& result = replay.front()->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NKikimrScheme::StatusResourceExhausted, result.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetReason(), "TxCreateLock");
            replay.Stop().Unblock();
            initiate.Wait(TDuration::Seconds(30));
            competingPlan.Stop().Unblock();
            env.TestWaitNotification(runtime, competingLock);
        }
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, schemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        UNIT_ASSERT_UNEQUAL(DescribeGlobalSyncImplTable(runtime).GetPathId(), originalId);
    }

    Y_UNIT_TEST(RebuildGlobalSyncRecoversCompletedLockAtInFlightLimit) {
        CheckGlobalSyncRebuildWithLostProposalReply(NKikimrSchemeOp::ESchemeOpCreateLock);
    }

    Y_UNIT_TEST(RebuildGlobalSyncRecoversCompletedInitiate) {
        CheckGlobalSyncRebuildWithLostProposalReply(NKikimrSchemeOp::ESchemeOpCreateIndexBuild);
    }

    Y_UNIT_TEST(RebuildGlobalSyncRecoversCompletedApply) {
        CheckGlobalSyncRebuildWithLostProposalReply(NKikimrSchemeOp::ESchemeOpApplyIndexBuild);
    }

    Y_UNIT_TEST(RebuildGlobalSyncRecoversCompletedMove) {
        CheckGlobalSyncRebuildWithLostProposalReply(NKikimrSchemeOp::ESchemeOpMoveIndex);
    }

    Y_UNIT_TEST(RebuildGlobalSyncRecoversCompletedUnlock) {
        CheckGlobalSyncRebuildWithLostProposalReply(NKikimrSchemeOp::ESchemeOpDropLock);
    }

    void DropIndex(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              Type: %s
              KeyColumnNames: ["value0"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue1"
              Type: %s
              KeyColumnNames: ["value1"]
            }
        )", NKikimrSchemeOp::EIndexType_Name(indexType).c_str(), NKikimrSchemeOp::EIndexType_Name(indexType).c_str()));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3),
                            NLs::IndexesCount(2)});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndexByValue0"),
                           {NLs::Finished,
                            NLs::IndexType(indexType),
                            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
                            NLs::IndexKeys({"value0"})});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndexByValue0/indexImplTable"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3)});

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            IndexName: "UserDefinedIndexByValue0"
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(5),
                            NLs::IndexesCount(1)});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndexByValue0"),
                           {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndexByValue0/indexImplTable"),
                           {NLs::PathNotExist});

        TestCopyTable(runtime, ++txId, "/MyRoot", "Copy", "/MyRoot/Table");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(5),
                            NLs::IndexesCount(1)});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndexByValue1"),
                           {NLs::PathExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndexByValue1/indexImplTable"),
                           {NLs::PathExist});


        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Copy");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(DropIndex) {
        DropIndex(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(DropIndexUniq) {
        DropIndex(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    void RejectsDropIndex(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key"   Type: "Uint64" }
              Columns { Name: "value0" Type: "Utf8" }
              Columns { Name: "value1" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "UserDefinedIndexByValue0"
              Type: %s
              KeyColumnNames: ["value0"]
            }
        )", NKikimrSchemeOp::EIndexType_Name(indexType).c_str()));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3),
                            NLs::IndexesCount(1)});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndexByValue0"),
                           {NLs::Finished,
                            NLs::IndexType(indexType),
                            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
                            NLs::IndexKeys({"value0"})});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndexByValue0/indexImplTable"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(3)});

        TestDropTableIndex(runtime, ++txId, "/MyRoot/NotExist", R"(
            TableName: "Table"
            IndexName: "UserDefinedIndexByValue0"
        )", {NKikimrScheme::StatusPathDoesNotExist});
        env.TestWaitNotification(runtime, txId);

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "NotExist"
            IndexName: "UserDefinedIndexByValue0"
        )", {NKikimrScheme::StatusPathDoesNotExist});
        env.TestWaitNotification(runtime, txId);

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            IndexName: "NotExist"
        )", {NKikimrScheme::StatusPathDoesNotExist});
        env.TestWaitNotification(runtime, txId);

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            IndexName: "UserDefinedIndexByValue0"
        )");
        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            IndexName: "UserDefinedIndexByValue0"
        )", {NKikimrScheme::StatusMultipleModifications});
        env.TestWaitNotification(runtime, {txId, txId - 1});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::Finished,
                            NLs::PathVersionEqual(5),
                            NLs::IndexesCount(0)});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndexByValue0"),
                           {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/UserDefinedIndexByValue0/indexImplTable"),
                           {NLs::PathNotExist});

        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(RejectsDropIndex) {
        RejectsDropIndex(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(RejectsDropIndexUniq) {
        RejectsDropIndex(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    void CancelBuild(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        // Just create main table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32" }
              Columns { Name: "index"   Type: "Uint32" }
              Columns { Name: "value"   Type: "Utf8"   }
              KeyColumnNames: ["key"]
              UniformPartitionsCount: 10
        )");
        env.TestWaitNotification(runtime, txId);

        auto fnWriteRow = [&] (ui64 tabletId, ui32 key, ui32 index, TString value, const char* table) {
            TString writeQuery = Sprintf(R"(
                (
                    (let key   '( '('key   (Uint32 '%u ) ) ) )
                    (let row   '( '('index (Uint32 '%u ) )  '('value (Utf8 '%s) ) ) )
                    (return (AsList (UpdateRow '__user__%s key row) ))
                )
            )", key, index, value.c_str(), table);
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, writeQuery, result, err);
            UNIT_ASSERT_VALUES_EQUAL(err, "");
            UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::EReplyStatus::OK);;
        };
        for (ui32 delta = 0; delta < 101; ++delta) {
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 1 + delta, 1000 + delta, "aaaa", "Table");
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(0),
                            NLs::PathVersionEqual(3)});

        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"index1", indexType, {"index"}, {}, {}});
        ui64 buildIndexId = txId;

        auto listing = TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 1);

        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexId);

        env.TestWaitNotification(runtime, buildIndexId);

        auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexId);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
        UNIT_ASSERT(descr.GetIndexBuild().HasStartTime());
        UNIT_ASSERT(descr.GetIndexBuild().HasEndTime());

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(0),
                            NLs::PathVersionEqual(6)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/index1", true, true, true),
                           {NLs::PathNotExist});
    }

    Y_UNIT_TEST(CancelBuild) {
        CancelBuild(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(CancelBuildUniq) {
        CancelBuild(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    void RejectsCancel(NKikimrSchemeOp::EIndexType indexType) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        // Just create main table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32" }
              Columns { Name: "index"   Type: "Uint32" }
              Columns { Name: "value"   Type: "Utf8"   }
              KeyColumnNames: ["key"]
              UniformPartitionsCount: 10
        )");
        env.TestWaitNotification(runtime, txId);

        auto fnWriteRow = [&] (ui64 tabletId, ui32 key, ui32 index, TString value, const char* table) {
            TString writeQuery = Sprintf(R"(
                (
                    (let key   '( '('key   (Uint32 '%u ) ) ) )
                    (let row   '( '('index (Uint32 '%u ) )  '('value (Utf8 '%s) ) ) )
                    (return (AsList (UpdateRow '__user__%s key row) ))
                )
            )", key, index, value.c_str(), table);
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, tabletId, writeQuery, result, err);
            UNIT_ASSERT_VALUES_EQUAL(err, "");
            UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::EReplyStatus::OK);
        };
        for (ui32 delta = 0; delta < 101; ++delta) {
            fnWriteRow(TTestTxConfig::FakeHiveTablets, 1 + delta, 1000 + delta, "aaaa", "Table");
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(0),
                            NLs::PathVersionEqual(3)});

        TestBuildIndex(runtime,  ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{"index1", indexType, {"index"}, {}, {}});
        ui64 buildIndexId = txId;

        {
            auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexId);
            UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_PREPARING);
            UNIT_ASSERT(descr.GetIndexBuild().HasStartTime());
            UNIT_ASSERT(!descr.GetIndexBuild().HasEndTime());
        }

        runtime.AdvanceCurrentTime(TDuration::Seconds(30)); // building index

        //
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexId + 1, TVector<Ydb::StatusIds::StatusCode>{Ydb::StatusIds::NOT_FOUND});
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot/DirNoExist", buildIndexId, TVector<Ydb::StatusIds::StatusCode>{Ydb::StatusIds::NOT_FOUND});

        env.TestWaitNotification(runtime, buildIndexId);

        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexId, TVector<Ydb::StatusIds::StatusCode>{Ydb::StatusIds::PRECONDITION_FAILED});

        {
            auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexId);
            UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
            UNIT_ASSERT(descr.GetIndexBuild().HasStartTime());
            UNIT_ASSERT(descr.GetIndexBuild().HasEndTime());
            UNIT_ASSERT_LT(descr.GetIndexBuild().GetStartTime().seconds(), descr.GetIndexBuild().GetEndTime().seconds());
        }

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(1),
                            NLs::PathVersionEqual(6)});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table/index1", true, true, true),
                           {NLs::PathExist});
    }

    Y_UNIT_TEST(RejectsCancel) {
        RejectsCancel(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(RejectsCancelUniq) {
        RejectsCancel(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
    }

    void FillUniqueData(TTestBasicRuntime& runtime, ui64 schemeshardId, const TString& tablePath, ui64& txId, bool makeDuplicates) {
        const ui32 rows = 100;
        const ui32 duplicatedRows = makeDuplicates;
        const ui32 rowsWithNulls = 8;
        const ui32 totalRows = rows + rowsWithNulls + duplicatedRows;
        const ui32 cols = 4;
        TVector<TCell> cells;
        cells.reserve(totalRows * cols);
        TDeque<TString> storage; // appending values to deque does not invalidate references
        auto addRow = [&](ui32 key, std::optional<ui32> index1, std::optional<ui32> index2, const TString& value) {
            cells.emplace_back(TCell::Make<ui32>(key));

            if (index1) {
                cells.emplace_back(TCell::Make<ui32>(*index1));
            } else {
                cells.emplace_back(TCell());
            }

            if (index2) {
                cells.emplace_back(TCell::Make<ui32>(*index2));
            } else {
                cells.emplace_back(TCell());
            }

            auto& storedValue = storage.emplace_back(value);
            cells.emplace_back(TCell(storedValue.c_str(), storedValue.size()));

            UNIT_ASSERT_VALUES_EQUAL(cells.size() % cols, 0);
        };
        ui32 i = 0;
        for (; i < rows; ++i) {
            addRow(i, i * 10, i * 10, ToString(i) * 50);
        }
        addRow(i, std::nullopt, i * 10, ToString(i) * 50); ++i;
        addRow(i, std::nullopt, i * 10, ToString(i) * 50); ++i;
        addRow(i, std::nullopt, 500, ToString(i) * 50); ++i; // intercepts with existing index2 col, but index1 is null
        addRow(i, i * 10, std::nullopt, ToString(i) * 50); ++i;
        addRow(i, i * 10, std::nullopt, ToString(i) * 50); ++i;
        addRow(i, 500, std::nullopt, ToString(i) * 50); ++i; // intercepts with existing index1 col, but index2 is null
        addRow(i, std::nullopt, std::nullopt, ToString(i) * 50); ++i;
        addRow(i, std::nullopt, std::nullopt, ToString(i) * 50); ++i;
        if (makeDuplicates) {
            addRow(42, 500, 500, "duplicated index value"); // duplicates row (50, 500, 500, "...")
        }
        UNIT_ASSERT_VALUES_EQUAL(cells.size(), totalRows * cols);
        TSerializedCellMatrix matrix(cells, totalRows, cols);
        std::vector<ui32> colIds = {1, 2, 3, 4};
        WriteOp(runtime, schemeshardId, txId, tablePath, 0, NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, colIds, std::move(matrix), true);
    }

    void RejectsOnDuplicatesUniq(bool crossShardDuplicates) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        // Just create main table
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32" }
              Columns { Name: "index1"   Type: "Uint32" }
              Columns { Name: "index2"   Type: "Uint32" }
              Columns { Name: "value"   Type: "Utf8"   }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        FillUniqueData(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table", ++txId, true);

        TVector<NYdb::NTable::TGlobalIndexSettings> globalIndexSettings;
        if (crossShardDuplicates) {
            // Set explicit partitionting of index table between duplicated keys:
            // (42, 500, 500, "...")
            // (50, 500, 500, "...")
            // index impl tables has primary key: (index1, index2, key), set split point at (index1=500, index2=500, key=45)
            Ydb::Table::GlobalIndexSettings settings;
            UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
                partition_at_keys {
                    split_points {
                        type { tuple_type {
                            elements { optional_type { item { type_id: UINT32 } } }
                            elements { optional_type { item { type_id: UINT32 } } }
                            elements { optional_type { item { type_id: UINT32 } } }
                        } }
                        value {
                            items { uint32_value: 500 }
                            items { uint32_value: 500 }
                            items { uint32_value: 45 }
                        }
                    }
                }
            )", &settings));
            globalIndexSettings.emplace_back(NYdb::NTable::TGlobalIndexSettings::FromProto(settings));
        }

        TestBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{"test_index", NKikimrSchemeOp::EIndexTypeGlobalUnique, {"index1", "index2"}, {}, globalIndexSettings});
        ui64 buildIndexId = txId;

        auto listing = TestListBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 1);

        env.TestWaitNotification(runtime, buildIndexId, tenantSchemeShard);

        auto descr = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", txId);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(0),
                            NLs::PathVersionEqual(6)});

        TestForgetBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexId);
        listing = TestListBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 0);

        // Build a non-unique index to check that the table is correctly unlocked
        TestBuildIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{"test_index", NKikimrSchemeOp::EIndexTypeGlobal, {"index1", "index2"}, {}, globalIndexSettings});
        auto buildIndexId2 = txId;

        env.TestWaitNotification(runtime, buildIndexId2, tenantSchemeShard);

        descr = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", buildIndexId2);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
    }

    Y_UNIT_TEST(RejectsOnDuplicatesUniq) {
        RejectsOnDuplicatesUniq(false);
    }

    Y_UNIT_TEST(RejectsOnCrossShardDuplicatesUniq) {
        RejectsOnDuplicatesUniq(true);
    }

    // Test that two nulls are not considered the same (as in SQL) in unique index validation
    Y_UNIT_TEST(NullsAreUniq) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        // Just create main table
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32" }
              Columns { Name: "index1"   Type: "Uint32" }
              Columns { Name: "index2"   Type: "Uint32" }
              Columns { Name: "value"   Type: "Utf8"   }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        FillUniqueData(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table", ++txId, false);

        TestBuildUniqIndex(runtime, ++txId, tenantSchemeShard, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", "test_index", {"index1", "index2"});
        ui64 buildIndexId = txId;

        auto listing = TestListBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 1);

        env.TestWaitNotification(runtime, buildIndexId, tenantSchemeShard);

        auto descr = TestGetBuildIndex(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB", txId);
        UNIT_ASSERT_VALUES_EQUAL(descr.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        TestDescribeResult(DescribePath(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table"),
                           {NLs::PathExist,
                            NLs::IndexesCount(1),
                            NLs::PathVersionEqual(6)});
    }

    // Check that parallel= setting is persisted
    Y_UNIT_TEST(ParallelIsPersisted) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        ui64 tenantSchemeShard = 0;
        TestCreateServerLessDb(runtime, env, txId, tenantSchemeShard);

        // Just create main table
        TestCreateTable(runtime, tenantSchemeShard, ++txId, "/MyRoot/ServerLessDB", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32" }
              Columns { Name: "index1"   Type: "Uint32" }
              Columns { Name: "index2"   Type: "Uint32" }
              Columns { Name: "value"   Type: "Utf8"   }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);

        FillUniqueData(runtime, tenantSchemeShard, "/MyRoot/ServerLessDB/Table", ++txId, false);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> indexCreationBlocker(runtime, [](const auto& ev) {
            const auto& modifyScheme = ev->Get()->Record.GetTransaction(0);
            return modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexBuild;
        });

        const ui64 buildIndexId = ++txId;
        {
            auto sender = runtime.AllocateEdgeActor();
            auto request = CreateBuildIndexRequest(buildIndexId, "/MyRoot/ServerLessDB", "/MyRoot/ServerLessDB/Table", TBuildIndexConfig{
                "test_index", NKikimrSchemeOp::EIndexTypeGlobalUnique, {"index1", "index2"}, {}, {}
            });
            auto settings = request->Record.MutableSettings();
            settings->set_max_shards_in_flight(5);
            ForwardToTablet(runtime, tenantSchemeShard, sender, request);
        }

        runtime.WaitFor("Index creation request", [&]{ return indexCreationBlocker.size(); });

        RebootTablet(runtime, tenantSchemeShard, runtime.AllocateEdgeActor());

        {
            TString getMaxShards = Sprintf(R"(
                (
                    (let key '( '('Id (Uint64 '%lu)) ) )
                    (let fields '( 'MaxShards ) )
                    (return (AsList
                        (SetResult 'Result (SelectRow 'IndexBuild key fields))
                    ))
                )
            )", buildIndexId);
            auto result = LocalMiniKQL(runtime, tenantSchemeShard, getMaxShards);
            UNIT_ASSERT_VALUES_EQUAL(result.GetValue().GetStruct(0).GetOptional().GetOptional().GetStruct(0).GetOptional().GetUint32(), 5);
        }
        indexCreationBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, buildIndexId);
    }

    // Check that MaxBuildIndexShardsInFlight config rejects requests exceeding the limit
    Y_UNIT_TEST(MaxBuildIndexShardsInFlightLimit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().MaxBuildIndexShardsInFlight(3));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "index" Type: "Uint32" }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Request with max_shards_in_flight=4 exceeds limit of 3 -> rejected
        {
            auto sender = runtime.AllocateEdgeActor();
            auto request = CreateBuildIndexRequest(++txId, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{
                "index1", NKikimrSchemeOp::EIndexTypeGlobal, {"index"}, {}, {}
            });
            request->Record.MutableSettings()->set_max_shards_in_flight(4);
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request);
            auto handle = runtime.GrabEdgeEvent<TEvIndexBuilder::TEvCreateResponse>(sender);
            UNIT_ASSERT(handle);
            UNIT_ASSERT_EQUAL_C(handle->Get()->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED,
                handle->Get()->Record.GetIssues());
        }

        // Request with max_shards_in_flight=3 is within limit -> accepted
        {
            auto sender = runtime.AllocateEdgeActor();
            auto request = CreateBuildIndexRequest(++txId, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{
                "index2", NKikimrSchemeOp::EIndexTypeGlobal, {"index"}, {}, {}
            });
            request->Record.MutableSettings()->set_max_shards_in_flight(3);
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request);
            auto handle = runtime.GrabEdgeEvent<TEvIndexBuilder::TEvCreateResponse>(sender);
            UNIT_ASSERT(handle);
            UNIT_ASSERT_EQUAL_C(handle->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
                handle->Get()->Record.GetIssues());
            env.TestWaitNotification(runtime, txId);
        }

        // Request with default max_shards_in_flight while MaxBuildIndexShardsInFlight is reduced -> accepted
        {
            auto sender = runtime.AllocateEdgeActor();
            auto request = CreateBuildIndexRequest(++txId, "/MyRoot", "/MyRoot/Table", TBuildIndexConfig{
                "index3", NKikimrSchemeOp::EIndexTypeGlobal, {"index"}, {}, {}
            });
            request->Record.MutableSettings()->clear_max_shards_in_flight();
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request);
            auto handle = runtime.GrabEdgeEvent<TEvIndexBuilder::TEvCreateResponse>(sender);
            UNIT_ASSERT(handle);
            UNIT_ASSERT_EQUAL_C(handle->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
                handle->Get()->Record.GetIssues());
            env.TestWaitNotification(runtime, txId);
        }
    }

    // Check that oldest builds are erased when MaxStoredIndexBuilds limit is exceeded
    Y_UNIT_TEST(MaxStoredIndexBuilds) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().MaxStoredIndexBuilds(2));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "index" Type: "Uint32" }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table",
            TBuildIndexConfig{"index1", NKikimrSchemeOp::EIndexTypeGlobal, {"index"}, {}, {}});
        env.TestWaitNotification(runtime, txId);

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table",
            TBuildIndexConfig{"index2", NKikimrSchemeOp::EIndexTypeGlobal, {"index"}, {}, {}});
        env.TestWaitNotification(runtime, txId);

        auto listing = TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 2);

        // Normal request
        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table",
            TBuildIndexConfig{"index3", NKikimrSchemeOp::EIndexTypeGlobal, {"index"}, {}, {}});
        env.TestWaitNotification(runtime, txId);

        // Check that the oldest request is forgotten
        listing = TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(listing.EntriesSize(), 2);
    }

    Y_UNIT_TEST(ScanSettingsDefaultsFromConfig) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .BuildIndexMaxBatchRows(123)
            .BuildIndexMaxBatchBytes(456));
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "index" Type: "Uint32" }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TVector<std::pair<ui32, ui64>> observed;
        auto observer = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetColumnBuildSettings().columnSize() == 0) {
                observed.emplace_back(
                    record.GetScanSettings().GetMaxBatchRows(),
                    record.GetScanSettings().GetMaxBatchBytes());
            }
        });

        auto buildIndex = [&](const TString& name, std::optional<std::pair<ui32, ui64>> scanSettings) {
            NKikimrIndexBuilder::TIndexBuildSettings settings;
            settings.set_source_path("/MyRoot/Table");
            settings.set_max_shards_in_flight(1);
            auto& index = *settings.mutable_index();
            index.set_name(name);
            index.add_index_columns("index");
            index.mutable_global_index();
            if (scanSettings) {
                settings.MutableScanSettings()->SetMaxBatchRows(scanSettings->first);
                settings.MutableScanSettings()->SetMaxBatchBytes(scanSettings->second);
            }
            auto sender = runtime.AllocateEdgeActor();
            auto request = new TEvIndexBuilder::TEvCreateRequest(++txId, "/MyRoot", std::move(settings));
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request);
            env.TestWaitNotification(runtime, txId);
        };

        buildIndex("index1", std::nullopt);
        buildIndex("index2", std::make_pair(5u, 6u));

        UNIT_ASSERT_VALUES_EQUAL(observed.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(observed[0].first, 123u);
        UNIT_ASSERT_VALUES_EQUAL(observed[0].second, 456u);
        UNIT_ASSERT_VALUES_EQUAL(observed[1].first, 5u);
        UNIT_ASSERT_VALUES_EQUAL(observed[1].second, 6u);
    }
}


// Tests for issue #35458: hung index build scans should be restarted after datashard reboot.
// The datashard persists TEvBuildIndexCreateRequest on receipt; on reboot it sends ABORTED
// back to schemeshard which then re-sends TEvBuildIndexCreateRequest to restart the scan.
Y_UNIT_TEST_SUITE(IndexBuildHungScanRestartTests) {

    // When a datashard reboots during an index build scan, the persisted scan request
    // is found on startup and ABORTED is sent to schemeshard. Schemeshard then retries.
    Y_UNIT_TEST(HungScanIsRestarted) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "index" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8"   }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        WriteRows(runtime, TTestTxConfig::FakeHiveTablets, 1, 100);

        // Count how many scan create requests are sent to detect restarts.
        ui32 scanCreateRequestCount = 0;
        auto createRequestObserver = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>(
            [&](TEvDataShard::TEvBuildIndexCreateRequest::TPtr&) {
                ++scanCreateRequestCount;
            });

        AsyncBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table",
            TBuildIndexConfig{"index1", NKikimrSchemeOp::EIndexTypeGlobal, {"index"}, {}, {}});
        const ui64 buildIndexId = txId;

        // Wait for the initial scan request to arrive at datashard.
        runtime.WaitFor("initial scan request", [&] { return scanCreateRequestCount >= 1; });
        UNIT_ASSERT_GE(scanCreateRequestCount, 1);

        // Reboot the datashard to simulate a crash mid-scan.
        // On reboot, the datashard finds the persisted scan request and sends ABORTED
        // to schemeshard, which then retries by sending a new TEvBuildIndexCreateRequest.
        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::FakeHiveTablets, sender);

        // After reboot, schemeshard should have sent a second TEvBuildIndexCreateRequest.
        runtime.WaitFor("scan restart after reboot", [&] { return scanCreateRequestCount >= 2; });
        UNIT_ASSERT_C(scanCreateRequestCount >= 2,
            "Schemeshard did not restart the scan after datashard reboot (got "
            << scanCreateRequestCount << " scan create requests, expected at least 2). "
            "This demonstrates the bug from issue #35458: scans after reboot are never restarted.");

        env.TestWaitNotification(runtime, buildIndexId);

        auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexId);
        UNIT_ASSERT_VALUES_EQUAL((ui64)descr.GetIndexBuild().GetState(),
            (ui64)Ydb::Table::IndexBuildState::STATE_DONE);
    }

    // Same as above but with two shards: only one reboots, the other finishes normally.
    // This verifies the reboot-restart mechanism works correctly in a multi-shard scenario.
    Y_UNIT_TEST(HungScanIsRestartedAfterDatashardReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "index" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8"   }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
        )");
        env.TestWaitNotification(runtime, txId);

        for (ui32 delta = 0; delta < 2; ++delta) {
            WriteRows(runtime, TTestTxConfig::FakeHiveTablets + delta, 1 + delta, 100 + delta);
        }

        ui32 restartCount = 0;
        auto createRequestObserver = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>(
            [&](TEvDataShard::TEvBuildIndexCreateRequest::TPtr& ev) {
                if (ev->Get()->Record.GetTabletId() == TTestTxConfig::FakeHiveTablets) {
                    ++restartCount;
                }
            });

        AsyncBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table",
            TBuildIndexConfig{"index1", NKikimrSchemeOp::EIndexTypeGlobal, {"index"}, {}, {}});
        const ui64 buildIndexId = txId;

        // Wait for the scan request to reach the first datashard.
        runtime.WaitFor("initial scan request to first shard", [&] { return restartCount >= 1; });

        // Reboot the first datashard mid-scan.
        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::FakeHiveTablets, sender);

        // After reboot, schemeshard should retry the first shard.
        runtime.WaitFor("scan restart after reboot", [&] { return restartCount >= 2; });
        UNIT_ASSERT_C(restartCount >= 2,
            "Schemeshard did not restart the scan on shard "
            << TTestTxConfig::FakeHiveTablets << " after reboot (got "
            << restartCount << " requests, expected at least 2). "
            "This demonstrates the bug from issue #35458.");

        env.TestWaitNotification(runtime, buildIndexId);

        auto descr = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildIndexId);
        UNIT_ASSERT_VALUES_EQUAL((ui64)descr.GetIndexBuild().GetState(),
            (ui64)Ydb::Table::IndexBuildState::STATE_DONE);
    }
}
