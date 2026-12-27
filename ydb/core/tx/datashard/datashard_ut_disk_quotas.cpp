#include "datashard_ut_common_kqp.h"

#include <ydb/core/blobstorage/base/blobstorage_database_space_events.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <yql/essentials/public/issue/protos/issue_id.pb.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

namespace NKikimr {

using namespace NKikimr::NDataShard;
using namespace NKikimr::NDataShard::NKqpHelpers;
using namespace NSchemeShard;
using namespace Tests;

Y_UNIT_TEST_SUITE(DataShardDiskQuotas) {

    Y_UNIT_TEST(DiskQuotaExceeded) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            // .AddStoragePool("test", "/Root/db:test")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NLog::PRI_TRACE);

        // FIXME: subdomain creation hangs waiting for coordinators
        // Cerr << "... Creating subdomain" << Endl;
        // ui64 txId = AsyncCreateSubDomain(server, sender, "/Root", "db", R"(
        //         PlanResolution: 500
        //         Coordinators: 1
        //         Mediators: 1
        //         TimeCastBucketsPerMediator: 2
        //         StoragePools {
        //             Name: "/Root/db:test"
        //             Kind: "test"
        //         }
        //         DatabaseQuotas {
        //             data_size_hard_quota: 1
        //         }
        //     )");
        // WaitTxNotification(server, sender, txId);

        Cerr << "... Setting hard disk quota to 1 byte" << Endl;
        ui64 txId = AsyncAlterSubDomain(server, sender, "/", "Root", R"(
                StoragePools {
                    Name: "/Root:test"
                    Kind: "test"
                }
                DatabaseQuotas {
                    data_size_hard_quota: 1
                }
            )");
        WaitTxNotification(server, sender, txId);

        Cerr << "... Creating the table" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        size_t observedZeroStats = 0;
        size_t observedNonZeroStats = 0;
        auto periodicStatsObserver = runtime.AddObserver<TEvDataShard::TEvPeriodicTableStats>(
            [&](auto& ev) {
                auto* msg = ev->Get();
                if (msg->Record.GetTableStats().GetDataSize() > 0) {
                    ++observedNonZeroStats;
                } else {
                    ++observedZeroStats;
                }
            });

        Cerr << "... Inserting the 1st row" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (1, 1);
                )"),
            "<empty>");

        runtime.WaitFor("non-zero stats", [&]{ return observedNonZeroStats > 0; });
        runtime.SimulateSleep(TDuration::Seconds(1));

        // Note: this depends on schemeshard correctly bumping root path version
        Cerr << "... Inserting the 2nd row" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (2, 2);
                )"),
            "ERROR: UNAVAILABLE");
    }

    Y_UNIT_TEST(ShardRestartOnCreateTable) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NLog::PRI_TRACE);

        Cerr << "... Setting hard disk quota to 1 byte" << Endl;
        ui64 txId = AsyncAlterSubDomain(server, sender, "/", "Root", R"(
                StoragePools {
                    Name: "/Root:test"
                    Kind: "test"
                }
                DatabaseQuotas {
                    data_size_hard_quota: 1
                }
            )");
        WaitTxNotification(server, sender, txId);

        Cerr << "... Creating the 1st table" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table1` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        size_t observedZeroStats = 0;
        size_t observedNonZeroStats = 0;
        auto periodicStatsObserver = runtime.AddObserver<TEvDataShard::TEvPeriodicTableStats>(
            [&](auto& ev) {
                auto* msg = ev->Get();
                if (msg->Record.GetTableStats().GetDataSize() > 0) {
                    ++observedNonZeroStats;
                } else {
                    ++observedZeroStats;
                }
            });

        Cerr << "... Inserting the 1st row" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table1` (key, value) VALUES (1, 1);
                )"),
            "<empty>");

        runtime.WaitFor("non-zero stats", [&]{ return observedNonZeroStats > 0; });
        runtime.SimulateSleep(TDuration::Seconds(1));

        Cerr << "... Inserting the 2nd row" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table1` (key, value) VALUES (2, 2);
                )"),
            "ERROR: UNAVAILABLE");

        Cerr << "... Creating the 2nd table" << Endl;
        ui64 tabletId = 0;
        auto createTabletObserver = runtime.AddObserver<TEvHive::TEvCreateTabletReply>(
            [&](auto& ev) {
                tabletId = ev->Get()->Record.GetTabletID();
            });
        TBlockEvents<TEvTxProcessing::TEvPlanStep> blockedPlan(runtime, [&](auto& ev) {
            return ev->Get()->Record.GetTabletID() == tabletId;
        });
        auto createTableFuture = KqpSchemeExecSend(runtime, R"(
            CREATE TABLE `/Root/table2` (key int, value int, PRIMARY KEY (key));
            )");
        runtime.WaitFor("blocked plan", [&]{ return blockedPlan.size() >= 1; });
        blockedPlan.Stop();

        Cerr << "... Restarting shard " << tabletId << Endl;
        RebootTablet(runtime, tabletId, sender);
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExecWait(runtime, std::move(createTableFuture)),
            "SUCCESS");

        Cerr << "... Inserting the 3rd row" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table2` (key, value) VALUES (3, 3);
                )"),
            "ERROR: UNAVAILABLE");

        Cerr << "... Dropping the 1st table" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                DROP TABLE `/Root/table1`;
            )"),
            "SUCCESS");

        runtime.SimulateSleep(TDuration::Seconds(1));

        Cerr << "... Inserting the 4th row" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table2` (key, value) VALUES (4, 4);
                )"),
            "<empty>");
    }

    Y_UNIT_TEST(ShardRestartOnSplitDst) {
        TPortManager pm;
        // The part-count gate reads the boot-baked snapshot: bake -1 so split proposals are not rejected
        NKikimrConfig::TImmediateControlsConfig controls;
        controls.MutableSchemeShardControls()->SetSplitMergePartCountLimit(-1);
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetControls(controls);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NLog::PRI_TRACE);

        Cerr << "... Setting hard disk quota to 1 byte" << Endl;
        ui64 txId = AsyncAlterSubDomain(server, sender, "/", "Root", R"(
                StoragePools {
                    Name: "/Root:test"
                    Kind: "test"
                }
                DatabaseQuotas {
                    data_size_hard_quota: 1
                }
            )");
        WaitTxNotification(server, sender, txId);

        Cerr << "... Creating tables" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table1` (key uint32, value int, PRIMARY KEY (key));
                CREATE TABLE `/Root/table2` (key uint32, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        size_t observedZeroStats = 0;
        size_t observedNonZeroStats = 0;
        auto periodicStatsObserver = runtime.AddObserver<TEvDataShard::TEvPeriodicTableStats>(
            [&](auto& ev) {
                auto* msg = ev->Get();
                if (msg->Record.GetTableStats().GetDataSize() > 0) {
                    ++observedNonZeroStats;
                } else {
                    ++observedZeroStats;
                }
            });

        Cerr << "... Inserting the 1st row" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table1` (key, value) VALUES (1, 1);
                )"),
            "<empty>");

        runtime.WaitFor("non-zero stats", [&]{ return observedNonZeroStats > 0; });
        runtime.SimulateSleep(TDuration::Seconds(1));

        Cerr << "... Inserting the 2nd row" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table2` (key, value) VALUES (2, 2);
                )"),
            "ERROR: UNAVAILABLE");

        TVector<ui64> tabletIds;
        auto createTabletObserver = runtime.AddObserver<TEvHive::TEvCreateTabletReply>(
            [&](auto& ev) {
                tabletIds.push_back(ev->Get()->Record.GetTabletID());
            });

        TBlockEvents<TEvDataShard::TEvSplitTransferSnapshot> blockedSnapshots(runtime);

        Cerr << "... Splitting the 2nd table" << Endl;
        auto shards2before = GetTableShards(server, sender, "/Root/table2");
        ui64 txId2 = AsyncSplitTable(server, sender, "/Root/table2", shards2before.at(0), 10);
        runtime.WaitFor("blocked snapshots", [&]{ return blockedSnapshots.size() >= 2; });
        blockedSnapshots.Stop();

        runtime.SimulateSleep(TDuration::Seconds(1));

        // Reboot dst tablets
        createTabletObserver.Remove();
        for (ui64 tabletId : tabletIds) {
            Cerr << "... Restarting shard " << tabletId << Endl;
            RebootTablet(runtime, tabletId, sender);
        }

        // Wait for split to finish
        Cerr << "... Waiting for split to finish" << Endl;
        WaitTxNotification(server, sender, txId2);

        // Shards should still be blocked from writes
        Cerr << "... Inserting the 3rd row" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table2` (key, value) VALUES (3, 3);
                )"),
            "ERROR: UNAVAILABLE");

        Cerr << "... Dropping the 1st table" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                DROP TABLE `/Root/table1`;
            )"),
            "SUCCESS");

        runtime.SimulateSleep(TDuration::Seconds(1));

        Cerr << "... Inserting the 4th row" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table2` (key, value) VALUES (4, 4);
                )"),
            "<empty>");
    }

    Y_UNIT_TEST(StorageSpaceExhausted) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NLog::PRI_TRACE);

        // Storage pools of the root domain are not bound to it by ScopeId, so BS_CONTROLLER always reports it as not
        // exhausted; drop these reports and inject the state from the test instead
        TBlockEvents<TEvBlobStorage::TEvControllerDatabaseSpaceState> fromNodeWarden(runtime,
            [&](const auto& ev) { return ev->Sender != sender; });

        const ui64 schemeShardId = ChangeStateStorage(Tests::SchemeRoot, serverSettings.Domain);

        auto setExhausted = [&](bool exhausted, bool separate = true) {
            // root path of the root schemeshard is the domain key of the root domain
            ForwardToTablet(runtime, schemeShardId, sender,
                new TEvBlobStorage::TEvControllerDatabaseSpaceState(TPathId(schemeShardId, 1), exhausted, separate));
        };

        auto describeRootState = [&] {
            ForwardToTablet(runtime, schemeShardId, sender, new TEvSchemeShard::TEvDescribeScheme("/Root"));
            auto ev = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvDescribeSchemeResult>(sender);
            return ev->Get()->GetRecord().GetPathDescription().GetDomainDescription().GetDomainState();
        };

        constexpr ui32 quotaCode = NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED;
        constexpr ui32 storageCode = NYql::TIssuesIds::KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED;
        bool wasBlocked = false;
        auto waitForState = [&](bool quota, bool storage, bool separate = true) {
            const bool publishedQuota = quota || (storage && !separate);
            const bool blocked = quota || storage;
            const auto expected = blocked ? Ydb::StatusIds::UNAVAILABLE : Ydb::StatusIds::SUCCESS;
            Ydb::Table::ExecuteDataQueryResponse response;
            for (int i = 0; i < 30; ++i) {
                const auto state = describeRootState();
                response = AwaitResponse(runtime, KqpSimpleSend(runtime, "UPSERT INTO `/Root/table` (key, value) VALUES (3, 3);"));
                const auto& result = response.operation();
                if (wasBlocked && blocked) {
                    UNIT_ASSERT_VALUES_EQUAL_C(result.status(), Ydb::StatusIds::UNAVAILABLE, result.ShortDebugString());
                }
                NYql::TIssues issues;
                NYql::IssuesFromMessage(result.issues(), issues);
                if (state.GetDiskQuotaExceeded() == publishedQuota && state.GetStorageSpaceExhausted() == storage
                    && state.GetSeparateStorageSpaceErrors() == (storage && separate) && result.status() == expected
                    && NKqp::HasIssue(issues, quotaCode) == publishedQuota
                    && NKqp::HasIssue(issues, storageCode) == (storage && separate)) {
                    if (publishedQuota) {
                        UNIT_ASSERT_C(NKqp::HasIssue(issues, quotaCode, [](const NYql::TIssue& issue) {
                            return issue.GetMessage().Contains("Disk space exhausted.");
                        }), issues.ToString());
                        UNIT_ASSERT_VALUES_EQUAL(issues.ToString().Contains("Database disk space quota exceeded"), quota && separate);
                    }
                    if (storage && separate) {
                        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "Database storage space exhausted");
                    }
                    wasBlocked = blocked;
                    return;
                }
                runtime.SimulateSleep(TDuration::Seconds(1));
            }
            UNIT_FAIL("Unexpected domain state: " << describeRootState().ShortDebugString() << ", upsert: " << response.ShortDebugString());
        };

        auto setQuota = [&](ui64 quota) {
            ui64 txId = AsyncAlterSubDomain(server, sender, "/", "Root", Sprintf(R"(
                StoragePools {
                    Name: "/Root:test"
                    Kind: "test"
                }
                DatabaseQuotas {
                    data_size_hard_quota: %llu
                }
            )", static_cast<unsigned long long>(quota)));
            WaitTxNotification(server, sender, txId);
        };

        setQuota(1'000'000'000);
        Cerr << "... Creating the table" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");
        UNIT_ASSERT_VALUES_EQUAL(KqpSimpleExec(runtime, "UPSERT INTO `/Root/table` (key, value) VALUES (1, 1), (2, 2);"), "<empty>");

        Cerr << "... Reporting storage space exhausted" << Endl;
        setExhausted(true, /*separate=*/false);
        waitForState(false, true, /*separate=*/false);
        setExhausted(true);
        waitForState(false, true);

        Tests::TClient client(server->GetSettings());
        Tests::TClient::TFlatQueryOptions opts;
        NKikimrClient::TResponse response;
        client.FlatQueryRaw(&runtime, R"((
            (let key '('('key (Int32 '3))))
            (let value '('('value (Int32 '3))))
            (return (AsList (UpdateRow '/Root/table key value)))
        ))", opts, response);
        UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NMsgBusProxy::MSTATUS_REJECTED, response.ShortDebugString());
        UNIT_ASSERT_STRING_CONTAINS(response.GetDataShardErrors(), "[UNKNOWN] Database storage space exhausted");

        Cerr << "... Reading and erasing are still allowed" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, "SELECT key FROM `/Root/table` WHERE key = 1;"),
            "{ items { int32_value: 1 } }");
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, "DELETE FROM `/Root/table` WHERE key = 2;"),
            "<empty>");

        Cerr << "... The state survives schemeshard restart" << Endl;
        RebootTablet(runtime, schemeShardId, sender);
        waitForState(false, true);

        Cerr << "... The state survives altering the database" << Endl;
        setQuota(1);
        waitForState(true, true);
        setExhausted(true, /*separate=*/false);
        waitForState(true, true, /*separate=*/false);
        setExhausted(true);
        waitForState(true, true);

        const ui64 shard = GetTableShards(server, sender, "/Root/table").at(0);
        {
            TBlockEvents<TEvTxProxySchemeCache::TEvWatchNotifyUpdated> watches(runtime);
            for (int i = 0; i < 2; ++i) {
                RebootTablet(runtime, shard, sender);
                waitForState(true, true);
            }
            watches.Unblock().Stop();
        }

        auto checkBulkUpsert = [&](std::initializer_list<ui32> codes) {
            Ydb::Table::BulkUpsertRequest request;
            request.set_table("/Root/table");
            request.mutable_csv_settings()->set_header(true);
            request.set_data("key,value\n3,3\n");
            using TEvBulkUpsert = NGRpcService::TGrpcRequestOperationCall<Ydb::Table::BulkUpsertRequest, Ydb::Table::BulkUpsertResponse>;
            const auto bulk = AwaitResponse(runtime, NRpcService::DoLocalRpc<TEvBulkUpsert>(
                std::move(request), "/Root", Nothing(), runtime.GetActorSystem(0)));
            UNIT_ASSERT_VALUES_EQUAL_C(bulk.operation().status(), Ydb::StatusIds::UNAVAILABLE, bulk.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(bulk.operation().issues_size(), static_cast<int>(codes.size()), bulk.ShortDebugString());
            int index = 0;
            for (ui32 code : codes) {
                UNIT_ASSERT_VALUES_EQUAL_C(bulk.operation().issues(index).issue_code(), code, bulk.ShortDebugString());
                ++index;
            }
        };
        checkBulkUpsert({quotaCode, storageCode});

        setExhausted(false);
        waitForState(true, false);
        checkBulkUpsert({quotaCode});
        setExhausted(true);
        waitForState(true, true);
        setQuota(1'000'000'000);
        waitForState(false, true);
        checkBulkUpsert({storageCode});

        // Interrupt a boot so the last confirmed cause is older than the previous generation.
        // Until a fresh notification arrives only the write block can be trusted.
        {
            TBlockEvents<TEvTxProxySchemeCache::TEvWatchNotifyUpdated> watches(runtime);
            TBlockEvents<TEvTablet::TEvBoot> boot(runtime, [&](const auto& ev) { return ev->Get()->TabletID == shard; });
            ForwardToTablet(runtime, shard, sender, new TEvents::TEvPoisonPill());
            runtime.WaitFor("shard boot", [&] { return !boot.empty(); });
            boot.Stop();
            runtime.Send(new IEventHandle(boot.front()->Sender, sender, new TEvents::TEvPoisonPill()), 0, true);
            InvalidateTabletResolverCache(runtime, shard);
            runtime.WaitFor("new domain watch", [&] { return !watches.empty(); });
            checkBulkUpsert({NYql::TIssuesIds::DEFAULT_ERROR});
            watches.Unblock().Stop();
        }
        waitForState(false, true);

        Cerr << "... Reporting storage space is available again" << Endl;
        setExhausted(false);
        waitForState(false, false);
    }

} // Y_UNIT_TEST_SUITE(DataShardDiskQuotas)

} // namespace NKikimr
