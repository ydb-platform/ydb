#include "datashard_ut_common_kqp.h"

#include <ydb/core/blobstorage/base/blobstorage_database_space_events.h>
#include <ydb/core/testlib/actors/block_events.h>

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
        SetSplitMergePartCountLimit(server->GetRuntime(), -1);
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

    Y_UNIT_TEST_TWIN(StorageSpaceExhausted, clearQuotaFirst) {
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

        auto setExhausted = [&](bool exhausted) {
            // root path of the root schemeshard is the domain key of the root domain
            ForwardToTablet(runtime, schemeShardId, sender,
                new TEvBlobStorage::TEvControllerDatabaseSpaceState(TPathId(schemeShardId, 1), exhausted));
        };

        auto describeRootState = [&] {
            ForwardToTablet(runtime, schemeShardId, sender, new TEvSchemeShard::TEvDescribeScheme("/Root"));
            auto ev = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvDescribeSchemeResult>(sender);
            return ev->Get()->GetRecord().GetPathDescription().GetDomainDescription().GetDomainState();
        };

        auto waitRootState = [&](bool quota, bool storage) {
            for (int i = 0; i < 30; ++i) {
                const auto state = describeRootState();
                if (state.GetDiskQuotaExceeded() == quota && state.GetStorageSpaceExhausted() == storage) {
                    UNIT_ASSERT_VALUES_EQUAL(state.HasDiskQuotaExceeded(), quota);
                    UNIT_ASSERT_VALUES_EQUAL(state.HasStorageSpaceExhausted(), storage);
                    return;
                }
                runtime.SimulateSleep(TDuration::Seconds(1));
            }
            UNIT_FAIL("Unexpected domain state: " << describeRootState().ShortDebugString());
        };

        auto upsert = [&](int key) {
            return KqpSimpleExec(runtime, Sprintf("UPSERT INTO `/Root/table` (key, value) VALUES (%d, %d);", key, key));
        };

        auto waitUpsertResult = [&](bool quota, bool storage) {
            const auto expectedStatus = quota || storage ? Ydb::StatusIds::UNAVAILABLE : Ydb::StatusIds::SUCCESS;
            const auto query = "UPSERT INTO `/Root/table` (key, value) VALUES (3, 3);";
            auto contains = [](const auto& issues, auto code, TStringBuf message, const auto& self) -> bool {
                for (const auto& issue : issues) {
                    if ((issue.issue_code() == static_cast<ui32>(code) && TStringBuf(issue.message()).Contains(message))
                        || self(issue.issues(), code, message, self)) {
                        return true;
                    }
                }
                return false;
            };
            for (int i = 0; i < 30; ++i) {
                const auto response = AwaitResponse(runtime, KqpSimpleSend(runtime, query));
                const auto& result = response.operation();
                const bool quotaIssue = contains(result.issues(), NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED,
                    "Database disk space quota exceeded", contains);
                const bool storageIssue = contains(result.issues(), NYql::TIssuesIds::KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED,
                    "Database storage space exhausted", contains);
                if (result.status() == expectedStatus && quotaIssue == quota && storageIssue == storage) {
                    if (quota || storage) {
                        UNIT_ASSERT(!result.issues().empty());
                        const auto primary = quota ? NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED
                                                   : NYql::TIssuesIds::KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED;
                        UNIT_ASSERT_VALUES_EQUAL(result.issues(0).issue_code(), static_cast<ui32>(primary));
                    }
                    return;
                }
                runtime.SimulateSleep(TDuration::Seconds(1));
            }
            UNIT_FAIL("Unexpected upsert result for quota=" << quota << ", storage=" << storage);
        };

        Cerr << "... Adding storage pool to the root domain" << Endl;
        ui64 txId = AsyncAlterSubDomain(server, sender, "/", "Root", R"(
                StoragePools {
                    Name: "/Root:test"
                    Kind: "test"
                }
            )");
        WaitTxNotification(server, sender, txId);

        Cerr << "... Creating the table" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");
        UNIT_ASSERT_VALUES_EQUAL(upsert(1), "<empty>");
        UNIT_ASSERT_VALUES_EQUAL(upsert(2), "<empty>");

        auto setQuota = [&](ui64 quota) {
            const auto alter = AsyncAlterSubDomain(server, sender, "/", "Root", Sprintf(R"(
                StoragePools {
                    Name: "/Root:test"
                    Kind: "test"
                }
                DatabaseQuotas {
                    data_size_hard_quota: %llu
                }
            )", static_cast<unsigned long long>(quota)));
            WaitTxNotification(server, sender, alter);
        };

        waitRootState(false, false);
        setExhausted(true);
        waitRootState(false, true);
        waitUpsertResult(false, true);

        Cerr << "... Reading and erasing are still allowed" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, "SELECT key FROM `/Root/table` WHERE key = 1;"),
            "{ items { int32_value: 1 } }");
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, "DELETE FROM `/Root/table` WHERE key = 2;"),
            "<empty>");

        Cerr << "... The state survives schemeshard restart" << Endl;
        RebootTablet(runtime, schemeShardId, sender);
        waitRootState(false, true);

        setQuota(1);
        waitRootState(true, true);
        waitUpsertResult(true, true);

        const ui64 shard = GetTableShards(server, sender, "/Root/table").at(0);
        TMaybe<ui64> rejectedBySpace;
        auto statsObserver = runtime.AddObserver<TEvDataShard::TEvPeriodicTableStats>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetDatashardId() == shard && record.HasTableStats()) {
                rejectedBySpace = record.GetTableStats().GetTxRejectedBySpace();
            }
        });
        runtime.WaitFor("periodic table stats", [&] { return rejectedBySpace.Defined(); }, TDuration::Minutes(2));
        const ui64 beforeUpload = *rejectedBySpace;

        // Exercise the S3 admission path with both causes set.
        TS3Download download;
        download.DataETag = "test";
        ForwardToTablet(runtime, shard, sender, new TEvDataShard::TEvS3UploadRowsRequest(
            1, std::make_shared<NKikimrTxDataShard::TEvUploadRowsRequest>(), download));
        const auto s3Reply = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvS3UploadRowsResponse>(sender);
        const auto& record = s3Reply->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), static_cast<ui32>(NKikimrTxDataShard::TError::DATABASE_DISK_SPACE_QUOTA_EXCEEDED));
        UNIT_ASSERT_VALUES_EQUAL(record.IssuesSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(record.GetIssues(0).issue_code(), static_cast<ui32>(NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED));
        UNIT_ASSERT_VALUES_EQUAL(record.GetIssues(1).issue_code(), static_cast<ui32>(NYql::TIssuesIds::KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED));
        runtime.WaitFor("S3 rejection reported in table stats", [&] { return *rejectedBySpace > beforeUpload; }, TDuration::Minutes(2));
        UNIT_ASSERT_VALUES_EQUAL(*rejectedBySpace, beforeUpload + 1);
        statsObserver.Remove();

        {
            TBlockEvents<TEvTxProxySchemeCache::TEvWatchNotifyUpdated> watches(runtime);
            RebootTablet(runtime, shard, sender);
            waitUpsertResult(true, true);
            watches.Unblock().Stop();
        }

        if (clearQuotaFirst) {
            setQuota(1'000'000'000);
            waitRootState(false, true);
            waitUpsertResult(false, true);
            setExhausted(false);
        } else {
            setExhausted(false);
            waitRootState(true, false);
            waitUpsertResult(true, false);
            setQuota(1'000'000'000);
        }
        waitRootState(false, false);
        waitUpsertResult(false, false);
    }

} // Y_UNIT_TEST_SUITE(DataShardDiskQuotas)

} // namespace NKikimr
