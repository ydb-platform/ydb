#include "defs.h"
#include "ut_helpers.h"
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/datashard/datashard_impl.h>
#include "datashard_ut_common_kqp.h"

#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/protos/index_builder.pb.h>

namespace NKikimr {

using namespace NKikimr::NDataShard::NKqpHelpers;
using namespace NSchemeShard;
using namespace Tests;

static const TString kDatabaseName = "/Root";
static const TString kMainTable = "/Root/table-1";
static const TString kIndexTable = "/Root/table-2";

static void DoBadRequest(Tests::TServer::TPtr server, TActorId sender,
    std::function<void(NKikimrTxDataShard::TEvBuildIndexCreateRequest&)> setupRequest,
    TString expectedError, bool expectedErrorSubstring = false)
{
    auto snapshot = CreateVolatileSnapshot(server, {kMainTable});
    TVector<ui64> datashards = GetTableShards(server, sender, kMainTable);
    TTableId tableId = ResolveTableId(server, sender, kMainTable);

    TStringBuilder data;
    TString err;
    UNIT_ASSERT(datashards.size() == 1);

    auto ev = std::make_unique<TEvDataShard::TEvBuildIndexCreateRequest>();
    NKikimrTxDataShard::TEvBuildIndexCreateRequest& rec = ev->Record;
    rec.SetId(1);

    rec.SetTabletId(datashards[0]);
    rec.SetOwnerId(tableId.PathId.OwnerId);
    rec.SetPathId(tableId.PathId.LocalPathId);

    rec.SetDatabaseName(kDatabaseName);
    rec.SetTargetName(kIndexTable);
    rec.AddIndexColumns("value");
    rec.AddIndexColumns("key");

    rec.SetSnapshotTxId(snapshot.TxId);
    rec.SetSnapshotStep(snapshot.Step);

    setupRequest(rec);

    DoBadRequest<TEvDataShard::TEvBuildIndexProgressResponse>(server, sender, std::move(ev), datashards[0], expectedError, expectedErrorSubstring);
}

Y_UNIT_TEST_SUITE(TTxDataShardBuildIndexScan) {
    static void DoBuildIndex(Tests::TServer::TPtr server, TActorId sender,
                             const TString& database, const TString& tableFrom, const TString& tableTo,
                             const TRowVersion& snapshot,
                             const NKikimrIndexBuilder::EBuildStatus& expected) {
        auto &runtime = *server->GetRuntime();
        TVector<ui64> datashards = GetTableShards(server, sender, tableFrom);
        TTableId tableId = ResolveTableId(server, sender, tableFrom);

        for (auto tid: datashards) {
            auto ev = new TEvDataShard::TEvBuildIndexCreateRequest;
            NKikimrTxDataShard::TEvBuildIndexCreateRequest& rec = ev->Record;
            rec.SetId(1);

            rec.SetTabletId(tid);
            rec.SetOwnerId(tableId.PathId.OwnerId);
            rec.SetPathId(tableId.PathId.LocalPathId);

            rec.SetDatabaseName(database);
            rec.SetTargetName(tableTo);
            rec.AddIndexColumns("value");
            rec.AddIndexColumns("key");

            rec.SetSnapshotTxId(snapshot.TxId);
            rec.SetSnapshotStep(snapshot.Step);

            auto observerHolder = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>(
                [&](TEvDataShard::TEvBuildIndexProgressResponse::TPtr& event) {
                    auto copy = MakeHolder<TEvDataShard::TEvBuildIndexProgressResponse>();
                    copy->Record = event->Get()->Record;
                    runtime.Send(new IEventHandle(sender, event->Sender, copy.Release()));
                });

            runtime.SendToPipe(tid, sender, ev, 0, GetPipeConfigWithRetries());

            while (true) {
                TAutoPtr<IEventHandle> handle;
                auto reply = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvBuildIndexProgressResponse>(handle);

                if (expected == NKikimrIndexBuilder::EBuildStatus::DONE
                    && reply->Record.GetStatus() == NKikimrIndexBuilder::EBuildStatus::ACCEPTED) {
                    Cerr << "skip ACCEPTED" << Endl;
                    continue;
                }

                if (expected != NKikimrIndexBuilder::EBuildStatus::IN_PROGRESS
                    && reply->Record.GetStatus() == NKikimrIndexBuilder::EBuildStatus::IN_PROGRESS) {
                    Cerr << "skip INPROGRESS" << Endl;
                    continue;
                }

                NYql::TIssues issues;
                NYql::IssuesFromMessage(reply->Record.GetIssues(), issues);
                UNIT_ASSERT_VALUES_EQUAL_C(reply->Record.GetStatus(), expected, issues.ToString());
                break;
            }

            observerHolder.Remove();
        }
    }

    static void CreateShardedTableForIndex(
        Tests::TServer::TPtr server, TActorId sender,
        const TString &root, const TString &name,
        ui64 shards, bool enableOutOfOrder)
    {
        NLocalDb::TCompactionPolicyPtr policy = NLocalDb::CreateDefaultUserTablePolicy();
        policy->KeepEraseMarkers = true;

        auto opts = TShardedTableOptions()
                        .Shards(shards)
                        .EnableOutOfOrder(enableOutOfOrder)
                        .Policy(policy.Get())
                        .ShadowData(EShadowDataMode::Enabled)
                        .Columns({{"value", "Uint32", true, false}, {"key", "Uint32", true, false}});

        CreateShardedTable(server, sender, root, name, opts);
    }

    struct TScanRoundTest {
        static constexpr ui64 BuildId = 42;

        TPortManager Ports;
        TServer::TPtr Server;
        TTestActorRuntime& Runtime;
        const TActorId Sender;
        TVector<ui64> Shards;
        TTableId TableId;
        TRowVersion Snapshot;
        TActorId Pipe;

        explicit TScanRoundTest(ui32 shards = 1)
            : Server(new TServer(TServerSettings(Ports.GetPort(2134)).SetDomainName("Root")
                .SetUseRealThreads(false).SetEnableDataShardVolatileTransactions(true)))
            , Runtime(*Server->GetRuntime())
            , Sender(Runtime.AllocateEdgeActor())
        {
            Runtime.GetAppData().AllowShadowDataInSchemeShardForTests = true;
            InitRoot(Server, Sender);
            CreateShardedTable(Server, Sender, "/Root", "table-1", shards, false);
            CreateShardedTableForIndex(Server, Sender, "/Root", "table-2", 1, false);
            ExecSQL(Server, Sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 100);");
            Shards = GetTableShards(Server, Sender, kMainTable);
            TableId = ResolveTableId(Server, Sender, kMainTable);
            Snapshot = CreateVolatileSnapshot(Server, {kMainTable});
            Pipe = Runtime.ConnectToPipe(Shards.front(), Sender, 0, GetPipeConfigWithRetries());
        }

        ~TScanRoundTest() {
            Runtime.ClosePipe(Pipe, Sender, 0);
        }

        NDataShard::TDataShard& Shard() {
            auto* shard = dynamic_cast<NDataShard::TDataShard*>(Runtime.FindActor(ResolveTablet(Runtime, Shards.front())));
            UNIT_ASSERT(shard);
            return *shard;
        }

        THolder<TEvDataShard::TEvBuildIndexCreateRequest> MakeRequest(ui64 round, const TRowVersion& snapshot) {
            auto request = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
            auto& record = request->Record;
            record.SetId(BuildId);
            record.SetTabletId(Shards.front());
            record.SetOwnerId(TableId.PathId.OwnerId);
            record.SetPathId(TableId.PathId.LocalPathId);
            record.SetDatabaseName(kDatabaseName);
            record.SetTargetName(kIndexTable);
            record.AddIndexColumns("value");
            record.AddIndexColumns("key");
            record.SetSnapshotStep(snapshot.Step);
            record.SetSnapshotTxId(snapshot.TxId);
            record.SetSeqNoGeneration(1);
            record.SetSeqNoRound(round);
            Shard().GetUserTables().at(TableId.PathId.LocalPathId)->Range.Serialize(*record.MutableKeyRange());
            return request;
        }

        void Send(THolder<TEvDataShard::TEvBuildIndexCreateRequest> request) {
            Runtime.SendToPipe(Pipe, Sender, request.Release(), 0);
        }

        void Synchronize() {
            auto barrier = MakeHolder<TEvTablet::TEvLocalMKQL>();
            barrier->Record.MutableProgram()->MutableProgram()->SetText("((return (AsList (SetResult 'Result (Uint32 '1)))))");
            Runtime.SendToPipe(Pipe, Sender, barrier.Release(), 0);
            const auto response = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvLocalMKQLResponse>(Sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), NKikimrProto::OK, response->Get()->Record.DebugString());
        }

        TString WaitTerminal() {
            auto& scans = Shard().GetBuildIndexScanManager().GetScans();
            Runtime.WaitFor("retained index scan result", [&] {
                const auto* info = scans.FindPtr(BuildId);
                return info && info->ResponseType == static_cast<ui32>(NDataShard::EBuildIndexEventType::SecondaryIndexResponseFinal);
            }, TDuration::Seconds(10));
            return scans.at(BuildId).FinalProgressRecordSerialized;
        }
    };

    static void CheckScanRoundPreservation(bool completed, bool stale) {
        TScanRoundTest test;
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(test.Runtime);
        test.Send(test.MakeRequest(3, test.Snapshot));
        test.Runtime.WaitFor("original index upload", [&] { return uploads.size() == 1; }, TDuration::Seconds(10));
        TString terminal;
        if (completed) {
            uploads.Unblock();
            terminal = test.WaitTerminal();
            ReadShardedTable(test.Server, kMainTable);
        }

        auto replacement = test.MakeRequest(stale ? 2 : 4, test.Snapshot);
        if (!stale) {
            replacement->Record.ClearSnapshotStep();
        }
        test.Send(std::move(replacement));
        if (!stale) {
            const auto rejected = test.Runtime.GrabEdgeEventRethrow<TEvDataShard::TEvBuildIndexProgressResponse>(test.Sender);
            UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->Record.GetRequestSeqNoRound(), 4u);
            UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->Record.GetStatus(), NKikimrIndexBuilder::BAD_REQUEST);
        }
        test.Synchronize();

        auto& shard = test.Shard();
        UNIT_ASSERT_VALUES_EQUAL(shard.GetScanManager().Get(TScanRoundTest::BuildId)->SeqNo.Round, 3u);
        const auto& durable = shard.GetBuildIndexScanManager().GetScans().at(TScanRoundTest::BuildId);
        UNIT_ASSERT_VALUES_EQUAL(durable.SeqNoRound, 3u);
        if (completed) {
            UNIT_ASSERT_VALUES_EQUAL(durable.FinalProgressRecordSerialized, terminal);
        }
        uploads.Stop().Unblock();
        NKikimrTxDataShard::TEvBuildIndexProgressResponse response;
        UNIT_ASSERT(response.ParseFromString(test.WaitTerminal()));
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), NKikimrIndexBuilder::DONE);
        UNIT_ASSERT_VALUES_EQUAL(response.GetRequestSeqNoRound(), 3u);
    }

    Y_UNIT_TEST_TWIN(StaleRoundPreservesScanAndTerminal, Completed) {
        CheckScanRoundPreservation(Completed, true);
    }

    Y_UNIT_TEST_TWIN(RejectedRoundPreservesScanAndTerminal, Completed) {
        CheckScanRoundPreservation(Completed, false);
    }

    Y_UNIT_TEST(DeferredRoundsResumeWithoutRegressing) {
        constexpr ui64 txId = 1001;
        TScanRoundTest test(2);
        TBlockEvents<TEvTxProcessing::TEvReadSet> readSets(test.Runtime, [](const auto& event) {
            return event->Get()->Record.GetTxId() == txId
                && !(event->Get()->Record.GetFlags() & NKikimrTx::TEvReadSet::FLAG_NO_DATA);
        });
        auto prepare = [&](size_t partition, ui32 key) {
            auto request = MakeWriteRequest(txId, NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, test.TableId,
                std::vector<ui32>{1, 2}, std::vector<TCell>{TCell::Make(key), TCell::Make<ui32>(999)});
            auto& locks = *request->Record.MutableLocks();
            locks.SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            for (ui64 shard : test.Shards) {
                locks.AddSendingShards(shard);
                locks.AddReceivingShards(shard);
            }
            test.Runtime.SendToPipe(test.Shards.at(partition), test.Sender, request.release(), 0, GetPipeConfigWithRetries());
            return WaitForWriteCompleted(test.Runtime, test.Sender, NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        };
        const auto first = prepare(0, 1);
        const auto second = prepare(1, 1u << 31);
        SendProposeToCoordinator(test.Runtime, test.Sender, {test.Shards.begin(), test.Shards.end()}, {
            .TxId = txId,
            .Coordinator = first.GetDomainCoordinators(0),
            .MinStep = Max(first.GetMinStep(), second.GetMinStep()),
            .MaxStep = Min(first.GetMaxStep(), second.GetMaxStep()),
            .Volatile = true,
        });
        test.Runtime.WaitFor("volatile write decisions", [&] { return readSets.size() >= 2; }, TDuration::Seconds(10));
        const auto snapshot = CreateVolatileSnapshot(test.Server, {kMainTable});
        UNIT_ASSERT(test.Shard().GetVolatileTxManager().HasVolatileTxsAtSnapshot(snapshot));

        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(test.Runtime);
        for (ui64 round = 1; round <= 5; ++round) {
            test.Send(test.MakeRequest(round, snapshot));
        }
        test.Synchronize();
        UNIT_ASSERT(!test.Shard().GetScanManager().Get(TScanRoundTest::BuildId));
        UNIT_ASSERT(!test.Shard().GetBuildIndexScanManager().GetScans().contains(TScanRoundTest::BuildId));
        UNIT_ASSERT(uploads.empty());

        readSets.Stop().Unblock();
        for (size_t i = 0; i < test.Shards.size(); ++i) {
            WaitForWriteCompleted(test.Runtime, test.Sender);
        }
        test.Runtime.WaitFor("deferred index upload", [&] { return !uploads.empty(); }, TDuration::Seconds(10));
        test.Synchronize();
        UNIT_ASSERT_VALUES_EQUAL(test.Shard().GetScanManager().Get(TScanRoundTest::BuildId)->SeqNo.Round, 5u);
        UNIT_ASSERT_VALUES_EQUAL(test.Shard().GetBuildIndexScanManager().GetScans().at(TScanRoundTest::BuildId).SeqNoRound, 5u);
        uploads.Stop().Unblock();
        NKikimrTxDataShard::TEvBuildIndexProgressResponse response;
        UNIT_ASSERT(response.ParseFromString(test.WaitTerminal()));
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), NKikimrIndexBuilder::DONE);
        UNIT_ASSERT_VALUES_EQUAL(response.GetRequestSeqNoRound(), 5u);
    }

    Y_UNIT_TEST(BadRequest) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        // Allow manipulating shadow data using normal schemeshard operations
        runtime.GetAppData().AllowShadowDataInSchemeShardForTests = true;

        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);

        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvBuildIndexCreateRequest& request) {
            request.SetTabletId(0);
        }, TStringBuilder() << "{ <main>: Error: Wrong shard 0 this is " << GetTableShards(server, sender, kMainTable)[0] << " }");
        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvBuildIndexCreateRequest& request) {
            request.SetPathId(0);
        }, "{ <main>: Error: Unknown table id: 0 }");

        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvBuildIndexCreateRequest& request) {
            request.SetSnapshotStep(request.GetSnapshotStep() + 1);
        }, "Error: Unknown snapshot", true);
        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvBuildIndexCreateRequest& request) {
            request.SetSnapshotTxId(request.GetSnapshotTxId() + 1);
        }, "Error: Unknown snapshot", true);

        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvBuildIndexCreateRequest& request) {
            request.ClearTargetName();
        }, "{ <main>: Error: Empty target table name }");
        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvBuildIndexCreateRequest& request) {
            request.SetTargetName("");
        }, "{ <main>: Error: Empty target table name }");

        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvBuildIndexCreateRequest& request) {
            request.AddIndexColumns("some");
        }, "{ <main>: Error: Unknown index column: some }");
        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvBuildIndexCreateRequest& request) {
            request.AddDataColumns("some");
        }, "{ <main>: Error: Unknown data column: some }");

        // test multiple issues:
        DoBadRequest(server, sender, [](NKikimrTxDataShard::TEvBuildIndexCreateRequest& request) {
            request.AddIndexColumns("some1");
            request.AddDataColumns("some2");
        }, "[ { <main>: Error: Unknown index column: some1 } { <main>: Error: Unknown data column: some2 } ]");
    }

    Y_UNIT_TEST_TWIN(ReplayCompletedScanToRequester, RestartShard) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        runtime.GetAppData().AllowShadowDataInSchemeShardForTests = true;
        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        CreateShardedTableForIndex(server, sender, "/Root", "table-2", 1, false);
        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 100);");
        const auto snapshot = CreateVolatileSnapshot(server, {kMainTable});
        const auto shard = GetTableShards(server, sender, kMainTable).front();

        NKikimrTxDataShard::TEvBuildIndexCreateRequest request;
        auto observeRequest = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& event) {
            request = event->Get()->Record;
        });
        TString terminal;
        auto observeTerminal = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            if (event->Get()->Record.GetStatus() == NKikimrIndexBuilder::DONE) {
                terminal = event->Get()->Record.SerializeAsString();
            }
        });
        ui32 uploads = 0;
        auto observeUploads = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto&) { ++uploads; });
        DoBuildIndex(server, sender, kDatabaseName, kMainTable, kIndexTable, snapshot, NKikimrIndexBuilder::DONE);
        // A subsequent read completes after the transaction retaining the result.
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, kMainTable), "key = 1, value = 100\n");
        UNIT_ASSERT(request.GetId());
        UNIT_ASSERT(!terminal.empty());
        UNIT_ASSERT(uploads);
        observeRequest.Remove();
        observeTerminal.Remove();
        const auto initialUploads = uploads;

        if (RestartShard) {
            RebootTablet(runtime, shard, sender);
        }

        const auto requester = runtime.AllocateEdgeActor();
        TString reply;
        auto observeReply = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            if (event->GetRecipientRewrite() == requester) {
                reply = event->Get()->Record.SerializeAsString();
            }
        });
        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            reply.clear();
            auto duplicate = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
            duplicate->Record = request;
            runtime.SendToPipe(shard, requester, duplicate.Release(), 0, GetPipeConfigWithRetries());
            runtime.WaitFor("retained result addressed to the duplicate requester", [&] { return !reply.empty(); }, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(reply, terminal);
            UNIT_ASSERT_VALUES_EQUAL(uploads, initialUploads);
        }
    }

    Y_UNIT_TEST(RunScan) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        // Allow manipulating shadow data using normal schemeshard operations
        runtime.GetAppData().AllowShadowDataInSchemeShardForTests = true;

        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);

        // Upsert some initial values
        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 100), (3, 300), (5, 500);");

        CreateShardedTableForIndex(server, sender, "/Root", "table-2", 1, false);

        auto snapshot = CreateVolatileSnapshot(server, { kMainTable });

        DoBuildIndex(server, sender, kDatabaseName, kMainTable, kIndexTable, snapshot, NKikimrIndexBuilder::EBuildStatus::DONE);

        // Writes to shadow data should not be visible yet
        auto data = ReadShardedTable(server, kIndexTable);
        UNIT_ASSERT_VALUES_EQUAL(data, "");

        // Alter table: disable shadow data and change compaction policy
        auto policy = NLocalDb::CreateDefaultUserTablePolicy();
        policy->KeepEraseMarkers = false;
        WaitTxNotification(server, AsyncAlterAndDisableShadow(server, "/Root", "table-2", policy.Get()));

        // Shadow data must be visible now
        auto data2 = ReadShardedTable(server, kIndexTable);
        UNIT_ASSERT_VALUES_EQUAL(data2,
                                 "value = 100, key = 1\n"
                                 "value = 300, key = 3\n"
                                 "value = 500, key = 5\n");
    }

    Y_UNIT_TEST(ShadowBorrowCompaction) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NLog::PRI_DEBUG);

        // Allow manipulating shadow data using normal schemeshard operations
        runtime.GetAppData().AllowShadowDataInSchemeShardForTests = true;

        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);

        // Upsert some initial values
        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 100), (2, 200), (3, 300), (4, 400), (5, 500);");

        CreateShardedTableForIndex(server, sender, "/Root", "table-2", 1, false);

        TBlockEvents<TEvDataShard::TEvCompactBorrowed> block(runtime, [&](const TEvDataShard::TEvCompactBorrowed::TPtr& event) {
            return runtime.FindActorName(event->Sender) == "FLAT_SCHEMESHARD_ACTOR";
        });

        auto snapshot = CreateVolatileSnapshot(server, { kMainTable });

        DoBuildIndex(server, sender, kDatabaseName, kMainTable, kIndexTable, snapshot, NKikimrIndexBuilder::EBuildStatus::DONE);

        // Writes to shadow data should not be visible yet
        auto data = ReadShardedTable(server, kIndexTable);
        UNIT_ASSERT_VALUES_EQUAL(data, "");

        // Split index
        auto shards1 = GetTableShards(server, sender, kIndexTable);
        UNIT_ASSERT_VALUES_EQUAL(shards1.size(), 1u);

        // Split would fail otherwise :(
        SetSplitMergePartCountLimit(server->GetRuntime(), -1);

        auto senderSplit = runtime.AllocateEdgeActor();
        ui64 txId = AsyncSplitTable(server, senderSplit, kIndexTable, shards1.at(0), 300);
        WaitTxNotification(server, senderSplit, txId);

        auto shards2 = GetTableShards(server, sender, kIndexTable);
        UNIT_ASSERT_VALUES_EQUAL(shards2.size(), 2u);

        for (auto shardIndex : xrange(2u)) {
            auto stats = WaitTableStats(runtime, shards2.at(shardIndex));
            // Cerr << "Received shard stats:" << Endl << stats.DebugString() << Endl;

            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), shardIndex == 0 ? 2 : 3);

            THashSet<ui64> owners(stats.GetUserTablePartOwners().begin(), stats.GetUserTablePartOwners().end());
            // Note: datashard always adds current shard to part owners, even if there are no parts
            UNIT_ASSERT_VALUES_EQUAL(owners, (THashSet<ui64>{shards1.at(0), shards2.at(shardIndex)}));

            auto tableId = ResolveTableId(server, sender, kIndexTable);
            auto result = CompactBorrowed(runtime, shards2.at(shardIndex), tableId);
            // Cerr << "Compact result " << result.DebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(result.GetTabletId(), shards2.at(shardIndex));
            UNIT_ASSERT_VALUES_EQUAL(result.GetPathId().GetOwnerId(), tableId.PathId.OwnerId);
            UNIT_ASSERT_VALUES_EQUAL(result.GetPathId().GetLocalId(), tableId.PathId.LocalPathId);

            for (int i = 0; i < 5 && (owners.size() > 1 || owners.contains(shards1.at(0))); ++i) {
                auto stats = WaitTableStats(runtime, shards2.at(shardIndex));
                owners = THashSet<ui64>(stats.GetUserTablePartOwners().begin(), stats.GetUserTablePartOwners().end());
            }

            UNIT_ASSERT_VALUES_EQUAL(owners, (THashSet<ui64>{shards2.at(shardIndex)}));
        }

        // Alter table: disable shadow data and change compaction policy
        auto policy = NLocalDb::CreateDefaultUserTablePolicy();
        policy->KeepEraseMarkers = false;
        WaitTxNotification(server, AsyncAlterAndDisableShadow(server, "/Root", "table-2", policy.Get()));

        // Shadow data must be visible now
        auto data2 = ReadShardedTable(server, kIndexTable);
        UNIT_ASSERT_VALUES_EQUAL(data2,
                                 "value = 100, key = 1\n"
                                 "value = 200, key = 2\n"
                                 "value = 300, key = 3\n"
                                 "value = 400, key = 4\n"
                                 "value = 500, key = 5\n");
    }
}

} // namespace NKikimr
