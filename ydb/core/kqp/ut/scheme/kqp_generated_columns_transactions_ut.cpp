#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/protos/tx.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/tx.h>
#include <ydb/core/tx/tx_processing.h>

#include <util/generic/map.h>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

bool HasReadSetDecision(const NKikimrTx::TEvReadSet& record) {
    return !(record.GetFlags() & NKikimrTx::TEvReadSet::FLAG_EXPECT_READSET);
}

void CheckReadSetDecisions(const TBlockEvents<TEvTxProcessing::TEvReadSet>& readSets,
    const TRowVersion& transactionVersion, ui64 peerShard, bool abortTx)
{
    for (const auto& event : readSets) {
        const auto& record = event->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetStep(), transactionVersion.Step);
        UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), transactionVersion.TxId);
        if (!HasReadSetDecision(record)) {
            continue;
        }

        const bool expectsAbort = abortTx && record.GetTabletSource() == peerShard;
        if (record.GetFlags() & NKikimrTx::TEvReadSet::FLAG_NO_DATA) {
            UNIT_ASSERT(expectsAbort);
        } else {
            NKikimrTx::TReadSetData data;
            UNIT_ASSERT(data.ParseFromString(record.GetReadSet()));
            const auto expectedDecision = expectsAbort ? NKikimrTx::TReadSetData::DECISION_ABORT : NKikimrTx::TReadSetData::DECISION_COMMIT;
            UNIT_ASSERT_VALUES_EQUAL(ui32(data.GetDecision()), ui32(expectedDecision));
        }
    }
}

TMap<i32, i32> ReadAttemptedUploadRows(const TBlockEvents<TEvDataShard::TEvUploadRowsRequest>& uploads, ui64 buildId) {
    TMap<i32, i32> attempted;
    for (const auto& event : uploads) {
        const auto& record = event->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetFillIfUnset().GetBuildIndexId(), buildId);
        UNIT_ASSERT(record.GetFillIfUnset().GetColumnId());
        for (const auto& row : record.GetRows()) {
            const TSerializedCellVec key(row.GetKeyColumns());
            const TSerializedCellVec values(row.GetValueColumns());
            UNIT_ASSERT_VALUES_EQUAL(key.GetCells().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(values.GetCells().size(), 1u);
            UNIT_ASSERT(!values.GetCells().at(0).IsNull());
            const i32 k = key.GetCells().at(0).AsValue<i32>();
            const i32 g = values.GetCells().at(0).AsValue<i32>();
            const auto [it, inserted] = attempted.emplace(k, g);
            UNIT_ASSERT_C(inserted || it->second == g, "retry changed the attempted value for key " << k);
        }
    }
    return attempted;
}

void CheckGeneratedBackfillPendingTransaction(bool volatileTx, bool abortTx) {
    NKikimrConfig::TAppConfig appConfig;
    auto& flags = *appConfig.MutableFeatureFlags();
    flags.SetEnableGeneratedStored(true);
    flags.SetEnableAddColumnGeneratedStored(true);
    flags.SetEnableDataShardVolatileTransactions(volatileTx);
    flags.SetEnableDataShardWriteAlwaysVolatile(volatileTx);
    flags.SetEnableVolatileTransactionArbiters(false);
    appConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
    TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false).SetUseRealThreads(false));
    auto client = kikimr.GetQueryClient();
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    const auto execute = [&](const std::string& query) {
        auto result = kikimr.RunCall([&] {
            return client.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
        return result;
    };

    execute("CREATE TABLE Target (k Int32 NOT NULL, a Int32, b Int32, PRIMARY KEY(k));");
    execute("CREATE TABLE Peer (k Int32 NOT NULL, value Int32, PRIMARY KEY(k));");
    execute("UPSERT INTO Target(k,a,b) VALUES(1,1,2),(2,3,4); UPSERT INTO Peer(k,value) VALUES(1,10);");

    const auto sender = runtime.AllocateEdgeActor();
    const auto targetShards = GetTableShards(&kikimr.GetTestServer(), sender, "/Root/Target");
    const auto peerShards = GetTableShards(&kikimr.GetTestServer(), sender, "/Root/Peer");
    UNIT_ASSERT_VALUES_EQUAL(targetShards.size(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(peerShards.size(), 1u);
    const ui64 targetShard = targetShards.front();
    const ui64 peerShard = peerShards.front();

    TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime, [](const auto& event) {
        const auto& columns = event->Get()->Record.GetColumnBuildSettings();
        return columns.columnSize() == 1 && columns.column(0).has_default_from_expression();
    });
    TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, [](const auto& event) {
        return event->Get()->Record.HasFillIfUnset();
    });
    auto altered = kikimr.RunInThreadPool([&] {
        return client.ExecuteQuery("ALTER TABLE Target ADD COLUMN g Int32 GENERATED ALWAYS AS(a + 10 * b) STORED;",
            TTxControl::NoTx()).GetValueSync();
    });
    runtime.WaitFor("generated column installed before scanning", [&] {
        return !scans.empty();
    }, TDuration::Seconds(30));
    UNIT_ASSERT_VALUES_EQUAL(scans.size(), 1u);
    const auto& originalScan = scans.front()->Get()->Record;
    UNIT_ASSERT_VALUES_EQUAL(originalScan.GetTabletId(), targetShard);
    UNIT_ASSERT(!originalScan.HasSnapshotStep());
    UNIT_ASSERT(!originalScan.HasSnapshotTxId());
    const ui64 buildId = originalScan.GetId();
    const auto targetActor = scans.front()->GetRecipientRewrite();

    auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
    auto started = kikimr.RunCall([&] {
        return session.ExecuteQuery(R"(
            SELECT value FROM Peer WHERE k = 1;
            UPSERT INTO Target(k,a,b) VALUES(1,7,8),(3,9,10);
            DELETE FROM Target WHERE k = 2;
            UPSERT INTO Peer(k,value) VALUES(2,200);
        )", TTxControl::BeginTx(TTxSettings::SerializableRW())).GetValueSync();
    });
    UNIT_ASSERT_C(started.IsSuccess(), started.GetIssues().ToString());
    UNIT_ASSERT(started.GetTransaction());
    auto transaction = *started.GetTransaction();
    // Send deferred writes to DataShard and verify their visibility inside the transaction.
    const auto ownRows = kikimr.RunCall([&] {
        return session.ExecuteQuery("SELECT k,a,b FROM Target ORDER BY k; SELECT k,value FROM Peer ORDER BY k;",
            TTxControl::Tx(transaction)).GetValueSync();
    });
    UNIT_ASSERT_C(ownRows.IsSuccess(), ownRows.GetIssues().ToString());
    CompareYson("[[1;[7];[8]];[3;[9];[10]]]", FormatResultSetYson(ownRows.GetResultSet(0)));
    CompareYson("[[1;[10]];[2;[200]]]", FormatResultSetYson(ownRows.GetResultSet(1)));
    if (abortTx) {
        // Break the peer's read lock while Target still participates in the transaction.
        execute("UPSERT INTO Peer(k,value) VALUES(1,11);");
    }

    TMaybe<TRowVersion> transactionVersion;
    auto plans = runtime.AddObserver<TEvTxProcessing::TEvPlanStep>([&](const auto& event) {
        const auto& record = event->Get()->Record;
        if (record.GetTabletID() == targetShard) {
            UNIT_ASSERT_VALUES_EQUAL(record.TransactionsSize(), 1);
            transactionVersion = TRowVersion(record.GetStep(), record.GetTransactions(0).GetTxId());
        }
    });
    bool targetPrepared = false;
    auto prepares = runtime.AddObserver<NEvents::TDataEvents::TEvWrite>([&](const auto& event) {
        const auto mode = event->Get()->Record.GetTxMode();
        if (event->GetRecipientRewrite() == targetActor
            && (mode == NKikimrDataEvents::TEvWrite::MODE_PREPARE
                || mode == NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE))
        {
            UNIT_ASSERT_VALUES_EQUAL(mode, volatileTx ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE
                : NKikimrDataEvents::TEvWrite::MODE_PREPARE);
            targetPrepared = true;
        }
    });
    TBlockEvents<TEvTxProcessing::TEvReadSet> readSets(runtime, [&](const auto& event) {
        const auto& record = event->Get()->Record;
        return (record.GetTabletSource() == targetShard && record.GetTabletDest() == peerShard)
            || (record.GetTabletSource() == peerShard && record.GetTabletDest() == targetShard);
    });
    // Keep early abort replies from reaching KQP before both participants exchange readsets.
    TBlockEvents<NEvents::TDataEvents::TEvWriteResult> completions(runtime, [&](const auto& event) {
        const auto& record = event->Get()->Record;
        return transactionVersion && record.GetTxId() == transactionVersion->TxId
            && (record.GetOrigin() == targetShard || record.GetOrigin() == peerShard)
            && !event->Get()->IsPrepared();
    });
    auto committed = kikimr.RunInThreadPool([&] {
        return session.ExecuteQuery("SELECT 1;", TTxControl::Tx(transaction).CommitTx()).GetValueSync();
    });
    const auto hasDecision = [&](ui64 source) {
        for (const auto& event : readSets) {
            const auto& record = event->Get()->Record;
            if (record.GetTabletSource() == source && HasReadSetDecision(record)) {
                return true;
            }
        }
        return false;
    };
    runtime.WaitFor("both planned participants held at real readset exchange", [&] {
        return hasDecision(targetShard) && hasDecision(peerShard);
    }, TDuration::Seconds(30));
    UNIT_ASSERT(targetPrepared);
    UNIT_ASSERT(transactionVersion);
    UNIT_ASSERT(!committed.HasValue());
    CheckReadSetDecisions(readSets, *transactionVersion, peerShard, abortTx);

    scans.Stop().Unblock();
    runtime.WaitFor("generated upload while the transaction remains unresolved", [&] {
        return !uploads.empty();
    }, TDuration::Seconds(30));
    UNIT_ASSERT(!committed.HasValue());
    UNIT_ASSERT(hasDecision(targetShard) && hasDecision(peerShard));

    const auto attempted = ReadAttemptedUploadRows(uploads, buildId);
    // Only the committed seed rows are visible while the transaction is pending.
    const TMap<i32, i32> expectedSeedRows = {{1, 21}, {2, 43}};
    UNIT_ASSERT_VALUES_EQUAL(attempted.size(), expectedSeedRows.size());
    for (const auto& [key, value] : expectedSeedRows) {
        UNIT_ASSERT(attempted.contains(key));
        UNIT_ASSERT_VALUES_EQUAL(attempted.at(key), value);
    }

    if (volatileTx) {
        TDispatchOptions dispatchUpload;
        dispatchUpload.FinalEvents.emplace_back([&](IEventHandle& event) {
            return event.GetTypeRewrite() == TEvDataShard::TEvUploadRowsRequest::EventType
                && event.GetRecipientRewrite() == targetActor
                && event.Get<TEvDataShard::TEvUploadRowsRequest>()->Record.GetFillIfUnset().GetBuildIndexId() == buildId;
        });
        // Observe dispatch to DataShard since the upload reply can wait for the transaction decision.
        uploads.Unblock(1);
        UNIT_ASSERT_C(runtime.DispatchEvents(dispatchUpload, TDuration::Seconds(30)),
            "Generated upload did not reach DataShard while the volatile transaction was unresolved");
        UNIT_ASSERT(!committed.HasValue());
        UNIT_ASSERT(hasDecision(targetShard) && hasDecision(peerShard));
    }

    readSets.Stop().Unblock();
    completions.Stop().Unblock();
    const auto outcome = kikimr.RunCall([&] { return committed.GetValueSync(); });
    UNIT_ASSERT_VALUES_EQUAL_C(outcome.GetStatus(), abortTx ? EStatus::ABORTED : EStatus::SUCCESS,
        outcome.GetIssues().ToString());
    plans.Remove();
    prepares.Remove();

    uploads.Stop().Unblock();
    const auto built = kikimr.RunCall([&] { return altered.GetValueSync(); });
    UNIT_ASSERT_C(built.IsSuccess(), built.GetIssues().ToString());
    const TString expectedTarget = abortTx ? "[[1;[1];[2];[21]];[2;[3];[4];[43]]]" : "[[1;[7];[8];[87]];[3;[9];[10];[109]]]";
    const TString expectedPeer = abortTx ? "[[1;[11]]]" : "[[1;[10]];[2;[200]]]";
    CompareYson(expectedTarget, FormatResultSetYson(execute("SELECT k,a,b,g FROM Target ORDER BY k;").GetResultSet(0)));
    CompareYson(expectedPeer, FormatResultSetYson(execute("SELECT k,value FROM Peer ORDER BY k;").GetResultSet(0)));
}

} // namespace

Y_UNIT_TEST_SUITE(KqpGeneratedColumnsTransactions) {
    Y_UNIT_TEST_TWIN(BackfillScansWhilePlannedTransactionIsPending, Abort) {
        CheckGeneratedBackfillPendingTransaction(false, Abort);
    }

    Y_UNIT_TEST_TWIN(BackfillScansWhileVolatileTransactionIsPending, Abort) {
        CheckGeneratedBackfillPendingTransaction(true, Abort);
    }
}

} // namespace NKikimr::NKqp
