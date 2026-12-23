#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <ydb/core/base/tablet.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

Y_UNIT_TEST_SUITE(KqpReattach) {
    Y_UNIT_TEST(ReattachDeliveryProblem) {
        TKikimrSettings settings;
        settings.SetUseRealThreads(false).SetEnableDataShardVolatileTransactions(false);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.GetQueryClient();
        TActorId writer;
        ui64 tablet = 0;
        auto prepared = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>([&](auto& ev) {
            if (ev->Get()->IsPrepared()) {
                writer = ev->Recipient;
                tablet = ev->Get()->Record.GetOrigin();
            }
        });
        auto propose = runtime.AddObserver<TEvTxProxy::TEvProposeTransaction>([&](auto& ev) {
            UNIT_ASSERT(writer);
            const auto txId = ev->Get()->Record.GetTransaction().GetTxId();
            runtime.Send(writer, {}, new TEvDataShard::TEvProposeTransactionRestart(tablet, txId));
            runtime.Send(writer, {}, new TEvPipeCache::TEvDeliveryProblem(tablet, true));
            ev.Reset();
        });
        // Lose every attach, including the retries. The commit outcome remains unknown.
        size_t attempts = 0;
        auto attach = runtime.AddObserver<TEvDataShard::TEvProposeTransactionAttach>([&](auto& ev) {
            ++attempts;
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, attempts);
            runtime.Send(writer, {}, new TEvPipeCache::TEvDeliveryProblem(tablet, true));
            ev.Reset();
        });

        auto future = kikimr.RunInThreadPool([&] {
            return db.ExecuteQuery(R"(
                UPSERT INTO `/Root/TwoShard` (Key, Value1) VALUES (1u, 'value'), (4000000001u, 'value');
            )", TTxControl::BeginTx().CommitTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
        auto result = runtime.WaitFuture(future, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::UNDETERMINED, result.GetIssues().ToString());
        UNIT_ASSERT(attempts > 1);
    }

    Y_UNIT_TEST_QUAD(DisconnectBeforeAndAfterCompletion, DuringCommit, External) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.GetQueryClient();

        // The table writer owns the first shard. The buffer writer owns the read-only second shard.
        const auto shards = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), "/Root/TwoShard");
        const auto tablet = shards.at(External ? 1 : 0);
        TActorId writer;
        bool finished = false;
        TBlockEvents<NEvents::TDataEvents::TEvWriteResult> writes(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetOrigin() == tablet) {
                if (ev->Get()->IsPrepared()) {
                    writer = ev->Recipient;
                } else if (writer && record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED) {
                    finished = true;
                }
                return false;
            }
            return (!DuringCommit && ev->Get()->IsPrepared())
                || (writer && record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        });
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> proposals(runtime, [&](const auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Sender == writer, External);
            return DuringCommit;
        });
        auto future = kikimr.RunInThreadPool([&] {
            return db.ExecuteQuery(R"(
                SELECT * FROM `/Root/TwoShard`;
                UPSERT INTO `/Root/TwoShard` (Key, Value1) VALUES (2u, 'value');
            )", TTxControl::BeginTx().CommitTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
        runtime.WaitFor("shard ready to reattach", [&] {
            return writer && (DuringCommit ? !proposals.empty() : !writes.empty());
        }, TDuration::Seconds(30));
        TBlockEvents<TEvDataShard::TEvProposeTransactionAttachResult> replies(runtime);
        runtime.Send(writer, {}, new TEvPipeCache::TEvDeliveryProblem(tablet, false));
        runtime.WaitFor("attach reply", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), NKikimrProto::OK);
        replies.Stop().Unblock();
        proposals.Unblock();
        writes.Unblock();

        runtime.WaitFor("only the other shard is pending", [&] { return finished && !writes.empty(); }, TDuration::Seconds(30));
        runtime.Send(writer, {}, new TEvPipeCache::TEvDeliveryProblem(tablet, false));
        writes.Stop().Unblock();
        auto result = runtime.WaitFuture(future, TDuration::Seconds(30));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    Y_UNIT_TEST_QUAD(IndexedWriteDeliveryProblem, Volatile, LostReply) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false)
            .SetEnableDataShardVolatileTransactions(Volatile);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return db.GetSession().GetValueSync().GetSession(); });
        auto create = kikimr.RunCall([&] {
            return session.ExecuteQuery(R"(
                CREATE TABLE `/Root/IndexedWrite` (
                    key Uint64 NOT NULL,
                    uniq String NOT NULL,
                    PRIMARY KEY (key),
                    INDEX idx_uniq GLOBAL UNIQUE ON (uniq)
                );
            )", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        const auto tablet = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), "/Root/IndexedWrite").at(0);
        const auto cache = runtime.GetLocalServiceId(MakePipePerNodeCacheID(false));
        TActorId pipe;
        auto observePipe = runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](auto& ev) {
            if (ev->Recipient == cache && ev->Get()->TabletId == tablet) {
                pipe = ev->Get()->ClientId;
            }
        });

        // Hold the commit until the base tablet confirms the original transaction.
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> proposals(runtime);
        auto future = kikimr.RunInThreadPool([&] {
            return session.ExecuteQuery(R"(
                INSERT INTO `/Root/IndexedWrite` (key, uniq) VALUES (51u, "51");
            )", TTxControl::NoTx()).ExtractValueSync();
        });
        runtime.WaitFor("commit proposal", [&] { return !proposals.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(pipe);
        const auto& tx = proposals.front()->Get()->Record.GetTransaction();
        UNIT_ASSERT_VALUES_EQUAL(bool(tx.GetFlags() & TEvTxProxy::TEvProposeTransaction::FlagVolatile), Volatile);
        const auto txId = tx.GetTxId();

        TBlockEvents<NEvents::TDataEvents::TEvWriteResult> completed(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return LostReply && record.GetOrigin() == tablet && record.GetTxId() == txId
                && record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED;
        });
        if constexpr (LostReply) {
            // The shard already sent its final answer. It can no longer confirm the outcome.
            proposals.Unblock(1);
            runtime.WaitFor("lost write reply", [&] { return !completed.empty(); }, TDuration::Seconds(30));
        }

        size_t attempts = 0;
        auto observeAttach = runtime.AddObserver<TEvDataShard::TEvProposeTransactionAttach>([&](auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTabletId(), tablet);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTxId(), txId);
            ++attempts;
            if (!LostReply && attempts == 2) {
                // The next reconnect fails before the attach reaches the shard.
                runtime.Send(ev->Sender, {}, new TEvPipeCache::TEvDeliveryProblem(tablet, true));
                ev.Reset();
            }
        });
        auto observeReply = runtime.AddObserver<TEvDataShard::TEvProposeTransactionAttachResult>([&](auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), LostReply ? NKikimrProto::NODATA : NKikimrProto::OK);
            if (!LostReply && ev->Cookie == 1) {
                // The old pipe drops before its OK arrives. The next attach is already scheduled.
                runtime.Send(ev->Recipient, {}, new TEvPipeCache::TEvDeliveryProblem(tablet, false));
            } else if (!LostReply) {
                proposals.Unblock(1);
            }
        });
        runtime.Send(pipe, {}, new TEvTabletPipe::TEvShutdown());
        auto result = runtime.WaitFuture(future, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), LostReply ? EStatus::UNDETERMINED : EStatus::SUCCESS,
            result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(attempts, LostReply ? 1 : 1 + 1 + 1);
        UNIT_ASSERT(proposals.empty());

        auto read = kikimr.RunCall([&] {
            return db.ExecuteQuery(R"(
                SELECT key, uniq FROM `/Root/IndexedWrite` WHERE key = 51u;
                SELECT key, uniq FROM `/Root/IndexedWrite` VIEW idx_uniq WHERE uniq = "51";
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        CompareYson(R"([[51u;"51"]])", FormatResultSetYson(read.GetResultSet(0)));
        CompareYson(R"([[51u;"51"]])", FormatResultSetYson(read.GetResultSet(1)));
    }

    // A volatile prepare reports PREPARED before its completion runs. The
    // reattach must still answer OK while the completion is outstanding:
    // the op is in flight and its reply is outstanding. A volatile
    // prepare writes no step of its own, and its executor completion runs
    // inline unless the completion queue is busy, so hold the queue with
    // a persistent write whose commit result is blocked: the volatile
    // op's completion then queues behind it deterministically. The
    // prepare itself is held at the pipe until then, because the write
    // actor flushes buffered data (an immediate write) before proposing
    // it, and that flush must complete first. Leader leases are off
    // because the early result is lease-gated: a lease commit would
    // flush the log first.
    Y_UNIT_TEST(VolatileAttachBeforeStepCommit) {
        NKikimrConfig::TImmediateControlsConfig controls;
        controls.MutableDataShardControls()->SetEnableLeaderLeases(0);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false)
            .SetEnableDataShardVolatileTransactions(true)
            .SetControls(controls);
        // Keep the base-table INSERT flush separate from the volatile prepare.
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return db.GetSession().GetValueSync().GetSession(); });
        auto create = kikimr.RunCall([&] {
            return session.ExecuteQuery(R"(
                CREATE TABLE `/Root/IndexedWrite` (
                    key Uint64 NOT NULL,
                    uniq String NOT NULL,
                    PRIMARY KEY (key),
                    INDEX idx_uniq GLOBAL UNIQUE ON (uniq)
                );
            )", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        const auto tablet = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), "/Root/IndexedWrite").at(0);

        // Hold the volatile prepare at the pipe. The pre-commit flush
        // (MODE_IMMEDIATE) passes through and completes first.
        TBlockEvents<NEvents::TDataEvents::TEvWrite> prepares(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE;
        });
        auto future = kikimr.RunInThreadPool([&] {
            return session.ExecuteQuery(R"(
                INSERT INTO `/Root/IndexedWrite` (key, uniq) VALUES (51u, "51");
            )", TTxControl::NoTx()).ExtractValueSync();
        });
        runtime.WaitFor("volatile prepare blocked", [&] { return !prepares.empty(); }, TDuration::Seconds(30));

        // Occupy the completion queue with a persistent write on a
        // separate session (a session rejects a second outstanding
        // query). Its commit result stays blocked.
        auto priorSession = kikimr.RunCall([&] { return db.GetSession().GetValueSync().GetSession(); });
        TBlockEvents<TEvTablet::TEvCommitResult> commits(runtime, [&](const auto& ev) {
            return ev->Get()->TabletID == tablet;
        });
        auto prior = kikimr.RunInThreadPool([&] {
            return priorSession.ExecuteQuery(R"(
                INSERT INTO `/Root/IndexedWrite` (key, uniq) VALUES (50u, "50");
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        runtime.WaitFor("prior write commit blocked", [&] { return !commits.empty(); }, TDuration::Seconds(30));

        TActorId writer;
        ui64 txId = 0;
        auto prepared = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (!writer && record.GetOrigin() == tablet && ev->Get()->IsPrepared()) {
                writer = ev->Recipient;
                txId = record.GetTxId();
            }
        });
        // Hold the commit proposal so the coordinator cannot resolve the
        // volatile transaction and close the in-flight window before the
        // attach exchange below completes.
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> proposals(runtime);

        // Release the prepare: its early PREPARED result goes out
        // immediately, and its completion queues behind the prior write.
        prepares.Stop().Unblock();

        runtime.WaitFor("volatile prepare in flight", [&] { return writer && txId; }, TDuration::Seconds(30));

        TBlockEvents<TEvDataShard::TEvProposeTransactionAttachResult> replies(runtime);
        runtime.Send(writer, {}, new TEvPipeCache::TEvDeliveryProblem(tablet, false));
        runtime.WaitFor("attach reply", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        // The reply must correlate with the in-flight prepare:
        // same shard, same transaction.
        // Release the blockers before asserting: if the assertion fails,
        // the blockers' destructors would drop the held commit result
        // and the runtime teardown would dispatch a later step first.
        const auto& reply = replies.front()->Get()->Record;
        const ui64 replyTablet = reply.GetTabletId();
        const ui64 replyTxId = reply.GetTxId();
        const auto attachStatus = reply.GetStatus();
        replies.Stop().Unblock();
        proposals.Stop().Unblock();
        commits.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(replyTablet, tablet);
        UNIT_ASSERT_VALUES_EQUAL(replyTxId, txId);
        UNIT_ASSERT_VALUES_EQUAL(attachStatus, NKikimrProto::OK);

        auto result = runtime.WaitFuture(future, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        auto priorResult = runtime.WaitFuture(prior, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL_C(priorResult.GetStatus(), EStatus::SUCCESS, priorResult.GetIssues().ToString());

        auto read = kikimr.RunCall([&] {
            return db.ExecuteQuery(R"(
                SELECT key, uniq FROM `/Root/IndexedWrite` WHERE key = 51u;
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        CompareYson(R"([[51u;"51"]])", FormatResultSetYson(read.GetResultSet(0)));
    }
}

} // namespace NKikimr::NKqp
