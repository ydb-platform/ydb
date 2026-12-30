#include "datashard.h"
#include "datashard_impl.h"
#include "datashard_failpoints.h"
#include <ydb/core/tx/data_events/payload_helper.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common_tx.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/tablet_flat/flat_page_iface.h>
#include <ydb/core/tablet_flat/shared_cache_events.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/protos/query_stats.pb.h>
#include <ydb/core/tx/long_tx_service/public/lock_handle.h>
#include <ydb/library/actors/wilson/test_util/fake_wilson_uploader.h>
#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/public/lib/value/value.h>
#include "datashard_ut_common_kqp.h"

#include <util/digest/multi.h>
#include <util/generic/size_literals.h>
#include <util/random/fast.h>
#include <util/string/join.h>

#include <algorithm>

namespace {
    struct TRequestId {
        NActors::TActorId Sender;
        ui64 Id;

        friend std::strong_ordering operator<=>(const TRequestId&, const TRequestId&) = default;
    };
} // namespace

template<> struct THash<TRequestId> {
    size_t operator()(const TRequestId& value) const {
        return ::MultiHash(value.Sender, value.Id);
    }
};

template<> struct std::hash<TRequestId> {
    size_t operator()(const TRequestId& value) const {
        return ::THash<TRequestId>()(value);
    }
};

namespace NKikimr {

using namespace NKikimr::NDataShard;
using namespace NKikimr::NDataShard::NKqpHelpers;
using namespace NLongTxService;
using namespace NSchemeShard;
using namespace Tests;

Y_UNIT_TEST_SUITE(DataShardLockRows) {

    std::tuple<TTestActorRuntime&, Tests::TServer::TPtr, TActorId> TestCreateServer(TPortManager& pm, std::optional<TServerSettings> serverSettings = {}) {
        if (!serverSettings) {
            serverSettings.emplace(pm.GetPort(2134));
            serverSettings->SetDomainName("Root").SetUseRealThreads(false);
        }

        Tests::TServer::TPtr server = new TServer(serverSettings.value());
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_TRACE);

        InitRoot(server, sender);

        return {runtime, server, sender};
    }

    class TTestPipe {
    public:
        TTestPipe(TTestActorRuntime& runtime, ui64 tabletId, ui32 nodeIndex = 0)
            : Runtime(runtime)
            , TabletId(tabletId)
            , NodeIndex(nodeIndex)
        {
            Reopen();
        }

        TTestPipe(const TTestPipe&) = delete;
        TTestPipe& operator=(const TTestPipe&) = delete;
        TTestPipe(TTestPipe&&) = delete;
        TTestPipe& operator=(TTestPipe&&) = delete;

        ~TTestPipe() {
            Close();
        }

        void Reopen() {
            Close();
            PipeActor = Runtime.ConnectToPipe(TabletId, TActorId(), NodeIndex, NTabletPipe::TClientConfig{});
        }

        void Close() {
            if (PipeActor) {
                Runtime.ClosePipe(PipeActor, TActorId(), NodeIndex);
                PipeActor = {};
            }
        }

        ui64 GetTabletId() const {
            return TabletId;
        }

        ui32 GetNodeIndex() const {
            return PipeActor.NodeId() - Runtime.GetNodeId(0);
        }

        void Send(const TActorId& sender, IEventBase* payload, ui64 cookie = 0, NWilson::TTraceId traceId = {}) {
            ui32 nodeIndex = PipeActor.NodeId() - Runtime.GetNodeId(0);
            Runtime.SendToPipe(PipeActor, sender, payload, nodeIndex, cookie, std::move(traceId));
        }

        auto GetOpenTxs(const TTableId& tableId) {
            TActorId sender = Runtime.AllocateEdgeActor(GetNodeIndex());
            Runtime.SendToPipe(PipeActor, sender, new TEvDataShard::TEvGetOpenTxs(tableId.PathId));
            auto ev = Runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetOpenTxsResult>(sender);
            return std::move(ev->Get()->OpenTxs);
        }

    private:
        TTestActorRuntime& Runtime;
        const ui64 TabletId;
        const ui32 NodeIndex;
        TActorId PipeActor;
    };

    class TKeysBuilder {
    public:
        TKeysBuilder(uint32_t cols = 1): Cols(cols)
        { }

        TKeysBuilder&& Add(i32 key) && {
            Cells.push_back(TCell::Make(key));
            return std::move(*this);
        }

        TKeysBuilder&& AddNull() && {
            Cells.emplace_back();
            return std::move(*this);
        }

        TSerializedCellMatrix Build() && {
            return TSerializedCellMatrix(TSerializedCellMatrix::Serialize(Cells, Cells.size()/Cols, Cols));
        }

    private:
        TVector<TCell> Cells;
        const size_t Cols;
    };

    class TLockRowsHelper {
    public:
        TLockRowsHelper(TTestActorRuntime& runtime, TTestPipe& pipe)
            : Runtime(runtime)
            , Pipe(pipe)
            , Sender(Runtime.AllocateEdgeActor(pipe.GetNodeIndex()))
        {}

        using TRequestModifyCallback = std::function<void(NEvents::TDataEvents::TEvLockRows*)>;

        ui64 SendRequest(const TLockHandle& lock, NKikimrDataEvents::ELockMode lockMode, const TTableId& tableId,
                TSerializedCellMatrix keys, const TRequestModifyCallback& callback = {}, NWilson::TTraceId traceId = {}) {
            ui64 requestId = NextRequestId++;
            auto req = std::make_unique<NEvents::TDataEvents::TEvLockRows>(requestId);
            req->Record.SetLockId(lock.GetLockId());
            req->Record.SetLockNodeId(lock.GetLockNodeId());
            req->Record.SetLockMode(lockMode);
            req->SetTableId(tableId);
            req->Record.AddColumnIds(1);
            req->Record.SetPayloadFormat(NKikimrDataEvents::FORMAT_CELLVEC);
            req->SetCellMatrix(keys.ReleaseBuffer());
            if (callback) {
                callback(req.get());
            }
            Pipe.Send(Sender, req.release(), 0, std::move(traceId));
            return requestId;
        }

        ui64 SendRequest(const TLockHandle& lock, const TTableId& tableId, TSerializedCellMatrix keys, const TRequestModifyCallback& callback = {}) {
            return SendRequest(lock, NKikimrDataEvents::PESSIMISTIC_EXCLUSIVE, tableId, keys, callback);
        }

        void SendCancel(ui64 requestId) {
            Pipe.Send(Sender, new NEvents::TDataEvents::TEvLockRowsCancel(requestId));
        }

        std::unique_ptr<NEvents::TDataEvents::TEvLockRowsResult> ExpectResult(ui64 requestId, NKikimrDataEvents::TEvLockRowsResult::EStatus status = NKikimrDataEvents::TEvLockRowsResult::STATUS_SUCCESS, TDuration simTimeout = TDuration::Seconds(1)) {
            auto ev = Runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvLockRowsResult>(Sender, simTimeout);
            UNIT_ASSERT_C(ev, "Expected TEvLockRowsResult was not received after " << simTimeout);
            std::unique_ptr<NEvents::TDataEvents::TEvLockRowsResult> res(ev->Release().Release());
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetRequestId(), requestId);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetStatus(), status);
            return res;
        }

        void ExpectNoResult(TDuration simTimeout = TDuration::Seconds(1)) {
            auto ev = Runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvLockRowsResult>(Sender, simTimeout);
            UNIT_ASSERT_C(!ev, "Unexpected TEvLockRowsResult received: RequestId# " << ev->Get()->Record.GetRequestId() << " Status# " << ev->Get()->Record.GetStatus());
        }

    private:
        TTestActorRuntime& Runtime;
        TTestPipe& Pipe;
        const TActorId Sender;
        ui64 NextRequestId = 1;
    };

    struct TWaitGraphEdge {
        ui64 LockId;
        ui64 OtherLockId;

        friend std::strong_ordering operator<=>(const TWaitGraphEdge&, const TWaitGraphEdge&) = default;
    };

    class TWaitGraphInterceptor : public THashMap<TRequestId, TWaitGraphEdge> {
    public:
        TWaitGraphInterceptor(TTestActorRuntime& runtime, bool suppressEvents = true)
            : Runtime(runtime)
            , AddObserver(Runtime.AddObserver<TEvLongTxService::TEvWaitingLockAdd>(
                [this, suppressEvents](auto& ev) {
                    auto* msg = ev->Get();
                    (*this)[TRequestId{ ev->Sender, msg->RequestId }] = TWaitGraphEdge{ msg->Lock.LockId, msg->OtherLock.LockId };
                    if (suppressEvents) {
                        // Prevent long tx service from processing this event
                        ev.Reset();
                    }
                }))
            , RemoveObserver(Runtime.AddObserver<TEvLongTxService::TEvWaitingLockRemove>(
                [this, suppressEvents](auto& ev) {
                    auto* msg = ev->Get();
                    (*this).erase(TRequestId{ ev->Sender, msg->RequestId });
                    if (suppressEvents) {
                        // Prevent long tx service from processing this event
                        ev.Reset();
                    }
                }))
        {}

        void SendDeadlock(ui64 lockId, ui64 otherLockId) const {
            for (const auto& pr : *this) {
                if (pr.second.LockId == lockId && pr.second.OtherLockId == otherLockId) {
                    ui32 nodeIndex = pr.first.Sender.NodeId() - Runtime.GetNodeId(0);
                    Runtime.Send(
                        IEventHandle::Create(
                            pr.first.Sender,
                            TActorId(),
                            NActors::NewEvent<TEvLongTxService::TEvWaitingLockDeadlock>(pr.first.Id)),
                        nodeIndex, /* viaActorSystem */ true);
                }
            }
        }

        TString ToString(bool withRequestIds = false) const {
            TVector<std::pair<TWaitGraphEdge, TRequestId>> edges;
            for (auto& pr : *this) {
                edges.emplace_back(pr.second, pr.first);
            }
            std::sort(edges.begin(), edges.end());
            TStringBuilder sb;
            for (auto& pr : edges) {
                sb << pr.first.LockId << " -> " << pr.first.OtherLockId;
                if (withRequestIds) {
                    sb << " (" << pr.second.Id << ")";
                }
                sb << "\n";
            }
            return sb;
        }

    private:
        TTestActorRuntime& Runtime;
        TTestActorRuntime::TEventObserverHolder AddObserver;
        TTestActorRuntime::TEventObserverHolder RemoveObserver;
    };

    static TString GetWaitGraphStr(TTestActorRuntime& runtime, ui32 nodeIdx) {
        ui32 nodeId = runtime.GetNodeId(nodeIdx);
        auto sender = runtime.AllocateEdgeActor(nodeIdx);
        runtime.Send(
            MakeLongTxServiceID(nodeId), sender,
            new TEvLongTxService::TEvGetLockWaitGraph, nodeIdx, true);
        auto result = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvGetLockWaitGraphResult>(sender);

        TVector<std::pair<ui64, ui64>> edges;
        for (const auto& edge : result->Get()->WaitEdges) {
            edges.emplace_back(edge.Awaiter.LockId, edge.Blocker.LockId);
        }
        std::sort(edges.begin(), edges.end());
        TStringBuilder wgStr;
        for (auto& [a, b] : edges) {
            wgStr << a << " -> " << b << "\n";
        }
        return wgStr;
    }

    NKikimrMiniKQL::TResult ReadCommitState(TTestActorRuntime& runtime, ui64 shard) {
        auto request = std::make_unique<TEvTablet::TEvLocalMKQL>();
        // The two commit tables share the CommitId prefix. Persistent locks are keyed by LockId.
        request->Record.MutableProgram()->MutableProgram()->SetText(R"((
            (let range '('ExcFrom '('CommitId (Uint64 '0) (Void))))
            (let results (SelectRange 'CommitResults range '('CommitId 'OriginalShardId 'OwnerNodeId 'Result) '()))
            (let links (SelectRange 'CommitIdToLockIds range '('CommitId 'LockId 'OwnerNodeId 'CleanupRequested) '()))
            (let lockRange '('ExcFrom '('LockId (Uint64 '0) (Void))))
            (let locks (SelectRange 'Locks lockRange '('LockId) '()))
            (return (AsList
                (SetResult 'Results (Member results 'List))
                (SetResult 'CommitLocks (Member links 'List))
                (SetResult 'PersistentLocks (Member locks 'List))))
        ))");
        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(shard, sender, request.release(), 0, GetPipeConfigWithRetries());
        const auto response = runtime.GrabEdgeEventRethrow<TEvTablet::TEvLocalMKQLResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), NKikimrProto::OK,
            response->Get()->Record.ShortDebugString());
        return response->Get()->Record.GetExecutionEngineEvaluatedResponse();
    }

    NKikimrDataEvents::TEvWriteResult DecodeCommitResult(const NClient::TValue& row) {
        NKikimrDataEvents::TEvWriteResult result;
        UNIT_ASSERT(result.ParseFromString(TString(row["Result"])));
        UNIT_ASSERT_VALUES_EQUAL(result.GetOrigin(), ui64(row["OriginalShardId"]));
        return result;
    }

    NKikimrMiniKQL::TResult WaitForCommitCleanup(TTestActorRuntime& runtime, ui64 shard, size_t remainingLinks = 0) {
        const auto deadline = runtime.GetCurrentTime() + TDuration::Seconds(5);
        for (;;) {
            auto state = ReadCommitState(runtime, shard);
            const auto rows = NClient::TValue::Create(state);
            if (!rows["Results"].Size() && rows["CommitLocks"].Size() == remainingLinks) {
                return state;
            }
            UNIT_ASSERT_C(runtime.GetCurrentTime() < deadline, state.ShortDebugString());
            runtime.SimulateSleep(TDuration::MilliSeconds(10));
        }
    }

    class TRetryableCommitTest {
    public:
        using TWriteResult = NKikimrDataEvents::TEvWriteResult;
        using TReadSet = NKikimrTx::TEvReadSet;
        using TDecision = NKikimrTx::TReadSetData;

        TRetryableCommitTest(TTestActorRuntime& runtime, const Tests::TServer::TPtr& server, TActorId sender,
                TStringBuf partitionAtKeys = "10")
            : TRetryableCommitTest(runtime, server, sender, CreateTable(runtime, server, sender, partitionAtKeys))
        {}

        TRetryableCommitTest(TTestActorRuntime& runtime, const Tests::TServer::TPtr& server, TActorId sender,
                const TTableId& tableId)
            : Runtime(runtime)
            , Sender(sender)
            , TableId(tableId)
            , Shards(GetTableShards(server, Sender, "/Root/retryable_commit"))
            , PeerShard(Shards.at(1))
            , Pipe(Runtime, Shards.at(0))
            , LockRows(Runtime, Pipe)
            , PeerVotes(Runtime, [this](const auto& ev) {
                return ev->Sender != Sender && ev->Get()->Record.GetTxId() == TxId;
            })
        {}

        NKikimrDataEvents::TLock LockRow(const TLockHandle& lock) {
            const auto request = LockRows.SendRequest(lock, TableId, TKeysBuilder().Add(1).Build());
            const auto result = LockRows.ExpectResult(request);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.LocksSize(), 1);
            return result->Record.GetLocks(0);
        }

        NKikimrDataEvents::TLock LockRowForRead(const TLockHandle& lock) {
            auto request = std::make_unique<TEvDataShard::TEvRead>();
            auto& record = request->Record;
            record.SetReadId(1);
            record.MutableTableId()->SetOwnerId(TableId.PathId.OwnerId);
            record.MutableTableId()->SetTableId(TableId.PathId.LocalPathId);
            record.AddColumns(1);
            record.SetLockTxId(lock.GetLockId());
            record.SetLockNodeId(lock.GetLockNodeId());
            record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);
            const TVector<TCell> key{TCell::Make(i32{1})};
            request->Keys.emplace_back(TSerializedCellVec::Serialize(key));
            Pipe.Send(Sender, request.release());
            const auto result = Runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(Sender);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.TxLocksSize(), 1);
            return result->Get()->Record.GetTxLocks(0);
        }

        NKikimrDataEvents::TLock Flush(const TLockHandle& lock, bool withWriteSeqNum = false, ui64 value = 42) {
            auto request = MakeWriteRequestOneKeyValue(std::nullopt, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, TableId,
                {{"key", "Int32", true, false}, {"value", "Int32", false, false}}, 1, value);
            request->SetLockId(lock.GetLockId(), lock.GetLockNodeId());
            request->Record.SetLockMode(NKikimrDataEvents::PESSIMISTIC_NONE);
            if (withWriteSeqNum) {
                request->Record.MutableOperations(0)->MutableWriteSeqNum()->SetWriteSeqNum(1);
            }
            const auto result = Write(Runtime, Sender, Shard(), std::move(request));
            UNIT_ASSERT_VALUES_EQUAL(result.TxLocksSize(), 1);
            return result.GetTxLocks(0);
        }

        void SendImmediateCommit(const NKikimrDataEvents::TLock& lock, ui64 cookie, bool retry = false) {
            auto request = std::make_unique<NEvents::TDataEvents::TEvWrite>(NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            request->Record.SetCommitId(CommitId);
            request->Record.SetMayHaveCommittedBefore(retry);
            auto* locks = request->Record.MutableLocks();
            locks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            *locks->AddLocks() = lock;
            Pipe.Send(Sender, request.release(), cookie);
        }

        void Rollback(const std::optional<NKikimrDataEvents::TLock>& lock = std::nullopt) {
            auto request = std::make_unique<NEvents::TDataEvents::TEvWrite>(NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            request->Record.SetCommitId(CommitId);
            auto* locks = request->Record.MutableLocks();
            locks->SetOp(NKikimrDataEvents::TKqpLocks::Rollback);
            if (lock) {
                *locks->AddLocks() = *lock;
            }
            Write(Runtime, Sender, Shard(), std::move(request));
        }

        auto MakePrepare(ui64 txId, const std::optional<NKikimrDataEvents::TLock>& lock, bool arbiter = false) {
            TxId = txId;
            PeerVotes.clear();
            auto request = std::make_unique<NEvents::TDataEvents::TEvWrite>(txId, NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE);
            request->Record.SetCommitId(CommitId);
            auto* locks = request->Record.MutableLocks();
            locks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            for (ui64 shard : {Shard(), PeerShard}) {
                locks->AddSendingShards(shard);
                locks->AddReceivingShards(shard);
            }
            if (arbiter) {
                locks->SetArbiterShard(Shard());
            }
            if (lock) {
                *locks->AddLocks() = *lock;
            }
            return request;
        }

        TWriteResult Prepare(ui64 txId, const std::optional<NKikimrDataEvents::TLock>& lock, bool arbiter = false,
                TWriteResult::EStatus expectedStatus = TWriteResult::STATUS_PREPARED) {
            return Write(Runtime, Sender, Shard(), MakePrepare(txId, lock, arbiter), expectedStatus);
        }

        TWriteResult PrepareRetry(ui64 txId, const NKikimrDataEvents::TLock& lock, ui64 cookie) {
            auto request = MakePrepare(txId, lock);
            request->Record.SetMayHaveCommittedBefore(true);
            Pipe.Send(Sender, request.release(), cookie);
            return ExpectResult(TWriteResult::STATUS_PREPARED, txId, cookie);
        }

        void Attach(ui64 txId, ui64 cookie, NKikimrProto::EReplyStatus expected = NKikimrProto::OK) {
            Pipe.Send(Sender, new TEvDataShard::TEvProposeTransactionAttach(Shard(), txId), cookie);
            const auto ack = Runtime.GrabEdgeEventRethrow<TEvDataShard::TEvProposeTransactionAttachResult>(Sender, TDuration::Seconds(10));
            UNIT_ASSERT(ack);
            UNIT_ASSERT_VALUES_EQUAL(ack->Cookie, cookie);
            UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetStatus(), expected);
        }

        TDataShard& DataShard(ui64 tabletId = 0) {
            auto* shard = dynamic_cast<TDataShard*>(Runtime.FindActor(ResolveTablet(Runtime, tabletId ? tabletId : Shard())));
            UNIT_ASSERT(shard);
            return *shard;
        }

        TVector<NKikimrDataEvents::TLock> LockOnBothShards(const TLockHandle& owner) {
            TVector<NKikimrDataEvents::TLock> originalLocks;
            UNIT_ASSERT_VALUES_EQUAL(Shards.size(), 2u);
            for (size_t i = 0; i < Shards.size(); ++i) {
                const auto shard = Shards[i];
                TTestPipe pipe(Runtime, shard);
                TLockRowsHelper lockRows(Runtime, pipe);
                const auto request = lockRows.SendRequest(owner, TableId, TKeysBuilder().Add(i == 0 ? 2 : 11).Build());
                const auto locked = lockRows.ExpectResult(request);
                UNIT_ASSERT_VALUES_EQUAL(locked->Record.LocksSize(), 1);
                originalLocks.push_back(locked->Record.GetLocks(0));
            }
            return originalLocks;
        }

        TVector<TActorId> PlanOnBothShards(ui64 txId, ui64 commitId, const TVector<NKikimrDataEvents::TLock>& originalLocks,
                ui32 node, bool retry = false) {
            TVector<TActorId> senders;
            ui64 coordinator = 0;
            ui64 minStep = 0;
            ui64 maxStep = Max<ui64>();
            for (size_t i = 0; i < Shards.size(); ++i) {
                const auto shard = Shards[i];
                auto prepare = std::make_unique<NEvents::TDataEvents::TEvWrite>(txId, NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE);
                prepare->Record.SetCommitId(commitId);
                prepare->Record.SetMayHaveCommittedBefore(retry);
                auto* locks = prepare->Record.MutableLocks();
                locks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
                *locks->AddLocks() = originalLocks.at(i);
                for (ui64 participant : Shards) {
                    locks->AddSendingShards(participant);
                    locks->AddReceivingShards(participant);
                }
                const auto replyTo = senders.emplace_back(Runtime.AllocateEdgeActor(node));
                Runtime.SendToPipe(shard, replyTo, prepare.release(), node, GetPipeConfigWithRetries());
                const auto response = Runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(replyTo, TDuration::Seconds(10));
                UNIT_ASSERT(response);
                const auto& prepared = response->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(prepared.GetStatus(), TWriteResult::STATUS_PREPARED);
                coordinator = prepared.GetDomainCoordinators(0);
                minStep = Max(minStep, prepared.GetMinStep());
                maxStep = Min(maxStep, prepared.GetMaxStep());
            }
            SendProposeToCoordinator(Runtime, Sender, Shards, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = minStep,
                .MaxStep = maxStep,
                .Volatile = true,
            });
            return senders;
        }

        void Plan(const TWriteResult& prepared) {
            UNIT_ASSERT_VALUES_EQUAL(prepared.DomainCoordinatorsSize(), 1);
            SendProposeToCoordinator(Runtime, Sender, {Shard()}, {
                .TxId = TxId,
                .Coordinator = prepared.GetDomainCoordinators(0),
                .MinStep = prepared.GetMinStep(),
                .MaxStep = prepared.GetMaxStep(),
                .Volatile = true,
            });
        }

        void PlanWithEarlyVote(const TWriteResult& prepared, TDecision::EDecision decision, ui32 flags = 0) {
            // Use the actual plan step, but deliver the peer's vote before the plan reaches the shard.
            TBlockEvents<TEvTxProcessing::TEvPlanStep> plans(Runtime, [&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                return record.GetTabletID() == Shard() && AnyOf(record.GetTransactions(), [&](const auto& tx) {
                    return tx.GetTxId() == TxId;
                });
            });
            Plan(prepared);
            Runtime.WaitFor("blocked plan step", [&] { return !plans.empty(); });
            SendVote(plans.front()->Get()->Record.GetStep(), decision, flags);
            Runtime.SimulateSleep(TDuration::MilliSeconds(10));
            plans.Stop().Unblock();
        }

        ui64 WaitForLocalVote() {
            ui64 step = 0;
            Runtime.WaitFor("local vote and readset expectation", [&] {
                for (const auto& event : PeerVotes) {
                    const auto& record = event->Get()->Record;
                    if (record.GetTabletSource() == Shard() && (record.GetFlags() & TReadSet::FLAG_EXPECT_READSET)) {
                        step = record.GetStep();
                        return true;
                    }
                }
                return false;
            });
            return step;
        }

        ui64 WaitForDurableLocalVote(TDataShard& shard) {
            const auto step = WaitForLocalVote();
            auto& manager = shard.GetVolatileTxManager();
            Runtime.WaitFor("durable local vote", [&] {
                auto* info = manager.FindByTxId(TxId);
                return info && info->AddCommitted;
            });
            return step;
        }

        void WaitForRetryDependency(TDataShard& shard, ui64 ownerTxId, ui64 retryTxId) {
            Runtime.WaitFor("retry waiting for the original owner", [&] {
                const auto* info = shard.GetVolatileTxManager().FindByTxId(ownerTxId);
                return info && info->WaitingRemovalOperations.contains(retryTxId);
            });
        }

        void WaitForRetryDependency(TDataShard& shard, ui64 ownerTxId) {
            WaitForRetryDependency(shard, ownerTxId, TxId);
            UNIT_ASSERT(PeerVotes.empty());
        }

        void SendVote(ui64 step, TDecision::EDecision decision, ui32 flags = 0, ui64 txId = 0) {
            auto event = std::make_unique<TEvTxProcessing::TEvReadSet>(step, txId ? txId : TxId, PeerShard, Shard(), PeerShard);
            if (!(flags & TReadSet::FLAG_NO_DATA)) {
                TDecision data;
                data.SetDecision(decision);
                event->Record.SetReadSet(data.SerializeAsString());
            }
            event->Record.SetFlags(flags | TReadSet::FLAG_NO_ACK);
            Runtime.Send(new IEventHandle(ResolveTablet(Runtime, Shard()), Sender, event.release()), 0, true);
        }

        void WaitForNonfatalAbortVote() {
            Runtime.WaitFor("nonfatal abort readset", [&] {
                return AnyOf(PeerVotes, [&](const auto& event) {
                    const auto& record = event->Get()->Record;
                    if (record.GetTabletSource() != Shard() || (record.GetFlags() & TReadSet::FLAG_NO_DATA)) {
                        return false;
                    }
                    TDecision data;
                    UNIT_ASSERT(data.ParseFromString(record.GetReadSet()));
                    UNIT_ASSERT_C(data.GetDecision() == TDecision::DECISION_ABORT, data.ShortDebugString());
                    UNIT_ASSERT(record.GetFlags() & TReadSet::FLAG_NOT_FATAL);
                    return true;
                });
            });
        }

        TWriteResult ExpectResult(TWriteResult::EStatus status, ui64 txId = 0, ui64 cookie = 0) {
            const auto event = Runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(Sender, TDuration::Seconds(10));
            UNIT_ASSERT(event);
            UNIT_ASSERT_VALUES_EQUAL(event->Cookie, cookie);
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Record.GetTxId(), txId ? txId : TxId);
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Record.GetStatus(), status);
            return std::move(event->Get()->Record);
        }

        void Reboot() {
            PeerVotes.clear();
            RebootTablet(Runtime, Shard(), Sender);
            Pipe.Reopen();
        }

        ui64 Shard() const {
            return Shards.front();
        }

        TTestActorRuntime& Runtime;
        const TActorId Sender;
        const TTableId TableId;
        const TVector<ui64> Shards;
        ui64 CommitId = 789;
        TLockHandle CommitHandle{CommitId, Runtime.GetActorSystem(0)};
        ui64 PeerShard;
        TTestPipe Pipe;
        TLockRowsHelper LockRows;

    private:
        static TTableId CreateTable(TTestActorRuntime& runtime, const Tests::TServer::TPtr& server,
                TActorId sender, TStringBuf partitionAtKeys) {
            // Allow merging all shards without a later ALTER TABLE, which would drop the locks.
            const auto query = TStringBuilder()
                << "CREATE TABLE `/Root/retryable_commit` (key int, value int, PRIMARY KEY (key)) "
                << "WITH (PARTITION_AT_KEYS = (" << partitionAtKeys << "), AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);";
            UNIT_ASSERT_VALUES_EQUAL(KqpSchemeExec(runtime, query), "SUCCESS");
            return ResolveTableId(server, sender, "/Root/retryable_commit");
        }

        ui64 TxId = 0;
        TBlockEvents<TEvTxProcessing::TEvReadSet> PeerVotes;
    };

    Y_UNIT_TEST_TWIN(RetryableImmediateCommitReplaysLostResult, Split) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableDataShardLocksTransferOnSplit(true);
        auto [runtime, server, sender] = TestCreateServer(pm, settings);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.Flush(owner, /* withWriteSeqNum */ true);

        TBlockEvents<NEvents::TDataEvents::TEvWriteResult> lost(runtime, [&](const auto& ev) {
            return ev->Recipient == sender && ev->Cookie == 41;
        });
        test.SendImmediateCommit(lock, 41);
        runtime.WaitFor("lost immediate commit reply", [&] { return !lost.empty(); });
        const auto& original = lost.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(original.GetStatus(), TResult::STATUS_COMPLETED);
        UNIT_ASSERT(original.HasCommitVersion());
        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).empty());
        const auto state = ReadCommitState(runtime, test.Shard());
        const auto rows = NClient::TValue::Create(state);
        UNIT_ASSERT_VALUES_EQUAL(rows["PersistentLocks"].Size(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(rows["Results"].Size(), 1u);
        const auto stored = DecodeCommitResult(rows["Results"][0]);
        UNIT_ASSERT_VALUES_EQUAL(stored.GetTxId(), original.GetTxId());
        UNIT_ASSERT_VALUES_EQUAL(stored.GetCommitVersion().SerializeAsString(), original.GetCommitVersion().SerializeAsString());

        if (Split) {
            SetSplitMergePartCountLimit(&runtime, -1);
            // Neither mediator restoration nor a retry should be needed to establish visibility.
            TBlockEvents<TEvMediatorTimecast::TEvRegisterTabletResult> registrations(runtime);
            NKikimrMiniKQL::TValue splitAt;
            splitAt.SetInt32(5);
            WaitTxNotification(server, sender, AsyncSplitTable(server, sender, "/Root/retryable_commit",
                test.Shard(), std::move(splitAt)));
            TRetryableCommitTest child(runtime, server, sender, test.TableId);
            UNIT_ASSERT(child.Shard() != test.Shard());
            const auto version = TRowVersion::FromProto(stored.GetCommitVersion());
            UNIT_ASSERT_VALUES_EQUAL(child.Shards.size(), 3u);
            for (ui64 shardId : child.Shards) {
                if (shardId == test.PeerShard) {
                    continue;
                }
                auto& destination = child.DataShard(shardId);
                UNIT_ASSERT(destination.GetSnapshotManager().GetCompleteEdge().Step >= version.Step);
                UNIT_ASSERT(destination.GetMvccTxVersion(EMvccTxMode::ReadOnly) >= version);
            }
            auto& shard = child.DataShard();
            const auto& snapshots = shard.GetSnapshotManager();
            UNIT_ASSERT(snapshots.GetImmediateWriteEdgeReplied() < version);
            UNIT_ASSERT(snapshots.GetImmediateWriteEdge() >= version);
            // With mediator registration blocked, PREPARE's MinStep may lag behind
            // the inherited write edge. Check the committed edge after replay.
            child.Plan(child.PrepareRetry(1002, lock, 42));
            const auto replay = child.ExpectResult(TResult::STATUS_COMPLETED, original.GetTxId(), 42);
            UNIT_ASSERT_VALUES_EQUAL(replay.SerializeAsString(), stored.SerializeAsString());
            UNIT_ASSERT(snapshots.GetCommittedCompleteEdge().Step > version.Step);
            UNIT_ASSERT(shard.GetMvccTxVersion(EMvccTxMode::ReadOnly) >= version);
            child.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL, 1002, 42);
            registrations.Stop().Unblock();
        } else {
            test.Reboot();
            test.SendImmediateCommit(lock, 42, /* retry */ true);
            const auto replay = test.ExpectResult(TResult::STATUS_COMPLETED, original.GetTxId(), 42);
            UNIT_ASSERT_VALUES_EQUAL(replay.GetOrigin(), test.Shard());
            UNIT_ASSERT_VALUES_EQUAL(replay.GetCommitVersion().SerializeAsString(), original.GetCommitVersion().SerializeAsString());
            // After restart the result alone must restore the CommitId subscription.
            test.CommitHandle.Reset();
            WaitForCommitCleanup(runtime, test.Shard());
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 42\n");
    }

    Y_UNIT_TEST_TWIN(RetryableImmediateCommitWaitsForMediator, Split) {
        using TReply = NEvents::TDataEvents::TEvWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardLocksTransferOnSplit(Split);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        ExecSQL(server, sender, "UPSERT INTO `/Root/retryable_commit` (key, value) VALUES (2, 17);");
        const auto lock = test.Flush(owner);
        auto& shard = test.DataShard();

        // A coordinator snapshot may be ahead of the blocked timecast. Protect the shard's observed step.
        TBlockEvents<TEvMediatorTimecast::TEvUpdate> updates(runtime);
        TBlockEvents<TEvMediatorTimecast::TEvGranularUpdate> granular(runtime);
        NTxHelpers::TTransactionState reader(runtime, NKikimrDataEvents::PESSIMISTIC_NONE);
        reader.Snapshot.emplace(shard.GetMaxObservedStep(), Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(reader.ReadKey(test.TableId, test.Shard(), 2), "2, 17\n");
        test.SendImmediateCommit(lock, 41);
        runtime.WaitFor("immediate commit recorded", [&] { return shard.HasCommitState(test.CommitId); });
        const auto state = ReadCommitState(runtime, test.Shard());
        const auto stored = DecodeCommitResult(NClient::TValue::Create(state)["Results"][0]);
        const auto version = TRowVersion::FromProto(stored.GetCommitVersion());
        UNIT_ASSERT(version.Step > shard.GetMaxObservedStep());
        test.SendImmediateCommit(lock, 42, /* retry */ true);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TReply>(sender, TDuration::MilliSeconds(100)));
        UNIT_ASSERT(shard.GetSnapshotManager().GetImmediateWriteEdgeReplied() < version);

        TBlockEvents<TEvDataShard::TEvSplitTransferSnapshot> snapshots(runtime);
        ui64 splitTxId = 0;
        if (Split) {
            SetSplitMergePartCountLimit(&runtime, -1);
            NKikimrMiniKQL::TValue splitAt;
            splitAt.SetInt32(5);
            splitTxId = AsyncSplitTable(server, sender, "/Root/retryable_commit", test.Shard(), std::move(splitAt));
            runtime.WaitFor("split waiting for the immediate write step", [&] {
                return shard.GetState() == TShardState::SplitSrcWaitForNoTxInFlight;
            }, TDuration::Seconds(10));
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT(snapshots.empty());
            UNIT_ASSERT(shard.GetMaxObservedStep() < version.Step);
        }

        updates.Stop().Unblock();
        granular.Stop().Unblock();
        for (ui64 cookie : {41, 42}) {
            const auto result = test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_COMPLETED, stored.GetTxId(), cookie);
            UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(result.GetCommitVersion()), version);
        }
        if (Split) {
            runtime.WaitFor("both split snapshots", [&] { return snapshots.size() >= 2; }, TDuration::Seconds(10));
            for (const auto& snapshot : snapshots) {
                const auto& record = snapshot->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.CommitResultsSize(), 1);
                UNIT_ASSERT(record.GetMvccCompleteEdgeStep() >= version.Step);
            }
            snapshots.Stop().Unblock();
            WaitTxNotification(server, sender, splitTxId);
            return;
        }
        UNIT_ASSERT(shard.GetSnapshotManager().GetImmediateWriteEdgeReplied() >= version);

        // A fresh write would now wait for a later step. Replaying the visible version must not.
        TBlockEvents<TEvMediatorTimecast::TEvUpdate> nextUpdates(runtime);
        TBlockEvents<TEvMediatorTimecast::TEvGranularUpdate> nextGranular(runtime);
        reader.Snapshot.emplace(shard.GetMaxObservedStep(), Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(reader.ReadKey(test.TableId, test.Shard(), 1), "1, 42\n");
        const auto nextVersion = shard.GetMvccVersion();
        UNIT_ASSERT(nextVersion.Step > shard.GetMaxObservedStep());
        test.SendImmediateCommit(lock, 43, /* retry */ true);
        const auto replay = test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_COMPLETED, stored.GetTxId(), 43);
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(replay.GetCommitVersion()), version);
        UNIT_ASSERT(shard.GetMaxObservedStep() < nextVersion.Step);
    }

    Y_UNIT_TEST_TWIN(RetryableImmediateCommitReplaysWithVolatileDependency, Reboot) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle predecessor(123, runtime.GetActorSystem(0));
        TLockHandle owner(124, runtime.GetActorSystem(0));
        auto& shard = test.DataShard();
        auto& manager = shard.GetVolatileTxManager();

        // Leave an earlier write to the same key waiting for its peer's vote.
        test.CommitId = 0;
        test.Plan(test.Prepare(1001, test.Flush(predecessor, /* withWriteSeqNum */ false, /* value */ 17)));
        const auto step = test.WaitForDurableLocalVote(shard);
        test.CommitId = test.CommitHandle.GetLockId();
        const auto lock = test.Flush(owner);
        test.SendImmediateCommit(lock, 41);
        runtime.WaitFor("dependent immediate commit", [&] { return manager.FindByCommitTxId(owner.GetLockId()) != nullptr; });
        const auto* info = manager.FindByCommitTxId(owner.GetLockId());
        UNIT_ASSERT(info->State == EVolatileTxState::Committed);
        UNIT_ASSERT(info->Dependencies.contains(1001));
        UNIT_ASSERT_VALUES_EQUAL(info->CommitId, test.CommitId);
        const auto txId = info->TxId;
        const auto version = info->Version;
        test.ExpectResult(TResult::STATUS_COMPLETED, txId, 41);
        UNIT_ASSERT(!shard.SysLocksTable().GetRawLock(owner.GetLockId()));
        test.SendImmediateCommit(lock, 42, /* retry */ true);
        const auto replay = test.ExpectResult(TResult::STATUS_COMPLETED, txId, 42);
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(replay.GetCommitVersion()), version);
        const auto state = ReadCommitState(runtime, test.Shard());
        const auto rows = NClient::TValue::Create(state);
        UNIT_ASSERT_VALUES_EQUAL(rows["Results"].Size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), 0u);

        // Cleanup must remove the result while the predecessor is still waiting for its vote.
        test.Rollback(lock);
        WaitForCommitCleanup(runtime, test.Shard());
        UNIT_ASSERT(manager.FindByTxId(txId));
        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));

        if (Reboot) {
            // TxVolatileDetails must suffice to restore the pending commit after result cleanup.
            test.Reboot();
            UNIT_ASSERT_VALUES_EQUAL(test.WaitForLocalVote(), step);
        }
        auto& currentManager = test.DataShard().GetVolatileTxManager();
        const auto* pending = currentManager.FindByCommitTxId(owner.GetLockId());
        UNIT_ASSERT(pending);
        UNIT_ASSERT_VALUES_EQUAL(pending->Version, version);
        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_COMMIT);
        if (!Reboot) {
            test.ExpectResult(TResult::STATUS_COMPLETED, 1001);
        }
        runtime.WaitFor("physical commit of dependent deltas", [&] { return !currentManager.FindByTxId(txId); });
        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).empty());
        // A later commit version would still pass a read of the latest value.
        NTxHelpers::TTransactionState reader(runtime, NKikimrDataEvents::PESSIMISTIC_NONE);
        reader.Snapshot = version;
        UNIT_ASSERT_VALUES_EQUAL(reader.ReadKey(test.TableId, test.Shard(), 1), "1, 42\n");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 42\n");
    }

    Y_UNIT_TEST(RetryableImmediateCommitRejectsForeignLockWhenTransferDisabled) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardLocksTransferOnSplit(false);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        auto lock = test.Flush(owner);
        lock.SetDataShard(test.PeerShard);
        lock.SetCreatedOn(test.PeerShard);

        test.SendImmediateCommit(lock, 41);
        const auto result = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::Seconds(10));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), TResult::STATUS_LOCKS_BROKEN);
        const auto state = ReadCommitState(runtime, test.Shard());
        const auto rows = NClient::TValue::Create(state);
        UNIT_ASSERT_VALUES_EQUAL(rows["Results"].Size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(DecodeCommitResult(rows["Results"][0]).GetStatus(), TResult::STATUS_LOCKS_BROKEN);
        UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), 1u);
        const auto link = rows["CommitLocks"][0];
        UNIT_ASSERT_VALUES_EQUAL(ui64(link["CommitId"]), test.CommitId);
        UNIT_ASSERT_VALUES_EQUAL(ui64(link["LockId"]), owner.GetLockId());
        UNIT_ASSERT_VALUES_EQUAL(rows["PersistentLocks"].Size(), 0u);
        UNIT_ASSERT(!test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
    }

    Y_UNIT_TEST_TWIN(RetryableImmediateCommitReplaysMissingLockOutcome, MayHaveCommittedBefore) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.LockRowForRead(owner);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardInMemoryStateMigration(false);
        test.Reboot();

        const auto expected = MayHaveCommittedBefore ? TResult::STATUS_UNDETERMINED : TResult::STATUS_LOCKS_BROKEN;
        test.SendImmediateCommit(lock, 41, MayHaveCommittedBefore);
        const auto first = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
        auto& original = first->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(original.GetStatus(), expected);
        test.SendImmediateCommit(lock, 42, /* retry */ true);
        auto replay = test.ExpectResult(expected, original.GetTxId(), 42);
        // FinishProposeWrite adds fresh diagnostics to each reply.
        for (auto* result : {&original, &replay}) {
            result->ClearTabletInfo();
            result->MutableTxStats()->ClearPerShardStats();
        }
        UNIT_ASSERT_VALUES_EQUAL(replay.SerializeAsString(), original.SerializeAsString());
    }

    Y_UNIT_TEST(RetryableCommitReplaysLostResult) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.Flush(owner);

        const auto prepared = test.Prepare(1001, lock);
        gSkipRepliesFailPoint.Enable(test.Shard(), 1001, 1);
        Y_DEFER { gSkipRepliesFailPoint.Disable(); };
        test.Plan(prepared);
        test.SendVote(test.WaitForLocalVote(), TRetryableCommitTest::TDecision::DECISION_COMMIT);
        runtime.WaitFor("first attempt committed", [&manager = test.DataShard().GetVolatileTxManager()] {
            return !manager.FindByTxId(1001);
        });

        auto readStoredResult = [&] {
            const auto state = ReadCommitState(runtime, test.Shard());
            const auto rows = NClient::TValue::Create(state)["Results"];
            UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 1u);
            return DecodeCommitResult(rows[0]).SerializeAsString();
        };
        const auto original = readStoredResult();
        const auto retry = test.PrepareRetry(1002, lock, 42);
        // Restore the first result from disk and the prepared retry from memory in the same reboot.
        test.Reboot();
        test.Attach(1002, 43);
        test.Plan(retry);
        const auto replay = test.ExpectResult(TResult::STATUS_COMPLETED, 1001, 42);
        UNIT_ASSERT_VALUES_EQUAL(replay.GetOrigin(), test.Shard());
        UNIT_ASSERT_VALUES_EQUAL(replay.SerializeAsString(), original);
        test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL, 1002, 42);
        test.WaitForNonfatalAbortVote();

        // If only T2's final reply reached KQP, T3 must still replay T1 with the new cookie.
        test.Plan(test.PrepareRetry(1003, lock, 44));
        const auto replayAgain = test.ExpectResult(TResult::STATUS_COMPLETED, 1001, 44);
        UNIT_ASSERT_VALUES_EQUAL(replayAgain.SerializeAsString(), original);
        test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL, 1003, 44);
        UNIT_ASSERT_VALUES_EQUAL(readStoredResult(), original);
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 42\n");
    }

    Y_UNIT_TEST_TWIN(RetryableCommitReplaysMissingLockOutcome, MayHaveCommittedBefore) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.LockRowForRead(owner);
        // The new generation must not inherit the read-only lock from memory.
        runtime.GetAppData().FeatureFlags.SetEnableDataShardInMemoryStateMigration(false);
        test.Reboot();

        const auto expected = MayHaveCommittedBefore ? TResult::STATUS_UNDETERMINED : TResult::STATUS_LOCKS_BROKEN;
        test.Plan(MayHaveCommittedBefore ? test.PrepareRetry(1001, lock, 1) : test.Prepare(1001, lock));
        const auto first = test.ExpectResult(expected, 1001, MayHaveCommittedBefore ? 1 : 0);
        if (MayHaveCommittedBefore) {
            test.WaitForNonfatalAbortVote();
        }
        const auto state = ReadCommitState(runtime, test.Shard());
        const auto links = NClient::TValue::Create(state)["CommitLocks"];
        UNIT_ASSERT_VALUES_EQUAL(links.Size(), MayHaveCommittedBefore ? 0u : 1u);
        if (!MayHaveCommittedBefore) {
            UNIT_ASSERT_VALUES_EQUAL(ui64(links[0]["CommitId"]), test.CommitId);
            UNIT_ASSERT_VALUES_EQUAL(ui64(links[0]["LockId"]), owner.GetLockId());
        }
        test.Plan(test.PrepareRetry(1002, lock, 2));
        auto replay = test.ExpectResult(expected, 1001, 2);
        UNIT_ASSERT_VALUES_EQUAL(replay.GetOrigin(), test.Shard());
        // Per-shard execution statistics are added only to the initial response.
        *replay.MutableTxStats()->MutablePerShardStats() = first.GetTxStats().GetPerShardStats();
        UNIT_ASSERT_VALUES_EQUAL(replay.SerializeAsString(), first.SerializeAsString());
        test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL, 1002, 2);

        // Recovery must also subscribe to a commit with only an UNDETERMINED result.
        test.Reboot();
        test.CommitHandle.Reset();
        WaitForCommitCleanup(runtime, test.Shard());
    }

    Y_UNIT_TEST(RetryableCommitAcceptsAttachBeforeStoredAndWaitsForFatalResult) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        auto lock = test.LockRow(owner);
        lock.SetCounter(lock.GetCounter() + 1);
        auto& shard = test.DataShard();

        const auto first = test.Prepare(1001, lock);
        TBlockEvents<TEvBlobStorage::TEvPut> writes(runtime, [&](const auto& ev) {
            return ev->Get()->Id.TabletID() == test.Shard() && ev->Get()->Id.Channel() == 0;
        });
        test.Plan(first);
        runtime.WaitFor("local validation failed before persistence", [&] {
            return !writes.empty() && shard.HasCommitState(test.CommitId);
        });

        // The lease allows PREPARED while StoreWrite::Complete is queued
        // behind the first attempt's unconfirmed write.
        const auto second = test.PrepareRetry(1002, lock, 22);
        test.Attach(1002, 33);

        test.Plan(second);
        runtime.WaitFor("both attempts executed", [&] { return shard.TxInFly() == 0; });
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::MilliSeconds(10)));
        writes.Stop().Unblock();

        auto original = test.ExpectResult(TResult::STATUS_LOCKS_BROKEN, 1001);
        const auto replay = test.ExpectResult(TResult::STATUS_LOCKS_BROKEN, 1001, 22);
        original.MutableTxStats()->ClearPerShardStats();
        UNIT_ASSERT_VALUES_EQUAL(original.SerializeAsString(), replay.SerializeAsString());
        test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL, 1002, 22);
    }

    Y_UNIT_TEST_TWIN(RetryableCommitWaitsForLocalPersistence, Commit) {
        using TResult = TRetryableCommitTest::TWriteResult;
        using TDecision = TRetryableCommitTest::TDecision;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.Flush(owner);
        auto& shard = test.DataShard();
        auto& manager = shard.GetVolatileTxManager();

        const auto prepared = test.Prepare(1001, lock);
        ui64 step = 0;
        if (!Commit) {
            test.Plan(prepared);
            step = test.WaitForDurableLocalVote(shard);
        }

        // Hold either the initial vote (Committed before AddCommitted) or the
        // removal of the vote (Aborting before the volatile owner is removed).
        TBlockEvents<TEvBlobStorage::TEvPut> writes(runtime, [&](const auto& ev) {
            return ev->Get()->Id.TabletID() == test.Shard() && ev->Get()->Id.Channel() == 0;
        });
        if (Commit) {
            test.PlanWithEarlyVote(prepared, TDecision::DECISION_COMMIT);
        } else {
            test.SendVote(step, TDecision::DECISION_ABORT, TRetryableCommitTest::TReadSet::FLAG_NOT_FATAL);
        }
        runtime.WaitFor("blocked volatile transaction", [&] {
            auto* info = manager.FindByTxId(1001);
            return info && !writes.empty() && (Commit
                ? info->State == EVolatileTxState::Committed && !info->AddCommitted
                : info->State == EVolatileTxState::Aborting && !manager.OwnsLockDeltas(owner.GetLockId()));
        });
        test.Plan(test.PrepareRetry(1002, lock, 42));
        test.WaitForRetryDependency(shard, 1001);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::MilliSeconds(10)));
        writes.Stop().Unblock();

        if (Commit) {
            test.ExpectResult(TResult::STATUS_COMPLETED, 1001);
            test.ExpectResult(TResult::STATUS_COMPLETED, 1001, 42);
            test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL, 1002, 42);
        } else {
            test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL, 1001);
            test.SendVote(test.WaitForLocalVote(), TDecision::DECISION_COMMIT);
            test.ExpectResult(TResult::STATUS_COMPLETED, 1002, 42);
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 42\n");
    }

    Y_UNIT_TEST_TWIN(RetryableCommitRetriesAfterPendingNonfatalAbort, WithDeltas) {
        using TResult = TRetryableCommitTest::TWriteResult;
        using TDecision = TRetryableCommitTest::TDecision;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = WithDeltas ? test.Flush(owner) : test.LockRowForRead(owner);
        auto& shard = test.DataShard();
        test.Plan(test.Prepare(1001, lock));
        const auto step = test.WaitForDurableLocalVote(shard);

        test.Plan(test.PrepareRetry(1002, lock, 42));
        test.WaitForRetryDependency(shard, 1001);
        test.SendVote(step, TDecision::DECISION_ABORT, TRetryableCommitTest::TReadSet::FLAG_NOT_FATAL, 1001);
        test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL, 1001);

        // T2 must discard the provisional COMPLETED and vote on the same locks.
        test.SendVote(test.WaitForLocalVote(), TDecision::DECISION_COMMIT);
        test.ExpectResult(TResult::STATUS_COMPLETED, 1002, 42);
        if (WithDeltas) {
            UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 42\n");
        }
    }

    Y_UNIT_TEST(RetryableCommitWaitsOnBothShards) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto locks = test.LockOnBothShards(owner);

        // Hold both votes until both participants have started executing T2.
        TBlockEvents<TEvTxProcessing::TEvReadSet> votes(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTxId() == 1001;
        });
        const auto first = test.PlanOnBothShards(1001, test.CommitId, locks, 0);
        const auto retry = test.PlanOnBothShards(1002, test.CommitId, locks, 0, /* retry */ true);
        for (ui64 tablet : test.Shards) {
            test.WaitForRetryDependency(test.DataShard(tablet), 1001, 1002);
        }
        votes.Stop().Unblock();

        for (size_t i = 0; i < test.Shards.size(); ++i) {
            auto expect = [&](TActorId client, ui64 txId, TResult::EStatus status) {
                auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(client, TDuration::Seconds(10));
                UNIT_ASSERT(ev);
                const auto& result = ev->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(result.GetOrigin(), test.Shards[i]);
                UNIT_ASSERT_VALUES_EQUAL(result.GetTxId(), txId);
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), status);
            };
            expect(first[i], 1001, TResult::STATUS_COMPLETED);
            expect(retry[i], 1001, TResult::STATUS_COMPLETED);
            expect(retry[i], 1002, TResult::STATUS_ABORTED_NOT_FATAL);
        }
    }

    Y_UNIT_TEST_TWIN(RetryableCommitWaitsForRestoredFatalAbort, WithDeltas) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = WithDeltas ? test.Flush(owner) : test.LockRowForRead(owner);
        test.Plan(test.Prepare(1001, lock, /* arbiter */ true));
        const auto step = test.WaitForDurableLocalVote(test.DataShard());

        // After restart the retry must wait for the restored volatile owner
        // even when the abort is already visible in CommitResults.
        test.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(test.WaitForLocalVote(), step);
        auto& shard = test.DataShard();
        const auto retry = test.PrepareRetry(1002, lock, 22);
        TBlockEvents<TEvBlobStorage::TEvPut> writes(runtime, [&](const auto& ev) {
            return ev->Get()->Id.TabletID() == test.Shard() && ev->Get()->Id.Channel() == 0;
        });
        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_ABORT, 0, 1001);
        runtime.WaitFor("abort written but unconfirmed", [&] {
            auto* info = shard.GetVolatileTxManager().FindByTxId(1001);
            return !writes.empty() && info && info->FatalWriteResult;
        });
        // Without deltas T2 can only find T1 by the TxId in CommitResults.
        UNIT_ASSERT_VALUES_EQUAL(shard.GetVolatileTxManager().FindByCommitTxId(owner.GetLockId()) != nullptr, WithDeltas);
        test.Plan(retry);
        test.WaitForRetryDependency(shard, 1001);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::MilliSeconds(10)));
        writes.Stop().Unblock();

        test.ExpectResult(TResult::STATUS_ABORTED, 1001, 22);
        test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL, 1002, 22);
    }

    Y_UNIT_TEST_TWIN(RetryableCommitReattachesReplies, Waiting) {
        using TResult = TRetryableCommitTest::TWriteResult;
        using TDecision = TRetryableCommitTest::TDecision;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.Flush(owner);
        auto& shard = test.DataShard();

        test.Pipe.Send(sender, test.MakePrepare(1001, lock).release(), 11);
        test.Plan(test.ExpectResult(TResult::STATUS_PREPARED, 1001, 11));
        const auto step = test.WaitForDurableLocalVote(shard);
        if (!Waiting) {
            test.SendVote(step, TDecision::DECISION_COMMIT);
            test.ExpectResult(TResult::STATUS_COMPLETED, 1001, 11);
            runtime.WaitFor("first attempt removed", [&] { return !shard.GetVolatileTxManager().FindByTxId(1001); });
        }
        const auto prepared = test.PrepareRetry(1002, lock, 22);

        if (!Waiting) {
            // PREPARED can precede StoreWrite::Complete. Let it set Stored before
            // blocking the writes that keep T2 in CompletingOps.
            const auto* executor = dynamic_cast<NTabletFlatExecutor::NFlatExecutorSetup::IExecutor*>(
                runtime.FindActor(shard.ExecutorID()));
            UNIT_ASSERT(executor);
            runtime.WaitFor("retry prepare completed", [&] { return executor->GetStats().TxInFly == 0; });
        }

        // Reattach while waiting for T1 or for LocalDB to confirm T2.
        TBlockEvents<TEvBlobStorage::TEvPut> writes(runtime, [&](const auto& ev) {
            return !Waiting && ev->Get()->Id.TabletID() == test.Shard() && ev->Get()->Id.Channel() == 0;
        });
        test.Plan(prepared);
        if (Waiting) {
            test.WaitForRetryDependency(shard, 1001);
            // T1 has left CompletingOps even though its callback still owes a reply.
            test.Attach(1001, 32, NKikimrProto::NODATA);
        } else {
            runtime.WaitFor("retry awaiting persistence", [&] { return !writes.empty() && shard.TxInFly() == 0; });
        }
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::MilliSeconds(10)));
        // Each attach echoes its own cookie without changing the original write cookie.
        for (ui64 cookie : {1, 3, 2}) {
            test.Attach(1002, cookie);
        }
        writes.Stop().Unblock();
        if (Waiting) {
            test.SendVote(step, TDecision::DECISION_ABORT, 0, 1001);
            test.ExpectResult(TResult::STATUS_ABORTED, 1001, 11);
        }
        const auto replay = test.ExpectResult(Waiting ? TResult::STATUS_ABORTED : TResult::STATUS_COMPLETED, 1001, 22);
        UNIT_ASSERT_VALUES_EQUAL(replay.GetOrigin(), test.Shard());
        test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL, 1002, 22);

        // Neither attempt can be reattached after the replay.
        test.Attach(1001, 33, NKikimrProto::NODATA);
        test.Attach(1002, 4, NKikimrProto::NODATA);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::MilliSeconds(10)));
    }

    Y_UNIT_TEST(RetryableCommitSendsDeferredReplyAfterDisconnect) {
        using TEvWriteResult = NEvents::TDataEvents::TEvWriteResult;
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false).SetNodeCount(2);
        auto [runtime, server, sender] = TestCreateServer(pm, settings);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.Flush(owner);
        auto& shard = test.DataShard();
        const ui32 shardNode = shard.SelfId().NodeId() - runtime.GetNodeId(0);
        const ui32 clientNode = 1 - shardNode;
        const auto client = runtime.AllocateEdgeActor(clientNode);
        TLockHandle commit(++test.CommitId, runtime.GetActorSystem(clientNode));

        const auto cache = MakePipePerNodeCacheID(EPipePerNodeCache::Leader);
        auto forward = [&](IEventBase* request, ui64 cookie, ui64 subscribeCookie) {
            auto* ev = NActors::NewEvent<TEvPipeCache::TEvForward>(request, test.Shard(), true, subscribeCookie);
            runtime.Send(IEventHandle::Create(cache, client, ev, 0, cookie), clientNode, true);
        };
        constexpr ui64 txId = 1001;
        forward(test.MakePrepare(txId, lock).release(), 22, 101);
        const auto prepared = runtime.GrabEdgeEventRethrow<TEvWriteResult>(client, TDuration::Seconds(10));
        UNIT_ASSERT(prepared && prepared->InterconnectSession);
        UNIT_ASSERT_VALUES_EQUAL(prepared->Cookie, 22);
        UNIT_ASSERT_VALUES_EQUAL(prepared->Get()->Record.GetStatus(), TResult::STATUS_PREPARED);
        test.Plan(prepared->Get()->Record);
        const auto step = test.WaitForDurableLocalVote(shard);

        // Disconnect after CompleteWrite has handed the reply to the volatile callback.
        runtime.WaitFor("deferred write reply", [&] {
            const auto* info = shard.GetVolatileTxManager().FindByTxId(txId);
            return info && !info->Callbacks.empty();
        });
        runtime.DisconnectNodes(clientNode, shardNode);
        const auto problem = runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvDeliveryProblem>(client, TDuration::Seconds(10));
        UNIT_ASSERT(problem);
        UNIT_ASSERT_VALUES_EQUAL(problem->Get()->TabletId, test.Shard());
        UNIT_ASSERT_VALUES_EQUAL(problem->Cookie, 101);
        UNIT_ASSERT(!problem->Get()->NotDelivered);

        forward(new TEvDataShard::TEvProposeTransactionAttach(test.Shard(), txId), 3, 102);
        const auto ack = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvProposeTransactionAttachResult>(client, TDuration::Seconds(10));
        UNIT_ASSERT(ack && ack->InterconnectSession && ack->InterconnectSession != prepared->InterconnectSession);
        UNIT_ASSERT_VALUES_EQUAL(ack->Cookie, 3);
        UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetStatus(), NKikimrProto::NODATA);

        // NODATA does not cancel the original reply or change its cookie.
        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_COMMIT);
        const auto result = runtime.GrabEdgeEventRethrow<TEvWriteResult>(client, TDuration::Seconds(10));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 22);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetOrigin(), test.Shard());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), TResult::STATUS_COMPLETED);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TEvWriteResult>(client, TDuration::MilliSeconds(10)));
        runtime.Send(cache, client, NActors::NewEvent<TEvPipeCache::TEvUnlink>(test.Shard()), clientNode);
    }

    Y_UNIT_TEST(RetryableCommitWaitsWithoutDeltas) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.LockRowForRead(owner);
        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).empty());

        test.Plan(test.Prepare(1001, lock));
        const auto step = test.WaitForLocalVote();
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::MilliSeconds(100)));

        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_COMMIT);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);
        const auto state = ReadCommitState(runtime, test.Shard());
        const auto locks = NClient::TValue::Create(state)["CommitLocks"];
        UNIT_ASSERT_VALUES_EQUAL(locks.Size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(ui64(locks[0]["LockId"]), owner.GetLockId());
    }

    Y_UNIT_TEST(RetryableCommitRejectsEmptyLockList) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        test.Prepare(1001, std::nullopt, /* arbiter */ false, TRetryableCommitTest::TWriteResult::STATUS_BAD_REQUEST);
    }

    Y_UNIT_TEST(RetryableCommitRejectsAncestorWhenTransferDisabledAfterPrepare) {
        using TWriteResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableDataShardLocksTransferOnSplit(true);
        auto [runtime, server, sender] = TestCreateServer(pm, settings);
        TRetryableCommitTest source(runtime, server, sender);
        // Split immediately without waiting for the first partition stats at SchemeShard.
        SetSplitMergePartCountLimit(&runtime, -1);
        TLockHandle owner(123, runtime.GetActorSystem(0));

        // A write sequence number makes the lock and its deltas eligible for transfer.
        const auto lock = source.Flush(owner, /* withWriteSeqNum */ true);

        NKikimrMiniKQL::TValue splitAt;
        splitAt.SetInt32(5);
        WaitTxNotification(server, sender, AsyncSplitTable(server, sender, "/Root/retryable_commit",
            source.Shard(), std::move(splitAt)));
        TRetryableCommitTest child(runtime, server, sender, source.TableId);
        UNIT_ASSERT(child.Shard() != lock.GetDataShard());
        UNIT_ASSERT(child.Pipe.GetOpenTxs(child.TableId).contains(owner.GetLockId()));

        const auto prepared = child.Prepare(1001, lock);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardLocksTransferOnSplit(false);
        child.PlanWithEarlyVote(prepared, TRetryableCommitTest::TDecision::DECISION_COMMIT);
        const auto aborted = child.ExpectResult(TWriteResult::STATUS_LOCKS_BROKEN);
        UNIT_ASSERT_VALUES_EQUAL(aborted.TxLocksSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(aborted.GetTxLocks(0).GetDataShard(), source.Shard());
        const auto state = ReadCommitState(runtime, child.Shard());
        const auto rows = NClient::TValue::Create(state);
        UNIT_ASSERT_VALUES_EQUAL(rows["Results"].Size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(DecodeCommitResult(rows["Results"][0]).GetStatus(), TWriteResult::STATUS_LOCKS_BROKEN);
        UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), 1u);
        const auto link = rows["CommitLocks"][0];
        UNIT_ASSERT_VALUES_EQUAL(ui64(link["CommitId"]), child.CommitId);
        UNIT_ASSERT_VALUES_EQUAL(ui64(link["LockId"]), owner.GetLockId());
        UNIT_ASSERT_VALUES_EQUAL(ui32(link["OwnerNodeId"]), sender.NodeId());
        UNIT_ASSERT(!child.Pipe.GetOpenTxs(child.TableId).contains(owner.GetLockId()));
    }

    Y_UNIT_TEST_TWIN(RetryableCommitRejectsUnrelatedShard, MayHaveCommittedBefore) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        auto lock = test.Flush(owner);
        // The same LockId on another shard does not establish ancestry.
        lock.SetDataShard(test.PeerShard);
        lock.SetCreatedOn(test.PeerShard);
        test.Plan(MayHaveCommittedBefore ? test.PrepareRetry(1001, lock, 1) : test.Prepare(1001, lock));
        test.ExpectResult(MayHaveCommittedBefore ? TResult::STATUS_UNDETERMINED : TResult::STATUS_LOCKS_BROKEN,
            1001, MayHaveCommittedBefore ? 1 : 0);
        const auto state = ReadCommitState(runtime, test.Shard());
        const auto rows = NClient::TValue::Create(state);
        UNIT_ASSERT_VALUES_EQUAL(rows["Results"].Size(), 1u);
        // Only a local validation failure erases the physical lock. An unknown
        // outcome stops the retry before validation and leaves no cleanup link.
        UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), MayHaveCommittedBefore ? 0u : 1u);
        UNIT_ASSERT_VALUES_EQUAL(test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()), MayHaveCommittedBefore);

        test.CommitHandle.Reset();
        WaitForCommitCleanup(runtime, test.Shard());
        UNIT_ASSERT_VALUES_EQUAL(test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()), MayHaveCommittedBefore);
    }

    ui64 CheckPessimisticOwnerAndBlockCompetitor(TRetryableCommitTest& test, const TLockHandle& owner,
            const TLockHandle& competitor, const TWaitGraphInterceptor& waiting) {
        const auto skipped = test.LockRows.SendRequest(competitor, test.TableId, TKeysBuilder().Add(1).Build(),
            [](auto* request) { request->Record.SetSkipLocked(true); });
        const auto skippedResult = test.LockRows.ExpectResult(skipped);
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", skippedResult->Record.GetSkippedLockedKeys()), "0");
        UNIT_ASSERT_VALUES_EQUAL(skippedResult->Record.LockedKeysSize(), 0);

        const auto request = test.LockRows.SendRequest(competitor, test.TableId, TKeysBuilder().Add(1).Build());
        test.Runtime.WaitFor("competitor blocked on the commit lock", [&] { return !waiting.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(waiting.begin()->second.LockId, competitor.GetLockId());
        UNIT_ASSERT_VALUES_EQUAL(waiting.begin()->second.OtherLockId, owner.GetLockId());
        return request;
    }

    void TestRetryableCommitKeepsPessimisticOwnerUntilFinalVote(TRetryableCommitTest::TDecision::EDecision decision) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        TLockHandle competitor(234, runtime.GetActorSystem(0));
        const auto lock = test.LockRow(owner);

        test.Plan(test.Prepare(1001, lock));
        const auto step = test.WaitForLocalVote();
        TWaitGraphInterceptor waiting(runtime);
        const auto request = CheckPessimisticOwnerAndBlockCompetitor(test, owner, competitor, waiting);

        // Both final outcomes must wake the waiter while the owner's handle is live.
        test.SendVote(step, decision);
        test.ExpectResult(decision == TRetryableCommitTest::TDecision::DECISION_COMMIT
            ? TRetryableCommitTest::TWriteResult::STATUS_COMPLETED
            : TRetryableCommitTest::TWriteResult::STATUS_ABORTED);
        const auto result = test.LockRows.ExpectResult(request);
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", result->Record.GetLockedKeys()), "0");
    }

    Y_UNIT_TEST(RetryableCommitKeepsPessimisticOwnerUntilFinalVote) {
        TestRetryableCommitKeepsPessimisticOwnerUntilFinalVote(TRetryableCommitTest::TDecision::DECISION_ABORT);
    }

    Y_UNIT_TEST(RetryableCommitReleasesPessimisticOwnerOnCommit) {
        TestRetryableCommitKeepsPessimisticOwnerUntilFinalVote(TRetryableCommitTest::TDecision::DECISION_COMMIT);
    }

    Y_UNIT_TEST_TWIN(PessimisticLockBlocksUnrelatedOptimisticCommit, Reboot) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        TLockHandle writer(234, runtime.GetActorSystem(0));
        TLockHandle nextWriter(345, runtime.GetActorSystem(0));
        TLockHandle reader(456, runtime.GetActorSystem(0));

        const auto request = test.LockRows.SendRequest(owner, test.TableId, TKeysBuilder().Add(2).Build());
        const auto blocker = test.LockRows.ExpectResult(request)->Record.GetLocks(0);
        if (Reboot) {
            test.Reboot();
        }

        // Both read-only and flushed optimistic locks on key 1 fail at commit.
        CommitLock(runtime, sender, test.Shard(), test.LockRowForRead(reader), TResult::STATUS_LOCKS_BROKEN);
        const auto lock = test.Flush(writer);
        const auto aborted = CommitLock(runtime, sender, test.Shard(), lock, TResult::STATUS_LOCKS_BROKEN);
        UNIT_ASSERT_VALUES_EQUAL(aborted.TxLocksSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(aborted.GetTxLocks(0).GetLockId(), writer.GetLockId());
        UNIT_ASSERT(!test.Pipe.GetOpenTxs(test.TableId).contains(writer.GetLockId()));
        CommitLock(runtime, sender, test.Shard(), blocker, TResult::STATUS_COMPLETED);
        CommitLock(runtime, sender, test.Shard(), test.Flush(nextWriter), TResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(PessimisticLocksCountOwnersOnce) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle first(123, runtime.GetActorSystem(0));
        TLockHandle second(234, runtime.GetActorSystem(0));

        UNIT_ASSERT(!test.DataShard().SysLocksTable().HasPessimisticLocks());
        const auto request = test.LockRows.SendRequest(first, test.TableId, TKeysBuilder().Add(1).Add(2).Build());
        test.LockRows.ExpectResult(request);
        const auto firstLock = test.Flush(first);
        test.Reboot();
        UNIT_ASSERT(test.DataShard().SysLocksTable().HasPessimisticLocks());
        const auto more = test.LockRows.SendRequest(first, test.TableId, TKeysBuilder().Add(3).Build());
        test.LockRows.ExpectResult(more);
        const auto other = test.LockRows.SendRequest(second, test.TableId, TKeysBuilder().Add(4).Build());
        const auto secondLock = test.LockRows.ExpectResult(other)->Record.GetLocks(0);

        CommitLock(runtime, sender, test.Shard(), firstLock, TResult::STATUS_COMPLETED);
        UNIT_ASSERT(test.DataShard().SysLocksTable().HasPessimisticLocks());
        // A direct write breaks the last owner. Removing the broken lock must not count it twice.
        UpsertOneKeyValue(runtime, sender, test.Shard(), test.TableId,
            {{"key", "Int32", true, false}, {"value", "Int32", false, false}}, 4, 17,
            std::nullopt, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, TResult::STATUS_COMPLETED);
        UNIT_ASSERT(!test.DataShard().SysLocksTable().HasPessimisticLocks());
        CommitLock(runtime, sender, test.Shard(), secondLock, TResult::STATUS_LOCKS_BROKEN);
        UNIT_ASSERT(!test.DataShard().SysLocksTable().HasPessimisticLocks());
    }

    Y_UNIT_TEST_TWIN(PessimisticLockWithoutRowsBlocksCommitUntilRemoved, SkipLocked) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        TLockHandle waiter(234, runtime.GetActorSystem(0));
        TLockHandle writer(345, runtime.GetActorSystem(0));
        const auto lock = test.LockRow(owner);
        auto& locks = test.DataShard().SysLocksTable();
        TWaitGraphInterceptor waiting(runtime);
        const auto request = test.LockRows.SendRequest(waiter, test.TableId, TKeysBuilder().Add(1).Build(),
            [](auto* req) { req->Record.SetSkipLocked(SkipLocked); });
        if (SkipLocked) {
            UNIT_ASSERT_VALUES_EQUAL(test.LockRows.ExpectResult(request)->Record.GetSkippedLockedKeys().size(), 1);
        } else {
            runtime.WaitFor("waiting for the first row", [&] { return !waiting.empty(); });
            const auto pending = locks.GetRawLock(waiter.GetLockId());
            UNIT_ASSERT(pending && pending->IsPessimistic());
            test.LockRows.SendCancel(request);
            runtime.WaitFor("lock request cancelled", [&] { return waiting.empty(); });
        }

        // The request is over, but its LockId still blocks optimistic commits.
        CommitLock(runtime, sender, test.Shard(), lock, TResult::STATUS_COMPLETED);
        UNIT_ASSERT(locks.HasPessimisticLocks());
        CommitLock(runtime, sender, test.Shard(), test.Flush(writer), TResult::STATUS_LOCKS_BROKEN);
        waiter.Reset();
        runtime.WaitFor("last pessimistic lock removed", [&] { return !locks.HasPessimisticLocks(); });
    }

    Y_UNIT_TEST(PessimisticLockBlocksOptimisticCommitAfterPrepare) {
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle writer(123, runtime.GetActorSystem(0));
        TLockHandle owner(234, runtime.GetActorSystem(0));
        const auto prepared = test.Prepare(1001, test.Flush(writer));
        const auto blocker = test.LockRow(owner);
        test.Plan(prepared);
        const auto aborted = test.ExpectResult(TResult::STATUS_LOCKS_BROKEN);
        UNIT_ASSERT_VALUES_EQUAL(aborted.TxLocksSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(aborted.GetTxLocks(0).GetLockId(), writer.GetLockId());
        CommitLock(runtime, sender, test.Shard(), blocker, TResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST_TWIN(RetryableCommitRejectsOptimisticRetryWithPessimisticOwner, Reboot) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        TLockHandle competitor(234, runtime.GetActorSystem(0));
        // Without a pessimistic owner the competitor can lock the row during the vote.
        const auto lock = test.Flush(owner);
        test.Plan(test.Prepare(1001, lock));
        const auto step = test.WaitForDurableLocalVote(test.DataShard());
        const auto blocker = test.LockRow(competitor);
        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_UNKNOWN, TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED_NOT_FATAL);
        if (Reboot) {
            test.Reboot();
        }

        UNIT_ASSERT(!test.DataShard().SysLocksTable().IsBroken(competitor.GetLockId()));
        test.Plan(test.Prepare(1002, lock));
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_LOCKS_BROKEN);
        CommitLock(runtime, sender, test.Shard(), blocker, TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST_TWIN(RetryableCommitKeepsConcurrentLockWithoutRetry, Commit) {
        using TDecision = TRetryableCommitTest::TDecision;
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        TLockHandle competitor(234, runtime.GetActorSystem(0));
        test.Plan(test.Prepare(1001, test.Flush(owner)));
        const auto step = test.WaitForDurableLocalVote(test.DataShard());
        test.LockRow(competitor);
        test.SendVote(step, Commit ? TDecision::DECISION_COMMIT : TDecision::DECISION_ABORT);
        test.ExpectResult(Commit ? TResult::STATUS_COMPLETED : TResult::STATUS_ABORTED);

        // The competitor arrived after the local vote and cannot change it.
        const auto request = test.LockRows.SendRequest(competitor, test.TableId, TKeysBuilder().Add(2).Build());
        test.LockRows.ExpectResult(request);
    }

    Y_UNIT_TEST(RetryableCommitRejectsOptimisticRetryAfterLockTakenDuringNonFatalAbort) {
        using TDecision = TRetryableCommitTest::TDecision;
        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        TLockHandle competitor(234, runtime.GetActorSystem(0));
        const auto lock = test.Flush(owner);
        auto& shard = test.DataShard();
        test.Plan(test.Prepare(1001, lock));
        test.SendVote(test.WaitForLocalVote(), TDecision::DECISION_UNKNOWN, TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL);

        test.Plan(test.Prepare(1002, lock));
        const auto step = test.WaitForDurableLocalVote(shard);
        // Keep T2 indexed in Aborting while LockRows processes its retained delta.
        TBlockEvents<TEvBlobStorage::TEvPut> writes(runtime, [&](const auto& ev) {
            return ev->Get()->Id.TabletID() == test.Shard() && ev->Get()->Id.Channel() == 0;
        });
        test.SendVote(step, TDecision::DECISION_UNKNOWN, TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        runtime.WaitFor("non-fatal abort awaiting persistence", [&] {
            auto* info = shard.GetVolatileTxManager().FindByTxId(1002);
            return !writes.empty() && info && info->AbortNotFatal && info->State == EVolatileTxState::Aborting;
        });
        const auto request = test.LockRows.SendRequest(competitor, test.TableId, TKeysBuilder().Add(1).Build());
        runtime.WaitFor("competitor locked the row", [&] {
            auto other = shard.SysLocksTable().GetRawLock(competitor.GetLockId());
            return other && other->IsWriteLock();
        });
        UNIT_ASSERT(shard.GetVolatileTxManager().FindByTxId(1002));
        writes.Stop().Unblock();
        test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL);
        const auto blocker = test.LockRows.ExpectResult(request)->Record.GetLocks(0);

        test.Plan(test.Prepare(1003, lock));
        test.ExpectResult(TResult::STATUS_LOCKS_BROKEN);
        CommitLock(runtime, sender, test.Shard(), blocker, TResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST_TWIN(RetryableCommitRejectsRetryAfterConflictingWrite, LockedWrite) {
        return; // TODO: A conflicting write leaves the original lock valid for retry after a non-fatal abort.

        using TResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        TLockHandle competitor(234, runtime.GetActorSystem(0));
        const auto lock = test.Flush(owner);
        test.Plan(test.Prepare(1001, lock));
        const auto step = test.WaitForDurableLocalVote(test.DataShard());
        if (LockedWrite) {
            const auto other = test.Flush(competitor, /* withWriteSeqNum */ false, /* value */ 17);
            UNIT_ASSERT(!test.DataShard().SysLocksTable().IsBroken(owner.GetLockId()));
            CommitLock(runtime, sender, test.Shard(), other, TResult::STATUS_COMPLETED);
        } else {
            UpsertOneKeyValue(runtime, sender, test.Shard(), test.TableId,
                {{"key", "Int32", true, false}, {"value", "Int32", false, false}}, 1, 17,
                std::nullopt, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, TResult::STATUS_COMPLETED);
        }
        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_UNKNOWN, TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL);
        test.Plan(test.Prepare(1002, lock));
        test.ExpectResult(TResult::STATUS_LOCKS_BROKEN);
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 17\n");
    }

    Y_UNIT_TEST(RetryableCommitOrdersConflictingWriteAfterRetry) {
        return; // TODO: The competing write still depends on the old TxId and can commit physically before the retry.

        using TResult = TRetryableCommitTest::TWriteResult;
        using TDecision = TRetryableCommitTest::TDecision;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        TLockHandle competitor(234, runtime.GetActorSystem(0));
        auto& shard = test.DataShard();

        const auto lock = test.Flush(owner);
        test.Plan(test.Prepare(1001, lock));
        const auto step = test.WaitForDurableLocalVote(shard);
        const auto other = test.Flush(competitor, /* withWriteSeqNum */ false, /* value */ 17);
        test.SendVote(step, TDecision::DECISION_UNKNOWN, TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        test.ExpectResult(TResult::STATUS_ABORTED_NOT_FATAL);

        // The competitor saw 1001 at flush time, but 1002 now owns the same delta.
        test.Plan(test.Prepare(1002, lock));
        const auto retryStep = test.WaitForDurableLocalVote(shard);
        CommitLock(runtime, sender, test.Shard(), other, TResult::STATUS_COMPLETED);

        // Logical success must not let the newer write commit physically ahead of 1002.
        const auto open = test.Pipe.GetOpenTxs(test.TableId);
        UNIT_ASSERT(open.contains(owner.GetLockId()));
        UNIT_ASSERT_C(open.contains(competitor.GetLockId()), "Conflicting write committed before the retry was resolved");

        test.SendVote(retryStep, TDecision::DECISION_COMMIT);
        test.ExpectResult(TResult::STATUS_COMPLETED);
        runtime.WaitFor("physical commit of the conflicting write", [&] {
            return !shard.GetVolatileTxManager().FindByCommitTxId(competitor.GetLockId());
        });
        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).empty());
        NTxHelpers::TTransactionState reader(runtime, NKikimrDataEvents::PESSIMISTIC_NONE);
        reader.Snapshot.emplace(retryStep, 1002);
        UNIT_ASSERT_VALUES_EQUAL(reader.ReadKey(test.TableId, test.Shard(), 1), "1, 42\n");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 17\n");
    }

    Y_UNIT_TEST(RetryableCommitKeepsLocalVoteAfterConflictingErase) {
        return; // TODO: A direct erase fails to break the retained lock while the shard waits for a peer vote.

        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        test.Plan(test.Prepare(1001, test.Flush(owner)));
        const auto step = test.WaitForDurableLocalVote(test.DataShard());

        auto erase = MakeHolder<TEvDataShard::TEvEraseRowsRequest>();
        erase->Record.SetTableId(test.TableId.PathId.LocalPathId);
        erase->Record.AddKeyColumnIds(1);
        erase->Record.AddKeyColumns(TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(i32{1})}));
        test.Pipe.Send(sender, erase.Release());
        const auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvEraseRowsResponse>(sender, TDuration::Seconds(10));
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrTxDataShard::TEvEraseRowsResponse::OK);
        UNIT_ASSERT(test.DataShard().SysLocksTable().IsBroken(owner.GetLockId()));

        // The erase invalidates future attempts, but T1 has already voted to commit.
        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_COMMIT);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "");
    }

    Y_UNIT_TEST_TWIN(RetryableCommitKeepsPessimisticOwnerBetweenAttempts, Reboot) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        TLockHandle competitor(234, runtime.GetActorSystem(0));
        test.LockRow(owner);
        const auto lock = test.Flush(owner);

        test.Plan(test.Prepare(1001, lock));
        test.SendVote(test.WaitForLocalVote(), TRetryableCommitTest::TDecision::DECISION_UNKNOWN,
            TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED_NOT_FATAL);
        if (Reboot) {
            test.Reboot();
        }

        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
        TWaitGraphInterceptor waiting(runtime);
        const auto request = CheckPessimisticOwnerAndBlockCompetitor(test, owner, competitor, waiting);
        test.Plan(test.Prepare(1002, lock));
        const auto step = test.WaitForLocalVote();
        test.LockRows.ExpectNoResult(TDuration::MilliSeconds(100));
        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_COMMIT);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);
        const auto result = test.LockRows.ExpectResult(request);
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", result->Record.GetLockedKeys()), "0");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 42\n");
    }

    Y_UNIT_TEST(RetryableCommitKeepsWaiterAcrossNonFatalAbort) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        TLockHandle competitor(234, runtime.GetActorSystem(0));
        const auto lock = test.LockRow(owner);

        test.Plan(test.Prepare(1001, lock));
        const auto step = test.WaitForLocalVote();
        TWaitGraphInterceptor waiting(runtime);
        const auto request = CheckPessimisticOwnerAndBlockCompetitor(test, owner, competitor, waiting);
        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_UNKNOWN, TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED_NOT_FATAL);
        test.LockRows.ExpectNoResult(TDuration::MilliSeconds(100));
        UNIT_ASSERT(!waiting.empty());

        // Only the fatal decision of T2 releases the waiter registered during T1.
        test.Plan(test.Prepare(1002, lock));
        test.SendVote(test.WaitForLocalVote(), TRetryableCommitTest::TDecision::DECISION_ABORT);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED);
        const auto result = test.LockRows.ExpectResult(request);
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", result->Record.GetLockedKeys()), "0");
    }

    Y_UNIT_TEST(RetryableCommitKeepsDeltasAfterRebootAndResendsArbiterDecision) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        test.LockRow(owner);
        const auto lock = test.Flush(owner);

        test.Plan(test.Prepare(1001, lock, /* arbiter */ true));
        const auto step = test.WaitForLocalVote();
        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_UNKNOWN, TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED_NOT_FATAL);
        test.WaitForNonfatalAbortVote();

        test.Reboot();
        test.WaitForNonfatalAbortVote();
        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "");

        test.Plan(test.Prepare(1002, lock));
        test.SendVote(test.WaitForLocalVote(), TRetryableCommitTest::TDecision::DECISION_COMMIT);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 42\n");
    }

    Y_UNIT_TEST(RetryableCommitRestoresWaitingAttempt) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        test.LockRow(owner);
        const auto lock = test.Flush(owner);

        auto hasOwnerLock = [&](const NClient::TValue& state) {
            const auto locks = state["PersistentLocks"];
            for (size_t i = 0; i < locks.Size(); ++i) {
                if (ui64(locks[int(i)]["LockId"]) == owner.GetLockId()) {
                    return true;
                }
            }
            return false;
        };

        test.Plan(test.Prepare(1001, lock, /* arbiter */ true));
        const auto firstStep = test.WaitForLocalVote();
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        test.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(test.WaitForLocalVote(), firstStep);

        const auto waitingState = ReadCommitState(runtime, test.Shard());
        const auto waiting = NClient::TValue::Create(waitingState);
        UNIT_ASSERT(hasOwnerLock(waiting));
        UNIT_ASSERT_VALUES_EQUAL(waiting["Results"].Size(), 1u);
        const auto vote = waiting["Results"][0];
        UNIT_ASSERT_VALUES_EQUAL(ui64(vote["CommitId"]), test.CommitId);
        UNIT_ASSERT_VALUES_EQUAL(ui32(vote["OwnerNodeId"]), sender.NodeId());
        const auto provisional = DecodeCommitResult(vote);
        UNIT_ASSERT_VALUES_EQUAL(provisional.GetTxId(), 1001u);
        UNIT_ASSERT_VALUES_EQUAL(provisional.GetStatus(), TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(waiting["CommitLocks"].Size(), 1u);
        const auto retained = waiting["CommitLocks"][0];
        UNIT_ASSERT_VALUES_EQUAL(ui64(retained["CommitId"]), test.CommitId);
        UNIT_ASSERT_VALUES_EQUAL(ui64(retained["LockId"]), owner.GetLockId());
        UNIT_ASSERT_VALUES_EQUAL(ui32(retained["OwnerNodeId"]), sender.NodeId());

        // A divergent step still produces a retryable decision after restoring CommitId.
        test.SendVote(firstStep + 1, TRetryableCommitTest::TDecision::DECISION_COMMIT);
        test.WaitForNonfatalAbortVote();
        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
        const auto abortedState = ReadCommitState(runtime, test.Shard());
        const auto aborted = NClient::TValue::Create(abortedState);
        UNIT_ASSERT(hasOwnerLock(aborted));
        UNIT_ASSERT_VALUES_EQUAL(aborted["Results"].Size(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(aborted["CommitLocks"].Size(), 1u);

        test.Plan(test.Prepare(1002, lock));
        const auto secondStep = test.WaitForLocalVote();
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        test.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(test.WaitForLocalVote(), secondStep);
        const auto restoredState = ReadCommitState(runtime, test.Shard());
        UNIT_ASSERT(hasOwnerLock(NClient::TValue::Create(restoredState)));

        test.SendVote(secondStep, TRetryableCommitTest::TDecision::DECISION_COMMIT);
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 42\n");
        TLockHandle competitor(234, runtime.GetActorSystem(0));
        test.LockRow(competitor);

        const auto committedState = ReadCommitState(runtime, test.Shard());
        const auto committed = NClient::TValue::Create(committedState);
        // FlatDB hides committed row locks even if their metadata remains in Schema::Locks.
        UNIT_ASSERT(!hasOwnerLock(committed));
        UNIT_ASSERT_VALUES_EQUAL(committed["CommitLocks"].Size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(committed["Results"].Size(), 1u);
        const auto result = DecodeCommitResult(committed["Results"][0]);
        UNIT_ASSERT_VALUES_EQUAL(result.GetTxId(), 1002u);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(RetryableCommitDoesNotPersistEarlyPeerAbort) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.LockRow(owner);

        test.PlanWithEarlyVote(test.Prepare(1001, lock), TRetryableCommitTest::TDecision::DECISION_ABORT);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED);
        const auto state = ReadCommitState(runtime, test.Shard());
        UNIT_ASSERT_VALUES_EQUAL(NClient::TValue::Create(state)["Results"].Size(), 0u);
    }

    Y_UNIT_TEST(RetryableCommitPersistsFatalResults) {
        using TWriteResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));

        const auto lock = test.LockRow(owner);
        test.Plan(test.Prepare(1001, lock));
        test.SendVote(test.WaitForLocalVote(), TRetryableCommitTest::TDecision::DECISION_ABORT);
        const auto peerAbort = test.ExpectResult(TWriteResult::STATUS_ABORTED);

        ++test.CommitId;
        TLockHandle otherCommit(test.CommitId, runtime.GetActorSystem(0));
        TLockHandle otherOwner(234, runtime.GetActorSystem(0));
        auto broken = test.LockRow(otherOwner);
        broken.SetCounter(broken.GetCounter() + 1);
        test.Plan(test.Prepare(1002, broken));
        const auto localAbort = test.ExpectResult(TWriteResult::STATUS_LOCKS_BROKEN);
        UNIT_ASSERT_VALUES_EQUAL(localAbort.TxLocksSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(localAbort.GetTxLocks(0).GetLockId(), broken.GetLockId());
        UNIT_ASSERT_VALUES_EQUAL(localAbort.GetTxStats().GetLocksBrokenAsVictim(), 1u);

        test.Reboot();
        const auto state = ReadCommitState(runtime, test.Shard());
        const auto rows = NClient::TValue::Create(state);
        const auto results = rows["Results"];
        UNIT_ASSERT_VALUES_EQUAL(results.Size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), 2u);
        auto checkStoredResult = [&](int index, TWriteResult expected) {
            const auto stored = DecodeCommitResult(results[index]);
            UNIT_ASSERT_VALUES_EQUAL(expected.IssuesSize(), 1);
            // FillExecutionStats adds these statistics only when sending the reply.
            expected.MutableTxStats()->ClearPerShardStats();
            UNIT_ASSERT_VALUES_EQUAL_C(stored.SerializeAsString(), expected.SerializeAsString(),
                "stored " << stored.ShortDebugString() << ", expected " << expected.ShortDebugString());
        };
        checkStoredResult(0, peerAbort);
        checkStoredResult(1, localAbort);
    }

    Y_UNIT_TEST(RetryableCommitStateSurvivesSplitAndMerge) {
        using TWriteResult = TRetryableCommitTest::TWriteResult;
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false).SetNodeCount(2);
        settings.FeatureFlags.SetEnableDataShardLocksTransferOnSplit(true);
        auto [runtime, server, sender] = TestCreateServer(pm, settings);
        TRetryableCommitTest test(runtime, server, sender);
        SetSplitMergePartCountLimit(&runtime, -1);
        TLockHandle retryOwner(123, runtime.GetActorSystem(1));
        UNIT_ASSERT(retryOwner.GetLockNodeId() != sender.NodeId());
        test.LockRow(retryOwner);
        // WriteSeqNum lets the lock and its open deltas survive the split.
        const auto retryLock = test.Flush(retryOwner, /* withWriteSeqNum */ true);
        test.PlanWithEarlyVote(test.Prepare(1001, retryLock), TRetryableCommitTest::TDecision::DECISION_UNKNOWN,
            TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        test.ExpectResult(TWriteResult::STATUS_ABORTED_NOT_FATAL);
        test.WaitForNonfatalAbortVote();

        constexpr ui64 txId = 1002;
        const ui64 completedCommitId = test.CommitId + 1;
        TLockHandle completedCommit(completedCommitId, runtime.GetActorSystem(1));
        TLockHandle owner(234, runtime.GetActorSystem(0));
        // Use different nodes to detect substitution of the lock's owner during transfer.
        const auto originalLocks = test.LockOnBothShards(owner);
        const auto senders = test.PlanOnBothShards(txId, completedCommitId, originalLocks, 1);
        const auto commitOwnerNodeId = senders.front().NodeId();
        for (const auto& replyTo : senders) {
            const auto response = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(replyTo, TDuration::Seconds(10));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), TWriteResult::STATUS_COMPLETED);
        }

        const TString table = "/Root/retryable_commit";
        // Force a memtable flush so the flag changes between snapshot creation and completion.
        ExecSQL(server, sender, "UPSERT INTO `/Root/retryable_commit` (key, value) VALUES (3, 42);");
        const auto sourceNode = ResolveTablet(runtime, test.Shard()).NodeId() - runtime.GetNodeId(0);
        auto& sourceFlags = runtime.GetAppData(sourceNode).FeatureFlags;
        TBlockEvents<TEvBlobStorage::TEvPut> snapshotWrites(runtime, [&](const auto& ev) {
            return ev->Get()->Id.TabletID() == test.Shard() && ev->Get()->WriteSource == TWriteSource::FlatCompactionPut;
        });
        NKikimrMiniKQL::TValue splitAt;
        splitAt.SetInt32(5);
        const auto splitTx = AsyncSplitTable(server, sender, table, test.Shard(), std::move(splitAt));
        runtime.WaitFor("split snapshot compaction", [&] { return !snapshotWrites.empty(); });
        sourceFlags.SetEnableDataShardLocksTransferOnSplit(false);
        snapshotWrites.Stop().Unblock();
        WaitTxNotification(server, sender, splitTx);
        sourceFlags.SetEnableDataShardLocksTransferOnSplit(true);
        const auto splitShards = GetTableShards(server, sender, table);
        UNIT_ASSERT_VALUES_EQUAL(splitShards.size(), 3u);
        for (ui64 shard : splitShards) {
            const auto state = ReadCommitState(runtime, shard);
            UNIT_ASSERT_VALUES_EQUAL(test.DataShard(shard).SysLocksTable().HasPessimisticLocks(), shard != test.PeerShard);
            const auto rows = NClient::TValue::Create(state);
            UNIT_ASSERT_VALUES_EQUAL(rows["Results"].Size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(ui64(rows["Results"][0]["CommitId"]), completedCommitId);
            UNIT_ASSERT_VALUES_EQUAL(ui32(rows["Results"][0]["OwnerNodeId"]), commitOwnerNodeId);
            const auto result = DecodeCommitResult(rows["Results"][0]);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), TWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(result.GetOrigin(), shard == test.PeerShard ? test.PeerShard : test.Shard());
            UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), shard == test.PeerShard ? 1u : 2u);
            if (shard != test.PeerShard) {
                const auto earlyLink = rows["CommitLocks"][0];
                UNIT_ASSERT_VALUES_EQUAL(ui64(earlyLink["CommitId"]), test.CommitId);
                UNIT_ASSERT_VALUES_EQUAL(ui64(earlyLink["LockId"]), retryOwner.GetLockId());
                UNIT_ASSERT_VALUES_EQUAL(ui32(earlyLink["OwnerNodeId"]), sender.NodeId());
                const auto cleanupRequested = earlyLink["CleanupRequested"];
                UNIT_ASSERT(!cleanupRequested.HaveValue() || !bool(cleanupRequested));
            }
            const auto completedLink = rows["CommitLocks"][int(rows["CommitLocks"].Size()) - 1];
            UNIT_ASSERT_VALUES_EQUAL(ui64(completedLink["CommitId"]), completedCommitId);
            UNIT_ASSERT_VALUES_EQUAL(ui32(completedLink["OwnerNodeId"]), commitOwnerNodeId);
            CompactBorrowed(runtime, shard, test.TableId);
        }

        WaitTxNotification(server, sender, AsyncMergeTable(server, sender, table, splitShards));
        const auto mergedShards = GetTableShards(server, sender, table);
        UNIT_ASSERT_VALUES_EQUAL(mergedShards.size(), 1u);
        RebootTablet(runtime, mergedShards.front(), sender);
        const auto state = ReadCommitState(runtime, mergedShards.front());
        UNIT_ASSERT(test.DataShard(mergedShards.front()).SysLocksTable().HasPessimisticLocks());
        const auto rows = NClient::TValue::Create(state);
        UNIT_ASSERT_VALUES_EQUAL(rows["Results"].Size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(ui64(rows["Results"][0]["CommitId"]), completedCommitId);
        UNIT_ASSERT_VALUES_EQUAL(ui64(rows["Results"][1]["CommitId"]), completedCommitId);
        const THashSet<ui64> origins{DecodeCommitResult(rows["Results"][0]).GetOrigin(),
            DecodeCommitResult(rows["Results"][1]).GetOrigin()};
        UNIT_ASSERT(origins.contains(test.Shard()) && origins.contains(test.PeerShard));
        UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), 2u);

        TTestPipe mergedPipe(runtime, mergedShards.front());
        auto checkRetryLock = [&](const NClient::TValue& stateRows) {
            const auto link = stateRows["CommitLocks"][0];
            UNIT_ASSERT_VALUES_EQUAL(ui64(link["CommitId"]), test.CommitId);
            UNIT_ASSERT_VALUES_EQUAL(ui64(link["LockId"]), retryOwner.GetLockId());
            UNIT_ASSERT_VALUES_EQUAL(ui32(link["OwnerNodeId"]), sender.NodeId());
            UNIT_ASSERT_VALUES_EQUAL(stateRows["PersistentLocks"].Size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(ui64(stateRows["PersistentLocks"][0]["LockId"]), retryOwner.GetLockId());
            UNIT_ASSERT(mergedPipe.GetOpenTxs(test.TableId).contains(retryOwner.GetLockId()));
        };
        checkRetryLock(rows);

        // A single destination now answers for both original participants.
        const ui64 merged = mergedShards.front();
        auto retry = std::make_unique<NEvents::TDataEvents::TEvWrite>(1003, NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE);
        retry->Record.SetCommitId(completedCommitId);
        retry->Record.SetMayHaveCommittedBefore(true);
        auto* locks = retry->Record.MutableLocks();
        locks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
        locks->AddSendingShards(merged);
        locks->AddReceivingShards(merged);
        for (const auto& lock : originalLocks) {
            *locks->AddLocks() = lock;
        }
        const auto prepared = Write(runtime, sender, merged, std::move(retry));
        SendProposeToCoordinator(runtime, sender, {merged}, {
            .TxId = 1003,
            .Coordinator = prepared.GetDomainCoordinators(0),
            .MinStep = prepared.GetMinStep(),
            .MaxStep = prepared.GetMaxStep(),
            .Volatile = true,
        });
        THashSet<ui64> replayed;
        for (size_t i = 0; i < origins.size(); ++i) {
            replayed.insert(test.ExpectResult(TWriteResult::STATUS_COMPLETED, txId).GetOrigin());
        }
        UNIT_ASSERT(replayed == origins);
        const auto result = test.ExpectResult(TWriteResult::STATUS_ABORTED_NOT_FATAL, 1003);
        UNIT_ASSERT_VALUES_EQUAL(result.GetOrigin(), merged);

        completedCommit.Reset();
        const auto cleaned = WaitForCommitCleanup(runtime, mergedShards.front(), /* remainingLinks */ 1);
        checkRetryLock(NClient::TValue::Create(cleaned));
    }

    Y_UNIT_TEST(RetryableCommitRollbackBeforeLocalVote) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.Flush(owner);
        test.Rollback(lock);
        const auto state = ReadCommitState(runtime, test.Shard());
        const auto rows = NClient::TValue::Create(state);
        UNIT_ASSERT_VALUES_EQUAL(rows["Results"].Size(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(rows["PersistentLocks"].Size(), 0u);
        UNIT_ASSERT(!test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
    }

    Y_UNIT_TEST_TWIN(RetryableCommitCleansEarlyAbort, Rollback) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.Flush(owner);
        test.PlanWithEarlyVote(test.Prepare(1001, lock), TRetryableCommitTest::TDecision::DECISION_UNKNOWN,
            TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED_NOT_FATAL);

        const auto state = ReadCommitState(runtime, test.Shard());
        const auto rows = NClient::TValue::Create(state);
        UNIT_ASSERT_VALUES_EQUAL(rows["Results"].Size(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), 1u);
        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
        if (Rollback) {
            test.Rollback();
        } else {
            test.CommitHandle.Reset();
        }
        const auto cleaned = WaitForCommitCleanup(runtime, test.Shard());
        UNIT_ASSERT_VALUES_EQUAL(NClient::TValue::Create(cleaned)["PersistentLocks"].Size(), 0u);
        UNIT_ASSERT(!test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
    }

    Y_UNIT_TEST(RetryableCommitResumesRollbackAfterRestart) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.Flush(owner);
        test.Plan(test.Prepare(1001, lock, /* arbiter */ true));
        const auto step = test.WaitForLocalVote();
        test.Rollback(lock);

        auto checkDeferred = [&] {
            const auto state = ReadCommitState(runtime, test.Shard());
            const auto rows = NClient::TValue::Create(state);
            UNIT_ASSERT_VALUES_EQUAL(rows["Results"].Size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), 1u);
            UNIT_ASSERT(bool(rows["CommitLocks"][0]["CleanupRequested"]));
            UNIT_ASSERT_VALUES_EQUAL(rows["PersistentLocks"].Size(), 1u);
            UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
        };
        checkDeferred();
        test.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(test.WaitForLocalVote(), step);
        checkDeferred();

        // Normally a non-fatal abort retains these deltas for the next attempt.
        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_UNKNOWN, TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        test.WaitForNonfatalAbortVote();
        WaitForCommitCleanup(runtime, test.Shard());
        UNIT_ASSERT(!test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "");
    }

    Y_UNIT_TEST(RetryableCommitDefersCleanupWithoutDeltas) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        // Even when ordinary writes must be planned, Rollback has no coordinator.
        bool configured = false;
        auto observer = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.GetTxKind() == NKikimrTxDataShard::TX_KIND_SCHEME) {
                NKikimrTxDataShard::TFlatSchemeTransaction tx;
                UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
                if (tx.HasCreateTable() && tx.GetCreateTable().GetName() == "retryable_commit") {
                    tx.MutableCreateTable()->MutablePartitionConfig()->MutablePipelineConfig()->SetDisableImmediate(true);
                    UNIT_ASSERT(tx.SerializeToString(record.MutableTxBody()));
                    configured = true;
                }
            }
        });
        TRetryableCommitTest test(runtime, server, sender);
        UNIT_ASSERT(configured);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        test.Plan(test.Prepare(1001, test.LockRowForRead(owner)));
        const auto step = test.WaitForLocalVote();
        test.Rollback();
        const auto state = ReadCommitState(runtime, test.Shard());
        const auto rows = NClient::TValue::Create(state);
        UNIT_ASSERT_VALUES_EQUAL(rows["Results"].Size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), 1u);
        UNIT_ASSERT(bool(rows["CommitLocks"][0]["CleanupRequested"]));
        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_COMMIT);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);
        WaitForCommitCleanup(runtime, test.Shard());
    }

    Y_UNIT_TEST(RetryableCommitCleanupAfterSuccessIsIdempotent) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        test.Plan(test.Prepare(1001, test.Flush(owner)));
        test.SendVote(test.WaitForLocalVote(), TRetryableCommitTest::TDecision::DECISION_COMMIT);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);

        // Deliver an actual owner notification after Rollback has removed the subscription.
        TBlockEvents<TEvLongTxService::TEvLockStatus> lost(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.GetLockId() == test.CommitId && record.GetStatus() == NKikimrLongTxService::TEvLockStatus::STATUS_NOT_FOUND;
        });
        test.CommitHandle.Reset();
        runtime.WaitFor("commit owner lost", [&] { return !lost.empty(); });
        test.Rollback();
        WaitForCommitCleanup(runtime, test.Shard());
        lost.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 42\n");
        WaitForCommitCleanup(runtime, test.Shard());
    }

    Y_UNIT_TEST_TWIN(RetryableCommitCleanupAfterSplit, CleanupRequested) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableDataShardLocksTransferOnSplit(true);
        auto [runtime, server, sender] = TestCreateServer(pm, settings);
        SetSplitMergePartCountLimit(&runtime, -1);
        TRetryableCommitTest test(runtime, server, sender);
        const TString table = "/Root/retryable_commit";
        ExecSQL(server, sender, "UPSERT INTO `/Root/retryable_commit` (key, value) VALUES (15, 1500);");
        TLockHandle owner(123, runtime.GetActorSystem(0));
        const auto lock = test.Flush(owner, /* withWriteSeqNum */ true);
        test.PlanWithEarlyVote(test.Prepare(1001, lock), TRetryableCommitTest::TDecision::DECISION_UNKNOWN,
            TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED_NOT_FATAL);
        test.WaitForNonfatalAbortVote();

        // Put both ranges in one part. After splitting it, the right child
        // borrows the open deltas but has only an in-memory lock tracker.
        WaitTxNotification(server, sender, AsyncMergeTable(server, sender, table, test.Shards));
        const auto merged = GetTableShards(server, sender, table);
        UNIT_ASSERT_VALUES_EQUAL(merged.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(CompactTable(runtime, merged.front(), test.TableId, true).GetStatus(),
            NKikimrTxDataShard::TEvCompactTableResult::OK);

        // Model a snapshot taken after the last owner left but before deferred GC ran.
        auto observer = runtime.AddObserver<TEvDataShard::TEvSplitTransferSnapshot>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.CommitLockLinksSize(), 1);
            if (CleanupRequested) {
                record.MutableCommitLockLinks(0)->SetCleanupRequested(true);
            }
        });
        NKikimrMiniKQL::TValue splitAt;
        splitAt.SetInt32(10);
        WaitTxNotification(server, sender, AsyncSplitTable(server, sender, table, merged.front(), std::move(splitAt)));
        const auto shards = GetTableShards(server, sender, table);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);
        if (!CleanupRequested) {
            for (ui64 shard : shards) {
                const auto state = ReadCommitState(runtime, shard);
                const auto rows = NClient::TValue::Create(state);
                UNIT_ASSERT_VALUES_EQUAL(rows["CommitLocks"].Size(), 1u);
                UNIT_ASSERT_VALUES_EQUAL(rows["PersistentLocks"].Size(), shard == shards.front() ? 1u : 0u);
                TTestPipe pipe(runtime, shard);
                UNIT_ASSERT(pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
            }
            test.CommitHandle.Reset();
        }
        for (ui64 shard : shards) {
            const auto cleaned = WaitForCommitCleanup(runtime, shard);
            UNIT_ASSERT_VALUES_EQUAL(NClient::TValue::Create(cleaned)["PersistentLocks"].Size(), 0u);
            TTestPipe pipe(runtime, shard);
            UNIT_ASSERT(!pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
        }
    }

    Y_UNIT_TEST(RetryableCommitKeepsDeltasWhenParticipantIsDeleted) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender, "10, 20");
        TLockHandle owner(123, runtime.GetActorSystem(0));
        test.LockRow(owner);
        const auto lock = test.Flush(owner);

        test.Plan(test.Prepare(1001, lock));
        test.WaitForLocalVote();
        auto deleted = NActors::MakeEventUnique<TEvPipeCache::TEvDeliveryProblem>(test.PeerShard,
            /* connected */ false, /* notDelivered */ true, /* isDeleted */ true);
        runtime.Send(IEventHandle::Create(ResolveTablet(runtime, test.Shard()),
            MakePipePerNodeCacheID(EPipePerNodeCache::Persistent), deleted.release()), 0, true);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED_NOT_FATAL);
        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "");

        // Model re-resolution with a different participant and reuse the original lock and deltas.
        test.PeerShard = test.Shards.at(2);
        test.Plan(test.Prepare(1002, lock));
        test.SendVote(test.WaitForLocalVote(), TRetryableCommitTest::TDecision::DECISION_COMMIT);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 42\n");
    }

    Y_UNIT_TEST(RetryableCommitPreservesLockOnEarlyAbort) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        test.LockRow(owner);
        const auto lock = test.Flush(owner);

        auto abortBeforeLocalVote = [&](ui64 txId, bool sendStaleCommit) {
            const auto prepared = test.Prepare(txId, lock);
            ui64 staleStep = 0;
            if (sendStaleCommit) {
                // Advance the completed step while this attempt is prepared. The stale
                // vote must use a step within the attempt's advertised interval.
                const auto otherSender = runtime.AllocateEdgeActor();
                constexpr ui64 otherTxId = 1004;
                auto otherWrite = std::make_unique<NEvents::TDataEvents::TEvWrite>(otherTxId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);
                const auto other = Write(runtime, otherSender, test.Shard(), std::move(otherWrite));
                SendProposeToCoordinator(runtime, otherSender, {test.Shard()}, {
                    .TxId = otherTxId,
                    .Coordinator = other.GetDomainCoordinators(0),
                    .MinStep = Max(prepared.GetMinStep(), other.GetMinStep()),
                    .MaxStep = Min(prepared.GetMaxStep(), other.GetMaxStep()),
                });
                const auto result = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(otherSender, TDuration::Seconds(10));
                UNIT_ASSERT(result);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);
                staleStep = result->Get()->Record.GetStep();
                UNIT_ASSERT(prepared.GetMinStep() <= staleStep && staleStep < prepared.GetMaxStep());
            }
            TBlockEvents<TEvTxProcessing::TEvPlanStep> plans(runtime, [&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                return record.GetTabletID() == test.Shard() && AnyOf(record.GetTransactions(), [&](const auto& tx) {
                    return tx.GetTxId() == txId;
                });
            });
            test.Plan(prepared);
            runtime.WaitFor("blocked plan step", [&] { return !plans.empty(); });
            const auto step = plans.front()->Get()->Record.GetStep();
            if (staleStep) {
                UNIT_ASSERT(staleStep < step);
                test.SendVote(staleStep, TRetryableCommitTest::TDecision::DECISION_COMMIT);
            } else {
                test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_ABORT, TRetryableCommitTest::TReadSet::FLAG_NOT_FATAL);
            }
            runtime.SimulateSleep(TDuration::MilliSeconds(10));
            plans.Stop().Unblock();
            test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED_NOT_FATAL);
            // Cleanup before plan would send the same status, but would not produce this vote.
            test.WaitForNonfatalAbortVote();
            UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
        };
        abortBeforeLocalVote(1001, /* sendStaleCommit */ false);
        abortBeforeLocalVote(1002, /* sendStaleCommit */ true);

        test.Plan(test.Prepare(1003, lock));
        test.SendVote(test.WaitForLocalVote(), TRetryableCommitTest::TDecision::DECISION_COMMIT);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 42\n");
    }

    Y_UNIT_TEST(NonRetryableCommitAcceptsEarlyVoteWithDifferentStep) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        test.CommitId = 0;
        TLockHandle owner(123, runtime.GetActorSystem(0));
        test.LockRow(owner);
        const auto lock = test.Flush(owner);
        constexpr ui64 txId = 1001;
        const auto prepared = test.Prepare(txId, lock);

        const auto shardActor = ResolveTablet(runtime, test.Shard());
        TBlockEvents<IEventHandle> progress(runtime, [&](const auto& ev) {
            // Hold TEvPrivate::TEvProgressTransaction until the early readset is delivered.
            return ev->GetRecipientRewrite() == shardActor && ev->GetTypeRewrite() == EventSpaceBegin(TKikimrEvents::ES_PRIVATE);
        });
        ui64 step = 0;
        auto planAck = runtime.AddObserver<TEvTxProcessing::TEvPlanStepAck>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTabletId() == test.Shard() && IsIn(record.GetTxId(), txId)) {
                step = record.GetStep();
            }
        });
        test.Plan(prepared);
        runtime.WaitFor("planned attempt with execution blocked", [&] { return step && !progress.empty(); });

        // The real plan is already installed, so the readset step cannot become a predicted plan.
        test.SendVote(step + 1, TRetryableCommitTest::TDecision::DECISION_COMMIT);
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        progress.Stop().Unblock();

        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "key = 1, value = 42\n");
    }

    Y_UNIT_TEST(NonRetryableCommitRejectsLateVoteWithDifferentStep) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        test.CommitId = 0;
        TLockHandle owner(123, runtime.GetActorSystem(0));
        test.LockRow(owner);
        const auto lock = test.Flush(owner);

        test.Plan(test.Prepare(1001, lock));
        const auto step = test.WaitForLocalVote();
        test.SendVote(step + 1, TRetryableCommitTest::TDecision::DECISION_COMMIT);

        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED);
        UNIT_ASSERT(!test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "");
    }

    Y_UNIT_TEST(RetryableCommitKeepsDeltasWhenPredictedStepIsInPast) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        test.LockRow(owner);
        const auto lock = test.Flush(owner);
        const auto prepared = test.Prepare(1001, lock);

        const auto otherSender = runtime.AllocateEdgeActor();
        constexpr ui64 otherTxId = 1002;
        auto otherWrite = std::make_unique<NEvents::TDataEvents::TEvWrite>(otherTxId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);
        const auto other = Write(runtime, otherSender, test.Shard(), std::move(otherWrite));

        const auto shardActor = ResolveTablet(runtime, test.Shard());
        TBlockEvents<IEventHandle> progress(runtime, [&](const auto& ev) {
            // Hold TEvPrivate::TEvProgressTransaction so the step is planned but still in the queue.
            return ev->GetRecipientRewrite() == shardActor && ev->GetTypeRewrite() == EventSpaceBegin(TKikimrEvents::ES_PRIVATE);
        });
        ui64 staleStep = 0;
        auto planAck = runtime.AddObserver<TEvTxProcessing::TEvPlanStepAck>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTabletId() == test.Shard() && IsIn(record.GetTxId(), otherTxId)) {
                staleStep = record.GetStep();
            }
        });
        SendProposeToCoordinator(runtime, otherSender, {test.Shard()}, {
            .TxId = otherTxId,
            .Coordinator = other.GetDomainCoordinators(0),
            .MinStep = Max(prepared.GetMinStep(), other.GetMinStep()),
            .MaxStep = Min(prepared.GetMaxStep(), other.GetMaxStep()),
        });
        runtime.WaitFor("planned transaction held in the queue", [&] { return staleStep && !progress.empty(); });
        UNIT_ASSERT(prepared.GetMinStep() <= staleStep && staleStep < prepared.GetMaxStep());

        test.SendVote(staleStep, TRetryableCommitTest::TDecision::DECISION_ABORT);
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        progress.Stop().Unblock();

        // The stale prediction removes the prepare before the actual plan arrives.
        test.Plan(prepared);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED_NOT_FATAL);
        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "");
    }

    Y_UNIT_TEST(RetryableCommitExpiresBeforePlanStep) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        TLockHandle competitor(234, runtime.GetActorSystem(0));
        const auto lock = test.LockRow(owner);

        const auto prepared = test.Prepare(1001, lock);
        // Let the mediator pass MaxStep without sending this transaction to the coordinator.
        runtime.SimulateSleep(TDuration::MilliSeconds(prepared.GetMaxStep() - prepared.GetMinStep()) + TDuration::Seconds(2));
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED_NOT_FATAL);
        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).contains(owner.GetLockId()));

        const auto skipped = test.LockRows.SendRequest(competitor, test.TableId, TKeysBuilder().Add(1).Build(),
            [](auto* request) { request->Record.SetSkipLocked(true); });
        const auto result = test.LockRows.ExpectResult(skipped);
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", result->Record.GetSkippedLockedKeys()), "0");
    }

    Y_UNIT_TEST(RetryableCommitCleansDeltasIfOwnerDisappeared) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        TRetryableCommitTest test(runtime, server, sender);
        TLockHandle owner(123, runtime.GetActorSystem(0));
        TLockHandle competitor(234, runtime.GetActorSystem(0));
        test.LockRow(owner);
        const auto lock = test.Flush(owner);

        test.Plan(test.Prepare(1001, lock));
        const auto step = test.WaitForLocalVote();
        owner.Reset();
        test.LockRow(competitor);
        UNIT_ASSERT(test.Pipe.GetOpenTxs(test.TableId).contains(lock.GetLockId()));

        test.SendVote(step, TRetryableCommitTest::TDecision::DECISION_UNKNOWN, TRetryableCommitTest::TReadSet::FLAG_NO_DATA);
        test.ExpectResult(TRetryableCommitTest::TWriteResult::STATUS_ABORTED_NOT_FATAL);
        UNIT_ASSERT(!test.Pipe.GetOpenTxs(test.TableId).contains(lock.GetLockId()));
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/retryable_commit"), "");
    }

    Y_UNIT_TEST(Basics) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        // Lock key 1 by lock 1
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req1);

        // Try locking key 1 by lock 2
        auto req2 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        // Try locking key 1 by lock 1 again
        auto req3 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req3);

        // Try waiting for lock 2 some more
        lockRows.ExpectNoResult();

        // Destroy lock 1 handle, it must rollback all changes
        lock1.Reset();

        // Try waiting for lock 2 result now
        lockRows.ExpectResult(req2);
    }

    Y_UNIT_TEST_TWIN(PrechargeColdLockKeys, UniqueIndex) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        settings.AppConfig->MutableSharedCacheConfig()->SetMemoryLimit(0);
        auto [runtime, server, sender] = TestCreateServer(pm, settings);

        // Use one uncompressed row per page and one index node so index misses
        // don't split the first batch of data pages.
        auto policy = NLocalDb::CreateDefaultTablePolicy();
        policy->MinDataPageSize = 1;
        policy->MinBTreeIndexNodeSize = 128_KB;
        auto opts = TShardedTableOptions()
            .Columns({{"uniq", "Int32", true, false}, {"pk", "Int32", true, false}, {"payload", "String", false, false}})
            .Families({{.Name = "default", .ColumnCodec = NKikimrSchemeOp::ColumnCodecPlain}})
            .Policy(policy.Get())
            .ExecutorCacheSize(1);
        if (UniqueIndex) {
            opts.Indexes({{"idx", {"uniq"}, {"payload"}, NKikimrSchemeOp::EIndexTypeGlobalUnique}});
        }
        CreateShardedTable(server, sender, "/Root", "table", opts);
        constexpr ui32 rowCount = 1024;
        constexpr ui32 payloadSize = 8_KB;
        TStringBuilder query;
        query << "$payload = '" << TString(payloadSize, 'x') << "';\n"
              << "$rows = ListMap(ListFromRange(0, " << rowCount << "), ($i) -> (\n"
              << "    AsStruct($i AS uniq, 10 AS pk, $payload AS payload)));\n"
              << "UPSERT INTO `/Root/table` SELECT * FROM AS_TABLE($rows);";
        UNIT_ASSERT_VALUES_EQUAL(KqpSimpleExec(runtime, query), "<empty>");
        const TString path = UniqueIndex ? "/Root/table/idx/indexImplTable" : "/Root/table";
        const auto tableId = ResolveTableId(server, sender, path);
        const auto shard = GetTableShards(server, sender, path).at(0);
        UNIT_ASSERT_VALUES_EQUAL(CompactTable(runtime, shard, tableId, false).GetStatus(),
            NKikimrTxDataShard::TEvCompactTableResult::OK);
        RebootTablet(runtime, shard, sender);

        TTestPipe pipe(runtime, shard);
        TLockHandle lock(123, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);
        size_t firstDataPages = 0;
        ui64 maxPageBytes = 0;
        ui64 maxDataBytes = 0;
        auto observer = runtime.AddObserver<NSharedCache::TEvRequest>([&](auto& ev) {
            if (ev->Cookie != static_cast<ui64>(NSharedCache::ERequestTypeCookie::Transaction)
                    || ev->Get()->PageCollection->Label().TabletID() != shard) {
                return;
            }
            size_t dataPages = 0;
            ui64 dataBytes = 0;
            for (const auto& page : ev->Get()->Pages) {
                if (page.Type == NTable::NPage::EPage::DataPage && page.Size >= payloadSize) {
                    ++dataPages;
                    dataBytes += page.Size;
                    maxPageBytes = Max(maxPageBytes, page.Size);
                }
            }
            if (!firstDataPages) {
                firstDataPages = dataPages;
            }
            maxDataBytes = Max(maxDataBytes, dataBytes);
        });

        // Keys past the end of the part consume probes but no data pages. The first
        // 32767 probes cover 128 real rows, leaving 7 MiB to exercise the byte limit.
        constexpr ui32 firstRows = 128;
        constexpr ui32 missingKeys = 32767 - firstRows;
        // A different PK suffix still matches a unique prefix.
        TKeysBuilder keys(2);
        const i32 suffix = UniqueIndex ? 20 : 10;
        std::move(keys).Add(0).Add(suffix);
        for (ui32 i = 0; i < missingKeys; ++i) {
            std::move(keys).Add(rowCount + i).Add(suffix);
        }
        for (ui32 key = 1; key < rowCount; ++key) {
            std::move(keys).Add(key).Add(suffix);
        }
        auto request = lockRows.SendRequest(lock, tableId, std::move(keys).Build(), [](auto* req) {
            req->Record.AddColumnIds(2);
            req->Record.SetSkipAbsent(true);
        });
        auto result = lockRows.ExpectResult(request);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.LockedKeysSize(), rowCount);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.SkippedAbsentKeysSize(), missingKeys);
        for (ui32 i = 0; i < missingKeys; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetSkippedAbsentKeys(i), i + 1);
        }
        for (ui32 i = 0; i < rowCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetLockedKeys(i), i == 0 ? 0 : i + missingKeys);
        }
        // The last probe may also fetch the page immediately after its key.
        UNIT_ASSERT_GE(firstDataPages, firstRows);
        UNIT_ASSERT_LE(firstDataPages, firstRows + 1);
        // Later batches should be larger. Overlapping probes can charge a page
        // repeatedly, and the final probe can touch a row and both neighbours.
        UNIT_ASSERT_GT(maxDataBytes, firstDataPages * maxPageBytes);
        UNIT_ASSERT_LE(maxDataBytes, 5_MB + 3 * maxPageBytes);
    }

    Y_UNIT_TEST(LockRowsOnDroppingShardReturnsWrongShardState) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        const ui64 shard = shards.at(0);
        const TActorId shardActor = ResolveTablet(runtime, shard);
        TTestPipe pipe(runtime, shard);
        TLockHandle lock(123, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        // Pause the planned drop before the shard advances to PreOffline.
        TBlockEvents<IEventHandle> blockedProgress(runtime,
            [&](const TAutoPtr<IEventHandle>& ev) {
                return ev->GetRecipientRewrite() == shardActor &&
                    ev->GetTypeRewrite() == EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 0;
            });

        const ui64 dropTxId = AsyncDropTable(server, sender, "/Root", "table");
        runtime.WaitFor("drop reached the shard", [&]{ return blockedProgress.size() >= 1; });

        const auto requestId = lockRows.SendRequest(lock, tableId, TKeysBuilder().Add(1).Build());
        const auto result = lockRows.ExpectResult(requestId, NKikimrDataEvents::TEvLockRowsResult::STATUS_WRONG_SHARD_STATE);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.GetIssues().size(), 1);
        const auto& issue = result->Record.GetIssues(0).message();
        UNIT_ASSERT_C(issue.Contains("is in process of drop"), issue);
        UNIT_ASSERT_C(!issue.Contains("pre/offline state"), issue);

        blockedProgress.Unblock();
        WaitTxNotification(server, sender, dropTxId);
    }

    Y_UNIT_TEST(RequestCancelledOnSplit) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        // Lock key 1 by lock 1
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req1);

        // Try locking key 1 by lock 2
        auto req2 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        // Split would fail otherwise :(
        SetSplitMergePartCountLimit(&runtime, -1);

        auto makeSplitKey = [](i32 value) {
            NKikimrMiniKQL::TValue proto;
            proto.SetInt32(value);
            return proto;
        };

        auto senderSplit = runtime.AllocateEdgeActor();
        ui64 txId = AsyncSplitTable(server, senderSplit, "/Root/table", shards.at(0), makeSplitKey(3));
        WaitTxNotification(server, senderSplit, txId);

        lockRows.ExpectResult(req2, NKikimrDataEvents::TEvLockRowsResult::STATUS_OVERLOADED);
    }

    Y_UNIT_TEST(RequestCancelledOnGracefulRestart) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        // Lock key 1 by lock 1
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req1);

        // Try locking key 1 by lock 2
        auto req2 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        GracefulRestartTablet(runtime, shards.at(0), sender);

        lockRows.ExpectResult(req2, NKikimrDataEvents::TEvLockRowsResult::STATUS_OVERLOADED);
    }

    Y_UNIT_TEST(BrokenOwnerUnblocksAwaiter) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock keys 1 and 2 by lock 1
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Add(2).Build());
        lockRows.ExpectResult(req1);

        // Lock keys 2 and 3 by lock 2
        auto req2 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(2).Add(3).Build());
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "234 -> 123\n");

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (1, 101);
            )"),
            "<empty>");

        // Lock 2 must succeed when the current owner is broken
        lockRows.ExpectResult(req2);

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "");
    }

    Y_UNIT_TEST(BrokenAwaiterUnblocksAwait) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock keys 1 and 2 by lock 1
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Add(2).Build());
        lockRows.ExpectResult(req1);

        // Lock keys 3 and 2 by lock 2
        auto req2 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(3).Add(2).Build());
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "234 -> 123\n");

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (3, 101);
            )"),
            "<empty>");

        // Lock 2 must fail as soon as its lock is broken
        lockRows.ExpectResult(req2, NKikimrDataEvents::TEvLockRowsResult::STATUS_LOCKS_BROKEN);

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "");
    }

    Y_UNIT_TEST(RollbackAwaiterUnblocksAwait) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock keys 1 and 2 by lock 1
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Add(2).Build());
        lockRows.ExpectResult(req1);

        // Lock keys 3 and 2 by lock 2
        auto req2 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(3).Add(2).Build());
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "234 -> 123\n");

        // Break the second lock (it will notify the long tx service and rollback datashard changes)
        lock2.Reset();

        // Lock 2 must fail as soon as its lock is rolled back
        lockRows.ExpectResult(req2, NKikimrDataEvents::TEvLockRowsResult::STATUS_LOCKS_BROKEN);

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "");
    }

    Y_UNIT_TEST(DeadlockDetectionUnblocksAwait) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);
        auto* uploader = new NWilson::TFakeWilsonUploader();
        runtime.RegisterService(NWilson::MakeWilsonUploaderId(), runtime.Register(uploader, 0), 0);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockHandle lock3(345, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock keys 1 and 2 by lock 1
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Add(2).Build());
        lockRows.ExpectResult(req1);

        // Lock keys 2 and 3 by lock 2
        auto req2 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(2).Add(3).Build());
        lockRows.ExpectNoResult();

        // Lock keys 3 and 2 by lock 3
        auto trace = NWilson::TTraceId::NewTraceId(TWilsonTablet::TabletBasic, 4095);
        const TString traceId(static_cast<const char*>(trace.GetTraceIdPtr()), trace.GetTraceIdSize());
        auto req3 = lockRows.SendRequest(lock3, NKikimrDataEvents::PESSIMISTIC_EXCLUSIVE,
            tableId, TKeysBuilder().Add(3).Add(2).Build(), {}, std::move(trace));
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "234 -> 123\n"
            "345 -> 234\n");

        // Break the current owner
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (1, 101);
            )"),
            "<empty>");

        // Both operations should be blocked waiting for each other
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "234 -> 345\n"
            "345 -> 234\n");

        // Ask the third (yongest) operation to break the deadlock
        waitGraph.SendDeadlock(345, 234);

        // The third operation should reply with the STATUS_DEADLOCK
        lockRows.ExpectResult(req3, NKikimrDataEvents::TEvLockRowsResult::STATUS_DEADLOCK);

        // Perhaps unexpectedly the row 3 is still locked until the lock is broken or removed
        lockRows.ExpectNoResult();

        // The earlier wait for the runtime lock succeeded before the persistent lock deadlocked.
        UNIT_ASSERT(std::ranges::any_of(uploader->Spans, [&](const auto& span) {
            return span.trace_id() == traceId && span.name() == "Wait for pessimistic lock"
                && span.status().code() == NWilson::NTraceProto::Status::STATUS_CODE_ERROR
                && span.status().message() == "STATUS_DEADLOCK";
        }));

        // Reset the third lock (it will notify the long tx service and rollback datashard changes)
        lock3.Reset();

        // Finally the second operation should successfully lock all rows
        lockRows.ExpectResult(req2);

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "");
    }

    Y_UNIT_TEST(LockOverUncommittedChangeAbortsOptimisticCommit) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        // Write an uncommitted row at key 1
        TString sessionId, txId;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId, txId, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (1, 101);
                SELECT key, value FROM `/Root/table` WHERE key = 1;
            )"),
            "{ items { int32_value: 1 } items { int32_value: 101 } }");

        // Lock key 1 by lock 1
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build());
        const auto first = lockRows.ExpectResult(req1);

        // The optimistic commit must leave the pessimistic owner intact.
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId, txId, R"(SELECT 1)"),
            "ERROR: ABORTED");

        // Lock key 2 with the same lock
        auto req2 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(2).Build());
        const auto last = lockRows.ExpectResult(req2);
        UNIT_ASSERT_VALUES_EQUAL(last->Record.GetLocks(0).GetGeneration(), first->Record.GetLocks(0).GetGeneration());
        UNIT_ASSERT_VALUES_EQUAL(last->Record.GetLocks(0).GetCounter(), first->Record.GetLocks(0).GetCounter());
    }

    Y_UNIT_TEST(UncommittedChangeOverLockAbortsOptimisticCommit) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        // Lock key 1 by lock 1
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build());
        const auto first = lockRows.ExpectResult(req1);

        // Write an uncommitted row at key 1
        TString sessionId, txId;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId, txId, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (1, 101);
                SELECT key, value FROM `/Root/table` WHERE key = 1;
            )"),
            "{ items { int32_value: 1 } items { int32_value: 101 } }");

        // Lock key 2 by lock 1 (lock not broken yet)
        auto req2 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(2).Build());
        lockRows.ExpectResult(req2);

        // The optimistic commit must leave the pessimistic owner intact.
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId, txId, R"(SELECT 1)"),
            "ERROR: ABORTED");

        // Lock key 3 with the same lock
        auto req3 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(3).Build());
        const auto last = lockRows.ExpectResult(req3);
        UNIT_ASSERT_VALUES_EQUAL(last->Record.GetLocks(0).GetGeneration(), first->Record.GetLocks(0).GetGeneration());
        UNIT_ASSERT_VALUES_EQUAL(last->Record.GetLocks(0).GetCounter(), first->Record.GetLocks(0).GetCounter());
    }

    Y_UNIT_TEST(ExplicitCancellation) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockHandle lock3(345, runtime.GetActorSystem(0));
        TLockHandle lock4(456, runtime.GetActorSystem(0));
        TLockHandle lock5(567, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock key 1 by lock 1
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req1);

        // Lock key 1 by lock 2
        auto req2 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        // Lock key 1 by lock 3
        auto req3 = lockRows.SendRequest(lock3, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        // Lock key 1 by lock 4
        auto req4 = lockRows.SendRequest(lock4, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        // Lock key 1 by lock 5
        auto req5 = lockRows.SendRequest(lock5, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        // We must have a chain of 4 awaiters now
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "234 -> 123\n"
            "345 -> 234\n"
            "456 -> 345\n"
            "567 -> 456\n");

        // Cancel the current runtime lock owner, the next one must become the head
        lockRows.SendCancel(req2);
        lockRows.ExpectNoResult();

        // We must have a chain of 3 awaiters now
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "345 -> 123\n"
            "456 -> 345\n"
            "567 -> 456\n");

        // Cancel the middle of the chain
        lockRows.SendCancel(req4);
        lockRows.ExpectNoResult();

        // We must have a chain of 2 awaiters now
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "345 -> 123\n"
            "567 -> 345\n");

        // Cancel the end of the chain
        lockRows.SendCancel(req5);
        lockRows.ExpectNoResult();

        // We must have a simple awaiter now
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "345 -> 123\n");

        // Drop the first lock, then lock 3 must succeed
        lock1.Reset();
        lockRows.ExpectResult(req3);
    }

    Y_UNIT_TEST(PessimisticLockWaitTrace) {
        TPortManager pm;
        auto [runtime, server, sender] = TestCreateServer(pm);
        UNIT_ASSERT_VALUES_EQUAL(KqpSchemeExec(runtime,
            "CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));"), "SUCCESS");
        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        auto* uploader = new NWilson::TFakeWilsonUploader();
        runtime.RegisterService(NWilson::MakeWilsonUploaderId(), runtime.Register(uploader, 0), 0);
        TTestPipe pipe(runtime, shards.at(0));
        TLockRowsHelper lockRows(runtime, pipe);
        TWaitGraphInterceptor waitGraph(runtime);
        THashMap<ui64, TString> traceIds;
        auto send = [&](const TLockHandle& lock) {
            auto trace = NWilson::TTraceId::NewTraceId(TWilsonTablet::TabletBasic, 4095);
            TString id(static_cast<const char*>(trace.GetTraceIdPtr()), trace.GetTraceIdSize());
            const auto requestId = lockRows.SendRequest(lock, NKikimrDataEvents::PESSIMISTIC_EXCLUSIVE,
                tableId, TKeysBuilder().Add(1).Build(), {}, std::move(trace));
            traceIds.emplace(requestId, std::move(id));
            return requestId;
        };

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockHandle lock3(345, runtime.GetActorSystem(0));
        TLockHandle lock4(456, runtime.GetActorSystem(0));
        const auto req1 = send(lock1);
        lockRows.ExpectResult(req1);
        const auto req2 = send(lock2);
        lockRows.ExpectNoResult();
        const auto req3 = send(lock3);
        lockRows.ExpectNoResult();
        const auto req4 = send(lock4);
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(waitGraph.ToString(), "234 -> 123\n345 -> 234\n456 -> 345\n");

        auto finishedWaits = [&](ui64 requestId) {
            const auto& id = traceIds.at(requestId);
            return std::count_if(uploader->Spans.begin(), uploader->Spans.end(), [&](const auto& span) {
                return span.trace_id() == id && span.name() == "Wait for pessimistic lock";
            });
        };

        // Changing the predecessor must not end the last request's runtime wait.
        lockRows.SendCancel(req3);
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(waitGraph.ToString(), "234 -> 123\n456 -> 234\n");
        UNIT_ASSERT_VALUES_EQUAL(finishedWaits(req3), 1);
        UNIT_ASSERT_VALUES_EQUAL(finishedWaits(req4), 0);

        // Once lock2 owns the row, lock4 starts a separate persistent wait.
        lock1.Reset();
        lockRows.ExpectResult(req2);
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(waitGraph.ToString(), "456 -> 234\n");
        UNIT_ASSERT_VALUES_EQUAL(finishedWaits(req4), 1);
        lock2.Reset();
        lockRows.ExpectResult(req4);
        runtime.SimulateSleep(TDuration::MilliSeconds(1));

        UNIT_ASSERT(uploader->BuildTraceTrees());
        auto checkWaits = [&](ui64 requestId, size_t count) {
            auto& trace = uploader->Traces.at(traceIds.at(requestId));
            auto parent = trace.Root.FindOne("Datashard.LockRows");
            UNIT_ASSERT_C(parent, trace.ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(parent->get().FindAll("Wait for pessimistic lock").size(), count, trace.ToString());
        };
        checkWaits(req1, 0); // Free key.
        checkWaits(req2, 1); // Persistent wait.
        checkWaits(req3, 1); // Cancelled runtime wait.
        checkWaits(req4, 2); // One runtime wait across both predecessors, then a persistent wait.
    }

    Y_UNIT_TEST(ImplicitCancellation) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TTestPipe pipe2(runtime, shards.at(0));
        TLockRowsHelper lockRows2(runtime, pipe2);

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockHandle lock3(345, runtime.GetActorSystem(0));
        TLockHandle lock4(456, runtime.GetActorSystem(0));
        TLockHandle lock5(567, runtime.GetActorSystem(0));

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock key 1 by lock 1
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req1);

        // Lock key 1 by lock 2
        lockRows2.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows2.ExpectNoResult();

        // Lock key 1 by lock 3
        lockRows.SendRequest(lock3, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        // Lock key 1 by lock 4
        lockRows2.SendRequest(lock4, tableId, TKeysBuilder().Add(1).Build());
        lockRows2.ExpectNoResult();

        // Lock key 1 by lock 5
        lockRows.SendRequest(lock5, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        // We must have a chain of 4 awaiters now
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "234 -> 123\n"
            "345 -> 234\n"
            "456 -> 345\n"
            "567 -> 456\n");

        // Close the second pipe, it must cancel requests 2 and 4
        pipe2.Close();
        lockRows2.ExpectNoResult();

        // We must have 2 awaiters left
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "345 -> 123\n"
            "567 -> 345\n");

        // Reopen the first pipe, it must cancel requests 3 and 5
        pipe.Reopen();
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(waitGraph.ToString(), "");

        // The key 1 must still be locked, and lock attempts must be retriable
        lockRows.SendRequest(lock3, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        // We must have an awaiter
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "345 -> 123\n");
    }

    Y_UNIT_TEST(NoSameKeyChainDeadlock) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockHandle lock3(345, runtime.GetActorSystem(0));

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock key 1 by lock 1
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req1);

        // Lock key 1 by lock 2 (it will start waiting for lock 1)
        auto req2 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        // Lock key 1 by lock 3 (it will start waiting for lock 2)
        auto req3 = lockRows.SendRequest(lock3, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "234 -> 123\n"
            "345 -> 234\n");

        // Lock key 1 by lock 2 again (e.g. a concurrent request)
        // It must jump the queue at the currently waiting lock, and not
        // self-deadlock waiting for lock 3 which is waiting for lock 2.
        auto req4 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        // Lock key 1 by lock 3 again
        // This must be enqueued after req3
        auto req5 = lockRows.SendRequest(lock3, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "234 -> 123\n"
            "345 -> 234\n");

        // Cancel req3, the wait graph must still have the 345 -> 234 edge
        lockRows.SendCancel(req3);
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "234 -> 123\n"
            "345 -> 234\n");

        // Remove lock 1, requests 2 and 4 must succeed in that order
        lock1.Reset();
        lockRows.ExpectResult(req2);
        lockRows.ExpectResult(req4);

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "345 -> 234\n");

        // Finally remove lock 2, it must unblock req5
        lock2.Reset();
        lockRows.ExpectResult(req5);
    }

    Y_UNIT_TEST(RuntimeLockChainRemoval) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));
        TLockRowsHelper lockRows(runtime, pipe);
        TWaitGraphInterceptor waitGraph(runtime);

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockHandle lock3(345, runtime.GetActorSystem(0));

        // Lock key 1 by lock 1, this will be used as a blocker for requests
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req1);

        // Send multiple requests to lock key 1 by lock 2
        auto req2 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        auto req3 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        auto req4 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        // Waiting edge from 234 to 123 should have been added once
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(true),
            "234 -> 123 (2)\n");

        // Lock key 1 by lock 3, it will be further blocked
        auto req5 = lockRows.SendRequest(lock3, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(true),
            "234 -> 123 (2)\n"
            "345 -> 234 (3)\n");

        // Cancel req3 (middle of the chain)
        // We expect wait graph not to change in any way
        lockRows.SendCancel(req3);
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(true),
            "234 -> 123 (2)\n"
            "345 -> 234 (3)\n");

        // Add a new tail for lock 2 requests
        // We expect wait graph not to change in any way
        auto req6 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(true),
            "234 -> 123 (2)\n"
            "345 -> 234 (3)\n");

        // Cancel req2 (current head of the chain)
        // Since req4 has its predecessor changed it will wake up and add a replacement 234 -> 123 edge
        lockRows.SendCancel(req2);
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(true),
            "234 -> 123 (4)\n"
            "345 -> 234 (3)\n");

        // Cancel req6 (current tail of the chain)
        // We expect wait graph not to change since req5 predecessor didn't change
        lockRows.SendCancel(req6);
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(true),
            "234 -> 123 (4)\n"
            "345 -> 234 (3)\n");

        // Finally cancel req4
        // We expect req5 to wake up and change wait edge to 345 -> 123
        lockRows.SendCancel(req4);
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(true),
            "345 -> 123 (5)\n");

        Y_UNUSED(req5);
    }

    Y_UNIT_TEST(BadRequests) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock key 1 by lock 1, this will be used as a blocker for requests
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build());
        auto res1 = lockRows.ExpectResult(req1);

        // Lock key 1 by lock2, this will be enqueued as an awaiter
        auto req2 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "234 -> 123\n");

        // Try using duplicate request id, request must fail once, along with the original
        lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build(), [&](auto* req) {
            req->Record.SetRequestId(req2);
        });
        lockRows.ExpectResult(req2, NKikimrDataEvents::TEvLockRowsResult::STATUS_BAD_REQUEST);
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(waitGraph.ToString(), "");

        // Using optimistic lock mode is unsupported
        ui64 req4 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build(), [&](auto* req) {
            req->Record.SetLockMode(NKikimrDataEvents::OPTIMISTIC);
        });
        lockRows.ExpectResult(req4, NKikimrDataEvents::TEvLockRowsResult::STATUS_BAD_REQUEST);

        // Alter table, adding a column
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                ALTER TABLE `/Root/table` ADD COLUMN value2 int;
            )"),
            "SUCCESS");

        // Using an outdated tableId should fail
        ui64 req5 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req5, NKikimrDataEvents::TEvLockRowsResult::STATUS_SCHEME_CHANGED);

        // Using an updated tableId should succeed
        // Note that alter has broken lock 1 and key will be locked by lock 2
        tableId = ResolveTableId(server, sender, "/Root/table");
        ui64 req6 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req6);
        UNIT_ASSERT_VALUES_EQUAL(waitGraph.ToString(), "");

        // Try locking key 1 by lock 1, specifying a previously returned existing locks
        ui64 req7 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build(), [&](auto* req) {
            *req->Record.MutableExistingLocks() = res1->Record.GetLocks();
        });
        lockRows.ExpectResult(req7, NKikimrDataEvents::TEvLockRowsResult::STATUS_LOCKS_BROKEN);
    }

    Y_UNIT_TEST(SharedLockThenUpgradeToExclusive) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TLockHandle lock1(123, runtime.GetActorSystem(0));

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock key 1 by lock 1 in shared mode
        auto req1 = lockRows.SendRequest(lock1, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req1);

        // Lock key 1 by lock 1 in exclusive mode
        auto req2 = lockRows.SendRequest(lock1, NKikimrDataEvents::PESSIMISTIC_EXCLUSIVE, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req2);
    }

    Y_UNIT_TEST(MultipleSharedLocksThenUpgradeToExclusive) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockHandle lock3(345, runtime.GetActorSystem(0));

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock key 1 by lock 1 in shared mode
        auto req1 = lockRows.SendRequest(lock1, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req1);

        // Lock key 1 by lock 2 in shared mode
        auto req2 = lockRows.SendRequest(lock2, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req2);

        // Lock key 1 by lock 3 in shared mode
        auto req3 = lockRows.SendRequest(lock3, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req3);

        // Lock key 1 by lock 1 in exclusive mode
        auto req4 = lockRows.SendRequest(lock1, NKikimrDataEvents::PESSIMISTIC_EXCLUSIVE, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "123 -> 345\n");

        // Remove lock 3, req4 should switch to waiting for lock 2
        lock3.Reset();
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "123 -> 234\n");

        // Remove lock 2, req4 should succeed and upgrade shared lock to exclusive
        lock2.Reset();
        lockRows.ExpectResult(req4);
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "");
    }

    Y_UNIT_TEST(MultipleLockModes) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockHandle lock3(345, runtime.GetActorSystem(0));

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock key 1 by lock 1 in key shared mode
        auto req1 = lockRows.SendRequest(lock1, NKikimrDataEvents::PESSIMISTIC_SHARED_KEY, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req1);

        // Lock key 1 by lock 2 in no key exclusive mode
        auto req2 = lockRows.SendRequest(lock2, NKikimrDataEvents::PESSIMISTIC_EXCLUSIVE_NO_KEY, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req2);

        // Lock key 1 by lock 3 in exclusive mode
        auto req3 = lockRows.SendRequest(lock3, NKikimrDataEvents::PESSIMISTIC_EXCLUSIVE, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "345 -> 234\n");

        // Remove lock 2, req3 should switch to waiting for lock 1
        lock2.Reset();
        lockRows.ExpectNoResult();
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "345 -> 123\n");

        // Remove lock 1, req3 should successfully lock key 1
        lock1.Reset();
        lockRows.ExpectResult(req3);

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "");
    }

    Y_UNIT_TEST(DistributedDeadlock) {
        TPortManager pm;

        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false).SetNodeCount(4);
        auto [runtime, server, sender] = TestCreateServer(pm, serverSettings);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        THashSet<ui32> shardNodeIds;
        for (ui64 shard : shards) {
            ui32 nodeId = ResolveTablet(runtime, shard).NodeId();
            Cerr << "shard: " << shard << " nodeId: " << nodeId << Endl;
            shardNodeIds.insert(nodeId);
        }

        TTestPipe pipe1(runtime, shards.at(0));
        TLockRowsHelper lockRows1(runtime, pipe1);
        TTestPipe pipe2(runtime, shards.at(1));
        TLockRowsHelper lockRows2(runtime, pipe2);

        // Choose lock nodes that are distinct from nodes with table shards.
        TVector<size_t> lockNodeIdxs;
        for (size_t i = 0; i < runtime.GetNodeCount(); ++i) {
            if (!shardNodeIds.contains(runtime.GetNodeId(i))) {
                lockNodeIdxs.push_back(i);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(lockNodeIdxs.size(), 2u);

        TLockHandle lock1(123, runtime.GetActorSystem(lockNodeIdxs[0]), TInstant::Seconds(123456));
        TLockHandle lock2(234, runtime.GetActorSystem(lockNodeIdxs[1]), TInstant::Seconds(234567));

        TWaitGraphInterceptor waitGraph(runtime, /*suppressEvents=*/false);

        // Lock key 1 by lock 1
        auto req1 = lockRows1.SendRequest(lock1, tableId, TKeysBuilder().Add(1).Build());
        lockRows1.ExpectResult(req1);

        // Lock key 11 by lock 2
        auto req2 = lockRows2.SendRequest(lock2, tableId, TKeysBuilder().Add(11).Build());
        lockRows2.ExpectResult(req2);

        // Try locking key 1 by lock 2
        auto req3 = lockRows1.SendRequest(lock2, tableId, TKeysBuilder().Add(1).Build());
        lockRows1.ExpectNoResult();

        // Try locking key 11 by lock 1
        auto req4 = lockRows2.SendRequest(lock1, tableId, TKeysBuilder().Add(11).Build());
        lockRows2.ExpectNoResult();

        // LongTxService should break the deadlock, aborting the request belonging to the youngest lock.
        lockRows1.ExpectResult(req3, NKikimrDataEvents::TEvLockRowsResult::STATUS_DEADLOCK);
        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "123 -> 234\n");

        runtime.SimulateSleep(TDuration::Seconds(1));
        for (size_t nodeIdx = 0; nodeIdx < runtime.GetNodeCount(); ++nodeIdx) {
            // Check that the wait edges are instantiated in the LongTxService on all nodes.
            UNIT_ASSERT_VALUES_EQUAL_C(
                GetWaitGraphStr(runtime, nodeIdx),
                "123 -> 234\n",
                "with nodeIdx: " << nodeIdx);
        }

        // Perhaps unexpectedly row 11 is still locked until the lock is broken or removed
        lockRows2.ExpectNoResult();

        // Reset the second lock (it will notify the long tx service and rollback datashard changes)
        lock2.Reset();

        // Finally req4 should succeed
        lockRows2.ExpectResult(req4);

        UNIT_ASSERT_VALUES_EQUAL(
            waitGraph.ToString(),
            "");
    }

    Y_UNIT_TEST(MultipleSharedLocksCleanupBottomUp) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockHandle lock3(345, runtime.GetActorSystem(0));

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock key 1 by lock 1 in shared mode
        auto req1 = lockRows.SendRequest(lock1, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req1);

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 1u);

        // Lock key 1 by lock 2 in shared mode
        auto req2 = lockRows.SendRequest(lock2, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req2);

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 2u);

        // Lock key 1 by lock 3 in shared mode
        auto req3 = lockRows.SendRequest(lock3, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req3);

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 3u);

        // Removing lock 1 should rollback its changes, making MultiTxId for locks [1..2] redundant which is also removed
        lock1.Reset();
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 1u);

        // Removing lock 2 should cause MultiTxId for locks [2..3] to become an alias for lock 3
        lock2.Reset();
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 1u);

        // Removing lock 3 should cause the last MultiTxId cleanup, leaving none
        lock3.Reset();
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 0u);
    }

    Y_UNIT_TEST(MultipleSharedLocksCleanupTopDown) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockHandle lock3(345, runtime.GetActorSystem(0));
        TLockHandle lock4(456, runtime.GetActorSystem(0));

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock key 1 by lock 1 in shared mode
        auto req1 = lockRows.SendRequest(lock1, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req1);

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 1u);

        // Lock key 1 by lock 2 in shared mode
        auto req2 = lockRows.SendRequest(lock2, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req2);

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 2u);

        // Lock key 1 by lock 3 in shared mode
        auto req3 = lockRows.SendRequest(lock3, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req3);

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 3u);

        // Lock key 1 by lock 4 in shared mode
        auto req4 = lockRows.SendRequest(lock4, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(1).Build());
        lockRows.ExpectResult(req4);

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 4u);

        // Removing lock 4 shouldn't change anything, because MultiTxId for locks [1..4] has non-zero locked rows
        lock4.Reset();
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 4u);

        // Removing lock 3 should cleanup MultiTxId for locks [1..3] and relink MultiTxId [1..4] to [1..2]
        lock3.Reset();
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 3u);

        // Removing lock 2 makes MultiTxId [1..2] to be a redundant alias for lock 1, which is removed
        lock2.Reset();
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 2u);

        // Finally removing lock 1 will cause a lock 1 rollback and removal of corresponding MultiTxId
        lock1.Reset();
        lockRows.ExpectNoResult();

        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 0u);
    }

    Y_UNIT_TEST(MultipleSharedLocksLayers) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockHandle lock3(345, runtime.GetActorSystem(0));
        TLockHandle lock4(456, runtime.GetActorSystem(0));

        TWaitGraphInterceptor waitGraph(runtime);

        // Lock keys 1..4 by lock 1 in shared mode
        auto req1 = lockRows.SendRequest(lock1, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(1).Add(2).Add(3).Add(4).Build());
        lockRows.ExpectResult(req1);

        // Uncommitted:
        // * lock 1
        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 1u);

        // Lock keys 2..5 by lock 2 in shared mode
        auto req2 = lockRows.SendRequest(lock2, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(2).Add(3).Add(4).Add(5).Build());
        lockRows.ExpectResult(req2);

        // Uncommitted:
        // * lock 1
        // * lock 2
        // * multi[1, 2]
        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 3u);

        // Lock keys 3..6 by lock 3 in shared mode
        auto req3 = lockRows.SendRequest(lock3, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(3).Add(4).Add(5).Add(6).Build());
        lockRows.ExpectResult(req3);

        // Uncommitted:
        // * lock 1
        // * lock 2
        // * lock 3
        // * multi[1, 2]
        // * multi[multi[1, 2], 3]
        // * multi[2, 3]
        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 6u);

        // Lock keys 4..7 by lock 4 in shared mode
        auto req4 = lockRows.SendRequest(lock4, NKikimrDataEvents::PESSIMISTIC_SHARED, tableId, TKeysBuilder().Add(4).Add(5).Add(6).Add(7).Build());
        lockRows.ExpectResult(req4);

        // Uncommitted:
        // * lock 1
        // * lock 2
        // * lock 3
        // * lock 4
        // * multi[1, 2]
        // * multi[multi[1, 2], 3]
        // * multi[multi[multi[1, 2], 3], 4]
        // * multi[2, 3] (LockedRowsCount == 0)
        // * multi[multi[2, 3], 4]
        // * multi[3, 4]
        // Rows and corresponding locks:
        // * key1: lock 1
        // * key2: multi[1..2]
        // * key3: multi[1..3]
        // * key4: multi[1..4]
        // * key5: multi[2..4]
        // * key6: multi[3..4]
        // * key7: lock 4
        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 10u);

        // Removing lock 1 will not remove any MultiTxIds, because all of them are used by at least 1 row
        lock1.Reset();
        lockRows.ExpectNoResult();

        // Uncommitted:
        // * lock 2
        // * lock 3
        // * lock 4
        // * multi[2]
        // * multi[multi[2], 3]
        // * multi[multi[multi[2], 3], 4]
        // * multi[2, 3] (LockedRowsCount == 0)
        // * multi[multi[2, 3], 4]
        // * multi[3, 4]
        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 9u);

        // Removing lock 2 will also remove MultiTxId which used to combine lock 1 and 2 and collapse multi[2, 3]
        lock2.Reset();
        lockRows.ExpectNoResult();

        // Uncommitted:
        // * lock 3
        // * lock 4
        // * multi[3]
        // * multi[multi[3], 4]
        // * multi[3, 4]
        // * multi[3, 4]
        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 6u);

        // Removing lock 3 will also remove MultiTxIds which only had lock 3 left
        lock3.Reset();
        lockRows.ExpectNoResult();

        // Uncommitted:
        // * lock 4
        // * multi[4]
        // * multi[4]
        // * multi[4]
        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 4u);

        // Removing lock 4 will cleanup all remaining locks
        lock4.Reset();
        lockRows.ExpectNoResult();

        // Uncommitted: none left
        UNIT_ASSERT_VALUES_EQUAL(pipe.GetOpenTxs(tableId).size(), 0u);
    }

    Y_UNIT_TEST_TWIN(UniqueIndexBasic, OnAdd) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetNodeCount(1)
            .SetUseRealThreads(false);
        serverSettings.FeatureFlags.SetEnableAddUniqueIndex(true);
        serverSettings.FeatureFlags.SetEnableOnlineAddUniqueIndex(true);
        auto [runtime, server, sender] = TestCreateServer(pm, serverSettings);

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);

        if (OnAdd) {
            UNIT_ASSERT_VALUES_EQUAL(
                KqpSchemeExec(runtime, R"(
                    CREATE TABLE `/Root/table` (uniq int, pk int, PRIMARY KEY (uniq, pk));
                )"),
                "SUCCESS");
            UNIT_ASSERT_VALUES_EQUAL(
                KqpSchemeExec(runtime, R"(
                    ALTER TABLE `/Root/table` ADD INDEX idx GLOBAL UNIQUE ON (uniq);
                )", "/Root"),
                "SUCCESS");
        } else {
            UNIT_ASSERT_VALUES_EQUAL(
                KqpSchemeExec(runtime, R"(
                    CREATE TABLE `/Root/table` (uniq int, pk int, PRIMARY KEY (uniq, pk), INDEX idx GLOBAL UNIQUE ON (uniq));
                )"),
                "SUCCESS");
        }

        const auto tableId = ResolveTableId(server, sender, "/Root/table/idx/indexImplTable");
        const auto shards = GetTableShards(server, sender, "/Root/table/idx/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        auto sendRequestWithUniq = [&](const TLockHandle& lock, TSerializedCellMatrix keys) {
            return lockRows.SendRequest(lock, tableId, keys, [&](auto* req) {
                req->Record.AddColumnIds(2);
            });
        };

        // Unique indexes should have UniqueIndexKeySize = number of unique key columns

        // Lock (1, 1) by lock 1
        auto req1 = sendRequestWithUniq(lock1, TKeysBuilder(2).Add(1).Add(1).Build());
        lockRows.ExpectResult(req1);

        // Try locking (1, 2) by lock 2 - should conflict
        auto req2 = sendRequestWithUniq(lock2, TKeysBuilder(2).Add(1).Add(2).Build());
        lockRows.ExpectNoResult();

        // Try locking (1, 2) by lock 1 - should be OK, the same lock is already taken
        auto req3 = sendRequestWithUniq(lock1, TKeysBuilder(2).Add(1).Add(1).Build());
        lockRows.ExpectResult(req3);

        // Try waiting for lock 2 some more
        lockRows.ExpectNoResult();

        // Destroy lock 1 handle, it must rollback all changes
        lock1.Reset();

        // Try waiting for lock 2 result now
        lockRows.ExpectResult(req2);
    }

    Y_UNIT_TEST(UniqueIndexNulls) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (uniq int, pk int, PRIMARY KEY (uniq, pk), INDEX idx GLOBAL UNIQUE ON (uniq));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table/idx/indexImplTable");
        const auto shards = GetTableShards(server, sender, "/Root/table/idx/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        auto sendRequestWithUniq = [&](const TLockHandle& lock, TSerializedCellMatrix keys) {
            return lockRows.SendRequest(lock, tableId, keys, [&](auto* req) {
                req->Record.AddColumnIds(2);
            });
        };

        // Lock (null, 1) by lock 1
        auto req1 = sendRequestWithUniq(lock1, TKeysBuilder(2).AddNull().Add(1).Build());
        lockRows.ExpectResult(req1);

        // Try locking (null, 2) by lock 2 - should not conflict
        auto req2 = sendRequestWithUniq(lock2, TKeysBuilder(2).AddNull().Add(2).Build());
        lockRows.ExpectResult(req2);
    }

    Y_UNIT_TEST(UniqueIndexLockOverUncommittedAbortsOptimisticCommit) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (uniq int, pk int, PRIMARY KEY (uniq, pk), INDEX idx GLOBAL UNIQUE ON (uniq));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table/idx/indexImplTable");
        const auto shards = GetTableShards(server, sender, "/Root/table/idx/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        auto sendRequestWithUniq = [&](const TLockHandle& lock, TSerializedCellMatrix keys) {
            return lockRows.SendRequest(lock, tableId, keys, [&](auto* req) {
                req->Record.AddColumnIds(2);
            });
        };

        // Write an uncommitted row (1, 101)
        TString sessionId, txId;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId, txId, R"(
                UPSERT INTO `/Root/table` (uniq, pk) VALUES (1, 101);
                SELECT uniq, pk FROM `/Root/table` WHERE uniq = 1;
            )"),
            "{ items { int32_value: 1 } items { int32_value: 101 } }");

        // Lock (1, 1) by lock 1
        auto req1 = sendRequestWithUniq(lock1, TKeysBuilder(2).Add(1).Add(1).Build());
        const auto first = lockRows.ExpectResult(req1);

        // The optimistic commit must leave the pessimistic owner intact.
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId, txId, R"(SELECT 1)"),
            "ERROR: ABORTED");

        // Lock (2, 1) with the same lock
        auto req2 = sendRequestWithUniq(lock1, TKeysBuilder(2).Add(2).Add(1).Build());
        const auto last = lockRows.ExpectResult(req2);
        UNIT_ASSERT_VALUES_EQUAL(last->Record.GetLocks(0).GetGeneration(), first->Record.GetLocks(0).GetGeneration());
        UNIT_ASSERT_VALUES_EQUAL(last->Record.GetLocks(0).GetCounter(), first->Record.GetLocks(0).GetCounter());
    }

    Y_UNIT_TEST(UniqueIndexUncommittedOverLockAbortsOptimisticCommit) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (uniq int, pk int, PRIMARY KEY (uniq, pk), INDEX idx GLOBAL UNIQUE ON (uniq));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table/idx/indexImplTable");
        const auto shards = GetTableShards(server, sender, "/Root/table/idx/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        auto sendRequestWithUniq = [&](const TLockHandle& lock, TSerializedCellMatrix keys) {
            return lockRows.SendRequest(lock, tableId, keys, [&](auto* req) {
                req->Record.AddColumnIds(2);
            });
        };

        // Lock (1, 1) by lock 1
        auto req1 = sendRequestWithUniq(lock1, TKeysBuilder(2).Add(1).Add(1).Build());
        const auto first = lockRows.ExpectResult(req1);

        // Write an uncommitted row (1, 101)
        TString sessionId, txId;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId, txId, R"(
                UPSERT INTO `/Root/table` (uniq, pk) VALUES (1, 101);
                SELECT uniq, pk FROM `/Root/table` WHERE uniq = 1;
            )"),
            "{ items { int32_value: 1 } items { int32_value: 101 } }");

        // Lock (2, 1) by lock 1 (lock not broken yet)
        auto req2 = sendRequestWithUniq(lock1, TKeysBuilder(2).Add(2).Add(1).Build());
        lockRows.ExpectResult(req2);

        // The optimistic commit must leave the pessimistic owner intact.
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId, txId, R"(SELECT 1)"),
            "ERROR: ABORTED");

        // Lock (3, 1) with the same lock
        auto req3 = sendRequestWithUniq(lock1, TKeysBuilder(2).Add(3).Add(1).Build());
        const auto last = lockRows.ExpectResult(req3);
        UNIT_ASSERT_VALUES_EQUAL(last->Record.GetLocks(0).GetGeneration(), first->Record.GetLocks(0).GetGeneration());
        UNIT_ASSERT_VALUES_EQUAL(last->Record.GetLocks(0).GetCounter(), first->Record.GetLocks(0).GetCounter());
    }

    Y_UNIT_TEST(RandomizedDeadlockDetection) {
        // Run several concurrent "transactions", each of them doing a few locking "rounds",
        // with some idle timeout between them.
        //
        // Each round involves sending TEvLockRows requests to several random shards,
        // each of them locking a few random rows. To successfully complete, a transaction
        // must complete all rounds successfully, otherwise it is cancelled.
        //
        // The test checks that deadlocks are promptly detected and broken, and the system
        // as a whole makes sufficient progress.

        const ui64 RNG_SEED = 42;
        const size_t NODE_COUNT = 5;
        const size_t SHARD_COUNT = 10;
        const size_t ROW_COUNT = 1000;
        const size_t MAX_LOCKED_ROWS_PER_SHARD = ROW_COUNT / SHARD_COUNT / 10;
        const size_t IN_FLIGHT_TXS = 10;
        const size_t MIN_ROUNDS_PER_TX = 2;
        const size_t MAX_ROUNDS_PER_TX = 3;
        const ui64 MAX_IDLE_MS_BETWEEN_ROUNDS = 50;
        const size_t REQUIRED_SUCCESSFUL_TXS = 300;
        const size_t MAX_LOOP_ITERS = 5000;
        const size_t MAX_TABLETS_REBOOTED_AT_ONCE = 3;
        const size_t AVG_ROUNDS_BETWEEN_REBOOTS = 500;

        UNIT_ASSERT_VALUES_EQUAL(ROW_COUNT % SHARD_COUNT, 0);

        TPortManager pm;

        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false).SetNodeCount(NODE_COUNT);
        auto [runtime, server, sender] = TestCreateServer(pm, serverSettings);

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_INFO);

        {
            // Create and populate the table.
            TStringBuilder createQ;
            createQ << "CREATE TABLE `/Root/table` (key Int32, value Int32, PRIMARY KEY (key))"
                << " WITH (PARTITION_AT_KEYS = (";
            for (size_t iShard = 1; iShard < SHARD_COUNT; ++iShard) {
                if (iShard > 1) {
                    createQ << ", ";
                }
                createQ << iShard * (ROW_COUNT / SHARD_COUNT);
            }
            createQ << "))";
            UNIT_ASSERT_VALUES_EQUAL(KqpSchemeExec(runtime, createQ), "SUCCESS");

            TStringBuilder upsertQ;
            upsertQ << "UPSERT INTO `/Root/table` (key, value) VALUES ";
            for (size_t i = 0; i < ROW_COUNT; ++i) {
                if (i > 0) {
                    upsertQ << ", ";
                }
                upsertQ << "(" << i << ", " << i << ")";
            }
            UNIT_ASSERT_VALUES_EQUAL(KqpSimpleExec(runtime, upsertQ), "<empty>");
        }

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), SHARD_COUNT);

        ui64 nextLockId = 1;
        TFastRng64 rng(RNG_SEED);

        struct TMockTx {
            const size_t NodeIdx;

            TActorId EdgeActor;
            TLockHandle Lock;

            THashMap<ui64, TVector<int>> ShardToRows;
            ui64 NextRequestId = 1;
            THashMap<ui64, ui64> ReqIdToShardId;
            THashMap<ui64, TMonotonic> ShardToRetryAt;

            const size_t MaxRounds;
            size_t CompletedRounds = 0;
            TMonotonic StartNextRoundAt;

            explicit TMockTx(size_t nodeIdx, size_t maxRounds)
                : NodeIdx(nodeIdx), MaxRounds(maxRounds)
            {}
        };

        TVector<NEvents::TDataEvents::TEvLockRowsResult::TPtr> arrivedResults;
        auto observer = runtime.AddObserver<NEvents::TDataEvents::TEvLockRowsResult>(
            [&](auto& ev) {
                arrivedResults.push_back(std::move(ev));
            });

        TVector<TEvPipeCache::TEvDeliveryProblem::TPtr> deliveryProblems;
        auto deliveryProblemObserver = runtime.AddObserver<TEvPipeCache::TEvDeliveryProblem>(
            [&](auto& ev) {
                deliveryProblems.push_back(std::move(ev));
            });

        auto pickRows = [&]() -> THashMap<size_t, TVector<int>> {
            THashMap<size_t, TVector<int>> res;

            TVector<size_t> shards(SHARD_COUNT);
            std::iota(shards.begin(), shards.end(), 0);
            Shuffle(shards.begin(), shards.end(), rng);
            shards.resize(rng.Uniform(1, SHARD_COUNT + 1));

            for (size_t iShard : shards) {
                const size_t rowsPerShard = ROW_COUNT / SHARD_COUNT;
                TVector<int> values(rowsPerShard);
                std::iota(values.begin(), values.end(), rowsPerShard * iShard);
                Shuffle(values.begin(), values.end(), rng);
                values.resize(rng.Uniform(1, MAX_LOCKED_ROWS_PER_SHARD + 1));
                res[iShard] = std::move(values);
            }

            return res;
        };

        THashMap<TActorId, TMockTx> actorToTxState;
        size_t successfulTxs = 0;
        size_t failedTxs = 0;
        size_t rebootRounds = 0;
        TMap<NKikimrDataEvents::TEvLockRowsResult_EStatus, size_t> responseStatusStats;

        size_t loopIter = 0;
        for (; loopIter < MAX_LOOP_ITERS; ++loopIter) {
            // start new transactions
            while (actorToTxState.size() < IN_FLIGHT_TXS && successfulTxs < REQUIRED_SUCCESSFUL_TXS) {
                const size_t nodeIdx = rng.Uniform(NODE_COUNT);
                TMockTx tx(nodeIdx, rng.Uniform(MIN_ROUNDS_PER_TX, MAX_ROUNDS_PER_TX + 1));
                tx.EdgeActor = runtime.AllocateEdgeActor(nodeIdx);
                ui64 lockId = nextLockId++;
                tx.Lock = TLockHandle(lockId, runtime.GetActorSystem(nodeIdx), runtime.GetCurrentTime());
                tx.StartNextRoundAt = runtime.GetCurrentMonotonicTime()
                    + TDuration::MilliSeconds(rng.Uniform(MAX_IDLE_MS_BETWEEN_ROUNDS + 1));
                auto actorId = tx.EdgeActor;
                actorToTxState.emplace(actorId, std::move(tx));
            }

            if (actorToTxState.empty()) {
                break;
            }

            auto sendRequest = [&](TMockTx& tx, ui64 shardId, const TVector<int>& rows) {
                ui64 requestId = tx.NextRequestId++;

                Cerr << "TX " << tx.Lock.GetLockId()
                    << " sending request to shard: " << shardId
                    << ", request id: " << requestId << Endl;

                TVector<TCell> cells;
                for (int row : rows) {
                    cells.push_back(TCell::Make(row));
                }
                TSerializedCellMatrix matrix(cells, cells.size(), 1);

                auto req = std::make_unique<NEvents::TDataEvents::TEvLockRows>(requestId);
                req->Record.SetLockId(tx.Lock.GetLockId());
                req->Record.SetLockNodeId(runtime.GetNodeId(tx.NodeIdx));
                req->Record.SetLockMode(NKikimrDataEvents::PESSIMISTIC_EXCLUSIVE);
                req->SetTableId(tableId);
                req->Record.AddColumnIds(1);
                req->Record.SetPayloadFormat(NKikimrDataEvents::FORMAT_CELLVEC);
                req->SetCellMatrix(matrix.ReleaseBuffer());

                runtime.Send(
                    MakePipePerNodeCacheID(EPipePerNodeCache::Leader),
                    tx.EdgeActor,
                    new TEvPipeCache::TEvForward(req.release(), shardId, true),
                    tx.NodeIdx);
                tx.ReqIdToShardId[requestId] = shardId;
            };

            // Start new rounds for idle transactions
            for (auto& [_, tx] : actorToTxState) {
                if (!tx.ShardToRows.empty() || runtime.GetCurrentMonotonicTime() < tx.StartNextRoundAt) {
                    continue;
                }

                auto shardIdxToRows = pickRows();
                size_t totalRows = 0;
                for (auto& [idx, rows] : shardIdxToRows) {
                    totalRows += rows.size();
                    tx.ShardToRows[shards[idx]] = std::move(rows);
                }
                Cerr << "TX " << tx.Lock.GetLockId()
                    << " round: " << tx.CompletedRounds << " of " << tx.MaxRounds
                    << " shards: " << shardIdxToRows.size() << " rows: " << totalRows
                    << " actor: " << tx.EdgeActor << Endl;

                for (const auto& [shard, shardRows] : tx.ShardToRows) {
                    sendRequest(tx, shard, shardRows);
                }
            }

            // Retry requests to unavailable shards
            for (auto& [_, tx] : actorToTxState) {
                for (auto it = tx.ShardToRetryAt.begin(); it != tx.ShardToRetryAt.end(); ) {
                    if (it->second > runtime.GetCurrentMonotonicTime())  {
                        ++it;
                        continue;
                    }
                    ui64 shard = it->first;
                    auto reqIt = tx.ShardToRows.find(shard);
                    if (reqIt != tx.ShardToRows.end()) {
                        sendRequest(tx, shard, reqIt->second);
                    }
                    tx.ShardToRetryAt.erase(it++);
                }
            }

            runtime.DispatchEvents({}, TDuration::MilliSeconds(1));

            auto resultsThisCycle = std::move(arrivedResults);
            arrivedResults.clear();

            for (auto& ev : resultsThisCycle) {
                auto txIt = actorToTxState.find(ev->Recipient);
                if (txIt == actorToTxState.end()) {
                    continue;
                }
                auto& tx = txIt->second;

                auto requestId = ev->Get()->Record.GetRequestId();
                Cerr << "TX " << tx.Lock.GetLockId()
                    << " got response, request id: " << requestId << Endl;

                auto shardIt = tx.ReqIdToShardId.find(requestId);
                if (shardIt == tx.ReqIdToShardId.end()) {
                    continue;
                }
                ui64 shard = shardIt->second;

                tx.ReqIdToShardId.erase(shardIt);
                tx.ShardToRows.erase(shard);
                tx.ShardToRetryAt.erase(shard);

                auto status = ev->Get()->Record.GetStatus();
                ++responseStatusStats[status];

                if (status == NKikimrDataEvents::TEvLockRowsResult::STATUS_SUCCESS) {
                    if (tx.ShardToRows.empty()) {
                        ++tx.CompletedRounds;
                        if (tx.CompletedRounds >= tx.MaxRounds) {
                            Cerr << "TX " << tx.Lock.GetLockId() << " succeeded" << Endl;
                            actorToTxState.erase(txIt);
                            ++successfulTxs;
                        }
                    }
                } else {
                    Cerr << "TX " << tx.Lock.GetLockId() << " failed" << Endl;
                    for (const auto& [pendingReqId, shardId] : tx.ReqIdToShardId) {
                        auto cancelEv = std::make_unique<NEvents::TDataEvents::TEvLockRowsCancel>(
                            pendingReqId);
                        runtime.Send(
                            MakePipePerNodeCacheID(EPipePerNodeCache::Leader),
                            tx.EdgeActor,
                            new TEvPipeCache::TEvForward(cancelEv.release(), shardId, true),
                            tx.NodeIdx);
                    }
                    actorToTxState.erase(txIt);
                    ++failedTxs;
                }
            }

            auto deliveryProblemsThisCycle = std::exchange(deliveryProblems, {});
            for (auto& ev : deliveryProblemsThisCycle) {
                auto txIt = actorToTxState.find(ev->Recipient);
                if (txIt == actorToTxState.end()) {
                    continue;
                }
                auto& tx = txIt->second;

                ui64 tabletId = ev->Get()->TabletId;
                if (!tx.ShardToRows.contains(tabletId)) {
                    continue;
                }

                const bool emplaced = tx.ShardToRetryAt.emplace(
                    tabletId,
                    runtime.GetCurrentMonotonicTime()
                        + TDuration::MilliSeconds(rng.Uniform(MAX_IDLE_MS_BETWEEN_ROUNDS + 1))).second;
                if (emplaced) {
                    Cerr << "TX " << tx.Lock.GetLockId() << " delivery problem to shard " << tabletId << Endl;
                }
            }

            if (rng.Uniform(AVG_ROUNDS_BETWEEN_REBOOTS) == 0) {
                ++rebootRounds;
                // Reboot numTablets random tablets
                const size_t numTablets = rng.Uniform(1, MAX_TABLETS_REBOOTED_AT_ONCE + 1);
                for (size_t i = 0; i < numTablets; ++i) {
                    ui64 tabletId = shards[rng.Uniform(shards.size())];
                    Cerr << "Rebooting tablet " << tabletId << Endl;
                    ForwardToTablet(runtime, tabletId, sender, new TEvents::TEvPoison);
                }
            }
        }

        Cerr << "Loop iterations: " << loopIter << Endl
            << "Successful transactions: " << successfulTxs << Endl
            << "Failed transactions: " << failedTxs << Endl
            << "Reboot rounds: " << rebootRounds << Endl;
        Cerr << "Response status counts:" << Endl;
        for (const auto& [status, count] : responseStatusStats) {
            Cerr << status << ": " << count << Endl;
        }

        UNIT_ASSERT_C(
            actorToTxState.empty(),
            "Wait graph:\n" << GetWaitGraphStr(runtime, 0));
        UNIT_ASSERT(responseStatusStats[NKikimrDataEvents::TEvLockRowsResult::STATUS_DEADLOCK] > 0);
    }

    Y_UNIT_TEST(RowSkips) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS");

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (1, 100), (2, 200), (3, 300);
            )"),
            "<empty>");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        TTestPipe pipe(runtime, shards.at(0));

        TLockHandle lock1(123, runtime.GetActorSystem(0));
        TLockHandle lock2(234, runtime.GetActorSystem(0));
        TLockRowsHelper lockRows(runtime, pipe);

        TWaitGraphInterceptor waitGraph(runtime);

        // Acquire snapshot for the second lock request.
        auto snapshot = AcquireReadSnapshot(runtime, "/Root");

        // Lock key 2 by lock 123.
        auto req1 = lockRows.SendRequest(lock1, tableId, TKeysBuilder().Add(2).Build());
        lockRows.ExpectResult(req1);

        // Delete key 3.
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                DELETE FROM `/Root/table` WHERE key = 3;
            )"),
            "<empty>");

        // Lock key 5 by lock 234
        auto req2 = lockRows.SendRequest(lock2, tableId, TKeysBuilder().Add(5).Build());
        lockRows.ExpectResult(req2);

        // Try locking keys 1, 2, 3, 4 by lock 234.
        auto skippingReq = lockRows.SendRequest(
            lock2, tableId, TKeysBuilder().Add(1).Add(2).Add(3).Add(4).Add(5).Build(),
            [&](NEvents::TDataEvents::TEvLockRows* ev) {
                ev->Record.MutableSnapshot()->SetStep(snapshot.Step);
                ev->Record.MutableSnapshot()->SetTxId(snapshot.TxId);
                ev->Record.SetSkipLocked(true);
                ev->Record.SetSkipAbsent(true);
            });
        auto res = lockRows.ExpectResult(skippingReq);

        // Key 1 was locked because it is present, and key 5 was locked because it was
        // previously locked by the same transaction.
        UNIT_ASSERT_VALUES_EQUAL(
            JoinSeq(",", res->Record.GetLockedKeys()),
            "0,4");

        // Key 2 was skipped because it was previously locked by req1
        UNIT_ASSERT_VALUES_EQUAL(
            JoinSeq(",", res->Record.GetSkippedLockedKeys()),
            "1");

        // Key 3 was skipped because it was deleted, and key 4 was skipped because it was absent.
        UNIT_ASSERT_VALUES_EQUAL(
            JoinSeq(",", res->Record.GetSkippedAbsentKeys()),
            "2,3");

        // Key 3 was deleted after the snapshot, but it is not in ModifiedKeys because we skipped it.
        UNIT_ASSERT_VALUES_EQUAL(
            JoinSeq(",", res->Record.GetModifiedKeys()),
            "");
    }

    Y_UNIT_TEST(SkipAbsentWithOwnUncommittedWrite) {
        TPortManager pm;

        auto [runtime, server, sender] = TestCreateServer(pm);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 100), (2, 200);
            )"),
            "<empty>");

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        TLockHandle lock(lockTxId, runtime.GetActorSystem(0));

        // Uncommitted upsert of key 5 by our lock, without any pessimistic row lock
        // (similar to writes with the KqpDisablePessimisticLocks pragma).
        UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 5, 500, 0, 0);

        TTestPipe pipe(runtime, shards.at(0));
        TLockRowsHelper lockRows(runtime, pipe);

        // Lock keys 1, 3, 5, 6 with skipAbsent:
        // - key 1 is present and must be locked
        // - key 3 is absent and must be skipped
        // - key 5 has our own uncommitted write and must be locked, not skipped
        // - key 6 is absent and must be skipped
        auto req = lockRows.SendRequest(
            lock, tableId, TKeysBuilder().Add(1).Add(3).Add(5).Add(6).Build(),
            [](NEvents::TDataEvents::TEvLockRows* ev) {
                ev->Record.SetSkipAbsent(true);
            });
        auto res = lockRows.ExpectResult(req);

        UNIT_ASSERT_VALUES_EQUAL(
            JoinSeq(",", res->Record.GetLockedKeys()),
            "0,2");
        UNIT_ASSERT_VALUES_EQUAL(
            JoinSeq(",", res->Record.GetSkippedAbsentKeys()),
            "1,3");

        // A subsequent request for key 5 must hit the fast path for keys already
        // locked by the same lock.
        auto req2 = lockRows.SendRequest(
            lock, tableId, TKeysBuilder().Add(5).Build(),
            [](NEvents::TDataEvents::TEvLockRows* ev) {
                ev->Record.SetSkipAbsent(true);
            });
        auto res2 = lockRows.ExpectResult(req2);

        UNIT_ASSERT_VALUES_EQUAL(
            JoinSeq(",", res2->Record.GetLockedKeys()),
            "0");
        UNIT_ASSERT_VALUES_EQUAL(
            JoinSeq(",", res2->Record.GetSkippedAbsentKeys()),
            "");
    }

} // Y_UNIT_TEST_SUITE(DataShardLockRows)

} // namespace NKikimr
