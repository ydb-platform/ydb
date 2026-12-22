#include "controller_impl.h"

#include <ydb/core/base/hive.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/replication/ut_helpers/mock_service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_replication.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/algorithm.h>
#include <util/string/printf.h>

namespace NKikimr::NReplication::NController {
namespace {
using namespace NTestHelpers;

// Gate a real actor protocol operation while forwarding unrelated traffic.
class TEventGate: public TActorBootstrapped<TEventGate> {
public:
    TEventGate(TActorId destination, TActorId edge, std::function<bool(IEventHandle&)> predicate)
        : Destination(destination)
        , Edge(edge)
        , Predicate(std::move(predicate))
    {}

    void Bootstrap() { Become(&TThis::StateWork); }

    STATEFN(StateWork) {
        if (ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType) {
            Holding = false;
            for (auto& held : Held) {
                Send(held->Forward(Destination));
            }
            Held.clear();
        } else if (Holding && Predicate(*ev)) {
            Held.emplace_back(ev.Release());
            Send(Edge, new TEvents::TEvWakeup());
        } else {
            Send(ev->Forward(Destination));
        }
    }

private:
    const TActorId Destination;
    const TActorId Edge;
    const std::function<bool(IEventHandle&)> Predicate;
    bool Holding = true;
    TVector<THolder<IEventHandle>> Held;
};

class TDescribeReplyCatcher: public TActorBootstrapped<TDescribeReplyCatcher> {
public:
    explicit TDescribeReplyCatcher(NThreading::TPromise<NKikimrReplication::TEvDescribeReplicationResult> promise)
        : Promise(std::move(promise))
    {}

    void Bootstrap() { Become(&TThis::StateWork); }

    STATEFN(StateWork) {
        if (ev->GetTypeRewrite() == TEvController::TEvDescribeReplicationResult::EventType) {
            Promise.SetValue(ev->Get<TEvController::TEvDescribeReplicationResult>()->Record);
            PassAway();
        }
    }

private:
    NThreading::TPromise<NKikimrReplication::TEvDescribeReplicationResult> Promise;
};

struct TTransactionsEnv: TEnv<> {
    ui64 TabletId;
    TPathId PathId;
    TActorId Controller;
    NKikimrReplication::TWorkerIdentity Worker;

    explicit TTransactionsEnv(bool global = true, ERuntimeMode mode = ERuntimeMode::RealThreads)
        : TEnv<>(true, mode)
    {
        GetRuntime().RegisterService(MakeReplicationServiceId(GetRuntime().GetNodeId(0)),
            GetRuntime().Register(CreateReplicationMockService(GetSender())));
        CreateTable("/Root", *MakeTableDescription(TTestTableDescription{
            .Name = "table", .KeyColumns = {"key"},
            .Columns = {{.Name = "key", .Type = "Uint32"}, {.Name = "value", .Type = "Utf8"}},
            .ReplicationConfig = Nothing(),
        }));
        RunCall([&] {
            NYdb::NTable::TTableClient client(GetDriver());
            auto session = client.CreateSession().GetValueSync().GetSession();
            auto result = session.ExecuteSchemeQuery(Sprintf(R"(
                CREATE ASYNC REPLICATION `replication` FOR `/Root/table` AS `/Root/replica`
                WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", %s);
            )", GetEndpoint().c_str(), global
                ? "CONSISTENCY_LEVEL = \"GLOBAL\", COMMIT_INTERVAL = Interval(\"PT10S\")"
                : "CONSISTENCY_LEVEL = \"ROW\"")).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        });
        TabletId = GetDescription("/Root/replication").GetPathDescription().GetReplicationDescription().GetControllerId();
        PathId = GetPathId("/Root/replication");
        Handshake();
        auto run = GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(GetSender());
        Worker = run->Get()->Record.GetWorker();
    }

    void Handshake() {
        auto event = GetRuntime().GrabEdgeEvent<TEvService::TEvHandshake>(GetSender());
        UNIT_ASSERT(event->Sender != Controller);
        Controller = event->Sender;
        SendAsync(Controller, new TEvService::TEvStatus());
    }

    void RestartWithRunningWorker() {
        SendAsync(TabletId, new TEvents::TEvPoisonPill());
        Handshake();
        AttachWorkers(*this, TabletId, {TWorkerId::Parse(Worker)});
    }

    void EraseCommittingTxId() {
        ReadControllerQuery(GetRuntime(), TabletId, Sprintf(R"((
            (let key '('('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Replications key '('('CommittingTxId (Null))))))
        ))", Worker.GetReplicationId()));
    }

    TEvController::TEvDescribeReplication* Request() const {
        auto* request = new TEvController::TEvDescribeReplication();
        PathId.ToProto(request->Record.MutablePathId());
        return request;
    }

    Ydb::Replication::DescribeReplicationResult::Transactions Describe() {
        auto response = Send<TEvController::TEvDescribeReplicationResult>(TabletId, Request());
        const auto& record = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(ui32(record.GetStatus()), ui32(NKikimrReplication::TEvDescribeReplicationResult::SUCCESS));
        UNIT_ASSERT(record.HasTransactions());
        return record.GetTransactions();
    }

    size_t Count() {
        return Describe().assigned_size();
    }

    std::optional<NYdb::NReplication::TReplicationDescription::TTransactions> SdkTransactions(bool stats) {
        return RunCall([&] {
            NYdb::NReplication::TReplicationClient client(GetDriver());
            auto result = client.DescribeReplication("/Root/replication",
                NYdb::NReplication::TDescribeReplicationSettings().IncludeStats(stats)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result.GetReplicationDescription().GetTransactions();
        });
    }

    ui64 Assign(ui64 step) {
        auto result = Send<TEvService::TEvTxIdResult>(TabletId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(step, 0)}));
        return result->Get()->Record.GetVersionTxIds(0).GetTxId();
    }

    void Heartbeat(ui64 step = 10000) {
        auto* heartbeat = new TEvService::TEvHeartbeat(TRowVersion(step, 0));
        heartbeat->Record.MutableWorker()->CopyFrom(Worker);
        SendAsync(Controller, heartbeat);
    }

    void CommitStatus(ui64 txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus status) {
        CommitStatus(Controller, txId, status);
    }

    void CommitStatus(const TActorId& controller, ui64 txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus status) {
        auto* event = new TEvTxUserProxy::TEvProposeTransactionStatus();
        event->Record.SetStatus(status);
        GetRuntime().Send(new IEventHandle(controller, GetSender(), event, 0, txId));
    }

    void RequestDone() {
        RunCall([&] {
            NYdb::NTable::TTableClient client(GetDriver());
            auto session = client.CreateSession().GetValueSync().GetSession();
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = "DONE", FAILOVER_MODE = "FORCE");
            )").GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        });
    }

    void HoldCommits() {
        auto& runtime = GetRuntime();
        const auto proxy = runtime.GetLocalServiceId(MakeTxProxyID());
        runtime.RegisterService(MakeTxProxyID(), runtime.Register(new TEventGate(proxy, GetSender(), [](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvTxUserProxy::TEvProposeTransaction::EventType
                && ev.Get<TEvTxUserProxy::TEvProposeTransaction>()->Record.GetTransaction().HasCommitWrites();
        })));
    }
};

class TCommitProposals {
public:
    explicit TCommitProposals(TTransactionsEnv& env)
        : Env(env)
        , Observer(env.GetRuntime().AddObserver<TEvTxUserProxy::TEvProposeTransaction>([this](auto& ev) {
            if (ev->Get()->Record.GetTransaction().HasCommitWrites()) {
                ProposedAt.push_back(Env.GetRuntime().GetCurrentTime());
                ev.Reset();
            }
        }))
    {
    }

    void WaitForProposals(size_t count) {
        Env.GetRuntime().WaitFor("commit proposals", [&] { return ProposedAt.size() == count; });
    }

    size_t Count() const {
        return ProposedAt.size();
    }

    TDuration FailAndWaitForRetry(ui64 txId) {
        const auto failedAt = Env.GetRuntime().GetCurrentTime();
        Env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecError);
        WaitForProposals(ProposedAt.size() + 1);
        return ProposedAt.back() - failedAt;
    }

private:
    TTransactionsEnv& Env;
    TVector<TInstant> ProposedAt;
    NActors::TTestActorRuntimeBase::TEventObserverHolder Observer;
};
} // namespace

Y_UNIT_TEST_SUITE(ReplicationTransactions) {
    void Check(TTransactionsEnv& env, const TMap<ui64, ui64>& assigned, const TVector<ui64>& pending = {}) {
        const auto transactions = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(transactions.assigned_size(), assigned.size());
        UNIT_ASSERT_VALUES_EQUAL(transactions.pending_size(), pending.size());
        size_t i = 0;
        for (const auto& [step, txId] : assigned) {
            const auto& item = transactions.assigned(i++);
            UNIT_ASSERT_VALUES_EQUAL(item.upper_bound_barrier().plan_step(), step);
            UNIT_ASSERT_VALUES_EQUAL(item.upper_bound_barrier().tx_id(), 0);
            UNIT_ASSERT_VALUES_EQUAL(item.write_tx_id(), txId);
        }
        for (i = 0; i < pending.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(transactions.pending(i).plan_step(), pending[i]);
            UNIT_ASSERT_VALUES_EQUAL(transactions.pending(i).tx_id(), 0);
        }
        for (bool stats : {false, true}) {
            const auto result = env.SdkTransactions(stats);
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Assigned.size(), assigned.size());
            UNIT_ASSERT_VALUES_EQUAL(result->Pending.size(), pending.size());
            i = 0;
            for (const auto& [step, txId] : assigned) {
                const auto& item = result->Assigned[i++];
                UNIT_ASSERT_VALUES_EQUAL(item.UpperBoundBarrier.PlanStep, step);
                UNIT_ASSERT_VALUES_EQUAL(item.UpperBoundBarrier.TxId, 0);
                UNIT_ASSERT_VALUES_EQUAL(item.WriteTxId, txId);
            }
            for (i = 0; i < pending.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(result->Pending[i].PlanStep, pending[i]);
                UNIT_ASSERT_VALUES_EQUAL(result->Pending[i].TxId, 0);
            }
        }
    }

    Y_UNIT_TEST(ReportsAssignedTransactionsWithAndWithoutStats) {
        TTransactionsEnv env;
        Check(env, {});
        const auto first = env.Assign(1);
        Check(env, {{10000, first}});
        UNIT_ASSERT_VALUES_EQUAL(env.Assign(2), first);
        Check(env, {{10000, first}});
        const auto second = env.Assign(10001);
        UNIT_ASSERT(second != first);
        Check(env, {{10000, first}, {20000, second}});
    }

    Y_UNIT_TEST(ReportsPendingVersionsAndTheirAssignment) {
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TVector<TEvTxAllocatorClient::TEvAllocateResult::TPtr> allocations;
        bool hold = true;
        auto observer = runtime.AddObserver<TEvTxAllocatorClient::TEvAllocateResult>([&](auto& ev) {
            if (hold && ev->GetRecipientRewrite() == env.Controller && ev->Sender != env.GetSender()) {
                allocations.push_back(std::move(ev));
            }
        });
        // Unsorted requests, including duplicate versions within an interval.
        env.SendAsync(env.TabletId, new TEvService::TEvGetTxId(TVector<TRowVersion>{
            TRowVersion(20001, 7), TRowVersion(1, 3), TRowVersion(10001, 1), TRowVersion(2, 9),
        }));
        runtime.WaitFor("allocation held", [&] { return allocations.size() == 1; });
        Check(env, {}, {10000, 20000, 30000});
        // Supply just one of the real allocated IDs. The next allocation stays
        // held, exposing assigned and pending entries in the same snapshot.
        const auto firstTxId = allocations[0]->Get()->TxIds.front();
        runtime.Send(new IEventHandle(env.Controller, env.GetSender(),
            new TEvTxAllocatorClient::TEvAllocateResult(firstTxId)));
        runtime.WaitFor("refill held", [&] { return allocations.size() == 2; });
        auto first = runtime.GrabEdgeEvent<TEvService::TEvTxIdResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Record.VersionTxIdsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Record.GetVersionTxIds(0).GetTxId(), firstTxId);
        Check(env, {{10000, firstTxId}}, {20000, 30000});
        hold = false;
        runtime.Send(allocations[1].Release());
        auto assigned = runtime.GrabEdgeEvent<TEvService::TEvTxIdResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(assigned->Get()->Record.VersionTxIdsSize(), 2);
        TMap<ui64, ui64> expected{{10000, firstTxId}};
        for (const auto& item : assigned->Get()->Record.GetVersionTxIds()) {
            expected.emplace(item.GetVersion().GetStep(), item.GetTxId());
        }
        Check(env, expected);
    }

    Y_UNIT_TEST_TWIN(ShouldAssignPendingVersionWhenAllocationRacesDeferredAssignment, AllocationFirst) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        NActors::TBlockEvents<TEvTxAllocatorClient::TEvAllocateResult> allocations(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == env.Controller;
        });
        env.SendAsync(env.TabletId, new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(1, 0)}));
        runtime.WaitFor("allocation held", [&] { return allocations.size() == 1; });
        const auto allocatedTxIds = allocations.front()->Get()->TxIds;

        NActors::TBlockEvents<TEvTablet::TEvCommitResult> commits(runtime, [&](const auto& ev) {
            return ev->Get()->TabletID == env.TabletId;
        });
        auto* heartbeat = new TEvService::TEvHeartbeat(TRowVersion(1, 0));
        heartbeat->Record.MutableWorker()->CopyFrom(env.Worker);
        env.SendAsync(env.Controller, heartbeat);
        runtime.WaitFor("heartbeat commit held", [&] { return !commits.empty(); });
        env.SendAsync(env.TabletId, new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(1, 0)}));
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        if (AllocationFirst) {
            allocations.Stop().Unblock();
        } else {
            commits.Stop().Unblock();
        }
        runtime.SimulateSleep(TDuration::MilliSeconds(10));

        // when
        if (AllocationFirst) {
            commits.Stop().Unblock();
        } else {
            allocations.Stop().Unblock();
        }

        // then
        const auto result = runtime.GrabEdgeEvent<TEvService::TEvTxIdResult>(env.GetSender(), TDuration::Seconds(10));
        UNIT_ASSERT_C(result, "pending version is not assigned");
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.VersionTxIdsSize(), 1);
        const auto writeTxId = result->Get()->Record.GetVersionTxIds(0).GetTxId();
        UNIT_ASSERT(IsIn(allocatedTxIds, writeTxId));
        Check(env, {{10000, writeTxId}});
    }

    Y_UNIT_TEST(RowConsistencyDoesNotReportGlobalTransactions) {
        TTransactionsEnv env(false);
        auto response = env.Send<TEvController::TEvDescribeReplicationResult>(env.TabletId, env.Request());
        const auto& record = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(ui32(record.GetStatus()), ui32(NKikimrReplication::TEvDescribeReplicationResult::SUCCESS));
        UNIT_ASSERT(!record.HasTransactions());
        UNIT_ASSERT(!env.SdkTransactions(false));
        UNIT_ASSERT(!env.SdkTransactions(true));
    }

    Y_UNIT_TEST(CommitInProgressAndRetryRemainCounted) {
        TTransactionsEnv env;
        const auto txId = env.Assign(1);
        env.HoldCommits();
        env.Heartbeat();
        env.GetRuntime().GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(env.Count(), 1);
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecError);
        UNIT_ASSERT_VALUES_EQUAL(env.Count(), 1);
        env.GetRuntime().GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        UNIT_ASSERT_VALUES_EQUAL(env.Count(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.SdkTransactions(true).value().Assigned.size(), 0);
    }

    Y_UNIT_TEST(ShouldDelayCommitRetryWhenCommitFails) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        TCommitProposals proposals(env);
        const auto txId = env.Assign(1);
        env.Heartbeat();
        proposals.WaitForProposals(1);

        // when
        const auto delay = proposals.FailAndWaitForRetry(txId);

        // then
        UNIT_ASSERT_GE_C(delay, TDuration::MilliSeconds(100), "A failed commit was proposed again without a delay");
    }

    Y_UNIT_TEST(ShouldIncreaseCommitRetryDelayWhenCommitKeepsFailing) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        TCommitProposals proposals(env);
        const auto txId = env.Assign(1);
        env.Heartbeat();
        proposals.WaitForProposals(1);
        proposals.FailAndWaitForRetry(txId);
        proposals.FailAndWaitForRetry(txId);

        // when
        const auto third = proposals.FailAndWaitForRetry(txId);

        // then
        UNIT_ASSERT_GE_C(third, TDuration::MilliSeconds(200), "Repeated commit failures must back off further");
    }

    Y_UNIT_TEST(ShouldCapCommitRetryDelayWhenCommitKeepsFailing) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        TCommitProposals proposals(env);
        const auto txId = env.Assign(1);
        env.Heartbeat();
        proposals.WaitForProposals(1);
        constexpr ui32 failuresBeforeCap = 11;
        constexpr auto retryCap = TDuration::Seconds(10);
        constexpr auto tolerance = TDuration::MilliSeconds(10);
        for (ui32 failure = 0; failure < failuresBeforeCap; ++failure) {
            proposals.FailAndWaitForRetry(txId);
        }

        // when
        const auto capped = proposals.FailAndWaitForRetry(txId);

        // then
        UNIT_ASSERT_GE_C(capped, retryCap, "Repeated commit failures must reach the retry cap");
        UNIT_ASSERT_LT_C(capped, retryCap + tolerance, "Commit retry delay must not exceed its cap");
    }

    Y_UNIT_TEST(ShouldKeepWorkersWhenDoneIsRequestedDuringGlobalCommit) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TCommitProposals proposals(env);
        env.Assign(1);
        env.Heartbeat();
        proposals.WaitForProposals(1);

        // when
        env.RequestDone();

        // then
        UNIT_ASSERT_C(!runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(1)),
            "DONE stopped workers while a GLOBAL commit was in flight");
    }

    Y_UNIT_TEST(ShouldCommitReadyGroupWhenEarlierGlobalCommitCompletesAfterDone) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TCommitProposals proposals(env);
        const auto committing = env.Assign(1);
        env.Assign(10001);
        env.Heartbeat(20000);
        proposals.WaitForProposals(1);
        env.RequestDone();

        // when
        env.CommitStatus(committing, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);

        // then
        proposals.WaitForProposals(2);
        UNIT_ASSERT_C(!runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(1)),
            "DONE stopped workers before the group ready at DONE was committed");
    }

    Y_UNIT_TEST(ShouldStopWorkersWhenGroupsReadyAtDoneAreCommitted) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TCommitProposals proposals(env);
        const auto first = env.Assign(1);
        const auto second = env.Assign(10001);
        env.Heartbeat(20000);
        proposals.WaitForProposals(1);
        env.RequestDone();
        env.CommitStatus(first, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        proposals.WaitForProposals(2);

        // when
        env.CommitStatus(second, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);

        // then
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(10)),
            "DONE did not resume after the groups ready at DONE were committed");
        UNIT_ASSERT_VALUES_EQUAL(proposals.Count(), 2);
    }

    Y_UNIT_TEST(ShouldRetryGlobalCommitWhenItFailsAfterDone) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TCommitProposals proposals(env);
        const auto txId = env.Assign(1);
        env.Heartbeat();
        proposals.WaitForProposals(1);
        env.RequestDone();

        // when
        proposals.FailAndWaitForRetry(txId);

        // then
        UNIT_ASSERT_C(!runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(1)),
            "DONE stopped workers while a retry of the GLOBAL commit was in flight");
        UNIT_ASSERT_VALUES_EQUAL(proposals.Count(), 2);
    }

    Y_UNIT_TEST(ShouldStopWorkersAfterDoneTimeoutWhenGlobalCommitIsRejectedRepeatedly) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);
        size_t proposals = 0;
        auto failCommits = runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](auto& ev) {
            if (ev->Sender == env.Controller && ev->Get()->Record.GetTransaction().HasCommitWrites()) {
                ++proposals;
                env.CommitStatus(ev->Cookie, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ProxyShardOverloaded);
                ev.Reset();
            }
        });
        env.Assign(1);
        env.Heartbeat();
        runtime.WaitFor("failed commit retry", [&] { return proposals >= 2; });

        // when
        env.RequestDone();

        // then
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(10)),
            "DONE did not resume after its GLOBAL commit timeout");
        const auto proposedBeforeStop = proposals;
        runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT_VALUES_EQUAL_C(proposals, proposedBeforeStop, "A failed GLOBAL commit was retried after DONE resumed");
    }

    Y_UNIT_TEST(ShouldNotProposeGlobalCommitAfterRestartWhenDoneHasResumed) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);
        size_t proposals = 0;
        auto failCommits = runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](auto& ev) {
            if (ev->Get()->Record.GetTransaction().HasCommitWrites()) {
                ++proposals;
                env.CommitStatus(ev->Cookie, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ProxyShardOverloaded);
                ev.Reset();
            }
        });
        env.Assign(1);
        env.Heartbeat();
        runtime.WaitFor("commit retry backoff longer than the DONE timeout", [&] { return proposals >= 11; });
        env.RequestDone();
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(10)),
            "DONE did not resume after its GLOBAL commit timeout");
        const auto proposedBeforeRestart = proposals;

        // when
        env.SendAsync(env.TabletId, new TEvents::TEvPoisonPill());
        runtime.SimulateSleep(TDuration::Seconds(20));

        // then
        UNIT_ASSERT_VALUES_EQUAL_C(proposals, proposedBeforeRestart,
            "A GLOBAL commit was proposed after restart although DONE had resumed");
    }

    Y_UNIT_TEST(ShouldRetryGlobalCommitWithUnknownOutcomeAfterDoneTimeout) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);
        TCommitProposals proposals(env);
        const auto txId = env.Assign(1);
        env.Heartbeat();
        proposals.WaitForProposals(1);
        env.RequestDone();
        runtime.SimulateSleep(TDuration::Seconds(2));

        // when
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecTimeout);

        // then
        proposals.WaitForProposals(2);
        UNIT_ASSERT_C(!runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(5)),
            "DONE stopped workers while the outcome of a GLOBAL commit was unknown");
    }

    Y_UNIT_TEST(ShouldStopWorkersWhenGlobalCommitIsRejectedAfterDoneTimeout) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);
        TCommitProposals proposals(env);
        const auto txId = env.Assign(1);
        env.Heartbeat();
        proposals.WaitForProposals(1);
        env.RequestDone();
        runtime.SimulateSleep(TDuration::Seconds(2));

        // when
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ProxyShardNotAvailable);

        // then
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(10)),
            "DONE did not resume after its GLOBAL commit was rejected past the timeout");
        UNIT_ASSERT_VALUES_EQUAL(proposals.Count(), 1);
    }

    Y_UNIT_TEST(ShouldRetryGlobalCommitWithUnknownOutcomeWhenItsTablesAreNotResolved) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);
        TCommitProposals proposals(env);
        const auto txId = env.Assign(1);
        env.Heartbeat();
        proposals.WaitForProposals(1);
        env.RequestDone();
        runtime.SimulateSleep(TDuration::Seconds(2));
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecTimeout);
        proposals.WaitForProposals(2);

        // when
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ResolveError);

        // then
        proposals.WaitForProposals(3);
        UNIT_ASSERT_C(!runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(5)),
            "DONE stopped workers while the outcome of an earlier GLOBAL commit proposal was unknown");
    }

    Y_UNIT_TEST(ShouldStopWorkersAfterCommitInFlightWhenDoneTimeoutExpiresWithReadyGroups) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);
        TCommitProposals proposals(env);
        const auto committing = env.Assign(1);
        env.Assign(10001);
        env.Assign(20001);
        env.Heartbeat(30000);
        proposals.WaitForProposals(1);
        env.RequestDone();
        runtime.SimulateSleep(TDuration::Seconds(2));

        // when
        env.CommitStatus(committing, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);

        // then
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(10)),
            "DONE did not resume after the GLOBAL commit in flight completed past the timeout");
        UNIT_ASSERT_VALUES_EQUAL(proposals.Count(), 1);
    }

    Y_UNIT_TEST_TWIN(ShouldRetryCommitProposedBeforeRestartWhenRetryIsRejectedAfterDoneTimeout, ProposedByOlderVersion) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);
        TCommitProposals proposals(env);
        const auto txId = env.Assign(1);
        env.Heartbeat();
        proposals.WaitForProposals(1);
        env.RequestDone();
        if (ProposedByOlderVersion) {
            env.EraseCommittingTxId();
        }
        env.RestartWithRunningWorker();
        proposals.WaitForProposals(2);
        runtime.SimulateSleep(TDuration::Seconds(2));

        // when
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::AccessDenied);

        // then
        proposals.WaitForProposals(3);
        UNIT_ASSERT_C(!runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(5)),
            "DONE stopped workers while the outcome of a GLOBAL commit proposed before restart was unknown");

        // when
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);

        // then
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(10)),
            "DONE did not resume after the GLOBAL commit proposed before restart completed");
    }

    Y_UNIT_TEST(ShouldRetryCommitAfterDoneTimeoutWhenItsOutcomeWasUnknownBeforeRestart) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);
        TCommitProposals proposals(env);
        const auto txId = env.Assign(1);
        env.Heartbeat();
        proposals.WaitForProposals(1);
        constexpr ui32 failuresBeforeRejection = 8;
        for (ui32 failure = 0; failure < failuresBeforeRejection; ++failure) {
            proposals.FailAndWaitForRetry(txId);
        }
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::AccessDenied);
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        const auto proposedBeforeRestart = proposals.Count();
        env.RestartWithRunningWorker();
        proposals.WaitForProposals(proposedBeforeRestart + 1);
        env.RequestDone();
        runtime.SimulateSleep(TDuration::Seconds(2));

        // when
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::AccessDenied);

        // then
        proposals.WaitForProposals(proposedBeforeRestart + 2);
        UNIT_ASSERT_C(!runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(5)),
            "DONE stopped workers although an earlier proposal of the GLOBAL commit had an unknown outcome");
    }

    Y_UNIT_TEST(ShouldRetryCommitAfterDoneTimeoutWhenControllerRestartedDuringRetryOfRejectedCommit) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);
        TCommitProposals proposals(env);
        const auto txId = env.Assign(1);
        env.Heartbeat();
        proposals.WaitForProposals(1);
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::AccessDenied);
        proposals.WaitForProposals(2);
        env.RestartWithRunningWorker();
        proposals.WaitForProposals(3);
        env.RequestDone();
        runtime.SimulateSleep(TDuration::Seconds(2));

        // when
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::AccessDenied);

        // then
        proposals.WaitForProposals(4);
        UNIT_ASSERT_C(!runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(5)),
            "DONE stopped workers although the retry proposed before restart had an unknown outcome");
    }

    Y_UNIT_TEST(ShouldStopWorkersAfterDoneTimeoutWhenControllerRestartedBeforeRejectedCommitRetry) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);
        size_t proposals = 0;
        auto rejectCommits = runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](auto& ev) {
            if (ev->Get()->Record.GetTransaction().HasCommitWrites()) {
                ++proposals;
                env.CommitStatus(ev->Sender, ev->Cookie, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::AccessDenied);
                ev.Reset();
            }
        });
        env.Assign(1);
        env.Heartbeat();
        runtime.WaitFor("commit retry backoff longer than the restart", [&] { return proposals >= 9; });
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        const auto proposedBeforeRestart = proposals;
        env.RestartWithRunningWorker();

        // when
        env.RequestDone();

        // then
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(10)),
            "DONE did not resume after its timeout although every GLOBAL commit proposal was rejected");
        UNIT_ASSERT_GT_C(proposals, proposedBeforeRestart, "A ready GLOBAL commit was not proposed after restart");
    }

    Y_UNIT_TEST(ShouldWaitForHeartbeatsOfAllWorkersWhenControllerRestartsDuringDone) {
        // given
        TTransactionsEnv env(true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TControlBoard::SetValue(3600, runtime.GetAppData().Icb->ReplicationControls.DoneCommitTimeoutSeconds);
        TCommitProposals proposals(env);
        env.Assign(1);
        env.RequestDone();
        env.RestartWithRunningWorker();
        UNIT_ASSERT_C(!runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(1)),
            "DONE stopped workers before every worker reported a heartbeat");

        // when
        env.Heartbeat();

        // then
        proposals.WaitForProposals(1);
        UNIT_ASSERT_C(!runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(1)),
            "DONE stopped workers before the group assigned before it was committed");
    }

    Y_UNIT_TEST(ShouldStopWorkersWhenDoneIsRequestedWithRowConsistency) {
        // given
        TTransactionsEnv env(false, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();

        // when
        env.RequestDone();

        // then
        UNIT_ASSERT_C(runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(env.GetSender(), TDuration::Seconds(10)),
            "DONE did not stop ROW workers");
    }

    Y_UNIT_TEST(ShouldCompleteCommitWhenEarlierWriteTxIsOpenedDuringIt) {
        // given
        TTransactionsEnv env;
        const auto committing = env.Assign(10001);
        env.HoldCommits();
        env.Heartbeat(20000);
        env.GetRuntime().GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        const auto earlier = env.Assign(1);
        UNIT_ASSERT_VALUES_UNEQUAL(earlier, committing);

        // when
        env.CommitStatus(committing, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);

        // then
        Check(env, {{10000, earlier}});
    }

    Y_UNIT_TEST(ShouldReuseOpenTxIdWhenCommittedVersionIsReplayed) {
        // given
        TTransactionsEnv env;
        env.HoldCommits();
        const auto committed = env.Assign(1);
        env.Heartbeat(10000);
        env.GetRuntime().GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        env.CommitStatus(committed, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        const auto openTxId = env.Assign(10001);

        // when
        const auto replayed = env.Assign(1);

        // then
        UNIT_ASSERT_VALUES_EQUAL(replayed, openTxId);
        Check(env, {{20000, openTxId}});
    }

    Y_UNIT_TEST(ShouldReplyIntervalBeginWhenKeyRangeHeartbeatsAreEnabled) {
        // given
        TTransactionsEnv env;
        env.GetRuntime().GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(true);

        // when
        const auto result = env.Send<TEvService::TEvTxIdResult>(env.TabletId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(15000, 0)}));

        // then
        const auto& assigned = result->Get()->Record.GetVersionTxIds(0);
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(assigned.GetVersion()), TRowVersion(20000, 0));
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(assigned.GetBegin()), TRowVersion(10000, 0));
    }

    Y_UNIT_TEST(ShouldNotReplyIntervalBeginWhenKeyRangeHeartbeatsAreDisabled) {
        // given
        TTransactionsEnv env;
        env.GetRuntime().GetAppData().FeatureFlags.SetEnableCdcKeyRangePartitioning(false);

        // when
        const auto result = env.Send<TEvService::TEvTxIdResult>(env.TabletId,
            new TEvService::TEvGetTxId(TVector<TRowVersion>{TRowVersion(15000, 0)}));

        // then
        const auto& assigned = result->Get()->Record.GetVersionTxIds(0);
        UNIT_ASSERT_VALUES_EQUAL(TRowVersion::FromProto(assigned.GetVersion()), TRowVersion(20000, 0));
        UNIT_ASSERT(!assigned.HasBegin());
    }

    Y_UNIT_TEST(ShouldReuseExtendedTxIdForItsFirstIntervalWhenEarlierTxIdIsCommitted) {
        // given
        TTransactionsEnv env;
        const auto first = env.Assign(1);
        env.Assign(19999);
        env.Assign(29999);
        env.Assign(39999);
        const auto last = env.Assign(49999);
        UNIT_ASSERT_VALUES_EQUAL(env.Assign(59999), last);
        env.HoldCommits();
        env.Heartbeat();
        env.GetRuntime().GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        env.CommitStatus(first, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        UNIT_ASSERT_VALUES_EQUAL(env.Count(), 4);

        // when
        const auto repeated = env.Assign(49999);

        // then
        UNIT_ASSERT_VALUES_EQUAL(repeated, last);
    }

    Y_UNIT_TEST(ShouldReuseExtendedTxIdForItsFirstIntervalWhenControllerRestarts) {
        // given
        TTransactionsEnv env;
        const auto first = env.Assign(1);
        env.Assign(19999);
        env.Assign(29999);
        env.Assign(39999);
        const auto last = env.Assign(49999);
        UNIT_ASSERT_VALUES_EQUAL(env.Assign(59999), last);
        env.HoldCommits();
        env.Heartbeat();
        env.GetRuntime().GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        env.CommitStatus(first, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        UNIT_ASSERT_VALUES_EQUAL(env.Count(), 4);
        env.SendAsync(env.TabletId, new TEvents::TEvPoisonPill());
        env.Handshake();

        // when
        const auto repeated = env.Assign(49999);

        // then
        UNIT_ASSERT_VALUES_EQUAL(repeated, last);
    }

    Y_UNIT_TEST(RestoresAssignedTransactionsAfterRestart) {
        TTransactionsEnv env;
        const auto first = env.Assign(1);
        const auto second = env.Assign(10001);
        Check(env, {{10000, first}, {20000, second}});
        env.SendAsync(env.TabletId, new TEvents::TEvPoisonPill());
        env.Handshake();
        // Stored interval versions and destination IDs survive restart unchanged.
        Check(env, {{10000, first}, {20000, second}});
    }

    void CheckDeletionPersistence(bool restart) {
        TTransactionsEnv env;
        auto& runtime = env.GetRuntime();
        const auto txId = env.Assign(1);
        env.HoldCommits();
        env.Heartbeat();
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(env.Count(), 1);
        auto info = env.Send<TEvHive::TEvGetTabletStorageInfoResult>(Tests::Hive,
            new TEvHive::TEvGetTabletStorageInfo(env.TabletId));
        UNIT_ASSERT_VALUES_EQUAL(info->Get()->Record.GetStatus(), NKikimrProto::OK);
        const auto& channel = info->Get()->Record.GetInfo().GetChannels(0);
        const auto service = MakeBlobStorageProxyID(channel.GetHistory(channel.HistorySize() - 1).GetGroupID());
        const auto original = runtime.GetLocalServiceId(service);
        const auto tabletId = env.TabletId;
        const auto gate = runtime.Register(new TEventGate(original, env.GetSender(), [tabletId](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvBlobStorage::TEvPut::EventType
                && ev.Get<TEvBlobStorage::TEvPut>()->Id.TabletID() == tabletId;
        }));
        runtime.RegisterService(service, gate);
        env.CommitStatus(txId, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(env.GetSender());
        auto promise = NThreading::NewPromise<NKikimrReplication::TEvDescribeReplicationResult>();
        auto future = promise.GetFuture();
        runtime.Send(new IEventHandle(env.Controller, runtime.Register(new TDescribeReplyCatcher(promise)), env.Request()));
        UNIT_ASSERT_C(!future.Wait(TDuration::MilliSeconds(100)), "Describe returned zero before TxIds deletion was durable");
        runtime.RegisterService(service, original);
        if (restart) {
            // Discard the old generation's unsaved deletion by keeping its Put held.
            env.SendAsync(env.TabletId, new TEvents::TEvPoisonPill());
            env.Handshake();
            UNIT_ASSERT_VALUES_EQUAL(env.Count(), 1);
        } else {
            env.SendAsync(gate, new TEvents::TEvWakeup());
            UNIT_ASSERT(future.Wait(TDuration::Seconds(30)));
            const auto result = future.GetValueSync();
            UNIT_ASSERT(result.HasTransactions());
            UNIT_ASSERT_VALUES_EQUAL(result.GetTransactions().assigned_size(), 0);
            env.SendAsync(env.TabletId, new TEvents::TEvPoisonPill());
            env.Handshake();
            UNIT_ASSERT_VALUES_EQUAL(env.Count(), 0);
        }
    }

    Y_UNIT_TEST(ZeroWaitsForDurableDeletion) { CheckDeletionPersistence(false); }
    Y_UNIT_TEST(RestartBeforeDeletionRestoresTransaction) { CheckDeletionPersistence(true); }

    Y_UNIT_TEST(SdkPreservesMissingEmptyAndPopulatedLists) {
        Ydb::Replication::DescribeReplicationResult proto;
        UNIT_ASSERT(!NYdb::NReplication::TReplicationDescription(proto).GetTransactions());
        proto.mutable_transactions();
        const auto empty = NYdb::NReplication::TReplicationDescription(proto).GetTransactions();
        UNIT_ASSERT(empty);
        UNIT_ASSERT(empty->Assigned.empty());
        UNIT_ASSERT(empty->Pending.empty());
        auto* item = proto.mutable_transactions()->add_assigned();
        item->mutable_upper_bound_barrier()->set_plan_step(10000);
        item->mutable_upper_bound_barrier()->set_tx_id(42);
        item->set_write_tx_id(123);
        auto* pending = proto.mutable_transactions()->add_pending();
        pending->set_plan_step(20000);
        pending->set_tx_id(43);
        const auto result = NYdb::NReplication::TReplicationDescription(proto).GetTransactions();
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Assigned.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Assigned[0].UpperBoundBarrier.PlanStep, 10000);
        UNIT_ASSERT_VALUES_EQUAL(result->Assigned[0].UpperBoundBarrier.TxId, 42);
        UNIT_ASSERT_VALUES_EQUAL(result->Assigned[0].WriteTxId, 123);
        UNIT_ASSERT_VALUES_EQUAL(result->Pending.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Pending[0].PlanStep, 20000);
        UNIT_ASSERT_VALUES_EQUAL(result->Pending[0].TxId, 43);
    }
}
} // namespace NKikimr::NReplication::NController
