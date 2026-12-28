#include "kqp_snapshot_manager.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/core/actorlib_impl/long_timer.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_RESOURCE_MANAGER

static IOutputStream& operator<<(IOutputStream& out, const NKikimr::NKqp::IKqpGateway::TKqpSnapshot snap) {
    out << "[step: " << snap.Step << ", txId: " << snap.TxId << "]";
    return out;
}

namespace NKikimr {
namespace NKqp {

namespace {

class TSnapshotManagerActor: public TActorBootstrapped<TSnapshotManagerActor> {
public:
    TSnapshotManagerActor(const TString& database, TDuration queryTimeout, std::optional<TTableId> databaseTable)
        : Database(database)
        , DatabaseTable(databaseTable)
        , RequestTimeout(queryTimeout)
        , SnapshotTimeout(MultiplyWithSaturation(RequestTimeout, SnapshotToRequestTimeoutRatio))
        , RefreshInterval(Min(MultiplyWithSaturation(RequestTimeout, RefreshToRequestTimeoutRatio), MaxRefreshDuration))
    {}

    void Bootstrap() {
        auto *ev = new IEventHandle(this->SelfId(), this->SelfId(), new TEvents::TEvPoison());
        RequestTimeoutCookieHolder_.Reset(ISchedulerCookie::Make2Way());
        CreateLongTimer(TlsActivationContext->AsActorContext(), RequestTimeout, ev, 0, RequestTimeoutCookieHolder_.Get());

        YDB_LOG_DEBUG("Start KqpSnapshotManager",
            {"selfId", SelfId()});

        Become(&TThis::StateAwaitRequest);
    }

private:
    STATEFN(StateAwaitRequest) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvKqpSnapshot::TEvCreateSnapshotRequest, Handle);
            default:
                HandleUnexpectedEvent("AwaitRequest", ev->GetTypeRewrite());
        }
    }

    void Handle(TEvKqpSnapshot::TEvCreateSnapshotRequest::TPtr& ev) {
        ClientActorId = ev->Sender;
        Tables = ev->Get()->Tables;
        MvccSnapshot = ev->Get()->MvccSnapshot;
        Orbit = std::move(ev->Get()->Orbit);
        Cookie = ev->Get()->Cookie;

        YDB_LOG_DEBUG("KqpSnapshotManager: got snapshot request",
            {"clientActorId", ClientActorId});

        if (MvccSnapshot) {
            YDB_LOG_ENSURE(ev->Get()->Tables.empty());
            TableIds = ev->Get()->TableIds;
            SessionId = std::move(ev->Get()->SessionId);
            AcquireTraceId = std::move(ev->TraceId);
            Become(&TThis::StateAwaitAcquireResult);
            if (Database.empty() && DatabaseTable) {
                ResolveSnapshotDatabase(*DatabaseTable, /* byDomain */ false);
            } else {
                AcquireReadSnapshot(Database);
            }
        } else {
            YDB_LOG_ENSURE(ev->Get()->TableIds.empty());
            auto req = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
            req->Record.SetExecTimeoutPeriod(RequestTimeout.MilliSeconds());
            req->Record.SetDatabaseName(Database);
            auto* createSnapshot = req->Record.MutableTransaction()->MutableCreateVolatileSnapshot();
            for (const auto& table : Tables) {
                createSnapshot->AddTables()->CopyFrom(table);
            }
            createSnapshot->SetTimeoutMs(SnapshotTimeout.MilliSeconds());
            createSnapshot->SetIgnoreSystemViews(true);

            Send(MakeTxProxyID(), req.Release(), 0, 0, std::move(ev->TraceId));
            Become(&TThis::StateAwaitCreation);
        }
    }

    void ResolveSnapshotDatabase(const TTableId& id, bool byDomain) {
        auto request = std::make_unique<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = AppData()->DomainsInfo->GetDomain()->Name;
        auto& entry = request->ResultSet.emplace_back();
        entry.TableId = id;
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
        entry.Operation = byDomain ? NSchemeCache::TSchemeCacheNavigate::OpPath : NSchemeCache::TSchemeCacheNavigate::OpTable;
        entry.ShowPrivatePath = true;
        entry.RedirectRequired = false;
        Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(request.release()), 0, byDomain);
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& request = *ev->Get()->Request;
        const auto* entry = request.ResultSet.empty() ? nullptr : &request.ResultSet.front();
        const bool byDomain = ev->Cookie;
        if (request.ErrorCount || !entry || (byDomain ? entry->Path.empty() : !entry->DomainInfo)) {
            ReplyErrorAndDie(NKikimrIssues::TStatusIds::SCHEME_ERROR,
                NYql::TIssues{NYql::TIssue("Cannot resolve the database for the read snapshot")});
            return;
        }
        if (byDomain) {
            AcquireReadSnapshot(CanonizePath(entry->Path));
        } else {
            ResolveSnapshotDatabase(TTableId(entry->DomainInfo->DomainKey), /* byDomain */ true);
        }
    }

    void AcquireReadSnapshot(const TString& database) {
        Send(NLongTxService::MakeLongTxServiceID(SelfId().NodeId()),
            NActors::NewEvent<NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot>(
                database, std::move(TableIds), std::move(Orbit), std::move(SessionId)), 0, 0, std::move(AcquireTraceId));
    }

    STATEFN(StateAwaitAcquireResult) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(NLongTxService::TEvLongTxService::TEvAcquireReadSnapshotResult, Handle);
            hFunc(TEvents::TEvPoison, Handle);
            default:
                HandleUnexpectedEvent("AwaitAcquireResult", ev->GetTypeRewrite());
        }
    }

    STATEFN(StateAwaitCreation) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvProposeTransactionStatus, Handle);
            hFunc(TEvents::TEvPoison, Handle);
            hFunc(TEvKqpSnapshot::TEvDiscardSnapshot, HandleAwaitCreation);
            default:
                HandleUnexpectedEvent("AwaitCreation", ev->GetTypeRewrite());
        }
    }

    STATEFN(StateCleanup) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvProposeTransactionStatus, HandleCleanup);
            hFunc(TEvents::TEvPoison, Handle);
            default:
                HandleUnexpectedEvent("Cleanup", ev->GetTypeRewrite());
        }
    }

    void Handle(NLongTxService::TEvLongTxService::TEvAcquireReadSnapshotResult::TPtr& ev) {
        Y_ABORT_UNLESS(MvccSnapshot);
        Y_ABORT_UNLESS(Tables.empty());
        Orbit = std::move(ev->Get()->Orbit);

        const auto* msg = ev->Get();
        if (msg->Status == Ydb::StatusIds::SUCCESS) {
            Snapshot = IKqpGateway::TKqpSnapshot(msg->Snapshot.Step, msg->Snapshot.TxId);

            YDB_LOG_DEBUG("KqpSnapshotManager: acquired",
                {"snapshot", Snapshot});

            Send(ClientActorId, NActors::NewEvent<TEvKqpSnapshot::TEvCreateSnapshotResponse>(Snapshot, std::move(ev->Get()->SnapshotHandle), NKikimrIssues::TStatusIds::SUCCESS, /* issues */ NYql::TIssues{}, std::move(Orbit)),
                    0, Cookie);

            PassAway();
        } else {
            NYql::TIssues issues = msg->Issues;
            YDB_LOG_ERROR("KqpSnapshotManager: CreateSnapshot got unexpected",
                {"status", msg->Status},
                {"issues", issues});
            ReplyErrorAndDie(NKikimrIssues::TStatusIds::ERROR, std::move(issues));
        }
    }

    void HandleCleanup(TEvTxUserProxy::TEvProposeTransactionStatus::TPtr& ev) {
        Y_ABORT_UNLESS(!MvccSnapshot);

        using EStatus = TEvTxUserProxy::TEvProposeTransactionStatus::EStatus;

        const auto* msg = ev->Get();
        const auto status = static_cast<EStatus>(msg->Record.GetStatus());

        if (status == EStatus::ExecComplete && msg->Record.GetStatusCode() == NKikimrIssues::TStatusIds::SUCCESS) {
            Snapshot = IKqpGateway::TKqpSnapshot(msg->Record.GetStep(), msg->Record.GetTxId());

            YDB_LOG_DEBUG("Snapshot manager created snapshot in cleanup state and will discard it",
                {"snapshotStep", Snapshot.Step},
                {"snapshotTxId", Snapshot.TxId});

            SendDiscard();
        }

        NYql::TIssues issues;
        NYql::IssuesFromMessage(msg->Record.GetIssues(), issues);
        issues.AddIssue("stale propose TEvProposeTransactionStatus in cleanup state");

        Send(ClientActorId, NActors::NewEvent<TEvKqpSnapshot::TEvCreateSnapshotResponse>(
            IKqpGateway::TKqpSnapshot::InvalidSnapshot, TSnapshotHandle(), NKikimrIssues::TStatusIds::TIMEOUT, std::move(issues), std::move(Orbit)),
            0, Cookie);

        PassAway();
    }

    void Handle(TEvTxUserProxy::TEvProposeTransactionStatus::TPtr& ev) {
        Y_ABORT_UNLESS(!MvccSnapshot);

        using EStatus = TEvTxUserProxy::TEvProposeTransactionStatus::EStatus;

        const auto* msg = ev->Get();
        const auto status = static_cast<EStatus>(msg->Record.GetStatus());

        if (status == EStatus::ExecComplete && msg->Record.GetStatusCode() == NKikimrIssues::TStatusIds::SUCCESS) {
            Snapshot = IKqpGateway::TKqpSnapshot(msg->Record.GetStep(), msg->Record.GetTxId());

            YDB_LOG_DEBUG("Snapshot manager created snapshot",
                {"snapshotStep", Snapshot.Step},
                {"snapshotTxId", Snapshot.TxId});

            Send(ClientActorId, NActors::NewEvent<TEvKqpSnapshot::TEvCreateSnapshotResponse>(Snapshot, TSnapshotHandle(), NKikimrIssues::TStatusIds::SUCCESS, /* issues */ NYql::TIssues{}, std::move(Orbit)),
                0, Cookie);

            Become(&TThis::StateRefreshing);
            ScheduleRefresh();
        } else {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(msg->Record.GetIssues(), issues);

            YDB_LOG_ERROR("KqpSnapshotManager: CreateSnapshot got unexpected status",
                {"status", status},
                {"issues", issues});
            ReplyErrorAndDie(msg->Record.GetStatusCode(), std::move(issues));
        }
    }

    STATEFN(StateRefreshing) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvents::TEvWakeup, HandleRefreshTimeout);
            hFunc(TEvTxUserProxy::TEvProposeTransactionStatus, HandleRefreshStatus);
            hFunc(TEvKqpSnapshot::TEvDiscardSnapshot, HandleRefreshing);
            hFunc(TEvents::TEvPoison, Handle);
            default:
                HandleUnexpectedEvent("Refreshing", ev->GetTypeRewrite());
        }
    }

    void HandleRefreshTimeout(TEvents::TEvWakeup::TPtr&) {
        auto req = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        req->Record.SetExecTimeoutPeriod(RequestTimeout.MilliSeconds());
        req->Record.SetDatabaseName(Database);
        auto* refreshSnapshot = req->Record.MutableTransaction()->MutableRefreshVolatileSnapshot();
        for (const auto& table : Tables) {
            auto* target = refreshSnapshot->AddTables();
            target->SetTablePath(table.GetTablePath());
            if (table.HasKeyRange()) {
                target->MutableKeyRange()->CopyFrom(table.GetKeyRange());
            }
        }
        refreshSnapshot->SetIgnoreSystemViews(true);
        refreshSnapshot->SetSnapshotStep(Snapshot.Step);
        refreshSnapshot->SetSnapshotTxId(Snapshot.TxId);

        YDB_LOG_DEBUG("KqpSnapshotManager: refreshing snapshot");

        Send(MakeTxProxyID(), req.Release());
        ScheduleRefresh();
    }

    void HandleRefreshStatus(TEvTxUserProxy::TEvProposeTransactionStatus::TPtr& ev) {
        using EStatus = TEvTxUserProxy::TEvProposeTransactionStatus::EStatus;

        const auto* msg = ev->Get();
        const auto status = static_cast<EStatus>(msg->Record.GetStatus());
        if (status != EStatus::ExecComplete || msg->Record.GetStatusCode() != NKikimrIssues::TStatusIds::SUCCESS) {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(msg->Record.GetIssues(), issues);

            YDB_LOG_ERROR("KqpSnapshotManager: RefreshSnapshot got unexpected",
                {"status", status},
                {"issues", issues});
            ReplyErrorAndDie(msg->Record.GetStatusCode(), std::move(issues));
        }
    }

    void HandleAwaitCreation(TEvKqpSnapshot::TEvDiscardSnapshot::TPtr&) {
        YDB_LOG_DEBUG("KqpSnapshotManager: discarding snapshot in awaitCreation state; goto cleanup");
        Become(&TThis::StateCleanup);
    }

    void HandleRefreshing(TEvKqpSnapshot::TEvDiscardSnapshot::TPtr&) {
        YDB_LOG_WARN("KqpSnapshotManager: discarding snapshot; our shutting down",
            {"snapshot", Snapshot});
        SendDiscard();
        PassAway();
    }

    void Handle(TEvents::TEvPoison::TPtr&) {
        YDB_LOG_DEBUG("KqpSnapshotManager: shutting down on timeout");
        ReplyErrorAndDie(NKikimrIssues::TStatusIds::TIMEOUT, {});
    }

private:
    void SendDiscard() {
        auto req = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        req->Record.SetExecTimeoutPeriod(RequestTimeout.MilliSeconds());
        req->Record.SetDatabaseName(Database);
        auto* discardSnapshot = req->Record.MutableTransaction()->MutableDiscardVolatileSnapshot();
        for (const auto& table : Tables) {
            auto* target = discardSnapshot->AddTables();
            target->SetTablePath(table.GetTablePath());
            if (table.HasKeyRange()) {
                target->MutableKeyRange()->CopyFrom(table.GetKeyRange());
            }
        }
        discardSnapshot->SetIgnoreSystemViews(true);
        discardSnapshot->SetSnapshotStep(Snapshot.Step);
        discardSnapshot->SetSnapshotTxId(Snapshot.TxId);

        Send(MakeTxProxyID(), req.Release());
    }

    void ScheduleRefresh() {
        Schedule(RefreshInterval, NActors::NewEvent<TEvents::TEvWakeup>());
    }

    void HandleUnexpectedEvent(const TString& state, ui32 eventType) {
        YDB_LOG_ERROR("KqpSnapshotManager: unexpected event, event",
            {"state", state},
            {"type", eventType});
        ReplyErrorAndDie(NKikimrIssues::TStatusIds::INTERNAL_ERROR, {});
    }

    void ReplyErrorAndDie(NKikimrIssues::TStatusIds::EStatusCode status, NYql::TIssues&& issues) {
        if (CurrentStateFunc() == &TThis::StateAwaitCreation || CurrentStateFunc() == &TThis::StateAwaitAcquireResult) {
            Send(ClientActorId, NActors::NewEvent<TEvKqpSnapshot::TEvCreateSnapshotResponse>(
                IKqpGateway::TKqpSnapshot::InvalidSnapshot, TSnapshotHandle(), status, std::move(issues), std::move(Orbit)),
                0, Cookie);
        } else {
            SendDiscard();
        }
        PassAway();
    }

    static TDuration MultiplyWithSaturation(TDuration duration, double value) {
        return TDuration::FromValue(Min(duration.GetValue() * value, MaxFloor<TDuration::TValue>()));
    }

private:
    const TString Database;
    const std::optional<TTableId> DatabaseTable;
    TVector<NKikimrTxUserProxy::TCreateVolatileSnapshotTx::TTable> Tables;
    TVector<TTableId> TableIds;
    TString SessionId;
    NWilson::TTraceId AcquireTraceId;
    TActorId ClientActorId;
    IKqpGateway::TKqpSnapshot Snapshot;
    NLWTrace::TOrbit Orbit;
    ui64 Cookie = 0;

    bool MvccSnapshot = false;

    TSchedulerCookieHolder RequestTimeoutCookieHolder_;

    const double SnapshotToRequestTimeoutRatio = 1.5;
    const double RefreshToRequestTimeoutRatio = 0.5;
    const TDuration MaxRefreshDuration = TDuration::Seconds(10);
    const TDuration RequestTimeout;
    const TDuration SnapshotTimeout;
    const TDuration RefreshInterval;
};

} // anonymous namespace

IActor* CreateKqpSnapshotManager(const TString& database, TDuration queryTimeout, std::optional<TTableId> databaseTable) {
    return new TSnapshotManagerActor(database, queryTimeout, databaseTable);
}

} // namespace NKqp
} // namespace NKikimr
