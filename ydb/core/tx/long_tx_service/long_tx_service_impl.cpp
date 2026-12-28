#include "long_tx_service_impl.h"
#include "lwtrace_probes.h"
#include "snapshots_exchange.h"

#include <util/string/builder.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/path.h>
#include <ydb/core/mon/mon.h>
#include <ydb/core/protos/long_tx_service_config.pb.h>
#include <ydb/core/tx/long_tx_service/public/snapshot_handle.h>
#include <ydb/core/tx/long_tx_service/public/snapshot_registry.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/log.h>
#include <atomic>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::LONG_TX_SERVICE

LWTRACE_USING(LONG_TX_SERVICE_PROVIDER)

namespace NKikimr {
namespace NLongTxService {

static constexpr size_t MaxAcquireSnapshotInFlight = 4;
static constexpr TDuration AcquireSnapshotBatchDelay = TDuration::MicroSeconds(100);
static constexpr ui32 MaxAcquireSnapshotFreshnessRetries = 3;
static constexpr TDuration AcquireSnapshotRetryDelay = TDuration::MilliSeconds(100);
static constexpr TDuration RemoteLockTimeout = TDuration::Seconds(15);
static constexpr bool InterconnectUndeliveryBroken = true;

void TLongTxServiceActor::Bootstrap() {
    LogPrefix = TStringBuilder() << "TLongTxService [Node " << SelfId().NodeId() << "] ";
    RegisterLongTxServiceProbes();

    Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvSnapshotMaintenance>());

    if (NActors::TMon* mon = AppData()->Mon) {
        NMonitoring::TIndexMonPage* actorsMonPage = mon->RegisterIndexPage("actors", "Actors");
        NMonitoring::TIndexMonPage* longTxMonPage = actorsMonPage->RegisterIndexPage(
            "long_tx_service", "Long Tx Service");
        mon->RegisterActorPage(longTxMonPage, "locks", "Locks",
            false, TActivationContext::ActorSystem(), SelfId());
        mon->RegisterActorPage(longTxMonPage, "snapshots", "Snapshots",
            false, TActivationContext::ActorSystem(), SelfId());
    }

    YDB_LOG_NOTICE("Started,",
        {"logPrefix", LogPrefix},
        {"selfId", SelfId()});
    Become(&TThis::StateWork);
}

void TLongTxServiceActor::TSessionSubscribeActor::Subscribe(const TActorId& sessionId) {
    Send(sessionId, NActors::NewEvent<TEvents::TEvSubscribe>(), IEventHandle::FlagTrackDelivery);
}

void TLongTxServiceActor::TSessionSubscribeActor::Handle(TEvInterconnect::TEvNodeConnected::TPtr&) {
    // nothing
}

void TLongTxServiceActor::TSessionSubscribeActor::Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
    if (Self) {
        Self->OnSessionDisconnected(ev->Sender);
    }
}

void TLongTxServiceActor::TSessionSubscribeActor::Handle(TEvents::TEvUndelivered::TPtr& ev) {
    if (Self) {
        Self->OnSessionDisconnected(ev->Sender);
    }
}

TLongTxServiceActor::TSessionState& TLongTxServiceActor::SubscribeToSession(const TActorId& sessionId) {
    auto it = Sessions.find(sessionId);
    if (it != Sessions.end()) {
        return it->second;
    }
    if (!SessionSubscribeActor) {
        SessionSubscribeActor = new TSessionSubscribeActor(this);
        RegisterWithSameMailbox(SessionSubscribeActor);
    }
    SessionSubscribeActor->Subscribe(sessionId);
    return Sessions[sessionId];
}

void TLongTxServiceActor::OnSessionDisconnected(const TActorId& sessionId) {
    auto itSession = Sessions.find(sessionId);
    if (itSession == Sessions.end()) {
        return;
    }
    auto& session = itSession->second;
    for (ui64 lockId : session.SubscribedLocks) {
        auto itLock = Locks.find(lockId);
        if (itLock != Locks.end()) {
            itLock->second.RemoteSubscribers.erase(sessionId);
        }
    }
    session.SubscribedLocks.clear();
    Sessions.erase(itSession);
}

void TLongTxServiceActor::HandlePoison() {
    if (SessionSubscribeActor) {
        SessionSubscribeActor->PassAway();
        SessionSubscribeActor->Self = nullptr;
        SessionSubscribeActor = nullptr;
    }
    if (SnapshotsExchangeActorId) {
        Send(SnapshotsExchangeActorId, new TEvents::TEvPoison());
    }
    PassAway();
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvBeginTx::TPtr& ev) {
    const auto* msg = ev->Get();
    const TString& databaseName = msg->Record.GetDatabaseName();

    YDB_LOG_DEBUG("Received TEvBeginTx",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender});

    switch (msg->Record.GetMode()) {
        case NKikimrLongTxService::TEvBeginTx::MODE_READ_ONLY:
        case NKikimrLongTxService::TEvBeginTx::MODE_READ_WRITE: {
            TLongTxId txId;
            if (msg->Record.GetMode() == NKikimrLongTxService::TEvBeginTx::MODE_READ_WRITE) {
                auto now = TActivationContext::Now();
                txId.UniqueId = IdGenerator.Next(now);
                txId.NodeId = SelfId().NodeId();
            }
            auto& dbState = DatabaseSnapshots[databaseName];
            auto& req = dbState.PendingBeginTxRequests.emplace_back();
            req.TxId = txId;
            req.Sender = ev->Sender;
            req.Cookie = ev->Cookie;
            ScheduleAcquireSnapshot(databaseName, dbState);
            return;
        }
        case NKikimrLongTxService::TEvBeginTx::MODE_WRITE_ONLY: {
            TLongTxId txId;
            auto now = TActivationContext::Now();
            txId.UniqueId = IdGenerator.Next(now);
            txId.NodeId = SelfId().NodeId();
            Y_ABORT_UNLESS(!Transactions.contains(txId.UniqueId));
            auto& tx = Transactions[txId.UniqueId];
            tx.TxId = txId;
            tx.DatabaseName = databaseName;
            tx.State = ETxState::Active;
            YDB_LOG_DEBUG("Created new",
                {"logPrefix", LogPrefix},
                {"longTxId", txId});
            Send(ev->Sender, new TEvLongTxService::TEvBeginTxResult(txId), 0, ev->Cookie);
            return;
        }
        default: {
            NYql::TIssues issues;
            issues.AddIssue("Unsupported transaction mode");
            Send(ev->Sender, new TEvLongTxService::TEvBeginTxResult(Ydb::StatusIds::BAD_REQUEST, std::move(issues)), 0, ev->Cookie);
            return;
        }
    }
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvCommitTx::TPtr& ev) {
    const auto* msg = ev->Get();

    YDB_LOG_DEBUG("Received TEvCommitTx",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"longTxId", msg->GetLongTxId()});

    TLongTxId txId = msg->GetLongTxId();
    if (!txId.IsWritable()) {
        Send(ev->Sender, new TEvLongTxService::TEvCommitTxResult(Ydb::StatusIds::SUCCESS), 0, ev->Cookie);
        return;
    }

    if (txId.NodeId != SelfId().NodeId()) {
        return SendProxyRequest(txId.NodeId, ERequestType::Commit, std::move(ev));
    }

    auto it = Transactions.find(txId.UniqueId);
    if (it == Transactions.end() || it->second.State == ETxState::Uninitialized) {
        return SendReply(ERequestType::Commit, ev->Sender, ev->Cookie,
            Ydb::StatusIds::BAD_SESSION, TStringBuilder()
                << "Unknown transaction id: " << txId);
    }

    auto& tx = it->second;
    if (tx.ColumnShardWrites.empty()) {
        // There's nothing to commit, so just reply with success
        Send(ev->Sender, new TEvLongTxService::TEvCommitTxResult(Ydb::StatusIds::SUCCESS), 0, ev->Cookie);
        YDB_LOG_DEBUG("Committed without side-effects",
            {"logPrefix", LogPrefix},
            {"longTxId", txId});
        Transactions.erase(it);
        return;
    }

    tx.Committers.push_back(TSenderId{ ev->Sender, ev->Cookie });
    if (tx.State == ETxState::Committing) {
        return;
    }

    Y_ABORT_UNLESS(tx.State == ETxState::Active);
    Y_ABORT_UNLESS(!tx.CommitActor);
    StartCommitActor(tx);
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvCommitTxResult::TPtr& ev) {
    ui32 nodeId = ev->Sender.NodeId();
    auto* node = ProxyNodes.FindPtr(nodeId);
    if (!node) {
        YDB_LOG_DEBUG("Ignored unexpected TEvCommitTxResult from node",
            {"logPrefix", LogPrefix},
            {"nodeId", nodeId});
        return;
    }

    auto it = node->ActiveRequests.find(ev->Cookie);
    if (it == node->ActiveRequests.end() || it->second.Type != ERequestType::Commit) {
        YDB_LOG_DEBUG("Ignored unexpected TEvCommitTxResult from node with cookie",
            {"logPrefix", LogPrefix},
            {"nodeId", nodeId},
            {"cookie", ev->Cookie});
        return;
    }

    Send(it->second.Sender, ev->Release().Release(), 0, it->second.Cookie);
    node->ActiveRequests.erase(it);
}

void TLongTxServiceActor::Handle(TEvPrivate::TEvCommitFinished::TPtr& ev) {
    const auto* msg = ev->Get();

    auto it = Transactions.find(msg->TxId.UniqueId);
    Y_ABORT_UNLESS(it != Transactions.end());
    auto& tx = it->second;
    Y_DEBUG_ABORT_UNLESS(tx.TxId == msg->TxId);

    for (auto& c : tx.Committers) {
        SendReplyIssues(ERequestType::Commit, c.Sender, c.Cookie, msg->Status, msg->Issues);
    }
    Transactions.erase(it);
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvRollbackTx::TPtr& ev) {
    const auto* msg = ev->Get();

    YDB_LOG_DEBUG("Received TEvRollbackTx",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"longTxId", msg->GetLongTxId()});

    TLongTxId txId = msg->GetLongTxId();
    if (!txId.IsWritable()) {
        Send(ev->Sender, new TEvLongTxService::TEvRollbackTxResult(Ydb::StatusIds::SUCCESS), 0, ev->Cookie);
        return;
    }

    if (txId.NodeId != SelfId().NodeId()) {
        return SendProxyRequest(txId.NodeId, ERequestType::Rollback, std::move(ev));
    }

    auto it = Transactions.find(txId.UniqueId);
    if (it == Transactions.end() || it->second.State == ETxState::Uninitialized) {
        return SendReply(ERequestType::Rollback, ev->Sender, ev->Cookie,
            Ydb::StatusIds::BAD_SESSION, TStringBuilder()
                << "Unknown transaction id: " << txId);
    }

    auto& tx = it->second;
    if (tx.State == ETxState::Committing) {
        // TODO: could we try to abort?
        return SendReply(ERequestType::Rollback, ev->Sender, ev->Cookie,
            Ydb::StatusIds::SESSION_BUSY, TStringBuilder()
                << "Cannot rollback committing transaction id: " << txId);
    }

    Send(ev->Sender, new TEvLongTxService::TEvRollbackTxResult(Ydb::StatusIds::SUCCESS), 0, ev->Cookie);
    YDB_LOG_DEBUG("Erased",
        {"logPrefix", LogPrefix},
        {"longTxId", txId});
    Transactions.erase(it);
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvRollbackTxResult::TPtr& ev) {
    ui32 nodeId = ev->Sender.NodeId();
    auto* node = ProxyNodes.FindPtr(nodeId);
    if (!node) {
        YDB_LOG_DEBUG("Ignored unexpected TEvRollbackTxResult from node",
            {"logPrefix", LogPrefix},
            {"nodeId", nodeId});
        return;
    }

    auto it = node->ActiveRequests.find(ev->Cookie);
    if (it == node->ActiveRequests.end() || it->second.Type != ERequestType::Rollback) {
        YDB_LOG_DEBUG("Ignored unexpected TEvRollbackTxResult from node with cookie",
            {"logPrefix", LogPrefix},
            {"nodeId", nodeId},
            {"cookie", ev->Cookie});
        return;
    }

    Send(it->second.Sender, ev->Release().Release(), 0, it->second.Cookie);
    node->ActiveRequests.erase(it);
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvAttachColumnShardWrites::TPtr& ev) {
    const auto* msg = ev->Get();

    YDB_LOG_DEBUG("Received TEvAttachColumnShardWrites",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"longTxId", msg->GetLongTxId()});

    TLongTxId txId = msg->GetLongTxId();
    if (!txId.IsWritable()) {
        return SendReply(ERequestType::AttachColumnShardWrites, ev->Sender, ev->Cookie,
            Ydb::StatusIds::BAD_REQUEST, "Cannot attach writes to a read-only tx");
    }

    if (txId.NodeId != SelfId().NodeId()) {
        return SendProxyRequest(txId.NodeId, ERequestType::AttachColumnShardWrites, std::move(ev));
    }

    auto it = Transactions.find(txId.UniqueId);
    if (it == Transactions.end() || it->second.State == ETxState::Uninitialized) {
        return SendReply(ERequestType::AttachColumnShardWrites, ev->Sender, ev->Cookie,
            Ydb::StatusIds::BAD_SESSION, TStringBuilder()
                << "Unknown transaction id: " << txId);
    }

    auto& tx = it->second;
    if (tx.State != ETxState::Active) {
        return SendReply(ERequestType::AttachColumnShardWrites, ev->Sender, ev->Cookie,
            Ydb::StatusIds::UNDETERMINED, "Cannot attach new writes to the transaction");
    }

    for (const auto& write : msg->Record.GetWrites()) {
        const ui64 shardId = write.GetColumnShard();
        const ui64 writeId = write.GetWriteId();
        auto it = tx.ColumnShardWrites.find(shardId);
        if (it == tx.ColumnShardWrites.end()) {
            it = tx.ColumnShardWrites.emplace(shardId, TTransaction::TShardWriteIds()).first;
        }
        it->second.emplace_back(writeId);
    }

    Send(ev->Sender, new TEvLongTxService::TEvAttachColumnShardWritesResult(Ydb::StatusIds::SUCCESS), 0, ev->Cookie);
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvAttachColumnShardWritesResult::TPtr& ev) {
    ui32 nodeId = ev->Sender.NodeId();
    auto* node = ProxyNodes.FindPtr(nodeId);
    if (!node) {
        YDB_LOG_DEBUG("Ignored unexpected TEvAttachColumnShardWritesResult from node",
            {"logPrefix", LogPrefix},
            {"nodeId", nodeId});
        return;
    }

    auto it = node->ActiveRequests.find(ev->Cookie);
    if (it == node->ActiveRequests.end() || it->second.Type != ERequestType::AttachColumnShardWrites) {
        YDB_LOG_DEBUG("Ignored unexpected TEvAttachColumnShardWritesResult from node with cookie",
            {"logPrefix", LogPrefix},
            {"nodeId", nodeId},
            {"cookie", ev->Cookie});
        return;
    }

    Send(it->second.Sender, ev->Release().Release(), 0, it->second.Cookie);
    node->ActiveRequests.erase(it);
}

const TString& TLongTxServiceActor::GetDatabaseNameOrLegacyDefault(const TString& databaseName) {
    if (!databaseName.empty()) {
        return databaseName;
    }

    if (DefaultDatabaseName.empty()) {
        auto* appData = AppData();
        Y_ABORT_UNLESS(appData);
        Y_ABORT_UNLESS(appData->DomainsInfo);
        // Usually there's exactly one domain
        if (appData->EnableMvccSnapshotWithLegacyDomainRoot && Y_LIKELY(appData->DomainsInfo->Domain)) {
            DefaultDatabaseName = appData->DomainsInfo->GetDomain()->Name;
        }
    }

    return DefaultDatabaseName;
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvAcquireReadSnapshot::TPtr& ev) {
    if (Settings.Counters) {
        Settings.Counters->AcquireReadSnapshotInRequests->Inc();
    }

    auto* msg = ev->Get();
    const TString& databaseName = GetDatabaseNameOrLegacyDefault(msg->DatabaseName);
    YDB_LOG_DEBUG("Received TEvAcquireReadSnapshot from for database",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"databaseName", databaseName});

    LWTRACK(AcquireReadSnapshotRequest, msg->Orbit, databaseName);

    if (databaseName.empty()) {
        NYql::TIssues issues;
        issues.AddIssue("Cannot acquire snapshot for an unspecified database");
        Send(ev->Sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshotResult>(Ydb::StatusIds::SCHEME_ERROR, std::move(issues), std::move(msg->Orbit)), 0, ev->Cookie);
        return;
    }

    // TODO: we need to filter allowed databases

    if (msg->Snapshot) {
        RegisterRequestedSnapshot(ev, databaseName);
        return;
    }

    auto& state = DatabaseSnapshots[databaseName];
    {
        auto& req = state.PendingUserRequests.emplace_back();
        req.Sender = ev->Sender;
        req.Cookie = ev->Cookie;
        req.TableIds = std::move(msg->TableIds);
        req.SessionId = std::move(msg->SessionId);
        req.Orbit = std::move(msg->Orbit);
        req.Span = NWilson::TSpan(10, NWilson::TTraceId(ev->TraceId), "Snapshot request queue", NWilson::EFlags::AUTO_END);
        req.Span.Event("request queued");
    }

    if (Settings.Counters) {
        Settings.Counters->AcquireReadSnapshotInInFlight->Inc();
    }

    ScheduleAcquireSnapshot(databaseName, state);
}

void TLongTxServiceActor::RegisterRequestedSnapshot(
    TEvLongTxService::TEvAcquireReadSnapshot::TPtr& ev, const TString& databaseName) {
    auto* msg = ev->Get();
    const auto snapshot = *msg->Snapshot;
    if (!snapshot.Step || snapshot.Step == Max<ui64>()) {
        Send(ev->Sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshotResult>(Ydb::StatusIds::BAD_REQUEST,
                             NYql::TIssues{ NYql::TIssue("Invalid requested snapshot version") },
                             std::move(msg->Orbit)), 0, ev->Cookie);
        return;
    }
    if (!AppData()->FeatureFlags.GetEnableSnapshotsLocking()) {
        Send(ev->Sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshotResult>(Ydb::StatusIds::UNSUPPORTED,
                             NYql::TIssues{ NYql::TIssue("Explicit snapshot retention requires snapshots locking") },
                             std::move(msg->Orbit)), 0, ev->Cookie);
        return;
    }
    const ui64 oldestAllowedStep = GetOldestAllowedSnapshotStep();
    // Older versions may already have been absent from a collection that
    // authorized cleanup. Young versions are protected until publication by
    // the registry freshness floor and its promotion/clock-skew margin.
    if (snapshot.Step < oldestAllowedStep) {
        Send(ev->Sender,
            NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshotResult>(Ydb::StatusIds::PRECONDITION_FAILED,
                NYql::TIssues{ NYql::TIssue(
                    TStringBuilder() << "Requested snapshot " << snapshot << " is outside the safe registration window"
                                     << "; minimum step: " << oldestAllowedStep) }, std::move(msg->Orbit)), 0,
            ev->Cookie);
        return;
    }

    NKqp::TSnapshotHandle handle;
    TLocalSnapshotInfo info(snapshot, ev->Sender, std::move(msg->TableIds), std::move(msg->SessionId));
    handle = NKqp::TSnapshotHandle(info.AliveFlag);
    if (!LocalSnapshotsStorage->Insert(std::move(info))) {
        Send(ev->Sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshotResult>(Ydb::StatusIds::BAD_REQUEST,
                             NYql::TIssues{ NYql::TIssue("Snapshot already registered by this actor") },
                             std::move(msg->Orbit)), 0, ev->Cookie);
        return;
    }
    Send(ev->Sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshotResult>(databaseName, snapshot, std::move(handle),
                         std::move(msg->Orbit)), 0, ev->Cookie);
    return;
}

ui64 TLongTxServiceActor::GetOldestAllowedSnapshotStep() const {
    const auto promotionTime =
        TDuration::Seconds(AppData()->LongTxServiceConfig.GetLocalSnapshotPromotionTimeSeconds());
    return PromotionCutoffStep(AppData()->TimeProvider->Now(), promotionTime);
}

void TLongTxServiceActor::ScheduleAcquireSnapshot(const TString& databaseName, TDatabaseSnapshotState& state) {
    Y_ABORT_UNLESS(state.PendingUserRequests || state.PendingBeginTxRequests);

    if (state.FlushPending || state.ActiveRequests.size() >= MaxAcquireSnapshotInFlight) {
        return;
    }

    YDB_LOG_DEBUG("Scheduling TEvAcquireSnapshotFlush for database",
        {"logPrefix", LogPrefix},
        {"databaseName", databaseName});
    Schedule(AcquireSnapshotBatchDelay, NActors::NewEvent<TEvPrivate::TEvAcquireSnapshotFlush>(databaseName));
    state.FlushPending = true;
}

void TLongTxServiceActor::Handle(TEvPrivate::TEvAcquireSnapshotFlush::TPtr& ev) {
    const auto* msg = ev->Get();
    YDB_LOG_DEBUG("Received TEvAcquireSnapshotFlush for database",
        {"logPrefix", LogPrefix},
        {"databaseName", msg->DatabaseName});

    auto& state = DatabaseSnapshots[msg->DatabaseName];
    Y_ABORT_UNLESS(state.FlushPending);
    Y_ABORT_UNLESS(state.PendingUserRequests || state.PendingBeginTxRequests);
    state.FlushPending = false;

    StartAcquireSnapshotActor(msg->DatabaseName, state);
}

void TLongTxServiceActor::Handle(TEvPrivate::TEvAcquireSnapshotRetry::TPtr& ev) {
    const auto requestId = ev->Get()->RequestId;
    const auto* req = AcquireSnapshotInFlight.FindPtr(requestId);
    Y_ABORT_UNLESS(req, "Unexpected retry for request that is not inflight");
    StartAcquireSnapshotAttempt(requestId, req->DatabaseName);
}

void TLongTxServiceActor::Handle(TEvPrivate::TEvAcquireSnapshotFinished::TPtr& ev) {
    const auto* msg = ev->Get();
    YDB_LOG_DEBUG("Received TEvAcquireSnapshotFinished,",
        {"logPrefix", LogPrefix},
        {"cookie", ev->Cookie});

    auto* req = AcquireSnapshotInFlight.FindPtr(ev->Cookie);
    Y_ABORT_UNLESS(req, "Unexpected reply for request that is not inflight");
    TString databaseName = req->DatabaseName;

    auto* state = DatabaseSnapshots.FindPtr(databaseName);
    Y_ABORT_UNLESS(state && state->ActiveRequests.contains(ev->Cookie), "Unexpected database snapshot state");

    auto status = msg->Status;
    NYql::TIssues issues = msg->Issues;
    const bool snapshotsLockingEnabled = AppData()->FeatureFlags.GetEnableSnapshotsLocking();
    if (status == Ydb::StatusIds::SUCCESS && snapshotsLockingEnabled) {
        const ui64 oldestAllowedStep = GetOldestAllowedSnapshotStep();
        // Validate in the parent before replying or registering retention:
        // even a fresh coordinator result may become unsafe while delayed.
        if (msg->Snapshot.Step < oldestAllowedStep) {
            YDB_LOG_DEBUG("Acquired snapshot is outside the safe registration window,",
                {"logPrefix", LogPrefix},
                {"snapshot", msg->Snapshot},
                {"minimumStep", oldestAllowedStep},
                {"freshnessRetries", req->FreshnessRetries});
            if (req->FreshnessRetries < MaxAcquireSnapshotFreshnessRetries) {
                ++req->FreshnessRetries;
                req->Span.Event("freshness retry scheduled", {{"retry", static_cast<i64>(req->FreshnessRetries)}});
                Schedule(AcquireSnapshotRetryDelay, NActors::NewEvent<TEvPrivate::TEvAcquireSnapshotRetry>(ev->Cookie));
                return;
            }
            status = Ydb::StatusIds::UNAVAILABLE;
            issues.AddIssue(TStringBuilder() << "Cannot acquire a snapshot within the safe registration window"
                                            << " after " << req->FreshnessRetries << " freshness retries"
                                            << " (retry delay: " << AcquireSnapshotRetryDelay.MilliSeconds() << " ms)"
                                            << "; snapshot: " << msg->Snapshot << "; minimum step: " << oldestAllowedStep);
        }
    }

    if (status == Ydb::StatusIds::SUCCESS) {
        for (auto& beginReq : req->BeginTxRequests) {
            auto txId = beginReq.TxId;
            txId.Snapshot = msg->Snapshot;
            if (txId.IsWritable()) {
                Y_ABORT_UNLESS(!Transactions.contains(txId.UniqueId));
                auto& tx = Transactions[txId.UniqueId];
                tx.TxId = txId;
                tx.DatabaseName = databaseName;
                tx.State = ETxState::Active;
                YDB_LOG_DEBUG("Created new read-write",
                    {"logPrefix", LogPrefix},
                    {"longTxId", txId});
            } else {
                YDB_LOG_DEBUG("Created new read-only",
                    {"logPrefix", LogPrefix},
                    {"longTxId", txId});
            }
            Send(beginReq.Sender, new TEvLongTxService::TEvBeginTxResult(txId), 0, beginReq.Cookie);
        }
        for (auto& userReq : req->UserRequests) {
            NKqp::TSnapshotHandle snapshotHandle;
            if (snapshotsLockingEnabled) {
                TLocalSnapshotInfo snapshotInfo(msg->Snapshot, userReq.Sender, std::move(userReq.TableIds), std::move(userReq.SessionId));
                snapshotHandle = NKqp::TSnapshotHandle(snapshotInfo.AliveFlag);
                if (!LocalSnapshotsStorage->Insert(std::move(snapshotInfo))) {
                    LWTRACK(AcquireReadSnapshotFailure, userReq.Orbit, int(Ydb::StatusIds::BAD_REQUEST));
                    Send(userReq.Sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshotResult>(Ydb::StatusIds::BAD_REQUEST,
                                             NYql::TIssues{ NYql::TIssue("Snapshot already registered by this actor") },
                                             std::move(userReq.Orbit)), 0, userReq.Cookie, userReq.Span.GetTraceId());
                    userReq.Span.EndError("snapshot registration failed");
                    continue;
                }
            }

            LWTRACK(AcquireReadSnapshotSuccess, userReq.Orbit, msg->Snapshot.Step, msg->Snapshot.TxId);
            Send(userReq.Sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshotResult>(databaseName, msg->Snapshot, std::move(snapshotHandle), std::move(userReq.Orbit)), 0, userReq.Cookie, userReq.Span.GetTraceId());
            userReq.Span.EndOk();
        }
    } else {
        for (auto& userReq : req->UserRequests) {
            LWTRACK(AcquireReadSnapshotFailure, userReq.Orbit, int(status));
            Send(userReq.Sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshotResult>(status, issues, std::move(userReq.Orbit)), 0, userReq.Cookie, userReq.Span.GetTraceId());
            userReq.Span.EndError("snapshot acquisition failed");
        }
        for (auto& beginReq : req->BeginTxRequests) {
            Send(beginReq.Sender, new TEvLongTxService::TEvBeginTxResult(status, issues), 0, beginReq.Cookie);
        }
    }

    if (Settings.Counters) {
        Settings.Counters->AcquireReadSnapshotInInFlight->Sub(req->UserRequests.size());
        Settings.Counters->AcquireReadSnapshotOutInFlight->Dec();
    }

    req->Span.Attribute("ydb.snapshot.status", static_cast<i64>(status));
    req->Span.Attribute("ydb.snapshot.freshness_retries", static_cast<i64>(req->FreshnessRetries));
    if (status == Ydb::StatusIds::SUCCESS) {
        req->Span.EndOk();
    } else {
        req->Span.EndError("snapshot acquisition failed");
    }
    state->ActiveRequests.erase(ev->Cookie);
    AcquireSnapshotInFlight.erase(ev->Cookie);

    if (state->FlushPending) {
        // A next flush message is pending for this database
        return;
    }

    if (state->PendingUserRequests || state->PendingBeginTxRequests) {
        // We have just finished one request and may start another one
        StartAcquireSnapshotActor(databaseName, *state);
        return;
    }

    // There is nothing to track for this database, free resources
    if (state->ActiveRequests.empty()) {
        DatabaseSnapshots.erase(databaseName);
        return;
    }
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvRegisterLock::TPtr& ev) {
    auto* msg = ev->Get();
    ui64 lockId = msg->LockId;
    TInstant lockTimestamp = msg->LockTimestamp;
    YDB_LOG_DEBUG("Received TEvRegisterLock",
        {"logPrefix", LogPrefix},
        {"lockId", lockId},
        {"lockTimestamp", lockTimestamp});

    Y_ABORT_UNLESS(lockId, "Unexpected registration of a zero LockId");

    auto& lock = Locks.try_emplace(lockId, lockId).first->second;
    ++lock.RefCount;
    if (lockTimestamp && !lock.Timestamp) {
        lock.Timestamp = lockTimestamp;
    }
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvUnregisterLock::TPtr& ev) {
    auto* msg = ev->Get();
    ui64 lockId = msg->LockId;
    YDB_LOG_DEBUG("Received TEvUnregisterLock",
        {"logPrefix", LogPrefix},
        {"lockId", lockId});

    auto it = Locks.find(lockId);
    if (it == Locks.end()) {
        return;
    }

    auto& lock = it->second;
    Y_ABORT_UNLESS(lock.RefCount > 0);
    if (0 == --lock.RefCount) {
        for (auto& pr : lock.LocalSubscribers) {
            Send(pr.first,
                new TEvLongTxService::TEvLockStatus(
                    lockId, SelfId().NodeId(),
                    NKikimrLongTxService::TEvLockStatus::STATUS_NOT_FOUND),
                0, pr.second);
        }
        for (auto& prSession : lock.RemoteSubscribers) {
            TActorId sessionId = prSession.first;
            for (const auto& pr : prSession.second) {
                SendViaSession(
                    sessionId, pr.first,
                    new TEvLongTxService::TEvLockStatus(
                        lockId, SelfId().NodeId(),
                        NKikimrLongTxService::TEvLockStatus::STATUS_NOT_FOUND),
                    0, pr.second);
            }
            auto itSession = Sessions.find(sessionId);
            if (itSession != Sessions.end()) {
                itSession->second.SubscribedLocks.erase(lockId);
            }
        }

        UnlinkWaitNode(lock.WaitNode);

        Locks.erase(it);
    }
}

TLongTxServiceActor::TProxyLockState&
TLongTxServiceActor::SubscribeToProxyLock(TProxyNodeState& node, ui64 lockId) {
    auto emplaceRes = node.Locks.try_emplace(lockId, lockId, node);
    if (Settings.Counters && emplaceRes.second) {
        Settings.Counters->RemoteLockSubscriptions->Inc();
    }
    auto& lock = emplaceRes.first->second;
    if (lock.State == EProxyLockState::Subscribed) {
        return lock;
    }

    // Send subscription request immediately if node is already connected
    if (node.State == EProxyState::Connected && lock.Cookie == 0) {
        lock.Cookie = ++LastCookie;
        node.CookieToLock[lock.Cookie] = lockId;

        auto subscribeEv = MakeHolder<TEvLongTxService::TEvSubscribeLock>(lockId, node.NodeId);
        for (const auto& edge : lock.WaitNode.Blockers) {
            if (edge.Id.OwnerId.NodeId() == SelfId().NodeId()) {
                subscribeEv->AddLocalWaitEdge(edge.Id, edge.Blocker.LockInfo(SelfId()));
            }
        }

        SendViaSession(
            node.Session, MakeLongTxServiceID(node.NodeId),
            subscribeEv.Release(), IEventHandle::FlagTrackDelivery, lock.Cookie);
    }

    // Otherwise the TEvSubscribeLock will be sent in the TEvNodeConnected handler.
    return lock;
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvSubscribeLock::TPtr& ev) {
    auto& record = ev->Get()->Record;
    ui64 lockId = record.GetLockId();
    ui32 lockNode = record.GetLockNode();
    YDB_LOG_DEBUG("Received TEvSubscribeLock from",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"lockId", lockId},
        {"lockNode", lockNode});

    if (!lockId) {
        SendViaSession(
            ev->InterconnectSession, ev->Sender,
            new TEvLongTxService::TEvLockStatus(
                lockId, lockNode,
                NKikimrLongTxService::TEvLockStatus::STATUS_UNAVAILABLE),
            0, ev->Cookie);
        return;
    }

    // For remote locks we start a proxy subscription
    if (lockNode != SelfId().NodeId()) {
        auto& node = ConnectProxyNode(lockNode);
        if (node.State == EProxyState::Disconnected) {
            // Looks like there's no proxy for this node
            Send(ev->Sender,
                new TEvLongTxService::TEvLockStatus(
                    lockId, lockNode,
                    NKikimrLongTxService::TEvLockStatus::STATUS_UNAVAILABLE),
                0, ev->Cookie);
            return;
        }

        auto& lock = SubscribeToProxyLock(node, lockId);

        if (lock.State == EProxyLockState::Subscribed) {
            Send(ev->Sender,
                new TEvLongTxService::TEvLockStatus(
                    lockId, lockNode,
                    NKikimrLongTxService::TEvLockStatus::STATUS_SUBSCRIBED,
                    lock.Timestamp),
                0, ev->Cookie);
            lock.RepliedSubscribers[ev->Sender] = ev->Cookie;
        } else {
            lock.NewSubscribers[ev->Sender] = ev->Cookie;
            lock.RepliedSubscribers.erase(ev->Sender);
        }

        return;
    }

    auto it = Locks.find(lockId);
    if (it == Locks.end()) {
        SendViaSession(
            ev->InterconnectSession, ev->Sender,
            new TEvLongTxService::TEvLockStatus(
                lockId, lockNode,
                NKikimrLongTxService::TEvLockStatus::STATUS_NOT_FOUND),
            0, ev->Cookie);
        return;
    }

    auto& lock = it->second;

    auto statusEv = MakeHolder<TEvLongTxService::TEvLockStatus>(
        lockId, lockNode,
        NKikimrLongTxService::TEvLockStatus::STATUS_SUBSCRIBED,
        lock.Timestamp);

    if (ev->InterconnectSession) {
        // Sync wait edges of the local lock that are local to the sender node, and notify subscribers.
        // Do it before we add the new subscriber because it does not need this update.

        SyncLockWaitEdgesSubset(
            TLockStateHandle{lock}, record.GetLocalWaitEdges(),
            [&](const TWaitEdgeId& id) { return id.OwnerId.NodeId() == ev->Sender.NodeId(); });

        // Now add the new subscriber.

        auto& session = SubscribeToSession(ev->InterconnectSession);
        session.SubscribedLocks.insert(lockId);
        lock.RemoteSubscribers[ev->InterconnectSession][ev->Sender] = ev->Cookie;

        for (const auto& edge : lock.WaitNode.Blockers) {
            if (edge.Id.OwnerId.NodeId() != ev->Sender.NodeId()) {
                // Send edges that are not local to the requester.
                statusEv->AddWaitEdge(
                    edge.Id, edge.Blocker.LockInfo(SelfId()));
            }
        }
    } else {
        lock.LocalSubscribers[ev->Sender] = ev->Cookie;
    }

    SendViaSession(
        ev->InterconnectSession, ev->Sender,
        statusEv.Release(), 0, ev->Cookie);
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvLockStatus::TPtr& ev) {
    auto* msg = ev->Get();
    auto& record = msg->Record;
    ui64 lockId = record.GetLockId();
    ui32 lockNode = record.GetLockNode();
    auto lockStatus = record.GetStatus();
    auto lockTimestamp = msg->GetLockTimestamp();
    YDB_LOG_DEBUG("Received TEvLockStatus from",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"lockId", lockId},
        {"lockNode", lockNode},
        {"lockStatus", lockStatus},
        {"lockTimestamp", lockTimestamp});

    auto* node = ProxyNodes.FindPtr(lockNode);
    if (!node || node->State != EProxyState::Connected) {
        // Ignore replies from unexpected nodes
        return;
    }

    if (ev->InterconnectSession != node->Session) {
        // Ignore replies that arrived via unexpected sessions
        return;
    }

    auto itLock = node->Locks.find(lockId);
    if (itLock == node->Locks.end()) {
        // Ignore replies for locks without subscriptions
        return;
    }

    auto& lock = itLock->second;

    if (lock.Cookie != ev->Cookie) {
        // Ignore replies that don't have a matching cookie
        return;
    }

    // Make sure lock is removed from expire queue
    if (node->LockExpireQueue.Has(&lock)) {
        node->LockExpireQueue.Remove(&lock);
    }

    // Special handling for successful lock subscriptions
    if (lockStatus == NKikimrLongTxService::TEvLockStatus::STATUS_SUBSCRIBED) {
        lock.State = EProxyLockState::Subscribed;
        bool gotTimestamp = false;
        if (!lock.TimestampReady) {
            lock.Timestamp = lockTimestamp;
            lock.TimestampReady = true;
            gotTimestamp = true;
        }
        for (auto& pr : lock.NewSubscribers) {
            Send(pr.first,
                new TEvLongTxService::TEvLockStatus(lockId, lockNode, lockStatus, lock.Timestamp),
                0, pr.second);
            lock.RepliedSubscribers[pr.first] = pr.second;
        }
        lock.NewSubscribers.clear();

        // Sync wait edges of the proxy lock except those that are local to us, and subscribe to locks
        // down the wait tree.

        SyncLockWaitEdgesSubset(
            TLockStateHandle{lock}, record.GetWaitEdges(),
            [&](const TWaitEdgeId& id) { return id.OwnerId.NodeId() != SelfId().NodeId(); });

        if (gotTimestamp && lock.WaitNode.Island) {
            ScheduleDeadlockDetection(*lock.WaitNode.Island, TDuration::Zero());
        }
        return;
    }

    // Treat any other status as a confirmed error, reply to all and remove the lock

    for (auto& pr : lock.RepliedSubscribers) {
        Send(pr.first,
            new TEvLongTxService::TEvLockStatus(lockId, lockNode, lockStatus),
            0, pr.second);
    }

    for (auto& pr : lock.NewSubscribers) {
        Send(pr.first,
            new TEvLongTxService::TEvLockStatus(lockId, lockNode, lockStatus),
            0, pr.second);
    }

    UnlinkWaitNode(lock.WaitNode);

    node->CookieToLock.erase(lock.Cookie);
    node->Locks.erase(itLock);
    if (Settings.Counters) {
        Settings.Counters->RemoteLockSubscriptions->Dec();
    }
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvUnsubscribeLock::TPtr& ev) {
    auto& record = ev->Get()->Record;
    ui64 lockId = record.GetLockId();
    ui32 lockNode = record.GetLockNode();
    YDB_LOG_DEBUG("Received TEvUnsubscribeLock from",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"lockId", lockId},
        {"lockNode", lockNode});

    if (!lockId) {
        return;
    }

    if (lockNode != SelfId().NodeId()) {
        auto* node = ProxyNodes.FindPtr(lockNode);
        if (!node) {
            return;
        }

        auto itLock = node->Locks.find(lockId);
        if (itLock == node->Locks.end()) {
            return;
        }

        auto& lock = itLock->second;
        lock.NewSubscribers.erase(ev->Sender);
        lock.RepliedSubscribers.erase(ev->Sender);

        if (lock.Empty()) {
            // We don't need this lock anymore, unsubscribe if the node is already connected
            if (node->State == EProxyState::Connected) {
                SendViaSession(
                    node->Session, MakeLongTxServiceID(lockNode),
                    new TEvLongTxService::TEvUnsubscribeLock(lockId, lockNode));
            }
            if (node->LockExpireQueue.Has(&lock)) {
                node->LockExpireQueue.Remove(&lock);
            }
            node->CookieToLock.erase(lock.Cookie);
            node->Locks.erase(itLock);
            if (Settings.Counters) {
                Settings.Counters->RemoteLockSubscriptions->Dec();
            }
        }

        return;
    }

    auto it = Locks.find(lockId);
    if (it == Locks.end()) {
        return;
    }

    auto& lock = it->second;
    if (ev->InterconnectSession) {
        auto itSubscribers = lock.RemoteSubscribers.find(ev->InterconnectSession);
        if (itSubscribers != lock.RemoteSubscribers.end()) {
            itSubscribers->second.erase(ev->Sender);
            if (itSubscribers->second.empty()) {
                lock.RemoteSubscribers.erase(itSubscribers);
                auto itSession = Sessions.find(ev->InterconnectSession);
                if (itSession != Sessions.end()) {
                    itSession->second.SubscribedLocks.erase(lockId);
                }
            }
        }
    } else {
        lock.LocalSubscribers.erase(ev->Sender);
    }
}

void TLongTxServiceActor::SendViaSession(const TActorId& sessionId, const TActorId& recipient,
        IEventBase* event, ui32 flags, ui64 cookie)
{
    auto ev = MakeHolder<IEventHandle>(recipient, SelfId(), event, flags, cookie);
    if (sessionId) {
        ev->Rewrite(TEvInterconnect::EvForward, sessionId);
    }
    TActivationContext::Send(ev.Release());
}

void TLongTxServiceActor::SendReply(ERequestType type, TActorId sender, ui64 cookie,
        Ydb::StatusIds::StatusCode status, TStringBuf details)
{
    NYql::TIssues issues;
    issues.AddIssue(details);
    SendReplyIssues(type, sender, cookie, status, issues);
}

void TLongTxServiceActor::SendReplyIssues(ERequestType type, TActorId sender, ui64 cookie,
        Ydb::StatusIds::StatusCode status, const NYql::TIssues& issues)
{
    switch (type) {
        case ERequestType::Commit:
            Send(sender, new TEvLongTxService::TEvCommitTxResult(status, issues), 0, cookie);
            break;
        case ERequestType::Rollback:
            Send(sender, new TEvLongTxService::TEvRollbackTxResult(status, issues), 0, cookie);
            break;
        case ERequestType::AttachColumnShardWrites:
            Send(sender, new TEvLongTxService::TEvAttachColumnShardWritesResult(status, issues), 0, cookie);
            break;
    }
}

void TLongTxServiceActor::SendReplyUnavailable(ERequestType type, TActorId sender, ui64 cookie, TStringBuf details) {
    SendReply(type, sender, cookie, Ydb::StatusIds::UNAVAILABLE, details);
}

TLongTxServiceActor::TProxyNodeState& TLongTxServiceActor::ConnectProxyNode(ui32 nodeId) {
    auto& node = ProxyNodes[nodeId];
    if (node.NodeId == 0) {
        node.NodeId = nodeId;
    }
    if (node.State == EProxyState::Disconnected) {
        // Node will be left in Disconnected state if there's no proxy
        if (auto proxy = TActivationContext::InterconnectProxy(nodeId)) {
            Send(proxy, NActors::NewEvent<TEvInterconnect::TEvConnectNode>(), IEventHandle::FlagTrackDelivery, nodeId);
            node.State = EProxyState::Connecting;
        }
    }
    return node;
}

void TLongTxServiceActor::SendProxyRequest(ui32 nodeId, ERequestType type, THolder<IEventHandle> ev) {
    auto& node = ConnectProxyNode(nodeId);
    if (node.State == EProxyState::Disconnected) {
        return SendReplyUnavailable(type, ev->Sender, ev->Cookie, "Cannot forward request: node unknown");
    }

    ui64 cookie = ++LastCookie;
    auto& req = node.ActiveRequests[cookie];
    req.Type = type;
    req.State = ERequestState::Pending;
    req.Sender = ev->Sender;
    req.Cookie = ev->Cookie;

    // Construct a new event
    THolder<IEventHandle> pendingEv;
    auto target = MakeLongTxServiceID(nodeId);
    auto flags = IEventHandle::FlagTrackDelivery;
    if (ev->HasBuffer()) {
        auto type = ev->GetTypeRewrite();
        auto buffer = ev->ReleaseChainBuffer();
        pendingEv.Reset(new IEventHandle(type, flags, target, SelfId(), std::move(buffer), cookie));
    } else {
        auto event = ev->ReleaseBase();
        pendingEv.Reset(new IEventHandle(target, SelfId(), event.Release(), flags, cookie));
    }
    Y_ABORT_UNLESS(pendingEv->Recipient.NodeId() == nodeId);

    if (node.State == EProxyState::Connecting) {
        auto& pending = node.Pending.emplace_back();
        pending.Ev = std::move(pendingEv);
        pending.Request = &req;
        return;
    }

    Y_DEBUG_ABORT_UNLESS(node.State == EProxyState::Connected);
    pendingEv->Rewrite(TEvInterconnect::EvForward, node.Session);
    TActivationContext::Send(pendingEv.Release());
    req.State = ERequestState::Sent;
}

void TLongTxServiceActor::Handle(TEvInterconnect::TEvNodeConnected::TPtr& ev) {
    const ui32 nodeId = ev->Get()->NodeId;
    YDB_LOG_DEBUG("Received TEvNodeConnected for from session",
        {"logPrefix", LogPrefix},
        {"nodeId", nodeId},
        {"sender", ev->Sender});

    auto itNode = ProxyNodes.find(nodeId);
    if (itNode == ProxyNodes.end()) {
        return;
    }

    auto& node = itNode->second;
    if (node.State != EProxyState::Connecting) {
        return;
    }

    node.State = EProxyState::Connected;
    node.Session = ev->Sender;

    auto pending = std::move(node.Pending);
    node.Pending.clear();
    for (auto& req : pending) {
        req.Ev->Rewrite(TEvInterconnect::EvForward, node.Session);
        TActivationContext::Send(req.Ev.Release());
        req.Request->State = ERequestState::Sent;
    }

    // Send subscription requests for all remote locks
    for (auto& pr : node.Locks) {
        const ui64 lockId = pr.first;
        auto& lock = pr.second;
        lock.Cookie = ++LastCookie;
        node.CookieToLock[lock.Cookie] = lock.Cookie;

        auto subscribeEv = MakeHolder<TEvLongTxService::TEvSubscribeLock>(lockId, nodeId);
        for (const auto& edge : lock.WaitNode.Blockers) {
            if (edge.Id.OwnerId.NodeId() == SelfId().NodeId()) {
                subscribeEv->AddLocalWaitEdge(edge.Id, edge.Blocker.LockInfo(SelfId()));
            }
        }

        SendViaSession(
            node.Session, MakeLongTxServiceID(nodeId),
            subscribeEv.Release(), IEventHandle::FlagTrackDelivery, lock.Cookie);
    }
}

void TLongTxServiceActor::Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
    const ui32 nodeId = ev->Get()->NodeId;
    YDB_LOG_DEBUG("Received TEvNodeDisconnected for from session",
        {"logPrefix", LogPrefix},
        {"nodeId", nodeId},
        {"sender", ev->Sender});
    OnNodeDisconnected(nodeId, ev->Sender);
}

void TLongTxServiceActor::OnNodeDisconnected(ui32 nodeId, const TActorId& sender) {
    auto itNode = ProxyNodes.find(nodeId);
    if (itNode == ProxyNodes.end()) {
        return;
    }

    auto& node = itNode->second;
    if (node.Session && node.Session != sender) {
        return;
    }

    if (node.ActiveRequests) {
        NYql::TIssues issuesPending;
        issuesPending.AddIssue("Cannot forward request: node disconnected");
        NYql::TIssues issuesSent;
        issuesSent.AddIssue("Unknown state of forwarded request: node disconnected");

        auto isRetriable = [](const TProxyRequestState& req) -> bool {
            if (req.State == ERequestState::Pending) {
                return true; // request not sent yet, always retriable
            }
            switch (req.Type) {
                case ERequestType::Commit:
                case ERequestType::Rollback:
                    return false;
                case ERequestType::AttachColumnShardWrites:
                    return true;
            }
        };

        auto active = std::move(node.ActiveRequests);
        node.ActiveRequests.clear();
        for (auto& pr : active) {
            auto& req = pr.second;
            const auto status = isRetriable(req) ? Ydb::StatusIds::UNAVAILABLE : Ydb::StatusIds::UNDETERMINED;
            const auto& issues = req.State == ERequestState::Pending ? issuesPending : issuesSent;
            SendReplyIssues(req.Type, req.Sender, req.Cookie, status, issues);
        }
    }

    if (node.Pending) {
        auto pending = std::move(node.Pending);
        node.Pending.clear();
    }

    TMonotonic now = TActivationContext::Monotonic();

    for (auto& pr : node.Locks) {
        auto& lock = pr.second;
        // For each lock remember the first time it became unavailable
        if (lock.State != EProxyLockState::Unavailable) {
            lock.State = EProxyLockState::Unavailable;
            lock.ExpiresAt = now + RemoteLockTimeout;
            node.LockExpireQueue.Add(&lock);
        }
        // Forget subscribe requests that have been in-flight
        if (lock.Cookie != 0) {
            node.CookieToLock.erase(lock.Cookie);
            lock.Cookie = 0;
        }
    }

    // See which locks are unavailable for more than timeout
    while (auto* lock = node.LockExpireQueue.Top()) {
        if (now < lock->ExpiresAt) {
            break;
        }
        RemoveUnavailableLock(node, *lock);
    }

    if (node.Locks.empty()) {
        // Remove an unnecessary node structure
        ProxyNodes.erase(itNode);
        return;
    }

    node.State = EProxyState::Disconnected;
    node.Session = {};

    // TODO: faster retries with exponential backoff?
    Schedule(TDuration::MilliSeconds(100), NActors::NewEvent<TEvPrivate::TEvReconnect>(nodeId));
}

void TLongTxServiceActor::Handle(TEvPrivate::TEvReconnect::TPtr& ev) {
    ui32 nodeId = ev->Get()->NodeId;

    auto& node = ConnectProxyNode(nodeId);
    if (node.State == EProxyState::Disconnected) {
        // TODO: handle proxy disappearing from interconnect?
    }
}

void TLongTxServiceActor::Handle(TEvents::TEvUndelivered::TPtr& ev) {
    auto* msg = ev->Get();
    YDB_LOG_DEBUG("Received TEvUndelivered from cookie type reason session",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"cookie", ev->Cookie},
        {"sourceType", msg->SourceType},
        {"reason", msg->Reason},
        {"interconnectSession", ev->InterconnectSession});

    if (msg->SourceType == TEvInterconnect::EvConnectNode) {
        return OnNodeDisconnected(ev->Cookie, ev->Sender);
    }

    // InterconnectSession will be set if we received this notification from
    // a remote node, as opposed to a local notification when message is not
    // delivered to interconnect session itself. Session problems are handled
    // by separate disconnect notifications.
    // FIXME: currently interconnect mock is broken, so we assume all other
    // undelivery notifications are coming over the network. It should be
    // safe to do, since each request uses a unique cookie that is only valid
    // while session is connected.
    if (!ev->InterconnectSession && !InterconnectUndeliveryBroken) {
        return;
    }

    auto nodeId = ev->Sender.NodeId();
    auto itNode = ProxyNodes.find(nodeId);
    if (itNode == ProxyNodes.end()) {
        return;
    }

    auto& node = itNode->second;

    if (msg->SourceType == TEvLongTxService::EvSubscribeLock) {
        auto itCookie = node.CookieToLock.find(ev->Cookie);
        if (itCookie == node.CookieToLock.end()) {
            return;
        }

        ui64 lockId = itCookie->second;
        auto itLock = node.Locks.find(lockId);
        if (itLock == node.Locks.end()) {
            return;
        }

        auto& lock = itLock->second;
        RemoveUnavailableLock(node, lock);
        return;
    }

    auto itReq = node.ActiveRequests.find(ev->Cookie);
    if (itReq == node.ActiveRequests.end()) {
        return;
    }
    auto& req = itReq->second;
    SendReplyUnavailable(req.Type, req.Sender, req.Cookie, "Cannot forward request: service unavailable");
    node.ActiveRequests.erase(itReq);
}

void TLongTxServiceActor::RemoveUnavailableLock(TProxyNodeState& node, TProxyLockState& lock) {
    const ui32 nodeId = node.NodeId;
    const ui64 lockId = lock.LockId;

    for (auto& pr : lock.RepliedSubscribers) {
        Send(pr.first,
            new TEvLongTxService::TEvLockStatus(
                lockId, nodeId,
                NKikimrLongTxService::TEvLockStatus::STATUS_UNAVAILABLE),
            0, pr.second);
    }

    for (auto& pr : lock.NewSubscribers) {
        Send(pr.first,
            new TEvLongTxService::TEvLockStatus(
                lockId, nodeId,
                NKikimrLongTxService::TEvLockStatus::STATUS_UNAVAILABLE),
            0, pr.second);
    }

    if (node.LockExpireQueue.Has(&lock)) {
        node.LockExpireQueue.Remove(&lock);
    }

    if (lock.Cookie != 0) {
        node.CookieToLock.erase(lock.Cookie);
        lock.Cookie = 0;
    }

    UnlinkWaitNode(lock.WaitNode);

    const bool erased = node.Locks.erase(lockId);
    if (Settings.Counters && erased) {
        Settings.Counters->RemoteLockSubscriptions->Dec();
    }
}

TLongTxServiceActor::TLockStateHandle TLongTxServiceActor::GetAwaiterHandle(const TLockInfo& awaiterInfo) {
    if (awaiterInfo.LockNodeId == SelfId().NodeId()) {
        auto lockIt = Locks.find(awaiterInfo.LockId);
        if (lockIt == Locks.end()) {
            YDB_LOG_WARN("Local awaiter not found",
                {"logPrefix", LogPrefix},
                {"id", awaiterInfo.LockId});
            return TLockStateHandle{};
        }
        return TLockStateHandle(lockIt->second);
    } else {
        auto& node = ConnectProxyNode(awaiterInfo.LockNodeId);
        if (node.State == EProxyState::Disconnected) {
            YDB_LOG_WARN("Proxy node for remote awaiter not found",
                {"logPrefix", LogPrefix},
                {"id", awaiterInfo});
            return TLockStateHandle{};
        }

        auto lockIt = node.Locks.find(awaiterInfo.LockId);
        if (lockIt == node.Locks.end()) {
            YDB_LOG_WARN("Proxy lock for remote awaiter not found",
                {"logPrefix", LogPrefix},
                {"id", awaiterInfo});
            return TLockStateHandle{};
        }
        return TLockStateHandle(lockIt->second);
    }
}

void TLongTxServiceActor::UpdateLockWaitEdges(
        TLockStateHandle awaiter, const TVector<TWaitEdgeInfo>& added, const TVector<TWaitEdgeId>& removed) {
    TLockInfo awaiterInfo = awaiter.LockInfo(SelfId());

    // 1. Update the local graph.

    TVector<TWaitEdgeInfo> actuallyAdded;
    bool deadlockPossible = false;
    for (const auto& addedEdge : added) {
        auto existingIt = WaitEdges.find(addedEdge.Id);
        if (existingIt != WaitEdges.end()) {
            if (existingIt->second.Blocker.LockInfo(SelfId()) != addedEdge.Blocker) {
                YDB_LOG_ERROR("Unexpected for duplicate added edge",
                    {"logPrefix", LogPrefix},
                    {"blocker", existingIt->second.Blocker.LockInfo(SelfId())},
                    {"id", addedEdge.Id},
                    {"expected", addedEdge.Blocker.LockId});
            }
            continue;
        }

        TLockStateHandle blocker;
        if (addedEdge.Blocker.LockNodeId == SelfId().NodeId()) {
            auto lockIt = Locks.find(addedEdge.Blocker.LockId);
            if (lockIt == Locks.end()) {
                continue;
            }
            blocker = TLockStateHandle{lockIt->second};
        } else {
            auto& node = ConnectProxyNode(addedEdge.Blocker.LockNodeId);
            if (node.State == EProxyState::Disconnected) {
                continue;
            }

            auto lockIt = node.Locks.find(addedEdge.Blocker.LockId);
            if (lockIt != node.Locks.end()) {
                blocker = TLockStateHandle(lockIt->second);
            } else {
                blocker = TLockStateHandle(SubscribeToProxyLock(node, addedEdge.Blocker.LockId));
            }
        }

        auto insertHappened = WaitEdges.try_emplace(addedEdge.Id, addedEdge.Id, awaiter, blocker).second;
        Y_ABORT_UNLESS(insertHappened);
        actuallyAdded.push_back(addedEdge);

        if (!awaiter.WaitNode().Island && !blocker.WaitNode().Island) {
            // Create an island of two
            const ui64 id = NextLockIslandId++;
            auto& island = LockIslands.try_emplace(id, id).first->second;
            island.Locks.PushBack(&awaiter.WaitNode());
            island.Locks.PushBack(&blocker.WaitNode());
            island.LocksCount = 2;
            awaiter.WaitNode().Island = &island;
            blocker.WaitNode().Island = &island;
        } else if (!awaiter.WaitNode().Island && blocker.WaitNode().Island) {
            blocker.WaitNode().Island->Locks.PushBack(&awaiter.WaitNode());
            ++blocker.WaitNode().Island->LocksCount;
            awaiter.WaitNode().Island = blocker.WaitNode().Island;
        } else if (awaiter.WaitNode().Island && !blocker.WaitNode().Island) {
            awaiter.WaitNode().Island->Locks.PushBack(&blocker.WaitNode());
            ++awaiter.WaitNode().Island->LocksCount;
            blocker.WaitNode().Island = awaiter.WaitNode().Island;
        } else if (awaiter.WaitNode().Island != blocker.WaitNode().Island) {
            // Merge smaller island into the bigger one.
            auto [bigger, smaller] = std::pair(awaiter.WaitNode().Island, blocker.WaitNode().Island);
            if (bigger->LocksCount < smaller->LocksCount) {
                std::swap(bigger, smaller);
            }
            for (auto& lock : smaller->Locks) {
                lock.Island = bigger;
            }
            bigger->Locks.Append(smaller->Locks);
            bigger->LocksCount += smaller->LocksCount;
            if (smaller->DeadlockDetectionScheduled && !bigger->DeadlockDetectionScheduled) {
                ScheduleDeadlockDetection(*bigger, TDuration::Zero());
            }
            LockIslands.erase(smaller->Id);
        } else {
            // Awaiter and blocker belong to the same island, deadlock is possible.
            deadlockPossible = true;
        }

        if (Settings.Counters) {
            Settings.Counters->WaitGraphEdges->Inc();
            if (addedEdge.Id.OwnerId.NodeId() == SelfId().NodeId()) {
                Settings.Counters->LocalWaitGraphEdges->Inc();
            }
        }

        YDB_LOG_DEBUG("Added wait edge",
            {"logPrefix", LogPrefix},
            {"id", addedEdge.Id},
            {"awaiter", awaiterInfo},
            {"blocker", addedEdge.Blocker});
    }

    TVector<TWaitEdgeId> actuallyRemoved;
    for (const auto& id : removed) {
        auto it = WaitEdges.find(id);
        if (it == WaitEdges.end()) {
            continue;
        }
        Y_ABORT_UNLESS(it->second.Awaiter);
        Y_ABORT_UNLESS(it->second.Blocker);

        if (it->second.Awaiter.Impl != awaiter.Impl) {
            YDB_LOG_ERROR("Unexpected for removed edge",
                {"logPrefix", LogPrefix},
                {"awaiter", awaiterInfo},
                {"id", id},
                {"expected", awaiter.LockInfo(SelfId())});
            continue;
        }

        auto blockerInfo = it->second.Blocker.LockInfo(SelfId());
        UnlinkWaitEdge(it->second);
        WaitEdges.erase(it);
        actuallyRemoved.push_back(id);

        YDB_LOG_DEBUG("Removed wait edge",
            {"logPrefix", LogPrefix},
            {"id", id},
            {"awaiter", awaiterInfo},
            {"blocker", blockerInfo});
    }

    // 2. Send notifications

    if (TLockState* localAwaiter = awaiter.LocalState()) {
        if (!actuallyAdded.empty() || !actuallyRemoved.empty()) {
            for (const auto& [sessionId, subscribers] : localAwaiter->RemoteSubscribers) {
                for (const auto& [subscriber, _] : subscribers) {
                    auto updateEv = MakeHolder<TEvLongTxService::TEvUpdateLockWaitEdges>(awaiterInfo);
                    for (const auto& edge : actuallyAdded) {
                        if (edge.Id.OwnerId.NodeId() != subscriber.NodeId()) {
                            updateEv->AddAddedEdge(edge.Id, edge.Blocker);
                        }
                    }
                    for (const auto& edgeId : actuallyRemoved) {
                        if (edgeId.OwnerId.NodeId() != subscriber.NodeId()) {
                            updateEv->AddRemovedEdge(edgeId);
                        }
                    }

                    if (Settings.Counters) {
                        Settings.Counters->WaitGraphEdgesSent->Add(
                            updateEv->Record.GetAdded().size() + updateEv->Record.GetRemoved().size());
                    }

                    if (!updateEv->Empty()) {
                        SendViaSession(
                            sessionId, subscriber, updateEv.Release(), IEventHandle::FlagTrackDelivery);
                    }
                }
            }
        }
    } else {
        // Notify remote lock about new local edges.
        TProxyLockState* proxyAwaiter = awaiter.ProxyState();
        auto& node = proxyAwaiter->ProxyNode;
        if (node.State == EProxyState::Connected) {
            auto updateEv = MakeHolder<TEvLongTxService::TEvUpdateLockWaitEdges>(awaiterInfo);
            for (const auto& edge : actuallyAdded) {
                if (edge.Id.OwnerId.NodeId() == SelfId().NodeId()) {
                    updateEv->AddAddedEdge(edge.Id, edge.Blocker);
                }
            }
            for (const auto& edgeId : actuallyRemoved) {
                if (edgeId.OwnerId.NodeId() == SelfId().NodeId()) {
                    updateEv->AddRemovedEdge(edgeId);
                }
            }

            if (Settings.Counters) {
                Settings.Counters->WaitGraphEdgesSent->Add(
                    updateEv->Record.GetAdded().size() + updateEv->Record.GetRemoved().size());
            }

            if (!updateEv->Empty()) {
                SendViaSession(
                    node.Session, MakeLongTxServiceID(node.NodeId),
                    updateEv.Release(), IEventHandle::FlagTrackDelivery);
            }
        }

        // Otherwise the edges will be sent when we re-subscribe to locks in the TEvNodeConnected handler.
    }

    // 3. Run deadlock detection
    if (deadlockPossible && awaiter.WaitNode().Island) {
        ScheduleDeadlockDetection(*awaiter.WaitNode().Island, TDuration::MilliSeconds(10));
    }
}

template<typename TProtoList, typename TFilter>
void TLongTxServiceActor::SyncLockWaitEdgesSubset(
        TLockStateHandle awaiter, const TProtoList& newEdges, TFilter edgeFilter) {
    THashSet<TWaitEdgeId> prevWaitEdges;
    for (auto& edge : awaiter.WaitNode().Blockers) {
        if (edgeFilter(edge.Id)) {
            prevWaitEdges.insert(edge.Id);
        }
    }

    TVector<TWaitEdgeInfo> addedEdges;
    for (const auto& edge : newEdges) {
        TWaitEdgeId edgeId(ActorIdFromProto(edge.GetId().GetOwner()), edge.GetId().GetRequestId());
        if (edgeFilter(edgeId)) {
            auto prevIt = prevWaitEdges.find(edgeId);
            if (prevIt == prevWaitEdges.end()) {
                addedEdges.push_back(TWaitEdgeInfo{
                    .Id = edgeId,
                    .Blocker = TLockInfo(edge.GetBlockerLockId(), edge.GetBlockerLockNode()),
                });
            } else {
                prevWaitEdges.erase(prevIt);
            }
        }
    }

    TVector<TWaitEdgeId> removedEdges(prevWaitEdges.begin(), prevWaitEdges.end());

    UpdateLockWaitEdges(awaiter, addedEdges, removedEdges);
}

void TLongTxServiceActor::UnlinkWaitEdge(TWaitEdge& edge) {
    static_cast<TIntrusiveListItem<TWaitEdge, TTagAwaiter>&>(edge).Unlink();
    static_cast<TIntrusiveListItem<TWaitEdge, TTagBlocker>&>(edge).Unlink();

    auto awaiter = edge.Awaiter;
    auto blocker = edge.Blocker;
    for (auto lock : {awaiter, blocker}) {
        // We don't try to detect the case when the island is split into two
        // (too expensive and not necessary for correctness), except the case
        // when a lock becomes isolated.
        auto& wn = lock.WaitNode();
        if (wn.Island && wn.Awaiters.Empty() && wn.Blockers.Empty()) {
            wn.Unlink();
            --wn.Island->LocksCount;
            if (!wn.Island->LocksCount) {
                LockIslands.erase(wn.Island->Id);
            } else if (wn.DeadlockDetectionVictim && !wn.Island->DeadlockDetectionScheduled) {
                ScheduleDeadlockDetection(*wn.Island, TDuration::Zero());
            }
            wn.Island = nullptr;
        }
    }

    if (Settings.Counters) {
        Settings.Counters->WaitGraphEdges->Dec();
        if (edge.Id.OwnerId.NodeId() == SelfId().NodeId()) {
            Settings.Counters->LocalWaitGraphEdges->Dec();
        }
    }
}

void TLongTxServiceActor::UnlinkWaitNode(TWaitNode& waitNode) {
    auto remove = [&](TWaitEdge& edge) {
        UnlinkWaitEdge(edge);
        WaitEdges.erase(edge.Id);
    };
    while (!waitNode.Awaiters.Empty()) {
        remove(*waitNode.Awaiters.Back());
    }
    while (!waitNode.Blockers.Empty()) {
        remove(*waitNode.Blockers.Back());
    }
    // waitNode.Island unlinked by UnlinkWaitEdge
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvWaitingLockAdd::TPtr& ev) {
    auto edgeId = TWaitEdgeId(ev->Sender, ev->Get()->RequestId);
    YDB_LOG_DEBUG("Received TEvWaitingLockAdd for edge",
        {"logPrefix", LogPrefix},
        {"awaiter", ev->Get()->Lock},
        {"blocker", ev->Get()->OtherLock},
        {"id", edgeId});

    auto awaiter = GetAwaiterHandle(ev->Get()->Lock);
    if (!awaiter) {
        return;
    }

    TVector<TWaitEdgeInfo> added {
        TWaitEdgeInfo {
            .Id = edgeId,
            .Blocker = ev->Get()->OtherLock,
        },
    };
    UpdateLockWaitEdges(awaiter, added, {});
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvWaitingLockRemove::TPtr& ev) {
    auto edgeId = TWaitEdgeId(ev->Sender, ev->Get()->RequestId);
    YDB_LOG_DEBUG("Received TEvWaitingLockRemove for edge",
        {"logPrefix", LogPrefix},
        {"id", edgeId});

    auto edgeIt = WaitEdges.find(edgeId);
    if (edgeIt == WaitEdges.end()) {
        return;
    }
    auto& edge = edgeIt->second;
    UpdateLockWaitEdges(edge.Awaiter, {}, {edgeId});
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvUpdateLockWaitEdges::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    TLockInfo awaiterInfo(record.GetLockId(), record.GetLockNode());

    YDB_LOG_DEBUG("Received TEvUpdateLockWaitEdges from for added removed",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"awaiter", awaiterInfo},
        {"addedCount", record.GetAdded().size()},
        {"removedCount", record.GetRemoved().size()});

    if (Settings.Counters) {
        Settings.Counters->WaitGraphEdgesReceived->Add(
            record.GetAdded().size() + record.GetRemoved().size());
    }

    auto awaiter = GetAwaiterHandle(awaiterInfo);
    if (!awaiter) {
        return;
    }

    TVector<TWaitEdgeInfo> addedEdges;
    for (const auto& added : ev->Get()->Record.GetAdded()) {
        TWaitEdgeId id(ActorIdFromProto(added.GetId().GetOwner()), added.GetId().GetRequestId());
        TLockInfo blocker(added.GetBlockerLockId(), added.GetBlockerLockNode());
        addedEdges.push_back(TWaitEdgeInfo{
            .Id = id,
            .Blocker = blocker,
        });
    }

    TVector<TWaitEdgeId> removedEdges;
    for (const auto& removedId : ev->Get()->Record.GetRemoved()) {
        TWaitEdgeId id(ActorIdFromProto(removedId.GetOwner()), removedId.GetRequestId());
        removedEdges.push_back(id);
    }

    UpdateLockWaitEdges(awaiter, addedEdges, removedEdges);
}

void TLongTxServiceActor::Handle(TEvLongTxService::TEvGetLockWaitGraph::TPtr& ev) {
    auto response = THolder(NActors::NewEvent<TEvLongTxService::TEvGetLockWaitGraphResult>());
    response->WaitEdges.reserve(WaitEdges.size());
    for (const auto& [id, edge] : WaitEdges) {
        response->WaitEdges.push_back(TEvLongTxService::TEvGetLockWaitGraphResult::TWaitEdge{
            .Id = id,
            .Awaiter = edge.Awaiter.LockInfo(SelfId()),
            .Blocker = edge.Blocker.LockInfo(SelfId()),
        });
    }

    Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TLongTxServiceActor::ScheduleDeadlockDetection(TLockIsland& island, TDuration delay) {
    if (island.DeadlockDetectionScheduled) {
        return;
    }
    if (delay) {
        Schedule(delay, NActors::NewEvent<TEvPrivate::TEvRunDeadlockDetection>(island.Id));
    } else {
        Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvRunDeadlockDetection>(island.Id));
    }
    island.DeadlockDetectionScheduled = true;
}

void TLongTxServiceActor::Handle(TEvPrivate::TEvRunDeadlockDetection::TPtr& ev) {
    // Deadlock detection algorithm. We go over the specified lock island and do the following:
    // 1. Find strongly connected components of the wait graph.
    // 2. For each non-trivial SCC find the youngest lock - this is the victim.
    // 3. Break any local intra-SCC wait edges of this lock.
    // 4. Repeat if any new edges were broken.
    //
    // The algorithm is scheduled when:
    // 1. New edges are added (they could form a new cycle)
    // 2. Information about a timestamp of some lock appears (this lock could be our victim)
    // 3. A victim lock is removed from the graph (a new victim may appear in the same SCC)
    //
    // This ensures:
    // 1. Determinism: given the same graph, nodes agree on who should break what and avoid
    //    unnecessary transaction cancellations.
    // 2. Forward progress: every cycle is eventually detected and broken, and remaining transactions
    //    can finish their work.
    //
    // Possible TODO: implement topological pre-sorting with a Pearce-Kelly-style algorithm.
    // This will allow quickly confirming on node addition that no new cycles have been formed.
    // The complication is that this will require carefully re-running reachability analysis
    // after edges are removed. Instead, to amortize the cost of edge addition, we simply delay
    // running the algorithm a bit when new edges are added.

    auto islandIt = LockIslands.find(ev->Get()->IslandId);
    if (islandIt == LockIslands.end()) {
        return;
    }
    auto& island = islandIt->second;

    // The younger the lock, the more likely we are to break the wait by this lock.
    // We want to abort wait edges of younger locks, so that older transactions can finish their work.
    auto youngerLockCmp = [](const TLockStateHandle& left, const TLockStateHandle& right) {
        if (left.Timestamp() != right.Timestamp()) {
            return left.Timestamp() > right.Timestamp();
        }
        return left.LockId() > right.LockId();
    };

    for (auto& node : island.Locks) {
        node.ClearBookkeeping();
    }

    // Kosaraju SCC algorithm, pass 1: DFS on forward graph (Awaiter -> Blocker edges),
    // collecting nodes in finish order. Explicit stack to avoid recursion overhead.
    // Each stack frame is (node, finishing): when finishing=true the node is being
    // popped after all descendants have been processed.
    TVector<TWaitNode*> finishOrder;
    finishOrder.reserve(island.LocksCount);
    {
        TVector<std::pair<TWaitNode*, bool>> stack;
        for (auto& startNode : island.Locks) {
            if (startNode.DfsVisited) {
                continue;
            }
            stack.push_back({&startNode, false});
            while (!stack.empty()) {
                auto [node, finishing] = stack.back();
                stack.pop_back();
                if (finishing) {
                    finishOrder.push_back(node);
                    continue;
                }
                if (node->DfsVisited) {
                    continue;
                }
                node->DfsVisited = true;
                stack.push_back({node, true});
                for (auto& edge : node->Blockers) {
                    if (!edge.Broken && !edge.Blocker.WaitNode().DfsVisited) {
                        stack.push_back({&edge.Blocker.WaitNode(), false});
                    }
                }
            }
        }
    }

    // Kosaraju SCC algorithm, pass 2: DFS on reversed graph (Blocker -> Awaiter edges)
    // in reverse finish order. Each DFS tree is one SCC.
    //
    // For each non-trivial SCC, find the youngest awaiter.
    THashMap<size_t, TLockStateHandle> sccYoungestLock;
    {
        size_t sccId = 0;
        TVector<TWaitNode*> sccNodes;
        TVector<TWaitNode*> stack;
        for (auto it = finishOrder.rbegin(); it != finishOrder.rend(); ++it) {
            TWaitNode* start = *it;
            if (start->SccId != size_t(-1)) {
                continue;
            }

            stack.push_back(start);
            while (!stack.empty()) {
                TWaitNode* node = stack.back();
                stack.pop_back();
                if (node->SccId != size_t(-1)) {
                    continue;
                }
                node->SccId = sccId;
                sccNodes.push_back(node);

                // Reversed edges: node->Awaiters contains edges where node is the Blocker,
                // so edge.Awaiter is the neighbor in the reversed graph.
                for (auto& edge : node->Awaiters) {
                    if (!edge.Broken && edge.Awaiter.WaitNode().SccId == size_t(-1)) {
                        stack.push_back(&edge.Awaiter.WaitNode());
                    }
                }
            }

            if (sccNodes.size() > 1) {
                TLockStateHandle youngest;
                bool hasLockWithoutTimestamp = false;
                for (const auto* node : sccNodes) {
                    if (!node->Awaiters.Empty()) {
                        TLockStateHandle handle(node->Awaiters.Front()->Blocker);
                        if (!handle.TimestampReady()) {
                            // Timestamp not yet known, ignore this SCC for now.
                            // Re-invocation will be scheduled when it arrives.
                            hasLockWithoutTimestamp = true;
                            break;
                        } if (!youngest || youngerLockCmp(handle, youngest)) {
                            youngest = handle;
                        }
                    }
                }

                if (!hasLockWithoutTimestamp) {
                    Y_ABORT_UNLESS(youngest);
                    sccYoungestLock[sccId] = youngest;
                }
            }

            ++sccId;
            sccNodes.clear();
        }
    }

    // Break intra-SCC local edges of the youngest awaiter in each SCC.
    // Each break eliminates at least one cycle.
    // If further cycles remain, the rescheduled invocation handles them.
    bool anyBroken = false;
    for (const auto& [sccId, handle] : sccYoungestLock) {
        handle.WaitNode().DeadlockDetectionVictim = true;
        for (auto& edge : handle.WaitNode().Blockers) {
            if (edge.Broken
                || edge.Id.OwnerId.NodeId() != SelfId().NodeId()
                || edge.Blocker.WaitNode().SccId != sccId) {
                continue;
            }

            YDB_LOG_WARN("Breaking the wait edge",
                {"logPrefix", LogPrefix},
                {"id", edge.Id},
                {"awaiter", edge.Awaiter.LockInfo(SelfId())},
                {"blocker", edge.Blocker.LockInfo(SelfId())});
            edge.Broken = true;
            Send(edge.Id.OwnerId, NActors::NewEvent<TEvLongTxService::TEvWaitingLockDeadlock>(edge.Id.RequestId));
            if (Settings.Counters) {
                Settings.Counters->WaitGraphEdgesBroken->Inc();
            }
            anyBroken = true;
        }
    }

    if (anyBroken) {
        // Reschedule immediately: broken edges are marked but not yet removed,
        // and other cycles may still exist within this island.
        Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvRunDeadlockDetection>(island.Id));
    } else {
        island.DeadlockDetectionScheduled = false;
    }
}

void TLongTxServiceActor::Handle(TEvPrivate::TEvSnapshotMaintenance::TPtr&) {
    UpdateImmutableSnapshotsRegistry();
    YDB_LOG_DEBUG("Scheduled next TEvSnapshotMaintenance event in seconds",
        {"logPrefix", LogPrefix},
        {"interval", AppData()->LongTxServiceConfig.GetSnapshotsRegistryUpdateIntervalSeconds()});
    Schedule(
        TDuration::Seconds(AppData()->LongTxServiceConfig.GetSnapshotsRegistryUpdateIntervalSeconds()),
        NActors::NewEvent<TEvPrivate::TEvSnapshotMaintenance>());
}

void TLongTxServiceActor::UpdateImmutableSnapshotsRegistry() {
    if (!AppData()->FeatureFlags.GetEnableSnapshotsLocking()) {
        YDB_LOG_DEBUG("Snapshots locking is disabled, clearing local and remote snapshots storage",
            {"logPrefix", LogPrefix});
        LocalSnapshotsStorage->Clear();
        RemoteSnapshotsStorage->Clear();
        AppData()->SnapshotRegistryHolder->Set(nullptr);
        LastRegistryBuildTime = {};
        if (SnapshotsExchangeActorId) {
            Send(SnapshotsExchangeActorId, new TEvents::TEvPoison());
            SnapshotsExchangeActorId = {};
        }
        return;
    } else {
        if (!SnapshotsExchangeActorId) {
            TSnapshotExchangeCounters snapshotExchangeCounters;
            if (Settings.Counters) {
                snapshotExchangeCounters.SnapshotsCollectionTimeMs = Settings.Counters->SnapshotsCollectionTimeMs;
                snapshotExchangeCounters.SnapshotsPropagationTimeMs = Settings.Counters->SnapshotsPropagationTimeMs;
                snapshotExchangeCounters.TimeSinceLastRemoteSnapshotsUpdateMs = Settings.Counters->TimeSinceLastRemoteSnapshotsUpdateMs;
            }

            auto* snapshotExchangeActor = CreateSnapshotExchangeActor(
                LocalSnapshotsStorage,
                RemoteSnapshotsStorage,
                snapshotExchangeCounters);
            SnapshotsExchangeActorId = RegisterWithSameMailbox(snapshotExchangeActor);
        }
    }

    LocalSnapshotsStorage->CleanExpired();
    if (!RemoteSnapshotsStorage->IsReady()) {
        YDB_LOG_DEBUG("Remote snapshots storage is not ready, skipping update",
            {"logPrefix", LogPrefix});
        return;
    }

    auto registryBuilder = CreateImmutableSnapshotRegistryBuilder();
    registryBuilder->SetSnapshotBorder(RemoteSnapshotsStorage->GetBorder());
    registryBuilder->SetOldestCollectionTime(RemoteSnapshotsStorage->GetOldestCollectionTime());

    size_t localSnapshotsCount = 0;
    ui64 now = AppData()->TimeProvider->Now().MilliSeconds();
    ui64 oldestSnapshotStep = now;
    ui64 oldestLocalSnapshotStep = now;
    for (const auto& snapshotInfo : LocalSnapshotsStorage->View()) {
        registryBuilder->AddSnapshot(snapshotInfo.TableIds, snapshotInfo.Snapshot);
        ++localSnapshotsCount;
        oldestLocalSnapshotStep = std::min(oldestLocalSnapshotStep, snapshotInfo.Snapshot.Step);
    }
    oldestSnapshotStep = oldestLocalSnapshotStep;

    size_t remoteSnapshotsCount = 0;
    for (const auto& remoteSnapshotInfo : RemoteSnapshotsStorage->View()) {
        registryBuilder->AddSnapshot(
            remoteSnapshotInfo.TableIds,
            remoteSnapshotInfo.Snapshot);
        ++remoteSnapshotsCount;
        oldestSnapshotStep = std::min(oldestSnapshotStep, remoteSnapshotInfo.Snapshot.Step);
    }

    if (Settings.Counters) {
        Settings.Counters->RemoteSnapshotsInRegistry->Set(remoteSnapshotsCount);
        Settings.Counters->OldestSnapshotInRegistryAgeSeconds->Set((now - oldestSnapshotStep) / 1000);
        Settings.Counters->OldestLocalSnapshotInRegistryAgeSeconds->Set((now - oldestLocalSnapshotStep) / 1000);
    }

    AppData()->SnapshotRegistryHolder->Set(std::move(*registryBuilder).Build());
    LastRegistryBuildTime = TInstant::MilliSeconds(now);
    YDB_LOG_DEBUG("Updated immutable snapshots registry",
        {"logPrefix", LogPrefix},
        {"localCount", localSnapshotsCount},
        {"remoteCount", remoteSnapshotsCount});
}

void TLongTxServiceActor::Handle(NMon::TEvHttpInfo::TPtr& ev) {
    TString path(ev->Get()->Request.GetPath());
    auto pathParts = SplitPath(path);
    if (pathParts.empty()) {
        Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>("Bad path: " + path));
        return;
    }
    const auto& page = pathParts[pathParts.size() - 1];
    TString res;
    if (page == "locks") {
        res = RenderLocksMonPage();
    } else if (page == "snapshots") {
        res = RenderSnapshotsMonPage();
    } else {
        res = "Unknown page: " + page;
    }
    Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>(std::move(res)));
}

TString TLongTxServiceActor::RenderLocksMonPage() {
    auto now = AppData()->TimeProvider->Now();
    TStringStream str;
    HTML(str) {
        PRE() {
            str << "Local locks: " << Locks.size() << Endl;
            for (const auto& [id, lock] : Locks) {
                str << "    Id: " << id
                    << " Timestamp: " << lock.Timestamp
                    << " (Age: " << (now - lock.Timestamp).MilliSeconds() << "ms)"
                    << Endl;
            }
        }
        PRE() {
            str << "Remote locks proxy nodes: " << ProxyNodes.size() << Endl;
            for (const auto& [nodeId, node] : ProxyNodes) {
                str << "    NodeId: " << nodeId
                    << " State: " << static_cast<int>(node.State)
                    << " Locks: " << node.Locks.size()
                    << Endl;
                for (const auto& [lockId, lock] : node.Locks) {
                    str << "        LockId: " << lockId
                        << " State: " << static_cast<int>(lock.State)
                        << " Timestamp: ";
                    if (lock.TimestampReady) {
                        str << lock.Timestamp
                            << " (Age: " << (now - lock.Timestamp).MilliSeconds() << "ms)";
                    } else {
                        str << "(not ready)";
                    }
                    str << Endl;
                }
            }
        }
        PRE() {
            str << "Wait edges: " << WaitEdges.size() << Endl;
            str << "Lock islands: " << LockIslands.size() << Endl;
            TVector<const TWaitEdge*> islandEdges;
            for (const auto& [id, island] : LockIslands) {
                str << "Island " << id << ": " << island.LocksCount << " locks" << Endl;
                islandEdges.clear();
                for (const auto& lock : island.Locks) {
                    for (const auto& blocker : lock.Blockers) {
                        islandEdges.push_back(&blocker);
                    }
                }
                auto sortingTuple = [&](const TWaitEdge* edge) {
                    return std::tuple(
                        edge->Awaiter.LockNodeId(SelfId()), edge->Awaiter.LockId(),
                        edge->Blocker.LockNodeId(SelfId()), edge->Blocker.LockId());
                };
                std::sort(
                    islandEdges.begin(), islandEdges.end(),
                    [&](const TWaitEdge* left, const TWaitEdge* right) {
                        return sortingTuple(left) < sortingTuple(right);
                    });
                for (const auto* edge : islandEdges) {
                    str << "    (" << edge->Awaiter.LockNodeId(SelfId())
                        << ", " << edge->Awaiter.LockId() <<  ") -> ("
                        << edge->Blocker.LockNodeId(SelfId())
                        << ", " << edge->Blocker.LockId() << ") "
                        << (edge->Broken ? "(broken) " : "")
                        << "Id: " << edge->Id
                        << Endl;
                }
            }
        }
    }
    return str.Str();
}

TString TLongTxServiceActor::RenderSnapshotsMonPage() {
    const auto localPromotionTime = TDuration::Seconds(AppData()->LongTxServiceConfig.GetLocalSnapshotPromotionTimeSeconds());
    const auto& currentRegistry = AppData()->SnapshotRegistryHolder->Get();
    return NLongTxService::RenderSnapshotsMonPage(
        *LocalSnapshotsStorage,
        localPromotionTime,
        *RemoteSnapshotsStorage,
        AppData()->TimeProvider->Now(),
        LastRegistryBuildTime,
        currentRegistry.get());
}

} // namespace NLongTxService
} // namespace NKikimr
