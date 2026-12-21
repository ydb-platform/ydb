#include "resolvereq.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/tx/datashard/datashard.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>

#include <library/cpp/retry/retry_policy.h>

namespace NKikimr::NTxProxy {
namespace {

class TPublishChecksumResultReq: public TActorBootstrapped<TPublishChecksumResultReq> {
    using EStatus = TEvTxUserProxy::TEvProposeTransactionStatus::EStatus;
    using TCodes = NKikimrIssues::TStatusIds;

    const TTxProxyServices Services;
    TEvTxUserProxy::TEvProposeTransaction::TPtr Request;
    TActorId Resolver;
    TTableId TableId;
    TPartitioning::TCPtr Partitioning;
    THashMap<ui64, ui64> InFlight;   // request cookie -> tablet
    THashSet<ui64> Completed;
    THashSet<TPathId> KeyRangeFeeds;
    ui64 Attempt = 0;
    IRetryPolicy<>::IRetryState::TPtr OverloadRetries;
    bool RetryPending = false;
    bool MayHavePublished = false;

    const NKikimrTxUserProxy::TPublishChecksumResult& Publication() const {
        return Request->Get()->Record.GetTransaction().GetPublishChecksumResult();
    }

    THashSet<TPathId> GetKeyRangeFeeds(const TResolveTableResponse& table) const {
        THashSet<TPathId> selected;
        for (const auto& id : Publication().GetResult().GetMeta().GetStreamPathIds()) {
            selected.insert(TPathId::FromProto(id));
        }
        for (const auto& stream : table.CdcStreams) {
            if (stream.GetPartitioningMode() == NKikimrSchemeOp::ECdcStreamPartitioningModeDirect) {
                selected.erase(TPathId::FromProto(stream.GetPathId()));
            }
        }
        // Only feeds confirmed as direct can be omitted from fan-out.
        return selected;
    }

    void Resolve() {
        TVector<TResolveTableRequest> tables(1);
        tables.front().TablePath = Publication().GetTablePath();
        Resolver = Register(CreateResolveTablesActor(SelfId(), 0, Services, std::move(tables), Request->Get()->Record.GetDatabaseName()));
    }

    void Reply(EStatus status, TCodes::EStatusCode code) {
        // A precondition failure lets the publisher replace a success with a failure.
        // Once a previous enqueue may have committed, only the original result is safe to send.
        if (MayHavePublished && (status == EStatus::WrongRequest || status == EStatus::ExecAborted)) {
            status = EStatus::ProxyShardUnknown;
            code = TCodes::REJECTED;
        }
        auto reply = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(status);
        reply->Record.SetStatusCode(code);
        Send(Request->Sender, reply.Release(), 0, Request->Cookie);
        if (Resolver) {
            Send(Resolver, new TEvents::TEvPoison());
        }
        Send(Services.LeaderPipeCache, new TEvPipeCache::TEvUnlink(0));
        PassAway();
    }

    void Retry(bool overloaded = false) {
        if (!overloaded && TableId.PathId) {
            Send(Services.SchemeCache, new TEvTxProxySchemeCache::TEvInvalidateTable(TableId, {}));
        }
        if (RetryPending) {
            return;
        }
        RetryPending = true;

        auto delay = TDuration::MilliSeconds(100);
        if (overloaded) {
            if (!OverloadRetries) {
                // Match read-iterator overload backoff: 5-10 ms initially, doubling up to 1 s with jitter.
                static const auto policy = IRetryPolicy<>::GetExponentialBackoffPolicy([] {
                    return ERetryErrorClass::ShortRetry;
                }, TDuration::MilliSeconds(10), TDuration::MilliSeconds(10), TDuration::Seconds(1));
                OverloadRetries = policy->CreateRetryState();
            }
            delay = *OverloadRetries->GetNextRetryDelay();
        }
        Schedule(delay, new TEvents::TEvWakeup(1));
    }

    void Handle(TEvResolveTablesResponse::TPtr& ev) {
        Resolver = {};
        RetryPending = false;
        const auto& resolved = *ev->Get();
        if (resolved.Status == EStatus::ProxyShardNotAvailable) {
            return Retry();
        }
        if (resolved.Status != EStatus::ProxyResolved) {
            return Reply(resolved.Status, resolved.StatusCode);
        }
        if (resolved.Tables.size() != 1) {
            return Reply(EStatus::ResolveError, TCodes::SCHEME_ERROR);
        }
        const auto& entry = resolved.Tables.front();
        TableId = entry.TableId;
        if (entry.Kind != NSchemeCache::TSchemeCacheNavigate::KindTable || !entry.KeyDescription ||
            TableId.PathId != TPathId::FromProto(Publication().GetResult().GetMeta().GetTableId()) || TSysTables::IsSystemTable(TableId)) {
            return Reply(EStatus::ResolveError, TCodes::SCHEME_ERROR);
        }
        const auto& token = Request->Get()->Record.GetUserToken();
        const auto& security = entry.KeyDescription->SecurityObject;
        if (!token.empty() && security &&
            !security->CheckAccess(NACLib::DescribeSchema | NACLib::SelectRow | NACLib::AlterSchema, NACLib::TUserToken(token))) {
            return Reply(EStatus::AccessDenied, TCodes::ACCESS_DENIED);
        }
        Partitioning = entry.KeyDescription->Partitioning;
        if (!Partitioning || Partitioning->Empty()) {
            return Reply(EStatus::ResolveError, TCodes::SCHEME_ERROR);
        }
        if (!Attempt) {
            KeyRangeFeeds = GetKeyRangeFeeds(entry);
        }
        if (Completed.empty()) {
            return SendToShard(Partitioning->begin()->ShardId, false);
        }
        PublishKeyRanges();
    }

    void SendToShard(ui64 shard, bool keyRangeFeedsOnly) {
        auto request = MakeHolder<TEvDataShard::TEvPublishChecksumResult>();
        *request->Record.MutableResult() = Publication().GetResult();
        request->Record.SetKeyRangeFeedsOnly(keyRangeFeedsOnly);
        if (keyRangeFeedsOnly) {
            auto* meta = request->Record.MutableResult()->MutableMeta();
            meta->ClearStreamPathIds();
            for (const auto& id : KeyRangeFeeds) {
                id.ToProto(meta->AddStreamPathIds());
            }
        }
        const ui64 cookie = ++Attempt;
        InFlight.emplace(cookie, shard);
        Send(Services.LeaderPipeCache, new TEvPipeCache::TEvForward(request.Release(), shard, true, cookie), 0, cookie);
    }

    void PublishKeyRanges() {
        THashSet<ui64> pending;
        for (const auto& partition : *Partitioning) {
            if (!Completed.contains(partition.ShardId)) {
                pending.insert(partition.ShardId);
            }
        }

        // Keep outstanding requests for shards that survived the refresh.
        for (auto it = InFlight.begin(); it != InFlight.end();) {
            if (pending.erase(it->second)) {
                ++it;
            } else {
                InFlight.erase(it++);
            }
        }
        for (const auto shard : pending) {
            SendToShard(shard, true);
        }
        if (InFlight.empty()) {
            Reply(EStatus::ExecComplete, TCodes::SUCCESS);
        }
    }

    void Handle(TEvDataShard::TEvPublishChecksumResultResponse::TPtr& ev) {
        auto it = InFlight.find(ev->Cookie);
        if (it == InFlight.end()) {
            return;
        }
        const ui64 shard = it->second;
        InFlight.erase(it);
        const auto& reply = ev->Get()->Record;
        switch (reply.GetStatus()) {
            case Ydb::StatusIds::SUCCESS: {
                const bool first = Completed.empty();
                Completed.insert(shard);
                MayHavePublished = true;
                if (first && !KeyRangeFeeds.empty()) {
                    return PublishKeyRanges();
                }
                if (InFlight.empty() && !RetryPending) {
                    return Reply(EStatus::ExecComplete, TCodes::SUCCESS);
                }
                return;
            }
            case Ydb::StatusIds::UNAVAILABLE:
                return Retry();
            case Ydb::StatusIds::OVERLOADED:
                return Retry(/* overloaded */ true);
            case Ydb::StatusIds::PRECONDITION_FAILED:
                return Reply(EStatus::WrongRequest, TCodes::BAD_REQUEST);
            default:
                return Reply(EStatus::ExecError, TCodes::ERROR);
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        const auto it = InFlight.find(ev->Cookie);
        if (it != InFlight.end() && it->second == ev->Get()->TabletId) {
            InFlight.erase(it);
            MayHavePublished |= !ev->Get()->NotDelivered;
            Retry();
        }
    }

public:
    TPublishChecksumResultReq(const TTxProxyServices& services, TEvTxUserProxy::TEvProposeTransaction::TPtr request)
        : Services(services)
        , Request(std::move(request))
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
        if (!AppData()->FeatureFlags.GetEnableAsyncReplicationChecksumCheck() || Publication().GetTablePath().empty() ||
            !Publication().GetResult().HasMeta()) {
            return Reply(EStatus::WrongRequest, TCodes::BAD_REQUEST);
        }
        const auto& record = Request->Get()->Record;
        Schedule(record.HasExecTimeoutPeriod() ? TDuration::MilliSeconds(record.GetExecTimeoutPeriod()) : TDuration::Seconds(30),
            new TEvents::TEvWakeup());
        Resolve();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvResolveTablesResponse, Handle);
            hFunc(TEvDataShard::TEvPublishChecksumResultResponse, Handle);
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            case TEvents::TEvWakeup::EventType:
                if (ev->Get<TEvents::TEvWakeup>()->Tag) {
                    return Resolve();
                }
                return Reply(EStatus::ExecTimeout, TCodes::TIMEOUT);
        }
    }
};

}   // namespace

IActor* CreatePublishChecksumResultReq(const TTxProxyServices& services, TEvTxUserProxy::TEvProposeTransaction::TPtr request) {
    return new TPublishChecksumResultReq(services, std::move(request));
}

}   // namespace NKikimr::NTxProxy
