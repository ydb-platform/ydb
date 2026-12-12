#include "column_expressions.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

namespace NKikimr::NKqp {
namespace {

using namespace NPrivateEvents;

class TColumnExpressionValidator : public TActorBootstrapped<TColumnExpressionValidator> {
public:
    TColumnExpressionValidator(TActorId replyTo, TString database, NKikimrSchemeOp::TTableDescription schema)
        : ReplyTo(replyTo)
        , Database(std::move(database))
        , Schema(std::move(schema))
    {}

    void Bootstrap() {
        const auto& tenant = AppData()->TenantName;
        PreferLocal = tenant == Database || (tenant.empty() && SplitPath(Database).size() == 1);
        Deadline = TActivationContext::Now() + TDuration::Minutes(1);
        Schedule(TDuration::Minutes(1), new TEvents::TEvWakeup());
        ResetCandidates();
        TryNext();
        Become(&TThis::StateWork);
    }

private:
    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvValidateColumnExpressionsResponse, Handle);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvStateStorage::TEvBoardInfo, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    void ResetCandidates() {
        DiscoveryTried = false;
        if (PreferLocal) {
            Candidates.push_back(SelfId().NodeId());
        }
    }

    void TryNext() {
        ++Attempt;
        if (!Candidates.empty()) {
            const auto nodeId = Candidates.back();
            Candidates.pop_back();
            Outstanding.insert(Attempt);
            auto request = MakeHolder<TEvValidateColumnExpressionsRequest>(Schema, Deadline);
            NActors::ActorIdToProto(ReplyTo, request->Record.MutableOwner());
            Send(MakeKqpColumnExpressionValidationID(nodeId), request.Release(), IEventHandle::FlagTrackDelivery, Attempt);
            Schedule(TDuration::Seconds(10), new TEvents::TEvWakeup(Attempt));
        } else if (!DiscoveryTried) {
            DiscoveryTried = true;
            ResolveComputeDomain();
        } else {
            ResetCandidates();
            Schedule(TDuration::Seconds(3), new TEvents::TEvWakeup(Attempt));
        }
    }

    void ResolveComputeDomain(TPathId domain = {}) {
        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        // A shared serverless database and its compute resources belong to separate subdomains.
        request->DatabaseName = TString(ExtractDomain(Database));
        auto& entry = request->ResultSet.emplace_back();
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.RedirectRequired = false;
        if (domain) {
            entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
            entry.TableId = TTableId(domain.OwnerId, domain.LocalPathId);
        } else {
            entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByPath;
            entry.Path = SplitPath(Database);
        }
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()),
            IEventHandle::FlagTrackDelivery, Attempt);
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& result = *ev->Get()->Request;
        const auto& entry = result.ResultSet.front();
        if (result.ErrorCount || !entry.DomainInfo) {
            return TryNext();
        }
        const auto& domain = *entry.DomainInfo;
        if (domain.IsServerless()
                && domain.ServerlessComputeResourcesMode.GetOrElse(NKikimrSubDomains::EServerlessComputeResourcesModeShared)
                    != NKikimrSubDomains::EServerlessComputeResourcesModeExclusive)
        {
            return ResolveComputeDomain(domain.ResourcesDomainKey);
        }
        LookupActor = Register(CreateBoardLookupActor(
            MakeKqpResourceExchangeBoardPath(CanonizePath(entry.Path)), SelfId(), EBoardLookupMode::Second));
    }

    void Handle(TEvStateStorage::TEvBoardInfo::TPtr& ev) {
        LookupActor = {};
        THashSet<ui32> nodes;
        for (const auto& [owner, entry] : ev->Get()->InfoEntries) {
            if (!entry.Dropped && (!PreferLocal || owner.NodeId() != SelfId().NodeId())) {
                nodes.insert(owner.NodeId());
            }
        }
        Candidates.assign(nodes.begin(), nodes.end());
        TryNext();
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag == 0) {
            auto response = MakeHolder<TEvValidateColumnExpressionsResponse>();
            response->Record.SetStatus(Ydb::StatusIds::UNAVAILABLE);
            response->Record.SetError("KQP column expression validation timed out");
            Send(ReplyTo, response.Release());
            PassAway();
        } else if (ev->Get()->Tag == Attempt) {
            TryNext();
        }
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == TEvValidateColumnExpressionsRequest::EventType) {
            Outstanding.erase(ev->Cookie);
        }
        if (ev->Cookie == Attempt) {
            TryNext();
        }
    }

    void Handle(TEvValidateColumnExpressionsResponse::TPtr& ev) {
        if (!Outstanding.erase(ev->Cookie)) {
            return;
        }
        const auto status = ev->Get()->Record.GetStatus();
        if (status == Ydb::StatusIds::UNAVAILABLE || status == Ydb::StatusIds::OVERLOADED) {
            if (ev->Cookie == Attempt) {
                TryNext();
            }
            return;
        }
        // A previous attempt can complete while the same schema is being retried.
        Send(ReplyTo, ev->Release().Release());
        PassAway();
    }

    void PassAway() override {
        if (LookupActor) {
            Send(LookupActor, new TEvents::TEvPoisonPill());
        }
        TActorBootstrapped<TColumnExpressionValidator>::PassAway();
    }

    const TActorId ReplyTo;
    const TString Database;
    const NKikimrSchemeOp::TTableDescription Schema;
    TInstant Deadline;
    bool PreferLocal = false;
    bool DiscoveryTried = false;
    TVector<ui32> Candidates;
    THashSet<ui64> Outstanding;
    ui64 Attempt = 0;
    TActorId LookupActor;
};

} // namespace

IActor* CreateColumnExpressionValidator(TActorId replyTo, TString database, NKikimrSchemeOp::TTableDescription schema) {
    return new TColumnExpressionValidator(replyTo, std::move(database), std::move(schema));
}

} // namespace NKikimr::NKqp
