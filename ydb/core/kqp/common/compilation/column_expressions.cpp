#include "column_expressions.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/generic/hash.h>
#include <util/generic/utility.h>

namespace NKikimr::NKqp {

namespace {

using namespace NPrivateEvents;

constexpr auto ValidationTimeout = TDuration::Minutes(1);
constexpr auto DiscoveryTimeout = TDuration::Seconds(10);
constexpr auto MaxCandidateWait = TDuration::Seconds(10);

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
        Deadline = TActivationContext::Now() + ValidationTimeout;
        Schedule(ValidationTimeout, new TEvents::TEvWakeup());

        StartDiscoveryRound();
        TryNextCandidate();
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

    void StartDiscoveryRound() {
        DiscoveryTried = false;
        ComputeDatabase.clear();
        if (PreferLocal) {
            Candidates.push_back(SelfId().NodeId());
        }
    }

    void TryNextCandidate() {
        CancelLookup();
        ++Attempt;
        if (!Candidates.empty()) {
            return SendValidationRequest();
        }

        if (!DiscoveryTried) {
            DiscoveryTried = true;
            Schedule(DiscoveryTimeout, new TEvents::TEvWakeup(Attempt));
            return ResolveComputeDomain();
        }

        StartDiscoveryRound();
        Schedule(TDuration::Seconds(3), new TEvents::TEvWakeup(Attempt));
    }

    void SendValidationRequest() {
        const auto remaining = Deadline - TActivationContext::Now();
        const auto wait = Min(MaxCandidateWait, remaining / Candidates.size());
        const auto nodeId = Candidates.back();
        Candidates.pop_back();
        OutstandingAttempts.emplace(Attempt, nodeId);

        auto request = MakeHolder<TEvValidateColumnExpressionsRequest>(Schema, Deadline);
        NActors::ActorIdToProto(ReplyTo, request->Record.MutableOwner());
        if (ComputeDatabase && (!PreferLocal || nodeId != SelfId().NodeId())) {
            request->Record.SetExpectedComputeDatabase(ComputeDatabase);
        }
        Send(MakeKqpColumnExpressionValidationID(nodeId), request.Release(), IEventHandle::FlagTrackDelivery, Attempt);
        Schedule(wait, new TEvents::TEvWakeup(Attempt));
    }

    void ResolveComputeDomain(TPathId domain = {}) {
        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        // Shared compute resources can belong to a separate subdomain.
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
        if (ev->Cookie != Attempt) {
            return;
        }

        const auto& result = *ev->Get()->Request;
        const auto& entry = result.ResultSet.front();
        if (result.ErrorCount || !entry.DomainInfo) {
            return TryNextCandidate();
        }

        const auto& domain = *entry.DomainInfo;
        const auto computeMode = domain.ServerlessComputeResourcesMode.GetOrElse(NKikimrSubDomains::EServerlessComputeResourcesModeShared);
        if (domain.IsServerless() && computeMode != NKikimrSubDomains::EServerlessComputeResourcesModeExclusive) {
            return ResolveComputeDomain(domain.ResourcesDomainKey);
        }

        ComputeDatabase = CanonizePath(entry.Path);
        LookupActor = Register(CreateBoardLookupActor(
            MakeKqpResourceExchangeBoardPath(ComputeDatabase), SelfId(), LookupMode));
    }

    void Handle(TEvStateStorage::TEvBoardInfo::TPtr& ev) {
        if (!LookupActor || ev->Sender != LookupActor) {
            return;
        }

        LookupActor = {};
        if (ev->Get()->Status != TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
            return RetryBoardLookup();
        }

        if (LookupMode == EBoardLookupMode::Second) {
            ComputeDatabase.clear();
        }
        LookupMode = EBoardLookupMode::Second;
        THashSet<ui32> nodes;
        for (const auto& [owner, entry] : ev->Get()->InfoEntries) {
            if (!entry.Dropped && (!PreferLocal || owner.NodeId() != SelfId().NodeId())) {
                nodes.insert(owner.NodeId());
            }
        }

        Candidates.assign(nodes.begin(), nodes.end());
        if (PreferLocal && !Candidates.empty()) {
            Candidates.insert(Candidates.begin(), SelfId().NodeId());
        }
        TryNextCandidate();
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag == 0) {
            auto response = MakeHolder<TEvValidateColumnExpressionsResponse>();
            response->Record.SetStatus(Ydb::StatusIds::UNAVAILABLE);
            response->Record.SetError("KQP column expression validation timed out");
            Send(ReplyTo, response.Release());
            PassAway();
        } else if (ev->Get()->Tag == Attempt) {
            if (LookupActor) {
                return RetryBoardLookup();
            }
            TryNextCandidate();
        }
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == TEvValidateColumnExpressionsRequest::EventType) {
            OutstandingAttempts.erase(ev->Cookie);
        }

        if (ev->Cookie == Attempt) {
            TryNextCandidate();
        }
    }

    void Handle(TEvValidateColumnExpressionsResponse::TPtr& ev) {
        if (!OutstandingAttempts.erase(ev->Cookie)) {
            return;
        }

        const auto status = ev->Get()->Record.GetStatus();
        if (status == Ydb::StatusIds::UNAVAILABLE || status == Ydb::StatusIds::OVERLOADED) {
            if (ev->Cookie == Attempt) {
                TryNextCandidate();
            }
            return;
        }

        // Accept replies from earlier attempts for the same schema.
        Send(ReplyTo, ev->Release().Release());
        PassAway();
    }

    void CancelLookup() {
        if (LookupActor) {
            Send(LookupActor, new TEvents::TEvPoisonPill());
            LookupActor = {};
        }
    }

    void RetryBoardLookup() {
        // Keep the normal lookup budget and local retry before trying a single replica.
        // Return to Second when First fails so a stale replica cannot mask other candidates.
        LookupMode = LookupMode == EBoardLookupMode::Second ? EBoardLookupMode::First : EBoardLookupMode::Second;
        TryNextCandidate();
    }

    void PassAway() override {
        CancelLookup();
        for (const auto& [cookie, nodeId] : OutstandingAttempts) {
            auto cancel = MakeHolder<TEvCancelColumnExpressionValidation>();
            NActors::ActorIdToProto(ReplyTo, cancel->Record.MutableOwner());
            Send(MakeKqpColumnExpressionValidationID(nodeId), cancel.Release(), 0, cookie);
        }
        TActorBootstrapped<TColumnExpressionValidator>::PassAway();
    }

    const TActorId ReplyTo;
    const TString Database;
    const NKikimrSchemeOp::TTableDescription Schema;
    TInstant Deadline;
    bool PreferLocal = false;
    bool DiscoveryTried = false;
    EBoardLookupMode LookupMode = EBoardLookupMode::Second;
    TString ComputeDatabase;
    TVector<ui32> Candidates;
    THashMap<ui64, ui32> OutstandingAttempts;
    ui64 Attempt = 0;
    TActorId LookupActor;
};

} // namespace

IActor* CreateColumnExpressionValidator(TActorId replyTo, TString database, NKikimrSchemeOp::TTableDescription schema) {
    return new TColumnExpressionValidator(replyTo, std::move(database), std::move(schema));
}

} // namespace NKikimr::NKqp
