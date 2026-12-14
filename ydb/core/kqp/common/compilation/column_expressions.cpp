#include "column_expressions.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/generic/hash.h>
#include <util/generic/utility.h>

#include <algorithm>
#include <optional>

namespace NKikimr::NKqp {

namespace {

using namespace NPrivateEvents;

constexpr auto ValidationTimeout = TDuration::Minutes(1);
constexpr auto DiscoveryTimeout = TDuration::Seconds(10);
constexpr auto MaxCandidateWait = TDuration::Seconds(10);
constexpr auto DefaultBoardLookupMode = EBoardLookupMode::SecondWithAllReplies;

NKikimrKqp::TColumnExpressionValidationInput MakeValidationInput(const NKikimrSchemeOp::TTableDescription& schema) {
    NKikimrKqp::TColumnExpressionValidationInput input;
    input.MutableColumns()->Reserve(schema.ColumnsSize());
    for (const auto& source : schema.GetColumns()) {
        auto& column = *input.AddColumns();
        column.SetName(source.GetName());
        column.SetType(source.GetType());
        column.SetNotNull(source.GetNotNull());
        if (source.HasTypeInfo()) {
            column.MutableTypeInfo()->CopyFrom(source.GetTypeInfo());
        }

        if (source.HasDefaultFromExpression()) {
            const auto& definition = source.GetDefaultFromExpression();
            auto& expression = *column.MutableExpression();
            expression.SetWritable(definition.GetWritable());
            expression.SetStored(definition.GetStored());

            auto& sql = *expression.MutableSql();
            sql.SetText(definition.GetExprText());
            sql.SetVersion(definition.GetExprTextVersion());
        }
    }
    return input;
}

class TColumnExpressionValidator : public TActorBootstrapped<TColumnExpressionValidator> {
public:
    TColumnExpressionValidator(TActorId replyTo, TString database, const NKikimrSchemeOp::TTableDescription& schema,
            TInstant deadline)
        : ReplyTo(replyTo)
        , Database(CanonizePath(database))
        , Input(MakeValidationInput(schema))
        , Deadline(deadline)
    {}

    void Bootstrap() {
        const auto& tenant = AppData()->TenantName;
        PreferLocal = CanonizePath(tenant) == Database || (tenant.empty() && SplitPath(Database).size() == 1);
        const auto now = TActivationContext::Now();
        Deadline = Min(Deadline, now + ValidationTimeout);
        if (now >= Deadline) {
            return ReplyTimeout();
        }
        Schedule(Deadline - now, new TEvents::TEvWakeup());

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
        ExtendedBoardLookup = false;
        CandidateDeadline.reset();
        TriedNodes.clear();
        ComputeDatabase = Database;
        if (PreferLocal) {
            Candidates.push_back(SelfId().NodeId());
        }
    }

    void TryNextCandidate() {
        if (TActivationContext::Now() >= Deadline) {
            return ReplyTimeout();
        }

        CancelLookup();
        RetireFallback();
        ++Attempt;

        while (!Candidates.empty() && std::any_of(OutstandingAttempts.begin(), OutstandingAttempts.end(), [&](const auto& attempt) {
            return attempt.second == Candidates.back();
        })) {
            Candidates.pop_back();
        }

        if (!Candidates.empty()) {
            return SendValidationRequest();
        }

        if (!DiscoveryTried) {
            DiscoveryTried = true;
            Schedule(DiscoveryTimeout, new TEvents::TEvWakeup(Attempt));
            return ResolveComputeDomain();
        }

        if (CandidateDeadline) {
            CandidateDeadline.reset();
            ExtendedBoardLookup = true;
            const auto remaining = Deadline - TActivationContext::Now();
            const auto lookupBudget = Min(DiscoveryTimeout, remaining / 2);
            return StartBoardLookup(lookupBudget);
        }

        StartDiscoveryRound();
        Schedule(TDuration::Seconds(3), new TEvents::TEvWakeup(Attempt));
    }

    void SendValidationRequest() {
        const auto now = TActivationContext::Now();
        const auto remaining = CandidateDeadline.value_or(Deadline) - now;
        const auto wait = Min(MaxCandidateWait, remaining / Candidates.size());
        const auto nodeId = Candidates.back();
        Candidates.pop_back();
        OutstandingAttempts.emplace(Attempt, nodeId);
        TriedNodes.insert(nodeId);

        if (!PrimaryAttempt) {
            PrimaryAttempt = Attempt;
        }
        const auto workerDeadline = PrimaryAttempt == Attempt ? Deadline : Min(Deadline, now + wait);

        auto request = MakeHolder<TEvValidateColumnExpressionsRequest>(Input, workerDeadline);
        NActors::ActorIdToProto(ReplyTo, request->Record.MutableOwner());
        request->Record.SetExpectedComputeDatabase(ComputeDatabase);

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
        StartBoardLookup();
    }

    void StartBoardLookup(TDuration lookupTimeout = {}) {
        LookupActor = Register(CreateBoardLookupActor(
            MakeKqpResourceExchangeBoardPath(ComputeDatabase), SelfId(), LookupMode, {}, 0, lookupTimeout));
    }

    void Handle(TEvStateStorage::TEvBoardInfo::TPtr& ev) {
        if (!LookupActor || ev->Sender != LookupActor) {
            return;
        }

        LookupActor = {};
        if (ev->Get()->Status != TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
            return RetryBoardLookup();
        }

        LookupMode = DefaultBoardLookupMode;
        if (ev->Get()->CollectionTimedOut && !ExtendedBoardLookup) {
            // Leave time for a wider lookup and an attempt on a newly discovered compiler.
            const auto remaining = Deadline - TActivationContext::Now();
            CandidateDeadline = Deadline - Min(DiscoveryTimeout + MaxCandidateWait, remaining / 2);
        }

        THashSet<ui32> nodes;
        for (const auto& [owner, entry] : ev->Get()->InfoEntries) {
            const auto nodeId = owner.NodeId();
            if (!entry.Dropped && (!PreferLocal || nodeId != SelfId().NodeId())) {
                nodes.insert(nodeId);
            }
        }

        Candidates.assign(nodes.begin(), nodes.end());
        if (ExtendedBoardLookup) {
            // Candidates are popped from the back.
            std::partition(Candidates.begin(), Candidates.end(), [&](ui32 nodeId) {
                return TriedNodes.contains(nodeId);
            });
        }

        if (PreferLocal && !Candidates.empty()) {
            Candidates.insert(Candidates.begin(), SelfId().NodeId());
        }
        TryNextCandidate();
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        const auto tag = ev->Get()->Tag;
        if (tag == 0) {
            return ReplyTimeout();
        }

        if (tag != Attempt) {
            return;
        }
        if (LookupActor) {
            return RetryBoardLookup();
        }
        TryNextCandidate();
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == TEvValidateColumnExpressionsRequest::EventType) {
            CompleteAttempt(ev->Cookie);
        }

        if (ev->Cookie == Attempt) {
            TryNextCandidate();
        }
    }

    void Handle(TEvValidateColumnExpressionsResponse::TPtr& ev) {
        if (!CompleteAttempt(ev->Cookie)) {
            return;
        }

        if (TActivationContext::Now() >= Deadline) {
            return ReplyTimeout();
        }

        const auto& record = ev->Get()->Record;
        const auto status = record.GetStatus();
        const bool retryable = status == Ydb::StatusIds::UNAVAILABLE || status == Ydb::StatusIds::OVERLOADED;
        const bool missingResult = status == Ydb::StatusIds::SUCCESS && !record.HasResult();
        if (retryable || missingResult) {
            if (ev->Cookie == Attempt) {
                TryNextCandidate();
            }
            return;
        }

        // A live primary can still finish after its candidate timer expires.
        Send(ReplyTo, ev->Release().Release());
        PassAway();
    }

    void ReplyTimeout() {
        auto response = MakeHolder<TEvValidateColumnExpressionsResponse>();
        response->Record.SetStatus(Ydb::StatusIds::UNAVAILABLE);
        response->Record.SetError("KQP column expression validation timed out");
        Send(ReplyTo, response.Release());
        PassAway();
    }

    bool CompleteAttempt(ui64 cookie) {
        if (PrimaryAttempt == cookie) {
            PrimaryAttempt.reset();
        }
        return OutstandingAttempts.erase(cookie);
    }

    void CancelValidation(ui64 cookie, ui32 nodeId) {
        auto cancel = MakeHolder<TEvCancelColumnExpressionValidation>();
        NActors::ActorIdToProto(ReplyTo, cancel->Record.MutableOwner());
        Send(MakeKqpColumnExpressionValidationID(nodeId), cancel.Release(), 0, cookie);
    }

    void RetireFallback() {
        const auto fallback = OutstandingAttempts.find(Attempt);
        if (fallback == OutstandingAttempts.end() || PrimaryAttempt == Attempt) {
            return;
        }

        // Ignore replies that arrive after cancellation.
        CancelValidation(fallback->first, fallback->second);
        OutstandingAttempts.erase(fallback);
    }

    void CancelLookup() {
        if (LookupActor) {
            Send(LookupActor, new TEvents::TEvPoisonPill());
            LookupActor = {};
        }
    }

    void RetryBoardLookup() {
        // Keep the normal lookup budget and local retry before trying a single replica.
        // After the single-replica fallback, give the other replicas a chance to reply.
        LookupMode = LookupMode == EBoardLookupMode::First ? DefaultBoardLookupMode : EBoardLookupMode::First;
        TryNextCandidate();
    }

    void PassAway() override {
        CancelLookup();

        for (const auto& [cookie, nodeId] : OutstandingAttempts) {
            CancelValidation(cookie, nodeId);
        }

        TActorBootstrapped<TColumnExpressionValidator>::PassAway();
    }

    const TActorId ReplyTo;
    const TString Database;
    const NKikimrKqp::TColumnExpressionValidationInput Input;
    TInstant Deadline;
    bool PreferLocal = false;
    bool DiscoveryTried = false;
    bool ExtendedBoardLookup = false;
    EBoardLookupMode LookupMode = DefaultBoardLookupMode;
    std::optional<TInstant> CandidateDeadline;
    TString ComputeDatabase;
    TVector<ui32> Candidates;
    THashSet<ui32> TriedNodes;
    THashMap<ui64, ui32> OutstandingAttempts;
    std::optional<ui64> PrimaryAttempt;
    ui64 Attempt = 0;
    TActorId LookupActor;
};

} // namespace

NPrivateEvents::TEvValidateColumnExpressionsRequest::TEvValidateColumnExpressionsRequest(
    const NKikimrSchemeOp::TTableDescription& schema, TInstant deadline)
{
    *Record.MutableInput() = MakeValidationInput(schema);
    Record.SetDeadlineMicros(deadline.MicroSeconds());
}

NPrivateEvents::TEvValidateColumnExpressionsRequest::TEvValidateColumnExpressionsRequest(
    const NKikimrKqp::TColumnExpressionValidationInput& input, TInstant deadline)
{
    Record.MutableInput()->CopyFrom(input);
    Record.SetDeadlineMicros(deadline.MicroSeconds());
}

IActor* CreateColumnExpressionValidator(TActorId replyTo, TString database, const NKikimrSchemeOp::TTableDescription& schema,
        TInstant deadline)
{
    return new TColumnExpressionValidator(replyTo, std::move(database), schema, deadline);
}

NKikimrSchemeOp::TTableDescription MakeValidatedColumnDependencies(const NKikimrKqp::TColumnExpressionValidationResult& result) {
    NKikimrSchemeOp::TTableDescription dependencies;
    for (const auto& column : result.GetColumns()) {
        auto& validated = *dependencies.AddColumns();
        validated.SetName(column.GetName());
        validated.MutableDefaultFromExpression()->MutableDependencyColumnNames()->CopyFrom(column.GetDependencies());
    }
    return dependencies;
}

} // namespace NKikimr::NKqp
