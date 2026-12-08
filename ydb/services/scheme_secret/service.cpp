#include "service.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/tx/scheme_board/subscriber.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/services/metadata/secret/fetcher.h>
#include <ydb/services/metadata/secret/snapshot.h>
#include <ydb/services/metadata/service.h>
#include <ydb/services/scheme_secret/resolver.h>

#include <algorithm>
#include <limits>
#include <vector>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SCHEMA_SECRET_CACHE

namespace NKikimr::NSecret {

namespace {

class TDescribeSecretsActor: public NActors::TActorBootstrapped<TDescribeSecretsActor> {
    STRICT_STFUNC(StateFunc,
        hFunc(NMetadata::NProvider::TEvRefreshSubscriberData, Handle);
    )

    void Handle(NMetadata::NProvider::TEvRefreshSubscriberData::TPtr& ev) {
        auto snapshot = ev->Get()->GetSnapshotAs<NMetadata::NSecret::TSnapshot>();

        std::vector<TString> secretValues;
        secretValues.reserve(SecretIds.size());
        for (const auto& secretId: SecretIds) {
            auto secretValue = snapshot->GetSecretValue(NMetadata::NSecret::TSecretIdOrValue::BuildAsId(secretId));
            if (secretValue.IsSuccess()) {
                secretValues.push_back(secretValue.DetachResult());
                continue;
            }

            auto secretIds = snapshot->GetSecretIds(UserToken, secretId.GetSecretId());
            if (secretIds.size() > 1) {
                const auto err = TStringBuilder() << "several secrets with name '"
                    << secretId.GetSecretId() << "' were found";
                CompleteAndPassAway(
                    NKqp::TEvDescribeSecretsResponse::TDescription(
                        Ydb::StatusIds::BAD_REQUEST,
                        { NYql::TIssue(err) }
                    )
                );
                return;
            }

            if (!secretIds.empty()) {
                secretValue = snapshot->GetSecretValue(NMetadata::NSecret::TSecretIdOrValue::BuildAsId(secretIds[0]));
                if (secretValue.IsSuccess()) {
                    secretValues.push_back(secretValue.DetachResult());
                    continue;
                }
            }

            if (!AskSent) {
                AskSent = true;
                Send(NMetadata::NProvider::MakeServiceId(
                    SelfId().NodeId()), new NMetadata::NProvider::TEvAskSnapshot(GetSecretsSnapshotParser()
                ));
            } else {
                const auto err = TStringBuilder() << "secret with name '" << secretId.GetSecretId() << "' not found";
                CompleteAndPassAway(
                    NKqp::TEvDescribeSecretsResponse::TDescription(
                        Ydb::StatusIds::BAD_REQUEST,
                        { NYql::TIssue(err) }
                    )
                );
            }
            return;
        }

        CompleteAndPassAway(NKqp::TEvDescribeSecretsResponse::TDescription(secretValues));
    }

    void CompleteAndPassAway(const NKqp::TEvDescribeSecretsResponse::TDescription& response) {
        Promise.SetValue(response);

        Send(NMetadata::NProvider::MakeServiceId(
            SelfId().NodeId()), new NMetadata::NProvider::TEvUnsubscribeExternal(GetSecretsSnapshotParser()
        ));
        PassAway();
    }

    NMetadata::NFetcher::ISnapshotsFetcher::TPtr GetSecretsSnapshotParser() {
        return std::make_shared<NMetadata::NSecret::TSnapshotsFetcher>();
    }

public:
    TDescribeSecretsActor(const TString& ownerUserId, const std::vector<TString>& secretIds,
        NThreading::TPromise<NKqp::TEvDescribeSecretsResponse::TDescription> promise
    )
        : UserToken(NACLib::TUserToken{ownerUserId, TVector<NACLib::TSID>{}})
        , SecretIds(CreateSecretIds(ownerUserId, secretIds))
        , Promise(promise)
    {
    }

    void Bootstrap() {
        if (!NMetadata::NProvider::TServiceOperator::IsEnabled()) {
            Promise.SetValue(
                NKqp::TEvDescribeSecretsResponse::TDescription(
                    Ydb::StatusIds::INTERNAL_ERROR,
                    { NYql::TIssue("metadata service is not active") }
                )
            );
            PassAway();
            return;
        }

        Send(NMetadata::NProvider::MakeServiceId(
            SelfId().NodeId()), new NMetadata::NProvider::TEvSubscribeExternal(GetSecretsSnapshotParser()
        ));
        Become(&TDescribeSecretsActor::StateFunc);
    }

private:
    static std::vector<NMetadata::NSecret::TSecretId> CreateSecretIds(const TString& ownerUserId,
        const std::vector<TString>& secretIds
    ) {
        std::vector<NMetadata::NSecret::TSecretId> result;
        for (const TString& secretId : secretIds) {
            result.emplace_back(ownerUserId, secretId);
        }
        return result;
    }

private:
    std::optional<NACLib::TUserToken> UserToken;
    const std::vector<NMetadata::NSecret::TSecretId> SecretIds;
    NThreading::TPromise<NKqp::TEvDescribeSecretsResponse::TDescription> Promise;
    bool AskSent = false;
};

IActor* CreateDescribeSecretsActor(const TString& ownerUserId, const std::vector<TString>& secretIds,
    NThreading::TPromise<NKqp::TEvDescribeSecretsResponse::TDescription> promise
) {
    return new TDescribeSecretsActor(ownerUserId, secretIds, promise);
}

// It's a hack so we can simulate Scheme Cache retryable errors in tests
NSchemeCache::TSchemeCacheNavigate::EStatus GetSchemeCacheEntryStatus(
    const TDescribeSchemaSecretsService::ISchemeCacheStatusGetter* schemeCacheStatusGetter,
    NSchemeCache::TSchemeCacheNavigate::TEntry& entry)
{
    if (schemeCacheStatusGetter) {
        return schemeCacheStatusGetter->GetStatus(entry);
    }
    return entry.Status;
}

NKikimrScheme::EStatus GetSchemeShardPathStatus(
    const TDescribeSchemaSecretsService::ISchemeShardStatusGetter* schemeShardStatusGetter,
    const NKikimrScheme::TEvDescribeSchemeResult& record)
{
    if (schemeShardStatusGetter) {
        return schemeShardStatusGetter->GetStatus(record);
    }
    return record.GetStatus();
}

bool IsRetryableSchemeShardStatus(NKikimrScheme::EStatus status) {
    return status == NKikimrScheme::EStatus::StatusNotAvailable;
}

Ydb::StatusIds::StatusCode MapSchemeShardStatus(NKikimrScheme::EStatus status) {
    switch (status) {
        case NKikimrScheme::EStatus::StatusNotAvailable:
            return Ydb::StatusIds::UNAVAILABLE;
        default:
            return Ydb::StatusIds::BAD_REQUEST;
    }
}

TString MakeSchemeShardErrorMessage(NKikimrScheme::EStatus status, const TString& secretName) {
    switch (status) {
        case NKikimrScheme::EStatus::StatusNotAvailable:
            return TStringBuilder() << "Schemeshard is not available for secret `" << secretName << "`";
        case NKikimrScheme::EStatus::StatusPathDoesNotExist:
            return TStringBuilder() << "Secret `" << secretName << "` not found";
        case NKikimrScheme::EStatus::StatusAccessDenied:
            return TStringBuilder() << "Access denied to secret `" << secretName << "`";
        default:
            return TStringBuilder() << "Failed to resolve secret `" << secretName << "`";
    }
}

TString ListSecrets(const TVector<TString>& paths) {
    if (paths.empty()) {
        return "";
    }
    if (paths.size() == 1) {
        return TStringBuilder() << "secret `" << paths[0] << "`";
    }

    auto sb = TStringBuilder() << "secrets ";
    for (size_t i = 0; i < paths.size(); ++i) {
        sb << "`" << paths[i] << "`";
        if (i + 1 < paths.size()) {
            sb << ", ";
        }
    }
    return sb;
}


constexpr TDuration ShortRetryBudget = TDuration::Seconds(10);
constexpr TDuration LongRetryBudget = TDuration::Minutes(60);
constexpr TDuration SchemeShardAttemptTimeout = TDuration::Seconds(5);

IRetryPolicy<>::TPtr MakeShortRetryPolicy() {
    return IRetryPolicy<>::GetExponentialBackoffPolicy(
        [](){ return ERetryErrorClass::ShortRetry; },
        /* minDelay */ TDuration::MilliSeconds(100),
        /* minLongRetryDelay */ TDuration::MilliSeconds(500),
        /* maxDelay */ TDuration::Seconds(5),
        /* maxRetries */ 10,
        /* maxTime */ ShortRetryBudget
    );
}

IRetryPolicy<>::TPtr MakeLongRetryPolicy() {
    return IRetryPolicy<>::GetExponentialBackoffPolicy(
        [](){ return ERetryErrorClass::LongRetry; },
        /* minDelay */ TDuration::Seconds(1),
        /* minLongRetryDelay */ TDuration::Seconds(10),
        /* maxDelay */ TDuration::Seconds(30),
        /* maxRetries */ std::numeric_limits<size_t>::max(),
        /* maxTime */ LongRetryBudget
    );
}

IRetryPolicy<>::TPtr ConvertEnumToRetryPolicy(ERetryPolicy policy) {
    switch (policy) {
        case ERetryPolicy::ShortRetries:
            return MakeShortRetryPolicy();
        case ERetryPolicy::LongRetries:
            return MakeLongRetryPolicy();
        case ERetryPolicy::NoRetries:
            return IRetryPolicy<>::GetNoRetryPolicy();
    }
    Y_UNREACHABLE();
}
}  // anonymous namespace

void TDescribeSchemaSecretsService::HandleIncomingRequest(TEvResolveSecret::TPtr& ev) {
    YDB_LOG_DEBUG("HandleIncomingRequest",
        {"event", "TEvResolveSecret"},
        {"requestId", LastRequestId},
        {"secrets", ev->Get()->SecretNames}
    );

    if (ev->Get()->SecretNames.empty()) {
        YDB_LOG_WARN("Empty secret names list",
            {"event", "TEvResolveSecret"},
            {"requestId", LastRequestId}
        );
        static const auto emptyRequest =
            NKqp::TEvDescribeSecretsResponse::TDescription(
                Ydb::StatusIds::BAD_REQUEST,
                { NYql::TIssue("empty secret names list") }
            );
        ev->Get()->Promise.SetValue(emptyRequest);
        return;
    }

    SaveIncomingRequestInfo(*ev->Get());
    SendSchemeCacheRequests(*ev->Get(), LastRequestId);
    ++LastRequestId;
}

void TDescribeSchemaSecretsService::HandleIncomingSchemeCacheRetryRequest(TEvResolveSecretSchemeCacheRetry::TPtr& ev) {
    YDB_LOG_NOTICE("HandleIncomingRequest",
        {"event", "TEvResolveSecretSchemeCacheRetry"},
        {"requestId", ev->Get()->InitialRequestId}
    );

    const auto it = RequestsInFlight.find(ev->Get()->InitialRequestId);
    Y_ENSURE(it != RequestsInFlight.end(), "Unregistered requestId: " << ToString(ev->Get()->InitialRequestId));
    Y_ENSURE(it->second.Request.Get(), "Initial request was not saved");
    SendSchemeCacheRequests(*it->second.Request.Get(), ev->Get()->InitialRequestId);
}

void TDescribeSchemaSecretsService::HandleSchemeShardWakeup(TEvSchemeShardWakeup::TPtr& ev) {
    const ui64 attemptId = ev->Get()->AttemptId;
    const auto it = SchemeShardAttempts.find(attemptId);
    if (it == SchemeShardAttempts.end() || it->second->CurrentAttemptId != attemptId) {
        return;
    }

    const auto group = it->second;
    const auto now = TActivationContext::Monotonic();
    RemoveFinishedWaitersFromFront(*group, now);
    if (group->Waiters.empty() || HasCachedSecret(group->Path, group->Revision)) {
        FinishSchemeShardGroup(*group, NKikimrScheme::StatusSuccess, now);
    } else if (now < group->ActionAt) {
        // Only a waiter's deadline elapsed. Others keep the original backoff or timeout.
        ScheduleSchemeShardWakeup(*group);
    } else if (group->State != TSchemeShardGroup::EState::Backoff) {
        // Keep the cookie registered. This send can still succeed after a retry is scheduled.
        HandleSchemeShardFailure(group, NKikimrScheme::StatusNotAvailable, now);
    } else {
        group->State = TSchemeShardGroup::EState::RetryRead;
        SendSchemeShardRequest(*group);
    }
}

void TDescribeSchemaSecretsService::HandleSchemeCacheResponse(
    TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev
) {
    const auto requestId = ev->Cookie;
    YDB_LOG_DEBUG("HandleSchemeCacheResponse",
        {"event", "TEvNavigateKeySetResult"},
        {"requestId", requestId}
    );

    auto respIt = ResolveInFlight.find(requestId);
    Y_ENSURE(respIt != ResolveInFlight.end(), "such requestId is not registered");

    TAutoPtr<NSchemeCache::TSchemeCacheNavigate> request = ev->Get()->Request;
    if (HandleSchemeCacheErrorsIfAny(requestId, *request)) {
        return;
    }

    const auto& initial = *RequestsInFlight.at(requestId).Request;
    for (const auto& entry: request->ResultSet) {
        const auto& secretDescription = entry.SecretInfo->Description;
        Y_ENSURE(!secretDescription.HasValue(), "SchemeCache must never contain secret values");

        const TString path = CanonizePath(entry.Path);
        const TSecretRevision revision{entry.TableId.PathId, secretDescription.GetVersion()};
        if (HasCachedSecret(path, revision)) {
            ++respIt->second.FilledSecretsCnt;
            continue;
        }

        const auto policy = initial.Settings.RetryPolicy;
        const auto [first, last] = SchemeShardGroups.equal_range(revision);
        const auto it = std::find_if(first, last, [&](const auto& item) {
            const auto& group = *item.second;
            return group.Database == initial.Database && group.Path == path && group.Policy == policy;
        });
        if (it != last) {
            auto& group = *it->second;
            TSchemeShardWaiter waiter{requestId, nullptr};
            if (group.State != TSchemeShardGroup::EState::FirstRead) {
                waiter.StartRetries(policy, TActivationContext::Monotonic());
            }
            Y_DEBUG_ABORT_UNLESS(group.Waiters.back().Deadline <= waiter.Deadline);
            group.Waiters.push(std::move(waiter));
            continue;
        }

        auto group = std::make_shared<TSchemeShardGroup>();
        group->Revision = revision;
        group->Policy = policy;
        group->Database = initial.Database;
        group->Path = path;
        group->Waiters.push({requestId, nullptr});
        SchemeShardGroups.emplace(revision, group);
        RegisterSchemeShardAttempt(group);
        SendSchemeShardRequest(*group);
    }

    FillResponseIfFinished(requestId, respIt->second);
}

bool TDescribeSchemaSecretsService::HasCachedSecret(const TString& path, const TSecretRevision& revision) const {
    const auto* cached = VersionedSecrets.FindPtr(path);
    return cached && cached->PathOwnerId == revision.PathId.OwnerId && cached->PathId == revision.PathId.LocalPathId
        && cached->SecretVersion == revision.Version;
}

void TDescribeSchemaSecretsService::RegisterSchemeShardAttempt(const TSchemeShardGroup::TPtr& group) {
    group->CurrentAttemptId = NextSchemeShardAttemptId++;
    group->AttemptIds.insert(group->CurrentAttemptId);
    SchemeShardAttempts.emplace(group->CurrentAttemptId, group);
}

void TDescribeSchemaSecretsService::SendSchemeShardRequest(TSchemeShardGroup& group) {
    auto request = MakeHolder<TEvTxUserProxy::TEvNavigate>();
    request->Record.SetDatabaseName(group.Database);
    auto* describe = request->Record.MutableDescribePath();
    describe->SetPath(group.Path);
    describe->MutableOptions()->SetReturnSecretValue(true);

    group.ActionAt = TActivationContext::Monotonic() + SchemeShardAttemptTimeout;
    Send(MakeTxProxyID(), request.Release(), 0, group.CurrentAttemptId);
    ScheduleSchemeShardWakeup(group);
}

void TDescribeSchemaSecretsService::ScheduleSchemeShardWakeup(const TSchemeShardGroup& group) {
    const auto next = Min(group.ActionAt, group.Waiters.front().Deadline);
    Schedule(next, new TEvSchemeShardWakeup(group.CurrentAttemptId));
}

void TDescribeSchemaSecretsService::HandleSchemeShardResponse(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
    const ui64 attemptId = ev->Cookie;
    const auto it = SchemeShardAttempts.find(attemptId);
    if (it == SchemeShardAttempts.end()) {
        return;
    }
    const auto group = it->second;
    const bool current = group->CurrentAttemptId == attemptId;
    if (current && group->State == TSchemeShardGroup::EState::Backoff) {
        return;
    }
    SchemeShardAttempts.erase(it);
    group->AttemptIds.erase(attemptId);

    const auto& record = ev->Get()->GetRecord();
    auto status = GetSchemeShardPathStatus(SchemeShardStatusGetter, record);
    const auto now = TActivationContext::Monotonic();
    if (status == NKikimrScheme::StatusSuccess) {
        const auto& secret = record.GetPathDescription().GetSecretDescription();
        const TSecretRevision revision{{record.GetPathOwnerId(), record.GetPathId()}, secret.GetVersion()};
        if (secret.HasValue() && secret.HasVersion() && record.HasPathOwnerId() && record.HasPathId()
            && revision == group->Revision && CanonizePath(record.GetPath()) == group->Path)
        {
            PublishSchemeShardResult(*group, secret.GetValue(), now);
            return;
        }
        // The requested revision may have changed between SchemeCache navigation and the read.
        status = NKikimrScheme::StatusNotAvailable;
    }
    if (current) {
        HandleSchemeShardFailure(group, status, now);
    }
}

void TDescribeSchemaSecretsService::HandleSchemeShardFailure(const TSchemeShardGroup::TPtr& group,
    NKikimrScheme::EStatus status, TMonotonic now)
{
    if (IsRetryableSchemeShardStatus(status) && group->Policy != ERetryPolicy::NoRetries) {
        if (!HasCachedSecret(group->Path, group->Revision)) {
            RetrySchemeShardGroup(group, now);
            return;
        }
        status = NKikimrScheme::StatusSuccess;
    }
    FinishSchemeShardGroup(*group, status, now);
}

void TDescribeSchemaSecretsService::FinishSchemeShardGroup(TSchemeShardGroup& group, NKikimrScheme::EStatus status,
    TMonotonic now)
{
    for (ui64 attemptId : group.AttemptIds) {
        SchemeShardAttempts.erase(attemptId);
    }
    auto [first, last] = SchemeShardGroups.equal_range(group.Revision);
    for (auto it = first; it != last; ++it) {
        if (it->second.get() == &group) {
            SchemeShardGroups.erase(it);
            break;
        }
    }

    RemoveFinishedWaitersFromFront(group, now);
    while (!group.Waiters.empty()) {
        const ui64 requestId = group.Waiters.front().RequestId;
        group.Waiters.pop();
        auto* response = ResolveInFlight.FindPtr(requestId);
        if (!response) {
            continue;
        }
        if (status == NKikimrScheme::StatusSuccess) {
            ++response->FilledSecretsCnt;
            FillResponseIfFinished(requestId, *response);
        } else {
            FillResponse(requestId, NKqp::TEvDescribeSecretsResponse::TDescription(
                MapSchemeShardStatus(status), { NYql::TIssue(MakeSchemeShardErrorMessage(status, group.Path)) }));
        }
    }
}

void TDescribeSchemaSecretsService::PublishSchemeShardResult(TSchemeShardGroup& source, const TString& value, TMonotonic now) {
    RemoveFinishedWaitersFromFront(source, now);
    if (source.Waiters.empty()) {
        FinishSchemeShardGroup(source, NKikimrScheme::StatusSuccess, now);
        return;
    }

    if (!SchemeBoardSubscribers.contains(source.Path)) {
        SchemeBoardSubscribers[source.Path] = Register(CreateSchemeBoardSubscriber(SelfId(), source.Path));
    }
    VersionedSecrets[source.Path] = TVersionedSecret{
        .SecretVersion = source.Revision.Version,
        .PathId = source.Revision.PathId.LocalPathId,
        .PathOwnerId = source.Revision.PathId.OwnerId,
        .Name = source.Path,
        .Value = value,
    };

    FinishSchemeShardGroup(source, NKikimrScheme::StatusSuccess, now);
    auto [it, end] = SchemeShardGroups.equal_range(source.Revision);
    while (it != end) {
        // Finishing a group erases its entry from this range.
        auto peer = (it++)->second;
        if (peer->Database == source.Database && peer->Path == source.Path) {
            FinishSchemeShardGroup(*peer, NKikimrScheme::StatusSuccess, now);
        }
    }
}

void TDescribeSchemaSecretsService::FillResponse(const ui64& requestId,
    const NKqp::TEvDescribeSecretsResponse::TDescription& response
) {
    auto respIt = ResolveInFlight.find(requestId);
    Y_ENSURE(respIt != ResolveInFlight.end(), "Unregistered requestId: " << ToString(requestId));
    respIt->second.Result.SetValue(response);
    ResolveInFlight.erase(respIt);
    RequestsInFlight.erase(requestId);
}

void TDescribeSchemaSecretsService::Bootstrap() {
    YDB_LOG_DEBUG("Bootstrap");
    Become(&TDescribeSchemaSecretsService::StateWait);
}

void TDescribeSchemaSecretsService::SaveIncomingRequestInfo(const TEvResolveSecret& ev) {
    TResponseContext ctx;
    for (size_t i = 0; i < ev.SecretNames.size(); ++i) {
        ctx.Secrets.emplace(ev.SecretNames[i], i);
        ctx.Result = ev.Promise;
    }
    ResolveInFlight[LastRequestId] = std::move(ctx);

    RequestsInFlight.emplace(LastRequestId, TRequestContext(ev.MakeCopy()));
}

void TDescribeSchemaSecretsService::SendSchemeCacheRequests(const TEvResolveSecret& ev, const ui64 requestId) {
    const auto userToken = ev.UserToken;
    TAutoPtr<NSchemeCache::TSchemeCacheNavigate> request(new NSchemeCache::TSchemeCacheNavigate());
    for (const auto& secretName : ev.SecretNames) {
        NSchemeCache::TSchemeCacheNavigate::TEntry entry;
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.Path = SplitPath(secretName);
        if (userToken && userToken->GetUserSID()) {
            entry.Access = NACLib::SelectRow;
        }
        request->ResultSet.emplace_back(entry);
    }
    if (userToken && userToken->GetUserSID()) {
        request->UserToken = userToken;
    }
    request->DatabaseName = ev.Database;

    Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request), 0, requestId);
}

bool TDescribeSchemaSecretsService::HandleSchemeCacheErrorsIfAny(const ui64& requestId,
    NSchemeCache::TSchemeCacheNavigate& result
) {
    if (result.ResultSet.empty()) {
        YDB_LOG_NOTICE("SchemeCache error: empty response",
            {"event", "TEvNavigateKeySetResult"},
            {"requestId", requestId}
        );
        FillResponse(
            requestId,
            NKqp::TEvDescribeSecretsResponse::TDescription(
                Ydb::StatusIds::BAD_REQUEST,
                { NYql::TIssue("secrets were not found") }
            )
        );
        return true;
    }

    bool retryableError = false;
    TString firstUnresolvedPath;
    for (size_t i = 0; i < result.ResultSet.size(); ++i) {
        auto& entry = result.ResultSet[i];
        switch (GetSchemeCacheEntryStatus(SchemeCacheStatusGetter, entry)) {
            case NSchemeCache::TSchemeCacheNavigate::EStatus::Ok: {
                break;
            }
            case NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError: {
                retryableError = true;
                if (firstUnresolvedPath.empty()) {
                    firstUnresolvedPath = CanonizePath(entry.Path);
                }
                // we don't skip the remaining entries, since if there is a not retryable error,
                // we should not retry anything
                break;
            }
            default: {
                // we look at the all remaining entries, to report about all failed secrets
                TVector<TString> unresolvedPaths;
                unresolvedPaths.reserve(result.ResultSet.size());
                unresolvedPaths.push_back(CanonizePath(entry.Path));
                for (size_t j = i + 1; j < result.ResultSet.size(); ++j) {
                    auto& nextEntry = result.ResultSet[j];
                    const auto status = GetSchemeCacheEntryStatus(SchemeCacheStatusGetter, nextEntry);
                    if (
                        status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok &&
                        status != NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError
                    ) {
                        unresolvedPaths.push_back(CanonizePath(nextEntry.Path));
                    }
                }

                YDB_LOG_NOTICE("SchemeCache error",
                    {"event", "TEvNavigateKeySetResult"},
                    {"requestId", requestId},
                    {"entryStatus", ToString(entry.Status)},
                    {"unresolvedPaths", ListSecrets(unresolvedPaths)}
                );
                FillResponse(
                    requestId,
                    NKqp::TEvDescribeSecretsResponse::TDescription(
                        Ydb::StatusIds::BAD_REQUEST,
                        { NYql::TIssue(TStringBuilder() << ListSecrets(unresolvedPaths) << " not found") }));

                return true;
            }
        }
    }

    if (retryableError) {
        if (ScheduleSchemeCacheRetry(requestId, firstUnresolvedPath)) {
            return true;
        }

        // no more retries
        YDB_LOG_NOTICE("Retry limit exceeded for secret",
            {"event", "TEvNavigateKeySetResult"},
            {"requestId", requestId},
            {"secret", firstUnresolvedPath}
        );
        FillResponse(
            requestId,
            NKqp::TEvDescribeSecretsResponse::TDescription(
                Ydb::StatusIds::UNAVAILABLE,
                { NYql::TIssue(TStringBuilder() << "Retry limit exceeded for secret `" << firstUnresolvedPath << "`") }
            )
        );

        return true;
    }

    return false; // no Scheme Cache errors
}

bool TDescribeSchemaSecretsService::ScheduleSchemeCacheRetry(const ui64& requestId,
    const TString& unresolvedSecretPath
) {
    auto requestIt = RequestsInFlight.find(requestId);
    Y_ENSURE(requestIt != RequestsInFlight.end(), "Unregistered requestId: " << ToString(requestId));

    if (!requestIt->second.SchemeCacheRetryState) {
        const auto retryPolicy = ConvertEnumToRetryPolicy(requestIt->second.Request->Settings.RetryPolicy);
        requestIt->second.SchemeCacheRetryState = retryPolicy->CreateRetryState();
    }

    if (const auto delay = requestIt->second.SchemeCacheRetryState->GetNextRetryDelay()) {
        YDB_LOG_NOTICE("Secret not found. Request will be retried",
            {"event", "TEvNavigateKeySetResult"},
            {"requestId", requestId},
            {"secret", unresolvedSecretPath},
            {"retryDelay", *delay}
        );
        this->Schedule(*delay, new TEvResolveSecretSchemeCacheRetry(requestId));
        return true;
    }

    return false;
}

void TDescribeSchemaSecretsService::FailRetryLimit(ui64 requestId, const TString& path) {
    FillResponse(requestId, NKqp::TEvDescribeSecretsResponse::TDescription(
        Ydb::StatusIds::UNAVAILABLE, { NYql::TIssue(TStringBuilder() << "Retry limit exceeded for secret `" << path << "`") }));
}

void TDescribeSchemaSecretsService::RemoveFinishedWaitersFromFront(TSchemeShardGroup& group, TMonotonic now) {
    while (!group.Waiters.empty()) {
        const auto& waiter = group.Waiters.front();
        if (RequestsInFlight.contains(waiter.RequestId)) {
            if (waiter.Deadline > now) {
                break;
            }
            FailRetryLimit(waiter.RequestId, group.Path);
        }
        group.Waiters.pop();
    }
}

void TDescribeSchemaSecretsService::TSchemeShardWaiter::StartRetries(ERetryPolicy policy, TMonotonic now) {
    RetryState = ConvertEnumToRetryPolicy(policy)->CreateRetryState();
    Deadline = now + (policy == ERetryPolicy::ShortRetries ? ShortRetryBudget : LongRetryBudget);
}

void TDescribeSchemaSecretsService::RetrySchemeShardGroup(const TSchemeShardGroup::TPtr& group, TMonotonic now) {
    RemoveFinishedWaitersFromFront(*group, now);
    std::optional<TDuration> delay;
    for (size_t remaining = group->Waiters.size(); remaining > 0; --remaining) {
        auto waiter = std::move(group->Waiters.front());
        group->Waiters.pop();
        if (!RequestsInFlight.contains(waiter.RequestId)) {
            continue;
        }
        if (!waiter.RetryState) {
            waiter.StartRetries(group->Policy, now);
        }
        const auto next = waiter.RetryState->GetNextRetryDelay();
        if (!next) {
            FailRetryLimit(waiter.RequestId, group->Path);
            continue;
        }
        // The oldest remaining waiter sets the group's backoff. Joining never resets it.
        if (!delay) {
            delay = *next;
        }
        group->Waiters.push(std::move(waiter));
    }

    // A later waiter for the same batch may have failed the whole request.
    RemoveFinishedWaitersFromFront(*group, now);
    if (group->Waiters.empty()) {
        FinishSchemeShardGroup(*group, NKikimrScheme::StatusNotAvailable, now);
        return;
    }

    group->State = TSchemeShardGroup::EState::Backoff;
    RegisterSchemeShardAttempt(group);
    group->ActionAt = now + *delay;
    YDB_LOG_NOTICE("Secret is unavailable. Scheduling a shared retry",
        {"secret", group->Path}, {"attemptId", group->CurrentAttemptId}, {"waiters", group->Waiters.size()}, {"retryDelay", *delay});
    ScheduleSchemeShardWakeup(*group);
}

void TDescribeSchemaSecretsService::FillResponseIfFinished(const ui64& requestId, const TResponseContext& responseCtx) {
    if (responseCtx.FilledSecretsCnt != responseCtx.Secrets.size()) {
        return;
    }

    std::vector<TString> secretValues;
    secretValues.resize(responseCtx.Secrets.size());
    std::vector<NKqp::TSecretRevision> revisions(responseCtx.Secrets.size());
    for (const auto& secret : responseCtx.Secrets) {
        const auto& secretPath = secret.first;
        auto it = VersionedSecrets.find(secret.first);
        if (it == VersionedSecrets.end()) {
            YDB_LOG_NOTICE("FillResponseIfFinished: secret was dropped during request",
                {"requestId", requestId},
                {"secret", secretPath}
            );
            FillResponse(
                requestId,
                NKqp::TEvDescribeSecretsResponse::TDescription(
                    Ydb::StatusIds::BAD_REQUEST,
                    { NYql::TIssue(TStringBuilder() << "secret `" << secretPath << "` not found") }
                )
            );
            return;
        }

        Y_ENSURE(secret.second < secretValues.size());
        secretValues[secret.second] = it->second.Value;
        revisions[secret.second] = NKqp::TSecretRevision{it->second.PathOwnerId, it->second.PathId, it->second.SecretVersion};
    }
    FillResponse(requestId, NKqp::TEvDescribeSecretsResponse::TDescription(std::move(secretValues), std::move(revisions)));
}

void TDescribeSchemaSecretsService::HandleNotifyUpdate(TSchemeBoardEvents::TEvNotifyUpdate::TPtr& ev) {
    Y_UNUSED(ev);
}

void TDescribeSchemaSecretsService::HandleNotifyDelete(TSchemeBoardEvents::TEvNotifyDelete::TPtr& ev) {
    const TString& secretName = CanonizePath(ev->Get()->Path);

    if (SecretUpdateListener) {
        SecretUpdateListener->HandleNotifyDelete(secretName);
    }

    VersionedSecrets.erase(secretName);

    const auto subscriberIt = SchemeBoardSubscribers.find(secretName);
    Y_ENSURE(subscriberIt != SchemeBoardSubscribers.end());
    Send(subscriberIt->second, new TEvents::TEvPoisonPill());
    SchemeBoardSubscribers.erase(subscriberIt);
}

NThreading::TFuture<NKqp::TEvDescribeSecretsResponse::TDescription> DescribeSecret(
    const TVector<TString>& secretNames,
    const TIntrusiveConstPtr<NACLib::TUserToken> userToken,
    const TString& database,
    NActors::TActorSystem* actorSystem,
    TDescribeSecretSettings settings
) {
    auto promise = NThreading::NewPromise<NKqp::TEvDescribeSecretsResponse::TDescription>();
    if (UseSchemaSecrets(AppData(actorSystem)->FeatureFlags, secretNames)) {
        actorSystem->Send(
            MakeDescribeSchemaSecretServiceId(actorSystem->NodeId),
            new TDescribeSchemaSecretsService::TEvResolveSecret(
                userToken, database, secretNames, promise, std::move(settings)
            )
        );
        return promise.GetFuture();
    }

    if (AppData(actorSystem)->FeatureFlags.GetDisableOldSecrets()) {
        // Just in case - when we disable old secrets, we'll make sure they are not needed any more
        promise.SetValue(
            NKqp::TEvDescribeSecretsResponse::TDescription(
                Ydb::StatusIds::BAD_REQUEST,
                { NYql::TIssue("Usage of old secrets is disabled now. Please use new secrets") }
            )
        );
        return promise.GetFuture();
    }

    actorSystem->Register(CreateDescribeSecretsActor(userToken ? userToken->GetUserSID() : "", secretNames, promise));
    return promise.GetFuture();
}

IActor* TDescribeSchemaSecretsServiceFactory::CreateService() {
    return new TDescribeSchemaSecretsService();
}

bool IsSchemeSecret(const TString& secretName) {
    return secretName.StartsWith('/');
}

bool UseSchemaSecrets(const NKikimr::TFeatureFlags& flags, const TVector<TString>& secretNames) {
    if (!flags.GetEnableSchemaSecrets()) {
        return false;
    }

    for (const auto& secretName : secretNames) {
        if (!IsSchemeSecret(secretName)) {
            return false;
        }
    }

    return true; // New secrets are enabled and all of them start with '/'
}

bool UseSchemaSecrets(const NKikimr::TFeatureFlags& flags, const TString& secretName) {
    return flags.GetEnableSchemaSecrets() && IsSchemeSecret(secretName);
}

}  // namespace NKikimr::NSecret
