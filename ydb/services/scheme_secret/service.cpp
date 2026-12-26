#include "service.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/tx/scheme_board/subscriber.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/services/metadata/secret/fetcher.h>
#include <ydb/services/metadata/secret/snapshot.h>
#include <ydb/services/metadata/service.h>
#include <ydb/services/scheme_secret/resolver.h>

#include <limits>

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


IRetryPolicy<>::TPtr MakeShortRetryPolicy() {
    return IRetryPolicy<>::GetExponentialBackoffPolicy(
        [](){ return ERetryErrorClass::ShortRetry; },
        /* minDelay */ TDuration::MilliSeconds(100),
        /* minLongRetryDelay */ TDuration::MilliSeconds(500),
        /* maxDelay */ TDuration::Seconds(5),
        /* maxRetries */ 10,
        /* maxTime */ TDuration::Seconds(10)
    );
}

IRetryPolicy<>::TPtr MakeLongRetryPolicy() {
    return IRetryPolicy<>::GetExponentialBackoffPolicy(
        [](){ return ERetryErrorClass::LongRetry; },
        /* minDelay */ TDuration::Seconds(1),
        /* minLongRetryDelay */ TDuration::Seconds(10),
        /* maxDelay */ TDuration::Seconds(30),
        /* maxRetries */ std::numeric_limits<size_t>::max(),
        /* maxTime */ TDuration::Minutes(60)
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

void TDescribeSchemaSecretsService::HandleIncomingSchemeShardRetryRequest(TEvResolveSecretSchemeShardRetry::TPtr& ev) {
    const auto groupId = ev->Get()->GroupId;
    YDB_LOG_NOTICE("HandleIncomingRequest",
        {"event", "TEvResolveSecretSchemeShardRetry"},
        {"groupId", groupId}
    );

    if (const auto it = ReadGroups.find(groupId); it != ReadGroups.end()) {
        SendSchemeShardRequest(groupId, it->second.Key);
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

    const auto& client = *RequestsInFlight.at(requestId).Request;
    for (const auto& entry: request->ResultSet) {
        const auto& secretDescription = entry.SecretInfo->Description;
        Y_ENSURE(!secretDescription.HasValue(), "SchemeCache must never contain secret values");

        const TString secretPath = CanonizePath(entry.Path);
        const auto secretIt = VersionedSecrets.find(secretPath);

        if (secretIt != VersionedSecrets.end() &&
            (LocalCacheHasActualVersion(secretIt->second, secretDescription.GetVersion()) &&
            LocalCacheHasActualObject(secretIt->second, entry.TableId.PathId.LocalPathId)))
        {
            // some secret version is in cache
            ++respIt->second.FilledSecretsCnt;
        } else {
            // A later waiter may have navigated to a newer revision than the shared Describe will return.
            const auto [it, created] = ReadGroupIds.try_emplace(
                TReadKey{client.Database, secretPath, client.Settings.RetryPolicy}, NextGroupId);
            auto& group = ReadGroups[it->second];
            ++group.Waiters[requestId];
            if (created) {
                ++NextGroupId;
                group.Key = it->first;
                SendSchemeShardRequest(it->second, group.Key);
            }
        }
    }

    FillResponseIfFinished(requestId, respIt->second);
}

void TDescribeSchemaSecretsService::SendSchemeShardRequest(ui64 groupId, const TReadKey& key) {
    const auto& [database, secretPath, retryPolicy] = key;
    TAutoPtr<TEvTxUserProxy::TEvNavigate> navigateRequest(new TEvTxUserProxy::TEvNavigate());
    Y_ENSURE(!database.empty(), "Database name must be set in TxProxy requests");
    navigateRequest->Record.SetDatabaseName(database);
    NKikimrSchemeOp::TDescribePath* record = navigateRequest->Record.MutableDescribePath();
    record->SetPath(secretPath);
    record->MutableOptions()->SetReturnSecretValue(true);
    Send(MakeTxProxyID(), navigateRequest.Release(), 0, groupId);
}

void TDescribeSchemaSecretsService::HandleSchemeShardResponse(
    NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev
) {
    const auto groupId = ev->Cookie;
    YDB_LOG_DEBUG("HandleSchemeShardResponse",
        {"event", "TEvDescribeSchemeResult"},
        {"groupId", groupId}
    );

    const auto groupIt = ReadGroups.find(groupId);
    if (groupIt == ReadGroups.end()) {
        YDB_LOG_NOTICE("Response handling was skipped due to previous errors",
            {"event", "TEvDescribeSchemeResult"},
            {"groupId", groupId}
        );
        return;
    }

    const auto& rec = ev->Get()->GetRecord();
    if (HandleSchemeShardErrorsIfAny(groupId, groupIt->second, rec)) {
        return;
    }

    const auto& secretName = CanonizePath(rec.GetPath());

    if (const auto it = SchemeBoardSubscribers.find(secretName); it == SchemeBoardSubscribers.end()) {
        SchemeBoardSubscribers[secretName] = Register(CreateSchemeBoardSubscriber(SelfId(), secretName));
    }

    const auto& secretValue = rec.GetPathDescription().GetSecretDescription().GetValue();
    const auto& secretVersion = rec.GetPathDescription().GetSecretDescription().GetVersion();
    VersionedSecrets[secretName] = TVersionedSecret{
        .SecretVersion = secretVersion,
        .PathId = rec.GetPathId(),
        .PathOwnerId = rec.GetPathOwnerId(),
        .Name = secretName,
        .Value = secretValue,
    };

    auto waiters = std::move(groupIt->second.Waiters);
    ReadGroupIds.erase(groupIt->second.Key);
    ReadGroups.erase(groupIt);
    for (const auto& [requestId, count] : waiters) {
        auto& responseCtx = ResolveInFlight.at(requestId);
        responseCtx.FilledSecretsCnt += count;
        FillResponseIfFinished(requestId, responseCtx);
    }
}

void TDescribeSchemaSecretsService::FillResponse(const ui64& requestId,
    const NKqp::TEvDescribeSecretsResponse::TDescription& response
) {
    auto respIt = ResolveInFlight.find(requestId);
    Y_ENSURE(respIt != ResolveInFlight.end(), "Unregistered requestId: " << ToString(requestId));
    const auto& client = *RequestsInFlight.at(requestId).Request;
    const auto& secrets = respIt->second.Secrets;
    for (auto it = secrets.begin(); it != secrets.end(); it = secrets.equal_range(it->first).second) {
        const auto keyIt = ReadGroupIds.find(TReadKey{client.Database, it->first, client.Settings.RetryPolicy});
        if (keyIt == ReadGroupIds.end()) {
            continue;
        }
        const auto groupIt = ReadGroups.find(keyIt->second);
        groupIt->second.Waiters.erase(requestId);
        if (groupIt->second.Waiters.empty()) {
            ReadGroups.erase(groupIt);
            ReadGroupIds.erase(keyIt);
        }
    }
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
        ctx.Secrets.emplace(CanonizePath(ev.SecretNames[i]), i);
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

bool TDescribeSchemaSecretsService::LocalCacheHasActualVersion(const TVersionedSecret& secret,
    const ui64& cacheSecretVersion
) {
    // altering secret value does not change secret path id, so have to check secret version
    return secret.SecretVersion == cacheSecretVersion;
}

bool TDescribeSchemaSecretsService::LocalCacheHasActualObject(const TVersionedSecret& secret,
    const ui64& cacheSecretPathId
) {
    // This helps with the case when the secret was dropped and created again with the same name.
    // Secret version will become zero again, which would not lead to a secret cache update.
    return secret.PathId == cacheSecretPathId;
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

bool TDescribeSchemaSecretsService::HandleSchemeShardErrorsIfAny(
    ui64 groupId,
    const TReadGroup& group,
    const NKikimrScheme::TEvDescribeSchemeResult& record)
{
    const auto status = GetSchemeShardPathStatus(SchemeShardStatusGetter, record);
    if (status == NKikimrScheme::EStatus::StatusSuccess) {
        return false;
    }

    const auto& [database, secretName, retryPolicy] = group.Key;
    YDB_LOG_NOTICE("SchemeShard error",
        {"event", "TEvDescribeSchemeResult"},
        {"groupId", groupId},
        {"error", EStatus_Name(status)}
    );

    const bool retryable = IsRetryableSchemeShardStatus(status) && retryPolicy != ERetryPolicy::NoRetries;
    TMaybe<TDuration> retryDelay;
    TVector<ui64> failedRequests;
    for (const auto& [requestId, count] : group.Waiters) {
        const auto delay = retryable ? GetSchemeShardRetryDelay(requestId, secretName) : Nothing();
        if (!delay) {
            failedRequests.push_back(requestId);
        } else if (!retryDelay) {
            retryDelay = delay;
        }
    }

    // FillResponse may erase the group when its last waiter completes.
    if (!failedRequests.empty()) {
        const auto errorPath = CanonizePath(record.GetPath());
        const TString message = retryable
            ? TStringBuilder() << "Retry limit exceeded for secret `" << errorPath << "`"
            : MakeSchemeShardErrorMessage(status, errorPath);
        const NKqp::TEvDescribeSecretsResponse::TDescription error(MapSchemeShardStatus(status), {NYql::TIssue(message)});
        for (ui64 requestId : failedRequests) {
            FillResponse(requestId, error);
        }
    }
    if (retryDelay) {
        YDB_LOG_NOTICE("Secret is unavailable. Request will be retried",
            {"event", "TEvDescribeSchemeResult"},
            {"groupId", groupId},
            {"secret", record.GetPath()},
            {"retryDelay", *retryDelay}
        );
        Schedule(*retryDelay, new TEvResolveSecretSchemeShardRetry(groupId));
    }
    return true;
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

TMaybe<TDuration> TDescribeSchemaSecretsService::GetSchemeShardRetryDelay(ui64 requestId, const TString& secretPath) {
    const auto requestIt = RequestsInFlight.find(requestId);
    Y_ENSURE(requestIt != RequestsInFlight.end(), "Unregistered requestId: " << ToString(requestId));

    auto& retryState = requestIt->second.SchemeShardRetryStates[secretPath];
    if (!retryState) {
        const auto retryPolicy = ConvertEnumToRetryPolicy(requestIt->second.Request->Settings.RetryPolicy);
        retryState = retryPolicy->CreateRetryState();
    }

    return retryState->GetNextRetryDelay();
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
