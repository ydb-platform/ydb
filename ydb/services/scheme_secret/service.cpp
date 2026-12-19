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
    YDB_LOG_NOTICE("HandleIncomingRequest",
        {"event", "TEvResolveSecretSchemeShardRetry"},
        {"requestId", ev->Get()->InitialRequestId},
        {"secret", ev->Get()->SecretPath}
    );

    const auto it = RequestsInFlight.find(ev->Get()->InitialRequestId);
    if (it == RequestsInFlight.end()) {
        YDB_LOG_NOTICE("Retry handling was skipped due to previous errors",
            {"event", "TEvResolveSecretSchemeShardRetry"},
            {"requestId", ev->Get()->InitialRequestId}
        );
        return;
    }
    Y_ENSURE(it->second.Request.Get(), "Initial request was not saved");
    SendSchemeShardRequest(*it->second.Request.Get(), ev->Get()->InitialRequestId, ev->Get()->SecretPath);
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
    if (!respIt->second.InvalidatedSecret.empty()) {
        RetrySchemeCacheOrFail(requestId, respIt->second.InvalidatedSecret);
        return;
    }

    TAutoPtr<NSchemeCache::TSchemeCacheNavigate> request = ev->Get()->Request;
    if (HandleSchemeCacheErrorsIfAny(requestId, *request)) {
        return;
    }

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
            const auto requestIt = RequestsInFlight.find(requestId);
            Y_ENSURE(requestIt != RequestsInFlight.end(), "Unregistered requestId: " << ToString(requestId));
            SendSchemeShardRequest(*requestIt->second.Request.Get(), requestId, secretPath);
        }
    }

    FillResponseIfFinished(requestId, respIt->second);
}

void TDescribeSchemaSecretsService::SendSchemeShardRequest(
    const TEvResolveSecret& ev,
    const ui64 requestId,
    const TString& secretPath)
{
    TAutoPtr<TEvTxUserProxy::TEvNavigate> navigateRequest(new TEvTxUserProxy::TEvNavigate());
    Y_ENSURE(!ev.Database.empty(), "Database name must be set in TxProxy requests");
    navigateRequest->Record.SetDatabaseName(ev.Database);
    NKikimrSchemeOp::TDescribePath* record = navigateRequest->Record.MutableDescribePath();
    record->SetPath(secretPath);
    record->MutableOptions()->SetReturnSecretValue(true);
    Send(MakeTxProxyID(), navigateRequest.Release(), 0, requestId);
}

void TDescribeSchemaSecretsService::HandleSchemeShardResponse(
    NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev
) {
    const auto requestId = ev->Cookie;
    YDB_LOG_DEBUG("HandleSchemeShardResponse",
        {"event", "TEvDescribeSchemeResult"},
        {"requestId", requestId}
    );

    const auto respIt = ResolveInFlight.find(requestId);
    if (respIt == ResolveInFlight.end()) {
        YDB_LOG_NOTICE("Response handling was skipped due to previous errors",
            {"event", "TEvDescribeSchemeResult"},
            {"requestId", requestId}
        );
        return;
    }

    if (!respIt->second.InvalidatedSecret.empty()) {
        ++respIt->second.FilledSecretsCnt;
        FillResponseIfFinished(requestId, respIt->second);
        return;
    }

    const auto& rec = ev->Get()->GetRecord();
    if (HandleSchemeShardErrorsIfAny(requestId, rec)) {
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

    ++respIt->second.FilledSecretsCnt;

    FillResponseIfFinished(requestId, respIt->second);
}

void TDescribeSchemaSecretsService::FillResponse(const ui64& requestId,
    const NKqp::TEvDescribeSecretsResponse::TDescription& response
) {
    auto respIt = ResolveInFlight.find(requestId);
    Y_ENSURE(respIt != ResolveInFlight.end(), "Unregistered requestId: " << ToString(requestId));
    for (const TString& path : respIt->second.Secrets) {
        auto it = RequestsBySecret.find(path);
        if (it == RequestsBySecret.end()) {
            continue;
        }
        it->second.erase(requestId);
        if (it->second.empty()) {
            RequestsBySecret.erase(it);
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
    ctx.Result = ev.Promise;
    ctx.Secrets.reserve(ev.SecretNames.size());
    for (const TString& name : ev.SecretNames) {
        const TString& path = ctx.Secrets.emplace_back(CanonizePath(name));
        RequestsBySecret[path].insert(LastRequestId);
    }
    ResolveInFlight[LastRequestId] = std::move(ctx);

    RequestsInFlight.emplace(LastRequestId, TRequestContext(ev.MakeCopy()));
}

void TDescribeSchemaSecretsService::SendSchemeCacheRequests(const TEvResolveSecret& ev, const ui64 requestId) {
    auto& response = ResolveInFlight.at(requestId);
    response.FilledSecretsCnt = 0;
    response.InvalidatedSecret.clear();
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
        RetrySchemeCacheOrFail(requestId, firstUnresolvedPath);
        return true;
    }

    return false; // no Scheme Cache errors
}

bool TDescribeSchemaSecretsService::HandleSchemeShardErrorsIfAny(
    const ui64& requestId,
    const NKikimrScheme::TEvDescribeSchemeResult& record)
{
    const auto status = GetSchemeShardPathStatus(SchemeShardStatusGetter, record);
    if (status == NKikimrScheme::EStatus::StatusSuccess) {
        return false;
    }

    const auto secretName = CanonizePath(record.GetPath());

    YDB_LOG_NOTICE("SchemeShard error",
        {"event", "TEvDescribeSchemeResult"},
        {"requestId", requestId},
        {"error", EStatus_Name(status)}
    );
    const auto requestIt = RequestsInFlight.find(requestId);
    Y_ENSURE(
        requestIt != RequestsInFlight.end(),
        "Unregistered requestId: " << ToString(requestId));

    const auto retryPolicy = requestIt->second.Request->Settings.RetryPolicy;
    if (IsRetryableSchemeShardStatus(status) && retryPolicy != ERetryPolicy::NoRetries) {
        if (ScheduleSchemeShardRetry(requestId, secretName)) {
            return true;
        }

        YDB_LOG_NOTICE("Retry limit exceeded for secret",
            {"event", "TEvDescribeSchemeResult"},
            {"requestId", requestId},
            {"secret", secretName}
        );
        FillResponse(
            requestId,
            NKqp::TEvDescribeSecretsResponse::TDescription(
                Ydb::StatusIds::UNAVAILABLE,
                { NYql::TIssue(TStringBuilder() << "Retry limit exceeded for secret `" << secretName << "`") }
            )
        );
        return true;
    }

    const auto errorStatus = MapSchemeShardStatus(status);
    FillResponse(
        requestId,
        NKqp::TEvDescribeSecretsResponse::TDescription(
            errorStatus,
            { NYql::TIssue(MakeSchemeShardErrorMessage(status, secretName)) }));
    return true;
}

void TDescribeSchemaSecretsService::RetrySchemeCacheOrFail(ui64 requestId, const TString& secretPath) {
    auto requestIt = RequestsInFlight.find(requestId);
    Y_ENSURE(requestIt != RequestsInFlight.end(), "Unregistered requestId: " << ToString(requestId));

    if (!requestIt->second.SchemeCacheRetryState) {
        const auto retryPolicy = ConvertEnumToRetryPolicy(requestIt->second.Request->Settings.RetryPolicy);
        requestIt->second.SchemeCacheRetryState = retryPolicy->CreateRetryState();
    }

    if (const auto delay = requestIt->second.SchemeCacheRetryState->GetNextRetryDelay()) {
        YDB_LOG_NOTICE("Secret is unavailable. Request will be retried",
            {"event", "TEvNavigateKeySetResult"},
            {"requestId", requestId},
            {"secret", secretPath},
            {"retryDelay", *delay}
        );
        this->Schedule(*delay, new TEvResolveSecretSchemeCacheRetry(requestId));
        return;
    }

    YDB_LOG_NOTICE("Retry limit exceeded for secret",
        {"event", "TEvNavigateKeySetResult"},
        {"requestId", requestId},
        {"secret", secretPath}
    );
    FillResponse(
        requestId,
        NKqp::TEvDescribeSecretsResponse::TDescription(
            Ydb::StatusIds::UNAVAILABLE,
            { NYql::TIssue(TStringBuilder() << "Retry limit exceeded for secret `" << secretPath << "`") }
        )
    );
}

bool TDescribeSchemaSecretsService::ScheduleSchemeShardRetry(const ui64& requestId, const TString& secretPath) {
    const auto requestIt = RequestsInFlight.find(requestId);
    Y_ENSURE(requestIt != RequestsInFlight.end(), "Unregistered requestId: " << ToString(requestId));

    auto& retryState = requestIt->second.SchemeShardRetryStates[secretPath];
    if (!retryState) {
        const auto retryPolicy = ConvertEnumToRetryPolicy(requestIt->second.Request->Settings.RetryPolicy);
        retryState = retryPolicy->CreateRetryState();
    }

    if (const auto delay = retryState->GetNextRetryDelay()) {
        YDB_LOG_NOTICE("Secret is unavailable. Request will be retried",
            {"event", "TEvDescribeSchemeResult"},
            {"requestId", requestId},
            {"secret", secretPath},
            {"retryDelay", *delay}
        );
        this->Schedule(*delay, new TEvResolveSecretSchemeShardRetry(requestId, secretPath));
        return true;
    }

    return false;
}


void TDescribeSchemaSecretsService::FillResponseIfFinished(const ui64& requestId, const TResponseContext& responseCtx) {
    if (responseCtx.FilledSecretsCnt != responseCtx.Secrets.size()) {
        return;
    }

    if (!responseCtx.InvalidatedSecret.empty()) {
        RetrySchemeCacheOrFail(requestId, responseCtx.InvalidatedSecret);
        return;
    }

    std::vector<TString> secretValues(responseCtx.Secrets.size());
    std::vector<NKqp::TSecretRevision> revisions(responseCtx.Secrets.size());
    for (size_t i = 0; i < responseCtx.Secrets.size(); ++i) {
        const TString& secretPath = responseCtx.Secrets[i];
        auto it = VersionedSecrets.find(secretPath);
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

        secretValues[i] = it->second.Value;
        revisions[i] = NKqp::TSecretRevision{it->second.PathOwnerId, it->second.PathId, it->second.SecretVersion};
    }
    FillResponse(requestId, NKqp::TEvDescribeSecretsResponse::TDescription(std::move(secretValues), std::move(revisions)));
}

void TDescribeSchemaSecretsService::HandleNotifyUpdate(TSchemeBoardEvents::TEvNotifyUpdate::TPtr& ev) {
    Y_UNUSED(ev);
}

void TDescribeSchemaSecretsService::HandleNotifyDelete(TSchemeBoardEvents::TEvNotifyDelete::TPtr& ev) {
    const TString& secretName = CanonizePath(ev->Get()->Path);
    const auto subscriberIt = SchemeBoardSubscribers.find(secretName);
    if (subscriberIt == SchemeBoardSubscribers.end() || subscriberIt->second != ev->Sender) {
        return;
    }

    VersionedSecrets.erase(secretName);
    if (const auto* requests = RequestsBySecret.FindPtr(secretName)) {
        for (ui64 requestId : *requests) {
            ResolveInFlight.at(requestId).InvalidatedSecret = secretName;
        }
    }
    if (!ev->Get()->Strong) {
        return;
    }

    if (SecretUpdateListener) {
        SecretUpdateListener->HandleNotifyDelete(secretName);
    }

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
