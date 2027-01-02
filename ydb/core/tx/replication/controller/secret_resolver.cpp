#include "logging.h"
#include "private_events.h"
#include "secret_resolver.h"
#include "source_stream_probe.h"

#include <ydb/core/kqp/common/events/script_executions.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/async/timeout.h>
#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/services/metadata/secret/fetcher.h>
#include <ydb/services/metadata/secret/secret.h>
#include <ydb/services/metadata/secret/snapshot.h>
#include <ydb/services/metadata/service.h>
#include <ydb/services/scheme_secret/resolver.h>

#include <util/generic/algorithm.h>
#include <util/generic/ptr.h>
#include <util/generic/scope.h>
#include <util/string/cast.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

enum class ESecretResolution {
    Normal,
    Removal,
    Refresh,
};

class TSecretResolver: public TActorBootstrapped<TSecretResolver> {
    static NMetadata::NFetcher::ISnapshotsFetcher::TPtr SnapshotFetcher() {
        return std::make_shared<NMetadata::NSecret::TSnapshotsFetcher>();
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto* response = ev->Get()->Request.Get();

        Y_ABORT_UNLESS(response->ResultSet.size() == 1);
        const auto& entry = response->ResultSet.front();

        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()},
            {"entry", entry});

        switch (entry.Status) {
        case NSchemeCache::TSchemeCacheNavigate::EStatus::Ok:
            break;
        default:
            YDB_LOG_WARN("Unexpected status",
                {"entry", entry});
            if (Purpose == ESecretResolution::Refresh) {
                // The refresh actor schedules the next attempt.
                return Reply(false, "Cannot resolve replication owner");
            }
            return Schedule(RetryInterval, NActors::NewEvent<TEvents::TEvWakeup>());
        }

        if (!entry.SecurityObject) {
            return Reply(false, "Empty security object");
        }

        const auto& userSID = entry.SecurityObject->GetOwnerSID();
        SecretId = NMetadata::NSecret::TSecretId(userSID, SecretName);

        if (NSecret::UseSchemaSecrets(AppData()->FeatureFlags, SecretId.GetSecretId())) {
            const TVector<TString> secretNames{SecretId.GetSecretId()};
            auto userToken = MakeIntrusiveConst<NACLib::TUserToken>(userSID, TVector<TString>());
            const auto actorSystem = ActorContext().ActorSystem();
            const auto replyActorId = SelfId();
            auto future = NSecret::DescribeSecret(
                secretNames,
                userToken,
                Database,
                actorSystem,
                {.RetryPolicy = Purpose == ESecretResolution::Refresh
                    ? NSecret::ERetryPolicy::NoRetries : NSecret::ERetryPolicy::LongRetries});
            future.Subscribe([actorSystem, replyActorId](const NThreading::TFuture<NKqp::TEvDescribeSecretsResponse::TDescription>& result) {
                actorSystem->Send(replyActorId, new NKqp::TEvDescribeSecretsResponse(result.GetValue()));
            });
        } else if (AppData()->FeatureFlags.GetDisableOldSecrets() && Purpose != ESecretResolution::Removal) {
            return Reply(false, "Usage of old secrets is disabled now. Please use new secrets");
        } else {
            // Existing replications still need their source credentials to remove changefeeds on DROP.
            Send(NMetadata::NProvider::MakeServiceId(SelfId().NodeId()),
                new NMetadata::NProvider::TEvAskSnapshot(SnapshotFetcher()));
        }
    }

    void Handle(NMetadata::NProvider::TEvRefreshSubscriberData::TPtr& ev) {
        const auto* snapshot = ev->Get()->GetSnapshotAs<NMetadata::NSecret::TSnapshot>();

        auto secretValue = snapshot->GetSecretValue(NMetadata::NSecret::TSecretIdOrValue::BuildAsId(SecretId));
        if (secretValue.IsFail()) {
            return Reply(false, secretValue.GetErrorMessage());
        }

        Reply(secretValue.DetachResult(), LegacySecretRecoveryMarker);
    }

    void Handle(NKqp::TEvDescribeSecretsResponse::TPtr& ev) {
        const auto& description = ev->Get()->Description;
        if (description.Status != Ydb::StatusIds::SUCCESS) {
            return Reply(false, description.Issues.ToOneLineString());
        }

        Y_ENSURE(description.SecretValues.size() == 1);
        TString revision;
        if (description.SecretRevisions) {
            const auto& value = description.SecretRevisions->front();
            revision = TStringBuilder() << "schema:" << value.PathOwnerId << ':' << value.LocalPathId << ':' << value.Version;
        }
        Reply(description.SecretValues.front(), std::move(revision));
    }

    template <typename... Args>
    void Reply(Args&&... args) {
        Send(Parent, NActors::NewEvent<TEvPrivate::TEvResolveSecretResult>(ReplicationId, std::forward<Args>(args)...), 0, Cookie);
        PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_SECRET_RESOLVER;
    }

    explicit TSecretResolver(
            const TActorId& parent,
            ui64 rid,
            const TPathId& pathId,
            const TString& secretName,
            const ui64 cookie,
            const TString& database,
            ESecretResolution purpose)
        : Parent(parent)
        , ReplicationId(rid)
        , PathId(pathId)
        , SecretName(secretName)
        , Cookie(cookie)
        , Database(database)
        , Purpose(purpose)
        , LogPrefix(CreateActorLogPrefix("SecretResolver", ReplicationId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        if (!NMetadata::NProvider::TServiceOperator::IsEnabled()) {
            return Reply(false, "Metadata service is not active");
        }

        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = Database;

        auto& entry = request->ResultSet.emplace_back();
        entry.TableId = PathId;
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.RedirectRequired = false;

        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(NMetadata::NProvider::TEvRefreshSubscriberData, Handle);
            hFunc(NKqp::TEvDescribeSecretsResponse, Handle);
            sFunc(TEvents::TEvWakeup, Bootstrap);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const ui64 ReplicationId;
    const TPathId PathId;
    const TString SecretName;
    const ui64 Cookie;
    const TString Database;
    const ESecretResolution Purpose;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    static constexpr auto RetryInterval = TDuration::Seconds(1);
    NMetadata::NSecret::TSecretId SecretId;

}; // TSecretResolver

IActor* CreateSecretResolver(const TActorId& parent, ui64 rid,
        const TPathId& pathId, const TString& secretName, const ui64 cookie, const TString& database, const bool forRemove)
{
    return new TSecretResolver(parent, rid, pathId, secretName, cookie, database,
        forRemove ? ESecretResolution::Removal : ESecretResolution::Normal);
}


class TSecretsResolver: public TActorBootstrapped<TSecretsResolver> {
    void Handle(TEvPrivate::TEvResolveSecretResult::TPtr& ev) {
        const auto i = ev->Cookie;
        Y_ABORT_UNLESS(i < Resolvers.size() && Resolvers[i]);
        Resolvers[i] = {};

        auto& msg = *ev->Get();
        if (!msg.IsSuccess()) {
            return Reply(new TEvPrivate::TEvResolveSecretsResult(ReplicationId, false, msg.Error));
        }

        Values[i] = msg.Value;
        if (++Resolved == Values.size()) {
            Reply(new TEvPrivate::TEvResolveSecretsResult(ReplicationId, std::move(Values)));
        }
    }

    void Reply(IEventBase* ev) {
        Send(Parent, ev, 0, Cookie);
        PassAway();
    }

    void PassAway() override {
        for (const auto& resolver : Resolvers) {
            if (resolver) {
                Send(resolver, new TEvents::TEvPoison());
            }
        }
        TActorBootstrapped::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_SECRET_RESOLVER;
    }

    explicit TSecretsResolver(const TActorId& parent, ui64 rid, const TPathId& pathId,
            const TVector<TString>& secretNames, const ui64 cookie, const TString& database, const bool forRemove)
        : Parent(parent)
        , ReplicationId(rid)
        , PathId(pathId)
        , SecretNames(secretNames)
        , Cookie(cookie)
        , Database(database)
        , ForRemove(forRemove)
        , Values(secretNames.size())
    {
        Y_ABORT_UNLESS(!SecretNames.empty());
    }

    void Bootstrap() {
        for (ui64 i = 0; i < SecretNames.size(); ++i) {
            Resolvers.push_back(Register(CreateSecretResolver(SelfId(), ReplicationId, PathId,
                SecretNames[i], i, Database, ForRemove)));
        }
        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvResolveSecretResult, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const ui64 ReplicationId;
    const TPathId PathId;
    const TVector<TString> SecretNames;
    const ui64 Cookie;
    const TString Database;
    const bool ForRemove;
    TVector<TString> Values;
    TVector<TActorId> Resolvers;
    size_t Resolved = 0;

}; // TSecretsResolver

IActor* CreateSecretsResolver(const TActorId& parent, ui64 rid,
        const TPathId& pathId, const TVector<TString>& secretNames, const ui64 cookie, const TString& database, const bool forRemove)
{
    return new TSecretsResolver(parent, rid, pathId, secretNames, cookie, database, forRemove);
}

static constexpr auto MaxSecretRetryDelay = TDuration::Minutes(5);

std::optional<TDuration> GetSecretRefreshDelay(TStringBuf failed, TStringBuf resolved) {
    if (failed == LegacySecretRecoveryMarker && resolved == LegacySecretRecoveryMarker) {
        return TDuration::Zero();
    }
    const auto parseSchemaRevision = [](TStringBuf marker, NKqp::TSecretRevision& revision) {
        return marker.SkipPrefix("schema:")
            && TryFromString(marker.NextTok(':'), revision.PathOwnerId)
            && TryFromString(marker.NextTok(':'), revision.LocalPathId)
            && TryFromString(marker, revision.Version);
    };
    NKqp::TSecretRevision previous, next;
    if (failed == MissingIndexStreamRecoveryMarker) {
        // After a controller restart, revalidate the current credentials on all
        // remaining streams before resuming the base workers.
        if (resolved == LegacySecretRecoveryMarker || parseSchemaRevision(resolved, next)) {
            return TDuration::Zero();
        }
        return std::nullopt;
    }
    if (!parseSchemaRevision(failed, previous) || !parseSchemaRevision(resolved, next)
        || previous.PathOwnerId != next.PathOwnerId || previous.LocalPathId != next.LocalPathId
        || next.Version < previous.Version)
    {
        return std::nullopt;
    }
    // A read permission can be granted after DescribeTopic accepted this revision.
    // A fresh refresh actor starts after each reader failure, including after reboot.
    return next.Version == previous.Version ? MaxSecretRetryDelay : TDuration::Zero();
}

class TSecretRefresh: public TActorBootstrapped<TSecretRefresh> {
    static constexpr auto PollInterval = TDuration::Seconds(30);
    static constexpr auto RequestTimeout = TDuration::Seconds(30);

    const TActorId Parent;
    const ui64 ReplicationId;
    const TPathId PathId;
    const TString Database;
    const NKikimrReplication::TConnectionParams Params;
    const TString FailedRevision;
    const TVector<TSecretProbeTopic> Topics;
    const std::optional<TSchemaRoundRequest> Catalog;

    static void StopChild(const TActorId& child) {
        // Forced mailbox cleanup destroys suspended frames outside an actor turn.
        if (NActors::TlsActivationContext) {
            TActivationContext::AsActorContext().Send(child, new TEvents::TEvPoison());
        }
    }

    NActors::async<TEvPrivate::TEvResolveSecretResult::TPtr> ResolvePassword() {
        const auto cookie = NActors::AllocateWaitCookie();
        const auto resolver = Register(new TSecretResolver(SelfId(), ReplicationId, PathId,
            Params.GetStaticCredentials().GetPasswordSecretName(), cookie, Database, ESecretResolution::Refresh));
        Y_DEFER { StopChild(resolver); };
        co_return co_await NActors::ActorWaitForEvent<TEvPrivate::TEvResolveSecretResult>(cookie);
    }

    NActors::async<NYdb::EStatus> ProbeStreams(const TString& password, TIndexRecoveries& missingIndexStreams) {
        auto credentials = Params.GetStaticCredentials();
        credentials.SetPassword(password);
        const auto proxy = Register(CreateYdbProxy(Params.GetEndpoint(), Params.GetDatabase(),
            Params.GetEnableSsl(), Params.GetCaCert(), credentials));
        Y_DEFER { StopChild(proxy); };

        auto status = NYdb::EStatus::SUCCESS;
        for (const auto& topic : Topics) {
            const auto probe = co_await NActors::WithTimeout(RequestTimeout, ProbeSourceStream(proxy, topic, missingIndexStreams, RequestTimeout));
            status = probe.value_or(NYdb::EStatus::TIMEOUT);
            if (status != NYdb::EStatus::SUCCESS) {
                break;
            }
        }

        // Fixed sets have no catalog to recheck a missing ROW feed. Keep polling here.
        if (!Catalog && status == NYdb::EStatus::SUCCESS && AnyOf(missingIndexStreams, [](const auto& entry) {
            return entry.second == EIndexRecovery::AwaitDrop;
        })) {
            co_return NYdb::EStatus::SCHEME_ERROR;
        }

        if (Catalog && (status == NYdb::EStatus::SCHEME_ERROR || Topics.empty())) {
            // A concealed feed and a dropped table look alike. Let schema sync
            // check the pinned source with this candidate, even for the last table.
            const auto poller = Register(CreateSchemaPoller(SelfId(), ReplicationId, 0, proxy, *Catalog));
            Y_DEFER { StopChild(poller); };
            auto round = co_await NActors::ActorWaitForEvent<TEvPrivate::TEvSchemaRoundResult>(0);
            if (round->Sender != poller || !round->Get()->Success || !round->Get()->Walked) {
                co_return NYdb::EStatus::SCHEME_ERROR;
            }
            if (!Topics.empty()) {
                Send(Parent, round->Release().Release());
            }
        }
        co_return status;
    }

public:
    TSecretRefresh(TActorId parent, ui64 rid, TPathId pathId, TString database,
            NKikimrReplication::TConnectionParams params, TString failedRevision, TVector<TSecretProbeTopic> topics,
            std::optional<TSchemaRoundRequest> catalog)
        : Parent(parent)
        , ReplicationId(rid)
        , PathId(pathId)
        , Database(std::move(database))
        , Params(std::move(params))
        , FailedRevision(std::move(failedRevision))
        , Topics(std::move(topics))
        , Catalog(std::move(catalog))
    {
        Y_ABORT_UNLESS(!Topics.empty() || Catalog);
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
        const auto& failedCredentials = Params.GetStaticCredentials();
        const auto startedAt = TActivationContext::Monotonic();
        TString rejectedRevision;
        TDuration retryDelay = TDuration::Zero();
        TMonotonic retryAt = TMonotonic::Zero();
        for (;;) {
            co_await NActors::AsyncSleepFor(PollInterval);
            const auto response = co_await NActors::WithTimeout(RequestTimeout, ResolvePassword());
            if (!response || !(*response)->Get()->IsSuccess()) {
                continue;
            }

            const auto& secret = *(*response)->Get();
            const auto delay = GetSecretRefreshDelay(FailedRevision, secret.Revision);
            const auto now = TActivationContext::Monotonic();
            if (!delay || now < startedAt + *delay || (secret.Revision == rejectedRevision && now < retryAt)) {
                continue;
            }
            // The legacy store exposes only a value. A later consumer grant may
            // also make the installed password usable without another rotation.
            if (FailedRevision == LegacySecretRecoveryMarker && failedCredentials.HasPassword()
                && secret.Value == failedCredentials.GetPassword() && now < startedAt + MaxSecretRetryDelay)
            {
                continue;
            }

            TIndexRecoveries missingIndexStreams;
            const auto status = co_await ProbeStreams(secret.Value, missingIndexStreams);
            if (status == NYdb::EStatus::SUCCESS) {
                Send(Parent, NActors::NewEvent<TEvPrivate::TEvRefreshCredentials>(ReplicationId, secret.Value, secret.Revision, std::move(missingIndexStreams)));
                PassAway();
                co_return;
            }
            if (status == NYdb::EStatus::UNAUTHORIZED || status == NYdb::EStatus::CLIENT_UNAUTHENTICATED) {
                retryDelay = secret.Revision == rejectedRevision
                    ? Min(retryDelay * 2, MaxSecretRetryDelay) : TDuration::Minutes(1);
                rejectedRevision = secret.Revision;
                retryAt = TActivationContext::Monotonic() + retryDelay;
            }
        }
    }

    STATEFN(StateWork) {
        if (ev->GetTypeRewrite() == TEvents::TEvPoison::EventType) {
            PassAway();
        }
    }
};

IActor* CreateSecretRefresh(const TActorId& parent, ui64 rid, const TPathId& pathId,
        const TString& database, const NKikimrReplication::TConnectionParams& params,
        const TString& failedRevision, TVector<TSecretProbeTopic> topics, std::optional<TSchemaRoundRequest> catalog)
{
    return new TSecretRefresh(parent, rid, pathId, database, params, failedRevision, std::move(topics), std::move(catalog));
}

}
