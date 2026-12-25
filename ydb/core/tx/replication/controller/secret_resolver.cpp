#include "logging.h"
#include "private_events.h"
#include "secret_resolver.h"

#include <ydb/core/kqp/common/events/script_executions.h>
#include <ydb/services/scheme_secret/resolver.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/services/metadata/secret/fetcher.h>
#include <ydb/services/metadata/secret/secret.h>
#include <ydb/services/metadata/secret/snapshot.h>
#include <ydb/services/metadata/service.h>

#include <util/generic/ptr.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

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
                {.RetryPolicy = NSecret::ERetryPolicy::LongRetries});
            future.Subscribe([actorSystem, replyActorId](const NThreading::TFuture<NKqp::TEvDescribeSecretsResponse::TDescription>& result) {
                actorSystem->Send(replyActorId, new NKqp::TEvDescribeSecretsResponse(result.GetValue()));
            });
        } else if (AppData()->FeatureFlags.GetDisableOldSecrets() && !ForRemove) {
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

        Reply(secretValue.DetachResult());
    }

    void Handle(NKqp::TEvDescribeSecretsResponse::TPtr& ev) {
        if (ev->Get()->Description.Status != Ydb::StatusIds::SUCCESS) {
            return Reply(false, ev->Get()->Description.Issues.ToOneLineString());
        }

        Y_ENSURE(ev->Get()->Description.SecretValues.size() == 1);
        Reply(ev->Get()->Description.SecretValues[0]);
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
            const bool forRemove)
        : Parent(parent)
        , ReplicationId(rid)
        , PathId(pathId)
        , SecretName(secretName)
        , Cookie(cookie)
        , Database(database)
        , ForRemove(forRemove)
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
    const bool ForRemove;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    static constexpr auto RetryInterval = TDuration::Seconds(1);
    NMetadata::NSecret::TSecretId SecretId;

}; // TSecretResolver

IActor* CreateSecretResolver(const TActorId& parent, ui64 rid,
        const TPathId& pathId, const TString& secretName, const ui64 cookie, const TString& database, const bool forRemove)
{
    return new TSecretResolver(parent, rid, pathId, secretName, cookie, database, forRemove);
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

}
