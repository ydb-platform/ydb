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
            return Schedule(RetryInterval, new TEvents::TEvWakeup);
        }

        if (!entry.SecurityObject) {
            return Reply(false, "Empty security object");
        }

        const auto& userSID = entry.SecurityObject->GetOwnerSID();
        SecretIds.clear();
        for (const auto& name : SecretNames) {
            SecretIds.emplace_back(userSID, name);
        }

        TVector<TString> secretNames;
        for (const auto& id : SecretIds) {
            secretNames.push_back(id.GetSecretId());
        }

        if (NSecret::UseSchemaSecrets(AppData()->FeatureFlags, secretNames)) {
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
        } else if (AppData()->FeatureFlags.GetDisableOldSecrets()) {
            // Just in case - when we disable old secrets, we'll make sure they are not needed any more
            return Reply(false, "Usage of old secrets is disabled now. Please use new secrets");
        } else {
            Send(NMetadata::NProvider::MakeServiceId(SelfId().NodeId()),
                new NMetadata::NProvider::TEvAskSnapshot(SnapshotFetcher()));
        }
    }

    void Handle(NMetadata::NProvider::TEvRefreshSubscriberData::TPtr& ev) {
        const auto* snapshot = ev->Get()->GetSnapshotAs<NMetadata::NSecret::TSnapshot>();

        TVector<TString> values;
        for (const auto& id : SecretIds) {
            auto secretValue = snapshot->GetSecretValue(NMetadata::NSecret::TSecretIdOrValue::BuildAsId(id));
            if (secretValue.IsFail()) {
                return Reply(false, secretValue.GetErrorMessage());
            }
            values.push_back(secretValue.DetachResult());
        }

        ReplyValues(std::move(values));
    }

    void Handle(NKqp::TEvDescribeSecretsResponse::TPtr& ev) {
        if (ev->Get()->Description.Status != Ydb::StatusIds::SUCCESS) {
            return Reply(false, ev->Get()->Description.Issues.ToOneLineString());
        }

        const auto& values = ev->Get()->Description.SecretValues;
        Y_ENSURE(values.size() == SecretNames.size());
        ReplyValues(TVector<TString>(values.begin(), values.end()));
    }

    // The singular event keeps the credential path unchanged.
    void ReplyValues(TVector<TString>&& values) {
        if (Plural) {
            Send(Parent, new TEvPrivate::TEvResolveSecretsResult(ReplicationId, std::move(values)), 0, Cookie);
        } else {
            Y_ENSURE(values.size() == 1);
            Send(Parent, new TEvPrivate::TEvResolveSecretResult(ReplicationId, values[0]), 0, Cookie);
        }
        PassAway();
    }

    void Reply(bool success, const TString& error) {
        if (Plural) {
            Send(Parent, new TEvPrivate::TEvResolveSecretsResult(ReplicationId, success, error), 0, Cookie);
        } else {
            Send(Parent, new TEvPrivate::TEvResolveSecretResult(ReplicationId, success, error), 0, Cookie);
        }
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
            TVector<TString> secretNames,
            const ui64 cookie,
            const TString& database,
            bool plural)
        : Parent(parent)
        , ReplicationId(rid)
        , PathId(pathId)
        , SecretNames(std::move(secretNames))
        , Cookie(cookie)
        , Database(database)
        , Plural(plural)
        , LogPrefix(CreateActorLogPrefix("SecretResolver", ReplicationId))
    {
        Y_ABORT_UNLESS(!SecretNames.empty());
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
    const TVector<TString> SecretNames;
    const ui64 Cookie;
    const TString Database;
    const bool Plural;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    static constexpr auto RetryInterval = TDuration::Seconds(1);
    TVector<NMetadata::NSecret::TSecretId> SecretIds;

}; // TSecretResolver

IActor* CreateSecretResolver(const TActorId& parent, ui64 rid,
        const TPathId& pathId, const TString& secretName, const ui64 cookie, const TString& database)
{
    return new TSecretResolver(parent, rid, pathId, {secretName}, cookie, database, false);
}

IActor* CreateSecretsResolver(const TActorId& parent, ui64 rid,
        const TPathId& pathId, const TVector<TString>& secretNames, const ui64 cookie, const TString& database)
{
    return new TSecretResolver(parent, rid, pathId, secretNames, cookie, database, true);
}

}
