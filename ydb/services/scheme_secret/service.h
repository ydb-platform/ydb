#pragma once

#include <ydb/services/scheme_secret/resolver.h>

#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/scheme_board/events.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>

#include <util/digest/multi.h>
#include <util/generic/hash_multi_map.h>
#include <util/generic/hash_set.h>
#include <util/generic/intrlist.h>
#include <util/generic/strbuf.h>
#include <util/generic/vector.h>

#include <memory>

namespace NKikimr::NSecret {

inline NActors::TActorId MakeDescribeSchemaSecretServiceId(ui32 nodeId) {
    constexpr char name[NActors::TActorId::MaxServiceIDLength] = "desc_secret";
    return NActors::TActorId(nodeId, TStringBuf(name, NActors::TActorId::MaxServiceIDLength));
}

class TDescribeSchemaSecretsService: public NActors::TActorBootstrapped<TDescribeSchemaSecretsService> {
    struct TSchemeShardGroup;

public:
    using TRetryPolicy = IRetryPolicy<>;

    enum ESecretEvents {
        EvResolveSecret = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
        EvResolveSecretSchemeCacheRetry,
        EvSchemeShardWakeup,
        EvEnd,
    };

    struct TEvResolveSecret : public NActors::TEventLocal<TEvResolveSecret, EvResolveSecret> {
    public:
        TEvResolveSecret(
            const TIntrusiveConstPtr<NACLib::TUserToken> userToken,
            const TString& database,
            const TVector<TString>& secretNames,
            NThreading::TPromise<NKqp::TEvDescribeSecretsResponse::TDescription> promise,
            TDescribeSecretSettings settings = {}
        )
            : UserToken(userToken)
            , Database(database)
            , SecretNames(secretNames)
            , Promise(promise)
            , Settings(std::move(settings))
        {
            Y_ENSURE(!Database.empty(), "Database name must be set in secret requests");
        }

        THolder<TEvResolveSecret> MakeCopy() const {
            return MakeHolder<TEvResolveSecret>(UserToken, Database, SecretNames, Promise, Settings);
        }

    public:
        const TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
        const TString Database;
        const TVector<TString> SecretNames;
        NThreading::TPromise<NKqp::TEvDescribeSecretsResponse::TDescription> Promise;
        const TDescribeSecretSettings Settings;
    };

    struct TEvResolveSecretSchemeCacheRetry :
        public NActors::TEventLocal<TEvResolveSecretSchemeCacheRetry, EvResolveSecretSchemeCacheRetry>
    {
        TEvResolveSecretSchemeCacheRetry(ui64 initialRequestId)
            : InitialRequestId(initialRequestId)
        {
        }

        const ui64 InitialRequestId = 0;
    };

    struct TEvSchemeShardWakeup :
        public NActors::TEventLocal<TEvSchemeShardWakeup, EvSchemeShardWakeup>
    {
        explicit TEvSchemeShardWakeup(const std::shared_ptr<TSchemeShardGroup>& group)
            : Group(group)
        {}

        const std::weak_ptr<TSchemeShardGroup> Group;
    };

private:
    struct TSecretRevision {
        TPathId PathId;
        ui64 Version;

        bool operator==(const TSecretRevision&) const = default;

        struct THasher {
            size_t operator()(const TSecretRevision& revision) const {
                return MultiHash(revision.PathId, revision.Version);
            }
        };
    };

    struct TSchemeShardWaiter : TIntrusiveListItem<TSchemeShardWaiter> {
        TSchemeShardWaiter(ui64 requestId, TMonotonic deadline, const std::shared_ptr<TSchemeShardGroup>& group)
            : RequestId(requestId)
            , Deadline(deadline)
            , Group(group)
        {
        }

        ui64 RequestId;
        TMonotonic Deadline;
        std::weak_ptr<TSchemeShardGroup> Group;
        size_t PositionCount = 1;
        TRetryPolicy::IRetryState::TPtr RetryState;
    };

    struct TSchemeShardGroup {
        using TPtr = std::shared_ptr<TSchemeShardGroup>;

        TSecretRevision Revision;
        ERetryPolicy Policy;
        TString Database;
        TString Path;
        // FIFO by deadline. Each request owns its waiter and unlinks it when it finishes.
        TIntrusiveList<TSchemeShardWaiter> Waiters;
        THashSet<ui64> AttemptIds;
        ui64 CurrentAttemptId = 0;
        TMonotonic RetryAt = TMonotonic::Max();
        TMonotonic WakeupAt = TMonotonic::Max();
    };

    struct TVersionedSecret {
        ui64 SecretVersion = 0;
        ui64 PathId = 0;
        ui64 PathOwnerId = 0;
        TString Name;
        TString Value;
    };

    struct TResponseContext {
        using TIncomingOrderId = ui64;
        THashMultiMap<TString, TIncomingOrderId> Secrets;
        NThreading::TPromise<NKqp::TEvDescribeSecretsResponse::TDescription> Result;
        size_t FilledSecretsCnt = 0;
    };

    struct TRequestContext {
        THolder<TEvResolveSecret> Request;
        // SchemeCache support batch requests, so there's a single retry state for the whole batch
        TRetryPolicy::IRetryState::TPtr SchemeCacheRetryState;
        TVector<TSchemeShardWaiter> SchemeShardWaiters;

        TRequestContext(THolder<TEvResolveSecret> request)
            : Request(std::move(request))
        {
        }
    };

private:
    STRICT_STFUNC(StateWait,
        hFunc(TEvResolveSecret, HandleIncomingRequest);
        hFunc(TEvResolveSecretSchemeCacheRetry, HandleIncomingSchemeCacheRetryRequest);
        hFunc(TEvSchemeShardWakeup, HandleSchemeShardWakeup);
        hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleSchemeCacheResponse);
        hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, HandleSchemeShardResponse);
        hFunc(TSchemeBoardEvents::TEvNotifyDelete, HandleNotifyDelete);
        hFunc(TSchemeBoardEvents::TEvNotifyUpdate, HandleNotifyUpdate);
        cFunc(NActors::TEvents::TEvPoison::EventType, PassAway);
    )

    void HandleIncomingRequest(TEvResolveSecret::TPtr& ev);
    void HandleIncomingSchemeCacheRetryRequest(TEvResolveSecretSchemeCacheRetry::TPtr& ev);
    void HandleSchemeShardWakeup(TEvSchemeShardWakeup::TPtr& ev);
    void HandleSchemeCacheResponse(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev);
    void HandleSchemeShardResponse(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev);
    void HandleNotifyDelete(TSchemeBoardEvents::TEvNotifyDelete::TPtr& ev);
    void HandleNotifyUpdate(TSchemeBoardEvents::TEvNotifyUpdate::TPtr& ev);

    void FillResponse(const ui64& requestId, const NKqp::TEvDescribeSecretsResponse::TDescription& response);
    void SaveIncomingRequestInfo(const TEvResolveSecret& ev);
    void SendSchemeCacheRequests(const TEvResolveSecret& ev, const ui64 requestId);
    bool HasCachedSecret(const TString& path, const TSecretRevision& revision) const;
    void SendSchemeShardRequest(const TSchemeShardGroup::TPtr& group);
    void ScheduleSchemeShardWakeup(const TSchemeShardGroup::TPtr& group);
    void HandleSchemeShardFailure(const TSchemeShardGroup::TPtr& group, NKikimrScheme::EStatus status, TMonotonic now);
    void ForgetSchemeShardGroup(TSchemeShardGroup& group);
    void FinishSchemeShardGroup(TSchemeShardGroup& group, NKikimrScheme::EStatus status, TMonotonic now);
    void RetrySchemeShardGroup(const TSchemeShardGroup::TPtr& group, TMonotonic now);
    void ExpireSchemeShardWaiters(TSchemeShardGroup& group, TMonotonic now);
    void FailRetryLimit(ui64 requestId, const TString& path);
    void PublishSchemeShardResult(TSchemeShardGroup& source, const TString& value, TMonotonic now);
    bool HandleSchemeCacheErrorsIfAny(const ui64& requestId, NSchemeCache::TSchemeCacheNavigate& result);
    void FillResponseIfFinished(const ui64& requestId, const TResponseContext& responseCtx);
    bool ScheduleSchemeCacheRetry(const ui64& requestId, const TString& unresolvedSecretPath);

public:
    TDescribeSchemaSecretsService() = default;

    void Bootstrap();

public:
    // For tests only
    class ISecretUpdateListener : public TThrRefBase {
    public:
        virtual void HandleNotifyDelete(const TString& secretName) = 0;
        virtual ~ISecretUpdateListener() = default;
    };
    // For tests only
    void SetSecretUpdateListener(ISecretUpdateListener* secretUpdateListener) {
        SecretUpdateListener = secretUpdateListener;
    }

    // For tests only
    class ISchemeCacheStatusGetter : public TThrRefBase {
    public:
        virtual NSchemeCache::TSchemeCacheNavigate::EStatus GetStatus(
            NSchemeCache::TSchemeCacheNavigate::TEntry& entry) const = 0;
        virtual ~ISchemeCacheStatusGetter() = default;
    };
    // For tests only
    void SetSchemeCacheStatusGetter(ISchemeCacheStatusGetter* schemeCacheStatusGetter) {
        SchemeCacheStatusGetter = schemeCacheStatusGetter;
    }

    // For tests only
    class ISchemeShardStatusGetter : public TThrRefBase {
    public:
        virtual NKikimrScheme::EStatus GetStatus(
            const NKikimrScheme::TEvDescribeSchemeResult& record) const = 0;
        virtual ~ISchemeShardStatusGetter() = default;
    };
    // For tests only
    void SetSchemeShardStatusGetter(ISchemeShardStatusGetter* schemeShardStatusGetter) {
        SchemeShardStatusGetter = schemeShardStatusGetter;
    }

private:
    ui64 LastRequestId = 0;
    ui64 NextSchemeShardAttemptId = 0;
    THashMap<ui64, TSchemeShardGroup::TPtr> SchemeShardAttempts;
    THashMultiMap<TSecretRevision, TSchemeShardGroup::TPtr, TSecretRevision::THasher> SchemeShardGroups;
    THashMap<ui64, TRequestContext> RequestsInFlight;
    THashMap<ui64, TResponseContext> ResolveInFlight;
    THashMap<TString, TVersionedSecret> VersionedSecrets;
    THashMap<TString, TActorId> SchemeBoardSubscribers;
    ISecretUpdateListener* SecretUpdateListener = nullptr;
    ISchemeCacheStatusGetter* SchemeCacheStatusGetter = nullptr;
    ISchemeShardStatusGetter* SchemeShardStatusGetter = nullptr;
};

class IDescribeSchemaSecretsServiceFactory {
public:
    using TPtr = std::shared_ptr<IDescribeSchemaSecretsServiceFactory>;

    virtual NActors::IActor* CreateService() = 0;
    virtual ~IDescribeSchemaSecretsServiceFactory() = default;
};

class TDescribeSchemaSecretsServiceFactory : public IDescribeSchemaSecretsServiceFactory {
public:
    NActors::IActor* CreateService() override;
};

}  // namespace NKikimr::NSecret
