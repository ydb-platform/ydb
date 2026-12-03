#include "lag_provider.h"
#include "private_events.h"
#include "replication.h"
#include "resource_id_resolver.h"
#include "secret_resolver.h"
#include "source_stream_probe.h"
#include "target_discoverer.h"
#include "target_table.h"
#include "target_topic.h"
#include "target_transfer.h"
#include "tenant_resolver.h"
#include "util.h"

#include <ydb/core/base/path.h>
#include <ydb/core/protos/metrics_config.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/yverify_stream/yverify_stream.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/ptr.h>

namespace NKikimr::NReplication::NController {

class TReplication::TImpl: public TLagProvider {
    friend class TReplication;

    struct TTarget: public TItemWithLag {
        THolder<ITarget> Ptr;

        explicit TTarget(ITarget* iface)
            : Ptr(iface)
        {
        }

        inline ITarget* operator->() const {
            Y_ABORT_UNLESS(Ptr);
            return Ptr.Get();
        }
    };

    void ResolveSecret(const TString& secretName, const TActorContext& ctx) {
        if (SecretResolver) {
            if (SecretResolverRevision == CredentialsRevision) {
                return;
            }
            ctx.Send(std::exchange(SecretResolver, {}), new TEvents::TEvPoison());
        }

        SecretResolverRevision = CredentialsRevision;
        SecretResolver = ctx.Register(CreateSecretResolver(ctx.SelfID, ReplicationId, PathId, secretName, ++SecretResolverCookie, Database));
    }

    void ResolveDatabase(const TActorContext& ctx) {
        if (TenantResolver) {
            return;
        }

        TenantResolver = ctx.Register(CreateTenantResolver(ctx.SelfID, ReplicationId, PathId));
    }

    bool HasSourceStreams() const {
        for (const auto& [_, target] : Targets) {
            if (target->GetStreamState() != EStreamState::Removed) {
                return true;
            }
        }
        return false;
    }

    TVector<TSecretProbeTopic> GetSecretProbeTopics() const {
        THashSet<TString> basesWithSchemaChanges;
        for (const auto& [_, target] : Targets) {
            if (target->GetKind() == ETargetKind::Table && target->GetStreamState() == EStreamState::Ready
                && target->GetStreamSchemaChanges().value_or(false))
            {
                basesWithSchemaChanges.insert(CanonizePath(target->GetSrcPath()));
            }
        }

        TVector<TSecretProbeTopic> topics(::Reserve(Targets.size()));
        for (const auto& [_, target] : Targets) {
            // Pending feeds can finish setup only after the replication leaves Error.
            if (target->GetStreamState() != EStreamState::Ready) {
                continue;
            }
            auto& topic = topics.emplace_back();
            topic.Path = target->GetStreamPath();
            if (target->GetKind() == ETargetKind::IndexTable) {
                const auto indexPath = target->GetSrcIndexPath();
                auto base = CanonizePath(TString(ExtractParent(indexPath)));
                if (basesWithSchemaChanges.contains(base)) {
                    topic.SchemaManagedIndex = TSecretProbeTopic::TIndex{target->GetId(), std::move(base), TString(ExtractBase(indexPath))};
                }
            }
        }
        return topics;
    }

    bool CanApplyResolvedCredentials() const {
        // DROP still needs source credentials to remove retained streams after DONE.
        return State != EState::Done && (DesiredState != EState::Done || State == EState::Removing)
            && (State != EState::Removing || HasSourceStreams());
    }

    template <typename... Args>
    void ResolveResourceId(const TActorContext& ctx, Args&&... args) {
        if (ResourceIdResolver) {
            if (ResourceIdResolverRevision == CredentialsRevision) {
                return;
            }
            ctx.Send(std::exchange(ResourceIdResolver, {}), new TEvents::TEvPoison());
        }

        ResourceIdResolverRevision = CredentialsRevision;
        ResourceIdResolver = ctx.Register(CreateResourceIdResolver(ctx.SelfID, ReplicationId, std::forward<Args>(args)...));
    }

    template <typename... Args>
    ITarget* CreateTarget(TReplication* self, ui64 id, ETargetKind kind, Args&&... args) const {
        switch (kind) {
        case ETargetKind::Table:
            return new TTargetTable(self, id, std::forward<Args>(args)...);
        case ETargetKind::IndexTable:
            return new TTargetIndexTable(self, id, std::forward<Args>(args)...);
        case ETargetKind::Transfer:
            return new TTargetTransfer(self, id, std::forward<Args>(args)...);
        case ETargetKind::Topic:
            return new TTargetTopic(self, id, std::forward<Args>(args)...);
        }
    }

    void DiscoverTargets(const TActorContext& ctx) {
        if (TargetDiscoverer || TargetDiscoveryComplete) {
            return;
        }

        switch (Config.GetTargetCase()) {
            case NKikimrReplication::TReplicationConfig::kEverything:
                return ErrorState("Not implemented");

            case NKikimrReplication::TReplicationConfig::kSpecific:
            case NKikimrReplication::TReplicationConfig::kTransferSpecific:
                TargetDiscovererRevision = CredentialsRevision;
                TargetDiscoverer = ctx.Register(CreateTargetDiscoverer(ctx.SelfID, ReplicationId, YdbProxy, Config));
                break;

            default:
                return ErrorState(TStringBuilder() << "Unexpected targets: " << Config.GetTargetCase());
        }
    }

    void ProgressTargets(const TActorContext& ctx) {
        for (auto& [_, target] : Targets) {
            target->Progress(ctx);
        }
    }

    void SetLocation(const NKikimrReplication::TReplicationLocationConfig& location) {
        Config.MutableLocation()->CopyFrom(location);
    }

public:
    template <typename T, typename D>
    explicit TImpl(ui64 id, const TPathId& pathId, T&& config, D&& database)
        : ReplicationId(id)
        , PathId(pathId)
        , Config(std::forward<T>(config))
        , Database(std::forward<D>(database))
    {
    }

    template <typename... Args>
    ui64 AddTarget(TReplication* self, ui64 id, ETargetKind kind, Args&&... args) {
        const auto previousLag = GetLag();
        const auto res = Targets.emplace(id, CreateTarget(self, id, kind, std::forward<Args>(args)...));
        Y_VERIFY_S(res.second, "Duplicate target: " << id);
        TLagProvider::AddPendingLag(id);
        NotifyLagChanged(previousLag);
        return id;
    }

    template <typename... Args>
    ui64 AddTarget(TReplication* self, ETargetKind kind, Args&&... args) {
        return AddTarget(self, NextTargetId++, kind, std::forward<Args>(args)...);
    }

    ITarget* FindTarget(ui64 id) {
        auto it = Targets.find(id);
        return it != Targets.end()
            ? it->second.Ptr.Get()
            : nullptr;
    }

    void RemoveTarget(ui64 id) {
        const auto previousLag = GetLag();
        const auto it = Targets.find(id);
        if (it != Targets.end()) {
            TLagProvider::RemoveLag(it->second, id);
            MissingIndexStreams.erase(id);
            Targets.erase(it);
            NotifyLagChanged(previousLag);
        }
    }

    TVector<ITarget*> GetTargets() const {
        TVector<ITarget*> result;
        result.reserve(Targets.size());
        for (const auto& [_, target] : Targets) {
            result.push_back(target.Ptr.Get());
        }
        return result;
    }

    TVector<TString> GetTargetTablePaths() const {
        TVector<TString> paths;
        paths.reserve(Targets.size());
        for (const auto& [_, target] : Targets) {
            // State changes must take effect in retries of an in-flight commit.
            if (target->GetDstState() != EDstState::Removing) {
                paths.push_back(target->GetDstPath());
            }
        }
        return paths;
    }

    void Progress(const TActorContext& ctx) {
        if (State == EState::Done) {
            return;
        }

        if (DesiredState == EState::Done && (State == EState::Ready || State == EState::Paused)) {
            // Forced DONE only needs local destination cleanup. In particular,
            // unresolved source credentials must not prevent it after restart.
            if (!Database) {
                ResolveDatabase(ctx);
            }
            return ProgressTargets(ctx);
        }

        const auto& params = Config.GetSrcConnectionParams();
        if (State == EState::Error && DesiredState == EState::Ready
            && AuthenticationErrorRevision == MissingIndexStreamRecoveryMarker
            && (!params.HasStaticCredentials() || params.GetStaticCredentials().GetPasswordSecretName().empty()))
        {
            // PAUSE allows replacing the password secret with another credential
            // type. Resume its normal provider while the missing index stays fenced.
            State = EState::Ready;
        }

        // A persisted authentication error owns its secret lookups across restarts.
        // The bootstrap resolver would turn a transient lookup failure into a generic error.
        if (State == EState::Error && DesiredState == EState::Ready && !AuthenticationErrorRevision.empty()) {
            if (!Database) {
                return ResolveDatabase(ctx);
            }
            if (!SecretRefresh) {
                SecretRefresh = ctx.Register(CreateSecretRefresh(ctx.SelfID, ReplicationId, PathId,
                    Database, Config.GetSrcConnectionParams(), AuthenticationErrorRevision, GetSecretProbeTopics()));
            }
            return;
        }

        if (!YdbProxy && !(State == EState::Removing && !HasSourceStreams())) {
            THolder<IActor> ydbProxy;
            const auto& endpoint = params.GetEndpoint();
            const auto& database = params.GetDatabase();
            const bool ssl = params.GetEnableSsl();
            const auto& caCert = params.GetCaCert();

            if (endpoint.empty()) {
                ydbProxy.Reset(CreateLocalYdbProxy(Database));
            } else if (database.empty()) {
                ErrorState("Database is not specified.");
            } else {
                switch (params.GetCredentialsCase()) {
                case NKikimrReplication::TConnectionParams::kStaticCredentials:
                    if (!params.GetStaticCredentials().HasPassword()) {
                        return ResolveSecret(params.GetStaticCredentials().GetPasswordSecretName(), ctx);
                    }
                    ydbProxy.Reset(CreateYdbProxy(endpoint, database, ssl, caCert, params.GetStaticCredentials()));
                    break;
                case NKikimrReplication::TConnectionParams::kOAuthToken:
                    if (!params.GetOAuthToken().HasToken()) {
                        return ResolveSecret(params.GetOAuthToken().GetTokenSecretName(), ctx);
                    }
                    ydbProxy.Reset(CreateYdbProxy(endpoint, database, ssl, caCert, params.GetOAuthToken().GetToken()));
                    break;
                case NKikimrReplication::TConnectionParams::kIamCredentials:
                    if (const auto& iam = params.GetIamCredentials(); !iam.HasResourceId()) {
                        if (!iam.GetInitialToken().HasToken()) {
                            return ResolveSecret(iam.GetInitialToken().GetTokenSecretName(), ctx);
                        } else {
                            return ResolveResourceId(ctx, endpoint, database, ssl, caCert, iam.GetInitialToken().GetToken());
                        }
                    }
                    ydbProxy.Reset(CreateYdbProxy(endpoint, database, ssl, caCert, params.GetIamCredentials()));
                    break;
                default:
                    ErrorState(TStringBuilder() << "Unexpected credentials: " << params.GetCredentialsCase());
                    break;
                }
            }

            if (ydbProxy) {
                YdbProxy = ctx.Register(ydbProxy.Release());
            }
        }

        if (!Database) {
            ResolveDatabase(ctx);
        }

        switch (State) {
        case EState::Ready:
        case EState::Paused:
            if (!Targets) {
                return DiscoverTargets(ctx);
            } else {
                return ProgressTargets(ctx);
            }
        case EState::Removing:
            if (!Targets) {
                return (void)ctx.Send(ctx.SelfID, new TEvPrivate::TEvDropReplication(ReplicationId));
            } else {
                return ProgressTargets(ctx);
            }
        case EState::Error:
        case EState::Done:
            return;
        }
    }

    void Shutdown(const TActorContext& ctx) {
        CancelSecretRefresh();
        StopTargetDescribers(ctx);
        for (auto& [_, target] : Targets) {
            target->Shutdown(ctx);
        }

        for (auto* x : TVector<TActorId*>{&SecretResolver, &ResourceIdResolver, &TargetDiscoverer, &TenantResolver, &YdbProxy}) {
            if (auto actorId = std::exchange(*x, {})) {
                ctx.Send(actorId, new TEvents::TEvPoison());
            }
        }
    }

    void CancelSecretRefresh() {
        if (SecretRefresh) {
            TActivationContext::AsActorContext().Send(std::exchange(SecretRefresh, {}), new TEvents::TEvPoison());
        }
    }

    void SetState(EState state, TString issue = {}) {
        AuthenticationErrorRevision.clear();
        CancelSecretRefresh();
        State = state;
        if (state == EState::Ready && DesiredState == EState::Ready && !MissingIndexStreams.empty()) {
            AuthenticationErrorRevision = MissingIndexStreamRecoveryMarker;
            issue = TStringBuilder() << "Source changefeed is missing for index target #" << *MissingIndexStreams.begin()
                << ". Waiting for the base table to report DROP INDEX.";
        }
        Issue = TruncatedIssue(issue);
    }

    static void KeepResourceId(
            const NKikimrReplication::TReplicationConfig& oldConfig,
            NKikimrReplication::TReplicationConfig& newConfig)
    {
        const auto& oldParams = oldConfig.GetSrcConnectionParams();
        if (!oldParams.HasIamCredentials()) {
            return;
        }

        const auto& oldIam = oldParams.GetIamCredentials();
        if (!oldIam.HasResourceId()) {
            return;
        }

        if (!newConfig.HasSrcConnectionParams()) {
            return;
        }

        auto& newParams = *newConfig.MutableSrcConnectionParams();
        if (!newParams.HasIamCredentials()) {
            return;
        }

        auto& newIam = *newParams.MutableIamCredentials();
        newIam.SetResourceId(oldIam.GetResourceId());
    }

    void SetConfig(NKikimrReplication::TReplicationConfig&& config) {
        if (AuthenticationErrorRevision != MissingIndexStreamRecoveryMarker) {
            AuthenticationErrorRevision.clear();
        }
        CancelSecretRefresh();
        KeepResourceId(Config, config);
        config.SetInitialScan(Config.GetInitialScan());
        if (Config.GetSrcConnectionParams().SerializeAsString() != config.GetSrcConnectionParams().SerializeAsString()) {
            // A deferred ALTER installs the config before ResetCredentials.
            // Invalidate the old callbacks immediately, including A -> B -> A.
            ++CredentialsRevision;
        }
        Config = config;
    }

    void StopTargetDescribers(const TActorContext& ctx) {
        // Describers use this proxy's source connection. Finish them with the
        // statistics already collected before destroying that connection.
        for (const auto& actorId : TargetDescribers) {
            ctx.Send(actorId, new TEvents::TEvPoison());
        }
        TargetDescribers.clear();
    }

    void ResetCredentials(const TActorContext& ctx) {
        CancelSecretRefresh();
        ++CredentialsRevision;
        TargetDiscoveryComplete = false;
        StopTargetDescribers(ctx);
        for (auto* x : TVector<TActorId*>{&SecretResolver, &ResourceIdResolver, &TargetDiscoverer, &YdbProxy}) {
            if (auto actorId = std::exchange(*x, {})) {
                ctx.Send(actorId, new TEvents::TEvPoison());
            }
        }
    }

    void ErrorState(TString issue) {
        SetState(EState::Error, issue);
    }

    void UpdateLag(ui64 targetId, std::optional<TDuration> lag) {
        auto it = Targets.find(targetId);
        if (it == Targets.end()) {
            return;
        }

        const auto previousLag = GetLag();
        if (lag) {
            TLagProvider::UpdateLag(it->second, targetId, *lag);
        } else {
            TLagProvider::InvalidateLag(it->second, targetId);
        }

        NotifyLagChanged(previousLag);
    }

    void NotifyLagChanged(std::optional<TDuration> previousLag) {
        if (LagChangedCallback && previousLag != GetLag()) {
            LagChangedCallback();
        }
    }

private:
    std::function<void()> LagChangedCallback;
    const ui64 ReplicationId;
    const TPathId PathId;

    NKikimrReplication::TReplicationConfig Config;
    TString Database;
    EState State = EState::Ready;
    TString Issue;
    EState DesiredState = EState::Ready;
    ui64 NextTargetId = 1;
    THashMap<ui64, TTarget> Targets;
    THashSet<ui64> PendingAlterTargets;
    THashSet<ui64> MissingIndexStreams;
    TActorId SecretRefresh;
    TString SecretRevision;
    TString AuthenticationErrorRevision;
    TActorId SecretResolver;
    ui64 SecretResolverCookie = 0;
    ui64 CredentialsRevision = 0;
    ui64 SecretResolverRevision = 0;
    TActorId ResourceIdResolver;
    ui64 ResourceIdResolverRevision = 0;
    TActorId YdbProxy;
    THashSet<TActorId> TargetDescribers;
    TActorId TenantResolver; // TODO: Remove in next major release
    TActorId TargetDiscoverer;
    ui64 TargetDiscovererRevision = 0;
    bool TargetDiscoveryComplete = false;

}; // TImpl

TReplication::TReplication(ui64 id, const TPathId& pathId, const NKikimrReplication::TReplicationConfig& config, const TString& database)
    : Impl(std::make_shared<TImpl>(id, pathId, config, database))
{
}

TReplication::TReplication(ui64 id, const TPathId& pathId, NKikimrReplication::TReplicationConfig&& config, TString&& database)
    : Impl(std::make_shared<TImpl>(id, pathId, std::move(config), std::move(database)))
{
}

static auto ParseConfig(const TString& config) {
    NKikimrReplication::TReplicationConfig cfg;
    Y_ABORT_UNLESS(cfg.ParseFromString(config));
    return cfg;
}

TReplication::TReplication(ui64 id, const TPathId& pathId, const TString& config, const TString& database)
    : Impl(std::make_shared<TImpl>(id, pathId, ParseConfig(config), database))
{
}

ui64 TReplication::AddTarget(ETargetKind kind, const ITarget::IConfig::TPtr& config) {
    return Impl->AddTarget(this, kind, config);
}

TReplication::ITarget* TReplication::AddTarget(ui64 id, ETargetKind kind, const ITarget::IConfig::TPtr& config) {
    Impl->AddTarget(this, id, kind, config);
    return Impl->FindTarget(id);
}

const TReplication::ITarget* TReplication::FindTarget(ui64 id) const {
    return Impl->FindTarget(id);
}

TReplication::ITarget* TReplication::FindTarget(ui64 id) {
    return Impl->FindTarget(id);
}

bool TReplication::ITarget::HasMissingIndexStream() const {
    return GetKind() == ETargetKind::IndexTable && GetStreamState() == EStreamState::Removed
        && GetDstState() != EDstState::Removing;
}

void TReplication::UpdateMissingIndexStream(const ITarget& target) {
    if (target.HasMissingIndexStream()) {
        Impl->MissingIndexStreams.insert(target.GetId());
    } else {
        Impl->MissingIndexStreams.erase(target.GetId());
    }
}

const THashSet<ui64>& TReplication::GetMissingIndexStreams() const {
    return Impl->MissingIndexStreams;
}

void TReplication::RemoveTarget(ui64 id) {
    return Impl->RemoveTarget(id);
}

const TReplication::ITarget* TReplication::FindBaseTableTarget(const ITarget& indexTarget) const {
    if (indexTarget.GetKind() != TReplication::ETargetKind::IndexTable) {
        return nullptr;
    }

    const auto path = CanonizePath(TString(ExtractParent(indexTarget.GetSrcIndexPath())));
    for (const auto* target : GetTargets()) {
        if (target->GetKind() == TReplication::ETargetKind::Table && CanonizePath(target->GetSrcPath()) == path) {
            return target;
        }
    }

    return nullptr;
}

TVector<TReplication::ITarget*> TReplication::GetTargets() const {
    return Impl->GetTargets();
}

TVector<TString> TReplication::GetTargetTablePaths() const {
    return Impl->GetTargetTablePaths();
}

void TReplication::Progress(const TActorContext& ctx) {
    Impl->Progress(ctx);
}

bool TReplication::IsExpectedTargetDiscoverer(const TActorId& actorId) const {
    if (!actorId || actorId != Impl->TargetDiscoverer) {
        return false;
    }

    if (Impl->TargetDiscovererRevision != Impl->CredentialsRevision) {
        return false;
    }

    return Impl->Targets.empty() && Impl->DesiredState != EState::Done;
}

void TReplication::FinishTargetDiscovery() {
    Impl->TargetDiscoverer = {};
    // An empty successful discovery must also be consumed: Progress must not
    // immediately launch another discoverer after retiring the replying actor.
    Impl->TargetDiscoveryComplete = true;
}

void TReplication::Shutdown(const TActorContext& ctx) {
    Impl->Shutdown(ctx);
}

ui64 TReplication::GetId() const {
    return Impl->ReplicationId;
}

const TPathId& TReplication::GetPathId() const {
    return Impl->PathId;
}

const TActorId& TReplication::GetYdbProxy() const {
    return Impl->YdbProxy;
}

void TReplication::AddTargetDescriber(const TActorId& actorId) {
    Impl->TargetDescribers.insert(actorId);
}

void TReplication::RemoveTargetDescriber(const TActorId& actorId) {
    Impl->TargetDescribers.erase(actorId);
}

ui64 TReplication::GetSchemeShardId() const {
    return GetPathId().OwnerId;
}

void TReplication::SetConfig(NKikimrReplication::TReplicationConfig&& config) {
    Impl->SetConfig(std::move(config));
}

void TReplication::ResetCredentials(const TActorContext& ctx) {
    Impl->ResetCredentials(ctx);
}

const NKikimrReplication::TReplicationConfig& TReplication::GetConfig() const {
    return Impl->Config;
}

void TReplication::SetDatabase(const TString& value) {
    Impl->Database = value;
    Impl->TenantResolver = {};
}

const TString& TReplication::GetDatabase() const {
    return Impl->Database;
}

void TReplication::ResolveDatabase(const TActorContext& ctx) {
    Impl->ResolveDatabase(ctx);
}

void TReplication::SetState(EState state, TString issue) {
    Impl->SetState(state, issue);
}

TReplication::EState TReplication::GetState() const {
    // Error is also the on-disk state: on restart the credentials are checked
    // again, and older controllers cannot run workers for an unknown marker.
    return IsReconcilingIndexStreams() ? EState::Error : Impl->State;
}

TReplication::EState TReplication::GetOperationalState() const {
    return Impl->State;
}

bool TReplication::IsReconcilingIndexStreams() const {
    return Impl->State == EState::Ready && Impl->AuthenticationErrorRevision == MissingIndexStreamRecoveryMarker;
}

const TString& TReplication::GetIssue() const {
    return Impl->Issue;
}

TReplication::EState TReplication::GetDesiredState() const {
    return Impl->DesiredState;
}

void TReplication::SetDesiredState(EState state) {
    if (state != EState::Ready) {
        Impl->AuthenticationErrorRevision.clear();
        Impl->CancelSecretRefresh();
    }
    if (state == EState::Done && Impl->DesiredState != state) {
        // Even a deferred DONE retires source lookups immediately. A subsequent
        // DROP may need fresh lookups before the deferred reset has run.
        ++Impl->CredentialsRevision;
    }
    Impl->DesiredState = state;
}

void TReplication::SetNextTargetId(ui64 value) {
    Impl->NextTargetId = value;
}

ui64 TReplication::GetNextTargetId() const {
    return Impl->NextTargetId;
}

bool TReplication::IsCredentialsReady() const {
    const auto& params = Impl->Config.GetSrcConnectionParams();
    if (params.GetEndpoint().empty()) {
        return true;
    }

    switch (params.GetCredentialsCase()) {
    case NKikimrReplication::TConnectionParams::kStaticCredentials:
        return params.GetStaticCredentials().HasPassword();
    case NKikimrReplication::TConnectionParams::kOAuthToken:
        return params.GetOAuthToken().HasToken();
    case NKikimrReplication::TConnectionParams::kIamCredentials:
        return params.GetIamCredentials().HasResourceId();
    default:
        return false;
    }
}

bool TReplication::AreCredentialsSame(const TString& credentialInstanceId) const {
    return GetConfig().GetSrcConnectionParams().GetCredentialInstanceId() == credentialInstanceId;
}

void TReplication::UpdateSecret(const TString& secretValue, const TString& revision, const TString& credentialInstanceId) {
    Impl->SecretRevision = revision;
    auto& params = *Impl->Config.MutableSrcConnectionParams();
    params.SetCredentialInstanceId(credentialInstanceId);
    switch (params.GetCredentialsCase()) {
    case NKikimrReplication::TConnectionParams::kStaticCredentials:
        params.MutableStaticCredentials()->SetPassword(secretValue);
        break;
    case NKikimrReplication::TConnectionParams::kOAuthToken:
        params.MutableOAuthToken()->SetToken(secretValue);
        break;
    case NKikimrReplication::TConnectionParams::kIamCredentials:
        params.MutableIamCredentials()->MutableInitialToken()->SetToken(secretValue);
        break;
    default:
        Y_ABORT("unreachable");
    }
}

const TString& TReplication::GetSecretRevision() const { return Impl->SecretRevision; }
const TString& TReplication::GetAuthenticationErrorRevision() const { return Impl->AuthenticationErrorRevision; }
void TReplication::SetAuthenticationErrorRevision(const TString& revision) { Impl->AuthenticationErrorRevision = revision; }

bool TReplication::CanRecoverAuthenticationError() const {
    const auto& params = Impl->Config.GetSrcConnectionParams();
    return Impl->DesiredState == EState::Ready
        && params.HasStaticCredentials() && !params.GetStaticCredentials().GetPasswordSecretName().empty()
        && !Impl->SecretRevision.empty()
        && (Impl->State == EState::Ready || !Impl->AuthenticationErrorRevision.empty());
}

bool TReplication::IsExpectedSecretRefresh(const TActorId& actorId) const {
    return actorId && actorId == Impl->SecretRefresh && Impl->State == EState::Error
        && Impl->DesiredState == EState::Ready && !Impl->AuthenticationErrorRevision.empty();
}

bool TReplication::IsExpectedSecretResolver(const TActorId& actorId, ui64 cookie) const {
    if (!actorId || actorId != Impl->SecretResolver) {
        return false;
    }

    if (cookie != Impl->SecretResolverCookie) {
        return false;
    }

    if (Impl->SecretResolverRevision != Impl->CredentialsRevision) {
        return false;
    }

    if (!Impl->CanApplyResolvedCredentials()) {
        return false;
    }

    const auto& params = Impl->Config.GetSrcConnectionParams();
    switch (params.GetCredentialsCase()) {
    case NKikimrReplication::TConnectionParams::kStaticCredentials:
        return !params.GetStaticCredentials().HasPassword();
    case NKikimrReplication::TConnectionParams::kOAuthToken:
        return !params.GetOAuthToken().HasToken();
    case NKikimrReplication::TConnectionParams::kIamCredentials:
        return !params.GetIamCredentials().HasResourceId() && !params.GetIamCredentials().GetInitialToken().HasToken();
    default:
        return false;
    }
}

bool TReplication::IsExpectedResourceIdResolver(const TActorId& actorId) const {
    if (!actorId || actorId != Impl->ResourceIdResolver) {
        return false;
    }

    if (Impl->ResourceIdResolverRevision != Impl->CredentialsRevision) {
        return false;
    }

    if (!Impl->CanApplyResolvedCredentials()) {
        return false;
    }

    const auto& params = Impl->Config.GetSrcConnectionParams();
    return params.HasIamCredentials() && !params.GetIamCredentials().HasResourceId();
}

void TReplication::UpdateResourceId(const TString& value) {
    auto& params = *Impl->Config.MutableSrcConnectionParams();
    switch (params.GetCredentialsCase()) {
    case NKikimrReplication::TConnectionParams::kIamCredentials:
        params.MutableIamCredentials()->SetResourceId(value);
        break;
    default:
        Y_ABORT("unreachable");
    }
}

void TReplication::SetDropOp(const TActorId& sender, const std::pair<ui64, ui32>& opId) {
    DropOp = {sender, opId};
}

const std::optional<TReplication::TDropOp>& TReplication::GetDropOp() const {
    return DropOp;
}

void TReplication::AddPendingAlterTarget(ui64 id) {
    Impl->PendingAlterTargets.insert(id);
}

void TReplication::RemovePendingAlterTarget(ui64 id) {
    Impl->PendingAlterTargets.erase(id);
}

bool TReplication::CheckAlterDone() const {
    return (Impl->State == EState::Ready || Impl->State == EState::Paused) && Impl->PendingAlterTargets.empty();
}

void TReplication::UpdateLag(ui64 targetId, std::optional<TDuration> lag) {
    Impl->UpdateLag(targetId, lag);
}

const std::optional<TDuration> TReplication::GetLag() const {
    return Impl->GetLag();
}

void TReplication::SetLagChangedCallback(std::function<void()> callback) {
    Impl->LagChangedCallback = std::move(callback);
}

void TReplication::SetLocation(const NKikimrReplication::TReplicationLocationConfig& location) {
    Impl->SetLocation(location);
}

const NKikimrReplication::TReplicationLocationConfig& TReplication::GetLocation() const {
    return Impl->Config.GetLocation();
}

bool IsSwitchover(const NKikimrReplication::TReplicationConfig& config) {
    return config.GetBootstrap() == NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER;
}

TReplication::EState InitialReplicationState(const NKikimrReplication::TReplicationConfig& config) {
    return config.GetInitialScan() || IsSwitchover(config)
        ? TReplication::EState::Ready
        : TReplication::EState::Paused;
}

}

Y_DECLARE_OUT_SPEC(, NKikimrReplication::TReplicationConfig::TargetCase, stream, value) {
    stream << static_cast<int>(value);
}

Y_DECLARE_OUT_SPEC(, NKikimrReplication::TConnectionParams::CredentialsCase, stream, value) {
    stream << static_cast<int>(value);
}
