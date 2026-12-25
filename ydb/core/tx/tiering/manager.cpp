#include "common.h"
#include "manager.h"

#include <ydb/core/base/appdata.h>
#include <ydb/services/scheme_secret/resolver.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/tiering/fetcher.h>
#include <ydb/core/tx/tiering/tier/identifier.h>

#include <ydb/library/table_creator/table_creator.h>
#include <ydb/services/metadata/secret/fetcher.h>

#include <library/cpp/retry/retry_policy.h>
#include <util/string/vector.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_TIERING

namespace NKikimr::NColumnShard {

class TTiersManager::TActor: public TActorBootstrapped<TTiersManager::TActor> {
private:
    struct TEvPrivate {
        enum EEv {
            EvSchemaSecretsResolved = EventSpaceBegin(NActors::TEvents::ES_PRIVATE),
            EvEnd
        };

        static_assert(EvEnd < EventSpaceEnd(NActors::TEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(NActors::TEvents::ES_PRIVATE)");

        struct TEvSchemaSecretsResolved : TEventLocal<TEvSchemaSecretsResolved, EvSchemaSecretsResolved> {
            NTiers::TExternalStorageId TierId;
            ui64 SeqNo = 0;
            NTiers::TTierConfig TierConfig;
            NKqp::TEvDescribeSecretsResponse::TDescription Description;

            TEvSchemaSecretsResolved(
                NTiers::TExternalStorageId tierId,
                ui64 seqNo,
                NTiers::TTierConfig tierConfig,
                NKqp::TEvDescribeSecretsResponse::TDescription description)
                : TierId(std::move(tierId))
                , SeqNo(seqNo)
                , TierConfig(std::move(tierConfig))
                , Description(std::move(description))
            {}
        };
    };

    struct TSchemaSecretsResolveState {
        ui64 LatestSeqNo = 0;
        ui64 InFlightSeqNo = 0;
        bool InFlight = false;
        NTiers::TTierConfig PendingConfig;
        TVector<TString> SecretNames;
    };

    using IRetryPolicy = IRetryPolicy<const ERetryErrorClass>;

    std::shared_ptr<TTiersManager> Owner;
    IRetryPolicy::TPtr RetryPolicy;
    THashMap<NTiers::TExternalStorageId, IRetryPolicy::IRetryState::TPtr> RetryStateByObject;
    THashMap<NTiers::TExternalStorageId, TSchemaSecretsResolveState> SchemaSecretsResolveByTier;
    ui64 NextSchemaSecretsSeqNo = 0;
    NMetadata::NFetcher::ISnapshotsFetcher::TPtr SecretsFetcher;
    TActorId TiersFetcher;

private:
    TActorId GetExternalDataActorId() const {
        return NMetadata::NProvider::MakeServiceId(SelfId().NodeId());
    }

    static ERetryErrorClass GetRetryErrorClass(const NTiers::TEvSchemeObjectResolutionFailed::EReason reason) {
        switch (reason) {
            case NTiers::TEvSchemeObjectResolutionFailed::NOT_FOUND:
                return ERetryErrorClass::LongRetry;
            case NTiers::TEvSchemeObjectResolutionFailed::LOOKUP_ERROR:
                return ERetryErrorClass::ShortRetry;
        }
    }

    static ERetryErrorClass GetRetryErrorClass(const Ydb::StatusIds::StatusCode status) {
        switch (status) {
            case Ydb::StatusIds::UNAVAILABLE:
            case Ydb::StatusIds::OVERLOADED:
            case Ydb::StatusIds::TIMEOUT:
            case Ydb::StatusIds::UNDETERMINED:
            case Ydb::StatusIds::INTERNAL_ERROR:
            case Ydb::StatusIds::SESSION_BUSY:
                return ERetryErrorClass::ShortRetry;
            default:
                return ERetryErrorClass::LongRetry;
        }
    }

    // Re-requests the description of the external data source (the scheme cache re-sends the current description to
    // an already subscribed watcher), so the whole chain including the resolution of secrets is re-run.
    void RetryTierRequest(const NTiers::TExternalStorageId& tier, const ERetryErrorClass errorClass) {
        auto findRetryState = RetryStateByObject.find(tier);
        if (!findRetryState) {
            findRetryState = RetryStateByObject.emplace(tier, RetryPolicy->CreateRetryState()).first;
        }
        auto retryDelay = findRetryState->second->GetNextRetryDelay(errorClass);
        if (!retryDelay) {
            YDB_LOG_ERROR("",
                {"component", "tiers_manager"},
                {"event", "retry_watch_objects_exhausted"},
                {"object", tier.GetConfigPath()});
            return;
        }
        YDB_LOG_DEBUG("",
            {"component", "tiers_manager"},
            {"event", "retry_watch_objects"},
            {"object", tier.GetConfigPath()},
            {"delay", *retryDelay});
        ActorContext().Schedule(*retryDelay, IEventHandle::CreateUnique(SelfId(), TiersFetcher, NActors::NewEvent<NTiers::TEvWatchSchemeObject>(std::vector<TString>({ tier.GetConfigPath() }))));
    }

    // Secrets of the tier cannot be resolved right now (scheme shard / scheme cache unavailable, secret not created yet).
    // A tier awaited by the shard is marked as unavailable to let the shard start; a tier that already has a working
    // config keeps it. In both cases the request is retried, otherwise the tier would stay inaccessible until the next
    // tablet restart or an ALTER of the external data source.
    void OnSchemaSecretsResolutionFailed(const NTiers::TExternalStorageId& tierId, const ERetryErrorClass errorClass) {
        bool found = false;
        bool changed = false;
        for (auto&& [id, tier] : Owner->Tiers) {
            if (id.GetConfigPath() != tierId.GetConfigPath()) {
                continue;
            }

            found = true;
            if (tier.GetState() == TTiersManager::ETierState::REQUESTED) {
                tier.ResetConfig();
                changed = true;
            }
        }

        if (changed) {
            Owner->OnConfigsUpdated();
        }

        if (found) {
            RetryTierRequest(tierId, errorClass);
        }
    }

    void ResetRetryState(const NTiers::TExternalStorageId& tier) {
        RetryStateByObject.erase(tier);
    }

    void DropSchemaSecretsResolveState(const NTiers::TExternalStorageId& tierId) {
        SchemaSecretsResolveByTier.erase(tierId);
    }

    void StartSchemaSecretsResolve(const NTiers::TExternalStorageId& tierId) {
        auto* state = SchemaSecretsResolveByTier.FindPtr(tierId);
        YDB_LOG_VERIFY(state);
        YDB_LOG_VERIFY(!state->InFlight);
        YDB_LOG_VERIFY(!state->SecretNames.empty());
        state->InFlight = true;
        state->InFlightSeqNo = state->LatestSeqNo;

        auto userToken = MakeIntrusive<NACLib::TUserToken>(BUILTIN_ACL_METADATA, TVector<NACLib::TSID>{});
        auto future = NSecret::DescribeSecret(
            state->SecretNames,
            userToken,
            AppDataVerified().TenantName,
            ActorContext().ActorSystem());

        const auto selfId = SelfId();
        const auto seqNo = state->InFlightSeqNo;
        const auto tierIdCopy = tierId;
        const auto tier = state->PendingConfig;
        future.Subscribe([actorSystem = ActorContext().ActorSystem(), selfId, tierIdCopy, seqNo, tier](
                             const NThreading::TFuture<NKqp::TEvDescribeSecretsResponse::TDescription>& result) {
            actorSystem->Send(selfId, NActors::NewEvent<TEvPrivate::TEvSchemaSecretsResolved>(tierIdCopy, seqNo, tier, result.GetValue()));
        });
    }

    void RequestSchemaSecretsResolve(
        const NTiers::TExternalStorageId& tierId, NTiers::TTierConfig tier, TVector<TString> secretNames) {
        auto& state = SchemaSecretsResolveByTier[tierId];
        state.LatestSeqNo = ++NextSchemaSecretsSeqNo;
        state.PendingConfig = std::move(tier);
        state.SecretNames = std::move(secretNames);
        if (state.InFlight) {
            YDB_LOG_DEBUG("",
                {"component", "tiers_manager"},
                {"event", "schema_secrets_resolve_coalesced"},
                {"object", tierId.GetConfigPath()},
                {"seqNo", state.LatestSeqNo},
                {"inFlightSeqNo", state.InFlightSeqNo});
            return;
        }
        StartSchemaSecretsResolve(tierId);
    }

    STATEFN(StateMain) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NMetadata::NProvider::TEvRefreshSubscriberData, Handle);
            hFunc(NActors::TEvents::TEvPoison, Handle);
            hFunc(NTiers::TEvNotifySchemeObjectUpdated, Handle);
            hFunc(NTiers::TEvNotifySchemeObjectDeleted, Handle);
            hFunc(NTiers::TEvSchemeObjectResolutionFailed, Handle);
            hFunc(NTiers::TEvWatchSchemeObject, Handle);
            hFunc(TEvPrivate::TEvSchemaSecretsResolved, Handle);
            default:
                break;
        }
    }

    void Handle(NMetadata::NProvider::TEvRefreshSubscriberData::TPtr& ev) {
        auto snapshot = ev->Get()->GetSnapshot();
        if (auto secrets = std::dynamic_pointer_cast<NMetadata::NSecret::TSnapshot>(snapshot)) {
            YDB_LOG_DEBUG("",
                {"event", "TEvRefreshSubscriberData"},
                {"snapshot", "secrets"});
            Owner->UpdateSecretsSnapshot(secrets);
        } else {
            YDB_LOG_VERIFY(false);
        }
    }

    void Handle(NActors::TEvents::TEvPoison::TPtr& /*ev*/) {
        Send(GetExternalDataActorId(), NActors::NewEvent<NMetadata::NProvider::TEvUnsubscribeExternal>(SecretsFetcher));
        PassAway();
    }

    void Handle(NTiers::TEvNotifySchemeObjectUpdated::TPtr& ev) {
        YDB_LOG_DEBUG("",
            {"component", "tiering_manager"},
            {"event", "object_updated"},
            {"path", ev->Get()->GetObjectPath()});
        const NTiers::TExternalStorageId tierId(ev->Get()->GetObjectPath());
        const auto& description = ev->Get()->GetDescription();
        if (description.GetSelf().GetPathType() == NKikimrSchemeOp::EPathTypeExternalDataSource) {
            NTiers::TTierConfig tier;
            if (HasAppData() && AppDataVerified().ColumnShardConfig.HasS3Client()) {
                tier = NTiers::TTierConfig(AppDataVerified().ColumnShardConfig.GetS3Client());
            }

            if (const auto status = tier.DeserializeFromProto(description.GetExternalDataSourceDescription()); status.IsFail()) {
                YDB_LOG_WARN("",
                    {"event", "fetched_invalid_tier_settings"},
                    {"error", status.GetErrorMessage()});
                DropSchemaSecretsResolveState(tierId);
                ResetRetryState(tierId);
                Owner->UpdateTierConfig(std::nullopt, tierId);
                return;
            }

            const auto& auth = description.GetExternalDataSourceDescription().GetAuth();
            if (auth.identity_case() == NKikimrSchemeOp::TAuth::kAws) {
                const auto& aws = auth.GetAws();
                TVector<TString> schemaSecretNames = {
                    aws.GetAwsAccessKeyIdSecretName(),
                    aws.GetAwsSecretAccessKeySecretName()
                };

                if (NSecret::UseSchemaSecrets(AppDataVerified().FeatureFlags, schemaSecretNames)) {
                    RequestSchemaSecretsResolve(tierId, std::move(tier), std::move(schemaSecretNames));
                    return;
                }
            } else {
                YDB_LOG_WARN("",
                    {"event", "unsupported_auth_for_tiering"},
                    {"path", tierId.GetConfigPath()},
                    {"identityCase", static_cast<int>(auth.identity_case())});
            }

            DropSchemaSecretsResolveState(tierId);
            ResetRetryState(tierId);
            Owner->UpdateTierConfig(tier, tierId);
        } else {
            YDB_LOG_WARN("",
                {"error", "invalid_object_type"},
                {"type", static_cast<ui64>(description.GetSelf().GetPathType())},
                {"path", tierId.GetConfigPath()});
            DropSchemaSecretsResolveState(tierId);
            ResetRetryState(tierId);
            Owner->UpdateTierConfig(std::nullopt, tierId);
        }
    }

    void Handle(TEvPrivate::TEvSchemaSecretsResolved::TPtr& ev) {
        const auto& event = *ev->Get();
        auto* state = SchemaSecretsResolveByTier.FindPtr(event.TierId);
        if (!state || !state->InFlight || event.SeqNo != state->InFlightSeqNo) {
            YDB_LOG_DEBUG("",
                {"event", "stale_schema_secrets_resolved"},
                {"tier", event.TierId.GetConfigPath()},
                {"seqNo", event.SeqNo},
                {"latestSeqNo", state ? state->LatestSeqNo : 0},
                {"inFlightSeqNo", state ? state->InFlightSeqNo : 0});
            return;
        }
        state->InFlight = false;

        if (event.SeqNo != state->LatestSeqNo) {
            YDB_LOG_DEBUG("",
                {"event", "superseded_schema_secrets_resolved"},
                {"tier", event.TierId.GetConfigPath()},
                {"seqNo", event.SeqNo},
                {"latestSeqNo", state->LatestSeqNo});
            StartSchemaSecretsResolve(event.TierId);
            return;
        }

        if (event.Description.Status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR("",
                {"event", "cannot_read_schema_secrets"},
                {"tier", event.TierId.GetConfigPath()},
                {"status", Ydb::StatusIds::StatusCode_Name(event.Description.Status)},
                {"reason", event.Description.Issues.ToOneLineString()});
            OnSchemaSecretsResolutionFailed(event.TierId, GetRetryErrorClass(event.Description.Status));
            return;
        }

        if (event.Description.SecretValues.size() != 2) {
            YDB_LOG_ERROR("",
                {"event", "cannot_read_schema_secrets"},
                {"tier", event.TierId.GetConfigPath()},
                {"reason", TStringBuilder() << "expected 2 secrets, got " << event.Description.SecretValues.size()});
            OnSchemaSecretsResolutionFailed(event.TierId, ERetryErrorClass::LongRetry);
            return;
        }

        ResetRetryState(event.TierId);
        Owner->UpdateTierConfig(
            event.TierConfig.BuildWithPatchedSecrets(
                event.Description.SecretValues[0],
                event.Description.SecretValues[1]),
            event.TierId);
    }

    void Handle(NTiers::TEvNotifySchemeObjectDeleted::TPtr& ev) {
        YDB_LOG_DEBUG("",
            {"component", "tiering_manager"},
            {"event", "object_deleted"},
            {"name", ev->Get()->GetObjectPath()});
        DropSchemaSecretsResolveState(ev->Get()->GetObjectPath());
        ResetRetryState(ev->Get()->GetObjectPath());
        Owner->UpdateTierConfig(std::nullopt, ev->Get()->GetObjectPath());
    }

    void Handle(NTiers::TEvSchemeObjectResolutionFailed::TPtr& ev) {
        const TString objectPath = ev->Get()->GetObjectPath();
        YDB_LOG_WARN("",
            {"event", "object_resolution_failed"},
            {"path", objectPath},
            {"reason", static_cast<ui64>(ev->Get()->GetReason())});
        switch (ev->Get()->GetReason()) {
            case NTiers::TEvSchemeObjectResolutionFailed::NOT_FOUND:
                DropSchemaSecretsResolveState(objectPath);
                Owner->UpdateTierConfig(std::nullopt, objectPath);
                break;
            case NTiers::TEvSchemeObjectResolutionFailed::LOOKUP_ERROR:
                break;
        }
        RetryTierRequest(objectPath, GetRetryErrorClass(ev->Get()->GetReason()));
    }

    void Handle(NTiers::TEvWatchSchemeObject::TPtr& ev) {
        Send(TiersFetcher, ev->Release());
    }

public:
    TActor(std::shared_ptr<TTiersManager> owner)
        : Owner(owner)
        , RetryPolicy(IRetryPolicy::GetExponentialBackoffPolicy(
              [](const ERetryErrorClass errorClass) {
                  return errorClass;
              }, TDuration::MilliSeconds(10), TDuration::Seconds(29), TDuration::Seconds(30), 10000))
        , SecretsFetcher(std::make_shared<NMetadata::NSecret::TSnapshotsFetcher>())
    {
    }

    void Bootstrap() {
        YDB_LOG_INFO("",
            {"event", "start_subscribing_metadata"});
        TiersFetcher = Register(new TSchemeObjectWatcher(SelfId()));
        Send(GetExternalDataActorId(), NActors::NewEvent<NMetadata::NProvider::TEvSubscribeExternal>(SecretsFetcher));
        Become(&TThis::StateMain);
    }

    ~TActor() {
        Owner->Stop(false);
    }
};

namespace NTiers {

TManager& TManager::Restart(const TTierConfig& config, std::shared_ptr<NMetadata::NSecret::TSnapshot> secrets) {
    YDB_LOG_DEBUG("Restarting tier",
        {"tierId", TierId},
        {"tabletId", TabletId});
    Stop();
    Start(config, secrets);
    return *this;
}

bool TManager::Stop() {
    S3Settings.reset();
    YDB_LOG_DEBUG("Stopped tier",
        {"tierId", TierId},
        {"tabletId", TabletId});
    return true;
}

bool TManager::Start(const TTierConfig& config, std::shared_ptr<NMetadata::NSecret::TSnapshot> secrets) {
    YDB_LOG_VERIFY(!S3Settings,
        {"tier", TierId},
        {"event", "already started"});
    auto patchedConfig = config.GetPatchedConfig(secrets);
    if (patchedConfig.IsFail()) {
        YDB_LOG_ERROR("",
            {"error", "cannot_read_secrets"},
            {"reason", patchedConfig.GetErrorMessage()});
        return false;
    }
    S3Settings = patchedConfig.DetachResult();
    YDB_LOG_DEBUG("Started tier",
        {"tierId", TierId},
        {"tabletId", TabletId});
    return true;
}

TManager::TManager(const ui64 tabletId, const NActors::TActorId& tabletActorId, const TExternalStorageId& tierName)
    : TabletId(tabletId)
    , TabletActorId(tabletActorId)
    , TierId(tierName) {
}

NArrow::NSerialization::TSerializerContainer ConvertCompression(const NKikimrSchemeOp::TCompressionOptions& compressionProto) {
    NArrow::NSerialization::TSerializerContainer container;
    container.DeserializeFromProto(compressionProto).Validate();
    return container;
}

NArrow::NSerialization::TSerializerContainer ConvertCompression(const NKikimrSchemeOp::TOlapColumn::TSerializer& serializerProto) {
    NArrow::NSerialization::TSerializerContainer container;
    YDB_LOG_VERIFY(container.DeserializeFromProto(serializerProto));
    return container;
}
}

void TTiersManager::OnConfigsUpdated(bool notifyShard) {
    for (auto& [tierId, manager] : Managers) {
        auto* findTier = Tiers.FindPtr(tierId);
        YDB_LOG_VERIFY(findTier,
            {"id", tierId});
        if (Secrets && findTier->HasConfig()) {
            if (manager.IsReady()) {
                manager.Restart(findTier->GetConfigVerified(), Secrets);
            } else {
                manager.Start(findTier->GetConfigVerified(), Secrets);
            }
        } else {
            YDB_LOG_DEBUG("",
                {"event", "skip_tier_manager_reloading"},
                {"tier", tierId},
                {"hasSecrets", !!Secrets},
                {"foundTierConfig", !!findTier});
        }
    }

    if (notifyShard && ShardCallback && TlsActivationContext) {
        ShardCallback(TActivationContext::AsActorContext());
    }

    YDB_LOG_DEBUG("",
        {"event", "configs_updated"},
        {"configs", DebugString()});
}

void TTiersManager::RegisterTierManager(const NTiers::TExternalStorageId& tierId, std::optional<NTiers::TTierConfig> config) {
    auto emplaced = Managers.emplace(tierId, NTiers::TManager(TabletId, TabletActorId, tierId));
    YDB_LOG_VERIFY(emplaced.second);

    if (Secrets && config) {
        emplaced.first->second.Start(*config, Secrets);
    } else {
        YDB_LOG_DEBUG("",
            {"event", "skip_tier_manager_start"},
            {"tier", tierId},
            {"hasSecrets", !!Secrets},
            {"tierConfig", !!config});
    }
}

void TTiersManager::UnregisterTierManager(const NTiers::TExternalStorageId& tierId) {
    auto findManager = Managers.find(tierId);
    YDB_LOG_VERIFY(findManager != Managers.end());
    findManager->second.Stop();
    Managers.erase(findManager);
}

TTiersManager& TTiersManager::Start(std::shared_ptr<TTiersManager> ownerPtr) {
    Y_ABORT_UNLESS(!Actor);
    Actor = new TTiersManager::TActor(ownerPtr);
    TActivationContext::AsActorContext().RegisterWithSameMailbox(Actor);
    return *this;
}

TTiersManager& TTiersManager::Stop(const bool needStopActor) {
    if (!Actor) {
        return *this;
    }
    if (TlsActivationContext && needStopActor) {
        TActivationContext::AsActorContext().Send(Actor->SelfId(), new NActors::TEvents::TEvPoison);
    }
    Actor = nullptr;
    for (auto&& i : Managers) {
        i.second.Stop();
    }
    return *this;
}

const NTiers::TManager* TTiersManager::GetManagerOptional(const NTiers::TExternalStorageId& tierId) const {
    auto it = Managers.find(tierId);
    if (it != Managers.end()) {
        return &it->second;
    } else {
        return nullptr;
    }
}

void TTiersManager::ActivateTiers(const THashSet<NTiers::TExternalStorageId>& usedTiers, const bool resubscribeToConfig) {
    YDB_LOG_VERIFY(Actor,
        {"error", "tiers_manager_is_not_started"});
    for (const NTiers::TExternalStorageId& tierId : usedTiers) {
        auto findTier = Tiers.find(tierId);
        const bool newTier = (findTier == Tiers.end());
        if (findTier == Tiers.end()) {
            findTier = Tiers.emplace(tierId, TTierGuard(tierId, this)).first;
        }
        if (newTier || (findTier->second.GetState() != TTiersManager::ETierState::AVAILABLE && resubscribeToConfig)) {
            const auto& actorContext = NActors::TActivationContext::AsActorContext();
            YDB_LOG_VERIFY(&actorContext,
                {"error", "no_actor_context"});
            actorContext.Send(Actor->SelfId(), NActors::NewEvent<NTiers::TEvWatchSchemeObject>(std::vector<TString>{ tierId.GetConfigPath() }));
        }
    }
    OnConfigsUpdated(false);
}

void TTiersManager::UpdateSecretsSnapshot(std::shared_ptr<NMetadata::NSecret::TSnapshot> secrets) {
    YDB_LOG_INFO("",
        {"event", "update_secrets"},
        {"tablet", TabletId});
    YDB_LOG_VERIFY(secrets);
    Secrets = secrets;
    OnConfigsUpdated();
}

void TTiersManager::UpdateTierConfig(
    std::optional<NTiers::TTierConfig> config, const NTiers::TExternalStorageId& tierId, const bool notifyShard) {
    YDB_LOG_INFO("",
        {"event", "update_tier_config"},
        {"name", tierId},
        {"tablet", TabletId},
        {"hasConfig", !!config});
    bool found = false;
    for (auto&& [id, tier] : Tiers) {
        if (id.GetConfigPath() != tierId.GetConfigPath()) {
            continue;
        }

        found = true;
        if (config) {
            tier.UpsertConfig(*config);
        } else {
            tier.ResetConfig();
        }
    }

    YDB_LOG_VERIFY(found,
        {"tier", tierId});
    OnConfigsUpdated(notifyShard);
}

ui64 TTiersManager::GetAwaitedConfigsCount() const {
    ui64 count = 0;
    for (const auto& [id, tier] : Tiers) {
        if (tier.GetState() == ETierState::REQUESTED) {
            ++count;
        }
    }
    return count;
}

TActorId TTiersManager::GetActorId() const {
    if (Actor) {
        return Actor->SelfId();
    } else {
        return {};
    }
}

TString TTiersManager::DebugString() {
    TStringBuilder sb;
    sb << "TIERS=";
    for (const auto& [id, tier] : Tiers) {
        sb << "{";
        sb << "id=" << id << ";";
        sb << "has_config=" << tier.HasConfig();
        sb << "}";
    }
    sb << ";SECRETS=";
    if (Secrets) {
        sb << "{";
        for (const auto& [name, config] : Secrets->GetSecrets()) {
            sb << name.SerializeToString() << ";";
        }
        sb << "}";
    }
    return sb;
}
}
