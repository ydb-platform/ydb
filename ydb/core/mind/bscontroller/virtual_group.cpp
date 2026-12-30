#include "impl.h"
#include "config.h"
#include "group_geometry_info.h"

#include <ydb/core/base/hive.h>
#include <ydb/core/blob_depot/config.h>
#include <ydb/core/blob_depot/s3_route.h>
#include <ydb/core/blob_depot/types.h>
#include <ydb/core/blob_depot/events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <google/protobuf/field_mask.pb.h>
#include <google/protobuf/util/field_mask_util.h>
#include <google/protobuf/util/message_differencer.h>
#include <util/generic/guid.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_CONTROLLER

namespace NKikimr::NBsController {

    namespace {
        TString MakeBackupDepotName(ui32 proxyGroupId, TBridgePileId pileId, const TGUID& incarnation) {
            return TStringBuilder() << "bridge/" << proxyGroupId << '/' << pileId.GetPileIndex() << '/' << incarnation.AsGuidString();
        }

        using TS3Backend = NKikimrBlobDepot::TS3BackendSettings;
        using TS3Update = NKikimrBlobStorage::TBlobDepotS3Update;
        using google::protobuf::util::FieldMaskUtil;
        using google::protobuf::util::MessageDifferencer;

        const google::protobuf::FieldMask& S3RouteFields() {
            static const auto mask = [] {
                google::protobuf::FieldMask result;
                FieldMaskUtil::FromString("Settings.Endpoint,Settings.Scheme,Settings.Region,Settings.UseVirtualAddressing,"
                    "Settings.ProxyHost,Settings.ProxyPort,Settings.ProxyScheme,BalancerHost,BalancerProxyScheme,BalancerProxyPort",
                    &result);
                return result;
            }();
            return mask;
        }

        void ValidateS3Update(const TS3Update& update) {
            if (!update.HasCredentials() && !update.HasRoute()) {
                throw TExError() << "Provide S3 credentials, a route, or both";
            }
            if (update.HasCredentials() && (update.GetCredentials().GetAccessKey().empty() ||
                    update.GetCredentials().GetSecretKey().empty())) {
                throw TExError() << "Both S3 credential fields are required";
            }
            if (update.HasRoute()) {
                TS3Backend selected;
                FieldMaskUtil::MergeMessageTo(update.GetRoute(), S3RouteFields(), {}, &selected);
                if (!update.GetRoute().HasSettings()) {
                    selected.ClearSettings();
                }
                if (!MessageDifferencer::Equals(selected, update.GetRoute())) {
                    throw TExError() << "The S3 route may only contain endpoint, region, addressing, proxy and balancer route settings";
                }
            }
        }

        void ApplyS3Update(TS3Backend& backend, const TS3Update& update) {
            if (update.HasRoute()) {
                FieldMaskUtil::MergeMessageTo(update.GetRoute(), S3RouteFields(), {}, &backend);
            }
            if (update.HasCredentials()) {
                auto* settings = backend.MutableSettings();
                settings->ClearSecretableAccessKey();
                settings->ClearSecretableSecretKey();
                settings->SetAccessKey(update.GetCredentials().GetAccessKey());
                settings->SetSecretKey(update.GetCredentials().GetSecretKey());
            }
        }

        void CheckS3RouteChange(const TS3Backend& previous, const TS3Backend& next, const TString& name, bool confirmed) {
            const auto& bucket = next.GetSettings().GetBucket();
            if (bucket.empty() || previous.GetSettings().GetBucket().empty()) {
                return;
            }
            if (previous.GetSettings().GetBucket() != bucket ||
                    NBlobDepot::MakeS3BasePath(previous.GetSettings(), name) != NBlobDepot::MakeS3BasePath(next.GetSettings(), name)) {
                throw TExError() << "Cannot change the S3 bucket or key prefix. To correct an unused destination, "
                    "clear S3 settings and retry after BlobDepot verifies it is empty. "
                    "Restore the original settings if S3 data, writes or cleanup remain";
            }
            if (!confirmed && !MessageDifferencer::Equals(NBlobDepot::GetS3Route(previous), NBlobDepot::GetS3Route(next))) {
                throw TExError() << "Changing the configured S3 route requires ConfirmS3RouteChange to confirm that "
                    "the new route accesses the same objects, including in-flight writes";
            }
        }

        void SetS3BackendSettings(NKikimrBlobDepot::TBlobDepotConfig& config, const TS3Backend& next) {
            const auto& previous = config.GetS3BackendSettings();
            // Credential rotation must remain possible for depots with legacy cooling settings.
            if (previous.GetSettings().GetBucket() != next.GetSettings().GetBucket() ||
                    previous.HasAsyncMode() != next.HasAsyncMode() ||
                    !google::protobuf::util::MessageDifferencer::Equals(previous.GetAsyncMode(), next.GetAsyncMode())) {
                if (const auto error = NBlobDepot::ValidateDataCooling(next)) {
                    throw TExError() << *error;
                }
            }
            if (next.GetSettings().GetBucket().empty()) {
                if (config.HasS3BackendSettings()) {
                    auto& route = *config.MutableDetachedS3Route();
                    route = NBlobDepot::GetS3Route(previous);
                    route.MutableSettings()->SetBucket(previous.GetSettings().GetBucket());
                    route.MutableSettings()->SetObjectKeyPattern(previous.GetSettings().GetObjectKeyPattern());
                }
                config.ClearS3BackendSettings();
            } else {
                config.ClearDetachedS3Route();
                config.MutableS3BackendSettings()->CopyFrom(next);
            }
        }
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TAllocateVirtualGroup& cmd, TStatus& status) {
        if (!cmd.GetName()) {
            throw TExError() << "TAllocateVirtualGroup.Name must be set and be nonempty";
        } else if (cmd.GetHiveDesignatorCase() == NKikimrBlobStorage::TAllocateVirtualGroup::HIVEDESIGNATOR_NOT_SET) {
            throw TExError() << "TAllocateVirtualGroup.HiveId/Database is not specified";
        }

        // make sure the operation is idempotent
        struct TExFound { TGroupId id; };
        try {
            Groups.ForEach([&](TGroupId key, const TGroupInfo& value) {
                if (value.VirtualGroupName == cmd.GetName()) {
                    throw TExFound{key};
                }
            });
        } catch (const TExFound& ex) {
            status.AddGroupId(ex.id.GetRawId());
            status.SetAlready(true);
            return;
        }

        // determine storage pool that will contain newly created virtual group
        TBoxStoragePoolId storagePoolId;
        const auto& pools = StoragePools.Get();
        switch (cmd.GetStoragePoolCase()) {
            case NKikimrBlobStorage::TAllocateVirtualGroup::kStoragePoolName: {
                ui32 found = 0;
                for (const auto& [id, info] : pools) {
                    if (info.Name == cmd.GetStoragePoolName()) {
                        storagePoolId = id;
                        ++found;
                    }
                }
                if (!found) {
                    throw TExError() << "storage pool is not found";
                } else if (found > 1) {
                    throw TExError() << "ambigous storage pool name";
                }
                break;
            }

            case NKikimrBlobStorage::TAllocateVirtualGroup::kStoragePoolId: {
                const auto& x = cmd.GetStoragePoolId();
                storagePoolId = {x.GetBoxId(), x.GetStoragePoolId()};
                if (!pools.contains(storagePoolId)) {
                    throw TExError() << "storage pool is not found" << TErrorParams::BoxId(std::get<0>(storagePoolId))
                        << TErrorParams::StoragePoolId(std::get<1>(storagePoolId));
                }
                break;
            }

            case NKikimrBlobStorage::TAllocateVirtualGroup::STORAGEPOOL_NOT_SET:
                throw TExError() << "StoragePool must be specified in one of allowed ways";
        }

        status.AddGroupId(CreateVirtualGroup(cmd, storagePoolId, {}, {}, 0).GetRawId());
    }

    void TBlobStorageController::TConfigState::ValidateBackupPileInfrastructure(const TBridgeInfo::TPile& pile) const {
#if defined(_win_) || defined(KIKIMR_DISABLE_S3_OPS)
        throw TExError() << "backup piles require BlobDepot S3 support";
#endif
        if (pile.Backup.GetS3().HasAsyncMode() && !AppData()->FeatureFlags.GetEnableBlobDepotDataCooling()) {
            throw TExError() << "backup pile with asynchronous S3 export requires EnableBlobDepotDataCooling";
        }
        // Validate even an empty cluster against the longest depot name this pile can allocate.
        const TString largestName = MakeBackupDepotName(Max<ui32>(), pile.BridgePileId,
            TGUID{{Max<ui32>(), Max<ui32>(), Max<ui32>(), Max<ui32>()}});
        const NBlobDepot::TS3Locator largestLocator{.Generation = Max<ui32>(), .KeyId = Max<ui64>()};
        const TString prefix = NBlobDepot::MakeS3BasePath(pile.Backup.GetS3().GetSettings(), largestName);
        if (largestLocator.MakeObjectName(prefix).size() > 1024) {
            throw TExError() << "S3 object keys including the depot namespace and locator must fit in 1024 bytes";
        }
        if (!AppData()->DomainsInfo->GetHive() || AppData()->DomainsInfo->GetHive() == TDomainsInfo::BadTabletId) {
            throw TExError() << "backup pile requires a root Hive";
        }
        THashSet<TString> pools;
        for (const auto& [id, pool] : StoragePools.Get()) {
            if (pool.BackupPileName && *pool.BackupPileName == pile.Name && pool.NumGroups) {
                pools.insert(pool.Name);
            }
        }
        for (const auto& profile : pile.Backup.GetChannelProfiles()) {
            if (!pools.contains(profile.GetStoragePoolName())) {
                throw TExError() << "backup pile requires dedicated infrastructure pool " << profile.GetStoragePoolName()
                    << " with nonzero group count";
            }
        }
        const auto* row = FindBackupPileS3Settings(pile, BackupPileS3Settings.Get());
        if (!row || !row->GetUpdate().HasCredentials()) {
            throw TExError() << "install S3 credentials for backup pile '" << pile.Name << "' before provisioning";
        }
    }

    TGroupId TBlobStorageController::TConfigState::CreateVirtualGroup(const NKikimrBlobStorage::TAllocateVirtualGroup& cmd,
            TBoxStoragePoolId storagePoolId, TBridgePileId pileId, std::optional<TGroupId> bridgeProxyId, ui32 groupSize) {
        // allocate group identifier
        auto& nextGroupId = NextVirtualGroupId.Unshare();
        TGroupID groupId(EGroupConfigurationType::Virtual, 1, nextGroupId.GetRawId());
        ++nextGroupId;

        const auto& pool = StoragePools.Get().at(storagePoolId);
        if (pool.DDisk) {
            throw TExError() << "can't invoke AllocateVirtualGroup against DDisk pool";
        } else if (pool.BackupPileName) {
            throw TExError() << "cannot allocate a virtual group in a backup infrastructure pool";
        }

        // create entry in group table
        auto *group = Groups.ConstructInplaceNewEntry(TGroupId::FromValue(groupId.GetRaw()), TGroupId::FromValue(groupId.GetRaw()), pileId ? 1u : 0u, 0u,
            TBlobStorageGroupType::ErasureNone, 0u, NKikimrBlobStorage::TVDiskKind::Default,
            pool.EncryptionMode.GetOrElse(TBlobStorageGroupInfo::EEM_NONE), TBlobStorageGroupInfo::ELCP_INITIAL,
            TString(), TString(), pileId ? groupId.GetRaw() : 0u, 0u, false, false, groupSize, pileId, storagePoolId,
            0u, 0u, 0u, false);

        // bind group to storage pool
        if (pileId) {
            group->BridgeProxyGroupId = bridgeProxyId;
        } else {
            group->VirtualGroupName = cmd.GetName();
            ++StoragePools.Unshare().at(storagePoolId).NumGroups;
        }
        StoragePoolGroups.Unshare().emplace(storagePoolId, group->ID);

        auto& index = IndexGroupSpeciesToGroup.Unshare();
        index[group->GetGroupSpecies()].push_back(group->ID);

        group->VirtualGroupState = NKikimrBlobStorage::EVirtualGroupState::NEW;
        group->HiveId = cmd.HasHiveId() ? MakeMaybe(cmd.GetHiveId()) : Nothing();
        group->Database = cmd.HasDatabase() ? MakeMaybe(cmd.GetDatabase()) : Nothing();
        group->NeedAlter = true;

        if (cmd.GetBlobDepotId()) {
            group->VirtualGroupState = NKikimrBlobStorage::EVirtualGroupState::WORKING;
            group->BlobDepotId = cmd.GetBlobDepotId();
            group->SeenOperational = true;
        }

        GroupFailureModelChanged.insert(group->ID);
        group->CalculateGroupStatus();
        group->CalculateLayoutStatus(&Self, {});

        NKikimrBlobDepot::TBlobDepotConfig config;
        config.SetVirtualGroupId(group->ID.GetRawId());
        if (pileId) {
            config.SetBridgeGroupGeneration(group->Generation);
            group->BackupDesiredRevision = GetBackupConfigRevision(*BridgeInfo->GetPile(pileId), BackupPileS3Settings.Get());
            config.SetBackupConfigRevision(*group->BackupDesiredRevision);
            // Reprovisioning the same bridge member must start with a fresh S3 prefix.
            config.SetName(MakeBackupDepotName(bridgeProxyId->GetRawId(), pileId, TGUID::Create()));
        } else {
            config.SetName(cmd.GetName());
        }
        config.MutableChannelProfiles()->CopyFrom(cmd.GetChannelProfiles());
        if (cmd.HasS3BackendSettings()) {
            SetS3BackendSettings(config, cmd.GetS3BackendSettings());
        }

        const bool success = config.SerializeToString(&group->BlobDepotConfig.ConstructInPlace());
        Y_ABORT_UNLESS(success);

        return group->ID;
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TDecommitGroups& cmd, TStatus& /*status*/) {
        if (!cmd.HasDatabase()) {
            throw TExError() << "TDecommitGroups.Database is not specified, but it is mandatory";
        }

        for (const ui32 groupId : cmd.GetGroupIds()) {
            TGroupInfo *group = Groups.FindForUpdate(TGroupId::FromValue(groupId));
            if (!group) {
                throw TExGroupNotFound(groupId);
            } else if (group->DecommitStatus != NKikimrBlobStorage::TGroupDecommitStatus::NONE) {
                if (group->Database != cmd.GetDatabase()) {
                    throw TExError() << "different database specified for decommitting group" << TErrorParams::GroupId(groupId);
                }
                // group is already being decommitted -- make this operation idempotent
                continue;
            } else if (StoragePools.Get().at(group->StoragePoolId).BackupPileName) {
                throw TExError() << "cannot decommit backup infrastructure groups";
            } else if (group->VirtualGroupState) {
                throw TExError() << "group is already virtual" << TErrorParams::GroupId(groupId);
            } else if (group->IsBridgePileOnly()) {
                // bridged group is decommitted as a whole through its bridge proxy group, single piles are not
                throw TExError() << "can't decommit a pile of bridged group, decommit its bridge proxy group instead"
                    << TErrorParams::GroupId(groupId);
            } else if (group->BridgeGroupInfo && Self.IsBeingRolledBack()) {
                // the group has to stay the inline pile with all its data until it is made ordinary one
                throw TExError() << "bridged group can't be decommitted while the cluster is being rolled back"
                    << TErrorParams::GroupId(groupId);
            }

            group->DecommitStatus = NKikimrBlobStorage::TGroupDecommitStatus::PENDING;
            group->VirtualGroupState = NKikimrBlobStorage::EVirtualGroupState::NEW;
            group->Database = cmd.GetDatabase();
            group->NeedAlter = true;
            GroupFailureModelChanged.insert(group->ID);
            group->CalculateGroupStatus();

            NKikimrBlobDepot::TBlobDepotConfig config;
            config.SetVirtualGroupId(groupId);
            config.SetIsDecommittingGroup(true);
            if (AppData()->FeatureFlags.GetEnableGroupRecommission()) {
                config.SetRequireDecommitIdentity(true);
            }

            auto *profiles = config.MutableChannelProfiles();
            profiles->CopyFrom(cmd.GetChannelProfiles());
            if (profiles->empty()) {
                const auto& sp = StoragePools.Get();
                const auto it = sp.find(group->StoragePoolId);
                if (it == sp.end()) {
                    throw TExError() << "no storage pool found" << TErrorParams::GroupId(groupId)
                        << TErrorParams::BoxId(std::get<0>(group->StoragePoolId))
                        << TErrorParams::StoragePoolId(std::get<1>(group->StoragePoolId));
                }
                const TString& storagePoolName = it->second.Name;

                bool found = false;
                for (const auto& [_, pool] : sp) {
                    if (pool.Name == storagePoolName) {
                        if (found) {
                            throw TExError() << "ambiguous storage pool name"
                                << TErrorParams::StoragePoolName(pool.Name);
                        } else {
                            found = true;
                        }
                    }
                }

                ui32 numPhysicalGroups = 0;
                const auto& storagePoolGroups = StoragePoolGroups.Get();
                for (auto it = storagePoolGroups.lower_bound({group->StoragePoolId, Min<TGroupId>()});
                        it != storagePoolGroups.end() && it->first == group->StoragePoolId; ++it) {
                    if (const TGroupInfo *poolGroup = Groups.Find(it->second)) {
                        // piles of bridged groups are not visible on their own, data goes to their proxy groups
                        numPhysicalGroups += poolGroup->IsPhysicalGroup() && !poolGroup->IsBridgePileOnly();
                    } else {
                        throw TExGroupNotFound(it->second.GetRawId())
                            << TErrorParams::BoxId(std::get<0>(group->StoragePoolId))
                            << TErrorParams::StoragePoolId(std::get<1>(group->StoragePoolId));
                    }
                }
                if (!numPhysicalGroups) {
                    throw TExError() << "no physical groups for decommission"
                        << TErrorParams::BoxId(std::get<0>(group->StoragePoolId))
                        << TErrorParams::StoragePoolId(std::get<1>(group->StoragePoolId));
                }

                auto *sys = profiles->Add();
                sys->SetStoragePoolName(storagePoolName);
                sys->SetChannelKind(NKikimrBlobDepot::TChannelKind::System);
                sys->SetCount(2);
                auto *data = profiles->Add();
                data->SetStoragePoolName(storagePoolName);
                data->SetChannelKind(NKikimrBlobDepot::TChannelKind::Data);
                data->SetCount(Min<ui32>(250, numPhysicalGroups));
            }

            const bool success = config.SerializeToString(&group->BlobDepotConfig.ConstructInPlace());
            Y_ABORT_UNLESS(success);
        }
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TCancelVirtualGroup& cmd, TStatus& /*status*/) {
        const TGroupId groupId = TGroupId::FromProto(&cmd, &NKikimrBlobStorage::TCancelVirtualGroup::GetGroupId);
        TGroupInfo *group = Groups.FindForUpdate(groupId);
        if (!group) {
            throw TExGroupNotFound(groupId.GetRawId());
        } else if (group->IsBackupPileMember()) {
            throw TExError() << "backup pile members are managed through the pile configuration";
        } else if (!group->VirtualGroupState) {
            throw TExError() << "group is not virtual" << TErrorParams::GroupId(groupId.GetRawId());
        } else if (auto s = group->VirtualGroupState; s != NKikimrBlobStorage::EVirtualGroupState::NEW && s != NKikimrBlobStorage::EVirtualGroupState::CREATE_FAILED) {
            throw TExError() << "group is not in new/error state" << TErrorParams::GroupId(groupId.GetRawId());
        } else if (auto s = group->DecommitStatus; s != NKikimrBlobStorage::TGroupDecommitStatus::NONE && s != NKikimrBlobStorage::TGroupDecommitStatus::PENDING) {
            throw TExError() << "group decommit status is not NONE/PENDING" << TErrorParams::GroupId(groupId.GetRawId());
        } else {
            group->DecommitStatus = NKikimrBlobStorage::TGroupDecommitStatus::NONE;
            group->VirtualGroupState = NKikimrBlobStorage::EVirtualGroupState::DELETING;
            group->NeedAlter = true;
        }
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TReconfigureVirtualGroup& cmd,
            TStatus& /*status*/) {
        ReconfigureVirtualGroup(cmd.GetName(), cmd.GetConfirmS3RouteChange(),
            cmd.HasS3BackendSettings() ? &cmd.GetS3BackendSettings() : nullptr, nullptr);
    }

    void TBlobStorageController::TConfigState::ReconfigureVirtualGroup(const TString& name, bool confirmRouteChange,
            const TS3Backend* replacement, const TS3Update* update) {
        if (!name) {
            throw TExError() << "TReconfigureVirtualGroup.Name must be set and be nonempty";
        }

        std::optional<TGroupId> groupId;
        Groups.ForEach([&](TGroupId key, const TGroupInfo& value) {
            if (value.VirtualGroupName == name) {
                if (groupId) {
                    throw TExError() << "Duplicate virtual group name";
                }
                groupId.emplace(key);
            }
        });
        if (!groupId) {
            throw TExError() << "Virtual group not found by designated name";
        }

        TGroupInfo *group = Groups.FindForUpdate(*groupId);
        if (!group->BlobDepotConfig) {
            Y_DEBUG_ABORT(); // this should never happen
            throw TExError() << "Virtual group does not contain BlobDepotConfig";
        }

        // parse current config
        NKikimrBlobDepot::TBlobDepotConfig config;
        bool success = config.ParseFromString(*group->BlobDepotConfig);
        if (!success) {
            Y_DEBUG_ABORT();
            throw TExError() << "Failed to parse BlobDepotConfig";
        }

        const auto& previous = config.GetS3BackendSettings();
        TS3Backend patched;
        if (update) {
            if (!config.HasS3BackendSettings()) {
                throw TExError() << "Virtual group has no S3 backend";
            }
            patched = previous;
            ApplyS3Update(patched, *update);
            if (MessageDifferencer::Equals(patched, previous)) {
                return;
            }
            replacement = &patched;
        }
        if (replacement) {
            CheckS3RouteChange(config.HasS3BackendSettings() ? previous : config.GetDetachedS3Route(),
                *replacement, config.GetName(), confirmRouteChange);
            SetS3BackendSettings(config, *replacement);
        }

        // overwrite the config
        success = config.SerializeToString(&group->BlobDepotConfig.ConstructInPlace());
        Y_ABORT_UNLESS(success);

        // start altering machinery
        group->NeedAlter = true;
    }

    TS3Backend TBlobStorageController::TConfigState::GetBackupPileS3Backend(const TBridgeInfo::TPile& pile) const {
        auto backend = pile.Backup.GetS3();
        if (const auto* row = FindBackupPileS3Settings(pile, BackupPileS3Settings.Get())) {
            ApplyS3Update(backend, row->GetUpdate());
        }
        return backend;
    }

    void TBlobStorageController::TConfigState::UpdateBlobDepotS3(const NKikimrBlobStorage::TUpdateBlobDepotS3& cmd) {
        const auto& update = cmd.GetUpdate();
        ValidateS3Update(update);
        if (cmd.HasVirtualGroupName()) {
            return ReconfigureVirtualGroup(cmd.GetVirtualGroupName(), cmd.GetConfirmS3RouteChange(), nullptr, &update);
        }
        if (!cmd.HasBackupPileName()) {
            throw TExError() << "Specify a virtual group or a backup pile";
        }
        const auto* pile = BridgeInfo ? BridgeInfo->ResolvePile(cmd.GetBackupPileName()) : nullptr;
        if (!pile || pile->Type != NKikimrBridge::BACKUP || !pile->Backup.HasS3()) {
            throw TExError() << "Target is not an S3 backup pile";
        }
        if (!pile->BackupDefinitionGeneration) {
            throw TExError() << "Backup pile has no definition generation";
        }
        if (update.HasRoute()) {
            const auto previous = GetBackupPileS3Backend(*pile);
            auto next = previous;
            ApplyS3Update(next, update);
            CheckS3RouteChange(previous, next, {}, cmd.GetConfirmS3RouteChange());
        }

        // Each supplied part replaces that part in full. An omitted part retains the latest committed value.
        const auto* previous = FindBackupPileS3Settings(*pile, BackupPileS3Settings.Get());
        TS3Update desired = previous ? previous->GetUpdate() : TS3Update();
        if (update.HasCredentials()) {
            *desired.MutableCredentials() = update.GetCredentials();
        }
        if (update.HasRoute()) {
            *desired.MutableRoute() = update.GetRoute();
        }
        auto data = desired.SerializeAsString();
        if (!previous || previous->Settings != data) {
            BackupPileS3Settings.Unshare()[pile->Name] = {
                .DefinitionGeneration = pile->BackupDefinitionGeneration,
                .Revision = previous ? previous->Revision + 1 : 1,
                .Settings = std::move(data),
            };
        }
    }

    void TBlobStorageController::TConfigState::ExecuteStep(const NKikimrBlobStorage::TRecommissionGroups& cmd, TStatus& /*status*/) {
        for (const ui32 groupId : cmd.GetGroupIds()) {
            TGroupInfo *group = Groups.FindForUpdate(TGroupId::FromValue(groupId));
            if (!group) {
                throw TExGroupNotFound(groupId);
            }

            if (TGroupID(groupId).ConfigurationType() != EGroupConfigurationType::Dynamic) {
                // group can't be recommissioned, it could never have physical slots
                throw TExError() << "group is not dynamic one" << TErrorParams::GroupId(groupId);
            }

            if (cmd.GetCancel() && group->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::NONE) {
                throw TExError() << "group already physical" << TErrorParams::GroupId(groupId);
            }
            if (!group->VirtualGroupState) {
                continue; // recommissioning is not required -- group has no virtual part in it
            }

            using D = NKikimrBlobStorage::TGroupDecommitStatus;
            using V = NKikimrBlobStorage::EVirtualGroupState;
            if (group->DecommitStatus == D::NONE && group->VirtualGroupState == V::DELETING) {
                continue;
            }

            if (group->DecommitStatus == D::PENDING &&
                    (group->VirtualGroupState == V::NEW || group->VirtualGroupState == V::CREATE_FAILED)) {
                if (cmd.GetCancel()) {
                    throw TExError() << "group is being decommitted" << TErrorParams::GroupId(groupId);
                }
                // The new tablet has never served the group.
                group->DecommitStatus = D::NONE;
                group->VirtualGroupState = V::DELETING;
            } else {
                const auto& pool = StoragePools.Get().at(group->StoragePoolId);
                if (group->BridgeGroupInfo || (!cmd.GetCancel() && pool.BridgeMode)) {
                    throw TExError() << "recommissioning of groups in bridge mode is not supported"
                        << TErrorParams::GroupId(groupId);
                }
                if (group->VirtualGroupState != V::WORKING || !group->BlobDepotId ||
                        (group->DecommitStatus != D::DONE && group->DecommitStatus != D::RECOMMISSIONING)) {
                    throw TExError() << "group is not fully decommitted" << TErrorParams::GroupId(groupId);
                }

                NKikimrBlobDepot::TBlobDepotConfig config;
                if (!group->BlobDepotConfig || !config.ParseFromString(*group->BlobDepotConfig) ||
                        !config.GetIsDecommittingGroup() || config.GetTabletId() != *group->BlobDepotId ||
                        config.GetVirtualGroupId() != groupId) {
                    throw TExError() << "invalid BlobDepot binding" << TErrorParams::GroupId(groupId);
                }
                if (group->DecommitStatus == D::RECOMMISSIONING &&
                        (!config.GetRecommissionGeneration() || config.GetCancelRecommission() ||
                         config.GetPrepareRecommission() || !group->VDisksInGroup)) {
                    throw TExError() << "unknown recommission origin" << TErrorParams::GroupId(groupId);
                }

                if (cmd.GetCancel()) {
                    if (group->DecommitStatus == D::DONE && !config.GetPrepareRecommission()) {
                        continue;
                    }
                    // Only the fresh restore destination can be discarded. The depot still owns every write.
                    for (const TVSlotInfo *slot : group->VDisksInGroup) {
                        DestroyVSlot(slot->VSlotId);
                    }
                    group->VDisksInGroup.clear();
                    group->Topology = std::make_shared<TBlobStorageGroupInfo::TTopology>(group->Topology->GType, 0, 0, 0);
                    group->DecommitStatus = D::DONE;
                    group->CalculateGroupStatus();
                    config.ClearPrepareRecommission();
                    config.SetCancelRecommission(true);
                } else {
                    if (group->DecommitStatus == D::RECOMMISSIONING || config.GetPrepareRecommission()) {
                        continue;
                    }
                    if (!AppData()->FeatureFlags.GetEnableGroupRecommission()) {
                        throw TExError() << "group recommission is disabled";
                    }
                    if (group->NeedAlter.GetOrElse(false) || group->VDisksInGroup || group->DDisk) {
                        throw TExError() << "group is not ready for recommission" << TErrorParams::GroupId(groupId);
                    }
                    if (group->ErasureSpecies != pool.ErasureSpecies) {
                        throw TExError() << "group erasure differs from storage pool" << TErrorParams::GroupId(groupId);
                    }
                    config.ClearCancelRecommission();
                    config.SetPrepareRecommission(true);
                }
                config.SetRecommissionGeneration(group->Generation + 1);
                group->BlobDepotConfig = config.SerializeAsString();
                group->ErrorReason.Clear();
            }

            // update state with the agents
            group->NeedAlter = true;

            // spin generation to deliver decommissioning state change to proxies
            GroupContentChanged.insert(group->ID);
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    class TBlobStorageController::TVirtualGroupSetupMachine : public TActorBootstrapped<TVirtualGroupSetupMachine> {
        // a token to control lifetime within transactions
        struct TToken {};
        std::shared_ptr<TToken> Token = std::make_shared<TToken>();

        TBlobStorageController *Self;
        const TActorId ControllerId;
        const TGroupId GroupId;
        const bool Deleting = false;
        bool HiveDeleteAcknowledged = false;
        std::optional<ui32> LocalLeasesFenced; // generation of the decommitted group fenced (see NBridge::MaxLocalLease)
        ui32 PendingFences = 0;
        bool FenceFailed = false;

    private:
        class TTxUpdateGroup : public TTransactionBase<TBlobStorageController> {
            TVirtualGroupSetupMachine* const Machine;
            const TActorId MachineId;
            const TGroupId GroupId;
            const std::weak_ptr<TToken> Token;
            std::optional<TConfigState> State;
            const std::function<bool(TGroupInfo&, TConfigState&)> Callback;

        public:
            TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_UPDATE_GROUP; }

            TTxUpdateGroup(TVirtualGroupSetupMachine *machine, std::function<bool(TGroupInfo&, TConfigState&)>&& callback)
                : TTransactionBase(machine->Self)
                , Machine(machine)
                , MachineId(Machine->SelfId())
                , GroupId(Machine->GroupId)
                , Token(Machine->Token)
                , Callback(std::move(callback))
            {}

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                if (Token.expired()) {
                    return true; // actor is already dead
                }
                if (const TGroupInfo *group = Self->FindGroup(GroupId); !group || group->VirtualGroupSetupMachineId != MachineId) {
                    return true; // another machine is already running
                }
                State.emplace(*Self, Self->HostRecords, TActivationContext::Now(), TActivationContext::Monotonic());
                TGroupInfo *group = State->Groups.FindForUpdate(GroupId);
                Y_ABORT_UNLESS(group);
                TConfigTxFlags flags = TConfigTxFlags::SuppressAll();
                if (Callback(*group, *State)) {
                    if (State->Fit.GroupsToAllocate.contains(GroupId)) {
                        // This transaction adds only an empty destination. All its VDisks start unready.
                        flags = {.SuppressDisintegratedGroupsChecking = true};
                        try {
                            NKikimrBlobStorage::TConfigRequest request;
                            request.SetSettleOnlyOnOperationalDisks(true);
                            NKikimrBlobStorage::TConfigResponse::TStatus status;
                            Self->FitGroupsForUserConfig(*State, AppData()->DomainsInfo->GetDomain()->DomainUid,
                                request, {}, status, true);
                        } catch (const TExError& error) {
                            Self->RollbackConfigUpdate(State);
                            State.emplace(*Self, Self->HostRecords, TActivationContext::Now(), TActivationContext::Monotonic());
                            group = State->Groups.FindForUpdate(GroupId);
                            auto config = GetConfig(group);
                            config.ClearPrepareRecommission();
                            config.SetCancelRecommission(true);
                            config.SetRecommissionGeneration(group->Generation + 1);
                            group->BlobDepotConfig = config.SerializeAsString();
                            group->ErrorReason = TString(error.what());
                            State->GroupContentChanged.insert(GroupId);
                        }
                    }
                    group->CalculateGroupStatus();
                    group->CalculateLayoutStatus(Self, [&] {
                        const auto& pools = State->StoragePools.Get();
                        if (const auto it = pools.find(group->StoragePoolId); it != pools.end()) {
                            return TGroupGeometryInfo::FromStoragePool(group->Topology->GType,
                                State->GetStoragePoolForPile(group->StoragePoolId, group->BridgePileId));
                        }
                        Y_DEBUG_ABORT();
                        return TGroupGeometryInfo();
                    });
                } else {
                    State->DeleteExistingGroup(GroupId); // group is freed here
                }
                if (auto error = Self->ValidateAndCommitConfigUpdate(State, flags, txc)) {
                    YDB_LOG_ERROR("Failed to commit update",
                        {"marker", "BSCVG08"},
                        {"virtualGroupId", GroupId},
                        {"error", *error});
                }
                return true;
            }

            void Complete(const TActorContext&) override {
                if (State) {
                    State->ApplyConfigUpdates();
                }
                TActivationContext::Send(new IEventHandle(TEvents::TSystem::Bootstrap, 0, MachineId, {}, nullptr, 0));
            }
        };

        class TTxFinishHiveDeletion : public TTransactionBase<TBlobStorageController> {
            const TActorId MachineId;
            const TGroupId GroupId;

        public:
            explicit TTxFinishHiveDeletion(TVirtualGroupSetupMachine* machine)
                : TTransactionBase(machine->Self)
                , MachineId(machine->SelfId())
                , GroupId(machine->GroupId)
            {}

            TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_DELETE_BLOB_DEPOT; }

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                NIceDb::TNiceDb(txc.DB).Table<Schema::BlobDepotDeleteQueue>().Key(GroupId.GetRawId()).Delete();
                Self->BlobDepotDeleteQueue.erase(GroupId);
                return true;
            }

            void Complete(const TActorContext& ctx) override {
                ctx.Send(MachineId, new TEvents::TEvPoison);
            }
        };

    public:
        TVirtualGroupSetupMachine(TBlobStorageController *self, TGroupInfo& group)
            : Self(self)
            , ControllerId(Self->SelfId())
            , GroupId(group.ID)
        {}

        TVirtualGroupSetupMachine(TBlobStorageController *self, TGroupId groupId)
            : Self(self)
            , ControllerId(Self->SelfId())
            , GroupId(groupId)
            , Deleting(true)
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
            if (Expired()) { // BS_CONTROLLER is already dead
                return PassAway();
            }

            if (Deleting) {
                if (HiveDeleteAcknowledged) {
                    return;
                }
                const auto& info = Self->BlobDepotDeleteQueue.at(GroupId);
                if (info.HiveId && !HivePipeId) {
                    HiveDelete(*info.HiveId, info.BlobDepotId);
                } else if (!info.HiveId) {
                    OnHiveDeletionComplete();
                }
                return;
            }

            TGroupInfo *group = GetGroup();
            if (!group->VirtualGroupState) { // group was deleted or reset to non-decommitting during the last transaction
                return PassAway();
            }
            if (group->IsBackupPileMember() && !Self->CanRunBackupPileSetup(group->BridgePileId)) {
                return PassAway(); // BSC restarts setup when the pile can connect again
            }

            YDB_LOG_DEBUG("Bootstrap",
                {"marker", "BSCVG01"},
                {"groupId", GroupId},
                {"state", NKikimrBlobStorage::EVirtualGroupState_Name(*group->VirtualGroupState)},
                {"needAlter", group->NeedAlter});

            switch (*group->VirtualGroupState) {
                case NKikimrBlobStorage::EVirtualGroupState::NEW:
                    if (NeedsLocalLeaseFence(*group)) {
                        return FenceLocalLeases(*group);
                    }
                    HiveCreate(group);
                    break;

                case NKikimrBlobStorage::EVirtualGroupState::WORKING:
                    if (group->NeedAlter.GetOrElse(false)) {
                        if (group->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING) {
                            // The depot gets the target generation in any state of the target, as the disks may be waiting
                            // for the data only the depot can copy. Only a new close needs every slot ready.
                            if (RecommissionSealToken && !group->IsRecommissionTargetReady()) {
                                return; // resumed by VSlotReadyUpdate
                            }
                        }
                        return ConfigureBlobDepot();
                    }
                    [[fallthrough]];
                case NKikimrBlobStorage::EVirtualGroupState::CREATE_FAILED:
                    IssueNodeNotifications(group);
                    PassAway();
                    break;

                case NKikimrBlobStorage::EVirtualGroupState::DELETING:
                    if (!HivePipeId) {
                        HiveDelete(group);
                    }
                    break;

                default:
                    Y_ABORT();
            }
        }

        // parts of the decommitted bridged group stop getting tablet blocks, so local lease confirmations by them are
        // retired first, while the group still takes writes
        bool NeedsLocalLeaseFence(const TGroupInfo& group) const {
            return group.DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::PENDING && group.BridgeGroupInfo &&
                Self->StorageConfig && Self->StorageConfig->GetClusterStateDetails().HasLocalGetBlock() &&
                LocalLeasesFenced != group.Generation;
        }

        void FenceLocalLeases(const TGroupInfo& group) {
            if (PendingFences) {
                return;
            }
            FenceFailed = false;
            PendingFences = Self->SendLocalLeaseFence(SelfId(), group, group.Generation);
            if (!PendingFences) {
                LocalLeasesFenced = group.Generation;
                Bootstrap();
            }
        }

        void Handle(TEvBlobStorage::TEvBlockResult::TPtr ev) {
            Y_ABORT_UNLESS(PendingFences);
            FenceFailed |= ev->Get()->Status != NKikimrProto::OK;
            if (--PendingFences) {
                return;
            } else if (FenceFailed) {
                Schedule(TDuration::Seconds(1), NActors::NewEvent<TEvents::TEvBootstrap>());
            } else {
                LocalLeasesFenced = static_cast<ui32>(ev->Cookie);
                Bootstrap();
            }
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        static NKikimrBlobDepot::TBlobDepotConfig GetConfig(const TGroupInfo* group) {
            NKikimrBlobDepot::TBlobDepotConfig config;
            Y_ABORT_UNLESS(group->BlobDepotConfig && config.ParseFromString(*group->BlobDepotConfig));
            return config;
        }

        template<typename T>
        void UpdateBlobDepotConfig(T&& callback) {
            Self->Execute(std::make_unique<TTxUpdateGroup>(this, [callback](TGroupInfo& group, TConfigState&) {
                auto config = GetConfig(&group);
                callback(config);
                TString data;
                const bool success = config.SerializeToString(&data);
                Y_ABORT_UNLESS(success);
                group.BlobDepotConfig = data;
                return true;
            }));
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        TActorId HivePipeId;
        TActorId TenantHivePipeId;
        TActorId BlobDepotPipeId;
        ui64 ApplyConfigTxId = 0;
        ui64 RecommissionSealToken = 0;
        TString ConfigBeingApplied;
        ui64 RootHiveId = 0;
        bool TenantHiveInvalidated = false;
        bool TenantHiveInvalidateInProgress = false;
        bool IsDecommittingGroup = false;

        void HiveCreate(TGroupInfo *group) {
            auto config = GetConfig(group);
            IsDecommittingGroup = config.GetIsDecommittingGroup();

            if (config.HasTabletId()) {
                ConfigureBlobDepot();
            } else if (!group->HiveId) {
                HiveResolve(group);
            } else if (TenantHiveInvalidateInProgress && TenantHivePipeId) {
                // tenant hive storage pool invalidation still in progress, wait
            } else if (IsDecommittingGroup && config.HasTenantHiveId() && !TenantHiveInvalidated) {
                TenantHivePipeId = Register(NTabletPipe::CreateClient(SelfId(), config.GetTenantHiveId(),
                    NTabletPipe::TClientRetryPolicy::WithRetries()));
                HiveInvalidateGroups(TenantHivePipeId, group);
                TenantHiveInvalidateInProgress = true;
            } else if (!HivePipeId) {
                Y_ABORT_UNLESS(group->HiveId);
                HivePipeId = Register(NTabletPipe::CreateClient(SelfId(), *group->HiveId, NTabletPipe::TClientRetryPolicy::WithRetries()));
                if (IsDecommittingGroup) {
                    HiveInvalidateGroups(HivePipeId, group);
                }
            } else {
                HiveCreateTablet(group);
            }
        }

        void HiveResolve(TGroupInfo *group) {
            Y_ABORT_UNLESS(group->Database);
            Y_ABORT_UNLESS(!group->HiveId);
            const TString& database = *group->Database;
            TString domainPath;

            const auto& domainsInfo = AppData()->DomainsInfo;
            if (const auto& domain = domainsInfo->Domain) {
                domainPath = TStringBuilder() << '/' << domain->Name;
                if (database == domainPath || database.StartsWith(TStringBuilder() << domainPath << '/')) {
                    RootHiveId = domainsInfo->GetHive();
                    if (RootHiveId == TDomainsInfo::BadTabletId) {
                        return CreateFailed(TStringBuilder() << "failed to resolve Hive -- BadTabletId for Database# " << database);
                    }
                }
            }

            auto req = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
            req->DatabaseName = domainPath;

            auto& item = req->ResultSet.emplace_back();
            item.Path = NKikimr::SplitPath(database);
            item.RedirectRequired = false;
            item.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
            Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(req));
        }

        void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr ev) {
            auto& response = *ev->Get()->Request;
            Y_ABORT_UNLESS(response.ResultSet.size() == 1);
            auto& item = response.ResultSet.front();
            auto& domainInfo = item.DomainInfo;

            YDB_LOG_DEBUG("TEvDescribeSchemeResult",
                {"marker", "BSCVG16"},
                {"groupId", GroupId},
                {"result", response.ToString(*AppData()->TypeRegistry)});

            if (item.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok || !domainInfo || !item.DomainDescription) {
                return CreateFailed(TStringBuilder() << "failed to resolve Hive -- erroneous reply from SchemeCache or not a domain"
                    << " Response# " << response.ToString(*AppData()->TypeRegistry)
                    << " DomainInfo# " << static_cast<bool>(domainInfo)
                    << " DomainDescription# " << static_cast<bool>(item.DomainDescription));
            } else if (const auto& params = domainInfo->Params; !params.HasHive() && !RootHiveId) {
                return CreateFailed("failed to resolve Hive -- no Hive in SchemeCache reply");
            } else {
                auto& domain = item.DomainDescription->Description;

                THashSet<std::tuple<TString, TString>> storagePools; // name, kind
                THashSet<TString> storagePoolNames;
                for (const auto& item : domain.GetStoragePools()) {
                    storagePools.emplace(item.GetName(), item.GetKind());
                    storagePoolNames.insert(item.GetName());
                }

                auto *group = GetGroup();
                auto spIt = Self->StoragePools.find(group->StoragePoolId);
                Y_ABORT_UNLESS(spIt != Self->StoragePools.end());
                auto& sp = spIt->second;

                if (!storagePools.contains(std::make_tuple(sp.Name, sp.Kind)) && !sp.Name.StartsWith(*group->Database + ':')) {
                    return CreateFailed("failed to resolve Hive -- group storage pool is not listed in database");
                }

                const auto config = GetConfig(group);
                for (const auto& item : config.GetChannelProfiles()) {
                    const TString& name = item.GetStoragePoolName();
                    if (!storagePoolNames.contains(name) && !name.StartsWith(*group->Database + ':')) {
                        return CreateFailed("failed to resolve Hive -- tablet underlying storage pool is not listed in database");
                    }
                }

                const ui64 hiveId = params.HasHive() && !IsDecommittingGroup ? params.GetHive() : RootHiveId;
                if (!hiveId) {
                    return CreateFailed("failed to resolve Hive -- Hive is zero");
                }

                auto descr = item.DomainDescription;

                Self->Execute(std::make_unique<TTxUpdateGroup>(this, [=, this](TGroupInfo& group, TConfigState&) {
                    auto config = GetConfig(&group);
                    if (hiveId != RootHiveId) {
                        config.SetTenantHiveId(hiveId);
                    }
                    config.MutableHiveParams()->MutableObjectDomain()->CopyFrom(descr->Description.GetDomainKey());
                    TString data;
                    const bool success = config.SerializeToString(&data);
                    Y_ABORT_UNLESS(success);
                    group.BlobDepotConfig = data;
                    group.HiveId = RootHiveId;
                    return true;
                }));
            }
        }

        void HiveCreateTablet(TGroupInfo *group) {
            auto ev = std::make_unique<TEvHive::TEvCreateTablet>();

            auto config = GetConfig(group);
			if (config.HasHiveParams()) {
                ev->Record.CopyFrom(config.GetHiveParams());
            }
            ev->Record.SetOwner(Self->TabletID());
            ev->Record.SetOwnerIdx(GroupId.GetRawId());
            ev->Record.SetTabletType(TTabletTypes::BlobDepot);
            if (group->IsBackupPileMember()) {
                group->BridgePileId.CopyToProto(&ev->Record, &NKikimrHive::TEvCreateTablet::SetBackupPileId);
                ev->Record.SetBackupPileAddedGeneration(Self->BridgeInfo->GetPile(group->BridgePileId)->AddedGeneration);
            }
            ev->Record.ClearBindedChannels();

            for (const auto& item : config.GetChannelProfiles()) {
                const TString& storagePoolName = item.GetStoragePoolName();
                NKikimrStoragePool::TChannelBind binding;
                binding.SetStoragePoolName(storagePoolName);
                if (config.GetIsDecommittingGroup() || group->IsBackupPileMember()) {
                    binding.SetPhysicalGroupsOnly(true);
                }
                for (ui32 i = 0; i < item.GetCount(); ++i) {
                    ev->Record.AddBindedChannels()->CopyFrom(binding);
                }
            }

            YDB_LOG_INFO("Sending TEvCreateTablet",
                {"marker", "BSCVG00"},
                {"groupId", group->ID},
                {"hiveId", *group->HiveId},
                {"msg", ev->Record});

            NTabletPipe::SendData(SelfId(), HivePipeId, ev.release());
        }

        void HiveInvalidateGroups(TActorId pipeId, TGroupInfo *group) {
            auto config = GetConfig(group);
            Y_ABORT_UNLESS(config.GetIsDecommittingGroup());

            auto invalidateEv = std::make_unique<TEvHive::TEvInvalidateStoragePools>();
            auto& record = invalidateEv->Record;
            std::unordered_set<TString> names;
            for (const auto& item : config.GetChannelProfiles()) {
                const TString& storagePoolName = item.GetStoragePoolName();
                if (names.insert(storagePoolName).second) {
                    record.AddStoragePoolName(storagePoolName);
                }
            }
            NTabletPipe::SendData(SelfId(), pipeId, invalidateEv.release());

            NTabletPipe::SendData(SelfId(), pipeId, new TEvHive::TEvReassignOnDecommitGroup(GroupId.GetRawId()));
        }

        void HiveDelete(TGroupInfo *group) {
            auto config = GetConfig(group);
            if (!config.GetHiveContacted() || !group->HiveId) {
                // hive has never been contacted, so there is no possibility this tablet was created
                Y_ABORT_UNLESS(!config.HasTabletId());
                return DeleteBlobDepot();
            }

            HiveDelete(*group->HiveId, config.HasTabletId() ? MakeMaybe(config.GetTabletId()) : Nothing());
        }

        void HiveDelete(ui64 hiveId, TMaybe<ui64> tabletId) {
            Y_ABORT_UNLESS(!HivePipeId);
            Y_ABORT_UNLESS(hiveId);
            HivePipeId = Register(NTabletPipe::CreateClient(SelfId(), hiveId, NTabletPipe::TClientRetryPolicy::WithRetries()));

            auto ev = tabletId
                ? std::make_unique<TEvHive::TEvDeleteTablet>(Self->TabletID(), GroupId.GetRawId(), *tabletId, 0)
                : std::make_unique<TEvHive::TEvDeleteTablet>(Self->TabletID(), GroupId.GetRawId(), 0);

            YDB_LOG_INFO("Sending TEvDeleteTablet",
                {"marker", "BSCVG12"},
                {"groupId", GroupId.GetRawId()},
                {"hiveId", hiveId},
                {"msg", ev->Record});

            NTabletPipe::SendData(SelfId(), HivePipeId, ev.release());
        }

        void Handle(TEvTabletPipe::TEvClientConnected::TPtr ev) {
            YDB_LOG_DEBUG("Received TEvClientConnected",
                {"marker", "BSCVG02"},
                {"groupId", GroupId.GetRawId()},
                {"status", ev->Get()->Status},
                {"clientId", ev->Get()->ClientId},
                {"hivePipeId", HivePipeId},
                {"blobDepotPipeId", BlobDepotPipeId});

            if (ev->Get()->Status != NKikimrProto::OK) {
                OnPipeError(ev->Get()->ClientId);
            } else if (ev->Get()->ClientId == HivePipeId && !Deleting) {
                TGroupInfo *group = GetGroup();
                if (group->VirtualGroupState == NKikimrBlobStorage::EVirtualGroupState::NEW) {
                    auto config = GetConfig(group);
                    if (!config.GetHiveContacted()) {
                        UpdateBlobDepotConfig([](auto& config) {
                            config.SetHiveContacted(true);
                        });
                    } else {
                        Bootstrap();
                    }
                }
            }
        }

        void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr ev) {
            YDB_LOG_DEBUG("Received TEvClientDestroyed",
                {"marker", "BSCVG03"},
                {"groupId", GroupId.GetRawId()},
                {"clientId", ev->Get()->ClientId},
                {"hivePipeId", HivePipeId},
                {"blobDepotPipeId", BlobDepotPipeId});

            OnPipeError(ev->Get()->ClientId);
        }

        void OnPipeError(TActorId clientId) {
            for (auto *pipeId : {&HivePipeId, &TenantHivePipeId, &BlobDepotPipeId}) {
                if (*pipeId == clientId) {
                    *pipeId = {};
                    Bootstrap();
                    break;
                }
            }
        }

        void Handle(TEvHive::TEvInvalidateStoragePoolsReply::TPtr ev) {
            YDB_LOG_INFO("Received TEvInvalidateStoragePoolsReply",
                {"marker", "BSCVG06"},
                {"groupId", GroupId.GetRawId()},
                {"msg", ev->Get()->Record});
        }

        void Handle(TEvHive::TEvReassignOnDecommitGroupReply::TPtr ev) {
            YDB_LOG_INFO("Received TEvReassignOnDecommitGroupReply",
                {"marker", "BSCVG07"},
                {"groupId", GroupId.GetRawId()},
                {"msg", ev->Get()->Record});
            if (TenantHiveInvalidateInProgress) {
                NTabletPipe::CloseAndForgetClient(SelfId(), TenantHivePipeId);
                TenantHiveInvalidateInProgress = false;
                TenantHiveInvalidated = true;
                Bootstrap();
            }
        }

        void Handle(TEvHive::TEvCreateTabletReply::TPtr ev) {
            YDB_LOG_INFO("Received TEvCreateTabletReply",
                {"marker", "BSCVG04"},
                {"groupId", GroupId.GetRawId()},
                {"msg", ev->Get()->Record});

            NTabletPipe::CloseAndForgetClient(SelfId(), HivePipeId);

            TGroupInfo *group = GetGroup();

            auto& record = ev->Get()->Record;
            if (record.GetStatus() == NKikimrProto::OK || record.GetStatus() == NKikimrProto::ALREADY) {
                auto config = GetConfig(group);
                Y_ABORT_UNLESS(!config.HasTabletId());
                const ui64 tabletId = record.GetTabletID();
                UpdateBlobDepotConfig([tabletId](auto& config) {
                    config.SetTabletId(tabletId);
                });
            } else if (group->IsBackupPileMember() && record.GetStatus() == NKikimrProto::NOTREADY) {
                Schedule(TDuration::Seconds(1), NActors::NewEvent<TEvents::TEvBootstrap>());
            } else {
                CreateFailed(TStringBuilder() << "failed to create BlobDepot tablet"
                    << " Reason# " << NKikimrHive::EErrorReason_Name(record.GetErrorReason())
                    << " Status# " << NKikimrProto::EReplyStatus_Name(record.GetStatus()));
            }
        }

        void CreateFailed(const TString& error) {
            Self->Execute(std::make_unique<TTxUpdateGroup>(this, [=](TGroupInfo& group, TConfigState&) {
                group.VirtualGroupState = NKikimrBlobStorage::EVirtualGroupState::CREATE_FAILED;
                group.NeedAlter = false;
                group.ErrorReason = error;
                return true;
            }));
        }

        void Handle(TEvHive::TEvTabletCreationResult::TPtr ev) {
            YDB_LOG_INFO("Received TEvTabletCreationResult",
                {"marker", "BSCVG05"},
                {"groupId", GroupId.GetRawId()},
                {"msg", ev->Get()->Record});
        }

        void Handle(TEvHive::TEvDeleteTabletReply::TPtr ev) {
            YDB_LOG_INFO("Received TEvDeleteTabletReply",
                {"marker", "BSCVG13"},
                {"groupId", GroupId.GetRawId()},
                {"msg", ev->Get()->Record});
            if (HiveDeleteAcknowledged) {
                return;
            }
            const auto& record = ev->Get()->Record;
            if (!Deleting && record.GetStatus() == NKikimrProto::OK) {
                const auto config = GetConfig(GetGroup());
                if (config.HasRecommissionGeneration()) {
                    // Hive has accepted deletion. Wait for storage cleanup to release the owner key
                    // before another decommit can use the same group ID.
                    NTabletPipe::SendData(SelfId(), HivePipeId, new TEvHive::TEvGetTabletStorageInfo(config.GetTabletId()));
                    return;
                }
            }
            NTabletPipe::CloseAndForgetClient(SelfId(), HivePipeId);
            if (record.GetStatus() == NKikimrProto::INVALID_OWNER && record.HasForwardRequest()) {
                TMaybe<ui64> tabletId;
                if (Deleting) {
                    tabletId = Self->BlobDepotDeleteQueue.at(GroupId).BlobDepotId;
                } else if (const auto config = GetConfig(GetGroup()); config.HasTabletId()) {
                    tabletId = config.GetTabletId();
                }
                HiveDelete(record.GetForwardRequest().GetHiveTabletId(), tabletId);
            } else if (record.GetStatus() != NKikimrProto::OK) {
                Schedule(TDuration::Minutes(1), NActors::NewEvent<TEvents::TEvBootstrap>());
            } else if (Deleting) {
                OnHiveDeletionComplete();
            } else {
                DeleteBlobDepot();
            }
        }

        void Handle(TEvHive::TEvGetTabletStorageInfoResult::TPtr ev) {
            const auto& record = ev->Get()->Record;
            if (!HivePipeId || Deleting || record.GetTabletID() != GetConfig(GetGroup()).GetTabletId()) {
                return;
            }
            NTabletPipe::CloseAndForgetClient(SelfId(), HivePipeId);
            // After a successful delete, Hive subscribes us to deletion or reports the tablet absent.
            if (record.GetStatus() == NKikimrProto::ERROR) {
                DeleteBlobDepot();
            } else {
                Schedule(TDuration::Minutes(1), NActors::NewEvent<TEvents::TEvBootstrap>());
            }
        }

        void ConfigureBlobDepot() {
            if (BlobDepotPipeId) {
                return;
            }
            TGroupInfo *group = GetGroup();
            YDB_LOG_DEBUG("ConfigureBlobDepot",
                {"marker", "BSCVG14"},
                {"groupId", group->ID.GetRawId()});
            auto config = GetConfig(group);
            Y_ABORT_UNLESS(config.HasTabletId());
            Y_ABORT_UNLESS(!group->BlobDepotId || group->BlobDepotId == config.GetTabletId());
            const ui64 tabletId = config.GetTabletId();
            BlobDepotPipeId = Register(NTabletPipe::CreateClient(SelfId(), tabletId,
                NTabletPipe::TClientRetryPolicy::WithRetries()));
            auto ev = std::make_unique<TEvBlobDepot::TEvApplyConfig>();
            ConfigBeingApplied = *group->BlobDepotConfig;
            ev->Record.SetTxId(++ApplyConfigTxId);
            if (group->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING) {
                ev->Record.SetRecommissionSealToken(std::exchange(RecommissionSealToken, 0));
            }
            if (config.HasDetachedS3Route()) {
                config.ClearDetachedS3Route();
                ev->Record.SetCheckS3Empty(true);
            }
            *ev->Record.MutableConfig() = std::move(config);
            NTabletPipe::SendData(SelfId(), BlobDepotPipeId, ev.release());
        }

        void DeleteBlobDepot() {
            auto *group = GetGroup();
            YDB_LOG_DEBUG("DeleteBlobDepot",
                {"marker", "BSCVG15"},
                {"groupId", group->ID.GetRawId()});
            Self->Execute(std::make_unique<TTxUpdateGroup>(this, [](TGroupInfo& group, TConfigState&) {
                // a group with data stays without its BlobDepot: an ordinary one keeps it on its VDisks, and a bridge
                // proxy group, which has none, on its parts
                if (group.VDisksInGroup || group.BridgeGroupInfo) {
                    group.VirtualGroupName = {};
                    group.VirtualGroupState = {};
                    group.HiveId = {};
                    group.Database = {};
                    group.BlobDepotConfig = {};
                    group.BlobDepotId = {};
                    group.ErrorReason = {};
                    group.NeedAlter = {};
                    return true;
                } else {
                    return false;
                }
            }));
        }

        void OnHiveDeletionComplete() {
            HiveDeleteAcknowledged = true;
            YDB_LOG_DEBUG("BlobDepot deletion in Hive complete",
                {"marker", "BSCVG18"},
                {"groupId", GroupId.GetRawId()});
            Self->Execute(std::make_unique<TTxFinishHiveDeletion>(this));
        }

        void Handle(TEvBlobDepot::TEvApplyConfigResult::TPtr ev) {
            const auto& record = ev->Get()->Record;
            if (!BlobDepotPipeId || record.GetTxId() != ApplyConfigTxId) {
                return;
            }
            NTabletPipe::CloseAndForgetClient(SelfId(), BlobDepotPipeId);

            NKikimrBlobDepot::TBlobDepotConfig appliedConfig;
            Y_ABORT_UNLESS(appliedConfig.ParseFromString(ConfigBeingApplied));
            if (record.GetRecommissionSealToken() && appliedConfig.GetRecommissionGeneration() &&
                    !appliedConfig.GetPrepareRecommission() && !appliedConfig.GetCancelRecommission() &&
                    appliedConfig.GetTabletId() == record.GetTabletId() && GetGroup()->BlobDepotConfig == ConfigBeingApplied) {
                RecommissionSealToken = record.GetRecommissionSealToken();
                return Bootstrap();
            }
            if (appliedConfig.GetRecommissionGeneration() &&
                    (appliedConfig.GetTabletId() != record.GetTabletId() ||
                     (appliedConfig.GetPrepareRecommission() ? !record.HasRecommissionBytes() :
                        record.GetRecommissionedGeneration() != appliedConfig.GetRecommissionGeneration()))) {
                // An older depot can acknowledge the config without confirming the restore. Retry after an upgrade.
                Schedule(TDuration::Minutes(1), NActors::NewEvent<TEvents::TEvBootstrap>());
                return;
            }
            if (const TGroupInfo *group = GetGroup();
                    group->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING &&
                    !group->CanPublishRecommissionTarget()) {
                return; // the depot is sealed, but the target can't be published yet; resumed by VSlotReadyUpdate
            }

            Self->Execute(std::make_unique<TTxUpdateGroup>(this, [applied = std::move(ConfigBeingApplied),
                    bytes = record.GetRecommissionBytes(), s3Empty = record.GetS3Empty()](TGroupInfo& group, TConfigState& state) {
                // A later reconfiguration can commit before the tablet acknowledges this one.
                // Bootstrap will send the newer configuration while NeedAlter is still set.
                if (*group.BlobDepotConfig != applied) {
                    return true;
                }
                auto config = GetConfig(&group);
                if (config.GetPrepareRecommission()) {
                    Y_ABORT_UNLESS(group.DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::DONE &&
                        group.BlobDepotId == config.GetTabletId());
                    config.ClearPrepareRecommission();
                    group.BlobDepotConfig = config.SerializeAsString();
                    group.DecommitStatus = NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING;
                    state.Fit.PoolsAndGroups.emplace(group.StoragePoolId, group.ID);
                    state.Fit.GroupsToAllocate.emplace(group.ID, bytes);
                    return true;
                }
                if (config.GetRecommissionGeneration() && !config.GetCancelRecommission()) {
                    // The depot has sealed this exact destination. Publication and retirement share a commit.
                    if (group.DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING &&
                            group.VirtualGroupState == NKikimrBlobStorage::EVirtualGroupState::WORKING &&
                            group.BlobDepotId == config.GetTabletId() && group.Generation == config.GetRecommissionGeneration() &&
                            group.CanPublishRecommissionTarget()) {
                        group.DecommitStatus = NKikimrBlobStorage::TGroupDecommitStatus::NONE;
                        group.VirtualGroupState = NKikimrBlobStorage::EVirtualGroupState::DELETING;
                        group.BlobDepotId.Clear(); // HiveDelete uses the tablet ID retained in BlobDepotConfig
                        group.GroupMetrics.reset();
                        group.NeedAlter = true;
                    }
                    return true;
                }
                group.VirtualGroupState = NKikimrBlobStorage::EVirtualGroupState::WORKING;
                if (config.HasDetachedS3Route() && s3Empty) {
                    config.ClearDetachedS3Route();
                    group.BlobDepotConfig = config.SerializeAsString();
                }
                Y_ABORT_UNLESS(config.HasTabletId());
                group.BlobDepotId = config.GetTabletId();
                group.NeedAlter = false;
                if (group.IsBackupPileMember()) {
                    group.BackupAppliedRevision = group.BackupDesiredRevision;
                    state.Callbacks.push_back([&self = state.Self, id = group.ID, pileId = group.BridgePileId] {
                        self.OnBackupPileMemberReady(id, pileId);
                    });
                }
                if (group.DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::PENDING) {
                    group.DecommitStatus = NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS;
                    state.GroupContentChanged.insert(group.ID);
                }
                return true;
            }));
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        void IssueNodeNotifications(TGroupInfo *group) {
            for (const TNodeId nodeId : std::exchange(group->WaitingNodes, {})) {
                TNodeInfo& node = Self->GetNode(nodeId);
                node.WaitingForGroups.erase(group->ID);
                auto ev = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(NKikimrProto::OK, nodeId);
                TSet<TGroupId> groups;
                groups.insert(group->ID);
                Self->ReadGroups(groups, false, ev.get(), nodeId);
                Send(MakeBlobStorageNodeWardenID(nodeId), ev.release());
            }
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        void PassAway() override {
            if (!Expired() && !Deleting) {
                TGroupInfo *group = GetGroup();
                group->VirtualGroupSetupMachineId = {};
            }

            NTabletPipe::CloseClient(SelfId(), HivePipeId);
            NTabletPipe::CloseClient(SelfId(), BlobDepotPipeId);

            TActorBootstrapped::PassAway();
        }

        STATEFN(StateFunc) {
            if (Expired()) {
                return PassAway();
            }
            switch ([[maybe_unused]] const ui32 type = ev->GetTypeRewrite()) {
                cFunc(TEvents::TSystem::Poison, PassAway);
                cFunc(TEvents::TSystem::Bootstrap, Bootstrap);
                hFunc(TEvTabletPipe::TEvClientConnected, Handle);
                hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
                hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
                hFunc(TEvHive::TEvCreateTabletReply, Handle);
                hFunc(TEvHive::TEvTabletCreationResult, Handle);
                hFunc(TEvHive::TEvInvalidateStoragePoolsReply, Handle);
                hFunc(TEvHive::TEvReassignOnDecommitGroupReply, Handle);
                hFunc(TEvHive::TEvDeleteTabletReply, Handle);
                case TEvHive::EvGetTabletStorageInfoRegistered:
                    break;
                hFunc(TEvHive::TEvGetTabletStorageInfoResult, Handle);
                hFunc(TEvBlobDepot::TEvApplyConfigResult, Handle);
                hFunc(TEvBlobStorage::TEvBlockResult, Handle);

                default:
                    Y_DEBUG_ABORT("unexpected event Type# %08" PRIx32, type);
            }
        }

        TGroupInfo *GetGroup() {
            Y_ABORT_UNLESS(!Deleting);
            TGroupInfo *res = Self->FindGroup(GroupId);
            Y_ABORT_UNLESS(res);
            return res;
        }

        bool Expired() const {
            if (!TlsActivationContext->Mailbox.FindActor(ControllerId.LocalId())) { // BS_CONTROLLER died
                return true;
            } else if (Deleting) {
                return !Self->BlobDepotDeleteQueue.contains(GroupId);
            } else if (const TGroupInfo *group = Self->FindGroup(GroupId); !group) { // group is deleted
                return true;
            } else if (group->VirtualGroupSetupMachineId != SelfId()) { // another machine is started
                return true;
            } else {
                return false;
            }
        }
    };

    class TBlobStorageController::TTxUpdateBackupPileConfigs : public TTransactionBase<TBlobStorageController> {
        std::optional<TConfigState> State;

    public:
        using TTransactionBase::TTransactionBase;
        TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_UPDATE_BACKUP_PILE_CONFIGS; }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            if (!Self->BridgeInfo) {
                return true;
            }
            for (const auto& [pileId, members] : Self->BackupPileConfigs) {
                const auto* pile = Self->BridgeInfo->FindPile(pileId);
                if (!pile || pile->Type != NKikimrBridge::BACKUP) {
                    continue;
                }
                const ui64 revision = GetBackupConfigRevision(*pile, Self->BackupPileS3Settings);
                const auto batch = members.Next(revision);
                if (batch.empty()) {
                    continue;
                }
                if (!State) {
                    State.emplace(*Self, Self->HostRecords, TActivationContext::Now(), TActivationContext::Monotonic());
                }
                const auto backend = State->GetBackupPileS3Backend(*pile);
                for (const auto id : batch) {
                    auto* group = State->Groups.FindForUpdate(id);
                    NKikimrBlobDepot::TBlobDepotConfig config;
                    Y_ABORT_UNLESS(config.ParseFromString(*group->BlobDepotConfig));
                    *config.MutableS3BackendSettings() = backend;
                    config.SetBackupConfigRevision(revision);
                    group->BlobDepotConfig = config.SerializeAsString();
                    group->BackupDesiredRevision = revision;
                    if (group->VirtualGroupState == NKikimrBlobStorage::EVirtualGroupState::CREATE_FAILED) {
                        group->VirtualGroupState = NKikimrBlobStorage::EVirtualGroupState::NEW;
                        group->ErrorReason.Clear();
                    }
                    group->NeedAlter = true;
                }
            }
            if (State) {
                if (const auto error = Self->ValidateAndCommitConfigUpdate(State, TConfigTxFlags::SuppressAll(), txc)) {
                    YDB_LOG_ERROR("Failed to reconcile backup pile configurations", {"error", *error});
                }
            }
            return true;
        }

        void Complete(const TActorContext&) override {
            if (State) {
                State->ApplyConfigUpdates();
            }
            Self->BackupPileConfigCheckScheduled = false;
            if (std::exchange(Self->BackupPileConfigRecheck, false)) {
                Self->UpdateBackupPileConfigs();
            }
        }
    };

    void TBlobStorageController::UpdateBackupPileConfigs() {
        if (!Loaded || !BridgeInfo) {
            return;
        }
        for (const auto& [pileId, members] : BackupPileConfigs) {
            const auto* pile = BridgeInfo->FindPile(pileId);
            if (pile && pile->Type == NKikimrBridge::BACKUP && members.HasUpdates(GetBackupConfigRevision(*pile, BackupPileS3Settings))) {
                if (std::exchange(BackupPileConfigCheckScheduled, true)) {
                    BackupPileConfigRecheck = true;
                } else {
                    Execute(new TTxUpdateBackupPileConfigs(this));
                }
                break;
            }
        }
    }

    void TBlobStorageController::CommitVirtualGroupUpdates(TConfigState& state) {
        bool rolloutChanged = false;
        for (const auto& [base, overlay] : state.Groups.Diff()) {
            const auto* prev = base && base->second->IsBackupPileMember() ? base->second.Get() : nullptr;
            const auto* cur = overlay->second && overlay->second->IsBackupPileMember() ? overlay->second.Get() : nullptr;
            if ((prev || cur) && (!prev || !cur || prev->BridgePileId != cur->BridgePileId ||
                    prev->GetBackupPileConfigState() != cur->GetBackupPileConfigState())) {
                if (prev) {
                    auto it = BackupPileConfigs.find(prev->BridgePileId);
                    Y_ABORT_UNLESS(it != BackupPileConfigs.end());
                    it->second.Remove(prev->ID, prev->GetBackupPileConfigState());
                    if (it->second.Empty()) {
                        BackupPileConfigs.erase(it);
                    }
                }
                if (cur) {
                    BackupPileConfigs[cur->BridgePileId].Add(cur->ID, cur->GetBackupPileConfigState());
                }
                rolloutChanged = true;
            }
            auto startSetupMachine = [this, &state, groupId = overlay->first](bool restart) {
                state.Callbacks.push_back([this, restart, groupId = groupId] {
                    TGroupInfo *group = FindGroup(groupId);
                    Y_ABORT_UNLESS(group);
                    if (restart && group->VirtualGroupSetupMachineId) { // terminate currently running machine
                        TActivationContext::Send(new IEventHandle(TEvents::TSystem::Poison, 0, std::exchange(
                            group->VirtualGroupSetupMachineId, {}), {}, nullptr, 0));
                    }
                    // start new one, if required
                    if (!group->VirtualGroupSetupMachineId) {
                        StartVirtualGroupSetupMachine(group);
                    }
                });
            };

            if (!overlay->second || !overlay->second->VirtualGroupState) { // existing group was just deleted (or became non-virtual)
                if (const TActorId actorId = base ? base->second->VirtualGroupSetupMachineId : TActorId()) {
                    state.Callbacks.push_back([actorId] {
                        TActivationContext::Send(new IEventHandle(TEvents::TSystem::Poison, 0, actorId, {}, nullptr, 0));
                    });
                }
            } else if (overlay->second->NeedAlter && *overlay->second->NeedAlter) {
                // A restore reply can be pending until the entire copy is complete. Supersede it on cancel or refit.
                const bool restartNeeded = base && ((
                    base->second->VirtualGroupState != NKikimrBlobStorage::EVirtualGroupState::DELETING &&
                    overlay->second->VirtualGroupState == NKikimrBlobStorage::EVirtualGroupState::DELETING) ||
                    ((base->second->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING ||
                      base->second->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::DONE) &&
                     base->second->BlobDepotConfig != overlay->second->BlobDepotConfig));

                startSetupMachine(restartNeeded);
            }
        }

        if (rolloutChanged) {
            state.Callbacks.push_back([this] { UpdateBackupPileConfigs(); });
        }
        if (state.BlobDepotDeleteQueue.Changed()) {
            for (const auto& [prev, cur] : Diff(&BlobDepotDeleteQueue, &state.BlobDepotDeleteQueue.Unshare())) {
                if (!prev) {
                    // Start external deletion only after the group removal is durable.
                    state.Callbacks.push_back([this, groupId = cur->first] {
                        StartVirtualGroupDeleteMachine(groupId, BlobDepotDeleteQueue.at(groupId));
                    });
                }
            }
        }
    }

    bool TBlobStorageController::CanRunBackupPileSetup(TBridgePileId pileId) const {
        const auto* pile = BridgeInfo ? BridgeInfo->FindPile(pileId) : nullptr;
        return pile && NBridge::PileStateTraits(pile->State).AllowsConnection &&
            pile->State != NKikimrBridge::TClusterState::SUSPENDED;
    }

    void TBlobStorageController::StartVirtualGroupSetupMachine(TGroupInfo *group) {
        Y_ABORT_UNLESS(!group->VirtualGroupSetupMachineId);
        group->VirtualGroupSetupMachineId = RegisterWithSameMailbox(new TVirtualGroupSetupMachine(this, *group));
    }

    void TBlobStorageController::StartVirtualGroupDeleteMachine(TGroupId groupId, TBlobDepotDeleteQueueInfo& info) {
        Y_ABORT_UNLESS(!info.VirtualGroupSetupMachineId);
        info.VirtualGroupSetupMachineId = RegisterWithSameMailbox(new TVirtualGroupSetupMachine(this, groupId));
    }

    void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerGroupDecommittedNotify::TPtr ev) {
        class TTxDecommitGroup : public TTransactionBase<TBlobStorageController> {
            TEvBlobStorage::TEvControllerGroupDecommittedNotify::TPtr Ev;
            std::optional<TConfigState> State;
            NKikimrProto::EReplyStatus Status = NKikimrProto::OK;
            TString ErrorReason;

        public:
            TTxDecommitGroup(TBlobStorageController *controller, TEvBlobStorage::TEvControllerGroupDecommittedNotify::TPtr ev)
                : TTransactionBase(controller)
                , Ev(ev)
            {}

            TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_DECOMMIT_GROUP; }

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                State.emplace(*Self, Self->HostRecords, TActivationContext::Now(), TActivationContext::Monotonic());
                Action(*State);
                if (auto error = Self->ValidateAndCommitConfigUpdate(State, TConfigTxFlags::SuppressAll(), txc)) {
                    Status = NKikimrProto::ERROR;
                    ErrorReason = *error;
                    YDB_LOG_INFO("Failed to commit update",
                        {"marker", "BSCVG09"},
                        {"error", *error});
                }
                return true;
            }

            void Action(TConfigState& state) {
                const auto& record = Ev->Get()->Record;
                const ui32 groupId = record.GetGroupId();
                TGroupInfo *group = state.Groups.FindForUpdate(TGroupId::FromValue(groupId));
                const auto matchesDepot = [&] {
                    if (record.HasBlobDepotId()) {
                        return group->BlobDepotId == record.GetBlobDepotId();
                    }
                    NKikimrBlobDepot::TBlobDepotConfig config;
                    return group->BlobDepotConfig && config.ParseFromString(*group->BlobDepotConfig) &&
                        !config.GetRequireDecommitIdentity();
                };
                if (!group) {
                    std::tie(Status, ErrorReason) = std::make_tuple(NKikimrProto::ERROR, "group not found");
                } else if (!matchesDepot()) {
                    std::tie(Status, ErrorReason) = std::make_tuple(NKikimrProto::ERROR, "stale BlobDepot notification");
                } else if (group->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::DONE) {
                    Status = NKikimrProto::ALREADY;
                } else if (group->DecommitStatus != NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS) {
                    std::tie(Status, ErrorReason) = std::make_tuple(NKikimrProto::ERROR, "group is not being decommitted");
                } else {
                    if (group->BridgeGroupInfo) {
                        // bridged group is decommitted as a whole: release piles along with their VDisks (except for
                        // the inline one, which is the group itself) and turn this group into an ordinary virtual one
                        const std::vector<TGroupId> pileGroupIds = TConfigState::GetBridgeParts(*group);
                        group->BridgeGroupInfo.reset();
                        group->BridgePileId = TBridgePileId();
                        group->BridgeProxyGroupId.reset();

                        // group entries are held by pointers, so deleting other groups keeps `group` valid
                        for (const TGroupId pileGroupId : pileGroupIds) {
                            if (const TGroupInfo *pileGroup = state.Groups.Find(pileGroupId)) {
                                state.DeleteExistingGroupWithVSlots(*pileGroup);
                            } else {
                                Y_DEBUG_ABORT_S("pile group not found GroupId# " << groupId << " PileGroupId# " << pileGroupId);
                            }
                        }
                    }
                    for (const TVSlotInfo *vslot : group->VDisksInGroup) {
                        state.DestroyVSlot(vslot->VSlotId);
                    }
                    group->VDisksInGroup.clear();
                    group->DecommitStatus = NKikimrBlobStorage::TGroupDecommitStatus::DONE;
                    group->Topology = std::make_shared<TBlobStorageGroupInfo::TTopology>(group->Topology->GType, 0, 0, 0);
                    state.GroupContentChanged.insert(TGroupId::FromValue(groupId));
                }

                YDB_LOG_INFO("Decommission update processed",
                    {"marker", "BSCVG10"},
                    {"status", Status},
                    {"errorReason", ErrorReason});
            }

            void Complete(const TActorContext&) override {
                if (State) {
                    State->ApplyConfigUpdates();
                }
                auto ev = std::make_unique<TEvBlobStorage::TEvControllerGroupDecommittedResponse>(Status);
                if (ErrorReason) {
                    ev->Record.SetErrorReason(ErrorReason);
                }
                auto reply = std::make_unique<IEventHandle>(Ev->Sender, Self->SelfId(), ev.release(), 0, Ev->Cookie);
                if (Ev->InterconnectSession) {
                    reply->Rewrite(TEvInterconnect::EvForward, Ev->InterconnectSession);
                }
                TActivationContext::Send(std::move(reply));
            }
        };

        YDB_LOG_INFO("TEvControllerGroupDecommittedNotify received",
            {"marker", "BSCVG11"},
            {"msg", ev->Get()->Record});
        Execute(new TTxDecommitGroup(this, ev));
    }

    void TBlobStorageController::RenderVirtualGroups(IOutputStream& out) {
        HTML(out) {
            DIV_CLASS("panel panel-info") {
                DIV_CLASS("panel-heading") {
                    out << "Virtual groups";
                }
                DIV_CLASS("panel-body") {
                    TABLE_CLASS("table table-condensed") {
                        TABLEHEAD() {
                            TABLER() {
                                TABLEH() { out << "GroupId"; }
                                TABLEH() { out << "StoragePoolName"; }
                                TABLEH() { out << "Name"; }
                                TABLEH() { out << "BlobDepotId"; }
                                TABLEH() { out << "State"; }
                                TABLEH() { out << "HiveId"; }
                                TABLEH() { out << "ErrorReason"; }
                                TABLEH() { out << "DecommitStatus"; }
                            }
                        }
                        TABLEBODY() {
                            for (const auto& [groupId, group] : GroupMap) {
                                if (!group->VirtualGroupState) {
                                    continue;
                                }

                                TABLER() {
                                    TABLED() {
                                        out << groupId;
                                    }
                                    TABLED() {
                                        const auto it = StoragePools.find(group->StoragePoolId);
                                        Y_ABORT_UNLESS(it != StoragePools.end());
                                        out << it->second.Name;
                                    }
                                    TABLED() {
                                        if (group->VirtualGroupName) {
                                            out << *group->VirtualGroupName;
                                        } else {
                                            out << "<i>null</i>";
                                        }
                                    }
                                    TABLED() {
                                        if (group->BlobDepotId) {
                                            out << *group->BlobDepotId;
                                        } else {
                                            out << "<i>null</i>";
                                        }
                                    }
                                    TABLED() {
                                        out << NKikimrBlobStorage::EVirtualGroupState_Name(*group->VirtualGroupState);
                                    }
                                    TABLED() {
                                        if (group->HiveId) {
                                            out << *group->HiveId;
                                        } else {
                                            out << "<i>null</i>";
                                        }
                                    }
                                    TABLED() {
                                        if (group->ErrorReason) {
                                            out << *group->ErrorReason;
                                        } else {
                                            out << "<i>null</i>";
                                        }
                                    }
                                    TABLED() {
                                        out << NKikimrBlobStorage::TGroupDecommitStatus::E_Name(group->DecommitStatus);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

} // NKikimr::NBsController
