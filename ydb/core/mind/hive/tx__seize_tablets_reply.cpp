#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxSeizeTabletsReply : public TTransactionBase<THive> {
    THolder<TEvHive::TEvSeizeTabletsReply::THandle> Request;
    TVector<TTabletId> TabletIds;
    TSideEffects SideEffects;
    THolder<TEvHive::TEvReleaseTablets> Rejection;

    void SendRelease(const TActorContext& ctx, THolder<TEvHive::TEvReleaseTablets> request) {
        if (Self->AreWeSubDomainHive()) {
            Self->SendToRootHivePipe(request.Release(), true);
        } else {
            ctx.Send(Request->Sender, request.Release());
        }
    }

    bool CanImport(const NKikimrHive::TTabletInfo& info) const {
        const auto& owner = info.GetTabletOwner();
        auto it = Self->OwnerToTablet.find({owner.GetOwner(), owner.GetOwnerIdx()});
        if (it != Self->OwnerToTablet.end() && it->second != info.GetTabletID()) {
            return false;
        }
        const auto& settings = info.GetPlacementCategory();
        if (const auto id = settings.GetTabletCategoryID()) {
            auto category = Self->TabletCategories.find(id);
            if (category != Self->TabletCategories.end()) {
                return category->second.MaxDisconnectTimeout == settings.GetMaxDisconnectTimeout()
                    && category->second.StickTogetherInDC == settings.GetStickTogetherInDC();
            }
        }
        return true;
    }

    void ImportCategory(TLeaderTabletInfo& tablet, const NKikimrHive::TTabletInfo& info, bool firstImport, NIceDb::TNiceDb& db) {
        if (!firstImport && !info.HasPlacementCategory() && !info.HasBalancerPolicy()) {
            // An older parent may repeat a transfer without any placement information.
            return;
        }
        if (tablet.Category) {
            tablet.Category->Tablets.erase(&tablet);
            tablet.Category = nullptr;
        }
        const auto& settings = info.GetPlacementCategory();
        const auto explicitId = settings.GetTabletCategoryID();
        if (explicitId) {
            auto [it, inserted] = Self->TabletCategories.try_emplace(explicitId, explicitId);
            auto& category = it->second;
            if (inserted) {
                category.MaxDisconnectTimeout = settings.GetMaxDisconnectTimeout();
                category.StickTogetherInDC = settings.GetStickTogetherInDC();
                db.Table<Schema::TabletCategory>().Key(explicitId).Update(
                    NIceDb::TUpdate<Schema::TabletCategory::MaxDisconnectTimeout>(category.MaxDisconnectTimeout),
                    NIceDb::TUpdate<Schema::TabletCategory::StickTogetherInDC>(category.StickTogetherInDC));
            }
            tablet.Category = &category;
        } else if (Self->IsSystemTablet(tablet.Type) && Self->CurrentConfig.GetSystemTabletCategoryId()) {
            tablet.Category = &Self->GetTabletCategory(Self->CurrentConfig.GetSystemTabletCategoryId());
        }
        if (tablet.Category) {
            tablet.Category->Tablets.insert(&tablet);
        }
        db.Table<Schema::Tablet>().Key(tablet.Id).Update<Schema::Tablet::Category>(explicitId);
    }

    void ImportFollowers(TLeaderTabletInfo& tablet, const NKikimrHive::TTabletInfo& protoTabletInfo, NIceDb::TNiceDb& db) {
        for (const auto& protoFollowerGroup : protoTabletInfo.GetFollowerGroups()) {
            TFollowerGroup& followerGroup = tablet.AddFollowerGroup();
            followerGroup = protoFollowerGroup;

            db.Table<Schema::TabletFollowerGroup>().Key(tablet.Id, followerGroup.Id).Update(
                NIceDb::TUpdate<Schema::TabletFollowerGroup::FollowerCount>(followerGroup.GetRawFollowerCount()),
                NIceDb::TUpdate<Schema::TabletFollowerGroup::AllowLeaderPromotion>(followerGroup.AllowLeaderPromotion),
                NIceDb::TUpdate<Schema::TabletFollowerGroup::AllowClientRead>(followerGroup.AllowClientRead),
                NIceDb::TUpdate<Schema::TabletFollowerGroup::AllowedNodes>(followerGroup.NodeFilter.AllowedNodes),
                NIceDb::TUpdate<Schema::TabletFollowerGroup::NewAllowedDataCenterIds>(followerGroup.NodeFilter.AllowedDataCenters),
                NIceDb::TUpdate<Schema::TabletFollowerGroup::RequireAllDataCenters>(followerGroup.RequireAllDataCenters),
                NIceDb::TUpdate<Schema::TabletFollowerGroup::LocalNodeOnly>(followerGroup.LocalNodeOnly),
                NIceDb::TUpdate<Schema::TabletFollowerGroup::RequireDifferentNodes>(followerGroup.RequireDifferentNodes),
                NIceDb::TUpdate<Schema::TabletFollowerGroup::FollowerCountPerDataCenter>(followerGroup.FollowerCountPerDataCenter));
        }
        Self->CreateTabletFollowers(tablet, db, SideEffects);
    }

public:
    TTxSeizeTabletsReply(THolder<TEvHive::TEvSeizeTabletsReply::THandle> event, THive *hive)
        : TBase(hive)
        , Request(std::move(event))
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_SEIZE_TABLETS_REPLY; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const NKikimrHive::TEvSeizeTabletsReply& request(Request->Get()->Record);
        YDB_LOG_DEBUG("THive::TTxSeizeTabletsReply::Execute processing seize tablets reply",
            {"logPrefix", GetLogPrefix()});
        SideEffects.Reset(Self->SelfId());
        NIceDb::TNiceDb db(txc.DB);
        // An explicit retry may target another domain. Only the matching
        // release acknowledgement can retire an earlier rejection.
        // Check the whole transfer before adding tablets to the child.
        for (const auto& info : request.GetTablets()) {
            if (!CanImport(info)) {
                YDB_LOG_ERROR("Hive migration rejected due to conflicting owner or category",
                    {"logPrefix", GetLogPrefix()}, {"tabletId", info.GetTabletID()});
                Rejection = MakeHolder<TEvHive::TEvReleaseTablets>();
                auto& cancel = Rejection->Record;
                cancel.SetNewOwnerID(Self->TabletID());
                for (const auto& rejected : request.GetTablets()) {
                    cancel.AddRejectedTabletIDs(rejected.GetTabletID());
                }
                if (request.HasTransferId()) {
                    cancel.SetRejectedTransferId(request.GetTransferId());
                    db.Table<Schema::State>().Key(TSchemeIds::PendingMigrationRejection)
                        .Update<Schema::State::StringValue>(cancel.SerializeAsString());
                }
                return true;
            }
        }
        // A reboot between import and release must resume the same domain and batch settings.
        if (request.TabletsSize() && Self->MigrationFilter.HasFilterDomain()) {
            db.Table<Schema::State>().Key(TSchemeIds::PendingMigrationFilter)
                .Update<Schema::State::StringValue>(Self->MigrationFilter.SerializeAsString());
        }
        for (const NKikimrHive::TTabletInfo& protoTabletInfo : request.GetTablets()) {
            TTabletId tabletId = protoTabletInfo.GetTabletID();
            std::pair<ui64, ui64> owner(protoTabletInfo.GetTabletOwner().GetOwner(), protoTabletInfo.GetTabletOwner().GetOwnerIdx());
            TLeaderTabletInfo& tablet = Self->GetTablet(tabletId);
            const bool firstImport = Self->OwnerToTablet.emplace(owner, tabletId).second;
            // A repeated import must remove the previous resources before replacing tablet data.
            tablet.BecomeStopped(EHiveEventReason::Seized);
            tablet.SetType(protoTabletInfo.GetTabletType());
            tablet.KnownGeneration = protoTabletInfo.GetGeneration();
            tablet.State = static_cast<ETabletState>(protoTabletInfo.GetState());
            tablet.Owner = owner;
            tablet.NeedToReleaseFromParent = true;
            tablet.BootMode = protoTabletInfo.GetTabletBootMode();
            // A repeated transfer from an older Hive carries none of the placement settings.
            if (protoTabletInfo.HasBalancerPolicy()) {
                tablet.BalancerPolicy = protoTabletInfo.GetBalancerPolicy();
            }
            if (protoTabletInfo.AllowedNodesSize()) {
                tablet.NodeFilter.AllowedNodes.assign(protoTabletInfo.GetAllowedNodes().begin(), protoTabletInfo.GetAllowedNodes().end());
            }
            if (protoTabletInfo.HasAllowedDataCenters()) {
                tablet.NodeFilter.AllowedDataCenters = protoTabletInfo.GetAllowedDataCenters();
            }
            if (protoTabletInfo.HasDataCentersPreference()) {
                tablet.DataCentersPreference = protoTabletInfo.GetDataCentersPreference();
            }
            ImportCategory(tablet, protoTabletInfo, firstImport, db);
            if (protoTabletInfo.HasIsBackup()) {
                tablet.IsBackup = protoTabletInfo.GetIsBackup();
            }
            tablet.ObjectId = {owner.first, protoTabletInfo.GetObjectId()};

            TVector<TSubDomainKey> allowedDomains;
            if (!firstImport && !protoTabletInfo.HasBalancerPolicy()) {
                // Older parents omitted the object domain from the allowlist. Keep the installed list on replay.
                allowedDomains = tablet.NodeFilter.AllowedDomains;
            } else {
                for (const auto& allowedDomain : protoTabletInfo.GetAllowedDomains()) {
                    allowedDomains.emplace_back(allowedDomain);
                }
            }

            TSubDomainKey objectDomain(protoTabletInfo.GetObjectDomain());

            tablet.AssignDomains(objectDomain, allowedDomains);

            tablet.UpdateResourceUsage(protoTabletInfo.GetResourceUsage());
            // Release while BoundChannels still holds the bindings the units point at.
            // Imports that ran before empty names were normalized acquired those units under the raw name.
            if (tablet.TabletStorageInfo) {
                for (ui32 channelId = 0; channelId < tablet.TabletStorageInfo->Channels.size(); ++channelId) {
                    const auto& channel = tablet.TabletStorageInfo->Channels[channelId];
                    if (channel.History.empty()) {
                        continue;
                    }
                    const auto unit = tablet.GetChannel(channelId);
                    if (!unit.ChannelInfo) {
                        continue;
                    }
                    const auto releaseFrom = [&](const TString& poolName) {
                        auto* pool = Self->FindStoragePool(poolName);
                        if (!pool) {
                            return;
                        }
                        auto it = pool->Groups.find(channel.History.back().GroupID);
                        if (it != pool->Groups.end()) {
                            it->second.ReleaseAllocationUnit(unit);
                        }
                    };
                    releaseFrom(channel.StoragePool);
                    const TString normalized = tablet.GetChannelStoragePoolName(channel);
                    if (normalized != channel.StoragePool) {
                        releaseFrom(normalized);
                    }
                }
            }
            tablet.BoundChannels.clear();
            tablet.TabletStorageInfo.Reset(new TTabletStorageInfo(tablet.Id, tablet.Type));
            tablet.TabletStorageInfo->TenantPathId = tablet.GetTenant();
            tablet.TabletStorageInfo->Version = protoTabletInfo.GetTabletStorageVersion();
            tablet.ConfirmedStorageVersion = protoTabletInfo.HasConfirmedStorageVersion()
                ? protoTabletInfo.GetConfirmedStorageVersion()
                : Max<ui32>();

            const ui64 pendingUnlockSeqNo = tablet.PendingUnlockSeqNo;
            const TActorId previousOwner = tablet.SetLockedToActor(
                ActorIdFromProto(protoTabletInfo.GetLockedToActor()),
                TDuration::MilliSeconds(protoTabletInfo.GetLockedReconnectTimeout()));
            if (previousOwner == tablet.LockedToActor) {
                // Importing the same lock is not a reconnect from its owner.
                tablet.PendingUnlockSeqNo = pendingUnlockSeqNo;
            }
            tablet.RestoreLockedTabletMetrics();

            db.Table<Schema::Tablet>().Key(tabletId).Update(
                        NIceDb::TUpdate<Schema::Tablet::Owner>(owner),
                        NIceDb::TUpdate<Schema::Tablet::KnownGeneration>(tablet.KnownGeneration),
                        NIceDb::TUpdate<Schema::Tablet::TabletType>(tablet.Type),
                        NIceDb::TUpdate<Schema::Tablet::State>(tablet.State),
                        NIceDb::TUpdate<Schema::Tablet::LeaderNode>(tablet.NodeId),
                        NIceDb::TUpdate<Schema::Tablet::AllowedNodes>(tablet.NodeFilter.AllowedNodes),
                        NIceDb::TUpdate<Schema::Tablet::NewAllowedDataCenterIds>(tablet.NodeFilter.AllowedDataCenters),
                        NIceDb::TUpdate<Schema::Tablet::DataCentersPreference>(tablet.DataCentersPreference),
                        NIceDb::TUpdate<Schema::Tablet::BalancerPolicy>(tablet.BalancerPolicy),
                        NIceDb::TUpdate<Schema::Tablet::TabletStorageVersion>(tablet.TabletStorageInfo->Version),
                        NIceDb::TUpdate<Schema::Tablet::ConfirmedStorageVersion>(tablet.ConfirmedStorageVersion),
                        NIceDb::TUpdate<Schema::Tablet::ObjectID>(protoTabletInfo.GetObjectId()),
                        //NIceDb::TUpdate<Schema::Tablet::ActorsToNotify>(),
                        NIceDb::TUpdate<Schema::Tablet::AllowedDomains>(allowedDomains),
                        NIceDb::TUpdate<Schema::Tablet::BootMode>(tablet.BootMode),
                        NIceDb::TUpdate<Schema::Tablet::LockedToActor>(tablet.LockedToActor),
                        NIceDb::TUpdate<Schema::Tablet::LockedReconnectTimeout>(protoTabletInfo.GetLockedReconnectTimeout()),
                        NIceDb::TUpdate<Schema::Tablet::ObjectDomain>(protoTabletInfo.GetObjectDomain()),
                        NIceDb::TUpdate<Schema::Tablet::IsBackup>(tablet.IsBackup),
                        NIceDb::TUpdate<Schema::Tablet::NeedToReleaseFromParent>(true));

            TVector<TTabletChannelInfo>& tabletChannels = tablet.TabletStorageInfo->Channels;
            ui16 channelId = 0;
            for (const auto& protoTabletChannel : protoTabletInfo.GetTabletChannels()) {
                const TString storagePool = TLeaderTabletInfo::NormalizeStoragePoolName(protoTabletChannel.GetStoragePool());
                db.Table<Schema::TabletChannel>().Key(tabletId, channelId).Update(
                            NIceDb::TUpdate<Schema::TabletChannel::NeedNewGroup>(protoTabletChannel.GetNeedNewGroup()),
                            NIceDb::TUpdate<Schema::TabletChannel::StoragePool>(storagePool),
                            NIceDb::TUpdate<Schema::TabletChannel::Binding>(protoTabletChannel.GetBinding()));

                tablet.BoundChannels.emplace_back();
                NKikimrStoragePool::TChannelBind& bind = tablet.BoundChannels.back();
                bind = protoTabletChannel.GetBinding();
                bind.SetStoragePoolName(storagePool);
                Self->InitDefaultChannelBind(bind);

                if (protoTabletChannel.GetNeedNewGroup()) {
                    tablet.ChannelProfileNewGroup.set(channelId);
                }

                tabletChannels.emplace_back(channelId, storagePool);

                TTabletChannelInfo& channel = tablet.TabletStorageInfo->Channels[channelId];

                for (const auto& protoTabletChannelGen : protoTabletChannel.GetHistory()) {
                    ui64 generation = protoTabletChannelGen.GetGeneration();
                    ui32 groupId = protoTabletChannelGen.GetGroup();
                    TInstant timestamp = TInstant::MilliSeconds(protoTabletChannelGen.GetTimestamp());
                    db.Table<Schema::TabletChannelGen>().Key(tabletId, channelId, generation).Update(
                                NIceDb::TUpdate<Schema::TabletChannelGen::Group>(groupId),
                                NIceDb::TUpdate<Schema::TabletChannelGen::Version>(protoTabletChannelGen.GetVersion()),
                                NIceDb::TUpdate<Schema::TabletChannelGen::Timestamp>(timestamp.MilliSeconds()));

                    channel.History.emplace_back(generation, groupId, timestamp, protoTabletChannelGen.GetVersion());
                }

                ++channelId;
            }

            tablet.AcquireAllocationUnits();

            ui64 uniqPart = UniqPartFromTabletID(tabletId);
            TOwnershipKeeper::TOwnerType newOwnerId = Self->TabletID();
            TSequencer::TSequence pointSeq(uniqPart);

            db.Table<Schema::TabletOwners>().Key(pointSeq.Begin, pointSeq.End).Update<Schema::TabletOwners::OwnerId>(newOwnerId);
            Self->Keeper.AddOwnedSequence(newOwnerId, pointSeq);

            if (firstImport) {
                Self->ForgetReleasedTablet(owner, db);
                // A replay of this transfer must retain follower identities already installed by the first import.
                ImportFollowers(tablet, protoTabletInfo, db);
                Self->ObjectToTabletMetrics[tablet.ObjectId].IncreaseCount();
                Self->TabletTypeToTabletMetrics[tablet.Type].IncreaseCount();
            }

            TabletIds.emplace_back(tabletId);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("THive::TTxSeizeTabletsReply::Complete",
            {"logPrefix", GetLogPrefix()});
        SideEffects.Complete(ctx, Self->Requests);
        --Self->ImportsInProgress;
        if (Rejection) {
            if (Rejection->Record.HasRejectedTransferId()) {
                Self->PendingRejection.CopyFrom(Rejection->Record);
            } else {
                Self->MigrationState = NKikimrHive::MIGRATION_READY;
            }
            SendRelease(ctx, std::move(Rejection));
            return;
        }
        if (!TabletIds.empty()) {
            THolder<TEvHive::TEvReleaseTablets> request(new TEvHive::TEvReleaseTablets());
            request->Record.SetNewOwnerID(Self->TabletID());
            THashSet<TNodeId> lockOwnerNodes;
            for (TTabletId tabletId : TabletIds) {
                Self->PendingTabletReleases.insert(tabletId);
                request->Record.AddTabletIDs(tabletId);
                const auto* tablet = Self->FindTabletEvenInDeleting(tabletId);
                if (tablet && tablet->LockedToActor) {
                    lockOwnerNodes.insert(tablet->LockedToActor.NodeId());
                }
            }
            for (TNodeId nodeId : lockOwnerNodes) {
                if (nodeId != Self->SelfId().NodeId()) {
                    // Subscribe even when the owner has no Local and has never contacted this Hive.
                    // A failed connection also reports NodeDisconnected and starts the reconnect timeout.
                    ctx.Send(TActivationContext::InterconnectProxy(nodeId), new TEvInterconnect::TEvConnectNode());
                }
            }
            SendRelease(ctx, std::move(request));
        } else {
            YDB_LOG_DEBUG("THive::TTxSeizeTabletsReply::Complete migration complete",
                {"logPrefix", GetLogPrefix()},
                {"migrationProgress", Self->MigrationProgress});
            Self->MigrationState = NKikimrHive::EMigrationState::MIGRATION_COMPLETE;
        }
    }
};

ITransaction* THive::CreateSeizeTabletsReply(TEvHive::TEvSeizeTabletsReply::TPtr event) {
    return new TTxSeizeTabletsReply(THolder(std::move(event.Release())), this);
}

} // NHive
} // NKikimr
