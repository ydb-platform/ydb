#include "hive_impl.h"
#include "hive_log.h"

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxSeizeTablets : public TTransactionBase<THive> {
    THolder<TEvHive::TEvSeizeTablets::THandle> Request;
    ui64 RequestId;
    THolder<TEvHive::TEvSeizeTabletsReply> Response = MakeHolder<TEvHive::TEvSeizeTabletsReply>();

public:
    TTxSeizeTablets(THolder<TEvHive::TEvSeizeTablets::THandle> event, THive *hive)
        : TBase(hive)
        , Request(std::move(event))
    {
        const auto& record = Request->Get()->Record;
        auto& latest = hive->LastSeizeRequest[record.GetNewOwnerID()];
        // Older children do not number requests. A newer numbered request
        // still supersedes any such transaction waiting for a page.
        RequestId = record.HasSeizeRequestId() ? record.GetSeizeRequestId() : latest;
        latest = std::max(latest, RequestId);
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_SEIZE_TABLETS; }

    static bool IsMatch(const TLeaderTabletInfo& tablet, const NKikimrHive::TEvSeizeTablets& record) {
        return tablet.ObjectDomain == TSubDomainKey(record.GetFilterDomain())
                && record.GetNewOwnerID() != tablet.Id;
    }

    static bool IsAbleToMigrate(const TLeaderTabletInfo& tablet) {
        // we can only migrate 'big' tablet ids, which have non-zero bits in 44+
        // that's because it stored in the same id space, where ownerIdx is stored
        // return !tablet.IsDeleting() && StateStorageGroupFromTabletID(tablet.Id) > 0 || HiveUidFromTabletID(tablet.Id) > 0;
        // ^^ temporary commented-out due to unit tests using 0 state storage group and 0 hive uid

        return tablet.IsReadyToWork()
                && tablet.ChannelProfileNewGroup.none()
                && !tablet.NodeFilter.BackupPileId
                && tablet.Type != TTabletTypes::Hive // because we leave hive(s) in root hive
                && tablet.Type != TTabletTypes::BlockStoreVolume // because we don't have support for NBS yet
                && tablet.Type != TTabletTypes::BlockStorePartition // because we don't have support for NBS yet
                && tablet.Type != TTabletTypes::BlockStorePartition2 // because we don't have support for NBS yet
                && tablet.Type != TTabletTypes::BlockStoreVolumeDirect // because we don't have support for NBS yet
                && tablet.Type != TTabletTypes::BlockStorePartitionDirect; // because we don't have support for NBS yet

    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const NKikimrHive::TEvSeizeTablets& request(Request->Get()->Record);
        NKikimrHive::TEvSeizeTabletsReply& response(Response->Record);
        YDB_LOG_DEBUG("THive::TTxSeizeTablets::Execute",
            {"logPrefix", GetLogPrefix()},
            {"request", request});
        TTabletId newOwnerId = request.GetNewOwnerID();
        response.Clear();
        // Recheck on every Execute. A superseded transaction must neither
        // replace a newer reservation nor recreate it after cancellation.
        if (RequestId < Self->LastSeizeRequest.at(newOwnerId)) {
            return true;
        }
        response.SetTransferId((ui64(txc.Generation) << 32) | txc.Step);
        NIceDb::TNiceDb db(txc.DB);
        // A lost reply can change the iteration order on retry. Finish the
        // outstanding reservation before offering a new, possibly conflicting batch.
        const bool retry = std::ranges::any_of(Self->SeizeReservations, [&](const auto& entry) {
            const auto* tablet = Self->FindTablet(entry.first);
            return entry.second.first == newOwnerId && tablet && IsMatch(*tablet, request) && IsAbleToMigrate(*tablet);
        });
        ui32 seizedTablets = 0;
        for (auto& [tabletId, tablet] : Self->Tablets) {
            if (IsMatch(tablet, request) && IsAbleToMigrate(tablet)) {
                const auto reserved = Self->SeizeReservations.find(tabletId);
                if ((reserved == Self->SeizeReservations.end() && retry) ||
                        (reserved != Self->SeizeReservations.end() && reserved->second.first != newOwnerId)) {
                    continue;
                }
                // Pending actor notifications are local to the former Hive.
                TTabletId id = tabletId;
                YDB_LOG_DEBUG("THive::TTxSeizeTablets::Execute migrating tablet",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletId", id},
                    {"newOwnerId", newOwnerId});

                auto tabletRowset = db.Table<Schema::Tablet>().Key(id).Select();
                if (!tabletRowset.IsReady()) {
                    return false;
                }
                if (tabletRowset.EndOfSet()) {
                    YDB_LOG_DEBUG("THive::TTxSeizeTablets::Execute tablet not found in database",
                        {"logPrefix", GetLogPrefix()},
                        {"tabletId", id});
                    continue;
                }

                NKikimrHive::TTabletInfo& tabletInfo = *response.AddTablets();
                tabletInfo.SetTabletID(tabletId);
                tabletInfo.MutableTabletOwner()->SetOwner(tablet.Owner.first);
                tabletInfo.MutableTabletOwner()->SetOwnerIdx(tablet.Owner.second);
                tabletInfo.SetTabletType(tablet.Type);
                tabletInfo.SetState(static_cast<ui32>(tablet.State));
                tabletInfo.SetVolatileState(tablet.GetVolatileState());
                tabletInfo.SetObjectId(tablet.ObjectId.second);
                tabletInfo.SetGeneration(tablet.KnownGeneration);
                ActorIdToProto(tablet.LockedToActor, tabletInfo.MutableLockedToActor());
                tabletInfo.SetLockedReconnectTimeout(tablet.LockedReconnectTimeout.MilliSeconds());
                tabletInfo.SetTabletStorageVersion(tablet.TabletStorageInfo->Version);
                tabletInfo.SetConfirmedStorageVersion(tablet.ConfirmedStorageVersion);
                tabletInfo.SetTabletBootMode(tablet.BootMode);
                tabletInfo.SetBalancerPolicy(tablet.BalancerPolicy);
                for (auto node : tablet.NodeFilter.AllowedNodes) {
                    tabletInfo.AddAllowedNodes(node);
                }
                *tabletInfo.MutableAllowedDataCenters() = tablet.NodeFilter.AllowedDataCenters;
                *tabletInfo.MutableDataCentersPreference() = tablet.DataCentersPreference;
                if (auto categoryId = tabletRowset.GetValueOrDefault<Schema::Tablet::Category>()) {
                    auto* category = tabletInfo.MutablePlacementCategory();
                    category->SetTabletCategoryID(categoryId);
                    category->SetMaxDisconnectTimeout(tablet.Category->MaxDisconnectTimeout);
                    category->SetStickTogetherInDC(tablet.Category->StickTogetherInDC);
                }
                tablet.GetResourceValues().ToProto(tabletInfo.MutableResourceUsage());
                if (tablet.IsBackup) {
                    tabletInfo.SetIsBackup(true);
                }

                TSubDomainKey objectDomain = TSubDomainKey(tabletRowset.GetValueOrDefault<Schema::Tablet::ObjectDomain>());
                tabletInfo.MutableObjectDomain()->CopyFrom(objectDomain);

                TVector<TSubDomainKey> allowedDomains = tabletRowset.GetValueOrDefault<Schema::Tablet::AllowedDomains>();
                for (const auto& allowedDomain : allowedDomains) {
                    tabletInfo.AddAllowedDomains()->CopyFrom(allowedDomain);
                }

                auto tabletChannelRowset = db.Table<Schema::TabletChannel>().Range(tabletId).Select();
                if (!tabletChannelRowset.IsReady())
                    return false;

                while (!tabletChannelRowset.EndOfSet()) {
                    ui32 channelId = tabletChannelRowset.GetValueOrDefault<Schema::TabletChannel::Channel>();
                    NKikimrHive::TTabletChannelInfo& tabletChannelInfo = *tabletInfo.AddTabletChannels();
                    tabletChannelInfo.SetStoragePool(tabletChannelRowset.GetValue<Schema::TabletChannel::StoragePool>());
                    tabletChannelInfo.MutableBinding()->CopyFrom(tabletChannelRowset.GetValueOrDefault<Schema::TabletChannel::Binding>());
                    tabletChannelInfo.SetNeedNewGroup(tabletChannelRowset.GetValueOrDefault<Schema::TabletChannel::NeedNewGroup>());

                    auto tabletChannelGenRowset = db.Table<Schema::TabletChannelGen>().Range(tabletId, channelId).Select();
                    if (!tabletChannelGenRowset.IsReady())
                        return false;

                    while (!tabletChannelGenRowset.EndOfSet()) {
                        NKikimrHive::TTabletChannelGenInfo& tabletChannelGenInfo = *tabletChannelInfo.AddHistory();
                        tabletChannelGenInfo.SetGeneration(tabletChannelGenRowset.GetValue<Schema::TabletChannelGen::Generation>());
                        tabletChannelGenInfo.SetGroup(tabletChannelGenRowset.GetValue<Schema::TabletChannelGen::Group>());
                        tabletChannelGenInfo.SetTimestamp(tabletChannelGenRowset.GetValueOrDefault<Schema::TabletChannelGen::Timestamp>());
                        tabletChannelGenInfo.SetVersion(tabletChannelGenRowset.GetValueOrDefault<Schema::TabletChannelGen::Version>());
                        if (!tabletChannelGenRowset.Next())
                            return false;
                    }

                    if (!tabletChannelRowset.Next())
                        return false;
                }

                auto tabletFollowerGroupRowset = db.Table<Schema::TabletFollowerGroup>().Range(tabletId).Select();
                if (!tabletFollowerGroupRowset.IsReady())
                    return false;

                while (!tabletFollowerGroupRowset.EndOfSet()) {
                    NKikimrHive::TFollowerGroup& followerGroup = *tabletInfo.AddFollowerGroups();
                    followerGroup.SetFollowerCount(tabletFollowerGroupRowset.GetValueOrDefault<Schema::TabletFollowerGroup::FollowerCount>());
                    followerGroup.SetAllowLeaderPromotion(tabletFollowerGroupRowset.GetValueOrDefault<Schema::TabletFollowerGroup::AllowLeaderPromotion>());
                    followerGroup.SetAllowClientRead(tabletFollowerGroupRowset.GetValueOrDefault<Schema::TabletFollowerGroup::AllowClientRead>());
                    followerGroup.SetRequireAllDataCenters(tabletFollowerGroupRowset.GetValueOrDefault<Schema::TabletFollowerGroup::RequireAllDataCenters>());
                    followerGroup.SetLocalNodeOnly(tabletFollowerGroupRowset.GetValueOrDefault<Schema::TabletFollowerGroup::LocalNodeOnly>());
                    for (auto node : tabletFollowerGroupRowset.GetValueOrDefault<Schema::TabletFollowerGroup::AllowedNodes>()) {
                        followerGroup.AddAllowedNodeIDs(node);
                    }
                    const auto dcs = tabletFollowerGroupRowset.GetValueOrDefault<Schema::TabletFollowerGroup::NewAllowedDataCenterIds>();
                    followerGroup.MutableAllowedDataCenters()->CopyFrom(dcs.GetDataCenter());
                    followerGroup.SetRequireDifferentNodes(tabletFollowerGroupRowset.GetValueOrDefault<Schema::TabletFollowerGroup::RequireDifferentNodes>());
                    followerGroup.SetFollowerCountPerDataCenter(tabletFollowerGroupRowset.GetValueOrDefault<Schema::TabletFollowerGroup::FollowerCountPerDataCenter>());
                    if (!tabletFollowerGroupRowset.Next()) {
                        return false;
                    }
                }

                if (++seizedTablets >= Request->Get()->Record.GetMaxTabletsToSeize()) {
                    break;
                }
            }
        }
        // A page fault while reading a later tablet must not leave a partial
        // reservation in memory.
        const auto reservation = std::make_pair(newOwnerId, response.GetTransferId());
        for (const auto& info : response.GetTablets()) {
            const auto id = info.GetTabletID();
            Self->Tablets.at(id).SeizedByChild = true;
            Self->SeizeReservations[id] = reservation;
            db.Table<Schema::Tablet>().Key(id).Update(
                NIceDb::TUpdate<Schema::Tablet::SeizedByChild>(true),
                NIceDb::TUpdate<Schema::Tablet::SeizeReservation>(reservation));
        }
        return true;
    }

    void Complete(const TActorContext& txc) override {
        YDB_LOG_DEBUG("THive::TTxSeizeTablets::Complete",
            {"logPrefix", GetLogPrefix()},
            {"requestRecord", Request->Get()->Record});
        txc.Send(Request->Sender, Response.Release(), 0, Request->Cookie);
    }
};

ITransaction* THive::CreateSeizeTablets(TEvHive::TEvSeizeTablets::TPtr event) {
    return new TTxSeizeTablets(THolder(std::move(event.Release())), this);
}

} // NHive
} // NKikimr
