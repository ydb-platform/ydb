#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxBlockStorageResult : public TTransactionBase<THive> {
    TEvTabletBase::TEvBlockBlobStorageResult::TPtr Result;
    TTabletId TabletId;
    TSideEffects SideEffects;
    THive::TRemovedHistoryGroups RemovedGroups;
public:
    TTxBlockStorageResult(TEvTabletBase::TEvBlockBlobStorageResult::TPtr& ev, THive* hive)
        : TBase(hive)
        , Result(ev)
        , TabletId(Result->Get()->TabletId)
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_BLOCK_STORAGE_RESULT; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        SideEffects.Reset(Self->SelfId());
        TEvTabletBase::TEvBlockBlobStorageResult* msg = Result->Get();
        YDB_LOG_DEBUG("THive::TTxBlockStorageResult::Execute processing block storage result",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", TabletId},
            {"replyStatus", NKikimrProto::EReplyStatus_Name(msg->Status)});
        TLeaderTabletInfo* tablet = Self->FindTabletEvenInDeleting(TabletId);
        if (tablet != nullptr) {
            NIceDb::TNiceDb db(txc.DB);
            if (msg->Status == NKikimrProto::OK
                    || msg->Status == NKikimrProto::RACE
                    || msg->Status == NKikimrProto::BLOCKED
                    || msg->Status == NKikimrProto::NO_GROUP
                    || (msg->Status == NKikimrProto::ALREADY && tablet->IsDeleting())) {
                if (tablet->IsDeleting()) {
                    if (msg->Status != NKikimrProto::EReplyStatus::OK) {
                        YDB_LOG_WARN("THive::TTxBlockStorageResult::Execute unexpected status for deleting tablet",
                            {"logPrefix", GetLogPrefix()},
                            {"replyStatus", NKikimrProto::EReplyStatus_Name(msg->Status)},
                            {"tabletId", tablet->Id});
                    }
                    for (TFollowerTabletInfo& follower : tablet->Followers) {
                        follower.InitiateStop(SideEffects, EHiveEventReason::Deleting);
                    }
                    SideEffects.Send(Self->SelfId(), new TEvHive::TEvInitiateDeleteStorage(tablet->Id));
                } else {
                    tablet->ConfirmedStorageVersion = tablet->TabletStorageInfo->Version;
                    if (tablet->ChannelProfileNewGroup.any()) {
                        tablet->State = ETabletState::GroupAssignment;
                    } else {
                        tablet->State = ETabletState::ReadyToWork;
                    }
                    db.Table<Schema::Tablet>().Key(tablet->Id).Update(
                        NIceDb::TUpdate<Schema::Tablet::State>(tablet->State),
                        NIceDb::TUpdate<Schema::Tablet::ConfirmedStorageVersion>(
                            tablet->ConfirmedStorageVersion));
                    if (tablet->ChannelProfileNewGroup.none()) {
                        tablet->NotifyStorageInfo(SideEffects);
                    }
                    if (tablet->IsReadyToAssignGroups()) {
                        tablet->InitiateAssignTabletGroups();
                    } else if (tablet->IsBootingSuppressed()) {
                        // Use best effort to kill currently running tablet
                        SideEffects.Register(CreateTabletKiller(TabletId, /* nodeId */ 0, tablet->KnownGeneration));
                        // Externally booted tablets might not be sending restart notifications, so the best way to do it is here
                        // just like we do in TTxReassignGroups for Async requests.
                        // BlockStorage result at least tells us that the older tablet can't write anymore and should be restarted shortly (unless it's stopped).
                        tablet->NotifyOnRestart("external restart", SideEffects);
                    } else {
                        Self->Execute(Self->CreateForceRestartTablet(tablet->GetFullTabletId()));
                    }
                }
            } else if ((msg->Status == NKikimrProto::ERROR || msg->Status == NKikimrProto::ALREADY)
                    && tablet->IsReadyToBlockStorage()
                    && msg->ActualGeneration >= tablet->GetBlockStorageGeneration()) {
                // The group is already blocked at our generation or above, so a tablet might have run with the old storage info.
                // Our own partially applied block also reports our generation, so a quorum failure may get here too,
                // which is safe, since unconfirmed storage info has not been published yet.
                Y_ABORT_UNLESS(!msg->IsTabletStorageInfoVersionObsolete); // only Hive can increment version, it cannot be obsolete
                ui32 confirmedVersion = tablet->ConfirmedStorageVersion;

                struct THistoryEntry {
                    ui32 Channel;
                    ui32 Generation;
                    TStorageGroupId Group;
                };
                TVector<THistoryEntry> entries;
                auto rowset = db.Table<Schema::TabletChannelGen>().Range(tablet->Id).Select();
                if (!rowset.IsReady()) {
                    return false;
                }
                while (!rowset.EndOfSet()) {
                    const ui32 generation = static_cast<ui32>(
                        rowset.GetValue<Schema::TabletChannelGen::Generation>());
                    const ui32 version =
                        rowset.GetValueOrDefault<Schema::TabletChannelGen::Version>();
                    if (!rowset.GetValueOrDefault<Schema::TabletChannelGen::DeletedAtGeneration>()
                            && version > confirmedVersion) {
                        entries.push_back({
                            .Channel = static_cast<ui32>(
                                rowset.GetValue<Schema::TabletChannelGen::Channel>()),
                            .Generation = generation,
                            .Group = static_cast<TStorageGroupId>(rowset.GetValue<Schema::TabletChannelGen::Group>()),
                        });
                    }
                    if (!rowset.Next()) {
                        return false;
                    }
                }

                std::unordered_set<ui32> affectedChannels;
                for (const auto& entry : entries) {
                    affectedChannels.insert(entry.Channel);
                }
                for (ui32 channel : affectedChannels) {
                    tablet->ReleaseAllocationUnit(channel);
                }
                for (const auto& entry : entries) {
                    db.Table<Schema::TabletChannelGen>().Key(
                        tablet->Id, entry.Channel, entry.Generation).Delete();
                    if (entry.Channel < tablet->TabletStorageInfo->Channels.size()) {
                        auto& channel = tablet->TabletStorageInfo->Channels[entry.Channel];
                        auto& pool = Self->GetStoragePool(tablet->GetChannelStoragePoolName(channel));
                        pool.BeginHistoryRemoval({tablet->Id, entry.Channel, entry.Generation}, entry.Group, RemovedGroups[pool.Name]);
                        auto& history = channel.History;
                        auto& histogram =
                            Self->TabletCounters->Percentile()[NHive::COUNTER_TABLET_CHANNEL_HISTORY_SIZE];
                        if (!history.empty()) {
                            histogram.DecrementFor(history.size());
                        }
                        std::erase_if(history, [&](const auto& item) {
                            return item.FromGeneration == entry.Generation;
                        });
                        if (!history.empty()) {
                            histogram.IncrementFor(history.size());
                        }
                    }
                }
                for (ui32 channel : affectedChannels) {
                    tablet->ChannelProfileNewGroup.set(channel);
                    db.Table<Schema::TabletChannel>().Key(tablet->Id, channel).Update(
                        NIceDb::TUpdate<Schema::TabletChannel::NeedNewGroup>(true));
                    tablet->AcquireAllocationUnit(channel);
                }

                Y_ABORT_UNLESS(msg->ActualGeneration < Max<ui32>());
                tablet->KnownGeneration = Max(tablet->KnownGeneration, msg->ActualGeneration + 1);
                tablet->ChannelProfileReassignReason =
                    NKikimrHive::TEvReassignTablet::HIVE_REASSIGN_REASON_NO;
                tablet->State = ETabletState::GroupAssignment;
                db.Table<Schema::Tablet>().Key(tablet->Id).Update(
                    NIceDb::TUpdate<Schema::Tablet::ConfirmedStorageVersion>(confirmedVersion),
                    NIceDb::TUpdate<Schema::Tablet::KnownGeneration>(tablet->KnownGeneration),
                    NIceDb::TUpdate<Schema::Tablet::ReassignReason>(
                        tablet->ChannelProfileReassignReason),
                    NIceDb::TUpdate<Schema::Tablet::State>(ETabletState::GroupAssignment));

                YDB_LOG_WARN("THive::TTxBlockStorageResult::Execute rolling back unconfirmed storage",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletId", TabletId},
                    {"replyStatus", NKikimrProto::EReplyStatus_Name(msg->Status)},
                    {"storageVersion", tablet->TabletStorageInfo->Version},
                    {"confirmedStorageVersion", confirmedVersion},
                    {"actualGeneration", msg->ActualGeneration},
                    {"affectedChannels", affectedChannels});
                tablet->InitiateAssignTabletGroups();
            } else {
                YDB_LOG_WARN("THive::TTxBlockStorageResult::Execute retrying block storage operation",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletId", TabletId},
                    {"replyStatus", NKikimrProto::EReplyStatus_Name(msg->Status)},
                    {"errorReason", msg->ErrorReason});
                if (tablet->IsDeleting()) {
                    --Self->DeleteTabletInProgress;
                    Self->UpdateCounterTabletsDeleting();
                }
                SideEffects.Schedule(TDuration::MilliSeconds(1000), new TEvHive::TEvInitiateBlockStorage(tablet->Id));
            }
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        TEvTabletBase::TEvBlockBlobStorageResult* msg = Result->Get();
        YDB_LOG_DEBUG("THive::TTxBlockStorageResult::Complete",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", TabletId},
            {"replyStatus", NKikimrProto::EReplyStatus_Name(msg->Status)});
        Self->CompleteHistoryRemovals(RemovedGroups, SideEffects);
        SideEffects.Complete(ctx, Self->Requests);
    }
};

ITransaction* THive::CreateBlockStorageResult(TEvTabletBase::TEvBlockBlobStorageResult::TPtr& ev) {
    return new TTxBlockStorageResult(ev, this);
}

} // NHive
} // NKikimr
