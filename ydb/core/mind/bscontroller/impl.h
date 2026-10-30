#pragma once

#include "defs.h"

#include "bsc.h"
#include "backup_pile_configs.h"
#include "cluster_balancing.h"
#include "group_mapper.h"
#include "scheme.h"
#include "mood.h"
#include "types.h"
#include "resources.h"
#include "stat_processor.h"
#include "bridge_sync_counters.h"
#include "bridge_storage.h"
#include "indir.h"
#include "self_heal.h"
#include "storage_pool_stat.h"
#include "database_space.h"
#include "yaml_config_helpers.h"

#include <ydb/core/base/bridge.h>
#include <ydb/core/base/feature_flags_service.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/base/bridge_events.h>
#include <ydb/core/blobstorage/base/pdisk_filter.h>
#include <ydb/core/blobstorage/base/storage_pool_pile_override.h>
#include <ydb/core/blobstorage/base/blobstorage_console_events.h>
#include <ydb/core/blobstorage/base/blobstorage_database_space_events.h>
#include <ydb/core/blobstorage/base/blobstorage_shred_events.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_state.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>
#include <ydb/core/blobstorage/syncer/group_state.h>
#include <ydb/core/mind/table_adapter.h>
#include <ydb/core/tablet/tablet_responsiveness_pinger.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/util/backoff.h>

#include <ydb/core/protos/blobstorage_base.pb.h>
#include <ydb/core/protos/counters_bs_controller.pb.h>

#include <ydb/library/aclib/aclib.h>

#include <util/generic/hash_multi_map.h>

#include <array>
#include <expected>
#include <list>
#include <unordered_map>

inline IOutputStream& operator <<(IOutputStream& o, NKikimr::TErasureType::EErasureSpecies p) {
    return o << NKikimr::TErasureType::ErasureSpeciesName(p);
}

namespace NKikimr {

namespace NBsController {

class TGroupGeometryInfo;

using NTabletFlatExecutor::TTabletExecutedFlat;
using NTabletFlatExecutor::ITransaction;
using NTabletFlatExecutor::TTransactionBase;
using NTabletFlatExecutor::TTransactionContext;

class TRequestCounter {
    TTabletCountersBase *Counters;
    THPTimer Timer;
    int MicrosecIndex;

public:
    TRequestCounter(TTabletCountersBase *counters, int microsecIndex)
        : Counters(counters)
        , MicrosecIndex(microsecIndex)
    {}

    ~TRequestCounter() {
        TDuration passed = TDuration::Seconds(Timer.Passed());
        Counters->Cumulative()[MicrosecIndex].Increment(passed.MicroSeconds());
    }
};

class TBlobStorageController : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TBlobStorageController>>, public TTabletExecutedFlat {
public:
    using THostConfigId = Schema::HostConfig::TKey::Type;
    using THostId = std::tuple<TString, i32>; // (Host, IcPort) identifier

    class TTxInitScheme;
    class TTxMigrate;
    class TTxLoadEverything;
    class TTxMonEvent_OperationLog;
    class TTxMonEvent_OperationLogEntry;
    class TTxMonEvent_HealthEvents;
    class TTxMonEvent_SetDown;
    class TTxMonEvent_GetDown;
    class TTxUpdateDiskMetrics;
    class TTxUpdateDatabaseSpace;
    class TTxGroupMetricsExchange;
    class TTxNodeReport;
    class TTxUpdateSeenOperational;
    class TTxUpdateEnableConfigV2;
    class TTxConfigCmd;
    class TTxCommitConfig;
    class TTxProposeGroupKey;
    class TTxRegisterNode;
    class TTxGetGroup;
    class TTxRequestControllerInfo;
    class TTxSelectGroups;
    class TTxDropDonor;
    class TTxScrubStart;
    class TTxScrubQuantumFinished;
    class TTxUpdateLastSeenReady;
    class TTxUpdateNodeDrives;
    class TTxUpdateNodeDisconnectTimestamp;
    class TTxUpdateShred;
    class TTxCheckUnsynced;
    class TTxConvertToBridge;
    class TTxUpdateBridgeGroupModes;
    class TTxBridgePileOperation;
    class TTxAddBridgePile;
    class TTxRemoveBridgePile;
    class TTxBridgeRollback;
    class TTxUpdatePileOverrides;
    class TTxUpdateBackupPileConfigs;
    void UpdateBackupPileConfigs();
    std::map<TBridgePileId, TBackupPileConfigs> BackupPileConfigs;
    bool BackupPileConfigCheckScheduled = false;
    bool BackupPileConfigRecheck = false;
    class TTxUpdateBridgeGroupInfo;
    class TTxUpdateBridgeSyncState;
    class TTxCleanupStaleStorageEntries;
    class TTxListDDiskInfoTablets;
    class TTxGetDDiskInfoTablet;

    class TVSlotInfo;
    class TPDiskInfo;
    class TGroupInfo;
    class TConfigState;
    class TGroupSelector;
    class TGroupFitter;
    class TSelfHealActor;
    struct TStaticGroupInfo;

    using TVSlotReadyTimestampQ = std::list<std::pair<TMonotonic, TVSlotInfo*>>;

    // VDisk will be considered READY during this period after reporting its READY state
    static constexpr TDuration ReadyStablePeriod = TDuration::Seconds(15);

    class TVSlotInfo : public TIndirectReferable<TVSlotInfo> {
    public:
        using Table = Schema::VSlot;

        const TVSlotId VSlotId;
        TIndirectReferable<TPDiskInfo>::TPtr PDisk; // PDisk this slot resides on
        TGroupId GroupId = TGroupId::Zero();
        Table::GroupGeneration::Type GroupPrevGeneration = 0;
        Table::GroupGeneration::Type GroupGeneration = 0;
        Table::Category::Type Kind = NKikimrBlobStorage::TVDiskKind::Default;
        Table::RingIdx::Type RingIdx = 0;
        Table::FailDomainIdx::Type FailDomainIdx = 0;
        Table::VDiskIdx::Type VDiskIdx = 0;
        Table::Mood::Type Mood;
        TIndirectReferable<TGroupInfo>::TPtr Group; // group to which this VSlot belongs (or nullptr if it doesn't belong to any)
        THashSet<TVSlotId> Donors; // a set of alive donors for this disk (which are not being deleted)
        TInstant LastSeenReady;
        TInstant LastGotReplicating;
        TDuration ReplicationTime;
        Table::DDiskNumVChunksClaimed::Type DDiskNumVChunksClaimed;
        Table::PersistentBufferRefs::Type PersistentBufferRefs;

        // volatile state
        mutable NKikimrBlobStorage::TVDiskMetrics PersistedMetrics;
        mutable NKikimrBlobStorage::TVDiskMetrics Metrics;
        mutable bool MetricsCommitted = false; // at least once since restart
        mutable ui64 LastMetricsSequence = 0; // MetricsSequence of the last applied report from the node's warden
        mutable TResourceRawValues DiskResourceValues;
        mutable TResourceRawValues MaximumResourceValues{
            1ULL << 40, // 1 TB
        };

        // not persistent field; set only when VSlot is scheduled for deletion
        std::optional<TBoxStoragePoolId> DeletedFromStoragePoolId;

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // VDisk status management
        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    private:
        TVSlotReadyTimestampQ& VSlotReadyTimestampQ;
        TVSlotReadyTimestampQ::iterator VSlotReadyTimestampIter;

    public:
        std::optional<NKikimrBlobStorage::EVDiskStatus> VDiskStatus;
        TMonotonic VDiskStatusTimestamp;
        bool IsReady = false;
        bool OnlyPhantomsRemain = false;

    public:
        void SetStatus(NKikimrBlobStorage::EVDiskStatus status, TMonotonic now, TInstant instant, bool onlyPhantomsRemain,
                TBlobStorageController *controller) {
            if (status != VDiskStatus) {
                if (status == NKikimrBlobStorage::EVDiskStatus::REPLICATING) { // became "replicating"
                    LastGotReplicating = instant;
                } else if (VDiskStatus == NKikimrBlobStorage::EVDiskStatus::REPLICATING) { // was "replicating"
                    Y_DEBUG_ABORT_UNLESS(LastGotReplicating != TInstant::Zero());
                    ReplicationTime += instant - LastGotReplicating;
                    LastGotReplicating = {};
                }
                if (status == NKikimrBlobStorage::EVDiskStatus::READY) {
                    ReplicationTime = TDuration::Zero();
                }
                if (IsReady) {
                    LastSeenReady = instant;
                }

                VDiskStatus = status;
                IsReady = false;
                if (status == NKikimrBlobStorage::EVDiskStatus::READY) {
                    PutInVSlotReadyTimestampQ(now);
                } else {
                    DropFromVSlotReadyTimestampQ();
                }
                if (const_cast<TGroupInfo&>(*Group).CalculateGroupStatus()) {
                    controller->SysViewChangedGroups.insert(Group->ID);
                    if (const auto proxy = Group->BridgeProxyGroupId) {
                        controller->SysViewChangedGroups.insert(*proxy);
                    }
                }
            }
            OnlyPhantomsRemain = status == NKikimrBlobStorage::EVDiskStatus::REPLICATING && onlyPhantomsRemain;
        }

        NKikimrBlobStorage::EVDiskStatus GetStatus() const {
            return VDiskStatus.value_or(NKikimrBlobStorage::EVDiskStatus::ERROR);
        }

        bool IsReplicatingWithPhantomsOnly() const {
            return GetStatus() == NKikimrBlobStorage::EVDiskStatus::REPLICATING && OnlyPhantomsRemain;
        }

        void PutInVSlotReadyTimestampQ(TMonotonic now) {
            const TMonotonic readyAfter = now + ReadyStablePeriod; // vdisk will be treated as READY one shortly, but not now
            Y_ABORT_UNLESS(VSlotReadyTimestampIter == TVSlotReadyTimestampQ::iterator());
            Y_ABORT_UNLESS(Group);
            Y_DEBUG_ABORT_UNLESS(VSlotReadyTimestampQ.empty() || VSlotReadyTimestampQ.back().first <= readyAfter);
            VSlotReadyTimestampIter = VSlotReadyTimestampQ.emplace(VSlotReadyTimestampQ.end(), readyAfter, this);
        }

        void DropFromVSlotReadyTimestampQ() {
            if (VSlotReadyTimestampIter != TVSlotReadyTimestampQ::iterator()) {
                VSlotReadyTimestampQ.erase(VSlotReadyTimestampIter);
                ResetVSlotReadyTimestampIter();
            }
        }

        void ResetVSlotReadyTimestampIter() {
            VSlotReadyTimestampIter = {};
        }

        bool IsInVSlotReadyTimestampQ() const {
            return VSlotReadyTimestampIter != TVSlotReadyTimestampQ::iterator();
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        template<typename T>
        static void Apply(TBlobStorageController* /*controller*/, T&& callback) {
            static TTableAdapter<Table, TVSlotInfo,
                    Table::Category,
                    Table::GroupID,
                    Table::GroupGeneration,
                    Table::RingIdx,
                    Table::FailDomainIdx,
                    Table::VDiskIdx,
                    Table::GroupPrevGeneration,
                    Table::Mood,
                    Table::LastSeenReady,
                    Table::LastGotReplicating,
                    Table::ReplicationTime,
                    Table::DDiskNumVChunksClaimed,
                    Table::PersistentBufferRefs
                > adapter(
                    &TVSlotInfo::Kind,
                    &TVSlotInfo::GroupId,
                    &TVSlotInfo::GroupGeneration,
                    &TVSlotInfo::RingIdx,
                    &TVSlotInfo::FailDomainIdx,
                    &TVSlotInfo::VDiskIdx,
                    &TVSlotInfo::GroupPrevGeneration,
                    &TVSlotInfo::Mood,
                    &TVSlotInfo::LastSeenReady,
                    &TVSlotInfo::LastGotReplicating,
                    &TVSlotInfo::ReplicationTime,
                    &TVSlotInfo::DDiskNumVChunksClaimed,
                    &TVSlotInfo::PersistentBufferRefs
                );
            callback(&adapter);
        }

        TVSlotInfo() = delete;

        TVSlotInfo(TVSlotId vSlotId, TPDiskInfo *pdisk, TGroupId groupId, Table::GroupGeneration::Type groupPrevGeneration,
                Table::GroupGeneration::Type groupGeneration, Table::Category::Type kind, Table::RingIdx::Type ringIdx,
                Table::FailDomainIdx::Type failDomainIdx, Table::VDiskIdx::Type vDiskIdx, Table::Mood::Type mood,
                TGroupInfo *group, TVSlotReadyTimestampQ *vslotReadyTimestampQ, TInstant lastSeenReady,
                TDuration replicationTime, Table::DDiskNumVChunksClaimed::Type ddiskNumVChunksClaimed,
                Table::PersistentBufferRefs::Type persistentBufferRefs); // implemented in bsc.cpp

        // is the slot being deleted (marked as deleted)
        bool IsBeingDeleted() const {
            return Mood == TMood::Delete;
        }

        void ScheduleForDeletion(TBoxStoragePoolId deletedFromStoragePoolId) {
            Y_ABORT_UNLESS(!IsBeingDeleted());
            Mood = TMood::Delete;
            GroupPrevGeneration = std::exchange(GroupGeneration, 0);
            Group = nullptr;
            DeletedFromStoragePoolId = deletedFromStoragePoolId;
        }

        void MakeDonorFor(TVSlotInfo *newSlot) {
            Y_ABORT_UNLESS(newSlot);
            Y_ABORT_UNLESS(!IsBeingDeleted());
            Y_ABORT_UNLESS(GroupId == newSlot->GroupId);
            Y_ABORT_UNLESS(GetShortVDiskId() == newSlot->GetShortVDiskId());
            Mood = TMood::Donor;
            Group = nullptr; // we are not part of this group anymore
            Donors.insert(VSlotId);
            Donors.swap(newSlot->Donors);
            Y_ABORT_UNLESS(Donors.empty());
        }

        TVDiskID GetVDiskId() const {
            ui32 generation = IsBeingDeleted() // when the slot is scheduled for deletion, its last known generation is
                ? GroupPrevGeneration          // stored in GroupPrevGeneration
                : GroupGeneration;             // otherwise actual value is held in GroupGeneration
            Y_ABORT_UNLESS(generation);
            return TVDiskID(GroupId, generation, RingIdx, FailDomainIdx, VDiskIdx);
        }

        TVDiskIdShort GetShortVDiskId() const {
            return TVDiskIdShort(RingIdx, FailDomainIdx, VDiskIdx);
        }

        bool IsSameVDisk(const TVDiskID &id) {
            return (GroupId == id.GroupID &&
                    RingIdx == id.FailRealm &&
                    FailDomainIdx == id.FailDomain &&
                    VDiskIdx == id.VDisk);
        }

        void UpdateVDiskMetrics() const {
            DiskResourceValues.DataSize = Metrics.GetAllocatedSize();
            MaximumResourceValues.DataSize = Metrics.GetAvailableSize() + DiskResourceValues.DataSize;
        }

        void UpdateVDiskMetrics(const NKikimrBlobStorage::TVDiskMetrics& vDiskMetrics, i64 *allocatedSizeIncrementPtr,
                bool *statusFlagsChanged) const {
            const ui64 allocatedSizeBefore = Metrics.GetAllocatedSize();
            const ui32 prevStatusFlags = Metrics.GetStatusFlags();
            Metrics.MergeFrom(vDiskMetrics);
            Metrics.DiscardUnknownFields();
            UpdateVDiskMetrics();
            *allocatedSizeIncrementPtr = Metrics.GetAllocatedSize() - allocatedSizeBefore;
            *statusFlagsChanged = prevStatusFlags != Metrics.GetStatusFlags();
        }

        TResourceRawValues GetResourceCurrentValues() const {
            return DiskResourceValues;
        }

        TResourceRawValues GetResourceMaximumValues() const {
            return MaximumResourceValues;
        }

        TString GetStatusString() const {
            TStringStream s;
            const auto status = GetStatus();
            s << NKikimrBlobStorage::EVDiskStatus_Name(status);
            if (status == NKikimrBlobStorage::REPLICATING && OnlyPhantomsRemain) {
                s << "/p";
            }
            return s.Str();
        }

        bool IsOperational() const {
            return GetStatus() >= NKikimrBlobStorage::REPLICATING;
        }

        void OnCommit();
    };

    using TVSlots = TMap<TVSlotId, THolder<TVSlotInfo>>;

    class TPDiskInfo : public TIndirectReferable<TPDiskInfo> {
    public:
        using Table = Schema::PDisk;

        THostId HostId;
        Table::Path::Type Path;
        Table::Category::Type Kind = 0;
        Table::Guid::Type Guid = 0;
        TMaybe<Table::SharedWithOs::Type> SharedWithOs; // null on old versions
        TMaybe<Table::ReadCentric::Type> ReadCentric; // null on old versions
        std::optional<Table::DiskScope::Type> DiskScope; // null when not set in host config
        Table::NextVSlotId::Type NextVSlotId; // null on old versions
        Table::PDiskConfig::Type PDiskConfig;
        bool ShredComplete;
        TBoxId BoxId;
        ui32 ExpectedSlotCount = 0;
        bool HasExpectedSlotCount = false;
        ui64 ExpectedSlotSize = 0;
        bool HasExpectedSlotSize = false;
        ui32 MaxSlots = 0;
        ui32 NumActiveDynamicSlots = 0; // sum of active dynamic VDisk weights; excludes StaticSlotUsage
        ui32 SlotSizeInUnits = 0;
        TMap<Schema::VSlot::VSlotID::Type, TIndirectReferable<TVSlotInfo>::TPtr> VSlotsOnPDisk; // vslots over this PDisk

        bool Operational = false; // set to true when both containing node is connected and Operational is reported in Metrics

        NKikimrBlobStorage::TPDiskMetrics PersistedMetrics; // metrics persisted to storage
        NKikimrBlobStorage::TPDiskMetrics Metrics; // metrics kept in-memory
        TInstant MetricsUpdateTimestamp; // last time of update
        bool MetricsCommitted = false; // at least once since restart

        NKikimrBlobStorage::EDriveStatus Status;
        TInstant StatusTimestamp;
        NKikimrBlobStorage::EDecommitStatus DecommitStatus;
        Table::Mood::Type Mood;
        TString ExpectedSerial;
        TString LastSeenSerial;
        TString LastSeenPath;
        ui32 StaticSlotUsage = 0; // number of static VDisks on this PDisk, kept in sync with storage config

        bool ShredInProgress = false; // set to true when shredding is started for this disk

        NKikimrBlobStorage::TMaintenanceStatus::E MaintenanceStatus;

        template<typename T>
        static void Apply(TBlobStorageController* /*controller*/, T&& callback) {
            static TTableAdapter<Table, TPDiskInfo,
                    Table::Path,
                    Table::Category,
                    Table::Guid,
                    Table::SharedWithOs,
                    Table::ReadCentric,
                    Table::NextVSlotId,
                    Table::PDiskConfig,
                    Table::Status,
                    Table::Timestamp,
                    Table::Mood,
                    Table::ExpectedSerial,
                    Table::LastSeenSerial,
                    Table::LastSeenPath,
                    Table::DecommitStatus,
                    Table::ShredComplete,
                    Table::MaintenanceStatus,
                    Table::DiskScope
                > adapter(
                    &TPDiskInfo::Path,
                    &TPDiskInfo::Kind,
                    &TPDiskInfo::Guid,
                    &TPDiskInfo::SharedWithOs,
                    &TPDiskInfo::ReadCentric,
                    &TPDiskInfo::NextVSlotId,
                    &TPDiskInfo::PDiskConfig,
                    &TPDiskInfo::Status,
                    &TPDiskInfo::StatusTimestamp,
                    &TPDiskInfo::Mood,
                    &TPDiskInfo::ExpectedSerial,
                    &TPDiskInfo::LastSeenSerial,
                    &TPDiskInfo::LastSeenPath,
                    &TPDiskInfo::DecommitStatus,
                    &TPDiskInfo::ShredComplete,
                    &TPDiskInfo::MaintenanceStatus,
                    &TPDiskInfo::DiskScope
                );
            callback(&adapter);
        }

        TPDiskInfo(THostId hostId,
                   Table::Path::Type path,
                   Table::Category::Type kind,
                   Table::Guid::Type guid,
                   TMaybe<Table::SharedWithOs::Type> sharedWithOs,
                   TMaybe<Table::ReadCentric::Type> readCentric,
                   std::optional<Table::DiskScope::Type> diskScope,
                   Table::NextVSlotId::Type nextVSlotId,
                   Table::PDiskConfig::Type pdiskConfig,
                   TBoxId boxId,
                   ui32 defaultMaxSlots,
                   NKikimrBlobStorage::EDriveStatus status,
                   TInstant statusTimestamp,
                   NKikimrBlobStorage::EDecommitStatus decommitStatus,
                   Table::Mood::Type mood,
                   const TString& expectedSerial,
                   const TString& lastSeenSerial,
                   const TString& lastSeenPath,
                   ui32 staticSlotUsage,
                   bool shredComplete,
                   NKikimrBlobStorage::TMaintenanceStatus::E maintenanceStatus)
            : HostId(hostId)
            , Path(path)
            , Kind(kind)
            , Guid(guid)
            , SharedWithOs(sharedWithOs)
            , ReadCentric(readCentric)
            , DiskScope(diskScope)
            , NextVSlotId(nextVSlotId)
            , PDiskConfig(std::move(pdiskConfig))
            , ShredComplete(shredComplete)
            , BoxId(boxId)
            , Status(status)
            , StatusTimestamp(statusTimestamp)
            , DecommitStatus(decommitStatus)
            , Mood(mood)
            , ExpectedSerial(expectedSerial)
            , LastSeenSerial(lastSeenSerial)
            , LastSeenPath(lastSeenPath)
            , StaticSlotUsage(staticSlotUsage)
            , MaintenanceStatus(maintenanceStatus)
        {
            ExtractConfig(defaultMaxSlots);
        }

        void ExtractConfig(ui32 defaultMaxSlots) {
            ExpectedSlotCount = defaultMaxSlots;
            HasExpectedSlotCount = false;
            ExpectedSlotSize = 0;
            HasExpectedSlotSize = false;
            MaxSlots = 0;
            SlotSizeInUnits = 0;

            NKikimrBlobStorage::TPDiskConfig pdiskConfig;
            if (pdiskConfig.ParseFromString(PDiskConfig)) {
                if (pdiskConfig.HasExpectedSlotCount()) {
                    ExpectedSlotCount = pdiskConfig.GetExpectedSlotCount();
                    HasExpectedSlotCount = true;
                }
                if (pdiskConfig.HasSlotSizeInUnits()) {
                    SlotSizeInUnits = pdiskConfig.GetSlotSizeInUnits();
                }
                if (pdiskConfig.HasExpectedSlotSize() && pdiskConfig.GetExpectedSlotSize()) {
                    ExpectedSlotSize = pdiskConfig.GetExpectedSlotSize();
                    HasExpectedSlotSize = true;
                }
                if (pdiskConfig.HasMaxSlots()) {
                    MaxSlots = pdiskConfig.GetMaxSlots();
                }
                if (HasExpectedSlotSize && !HasExpectedSlotCount) {
                    ExpectedSlotCount = 0;
                }
            }
        }

        bool SlotSpaceEnforced(TBlobStorageController& self) const {
            return TGroupMapper::SlotSpaceEnforced(Metrics, self.PDiskSpaceColorBorder);
        }

        bool HasFullMetrics() const {
            return Metrics.GetTotalSize()
                && Metrics.HasMaxIOPS()
                && Metrics.HasMaxReadThroughput()
                && Metrics.HasMaxWriteThroughput();
        }

        bool UpdatePDiskMetrics(const NKikimrBlobStorage::TPDiskMetrics& pDiskMetrics, TInstant now) {
            const bool hadMetrics = HasFullMetrics();
            Metrics.CopyFrom(pDiskMetrics);
            MetricsUpdateTimestamp = now;
            return !hadMetrics && HasFullMetrics(); // true if metrics have just arrived
        }

        void UpdateOperational(bool nodeConnected) {
            Operational = TGroupMapper::IsPDiskOperational(nodeConnected, &Metrics);
        }

        ESelfHealReassignmentPriority GetSelfHealReassignmentPriority() const {
            if (Status == NKikimrBlobStorage::EDriveStatus::FAULTY ||
                    Status == NKikimrBlobStorage::EDriveStatus::TO_BE_REMOVED) {
                return ESelfHealReassignmentPriority::DriveStatus;
            } else if (DecommitStatus == NKikimrBlobStorage::EDecommitStatus::DECOMMIT_IMMINENT) {
                return ESelfHealReassignmentPriority::DecommitStatus;
            } else if (MaintenanceStatus ==
                    NKikimrBlobStorage::TMaintenanceStatus::LONG_TERM_MAINTENANCE_PLANNED) {
                return ESelfHealReassignmentPriority::MaintenanceStatus;
            } else {
                return ESelfHealReassignmentPriority::None;
            }
        }

        bool UsableInTermsOfDecommission(bool isSelfHealReasonDecommit) const {
            return TGroupMapper::UsableInTermsOfDecommission(DecommitStatus, isSelfHealReasonDecommit);
        }

        bool BadInTermsOfSelfHeal() const {
            return Status == NKikimrBlobStorage::EDriveStatus::FAULTY
                || Status == NKikimrBlobStorage::EDriveStatus::INACTIVE;
        }

        auto GetSelfHealStatusTuple() const {
            return std::make_tuple(GetSelfHealReassignmentPriority(), BadInTermsOfSelfHeal(), Decommitted());
        }

        bool AcceptsNewSlots() const {
            return TGroupMapper::AcceptsNewSlots(Status, MaintenanceStatus);
        }

        bool Decommitted() const {
            return TGroupMapper::IsDecommitted(DecommitStatus);
        }

        bool HasGoodExpectedStatus() const {
            switch (Status) {
                case NKikimrBlobStorage::EDriveStatus::UNKNOWN:
                case NKikimrBlobStorage::EDriveStatus::BROKEN:
                case NKikimrBlobStorage::EDriveStatus::INACTIVE:
                case NKikimrBlobStorage::EDriveStatus::FAULTY:
                case NKikimrBlobStorage::EDriveStatus::TO_BE_REMOVED:
                    return false;

                case NKikimrBlobStorage::EDriveStatus::ACTIVE:
                    return true;

                case NKikimrBlobStorage::EDriveStatus::EDriveStatus_INT_MIN_SENTINEL_DO_NOT_USE_:
                case NKikimrBlobStorage::EDriveStatus::EDriveStatus_INT_MAX_SENTINEL_DO_NOT_USE_:
                    break;
            }
            Y_ABORT("unexpected EDriveStatus");
        }

        void ExtractInferredPDiskSettings(ui32& expectedSlotCount, ui32& slotSizeInUnits) const {
            if (Metrics.HasExpectedSlotCount()) {
                expectedSlotCount = Metrics.GetExpectedSlotCount();
                slotSizeInUnits = Metrics.GetSlotSizeInUnits();
            } else {
                expectedSlotCount = ExpectedSlotCount;
                slotSizeInUnits = SlotSizeInUnits;
            }
        }

        ui32 GetEffectiveExpectedSlotCount() const {
            ui32 expectedSlotCount = 0;
            ui32 slotSizeInUnits = 0;
            ExtractInferredPDiskSettings(expectedSlotCount, slotSizeInUnits);
            return expectedSlotCount;
        }

        ui64 GetEffectiveExpectedSlotSize() const {
            return Metrics.HasExpectedSlotSize() ? Metrics.GetExpectedSlotSize() : ExpectedSlotSize;
        }

        ui32 GetEffectiveSlotSizeInUnits() const {
            // Preserve config-based slot accounting when ExpectedSlotSize is zero.
            ui32 slotSizeInUnits = SlotSizeInUnits;
            // When ExpectedSlotSize is nonzero, prefer SlotSizeInUnits reported by PDisk.
            if (GetEffectiveExpectedSlotSize() != 0 && Metrics.HasSlotSizeInUnits()) {
                slotSizeInUnits = Metrics.GetSlotSizeInUnits();
            }
            return Max(1u, slotSizeInUnits);
        }

        ui32 GetOwnerWeight(ui32 groupSizeInUnits) const {
            // NOTE: when ExpectedSlotSize is zero, uses the config-side
            // SlotSizeInUnits, not the effective (metrics-preferred)
            // one: for unit-size-inferred disks this over-counts
            // occupancy of multi-unit groups (conservative). Switching
            // to the effective value would change accounting when
            // ExpectedSlotSize is zero. When ExpectedSlotSize is
            // nonzero, use the effective value; NumActiveDynamicSlots
            // is recomputed on units changes.
            return TPDiskConfig::GetOwnerWeight(groupSizeInUnits, GetEffectiveSlotSizeInUnits());
        }

        // sum of owner weights over the live vslots with the current weight inputs; must be
        // used to refresh NumActiveDynamicSlots whenever the weight inputs change (see GetOwnerWeight).
        // The group resolver is a parameter because the authoritative group set differs by
        // caller: committed controller state vs an in-flight TConfigState overlay
        template<typename TGroupResolver>
        ui32 ComputeNumActiveDynamicSlots(TGroupResolver&& findGroup) const {
            ui32 numActiveDynamicSlots = 0;
            for (const auto& [vslotId, vslot] : VSlotsOnPDisk) {
                if (!vslot->IsBeingDeleted()) {
                    const auto *group = findGroup(vslot->GroupId);
                    Y_ABORT_UNLESS(group);
                    numActiveDynamicSlots += GetOwnerWeight(group->GroupSizeInUnits);
                }
            }
            return numActiveDynamicSlots;
        }

        TString PathOrSerial() const {
            return Path ? Path : ExpectedSerial;
        }

        void OnCommit();
    };

    using TPDisks = TMap<TPDiskId, THolder<TPDiskInfo>>;

    using TGroupSpecies = std::tuple<Schema::Group::ErasureSpecies::Type,
                                     Schema::Group::DesiredPDiskCategory::Type,
                                     Schema::Group::DesiredVDiskCategory::Type>;

    class TGroupInfo : public TIndirectReferable<TGroupInfo> {
    public:
        using Table = Schema::Group;

        TGroupId ID;
        Table::Generation::Type Generation = 0;
        Table::Owner::Type Owner = 0;
        Table::ErasureSpecies::Type ErasureSpecies = Schema::Group::ErasureSpecies::Type();
        Table::DesiredPDiskCategory::Type DesiredPDiskCategory = 0;
        Table::DesiredVDiskCategory::Type DesiredVDiskCategory = NKikimrBlobStorage::TVDiskKind::Default;
        TMaybe<Table::EncryptionMode::Type> EncryptionMode; // null on old versions
        TMaybe<Table::LifeCyclePhase::Type> LifeCyclePhase; // null on old versions
        TMaybe<Table::MainKeyId::Type> MainKeyId; // null on old versions
        TMaybe<Table::EncryptedGroupKey::Type> EncryptedGroupKey; // null on old versions
        TMaybe<Table::GroupKeyNonce::Type> GroupKeyNonce; // null on old versions
        TMaybe<Table::MainKeyVersion::Type> MainKeyVersion; // null on old verstions
        bool PersistedDown = false; // the value stored in the database
        bool SeenOperational = false;
        bool DDisk = false;

        Table::DecommitStatus::Type DecommitStatus = NKikimrBlobStorage::TGroupDecommitStatus::NONE;

        Table::GroupSizeInUnits::Type GroupSizeInUnits;

        Table::BridgePileId::Type BridgePileId;

        TMaybe<Table::VirtualGroupName::Type> VirtualGroupName;
        TMaybe<Table::VirtualGroupState::Type> VirtualGroupState;
        TMaybe<Table::HiveId::Type> HiveId;
        TMaybe<Table::Database::Type> Database;
        TMaybe<Table::BlobDepotConfig::Type> BlobDepotConfig;
        TMaybe<Table::BlobDepotId::Type> BlobDepotId;
        TMaybe<Table::ErrorReason::Type> ErrorReason;
        TMaybe<Table::NeedAlter::Type> NeedAlter;
        TMaybe<ui64> BackupDesiredRevision;
        TMaybe<ui64> BackupAppliedRevision;
        // Persisted with the group generation by CommitConfigUpdates.
        std::optional<std::array<NKikimrBlobStorage::TDataCenterState::EState, 3>> FailRealmStates;
        std::optional<EMirror3dcGroupState> Mirror3dcState;
        std::optional<NKikimrBlobStorage::TGroupMetrics> GroupMetrics;
        std::optional<NKikimrBlobStorage::TGroupInfo> BridgeGroupInfo; // not synced automatically

        bool Down = false; // is group are down right now (not selectable)
        TVector<TIndirectReferable<TVSlotInfo>::TPtr> VDisksInGroup;
        THashSet<TVSlotId> VSlotsBeingDeleted;
        TGroupLatencyStats LatencyStats;
        TBoxStoragePoolId StoragePoolId;
        mutable TStorageStatusFlags StatusFlags;

        TActorId VirtualGroupSetupMachineId;

        // nodes waiting for this group to become listable
        THashSet<TNodeId> WaitingNodes;

        // topology according to the geometry
        std::shared_ptr<TBlobStorageGroupInfo::TTopology> Topology;

        // a reference to proxy group id when this group is a part of Bridge group
        std::optional<TGroupId> BridgeProxyGroupId;

        struct TGroupStatus {
            // status derived from the actual state of VDisks (IsReady() to be exact)
            NKikimrBlobStorage::TGroupStatus::E OperatingStatus = NKikimrBlobStorage::TGroupStatus::UNKNOWN;
            // status derived by adding underlying PDisk status (some of them are assumed to be not working ones)
            NKikimrBlobStorage::TGroupStatus::E ExpectedStatus = NKikimrBlobStorage::TGroupStatus::UNKNOWN;

            void MakeWorst(NKikimrBlobStorage::TGroupStatus::E operating, NKikimrBlobStorage::TGroupStatus::E expected) {
                OperatingStatus = Max(OperatingStatus, operating);
                ExpectedStatus = Max(ExpectedStatus, expected);
            }

            friend std::strong_ordering operator <=>(const TGroupStatus&, const TGroupStatus&) = default;
        } Status;

        // group status depends on the IsReady value for every VDisk; so it has to be updated every time there is possible
        // change; source of this change include:
        // 1. Node disconnection
        // 2. VDisk status update
        // 3. VSlotReadyUpdate timer hit
        // 4. Group contents change
        //
        // also it depends on the Status of underlying PDisks, so every time their status change, group status has to
        // be recalculated too
        bool CalculateGroupStatus();

        TMirror3dcGroupConfiguration GetMirror3dcConfiguration() const {
            using NKikimrBlobStorage::TDataCenterState;
            using NKikimrBlobStorage::TGroupState;
            constexpr TMirror3dcFailRealmStates allRealmsIncluded{
                TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED};
            return {
                .State = Mirror3dcState.value_or(TGroupState::NORMAL),
                .Realms = FailRealmStates.value_or(allRealmsIncluded),
            };
        }

        // group layout status: whether it is positioned correctly
        bool LayoutCorrect = true;

        void CalculateLayoutStatus(TBlobStorageController* self, const std::function<TGroupGeometryInfo()>& getGeom);

        template<typename T>
        static void Apply(TBlobStorageController* /*controller*/, T&& callback) {
            static TTableAdapter<Table, TGroupInfo,
                    Table::Generation,
                    Table::Owner,
                    Table::ErasureSpecies,
                    Table::DesiredPDiskCategory,
                    Table::DesiredVDiskCategory,
                    Table::EncryptionMode,
                    Table::LifeCyclePhase,
                    Table::MainKeyId,
                    Table::EncryptedGroupKey,
                    Table::GroupKeyNonce,
                    Table::MainKeyVersion,
                    Table::SeenOperational,
                    Table::DecommitStatus,
                    Table::GroupSizeInUnits,
                    Table::BridgePileId,
                    Table::VirtualGroupName,
                    Table::VirtualGroupState,
                    Table::HiveId,
                    Table::Database,
                    Table::BlobDepotConfig,
                    Table::BlobDepotId,
                    Table::ErrorReason,
                    Table::NeedAlter,
                    Table::BackupDesiredRevision,
                    Table::BackupAppliedRevision,
                    Table::BridgeGroupInfo
                > adapter(
                    &TGroupInfo::Generation,
                    &TGroupInfo::Owner,
                    &TGroupInfo::ErasureSpecies,
                    &TGroupInfo::DesiredPDiskCategory,
                    &TGroupInfo::DesiredVDiskCategory,
                    &TGroupInfo::EncryptionMode,
                    &TGroupInfo::LifeCyclePhase,
                    &TGroupInfo::MainKeyId,
                    &TGroupInfo::EncryptedGroupKey,
                    &TGroupInfo::GroupKeyNonce,
                    &TGroupInfo::MainKeyVersion,
                    &TGroupInfo::SeenOperational,
                    &TGroupInfo::DecommitStatus,
                    &TGroupInfo::GroupSizeInUnits,
                    &TGroupInfo::BridgePileId,
                    &TGroupInfo::VirtualGroupName,
                    &TGroupInfo::VirtualGroupState,
                    &TGroupInfo::HiveId,
                    &TGroupInfo::Database,
                    &TGroupInfo::BlobDepotConfig,
                    &TGroupInfo::BlobDepotId,
                    &TGroupInfo::ErrorReason,
                    &TGroupInfo::NeedAlter,
                    &TGroupInfo::BackupDesiredRevision,
                    &TGroupInfo::BackupAppliedRevision,
                    &TGroupInfo::BridgeGroupInfo
                );
            callback(&adapter);
        }

        TGroupInfo(TGroupId id,
                   Schema::Group::Generation::Type generation,
                   Schema::Group::Owner::Type owner,
                   Schema::Group::ErasureSpecies::Type erasureSpecies,
                   Schema::Group::DesiredPDiskCategory::Type desiredPDiskCategory,
                   Schema::Group::DesiredVDiskCategory::Type desiredVDiskCategory,
                   Schema::Group::EncryptionMode::Type encryptionMode,
                   Schema::Group::LifeCyclePhase::Type lifeCyclePhase,
                   Schema::Group::MainKeyId::Type mainKeyId,
                   Schema::Group::EncryptedGroupKey::Type encryptedGroupKey,
                   Schema::Group::GroupKeyNonce::Type groupKeyNonce,
                   Schema::Group::MainKeyVersion::Type mainKeyVersion,
                   Schema::Group::Down::Type down,
                   Schema::Group::SeenOperational::Type seenOperational,
                   Schema::Group::GroupSizeInUnits::Type groupSizeInUnits,
                   Schema::Group::BridgePileId::Type bridgePileId,
                   TBoxStoragePoolId storagePoolId,
                   ui32 numFailRealms,
                   ui32 numFailDomainsPerFailRealm,
                   ui32 numVDisksPerFailDomain,
                   bool ddisk)
            : ID(id)
            , Generation(generation)
            , Owner(owner)
            , ErasureSpecies(erasureSpecies)
            , DesiredPDiskCategory(desiredPDiskCategory)
            , DesiredVDiskCategory(desiredVDiskCategory)
            , EncryptionMode(encryptionMode)
            , LifeCyclePhase(lifeCyclePhase)
            , MainKeyId(mainKeyId)
            , EncryptedGroupKey(encryptedGroupKey)
            , GroupKeyNonce(groupKeyNonce)
            , MainKeyVersion(mainKeyVersion)
            , PersistedDown(down)
            , SeenOperational(seenOperational)
            , DDisk(ddisk)
            , GroupSizeInUnits(groupSizeInUnits)
            , BridgePileId(bridgePileId)
            , Down(PersistedDown)
            , VDisksInGroup(numFailRealms * numFailDomainsPerFailRealm * numVDisksPerFailDomain)
            , StoragePoolId(storagePoolId)
            , Topology(std::make_shared<TBlobStorageGroupInfo::TTopology>(TBlobStorageGroupType(ErasureSpecies),
                numFailRealms, numFailDomainsPerFailRealm, numVDisksPerFailDomain))
        {
            Topology->FinalizeConstruction();
            Y_ABORT_UNLESS(VDisksInGroup.size() == Topology->GetTotalVDisksNum());
        }

        bool Listable() const {
            return VDisksInGroup
                || BridgeGroupInfo
                || (VirtualGroupState
                    && (*VirtualGroupState == NKikimrBlobStorage::EVirtualGroupState::WORKING
                        || *VirtualGroupState == NKikimrBlobStorage::EVirtualGroupState::CREATE_FAILED));
        }

        void ClearVDisksInGroup() {
            std::fill(VDisksInGroup.begin(), VDisksInGroup.end(), nullptr);
        }

        void AddVSlot(const TVSlotInfo *vslot) {
            Y_ABORT_UNLESS(vslot->Group == this);
            const ui32 index = Topology->GetOrderNumber(vslot->GetShortVDiskId());
            Y_ABORT_UNLESS(!VDisksInGroup[index]);
            VDisksInGroup[index] = vslot;
        }

        void FinishVDisksInGroup() {
            for (const TVSlotInfo *slot : VDisksInGroup) {
                Y_ABORT_UNLESS(slot);
            }
        }

        TGroupSpecies GetGroupSpecies() const {
            return TGroupSpecies(ErasureSpecies, DesiredPDiskCategory, DesiredVDiskCategory);
        }

        TResourceRawValues GetResourceCurrentValues() const {
            TResourceRawValues values = {};
            for (const TVSlotInfo *vslot : VDisksInGroup) {
                values += vslot->GetResourceCurrentValues();
            }
            return values;
        }

        NPDisk::EDeviceType GetCommonDeviceType() const {
            if (VDisksInGroup) {
                const NPDisk::EDeviceType type = VDisksInGroup.front()->PDisk->Kind.Type();
                for (const TVSlotInfo *vslot : VDisksInGroup) {
                    if (type != vslot->PDisk->Kind.Type()) {
                        return NPDisk::DEVICE_TYPE_UNKNOWN;
                    }
                }
                return type;
            } else {
                return NPDisk::DEVICE_TYPE_UNKNOWN;
            }
        }

        static unsigned __int128 ScaleGroupResource(ui64 value, size_t numVDisks, TBlobStorageGroupType type);
        ui64 ScaleGroupResource(ui64 value) const;

        bool FillInGroupParameters(NKikimrBlobStorage::TGroupMetrics::TGroupParameters *params,
            TBlobStorageController *self) const;
        bool FillInOwnGroupParameters(NKikimrBlobStorage::TGroupMetrics::TGroupParameters *params) const;
        bool FillInResources(NKikimrBlobStorage::TGroupMetrics::TGroupParameters::TResources *pb, bool useExpectedSlotCount) const;
        bool FillInVDiskResources(NKikimrBlobStorage::TGroupMetrics::TGroupParameters *pb) const;

        void UpdateSeenOperational() {
            TBlobStorageGroupInfo::TGroupFailDomains failed(Topology.get());
            for (const TVSlotInfo *slot : VDisksInGroup) {
                if (!slot->IsOperational()) {
                    failed |= {Topology.get(), {(ui8)slot->RingIdx, (ui8)slot->FailDomainIdx, (ui8)slot->VDiskIdx}};
                }
            }
            if (TBlobStorageGroupInfo::CheckGeometryFailModelForGroupDomains(failed)) {
                SeenOperational = true;
            }
        }

        TStorageStatusFlags GetStorageStatusFlags() const {
            TStorageStatusFlags res;
            for (const TVSlotInfo *slot : VDisksInGroup) {
                if (const auto& m = slot->Metrics; m.HasStatusFlags()) {
                    res.Merge(m.GetStatusFlags());
                }
            }
            return res;
        }

        bool IsPhysicalGroup() const {
            return !BlobDepotId && DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::NONE;
        }

        bool CanPublishRecommissionTarget() const {
            using S = NKikimrBlobStorage::TGroupStatus;
            return !VDisksInGroup.empty() && Status.OperatingStatus >= S::FULL && Status.OperatingStatus <= S::DEGRADED;
        }

        bool IsRecommissionTargetReady() const {
            return !VDisksInGroup.empty() && std::ranges::all_of(VDisksInGroup, [](const TVSlotInfo *slot) {
                return slot->IsReady && slot->Mood == TMood::Normal;
            });
        }

        // Do the writes to this group (to its parts, for a bridged one) go to VDisks? The group to be decommitted keeps
        // taking them until it is switched to BlobDepot (see TBlobStorageGroupInfo::DecommitBlocksWrites).
        bool WritesGoToVDisks() const {
            return !BlobDepotId && (DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::NONE ||
                DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::PENDING);
        }

        // is this group a pile of its own (a group converted from non-bridged one); such group has both its own VDisks
        // and BridgeGroupInfo referencing itself
        bool IsInlinePile() const {
            return BridgeProxyGroupId == ID;
        }

        // is this group a pile of some other bridge proxy group, and hence not visible on its own
        bool IsBridgePileOnly() const {
            return BridgePileId && !IsInlinePile();
        }

        bool IsBackupPileMember() const {
            return IsBridgePileOnly() && VirtualGroupState.Defined();
        }

        bool IsBackupPileMemberAwaitingConfig() const {
            return IsBackupPileMember() && (VirtualGroupState != NKikimrBlobStorage::EVirtualGroupState::WORKING ||
                NeedAlter.GetOrElse(false));
        }

        TBackupPileConfigs::TMemberState GetBackupPileConfigState() const {
            return {BackupDesiredRevision.GetOrElse(0), BackupAppliedRevision, IsBackupPileMemberAwaitingConfig()};
        }

        bool IsDecommitted() const {
            return DecommitStatus != NKikimrBlobStorage::TGroupDecommitStatus::NONE;
        }

        // is this a physical group which is not bridged yet; such group is turned into inline pile when ordinary
        // cluster is being converted into bridged one
        bool IsBridgeConversionCandidate() const {
            return !VDisksInGroup.empty() && !VirtualGroupState && !BlobDepotId && !DDisk && !BridgeGroupInfo &&
                !BridgeProxyGroupId && !BridgePileId;
        }

        bool NeedsMirror3dcRecoveryBeforeBridgeConversion() const {
            using NKikimrBlobStorage::TDataCenterState;
            using NKikimrBlobStorage::TGroupState;
            const auto config = GetMirror3dcConfiguration();
            return ErasureSpecies == TErasureType::ErasureMirror3dc && (config.State != TGroupState::NORMAL ||
                std::ranges::any_of(config.Realms, [](auto state) { return state != TDataCenterState::INCLUDED; }));
        }

        // the bridged group being made ordinary one (its pool is not bridged anymore) keeps its authority part only,
        // the part in the pile is going away then
        bool IsBridgePartDropped(TBridgePileId bridgePileId, bool poolBridgeMode) const {
            if (poolBridgeMode || !BridgeGroupInfo) {
                return false;
            }
            const auto& state = BridgeGroupInfo->GetBridgeGroupState();
            const auto authorityPileId = TBridgePileId::FromProto(&state,
                &NKikimrBridge::TGroupState::GetAuthorityPileId);
            return authorityPileId && authorityPileId != bridgePileId;
        }

        // turn the conversion candidate into inline pile in the pile its VDisks reside in; the group generation has to
        // be bumped (pile generation gets adjusted along with it on commit)
        void MakeInlinePile(TBridgePileId bridgePileId) {
            Y_ABORT_UNLESS(IsBridgeConversionCandidate());
            BridgePileId = bridgePileId;
            BridgeProxyGroupId = ID;
            NBridge::MakeInlinePileGroupState(BridgeGroupInfo.emplace().MutableBridgeGroupState(), ID, Generation,
                bridgePileId);
        }

        // BlobDepotId as reported to node wardens: actual tablet id for working virtual group, zero for virtual group which
        // BlobDepot has failed to be created for, and nothing otherwise
        std::optional<ui64> GetReportedBlobDepotId() const {
            if (VirtualGroupState == NKikimrBlobStorage::EVirtualGroupState::WORKING) {
                Y_ABORT_UNLESS(BlobDepotId);
                return *BlobDepotId;
            } else if (VirtualGroupState == NKikimrBlobStorage::EVirtualGroupState::CREATE_FAILED) {
                return 0;
            } else {
                return std::nullopt;
            }
        }

        // the part of group information reported to node wardens which is changed by virtual group machinery; group
        // generation has to be bumped whenever it changes, otherwise nodes would get different infos of the same generation
        auto GetReportedVirtualGroupState() const {
            return std::make_tuple(GetReportedBlobDepotId(), DecommitStatus);
        }

        // is this an unbridged group having both physical and virtual parts (it is being decommitted or recommissioned);
        // such group can't be bridged, and conversion to bridged cluster is not finished until it loses one of the parts;
        // already bridged group may be decommitted as a whole, it doesn't block anything
        bool BlocksBridgeConversion() const {
            return !VDisksInGroup.empty() && (VirtualGroupState || BlobDepotId) && !BridgeGroupInfo;
        }

        using TGroupFinder = std::function<const TGroupInfo*(TGroupId)>;

        bool IsLayoutCorrect(const TGroupFinder& finder) const {
            if (BridgeGroupInfo) {
                // look for the pile with incorrect layout
                return !NBridge::FindGroupPile(BridgeGroupInfo->GetBridgeGroupState(), [&](TBridgePileId,
                        const NKikimrBridge::TGroupState::TPile& pile) {
                    const auto groupId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                    if (groupId == ID) { // inline pile
                        return !LayoutCorrect;
                    }
                    const TGroupInfo *group = finder(groupId);
                    return !group || !group->IsLayoutCorrect(finder);
                });
            } else {
                return LayoutCorrect;
            }
        }

        TGroupStatus GetStatus(const TGroupFinder& finder, const TBridgeInfo *bridgeInfo) const;

        void OnCommit();
    };

    using TGroups = TMap<TGroupId, THolder<TGroupInfo>>;

    class TNodeInfo {
    public:
        using Table = Schema::Node;

        TActorId ConnectedServerId; // the latest ServerId who sent RegisterNode
        TActorId InterconnectSessionId;
        Table::NextPDiskID::Type NextPDiskID;
        TInstant LastConnectTimestamp;
        TInstant LastDisconnectTimestamp;
        TMonotonic DisconnectedTimestampMono;
        // in-mem only
        std::map<TString, NPDisk::TDriveData> KnownDrives;
        THashSet<TGroupId> WaitingForGroups;
        THashSet<TGroupId> GroupsRequested;
        bool DeclarativePDiskManagement = false;
        bool Registered = false;

        template<typename T>
        static void Apply(TBlobStorageController* /*controller*/, T&& callback) {
            static TTableAdapter<Table, TNodeInfo,
                    Table::NextPDiskID,
                    Table::LastConnectTimestamp,
                    Table::LastDisconnectTimestamp
                > adapter(
                    &TNodeInfo::NextPDiskID,
                    &TNodeInfo::LastConnectTimestamp,
                    &TNodeInfo::LastDisconnectTimestamp
                );
            callback(&adapter);
        }

        TNodeInfo()
            : NextPDiskID(0)
        {}

        TNodeInfo(Table::NextPDiskID::Type nextPDiskID)
            : NextPDiskID(nextPDiskID)
        {}

    };

    struct THostConfigInfo {
        struct TDriveKey {
            Schema::HostConfigDrive::HostConfigId::Type HostConfigId;
            Schema::HostConfigDrive::Path::Type Path;

            TDriveKey() = default;
            TDriveKey(const TDriveKey&) = default;
            TDriveKey(TDriveKey&&) = default;

            TDriveKey(Schema::HostConfigDrive::TKey::Type key) {
                std::tie(HostConfigId, Path) = std::move(key);
            }

            auto GetKey() const {
                return std::tie(HostConfigId, Path);
            }

            friend bool operator<(const TDriveKey &x, const TDriveKey &y) {
                return x.GetKey() < y.GetKey();
            }
        };

        struct TDriveInfo {
            using Table = Schema::HostConfigDrive;

            Table::TypeCol::Type Type;
            Table::SharedWithOs::Type SharedWithOs;
            Table::ReadCentric::Type ReadCentric;
            Table::Kind::Type Kind;
            // Keep effective settings in the legacy column for controllers that do not know named kinds.
            TMaybe<Table::PDiskConfig::Type> PDiskConfig;
            TMaybe<Table::SourcePDiskConfig::Type> SourcePDiskConfig;
            std::optional<Table::DiskScope::Type> DiskScope;
            TMaybe<Table::KindName::Type> KindName; // Nothing for legacy drives, so their rows keep a NULL cell

            template<typename T>
            static void Apply(TBlobStorageController* /*controller*/, T&& callback) {
                static TTableAdapter<Table, TDriveInfo,
                        Table::TypeCol,
                        Table::SharedWithOs,
                        Table::ReadCentric,
                        Table::Kind,
                        Table::PDiskConfig,
                        Table::DiskScope,
                        Table::KindName,
                        Table::SourcePDiskConfig
                    > adapter(
                        &TDriveInfo::Type,
                        &TDriveInfo::SharedWithOs,
                        &TDriveInfo::ReadCentric,
                        &TDriveInfo::Kind,
                        &TDriveInfo::PDiskConfig,
                        &TDriveInfo::DiskScope,
                        &TDriveInfo::KindName,
                        &TDriveInfo::SourcePDiskConfig
                    );
                callback(&adapter);
            }
        };

        using TDrives = TMap<TDriveKey, TDriveInfo>;

        using Table = Schema::HostConfig;

        Table::Name::Type Name;
        TMaybe<Table::Generation::Type> Generation;
        TDrives Drives;

        template<typename T>
        static void Apply(TBlobStorageController* /*controller*/, T&& callback) {
            static TTableAdapter<Table, THostConfigInfo,
                    Table::Name,
                    Table::Generation,
                    TInlineTable<TDrives, Schema::HostConfigDrive>
                > adapter(
                    &THostConfigInfo::Name,
                    &THostConfigInfo::Generation,
                    &THostConfigInfo::Drives
                );
            callback(&adapter);
        }
    };


    struct TPDiskKindInfo {
        using Table = Schema::PDiskKind;

        Table::KindId::Type KindId;
        TMaybe<Table::PDiskConfig::Type> PDiskConfig;
        TMaybe<Table::Generation::Type> Generation;

        template<typename T>
        static void Apply(TBlobStorageController* /*controller*/, T&& callback) {
            static TTableAdapter<Table, TPDiskKindInfo,
                    Table::KindId,
                    Table::PDiskConfig,
                    Table::Generation
                > adapter(
                    &TPDiskKindInfo::KindId,
                    &TPDiskKindInfo::PDiskConfig,
                    &TPDiskKindInfo::Generation
                );
            callback(&adapter);
        }
    };

    struct TBoxInfo {
        struct THostKey {
            Schema::BoxHostV2::BoxId::Type BoxId;
            Schema::BoxHostV2::Fqdn::Type Fqdn;
            Schema::BoxHostV2::IcPort::Type IcPort;

            THostKey() = default;
            THostKey(const THostKey&) = default;
            THostKey(THostKey&&) = default;

            THostKey(Schema::BoxHostV2::TKey::Type key) {
                std::tie(BoxId, Fqdn, IcPort) = std::move(key);
            }

            THostKey ChangeBox(Schema::BoxHostV2::BoxId::Type newBoxId) const {
                return {{newBoxId, Fqdn, IcPort}};
            }

            auto GetKey() const {
                return std::tie(BoxId, Fqdn, IcPort);
            }

            friend bool operator<(const THostKey &x, const THostKey &y) {
                return x.GetKey() < y.GetKey();
            }

            operator THostId() const {
                return {Fqdn, IcPort};
            }
        };

        struct THostInfo {
            using Table = Schema::BoxHostV2;

            Schema::BoxHostV2::HostConfigId::Type HostConfigId;
            TMaybe<Schema::Node::ID::Type> EnforcedNodeId;

            template<typename T>
            static void Apply(TBlobStorageController* /*controller*/, T&& callback) {
                static TTableAdapter<Table, THostInfo,
                        Table::HostConfigId,
                        Table::EnforcedNodeId
                    > adapter(
                        &THostInfo::HostConfigId,
                        &THostInfo::EnforcedNodeId
                    );
                callback(&adapter);
            }
        };

        using Table = Schema::Box;

        using TUserIds = TSet<Schema::BoxUser::TKey::Type>;
        using THosts = TMap<THostKey, THostInfo>;

        Table::Name::Type Name;
        TMaybe<Table::Generation::Type> Generation;
        TUserIds UserIds;
        THosts Hosts;

        template<typename T>
        static void Apply(TBlobStorageController* /*controller*/, T&& callback) {
            static TTableAdapter<Table, TBoxInfo,
                    Table::Name,
                    Table::Generation,
                    TInlineTable<TUserIds, Schema::BoxUser>,
                    TInlineTable<THosts, Schema::BoxHostV2>
                > adapter(
                    &TBoxInfo::Name,
                    &TBoxInfo::Generation,
                    &TBoxInfo::UserIds,
                    &TBoxInfo::Hosts
                );
            callback(&adapter);
        }
    };

    struct TStoragePoolInfo {
        using Table = Schema::BoxStoragePool;

        struct TPDiskFilter {
            Schema::BoxStoragePoolPDiskFilter::BoxId::Type BoxId{};
            Schema::BoxStoragePoolPDiskFilter::StoragePoolId::Type StoragePoolId{};
            TMaybe<Schema::BoxStoragePoolPDiskFilter::TypeCol::Type> Type;
            TMaybe<Schema::BoxStoragePoolPDiskFilter::SharedWithOs::Type> SharedWithOs;
            TMaybe<Schema::BoxStoragePoolPDiskFilter::ReadCentric::Type> ReadCentric;
            TMaybe<Schema::BoxStoragePoolPDiskFilter::Kind::Type> Kind;
            TMaybe<TString> KindName;
            TMaybe<TString> Location; // set only through SetLocation
            std::shared_ptr<const TNodeLocation> RequiredLocation; // parsed Location, kept for matching
            // Authoritative protobuf for V2 filters; the fields above are its matching cache. On load, this is
            // the exact stored key, not a reserialization. Only BoxId/StoragePoolId may change without reparsing.
            TMaybe<TString> SerializedFilter;
            bool IsUnsupported = false;

            void SetLocation(const TString& serialized) {
                Location = serialized;
                RequiredLocation = std::make_shared<const TNodeLocation>(TNodeLocation::FromSerialized, serialized);
            }

            static TPDiskFilter ParseProperties(const NKikimrBlobStorage::TPDiskFilter& proto, bool allowKindName);
            static TPDiskFilter ParseAdditional(const NKikimrBlobStorage::TPDiskFilter& proto) {
                return ParseProperties(proto, /*allowKindName=*/false);
            }
            static TPDiskFilter Parse(ui64 boxId, ui64 storagePoolId, const NKikimrBlobStorage::TPDiskFilter& proto,
                const TString* serialized = nullptr, const TMap<TString, TPDiskKindInfo>* kinds = nullptr);

            template<typename TRowset>
            static TPDiskFilter CreateFromRowset(const TRowset &rowset) {
                using T = Schema::BoxStoragePoolPDiskFilter;
                TPDiskFilter result;
                result.BoxId = rowset.template GetValue<T::BoxId>();
                result.StoragePoolId = rowset.template GetValue<T::StoragePoolId>();
                if (rowset.template HaveValue<T::TypeCol>()) {
                    result.Type = rowset.template GetValue<T::TypeCol>();
                    // A newer version may have stored a device type this binary does not know: the branch matches
                    // no disk, but its row is kept and can still be deleted by its key.
                    result.IsUnsupported = !NKikimrBlobStorage::EPDiskType_IsValid(*result.Type);
                }
                if (rowset.template HaveValue<T::SharedWithOs>()) {
                    result.SharedWithOs = rowset.template GetValue<T::SharedWithOs>();
                }
                if (rowset.template HaveValue<T::ReadCentric>()) {
                    result.ReadCentric = rowset.template GetValue<T::ReadCentric>();
                }
                if (rowset.template HaveValue<T::Kind>()) {
                    result.Kind = rowset.template GetValue<T::Kind>();
                }
                return result;
            }

            bool MatchPDisk(NKikimrBlobStorage::EPDiskType type, ui64 kind, TMaybe<bool> sharedWithOs,
                    TMaybe<bool> readCentric, const TNodeLocation& location) const;
            bool MatchPDisk(ui64 category, TMaybe<bool> sharedWithOs, TMaybe<bool> readCentric,
                    const TNodeLocation& location) const;

            bool MatchPDisk(const TPDiskInfo& pdisk, const TNodeLocation& location) const {
                return MatchPDisk(pdisk.Kind, pdisk.SharedWithOs, pdisk.ReadCentric, location);
            }

            void Output(IOutputStream& s) const {
                bool first = true;
                auto comma = [&] { return std::exchange(first, false) ? "" : ","; };
                if (const auto& x = Type) {
                    s << comma() << "Type:" << NKikimrBlobStorage::EPDiskType_Name(*x);
                }
                if (const auto& x = SharedWithOs) {
                    s << comma() << "SharedWithOs:" << (int)*x;
                }
                if (const auto& x = ReadCentric) {
                    s << comma() << "ReadCentric:" << (int)*x;
                }
                if (const auto& x = Kind) {
                    s << comma() << "Kind:" << *x;
                }
                if (Location) {
                    s << comma() << "Location:" << TNodeLocation::ParseLocation(*Location).ShortDebugString();
                }
                if (const auto& x = KindName) {
                    s << comma() << "KindName:" << *x;
                }
                if (IsUnsupported) {
                    s << comma() << "UnsupportedFilter";
                }
                if (first) {
                    s << "*";
                }
            }

            static TString ToString(const TSet<TPDiskFilter>& filters) {
                TStringStream s;
                for (auto it = filters.begin(); it != filters.end(); ++it) {
                    if (it != filters.begin()) {
                        s << "|";
                    }
                    it->Output(s);
                }
                return s.Str();
            }

            auto GetLegacyKey() const {
                return std::tie(BoxId, StoragePoolId, Type, SharedWithOs, ReadCentric, Kind);
            }

            auto GetKey() const {
                return std::tuple_cat(GetLegacyKey(), std::tie(Location, KindName, SerializedFilter));
            }

            friend bool operator <(const TPDiskFilter &x, const TPDiskFilter &y) {
                return x.GetKey() < y.GetKey();
            }

            void Save(IOutputStream* s) const {
                // Legacy sysview statistics format; unsupported filters are omitted by the producer.
                ::SaveMany(s, Type, SharedWithOs, ReadCentric, Kind, Location);
            }

            void Load(IInputStream* s) {
                TMaybe<TString> location;
                ::LoadMany(s, Type, SharedWithOs, ReadCentric, Kind, location);
                KindName.Clear();
                SerializedFilter.Clear();
                IsUnsupported = false;
                Location.Clear();
                RequiredLocation.reset();
                if (location) {
                    SetLocation(*location);
                }
            }
        };

        Table::Name::Type Name;
        Table::ErasureSpecies::Type ErasureSpecies;
        TMaybe<Table::RealmLevelBegin::Type> RealmLevelBegin;
        TMaybe<Table::RealmLevelEnd::Type> RealmLevelEnd;
        TMaybe<Table::DomainLevelBegin::Type> DomainLevelBegin;
        TMaybe<Table::DomainLevelEnd::Type> DomainLevelEnd;
        TMaybe<Table::NumFailRealms::Type> NumFailRealms;
        TMaybe<Table::NumFailDomainsPerFailRealm::Type> NumFailDomainsPerFailRealm;
        TMaybe<Table::NumVDisksPerFailDomain::Type> NumVDisksPerFailDomain;
        Table::VDiskKind::Type VDiskKind;
        TMaybe<Table::SpaceBytes::Type> SpaceBytes;
        TMaybe<Table::WriteIOPS::Type> WriteIOPS;
        TMaybe<Table::WriteBytesPerSecond::Type> WriteBytesPerSecond;
        TMaybe<Table::ReadIOPS::Type> ReadIOPS;
        TMaybe<Table::ReadBytesPerSecond::Type> ReadBytesPerSecond;
        TMaybe<Table::InMemCacheBytes::Type> InMemCacheBytes;
        Table::Kind::Type Kind;
        Table::NumGroups::Type NumGroups;
        TMaybe<Table::Generation::Type> Generation;
        TMaybe<Table::EncryptionMode::Type> EncryptionMode; // null on old versions
        TMaybe<ui64> SchemeshardId;
        TMaybe<ui64> PathItemId;
        bool RandomizeGroupMapping;
        Table::DefaultGroupSizeInUnits::Type DefaultGroupSizeInUnits;
        Table::BridgeMode::Type BridgeMode = false;
        TMaybe<TString> BackupPileName;

        const TBridgeInfo::TPile* GetBackupPile(const TBridgeInfo *bridge) const {
            const auto* pile = BackupPileName && bridge ? bridge->ResolvePile(*BackupPileName) : nullptr;
            return pile && pile->Type == NKikimrBridge::BACKUP ? pile : nullptr;
        }

        bool ProvidesBackupChannels(const TBridgeInfo::TPile& pile) const;

        Table::DDisk::Type DDisk = false;
        Table::PersistentBufferAllocationMode::Type PersistentBufferAllocationMode = NKikimrBlobStorage::BALANCED;
        TMaybe<Table::VDiskHeapAllocatorNumLeadingDisks::Type> VDiskHeapAllocatorNumLeadingDisks;
        TMaybe<Table::VDiskFreshLogoBlobBTreeNumLeadingDisks::Type> VDiskFreshLogoBlobBTreeNumLeadingDisks;
        TMaybe<Table::TargetInvariant::Type> TargetInvariant;
        TMaybe<Table::MinHugeBlobSizeInBytes::Type> MinHugeBlobSizeInBytes;
        std::optional<TString> SerializedAdditionalPDiskFilters;

        NKikimrBlobStorage::TPDiskFilterLists GetAdditionalPDiskFilters() const;
        bool UpdateAdditionalPDiskFilters(
            const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TPDiskFilterList>& replacements,
            const google::protobuf::RepeatedField<int>& resetPurposes = {});

        void FillVDiskOverrides(auto *pb) const {
            if (VDiskHeapAllocatorNumLeadingDisks) {
                pb->SetVDiskHeapAllocatorNumLeadingDisks(*VDiskHeapAllocatorNumLeadingDisks);
            }
            if (VDiskFreshLogoBlobBTreeNumLeadingDisks) {
                pb->SetVDiskFreshLogoBlobBTreeNumLeadingDisks(*VDiskFreshLogoBlobBTreeNumLeadingDisks);
            }
        }

        void SetGroupGeometry(const NKikimrBlobStorage::TGroupGeometry& geometry) {
            RealmLevelBegin = geometry.GetRealmLevelBegin();
            RealmLevelEnd = geometry.GetRealmLevelEnd();
            DomainLevelBegin = geometry.GetDomainLevelBegin();
            DomainLevelEnd = geometry.GetDomainLevelEnd();
            NumFailRealms = geometry.GetNumFailRealms();
            NumFailDomainsPerFailRealm = geometry.GetNumFailDomainsPerFailRealm();
            NumVDisksPerFailDomain = geometry.GetNumVDisksPerFailDomain();
        }

        bool IsSameGeometry(const TStoragePoolInfo& other) const {
            return ErasureSpecies == other.ErasureSpecies
                && RealmLevelBegin == other.RealmLevelBegin
                && RealmLevelEnd == other.RealmLevelEnd
                && DomainLevelBegin == other.DomainLevelBegin
                && DomainLevelEnd == other.DomainLevelEnd
                && NumFailRealms == other.NumFailRealms
                && NumFailDomainsPerFailRealm == other.NumFailDomainsPerFailRealm
                && NumVDisksPerFailDomain == other.NumVDisksPerFailDomain;
        }

        bool HasGroupGeometry() const {
            return RealmLevelBegin || RealmLevelEnd || DomainLevelBegin || DomainLevelEnd || NumFailRealms ||
                NumFailDomainsPerFailRealm || NumVDisksPerFailDomain;
        }

        NKikimrBlobStorage::TGroupGeometry GetGroupGeometry() const {
            NKikimrBlobStorage::TGroupGeometry res;
            if (RealmLevelBegin) {
                res.SetRealmLevelBegin(*RealmLevelBegin);
            }
            if (RealmLevelEnd) {
                res.SetRealmLevelEnd(*RealmLevelEnd);
            }
            if (DomainLevelBegin) {
                res.SetDomainLevelBegin(*DomainLevelBegin);
            }
            if (DomainLevelEnd) {
                res.SetDomainLevelEnd(*DomainLevelEnd);
            }
            if (NumFailRealms) {
                res.SetNumFailRealms(*NumFailRealms);
            }
            if (NumFailDomainsPerFailRealm) {
                res.SetNumFailDomainsPerFailRealm(*NumFailDomainsPerFailRealm);
            }
            if (NumVDisksPerFailDomain) {
                res.SetNumVDisksPerFailDomain(*NumVDisksPerFailDomain);
            }
            return res;
        }

        bool HasUsagePattern() const {
            return SpaceBytes || WriteIOPS || WriteBytesPerSecond || ReadIOPS || ReadBytesPerSecond || InMemCacheBytes;
        }

        NKikimrBlobStorage::TGroupUsagePattern GetUsagePattern() const {
            NKikimrBlobStorage::TGroupUsagePattern res;
            if (SpaceBytes) {
                res.SetSpaceBytes(*SpaceBytes);
            }
            if (WriteIOPS) {
                res.SetWriteIOPS(*WriteIOPS);
            }
            if (WriteBytesPerSecond) {
                res.SetWriteBytesPerSecond(*WriteBytesPerSecond);
            }
            if (ReadIOPS) {
                res.SetReadIOPS(*ReadIOPS);
            }
            if (ReadBytesPerSecond) {
                res.SetReadBytesPerSecond(*ReadBytesPerSecond);
            }
            if (InMemCacheBytes) {
                res.SetInMemCacheBytes(*InMemCacheBytes);
            }
            return res;
        }

        using TUserIds = TSet<Schema::BoxStoragePoolUser::TKey::Type>;
        using TPDiskFilters = TSet<TPDiskFilter>;

        TUserIds UserIds;
        TPDiskFilters PDiskFilters;

        struct TPlacementFilters {
            TPDiskFilters Configured;
            std::vector<TPDiskFilters> Additional;

            bool Matches(NKikimrBlobStorage::EPDiskType type, ui64 kind, TMaybe<bool> sharedWithOs,
                TMaybe<bool> readCentric, const TNodeLocation& location) const;
            bool Matches(TPDiskCategory category, TMaybe<bool> sharedWithOs, TMaybe<bool> readCentric,
                const TNodeLocation& location) const;
            TString ToString() const;
            TString Serialize() const;
            static TPlacementFilters Deserialize(const TString& data);
        };

        TPlacementFilters GetPlacementFilters() const;
        using TFilterErrorHandler = std::function<void(const NKikimrBlobStorage::TPDiskFilter&, const yexception&)>;
        static TPlacementFilters GetPlacementFilters(const NKikimrBlobStorage::TDefineStoragePool& pool,
            const TFilterErrorHandler& onError = {});

        // Matching identity excludes opaque OR branches and persisted protobuf encodings.
        static TPDiskFilters GetMatchingFilters(const TPDiskFilters& filters);
        TPDiskFilters GetMatchingFilters() const { return GetMatchingFilters(PDiskFilters); }
        static TPDiskFilters ParsePDiskFilters(ui64 boxId, ui64 storagePoolId,
            const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TPDiskFilter>& filters,
            const TPDiskFilters* previous, const TMap<TString, TPDiskKindInfo>& kinds = {});
        bool LoadPDiskFilters(NIceDb::TNiceDb& db, const TBoxStoragePoolId& id);
        static void UpdatePDiskFilters(NTable::TDatabase& db, const TPDiskFilters* previous,
            const TPDiskFilters* current);

        template<typename T>
        static void Apply(TBlobStorageController* /*controller*/, T&& callback) {
            static TTableAdapter<Table, TStoragePoolInfo,
                    Table::Name,
                    Table::ErasureSpecies,
                    Table::RealmLevelBegin,
                    Table::RealmLevelEnd,
                    Table::DomainLevelBegin,
                    Table::DomainLevelEnd,
                    Table::NumFailRealms,
                    Table::NumFailDomainsPerFailRealm,
                    Table::NumVDisksPerFailDomain,
                    Table::VDiskKind,
                    Table::SpaceBytes,
                    Table::WriteIOPS,
                    Table::WriteBytesPerSecond,
                    Table::ReadIOPS,
                    Table::ReadBytesPerSecond,
                    Table::InMemCacheBytes,
                    Table::Kind,
                    Table::NumGroups,
                    Table::Generation,
                    Table::EncryptionMode,
                    Table::SchemeshardId,
                    Table::PathItemId,
                    Table::RandomizeGroupMapping,
                    Table::DefaultGroupSizeInUnits,
                    Table::BridgeMode,
                    Table::BackupPileName,
                    Table::DDisk,
                    Table::VDiskHeapAllocatorNumLeadingDisks,
                    Table::VDiskFreshLogoBlobBTreeNumLeadingDisks,
                    Table::PersistentBufferAllocationMode,
                    Table::TargetInvariant,
                    Table::MinHugeBlobSizeInBytes,
                    Table::AdditionalPDiskFilters,
                    TInlineTable<TUserIds, Schema::BoxStoragePoolUser>
                > adapter(
                    &TStoragePoolInfo::Name,
                    &TStoragePoolInfo::ErasureSpecies,
                    &TStoragePoolInfo::RealmLevelBegin,
                    &TStoragePoolInfo::RealmLevelEnd,
                    &TStoragePoolInfo::DomainLevelBegin,
                    &TStoragePoolInfo::DomainLevelEnd,
                    &TStoragePoolInfo::NumFailRealms,
                    &TStoragePoolInfo::NumFailDomainsPerFailRealm,
                    &TStoragePoolInfo::NumVDisksPerFailDomain,
                    &TStoragePoolInfo::VDiskKind,
                    &TStoragePoolInfo::SpaceBytes,
                    &TStoragePoolInfo::WriteIOPS,
                    &TStoragePoolInfo::WriteBytesPerSecond,
                    &TStoragePoolInfo::ReadIOPS,
                    &TStoragePoolInfo::ReadBytesPerSecond,
                    &TStoragePoolInfo::InMemCacheBytes,
                    &TStoragePoolInfo::Kind,
                    &TStoragePoolInfo::NumGroups,
                    &TStoragePoolInfo::Generation,
                    &TStoragePoolInfo::EncryptionMode,
                    &TStoragePoolInfo::SchemeshardId,
                    &TStoragePoolInfo::PathItemId,
                    &TStoragePoolInfo::RandomizeGroupMapping,
                    &TStoragePoolInfo::DefaultGroupSizeInUnits,
                    &TStoragePoolInfo::BridgeMode,
                    &TStoragePoolInfo::BackupPileName,
                    &TStoragePoolInfo::DDisk,
                    &TStoragePoolInfo::VDiskHeapAllocatorNumLeadingDisks,
                    &TStoragePoolInfo::VDiskFreshLogoBlobBTreeNumLeadingDisks,
                    &TStoragePoolInfo::PersistentBufferAllocationMode,
                    &TStoragePoolInfo::TargetInvariant,
                    &TStoragePoolInfo::MinHugeBlobSizeInBytes,
                    &TStoragePoolInfo::SerializedAdditionalPDiskFilters,
                    &TStoragePoolInfo::UserIds
                );
            callback(&adapter);
        }
    };

    struct TSerial {
        TString Serial;

        TSerial(const TString& serial)
            : Serial(serial)
        {}

        auto GetKey() const {
            return std::tie(Serial);
        }

        operator TString() const {
            return Serial;
        }

        friend bool operator<(const TSerial &x, const TSerial &y) {
            return x.GetKey() < y.GetKey();
        }

        friend bool operator==(const TSerial &x, const TSerial &y) {
            return x.GetKey() == y.GetKey();
        }

        friend bool operator!=(const TSerial &x, const TSerial &y) {
            return !(x == y);
        }
    };

    struct TDriveSerialInfo {
        using Table = Schema::DriveSerial;

        Table::BoxId::Type BoxId;
        TMaybe<Table::NodeId::Type> NodeId;
        TMaybe<Table::PDiskId::Type> PDiskId;
        TMaybe<Table::Guid::Type> Guid;
        Table::LifeStage::Type LifeStage = NKikimrBlobStorage::TDriveLifeStage::FREE;
        Table::Kind::Type Kind = 0;
        Table::PDiskType::Type PDiskType = PDiskTypeToPDiskType(NPDisk::DEVICE_TYPE_UNKNOWN);
        TMaybe<Table::PDiskConfig::Type> PDiskConfig;
        TMaybe<Table::Path::Type> Path;

        TDriveSerialInfo() = default;
        TDriveSerialInfo(const TDriveSerialInfo&) = default;

        TDriveSerialInfo(Table::BoxId::Type boxId)
          : BoxId(boxId)
        {}

        template<typename T>
        static void Apply(TBlobStorageController* /*controller*/, T&& callback) {
            static TTableAdapter<Table, TDriveSerialInfo,
                    Table::BoxId,
                    Table::NodeId,
                    Table::PDiskId,
                    Table::Guid,
                    Table::LifeStage,
                    Table::Kind,
                    Table::PDiskType,
                    Table::PDiskConfig,
                    Table::Path
                > adapter(
                    &TDriveSerialInfo::BoxId,
                    &TDriveSerialInfo::NodeId,
                    &TDriveSerialInfo::PDiskId,
                    &TDriveSerialInfo::Guid,
                    &TDriveSerialInfo::LifeStage,
                    &TDriveSerialInfo::Kind,
                    &TDriveSerialInfo::PDiskType,
                    &TDriveSerialInfo::PDiskConfig,
                    &TDriveSerialInfo::Path
                );
            callback(&adapter);
        }

        void OnCommit() {}
        void OnClone(const THolder<TDriveSerialInfo>&) {}
    };

    struct TBackupPileS3Settings {
        using Table = Schema::BackupPileS3Settings;
        ui64 DefinitionGeneration = 0;
        ui64 Revision = 0;
        TString Settings;

        bool MatchesDefinition(const TBridgeInfo::TPile& pile) const {
            return DefinitionGeneration && DefinitionGeneration == pile.BackupDefinitionGeneration;
        }

        NKikimrBlobStorage::TBlobDepotS3Update GetUpdate() const {
            NKikimrBlobStorage::TBlobDepotS3Update update;
            Y_ABORT_UNLESS(update.ParseFromString(Settings));
            return update;
        }

        template<typename T>
        static void Apply(TBlobStorageController*, T&& callback) {
            static TTableAdapter<Table, TBackupPileS3Settings, Table::DefinitionGeneration, Table::Revision, Table::Settings> adapter(
                &TBackupPileS3Settings::DefinitionGeneration, &TBackupPileS3Settings::Revision, &TBackupPileS3Settings::Settings);
            callback(&adapter);
        }
    };

    using TBackupPileSettingsMap = TMap<TString, TBackupPileS3Settings>;
    TBackupPileSettingsMap BackupPileS3Settings;

    static const TBackupPileS3Settings* FindBackupPileS3Settings(const TBridgeInfo::TPile& pile, const TBackupPileSettingsMap& settings) {
        const auto* row = settings.FindPtr(pile.Name);
        return row && row->MatchesDefinition(pile) ? row : nullptr;
    }

    // Both the bridge profile and the BSC overrides have monotonically increasing revisions.
    static ui64 GetBackupConfigRevision(const TBridgeInfo::TPile& pile, const TBackupPileSettingsMap& settings) {
        const auto* row = FindBackupPileS3Settings(pile, settings);
        return pile.BackupConfigRevision + (row ? row->Revision : 0);
    }

    struct TBlobDepotDeleteQueueInfo {
        using Table = Schema::BlobDepotDeleteQueue;

        TMaybe<Table::HiveId::Type> HiveId;
        TMaybe<Table::BlobDepotId::Type> BlobDepotId;
        TActorId VirtualGroupSetupMachineId;

        TBlobDepotDeleteQueueInfo() = default;

        TBlobDepotDeleteQueueInfo(TMaybe<Table::HiveId::Type> hiveId, TMaybe<Table::BlobDepotId::Type> blobDepotId)
            : HiveId(std::move(hiveId))
            , BlobDepotId(std::move(blobDepotId))
        {}

        template<typename T>
        static void Apply(TBlobStorageController* /*controller*/, T&& callback) {
            static TTableAdapter<Table, TBlobDepotDeleteQueueInfo,
                    Table::HiveId,
                    Table::BlobDepotId
                > adapter(
                    &TBlobDepotDeleteQueueInfo::HiveId,
                    &TBlobDepotDeleteQueueInfo::BlobDepotId
                );
            callback(&adapter);
        }
    };

    struct TConfigValidationInfo {
        enum class ESource {
            Distconf,
            ConsoleInteraction
        };

        TActorId Sender;
        ui64 Cookie;
        TActorId InterconnectSession;
        ESource Source;
    };

private:
    TString InstanceId;
    std::shared_ptr<std::atomic_uint64_t> SelfHealUnreassignableGroups = std::make_shared<std::atomic_uint64_t>();
    std::shared_ptr<std::atomic_uint64_t> GroupLayoutSanitizerInvalidGroups = std::make_shared<std::atomic_uint64_t>();
    TMaybe<TActorId> MigrationId;
    TVSlots VSlots; // ordering is important
    TPDisks PDisks; // ordering is important
    TMap<TSerial, THolder<TDriveSerialInfo>> DrivesSerials;
    TGroups GroupMap;
    THashMap<TGroupId, TGroupInfo*> GroupLookup;
    TMap<TGroupSpecies, TVector<TGroupId>> IndexGroupSpeciesToGroup;
    TMap<TNodeId, TNodeInfo> Nodes;
    Schema::Group::ID::Type NextGroupID = Schema::Group::ID::Type::Zero();
    Schema::Group::ID::Type NextVirtualGroupId = Schema::Group::ID::Type::Zero();
    Schema::State::NextStoragePoolId::Type NextStoragePoolId = 0;
    ui32 DefaultMaxSlots = 0;
    ui32 PDiskSpaceMarginPromille = 0;
    ui32 GroupReserveMin = 0;
    ui32 GroupReservePart = 0;
    ui32 MaxScrubbedDisksAtOnce = 0;
    TTabletCountersBase* TabletCounters;
    TAutoPtr<TTabletCountersBase> TabletCountersPtr;
    TActorId ResponsivenessActorID;
    TActorId CmsPipe;
    TTabletResponsivenessPinger* ResponsivenessPinger;
    using TDataCenterStates = std::unordered_map<TString, NKikimrBlobStorage::TDataCenterState::EState>;
    TDataCenterStates DataCenterStates;
    bool HasDataCenterPolicy = false;
    void ReconcileDataCenterStates();
    void RetryDataCenterStates();
    bool DataCenterRetryScheduled = false;
    TMap<THostConfigId, THostConfigInfo> HostConfigs;
    TMap<TBoxId, TBoxInfo> Boxes;
    TMap<TBoxStoragePoolId, TStoragePoolInfo> StoragePools;
    std::set<std::pair<TBoxStoragePoolId, TGroupId>> StoragePoolGroups;
    TMap<TGroupId, TBlobDepotDeleteQueueInfo> BlobDepotDeleteQueue;
    TMap<TString, TPDiskKindInfo> PDiskKinds;
    THashMap<TPDiskKindId, TString> PDiskKindNames; // derived index, rebuilt on load
    ui64 NextOperationLogIndex = 1;
    TActorId StatProcessorActorId;
    bool SelfHealEnable = false;
    bool UseSelfHealLocalPolicy = false;
    bool TryToRelocateBrokenDisksLocallyFirst = false;
    bool DonorMode = false;
    TDuration ScrubPeriodicity;
    std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> StorageConfig;
    TBridgeInfo::TPtr BridgeInfo;
    bool SelfManagementEnabled = false;

    // Storage pool pile overrides BSC follows for its groups. StorageConfig is committed by distconf regardless of the
    // groups BSC has, so its overrides are adopted by a BSC transaction checking them against the groups and catalog.
    // Catalog changes and their overrides are committed together. Unset until the first adoption (the tablet that
    // has never done it follows StorageConfig, as it used to).
    std::optional<NKikimrBlobStorage::TStoragePoolPileOverrides> AppliedPileOverrides;
    // why the overrides of the current StorageConfig are not adopted (when they are not)
    std::optional<TString> PileOverridesError;
    std::optional<TYamlConfig> YamlConfig;
    ui64 YamlConfigHash = 0;
    TBackoffTimer GetBlockBackoff{1, 1000};

    ui64 NextValidationCookie = 1;
    THashMap<ui64, TConfigValidationInfo> PendingValidationRequests;

    THashMap<TPDiskId, std::reference_wrapper<const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk>> StaticPDiskMap;
    THashMap<TPDiskId, ui32> StaticPDiskSlotUsage;
    std::unique_ptr<TStoragePoolStat> StoragePoolStat;
    std::unique_ptr<TBridgeSyncCounters> BridgeSyncCounters;
    bool StopGivingGroups = false;
    bool GroupLayoutSanitizerEnabled = false;
    bool AllowMultipleRealmsOccupation = true;
    bool Loaded = false;
    bool EnableConfigV2 = false;
    bool PendingV2MigrationCheck = false;

    std::vector<Schema::BoxHostV2::TKey::Type> StaleBoxHostKeys;
    std::vector<TPDiskId> StalePDiskKeys;
    std::vector<TVSlotId> StaleVSlotKeys;

    std::shared_ptr<TControlWrapper> EnableSelfHealWithDegraded;
    TMonotonic LoadedAt;

    struct TLifetimeToken {};
    std::shared_ptr<TLifetimeToken> LifetimeToken = std::make_shared<TLifetimeToken>();

    std::set<std::tuple<TGroupId, TNodeId>> GroupToNode;

    NKikimrBlobStorage::TSerialManagementStage::E SerialManagementStage
            = NKikimrBlobStorage::TSerialManagementStage::DISCOVER_SERIAL;

    NKikimrBlobStorage::TPDiskSpaceColor::E PDiskSpaceColorBorder
            = NKikimrBlobStorage::TPDiskSpaceColor::GREEN;

    TDatabaseSpaceTracker DatabaseSpace; // also keeps the space color thresholds for blocking writes to databases

    TSelfHealSettings SelfHealSettings;

    TClusterBalancingSettings ClusterBalancingSettings;

    TActorId SystemViewsCollectorId;

    // a set of VSlots with LastSeenReady != TInstant::Zero()
    std::unordered_set<TVSlotId, THash<TVSlotId>> NotReadyVSlotIds;

    friend class TConfigState;

    class TNodeWardenUpdateNotifier;

    class TConsoleInteraction;
    std::unique_ptr<TConsoleInteraction> ConsoleInteraction;

    struct TEvPrivate {
        enum EEv {
            EvUpdateSystemViews = EventSpaceBegin(TEvents::ES_PRIVATE),
            EvUpdateSelfHealCounters,
            EvDropDonor,
            EvScrub,
            EvVSlotReadyUpdate,
            EvVSlotNotReadyHistogramUpdate,
            EvProcessIncomingEvent,
            EvUpdateHostRecords,
            EvUpdateShredState,
            EvCheckSyncerDisconnectedNodes,
            EvRetryBridgeConversion,
            EvRetryBridgePileOperation,
            EvRetryBridgeGroupModes,
            EvCheckBridgeGroupModes,
            EvProcessSyncers,
            EvRetrySyncers,
            EvReconcileDataCenterStates,
        };

        struct TEvUpdateSystemViews : public TEventLocal<TEvUpdateSystemViews, EvUpdateSystemViews> {};
        struct TEvUpdateSelfHealCounters : TEventLocal<TEvUpdateSelfHealCounters, EvUpdateSelfHealCounters> {};

        struct TEvDropDonor : TEventLocal<TEvDropDonor, EvDropDonor> {
            std::vector<TVSlotId> VSlotIds;
        };

        struct TEvScrub : TEventLocal<TEvScrub, EvScrub> {};
        struct TEvVSlotReadyUpdate : TEventLocal<TEvVSlotReadyUpdate, EvVSlotReadyUpdate> {};
        struct TEvVSlotNotReadyHistogramUpdate : TEventLocal<TEvVSlotNotReadyHistogramUpdate, EvVSlotNotReadyHistogramUpdate> {};

        struct TEvUpdateHostRecords : TEventLocal<TEvUpdateHostRecords, EvUpdateHostRecords> {
            THostRecordMap HostRecords;

            TEvUpdateHostRecords(THostRecordMap hostRecords)
                : HostRecords(std::move(hostRecords))
            {}
        };
    };

    static constexpr TDuration UpdateSystemViewsPeriod = TDuration::Seconds(5);

    std::unordered_set<TPDiskId, THash<TPDiskId>> SysViewChangedPDisks;
    std::unordered_set<TVSlotId, THash<TVSlotId>> SysViewChangedVSlots;
    std::unordered_set<TGroupId, THash<TGroupId>> SysViewChangedGroups;
    std::unordered_set<TBoxStoragePoolId, THash<TBoxStoragePoolId>> SysViewChangedStoragePools;
    bool SysViewChangedSettings = false;
    bool ReportPhantomsOnlyVDisksAsReady = false; // last seen feature flag value affecting VSlots in system views

    void SubscribeToFeatureFlags();
    void Handle(TEvFeatureFlags::TEvChanged::TPtr ev);

    IActor* CreateSystemViewsCollector();
    void UpdateSystemViews();

    struct TValidateConfigUpdatesParameters {
        bool FromGroupStateActor = false;
        bool SuppressFailModelChecking = false;
        bool SuppressDegradedGroupsChecking = false;
        bool SuppressDisintegratedGroupsChecking = false;
        bool AllowDegradedWithSinglePhantomsOnly = false;
        bool TreatPhantomsOnlyVDisksAsWorking = false;
    };

    void PropagateGroupContentChanged(TConfigState& state);
    bool ValidateConfigUpdates(TConfigState& state, TValidateConfigUpdatesParameters parameters,
            TString* errorDescription, NKikimrBlobStorage::TConfigResponse* response = nullptr);

    // dryRun validates the updates and rolls them back in any case
    std::optional<TString> ValidateAndCommitConfigUpdate(std::optional<TConfigState>& state,
        TConfigTxFlags flags, TTransactionContext& txc,
        NKikimrBlobStorage::TConfigResponse *response = nullptr, bool dryRun = false);

    void RollbackConfigUpdate(std::optional<TConfigState>& state);

    void CommitConfigUpdates(TConfigState& state, TTransactionContext& txc);

    void CommitSelfHealUpdates(TConfigState& state);
    void CommitScrubUpdates(TConfigState& state, TTransactionContext& txc);
    void CommitStoragePoolStatUpdates(TConfigState& state);
    void CommitDatabaseSpaceUpdates(TConfigState& state, NIceDb::TNiceDb& db);
    void CommitSysViewUpdates(TConfigState& state);
    void CommitShredUpdates(TConfigState& state);
    void CommitSyncerUpdates(TConfigState& state, TTransactionContext& txc);

    void InitializeSelfHealState();
    void FillInSelfHealGroups(TEvControllerUpdateSelfHealInfo& msg, TConfigState *state);
    void PushStaticGroupsToSelfHeal();
    THashSet<TGroupId> StaticGroupsInSelfHeal; // the ones last pushed, to delete them when they go away
    void ProcessVDiskStatus(TNodeId nodeId, const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TVDiskStatus>& s);

    void UpdateSelfHealCounters();

    void ValidateInternalState();

    const TVSlotInfo* FindAcceptor(const TVSlotInfo& donor) {
        Y_ABORT_UNLESS(donor.Mood == TMood::Donor);
        TGroupInfo *group = FindGroup(donor.GroupId);
        Y_ABORT_UNLESS(group);
        const ui32 orderNumber = group->Topology->GetOrderNumber(donor.GetShortVDiskId());
        const TVSlotInfo *acceptor = group->VDisksInGroup[orderNumber];
        Y_ABORT_UNLESS(donor.GroupId == acceptor->GroupId && donor.GroupGeneration < acceptor->GroupGeneration &&
            donor.GetShortVDiskId() == acceptor->GetShortVDiskId());
        return acceptor;
    }

    TVSlotInfo* FindVSlot(TVSlotId id) {
        auto it = VSlots.find(id);
        return it != VSlots.end() ? it->second.Get() : nullptr;
    }

    TVSlotInfo* FindVSlot(TVDiskID id) { // GroupGeneration may be zero
        if (TGroupInfo *group = FindGroup(id.GroupID); group && !group->VDisksInGroup.empty()) {
            Y_ABORT_UNLESS(group->Topology->IsValidId(id));
            const ui32 index = group->Topology->GetOrderNumber(id);
            const TVSlotInfo *slot = group->VDisksInGroup[index];
            Y_ABORT_UNLESS(slot->GetShortVDiskId() == TVDiskIdShort(id)); // sanity check
            if (id.GroupGeneration == 0 || id.GroupGeneration == slot->GroupGeneration) {
                return const_cast<TVSlotInfo*>(slot);
            }
        }
        return nullptr;
    }

    bool HasScrubVSlot(TVSlotId id) {
        if (TVSlotInfo *slot = FindVSlot(id); slot && !slot->IsBeingDeleted()) {
            return true;
        } else {
            return StaticVSlots.count(id);
        }
    }

    template <typename... Types>
    TVSlotInfo& AddVSlot(TVSlotId id, Types... values) {
        SysViewChangedVSlots.insert(id);
        return *VSlots.emplace(id, MakeHolder<TVSlotInfo>(id, std::forward<Types>(values)...)).first->second;
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // GROUP ACCESS

    TGroupInfo* FindGroup(TGroupId id) {
        if (const auto it = GroupLookup.find(id); it != GroupLookup.end()) {
            Y_DEBUG_ABORT_UNLESS(GroupMap[id].Get() == it->second && it->second);
            return it->second;
        } else {
            Y_DEBUG_ABORT_UNLESS(!GroupMap.count(id));
            return nullptr;
        }
    }

    template <typename... Types>
    TGroupInfo& AddGroup(TGroupId id, Types&&... values) {
        SysViewChangedGroups.insert(id);
        auto&& [it, inserted] = GroupMap.emplace(id, MakeHolder<TGroupInfo>(id, std::forward<Types>(values)...));
        Y_ABORT_UNLESS(inserted);
        GroupLookup.emplace(id, it->second.Get());
        return *it->second;
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // NODE ACCESS

    TNodeInfo* FindNode(TNodeId id) {
        auto it = Nodes.find(id);
        if (it == Nodes.end())
            return nullptr;
        return &it->second;
    }

    TNodeInfo& GetNode(TNodeId id) {
        auto it = Nodes.find(id);
        if (it == Nodes.end()) {
            it = Nodes.emplace(id, TNodeInfo()).first;
        }
        return it->second;
    }

    bool AddNode(TNodeId id, const TNodeInfo& info) {
        return Nodes.emplace(id, info).second;
    }

    void SubscribeNodeToGroup(TNodeId nodeId, TNodeInfo& node, TGroupId groupId) {
        if (node.GroupsRequested.insert(groupId).second) {
            GroupToNode.emplace(groupId, nodeId);
        }
    }

    TPDiskInfo* FindPDisk(TPDiskId id) {
        auto it = PDisks.find(id);
        return it != PDisks.end() ? it->second.Get() : nullptr;
    }

    template<typename... Types>
    TPDiskInfo& AddPDisk(TPDiskId id, Types&&... values) {
        SysViewChangedPDisks.insert(id);
        auto&& [it, inserted] = PDisks.emplace(id, MakeHolder<TPDiskInfo>(std::forward<Types>(values)...));
        Y_ABORT_UNLESS(inserted);
        return *it->second;
    }

    //TGroupStatusTracker GroupStatusTracker;
    TDeque<TAutoPtr<IEventHandle>> InitQueue;

    void ReadGroups(TSet<TGroupId>& groupIDsToRead, bool discard, TEvBlobStorage::TEvControllerNodeServiceSetUpdate *result,
            TNodeId nodeId);

    void ReadPDisk(const TPDiskId& pdiskId, const TPDiskInfo& pdisk,
            TEvBlobStorage::TEvControllerNodeServiceSetUpdate *result,
            const NKikimrBlobStorage::EEntityStatus entityStatus);

    void ReadVSlot(const TVSlotInfo& vslot, TEvBlobStorage::TEvControllerNodeServiceSetUpdate *result);

    void DefaultSignalTabletActive(const TActorContext&) override
    {} // do nothing, we will signal tablet active explicitly after initialization

    void PassAway() override;

    void OnDetach(const TActorContext&) override {
        YDB_LOG_DEBUG_COMP(BS_CONTROLLER, "OnDetach",
            {"marker", "BSC02"});
        PassAway();
    }

    void OnTabletDead(TEvTablet::TEvTabletDead::TPtr &ev, const TActorContext&) override {
        YDB_LOG_DEBUG_COMP(BS_CONTROLLER, "OnTabletDead",
            {"marker", "BSC03"},
            {"event", ev->Get()->ToString()});
        PassAway();
    }

    void Execute(TAutoPtr<ITransaction> tx) {
        TTabletExecutedFlat::Execute(tx, TActivationContext::AsActorContext());
    }

    void Execute(std::unique_ptr<ITransaction> tx) {
        TTabletExecutedFlat::Execute(tx.release(), TActivationContext::AsActorContext());
    }

    void OnActivateExecutor(const TActorContext&) override;

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    THashSet<TActorId> ConfigLock; // PipeServerId's locking configuration change

    void Handle(TEvNodeWardenStorageConfig::TPtr ev);
    void Handle(TEvents::TEvUndelivered::TPtr ev);
    bool HostConfigEquals(const THostConfigInfo& left, const NKikimrBlobStorage::TDefineHostConfig& right) const;
    void ApplyBscSettings(const NKikimrConfig::TBlobStorageConfig& bsConfig);
    void ApplyStorageConfig(bool ignoreDistconf = false);
    std::unique_ptr<TEvBlobStorage::TEvControllerConfigRequest> BuildConfigRequestFromStorageConfig(
        const NKikimrBlobStorage::TStorageConfig& storageConfig, const THostRecordMap& hostRecords, bool validationMode=false);

    void RecomputePDiskNumActiveDynamicSlots(TPDiskInfo *pdisk);

    void Handle(TEvBlobStorage::TEvControllerConfigResponse::TPtr ev);
    void Handle(TEvBlobStorage::TEvControllerDistconfRequest::TPtr ev);

    bool OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext&) override;
    void ProcessPostQuery(const NActorsProto::TRemoteHttpInfo& query, TActorId sender);

    void StartConsoleInteraction();

    void RenderResourceValues(IOutputStream& out, const TResourceRawValues& current);
    void RenderHeader(IOutputStream& out);
    void RenderFooter(IOutputStream& out);
    void RenderMonPage(IOutputStream& out);
    void RenderBridge(IOutputStream& out);
    void RenderInternalTables(IOutputStream& out, const TCgiParameters& cgi);
    void RenderVirtualGroups(IOutputStream& out);
    void RenderGroupDetail(IOutputStream &out, TGroupId groupId);
    void RenderGroupsInStoragePool(IOutputStream &out, const TBoxStoragePoolId& id);
    void RenderVSlotTable(IOutputStream& out, std::function<void()> callback);
    void RenderVSlotRow(IOutputStream& out, const TVSlotInfo& slot);
    void RenderGroupTable(IOutputStream& out, std::function<void()> callback);
    void RenderGroupRow(IOutputStream& out, const TGroupInfo& group);

    static TString DescribeStartupEvent(const IEventHandle& ev) {
        // Configuration requests can contain credentials.
        return ev.GetTypeRewrite() == TEvBlobStorage::TEvControllerConfigRequest::EventType
            ? TString("TEvControllerConfigRequest") : ev.ToString();
    }

    void Enqueue(STFUNC_SIG) override {
        YDB_LOG_DEBUG_COMP(BS_CONTROLLER, "Enqueue",
            {"marker", "BSC04"},
            {"tabletId", TabletID()},
            {"type", ev->GetTypeRewrite()},
            {"event", DescribeStartupEvent(*ev)});
        InitQueue.push_back(ev);
    }

    THostRecordMap HostRecords;
    // Keep the last known layout status until a new host snapshot allows validation to finish.
    bool GroupLayoutsAwaitHostRecords = false;
    void Handle(TEvInterconnect::TEvNodesInfo::TPtr &ev);
    void SetHostRecords(THostRecordMap hostRecords);
    void UpdateGroupLayoutStatus();
    TGroupGeometryInfo GetStaticGroupGeometry(TBlobStorageGroupType type, TBridgePileId pileId) const;

public:
    // Self-heal actor's main purpose is to monitor FAULTY pdisks and to slightly move groups out of them; every move
    // should not render group unusable, also it should not exceed its fail model. It also takes into account replication
    // broker features such as only one vslot over PDisk is being replicated at a moment.
    //
    // It interacts with BS_CONTROLLER and group observer (which provides information about group state on a per-vdisk
    // basis). BS_CONTROLLER reports faulty PDisks and all involved groups in a push notification manner.
    IActor *CreateSelfHealActor();
    TActorId SelfHealId;
    TActorId GroupStateActorId;
    using TGroupPolicyStepResult = std::expected<std::optional<TMirror3dcGroupConfiguration>, TString>;
    TGroupPolicyStepResult GetGroupPolicyStep(const TGroupInfo& group, const TMirror3dcGroupConfiguration& current) const;
    bool AllowsMirror3dcStateManagement(const TGroupInfo& group, const TStoragePoolInfo& pool) const;
    void UpdateGroupStateActor(TGroupId groupId);

    TActorId ClusterBalanceActorId;

    bool IsGroupLayoutSanitizerEnabled() const {
        return GroupLayoutSanitizerEnabled;
    }

    // For test purposes, required for self heal actor
    void CreateEmptyHostRecordsMap() {
        HostRecords = std::make_shared<THostRecordMapImpl>();
        EnableSelfHealWithDegraded = std::make_shared<TControlWrapper>(0, 0, 1);
    }

    ui64 NextConfigTxSeqNo = 1;

private:
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Online state
    void Handle(TEvBlobStorage::TEvControllerRegisterNode::TPtr &ev);
    void Handle(TEvBlobStorage::TEvControllerGetGroup::TPtr &ev);
    void Handle(TEvBlobStorage::TEvControllerSelectGroups::TPtr &ev);
    void Handle(TEvBlobStorage::TEvControllerUpdateDiskStatus::TPtr &ev);
    void Handle(TEvBlobStorage::TEvControllerUpdateGroupStat::TPtr &ev);
    void Handle(TEvBlobStorage::TEvControllerGroupMetricsExchange::TPtr &ev);
    void Handle(TEvBlobStorage::TEvControllerUpdateNodeDrives::TPtr &ev);
    void Handle(TEvControllerCommitGroupLatencies::TPtr &ev);
    void Handle(TEvBlobStorage::TEvRequestControllerInfo::TPtr &ev);
    void Handle(TEvBlobStorage::TEvControllerNodeReport::TPtr &ev);
    void Handle(TEvBlobStorage::TEvControllerConfigRequest::TPtr &ev);
    void Handle(NGroupSyncer::TEvGroupState::TEvPropose::TPtr& ev);
    void Handle(TEvBlobStorage::TEvControllerProposeGroupKey::TPtr &ev);
    void ForwardToSystemViewsCollector(STATEFN_SIG);
    void Handle(TEvPrivate::TEvUpdateSystemViews::TPtr &ev);
    void Handle(TEvBlobStorage::TEvGetBlockResult::TPtr &ev);

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Shred support

    class TShredState {
        friend class TBlobStorageController;
        friend class TTxUpdateShred;
        class TImpl;
        std::unique_ptr<TImpl> Impl;

    public:
        TShredState(TBlobStorageController *self);
        ~TShredState();
        void Handle(TEvBlobStorage::TEvControllerShredRequest::TPtr ev);
        void OnLoad(const TString& buffer);
        void Initialize();
        void HandleUpdateShredState();
        std::optional<ui64> GetCurrentGeneration() const;
        bool ShouldShred(TPDiskId pdiskId, const TPDiskInfo& pdiskInfo) const;
        void OnShredFinished(TPDiskId pdiskId, TPDiskInfo& pdiskInfo, ui64 generation, TTransactionContext& txc);
        void OnShredAborted(TPDiskId pdiskId, TPDiskInfo& pdiskInfo);
        void OnNodeReportTxComplete();
        void OnRegisterNode(TPDiskId pdiskId, std::optional<ui64> shredCompleteGeneration, bool shredInProgress,
            TTransactionContext& txc);
        void OnWardenConnected(TNodeId nodeId);
        void Render(IOutputStream& str, const TCgiParameters& cgi);
    };

    TShredState ShredState{this};

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Scrub handling

    class TScrubState {
        friend class TBlobStorageController;
        friend class TTxScrubCommit;
        class TImpl;
        std::unique_ptr<TImpl> Impl;

    public:
        TScrubState(TBlobStorageController *self);
        ~TScrubState();
        void HandleTimer();
        void Clear();
        void AddItem(TVSlotId vslotId, std::optional<TString> state, TInstant scrubCycleStartTime,
            TInstant scrubCycleFinishTime, std::optional<bool> success);
        void OnDeletePDisk(TPDiskId pdiskId);
        void OnDeleteVSlot(TVSlotId vslotId, TTransactionContext& txc);
        void OnDeleteGroup(TGroupId groupId);
        void Render(IOutputStream& str);
        void OnNodeDisconnected(TNodeId nodeId);
        void OnScrubPeriodicityChange();
        void OnMaxScrubbedDisksAtOnceChange();
        void UpdateVDiskState(const TVSlotInfo *vslot);
    };

    TScrubState ScrubState;

    void Handle(TEvBlobStorage::TEvControllerScrubQueryStartQuantum::TPtr ev);
    void Handle(TEvBlobStorage::TEvControllerScrubQuantumFinished::TPtr ev);
    void Handle(TEvBlobStorage::TEvControllerScrubReportQuantumInProgress::TPtr ev);

    void IssueInitialGroupContent();

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Metric collection

    struct TWaitingSelectGroupsItem {
        TEvBlobStorage::TEvControllerSelectGroups::TPtr Request; // original request
        THashSet<TGroupId> MissingGroups;
    };

    using TWaitingSelectGroupsSetItem = std::tuple<TGroupId, std::list<TWaitingSelectGroupsItem>::iterator>;

    struct TWaitingSelectGroupsLess {
        bool operator ()(const TWaitingSelectGroupsSetItem& x, const TWaitingSelectGroupsSetItem& y) const {
            const auto& [xGroupId, xIter] = x;
            const auto& [yGroupId, yIter] = y;
            if (xGroupId < yGroupId) {
                return true;
            } else if (yGroupId < xGroupId) {
                return false;
            } else {
                const TWaitingSelectGroupsItem *xPtr = xIter == std::list<TWaitingSelectGroupsItem>::iterator() ? nullptr : &*xIter;
                const TWaitingSelectGroupsItem *yPtr = yIter == std::list<TWaitingSelectGroupsItem>::iterator() ? nullptr : &*yIter;
                return xPtr < yPtr;
            }
        }
    };

    std::list<TWaitingSelectGroupsItem> WaitingSelectGroups;
    std::set<TWaitingSelectGroupsSetItem, TWaitingSelectGroupsLess> GroupToWaitingSelectGroupsItem;

    void UpdateWaitingGroups(const THashSet<TGroupId>& groupIds);

    ITransaction* CreateTxInitScheme();
    ITransaction* CreateTxMigrate();
    ITransaction* CreateTxLoadEverything();
    ITransaction* CreateTxUpdateEnableConfigV2(bool value);
    ITransaction* CreateTxUpdateSeenOperational(TVector<TGroupId> groups);
    ITransaction* CreateTxCleanupStaleStorageEntries();
    // validate addition of the pile against the storage config being proposed, then send the response
    ITransaction* CreateTxValidateAddBridgePile(TBridgePileId pileId, NKikimrBlobStorage::TStorageConfig&& storageConfig,
        std::unique_ptr<IEventHandle> response);
    // validate removal of the pile, then send the response
    ITransaction* CreateTxValidateRemoveBridgePile(TBridgePileId pileId, std::unique_ptr<IEventHandle> response);
    ITransaction* CreateTxValidateBridgeRollback(TBridgePileId pileId, std::unique_ptr<IEventHandle> response);

    struct TAuditLogInfo {
        TString PeerName;
        const NACLib::TUserToken UserToken;
    };

    ITransaction* CreateTxCommitConfig(TYamlConfig&& yamlConfig,
        std::optional<NKikimrBlobStorage::TStorageConfig>&& storageConfig,
        std::unique_ptr<IEventHandle> handle,
        std::optional<bool> switchEnableConfigV2, std::optional<TAuditLogInfo>&& auditLogInfo);

    struct TVDiskAvailabilityTiming {
        TVSlotId VSlotId;
        TInstant LastSeenReady;
        TInstant LastGotReplicating;
        TDuration ReplicationTime;

        TVDiskAvailabilityTiming() = default;
        TVDiskAvailabilityTiming(const TVDiskAvailabilityTiming&) = default;
        TVDiskAvailabilityTiming& operator=(const TVDiskAvailabilityTiming&) = default;

        TVDiskAvailabilityTiming(const TVSlotInfo& vslot)
            : VSlotId(vslot.VSlotId)
            , LastSeenReady(vslot.LastSeenReady)
            , LastGotReplicating(vslot.LastGotReplicating)
            , ReplicationTime(vslot.ReplicationTime)
        {}
    };
    ITransaction* CreateTxUpdateLastSeenReady(std::vector<TVDiskAvailabilityTiming> timingQ);

    void Handle(TEvPrivate::TEvDropDonor::TPtr ev);

    void AllocatePDiskWithSerial(TConfigState& state, ui32 nodeId, const TSerial& serial, TDriveSerialInfo *driveInfo);
    void ValidatePDiskWithSerial(TConfigState& state, ui32 nodeId, const TSerial& serial, const TDriveSerialInfo& driveInfo,
            std::function<TDriveSerialInfo*()> getMutableItem);
    void FitPDisksForUserConfig(TConfigState &state);
    void FitGroupsForUserConfig(TConfigState &state, ui32 availabilityDomainId,
        const NKikimrBlobStorage::TConfigRequest& cmd, std::deque<ui64> expectedSlotSize,
        NKikimrBlobStorage::TConfigResponse::TStatus& status, bool requireCorrectLayout);

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Bridge operation

    static constexpr TDuration DisconnectedSyncerReactionTime = TDuration::Seconds(10);
    // the time given to nodes to report their syncers to the new BSC instance, until then their number is not known
    static constexpr TDuration SyncerReportingTime = TDuration::Seconds(10);

    struct TSyncerProgress {
        ui64 BytesDone = 0;
        ui64 BytesTotal = 0;
        ui64 BytesError = 0;
        ui64 BlobsDone = 0;
        ui64 BlobsTotal = 0;
        ui64 BlobsError = 0;
        ui64 BytesToCopy = 0;
        ui64 BytesCopied = 0;
        bool ScanFinished = false;
        ui64 ScannedItems = 0;
    };

    struct TSyncersRequiringAction;

    enum class EStandbyDirty {
        None,
        Garbage, // garbage collection only: barriers and do-not-keep flags are not forwarded, keep flags may be lost
        Data, // a blob write may have been lost as well, so the data of every blob is checked
    };

    enum class ESyncerMode {
        Sync, // the syncer moves the part to its next stage
        Reconcile, // the pass reconciling the part of HOT_STANDBY pile, its stage stays as it is
        Promote, // the reconciliation of the part promoted from HOT_STANDBY, synced by the seal following it
    };

    struct TSyncerState
        : TIntrusiveListItem<TSyncerState, TSyncersRequiringAction>
    {
        struct TPerNodeInfo {
            struct TProgressBaseline {
                ui64 BytesDone = 0;
                ui64 BlobsDone = 0;
                ui64 BytesCopied = 0;
                ui64 ScannedItems = 0;
            };
            TGroupId SourceGroupId;
            TSyncerProgress Progress;
            std::optional<NKikimrBridge::TGroupState::EStage> ProgressStage;
            ui64 ProgressRound = 0;
            ui32 ProgressGeneration = 0;
            ui32 ProgressBaselineFields = 0;
            TProgressBaseline ProgressBaseline;
            ui64 AssignmentId = 0; // the attempt the node reports the result of, zero for the one adopted from the node
            ESyncerMode Mode = ESyncerMode::Sync;
            EStandbyDirty Repairs = EStandbyDirty::None; // what the reconciliation repairs, every blob's data for Data
        };
        const TGroupId BridgeProxyGroupId;
        const TGroupId TargetGroupId;
        THashMap<TNodeId, TPerNodeInfo> NodeIds;
        bool InCommit = false;
        ui64 StaticCommitCookie = 0;
        // the syncer finished with an error is started again after a while only, as it may fail again at once
        TBackoffTimer RetryBackoff{100, 30000};
        TMonotonic NotBefore;

        // what is left to copy into the target, see GetBridgeSyncRemaining; it outlives the syncers of the stage, as
        // each of them starts from zero
        std::optional<NKikimrBridge::TGroupState::EStage> CopyStage;
        ui64 CopyRound = 0; // BecameUnsyncedGeneration of LastProgress and KnownRemaining
        std::optional<TSyncerProgress> LastProgress; // the latest report of a syncer in CopyStage
        std::optional<ui64> KnownRemaining; // what was left at the latest report with a finished scan in CopyStage
        // bytes copied into the target by all of its syncers, and its samples over BridgeSyncRateWindow for the rate
        ui64 CopiedTotal = 0;
        std::deque<std::tuple<TMonotonic, ui64>> CopiedSamples;
        ui64 CopyRate = 0; // bytes per second
        // What the part of HOT_STANDBY pile may have missed since the last reconciliation pass started; nothing is
        // known about the part when the entry gets created (BSC has started, or the part has been reset).
        EStandbyDirty StandbyDirty = EStandbyDirty::Data;
        // Unset for ordinary sync. A full standby scan is current only if it covers all reported data misses.
        std::optional<bool> StandbyScanCurrent;
        // the passes are this far apart at least, and the failed ones are retried with backoff; the sync of the part of
        // the pile rejoining doesn't wait for them
        TMonotonic StandbyNotBefore;
        TBackoffTimer StandbyRetryBackoff{100, 30000};

        // The writers BSC can't learn the misses of: the nodes lost since the part entered standby (that haven't
        // registered again), and the ones of the time before BSC started, unless the part has been reset since.
        THashSet<TNodeId> StandbyLostWriters;
        bool StandbyWritersUnknown = true;

        // When the pile goes NOT_SYNCHRONIZED_2 right from HOT_STANDBY, the part has to have missed nothing written before
        // its fence to be taken for synced: every node reports when its bridge proxies have resolved their background
        // writes to it and the client writes they copy, and every miss with them. Every reconciliation pass of the part
        // is followed by a seal, and the part is synced when a seal finds nothing missed since the last pass started.
        ui64 StandbySealId = 0; // zero when the next step of the promotion starts a seal
        ui32 StandbySealGeneration = 0; // the generation of the bridge proxy group sealed
        bool StandbySealDone = false;
        THashSet<TNodeId> StandbySealPendingNodes;
        THashSet<TNodeId> StandbySealSentNodes; // the pending nodes asked over their current registration
        THashSet<TNodeId> StandbySealFlushSentNodes; // and asked to flush
        bool StandbySealFlushing = false; // the background writes of client writes over are not waited for
        THashSet<TNodeId> StandbySealExcludedNodes; // the unregistered ones given up are not waited for again
        TMonotonic StandbySealStarted;

        TSyncerState(TGroupId bridgeProxyGroupId, TGroupId targetGroupId)
            : BridgeProxyGroupId(bridgeProxyGroupId)
            , TargetGroupId(targetGroupId)
        {}
    };

    THashMap<TGroupId, TSyncerState> TargetGroupToSyncerState;
    ui64 NextStaticSyncerCommitCookie = 0;
    std::set<std::tuple<TNodeId, TSyncerState*>> NodeToSyncerState;
    TIntrusiveList<TSyncerState, TSyncersRequiringAction> SyncersRequiringAction; // filled by EnqueueSyncer only
    bool SyncersScheduled = false;
    TMonotonic SyncersRetryAt = TMonotonic::Max(); // when ProcessSyncers is scheduled to start the syncers that failed
    // syncers beyond this number wait for their turn, which comes after each stage; those of static groups only count, as
    // there are few of them and they matter the most; 0 means no limit
    Schema::State::BridgeSyncMaxSyncers::Type BridgeSyncMaxSyncers = Schema::State::BridgeSyncMaxSyncers::Default;

    // the limit for the whole cluster gets divided equally between the nodes hosting syncers; the nodes get a new share
    // only when one of them starts hosting or stops doing so, or when the limit changes
    ui64 BridgeSyncTotalRate = 0;
    std::optional<ui64> BridgeSyncNodeRate; // unset until nodes have had time to report their syncers after BSC start
    bool BridgeSyncNodeRatesDirty = true; // syncer placement or the limit has changed since BridgeSyncNodeRate was found
    THashMap<TNodeId, ui64> SentBridgeSyncNodeRates; // the rate last sent to a node by this BSC instance

    bool CheckingUnsyncedBridgePiles = false;
    bool NotifyBridgeSyncFinishedErrors = false;
    bool RecheckUnsyncedBridgePiles = false;
    ui32 NumPendingBridgeSyncFinishedResponses = 0;

    void CheckUnsyncedBridgePiles();

    // BSC part of an operation driven by distconf state, performed until it succeeds: it is checked again when the state
    // changes while the step is running, and retried after a while when it fails
    struct TRetriableStep {
        const ui32 RetryEventType;
        bool Running = false;
        bool Recheck = false;
        bool RetryScheduled = false;
        TBackoffTimer RetryBackoff{100, 30000};
    };

    // returns true when the step has to be started now
    bool StartRetriableStep(TRetriableStep& step);
    // returns true when the step has to be checked again right away
    bool FinishRetriableStep(TRetriableStep& step, bool failed);
    void OnRetriableStepRetry(TRetriableStep& step);

    TRetriableStep BridgeConversionStep{TEvPrivate::EvRetryBridgeConversion};

    void CheckBridgeConversion();
    void OnBridgeConversionStepDone(bool failed);
    void HandleRetryBridgeConversion();

    TRetriableStep BridgePileOperationStep{TEvPrivate::EvRetryBridgePileOperation};

    // perform BSC part of the pending pile operation from ClusterStateDetails, if there is one
    void CheckBridgePileOperation();
    void OnBridgePileOperationStepDone(TBridgePileId pileId,
        NKikimrBridge::TClusterStateDetails::TPendingPileOperation::EKind kind, ui64 operationId,
        std::optional<TString> error);
    void HandleRetryBridgePileOperation();

    // bring the bridged groups relying on single parts in line with the modes of their pools: the ones of bridged pools
    // stop relying on them when all their parts are synced, the ones of ordinary pools lose their other parts
    TRetriableStep BridgeGroupModesStep{TEvPrivate::EvRetryBridgeGroupModes};
    bool BridgeGroupModesCheckScheduled = false;
    // local lease confirmations of the bridged group are retired by blocking BridgeGroupFenceTabletId in it up to its
    // generation before its parts stop getting tablet blocks (see NBridge::MaxLocalLease)
    struct TLocalLeaseFence {
        ui32 Generation = 0;
        ui32 Pending = 0; // replies awaited
        bool Queued = false; // in LocalLeaseFenceQueue
        bool Failed = false;
        bool Done = false;
        TMonotonic RetryAt; // of the failed one
    };
    THashMap<TGroupId, TLocalLeaseFence> LocalLeaseFences;
    std::deque<TGroupId> LocalLeaseFenceQueue;
    size_t LocalLeaseFencesInFlight = 0; // groups with Pending
    bool LocalLeaseFencesDone = false; // some group has got its fence since the last check
    static constexpr size_t MaxLocalLeaseFencesInFlight = 64;
    bool AreLocalLeasesFenced(TConfigState& state, const TGroupInfo& group);
    void SendQueuedLocalLeaseFences();
    void ForgetLocalLeaseFences();
    size_t SendLocalLeaseFence(TActorId sender, const TGroupInfo& group, ui64 cookie) const;
    void Handle(TEvBlobStorage::TEvBlockResult::TPtr ev);
    void CheckBridgeGroupModes();
    void OnBridgeGroupModesStepDone(bool failed, bool recheckLater);
    void HandleRetryBridgeGroupModes();
    void HandleCheckBridgeGroupModes();

    // the parts of the groups being made ordinary ones stop getting requests first, and they are deleted after this
    // delay, so that the requests issued with older group info get finished meanwhile
    static constexpr TDuration BridgePartDropDelay = TDuration::Seconds(30);
    // parts which have stopped getting requests, and when BSC has noticed this
    THashMap<TGroupId, TMonotonic> DroppedBridgePartsSince;

    // add the part in the pile to every bridged group of bridged pool lacking it; added gets (bridge proxy group, new
    // part) pairs
    void AddBridgePileGroups(TConfigState& state, TBridgePileId pileId, ui64 becameUnsyncedGeneration,
        std::vector<std::tuple<TGroupId, TGroupId>> *added);

    // part of the bridged group to be created in the pile; it is unsynced from the beginning
    struct TBridgeGroupPart {
        TGroupId ProxyGroupId;
        TBridgePileId PileId;
        ui64 BecameUnsyncedGeneration = 0; // the one of the current sync of the pile, if there is one going
    };

    // create the parts of bridged groups, throws TExError when some can't be placed; added gets (bridge proxy group,
    // new part) pairs
    void AddBridgeGroupParts(TConfigState& state, const std::vector<TBridgeGroupPart>& parts,
        std::vector<std::tuple<TGroupId, TGroupId>> *added, std::set<TBridgePileId> validatedBackupPiles = {});

    // Remove bridged parts and their dedicated backup infrastructure. Inline groups keep serving as bridge proxies.
    // Backing pools retain their requested capacity. VDisks from unrelated groups prevent removal.
    // Returns the number of bridged groups that lost their part.
    size_t RemoveBridgePileGroups(TConfigState& state, TBridgePileId pileId);

    // make bridged pools and groups ordinary ones when the bridged cluster is being rolled back: the pile is the only one
    // left (the implicit one), and every bridged group has to be the inline pile in it; pools get the settings the pile
    // has for them (pile overrides included); returns the number of groups made ordinary, throws TExError naming the
    // groups that can't be made such
    size_t RollbackBridgedGroups(TConfigState& state, TBridgePileId pileId);

    // delete the part of the bridged group in the pile along with its data; the group serves as bridge proxy only when
    // its inline pile goes away
    void DropBridgeGroupPart(TConfigState& state, TGroupId proxyGroupId, TBridgePileId pileId);

    // the parts of HOT_STANDBY piles are reconciled with their sources by this many syncers at most, and a part not more
    // often than this
    static constexpr size_t MaxStandbyReconcilers = 16;
    static constexpr TDuration StandbyReconcileInterval = TDuration::Minutes(1);

    void MarkStandbyDirty(TSyncerState& syncerState, EStandbyDirty dirty) {
        syncerState.StandbyDirty = Max(syncerState.StandbyDirty, dirty);
        if (dirty == EStandbyDirty::Data && syncerState.StandbyScanCurrent.value_or(false)) {
            syncerState.StandbyScanCurrent = false;
            SysViewChangedGroups.insert(syncerState.TargetGroupId);
        }
    }

    // the node has registered anew: the reports of the parts it has found missing a write may have got lost with its
    // pipe, and its bridge proxies may have restarted with background writes in flight
    void MarkAllStandbyDirty();

    // the node can't tell BSC what it misses until it registers again
    void OnStandbyWriterLost(TNodeId nodeId);

    // the node has registered, and it gets the seals in progress in its response
    void OnStandbyWriterRegistered(TNodeId nodeId, NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate *response);

    // The seal of the part promoted from HOT_STANDBY waits for every registered node, as it answers when its client
    // writes are over; after this time, the nodes don't wait for the background writes of the client writes that are
    // over, as one may hang with no event to tell, and report them lost. The node that is not registered is given up when
    // it is still not there this long after the seal has started and the node has disconnected (or after the seal has
    // started, for the writers unknown since BSC start), and the part gets thoroughly reconciled after the fence then: a
    // node may be gone for good, with no event to tell either.
    static constexpr TDuration StandbySealTimeout = TDuration::Seconds(30);
    ui64 NextStandbySealId = 0;
    THashSet<TGroupId> StandbySealingTargets; // the parts with seals in progress, some may have gone

    void StartStandbySeal(TSyncerState& syncerState, const TGroupInfo& proxyGroup, TMonotonic now,
        THashSet<TNodeId>& nodesToUpdate);
    // flush the seal and give up the pending nodes that are not registered, when it is time; returns when it is next
    TMonotonic AdvanceStandbySeal(TSyncerState& syncerState, TMonotonic now, THashSet<TNodeId>& nodesToUpdate);
    // add the seals the node is to answer and hasn't been asked for
    void AddStandbySeals(TNodeId nodeId, NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate *update);

    // switch the part promoted from HOT_STANDBY to SYNCED, as it has missed nothing
    void CommitStandbyPromotion(TSyncerState& syncerState, TGroupId groupId, const TGroupInfo& group);

    // commit the new stage of the part in the group state, along with the stage update of its sync state made by caller
    void CommitBridgeGroupStage(TSyncerState& syncerState, TGroupId groupId, ui32 generation,
        NKikimrBlobStorage::TGroupInfo bridgeGroupInfo, bool staticGroup);

    // syncer attempts are told apart across BSC restarts
    ui64 NextSyncerAssignmentId = 0;
    ui64 MakeSyncerAssignmentId();

    // pile with pending operation, which BSC has not finished yet; such pile is not synced in any case
    TBridgePileId GetPendingOperationPileId() const;

    // sync state of the unsynced pile from the cluster state details, nullptr if the pile is not unsynced
    const NKikimrBridge::TClusterStateDetails::TPileSyncState *FindPileSyncState(TBridgePileId pileId) const;

    // the pile is being removed, so new groups get no parts there
    bool IsBridgePileBeingRemoved(TBridgePileId pileId) const;
    // the bridged cluster is being rolled back: new pools and groups are ordinary ones, bridged groups stay as they are
    bool IsBeingRolledBack() const;
    // the pile is being added, while this BSC hasn't added parts in it to its groups yet; the groups created meanwhile get
    // no part in the pile, the addition gives it to them
    bool IsBridgePileAwaitingParts(TBridgePileId pileId) const;
    ui64 BridgePileAddedOperationId = 0; // ADD operation BSC has done its part of (in memory, it is repeated on restart)

    void UpdateBridgeSyncCounters();
    NBridgeStorage::TCopyObservation ObserveBridgeStorageCopy(const NBridgeStorage::TGroupContext& group,
        const TBridgeInfo::TPile& pile, const NKikimrBridge::TClusterStateDetails::TPileSyncState* syncState,
        bool bridged) const;
    NKikimrBridge::ESynchronizationStatus GetBridgeSyncStatus(TGroupId groupId);
    void Handle(TEvBlobStorage::TEvControllerQueryBridgeStorage::TPtr& ev);
    void Handle(TEvBlobStorage::TEvControllerSetBackupCredentials::TPtr ev);
    Ydb::StatusIds::StatusCode SelectBridgeStoragePools(const NKikimrBridge::TStorageQuery& query,
        std::set<TBoxStoragePoolId>& selected, NBridgeStorage::TReportBudget& budget, TString& error) const;

    // bytes left to copy into the target group of a pile in the given sync stage; Complete is set when the number
    // comes from a scan that has gone over all the blobs, otherwise it's a lower bound; nothing is known before any
    // scan
    struct TBridgeSyncRemaining {
        ui64 Bytes = 0;
        bool Complete = false;
    };
    std::optional<TBridgeSyncRemaining> GetBridgeSyncRemaining(const NKikimrBridge::TGroupState::TPile& pile) const;
    const NKikimrBridge::TGroupState::TPile* FindBridgeSyncPile(TGroupId targetGroupId, ui64* currentRound = nullptr);
    std::optional<TInstant> GetBridgeSyncLastProgressTimestamp(TGroupId targetGroupId);
    void RecordBridgeSyncProgress(TGroupId targetGroupId, ui64 round, TInstant timestamp);
    void ForgetBridgeSyncProgress(TGroupId targetGroupId, ui64 round);
    void UpdateBridgeSyncCopyProgress(TSyncerState& syncerState, const NKikimrBridge::TGroupState::TPile& pile,
        const TSyncerProgress& progress);
    void UpdateBridgeSyncCopyRates();
    static constexpr TDuration BridgeSyncRateWindow = TDuration::Minutes(1);

    void ApplySyncerState(TNodeId nodeId, const NKikimrBlobStorage::TEvControllerUpdateSyncerState& update,
        TSet<TGroupId>& groupIdsToRead, bool comprehensive);

    void UpdateStaticGroupBridgeGroupInfo(TGroupId groupId, ui32 generation, NKikimrBlobStorage::TGroupInfo bridgeGroupInfo,
        TGroupId targetGroupId);

    void CheckSyncerDisconnectedNodes();

    void EnqueueSyncer(TSyncerState& syncerState);
    void ScheduleSyncers();
    void HandleProcessSyncers();
    void ProcessSyncers(THashSet<TNodeId> nodesToUpdate = {}, TSyncerState *only = nullptr);
    void OnBackupPileMemberReady(TGroupId groupId, TBridgePileId pileId);
    void SendSyncersToNodes(const THashSet<TNodeId>& nodeIds);
    bool IsNodeHostingSyncers(TNodeId nodeId) const;
    void UpdateBridgeSyncNodeRates(const THashSet<TNodeId>& nodesToUpdate);
    void FillBridgeSyncNodeRate(TNodeId nodeId, NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate *update);
    void HandleRetrySyncers();

    void SerializeSyncers(TNodeId nodeId, NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate *update,
        TSet<TGroupId>& groupIdsToRead);

    void Handle(TEvBlobStorage::TEvControllerUpdateSyncerState::TPtr ev);

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Database space state

    void Handle(TEvBlobStorage::TEvControllerSubscribeDatabaseSpace::TPtr ev);
    // To be called after changes to DatabaseSpace: marks changed pools for system views, notifies subscribers and
    // returns changed pool latches. These must be persisted (PersistDatabaseSpaceLatches) in the same transaction as the
    // state they follow from (metrics, configuration); otherwise a restart could find a latch next to the state from
    // before its change, and evaluate it differently.
    [[nodiscard]] std::map<TBoxStoragePoolId, bool> PublishDatabaseSpaceChanges();
    // the same inside a transaction that persists the state the changes follow from
    void CommitDatabaseSpaceChanges(NIceDb::TNiceDb& db);
    void PersistDatabaseSpaceLatches(NIceDb::TNiceDb& db, const std::map<TBoxStoragePoolId, bool>& latches);
    // for the latches published outside of the transaction persisting them: writes their current values
    void PersistChangedDatabaseSpaceLatches(NIceDb::TNiceDb& db, const std::map<TBoxStoragePoolId, bool>& changed);
    void SendDatabaseSpaceState(TNodeId nodeId, TDatabaseSpaceTracker::TScope scope);
    void UpdateDatabaseSpaceOnPileChanges();
    void UpdateDatabaseSpaceGroup(const TGroupInfo& group);
    void UpdateDatabaseSpaceGroup(const TGroupInfo& group, const TGroupInfo::TGroupFinder& finder,
        const TBridgeInfo *bridgeInfo);
    void UpdateDatabaseSpacePool(const TBoxStoragePoolId& poolId, const TStoragePoolInfo& pool);
    void RenderDatabaseSpace(IOutputStream& out);

    void ApplyStaticGroupUpdateForSyncers(std::map<TGroupId, TStaticGroupInfo>& prevStaticGroups);

    struct TBridgeSyncState {
        NKikimrBridge::TGroupState::EStage Stage;
        TString LastError;
        TInstant LastErrorTimestamp;
        TInstant FirstErrorTimestamp;
        ui32 ErrorCount = 0;
        // what the blob scan of the stage before Stage has found missing from the target, in blob bytes; there is a row
        // with this field and no errors, so that BSC restarts don't lose it
        std::optional<ui64> EstimatedBytesToCopy;
        ui64 EstimateRound = 0;
    };
    THashMap<TGroupId, TBridgeSyncState> BridgeSyncState;

    // Progress belongs to a whole synchronization round and survives stage/error cleanup.
    struct TBridgeSyncProgress {
        ui64 BecameUnsyncedGeneration = 0;
        TInstant LastConfirmedProgressAt;
    };
    THashMap<TGroupId, TBridgeSyncProgress> BridgeSyncProgress;

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Node warden interoperation

    ui64 NextInvokeOnRootCookie = 1;
    struct TInvokeOnRootCommand {
        NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot Request;
        std::function<void(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult&)> Callback;
        TBackoffTimer Timer{10, 3000};
        TMonotonic StartedAt;
        bool Alarmed = false; // the command has been retried for too long, which is reported
    };
    static constexpr TDuration InvokeOnRootAlarmTimeout = TDuration::Minutes(1);
    THashMap<ui64, TInvokeOnRootCommand> InvokeOnRootCommands;

    void InvokeOnRoot(NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot&& request,
        std::function<void(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult&)>&& callback);

    void Handle(NStorage::TEvNodeConfigInvokeOnRootResult::TPtr ev);

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::BS_CONTROLLER_ACTOR;
    }

    TBlobStorageController(const TActorId &tablet, TTabletStorageInfo *info);

    ~TBlobStorageController();

    STFUNC(StateInit) {
        YDB_LOG_DEBUG_COMP(BS_CONTROLLER, "StateInit event",
            {"marker", "BSC05"},
            {"type", ev->GetTypeRewrite()},
            {"event", DescribeStartupEvent(*ev)});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvInterconnect::TEvNodesInfo, Handle);
            hFunc(TEvNodeWardenStorageConfig, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            default:
                StateInitImpl(ev, SelfId());
        }
    }

    std::multimap<ui32, std::unique_ptr<IEventHandle>> IncomingEventQ; // sorted by priority

    ui32 GetEventPriority(IEventHandle *ev);

    void EnqueueIncomingEvent(STATEFN_SIG) {
        const ui32 priority = GetEventPriority(ev.Get());
        if (IncomingEventQ.empty()) { // for the first event in the queue we have to push special event
            PushProcessIncomingEvent();
        }
        IncomingEventQ.emplace(priority, std::unique_ptr<IEventHandle>(ev.Release()));
    }

    void PushProcessIncomingEvent() {
        TActivationContext::Send(new IEventHandle(TEvPrivate::EvProcessIncomingEvent, 0, SelfId(), {}, nullptr, 0));
    }

    void ProcessIncomingEvent() {
        Y_ABORT_UNLESS(!IncomingEventQ.empty());
        const auto it = IncomingEventQ.begin();
        ProcessControllerEvent(it->second.release());
        IncomingEventQ.erase(it);
        if (!IncomingEventQ.empty()) {
            PushProcessIncomingEvent();
        }
    }

    bool ValidateIncomingNodeWardenEvent(const IEventHandle& ev) {
        auto makeError = [&](TString message) {
            YDB_LOG_ERROR_COMP(BS_CONTROLLER, "ValidateIncomingNodeWardenEvent error",
                {"marker", "BSC16"},
                {"sender", ev.Sender},
                {"pipeServerId", ev.Recipient},
                {"interconnectSessionId", ev.InterconnectSession},
                {"type", ev.GetTypeRewrite()},
                {"message", message});
            return false;
        };

        switch (ev.GetTypeRewrite()) {
            case TEvBlobStorage::EvControllerRegisterNode: {
                if (const auto pipeIt = PipeServerToNode.find(ev.Recipient); pipeIt == PipeServerToNode.end()) {
                    return makeError("incorrect pipe server");
                } else if (pipeIt->second) {
                    return makeError("duplicate RegisterNode event");
                }
                break;
            }

            case TEvBlobStorage::EvControllerGetGroup:
                if (ev.Sender == SelfId()) {
                    break;
                } else if (ev.Cookie == Max<ui64>()) {
                    break; // for testing purposes
                }
                [[fallthrough]];
            case TEvBlobStorage::EvControllerUpdateDiskStatus:
            case TEvBlobStorage::EvControllerProposeGroupKey:
            case TEvBlobStorage::EvControllerUpdateGroupStat:
            case TEvBlobStorage::EvControllerScrubQueryStartQuantum:
            case TEvBlobStorage::EvControllerScrubQuantumFinished:
            case TEvBlobStorage::EvControllerScrubReportQuantumInProgress:
            case TEvBlobStorage::EvControllerUpdateNodeDrives:
            case TEvBlobStorage::EvControllerSubscribeDatabaseSpace:
            case TEvBlobStorage::EvControllerNodeReport: {
                if (const auto pipeIt = PipeServerToNode.find(ev.Recipient); pipeIt == PipeServerToNode.end()) {
                    return makeError("incorrect pipe server");
                } else if (const auto& nodeId = pipeIt->second; !nodeId) {
                    return makeError("no RegisterNode event received");
                } else if (*nodeId != ev.Sender.NodeId()) {
                    return makeError("NodeId mismatch");
                } else if (TNodeInfo *node = FindNode(*nodeId); !node) {
                    return makeError("no TNodeInfo record for node");
                } else if (node->InterconnectSessionId != ev.InterconnectSession) {
                    return makeError("InterconnectSession mismatch");
                } else if (node->ConnectedServerId != ev.Recipient) {
                    return makeError("pipe server mismatch");
                }
                break;
            }
        }

        return true;
    }

    void ProcessControllerEvent(TAutoPtr<IEventHandle> ev) {
        const ui32 type = ev->GetTypeRewrite();
        THPTimer timer;

        if (!ValidateIncomingNodeWardenEvent(*ev)) {
            return;
        }

        switch (type) {
            hFunc(TEvBlobStorage::TEvControllerRegisterNode, Handle);
            hFunc(TEvBlobStorage::TEvControllerGetGroup, Handle);
            hFunc(TEvBlobStorage::TEvControllerQueryBridgeStorage, Handle);
            hFunc(TEvBlobStorage::TEvControllerSetBackupCredentials, Handle);
            hFunc(TEvBlobStorage::TEvControllerSelectGroups, Handle);
            hFunc(TEvBlobStorage::TEvControllerUpdateDiskStatus, Handle);
            hFunc(TEvBlobStorage::TEvControllerUpdateGroupStat, Handle);
            hFunc(TEvBlobStorage::TEvControllerGroupMetricsExchange, Handle);
            hFunc(TEvBlobStorage::TEvControllerUpdateNodeDrives, Handle);
            hFunc(TEvControllerCommitGroupLatencies, Handle);
            hFunc(TEvBlobStorage::TEvRequestControllerInfo, Handle);
            hFunc(TEvBlobStorage::TEvControllerNodeReport, Handle);
            hFunc(TEvBlobStorage::TEvControllerConfigRequest, Handle);
            hFunc(NGroupSyncer::TEvGroupState::TEvPropose, Handle);
            hFunc(TEvBlobStorage::TEvControllerProposeGroupKey, Handle);
            hFunc(TEvPrivate::TEvUpdateSystemViews, Handle);
            cFunc(TEvPrivate::EvUpdateSelfHealCounters, UpdateSelfHealCounters);
            hFunc(TEvPrivate::TEvDropDonor, Handle);
            hFunc(TEvBlobStorage::TEvControllerScrubQueryStartQuantum, Handle);
            hFunc(TEvBlobStorage::TEvControllerScrubQuantumFinished, Handle);
            hFunc(TEvBlobStorage::TEvControllerScrubReportQuantumInProgress, Handle);
            hFunc(TEvBlobStorage::TEvControllerGroupDecommittedNotify, Handle);
            cFunc(TEvPrivate::EvScrub, ScrubState.HandleTimer);
            cFunc(TEvPrivate::EvVSlotReadyUpdate, VSlotReadyUpdate);
            hFunc(TEvBlobStorage::TEvControllerShredRequest, ShredState.Handle);
            hFunc(TEvBlobStorage::TEvControllerSubscribeDatabaseSpace, Handle);
        }

        if (const TDuration time = TDuration::Seconds(timer.Passed()); time >= TDuration::MilliSeconds(100)) {
            YDB_LOG_ERROR_COMP(BS_CONTROLLER, "ProcessControllerEvent event processing took too much time",
                {"marker", "BSC07"},
                {"type", type},
                {"duration", time});
        }
    }

    STFUNC(StateWork);

    void LoadFinished() {
        YDB_LOG_DEBUG_COMP(BS_CONTROLLER, "LoadFinished",
            {"marker", "BSC09"});
        Become(&TThis::StateWork);

        SubscribeToFeatureFlags();

        ValidateInternalState();
        UpdatePDisksCounters();
        IssueInitialGroupContent();
        InitializeSelfHealState();
        PushStaticGroupsToSelfHeal();
        UpdateSystemViews();
        UpdateSelfHealCounters();
        SignalTabletActive(TActivationContext::AsActorContext());
        GroupStateActorId = Register(NGroupSyncer::CreateGroupStateActor(SelfId()));
        for (const auto& [groupId, group] : GroupMap) {
            UpdateGroupStateActor(groupId);
            if (group->IsBackupPileMember()) {
                BackupPileConfigs[group->BridgePileId].Add(groupId, group->GetBackupPileConfigState());
            }
        }
        Loaded = true;
        LoadedAt = TActivationContext::Monotonic();
        ScheduleSyncers();
        UpdateBackupPileConfigs();
        UpdatePileOverrides();
        ApplyStorageConfig();
        ReconcileDataCenterStates();

        // configs handled while loading (the first one at least) didn't make BSC check parts of its groups in unsynced
        // piles: the ones not reset for the current sync of the pile yet are reset now, and if everything is synced
        // already (e.g. the notification got lost with the restart), distconf gets notified
        if (StorageConfig && BridgeInfo) {
            RecheckUnsyncedBridgePiles = true;
            CheckUnsyncedBridgePiles();
        }

        for (const auto& [id, info] : GroupMap) {
            if (info->VirtualGroupState) {
                StartVirtualGroupSetupMachine(info.Get());
            }
        }
        for (auto& [groupId, info] : BlobDepotDeleteQueue) {
            StartVirtualGroupDeleteMachine(groupId, info);
        }

        for (; !InitQueue.empty(); InitQueue.pop_front()) {
            TAutoPtr<IEventHandle> &ev = InitQueue.front();
            YDB_LOG_DEBUG_COMP(BS_CONTROLLER, "Dequeue",
                {"marker", "BSC08"},
                {"tabletId", TabletID()},
                {"type", ev->GetTypeRewrite()},
                {"event", DescribeStartupEvent(*ev)});
            StateWork(ev);
        }

        ShredState.Initialize();
        CheckSyncerDisconnectedNodes();
        CheckBridgeConversion();
        CheckBridgePileOperation();
        CheckBridgeGroupModes();
    }

    void UpdatePDisksCounters() {
        ui32 numWithoutExpectedSlotCount = 0;
        ui32 numWithoutSerial = 0;
        ui32 numWithoutInferredSettings = 0;
        ui32 numWithInferredSettingsUnknown = 0;
        ui32 numVDisksTooSmall = 0;
        ui32 numVDisksTooLarge = 0;
        for (const auto& [id, pdisk] : PDisks) {
            ui32 effectiveExpectedSlotCount, effectiveSlotSizeInUnits;
            pdisk->ExtractInferredPDiskSettings(effectiveExpectedSlotCount, effectiveSlotSizeInUnits);
            // Check if we should infer PDisk slot count based on global settings
            bool settingsShouldBeInferred = !pdisk->HasExpectedSlotCount &&
                !pdisk->HasExpectedSlotSize &&
                StorageConfig && StorageConfig->HasBlobStorageConfig() &&
                StorageConfig->GetBlobStorageConfig().HasInferPDiskSlotCountSettings() &&
                (pdisk->Kind.Type() == NPDisk::DEVICE_TYPE_ROT ?
                    StorageConfig->GetBlobStorageConfig().GetInferPDiskSlotCountSettings().HasRot() :
                    StorageConfig->GetBlobStorageConfig().GetInferPDiskSlotCountSettings().HasSsd());

            numWithoutExpectedSlotCount += !effectiveExpectedSlotCount;
            numWithoutSerial += !pdisk->ExpectedSerial;
            numWithoutInferredSettings += !settingsShouldBeInferred;
            numWithInferredSettingsUnknown += settingsShouldBeInferred && !effectiveExpectedSlotCount;

            if (!effectiveExpectedSlotCount) {
                continue;
            }
            if (pdisk->GetEffectiveExpectedSlotSize()) {
                continue;
            }

            for (const auto& [_, vslot] : pdisk->VSlotsOnPDisk) {
                if (!vslot->Group) {
                    continue;
                }
                const ui32 groupSizeInUnits = Max(vslot->Group->GroupSizeInUnits, 1u);
                if (groupSizeInUnits < effectiveSlotSizeInUnits) {
                    numVDisksTooSmall++;
                } else if (groupSizeInUnits > effectiveSlotSizeInUnits) {
                    numVDisksTooLarge++;
                }
            }
        }
        auto& counters = TabletCounters->Simple();
        counters[NBlobStorageController::COUNTER_PDISKS_WITHOUT_EXPECTED_SLOT_COUNT].Set(numWithoutExpectedSlotCount);
        counters[NBlobStorageController::COUNTER_PDISKS_WITHOUT_EXPECTED_SERIAL].Set(numWithoutSerial);
        counters[NBlobStorageController::COUNTER_PDISKS_WITHOUT_INFERRED_SETTINGS].Set(numWithoutInferredSettings);
        counters[NBlobStorageController::COUNTER_PDISKS_WITH_INFERRED_SETTINGS_UNKNOWN].Set(numWithInferredSettingsUnknown);
        counters[NBlobStorageController::COUNTER_VDISKS_WITH_SMALL_SIZE_IN_UNITS_OCCUPYING_LARGER_VSLOT].Set(numVDisksTooSmall);
        counters[NBlobStorageController::COUNTER_VDISKS_WITH_LARGE_SIZE_IN_UNITS_OCCUPYING_MULTIPLE_SMALLER_VSLOTS].Set(numVDisksTooLarge);

        ui32 numFree = 0;
        ui32 numAdded = 0;
        ui32 numRemoved = 0;
        for (const auto& [serial, driveInfo] : DrivesSerials) {
            switch (driveInfo->LifeStage) {
                case NKikimrBlobStorage::TDriveLifeStage::FREE:
                    ++numFree;
                    break;
                case NKikimrBlobStorage::TDriveLifeStage::ADDED_BY_DSTOOL:
                    ++numAdded;
                    break;
                case NKikimrBlobStorage::TDriveLifeStage::REMOVED_BY_DSTOOL:
                    ++numRemoved;
                    break;
                default:
                    break;
            }
        }

        counters[NBlobStorageController::COUNTER_DRIVE_SERIAL_FREE].Set(numFree);
        counters[NBlobStorageController::COUNTER_DRIVE_SERIAL_ADDED_BY_DSTOOL].Set(numAdded);
        counters[NBlobStorageController::COUNTER_DRIVE_SERIAL_REMOVED_BY_DSTOOL].Set(numRemoved);
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // VIRTUAL GROUP MANAGEMENT

    class TVirtualGroupSetupMachine;

    void CommitVirtualGroupUpdates(TConfigState& state);

    bool CanRunBackupPileSetup(TBridgePileId pileId) const;
    void StartVirtualGroupSetupMachine(TGroupInfo *group);
    void StartVirtualGroupDeleteMachine(TGroupId groupId, TBlobDepotDeleteQueueInfo& info);

    void Handle(TEvBlobStorage::TEvControllerGroupDecommittedNotify::TPtr ev);

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // VSLOT READINESS EVALUATION

    TVSlotReadyTimestampQ VSlotReadyTimestampQ;
    bool VSlotReadyUpdateScheduled = false;

    void VSlotReadyUpdate() {
        std::vector<TVDiskAvailabilityTiming> timingQ;

        Y_ABORT_UNLESS(VSlotReadyUpdateScheduled);
        VSlotReadyUpdateScheduled = false;

        const TMonotonic now = TActivationContext::Monotonic();
        THashSet<TGroupInfo*> groups;

        std::vector<TEvControllerUpdateSelfHealInfo::TVDiskStatusUpdate> updates;
        for (auto it = VSlotReadyTimestampQ.begin(); it != VSlotReadyTimestampQ.end() && it->first <= now;
                it = VSlotReadyTimestampQ.erase(it)) {
            Y_DEBUG_ABORT_UNLESS(!it->second->IsReady);

            updates.push_back({
                .VDiskId = it->second->GetVDiskId(),
                .IsReady = true,
            });
            it->second->IsReady = true;
            it->second->ResetVSlotReadyTimestampIter();
            if (const TGroupInfo *group = it->second->Group) {
                groups.insert(const_cast<TGroupInfo*>(group));
                it->second->LastSeenReady = TInstant::Zero();
                timingQ.emplace_back(*it->second);
                NotReadyVSlotIds.erase(it->second->VSlotId);
            }
            ScrubState.UpdateVDiskState(&*it->second);
        }
        for (TGroupInfo *group : groups) {
            if (group->CalculateGroupStatus()) {
                if (group->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING &&
                        group->VirtualGroupSetupMachineId && group->CanPublishRecommissionTarget()) {
                    Send(group->VirtualGroupSetupMachineId, new TEvents::TEvBootstrap);
                }
                SysViewChangedGroups.insert(group->ID);
                if (const auto proxy = group->BridgeProxyGroupId) {
                    SysViewChangedGroups.insert(*proxy);
                }
            }
        }
        ScheduleVSlotReadyUpdate();
        if (!timingQ.empty()) {
            Execute(CreateTxUpdateLastSeenReady(std::move(timingQ)));
        }
        if (!updates.empty()) {
            Send(SelfHealId, new TEvControllerUpdateSelfHealInfo(std::move(updates)));
        }
    }

    void ScheduleVSlotReadyUpdate() {
        if (!VSlotReadyTimestampQ.empty() && !std::exchange(VSlotReadyUpdateScheduled, true)) {
            Schedule(VSlotReadyTimestampQ.front().first, new TEvPrivate::TEvVSlotReadyUpdate);
        }
    }

    void VSlotNotReadyHistogramUpdate() {
        const TInstant now = TActivationContext::Now();
        auto& histo = TabletCounters->Percentile()[NBlobStorageController::COUNTER_NUM_NOT_READY_VDISKS];
        auto& histoReplROT = TabletCounters->Percentile()[NBlobStorageController::COUNTER_NUM_REPLICATING_VDISKS_ROT];
        auto& histoReplOther = TabletCounters->Percentile()[NBlobStorageController::COUNTER_NUM_REPLICATING_VDISKS_OTHER];
        histo.Clear();
        histoReplROT.Clear();
        histoReplOther.Clear();
        for (const TVSlotId vslotId : NotReadyVSlotIds) {
            if (const TVSlotInfo *slot = FindVSlot(vslotId)) {
                Y_ABORT_UNLESS(slot->LastSeenReady != TInstant::Zero());
                const TDuration passed = now - slot->LastSeenReady;
                histo.IncrementFor(passed.Seconds());

                TDuration timeBeingReplicating = slot->ReplicationTime;
                if (slot->GetStatus() == NKikimrBlobStorage::EVDiskStatus::REPLICATING) {
                    timeBeingReplicating += now - slot->LastGotReplicating;
                }

                if (timeBeingReplicating != TDuration::Zero()) {
                    auto& hist = slot->PDisk->Kind.Type() == NPDisk::DEVICE_TYPE_ROT
                        ? histoReplROT
                        : histoReplOther;
                    hist.IncrementFor(timeBeingReplicating.Seconds());
                }
            } else {
                Y_DEBUG_ABORT_UNLESS(false);
            }
        }
        Schedule(TDuration::Seconds(15), new TEvPrivate::TEvVSlotNotReadyHistogramUpdate);
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // STATIC GROUP OVERSEEING

    struct TStaticGroupInfo {
        TIntrusivePtr<TBlobStorageGroupInfo> Info;
        TGroupInfo::TGroupStatus Status;
        bool LayoutCorrect = true;

        TStaticGroupInfo(const NKikimrBlobStorage::TGroupInfo& group, const std::map<TGroupId, TStaticGroupInfo>& prev) {
            TStringStream err;
            Info = TBlobStorageGroupInfo::Parse(group, nullptr, &err);
            Y_VERIFY_DEBUG_S(Info, "failed to parse static group, error# " << err.Str());
            if (!Info) {
                return;
            }
            if (const auto it = prev.find(Info->GroupID); it != prev.end()) {
                const TStaticGroupInfo& item = it->second;
                Status = item.Status;
                LayoutCorrect = item.LayoutCorrect;
            }
        }

        using TStaticGroupFinder = std::function<TStaticGroupInfo*(TGroupId)>;

        void UpdateStatus(TMonotonic mono, TBlobStorageController *controller);
        void UpdateLayoutCorrect(TBlobStorageController *controller);

        TGroupInfo::TGroupStatus GetStatus(const TStaticGroupFinder& finder, const TBridgeInfo *bridgeInfo) const;
        bool IsLayoutCorrect(const TStaticGroupFinder& finder) const;
    };

    std::map<TGroupId, TStaticGroupInfo> StaticGroups;
    NKikimrBridge::EStorageMode StaticStorageMode = NKikimrBridge::STORAGE_MODE_UNSPECIFIED;

    struct TStaticVSlotInfo {
        const TVDiskID VDiskId;
        const NKikimrBlobStorage::TVDiskKind::EVDiskKind VDiskKind;
        const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk::TDonor> Donors;

        std::optional<NKikimrBlobStorage::TVDiskMetrics> PersistedVDiskMetrics;
        std::optional<NKikimrBlobStorage::TVDiskMetrics> VDiskMetrics;
        std::optional<NKikimrBlobStorage::EVDiskStatus> VDiskStatus;
        TMonotonic VDiskStatusTimestamp;
        TMonotonic ReadySince = TMonotonic::Max(); // when IsReady becomes true for this disk; Max() in non-READY state
        bool OnlyPhantomsRemain = false;
        bool MetricsCommitted = false;

        TStaticVSlotInfo(const NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk& vdisk,
                const std::map<TVSlotId, TStaticVSlotInfo>& prev, TMonotonic mono)
            : VDiskId(VDiskIDFromVDiskID(vdisk.GetVDiskID()))
            , VDiskKind(vdisk.GetVDiskKind())
            , Donors(vdisk.GetDonors())
        {
            const auto& loc = vdisk.GetVDiskLocation();
            const TVSlotId vslotId(loc.GetNodeID(), loc.GetPDiskID(), loc.GetVDiskSlotID());
            if (const auto it = prev.find(vslotId); it != prev.end()) {
                const TStaticVSlotInfo& item = it->second;
                PersistedVDiskMetrics = item.PersistedVDiskMetrics;
                VDiskMetrics = item.VDiskMetrics;
                MetricsCommitted = item.MetricsCommitted;
                VDiskStatus = item.VDiskStatus;
                VDiskStatusTimestamp = item.VDiskStatusTimestamp;
                ReadySince = item.ReadySince;
                OnlyPhantomsRemain = item.OnlyPhantomsRemain;
            } else {
                VDiskStatusTimestamp = mono;
            }
        }

        bool IsReplicatingWithPhantomsOnly() const {
            return VDiskStatus == NKikimrBlobStorage::EVDiskStatus::REPLICATING && OnlyPhantomsRemain;
        }
    };

    std::map<TVSlotId, TStaticVSlotInfo> StaticVSlots;
    std::map<TVDiskID, TVSlotId> StaticVDiskMap;

    struct TStaticPDiskInfo {
        const Schema::PDisk::NodeID::Type NodeId;
        const Schema::PDisk::PDiskID::Type PDiskId;
        const TString Path;
        const TPDiskCategory Category;
        const Schema::PDisk::Guid::Type Guid;
        Schema::PDisk::PDiskConfig::Type PDiskConfig;
        std::optional<Schema::PDisk::DiskScope::Type> DiskScope; // null when not set in host config
        ui32 ExpectedSlotCount = 0; // explicit
        ui32 SlotSizeInUnits = 0; // explicit
        ui64 ExpectedSlotSize = 0; // explicit

        // runtime info
        ui32 StaticSlotUsage = 0;
        std::optional<NKikimrBlobStorage::TPDiskMetrics> PDiskMetrics;
        TInstant PDiskMetricsUpdateTimestamp;

        TStaticPDiskInfo(const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& pdisk,
                const std::map<TPDiskId, TStaticPDiskInfo>& prev)
            : NodeId(pdisk.GetNodeID())
            , PDiskId(pdisk.GetPDiskID())
            , Path(pdisk.GetPath())
            , Category(pdisk.GetPDiskCategory())
            , Guid(pdisk.GetPDiskGuid())
        {
            if (pdisk.HasPDiskConfig()) {
                const auto& cfg = pdisk.GetPDiskConfig();
                bool success = cfg.SerializeToString(&PDiskConfig);
                Y_ABORT_UNLESS(success);
                ExpectedSlotCount = cfg.GetExpectedSlotCount();
                SlotSizeInUnits = cfg.GetSlotSizeInUnits();
                if (pdisk.HasDiskScope()) {
                    DiskScope = pdisk.GetDiskScope();
                }
                ExpectedSlotSize = cfg.GetExpectedSlotSize();
            }

            const TPDiskId pdiskId(NodeId, PDiskId);
            if (const auto it = prev.find(pdiskId); it != prev.end()) {
                const TStaticPDiskInfo& item = it->second;
                PDiskMetrics = item.PDiskMetrics;
                PDiskMetricsUpdateTimestamp = item.PDiskMetricsUpdateTimestamp;
            }
        }

        void ExtractInferredPDiskSettings(ui32& expectedSlotCount, ui32& slotSizeInUnits) const {
            if (PDiskMetrics && PDiskMetrics->HasExpectedSlotCount()) {
                expectedSlotCount = PDiskMetrics->GetExpectedSlotCount();
                slotSizeInUnits = PDiskMetrics->GetSlotSizeInUnits();
            } else {
                expectedSlotCount = ExpectedSlotCount;
                slotSizeInUnits = SlotSizeInUnits;
            }
        }

        ui32 GetEffectiveExpectedSlotCount() const {
            ui32 expectedSlotCount = 0;
            ui32 slotSizeInUnits = 0;
            ExtractInferredPDiskSettings(expectedSlotCount, slotSizeInUnits);
            return expectedSlotCount;
        }

        ui64 GetEffectiveExpectedSlotSize() const {
            return PDiskMetrics && PDiskMetrics->HasExpectedSlotSize()
                ? PDiskMetrics->GetExpectedSlotSize()
                : ExpectedSlotSize;
        }
    };

    std::map<TPDiskId, TStaticPDiskInfo> StaticPDisks;

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // DDISK MANAGING CODE

    class TTxAllocateDDiskBlockGroup;

    void Handle(TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::TPtr ev);
    void Handle(TEvBlobStorage::TEvControllerDDiskInfoListTablets::TPtr ev);
    void Handle(TEvBlobStorage::TEvControllerDDiskInfoGetTablet::TPtr ev);

    // Handles both the CMS notification pipe (CmsPipe) and forwards other
    // client pipes (e.g. Console) to their respective owners.
    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev);
    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev);

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // NODE WARDEN PIPE LIFETIME MANAGEMENT

    THashMap<TActorId, std::optional<TNodeId>> PipeServerToNode;

    void Handle(TEvTabletPipe::TEvServerConnected::TPtr& ev);
    void Handle(TEvTabletPipe::TEvServerDisconnected::TPtr& ev);
    bool OnRegisterNode(const TActorId& serverId, TNodeId nodeId, TActorId interconnectSessionId);
    void OnWardenConnected(TNodeId nodeId, TActorId serverId, TActorId interconnectSessionId);
    void OnWardenDisconnected(TNodeId nodeId, TActorId serverId);
    void EraseKnownDrivesOnDisconnected(TNodeInfo *nodeInfo);
    void SendToWarden(TNodeId nodeId, std::unique_ptr<IEventBase> ev, ui64 cookie);
    void SendInReply(const IEventHandle& query, std::unique_ptr<IEventBase> ev);

    using TVSlotFinder = std::function<void(TVSlotId, const std::function<void(const TVSlotInfo&)>&)>;

    static void Serialize(NKikimrBlobStorage::TDefineHostConfig *pb, const THostConfigId &id, const THostConfigInfo &hostConfig);
    static void Serialize(NKikimrBlobStorage::TDefineBox *pb, const TBoxId &id, const TBoxInfo &box);
    static TStoragePoolInfo ResolveStoragePoolForPile(const TBoxStoragePoolId& id, const TStoragePoolInfo& pool,
        TBridgePileId pileId, const TBridgeInfo *bridgeInfo, const TStoragePoolPileOverrideRules *rules,
        const TMap<TString, TPDiskKindInfo>& kinds);
    TStoragePoolInfo GetStoragePoolForPile(const TBoxStoragePoolId& id, TBridgePileId pileId) const;
    const TStoragePoolPileOverrideRules *GetPileOverrideRules() const; // the rules BSC follows, if any
    // the rules BSC would follow having got this StorageConfig: its ones, unless the groups don't fit them
    const TStoragePoolPileOverrideRules *GetPileOverrideRulesWith(const NKikimrBlobStorage::TStorageConfig& config) const;
    static std::optional<TString> ValidatePileOverrideKinds(const TStoragePoolPileOverrideRules& rules,
        const TMap<TString, TPDiskKindInfo>& kinds);
    std::optional<TString> CheckGroupsAgainstPileOverrides(const TStoragePoolPileOverrideRules& rules,
        const TConfigState *state = nullptr) const;
    std::optional<TString> ValidateStoragePoolPileOverrides(const NKikimrBlobStorage::TStorageConfig& config) const;
    void UpdatePileOverrides(); // adopt the overrides of StorageConfig, if they differ and fit the groups

    static void Serialize(NKikimrBlobStorage::TDefineStoragePool *pb, const TBoxStoragePoolId &id, const TStoragePoolInfo &pool);
    static void Serialize(NKikimrBlobStorage::TStoragePoolSettings *pb, const TStoragePoolInfo &pool);
    static void Serialize(NKikimrBlobStorage::TPDiskFilter *pb, const TStoragePoolInfo::TPDiskFilter &filter);
    static void Serialize(NKikimrBlobStorage::TBaseConfig::TPDisk *pb, const TPDiskId &id, const TPDiskInfo &pdisk);
    static TMaybe<TString> MaterializePDiskConfig(const TMap<TString, TPDiskKindInfo>& kinds,
        const TString& name, const TMaybe<TString>& overrides, TStringBuf validationContext = {});
    static ui64 ResolvePDiskKind(const TMap<TString, TPDiskKindInfo>& kinds, const TString& name, TMaybe<ui64> explicitKind);
    // Parses a pool filter and resolves its KindName into the numeric Kind.
    static TStoragePoolInfo::TPDiskFilter ParsePDiskFilter(const TMap<TString, TPDiskKindInfo>& kinds, ui64 boxId,
        ui64 storagePoolId, const NKikimrBlobStorage::TPDiskFilter& proto);
    static void Serialize(NKikimrBlobStorage::TVSlotId *pb, TVSlotId id);
    static void Serialize(NKikimrBlobStorage::TVDiskLocation *pb, const TVSlotInfo& vslot);
    static void Serialize(NKikimrBlobStorage::TVDiskLocation *pb, const TVSlotId& vslotId, std::optional<ui64> pdiskGuid = std::nullopt);
    static void Serialize(NKikimrBlobStorage::TBaseConfig::TVSlot *pb, const TVSlotInfo &vslot, const TVSlotFinder& finder);
    static void Serialize(NKikimrBlobStorage::TBaseConfig::TGroup *pb, const TGroupInfo &group,
        const TGroupInfo::TGroupFinder& finder, const TBridgeInfo *bridgeInfo);
    static void SerializeDonors(NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk *vdisk, const TVSlotInfo& vslot,
        const TGroupInfo& group, const TVSlotFinder& finder);
    static void SerializeGroupInfo(NKikimrBlobStorage::TGroupInfo *group, const TGroupInfo& groupInfo,
        const TStoragePoolInfo& poolInfo, const TMaybe<TKikimrScopeId>& scopeId);

    void SerializeSettings(NKikimrBlobStorage::TUpdateSettings *settings);

    static NKikimrBlobStorage::TGroupStatus::E DeriveStatus(const TBlobStorageGroupInfo::TGroupVDisks& failed);

    static bool CompareMetrics(const NKikimrBlobStorage::TPDiskMetrics& prev, const NKikimrBlobStorage::TPDiskMetrics& cur,
        bool committedAtLeastOnce);

    static bool CompareMetrics(const NKikimrBlobStorage::TVDiskMetrics& prev, const NKikimrBlobStorage::TVDiskMetrics& cur,
        bool committedAtLeastOnce);
};

} //NBsController
} // NKikimr
