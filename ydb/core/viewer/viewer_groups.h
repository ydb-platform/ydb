#pragma once
#include "json_pipe_req.h"
#include "log.h"
#include "viewer_helper.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_outofspace.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <algorithm>

namespace NKikimr::NViewer {

using TNodeId = ui32;
using TGroupId = ui32;

struct TPDiskId {
    TNodeId NodeId;
    ui32 PDiskId;

    TPDiskId() = default;

    TPDiskId(TNodeId nodeId, ui32 pdiskId)
        : NodeId(nodeId)
        , PDiskId(pdiskId)
    {}

    TPDiskId(const NKikimrSysView::TPDiskKey& key)
        : NodeId(key.GetNodeId())
        , PDiskId(key.GetPDiskId())
    {}

    TPDiskId(const NKikimrSysView::TVSlotKey& key)
        : NodeId(key.GetNodeId())
        , PDiskId(key.GetPDiskId())
    {}

    bool operator ==(const TPDiskId& a) const = default;
};

struct TVSlotId : TPDiskId {
    ui32 VDiskSlotId;

    TVSlotId() = default;

    TVSlotId(TNodeId nodeId, ui32 pdiskId, ui32 vdiskSlotId)
        : TPDiskId(nodeId, pdiskId)
        , VDiskSlotId(vdiskSlotId)
    {}

    TVSlotId(const NKikimrBlobStorage::TVSlotId& proto)
        : TVSlotId(proto.GetNodeId(), proto.GetPDiskId(), proto.GetVSlotId())
    {}

    TVSlotId(const NKikimrSysView::TVSlotKey& proto)
        : TVSlotId(proto.GetNodeId(), proto.GetPDiskId(), proto.GetVSlotId())
    {}

    TVSlotId(const NKikimrWhiteboard::TVDiskStateInfo& proto)
        : TVSlotId(proto.GetNodeId(), proto.GetPDiskId(), proto.GetVDiskSlotId())
    {}

    bool operator ==(const TVSlotId& a) const = default;
};

}

template<>
struct std::hash<NKikimr::NViewer::TPDiskId> {
    std::size_t operator ()(const NKikimr::NViewer::TPDiskId& s) const {
        return ::std::hash<NKikimr::NViewer::TNodeId>()(s.NodeId)
            ^ (::std::hash<ui32>()(s.PDiskId) << 1);
    }
};

template<>
struct std::hash<NKikimr::NViewer::TVSlotId> {
    std::size_t operator ()(const NKikimr::NViewer::TVSlotId& s) const {
        return ::std::hash<NKikimr::NViewer::TNodeId>()(s.NodeId)
            ^ (::std::hash<ui32>()(s.PDiskId) << 1)
            ^ (::std::hash<ui32>()(s.VDiskSlotId) << 2);
    }
};

namespace NKikimr::NViewer {

using namespace NActors;
using namespace NNodeWhiteboard;

enum class EGroupFields : ui8 {
    GroupId,
    PoolName,
    Kind,
    MediaType,
    Erasure,
    MissingDisks,
    State,
    Usage,
    Encryption,
    Used,
    Limit,
    Read,
    Write,
    Available,
    AllocationUnits,
    DiskSpaceUsage,
    NodeId,
    PDiskId,
    VDisk, // VDisk information
    PDisk, // PDisk information
    Latency,
    PileName,
    MaxPDiskUsage,
    MaxVDiskSlotUsage,
    MaxVDiskRawUsage,
    MaxNormalizedOccupancy,
    CapacityAlert,
    GroupSizeInUnits,
    BridgeSyncStatus,
    BridgeSyncStage,
    BridgeSyncLastError,
    BridgeSyncLastProgressTimestamp,
    BridgeSyncCopyBytesPerSecond,
    BridgeSyncRemainingBytes,
    BridgeSyncRemainingBytesComplete,
    BridgeSyncRunning,
    BridgeSyncLastErrorTimestamp,
    BridgeSyncErrorCount,
    BridgeMode,
    BridgeGroups,
    BridgeSyncSecondsLeft,
    COUNT
};

constexpr ui8 operator +(EGroupFields e) {
    return static_cast<ui8>(e);
}

class TStorageGroups : public TViewerPipeClient {
public:
    using TBase = TViewerPipeClient;
    using TThis = TStorageGroups;
    using TFieldsType = std::bitset<+EGroupFields::COUNT>;

    // Common
    std::unordered_map<TPathId, TRequestResponse<TEvTxProxySchemeCache::TEvNavigateKeySetResult>> NavigateKeySetResult;
    ui64 NavigateKeySetInFlight = 0;
    std::unordered_map<TPathId, TTabletId> PathId2HiveId;
    std::unordered_map<TTabletId, TRequestResponse<TEvHive::TEvResponseHiveStorageStats>> HiveStorageStats;
    ui64 HiveStorageStatsInFlight = 0;
    std::optional<TRequestResponse<TEvInterconnect::TEvNodesInfo>> NodesInfo;
    std::optional<TRequestResponse<TEvNodeWardenStorageConfig>> NodeWardenStorageConfigResponse;
    bool NodeWardenStorageConfigResponseProcessed = false;

    // BSC
    bool FallbackToWhiteboard = false;
    std::optional<TRequestResponse<NSysView::TEvSysView::TEvGetGroupsResponse>> GetGroupsResponse;
    bool GetGroupsResponseProcessed = false;
    std::optional<TRequestResponse<NSysView::TEvSysView::TEvGetStoragePoolsResponse>> GetStoragePoolsResponse;
    bool GetStoragePoolsResponseProcessed = false;
    std::optional<TRequestResponse<NSysView::TEvSysView::TEvGetVSlotsResponse>> GetVSlotsResponse;
    bool GetVSlotsResponseProcessed = false;
    std::optional<TRequestResponse<NSysView::TEvSysView::TEvGetPDisksResponse>> GetPDisksResponse;
    bool GetPDisksResponseProcessed = false;

    // Whiteboard
    std::unordered_map<TNodeId, TRequestResponse<TEvWhiteboard::TEvBSGroupStateResponse>> BSGroupStateResponse;
    ui64 BSGroupStateRequestsInFlight = 0;
    std::unordered_map<TNodeId, TRequestResponse<TEvWhiteboard::TEvVDiskStateResponse>> VDiskStateResponse;
    ui64 VDiskStateRequestsInFlight = 0;
    std::unordered_map<TNodeId, TRequestResponse<TEvWhiteboard::TEvPDiskStateResponse>> PDiskStateResponse;
    ui64 PDiskStateRequestsInFlight = 0;

    // Ids requested by a query param. ToApply field is emptied as soon as the corresponding filter has
    // been applied to the group view, while Requested field keeps the original set - it's needed to
    // validate that the request doesn't reach out of the database.
    template<typename TId>
    struct TIdsFilter {
        std::unordered_set<TId> Requested; // as they came from the query params
        std::unordered_set<TId> ToApply; // not applied to the group view yet

        void Parse(const TString& value) {
            SplitIds(value, ',', Requested);
            ToApply = Requested;
        }
    };

    TString Filter;
    std::unordered_set<TString> DatabaseStoragePools; // storage pools of the requested database
    bool DatabaseStoragePoolsApplied = false; // the pre-filter by DatabaseStoragePools is already applied
    bool DatabaseDescriptionReceived = false; // the description of the requested database (with its storage pools) was received
    std::unordered_set<TString> FilterStoragePools;
    TIdsFilter<TGroupId> FilterGroupIds;
    TIdsFilter<TNodeId> FilterNodeIds;
    TIdsFilter<ui32> FilterPDiskIds;

    enum class EWith {
        Everything,
        MissingDisks,
        SpaceProblems,
    };

    enum ETimeoutTag {
        TimeoutPipes,
        TimeoutFinal,
    };

    EGroupFields SortBy = EGroupFields::PoolName;
    EGroupFields GroupBy = EGroupFields::GroupId;
    EGroupFields FilterGroupBy = EGroupFields::GroupId;
    TString FilterGroup;
    EWith With = EWith::Everything;
    bool ReverseSort = false;
    std::optional<std::size_t> Offset;
    std::optional<std::size_t> Limit;
    ui32 SpaceUsageProblem = 90; // %

    using TGroupSortKey = std::variant<TString, ui64, float, bool>;

    struct TPDisk {
        ui32 PDiskId = 0;
        TNodeId NodeId = 0;
        TString Type;
        TString Path;
        ui64 Guid = 0;
        ui64 AvailableSize = 0;
        ui64 TotalSize = 0;
        TString Status;
        TInstant StatusChangeTimestamp;
        ui64 EnforcedDynamicSlotSize = 0;
        ui32 SlotCount = 0;
        ui32 SlotSizeInUnits = 0;
        ui64 ExpectedSlotSize = 0;
        std::optional<ui64> UserChunkPoolSize;
        ui32 NumActiveSlots = 0;
        ui64 Category = 0;
        TString DecommitStatus;
        TString MaintenanceStatus;
        NKikimrViewer::EFlag DiskSpace = NKikimrViewer::EFlag::Grey;
        float PDiskUsage = 0;

        void SetCategory(ui64 category) {
            Category = category;
            switch (TPDiskCategory(Category).Type()) {
                case NPDisk::EDeviceType::DEVICE_TYPE_ROT:
                    Type = "hdd";
                    break;
                case NPDisk::EDeviceType::DEVICE_TYPE_SSD:
                    Type = "ssd";
                    break;
                case NPDisk::EDeviceType::DEVICE_TYPE_NVME:
                    Type = "nvme";
                    break;
                case NPDisk::EDeviceType::DEVICE_TYPE_UNKNOWN:
                    break;
            }
        }

        ui64 GetSlotTotalSize() const {
            if (EnforcedDynamicSlotSize) {
                return EnforcedDynamicSlotSize;
            } else if (ExpectedSlotSize) {
                return ExpectedSlotSize;
            } else if (SlotCount) {
                return TotalSize / SlotCount;
            } else {
                return TotalSize / 16;
            }
        }

        ui64 GetOwnerQuota(ui32 groupSizeInUnits) const {
            return TPDiskConfig::GetOwnerQuota(GetSlotTotalSize(), groupSizeInUnits, SlotSizeInUnits,
                ExpectedSlotSize, UserChunkPoolSize);
        }

        float GetDiskSpaceUsage() const {
            return TotalSize ? 100.0 * (TotalSize - AvailableSize) / TotalSize : 0;
        }

        TString GetPDiskId() const {
            return TStringBuilder() << NodeId << '-' << PDiskId;
        }
    };

    struct TVDisk {
        TVDiskID VDiskId;
        TVSlotId VSlotId;
        ui64 AllocatedSize = 0;
        ui64 AvailableSize = 0;
        TString Status;
        std::optional<NKikimrBlobStorage::EVDiskStatus> VDiskStatus;
        ui64 Read = 0;
        ui64 Write = 0;
        NKikimrViewer::EFlag DiskSpace = NKikimrViewer::EFlag::Grey;
        bool Donor = false;
        std::vector<TVSlotId> Donors;
        bool Present = false;
        float VDiskSlotUsage = 0;
        float VDiskRawUsage = 0;
        float NormalizedOccupancy = 0;
        NKikimrBlobStorage::TPDiskSpaceColor::E CapacityAlert = {};

        TString GetVDiskId() const {
            return TStringBuilder() << VDiskId.GroupID.GetRawId() << '-'
                                    << VDiskId.GroupGeneration << '-'
                                    << int(VDiskId.FailRealm) << '-'
                                    << int(VDiskId.FailDomain) << '-'
                                    << int(VDiskId.VDisk);
        }
    };

    struct TGroup {
        TString PoolName;
        TGroupId GroupId = 0;
        ui32 GroupGeneration = 0;
        ui64 BoxId = 0;
        ui64 PoolId = 0;
        ui64 SchemeShardId = 0;
        ui64 PathId = 0;
        TString Kind;
        TString MediaType;
        TString Erasure;
        TErasureType::EErasureSpecies ErasureSpecies = TErasureType::ErasureNone;
        TString State;
        NKikimrViewer::TStorageGroupStateInfo StateInfo;
        ui32 StateSortKey = 0;
        ui32 EncryptionMode = 0;
        ui32 GroupSizeInUnits = 0;
        std::optional<ui64> AllocationUnits;
        float Usage = 0;
        ui64 Used = 0;
        ui64 Limit = 0;
        ui64 Available = 0;
        ui64 Read = 0;
        ui64 Write = 0;
        ui64 MissingDisks = 0;
        ui64 PutTabletLogLatency = 0;
        ui64 PutUserDataLatency = 0;
        ui64 GetFastLatency = 0;
        NKikimrViewer::EFlag Overall = NKikimrViewer::EFlag::Grey;
        NKikimrViewer::EFlag DiskSpace = NKikimrViewer::EFlag::Grey;
        float DiskSpaceUsage = 0; // the highest
        TString PileName;
        const NKikimrSysView::TGroupInfo* BscInfo = nullptr;
        bool IsSinglePileOrdinaryGroup = false;
        float MaxPDiskUsage = 0;
        float MaxVDiskSlotUsage = 0;
        float MaxVDiskRawUsage = 0;
        float MaxNormalizedOccupancy = 0;
        NKikimrBlobStorage::TPDiskSpaceColor::E CapacityAlert = {};
        std::vector<TVDisk> VDisks;
        std::vector<TNodeId> VDiskNodeIds; // filter nodes to request disk info from the whiteboard. could be duplicated.

        TGroupId GetBridgeGroupId() const {
            return BscInfo && BscInfo->HasProxyGroupId() ? BscInfo->GetProxyGroupId() : GroupId;
        }

        bool IsBridgeGroup(bool hasIndexedParts) const {
            return BscInfo && !IsSinglePileOrdinaryGroup &&
                (BscInfo->HasBridgePileId() || BscInfo->HasProxyGroupId() || hasIndexedParts);
        }

        static TString PrintDomains(const std::vector<ui8>& failedDomains) {
            TString result;
            result += ::ToString(failedDomains.size());
            result += '(';
            bool was_domains = false;
            for (ui8 domains : failedDomains) {
                if (was_domains) {
                    result += ',';
                }
                result += ::ToString(domains);
                was_domains = true;
            }
            result += ')';
            return result;
        }

        TString GetUsageForGroup() const {
            //return TStringBuilder() << std::ceil(std::clamp<float>(Usage, 0, 100) / 5) * 5 << '%';
            // we want 0%-95% groups instead of 5%-100% groups
            // we allow usage > 100% (a VDisk may overgrow its nominal slot share)
            return TStringBuilder() << std::floor(std::max<float>(Usage, 0) / 5) * 5 << '%';
        }

        TString GetDiskUsageForGroup() const {
            //return TStringBuilder() << std::ceil(std::clamp<float>(DiskSpaceUsage, 0, 100) / 5) * 5 << '%';
            // we want 0%-95% groups instead of 5%-100% groups
            return TStringBuilder() << std::floor(std::clamp<float>(DiskSpaceUsage, 0, 100) / 5) * 5 << '%';
        }

        TString GetEncryptionForGroup() const {
            return EncryptionMode ? "encrypted" : "not encrypted";
        }

        TString GetMissingDisksForGroup() const {
            return MissingDisks == 0 ? TString("0") : TStringBuilder() << "-" << MissingDisks;
        }

        static int RoundUpTime(int v) {
            static const int roundUp[] = {1, 5, 10, 50, 100, 200, 500, 1000};
            auto it = std::lower_bound(std::begin(roundUp), std::end(roundUp), v);
            if (it == std::end(roundUp)) {
                return 1000;
            }
            return *it;
        }

        TString GetLatencyForGroup() const {
            if (PutTabletLogLatency == 0) {
                return "-";
            } else if (PutTabletLogLatency < 1000) {
                return TStringBuilder() << RoundUpTime(PutTabletLogLatency) << "us";
            } else if (PutTabletLogLatency < 1000000) {
                return TStringBuilder() << RoundUpTime(PutTabletLogLatency / 1000) << "ms";
            } else {
                return TStringBuilder() << RoundUpTime(PutTabletLogLatency / 1000000) << "s";
            }
        }

        // none: ok, dead:1
        // block-4-2 / block-8-2: ok, replicating:1 starting:1, degraded:1, degraded:2, dead:3
        // mirror-3-dc: ok, degraded:1(1), degraded:1(2), degraded:1(3), degraded:2(3,1), dead:3(3,1,1)

        void CalcState() {
            StateInfo.Clear();
            MissingDisks = 0;
            ui32 startingDisks = 0;
            ui32 replicatingDisks = 0;
            static_assert(sizeof(TVDiskID::FailDomain) == 1, "expecting byte");
            static_assert(sizeof(TVDiskID::FailRealm) == 1, "expecting byte");
            std::vector<ui8> failedDomainsPerRealm;
            for (const TVDisk& vdisk : VDisks) {
                if (vdisk.VDiskStatus && *vdisk.VDiskStatus != NKikimrBlobStorage::EVDiskStatus::READY) {
                    if (ErasureSpecies == TErasureType::ErasureMirror3dc) {
                        if (failedDomainsPerRealm.size() <= vdisk.VDiskId.FailRealm) {
                            failedDomainsPerRealm.resize(vdisk.VDiskId.FailRealm + 1);
                        }
                        failedDomainsPerRealm[vdisk.VDiskId.FailRealm]++;
                    }
                    ++MissingDisks;
                    if (*vdisk.VDiskStatus == NKikimrBlobStorage::EVDiskStatus::INIT_PENDING) {
                        ++startingDisks;
                    }
                    if (*vdisk.VDiskStatus == NKikimrBlobStorage::EVDiskStatus::REPLICATING) {
                        ++replicatingDisks;
                    }
                }
                if (!vdisk.Present) { // no data about disk
                    ++MissingDisks;
                }
            }
            if (MissingDisks == 0) {
                Overall = NKikimrViewer::EFlag::Green;
                State = "ok";
                StateInfo.SetStatus("ok");
                StateSortKey = 0;
            } else {
                if (ErasureSpecies == TErasureType::ErasureNone) {
                    TString state;
                    Overall = NKikimrViewer::EFlag::Red;
                    if (MissingDisks == startingDisks) {
                        state = "starting";
                        StateSortKey = 10;
                    } else {
                        state = "dead";
                        StateSortKey = 100;
                    }
                    State = TStringBuilder() << state << ':' << MissingDisks;
                    StateInfo.SetStatus(state);
                    StateInfo.MutableCount()->MutableDisks()->SetValue(static_cast<ui32>(MissingDisks));
                } else if (ErasureSpecies == TErasureType::Erasure4Plus2Block
                        || ErasureSpecies == TErasureType::Erasure8Plus2Block) {
                    TString state;
                    if (MissingDisks > 2) {
                        Overall = NKikimrViewer::EFlag::Red;
                        state = "dead";
                        StateSortKey = 100;
                    } else if (MissingDisks == 2) {
                        Overall = NKikimrViewer::EFlag::Orange;
                        state = "degraded";
                        StateSortKey = 50 + MissingDisks;
                    } else if (MissingDisks == 1) {
                        if (MissingDisks == replicatingDisks + startingDisks) {
                            Overall = NKikimrViewer::EFlag::Blue;
                            if (replicatingDisks) {
                                state = "replicating";
                                StateSortKey = 20;
                            } else {
                                state = "starting";
                                StateSortKey = 10;
                            }
                        } else {
                            Overall = NKikimrViewer::EFlag::Yellow;
                            state = "degraded";
                            StateSortKey = 50 + MissingDisks;
                        }
                    }
                    State = TStringBuilder() << state << ':' << MissingDisks;
                    StateInfo.SetStatus(state);
                    StateInfo.MutableCount()->MutableDisks()->SetValue(static_cast<ui32>(MissingDisks));
                } else if (ErasureSpecies == TErasureType::ErasureMirror3dc) {
                    std::sort(failedDomainsPerRealm.begin(), failedDomainsPerRealm.end(), std::greater<ui8>());
                    while (!failedDomainsPerRealm.empty() && failedDomainsPerRealm.back() == 0) {
                        failedDomainsPerRealm.pop_back();
                    }
                    TString state;
                    if (failedDomainsPerRealm.size() > 2 || (failedDomainsPerRealm.size() == 2 && failedDomainsPerRealm[1] > 1)) {
                        Overall = NKikimrViewer::EFlag::Red;
                        state = "dead";
                        StateSortKey = 100;
                    } else if (failedDomainsPerRealm.size() == 2) {
                        Overall = NKikimrViewer::EFlag::Orange;
                        state = "degraded";
                        StateSortKey = 50 + failedDomainsPerRealm.size() * 10 + MissingDisks;
                    } else if (failedDomainsPerRealm.size()) {
                        if (MissingDisks == replicatingDisks + startingDisks) {
                            Overall = NKikimrViewer::EFlag::Blue;
                            if (replicatingDisks > startingDisks) {
                                state = "replicating";
                                StateSortKey = 20;
                            } else {
                                state = "starting";
                                StateSortKey = 10;
                            }
                        } else {
                            Overall = NKikimrViewer::EFlag::Yellow;
                            state = "degraded";
                            StateSortKey = 50 + failedDomainsPerRealm.size() * 10 + MissingDisks;
                        }
                    }
                    State = TStringBuilder() << state << ':' << PrintDomains(failedDomainsPerRealm);
                    if (!state.empty()) {
                        StateInfo.SetStatus(state);
                        StateInfo.MutableCount()->MutableFailRealms()->SetValue(static_cast<ui32>(failedDomainsPerRealm.size()));
                        for (ui8 failedDomains : failedDomainsPerRealm) {
                            StateInfo.AddFailedDomainsPerRealm(failedDomains);
                        }
                    }
                }
            }
        }

        void CalcAvailableAndDiskSpace(const std::unordered_map<TPDiskId, TPDisk>& pDisks) {
            ui64 allocated = 0;
            ui64 available = 0;
            ui64 limit = 0;
            DiskSpace = NKikimrViewer::EFlag::Grey;
            DiskSpaceUsage = 0;
            MaxPDiskUsage = 0;
            for (TVDisk& vdisk : VDisks) {
                auto itPDisk = pDisks.find(vdisk.VSlotId);
                if (itPDisk != pDisks.end()) {
                    DiskSpace = std::max(DiskSpace, vdisk.DiskSpace);
                    DiskSpaceUsage = std::max(DiskSpaceUsage, itPDisk->second.GetDiskSpaceUsage());
                    MaxPDiskUsage = std::max(MaxPDiskUsage, itPDisk->second.PDiskUsage);
                    const ui64 slotSize = itPDisk->second.GetOwnerQuota(GroupSizeInUnits);
                    // Nominal slot-weight-based quotas may be exceeded; fixed quotas remain hard limits.
                    if (itPDisk->second.ExpectedSlotSize || slotSize > vdisk.AllocatedSize) {
                        ui64 slotAvailable = slotSize > vdisk.AllocatedSize ? slotSize - vdisk.AllocatedSize : 0;
                        if (slotAvailable < vdisk.AvailableSize || vdisk.AvailableSize == 0) {
                            vdisk.AvailableSize = slotAvailable;
                        }
                    }
                    const ui64 vdiskLimit = slotSize || (itPDisk->second.ExpectedSlotSize && itPDisk->second.UserChunkPoolSize)
                        ? slotSize : vdisk.AllocatedSize + vdisk.AvailableSize;
                    limit += Min(vdiskLimit, Max<ui64>() - limit);
                    available += Min(vdisk.AvailableSize, Max<ui64>() - available);
                }
                allocated += vdisk.AllocatedSize;
            }
            Available = available;
            Used = allocated;
            Limit = limit;
            Usage = Limit ? 100.0 * Used / Limit : 0;
        }

        void CalcCapacityMetrics() {
            MaxVDiskSlotUsage = 0;
            MaxNormalizedOccupancy = 0;
            MaxVDiskRawUsage = 0;
            CapacityAlert = NKikimrBlobStorage::TPDiskSpaceColor::GREEN;

            for (TVDisk& vdisk : VDisks) {
                MaxVDiskSlotUsage = std::max<float>(MaxVDiskSlotUsage, vdisk.VDiskSlotUsage);
                MaxNormalizedOccupancy = std::max<float>(MaxNormalizedOccupancy, vdisk.NormalizedOccupancy);
                MaxVDiskRawUsage = std::max<float>(MaxVDiskRawUsage, vdisk.VDiskRawUsage);
                CapacityAlert = std::max(CapacityAlert, vdisk.CapacityAlert);
            }
        }

        void CalcReadWrite() {
            ui64 read = 0;
            ui64 write = 0;
            for (const TVDisk& vdisk : VDisks) {
                read += vdisk.Read;
                write += vdisk.Write;
            }
            Read = read;
            Write = write;
        }

        ui64 GetLatencyForSort() const {
            return PutTabletLogLatency;
        }

        NKikimrBridge::ESynchronizationStatus GetBridgeSyncStatus() const {
            return BscInfo && BscInfo->HasBridgeSyncStatus() ? BscInfo->GetBridgeSyncStatus() : NKikimrBridge::UNKNOWN;
        }

        TString GetGroupName(EGroupFields groupBy) const {
            TString groupName;
            switch (groupBy) {
                case EGroupFields::GroupId:
                    groupName = ToString(GroupId);
                    break;
                case EGroupFields::Erasure:
                    groupName = Erasure;
                    break;
                case EGroupFields::Usage:
                    groupName = GetUsageForGroup();
                    break;
                case EGroupFields::DiskSpaceUsage:
                    groupName = GetDiskUsageForGroup();
                    break;
                case EGroupFields::PoolName:
                    groupName = PoolName;
                    break;
                case EGroupFields::Kind:
                    groupName = Kind;
                    break;
                case EGroupFields::Encryption:
                    groupName = GetEncryptionForGroup();
                    break;
                case EGroupFields::MediaType:
                    groupName = MediaType;
                    break;
                case EGroupFields::MissingDisks:
                    groupName = GetMissingDisksForGroup();
                    break;
                case EGroupFields::State:
                    groupName = State;
                    break;
                case EGroupFields::Latency:
                    groupName = GetLatencyForGroup();
                    break;
                case EGroupFields::PileName:
                    groupName = PileName;
                    break;
                case EGroupFields::CapacityAlert:
                    groupName = NKikimrBlobStorage::TPDiskSpaceColor::E_Name(CapacityAlert);
                    break;
                case EGroupFields::BridgeSyncStatus:
                    groupName = NKikimrBridge::ESynchronizationStatus_Name(GetBridgeSyncStatus());
                    break;
                default:
                    break;
            }
            if (groupName.empty()) {
                groupName = "unknown";
            }
            return groupName;
        }

        TGroupSortKey GetSortKey(EGroupFields groupBy) const {
            switch (groupBy) {
                case EGroupFields::GroupId:
                case EGroupFields::Erasure:
                case EGroupFields::PoolName:
                case EGroupFields::Kind:
                case EGroupFields::MediaType:
                case EGroupFields::PileName:
                    return GetGroupName(groupBy);
                case EGroupFields::State:
                    return StateSortKey;
                case EGroupFields::BridgeSyncStatus:
                    return static_cast<ui32>(GetBridgeSyncStatus());
                case EGroupFields::Usage:
                    return Usage;
                case EGroupFields::DiskSpaceUsage:
                    return DiskSpaceUsage;
                case EGroupFields::Encryption:
                    return EncryptionMode;
                case EGroupFields::MissingDisks:
                    return MissingDisks;
                case EGroupFields::Latency:
                    return PutTabletLogLatency;
                case EGroupFields::MaxPDiskUsage:
                    return (float)MaxPDiskUsage;
                case EGroupFields::MaxVDiskSlotUsage:
                case EGroupFields::CapacityAlert:
                    return (float)MaxVDiskSlotUsage;
                case EGroupFields::MaxNormalizedOccupancy:
                    return (float)MaxNormalizedOccupancy;
                case EGroupFields::MaxVDiskRawUsage:
                    return (float)MaxVDiskRawUsage;
                default:
                    return TString();
            }
        }
    };

    using TGroupData = std::vector<TGroup>;
    using TGroupView = std::vector<TGroup*>;

    struct TGroupGroup {
        TString Name;
        TGroupSortKey SortKey;
        TGroupView Groups;

        // stats
        float Usage = 0; // avg
        ui64 Used = 0; // sum
        ui64 Limit = 0; // sum
        ui64 Available = 0; // sum
        ui64 Read = 0; // sum
        ui64 Write = 0; // sum
        ui64 PutTabletLogLatency = 0; // max
        ui64 PutUserDataLatency = 0; // max
        ui64 GetFastLatency = 0; // max
        float DiskSpaceUsage = 0; // max

        void CalcStats() {
            for (TGroup* group : Groups) {
                Usage += group->Usage;
                Used += group->Used;
                Limit += group->Limit;
                Read += group->Read;
                Write += group->Write;
                if (Available) {
                    Available = std::min(Available, group->Available);
                } else {
                    Available = group->Available;
                }
                PutTabletLogLatency = std::max(PutTabletLogLatency, group->PutTabletLogLatency);
                PutUserDataLatency = std::max(PutUserDataLatency, group->PutUserDataLatency);
                GetFastLatency = std::max(GetFastLatency, group->GetFastLatency);
                DiskSpaceUsage = std::max(DiskSpaceUsage, group->DiskSpaceUsage);
            }
            if (!Groups.empty()) {
                Usage /= Groups.size();
            }
        }
    };

    TGroupData GroupData;
    TGroupView GroupView;
    std::vector<TGroupGroup> GroupGroups;
    std::unordered_map<TGroupId, TGroup*> GroupsByGroupId;
    std::unordered_map<TPDiskId, TPDisk> PDisks;
    std::unordered_map<TVSlotId, const NKikimrSysView::TVSlotInfo*> VSlotsByVSlotId;
    std::unordered_multimap<TVSlotId, const NKikimrWhiteboard::TVDiskStateInfo*> VDisksByVSlotId;
    std::unordered_map<TPDiskId, const NKikimrWhiteboard::TPDiskStateInfo*> PDisksByPDiskId;
    std::unordered_map<TBridgePileId, TString> PileNames;
    std::unordered_map<TGroupId, TGroupView> BridgeGroups;

    TFieldsType FieldsRequested; // fields that were requested by user
    TFieldsType FieldsRequired; // fields that are required to calculate the response
    TFieldsType FieldsAvailable;
    const TFieldsType FieldsAll = TFieldsType().set();
    const TFieldsType FieldsBridgeSync = TFieldsType().set(+EGroupFields::BridgeSyncStatus)
                                                     .set(+EGroupFields::BridgeSyncStage)
                                                     .set(+EGroupFields::BridgeSyncLastError)
                                                     .set(+EGroupFields::BridgeSyncLastProgressTimestamp)
                                                     .set(+EGroupFields::BridgeSyncCopyBytesPerSecond)
                                                     .set(+EGroupFields::BridgeSyncRemainingBytes)
                                                     .set(+EGroupFields::BridgeSyncRemainingBytesComplete)
                                                     .set(+EGroupFields::BridgeSyncRunning)
                                                     .set(+EGroupFields::BridgeSyncLastErrorTimestamp)
                                                     .set(+EGroupFields::BridgeSyncErrorCount)
                                                     .set(+EGroupFields::BridgeMode)
                                                     .set(+EGroupFields::BridgeGroups)
                                                     .set(+EGroupFields::BridgeSyncSecondsLeft);
    const TFieldsType FieldsBsGroups = TFieldsType().set(+EGroupFields::GroupId)
                                                    .set(+EGroupFields::Erasure)
                                                    .set(+EGroupFields::Latency)
                                                    .set(+EGroupFields::GroupSizeInUnits) | FieldsBridgeSync;
    const TFieldsType FieldsBsPools = TFieldsType().set(+EGroupFields::PoolName)
                                                   .set(+EGroupFields::Kind)
                                                   .set(+EGroupFields::MediaType)
                                                   .set(+EGroupFields::Encryption);
    const TFieldsType FieldsBsVSlots = TFieldsType().set(+EGroupFields::NodeId)
                                                    .set(+EGroupFields::PDiskId)
                                                    .set(+EGroupFields::VDisk);
    const TFieldsType FieldsBsPDisks = TFieldsType().set(+EGroupFields::PDisk);
    const TFieldsType FieldsGroupState = TFieldsType().set(+EGroupFields::MissingDisks)
                                                      .set(+EGroupFields::State);
    const TFieldsType FieldsGroupAvailableAndDiskSpace = TFieldsType().set(+EGroupFields::Used)
                                                                      .set(+EGroupFields::Available)
                                                                      .set(+EGroupFields::Limit)
                                                                      .set(+EGroupFields::Usage)
                                                                      .set(+EGroupFields::DiskSpaceUsage);
    const TFieldsType FieldsGroupCapacityMetrics = TFieldsType().set(+EGroupFields::MaxPDiskUsage)
                                                                .set(+EGroupFields::MaxVDiskSlotUsage)
                                                                .set(+EGroupFields::MaxNormalizedOccupancy)
                                                                .set(+EGroupFields::MaxVDiskRawUsage)
                                                                .set(+EGroupFields::CapacityAlert);
    const TFieldsType FieldsHive = TFieldsType().set(+EGroupFields::AllocationUnits);
    const TFieldsType FieldsWbGroups = TFieldsType().set(+EGroupFields::GroupId)
                                                    .set(+EGroupFields::Erasure)
                                                    .set(+EGroupFields::PoolName)
                                                    .set(+EGroupFields::Encryption)
                                                    .set(+EGroupFields::GroupSizeInUnits);
    const TFieldsType FieldsWbDisks = TFieldsType().set(+EGroupFields::NodeId)
                                                   .set(+EGroupFields::PDiskId)
                                                   .set(+EGroupFields::VDisk)
                                                   .set(+EGroupFields::PDisk)
                                                   .set(+EGroupFields::Read)
                                                   .set(+EGroupFields::Write);

    const std::unordered_map<EGroupFields, TFieldsType> DependentFields = {
        { EGroupFields::BridgeMode, TFieldsType().set(+EGroupFields::PoolName) },
        { EGroupFields::DiskSpaceUsage, TFieldsType().set(+EGroupFields::PDisk)
                                                     .set(+EGroupFields::VDisk) },
        { EGroupFields::Available, TFieldsType().set(+EGroupFields::PDisk)
                                                .set(+EGroupFields::VDisk) },
        { EGroupFields::Read, TFieldsType().set(+EGroupFields::VDisk) },
        { EGroupFields::Write, TFieldsType().set(+EGroupFields::VDisk) },
        { EGroupFields::Used, TFieldsType().set(+EGroupFields::PDisk)
                                           .set(+EGroupFields::VDisk) },
        { EGroupFields::Limit, TFieldsType().set(+EGroupFields::PDisk)
                                            .set(+EGroupFields::VDisk) },
        { EGroupFields::Usage, TFieldsType().set(+EGroupFields::PDisk)
                                            .set(+EGroupFields::VDisk) },
        { EGroupFields::MissingDisks, TFieldsType().set(+EGroupFields::VDisk) },
        { EGroupFields::State, TFieldsType().set(+EGroupFields::VDisk) },
        { EGroupFields::Encryption, TFieldsType().set(+EGroupFields::VDisk) },
        { EGroupFields::MaxPDiskUsage, TFieldsType().set(+EGroupFields::NodeId) },
        { EGroupFields::MaxVDiskSlotUsage, TFieldsType().set(+EGroupFields::NodeId) },
        { EGroupFields::MaxNormalizedOccupancy, TFieldsType().set(+EGroupFields::NodeId) },
        { EGroupFields::MaxVDiskRawUsage, TFieldsType().set(+EGroupFields::NodeId) },
        { EGroupFields::CapacityAlert, TFieldsType().set(+EGroupFields::NodeId) },
        { EGroupFields::AllocationUnits, TFieldsType().set(+EGroupFields::PoolName) },
    };

    bool FieldsNeeded(TFieldsType fields) const {
        return (FieldsRequired & (fields & ~FieldsAvailable)).any();
    }

    bool CanShowBridgeSync() {
        return !IsStrictDatabaseOnlyRequest() || DatabaseStoragePoolsApplied;
    }

    bool NeedFilter = false;
    bool NeedGroup = false;
    bool NeedSort = false;
    bool NeedLimit = false;
    ui64 TotalGroups = 0;
    ui64 FoundGroups = 0;
    std::vector<TString> Problems;

    void AddProblem(const TString& problem) {
        for (const auto& p : Problems) {
            if (p == problem) {
                return;
            }
        }
        Problems.push_back(problem);
    }

    static EGroupFields ParseEGroupFields(TStringBuf field) {
        EGroupFields result = EGroupFields::COUNT;
        if (field == "PoolName") {
            result = EGroupFields::PoolName;
        } else if (field == "Kind") {
            result = EGroupFields::Kind;
        } else if (field == "MediaType") {
            result = EGroupFields::MediaType;
        } else if (field == "Erasure") {
            result = EGroupFields::Erasure;
        } else if (field == "Degraded" || field == "MissingDisks") {
            result = EGroupFields::MissingDisks;
        } else if (field == "State" || field == "StateInfo") {
            result = EGroupFields::State;
        } else if (field == "Usage") {
            result = EGroupFields::Usage;
        } else if (field == "GroupId") {
            result = EGroupFields::GroupId;
        } else if (field == "Encryption") {
            result = EGroupFields::Encryption;
        } else if (field == "Used") {
            result = EGroupFields::Used;
        } else if (field == "Limit") {
            result = EGroupFields::Limit;
        } else if (field == "Read") {
            result = EGroupFields::Read;
        } else if (field == "Write") {
            result = EGroupFields::Write;
        } else if (field == "AllocationUnits") {
            result = EGroupFields::AllocationUnits;
        } else if (field == "VDisk") {
            result = EGroupFields::VDisk;
        } else if (field == "PDisk") {
            result = EGroupFields::PDisk;
        } else if (field == "DiskSpaceUsage") {
            result = EGroupFields::DiskSpaceUsage;
        } else if (field == "NodeId") {
            result = EGroupFields::NodeId;
        } else if (field == "PDiskId") {
            result = EGroupFields::PDiskId;
        } else if (field == "Latency") {
            result = EGroupFields::Latency;
        } else if (field == "Available") {
            result = EGroupFields::Available;
        } else if (field == "PileName") {
            result = EGroupFields::PileName;
        } else if (field == "CapacityAlert") {
            result = EGroupFields::CapacityAlert;
        } else if (field == "MaxPDiskUsage") {
            result = EGroupFields::MaxPDiskUsage;
        } else if (field == "MaxVDiskSlotUsage") {
            result = EGroupFields::MaxVDiskSlotUsage;
        } else if (field == "MaxNormalizedOccupancy") {
            result = EGroupFields::MaxNormalizedOccupancy;
        } else if (field == "MaxVDiskRawUsage") {
            result = EGroupFields::MaxVDiskRawUsage;
        } else if (field == "GroupSizeInUnits") {
            result = EGroupFields::GroupSizeInUnits;
        } else if (field == "BridgeSyncStatus") {
            result = EGroupFields::BridgeSyncStatus;
        } else if (field == "BridgeSyncStage") {
            result = EGroupFields::BridgeSyncStage;
        } else if (field == "BridgeSyncLastError") {
            result = EGroupFields::BridgeSyncLastError;
        } else if (field == "BridgeSyncLastProgressTimestamp") {
            result = EGroupFields::BridgeSyncLastProgressTimestamp;
        } else if (field == "BridgeSyncCopyBytesPerSecond") {
            result = EGroupFields::BridgeSyncCopyBytesPerSecond;
        } else if (field == "BridgeSyncRemainingBytes") {
            result = EGroupFields::BridgeSyncRemainingBytes;
        } else if (field == "BridgeSyncRemainingBytesComplete") {
            result = EGroupFields::BridgeSyncRemainingBytesComplete;
        } else if (field == "BridgeSyncSecondsLeft") {
            result = EGroupFields::BridgeSyncSecondsLeft;
        } else if (field == "BridgeSyncRunning") {
            result = EGroupFields::BridgeSyncRunning;
        } else if (field == "BridgeSyncLastErrorTimestamp") {
            result = EGroupFields::BridgeSyncLastErrorTimestamp;
        } else if (field == "BridgeSyncErrorCount") {
            result = EGroupFields::BridgeSyncErrorCount;
        } else if (field == "BridgeMode") {
            result = EGroupFields::BridgeMode;
        } else if (field == "BridgeGroups") {
            result = EGroupFields::BridgeGroups;
        }
        return result;
    }

    TStorageGroups(IViewer* viewer, NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr& ev)
        : TBase(viewer, ev, "/storage/groups")
    {
        if (!Database.empty()) {
            FieldsRequired.set(+EGroupFields::PoolName);
            NeedFilter = true;
        }
        FieldsRequired.set(+EGroupFields::GroupId);
        TString filterStoragePool = Params.Get("pool");
        if (!filterStoragePool.empty()) {
            FilterStoragePools.emplace(filterStoragePool);
        }
        FilterNodeIds.Parse(Params.Get("node_id"));
        FilterPDiskIds.Parse(Params.Get("pdisk_id"));
        FilterGroupIds.Parse(Params.Get("group_id"));
        if (!FilterStoragePools.empty()) {
            FieldsRequired.set(+EGroupFields::PoolName);
            NeedFilter = true;
        }
        if (!FilterNodeIds.ToApply.empty()) {
            FieldsRequired.set(+EGroupFields::NodeId);
            NeedFilter = true;
        }
        if (!FilterPDiskIds.ToApply.empty()) {
            FieldsRequired.set(+EGroupFields::PDiskId);
            NeedFilter = true;
        }
        if (!FilterGroupIds.ToApply.empty()) {
            FieldsRequired.set(+EGroupFields::PoolName);
            NeedFilter = true;
        }
        if (Params.Has("filter")) {
            Filter = Params.Get("filter");
            FieldsRequired.set(+EGroupFields::PoolName);
            FieldsRequired.set(+EGroupFields::GroupId);
            NeedFilter = true;
        }
        if (Params.Has("filter_group") && Params.Has("filter_group_by")) {
            FilterGroup = Params.Get("filter_group");
            FilterGroupBy = ParseEGroupFields(Params.Get("filter_group_by"));
            FieldsRequired.set(+FilterGroupBy);
            NeedFilter = true;
        }
        if (Params.Get("with") == "missing") {
            With = EWith::MissingDisks;
            FieldsRequired.set(+EGroupFields::MissingDisks);
            NeedFilter = true;
        } if (Params.Get("with") == "space") {
            With = EWith::SpaceProblems;
            FieldsRequired.set(+EGroupFields::Available);
            FieldsRequired.set(+EGroupFields::Usage);
            NeedFilter = true;
        }
        if (Params.Has("offset")) {
            Offset = FromStringWithDefault<std::size_t>(Params.Get("offset"), 0);
            NeedLimit = true;
        }
        if (Params.Has("limit")) {
            Limit = FromStringWithDefault<std::size_t>(Params.Get("limit"), std::numeric_limits<ui32>::max());
            NeedLimit = true;
        }
        TStringBuf sort = Params.Get("sort");
        if (sort) {
            NeedSort = true;
            if (sort.StartsWith("-") || sort.StartsWith("+")) {
                ReverseSort = (sort[0] == '-');
                sort.Skip(1);
            }
            SortBy = ParseEGroupFields(sort);
            FieldsRequired.set(+SortBy);
        }
        bool whiteboardOnly = FromStringWithDefault<bool>(Params.Get("whiteboard_only"), false);
        if (whiteboardOnly) {
            FieldsRequired |= FieldsWbGroups;
            FieldsRequired |= FieldsWbDisks;
            FallbackToWhiteboard = true;
        }
        bool bscOnly = FromStringWithDefault<bool>(Params.Get("bsc_only"), false);
        if (bscOnly) {
            FieldsRequired |= FieldsBsGroups;
            FieldsRequired |= FieldsBsPools;
            FieldsRequired |= FieldsBsVSlots;
            FieldsRequired |= FieldsBsPDisks;
        }
        TString fieldsRequired = Params.Get("fields_required");
        if (fieldsRequired.empty()) {
            FieldsRequired |= FieldsBridgeSync;
        } else {
            if (fieldsRequired == "all") {
                FieldsRequired = FieldsAll;
            } else {
                TStringBuf source = fieldsRequired;
                for (TStringBuf value = source.NextTok(','); !value.empty(); value = source.NextTok(',')) {
                    EGroupFields field = ParseEGroupFields(value);
                    if (field != EGroupFields::COUNT) {
                        FieldsRequired.set(+field);
                    }
                }
            }
        }
        TStringBuf group = Params.Get("group");
        if (group) {
            NeedGroup = true;
            GroupBy = ParseEGroupFields(group);
            FieldsRequired.set(+GroupBy);
            NeedSort = false;
            NeedLimit = false;
        }

    }

public:
    void Bootstrap() override {
        if (NeedToRedirect()) {
            return;
        }
        if (!Viewer->CheckAccessViewer(TBase::GetRequest())) {
            // fields that are not available for database users
            FieldsRequired.reset(+EGroupFields::NodeId);
            FieldsRequired.reset(+EGroupFields::PDiskId);
            FieldsRequired.reset(+EGroupFields::PDisk);
            FieldsRequired.reset(+EGroupFields::PileName);
            FieldsRequired.reset(+EGroupFields::BridgeGroups);
        }
        FieldsRequested = FieldsRequired; // no dependent fields

        if (IsStrictDatabaseOnlyRequest()) {
            // Database-only users normally don't fetch NodeId/PDiskId (see CheckAccessViewer above),
            // but we need that data from BSC to validate the scope of node_id/pdisk_id/group_id params.
            // Required fields should be set *after* FieldsRequested, so they are not rendered in the response.
            if (!FilterGroupIds.Requested.empty() || !FilterNodeIds.Requested.empty() || !FilterPDiskIds.Requested.empty()) {
                FieldsRequired.set(+EGroupFields::PoolName);
            }
            if (!FilterNodeIds.Requested.empty()) {
                FieldsRequired.set(+EGroupFields::NodeId);
            }
            if (!FilterPDiskIds.Requested.empty()) {
                FieldsRequired.set(+EGroupFields::PDiskId);
            }
        }
        for (auto field = +EGroupFields::GroupId; field != +EGroupFields::COUNT; ++field) {
            if (FieldsRequired.test(field)) {
                auto itDependentFields = DependentFields.find(static_cast<EGroupFields>(field));
                if (itDependentFields != DependentFields.end()) {
                    FieldsRequired |= itDependentFields->second;
                }
            }
        }
        if (Database) {
            if (!DatabaseNavigateResponse) {
                DatabaseNavigateResponse = MakeRequestSchemeCacheNavigate(Database, 0);
                ++NavigateKeySetInFlight;
            } else if (DatabaseNavigateResponse->IsOk()) {
                auto pathId = GetPathId(DatabaseNavigateResponse->GetRef());
                auto result = NavigateKeySetResult.emplace(pathId, std::move(*DatabaseNavigateResponse));
                ProcessNavigate(result.first->second, true);
            }
        }
        if (AppData()->BridgeModeEnabled) {
            NodeWardenStorageConfigResponse = MakeRequest<TEvNodeWardenStorageConfig>(MakeBlobStorageNodeWardenID(SelfId().NodeId()),
                new TEvNodeWardenQueryStorageConfig(/*subscribe=*/ false));
        }
        if (FallbackToWhiteboard) {
            RequestWhiteboard();
        } else {
            if (FieldsNeeded(FieldsBsGroups)) {
                GetGroupsResponse = MakeCachedRequestBSControllerGroups();
            }
            if (FieldsNeeded(FieldsBsPools)) {
                GetStoragePoolsResponse = MakeCachedRequestBSControllerPools();
            }
            if (FieldsNeeded(FieldsBsVSlots)) {
                GetVSlotsResponse = MakeCachedRequestBSControllerVSlots();
            }
            if (FieldsNeeded(FieldsBsPDisks)) {
                GetPDisksResponse = MakeCachedRequestBSControllerPDisks();
            }
        }
        TBase::Become(&TThis::StateWork);
        ProcessResponses(); // to process cached data
        if (WaitingForResponse()) {
            Schedule(TDuration::MilliSeconds(Timeout.MilliSeconds() * 50 / 100), new TEvents::TEvWakeup(TimeoutPipes)); // 50% timeout (for bsc)
            Schedule(TDuration::MilliSeconds(Timeout.MilliSeconds()), new TEvents::TEvWakeup(TimeoutFinal)); // timeout for the rest
        } else {
            ReplyAndPassAway();
        }
    }

    // Storage objects that belong to the requested database: its groups, the nodes and the pdisks
    // holding the vdisks of those groups, plus the nodes of the database itself.
    struct TDatabaseStorageScope {
        std::unordered_set<TGroupId> GroupIds;
        std::unordered_set<TNodeId> NodeIds;
        std::unordered_set<ui32> PDiskIds;
    };

    // Returns nothing if the storage of the database could not be determined - an empty scope would
    // be indistinguishable from a database that legitimately owns nothing.
    std::optional<TDatabaseStorageScope> GetDatabaseStorageScope() {
        if (DatabaseStoragePools.empty() || !FieldsAvailable.test(+EGroupFields::PoolName)) {
            return std::nullopt; // we don't know which groups belong to the database
        }
        TDatabaseStorageScope scope;
        if (AreDatabaseNodesKnown()) {
            for (TNodeId nodeId : GetDatabaseNodes()) {
                scope.NodeIds.insert(nodeId);
            }
        }
        for (const TGroup& group : GroupData) {
            if (DatabaseStoragePools.count(group.PoolName)) {
                scope.GroupIds.insert(group.GroupId);
            }
        }

        // We can't use GroupView for getting disks of groups because it shrinks every time a filter is applied.
        // However, VSlotsByVSlotId contains all vslots of the cluster and no filter ever touches it.
        for (const auto& [vslotId, info] : VSlotsByVSlotId) {
            if (info && scope.GroupIds.count(info->GetGroupId())) {
                scope.NodeIds.insert(vslotId.NodeId);
                scope.PDiskIds.insert(vslotId.PDiskId);
            }
        }
        return scope;
    }

    // Strict database-only users must not be able to address storage objects outside their database.
    // Returns true if the response has been already sent.
    bool DenyRequestIfStorageIdsAreOutOfDatabase() {
        if (FilterGroupIds.Requested.empty() && FilterNodeIds.Requested.empty() && FilterPDiskIds.Requested.empty()) {
            return false;
        }
        const std::optional<TDatabaseStorageScope> scope = GetDatabaseStorageScope();
        if (!scope) {
            YDB_LOG_NOTICE_COMP(NKikimrServices::VIEWER, "Access denied: the storage of the database is unknown",
                {"logPrefix", GetLogPrefix()},
                {"user", GetUserSID()},
                {"database", Database});
            TBase::ReplyAndPassAway(
                GETHTTPACCESSDENIED("text/plain",
                    "Database storage list is unavailable, request cannot be validated"),
                "Access denied");
            return true;
        }
        auto denyIfOutOfScope = [this](TStringBuf objects, const auto& requested, const auto& allowed) {
            for (const auto& id : requested) {
                if (allowed.count(id)) {
                    continue;
                }
                YDB_LOG_NOTICE_COMP(NKikimrServices::VIEWER, "Access denied: requested storage id is outside the database",
                    {"logPrefix", GetLogPrefix()},
                    {"user", GetUserSID()},
                    {"database", Database},
                    {"objects", objects},
                    {"outOfDatabaseId", id},
                    {"requestedCount", requested.size()},
                    {"databaseScopeCount", allowed.size()});
                TBase::ReplyAndPassAway(
                    GETHTTPACCESSDENIED("text/plain", TStringBuilder()
                        << "Some requested " << objects << " are outside the specified database"),
                    "Access denied");
                return true;
            }
            return false;
        };
        return denyIfOutOfScope("storage groups", FilterGroupIds.Requested, scope->GroupIds)
            || denyIfOutOfScope("nodes", FilterNodeIds.Requested, scope->NodeIds)
            || denyIfOutOfScope("PDisk identifiers", FilterPDiskIds.Requested, scope->PDiskIds);
    }

    void ApplyFilter() {
        // database pre-filter, affects TotalGroups count
        if (!DatabaseStoragePools.empty() && !DatabaseStoragePoolsApplied) {
            if (FieldsAvailable.test(+EGroupFields::PoolName)) {
                TGroupView groupView;
                for (TGroup* group : GroupView) {
                    if (DatabaseStoragePools.count(group->PoolName)) {
                        groupView.push_back(group);
                    }
                }
                GroupView.swap(groupView);
                DatabaseStoragePoolsApplied = true;
                FoundGroups = TotalGroups = GroupView.size();
                GroupsByGroupId.clear();
            } else {
                return;
            }
        }
        // group id pre-filter, affects TotalGroups count
        if (!FilterGroupIds.ToApply.empty()) {
            if (!FieldsAvailable.test(+EGroupFields::GroupId)) {
                return;
            }
            TGroupView groupView;
            for (TGroup* group : GroupView) {
                if (FilterGroupIds.ToApply.count(group->GroupId)) {
                    groupView.push_back(group);
                }
            }
            GroupView.swap(groupView);
            FoundGroups = TotalGroups = GroupView.size();
            FilterGroupIds.ToApply.clear();
            GroupsByGroupId.clear();
        }
        // storage pool pre-filter, affects TotalGroups count
        if (!FilterStoragePools.empty()) {
            if (FieldsAvailable.test(+EGroupFields::PoolName)) {
                TGroupView groupView;
                for (TGroup* group : GroupView) {
                    if (FilterStoragePools.count(group->PoolName)) {
                        groupView.push_back(group);
                    }
                }
                GroupView.swap(groupView);
                FoundGroups = TotalGroups = GroupView.size();
                FilterStoragePools.clear();
                GroupsByGroupId.clear();
            } else {
                return;
            }
        }
        // node_id + pdisk_id pre-filter, affects TotalGroups count
        if (!FilterNodeIds.ToApply.empty() && !FilterPDiskIds.ToApply.empty()) {
            if (FieldsAvailable.test(+EGroupFields::NodeId) && FieldsAvailable.test(+EGroupFields::PDiskId)) {
                TGroupView groupView;
                for (TGroup* group : GroupView) {
                    for (const auto& vdisk : group->VDisks) {
                        if (FilterNodeIds.ToApply.count(vdisk.VSlotId.NodeId) && FilterPDiskIds.ToApply.count(vdisk.VSlotId.PDiskId)) {
                            groupView.push_back(group);
                            break;
                        }
                    }
                }
                GroupView.swap(groupView);
                FoundGroups = TotalGroups = GroupView.size();
                FilterNodeIds.ToApply.clear();
                FilterPDiskIds.ToApply.clear();
                GroupsByGroupId.clear();
            } else {
                return;
            }
        }
        // node_id pre-filter, affects TotalGroups count
        if (!FilterNodeIds.ToApply.empty()) {
            if (FieldsAvailable.test(+EGroupFields::NodeId)) {
                TGroupView groupView;
                for (TGroup* group : GroupView) {
                    for (const auto& vdisk : group->VDisks) {
                        if (FilterNodeIds.ToApply.count(vdisk.VSlotId.NodeId)) {
                            groupView.push_back(group);
                            break;
                        }
                    }
                }
                GroupView.swap(groupView);
                FoundGroups = TotalGroups = GroupView.size();
                FilterNodeIds.ToApply.clear();
                GroupsByGroupId.clear();
            } else {
                return;
            }
        }
        // pdisk_id pre-filter, affects TotalGroups count
        if (!FilterPDiskIds.ToApply.empty()) {
            if (FieldsAvailable.test(+EGroupFields::PDiskId)) {
                TGroupView groupView;
                for (TGroup* group : GroupView) {
                    for (const auto& vdisk : group->VDisks) {
                        if (FilterPDiskIds.ToApply.count(vdisk.VSlotId.PDiskId)) {
                            groupView.push_back(group);
                            break;
                        }
                    }
                }
                GroupView.swap(groupView);
                FoundGroups = TotalGroups = GroupView.size();
                FilterPDiskIds.ToApply.clear();
                GroupsByGroupId.clear();
            } else {
                return;
            }
        }
        if (NeedFilter) {
            if (With == EWith::MissingDisks && FieldsAvailable.test(+EGroupFields::MissingDisks)) {
                TGroupView groupView;
                for (TGroup* group : GroupView) {
                    if (group->MissingDisks != 0) {
                        groupView.push_back(group);
                    }
                }
                GroupView.swap(groupView);
                With = EWith::Everything;
                GroupsByGroupId.clear();
            }
            if (With == EWith::SpaceProblems && FieldsAvailable.test(+EGroupFields::Usage)) {
                TGroupView groupView;
                for (TGroup* group : GroupView) {
                    if (group->Usage >= SpaceUsageProblem) {
                        groupView.push_back(group);
                    }
                }
                GroupView.swap(groupView);
                With = EWith::Everything;
                GroupsByGroupId.clear();
            }
            if (!Filter.empty()) {
                bool allFieldsPresent =
                    (!FieldsRequired.test(+EGroupFields::GroupId) || FieldsAvailable.test(+EGroupFields::GroupId)) &&
                    (!FieldsRequired.test(+EGroupFields::PoolName) || FieldsAvailable.test(+EGroupFields::PoolName));
                if (allFieldsPresent) {
                    TVector<TString> filterWords;
                    StringSplitter(Filter).SplitBySet(", ").SkipEmpty().Collect(&filterWords);
                    TGroupView groupView;
                    for (TGroup* group : GroupView) {
                        for (const TString& word : filterWords) {
                            if (FieldsRequired.test(+EGroupFields::GroupId) && ::ToString(group->GroupId).Contains(word)) {
                                groupView.push_back(group);
                                break;
                            }
                            if (FieldsRequired.test(+EGroupFields::PoolName) && group->PoolName.Contains(word)) {
                                groupView.push_back(group);
                                break;
                            }
                        }
                    }
                    GroupView.swap(groupView);
                    Filter.clear();
                    GroupsByGroupId.clear();
                }
            }
            if (!FilterGroup.empty() && FieldsAvailable.test(+FilterGroupBy) &&
                    (FilterGroupBy != EGroupFields::BridgeSyncStatus || CanShowBridgeSync())) {
                TGroupView groupView;
                for (TGroup* group : GroupView) {
                    if (group->GetGroupName(FilterGroupBy) == FilterGroup) {
                        groupView.push_back(group);
                    }
                }
                GroupView.swap(groupView);
                FilterGroup.clear();
                GroupsByGroupId.clear();
            }
            NeedFilter = (With != EWith::Everything) ||
                !Filter.empty() || !FilterStoragePools.empty() || !FilterGroup.empty() ||
                !FilterNodeIds.ToApply.empty() || !FilterPDiskIds.ToApply.empty() || !FilterGroupIds.ToApply.empty();
            FoundGroups = GroupView.size();
        }
    }

    void GroupCollection() {
        std::unordered_map<TString, size_t> groupGroups;
        GroupGroups.clear();
        for (TGroup* group : GroupView) {
            auto gb = group->GetGroupName(GroupBy);
            TGroupGroup* groupGroup = nullptr;
            auto it = groupGroups.find(gb);
            if (it == groupGroups.end()) {
                groupGroups.emplace(gb, GroupGroups.size());
                groupGroup = &GroupGroups.emplace_back();
                groupGroup->Name = gb;
                groupGroup->SortKey = group->GetSortKey(GroupBy);
            } else {
                groupGroup = &GroupGroups[it->second];
            }
            groupGroup->Groups.push_back(group);
        }
    }

    void ApplyGroup() {
        if (GroupBy == EGroupFields::BridgeSyncStatus && !CanShowBridgeSync()) {
            return;
        }
        if (!NeedFilter && NeedGroup && FieldsAvailable.test(+GroupBy)) {
            switch (GroupBy) {
                case EGroupFields::GroupId:
                case EGroupFields::Erasure:
                case EGroupFields::PoolName:
                case EGroupFields::Kind:
                case EGroupFields::Encryption:
                case EGroupFields::MediaType:
                case EGroupFields::PileName:
                case EGroupFields::BridgeSyncStatus:
                    GroupCollection();
                    SortCollection(GroupGroups, [](const TGroupGroup& groupGroup) { return groupGroup.SortKey; });
                    NeedGroup = false;
                    break;
                case EGroupFields::State:
                case EGroupFields::Usage:
                case EGroupFields::DiskSpaceUsage:
                case EGroupFields::MissingDisks:
                case EGroupFields::Latency:
                case EGroupFields::CapacityAlert:
                    GroupCollection();
                    SortCollection(GroupGroups, [](const TGroupGroup& groupGroup) { return groupGroup.SortKey; }, true);
                    NeedGroup = false;
                    break;
                case EGroupFields::Read:
                case EGroupFields::Write:
                case EGroupFields::NodeId:
                case EGroupFields::PDisk:
                case EGroupFields::VDisk:
                case EGroupFields::COUNT:
                case EGroupFields::Used:
                case EGroupFields::Limit:
                case EGroupFields::Available:
                case EGroupFields::AllocationUnits:
                case EGroupFields::PDiskId:
                case EGroupFields::MaxPDiskUsage:
                case EGroupFields::MaxVDiskSlotUsage:
                case EGroupFields::MaxNormalizedOccupancy:
                case EGroupFields::MaxVDiskRawUsage:
                case EGroupFields::GroupSizeInUnits:
                case EGroupFields::BridgeSyncStage:
                case EGroupFields::BridgeSyncLastError:
                case EGroupFields::BridgeSyncLastProgressTimestamp:
                case EGroupFields::BridgeSyncCopyBytesPerSecond:
                case EGroupFields::BridgeSyncRemainingBytes:
                case EGroupFields::BridgeSyncRemainingBytesComplete:
                case EGroupFields::BridgeSyncSecondsLeft:
                case EGroupFields::BridgeSyncRunning:
                case EGroupFields::BridgeSyncLastErrorTimestamp:
                case EGroupFields::BridgeSyncErrorCount:
                case EGroupFields::BridgeMode:
                case EGroupFields::BridgeGroups:
                    break;
            }
        }
    }

    void ApplySort() {
        if ((SortBy == EGroupFields::BridgeSyncStatus || SortBy == EGroupFields::BridgeMode) && !CanShowBridgeSync()) {
            return;
        }
        if (NeedSort && FieldsAvailable.test(+SortBy)) {
            switch (SortBy) {
                case EGroupFields::GroupId:
                    SortCollection(GroupView, [](const TGroup* group) { return group->GroupId; }, ReverseSort);
                    break;
                case EGroupFields::Erasure:
                    SortCollection(GroupView, [](const TGroup* group) { return group->Erasure; }, ReverseSort);
                    break;
                case EGroupFields::Usage:
                    SortCollection(GroupView, [](const TGroup* group) { return group->Usage; }, ReverseSort);
                    break;
                case EGroupFields::Used:
                    SortCollection(GroupView, [](const TGroup* group) { return group->Used; }, ReverseSort);
                    break;
                case EGroupFields::Limit:
                    SortCollection(GroupView, [](const TGroup* group) { return group->Limit; }, ReverseSort);
                    break;
                case EGroupFields::Available:
                    SortCollection(GroupView, [](const TGroup* group) { return group->Available; }, ReverseSort);
                    break;
                case EGroupFields::DiskSpaceUsage:
                    SortCollection(GroupView, [](const TGroup* group) { return group->DiskSpaceUsage; }, ReverseSort);
                    break;
                case EGroupFields::PoolName:
                    SortCollection(GroupView, [](const TGroup* group) { return group->PoolName; }, ReverseSort);
                    break;
                case EGroupFields::Kind:
                    SortCollection(GroupView, [](const TGroup* group) { return group->Kind; }, ReverseSort);
                    break;
                case EGroupFields::Encryption:
                    SortCollection(GroupView, [](const TGroup* group) { return group->EncryptionMode; }, ReverseSort);
                    break;
                case EGroupFields::AllocationUnits:
                    SortCollection(GroupView, [](const TGroup* group) { return group->AllocationUnits; }, ReverseSort);
                    break;
                case EGroupFields::MediaType:
                    SortCollection(GroupView, [](const TGroup* group) { return group->MediaType; }, ReverseSort);
                    break;
                case EGroupFields::MissingDisks:
                    SortCollection(GroupView, [](const TGroup* group) { return group->MissingDisks; }, ReverseSort);
                    break;
                case EGroupFields::Read:
                    SortCollection(GroupView, [](const TGroup* group) { return group->Read; }, ReverseSort);
                    break;
                case EGroupFields::Write:
                    SortCollection(GroupView, [](const TGroup* group) { return group->Write; }, ReverseSort);
                    break;
                case EGroupFields::State:
                    SortCollection(GroupView, [](const TGroup* group) { return group->StateSortKey; }, ReverseSort);
                    break;
                case EGroupFields::BridgeSyncStatus:
                    SortCollection(GroupView, [](const TGroup* group) { return group->GetBridgeSyncStatus(); }, ReverseSort);
                    break;
                case EGroupFields::BridgeMode:
                    if (GetStoragePoolsResponse && !GetStoragePoolsResponseProcessed) {
                        return;
                    }
                    std::stable_partition(GroupView.begin(), GroupView.end(), [this](const TGroup* group) {
                        return group->IsBridgeGroup(BridgeGroups.contains(group->GetBridgeGroupId())) == ReverseSort;
                    });
                    break;
                case EGroupFields::Latency:
                    SortCollection(GroupView, [](const TGroup* group) { return group->GetLatencyForSort(); }, ReverseSort);
                    break;
                case EGroupFields::PileName:
                    SortCollection(GroupView, [](const TGroup* group) { return group->GetGroupName(EGroupFields::PileName); }, ReverseSort);
                    break;
                case EGroupFields::MaxPDiskUsage:
                    SortCollection(GroupView, [](const TGroup* group) { return group->MaxPDiskUsage; }, ReverseSort);
                    break;
                case EGroupFields::MaxVDiskSlotUsage:
                case EGroupFields::CapacityAlert:
                    SortCollection(GroupView, [](const TGroup* group) { return group->MaxVDiskSlotUsage; }, ReverseSort);
                    break;
                case EGroupFields::MaxNormalizedOccupancy:
                    SortCollection(GroupView, [](const TGroup* group) { return group->MaxNormalizedOccupancy; }, ReverseSort);
                    break;
                case EGroupFields::MaxVDiskRawUsage:
                    SortCollection(GroupView, [](const TGroup* group) { return group->MaxVDiskRawUsage; }, ReverseSort);
                    break;
                case EGroupFields::GroupSizeInUnits:
                    SortCollection(GroupView, [](const TGroup* group) { return group->GroupSizeInUnits; }, ReverseSort);
                    break;
                case EGroupFields::PDiskId:
                case EGroupFields::NodeId:
                case EGroupFields::PDisk:
                case EGroupFields::VDisk:
                case EGroupFields::BridgeSyncStage:
                case EGroupFields::BridgeSyncLastError:
                case EGroupFields::BridgeSyncLastProgressTimestamp:
                case EGroupFields::BridgeSyncCopyBytesPerSecond:
                case EGroupFields::BridgeSyncRemainingBytes:
                case EGroupFields::BridgeSyncRemainingBytesComplete:
                case EGroupFields::BridgeSyncSecondsLeft:
                case EGroupFields::BridgeSyncRunning:
                case EGroupFields::BridgeSyncLastErrorTimestamp:
                case EGroupFields::BridgeSyncErrorCount:
                case EGroupFields::BridgeGroups:
                case EGroupFields::COUNT:
                    break;
            }
            NeedSort = false;
            GroupsByGroupId.clear();
        }
    }

    void ApplyLimitForced() {
        if (NeedLimit) {
            if (Offset) {
                GroupView.erase(GroupView.begin(), GroupView.begin() + std::min(*Offset, GroupView.size()));
                GroupsByGroupId.clear();
            }
            if (Limit) {
                GroupView.resize(std::min(*Limit, GroupView.size()));
                GroupsByGroupId.clear();
            }
            NeedLimit = false;
        }
    }

    void ApplyLimit() {
        if (!NeedFilter && !NeedSort && !NeedGroup) {
            ApplyLimitForced();
        }
    }

    void ApplyEverything() {
        ApplyFilter();
        ApplyGroup();
        ApplySort();
        ApplyLimit();
    }

    bool CollectedHiveData = false;

    void CollectHiveData() {
        static TPathId badPathId(0, 0);
        if (!CollectedHiveData) {
            if (!GroupView.empty()) {
                ui64 hiveId = AppData()->DomainsInfo->GetHive();
                if (hiveId != TDomainsInfo::BadTabletId) {
                    if (HiveStorageStats.count(hiveId) == 0) {
                        HiveStorageStats.emplace(hiveId, MakeRequestHiveStorageStats(hiveId));
                        ++HiveStorageStatsInFlight;
                    }
                }
            }
            for (const TGroup* group : GroupView) {
                TPathId pathId(group->SchemeShardId, group->PathId);
                if (pathId == badPathId) {
                    pathId = {AppData()->DomainsInfo->Domain->SchemeRoot, 1};
                }
                if (NavigateKeySetResult.count(pathId) == 0) {
                    ui64 cookie = NavigateKeySetResult.size();
                    NavigateKeySetResult.emplace(pathId, MakeRequestSchemeCacheNavigate(pathId, cookie));
                    ++NavigateKeySetInFlight;
                }
            }
            CollectedHiveData = true;
        }
    }

    void RebuildGroupsByGroupId() {
        GroupsByGroupId.clear();
        for (TGroup* group : GroupView) {
            GroupsByGroupId.emplace(group->GroupId, group);
        }
    }

    static TString GetMediaType(const TString& mediaType) {
        if (mediaType.StartsWith("Type:")) {
            return mediaType.substr(5);
        }
        return mediaType;
    }

    void FillVDiskFromVSlotInfo(TVDisk& vDisk, TVSlotId vSlotId, const NKikimrSysView::TVSlotInfo& info) {
        vDisk.VDiskId = TVDiskID(info.GetGroupId(),
                                info.GetGroupGeneration(),
                                static_cast<ui8>(info.GetFailRealm()),
                                static_cast<ui8>(info.GetFailDomain()),
                                static_cast<ui8>(info.GetVDisk()));
        vDisk.VSlotId = vSlotId;
        vDisk.AllocatedSize = info.GetAllocatedSize();
        if (vDisk.AvailableSize == 0) {
            vDisk.AvailableSize = info.GetAvailableSize();
        }
        //vDisk.Kind = info.GetKind();
        vDisk.Status = info.GetStatusV2();
        NKikimrBlobStorage::EVDiskStatus vDiskStatus;
        if (vDisk.Status && NKikimrBlobStorage::EVDiskStatus_Parse(vDisk.Status, &vDiskStatus)) {
            vDisk.VDiskStatus = vDiskStatus;
        }
        vDisk.Present = true;
    }

    bool AreBSControllerRequestsDone() const {
        return (!GetGroupsResponse || GetGroupsResponseProcessed) &&
               (!GetStoragePoolsResponse || GetStoragePoolsResponseProcessed) &&
               (!GetVSlotsResponse || GetVSlotsResponseProcessed) &&
               (!GetPDisksResponse || GetPDisksResponseProcessed);
    }

    bool AreHiveRequestsDone() const {
        return HiveStorageStatsInFlight == 0;
    }

    bool WaitingForHive() const {
        return HiveStorageStatsInFlight != 0 && ((NeedSort && FieldsHive.test(+SortBy))
            || (NeedGroup && FieldsHive.test(+GroupBy))
            || (NeedFilter && !FilterGroup.empty() && FieldsHive.test(+FilterGroupBy)));
    }

    bool NeedToWaitForFieldBeforeHive(EGroupFields field) const {
        return field != EGroupFields::COUNT && FieldsRequired.test(+field) && !FieldsAvailable.test(+field) && !FieldsHive.test(+field);
    }

    bool NeedToWaitForFilterBeforeHive() const {
        if (!NeedFilter) {
            return false;
        }
        if (!DatabaseStoragePools.empty() && NeedToWaitForFieldBeforeHive(EGroupFields::PoolName)) {
            return true;
        }
        if (!FilterStoragePools.empty() && NeedToWaitForFieldBeforeHive(EGroupFields::PoolName)) {
            return true;
        }
        if (!FilterNodeIds.ToApply.empty() && NeedToWaitForFieldBeforeHive(EGroupFields::NodeId)) {
            return true;
        }
        if (!FilterPDiskIds.ToApply.empty() && NeedToWaitForFieldBeforeHive(EGroupFields::PDiskId)) {
            return true;
        }
        if (With == EWith::MissingDisks && NeedToWaitForFieldBeforeHive(EGroupFields::MissingDisks)) {
            return true;
        }
        if (With == EWith::SpaceProblems && NeedToWaitForFieldBeforeHive(EGroupFields::Usage)) {
            return true;
        }
        if (!Filter.empty() && (NeedToWaitForFieldBeforeHive(EGroupFields::PoolName) || NeedToWaitForFieldBeforeHive(EGroupFields::GroupId))) {
            return true;
        }
        if (!FilterGroup.empty() && NeedToWaitForFieldBeforeHive(FilterGroupBy)) {
            return true;
        }
        return false;
    }

    bool NeedToWaitBeforeCollectingHiveData() const {
        return NeedToWaitForFilterBeforeHive()
            || (NeedSort && NeedToWaitForFieldBeforeHive(SortBy))
            || (NeedGroup && NeedToWaitForFieldBeforeHive(GroupBy));
    }

    bool TimeToAskWhiteboard() const {
        return AreBSControllerRequestsDone() && NavigateKeySetInFlight == 0 && !WaitingForHive();
    }

    void ProcessResponses() {
        AddEvent("ProcessResponses");
        if (NodeWardenStorageConfigResponse && !NodeWardenStorageConfigResponseProcessed) {
            if (NodeWardenStorageConfigResponse->IsDone()) {
                if (NodeWardenStorageConfigResponse->IsOk()) {
                    if (NodeWardenStorageConfigResponse->Get()->BridgeInfo) {
                        const auto& srcBridgeInfo = *NodeWardenStorageConfigResponse->Get()->BridgeInfo.get();
                        for (const auto& pile : srcBridgeInfo.Piles) {
                            PileNames[pile.BridgePileId] = pile.Name;
                        }
                    } else {
                        AddProblem("empty-node-warden-bridge-info");
                    }
                }
                NodeWardenStorageConfigResponseProcessed = true;
            } else {
                return; // do not process further until NodeWarden response is processed
            }
        }
        if (GetGroupsResponse && GetGroupsResponse->IsDone() && !GetGroupsResponseProcessed) {
            if (GetGroupsResponse->IsOk()) {
                GroupData.reserve(GetGroupsResponse->Get()->Record.EntriesSize());
                for (const NKikimrSysView::TGroupEntry& entry : GetGroupsResponse->Get()->Record.GetEntries()) {
                    const NKikimrSysView::TGroupInfo& info = entry.GetInfo();
                    if (info.GetDDisk()) {
                        continue;
                    }
                    TGroup& group = GroupData.emplace_back();
                    group.BscInfo = &info;
                    group.GroupId = entry.GetKey().GetGroupId();
                    group.GroupGeneration = info.GetGeneration();
                    group.BoxId = info.GetBoxId();
                    group.PoolId = info.GetStoragePoolId();
                    group.GroupSizeInUnits = info.GetGroupSizeInUnits();
                    group.Erasure = info.GetErasureSpeciesV2();
                    group.ErasureSpecies = TErasureType::ErasureSpeciesByName(group.Erasure);
                    //group.Used = info.GetAllocatedSize();
                    //group.Limit = info.GetAllocatedSize() + info.GetAvailableSize();
                    //group.Usage = group.Limit ? 100.0 * group.Used / group.Limit : 0;
                    group.PutTabletLogLatency = info.GetPutTabletLogLatency();
                    group.PutUserDataLatency = info.GetPutUserDataLatency();
                    group.GetFastLatency = info.GetGetFastLatency();
                    if (info.HasBridgePileId() && !PileNames.empty()) {
                        const auto bridgePileId = TBridgePileId::FromProto(&info, &NKikimrSysView::TGroupInfo::GetBridgePileId);
                        group.PileName = PileNames[bridgePileId];
                        FieldsAvailable.set(+EGroupFields::PileName);
                    }
                }
                for (TGroup& group : GroupData) {
                    GroupView.emplace_back(&group);
                    if (group.BscInfo->HasBridgePileId()) {
                        BridgeGroups[group.GetBridgeGroupId()].push_back(&group);
                    }
                }
                GroupsByGroupId.clear();
                FoundGroups = TotalGroups = GroupView.size();
                FieldsAvailable |= FieldsBsGroups;
                ApplyEverything();
            } else {
                AddProblem("bsc-storage-groups-no-data");
            }
            GetGroupsResponseProcessed = true;
        }
        if (FieldsAvailable.test(+EGroupFields::GroupId) && GetStoragePoolsResponse && GetStoragePoolsResponse->IsDone() && !GetStoragePoolsResponseProcessed) {
            if (GetStoragePoolsResponse->IsOk()) {
                std::unordered_map<std::pair<ui64, ui64>, const NKikimrSysView::TStoragePoolInfo*> indexStoragePool; // (box, id) -> pool
                for (const NKikimrSysView::TStoragePoolEntry& entry : GetStoragePoolsResponse->Get()->Record.GetEntries()) {
                    const auto& key = entry.GetKey();
                    const NKikimrSysView::TStoragePoolInfo& pool = entry.GetInfo();
                    indexStoragePool.emplace(std::make_pair(key.GetBoxId(), key.GetStoragePoolId()), &pool);
                }
                if (FieldsRequired.test(+EGroupFields::BridgeMode) && !BridgeGroups.empty()) {
                    // A filter can hide the logical group, whose pool determines the mode of its retained part.
                    for (TGroup& group : GroupData) {
                        const auto parts = BridgeGroups.find(group.GroupId);
                        if (parts == BridgeGroups.end() || parts->second.size() != 1) {
                            continue;
                        }
                        const auto pool = indexStoragePool.find({group.BoxId, group.PoolId});
                        if (pool != indexStoragePool.end() && pool->second->HasBridgeMode() && !pool->second->GetBridgeMode()) {
                            group.IsSinglePileOrdinaryGroup = true;
                            parts->second.front()->IsSinglePileOrdinaryGroup = true;
                        }
                    }
                }
                ui64 rootSchemeshardId = AppData()->DomainsInfo->Domain->SchemeRoot;
                for (TGroup* group : GroupView) {
                    if (group->BoxId == 0 && group->PoolId == 0) {
                        group->PoolName = "static";
                        group->Kind = ""; // TODO ?
                        group->MediaType = ""; // TODO ?
                        group->SchemeShardId = rootSchemeshardId;
                        group->PathId = 1;
                        group->EncryptionMode = 0; // TODO ?
                    } else {
                        auto itStoragePool = indexStoragePool.find({group->BoxId, group->PoolId});
                        if (itStoragePool != indexStoragePool.end()) {
                            const NKikimrSysView::TStoragePoolInfo* pool = itStoragePool->second;
                            group->PoolName = pool->GetName();
                            group->Kind = pool->GetKind();
                            group->SchemeShardId = pool->GetSchemeshardId();
                            group->PathId = pool->GetPathId();
                            group->MediaType = GetMediaType(pool->GetPDiskFilter());
                            if (!group->Erasure) {
                                group->Erasure = pool->GetErasureSpeciesV2();
                                group->ErasureSpecies = TErasureType::ErasureSpeciesByName(group->Erasure);
                            }
                            group->EncryptionMode = pool->GetEncryptionMode();
                        } else {
                            YDB_LOG_WARN_COMP(NKikimrServices::VIEWER, "Storage pool not found",
                                {"logPrefix", GetLogPrefix()},
                                {"groupId", group->GroupId},
                                {"boxId", group->BoxId},
                                {"poolId", group->PoolId});
                        }
                    }
                }
                FieldsAvailable |= FieldsBsPools;
            } else {
                AddProblem("bsc-storage-pools-no-data");
            }
            GetStoragePoolsResponseProcessed = true;
            ApplyEverything();
        }
        if (FieldsAvailable.test(+EGroupFields::GroupId) && GetVSlotsResponse && GetVSlotsResponse->IsDone() && !GetVSlotsResponseProcessed) {
            if (GetVSlotsResponse->IsOk()) {
                if (GroupsByGroupId.empty()) {
                    RebuildGroupsByGroupId();
                }
                size_t totalEntries = GetVSlotsResponse->Get()->Record.EntriesSize();
                size_t errorEntries = 0;
                for (const NKikimrSysView::TVSlotEntry& entry : GetVSlotsResponse->Get()->Record.GetEntries()) {
                    const NKikimrSysView::TVSlotKey& key = entry.GetKey();
                    const NKikimrSysView::TVSlotInfo& info = entry.GetInfo();
                    VSlotsByVSlotId[key] = &info;
                    if (info.GetStatusV2() == "ERROR") {
                        ++errorEntries;
                    }
                    auto itGroup = GroupsByGroupId.find(info.GetGroupId());
                    if (itGroup != GroupsByGroupId.end() && itGroup->second->GroupGeneration == info.GetGroupGeneration()) {
                        TGroup& group = *itGroup->second;
                        TVDisk& vDisk = group.VDisks.emplace_back();
                        FillVDiskFromVSlotInfo(vDisk, key, info);
                        group.VDiskNodeIds.push_back(vDisk.VSlotId.NodeId);
                    }
                }
                if (totalEntries > 0 && totalEntries > errorEntries) {
                    FieldsAvailable |= FieldsBsVSlots;
                    ApplyEverything();
                } else {
                    AddProblem("bsc-wrong-data");
                }
            } else {
                AddProblem("bsc-vslots-no-data");
            }
            GetVSlotsResponseProcessed = true;
        }
        if (GetPDisksResponse && GetPDisksResponse->IsDone() && !GetPDisksResponseProcessed) {
            if (GetPDisksResponse->IsOk()) {
                for (const NKikimrSysView::TPDiskEntry& entry : GetPDisksResponse->Get()->Record.GetEntries()) {
                    const NKikimrSysView::TPDiskKey& key = entry.GetKey();
                    const NKikimrSysView::TPDiskInfo& info = entry.GetInfo();
                    TPDisk& pDisk = PDisks[key];
                    pDisk.PDiskId = key.GetPDiskId();
                    pDisk.NodeId = key.GetNodeId();
                    pDisk.SetCategory(info.GetCategory());
                    pDisk.Path = info.GetPath();
                    pDisk.Guid = info.GetGuid();
                    pDisk.AvailableSize = info.GetAvailableSize();
                    pDisk.TotalSize = info.GetTotalSize();
                    pDisk.Status = info.GetStatusV2();
                    pDisk.StatusChangeTimestamp = TInstant::MicroSeconds(info.GetStatusChangeTimestamp());
                    pDisk.EnforcedDynamicSlotSize = info.GetEnforcedDynamicSlotSize();
                    pDisk.SlotCount = info.GetExpectedSlotCount();
                    pDisk.SlotSizeInUnits = info.GetSlotSizeInUnits();
                    pDisk.ExpectedSlotSize = info.GetExpectedSlotSize();
                    if (info.HasUserChunkPoolSize()) {
                        pDisk.UserChunkPoolSize = info.GetUserChunkPoolSize();
                    }
                    pDisk.NumActiveSlots = info.GetNumActiveSlots();
                    pDisk.Category = info.GetCategory();
                    pDisk.DecommitStatus = info.GetDecommitStatus();
                    pDisk.MaintenanceStatus = info.GetMaintenanceStatus();
                }
                FieldsAvailable |= FieldsBsPDisks;
                ApplyEverything();
            } else {
                AddProblem("bsc-pdisks-no-data");
            }
            GetPDisksResponseProcessed = true;;
        }
        if (FieldsAvailable.test(+EGroupFields::VDisk)) {
            for (TGroup* group : GroupView) {
                group->CalcState();
            }
            FieldsAvailable |= FieldsGroupState;
            ApplyEverything();
            if (FieldsAvailable.test(+EGroupFields::PDisk)) {
                for (TGroup* group : GroupView) {
                    group->CalcAvailableAndDiskSpace(PDisks);
                }
                FieldsAvailable |= FieldsGroupAvailableAndDiskSpace;
                ApplyEverything();
            }
        }
        if (AreBSControllerRequestsDone()) {
            ApplyEverything();
            if (FieldsNeeded(FieldsHive) && !CollectedHiveData && !NeedToWaitBeforeCollectingHiveData()) {
                CollectHiveData();
            }
            if (CollectedHiveData && FieldsAvailable.test(+EGroupFields::GroupId) && FieldsNeeded(FieldsHive) && NavigateKeySetInFlight == 0 && HiveStorageStatsInFlight == 0) {
                if (GroupsByGroupId.empty()) {
                    RebuildGroupsByGroupId();
                }
                int badHiveStorageStatsCount = 0;
                for (auto& hiveStorageStats : HiveStorageStats) {
                    if (hiveStorageStats.second.IsOk()) {
                        for (const auto& pbPool : hiveStorageStats.second->Record.GetPools()) {
                            for (const auto& pbGroup : pbPool.GetGroups()) {
                                auto itGroup = GroupsByGroupId.find(pbGroup.GetGroupID());
                                if (itGroup != GroupsByGroupId.end() && pbGroup.HasAcquiredUnits()) {
                                    itGroup->second->AllocationUnits = itGroup->second->AllocationUnits.value_or(0) + pbGroup.GetAcquiredUnits();
                                }
                            }
                        }
                    } else {
                        ++badHiveStorageStatsCount;
                    }
                }
                if (badHiveStorageStatsCount == 0) {
                    FieldsAvailable |= FieldsHive;
                } else {
                    AddProblem("hive-storage-stats-no-reliable-data");
                }
                ApplyEverything();
            }
            if (TimeToAskWhiteboard() && FieldsNeeded(FieldsWbDisks | FieldsGroupCapacityMetrics)) {
                AddEvent("TimeToAskWhiteboard");
                for (TGroup* group : GroupView) {
                    for (TNodeId nodeId : group->VDiskNodeIds) {
                        SendWhiteboardDisksRequest(nodeId);
                    }
                }
            }
        }
    }

    void ProcessNavigate(TRequestResponse<TEvTxProxySchemeCache::TEvNavigateKeySetResult>& navigateResult, bool firstNavigate) {
        if (navigateResult.IsOk()) {
            TString path = CanonizePath(navigateResult->Request->ResultSet.begin()->Path);
            TIntrusiveConstPtr<TSchemeCacheNavigate::TDomainDescription> domainDescription = navigateResult->Request->ResultSet.begin()->DomainDescription;
            TIntrusiveConstPtr<NSchemeCache::TDomainInfo> domainInfo = navigateResult->Request->ResultSet.begin()->DomainInfo;
            if (domainInfo != nullptr && domainDescription != nullptr) {
                if (FieldsNeeded(FieldsHive)) {
                    TTabletId hiveId = domainInfo->Params.GetHive();
                    if (hiveId != 0 && HiveStorageStats.count(hiveId) == 0) {
                        HiveStorageStats.emplace(hiveId, MakeRequestHiveStorageStats(hiveId));
                        ++HiveStorageStatsInFlight;
                    }
                }
                if (Database && firstNavigate) { // filter by database
                    DatabaseDescriptionReceived = true;
                    for (const auto& storagePool : domainDescription->Description.GetStoragePools()) {
                        TString storagePoolName = storagePool.GetName();
                        DatabaseStoragePools.emplace(storagePoolName);
                    }
                    NeedFilter = true;
                }
            }
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        bool firstNavigate = (ev->Cookie == 0);
        TPathId pathId = GetPathId(ev);
        if (firstNavigate && DatabaseNavigateResponse && pathId) {
            NavigateKeySetResult.emplace(pathId, std::move(*DatabaseNavigateResponse));
        }
        auto itNavigateKeySetResult = NavigateKeySetResult.find(pathId);
        if (itNavigateKeySetResult == NavigateKeySetResult.end()) {
            YDB_LOG_WARN_COMP(NKikimrServices::VIEWER, "Invalid NavigateKeySetResult",
                {"logPrefix", GetLogPrefix()},
                {"pathId", pathId},
                {"path", CanonizePath(ev->Get()->Request->ResultSet.begin()->Path)});
            return RequestDone();
        }
        auto& navigateResult(itNavigateKeySetResult->second);
        if (navigateResult.Set(std::move(ev))) {
            ProcessNavigate(navigateResult, firstNavigate);
            --NavigateKeySetInFlight;
            ProcessResponses();
            RequestDone();
        }
    }

    void Handle(TEvHive::TEvResponseHiveStorageStats::TPtr& ev) {
        auto itHiveStorageStats = HiveStorageStats.find(ev->Cookie);
        if (itHiveStorageStats != HiveStorageStats.end()) {
            if (itHiveStorageStats->second.Set(std::move(ev))) {
                --HiveStorageStatsInFlight;
                ProcessResponses();
                RequestDone();
            }
        }
    }

    void Handle(NSysView::TEvSysView::TEvGetGroupsResponse::TPtr& ev) {
        if (GetGroupsResponse->Set(std::move(ev))) {
            if (FallbackToWhiteboard) {
                RequestDone();
                return;
            }
            ProcessResponses();
            RequestDone();
        }
    }

    void Handle(NSysView::TEvSysView::TEvGetStoragePoolsResponse::TPtr& ev) {
        if (GetStoragePoolsResponse->Set(std::move(ev))) {
            if (FallbackToWhiteboard) {
                RequestDone();
                return;
            }
            ProcessResponses();
            RequestDone();
        }
    }

    void Handle(NSysView::TEvSysView::TEvGetVSlotsResponse::TPtr& ev) {
        if (GetVSlotsResponse->Set(std::move(ev))) {
            if (FallbackToWhiteboard) {
                RequestDone();
                return;
            }
            ProcessResponses();
            RequestDone();
        }
    }

    void Handle(NSysView::TEvSysView::TEvGetPDisksResponse::TPtr& ev) {
        if (GetPDisksResponse->Set(std::move(ev))) {
            if (FallbackToWhiteboard) {
                RequestDone();
                return;
            }
            ProcessResponses();
            RequestDone();
        }
    }

    void Handle(TEvNodeWardenStorageConfig::TPtr& ev) {
        if (NodeWardenStorageConfigResponse->Set(std::move(ev))) {
            ProcessResponses();
            RequestDone();
        }
    }

    void RequestNodesListForStorageGroups() {
        if (!NodesInfo.has_value()) {
            NodesInfo = MakeRequest<TEvInterconnect::TEvNodesInfo>(GetNameserviceActorId(), new TEvInterconnect::TEvListNodes());
        }
    }

    void Handle(TEvInterconnect::TEvNodesInfo::TPtr& ev) {
        NodesInfo->Set(std::move(ev));
        ui32 maxAllowedNodeId = std::numeric_limits<ui32>::max();
        TIntrusivePtr<TDynamicNameserviceConfig> dynamicNameserviceConfig = AppData()->DynamicNameserviceConfig;
        if (dynamicNameserviceConfig) {
            maxAllowedNodeId = dynamicNameserviceConfig->MaxStaticNodeId;
        }
        for (const auto& ni : NodesInfo->Get()->Nodes) {
            if (ni.NodeId <= maxAllowedNodeId) {
                SendWhiteboardGroupRequest(ni.NodeId);
            }
        }
        RequestDone();
    }

    void Handle(TEvWhiteboard::TEvBSGroupStateResponse::TPtr& ev) {
        ui64 nodeId = ev.Get()->Cookie;
        if (BSGroupStateResponse[nodeId].Set(std::move(ev))) {
            BSGroupRequestDone();
        }
    }

    void Handle(TEvWhiteboard::TEvVDiskStateResponse::TPtr& ev) {
        ui64 nodeId = ev.Get()->Cookie;
        auto& vDiskStateResponse = VDiskStateResponse[nodeId];
        if (vDiskStateResponse.Set(std::move(ev))) {
            for (const NKikimrWhiteboard::TVDiskStateInfo& info : vDiskStateResponse->Record.GetVDiskStateInfo()) {
                for (const auto& vSlotId : info.GetDonors()) {
                    SendWhiteboardDisksRequest(vSlotId.GetNodeId());
                }
            }
            VDiskRequestDone();
        }
    }

    void Handle(TEvWhiteboard::TEvPDiskStateResponse::TPtr& ev) {
        ui64 nodeId = ev.Get()->Cookie;
        if (PDiskStateResponse[nodeId].Set(std::move(ev))) {
            PDiskRequestDone();
        }
    }

    void ProcessWhiteboardGroups() {
        if (GroupData.empty()) {
            std::unordered_map<ui32, const NKikimrWhiteboard::TBSGroupStateInfo*> latestGroupInfo;
            std::unordered_set<ui32> ddiskGroups;
            if (GetGroupsResponse && GetGroupsResponse->IsOk()) {
                for (const auto& entry : GetGroupsResponse->Get()->Record.GetEntries()) {
                    if (entry.GetInfo().GetDDisk()) {
                        ddiskGroups.insert(entry.GetKey().GetGroupId());
                    }
                }
            }
            for (const auto& [nodeId, bsGroupStateResponse] : BSGroupStateResponse) {
                if (bsGroupStateResponse.IsOk()) {
                    for (const NKikimrWhiteboard::TBSGroupStateInfo& info : bsGroupStateResponse->Record.GetBSGroupStateInfo()) {
                        if (info.GetDDisk()) {
                            ddiskGroups.insert(info.GetGroupID());
                            continue;
                        }
                        TString storagePoolName = info.GetStoragePoolName();
                        if (storagePoolName.empty()) {
                            continue;
                        }
                        if (info.VDiskNodeIdsSize() == 0) {
                            continue;
                        }
                        auto itLatest = latestGroupInfo.find(info.GetGroupID());
                        if (itLatest == latestGroupInfo.end()) {
                            latestGroupInfo.emplace(info.GetGroupID(), &info);
                        } else {
                            if (info.GetGroupGeneration() > itLatest->second->GetGroupGeneration()) {
                                itLatest->second = &info;
                            }
                        }
                    }
                }
            }
            for (const auto& [groupId, info] : latestGroupInfo) {
                // A legacy Whiteboard report can omit the DDisk flag for a group identified by the controller or another node.
                if (ddiskGroups.contains(groupId)) {
                    continue;
                }
                TGroup& group = GroupData.emplace_back();
                group.GroupId = groupId;
                group.GroupGeneration = info->GetGroupGeneration();
                group.Erasure = info->GetErasureSpecies();
                group.ErasureSpecies = TErasureType::ErasureSpeciesByName(group.Erasure);
                group.PoolName = info->GetStoragePoolName();
                group.GroupSizeInUnits = info->GetGroupSizeInUnits();
                group.EncryptionMode = info->GetEncryption();
                for (auto nodeId : info->GetVDiskNodeIds()) {
                    group.VDiskNodeIds.push_back(nodeId);
                }
                for (auto& vDiskId : info->GetVDiskIds()) {
                    TVDisk& vDisk = group.VDisks.emplace_back();
                    vDisk.VDiskId = VDiskIDFromVDiskID(vDiskId);
                }
            }
            GroupView.clear();
            for (TGroup& group : GroupData) {
                GroupView.emplace_back(&group);
            }
            FieldsAvailable |= FieldsWbGroups;
            FieldsAvailable.set(+EGroupFields::BridgeSyncStatus);
            FoundGroups = TotalGroups = GroupView.size();
            ApplyEverything();
        }
        if (FieldsNeeded(FieldsWbDisks)) {
            std::unordered_set<TNodeId> nodeIds;
            for (const TGroup* group : GroupView) {
                for (const TVDisk& vdisk : group->VDisks) {
                    TNodeId nodeId = vdisk.VSlotId.NodeId;
                    if (nodeIds.insert(nodeId).second) {
                        SendWhiteboardDisksRequest(nodeId);
                    }
                }
                for (const TNodeId nodeId : group->VDiskNodeIds) {
                    if (nodeIds.insert(nodeId).second) {
                        SendWhiteboardDisksRequest(nodeId);
                    }
                }
            }
        }
    }

    void FillVDiskFromVDiskStateInfo(TVDisk& vDisk, const TVSlotId& vSlotId, const NKikimrWhiteboard::TVDiskStateInfo& info) {
        vDisk.VDiskId = VDiskIDFromVDiskID(info.GetVDiskId());
        vDisk.VSlotId = vSlotId;
        vDisk.AllocatedSize = info.GetAllocatedSize();
        if (vDisk.AvailableSize == 0) {
            vDisk.AvailableSize = info.GetAvailableSize();
        }
        vDisk.Read = info.GetReadThroughput();
        vDisk.Write = info.GetWriteThroughput();
        switch (info.GetVDiskState()) {
            case NKikimrWhiteboard::EVDiskState::Initial:
            case NKikimrWhiteboard::EVDiskState::SyncGuidRecovery:
                vDisk.VDiskStatus = NKikimrBlobStorage::EVDiskStatus::INIT_PENDING;
                break;
            case NKikimrWhiteboard::EVDiskState::LocalRecoveryError:
            case NKikimrWhiteboard::EVDiskState::SyncGuidRecoveryError:
            case NKikimrWhiteboard::EVDiskState::PDiskError:
                vDisk.VDiskStatus = NKikimrBlobStorage::EVDiskStatus::ERROR;
                break;
            case NKikimrWhiteboard::EVDiskState::OK:
                vDisk.VDiskStatus = info.GetReplicated() ? NKikimrBlobStorage::EVDiskStatus::READY : NKikimrBlobStorage::EVDiskStatus::REPLICATING;
                break;
        }
        if (vDisk.VDiskStatus) {
            vDisk.Status = NKikimrBlobStorage::EVDiskStatus_Name(*vDisk.VDiskStatus);
        }
        vDisk.DiskSpace = GetViewerFlag(info.GetDiskSpace());
        vDisk.Donor = info.GetDonorMode();
        for (auto& donor : info.GetDonors()) {
            vDisk.Donors.emplace_back(donor);
        }
        vDisk.Present = true;
        vDisk.VDiskSlotUsage = info.GetVDiskSlotUsage();
        vDisk.NormalizedOccupancy = info.GetNormalizedOccupancy();
        vDisk.VDiskRawUsage = info.GetVDiskRawUsage();
        vDisk.CapacityAlert = info.GetCapacityAlert();
    }

    void ProcessWhiteboardDisks() {
        if (GroupsByGroupId.empty()) {
            RebuildGroupsByGroupId();
        }
        VDisksByVSlotId.clear();
        for (const auto& [nodeId, vDiskStateResponse] : VDiskStateResponse) {
            if (vDiskStateResponse.IsOk()) {
                for (const NKikimrWhiteboard::TVDiskStateInfo& info : vDiskStateResponse->Record.GetVDiskStateInfo()) {
                    TVSlotId vSlotId(nodeId, info.GetPDiskId(), info.GetVDiskSlotId());
                    VDisksByVSlotId.emplace(vSlotId, &info);
                    ui32 groupId = info.GetVDiskId().GetGroupID();
                    ui32 groupGeneration = info.GetVDiskId().GetGroupGeneration();
                    auto itGroup = GroupsByGroupId.find(groupId);
                    if (itGroup != GroupsByGroupId.end() && itGroup->second->GroupGeneration == groupGeneration) {
                        TGroup& group = *(itGroup->second);
                        TVDisk* vDisk = nullptr;
                        TVDiskID vDiskId = VDiskIDFromVDiskID(info.GetVDiskId());
                        for (TVDisk& disk : group.VDisks) {
                            if (disk.VDiskId.SameDisk(vDiskId)) {
                                vDisk = &disk;
                                break;
                            }
                        }
                        if (vDisk == nullptr) {
                            vDisk = &(group.VDisks.emplace_back());
                            vDisk->VDiskId = vDiskId;
                        }
                        FillVDiskFromVDiskStateInfo(*vDisk, vSlotId, info);
                    }
                }
            }
        }
        for (const auto& [nodeId, pDiskStateResponse] : PDiskStateResponse) {
            if (pDiskStateResponse.IsOk()) {
                for (const NKikimrWhiteboard::TPDiskStateInfo& info : pDiskStateResponse->Record.GetPDiskStateInfo()) {
                    PDisksByPDiskId[TPDiskId(nodeId, info.GetPDiskId())] = &info;
                    TPDisk& pDisk = PDisks[{nodeId, info.GetPDiskId()}];
                    pDisk.PDiskId = info.GetPDiskId();
                    pDisk.NodeId = nodeId;
                    //pDisk.Type = info.GetType();
                    //pDisk.Kind = info.GetKind();
                    pDisk.Path = info.GetPath();
                    pDisk.Guid = info.GetGuid();
                    pDisk.AvailableSize = info.GetAvailableSize();
                    pDisk.TotalSize = info.GetTotalSize();
                    pDisk.PDiskUsage = info.GetPDiskUsage();
                    //pDisk.Status = info.GetStatus();
                    if (pDisk.EnforcedDynamicSlotSize < info.GetEnforcedDynamicSlotSize()) {
                        pDisk.EnforcedDynamicSlotSize = info.GetEnforcedDynamicSlotSize();
                    }
                    if (pDisk.SlotCount < info.GetExpectedSlotCount()) {
                        pDisk.SlotCount = info.GetExpectedSlotCount();
                    }
                    if (info.GetExpectedSlotSize()) {
                        pDisk.ExpectedSlotSize = info.GetExpectedSlotSize();
                    }
                    if (info.HasUserChunkPoolSize()) {
                        pDisk.UserChunkPoolSize = info.GetUserChunkPoolSize();
                    }
                    if (pDisk.NumActiveSlots < info.GetNumActiveSlots()) {
                        pDisk.NumActiveSlots = info.GetNumActiveSlots();
                    }
                    pDisk.SlotSizeInUnits = info.GetSlotSizeInUnits();
                    pDisk.SetCategory(info.GetCategory());
                    if (info.HasPDiskCapacityAlert()) {
                        pDisk.DiskSpace = GetViewerFlag(TOutOfSpaceState::ToWhiteboardFlag(info.GetPDiskCapacityAlert()));
                    }
                    // DecommitStatus and MaintenanceStatus are absent in Whiteboard because it's BSC-level info only
                }
            }
        }
        FieldsAvailable |= FieldsWbDisks;
        for (TGroup* group : GroupView) {
            group->CalcReadWrite();
        }
        ApplyEverything();
        for (TGroup* group : GroupView) {
            group->CalcState();
        }
        FieldsAvailable |= FieldsGroupState;
        ApplyEverything();
        for (TGroup* group : GroupView) {
            group->CalcAvailableAndDiskSpace(PDisks);
            group->CalcCapacityMetrics();
        }
        FieldsAvailable |= FieldsGroupAvailableAndDiskSpace;
        FieldsAvailable |= FieldsGroupCapacityMetrics;
        ApplyEverything();
    }

    void BSGroupRequestDone() {
        if (--BSGroupStateRequestsInFlight == 0) {
            ProcessWhiteboardGroups();
            ProcessResponses();
        }
        RequestDone();
    }

    void VDiskRequestDone() {
        --VDiskStateRequestsInFlight;
        if (VDiskStateRequestsInFlight == 0 && PDiskStateRequestsInFlight == 0) {
            ProcessWhiteboardDisks();
            ProcessResponses();
        }
        RequestDone();
    }

    void PDiskRequestDone() {
        --PDiskStateRequestsInFlight;
        if (VDiskStateRequestsInFlight == 0 && PDiskStateRequestsInFlight == 0) {
            ProcessWhiteboardDisks();
            ProcessResponses();
        }
        RequestDone();
    }

    void SendWhiteboardGroupRequest(ui32 nodeId) {
        if (nodeId == 0) {
            return;
        }
        if (BSGroupStateResponse.count(nodeId) == 0) {
            auto groupRequest = new TEvWhiteboard::TEvBSGroupStateRequest();
            groupRequest->Record.MutableFieldsRequired()->CopyFrom(GetDefaultWhiteboardFields<NKikimrWhiteboard::TBSGroupStateInfo>());
            groupRequest->Record.AddFieldsRequired(NKikimrWhiteboard::TBSGroupStateInfo::kGroupSizeInUnitsFieldNumber);
            BSGroupStateResponse.emplace(nodeId, MakeWhiteboardRequest(nodeId, groupRequest));
            ++BSGroupStateRequestsInFlight;
        }
    }

    void SendWhiteboardDisksRequest(ui32 nodeId) {
        if (nodeId == 0) {
            return;
        }
        if (VDiskStateResponse.count(nodeId) == 0) {
            auto vdiskRequest = new TEvWhiteboard::TEvVDiskStateRequest();
            vdiskRequest->Record.MutableFieldsRequired()->CopyFrom(GetDefaultWhiteboardFields<NKikimrWhiteboard::TVDiskStateInfo>());
            vdiskRequest->Record.AddFieldsRequired(NKikimrWhiteboard::TVDiskStateInfo::kVDiskSlotUsageFieldNumber);
            vdiskRequest->Record.AddFieldsRequired(NKikimrWhiteboard::TVDiskStateInfo::kNormalizedOccupancyFieldNumber);
            vdiskRequest->Record.AddFieldsRequired(NKikimrWhiteboard::TVDiskStateInfo::kVDiskRawUsageFieldNumber);
            vdiskRequest->Record.AddFieldsRequired(NKikimrWhiteboard::TVDiskStateInfo::kCapacityAlertFieldNumber);
            vdiskRequest->Record.AddFieldsRequired(NKikimrWhiteboard::TVDiskStateInfo::kGroupSizeInUnitsFieldNumber);
            vdiskRequest->Record.AddFieldsRequired(NKikimrWhiteboard::TVDiskStateInfo::kDetailedReplicationStatusFieldNumber);
            VDiskStateResponse.emplace(nodeId, MakeWhiteboardRequest(nodeId, vdiskRequest));
            ++VDiskStateRequestsInFlight;
        }
        if (PDiskStateResponse.count(nodeId) == 0) {
            auto pdiskRequest = new TEvWhiteboard::TEvPDiskStateRequest();
            pdiskRequest->Record.MutableFieldsRequired()->CopyFrom(GetDefaultWhiteboardFields<NKikimrWhiteboard::TPDiskStateInfo>());
            pdiskRequest->Record.AddFieldsRequired(NKikimrWhiteboard::TPDiskStateInfo::kPDiskUsageFieldNumber);
            pdiskRequest->Record.AddFieldsRequired(NKikimrWhiteboard::TPDiskStateInfo::kSlotSizeInUnitsFieldNumber);
            pdiskRequest->Record.AddFieldsRequired(NKikimrWhiteboard::TPDiskStateInfo::kPDiskCapacityAlertFieldNumber);
            pdiskRequest->Record.AddFieldsRequired(NKikimrWhiteboard::TPDiskStateInfo::kUserChunkPoolSizeFieldNumber);
            PDiskStateResponse.emplace(nodeId, MakeWhiteboardRequest(nodeId, pdiskRequest));
            ++PDiskStateRequestsInFlight;
        }
    }

    void Disconnected(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
        ui32 nodeId = ev->Get()->NodeId;
        {
            auto itVDiskStateResponse = VDiskStateResponse.find(nodeId);
            if (itVDiskStateResponse != VDiskStateResponse.end()) {
                if (itVDiskStateResponse->second.Error("NodeDisconnected")) {
                    if (FallbackToWhiteboard) {
                        AddProblem("wb-incomplete-disks");
                    }
                    VDiskRequestDone();
                }
            }
        }
        {
            auto itPDiskStateResponse = PDiskStateResponse.find(nodeId);
            if (itPDiskStateResponse != PDiskStateResponse.end()) {
                if (itPDiskStateResponse->second.Error("NodeDisconnected")) {
                    if (FallbackToWhiteboard) {
                        AddProblem("wb-incomplete-disks");
                    }
                    PDiskRequestDone();
                }
            }
        }
        {
            auto itBSGroupStateResponse = BSGroupStateResponse.find(nodeId);
            if (itBSGroupStateResponse != BSGroupStateResponse.end()) {
                if (itBSGroupStateResponse->second.Error("NodeDisconnected")) {
                    if (FallbackToWhiteboard) {
                        AddProblem("wb-incomplete-groups");
                    }
                    BSGroupRequestDone();
                }
            }
        }
    }

    void RequestWhiteboard() {
        FallbackToWhiteboard = true;
        RequestNodesListForStorageGroups();
    }

    void OnBscError(const TString& error) {
        RequestWhiteboard();
        if (GetGroupsResponse && GetGroupsResponse->Error(error)) {
            ProcessResponses();
            RequestDone();
        }
        if (GetStoragePoolsResponse && GetStoragePoolsResponse->Error(error)) {
            ProcessResponses();
            RequestDone();
        }
        if (GetVSlotsResponse && GetVSlotsResponse->Error(error)) {
            ProcessResponses();
            RequestDone();
        }
        if (GetPDisksResponse && GetPDisksResponse->Error(error)) {
            ProcessResponses();
            RequestDone();
        }
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
        if (ev->Get()->Status != NKikimrProto::OK) {
            TString error = TStringBuilder() << "Failed to establish pipe: " << NKikimrProto::EReplyStatus_Name(ev->Get()->Status);
            auto it = HiveStorageStats.find(ev->Get()->TabletId);
            if (it != HiveStorageStats.end()) {
                if (it->second.Error(error)) {
                    --HiveStorageStatsInFlight;
                    ProcessResponses();
                    RequestDone();
                }
            }
            if (ev->Get()->TabletId == GetBSControllerId()) {
                AddProblem("bsc-error");
                OnBscError(error);
            }
        }
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NSysView::TEvSysView::TEvGetGroupsResponse, Handle);
            hFunc(NSysView::TEvSysView::TEvGetStoragePoolsResponse, Handle);
            hFunc(NSysView::TEvSysView::TEvGetVSlotsResponse, Handle);
            hFunc(NSysView::TEvSysView::TEvGetPDisksResponse, Handle);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvHive::TEvResponseHiveStorageStats, Handle);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvents::TEvWakeup, HandleTimeout);
            hFunc(TEvInterconnect::TEvNodesInfo, Handle);
            hFunc(TEvNodeWardenStorageConfig, Handle);
            hFunc(TEvWhiteboard::TEvVDiskStateResponse, Handle);
            hFunc(TEvWhiteboard::TEvPDiskStateResponse, Handle);
            hFunc(TEvWhiteboard::TEvBSGroupStateResponse, Handle);
            hFunc(TEvInterconnect::TEvNodeDisconnected, Disconnected);
            default:
                return TBase::StateWork(ev);
        }
    }

    void HandleTimeout(TEvents::TEvWakeup::TPtr& ev) {
        switch (ev->Get()->Tag) {
            case TimeoutPipes:
                if (!AreBSControllerRequestsDone()) {
                    AddProblem("bsc-timeout");
                    OnBscError("timeout");
                }
                if (!AreHiveRequestsDone()) {
                    AddProblem("hive-timeout");
                    for (auto& hiveStorageStats : HiveStorageStats) {
                        if (hiveStorageStats.second.Error("timeout")) {
                            AddProblem("hive-incomplete");
                            --HiveStorageStatsInFlight;
                            ProcessResponses();
                            RequestDone();
                        }
                    }
                }
                break;
            case TimeoutFinal:
                // bread crumbs
                if (!AreBSControllerRequestsDone()) {
                    AddProblem("bsc-incomplete");
                }
                if (HiveStorageStatsInFlight > 0) {
                    AddProblem("hive-incomplete");
                    for (auto& hiveStorageStats : HiveStorageStats) {
                        if (hiveStorageStats.second.Error("timeout")) {
                            --HiveStorageStatsInFlight;
                            ProcessResponses();
                            //RequestDone();
                        }
                    }
                }
                if (BSGroupStateRequestsInFlight > 0) {
                    AddProblem("wb-incomplete-groups");
                    ProcessWhiteboardGroups();
                }
                if (VDiskStateRequestsInFlight > 0 || PDiskStateRequestsInFlight > 0) {
                    AddProblem("wb-incomplete-disks");
                    ProcessWhiteboardDisks();
                }
                if (!ReplySent) {
                    ReplyAndPassAway();
                }
                break;
        }
    }

    const NKikimrWhiteboard::TVDiskStateInfo* FindVDiskState(const TVSlotId& slotId, const TVDiskID* diskId) const {
        const NKikimrWhiteboard::TVDiskStateInfo* latest = nullptr;
        const auto [begin, end] = VDisksByVSlotId.equal_range(slotId);
        for (auto it = begin; it != end; ++it) {
            const auto* info = it->second;
            // Without a controller record, a donor is known only by its slot.
            if (diskId ? !diskId->SameDisk(info->GetVDiskId()) : !info->GetDonorMode()) {
                continue;
            }
            if (!latest || info->GetChangeTime() > latest->GetChangeTime()) {
                latest = info;
            }
        }
        return latest;
    }

    void RenderVDisk(NKikimrViewer::TStorageVDisk& jsonVDisk, const TVDisk& vdisk) {
        jsonVDisk.SetVDiskId(vdisk.GetVDiskId());
        jsonVDisk.SetNodeId(vdisk.VSlotId.NodeId);
        jsonVDisk.SetAllocatedSize(vdisk.AllocatedSize);
        jsonVDisk.SetAvailableSize(vdisk.AvailableSize);
        jsonVDisk.SetStatus(vdisk.Status);
        if (vdisk.DiskSpace != NKikimrViewer::Grey) {
            jsonVDisk.SetDiskSpace(vdisk.DiskSpace);
        }
        const auto* info = FindVDiskState(vdisk.VSlotId, &vdisk.VDiskId);
        jsonVDisk.SetHasWhiteboardData(info != nullptr);
        if (info) {
            auto& whiteboard = *jsonVDisk.MutableWhiteboard();
            whiteboard.CopyFrom(*info);
            if (whiteboard.GetReplicated() || (whiteboard.GetReplicationProgress() == NAN)) {
                whiteboard.ClearReplicationProgress();
                whiteboard.ClearReplicationSecondsRemaining();
            }
        }

        if (FieldsRequested.test(+EGroupFields::PDisk)) {
            auto itPDisk = PDisks.find(vdisk.VSlotId);
            if (itPDisk != PDisks.end()) {
                const TPDisk& pdisk = itPDisk->second;
                NKikimrViewer::TStoragePDisk& jsonPDisk = *jsonVDisk.MutablePDisk();
                jsonPDisk.SetPDiskId(pdisk.GetPDiskId());
                jsonPDisk.SetPath(pdisk.Path);
                jsonPDisk.SetType(pdisk.Type);
                jsonPDisk.SetGuid(::ToString(pdisk.Guid));
                jsonPDisk.SetCategory(pdisk.Category);
                jsonPDisk.SetTotalSize(pdisk.TotalSize);
                jsonPDisk.SetAvailableSize(pdisk.AvailableSize);
                jsonPDisk.SetStatus(pdisk.Status);
                jsonPDisk.SetDecommitStatus(pdisk.DecommitStatus);
                jsonPDisk.SetMaintenanceStatus(pdisk.MaintenanceStatus);
                jsonPDisk.SetSlotSize(pdisk.GetSlotTotalSize());
                jsonPDisk.SetSlotCount(pdisk.SlotCount);
                if (pdisk.DiskSpace != NKikimrViewer::Grey) {
                    jsonPDisk.SetDiskSpace(pdisk.DiskSpace);
                }
                auto itPDiskByPDiskId = PDisksByPDiskId.find(vdisk.VSlotId);
                jsonPDisk.SetHasWhiteboardData(itPDiskByPDiskId != PDisksByPDiskId.end());
                if (itPDiskByPDiskId != PDisksByPDiskId.end()) {
                    jsonPDisk.MutableWhiteboard()->CopyFrom(*(itPDiskByPDiskId->second));
                }
            }
        }
        if (!vdisk.Donors.empty()) {
            for (const TVSlotId& donorId : vdisk.Donors) {
                NKikimrViewer::TStorageVDisk& jsonDonor = *jsonVDisk.AddDonors();
                TVDisk donor;
                donor.VSlotId = donorId;
                auto itVSlotInfo = VSlotsByVSlotId.find(donorId);
                if (itVSlotInfo != VSlotsByVSlotId.end()) {
                    FillVDiskFromVSlotInfo(donor, donorId, *(itVSlotInfo->second));
                }
                if (const auto* donorState = FindVDiskState(donorId, donor.Present ? &donor.VDiskId : nullptr)) {
                    FillVDiskFromVDiskStateInfo(donor, donorId, *donorState);
                }
                RenderVDisk(jsonDonor, donor);
            }
        }
    }

    void ReplyAndPassAway() override {
        AddEvent("ReplyAndPassAway");
        if (IsStrictDatabaseOnlyRequest() && DenyRequestIfStorageIdsAreOutOfDatabase()) {
            return;
        }
        ApplyEverything();
        const bool databaseUnknown = Database && !DatabaseDescriptionReceived;
        if (databaseUnknown) {
            AddProblem("no-database-info");
        }
        if (FoundGroups != 0) {
            if (NeedFilter || databaseUnknown) {
                AddProblem("filter-not-applied");
            }
            if (NeedGroup) {
                AddProblem("group-not-applied");
            }
            if (NeedSort) {
                AddProblem("sort-not-applied");
            }
        }
        ApplyLimitForced(); // in case we had a problem and don't want to return too much data
        NKikimrViewer::TStorageGroupsInfo json;
        json.SetVersion(Viewer->GetCapabilityVersion("/storage/groups"));
        json.SetFieldsAvailable(FieldsAvailable.to_string());
        json.SetFieldsRequired(FieldsRequired.to_string());
        if (NeedFilter) {
            json.SetNeedFilter(true);
        }
        if (NeedGroup) {
            json.SetNeedGroup(true);
        }
        if (NeedSort) {
            json.SetNeedSort(true);
        }
        if (NeedLimit) {
            json.SetNeedLimit(true);
        }
        if (CachedDataMaxAge) {
            json.SetCachedDataMaxAge(CachedDataMaxAge.MilliSeconds());
        }
        json.SetTotalGroups(TotalGroups);
        json.SetFoundGroups(FoundGroups);
        for (auto problem : Problems) {
            json.AddProblems(problem);
        }
        if (GroupGroups.empty()) {
            const bool showBridgeSync = CanShowBridgeSync();
            for (const TGroup* group : GroupView) {
                NKikimrViewer::TStorageGroupInfo& jsonGroup = *json.AddStorageGroups();
                jsonGroup.SetGroupId(::ToString(group->GroupId));
                if (FieldsAvailable.test(+EGroupFields::PoolName) && FieldsRequested.test(+EGroupFields::PoolName)) {
                    jsonGroup.SetPoolName(group->PoolName);
                }
                if (FieldsRequested.test(+EGroupFields::VDisk)) {
                    std::vector<const TVDisk*> vdisks;
                    vdisks.resize(group->VDisks.size());
                    for (size_t idx = 0; idx < group->VDisks.size(); ++idx) {
                        vdisks[idx] = &group->VDisks[idx];
                    }
                    std::sort(vdisks.begin(), vdisks.end(), [](const TVDisk* a, const TVDisk* b) {
                        return a->VDiskId < b->VDiskId;
                    });
                    for (const TVDisk* vdisk : vdisks) {
                        RenderVDisk(*jsonGroup.AddVDisks(), *vdisk);
                    }
                }
                if (FieldsAvailable.test(+EGroupFields::Encryption) && FieldsRequested.test(+EGroupFields::Encryption)) {
                    jsonGroup.SetEncryption(group->EncryptionMode);
                }
                if (group->DiskSpace != NKikimrViewer::Grey && FieldsRequested.test(+EGroupFields::Usage)) {
                    jsonGroup.SetDiskSpace(group->DiskSpace);
                }
                if (FieldsAvailable.test(+EGroupFields::Kind) && FieldsRequested.test(+EGroupFields::Kind)) {
                    jsonGroup.SetKind(group->Kind);
                }
                if (FieldsAvailable.test(+EGroupFields::MediaType) && FieldsRequested.test(+EGroupFields::MediaType)) {
                    jsonGroup.SetMediaType(group->MediaType);
                }
                if (FieldsAvailable.test(+EGroupFields::Erasure) && FieldsRequested.test(+EGroupFields::Erasure)) {
                    jsonGroup.SetErasureSpecies(group->Erasure);
                }
                if (FieldsAvailable.test(+EGroupFields::AllocationUnits) && FieldsRequested.test(+EGroupFields::AllocationUnits)) {
                    if (group->AllocationUnits) {
                        jsonGroup.SetAllocationUnits(group->AllocationUnits.value());
                    }
                }
                if (FieldsAvailable.test(+EGroupFields::State) && FieldsRequested.test(+EGroupFields::State)) {
                    jsonGroup.SetState(group->State);
                    if (!group->StateInfo.GetStatus().empty()) {
                        jsonGroup.MutableStateInfo()->CopyFrom(group->StateInfo);
                    }
                    if (group->GroupGeneration) {
                        jsonGroup.SetGroupGeneration(group->GroupGeneration);
                    }
                    if (group->Overall != NKikimrViewer::Grey) {
                        jsonGroup.SetOverall(group->Overall);
                    }
                }
                if (FieldsAvailable.test(+EGroupFields::MissingDisks) && FieldsRequested.test(+EGroupFields::MissingDisks)) {
                    jsonGroup.SetMissingDisks(group->MissingDisks);
                }
                if (FieldsAvailable.test(+EGroupFields::Used) && FieldsRequested.test(+EGroupFields::Used)) {
                    jsonGroup.SetUsed(group->Used);
                }
                if (FieldsAvailable.test(+EGroupFields::Limit) && FieldsRequested.test(+EGroupFields::Limit)) {
                    jsonGroup.SetLimit(group->Limit);
                }
                if (FieldsAvailable.test(+EGroupFields::Read) && FieldsRequested.test(+EGroupFields::Read)) {
                    jsonGroup.SetRead(group->Read);
                }
                if (FieldsAvailable.test(+EGroupFields::Write) && FieldsRequested.test(+EGroupFields::Write)) {
                    jsonGroup.SetWrite(group->Write);
                }
                if (FieldsAvailable.test(+EGroupFields::Usage) && FieldsRequested.test(+EGroupFields::Usage)) {
                    jsonGroup.SetUsage(group->Usage);
                }
                if (FieldsAvailable.test(+EGroupFields::Available) && FieldsRequested.test(+EGroupFields::Available)) {
                    jsonGroup.SetAvailable(group->Available);
                }
                if (FieldsAvailable.test(+EGroupFields::DiskSpaceUsage) && FieldsRequested.test(+EGroupFields::DiskSpaceUsage)) {
                    jsonGroup.SetDiskSpaceUsage(group->DiskSpaceUsage);
                }
                if (FieldsAvailable.test(+EGroupFields::Latency) && FieldsRequested.test(+EGroupFields::Latency)) {
                    jsonGroup.SetLatencyPutTabletLog(group->PutTabletLogLatency);
                    jsonGroup.SetLatencyPutUserData(group->PutUserDataLatency);
                    jsonGroup.SetLatencyGetFast(group->GetFastLatency);
                }
                if (FieldsAvailable.test(+EGroupFields::PileName) && FieldsRequested.test(+EGroupFields::PileName)) {
                    jsonGroup.SetPileName(group->PileName);
                }
                if (showBridgeSync && group->BscInfo) {
                    const auto& info = *group->BscInfo;
                    const auto peers = BridgeGroups.find(group->GetBridgeGroupId());
                    if (FieldsRequested.test(+EGroupFields::BridgeMode)) {
                        jsonGroup.SetBridgeMode(group->IsBridgeGroup(peers != BridgeGroups.end()));
                    }
                    if (FieldsRequested.test(+EGroupFields::BridgeGroups) && peers != BridgeGroups.end()) {
                        for (const TGroup* peer : peers->second) {
                            if (peer->GroupId != group->GroupId) {
                                auto& link = *jsonGroup.AddBridgeGroups();
                                link.SetGroupId(::ToString(peer->GroupId));
                                link.SetPileName(peer->PileName);
                                if (peer->BscInfo->HasBridgeSyncStatus()) {
                                    link.SetBridgeSyncStatus(peer->BscInfo->GetBridgeSyncStatus());
                                }
                            }
                        }
                    }
                    if (FieldsAvailable.test(+EGroupFields::BridgeSyncStatus) && FieldsRequested.test(+EGroupFields::BridgeSyncStatus) &&
                            info.HasBridgeSyncStatus()) {
                        jsonGroup.SetBridgeSyncStatus(info.GetBridgeSyncStatus());
                    }
                    if (FieldsAvailable.test(+EGroupFields::BridgeSyncStage) && FieldsRequested.test(+EGroupFields::BridgeSyncStage) &&
                            info.HasBridgeSyncStage()) {
                        jsonGroup.SetBridgeSyncStage(info.GetBridgeSyncStage());
                    }
                    if (FieldsAvailable.test(+EGroupFields::BridgeSyncLastError) && FieldsRequested.test(+EGroupFields::BridgeSyncLastError) &&
                            !info.GetBridgeSyncLastError().empty()) {
                        jsonGroup.SetBridgeSyncLastError(info.GetBridgeSyncLastError());
                    }
                    if (FieldsAvailable.test(+EGroupFields::BridgeSyncLastProgressTimestamp) && FieldsRequested.test(+EGroupFields::BridgeSyncLastProgressTimestamp) &&
                            info.HasBridgeSyncLastProgressTimestamp()) {
                        jsonGroup.SetBridgeSyncLastProgressTimestamp(info.GetBridgeSyncLastProgressTimestamp());
                    }
                    if (FieldsAvailable.test(+EGroupFields::BridgeSyncCopyBytesPerSecond) && FieldsRequested.test(+EGroupFields::BridgeSyncCopyBytesPerSecond) &&
                            info.HasBridgeSyncCopyBytesPerSecond()) {
                        jsonGroup.SetBridgeSyncCopyBytesPerSecond(info.GetBridgeSyncCopyBytesPerSecond());
                    }
                    if (FieldsAvailable.test(+EGroupFields::BridgeSyncRemainingBytes) && FieldsRequested.test(+EGroupFields::BridgeSyncRemainingBytes) &&
                            info.HasBridgeSyncRemainingBytes()) {
                        jsonGroup.SetBridgeSyncRemainingBytes(info.GetBridgeSyncRemainingBytes());
                    }
                    if (FieldsAvailable.test(+EGroupFields::BridgeSyncRemainingBytesComplete) && FieldsRequested.test(+EGroupFields::BridgeSyncRemainingBytesComplete) &&
                            info.HasBridgeSyncRemainingBytesComplete()) {
                        jsonGroup.SetBridgeSyncRemainingBytesComplete(info.GetBridgeSyncRemainingBytesComplete());
                    }
                    if (FieldsRequested.test(+EGroupFields::BridgeSyncSecondsLeft) &&
                            (info.GetBridgeSyncStatus() == NKikimrBridge::SYNCING || info.GetBridgeSyncStatus() == NKikimrBridge::PENDING) &&
                            info.HasBridgeSyncRemainingBytes() &&
                            info.GetBridgeSyncRemainingBytesComplete() && info.GetBridgeSyncCopyBytesPerSecond()) {
                        jsonGroup.SetBridgeSyncSecondsLeft(info.GetBridgeSyncRemainingBytes() / info.GetBridgeSyncCopyBytesPerSecond());
                    }
                    if (FieldsAvailable.test(+EGroupFields::BridgeSyncRunning) && FieldsRequested.test(+EGroupFields::BridgeSyncRunning) &&
                            info.HasBridgeSyncRunning()) {
                        jsonGroup.SetBridgeSyncRunning(info.GetBridgeSyncRunning());
                    }
                    if (FieldsAvailable.test(+EGroupFields::BridgeSyncLastErrorTimestamp) && FieldsRequested.test(+EGroupFields::BridgeSyncLastErrorTimestamp) &&
                            info.HasBridgeSyncLastErrorTimestamp()) {
                        jsonGroup.SetBridgeSyncLastErrorTimestamp(info.GetBridgeSyncLastErrorTimestamp());
                    }
                    if (FieldsAvailable.test(+EGroupFields::BridgeSyncErrorCount) && FieldsRequested.test(+EGroupFields::BridgeSyncErrorCount) &&
                            info.HasBridgeSyncErrorCount()) {
                        jsonGroup.SetBridgeSyncErrorCount(info.GetBridgeSyncErrorCount());
                    }
                }
                if (FieldsAvailable.test(+EGroupFields::MaxPDiskUsage) && FieldsRequested.test(+EGroupFields::MaxPDiskUsage)) {
                    jsonGroup.SetMaxPDiskUsage(group->MaxPDiskUsage);
                }
                if (FieldsAvailable.test(+EGroupFields::MaxVDiskSlotUsage) && FieldsRequested.test(+EGroupFields::MaxVDiskSlotUsage)) {
                    jsonGroup.SetMaxVDiskSlotUsage(group->MaxVDiskSlotUsage);
                }
                if (FieldsAvailable.test(+EGroupFields::MaxNormalizedOccupancy) && FieldsRequested.test(+EGroupFields::MaxNormalizedOccupancy)) {
                    jsonGroup.SetMaxNormalizedOccupancy(group->MaxNormalizedOccupancy);
                }
                if (FieldsAvailable.test(+EGroupFields::MaxVDiskRawUsage) && FieldsRequested.test(+EGroupFields::MaxVDiskRawUsage)) {
                    jsonGroup.SetMaxVDiskRawUsage(group->MaxVDiskRawUsage);
                }
                if (FieldsAvailable.test(+EGroupFields::CapacityAlert) && FieldsRequested.test(+EGroupFields::CapacityAlert)) {
                    jsonGroup.SetCapacityAlert(NKikimrBlobStorage::TPDiskSpaceColor::E_Name(group->CapacityAlert));
                }
                if (FieldsAvailable.test(+EGroupFields::GroupSizeInUnits) && FieldsRequested.test(+EGroupFields::GroupSizeInUnits)) {
                    jsonGroup.SetGroupSizeInUnits(group->GroupSizeInUnits);
                }
            }
        } else {
            for (TGroupGroup& groupGroup : GroupGroups) {
                NKikimrViewer::TStorageGroupGroup& jsonGroupGroup = *json.AddStorageGroupGroups();
                jsonGroupGroup.SetGroupName(groupGroup.Name);
                jsonGroupGroup.SetGroupCount(groupGroup.Groups.size());
                groupGroup.CalcStats();
                if (FieldsAvailable.test(+EGroupFields::Used)) {
                    jsonGroupGroup.SetUsed(groupGroup.Used);
                }
                if (FieldsAvailable.test(+EGroupFields::Limit)) {
                    jsonGroupGroup.SetLimit(groupGroup.Limit);
                }
                if (FieldsAvailable.test(+EGroupFields::Read)) {
                    jsonGroupGroup.SetRead(groupGroup.Read);
                }
                if (FieldsAvailable.test(+EGroupFields::Write)) {
                    jsonGroupGroup.SetWrite(groupGroup.Write);
                }
                if (FieldsAvailable.test(+EGroupFields::Usage)) {
                    jsonGroupGroup.SetUsage(groupGroup.Usage);
                }
                if (FieldsAvailable.test(+EGroupFields::Available)) {
                    jsonGroupGroup.SetAvailable(groupGroup.Available);
                }
                if (FieldsAvailable.test(+EGroupFields::DiskSpaceUsage)) {
                    jsonGroupGroup.SetDiskSpaceUsage(groupGroup.DiskSpaceUsage);
                }
                if (FieldsAvailable.test(+EGroupFields::Latency)) {
                    jsonGroupGroup.SetLatencyPutTabletLog(groupGroup.PutTabletLogLatency);
                    jsonGroupGroup.SetLatencyPutUserData(groupGroup.PutUserDataLatency);
                    jsonGroupGroup.SetLatencyGetFast(groupGroup.GetFastLatency);
                }
            }
        }
        AddEvent("RenderingResult");
        TBase::ReplyAndPassAway(GetHTTPOKJSON(json));
    }

    static YAML::Node GetSwagger() {
        YAML::Node node = YAML::Load(R"___(
            get:
                tags:
                  - storage
                summary: Gets information about storage and groups.
                description: >
                    It can get groups of storage groups or all storage groups.
                    It's always better to get groups of storage groups first, then get all storage groups in a group.
                    To get list of groups of storage groups we call it with `group` parameter first,
                    then we call it with `filter_group` and `filter_group_by` parameters to get content of a group.
                    For example, to get groups of storage groups we call it with `group=State` parameter,
                    then we call it with `filter_group_by=State` and `filter_group=ok` parameters.
                parameters:
                  - name: database
                    in: query
                    description: database name
                    required: false
                    type: string
                  - name: pool
                    in: query
                    description: storage pool name
                    required: false
                    type: string
                  - name: node_id
                    in: query
                    description: node id
                    required: false
                    type: integer
                  - name: pdisk_id
                    in: query
                    description: pdisk id
                    required: false
                    type: integer
                  - name: group_id
                    in: query
                    description: group id
                    required: false
                    type: integer
                  - name: filter
                    description: filter to search for in group ids and pool names
                    required: false
                    type: string
                  - name: sort
                    in: query
                    description: >
                        sort storage groups by:
                          * `PoolName`
                          * `Kind`
                          * `MediaType`
                          * `Erasure`
                          * `MissingDisks`
                          * `State`
                          * `StateInfo` (alias for `State`)
                          * `BridgeMode` (ordinary groups first, or bridge groups first with `-BridgeMode`)
                          * `BridgeSyncStatus`
                          * `Usage`
                          * `GroupId`
                          * `Used`
                          * `Limit`
                          * `Usage`
                          * `Available`
                          * `DiskSpaceUsage`
                          * `Encryption`
                          * `AllocationUnits`
                          * `Read`
                          * `Write`
                          * `Latency`
                          * `MaxPDiskUsage`
                          * `MaxVDiskSlotUsage `
                          * `MaxNormalizedOccupancy`
                          * `MaxVDiskRawUsage`
                          * `GroupSizeInUnits`
                    required: false
                    type: string
                  - name: group
                    in: query
                    description: >
                        returns groups of storage groups with number of storage groups in every group.
                        grouping by:
                          * `GroupId`
                          * `Erasure`
                          * `Usage`
                          * `DiskSpaceUsage`
                          * `PoolName`
                          * `Kind`
                          * `Encryption`
                          * `MediaType`
                          * `MissingDisks`
                          * `State`
                          * `StateInfo` (alias for `State`)
                          * `BridgeSyncStatus`
                          * `Latency`
                          * `CapacityAlert`
                    required: false
                    type: string
                  - name: filter_group_by
                    in: query
                    description: >
                        returns conent of a group of storage groups, expects to have filter_group parameter.
                        grouping by:
                          * `GroupId`
                          * `Erasure`
                          * `Usage`
                          * `DiskSpaceUsage`
                          * `PoolName`
                          * `Kind`
                          * `Encryption`
                          * `MediaType`
                          * `MissingDisks`
                          * `State`
                          * `StateInfo` (alias for `State`)
                          * `BridgeSyncStatus`
                          * `Latency`
                          * `CapacityAlert`
                    required: false
                    type: string
                  - name: filter_group
                    in: query
                    description: name of a group of storage groups, used for filter_group_by
                    required: false
                    type: string
                  - name: fields_required
                    in: query
                    description: >
                        list of fields required in response (the more - the heavier could be request).
                        When absent or empty, bridge fields are returned along with GroupId.
                        An explicit list selects bridge fields individually; `all` requests every available field.
                        Supported fields:
                          * `GroupId` (always required)
                          * `PoolName`
                          * `Kind`
                          * `MediaType`
                          * `Erasure`
                          * `MissingDisks`
                          * `State` (also returns structured `StateInfo`)
                          * `StateInfo` (alias for `State`)
                          * `BridgeMode`
                          * `BridgeGroups`
                          * `BridgeSyncStatus`
                          * `BridgeSyncStage`
                          * `BridgeSyncLastError`
                          * `BridgeSyncLastProgressTimestamp`
                          * `BridgeSyncCopyBytesPerSecond`
                          * `BridgeSyncRemainingBytes`
                          * `BridgeSyncRemainingBytesComplete`
                          * `BridgeSyncSecondsLeft`
                          * `BridgeSyncRunning`
                          * `BridgeSyncLastErrorTimestamp`
                          * `BridgeSyncErrorCount`
                          * `Usage`
                          * `Used`
                          * `Limit`
                          * `Usage`
                          * `Available`
                          * `DiskSpaceUsage`
                          * `Encryption`
                          * `AllocationUnits`
                          * `Read`
                          * `Write`
                          * `PDisk`
                          * `VDisk`
                          * `Latency`
                          * `MaxPDiskUsage`
                          * `MaxVDiskSlotUsage`
                          * `MaxNormalizedOccupancy`
                          * `MaxVDiskRawUsage`
                          * `CapacityAlert`
                          * `GroupSizeInUnits`
                    required: false
                    type: string
                  - name: offset
                    in: query
                    description: skip N nodes, used together with limit to implement paging
                    required: false
                    type: integer
                  - name: limit
                    in: query
                    description: limit result to N nodes, used together with offset to implement paging
                    required: false
                    type: integer
                  - name: timeout
                    in: query
                    description: timeout in ms
                    required: false
                    type: integer
                responses:
                    200:
                        description: OK
                        content:
                            application/json:
                                schema:
                                    type: object
                                    description: format depends on schema parameter
                    400:
                        description: Bad Request
                    403:
                        description: Forbidden
                    504:
                        description: Gateway Timeout
                )___");
        YAML::Node schema(node["get"]["responses"]["200"]["content"]["application/json"]["schema"]);
        schema = TProtoToYaml::ProtoToYamlSchema<NKikimrViewer::TStorageGroupsInfo>();
        YAML::Node properties(schema["properties"]);
        properties["Version"]["description"] = "response version (version of the handler)";
        properties["TotalGroups"]["description"] = "total groups found";
        properties["FoundGroups"]["description"] = "number of groups matched the filter";
        properties["NeedFilter"]["description"] = "true if filter couldn't be applied";
        properties["NeedGroup"]["description"] = "true if group by couldn't be applied";
        properties["NeedSort"]["description"] = "true if sort couldn't be applied";
        properties["NeedLimit"]["description"] = "true if limit couldn't be applied";
        properties["Problems"]["description"] = "list of problems collecting the data";
        YAML::Node storageGroupProperties(properties["StorageGroups"]["items"]["properties"]);
        YAML::Node stateInfo(storageGroupProperties["StateInfo"]);
        stateInfo["description"] =
            "Structured group state. Can be omitted even when State is present if CalcState cannot determine a known status.";
        stateInfo["properties"]["Status"]["description"] = "one of: ok, starting, replicating, degraded, dead";
        YAML::Node count(stateInfo["properties"]["Count"]);
        count["description"] =
            "Number after the colon in State, with explicit units: Disks.Value for none/block-4-2/block-8-2, "
            "FailRealms.Value for mirror-3-dc. Exactly one count kind is present. Omitted for ok.";
        count["properties"].remove("Kind"); // protobuf oneof name is not a JSON property
        for (const char* kind : {"Disks", "FailRealms"}) {
            YAML::Node alternative;
            alternative["required"].push_back(kind);
            count["oneOf"].push_back(alternative);
        }
        count["properties"]["Disks"]["properties"]["Value"]["description"] =
            "Number of missing or not-ready disks for none/block-4-2/block-8-2.";
        count["properties"]["FailRealms"]["properties"]["Value"]["description"] =
            "Number of affected fail realms for mirror-3-dc. "
            "Only disks with a known non-READY status contribute; disks without status data are excluded.";
        stateInfo["properties"]["FailedDomainsPerRealm"]["description"] =
            "For mirror-3-dc, non-zero failed-domain counts per affected fail realm, sorted in descending order. "
            "Only disks with a known non-READY status contribute; disks without status data are excluded, "
            "so the sum can differ from MissingDisks. "
            "Matches the values in parentheses in State. Omitted for other erasure schemes and ok.";
        storageGroupProperties["State"]["description"] =
            "could be one of: \n"
            " * `ok` - group is okay\n"
            " * `starting:n` - group is okay, but n disks are starting\n"
            " * `replicating:n` - group is okay, all disks are available, but n disks are replicating\n"
            " * `degraded:n(m, m...)` - group is okay, but n data centers / racks are not available (with m devices)\n"
            " * `dead:n` - group is not okay, n data centers / racks are not available\n"
            "When a known state cannot be determined, the legacy value can be `:0()` "
            "(mirror-3-dc with missing disk status data), or State can be omitted.";
        storageGroupProperties["Kind"]["description"] = "kind of the disks in this group (specified by the user)";
        storageGroupProperties["MediaType"]["description"] = "actual physical media type of the disks in this group";
        storageGroupProperties["MissingDisks"]["description"] = "number of disks missing";
        storageGroupProperties["AllocationUnits"]["description"] = "number of tablet channels on the group";
        storageGroupProperties["DiskSpace"]["description"] = "disk space status";
        storageGroupProperties["Used"]["description"] = "number of bytes allocated on storage in this group";
        storageGroupProperties["Limit"]["description"] = "number of total bytes (including available) on storage for this group";
        storageGroupProperties["Available"]["description"] = "number of bytes available on storage for this group";
        storageGroupProperties["Usage"]["description"] = "logical usage (in percent) of group space";
        storageGroupProperties["DiskSpaceUsage"]["description"] = "physical usage (in percent) of physical disk space (worst disk)";
        storageGroupProperties["MaxPDiskUsage"]["description"] = "max PDisk.PDiskUsage across PDisks hosting VDisks of this group";
        storageGroupProperties["MaxVDiskSlotUsage"]["description"] = "max VDisk.VDiskSlotUsage across VDisks in this group";
        storageGroupProperties["MaxNormalizedOccupancy"]["description"] = "max VDisk.NormalizedOccupancy across VDisks in this group";
        storageGroupProperties["MaxVDiskRawUsage"]["description"] = "max VDisk.RawUsage across VDisks in this group";
        storageGroupProperties["CapacityAlert"]["description"] = "worst VDisk.CapacityAlert in this group";
        storageGroupProperties["BridgeSyncStatus"]["description"] =
            "Bridge synchronization status from BSC: NOT_REQUIRED, SYNCED, SYNCING, UNKNOWN or PENDING. "
            "Omitted when unavailable. Groups without an observed status use UNKNOWN for grouping and sorting.";
        storageGroupProperties["BridgeMode"]["description"] =
            "Whether the group belongs to a bridge group. If the logical group's pool is ordinary and only one physical part "
            "remains, both IDs report false, even when the part belongs to another pool. Omitted without BSC data.";
        storageGroupProperties["BridgeGroups"]["description"] =
            "Other physical parts of the same logical group, with GroupId, PileName and the observed BridgeSyncStatus when available. "
            "Includes peers outside the current filter or page. A proxy in an ordinary pool still links to its retained part. "
            "Omitted when empty or unavailable.";
        storageGroupProperties["BridgeSyncStage"]["description"] =
            "Bridge synchronization stage as reported by the storage controller. Omitted when unavailable.";
        storageGroupProperties["BridgeSyncLastError"]["description"] =
            "Last synchronization error reported by the storage controller. Omitted when no error text is available.";
        storageGroupProperties["BridgeSyncLastProgressTimestamp"]["description"] =
            "Unix microseconds when BSC last confirmed scan/data progress or a committed stage advance in this synchronization round. "
            "Omitted until progress is observed after a BSC restart. Unchanged reports do not advance this timestamp.";
        storageGroupProperties["BridgeSyncCopyBytesPerSecond"]["description"] =
            "Average copy rate over the last minute, in blob bytes per second.";
        storageGroupProperties["BridgeSyncRemainingBytes"]["description"] =
            "Blob bytes left to copy. A lower bound while BridgeSyncRemainingBytesComplete is false. Omitted when unavailable.";
        storageGroupProperties["BridgeSyncRemainingBytesComplete"]["description"] =
            "The remaining-byte estimate is based on a full scan of the current or preceding stage.";
        storageGroupProperties["BridgeSyncSecondsLeft"]["description"] =
            "Estimated seconds left at the current copy rate. Requires a complete remaining-byte estimate and a positive rate.";
        storageGroupProperties["BridgeSyncRunning"]["description"] =
            "BSC currently has an assigned syncer for this physical group. Omitted when unavailable.";
        storageGroupProperties["BridgeSyncLastErrorTimestamp"]["description"] =
            "BSC observation time of the latest reported failed synchronization attempt on the current stage, in Unix microseconds. "
            "The failure may be retryable and its timestamp may precede the latest progress.";
        storageGroupProperties["BridgeSyncErrorCount"]["description"] =
            "Number of reported synchronization failures on the current stage.";
        return node;
    }
};

}
