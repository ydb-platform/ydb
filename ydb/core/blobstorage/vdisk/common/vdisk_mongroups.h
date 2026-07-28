#pragma once

#include "defs.h"
#include "vdisk_counter_groups.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/protos/blobstorage_base.pb.h>
#include <ydb/core/protos/blobstorage_disk_color.pb.h>
#include <ydb/core/protos/node_whiteboard.pb.h>
#include <ydb/core/protos/whiteboard_disk_states.pb.h>

namespace NKikimr {
    namespace NMonGroup {
        class TBase {
        public:
            TBase(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters,
                  const TString& name,
                  const TString& value)
                : GroupCounters(counters->GetSubgroup(name, value))
            {}

            TBase(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters)
                : GroupCounters(counters)
            {}

            TIntrusivePtr<::NMonitoring::TDynamicCounters> GetGroup() const { return GroupCounters; }

        protected:
            TBase(const TCounterGroups& counters, const TString& name, const TString& value)
                : TBase(counters.GetSubgroup(name, value))
            {}

            TBase(const TCounterGroups& counters)
                : GroupCounters(counters.Regular)
                , ExtendedGroupCounters(counters.Extended)
            {}

            NMonitoring::TDynamicCounterPtr GroupCounters;
            NMonitoring::TDynamicCounterPtr ExtendedGroupCounters;
        };

        bool IsExtendedVDiskCounters();
        NMonitoring::TCountableBase::EVisibility GetVDiskCounterVisibility();

#define COUNTER_DEF(name)                                                                   \
protected:                                                                                  \
    ::NMonitoring::TDynamicCounters::TCounterPtr name##_;                                     \
public:                                                                                     \
    NMonitoring::TDeprecatedCounter &name() { return *name##_; }                            \
    const NMonitoring::TDeprecatedCounter &name() const { return *name##_; }                \
    const ::NMonitoring::TDynamicCounters::TCounterPtr &name##Ptr() const { return name##_; }

#define COUNTER_INIT(name, derivative)                                                      \
    name##_ = GroupCounters->GetCounter(#name, derivative)

#define COUNTER_INIT_PRIVATE(name, derivative)                                              \
    name##_ = GroupCounters->GetCounter(#name, derivative,                                  \
        NMonitoring::TCountableBase::EVisibility::Private)

#define COUNTER_INIT_IF_EXTENDED(name, derivative)                                          \
    name##_ = ExtendedGroupCounters->GetCounter(#name, derivative,                          \
        GetVDiskCounterVisibility())

// COUNTER_DEF with COUNTER_INIT_IF_EXTENDED visibility that registers the counter on its first access, so a VDisk that
// never writes it exports nothing. The accessor is not thread-safe: use it for counters of a single actor.
#define COUNTER_DEF_LAZY_IF_EXTENDED(name, derivative)                                      \
protected:                                                                                  \
    ::NMonitoring::TDynamicCounters::TCounterPtr name##_;                                   \
public:                                                                                     \
    NMonitoring::TDeprecatedCounter &name() {                                               \
        if (!name##_) {                                                                     \
            COUNTER_INIT_IF_EXTENDED(name, derivative);                                     \
        }                                                                                   \
        return *name##_;                                                                    \
    }

#define GROUP_CONSTRUCTOR_IMPL(group, countersType, roots)                                  \
    group(const countersType& counters, const TString& name, const TString& value)          \
    : TBase(roots, name, value) {                                                           \
        InitCounters();                                                                     \
    }                                                                                       \
    group(const countersType& counters)                                                     \
    : TBase(roots) {                                                                        \
        InitCounters();                                                                     \
    }                                                                                       \
    void InitCounters()

#define GROUP_CONSTRUCTOR(group) GROUP_CONSTRUCTOR_IMPL(group, NMonitoring::TDynamicCounterPtr, counters)
#define GROUP_CONSTRUCTOR_WITH_EXTENDED(group) GROUP_CONSTRUCTOR_IMPL(group, TCounterGroups, counters)
#define GROUP_CONSTRUCTOR_EXTENDED_ONLY(group) GROUP_CONSTRUCTOR_IMPL(group, TCounterGroups, counters.ExtendedOnly())


        ///////////////////////////////////////////////////////////////////////////////////
        // TLsmCompactionRankGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TLsmCompactionRankGroup : public TBase {
        public:
            // Gauges are expressed in percent: a rank of 1.0 is reported as 100.
            static constexpr ui64 RankScale = 100;

            GROUP_CONSTRUCTOR(TLsmCompactionRankGroup)
            {
                COUNTER_INIT(Rank0, false);
                COUNTER_INIT(Rank1_16, false);
                Rank17Plus_ = GroupCounters->GetCounter("Rank17_", false);
            }

            COUNTER_DEF(Rank0);
            COUNTER_DEF(Rank1_16);
            COUNTER_DEF(Rank17Plus);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TLsmHullGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TLsmHullGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TLsmHullGroup)
            {
                COUNTER_INIT(LsmCompactionBytesRead, true);
                COUNTER_INIT(LsmCompactionBytesWritten, true);
                COUNTER_INIT(LsmCompactionReadRequests, true);
                COUNTER_INIT(LsmCompactionWriteRequests, true);
                COUNTER_INIT(LsmHugeBytesWritten, true);
                COUNTER_INIT(LsmLogBytesWritten, true);
                COUNTER_INIT(LsmCompactionWaitingTimeSeconds, false);
                COUNTER_INIT(LsmCompactionWorkingTimeSeconds, false);
            }

            COUNTER_DEF(LsmCompactionBytesRead)
            COUNTER_DEF(LsmCompactionBytesWritten)
            COUNTER_DEF(LsmCompactionReadRequests)
            COUNTER_DEF(LsmCompactionWriteRequests)
            COUNTER_DEF(LsmHugeBytesWritten)
            COUNTER_DEF(LsmLogBytesWritten)
            COUNTER_DEF(LsmCompactionWaitingTimeSeconds)
            COUNTER_DEF(LsmCompactionWorkingTimeSeconds)
        };


        ///////////////////////////////////////////////////////////////////////////////////
        // TLsmHullSpaceGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TLsmHullSpaceGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TLsmHullSpaceGroup)
            {
                COUNTER_INIT(DskSpaceCurIndex, false);
                COUNTER_INIT(DskSpaceCurInplacedData, false);
                COUNTER_INIT(DskSpaceCurHugeData, false);
                COUNTER_INIT(DskSpaceCompIndex, false);
                COUNTER_INIT(DskSpaceCompInplacedData, false);
                COUNTER_INIT(DskSpaceCompHugeData, false);
            }

            COUNTER_DEF(DskSpaceCurIndex);
            COUNTER_DEF(DskSpaceCurInplacedData);
            COUNTER_DEF(DskSpaceCurHugeData);
            COUNTER_DEF(DskSpaceCompIndex);
            COUNTER_DEF(DskSpaceCompInplacedData);
            COUNTER_DEF(DskSpaceCompHugeData);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TSkeletonOverloadGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TSkeletonOverloadGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR_WITH_EXTENDED(TSkeletonOverloadGroup)
            {
                COUNTER_INIT_IF_EXTENDED(EmergencyMovedPatchQueueItems, false);
                COUNTER_INIT_IF_EXTENDED(EmergencyPatchStartQueueItems, false);
                COUNTER_INIT_IF_EXTENDED(EmergencyPutQueueItems, false);
                COUNTER_INIT_IF_EXTENDED(EmergencyMultiPutQueueItems, false);

                COUNTER_INIT_IF_EXTENDED(EmergencyMovedPatchQueueBytes, false);
                COUNTER_INIT_IF_EXTENDED(EmergencyPatchStartQueueBytes, false);
                COUNTER_INIT_IF_EXTENDED(EmergencyPutQueueBytes, false);
                COUNTER_INIT_IF_EXTENDED(EmergencyMultiPutQueueBytes, false);

                COUNTER_INIT(FreshSatisfactionRankPercent, false);
                COUNTER_INIT(LevelSatisfactionRankPercent, false);

                COUNTER_INIT(ThrottlingCurrentSpeedLimit, false);
                COUNTER_INIT(ThrottlingIsActive, false);
                // The other Throttling* register on the first UpdateState, which runs only with EnableVDiskThrottling.
            }

            COUNTER_DEF(EmergencyMovedPatchQueueItems);
            COUNTER_DEF(EmergencyPatchStartQueueItems);
            COUNTER_DEF(EmergencyPutQueueItems);
            COUNTER_DEF(EmergencyMultiPutQueueItems);

            COUNTER_DEF(EmergencyMovedPatchQueueBytes);
            COUNTER_DEF(EmergencyPatchStartQueueBytes);
            COUNTER_DEF(EmergencyPutQueueBytes);
            COUNTER_DEF(EmergencyMultiPutQueueBytes);

            COUNTER_DEF(FreshSatisfactionRankPercent);
            COUNTER_DEF(LevelSatisfactionRankPercent);

            COUNTER_DEF(ThrottlingCurrentSpeedLimit);
            COUNTER_DEF(ThrottlingIsActive);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingDryRun, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingLevel0SstCount, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingMinLevel0SstCount, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingMaxLevel0SstCount, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingInplacedSize, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingMinInplacedSizeHDD, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingMaxInplacedSizeHDD, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingMinInplacedSizeSSD, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingMaxInplacedSizeSSD, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingOccupancyPerMille, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingMinOccupancyPerMille, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingMaxOccupancyPerMille, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingLogChunkCount, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingMinLogChunkCount, false);
            COUNTER_DEF_LAZY_IF_EXTENDED(ThrottlingMaxLogChunkCount, false);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TDskOutOfSpaceGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TDskOutOfSpaceGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR_WITH_EXTENDED(TDskOutOfSpaceGroup)
            {
                COUNTER_INIT(DskOutOfSpace, false);
                COUNTER_INIT(DskTotalBytes, false);
                COUNTER_INIT(DskFreeBytes, false);
                COUNTER_INIT(DskUsedBytes, false);
                COUNTER_INIT(HugeUsedChunks, false);
                COUNTER_INIT(HugeCanBeFreedChunks, false);
                COUNTER_INIT_IF_EXTENDED(HugeLockedChunks, false);
                COUNTER_INIT(NormalizedOccupancyPerMille, false);
                COUNTER_INIT(VDiskSlotUsagePerMille, false);
                COUNTER_INIT(VDiskRawUsagePerMille, false);
            }

            COUNTER_DEF(DskOutOfSpace);
            COUNTER_DEF(DskTotalBytes);        // total bytes available on PDisk for this VDisk
            COUNTER_DEF(DskFreeBytes);         // free bytes available on PDisk for this VDisk
            COUNTER_DEF(DskUsedBytes);         // bytes used by this VDisk on PDisk
            // huge heap chunks
            COUNTER_DEF(HugeUsedChunks);       // chunks used by huge heap
            COUNTER_DEF(HugeCanBeFreedChunks); // number of chunks that can be freed after defragmentation
            COUNTER_DEF(HugeLockedChunks);
            COUNTER_DEF(NormalizedOccupancyPerMille);
            COUNTER_DEF(VDiskSlotUsagePerMille);
            COUNTER_DEF(VDiskRawUsagePerMille);

            // One-hot CapacityAlert<Color>: the entered color registers on first entry, the other existing colors drop to 0.
            // A donor and its acceptor on one PDisk may share these counters, so the state lives in the counters.
            void CapacityAlert(NKikimrBlobStorage::TPDiskSpaceColor::E color) {
                for (const auto& [c, name] : CapacityAlertColors) {
                    if (c == color) {
                        *GroupCounters->GetCounter(name, false) = 1;
                    } else if (const auto gauge = GroupCounters->FindCounter(name)) {
                        *gauge = 0;
                    }
                }
            }

        private:
            static constexpr std::pair<NKikimrBlobStorage::TPDiskSpaceColor::E, const char*> CapacityAlertColors[] = {
                {NKikimrBlobStorage::TPDiskSpaceColor::GREEN, "CapacityAlertGreen"},
                {NKikimrBlobStorage::TPDiskSpaceColor::CYAN, "CapacityAlertCyan"},
                {NKikimrBlobStorage::TPDiskSpaceColor::LIGHT_YELLOW, "CapacityAlertLightYellow"},
                {NKikimrBlobStorage::TPDiskSpaceColor::YELLOW, "CapacityAlertYellow"},
                {NKikimrBlobStorage::TPDiskSpaceColor::LIGHT_ORANGE, "CapacityAlertLightOrange"},
                {NKikimrBlobStorage::TPDiskSpaceColor::PRE_ORANGE, "CapacityAlertPreOrange"},
                {NKikimrBlobStorage::TPDiskSpaceColor::ORANGE, "CapacityAlertOrange"},
                {NKikimrBlobStorage::TPDiskSpaceColor::RED, "CapacityAlertRed"},
                {NKikimrBlobStorage::TPDiskSpaceColor::BLACK, "CapacityAlertBlack"},
            };
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TSyncerGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TSyncerGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR_WITH_EXTENDED(TSyncerGroup)
            {
                COUNTER_INIT_IF_EXTENDED(SyncerVSyncMessagesSent, true);
                COUNTER_INIT_IF_EXTENDED(SyncerVSyncBytesSent, true);
                COUNTER_INIT_IF_EXTENDED(SyncerVSyncBytesReceived, true);
                COUNTER_INIT_IF_EXTENDED(SyncerVSyncFullMessagesSent, true);
                COUNTER_INIT_IF_EXTENDED(SyncerVSyncFullBytesSent, true);
                COUNTER_INIT_IF_EXTENDED(SyncerVSyncFullBytesReceived, true);
                COUNTER_INIT(SyncerUnsyncedDisks, false);
                COUNTER_INIT_IF_EXTENDED(SyncerLoggerRecords, true);
                COUNTER_INIT_IF_EXTENDED(SyncerLoggedBytes, true);
            }

            COUNTER_DEF(SyncerVSyncMessagesSent);
            COUNTER_DEF(SyncerVSyncBytesSent);
            COUNTER_DEF(SyncerVSyncBytesReceived);
            COUNTER_DEF(SyncerVSyncFullMessagesSent);
            COUNTER_DEF(SyncerVSyncFullBytesSent);
            COUNTER_DEF(SyncerVSyncFullBytesReceived);
            COUNTER_DEF(SyncerUnsyncedDisks);
            COUNTER_DEF(SyncerLoggerRecords);
            COUNTER_DEF(SyncerLoggedBytes);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TReplGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TReplGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR_WITH_EXTENDED(TReplGroup)
            {
                COUNTER_INIT_IF_EXTENDED(ReplRecoveryGroupTypeErrors, true);
                COUNTER_INIT_IF_EXTENDED(ReplBlobsRecovered, true);
                COUNTER_INIT_IF_EXTENDED(ReplBlobBytesRecovered, true);
                COUNTER_INIT_IF_EXTENDED(ReplHugeBlobsRecovered, true);
                COUNTER_INIT_IF_EXTENDED(ReplHugeBlobBytesRecovered, true);
                COUNTER_INIT_IF_EXTENDED(ReplChunksWritten, true);
                COUNTER_INIT(ReplUnreplicatedVDisks, false);
                COUNTER_INIT_IF_EXTENDED(ReplVGetBytesReceived, true);
                COUNTER_INIT(ReplPhantomLikeDiscovered, false);
                COUNTER_INIT(ReplPhantomLikeRecovered, false);
                COUNTER_INIT(ReplPhantomLikeUnrecovered, false);
                COUNTER_INIT_IF_EXTENDED(ReplPhantomLikeDropped, false);
                COUNTER_INIT_IF_EXTENDED(ReplWorkUnitsDone, false);
                COUNTER_INIT_IF_EXTENDED(ReplWorkUnitsRemaining, false);
                COUNTER_INIT(ReplItemsDone, false);
                COUNTER_INIT(ReplItemsRemaining, false);
                COUNTER_INIT(ReplUnreplicatedPhantoms, false);
                COUNTER_INIT(ReplUnreplicatedNonPhantoms, false);
                COUNTER_INIT_IF_EXTENDED(ReplSecondsRemaining, false);
                COUNTER_INIT(ReplTotalBlobsWithProblems, false);
                COUNTER_INIT_IF_EXTENDED(ReplPhantomBlobsWithProblems, false);
                COUNTER_INIT(ReplMadeNoProgress, false);
                COUNTER_INIT_IF_EXTENDED(ReplPDiskWriteThrottledMicroseconds, false);
                COUNTER_INIT_IF_EXTENDED(ReplNodeRequestThrottledMicroseconds, false);
                COUNTER_INIT_IF_EXTENDED(ReplNodeResponseThrottledMicroseconds, false);
                COUNTER_INIT_IF_EXTENDED(ReplPDiskReadThrottledMicroseconds, false);
                COUNTER_INIT(ReplIsHoldingToken, false);
                COUNTER_INIT(ReplIsWaitingForToken, false);
                COUNTER_INIT(ReplTokenPriority, false);
                COUNTER_INIT(ReplTokenPreemptions, true);
                COUNTER_INIT(ReplTokenGrants, true);
            }

            COUNTER_DEF(SyncerVSyncMessagesSent);
            COUNTER_DEF(ReplRecoveryGroupTypeErrors);
            COUNTER_DEF(ReplBlobsRecovered);
            COUNTER_DEF(ReplBlobBytesRecovered);
            COUNTER_DEF(ReplHugeBlobsRecovered);
            COUNTER_DEF(ReplHugeBlobBytesRecovered);
            COUNTER_DEF(ReplChunksWritten);
            COUNTER_DEF(ReplUnreplicatedVDisks);
            COUNTER_DEF(ReplVGetBytesReceived);
            COUNTER_DEF(ReplPhantomLikeDiscovered);
            COUNTER_DEF(ReplPhantomLikeRecovered);
            COUNTER_DEF(ReplPhantomLikeUnrecovered);
            COUNTER_DEF(ReplPhantomLikeDropped);
            COUNTER_DEF(ReplWorkUnitsDone);
            COUNTER_DEF(ReplWorkUnitsRemaining);
            COUNTER_DEF(ReplItemsDone);
            COUNTER_DEF(ReplItemsRemaining);
            COUNTER_DEF(ReplUnreplicatedPhantoms);
            COUNTER_DEF(ReplUnreplicatedNonPhantoms);
            COUNTER_DEF(ReplSecondsRemaining);
            COUNTER_DEF(ReplTotalBlobsWithProblems);
            COUNTER_DEF(ReplPhantomBlobsWithProblems);
            COUNTER_DEF(ReplMadeNoProgress);
            COUNTER_DEF(ReplPDiskWriteThrottledMicroseconds);
            COUNTER_DEF(ReplNodeRequestThrottledMicroseconds);
            COUNTER_DEF(ReplNodeResponseThrottledMicroseconds);
            COUNTER_DEF(ReplPDiskReadThrottledMicroseconds);
            COUNTER_DEF(ReplIsHoldingToken);
            COUNTER_DEF(ReplIsWaitingForToken);
            COUNTER_DEF(ReplTokenPriority);
            COUNTER_DEF(ReplTokenPreemptions);
            COUNTER_DEF(ReplTokenGrants);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TLocalRecoveryGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TLocalRecoveryGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR_WITH_EXTENDED(TLocalRecoveryGroup)
            {
                COUNTER_INIT_PRIVATE(LogoBlobsDbEmpty, false);
                COUNTER_INIT_PRIVATE(BlocksDbEmpty, false);
                COUNTER_INIT_PRIVATE(BarriersDbEmpty, false);
                COUNTER_INIT_IF_EXTENDED(LocalRecovRecsDispatched, true);
                COUNTER_INIT_IF_EXTENDED(LocalRecovBytesDispatched, true);
                COUNTER_INIT_IF_EXTENDED(LocalRecovRecsApplied, true);
                COUNTER_INIT_IF_EXTENDED(LocalRecovBytesApplied, true);
            }

            COUNTER_DEF(LogoBlobsDbEmpty);
            COUNTER_DEF(BlocksDbEmpty);
            COUNTER_DEF(BarriersDbEmpty);
            COUNTER_DEF(LocalRecovRecsDispatched);
            COUNTER_DEF(LocalRecovBytesDispatched);
            COUNTER_DEF(LocalRecovRecsApplied);
            COUNTER_DEF(LocalRecovBytesApplied);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TInterfaceGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TInterfaceGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR_EXTENDED_ONLY(TInterfaceGroup)
            {
                COUNTER_INIT_IF_EXTENDED(PutTotalBytes, true);
                COUNTER_INIT_IF_EXTENDED(GetTotalBytes, true);
            }

            COUNTER_DEF(PutTotalBytes);
            COUNTER_DEF(GetTotalBytes);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TSyncLogIFaceGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TSyncLogIFaceGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR_EXTENDED_ONLY(TSyncLogIFaceGroup)
            {
                COUNTER_INIT_IF_EXTENDED(SyncPutMsgs, true);
                COUNTER_INIT_IF_EXTENDED(SyncPutSstMsgs, true);
                COUNTER_INIT_IF_EXTENDED(SyncReadMsgs, true);
                COUNTER_INIT_IF_EXTENDED(SyncReadResMsgs, true);
                COUNTER_INIT_IF_EXTENDED(LocalSyncMsgs, true);
                COUNTER_INIT_IF_EXTENDED(LocalSyncResMsgs, true);
                COUNTER_INIT_IF_EXTENDED(SyncLogGetSnapshot, true);
                COUNTER_INIT_IF_EXTENDED(SyncLogLocalStatus, true);
            }

            COUNTER_DEF(SyncPutMsgs);
            COUNTER_DEF(SyncPutSstMsgs);
            COUNTER_DEF(SyncReadMsgs);
            COUNTER_DEF(SyncReadResMsgs);
            COUNTER_DEF(LocalSyncMsgs);
            COUNTER_DEF(LocalSyncResMsgs);
            COUNTER_DEF(SyncLogGetSnapshot);
            COUNTER_DEF(SyncLogLocalStatus);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TSyncLogCountersGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TSyncLogCountersGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR_EXTENDED_ONLY(TSyncLogCountersGroup)
            {
                COUNTER_INIT_IF_EXTENDED(VDiskCheckFailed, true);
                COUNTER_INIT_IF_EXTENDED(UnequalGuid, true);
                COUNTER_INIT_IF_EXTENDED(DiskLocked, true);
                COUNTER_INIT_IF_EXTENDED(ReplyError, true);
                COUNTER_INIT_IF_EXTENDED(FullRecovery, true);
                COUNTER_INIT_IF_EXTENDED(NormalSync, true);
                COUNTER_INIT_IF_EXTENDED(ReadsFromDisk, true);
                COUNTER_INIT_IF_EXTENDED(ReadsFromDiskBytes, true);
            }

            // status of read request:
            COUNTER_DEF(VDiskCheckFailed);
            COUNTER_DEF(UnequalGuid);
            COUNTER_DEF(DiskLocked);
            COUNTER_DEF(ReplyError);
            COUNTER_DEF(FullRecovery);
            COUNTER_DEF(NormalSync);
            // additional counters:
            COUNTER_DEF(ReadsFromDisk);
            COUNTER_DEF(ReadsFromDiskBytes);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TVDiskStateGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TVDiskStateGroup: public TBase {
            ::NMonitoring::TDynamicCounters::TCounterPtr CurrentState;

        public:
            GROUP_CONSTRUCTOR_WITH_EXTENDED(TVDiskStateGroup)
            {
                // depracated, only for compatibility
                CurrentState = ExtendedGroupCounters->GetCounter("VDiskState", false, GetVDiskCounterVisibility());
                *CurrentState = NKikimrWhiteboard::Initial;
                COUNTER_INIT_IF_EXTENDED(VDiskLocalRecoveryState, false);
                COUNTER_INIT(HeapAllocatorSizeClass, false);
                COUNTER_INIT(HeapAllocatorStripe, false);
                COUNTER_INIT(FreshLogoBlobIndexSkipList, false);
                COUNTER_INIT(FreshLogoBlobIndexBTree, false);
            }

            // One-hot VDiskState_<State>: the entered state registers on first entry. SkeletonFront, Skeleton and
            // LocalRecovery keep separate groups on the same counters, so the previous state comes from CurrentState.
            void VDiskState(NKikimrWhiteboard::EVDiskState s) {
                const auto prev = VDiskState();
                if (prev != s) {
                    if (const auto gauge = GroupCounters->FindCounter("VDiskState_" + NKikimrWhiteboard::EVDiskState_Name(prev))) {
                        *gauge = 0;
                    }
                }
                *CurrentState = s;
                *GroupCounters->GetCounter("VDiskState_" + NKikimrWhiteboard::EVDiskState_Name(s), false) = 1;
            }

            NKikimrWhiteboard::EVDiskState VDiskState() const {
                return static_cast<NKikimrWhiteboard::EVDiskState>(CurrentState->Val());
            }

            COUNTER_DEF(VDiskLocalRecoveryState);
            COUNTER_DEF(HeapAllocatorSizeClass);
            COUNTER_DEF(HeapAllocatorStripe);
            COUNTER_DEF(FreshLogoBlobIndexSkipList);
            COUNTER_DEF(FreshLogoBlobIndexBTree);

            void SetIndexAndAllocatorModes(bool btree, bool stripe) {
                HeapAllocatorSizeClass() = stripe ? 0 : 1;
                HeapAllocatorStripe() = stripe ? 1 : 0;
                FreshLogoBlobIndexSkipList() = btree ? 0 : 1;
                FreshLogoBlobIndexBTree() = btree ? 1 : 0;
            }

            void ClearIndexAndAllocatorModes() {
                HeapAllocatorSizeClass() = 0;
                HeapAllocatorStripe() = 0;
                FreshLogoBlobIndexSkipList() = 0;
                FreshLogoBlobIndexBTree() = 0;
            }
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TLsmLevelGroup
        ///////////////////////////////////////////////////////////////////////////////////
        struct TLsmLevelStats {
            ui64 SstNum = 0;
            ui64 NumItems = 0;
            ui64 NumItemsInplaced = 0;
            ui64 NumItemsHuge = 0;
            ui64 DataInplaced = 0;
            ui64 DataHuge = 0;

            TLsmLevelStats& operator+=(const TLsmLevelStats& other) {
                SstNum += other.SstNum;
                NumItems += other.NumItems;
                NumItemsInplaced += other.NumItemsInplaced;
                NumItemsHuge += other.NumItemsHuge;
                DataInplaced += other.DataInplaced;
                DataHuge += other.DataHuge;
                return *this;
            }
        };

        class TLsmLevelGroup : public TBase {
        public:
            TLsmLevelGroup(const TCounterGroups& counters,
                    const TString& name, const TString& value, bool extended = false,
                    const TString& counterPrefix = {})
                : TBase(extended ? counters.Extended : counters.Regular, name, value)
            {
                const auto visibility = extended ? GetVDiskCounterVisibility()
                    : NMonitoring::TCountableBase::EVisibility::Public;
                SstNum_ = GroupCounters->GetCounter(counterPrefix + "SstNum", false, visibility);
                NumItems_ = GroupCounters->GetCounter(counterPrefix + "NumItems", false, visibility);
                NumItemsInplaced_ = GroupCounters->GetCounter(counterPrefix + "NumItemsInplaced", false, visibility);
                NumItemsHuge_ = GroupCounters->GetCounter(counterPrefix + "NumItemsHuge", false, visibility);
                DataInplaced_ = GroupCounters->GetCounter(counterPrefix + "DataInplaced", false, visibility);
                DataHuge_ = GroupCounters->GetCounter(counterPrefix + "DataHuge", false, visibility);
            }

            void Set(const TLsmLevelStats& stats) {
                SstNum() = stats.SstNum;
                NumItems() = stats.NumItems;
                NumItemsInplaced() = stats.NumItemsInplaced;
                NumItemsHuge() = stats.NumItemsHuge;
                DataInplaced() = stats.DataInplaced;
                DataHuge() = stats.DataHuge;
            }

            COUNTER_DEF(SstNum);
            COUNTER_DEF(NumItems);
            COUNTER_DEF(NumItemsInplaced);
            COUNTER_DEF(NumItemsHuge);
            COUNTER_DEF(DataInplaced);
            COUNTER_DEF(DataHuge);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TLsmAllLevelsStat
        ///////////////////////////////////////////////////////////////////////////////////
        class TLsmAllLevelsStat {
        public:
            static constexpr ui32 MaxCounterLevels = 24;

            TCounterGroups Group;
            // per-level information
            std::unique_ptr<TLsmLevelGroup> Levels[MaxCounterLevels];
            TLsmLevelGroup SortedLevels;

            TLsmAllLevelsStat(const TCounterGroups& counters)
                : Group(counters.GetSubgroup("subsystem", "levels"))
                , SortedLevels(Group, "level", "sorted", false, "Sorted")
            {
                for (ui32 level = 0; level < MaxCounterLevels; ++level) {
                    Levels[level].reset(new TLsmLevelGroup(Group, "level", Sprintf("%u", level), level != 0));
                }
            }

            void Update(const std::array<TLsmLevelStats, MaxCounterLevels>& levels,
                    const TLsmLevelStats& sorted) {
                for (ui32 level = 0; level < MaxCounterLevels; ++level) {
                    Levels[level]->Set(levels[level]);
                }
                SortedLevels.Set(sorted);
            }
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TVDiskIFaceGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TVDiskIFaceGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR_WITH_EXTENDED(TVDiskIFaceGroup)
            {
                COUNTER_INIT_IF_EXTENDED(MovedPatchMsgs, true);
                COUNTER_INIT_IF_EXTENDED(PatchStartMsgs, true);
                COUNTER_INIT_IF_EXTENDED(PatchDiffMsgs, true);
                COUNTER_INIT_IF_EXTENDED(PatchXorDiffMsgs, true);
                COUNTER_INIT_IF_EXTENDED(PutMsgs, true);
                COUNTER_INIT_IF_EXTENDED(MultiPutMsgs, true);
                COUNTER_INIT_IF_EXTENDED(GetMsgs, true);
                COUNTER_INIT_IF_EXTENDED(BlockMsgs, true);
                COUNTER_INIT_IF_EXTENDED(GetBlockMsgs, true);
                COUNTER_INIT_IF_EXTENDED(BlockAndGetMsgs, true);
                COUNTER_INIT_IF_EXTENDED(GCMsgs, true);
                COUNTER_INIT_IF_EXTENDED(GetBarrierMsgs, true);
                COUNTER_INIT_IF_EXTENDED(SyncFullMsgs, true);
                COUNTER_INIT_IF_EXTENDED(RecoveredHugeBlobMsgs, true);
                COUNTER_INIT_IF_EXTENDED(StatusMsgs, true);
                COUNTER_INIT_IF_EXTENDED(DbStatMsgs, true);
                COUNTER_INIT_IF_EXTENDED(AnubisPutMsgs, true);
                COUNTER_INIT_IF_EXTENDED(OsirisPutMsgs, true);

                COUNTER_INIT_PRIVATE(MovedPatchResMsgs, true);
                COUNTER_INIT_PRIVATE(PatchFoundPartsMsgs, true);
                COUNTER_INIT_PRIVATE(PatchXorDiffResMsgs, true);
                COUNTER_INIT_PRIVATE(PatchResMsgs, true);
                COUNTER_INIT_PRIVATE(PutResMsgs, true);
                COUNTER_INIT_PRIVATE(MultiPutResMsgs, true);
                COUNTER_INIT_PRIVATE(GetResMsgs, true);
                COUNTER_INIT_PRIVATE(BlockResMsgs, true);
                COUNTER_INIT_PRIVATE(GetBlockResMsgs, true);
                COUNTER_INIT_PRIVATE(GCResMsgs, true);
                COUNTER_INIT_PRIVATE(GetBarrierResMsgs, true);
                COUNTER_INIT_PRIVATE(SyncResMsgs, true);
                COUNTER_INIT_PRIVATE(SyncFullResMsgs, true);
                COUNTER_INIT_PRIVATE(RecoveredHugeBlobResMsgs, true);
                COUNTER_INIT_PRIVATE(StatusResMsgs, true);
                COUNTER_INIT_PRIVATE(DbStatResMsgs, true);
                COUNTER_INIT_PRIVATE(AnubisPutResMsgs, true);
                COUNTER_INIT_PRIVATE(OsirisPutResMsgs, true);

                COUNTER_INIT_IF_EXTENDED(PutTotalBytes, true);
                COUNTER_INIT_IF_EXTENDED(GetTotalBytes, true);
                MinHugeBlobInBytesGauge = GroupCounters->GetCounter("MinHugeBlobInBytes");
            }

            void MinHugeBlobInBytes(ui32 size) {
                *MinHugeBlobInBytesGauge = size;
                auto getCounter = [&](ui32 size) {
                    return ExtendedGroupCounters->GetSubgroup("MinHugeBlobInBytes", ToString(size))->GetCounter(
                        "count", true, GetVDiskCounterVisibility());
                };
                if (PrevMinHugeBlobInBytes) {
                    *getCounter(PrevMinHugeBlobInBytes) = 0;
                }
                *getCounter(size) = 1;
                PrevMinHugeBlobInBytes = size;
            }

            COUNTER_DEF(MovedPatchMsgs);
            COUNTER_DEF(PatchStartMsgs);
            COUNTER_DEF(PatchDiffMsgs);
            COUNTER_DEF(PatchXorDiffMsgs);
            COUNTER_DEF(PutMsgs);
            COUNTER_DEF(MultiPutMsgs);
            COUNTER_DEF(GetMsgs);
            COUNTER_DEF(BlockMsgs);
            COUNTER_DEF(GetBlockMsgs);
            COUNTER_DEF(BlockAndGetMsgs);
            COUNTER_DEF(GCMsgs);
            COUNTER_DEF(GetBarrierMsgs);
            COUNTER_DEF(SyncFullMsgs);
            COUNTER_DEF(RecoveredHugeBlobMsgs);
            COUNTER_DEF(StatusMsgs);
            COUNTER_DEF(DbStatMsgs);
            COUNTER_DEF(AnubisPutMsgs);
            COUNTER_DEF(OsirisPutMsgs);

            COUNTER_DEF(MovedPatchResMsgs);
            COUNTER_DEF(PatchFoundPartsMsgs);
            COUNTER_DEF(PatchXorDiffResMsgs);
            COUNTER_DEF(PatchResMsgs);
            COUNTER_DEF(PutResMsgs);
            COUNTER_DEF(MultiPutResMsgs);
            COUNTER_DEF(GetResMsgs);
            COUNTER_DEF(BlockResMsgs);
            COUNTER_DEF(GetBlockResMsgs);
            COUNTER_DEF(GCResMsgs);
            COUNTER_DEF(GetBarrierResMsgs);
            COUNTER_DEF(SyncResMsgs);
            COUNTER_DEF(SyncFullResMsgs);
            COUNTER_DEF(RecoveredHugeBlobResMsgs);
            COUNTER_DEF(StatusResMsgs);
            COUNTER_DEF(DbStatResMsgs);
            COUNTER_DEF(AnubisPutResMsgs);
            COUNTER_DEF(OsirisPutResMsgs);

            COUNTER_DEF(PutTotalBytes);
            COUNTER_DEF(GetTotalBytes);
        private:
            ui32 PrevMinHugeBlobInBytes = 0;
            NMonitoring::TDynamicCounters::TCounterPtr MinHugeBlobInBytesGauge;
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TDefragGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TDefragGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR_EXTENDED_ONLY(TDefragGroup)
            {
                COUNTER_INIT_IF_EXTENDED(DefragBytesRewritten, true);
                COUNTER_INIT_IF_EXTENDED(DefragThreshold, false);
                COUNTER_INIT_IF_EXTENDED(SpaceInHugeChunksCouldBeFreedViaCompaction, false);
            }

            COUNTER_DEF(DefragBytesRewritten);
            COUNTER_DEF(DefragThreshold);
            COUNTER_DEF(SpaceInHugeChunksCouldBeFreedViaCompaction);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TBalancingGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TBalancingGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TBalancingGroup)
            {
                COUNTER_INIT(BalancingIterations, true);
                COUNTER_INIT(EpochTimeouts, true);
                COUNTER_INIT(ReplTokenAquired, true);
                COUNTER_INIT(OnMainByIngressButNotRealy, true);

                COUNTER_INIT(PlannedToSendOnMain, false);
                COUNTER_INIT(CandidatesToDelete, false);

                COUNTER_INIT(ReadFromHandoffBytes, true);
                COUNTER_INIT(ReadFromHandoffResponseBytes, true);
                COUNTER_INIT(ReadFromHandoffBatchTimeout, true);
                COUNTER_INIT(SentOnMain, true);
                COUNTER_INIT(SentOnMainBytes, true);
                COUNTER_INIT(SentOnMainWithResponseBytes, true);
                COUNTER_INIT(SendOnMainBatchTimeout, true);

                COUNTER_INIT(CandidatesToDeleteAskedFromMain, true);
                COUNTER_INIT(CandidatesToDeleteAskedFromMainResponse, true);
                COUNTER_INIT(CandidatesToDeleteAskFromMainBatchTimeout, true);
                COUNTER_INIT(MarkedReadyToDelete, true);
                COUNTER_INIT(MarkedReadyToDeleteBytes, true);
                COUNTER_INIT(MarkedReadyToDeleteResponse, true);
                COUNTER_INIT(MarkedReadyToDeleteWithResponseBytes, true);
                COUNTER_INIT(MarkReadyBatchTimeout, true);
            }

            COUNTER_DEF(BalancingIterations);
            COUNTER_DEF(EpochTimeouts);
            COUNTER_DEF(ReplTokenAquired);
            COUNTER_DEF(OnMainByIngressButNotRealy);

            COUNTER_DEF(PlannedToSendOnMain);
            COUNTER_DEF(ReadFromHandoffBytes);
            COUNTER_DEF(ReadFromHandoffResponseBytes);
            COUNTER_DEF(ReadFromHandoffBatchTimeout);
            COUNTER_DEF(SentOnMain);
            COUNTER_DEF(SentOnMainBytes);
            COUNTER_DEF(SentOnMainWithResponseBytes);
            COUNTER_DEF(SendOnMainBatchTimeout);
            COUNTER_DEF(CandidatesToDelete);
            COUNTER_DEF(CandidatesToDeleteAskedFromMain);
            COUNTER_DEF(CandidatesToDeleteAskedFromMainResponse);
            COUNTER_DEF(CandidatesToDeleteAskFromMainBatchTimeout);
            COUNTER_DEF(MarkedReadyToDelete);
            COUNTER_DEF(MarkedReadyToDeleteBytes);
            COUNTER_DEF(MarkedReadyToDeleteResponse);
            COUNTER_DEF(MarkedReadyToDeleteWithResponseBytes);
            COUNTER_DEF(MarkReadyBatchTimeout);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TOutOfSpaceGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TOutOfSpaceGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TOutOfSpaceGroup)
            {
                COUNTER_INIT(ResponsesWithDiskSpaceRed, true);
                COUNTER_INIT(ResponsesWithDiskSpaceOrange, true);
                COUNTER_INIT(ResponsesWithDiskSpacePreOrange, true);
                COUNTER_INIT(ResponsesWithDiskSpaceLightOrange, true);
                COUNTER_INIT(ResponsesWithDiskSpaceYellowStop, true);
                COUNTER_INIT(ResponsesWithDiskSpaceLightYellowMove, true);
            }

            COUNTER_DEF(ResponsesWithDiskSpaceRed);
            COUNTER_DEF(ResponsesWithDiskSpaceOrange);
            COUNTER_DEF(ResponsesWithDiskSpacePreOrange);
            COUNTER_DEF(ResponsesWithDiskSpaceLightOrange);
            COUNTER_DEF(ResponsesWithDiskSpaceYellowStop);
            COUNTER_DEF(ResponsesWithDiskSpaceLightYellowMove);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // THandleClassGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class THandleClassGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR_WITH_EXTENDED(THandleClassGroup)
            {
                COUNTER_INIT(TotalResponses, true);
                COUNTER_INIT_IF_EXTENDED(Undefined, true);
                COUNTER_INIT_IF_EXTENDED(GetDiscover, true);
                COUNTER_INIT_IF_EXTENDED(GetFast, true);
                COUNTER_INIT_IF_EXTENDED(GetAsync, true);
                COUNTER_INIT_IF_EXTENDED(GetLow, true);
                COUNTER_INIT_IF_EXTENDED(PutTabletLog, true);
                COUNTER_INIT_IF_EXTENDED(PutUserData, true);
                COUNTER_INIT_IF_EXTENDED(PutAsyncBlob, true);
            }

            COUNTER_DEF(TotalResponses);
            COUNTER_DEF(Undefined);
            COUNTER_DEF(GetDiscover);
            COUNTER_DEF(GetFast);
            COUNTER_DEF(GetAsync);
            COUNTER_DEF(GetLow);
            COUNTER_DEF(PutTabletLog);
            COUNTER_DEF(PutUserData);
            COUNTER_DEF(PutAsyncBlob);

            ::NMonitoring::TDeprecatedCounter &GetCounter(const std::optional<NKikimrBlobStorage::EGetHandleClass>& handleClass) {
                if (!handleClass) {
                    return Undefined();
                }
                switch (*handleClass) {
                    case NKikimrBlobStorage::AsyncRead:
                        return GetAsync();
                    case NKikimrBlobStorage::FastRead:
                        return GetFast();
                    case NKikimrBlobStorage::Discover:
                        return GetDiscover();
                    case NKikimrBlobStorage::LowRead:
                        return GetLow();
                    default:
                        return Undefined();
                }
            }
            ::NMonitoring::TDeprecatedCounter &GetCounter(const std::optional<NKikimrBlobStorage::EPutHandleClass>& handleClass) {
                if (!handleClass) {
                    return Undefined();
                }
                switch (*handleClass) {
                    case NKikimrBlobStorage::TabletLog:
                        return PutTabletLog();
                    case NKikimrBlobStorage::AsyncBlob:
                        return PutAsyncBlob();
                    case NKikimrBlobStorage::UserData:
                        return PutUserData();
                    default:
                        return Undefined();
                }
            }

            ::NMonitoring::TDeprecatedCounter &GetCounter() {
                return Undefined();
            }
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TResponseStatusGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TResponseStatusGroup {
        public:
            TCounterGroups Group;

            THandleClassGroup Undefined;
            THandleClassGroup ResponsesWithStatusError;
            THandleClassGroup ResponsesWithStatusRace;
            THandleClassGroup ResponsesWithStatusBlocked;
            THandleClassGroup ResponsesWithStatusOutOfSpace;
            THandleClassGroup ResponsesWithStatusDeadline;
            THandleClassGroup ResponsesWithStatusNotReady;
            THandleClassGroup ResponsesWithStatusVdiskErrorState;

            TResponseStatusGroup(const TCounterGroups& counters)
                : Group(counters.GetSubgroup("subsystem", "statuses"))
                , Undefined(Group, "status", "UNDEFINED")
                , ResponsesWithStatusError(Group, "status", "ERROR")
                , ResponsesWithStatusRace(Group, "status", "RACE")
                , ResponsesWithStatusBlocked(Group, "status", "BLOCKED")
                , ResponsesWithStatusOutOfSpace(Group, "status", "OUT_OF_SPACE")
                , ResponsesWithStatusDeadline(Group, "status", "DEADLINE")
                , ResponsesWithStatusNotReady(Group, "status", "NOT_READY")
                , ResponsesWithStatusVdiskErrorState(Group, "status", "VDISK_STATUS_ERROR")
            {}

            THandleClassGroup& GetStatusGroup(NKikimrProto::EReplyStatus status) {
                switch (status) {
                    case NKikimrProto::ERROR:
                        return ResponsesWithStatusError;
                    case NKikimrProto::RACE:
                        return ResponsesWithStatusRace;
                    case NKikimrProto::BLOCKED:
                        return ResponsesWithStatusBlocked;
                    case NKikimrProto::OUT_OF_SPACE:
                        return ResponsesWithStatusOutOfSpace;
                    case NKikimrProto::DEADLINE:
                        return ResponsesWithStatusDeadline;
                    case NKikimrProto::NOTREADY:
                        return ResponsesWithStatusNotReady;
                    case NKikimrProto::VDISK_ERROR_STATE:
                        return ResponsesWithStatusVdiskErrorState;
                    default: return Undefined;
                }
            }

            template <typename THandleClassType>
            ::NMonitoring::TDeprecatedCounter &GetCounterByHandleClass(NKikimrProto::EReplyStatus status, const std::optional<THandleClassType>& handleClass) {
                return GetStatusGroup(status).GetCounter(handleClass);
            }

            template <typename THandleClassType>
            void CountByHandleClass(NKikimrProto::EReplyStatus status, const std::optional<THandleClassType>& handleClass) {
                auto& group = GetStatusGroup(status);
                ++group.TotalResponses();
                ++group.GetCounter(handleClass);
            }

            void Count(NKikimrProto::EReplyStatus status) {
                CountByHandleClass(status, std::optional<NKikimrBlobStorage::EPutHandleClass>{});
            }
            void Count(NKikimrProto::EReplyStatus status, NKikimrBlobStorage::EPutHandleClass handleClass) {
                CountByHandleClass(status, std::optional{handleClass});
            }
            void Count(NKikimrProto::EReplyStatus status, NKikimrBlobStorage::EGetHandleClass handleClass) {
                CountByHandleClass(status, std::optional{handleClass});
            }

            ::NMonitoring::TDeprecatedCounter &GetCounter(NKikimrProto::EReplyStatus status) {
                return GetCounterByHandleClass(status, std::optional<NKikimrBlobStorage::EPutHandleClass>{});
            }
            ::NMonitoring::TDeprecatedCounter &GetCounter(NKikimrProto::EReplyStatus status, const std::optional<NKikimrBlobStorage::EPutHandleClass>& handleClass) {
                return GetCounterByHandleClass(status, handleClass);
            }
            ::NMonitoring::TDeprecatedCounter &GetCounter(NKikimrProto::EReplyStatus status, const std::optional<NKikimrBlobStorage::EGetHandleClass>& handleClass) {
                return GetCounterByHandleClass(status, handleClass);
            }
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TCostTrackerGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TCostTrackerGroup : public TBase {
        public:
            class TDiskCostGroup : public TBase {
            public:
                GROUP_CONSTRUCTOR(TDiskCostGroup)
                {
                    COUNTER_INIT(UserDiskCost, true);
                    COUNTER_INIT(CompactionDiskCost, true);
                    COUNTER_INIT(ScrubDiskCost, true);
                    COUNTER_INIT(InternalDiskCost, true);
                }

                COUNTER_DEF(UserDiskCost);
                COUNTER_DEF(CompactionDiskCost);
                COUNTER_DEF(ScrubDiskCost);
                COUNTER_DEF(DefragDiskCost);
                COUNTER_DEF(InternalDiskCost);

                // Only the read group calls this: CountDefragRequest takes read operations only.
                void InitDefragDiskCost() {
                    COUNTER_INIT(DefragDiskCost, true);
                }
            };

            TCostTrackerGroup(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters,
                    const TString& name, const TString& value)
                : TBase(counters, name, value)
                , ReadDiskCost(GroupCounters, "operation", "read")
                , WriteDiskCost(GroupCounters, "operation", "write")
            {
                InitCounters();
            }

            TCostTrackerGroup(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters)
                : TBase(counters)
                , ReadDiskCost(GroupCounters, "operation", "read")
                , WriteDiskCost(GroupCounters, "operation", "write")
            {
                InitCounters();
            }

            void InitCounters() {
                COUNTER_INIT(DiskTimeAvailableCtr, false);
                COUNTER_INIT(DiskTimeFairShareNs, false);
                COUNTER_INIT(BurstDetector_greenMs, true);
                COUNTER_INIT(BurstDetector_redMs, true);
                ReadDiskCost.InitDefragDiskCost();
            }

            TDiskCostGroup ReadDiskCost;
            TDiskCostGroup WriteDiskCost;

            COUNTER_DEF(DiskTimeAvailableCtr);
            COUNTER_DEF(DiskTimeFairShareNs);
            COUNTER_DEF(BurstDetector_greenMs);
            COUNTER_DEF(BurstDetector_redMs);
        };

        class TScrubGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TScrubGroup)
            {
                COUNTER_INIT(SstProcessed, true);
                COUNTER_INIT(HugeBlobsRead, true);
                COUNTER_INIT(HugeBlobBytesRead, true);
                COUNTER_INIT(SmallBlobIntervalsRead, true);
                COUNTER_INIT(SmallBlobIntervalBytesRead, true);
                COUNTER_INIT(SmallBlobsRead, true);
                COUNTER_INIT(SmallBlobBytesRead, true);
                COUNTER_INIT(UnreadableBlobsFound, false);
                COUNTER_INIT(BlobsFixed, false);
            }

            COUNTER_DEF(SstProcessed);
            COUNTER_DEF(HugeBlobsRead);
            COUNTER_DEF(HugeBlobBytesRead);
            COUNTER_DEF(SmallBlobIntervalsRead);
            COUNTER_DEF(SmallBlobIntervalBytesRead);
            COUNTER_DEF(SmallBlobsRead);
            COUNTER_DEF(SmallBlobBytesRead);
            COUNTER_DEF(UnreadableBlobsFound);
            COUNTER_DEF(BlobsFixed);
        };

        class TMalfunctionGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TMalfunctionGroup)
            {
                COUNTER_INIT(DroppingStuckInternalQueue, false);
            }

            COUNTER_DEF(DroppingStuckInternalQueue);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TTimerGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TTimerGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TTimerGroup)
            {
                COUNTER_INIT(SkeletonFrontUptimeSeconds, false);
            }

            COUNTER_DEF(SkeletonFrontUptimeSeconds);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TStorageRatioGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TStorageRatioGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TStorageRatioGroup)
            {
                COUNTER_INIT(StorageRatioInvocations, true);
                COUNTER_INIT(StorageRatioNoCalculationInvocations, true);
                COUNTER_INIT(StorageRatioFeatureDisabledCalculations, true);
                COUNTER_INIT(StorageRatioNonOverlappingFallbacks, true);
                COUNTER_INIT(StorageRatioFullRecalculations, true);
                COUNTER_INIT(StorageRatioTimeouts, true);
                COUNTER_INIT(StorageRatioTotalElapsedMicroseconds, true);
            }

            COUNTER_DEF(StorageRatioInvocations);
            COUNTER_DEF(StorageRatioNoCalculationInvocations);
            COUNTER_DEF(StorageRatioFeatureDisabledCalculations);
            COUNTER_DEF(StorageRatioNonOverlappingFallbacks);
            COUNTER_DEF(StorageRatioFullRecalculations);
            COUNTER_DEF(StorageRatioTimeouts);
            COUNTER_DEF(StorageRatioTotalElapsedMicroseconds);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TStorageRatioAlgorithmGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TStorageRatioAlgorithmGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TStorageRatioAlgorithmGroup)
            {
                COUNTER_INIT(StorageRatioCalculations, true);
                COUNTER_INIT(StorageRatioSstsCalculated, true);
                COUNTER_INIT(StorageRatioElapsedMicroseconds, true);
            }

            COUNTER_DEF(StorageRatioCalculations);
            COUNTER_DEF(StorageRatioSstsCalculated);
            COUNTER_DEF(StorageRatioElapsedMicroseconds);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TCompactionStrategyGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TCompactionStrategyGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TCompactionStrategyGroup)
            {
                COUNTER_INIT(BlobsDelSst, true);
                COUNTER_INIT(BlobsPromoteSsts, true);
                COUNTER_INIT(BlobsExplicit, true);
                COUNTER_INIT(BlobsBalance, true);
                COUNTER_INIT(BlobsBalanceLevel, true);
                COUNTER_INIT(BlobsBalanceFull, true);
                COUNTER_INIT(BlobsFreeSpace, true);
                COUNTER_INIT(BlobsEmergency, true);
                COUNTER_INIT(BlobsSqueeze, true);

                COUNTER_INIT(BlocksPromoteSsts, true);
                COUNTER_INIT(BlocksExplicit, true);
                COUNTER_INIT(BlocksBalance, true);

                COUNTER_INIT(BarriersPromoteSsts, true);
                COUNTER_INIT(BarriersExplicit, true);
                COUNTER_INIT(BarriersBalance, true);
            }

            COUNTER_DEF(BlobsDelSst);
            COUNTER_DEF(BlobsPromoteSsts);
            COUNTER_DEF(BlobsExplicit);
            COUNTER_DEF(BlobsBalance);
            COUNTER_DEF(BlobsBalanceLevel);
            COUNTER_DEF(BlobsBalanceFull);
            COUNTER_DEF(BlobsFreeSpace);
            COUNTER_DEF(BlobsEmergency);
            COUNTER_DEF(BlobsSqueeze);

            COUNTER_DEF(BlocksPromoteSsts);
            COUNTER_DEF(BlocksExplicit);
            COUNTER_DEF(BlocksBalance);

            COUNTER_DEF(BarriersPromoteSsts);
            COUNTER_DEF(BarriersExplicit);
            COUNTER_DEF(BarriersBalance);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TDeepScrubbingGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TDeepScrubbingGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR_WITH_EXTENDED(TDeepScrubbingGroup)
            {
                COUNTER_INIT(BlobsChecked, true);
                COUNTER_INIT_IF_EXTENDED(CheckIntegritySuccesses, true);
                COUNTER_INIT(CheckIntegrityErrors, true);
                COUNTER_INIT(UnknownDataStatus, true);
                COUNTER_INIT(UnknownPlacementStatus, true);
                COUNTER_INIT(DataIssues, true);
                COUNTER_INIT(PlacementIssues, true);
            }

            COUNTER_DEF(BlobsChecked);
            COUNTER_DEF(CheckIntegritySuccesses);
            COUNTER_DEF(CheckIntegrityErrors);
            COUNTER_DEF(UnknownDataStatus);
            COUNTER_DEF(UnknownPlacementStatus);
            COUNTER_DEF(DataIssues);
            COUNTER_DEF(PlacementIssues);
        };

        class TDeepScrubbingSubgroups {
        public:
            TDeepScrubbingSubgroups(TCounterGroups counters,
                    TErasureType::EErasureSpecies erasure)
                : Counters(std::move(counters))
                , Erasure(erasure)
            {}

            TDeepScrubbingGroup& GetCounters(bool isHuge) {
                // Register on the first integrity check, so disabled deep scrubbing emits nothing.
                if (!Subgroups[0]) {
                    auto group = Counters.GetSubgroup("subsystem", "deepScrubbing");
                    for (bool huge : {false, true}) {
                        auto subgroup = group.GetSubgroup("blobSize", huge ? "huge" : "small")
                            .GetSubgroup("erasure", TErasureType::ErasureSpeciesName(Erasure));
                        Subgroups[huge] = std::make_unique<TDeepScrubbingGroup>(subgroup);
                    }
                }
                return *Subgroups[isHuge];
            }

        private:
            const TCounterGroups Counters;
            const TErasureType::EErasureSpecies Erasure;
            std::array<std::unique_ptr<TDeepScrubbingGroup>, 2> Subgroups;
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TCounterGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TCounterGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TCounterGroup)
            {
                COUNTER_INIT(VDiskCount, false);
            }

            COUNTER_DEF(VDiskCount);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TPhantomFlagStorageGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TPhantomFlagStorageGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TPhantomFlagStorageGroup)
            {
                COUNTER_INIT(BuilderReadsFromDisk, true);
                COUNTER_INIT(BuilderReadsFromDiskBytes, true);

                COUNTER_INIT(IsPhantomFlagStorageActive, false);
                COUNTER_INIT(IsPhantomFlagStorageBuilding, false);
                COUNTER_INIT(StoredFlagsCount, false);
                COUNTER_INIT(StoredFlagsMemoryConsumption, false);
                COUNTER_INIT(ThresholdsMemoryConsumption, false);
                COUNTER_INIT(SyncedMask, false);
            }
            COUNTER_DEF(BuilderReadsFromDisk);
            COUNTER_DEF(BuilderReadsFromDiskBytes);

            COUNTER_DEF(IsPhantomFlagStorageActive);
            COUNTER_DEF(IsPhantomFlagStorageBuilding);
            COUNTER_DEF(StoredFlagsCount);
            COUNTER_DEF(StoredFlagsMemoryConsumption);
            COUNTER_DEF(ThresholdsMemoryConsumption);
            COUNTER_DEF(SyncedMask);
        };

        ///////////////////////////////////////////////////////////////////////////////////
        // TFullSyncGroup
        ///////////////////////////////////////////////////////////////////////////////////
        class TFullSyncGroup : public TBase {
        public:
            GROUP_CONSTRUCTOR(TFullSyncGroup)
            {
                COUNTER_INIT(UnorderedDataProtocolActorsCreated, false);
                COUNTER_INIT(UnorderedDataProtocolActorsTerminated, false);
            }

            COUNTER_DEF(UnorderedDataProtocolActorsCreated);
            COUNTER_DEF(UnorderedDataProtocolActorsTerminated);
        };
    } // NMonGroup
} // NKikimr
