#include "node_warden.h"
#include "node_warden_impl.h"

#include <ydb/core/blobstorage/crypto/default.h>
#include <ydb/core/blobstorage/vdisk/vdisk_actor.h>
#include <ydb/core/blobstorage/ddisk/ddisk.h>

#include <util/string/split.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {

    void TNodeWarden::DestroyLocalVDisk(TVDiskRecord& vdisk) {
        YDB_LOG_INFO("DestroyLocalVDisk",
            {"marker", "NW35"},
            {"VDiskId", vdisk.GetVDiskId()},
            {"VSlotId", vdisk.GetVSlotId()});
        Y_ABORT_UNLESS(!vdisk.RuntimeData);

        const TVSlotId vslotId = vdisk.GetVSlotId();
        StopAggregator(MakeBlobStorageVDiskID(vslotId.NodeId, vslotId.PDiskId, vslotId.VDiskSlotId));

        if (vdisk.WhiteboardVDiskId) {
            Send(WhiteboardId, new NNodeWhiteboard::TEvWhiteboard::TEvVDiskStateDelete(*vdisk.WhiteboardVDiskId));
            vdisk.WhiteboardVDiskId.reset();
        }
    }

    void TNodeWarden::PoisonLocalVDisk(TVDiskRecord& vdisk) {
        YDB_LOG_INFO("PoisonLocalVDisk",
            {"marker", "NW00"},
            {"VDiskId", vdisk.GetVDiskId()},
            {"VSlotId", vdisk.GetVSlotId()},
            {"runtimeData", vdisk.RuntimeData.has_value()});

        bool vdiskRunning = false;

        if (vdisk.RuntimeData) {
            vdiskRunning = true;
            vdisk.ShutdownActorId = vdisk.RuntimeData->ActorId;
            vdisk.TIntrusiveListItem<TVDiskRecord, TGroupRelationTag>::Unlink();
            TActivationContext::Send(IEventHandle::New(TEvents::TSystem::Poison, 0, vdisk.RuntimeData->ActorId, {}, nullptr, 0));
            vdisk.RuntimeData.reset();
        }

        switch (vdisk.ScrubState) {
            case TVDiskRecord::EScrubState::IDLE: // no scrub in progress at all
            case TVDiskRecord::EScrubState::QUERY_START_QUANTUM: // VDisk was waiting for quantum and didn't get it
            case TVDiskRecord::EScrubState::QUANTUM_FINISHED: // quantum finished, no work is in progress
            case TVDiskRecord::EScrubState::QUANTUM_FINISHED_AND_WAITING_FOR_NEXT_ONE: // like QUERY_START_QUANTUM
                break;
            case TVDiskRecord::EScrubState::IN_PROGRESS: { // scrub is in progress, report scrub stop to BS_CONTROLLER
                const TVSlotId vslotId = vdisk.GetVSlotId();
                SendToController(std::make_unique<TEvBlobStorage::TEvControllerScrubQuantumFinished>(vslotId.NodeId,
                    vslotId.PDiskId, vslotId.VDiskSlotId));
                break;
            }
        }
        vdisk.ScrubState = TVDiskRecord::EScrubState::IDLE;
        vdisk.QuantumFinished.Clear();
        vdisk.ScrubCookie = 0; // disable reception of Scrub messages from this disk
        vdisk.ScrubCookieForController = 0; // and from controller too
        vdisk.Status = NKikimrBlobStorage::EVDiskStatus::ERROR;
        vdisk.ShutdownPending |= vdiskRunning;
        VDiskStatusChanged = true;
    }

    void TNodeWarden::StartLocalVDiskActor(TVDiskRecord& vdisk) {
        const TVSlotId vslotId = vdisk.GetVSlotId();
        const ui64 pdiskGuid = vdisk.Config.GetVDiskLocation().GetPDiskGuid();
        const bool donorMode = vdisk.Config.HasDonorMode();
        const bool readOnly = vdisk.Config.GetReadOnly();
        Y_VERIFY_S(!donorMode || !readOnly, "Only one of modes should be enabled: donorMode " << donorMode << ", readOnly " << readOnly);

        YDB_LOG_DEBUG("StartLocalVDiskActor",
            {"marker", "NW23"},
            {"slayInFlight", SlayInFlight.contains(vslotId)},
            {"doWipe", vdisk.Config.GetDoWipe()},
            {"VDiskId", vdisk.GetVDiskId()},
            {"VSlotId", vslotId},
            {"PDiskGuid", pdiskGuid},
            {"donorMode", donorMode},
            {"PDiskRestartInFlight", PDiskRestartInFlight.contains(vslotId.PDiskId)},
            {"PDisksWaitingToStart", PDisksWaitingToStart.contains(vslotId.PDiskId)});

        if (SlayInFlight.contains(vslotId)) {
            return;
        }

        if (!donorMode && EjectedGroups.contains(vdisk.GetGroupId())) {
            return; // its group is gone, only the destruction of this slot is yet to come
        }

        // A record that asks for a wipe is a command, not a configuration to run with: it carries the settings of the
        // moment the wipe was requested. BS_CONTROLLER answers the WIPED report with a fresh record, and the VDisk
        // starts from that one, so settings changed during the wipe (e.g. the heap allocator one) are not lost.
        if (vdisk.Config.GetDoWipe()) {
            return;
        }

        if (PDiskRestartInFlight.contains(vslotId.PDiskId)) {
            return;
        }

        if (PDisksWaitingToStart.contains(vslotId.PDiskId)) {
            return;
        }

        // A removed slot can be recreated while its old incarnation drains.
        for (const auto& [actorId, slot] : VDiskIdByActor) {
            if (slot == vslotId) {
                vdisk.ShutdownPending = true;
                vdisk.ShutdownActorId = actorId;
                break;
            }
        }
        if (vdisk.ShutdownPending) {
            vdisk.RestartAfterShutdown = true;
            return;
        }

        // find underlying PDisk and determine its media type
        auto pdiskIt = LocalPDisks.find({vslotId.NodeId, vslotId.PDiskId});
        Y_VERIFY_S(pdiskIt != LocalPDisks.end(), "PDiskId# " << vslotId.NodeId << ":" << vslotId.PDiskId << " not found");
        auto& pdisk = pdiskIt->second;
        Y_VERIFY_S(pdisk.Record.GetPDiskGuid() == pdiskGuid, "PDiskId# " << vslotId.NodeId << ":" << vslotId.PDiskId << " PDiskGuid mismatch");
        const NPDisk::EDeviceType deviceType = TPDiskCategory(pdisk.Record.GetPDiskCategory()).Type();

        const TActorId pdiskServiceId = MakeBlobStoragePDiskID(vslotId.NodeId, vslotId.PDiskId);
        TActorId vdiskServiceId = MakeBlobStorageVDiskID(vslotId.NodeId, vslotId.PDiskId, vslotId.VDiskSlotId);
        bool ddisk = false;

        // generate correct VDiskId (based on relevant generation of containing group) and groupInfo pointer
        Y_ABORT_UNLESS(!vdisk.RuntimeData);
        TVDiskID vdiskId = vdisk.GetVDiskId();
        TIntrusivePtr<TBlobStorageGroupInfo> groupInfo;

        if (!donorMode) {
            // find group containing VDisk being started
            const auto it = Groups.find(vdisk.GetGroupId());
            if (it == Groups.end()) {
                YDB_LOG_DEBUG_COMP_FAIL(BS_NODE, "group not found while starting VDisk actor",
                    {"marker", "NW09"},
                    {"GroupId", vdisk.GetGroupId()},
                    {"VDiskId", vdiskId},
                    {"Config", vdisk.Config});
                return;
            }
            auto& group = it->second;

            // ensure the group has correctly filled protobuf (in case when there is no relevant info pointer)
            if (!group.Group) {
                YDB_LOG_DEBUG_COMP_FAIL(BS_NODE, "group configuration does not contain protobuf to start VDisk",
                    {"marker", "NW13"},
                    {"GroupId", it->first},
                    {"VDiskId", vdiskId},
                    {"Config", vdisk.Config});
                return;
            }

            // obtain group info pointer
            if (group.Info) {
                groupInfo = group.Info;
            } else {
                TStringStream err;
                groupInfo = TBlobStorageGroupInfo::Parse(*group.Group, nullptr, nullptr);
            }

            ddisk = groupInfo->Group && groupInfo->Group->GetDDisk();
            if (ddisk) {
                vdiskServiceId = MakeBlobStorageDDiskId(vslotId.NodeId, vslotId.PDiskId, vslotId.VDiskSlotId);
            }

            // check that VDisk belongs to active VDisks of the group
            const ui32 orderNumber = groupInfo->GetOrderNumber(TVDiskIdShort(vdiskId));
            if (groupInfo->GetActorId(orderNumber) != vdiskServiceId) {
                return;
            }

            // generate correct VDisk id
            vdiskId = TVDiskID(groupInfo->GroupID, groupInfo->GroupGeneration, vdiskId);

            // entangle VDisk with the group
            group.VDisksOfGroup.PushBack(&vdisk);
        } else {
            const auto& dm = vdisk.Config.GetDonorMode();
            TBlobStorageGroupType type(static_cast<TBlobStorageGroupType::EErasureSpecies>(dm.GetErasureSpecies()));

            // generate desired group topology
            TBlobStorageGroupInfo::TTopology topology(type, dm.GetNumFailRealms(), dm.GetNumFailDomainsPerFailRealm(),
                dm.GetNumVDisksPerFailDomain());

            // fill in dynamic info
            TBlobStorageGroupInfo::TDynamicInfo dyn(vdiskId.GroupID, vdiskId.GroupGeneration);
            for (ui32 i = dm.GetNumFailRealms() * dm.GetNumFailDomainsPerFailRealm() * dm.GetNumVDisksPerFailDomain(); i; --i) {
                dyn.PushBackActorId(TActorId());
            }

            // create fake group info
            groupInfo = MakeIntrusive<TBlobStorageGroupInfo>(std::move(topology), std::move(dyn),
                vdisk.Config.GetStoragePoolName(), Nothing(), deviceType, vdisk.Config.GetGroupSizeInUnits());
        }

        const auto kind = vdisk.Config.HasVDiskKind() ? vdisk.Config.GetVDiskKind() : NKikimrBlobStorage::TVDiskKind::Default;

        // just some random number of indicate VDisk actor restart
        const ui64 whiteboardInstanceGuid = RandomNumber<ui64>();

        const ui64 scrubCookie = ++LastScrubCookie;

        std::vector<std::pair<TVDiskID, TActorId>> donorDiskIds;
        std::vector<NKikimrBlobStorage::TVSlotId> donors;
        for (const auto& donor : vdisk.Config.GetDonors()) {
            const auto& location = donor.GetVDiskLocation();
            const TVSlotId donorSlot(location);
            donorDiskIds.emplace_back(VDiskIDFromVDiskID(donor.GetVDiskId()), donorSlot.GetVDiskServiceId());
            NKikimrBlobStorage::TVSlotId slotId;
            slotId.SetNodeId(location.GetNodeID());
            slotId.SetPDiskId(location.GetPDiskID());
            slotId.SetVSlotId(location.GetVDiskSlotID());
            donors.emplace_back(slotId);
        }

        const bool actorReadOnly = readOnly || pdisk.Record.GetReadOnly();
        TVDiskConfig::TBaseInfo baseInfo(vdiskId, pdiskServiceId, pdiskGuid, vslotId.PDiskId, deviceType,
            vslotId.VDiskSlotId, kind, NextLocalPDiskInitOwnerRound(), groupInfo->GetStoragePoolName(), donorMode,
            donorDiskIds, scrubCookie, whiteboardInstanceGuid, actorReadOnly);

        std::unique_ptr<IActor> actor;
        auto *as = TActivationContext::ActorSystem();

        if (ddisk) {
            NDDisk::TDDiskConfig ddiskConfig{};
            NDDisk::TPersistentBufferFormat pbufferFormat{};
            if (Cfg->DDiskConfig) {
                if (Cfg->DDiskConfig->HasForcePDiskFallback()) {
                    ddiskConfig.ForcePDiskFallback = Cfg->DDiskConfig->GetForcePDiskFallback();
                }
                if (Cfg->DDiskConfig->HasEnableChecksums()) {
                    ddiskConfig.EnableChecksums = Cfg->DDiskConfig->GetEnableChecksums();
                }
                if (Cfg->DDiskConfig->HasCheckChecksumBeforeWrite()) {
                    ddiskConfig.CheckChecksumBeforeWrite = Cfg->DDiskConfig->GetCheckChecksumBeforeWrite();
                }
                if (Cfg->DDiskConfig->HasCheckChecksumWhenRead()) {
                    ddiskConfig.CheckChecksumWhenRead = Cfg->DDiskConfig->GetCheckChecksumWhenRead();
                }
                if (Cfg->DDiskConfig->HasIdleSpinUs()) {
                    ddiskConfig.IdleSpinUs = Cfg->DDiskConfig->GetIdleSpinUs();
                }
                if (Cfg->DDiskConfig->HasIntegrityChecksumCacheBytes()) {
                    ddiskConfig.IntegrityChecksumCacheBytes =
                        Cfg->DDiskConfig->GetIntegrityChecksumCacheBytes();
                }
                if (Cfg->DDiskConfig->HasDevNullMode()) {
                    ddiskConfig.DevNullMode = Cfg->DDiskConfig->GetDevNullMode();
                }
                if (const auto periodMs = Cfg->DDiskConfig->GetHealthReportPeriodMilliseconds()) {
                    ddiskConfig.HealthReportPeriod = TDuration::MilliSeconds(periodMs);
                }
            }
            if (Cfg->PBufferConfig) {
                if (Cfg->PBufferConfig->HasInitChunks()) {
                    pbufferFormat.InitChunks = Cfg->PBufferConfig->GetInitChunks();
                }
                if (Cfg->PBufferConfig->HasMaxChunks()) {
                    pbufferFormat.MaxChunks = Cfg->PBufferConfig->GetMaxChunks();
                }
                if (Cfg->PBufferConfig->HasMaxInMemoryCache()) {
                    pbufferFormat.MaxInMemoryCache = Cfg->PBufferConfig->GetMaxInMemoryCache();
                }
                if (Cfg->PBufferConfig->HasMaxChunkRestoreInflight()) {
                    auto newValue = Cfg->PBufferConfig->GetMaxChunkRestoreInflight();
                    if (newValue == 0) {
                        YDB_LOG_ERROR("MaxChunkRestoreInflight value should be positive, using default",
                            {"marker", "NW126"},
                            {"MaxChunkRestoreInflight", newValue},
                            {"Default", pbufferFormat.MaxChunkRestoreInflight});
                    } else {
                        pbufferFormat.MaxChunkRestoreInflight = newValue;
                    }
                }
                if (Cfg->PBufferConfig->HasUpdateFreeSpaceInfoMilliseconds()) {
                    auto newValue = Cfg->PBufferConfig->GetUpdateFreeSpaceInfoMilliseconds();
                    if (newValue == 0) {
                        YDB_LOG_ERROR("UpdateFreeSpaceInfoMilliseconds value should be positive, using default",
                            {"marker", "NW127"},
                            {"UpdateFreeSpaceInfoMilliseconds", newValue},
                            {"Default", pbufferFormat.UpdateFreeSpaceInfoMilliseconds});
                    } else {
                        pbufferFormat.UpdateFreeSpaceInfoMilliseconds = newValue;
                    }
                }
                if (Cfg->PBufferConfig->HasPerTabletStorageLimit()) {
                    pbufferFormat.PerTabletStorageLimit = Cfg->PBufferConfig->GetPerTabletStorageLimit();
                }
                if (Cfg->PBufferConfig->HasMaxBarriersLimit()) {
                    pbufferFormat.MaxBarriersLimit = Cfg->PBufferConfig->GetMaxBarriersLimit();
                }
                if (Cfg->PBufferConfig->HasMaxPendingEventsQueueSize()) {
                    pbufferFormat.MaxPendingEventsQueueSize = Cfg->PBufferConfig->GetMaxPendingEventsQueueSize();
                }
                if (Cfg->PBufferConfig->HasEnableFastErases()) {
                    pbufferFormat.EnableFastErases = Cfg->PBufferConfig->GetEnableFastErases();
                }
                if (Cfg->PBufferConfig->HasWritesBatchingPeriodMicroseconds()) {
                    pbufferFormat.WritesBatchingPeriodMicroseconds = Cfg->PBufferConfig->GetWritesBatchingPeriodMicroseconds();
                }
                if (Cfg->PBufferConfig->HasEnableWritesBatching()) {
                    pbufferFormat.EnableWritesBatching = Cfg->PBufferConfig->GetEnableWritesBatching();
                }
                if (Cfg->PBufferConfig->HasMinFreeSectorsReserve()) {
                    pbufferFormat.MinFreeSectorsReserve = Cfg->PBufferConfig->GetMinFreeSectorsReserve();
                }
                if (Cfg->PBufferConfig->HasListPersistentBufferMaxRetries()) {
                    pbufferFormat.ListPersistentBufferMaxRetries = Cfg->PBufferConfig->GetListPersistentBufferMaxRetries();
                }
                if (Cfg->PBufferConfig->HasListPersistentBufferRetryPeriodMilliseconds()) {
                    pbufferFormat.ListPersistentBufferRetryPeriodMilliseconds = Cfg->PBufferConfig->GetListPersistentBufferRetryPeriodMilliseconds();
                }
                if (Cfg->PBufferConfig->HasRegistrationTimeoutMilliseconds()) {
                    pbufferFormat.RegistrationTimeoutMilliseconds = Cfg->PBufferConfig->GetRegistrationTimeoutMilliseconds();
                }
                if (Cfg->PBufferConfig->HasPreallocateFreeSpaceThresholdPercent()) {
                    auto newValue = Cfg->PBufferConfig->GetPreallocateFreeSpaceThresholdPercent();
                    if (newValue >= 100) {
                        YDB_LOG_ERROR("PreallocateFreeSpaceThresholdPercent value should be less than 100",
                            {"marker", "NW36"},
                            {"PreallocateFreeSpaceThresholdPercent", newValue});
                    } else {
                        pbufferFormat.PreallocateFreeSpaceThresholdPercent = newValue;
                    }
                }
                if (Cfg->PBufferConfig->HasDeallocateFreeSpaceThresholdPercent()) {
                    auto newValue = Cfg->PBufferConfig->GetDeallocateFreeSpaceThresholdPercent();
                    if (newValue > 100) {
                        YDB_LOG_ERROR("DeallocateFreeSpaceThresholdPercent value should be less or equal to 100",
                            {"marker", "NW37"},
                            {"DeallocateFreeSpaceThresholdPercent", newValue});
                    } else {
                        pbufferFormat.DeallocateFreeSpaceThresholdPercent = newValue;
                    }
                }
                if (Cfg->PBufferConfig->HasDeallocateThresholdSeconds()) {
                    auto newValue = Cfg->PBufferConfig->GetDeallocateThresholdSeconds();
                    if (newValue > 600) {
                        YDB_LOG_ERROR("DeallocateThresholdSeconds value should be less or equal to 600",
                            {"marker", "NW38"},
                            {"DeallocateThresholdSeconds", newValue});
                    } else {
                        pbufferFormat.DeallocateThresholdSeconds = newValue;
                    }
                }
            }
            actor.reset(NDDisk::CreateDDiskActor(std::move(baseInfo), groupInfo, std::move(pbufferFormat),
                std::move(ddiskConfig), AppData()->Counters));
        } else {
            baseInfo.ReplPDiskReadQuoter = pdiskIt->second.ReplPDiskReadQuoter;
            baseInfo.ReplPDiskWriteQuoter = pdiskIt->second.ReplPDiskWriteQuoter;
            baseInfo.ReplNodeRequestQuoter = ReplNodeRequestQuoter;
            baseInfo.ReplNodeResponseQuoter = ReplNodeResponseQuoter;
            baseInfo.YardInitDelay = VDiskCooldownTimeout;

            TIntrusivePtr<TVDiskConfig> vdiskConfig = Cfg->AllVDiskKinds->MakeVDiskConfig(baseInfo);
            vdiskConfig->EnableVDiskCooldownTimeout = Cfg->EnableVDiskCooldownTimeout;
            vdiskConfig->ReplPausedAtStart = Cfg->VDiskReplPausedAtStart;
            if (Cfg->ReplMaxQuantumBytes) {
                vdiskConfig->ReplMaxQuantumBytes = *Cfg->ReplMaxQuantumBytes;
            }
            if (Cfg->ReplMaxDonorNotReadyCount) {
                vdiskConfig->ReplMaxDonorNotReadyCount = *Cfg->ReplMaxDonorNotReadyCount;
            }
            vdiskConfig->EnableVPatch = EnableVPatch;
            vdiskConfig->DefaultHugeGarbagePerMille = DefaultHugeGarbagePerMille;
            vdiskConfig->HugeDefragFreeSpaceBorderPerMille = HugeDefragFreeSpaceBorderPerMille;
            vdiskConfig->MaxChunksToDefragInflight = MaxChunksToDefragInflight;
            vdiskConfig->FreshCompMaxInFlightWrites = FreshCompMaxInFlightWrites;
            vdiskConfig->FreshCompMaxInFlightReads = FreshCompMaxInFlightReads;
            vdiskConfig->HullCompMaxInFlightWrites = HullCompMaxInFlightWrites;
            vdiskConfig->HullCompMaxInFlightReads = HullCompMaxInFlightReads;
            vdiskConfig->HullCompFullCompPeriodSec = HullCompFullCompPeriodSec;
            vdiskConfig->HullCompThrottlerBytesRate = HullCompThrottlerBytesRate;
            vdiskConfig->GarbageThresholdToRunFullCompactionPerMille = GarbageThresholdToRunFullCompactionPerMille;
            vdiskConfig->HullCompFreeSpaceThresholdPerMille = HullCompFreeSpaceThresholdPerMille;
            vdiskConfig->HullCompEmergencyMaxSsts = HullCompEmergencyMaxSsts;
            vdiskConfig->HullCompEmergencyChunkReserve = HullCompEmergencyChunkReserve;
            vdiskConfig->HullCompEmergencyEnableAtColor = HullCompEmergencyEnableAtColor;
            vdiskConfig->MaxActiveCompactionsPerPDisk = MaxActiveCompactionsPerPDisk;
            vdiskConfig->DefragThrottlerBytesRate = DefragThrottlerBytesRate;
            vdiskConfig->EnableLocalSyncLogDataCutting = EnableLocalSyncLogDataCutting;
            vdiskConfig->SyncLogMaxDiskAmount = SyncLogMaxDiskAmount;
            vdiskConfig->SyncLogMaxMemAmount = SyncLogMaxMemAmount;

            if (deviceType == NPDisk::EDeviceType::DEVICE_TYPE_ROT) {
                vdiskConfig->EnableSyncLogChunkCompression = EnableSyncLogChunkCompressionHDD;
                vdiskConfig->MaxSyncLogChunksInFlight = MaxSyncLogChunksInFlightHDD;
            } else {
                vdiskConfig->EnableSyncLogChunkCompression = EnableSyncLogChunkCompressionSSD;
                vdiskConfig->MaxSyncLogChunksInFlight = MaxSyncLogChunksInFlightSSD;
            }

            vdiskConfig->ThrottlingDryRun = ThrottlingDryRun;
            vdiskConfig->ThrottlingMinLevel0SstCount = ThrottlingMinLevel0SstCount;
            vdiskConfig->ThrottlingMaxLevel0SstCount = ThrottlingMaxLevel0SstCount;
            vdiskConfig->ThrottlingMinInplacedSizeHDD = ThrottlingMinInplacedSizeHDD;
            vdiskConfig->ThrottlingMaxInplacedSizeHDD = ThrottlingMaxInplacedSizeHDD;
            vdiskConfig->ThrottlingMinInplacedSizeSSD = ThrottlingMinInplacedSizeSSD;
            vdiskConfig->ThrottlingMaxInplacedSizeSSD = ThrottlingMaxInplacedSizeSSD;
            vdiskConfig->ThrottlingMinOccupancyPerMille = ThrottlingMinOccupancyPerMille;
            vdiskConfig->ThrottlingMaxOccupancyPerMille = ThrottlingMaxOccupancyPerMille;
            vdiskConfig->ThrottlingMinLogChunkCount = ThrottlingMinLogChunkCount;
            vdiskConfig->ThrottlingMaxLogChunkCount = ThrottlingMaxLogChunkCount;

            vdiskConfig->MaxInProgressSyncCount = MaxInProgressSyncCount;
            vdiskConfig->EnablePhantomFlagStorage = EnablePhantomFlagStorage;
            vdiskConfig->EnablePersistentPhantomFlagStorage = EnablePersistentPhantomFlagStorage;
            vdiskConfig->PhantomFlagStorageLimit = PhantomFlagStorageLimitPerVDiskBytes;
            vdiskConfig->VolatilePhantomFlagStorageBlobSizeLimit = VolatilePhantomFlagStorageBlobSizeLimitBytes;
            vdiskConfig->EnableChecksumReadValidationOnVDisk = EnableChecksumReadValidationOnVDisk;
            vdiskConfig->EnableChecksumWriteValidationOnVDisk = EnableChecksumWriteValidationOnVDisk;
            vdiskConfig->EnableVDiskSectorPreparation = EnableVDiskSectorPreparation;
            vdiskConfig->EnableChunkKeeper = EnableChunkKeeper;
            vdiskConfig->SpaceReportPeriodSeconds = SpaceReportPeriodSeconds;

            vdiskConfig->CostMetricsParametersByMedia = CostMetricsParametersByMedia;

            vdiskConfig->FeatureFlags = *Cfg->FeatureFlags;

            if (Cfg->BlobStorageConfig->HasVDiskPerformanceSettings()) {
                for (auto &type : Cfg->BlobStorageConfig->GetVDiskPerformanceSettings().GetVDiskTypes()) {
                    if (type.HasPDiskType() && deviceType == PDiskTypeToPDiskType(type.GetPDiskType())) {
                        if (type.HasMinHugeBlobSizeInBytes()) {
                            vdiskConfig->MinHugeBlobInBytes = type.GetMinHugeBlobSizeInBytes();
                        }
                    }
                }
            }

            vdiskConfig->BalancingEnableSend = Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetEnableSend();
            vdiskConfig->BalancingEnableDelete = Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetEnableDelete();
            vdiskConfig->BalancingBalanceOnlyHugeBlobs = Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetBalanceOnlyHugeBlobs();
            vdiskConfig->BalancingJobGranularity = TDuration::MicroSeconds(Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetJobGranularityUs());
            vdiskConfig->BalancingBatchSize = Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetBatchSize();
            vdiskConfig->BalancingMaxToSendPerEpoch = Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetMaxToSendPerEpoch();
            vdiskConfig->BalancingMaxToDeletePerEpoch = Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetMaxToDeletePerEpoch();
            vdiskConfig->BalancingReadBatchTimeout = TDuration::MilliSeconds(Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetReadBatchTimeoutMs());
            vdiskConfig->BalancingSendBatchTimeout = TDuration::MilliSeconds(Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetSendBatchTimeoutMs());
            vdiskConfig->BalancingRequestBlobsOnMainTimeout = TDuration::MilliSeconds(Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetRequestBlobsOnMainTimeoutMs());
            vdiskConfig->BalancingDeleteBatchTimeout = TDuration::MilliSeconds(Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetDeleteBatchTimeoutMs());
            vdiskConfig->BalancingEpochTimeout = TDuration::MilliSeconds(Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetEpochTimeoutMs());
            vdiskConfig->BalancingTimeToSleepIfNothingToDo = TDuration::Seconds(Cfg->BlobStorageConfig->GetVDiskBalancingConfig().GetSecondsToSleepIfNothingToDo());

            vdiskConfig->GroupSizeInUnits = groupInfo->GroupSizeInUnits;

            vdiskConfig->EnableDeepScrubbing = EnableDeepScrubbing;

            vdiskConfig->EnableFreshSyncDataThrottling = EnableFreshSyncDataThrottling;

            // debug options
            if (Cfg->TinySyncLog) {
                vdiskConfig->SyncLogMaxDiskAmount = 1;
                vdiskConfig->SyncLogMaxMemAmount = 1;
            }

            if (Cfg->VDiskConfigPreprocessor) {
                Cfg->VDiskConfigPreprocessor(*vdiskConfig);
            }

            // Latched for this start from the record held right now. A pool value, including 0, replaces the global
            // one. A record that arrives later, even the BS_CONTROLLER one replacing a record read from the cache, does
            // not restart the VDisk: a new N is picked up by the next start (node or PDisk restart, TEvAskRestartVDisk).
            const ui32 numLeadingDisks = vdisk.Config.HasVDiskHeapAllocatorNumLeadingDisks()
                ? vdisk.Config.GetVDiskHeapAllocatorNumLeadingDisks()
                : VDiskHeapAllocatorNumLeadingDisks;
            const ui32 btreeLeadingDisks = vdisk.Config.HasVDiskFreshLogoBlobBTreeNumLeadingDisks()
                ? vdisk.Config.GetVDiskFreshLogoBlobBTreeNumLeadingDisks()
                : VDiskFreshLogoBlobBTreeNumLeadingDisks;
            const ui32 orderNumber = groupInfo->GetOrderNumber(TVDiskIdShort(vdiskId));
            vdiskConfig->UseFreshLogoBlobBTree = orderNumber < btreeLeadingDisks;
            vdiskConfig->UseHeapAllocator = Cfg->FeatureFlags->GetEnableVDiskHeapAllocator()
                && orderNumber < numLeadingDisks;

            // issue initial report to whiteboard before creating actor to avoid races
            Send(WhiteboardId, new NNodeWhiteboard::TEvWhiteboard::TEvVDiskStateUpdate(vdiskId, groupInfo->GetStoragePoolName(),
                vslotId.PDiskId, vslotId.VDiskSlotId, pdiskGuid, kind, donorMode, whiteboardInstanceGuid, std::move(donors), vdiskConfig->GroupSizeInUnits));
            vdisk.WhiteboardVDiskId.emplace(vdiskId);
            vdisk.WhiteboardInstanceGuid = whiteboardInstanceGuid;

            // create an actor
            actor.reset(CreateVDisk(vdiskConfig, groupInfo, AppData()->Counters));
        }

        const ui32 blobStorageExecutorPoolId =
            GetBlobStorageExecutorPoolId(vslotId.PDiskId).value_or(AppData()->SystemPoolId);
        const TActorId actorId = as->Register(actor.release(), TMailboxType::Revolving, blobStorageExecutorPoolId);
        as->RegisterLocalService(vdiskServiceId, actorId);
        VDiskIdByActor.try_emplace(actorId, vslotId);
        if (ddisk) {
            DDiskActors.emplace(actorId, vslotId);
        }

        YDB_LOG_DEBUG("StartLocalVDiskActor done",
            {"marker", "NW24"},
            {"VDiskId", vdisk.GetVDiskId()},
            {"VSlotId", vslotId},
            {"PDiskGuid", pdiskGuid},
            {"DDisk", ddisk},
            {"VDiskServiceId", vdiskServiceId},
            {"blobStorageExecutorPoolId", blobStorageExecutorPoolId});

        // for dynamic groups -- start state aggregator
        if (!ddisk && TGroupID(groupInfo->GroupID).ConfigurationType() == EGroupConfigurationType::Dynamic) {
            StartAggregator(vdiskServiceId, groupInfo->GroupID.GetRawId(), blobStorageExecutorPoolId);
        }

        Y_ABORT_UNLESS(vdisk.ScrubState == TVDiskRecord::EScrubState::IDLE);
        Y_ABORT_UNLESS(!vdisk.QuantumFinished.ByteSizeLong());
        Y_ABORT_UNLESS(!vdisk.ScrubCookie);

        vdisk.RuntimeData.emplace(TVDiskRecord::TRuntimeData{
            .GroupInfo = groupInfo,
            .ActorId = actorId,
            .ServiceId = vdiskServiceId,
            .OrderNumber = groupInfo->GetOrderNumber(TVDiskIdShort(vdiskId)),
            .DonorMode = donorMode,
            .ReadOnly = readOnly,
            .DDisk = ddisk,
        });

        if (!ddisk) {
            vdisk.Status = NKikimrBlobStorage::EVDiskStatus::INIT_PENDING;
            vdisk.ReportedVDiskStatus.reset();
            vdisk.ScrubCookie = scrubCookie;
            VDiskStatusChanged = true;
        }
    }

    void TNodeWarden::HandleGone(STATEFN_SIG) {
        std::optional<ui32> restartPDisk;
        if (auto it = DDiskActors.find(ev->Sender); it != DDiskActors.end()) {
            const auto slot = it->second;
            const ui32 pdiskId = slot.PDiskId;
            DDiskActors.erase(it);
            // A destroy may already have removed the local record.
            if (auto slay = SlayInFlight.find(slot); slay != SlayInFlight.end() && !slay->second.Round) {
                IssueSlay(slot, slay->second);
            }
            if (auto jt = PDiskRestartInFlight.find(pdiskId); jt != PDiskRestartInFlight.end()) {
                jt->second.WaitingFor.erase(ev->Sender);
                restartPDisk = pdiskId;
            }
        }
        if (const auto it = VDiskIdByActor.find(ev->Sender); it != VDiskIdByActor.end()) {
            const auto slot = it->second;
            VDiskIdByActor.erase(it);
            if (const auto jt = LocalVDisks.find(slot); jt != LocalVDisks.end()) {
                TVDiskRecord& vdisk = jt->second;
                if (vdisk.ShutdownActorId == ev->Sender) {
                    vdisk.ShutdownActorId = {};
                    vdisk.ShutdownPending = false;
                    if (std::exchange(vdisk.RestartAfterShutdown, false)) {
                        StartLocalVDiskActor(vdisk);
                    }
                }
            }
        }
        if (restartPDisk) {
            TrySendPDiskRestart(*restartPDisk);
        }
    }

    void TNodeWarden::ApplyServiceSetVDisks(const NKikimrBlobStorage::TNodeWardenServiceSet& serviceSet, bool isStatic) {
        THashMap<TPDiskKey, ui64> pdiskGuids;
        if (!isStatic) {
            for (const auto& pdisk : StaticServices.GetPDisks()) {
                pdiskGuids.emplace(pdisk, pdisk.GetPDiskGuid());
            }
            for (const auto& pdisk : DynamicServices.GetPDisks()) {
                pdiskGuids.emplace(pdisk, pdisk.GetPDiskGuid());
            }
        }
        for (const auto& vdisk : serviceSet.GetVDisks()) {
            const auto& loc = vdisk.GetVDiskLocation();
            if (!isStatic && loc.GetNodeID() == LocalNodeId && !vdisk.GetDoDestroy() && !vdisk.GetDoWipe()
                    && vdisk.GetEntityStatus() != NKikimrBlobStorage::DESTROY) {
                const auto it = pdiskGuids.find(TPDiskKey(loc.GetNodeID(), loc.GetPDiskID()));
                if (it == pdiskGuids.end() || it->second != loc.GetPDiskGuid()) {
                    YDB_LOG_NOTICE("Ignoring VDisk with unknown or superseded PDisk identity",
                        {"marker", "NW125"}, {"vdisk", vdisk});
                    ControllerServicesDropped = true;
                    continue;
                }
            }
            ApplyLocalVDiskInfo(vdisk);
        }
    }

    void TNodeWarden::ApplyLocalVDiskInfo(const NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk& vdisk) {
        // ApplyLocalVDiskInfo invocation may occur only in the following cases:
        //
        // 1. Starting and reading data from cache.
        // 2. Receiving RegisterNode response with comprehensive configuration.
        // 3. Processing GroupReconfigurationWipe command.
        // 4. Deleting VSlot during group reconfiguration or donor termination.
        // 5. Making VDisk a donor one.
        // 6. Updating VDisk generation when modifying group.
        // 7. Putting VDisk into or out of read-only
        // 8. Refreshing the VDisk settings, including the group size for donors.
        //
        // The main idea of this command is when VDisk is created, it does not change its configuration. It may be
        // wiped out several times, it may become a donor or read-only and then it may be destroyed. That is a possible life cycle
        // of a VDisk in the occupied slot. The heap-allocator knob is the exception: it is stored on the record and
        // latched the next time this VDisk starts, without restarting a running disk.

        if (!vdisk.HasVDiskID() || !vdisk.HasVDiskLocation()) {
            YDB_LOG_DEBUG_COMP_FAIL(BS_NODE, "weird VDisk configuration",
                {"marker", "NW30"},
                {"Record", vdisk});
            return;
        }

        const auto& loc = vdisk.GetVDiskLocation();
        if (loc.GetNodeID() != LocalNodeId) {
            if (TGroupID(vdisk.GetVDiskID().GetGroupID()).ConfigurationType() != EGroupConfigurationType::Static) {
                YDB_LOG_DEBUG_COMP_FAIL(BS_NODE, "incorrect NodeId in VDisk configuration",
                    {"marker", "NW31"},
                    {"Record", vdisk},
                    {"NodeId", LocalNodeId});
            }
            return;
        }

        const TVSlotId vslotId(loc);
        const auto [it, inserted] = LocalVDisks.try_emplace(vslotId);
        auto& record = it->second;
        if (!inserted) {
            // -- check that configuration did not change
        }

        record.Config.CopyFrom(vdisk);

        // Sticky runtime marker: if this node ever had a local dynamic VDisk for the group, keep subscribing
        // for its updates in RegisterNode even when proxy is not currently running. We don't need it after restart
        // so this flag is purely local.
        if (!vdisk.GetDoDestroy() && vdisk.GetEntityStatus() != NKikimrBlobStorage::EEntityStatus::DESTROY) {
            const ui32 groupId = vdisk.GetVDiskID().GetGroupID();
            if (TGroupID(groupId).ConfigurationType() == EGroupConfigurationType::Dynamic) {
                if (!std::exchange(Groups[groupId].MustSubscribe, true) && PipeClientId) {
                    // A delayed placement may arrive after RegisterNode has omitted this group.
                    // Subscribe on the current pipe as well as on subsequent reconnects.
                    SendToController(std::make_unique<TEvBlobStorage::TEvControllerGetGroup>(
                        LocalNodeId, &groupId, &groupId + 1));
                }
            }
        }

        const TPDiskKey pdiskKey(vslotId.NodeId, vslotId.PDiskId);
        const auto pdiskIt = LocalPDisks.find(pdiskKey);
        const bool pdiskMissing = pdiskIt == LocalPDisks.end()
            || pdiskIt->second.Record.GetPDiskGuid() != loc.GetPDiskGuid();
        if (vdisk.GetDoDestroy() || vdisk.GetEntityStatus() == NKikimrBlobStorage::EEntityStatus::DESTROY) {
            if (record.UnderlyingPDiskDestroyed || pdiskMissing) {
                PoisonLocalVDisk(record);
                SlayInFlight.erase(vslotId);
                SendVDiskReport(vslotId, record.GetVDiskId(), NKikimrBlobStorage::TEvControllerNodeReport::DESTROYED);
                record.UnderlyingPDiskDestroyed = false;
            } else {
                Slay(record, ESlayAction::DESTROY);
            }
            DestroyLocalVDisk(record);
            LocalVDisks.erase(it);
            ApplyServiceSetPDisks(); // destroy unneeded PDisk actors
        } else if (vdisk.GetDoWipe()) {
            if (pdiskMissing) {
                PoisonLocalVDisk(record);
                SlayInFlight.erase(vslotId);
                SendVDiskReport(vslotId, record.GetVDiskId(), NKikimrBlobStorage::TEvControllerNodeReport::WIPED);
                record.UnderlyingPDiskDestroyed = false;
            } else {
                Slay(record, ESlayAction::WIPE);
            }
        } else if (!record.RuntimeData) {
            StartLocalVDiskActor(record);
        } else if (record.RuntimeData->DonorMode < record.Config.HasDonorMode() || record.RuntimeData->ReadOnly != record.Config.GetReadOnly()) {
            PoisonLocalVDisk(record);
            StartLocalVDiskActor(record);
        } else if (record.RuntimeData->DonorMode && vdisk.HasGroupSizeInUnits()) {
            auto& runtime = *record.RuntimeData;
            if (runtime.GroupInfo->GroupSizeInUnits != vdisk.GetGroupSizeInUnits()) {
                const TVDiskID donorId = record.GetVDiskId();
                auto info = MakeIntrusive<TBlobStorageGroupInfo>(runtime.GroupInfo, donorId, TActorId());
                info->GroupSizeInUnits = vdisk.GetGroupSizeInUnits();
                runtime.GroupInfo = std::move(info);
                Send(runtime.ServiceId, NActors::NewEvent<TEvVGenerationChange>(donorId, runtime.GroupInfo));
            }
        }
    }

    void TNodeWarden::Slay(TVDiskRecord& vdisk, ESlayAction action) {
        const TVSlotId vslotId = vdisk.GetVSlotId();
        const TVDiskID vdiskId = vdisk.GetVDiskId();
        YDB_LOG_INFO("Slay",
            {"marker", "NW33"},
            {"VDiskId", vdiskId},
            {"VSlotId", vslotId},
            {"action", action == ESlayAction::DESTROY ? "destroy" : "wipe"},
            {"slayInFlight", SlayInFlight.contains(vslotId)});

        if (auto it = SlayInFlight.find(vslotId); it != SlayInFlight.end()) {
            if (!it->second.VDiskId.SameExceptGeneration(vdiskId)) {
                YDB_LOG_ERROR("Slay VDiskId mismatch",
                    {"marker", "NW113"},
                    {"existingVDiskId", it->second.VDiskId},
                    {"incomingVDiskId", vdiskId},
                    {"VSlotId", vslotId});
                return;
            }

            const bool upgradeToDestroy = action == ESlayAction::DESTROY &&
                it->second.Action != ESlayAction::DESTROY;
            it->second.VDiskId = vdiskId;
            if (action == ESlayAction::DESTROY) {
                it->second.Action = ESlayAction::DESTROY;
            }
            if (upgradeToDestroy) {
                it->second.RetryDelay = SlayRetryInitialDelay;
                IssueSlay(vslotId, it->second);
            }
        } else {
            PoisonLocalVDisk(vdisk);
            auto [insertedIt, inserted] = SlayInFlight.emplace(vslotId, TSlayInFlight{
                .VDiskId = vdiskId,
                .Action = action,
            });
            Y_ABORT_UNLESS(inserted);
            IssueSlay(vslotId, insertedIt->second);
        }
    }

    void TNodeWarden::IssueSlay(const TVSlotId& vslotId, TSlayInFlight& slay) {
        // PDisk cannot see direct writes. Keep the slot fenced without starting a
        // slay round or its retry timer until DDisk and its PersistentBuffer drain.
        if (!slay.Round) {
            for (const auto& [actorId, slot] : DDiskActors) {
                if (slot == vslotId) {
                    return;
                }
            }
        }

        const ui64 round = NextLocalPDiskInitOwnerRound();
        slay.Round = round;

        Send(MakeBlobStoragePDiskID(vslotId.NodeId, vslotId.PDiskId),
            NActors::NewEvent<NPDisk::TEvSlay>(slay.VDiskId, round, vslotId.PDiskId, vslotId.VDiskSlotId));
        Schedule(slay.RetryDelay,
            NActors::NewEvent<TEvPrivate::TEvRetrySlay>(vslotId.NodeId, vslotId.PDiskId, vslotId.VDiskSlotId, round,
                TEvPrivate::TEvRetrySlay::EReason::UNCONFIRMED));
        slay.RetryDelay = Min(slay.RetryDelay * 2, TDuration::Minutes(1));
    }

    void TNodeWarden::Handle(TEvBlobStorage::TEvAskRestartVDisk::TPtr ev) {
        const auto pDiskId = ev->Get()->PDiskId;
        const auto& vDiskId = ev->Get()->VDiskId;
        const auto nodeId = SelfId().NodeId();  // Skeleton and NodeWarden are on the same node
        TVSlotId slotId(nodeId, pDiskId, 0);

        for (auto it = LocalVDisks.lower_bound(slotId); it != LocalVDisks.end() && it->first.NodeId == nodeId && it->first.PDiskId == pDiskId; ++it) {
            auto& record = it->second;
            if (record.GetVDiskId() == vDiskId) {
                PoisonLocalVDisk(record);
                StartLocalVDiskActor(record);
                break;
            }
        }
    }

    void TNodeWarden::Handle(TEvBlobStorage::TEvDropDonor::TPtr ev) {
        auto *msg = ev->Get();
        const TVSlotId vslotId(msg->NodeId, msg->PDiskId, msg->VSlotId);
        YDB_LOG_INFO("TEvDropDonor",
            {"marker", "NW34"},
            {"VSlotId", vslotId},
            {"VDiskId", msg->VDiskId});
        SendDropDonorQuery(msg->NodeId, msg->PDiskId, msg->VSlotId, msg->VDiskId);

        if (const auto it = LocalVDisks.find(vslotId); it != LocalVDisks.end()) {
            const auto& vdisk = it->second;
            if (vdisk.WhiteboardVDiskId) {
                NKikimrBlobStorage::TVSlotId id;
                vslotId.Serialize(&id);
                Send(WhiteboardId, NActors::NewEvent<NNodeWhiteboard::TEvWhiteboard::TEvVDiskDropDonors>(*vdisk.WhiteboardVDiskId,
                    vdisk.WhiteboardInstanceGuid, std::vector<NKikimrBlobStorage::TVSlotId>{id}));
            }
        }
    }

    void TNodeWarden::UpdateGroupInfoForDisk(TVDiskRecord& vdisk, const TIntrusivePtr<TBlobStorageGroupInfo>& newInfo) {
        if (!vdisk.RuntimeData) {
            return;
        }
        if (newInfo->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::DONE || !newInfo->GetTotalVDisksNum()) {
            // group has no VDisks anymore (it is decommitted, or it has lost its inline pile), they will be deleted soon
            return;
        }

        TIntrusivePtr<TBlobStorageGroupInfo>& currentInfo = vdisk.RuntimeData->GroupInfo;
        Y_ABORT_UNLESS(newInfo->GroupID == currentInfo->GroupID);

        const ui32 orderNumber = vdisk.RuntimeData->OrderNumber;
        const TActorId vdiskServiceId = vdisk.RuntimeData->ServiceId;

        if (newInfo->GetActorId(orderNumber) != vdiskServiceId) {
            // this disk is in donor mode, we don't care about generation change; donor modes are operated by BSC solely
            return;
        }

        ui32 failRealm = vdisk.GetVDiskId().FailRealm;
        bool wasFailed = currentInfo->IsFailRealmExcluded(failRealm);
        bool isFailed = newInfo->IsFailRealmExcluded(failRealm);
        if (wasFailed != isFailed) {
            PoisonLocalVDisk(vdisk);
            // Keep receiving group updates while the previous incarnation is shutting down.
            Groups.at(vdisk.GetGroupId()).VDisksOfGroup.PushBack(&vdisk);
            StartLocalVDiskActor(vdisk);
            return;
        }

        // update generation and send update message
        currentInfo = newInfo;
        const TVDiskID newVDiskId = currentInfo->GetVDiskId(orderNumber);
        vdisk.WhiteboardVDiskId.emplace(newVDiskId);
        Send(vdiskServiceId, NActors::NewEvent<TEvVGenerationChange>(newVDiskId, currentInfo));
    }

} // NKikimr::NStorage
