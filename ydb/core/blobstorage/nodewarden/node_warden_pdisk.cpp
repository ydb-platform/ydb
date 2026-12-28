#include "node_warden.h"
#include "node_warden_events.h"
#include "node_warden_impl.h"
#include "distconf.h"
#include "distconf_quorum.h"

#include <ydb/core/blobstorage/base/infer_pdisk_slot_count_settings.h>
#include <ydb/core/blobstorage/crypto/default.h>
#include <ydb/library/pdisk_io/file_params.h>
#include <ydb/library/pdisk_io/wcache.h>
#include <google/protobuf/wire_format_lite.h>

#include <util/generic/vector.h>
#include <util/string/builder.h>
#include <util/string/split.h>

#include <optional>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {
    static constexpr TDuration TemporaryPDiskIdleTimeout = TDuration::Minutes(1);

    static ui32 CalculateExpectedSlotCountFromSlotSize(ui64 driveSize, ui64 slotSizeInBytes, ui32 maxSlots) {
        Y_ABORT_UNLESS(driveSize);
        Y_ABORT_UNLESS(slotSizeInBytes);

        ui64 slotCount = driveSize / slotSizeInBytes;
        if (maxSlots) {
            slotCount = Min(slotCount, ui64(maxSlots));
        }
        return slotCount > ui64(Max<ui32>())
            ? Max<ui32>()
            : static_cast<ui32>(slotCount);
    }

    void TNodeWarden::InferPDiskSlotCount(TIntrusivePtr<TPDiskConfig> pdiskConfig, ui64 driveSize, ui64 unitSizeInBytes,
            ui32 maxSlots, bool useFixedVDiskSlotSize) {
        Y_ABORT_UNLESS(driveSize);
        Y_ABORT_UNLESS(unitSizeInBytes);

        if (useFixedVDiskSlotSize) {
            const ui64 capacityUnits = driveSize / unitSizeInBytes;
            const ui32 slotLimit = maxSlots ? maxSlots : 16;
            pdiskConfig->ExpectedSlotSize = unitSizeInBytes;
            pdiskConfig->ExpectedSlotCount = Min(capacityUnits, ui64(slotLimit));
            pdiskConfig->SlotSizeInUnits = Max(ui64{1}, Min(capacityUnits / slotLimit, ui64(Max<ui32>())));
            return;
        }

        pdiskConfig->ExpectedSlotSize = 0;
        const double slotCount = lround(double(driveSize) / unitSizeInBytes);
        ui32 slotSizeInUnits = 1u;

        maxSlots = maxSlots ? maxSlots : 16;
        while (lround(slotCount/slotSizeInUnits) > maxSlots) {
            slotSizeInUnits *= 2;
        }

        pdiskConfig->ExpectedSlotCount = Max(1u, (ui32)lround(slotCount/slotSizeInUnits));
        pdiskConfig->SlotSizeInUnits = slotSizeInUnits;
    }

    void TNodeWarden::UpdateBlobStorageExecutorPoolMapping() {
        if (Cfg->BlobStorageExecutorPoolIds.empty()) {
            return;
        }

        // Runs right after the service-set merge and conflict reconciliation, before obsolete
        // PDisks are destroyed and their replacements are started. Free pool slots for disks
        // that are no longer configured before either operation.
        THashSet<ui32> pdiskIds;
        for (const auto& pdisk : StaticServices.GetPDisks()) {
            pdiskIds.insert(pdisk.GetPDiskID());
        }
        for (const auto& pdisk : DynamicServices.GetPDisks()) {
            pdiskIds.insert(pdisk.GetPDiskID());
        }
        PDiskToBlobStorageExecutorPool.RetainConfiguredPDisks(pdiskIds);
    }

    std::optional<ui32> TNodeWarden::GetBlobStorageExecutorPoolId(ui32 pdiskId) {
        if (Cfg->BlobStorageExecutorPoolIds.empty()) {
            return std::nullopt;
        }
        return PDiskToBlobStorageExecutorPool.AcquirePoolId(Cfg->BlobStorageExecutorPoolIds, pdiskId);
    }

    void TNodeWarden::ApplyBlobStorageExecutorPoolAffinity(const TIntrusivePtr<TPDiskConfig>& pdiskConfig,
            std::optional<ui32> blobStorageExecutorPoolId) {
        if (!blobStorageExecutorPoolId) {
            return;
        }

        std::optional<TCpuMask> affinity =
            ActorContext().ActorSystem()->GetExecutorPoolAffinity(*blobStorageExecutorPoolId);
        if (affinity) {
            pdiskConfig->BlobStorageExecutorPoolAffinity = std::move(*affinity);
        }
    }

    TIntrusivePtr<TPDiskConfig> TNodeWarden::CreatePDiskConfig(
            const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& pdisk, TString *configWarning) {
        if (configWarning) {
            configWarning->clear();
        }

        const TString& path = pdisk.GetPath();
        const ui64 pdiskGuid = pdisk.GetPDiskGuid();
        const ui32 pdiskID = pdisk.GetPDiskID();
        const ui64 pdiskCategory = pdisk.GetPDiskCategory();
        const NPDisk::EDeviceType deviceType = TPDiskCategory(pdiskCategory).Type();

        const ui64 inMemoryForTestsBufferBytes = pdisk.GetInMemoryForTestsBufferBytes();
        Y_VERIFY_S(!inMemoryForTestsBufferBytes, "InMemory PDisk is deprecated, use SectorMap instead");

        TIntrusivePtr<TPDiskConfig> pdiskConfig = new TPDiskConfig(path, pdiskGuid, pdiskID, pdiskCategory, Cfg->FeatureFlags.get());
        pdiskConfig->StartOwnerRound = NextLocalPDiskInitOwnerRound();
        if (pdisk.HasManagementStage()) {
            pdiskConfig->SerialManagementStage = pdisk.GetManagementStage();
        }
        if (pdisk.HasSpaceColorBorder()) {
            pdiskConfig->SpaceColorBorder = pdisk.GetSpaceColorBorder();
        } else {
            pdiskConfig->SpaceColorBorder = NKikimrBlobStorage::TPDiskSpaceColor::CYAN;
        }
        auto apply = [&](const NKikimrBlobStorage::TPDiskConfig& cfg, TStringBuf source) {
            if (auto error = pdiskConfig->Apply(&cfg)) {
                YDB_LOG_WARN("Ignoring invalid PDisk scheduler weights",
                    {"marker", "NW129"},
                    {"PDiskId", pdiskID},
                    {"path", path},
                    {"source", source},
                    {"error", *error});
                if (configWarning && configWarning->empty()) {
                    *configWarning = TStringBuilder() << "Ignoring scheduler weights from " << source
                        << " because " << *error;
                }
            }
        };
        if (pdisk.HasPDiskConfig()) {
            apply(pdisk.GetPDiskConfig(), "PDiskConfig");
        }
        apply(Cfg->PDiskConfigOverlay, "PDiskConfigOverlay");
        if (pdisk.HasExpectedSerial()) {
            pdiskConfig->ExpectedSerial = pdisk.GetExpectedSerial();
        }
        pdiskConfig->MaxCommonLogChunks = deviceType == NPDisk::DEVICE_TYPE_ROT ?
            MaxCommonLogChunksHDD : MaxCommonLogChunksSSD;
        pdiskConfig->CommonStaticLogChunks = CommonStaticLogChunks;

        if (pdisk.HasReadOnly()) {
            pdiskConfig->ReadOnly = pdisk.GetReadOnly();
        }

        // Path scheme: "SectorMap:unique_name[:size_GiB[:disk_mode[:lz4|snappy|none]]]".
        // Compression defaults to LZ4 and is fixed for the lifetime of the map.
        if (path.Contains(":")) {
            TVector<TString> splitted;
            size_t tokenCount = Split(path, ":", splitted);

            if (splitted[0] == "SectorMap") {
                Y_ABORT_UNLESS(tokenCount >= 2);
                ui32 defaultSizeGb = 100;
                ui64 size = (ui64)defaultSizeGb << 30;
                if (splitted.size() >= 3) {
                    ui64 minSize = (ui64)100 << 30;
                    if (pdiskConfig->FeatureFlags.GetEnableSmallDiskOptimization()) {
                        minSize = (32ull << 20) * 256; // we need at least 256 chunks
                    }
                    size = Max(minSize, (ui64)FromStringWithDefault<ui32>(splitted[2], defaultSizeGb) << 30);
                }

                auto diskMode = NPDisk::NSectorMap::DM_NONE;
                if (splitted.size() >= 4) {
                    diskMode = NPDisk::NSectorMap::DiskModeFromString(splitted[3]);
                }

                const auto [it, inserted] = Cfg->SectorMaps.try_emplace(path);
                TIntrusivePtr<NPDisk::TSectorMap>& map = it->second;
                if (inserted) {
                    const std::optional<NPDisk::NSectorMap::ECompression> compression =
                        NPDisk::NSectorMap::TryGetCompressionFromPath(path);
                    Y_ABORT_UNLESS(compression, "Invalid SectorMap compression in path: %s", path.c_str());
                    map = MakeIntrusive<NPDisk::TSectorMap>(size, diskMode, *compression);
                    map->ZeroInit(1000); // Format PDisk
                }

                bool found = false;
                for (const auto& drive : MockDevicesConfig.GetDevices()) {
                    if (drive.GetPath() == path) {
                        // PDisk may already be reading the serial of an existing map during startup.
                        if (inserted) {
                            map->Serial = drive.GetSerialNumber();
                        }
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    auto *p = MockDevicesConfig.AddDevices();
                    p->SetPath(path);
                    p->SetSerialNumber(map->Serial);
                    p->SetFirmwareRevision("rev.1");
                    p->SetModelNumber("SectorMap");
                    p->SetDeviceType(NKikimrBlobStorage::NVME);
                    p->SetSize(map->DeviceSize);
                    p->SetIsMock(true);

                    TString data;
                    google::protobuf::TextFormat::PrintToString(MockDevicesConfig, &data);
                    try {
                        TFile f(MockDevicesPath, CreateAlways | WrOnly);
                        f.Write(data.data(), data.size());
                        f.Flush();
                    } catch (TFileError ex) {
                        YDB_LOG_WARN("Can't write new MockDevicesConfig to file",
                            {"marker", "NW89"},
                            {"path", MockDevicesPath});
                    }
                }
            } else if (splitted[0] == "Serial") {
                ;
            } else if (splitted[0] == "PCIe") {
                ;
            } else {
                YDB_LOG_ERROR("Unknown pdisk path scheme",
                    {"marker", "NW27"},
                    {"path", path});
            }
        }

        // testlib uses SectorMap with fs-style path like "/place/vartmp/tmpAMjsJ0/pdisk_1.dat"
        if (auto it = Cfg->SectorMaps.find(path); it != Cfg->SectorMaps.end()) {
            pdiskConfig->SectorMap = it->second;
            pdiskConfig->FeatureFlags.SetEnablePDiskDataEncryption(!pdiskConfig->SectorMap);
        }

        const bool hasChunkSize = (pdisk.HasPDiskConfig() && pdisk.GetPDiskConfig().HasChunkSize())
            || Cfg->PDiskConfigOverlay.HasChunkSize();
        if (hasChunkSize && pdiskConfig->PhysicalChunkSize) {
            const TString warning = TStringBuilder()
                << "PDiskConfig has both ChunkSize and PhysicalChunkSize; "
                << "ignoring PhysicalChunkSize, the physical size is derived from ChunkSize"
                << " ChunkSize# " << pdiskConfig->ChunkSize
                << " PhysicalChunkSize# " << pdiskConfig->PhysicalChunkSize;
            YDB_LOG_WARN("PDiskConfig has both ChunkSize and PhysicalChunkSize",
                {"marker", "NW119"},
                {"PDiskId", pdiskID},
                {"path", path},
                {"chunkSize", pdiskConfig->ChunkSize},
                {"physicalChunkSize", pdiskConfig->PhysicalChunkSize});
            if (configWarning && configWarning->empty()) {
                *configWarning = warning;
            }
            pdiskConfig->PhysicalChunkSize = 0;
        }

        const bool hasExpectedSlotCount = pdiskConfig->ExpectedSlotCount != 0;
        const bool hasSlotSizeInUnits = pdiskConfig->SlotSizeInUnits != 0;
        const bool hasExpectedSlotSize = pdiskConfig->ExpectedSlotSize != 0;
        const bool hasMaxSlots = pdiskConfig->MaxSlots != 0;
        if (hasExpectedSlotSize && (hasExpectedSlotCount || hasSlotSizeInUnits)) {
            const TString warning = TStringBuilder()
                << "PDiskConfig has ExpectedSlotSize with ExpectedSlotCount or SlotSizeInUnits; "
                << "ExpectedSlotSize and MaxSlots take precedence for slot count calculation "
                << "when MaxSlots is set and drive size is available"
                << " ExpectedSlotCount# " << pdiskConfig->ExpectedSlotCount
                << " SlotSizeInUnits# " << pdiskConfig->SlotSizeInUnits
                << " ExpectedSlotSize# " << pdiskConfig->ExpectedSlotSize
                << " MaxSlots# " << pdiskConfig->MaxSlots;
            YDB_LOG_ERROR("PDiskConfig has ExpectedSlotSize with ExpectedSlotCount or SlotSizeInUnits",
                {"marker", "NW113"},
                {"PDiskId", pdiskID},
                {"path", path},
                {"expectedSlotCount", pdiskConfig->ExpectedSlotCount},
                {"slotSizeInUnits", pdiskConfig->SlotSizeInUnits},
                {"expectedSlotSize", pdiskConfig->ExpectedSlotSize},
                {"maxSlots", pdiskConfig->MaxSlots});
            if (configWarning) {
                *configWarning = warning;
            }
        }
        if (hasExpectedSlotSize && !hasMaxSlots) {
            const TString warning = TStringBuilder()
                << "PDiskConfig has ExpectedSlotSize without MaxSlots; "
                << "ignoring ExpectedSlotSize, explicit slot settings remain in effect"
                << " ExpectedSlotSize# " << pdiskConfig->ExpectedSlotSize;
            YDB_LOG_ERROR("PDiskConfig has ExpectedSlotSize without MaxSlots",
                {"marker", "NW117"},
                {"PDiskId", pdiskID},
                {"path", path},
                {"expectedSlotSize", pdiskConfig->ExpectedSlotSize});
            if (configWarning && configWarning->empty()) {
                *configWarning = warning;
            }
            // slot count cannot be derived without MaxSlots, so do not switch the PDisk to
            // fixed-size slot quotas either: behave as if ExpectedSlotSize was not set
            pdiskConfig->ExpectedSlotSize = 0;
        }

        std::optional<ui64> driveSize;
        TString driveSizeDetails;
        auto getDriveSize = [&] {
            if (driveSize) {
                return *driveSize;
            }

            ui64 size = 0;
            TStringStream outDetails;
            if (pdiskConfig->SectorMap) {
                size = pdiskConfig->SectorMap->DeviceSize;
                outDetails << "drive size obtained from SectorMap";
            } else if (std::optional<NPDisk::TDriveData> data = NPDisk::GetDriveData(path, &outDetails)) {
                size = data->Size;
            }
            driveSizeDetails = outDetails.Str();
            driveSize = size;
            return size;
        };

        bool validInferSettings = true;
        if (auto error = ValidateInferPDiskSlotCountSettings(
                InferPDiskSlotCountSettings, "BlobStorageConfig.InferPDiskSlotCountSettings")) {
            validInferSettings = false;
            YDB_LOG_ERROR("Invalid InferPDiskSlotCountSettings",
                {"marker", "NW114"},
                {"PDiskId", pdiskID},
                {"path", path},
                {"error", *error});
            if (configWarning && configWarning->empty()) {
                *configWarning = *error;
            }
        }

        auto inferSettings = TInferPDiskSlotCountSettingsForDriveType(InferPDiskSlotCountSettings, deviceType);
        if (pdiskConfig->ExpectedSlotSize) {
            pdiskConfig->ExpectedSlotCount = 0;
            pdiskConfig->SlotSizeInUnits = 0;
            if (const ui64 size = getDriveSize(); !size) {
                YDB_LOG_ERROR("Unable to determine drive size for calculating PDisk slot count",
                    {"marker", "NW115"},
                    {"path", path},
                    {"expectedSlotSize", pdiskConfig->ExpectedSlotSize},
                    {"details", driveSizeDetails});
            } else {
                pdiskConfig->ExpectedSlotCount = CalculateExpectedSlotCountFromSlotSize(
                    size, pdiskConfig->ExpectedSlotSize, pdiskConfig->MaxSlots);
                if (!pdiskConfig->ExpectedSlotCount) {
                    const TString warning = TStringBuilder()
                        << "Drive is smaller than ExpectedSlotSize, slot count is not materialized"
                        << " ExpectedSlotSize# " << pdiskConfig->ExpectedSlotSize
                        << " DriveSize# " << size;
                    YDB_LOG_ERROR("Drive is smaller than ExpectedSlotSize",
                        {"marker", "NW118"},
                        {"PDiskId", pdiskID},
                        {"path", path},
                        {"expectedSlotSize", pdiskConfig->ExpectedSlotSize},
                        {"driveSize", size});
                    if (configWarning && configWarning->empty()) {
                        *configWarning = warning;
                    }
                }
                YDB_LOG_DEBUG("Calculated PDisk slot count from expected slot size",
                    {"marker", "NW102"},
                    {"path", path},
                    {"slotCount", pdiskConfig->ExpectedSlotCount},
                    {"expectedSlotSize", pdiskConfig->ExpectedSlotSize},
                    {"fromDriveSize", size},
                    {"fromMaxSlots", pdiskConfig->MaxSlots});
            }
        } else if (validInferSettings && inferSettings.SlotSize) {
            if ((pdiskConfig->ExpectedSlotCount || pdiskConfig->SlotSizeInUnits)
                    && !inferSettings.PreferInferredSettingsOverExplicit) {
                YDB_LOG_DEBUG("Skipped inferring PDisk slot count from slot size, using explicit settings",
                    {"marker", "NW102"},
                    {"path", path},
                    {"slotCount", pdiskConfig->ExpectedSlotCount},
                    {"slotSizeInUnits", pdiskConfig->SlotSizeInUnits},
                    {"fromSlotSize", inferSettings.SlotSize});
            } else {
                const ui64 size = getDriveSize();
                if (!size) {
                    YDB_LOG_ERROR("Unable to determine drive size for calculating PDisk slot count",
                        {"marker", "NW116"},
                        {"path", path},
                        {"slotSize", inferSettings.SlotSize},
                        {"details", driveSizeDetails});
                } else {
                    pdiskConfig->ExpectedSlotSize = inferSettings.SlotSize;
                    pdiskConfig->ExpectedSlotCount = CalculateExpectedSlotCountFromSlotSize(
                        size, inferSettings.SlotSize, inferSettings.MaxSlots);
                    pdiskConfig->SlotSizeInUnits = 0;
                    YDB_LOG_DEBUG("Calculated PDisk slot count from inferred slot size",
                        {"marker", "NW102"},
                        {"path", path},
                        {"slotCount", pdiskConfig->ExpectedSlotCount},
                        {"slotSize", inferSettings.SlotSize},
                        {"fromDriveSize", size},
                        {"fromMaxSlots", inferSettings.MaxSlots});
                }
            }
        } else if (!validInferSettings || !inferSettings) {
            YDB_LOG_DEBUG("Inferring PDisk slot count not configured",
                {"marker", "NW102"},
                {"path", path},
                {"slotCount", pdiskConfig->ExpectedSlotCount},
                {"slotSizeInUnits", pdiskConfig->SlotSizeInUnits});
        } else if (pdiskConfig->ExpectedSlotCount != 0 && !inferSettings.PreferInferredSettingsOverExplicit) {
            YDB_LOG_DEBUG("Skipped inferring PDisk slot count, using explicit settings",
                {"marker", "NW102"},
                {"path", path},
                {"slotCount", pdiskConfig->ExpectedSlotCount},
                {"slotSizeInUnits", pdiskConfig->SlotSizeInUnits});
        } else {
            const ui64 size = getDriveSize();
            if (!size) {
                YDB_LOG_ERROR("Unable to determine drive size for inferring PDisk slot count",
                    {"marker", "NW96"},
                    {"path", path},
                    {"details", driveSizeDetails});
            } else {
                InferPDiskSlotCount(pdiskConfig, size, inferSettings.UnitSize, inferSettings.MaxSlots, UseFixedVDiskSlotSize);
                YDB_LOG_DEBUG("Inferred PDisk slot count",
                    {"marker", "NW102"},
                    {"path", path},
                    {"slotCount", pdiskConfig->ExpectedSlotCount},
                    {"slotSizeInUnits", pdiskConfig->SlotSizeInUnits},
                    {"expectedSlotSize", pdiskConfig->ExpectedSlotSize},
                    {"fromDriveSize", size},
                    {"fromUnitSize", inferSettings.UnitSize},
                    {"fromMaxSlots", inferSettings.MaxSlots});
            }
        }

        const NPDisk::TMainKey& pdiskKey = Cfg->PDiskKey;
        TString keyPrintSalt = "@N2#_lW19)2-31!iifI@n1178349617";
        pdiskConfig->HashedMainKey.resize(pdiskKey.Keys.size());
        for (ui32 i = 0; i < pdiskKey.Keys.size(); ++i) {
            THashCalculator hasher;
            hasher.Hash(keyPrintSalt.Detach(), keyPrintSalt.size());
            hasher.Hash(&pdiskKey.Keys[i], sizeof(pdiskKey.Keys[i]));
            pdiskConfig->HashedMainKey[i] = TStringBuilder() << Hex(hasher.GetHashResult(), HF_ADDX);
        }

        return pdiskConfig;
    }

    void TNodeWarden::StartLocalPDisk(const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& pdisk, bool temporary) {
        const TString& path = pdisk.GetPath();
        if (const auto it = PDiskByPath.find(path); it != PDiskByPath.end()) {
            Y_ABORT_UNLESS(!temporary);
            if (it->second.Releasing) { // have to wait until the previous PDisk unlocks the device
                PDisksWaitingToStart.insert(pdisk.GetPDiskID());
                it->second.Pending = pdisk;
                return;
            }
            const auto jt = LocalPDisks.find(it->second.RunningPDiskId);
            Y_ABORT_UNLESS(jt != LocalPDisks.end());
            TPDiskRecord& record = jt->second;
            if (record.Temporary) { // this is temporary PDisk spinning, have to wait for it to finish
                PDisksWaitingToStart.insert(pdisk.GetPDiskID());
                it->second.Pending = pdisk;
                if (!record.RefCount) {
                    DestroyLocalPDisk(jt->first.PDiskId);
                }
            } else { // incorrect configuration: we are trying to start two different PDisks with the same path
                YDB_LOG_ERROR("Starting two PDisks with the same path",
                    {"marker", "NW48"},
                    {"path", path},
                    {"existingPDiskId", jt->first.PDiskId},
                    {"newPDiskId", pdisk.GetPDiskID()});
            }
            return;
        }

        const TPDiskKey key(pdisk.GetNodeID(), pdisk.GetPDiskID());
        auto [it, inserted] = LocalPDisks.try_emplace(key, pdisk);
        TPDiskRecord& record = it->second;
        if (inserted) {
            const auto [_, inserted] = PDiskByPath.emplace(path, TPDiskByPathInfo{.RunningPDiskId = key});
            Y_DEBUG_ABORT_UNLESS(inserted);
            record.Temporary = temporary;
        } else {
            Y_ABORT_UNLESS(record.Record.GetPDiskGuid() == pdisk.GetPDiskGuid());
            Y_ABORT_UNLESS(!record.Temporary);
            Y_ABORT_UNLESS(!temporary);
            return;
        }

        TPDiskCategory category(record.Record.GetPDiskCategory());
        if (const auto it = ReplPDiskRates.find(category.Type()); it != ReplPDiskRates.end()) {
            record.ReplPDiskReadQuoter = std::make_shared<TReplQuoter>(it->second.ReadBytesPerSecond);
            record.ReplPDiskWriteQuoter = std::make_shared<TReplQuoter>(it->second.WriteBytesPerSecond);
        }

        const ui32 pdiskID = pdisk.GetPDiskID();
        const std::optional<ui32> assignedExecutorPoolId =
            temporary ? std::optional<ui32>() : GetBlobStorageExecutorPoolId(pdiskID);
        const ui32 blobStorageExecutorPoolId = assignedExecutorPoolId.value_or(AppData()->SystemPoolId);

        auto pdiskConfig = CreatePDiskConfig(pdisk, &record.PDiskConfigWarning);
        if (temporary) {
            pdiskConfig->MetadataOnly = true;
        } else {
            ApplyBlobStorageExecutorPoolAffinity(pdiskConfig, assignedExecutorPoolId);
        }
        record.ExpectedSlotCount = pdiskConfig->ExpectedSlotCount;
        record.SlotSizeInUnits = pdiskConfig->SlotSizeInUnits;
        record.ExpectedSlotSize = pdiskConfig->ExpectedSlotSize;

        YDB_LOG_DEBUG("StartLocalPDisk",
            {"marker", "NW04"},
            {"nodeId", key.NodeId},
            {"PDiskId", key.PDiskId},
            {"path", TString(TStringBuilder() << '"' << pdisk.GetPath() << '"')},
            {"PDiskCategory", TPDiskCategory(record.Record.GetPDiskCategory())},
            {"expectedSlotCount", record.ExpectedSlotCount},
            {"slotSizeInUnits", record.SlotSizeInUnits},
            {"expectedSlotSize", record.ExpectedSlotSize},
            {"temporary", temporary},
            {"blobStorageExecutorPoolId", blobStorageExecutorPoolId});

        const ui64 pdiskGuid = pdisk.GetPDiskGuid();
        const ui64 pdiskCategory = pdisk.GetPDiskCategory();
        Cfg->PDiskKey.Initialize();
        auto* subsystem = ActorContext().ActorSystem()->GetSubSystem<IPDiskSubsystem>();
        Y_ABORT_UNLESS(subsystem, "IPDiskSubsystem is not registered");
        subsystem->Start(ActorContext(), pdiskID, pdiskConfig, Cfg->PDiskKey,
            blobStorageExecutorPoolId, LocalNodeId);
        if (!temporary) {
            Send(WhiteboardId, new NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateUpdate(pdiskID, path, pdiskGuid, pdiskCategory));
            Send(WhiteboardId, NActors::NewEvent<NNodeWhiteboard::TEvWhiteboard::TEvSystemStateAddRole>("Storage"));
        }
    }

    void TNodeWarden::DestroyLocalPDisk(ui32 pdiskId) {
        if (const auto it = LocalPDisks.find({LocalNodeId, pdiskId});
                it != LocalPDisks.end() && it->second.Temporary) {
            auto& record = it->second;
            if (!record.StopCookie) {
                record.StopCookie = ++NextPDiskStopCookie;
                PDisksStopping.emplace(record.StopCookie, it->first);
                Send(MakeBlobStoragePDiskID(LocalNodeId, pdiskId), new TEvents::TEvPoison, 0, record.StopCookie);
            }
            return;
        }
        FinishDestroyLocalPDisk(pdiskId);
    }

    void TNodeWarden::Handle(TEvents::TEvPoisonTaken::TPtr ev) {
        if (FinishReleasePDiskPath(ev->Cookie)) {
            return;
        }
        const auto it = PDisksStopping.find(ev->Cookie);
        if (it == PDisksStopping.end()) {
            return;
        }
        const auto jt = LocalPDisks.find(it->second);
        Y_ABORT_UNLESS(jt != LocalPDisks.end() && jt->second.Temporary && jt->second.StopCookie == ev->Cookie);
        const ui32 pdiskId = it->second.PDiskId;
        auto forward = std::move(jt->second.StopForward);
        PDisksStopping.erase(it);
        FinishDestroyLocalPDisk(pdiskId);
        if (forward) {
            TActivationContext::Send(forward.release());
        }
    }

    bool TNodeWarden::FinishReleasePDiskPath(ui64 cookie) {
        const auto it = PDiskPathsReleasing.find(cookie);
        if (it == PDiskPathsReleasing.end()) {
            return false;
        }
        const auto jt = PDiskByPath.find(it->second);
        Y_ABORT_UNLESS(jt != PDiskByPath.end() && jt->second.Releasing);
        const auto pending = std::move(jt->second.Pending);
        auto delayed = std::move(jt->second.DelayedMetadataRequests);
        PDiskByPath.erase(jt);
        PDiskPathsReleasing.erase(it);
        if (pending) {
            StartPendingPDisk(*pending);
        }
        for (auto& request : delayed) {
            TActivationContext::Send(request.release());
        }
        return true;
    }

    void TNodeWarden::StartPendingPDisk(const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& pending) {
        PDisksWaitingToStart.erase(pending.GetPDiskID());
        StartLocalPDisk(pending, false);

        // start VDisks over this one waiting for their turn
        const ui32 actualPDiskId = pending.GetPDiskID();
        const TVSlotId from(LocalNodeId, actualPDiskId, 0);
        const TVSlotId to(LocalNodeId, actualPDiskId, Max<ui32>());
        for (auto it = LocalVDisks.lower_bound(from); it != LocalVDisks.end() && it->first <= to; ++it) {
            auto& [key, value] = *it;
            Y_ABORT_UNLESS(!value.RuntimeData); // they can't be working
            StartLocalVDiskActor(value);
        }
    }

    void TNodeWarden::FinishDestroyLocalPDisk(ui32 pdiskId) {
        std::optional<NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk> pending;

        YDB_LOG_INFO("DestroyLocalPDisk",
            {"marker", "NW36"},
            {"PDiskId", pdiskId});

        if (auto it = LocalPDisks.find({LocalNodeId, pdiskId}); it != LocalPDisks.end()) {
            Send(WhiteboardId, new NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateDelete(pdiskId));
            const auto jt = PDiskByPath.find(it->second.Record.GetPath());
            Y_ABORT_UNLESS(jt != PDiskByPath.end() && jt->second.RunningPDiskId == it->first);
            for (const auto& actor : it->second.ConfigVoteActors) {
                if (actor) {
                    Send(actor, new TEvents::TEvPoison);
                }
            }
            MetadataReadsInFlight.erase(jt->first);
            if (it->second.Temporary) { // it has already stopped
                pending = std::move(jt->second.Pending);
                PDiskByPath.erase(jt);
            } else { // a replacement started right now would fail to lock the device, so reserve the path
                const ui64 cookie = ++NextPDiskStopCookie;
                jt->second.Releasing = true;
                PDiskPathsReleasing.emplace(cookie, jt->first);
                Send(MakeBlobStoragePDiskID(LocalNodeId, pdiskId), new TEvents::TEvPoison,
                    IEventHandle::FlagTrackDelivery, cookie);
            }
            auto& cookies = it->second.ShredCookies;
            for (auto it = cookies.begin(); it != cookies.end(); ) {
                const auto& [cookie, generation] = *it++;
                ProcessShredStatus(cookie, generation, "pdisk has been restarted");
            }
            LocalPDisks.erase(it);
            PDiskRestartInFlight.erase(pdiskId);
            PDiskToBlobStorageExecutorPool.ReleasePoolId(pdiskId);

            // mark vdisks still living over this PDisk as destroyed ones
            for (auto it = LocalVDisks.lower_bound({LocalNodeId, pdiskId, 0}); it != LocalVDisks.end() &&
                    it->first.NodeId == LocalNodeId && it->first.PDiskId == pdiskId; ++it) {
                it->second.UnderlyingPDiskDestroyed = true;
            }

            // A pending slay no longer needs an acknowledgement from a PDisk which has itself been removed.
            // Complete it here so that a lost TEvSlayResult can't keep the VSlot state forever.
            for (auto it = SlayInFlight.lower_bound({LocalNodeId, pdiskId, 0});
                    it != SlayInFlight.end() && it->first.NodeId == LocalNodeId && it->first.PDiskId == pdiskId; ) {
                const auto current = it++;
                const TVSlotId vslotId = current->first;
                const TSlayInFlight slay = current->second;
                SlayInFlight.erase(current);
                SendVDiskReport(vslotId, slay.VDiskId,
                    slay.Action == ESlayAction::DESTROY
                        ? NKikimrBlobStorage::TEvControllerNodeReport::DESTROYED
                        : NKikimrBlobStorage::TEvControllerNodeReport::WIPED);
            }
        }

        if (pending) {
            StartPendingPDisk(*pending);
        }
    }

    void TNodeWarden::SendPDiskReport(ui32 pdiskId, NKikimrBlobStorage::TEvControllerNodeReport::EPDiskPhase phase,
            std::variant<std::monostate, ui64, TString> shredState) {
        YDB_LOG_DEBUG("SendPDiskReport",
            {"marker", "NW41"},
            {"PDiskId", pdiskId},
            {"phase", phase});

        auto report = std::make_unique<TEvBlobStorage::TEvControllerNodeReport>(LocalNodeId);
        auto *pReport = report->Record.AddPDiskReports();
        pReport->SetPDiskId(pdiskId);
        pReport->SetPhase(phase);

        const TPDiskKey key(LocalNodeId, pdiskId);
        if (const auto it = LocalPDisks.find(key); it != LocalPDisks.end() && it->second.Record.HasPDiskGuid()) {
            pReport->SetPDiskGuid(it->second.Record.GetPDiskGuid());
        }

        std::visit(TOverloaded{
            [](std::monostate&) {},
            [pReport](ui64& generation) { pReport->SetShredGenerationFinished(generation); },
            [pReport](TString& aborted) { pReport->SetShredAborted(aborted); }
        }, shredState);

        SendToController(std::move(report));
    }

    void TNodeWarden::AskBSCToRestartPDisk(ui32 pdiskId, bool ignoreDegradedGroups, ui64 requestCookie) {
        auto ev = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();

        NKikimrBlobStorage::TConfigRequest* request = ev->Record.MutableRequest();

        NKikimrBlobStorage::TRestartPDisk* cmd = request->AddCommand()->MutableRestartPDisk();

        if (ignoreDegradedGroups) {
            request->SetIgnoreGroupFailModelChecks(true);
            request->SetIgnoreDegradedGroupsChecks(true);
            request->SetIgnoreDisintegratedGroupsChecks(true);
            request->SetIgnoreGroupSanityChecks(true);
        }

        auto targetPDiskId = cmd->MutableTargetPDiskId();
        targetPDiskId->SetNodeId(LocalNodeId);
        targetPDiskId->SetPDiskId(pdiskId);

        const ui64 cookie = NextConfigCookie++;
        SendToController(std::move(ev), cookie);
        ConfigInFlight.emplace(cookie, [=, this](TEvBlobStorage::TEvControllerConfigResponse *ev) {
            if (auto node = PDiskRestartRequests.extract(requestCookie)) {
                if (!ev || !ev->Record.GetResponse().GetSuccess()) {
                    OnUnableToRestartPDisk(node.mapped(), ev ? ev->Record.GetResponse().GetErrorDescription() : "BSC disconnected");
                }
            }
        });
    }

    void TNodeWarden::OnPDiskRestartFinished(ui32 pdiskId, NKikimrProto::EReplyStatus status) {
        auto it = PDiskRestartInFlight.find(pdiskId);
        if (it == PDiskRestartInFlight.end()) {
            // There was no restart in progress.
            return;
        }

        if (it->second.Phase != TPDiskRestart::EPhase::RestartSent) {
            return;
        }
        bool requiresAnotherRestart = it->second.RequiresAnotherRestart;

        PDiskRestartInFlight.erase(it);

        const TPDiskKey pdiskKey(LocalNodeId, pdiskId);

        if (requiresAnotherRestart) {
            auto it = LocalPDisks.find(pdiskKey);
            auto pdisk = it->second.Record;
            DoRestartLocalPDisk(pdisk);
            return;
        }

        const TVSlotId from(pdiskKey.NodeId, pdiskKey.PDiskId, 0);
        const TVSlotId to(pdiskKey.NodeId, pdiskKey.PDiskId, Max<ui32>());

        if (status == NKikimrProto::EReplyStatus::OK) {
            TStringStream vdisks;
            bool first = true;
            vdisks << "{";
            for (auto it = LocalVDisks.lower_bound(from); it != LocalVDisks.end() && it->first <= to; ++it) {
                auto& value = it->second;

                PoisonLocalVDisk(value);
                vdisks << (std::exchange(first, false) ? "" : ", ") << value.GetVDiskId().ToString();
            }

            // Slay state owns the original VDisk identity, so it can be replayed even when a deleted VDisk
            // has already been removed from LocalVDisks.
            for (auto it = SlayInFlight.lower_bound(from); it != SlayInFlight.end() && it->first <= to; ++it) {
                it->second.RetryDelay = SlayRetryInitialDelay;
                IssueSlay(it->first, it->second);
            }

            for (auto it = LocalVDisks.lower_bound(from); it != LocalVDisks.end() && it->first <= to; ++it) {
                auto& [key, value] = *it;
                if (!SlayInFlight.contains(key)) {
                    StartLocalVDiskActor(value);
                }
            }

            vdisks << "}";
            YDB_LOG_NOTICE("RestartLocalPDisk has finished",
                {"marker", "NW74"},
                {"PDiskId", pdiskId},
                {"VDiskIds", vdisks.Str()});
            if (DistributedConfigKeeperId && StorageConfig && IsVotingConfig(*StorageConfig)) {
                Send(DistributedConfigKeeperId, NActors::NewEvent<TDistributedConfigKeeper::TEvPDiskRestarted>(
                    LocalPDisks.at(pdiskKey).Record.GetPath()));
            }
        } else {
            for (auto it = LocalVDisks.lower_bound(from); it != LocalVDisks.end() && it->first <= to; ++it) {
                auto& [key, value] = *it;
                if (!value.RuntimeData && !SlayInFlight.contains(key)) {
                    StartLocalVDiskActor(value);
                }
            }
        }

        SendPDiskReport(pdiskId, NKikimrBlobStorage::TEvControllerNodeReport::PD_RESTARTED);
    }

    void TNodeWarden::DoRestartLocalPDisk(const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& pdisk) {
        ui32 pdiskId = pdisk.GetPDiskID();
        if (auto it = LocalPDisks.find(TPDiskKey(LocalNodeId, pdiskId)); it != LocalPDisks.end()) {
            it->second.Record = pdisk;
        }

        YDB_LOG_NOTICE("DoRestartLocalPDisk",
            {"marker", "NW75"},
            {"PDiskId", pdiskId});

        const auto [restartIt, inserted] = PDiskRestartInFlight.try_emplace(pdiskId);

        if (!inserted) {
            YDB_LOG_NOTICE("Restart already in progress",
                {"marker", "NW76"},
                {"PDiskId", pdiskId});
            // Restart is already in progress, but we will need to make a new restart, as the configuration changed.
            restartIt->second.RequiresAnotherRestart =
                restartIt->second.Phase == TPDiskRestart::EPhase::RestartSent;
            return;
        }

        auto it = LocalPDisks.find(TPDiskKey(LocalNodeId, pdiskId));
        if (it == LocalPDisks.end()) {
            PDiskRestartInFlight.erase(pdiskId);

            YDB_LOG_NOTICE("Restart state carried from previous start, just starting",
                {"marker", "NW77"},
                {"PDiskId", pdiskId});

            // This can happen if warden didn't handle pdisk's restart before node's restart.
            // In this case, PDisk has EntityStatus::RESTART instead of EntityStatus::INITIAL.
            StartLocalPDisk(pdisk, false);
            SendPDiskReport(pdiskId, NKikimrBlobStorage::TEvControllerNodeReport::PD_RESTARTED);
            return;
        }

        auto& restart = restartIt->second;
        restart.Generation = ++NextPDiskRestartGeneration;
        for (const auto& [actorId, slot] : DDiskActors) {
            if (slot.PDiskId == pdiskId) {
                restart.WaitingFor.insert(actorId);
            }
        }
        for (const auto& actorId : restart.WaitingFor) {
            const auto slot = DDiskActors.at(actorId);
            auto jt = LocalVDisks.find(slot);
            if (jt != LocalVDisks.end() && jt->second.RuntimeData
                    && jt->second.RuntimeData->ActorId == actorId) {
                // Live occupant: poison and clear slot RuntimeData / ShutdownPending.
                PoisonLocalVDisk(jt->second);
            } else {
                // Deleted or already-stopping incarnation: still must die to drain WaitingFor.
                Send(actorId, new TEvents::TEvPoison());
            }
        }
        if (!restart.WaitingFor.empty()) {
            Schedule(TDuration::Seconds(30), NActors::NewEvent<TEvPrivate::TEvRestartDrainReminder>(pdiskId, restart.Generation));
        }
        TrySendPDiskRestart(pdiskId);
    }

    void TNodeWarden::Handle(TEvPrivate::TEvRestartDrainReminder::TPtr ev) {
        const auto& msg = *ev->Get();
        const auto it = PDiskRestartInFlight.find(msg.PDiskId);
        if (it == PDiskRestartInFlight.end() || it->second.Generation != msg.Generation
                || it->second.Phase != TPDiskRestart::EPhase::WaitingForDDisks) {
            return;
        }
        YDB_LOG_ERROR("PDisk restart waiting for DDisk shutdown", {"PDiskId", msg.PDiskId},
            {"waitingFor", it->second.WaitingFor});
        Schedule(TDuration::Seconds(30), NActors::NewEvent<TEvPrivate::TEvRestartDrainReminder>(msg.PDiskId, msg.Generation));
    }

    void TNodeWarden::TrySendPDiskRestart(ui32 pdiskId) {
        auto restartIt = PDiskRestartInFlight.find(pdiskId);
        if (restartIt == PDiskRestartInFlight.end()
                || restartIt->second.Phase != TPDiskRestart::EPhase::WaitingForDDisks
                || !restartIt->second.WaitingFor.empty()) {
            return;
        }
        auto it = LocalPDisks.find(TPDiskKey(LocalNodeId, pdiskId));
        if (it == LocalPDisks.end()) {
            PDiskRestartInFlight.erase(restartIt);
            return;
        }
        restartIt->second.Phase = TPDiskRestart::EPhase::RestartSent;
        const TActorId actorId = MakeBlobStoragePDiskID(LocalNodeId, pdiskId);

        TIntrusivePtr<TPDiskConfig> pdiskConfig = CreatePDiskConfig(
            it->second.Record, &it->second.PDiskConfigWarning);
        ApplyBlobStorageExecutorPoolAffinity(pdiskConfig, GetBlobStorageExecutorPoolId(pdiskId));

        Cfg->PDiskKey.Initialize();
        Send(actorId, NActors::NewEvent<TEvBlobStorage::TEvAskWardenRestartPDiskResult>(pdiskId, Cfg->PDiskKey, true, pdiskConfig));
    }

    void TNodeWarden::OnUnableToRestartPDisk(ui32 pdiskId, TString error) {
        const TActorId actorId = MakeBlobStoragePDiskID(LocalNodeId, pdiskId);

        Cfg->PDiskKey.Initialize();
        Send(actorId, NActors::NewEvent<TEvBlobStorage::TEvAskWardenRestartPDiskResult>(pdiskId, Cfg->PDiskKey, false, nullptr, error));
    }

    void TNodeWarden::MergeServiceSetPDisks(NProtoBuf::RepeatedPtrField<TServiceSetPDisk> *to,
            const NProtoBuf::RepeatedPtrField<TServiceSetPDisk>& from, TVector<TServiceSetPDisk>& pdisksToRestart) {
        THashMap<TPDiskKey, TServiceSetPDisk*> pdiskMap;
        for (int i = 0; i < to->size(); ++i) {
            TServiceSetPDisk *pdisk = to->Mutable(i);
            const auto [it, inserted] = pdiskMap.try_emplace(TPDiskKey(*pdisk), pdisk);
            Y_DEBUG_ABORT_UNLESS(inserted); // entries must be unique
        }

        for (const TServiceSetPDisk& pdisk : from) {
            if (!pdisk.HasNodeID() || !pdisk.HasPDiskID() || !pdisk.HasPath() || !pdisk.HasPDiskGuid() ||
                    pdisk.GetNodeID() != LocalNodeId) {
                continue;
            }

            NKikimrBlobStorage::EEntityStatus entityStatus = pdisk.HasEntityStatus()
                ? pdisk.GetEntityStatus()
                : NKikimrBlobStorage::INITIAL;

            const TPDiskKey key(pdisk);

            auto localPdiskIt = LocalPDisks.find({pdisk.GetNodeID(), pdisk.GetPDiskID()});
            if (localPdiskIt != LocalPDisks.end()
                    && localPdiskIt->second.Record.GetPDiskGuid() == pdisk.GetPDiskGuid()) {
                auto& record = localPdiskIt->second;

                if (record.Record.GetReadOnly() != pdisk.GetReadOnly()) {
                    // Changing read-only flag requires restart.
                    entityStatus = NKikimrBlobStorage::RESTART;
                }
            }

            switch (entityStatus) {
                case NKikimrBlobStorage::RESTART:
                    // DoRestartLocalPDisk installs the restart configuration.
                    pdisksToRestart.push_back(pdisk);
                    [[fallthrough]];
                case NKikimrBlobStorage::INITIAL:
                case NKikimrBlobStorage::CREATE: {
                    const auto [it, inserted] = pdiskMap.try_emplace(key, nullptr);
                    if (inserted) {
                        it->second = to->Add();
                    }
                    it->second->CopyFrom(pdisk);
                    it->second->ClearEntityStatus();
                    break;
                }
                case NKikimrBlobStorage::DESTROY:
                    pdiskMap.erase(key);
                    break;
            }
        }

        for (int i = 0; i < to->size(); ++i) {
            if (const TServiceSetPDisk& pdisk = to->Get(i); !pdiskMap.contains(pdisk)) {
                to->SwapElements(i, to->size() - 1);
                to->RemoveLast();
                --i;
            }
        }
    }

    void TNodeWarden::ApplyServiceSetPDisks() {
        THashSet<TPDiskKey> pdiskToDelete;
        THashSet<TString> pathsToResetPending;
        for (const auto& [key, value] : LocalPDisks) {
            if (!value.Temporary) { // ignore temporary disks, they are destroyed automatically
                pdiskToDelete.insert(key);
            }
        }
        for (const auto& [path, record] : PDiskByPath) {
            if (record.Pending) {
                pathsToResetPending.insert(path);
            }
        }

        for (const auto* services : {&StaticServices, &DynamicServices}) {
            for (const auto& pdisk : services->GetPDisks()) {
                const TPDiskKey key(pdisk);
                if (const auto it = LocalPDisks.find(key); it != LocalPDisks.end()
                        && it->second.Record.GetPDiskGuid() == pdisk.GetPDiskGuid()) {
                    pdiskToDelete.erase(key);
                }
                if (const auto it = PDiskByPath.find(pdisk.GetPath()); it != PDiskByPath.end()) {
                    const auto& pending = it->second.Pending;
                    if (pending && pending->GetPDiskID() == pdisk.GetPDiskID()
                            && pending->GetPDiskGuid() == pdisk.GetPDiskGuid()) {
                        pathsToResetPending.erase(it->first);
                    }
                }
            }
        }
        for (const auto& [key, value] : LocalVDisks) {
            pdiskToDelete.erase({key.NodeId, key.PDiskId});
        }
        for (const TString& path : pathsToResetPending) {
            auto& record = PDiskByPath.at(path);
            PDisksWaitingToStart.erase(record.Pending->GetPDiskID());
            record.Pending.reset();
        }

        // Release unused paths before trying to start their replacements. In particular, a node returning
        // with obsolete disk metadata must not refuse the replacement and then leave it without a retry.
        for (const TPDiskKey& key : pdiskToDelete) {
            DestroyLocalPDisk(key.PDiskId);
        }

        auto processDisk = [&](const TServiceSetPDisk& pdisk) {
            const TPDiskKey key(pdisk);
            if (auto it = LocalPDisks.find(key); it != LocalPDisks.end()) {
                TPDiskRecord& localPDisk = it->second;
                TIntrusivePtr<TPDiskConfig> newPDiskConfig = CreatePDiskConfig(
                    pdisk, &localPDisk.PDiskConfigWarning);
                ui32 newExpectedSlotCount = newPDiskConfig->ExpectedSlotCount;
                ui32 newSlotSizeInUnits = newPDiskConfig->SlotSizeInUnits;
                ui64 newExpectedSlotSize = newPDiskConfig->ExpectedSlotSize;
                YDB_LOG_DEBUG("ApplyServiceSetPDisks",
                    {"marker", "NW110"},
                    {"PDiskId", key.PDiskId},
                    {"newExpectedSlotCount", newExpectedSlotCount},
                    {"oldExpectedSlotCount", localPDisk.ExpectedSlotCount},
                    {"newSlotSizeInUnits", newSlotSizeInUnits},
                    {"oldSlotSizeInUnits", localPDisk.SlotSizeInUnits},
                    {"newExpectedSlotSize", newExpectedSlotSize},
                    {"oldExpectedSlotSize", localPDisk.ExpectedSlotSize});
                if (newExpectedSlotCount != localPDisk.ExpectedSlotCount ||
                        newSlotSizeInUnits != localPDisk.SlotSizeInUnits ||
                        newExpectedSlotSize != localPDisk.ExpectedSlotSize) {
                    YDB_LOG_DEBUG("SendChangeExpectedSlotCount",
                        {"marker", "NW107"},
                        {"PDiskId", key.PDiskId},
                        {"expectedSlotCount", newExpectedSlotCount},
                        {"slotSizeInUnits", newSlotSizeInUnits},
                        {"expectedSlotSize", newExpectedSlotSize});

                    const TActorId pdiskActorId = MakeBlobStoragePDiskID(LocalNodeId, key.PDiskId);
                    Send(pdiskActorId, NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(
                        newExpectedSlotCount, newSlotSizeInUnits, newExpectedSlotSize));

                    localPDisk.ExpectedSlotCount = newExpectedSlotCount;
                    localPDisk.SlotSizeInUnits = newSlotSizeInUnits;
                    localPDisk.ExpectedSlotSize = newExpectedSlotSize;
                }
                localPDisk.Record = pdisk;
            } else {
                StartLocalPDisk(pdisk, false);
            }
            if (pdisk.HasStop() && pdisk.GetStop()) {
                const TActorId actorId = MakeBlobStoragePDiskID(LocalNodeId, key.PDiskId);
                Send(actorId, NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::EAction::PDiskStop, nullptr));
            }
        };

        for (const auto& pdisk : StaticServices.GetPDisks()) {
            processDisk(pdisk);
        }
        for (const auto& pdisk : DynamicServices.GetPDisks()) {
            processDisk(pdisk);
        }
    }

    static bool AllowsLegacyConfigWrite(const TRcBuf* current) {
        if (!current || !current->size()) {
            return true;
        }
        if (current->size() > Max<int>()) {
            return false;
        }
        using TRecord = NKikimrBlobStorage::TPDiskMetadataRecord;
        using TWire = google::protobuf::internal::WireFormatLite;
        google::protobuf::io::CodedInputStream input(reinterpret_cast<const ui8*>(current->data()), current->size());
        while (const ui32 tag = input.ReadTag()) {
            const int field = TWire::GetTagFieldNumber(tag);
            if (field == TRecord::kPromisedBallotFieldNumber || field == TRecord::kAcceptedBallotFieldNumber
                    || !TWire::SkipField(&input, tag)) {
                return false;
            }
        }
        return input.ConsumedEntireMessage();
    }

    class TNodeWarden::TPDiskMetadataInteractionActor : public TActorBootstrapped<TPDiskMetadataInteractionActor> {
        const TPDiskKey PDiskKey;
        const TActorId PDiskActorId;
        const bool Temporary;
        const bool ReadOnly;
        std::weak_ptr<TPDiskRecord::TLifetimeToken> PDiskLifetime;
        std::unique_ptr<IEventHandle> OriginalEv;
        std::unique_ptr<IEventBase> ConvertedEv;
        TActorId ParentId;
        const char* const EventType;
        std::optional<TString> ReadPath;
        std::unique_ptr<IEventHandle> Forward;
        std::optional<NKikimrBlobStorage::TPDiskMetadataRecord> PendingRecord;
        std::optional<TRcBuf> ReplicaExpectedMetadata;
        TPDiskRecord::TVoterRecovery VoterRecovery;
        bool EmptyVoter = false;
        bool Advancing = false;
        bool ConfirmingAccepted = false;
        bool VoteRetried = false;

    public:
        TPDiskMetadataInteractionActor(TPDiskKey pdiskKey, const TPDiskRecord& pdisk,
                TAutoPtr<IEventHandle> originalEv,
                std::unique_ptr<IEventBase> convertedEv, const char *eventType,
                std::optional<TString> readPath = {})
            : PDiskKey(pdiskKey)
            , PDiskActorId(TActivationContext::ActorSystem()->LookupLocalService(
                MakeBlobStoragePDiskID(pdiskKey.NodeId, pdiskKey.PDiskId)))
            , Temporary(pdisk.Temporary)
            , ReadOnly(pdisk.Record.GetReadOnly())
            , PDiskLifetime(pdisk.LifetimeToken)
            , OriginalEv(originalEv.Release())
            , ConvertedEv(std::move(convertedEv))
            , EventType(eventType)
            , ReadPath(std::move(readPath))
            , VoterRecovery(pdisk.VoterRecovery)
        {}

        void Bootstrap(TActorId parentId) {
            ParentId = parentId;
            Y_ABORT_UNLESS(PDiskKey.NodeId == SelfId().NodeId());
            if (PDiskActorId) {
                Send(PDiskActorId, ConvertedEv.release(), IEventHandle::FlagTrackDelivery);
            } else {
                Send(SelfId(), new TEvents::TEvUndelivered(ConvertedEv->Type(), TEvents::TEvUndelivered::ReasonActorUnknown));
            }
            Become(&TThis::StateFunc, TDuration::Seconds(30), NActors::NewEvent<TEvents::TEvWakeup>());
        }

        void ForwardOriginalRequest() {
            Forward = std::move(OriginalEv);
            PassAway();
        }

        void Handle(NPDisk::TEvReadMetadataResult::TPtr ev) {
            auto *msg = ev->Get();
            NKikimrBlobStorage::TPDiskMetadataRecord record;
            TRope rope(msg->Metadata);
            TRopeStream stream(rope.begin(), rope.size());
            YDB_LOG_DEBUG("TEvReadMetadataResult",
                {"marker", "NW59"},
                {"PDiskId", PDiskKey.PDiskId},
                {"outcome", msg->Outcome},
                {"PDiskGuid", msg->PDiskGuid},
                {"metadataSize", rope.size()});
            if (msg->Uncertain) {
                msg->Outcome = NPDisk::EPDiskMetadataOutcome::ERROR;
            } else if (msg->Outcome == NPDisk::EPDiskMetadataOutcome::OK && !record.ParseFromZeroCopyStream(&stream)) {
                YDB_LOG_CRIT("ParseFromString failed for TPDiskMetadataRecord",
                    {"marker", "NW44"},
                    {"PDiskId", PDiskKey.PDiskId});
                msg->Outcome = NPDisk::EPDiskMetadataOutcome::ERROR;
            }
            if (OriginalEv->GetTypeRewrite() == TEvNodeWardenWriteMetadata::EventType) {
                const auto& write = *OriginalEv->Get<TEvNodeWardenWriteMetadata>();
                const bool emptyDisk = msg->Outcome == NPDisk::EPDiskMetadataOutcome::NO_METADATA;
                const auto& published = write.Record.GetCommittedStorageConfig();
                if (msg->Outcome != NPDisk::EPDiskMetadataOutcome::OK && !(emptyDisk && write.IsCheckpoint)) {
                    EmptyVoter = emptyDisk && !Temporary && !ReadOnly && write.Vote && write.Vote->ExpectedGuid
                        && write.Vote->ExpectedGuid == msg->PDiskGuid;
                    return ReplyWrite(msg->PDiskGuid, NPDisk::EPDiskMetadataOutcome::ERROR, emptyDisk);
                } else if (write.Vote) {
                    const auto& vote = *write.Vote;
                    if (vote.ExpectedGuid && vote.ExpectedGuid != msg->PDiskGuid) {
                        return ReplyWrite(msg->PDiskGuid, NPDisk::EPDiskMetadataOutcome::ERROR, true);
                    }
                    const bool existingPromise = !vote.Config && ConfigBallotOrder(record.GetPromisedBallot()) == ConfigBallotOrder(vote.Ballot);
                    const bool existingCommit = vote.Commit && vote.Config &&
                        ConfigBallotOrder(record.GetPromisedBallot()) == ConfigBallotOrder(vote.Ballot) &&
                        (TStorageConfigMeta(record.GetCommittedStorageConfig()) == TStorageConfigMeta(*vote.Config) ||
                            (!record.GetCommitPendingFingerprint().empty() &&
                                TStorageConfigMeta(record.GetProposedStorageConfig()) == TStorageConfigMeta(*vote.Config)));
                    if (!ApplyConfigBallot(record, vote.Ballot, vote.Config.get(), vote.Commit, vote.VotingCluster)) {
                        return ReplyWrite(msg->PDiskGuid, NPDisk::EPDiskMetadataOutcome::ERROR, true,
                            ECheckpointRetry::Uncertain, GetHigherPromisedRound(record, vote.Ballot));
                    }
                    if (existingPromise || existingCommit) {
                        PendingRecord.emplace(std::move(record));
                        return ReplyWrite(msg->PDiskGuid, NPDisk::EPDiskMetadataOutcome::OK, false,
                            ECheckpointRetry::Uncertain, existingPromise ? vote.Ballot.GetRound() : 0);
                    }
                } else if (ShouldStageLegacyCheckpoint(write, record)) {
                    if (TStorageConfigMeta(record.GetCommittedStorageConfig()) == TStorageConfigMeta(published)
                            && !HasConfigBallot(record) && !record.HasProposedStorageConfig() && record.GetCommitPendingFingerprint().empty()
                            && TDistributedConfigKeeper::CheckFingerprint(record.GetCommittedStorageConfig())) {
                        PendingRecord.emplace(std::move(record));
                        return ReplyWrite(msg->PDiskGuid, NPDisk::EPDiskMetadataOutcome::OK);
                    }
                    if (!StageLegacyCheckpoint(record, published)) {
                        return ReplyWrite(msg->PDiskGuid, NPDisk::EPDiskMetadataOutcome::ERROR, true);
                    }
                    if (emptyDisk || !IsVotingExit(published)) {
                        return ConfirmCheckpoint(std::move(record), *msg);
                    }
                } else if (emptyDisk) {
                    return ConfirmReplicaCheckpoint(std::move(record), *msg);
                } else if (!HasConfigBallot(record) && (IsVotingConfig(published)
                        || IsVotingConfig(write.Record.GetProposedStorageConfig()))) {
                    if (!CanPersistVotingConfig(record, write.Record, write.IsCheckpoint)) {
                        return ReplyWrite(msg->PDiskGuid, NPDisk::EPDiskMetadataOutcome::ERROR, true);
                    }
                    record = write.Record;
                } else if (HasConfigBallot(record) && !write.IsCheckpoint) {
                    return ReplyWrite(msg->PDiskGuid, NPDisk::EPDiskMetadataOutcome::ERROR, true);
                } else {
                    Y_ABORT_UNLESS(write.IsCheckpoint);
                    const ui64 generation = record.GetCommittedStorageConfig().GetGeneration();
                    ConfirmingAccepted = record.HasAcceptedBallot();
                    if (!ApplyConfigCheckpoint(record, published)) {
                        return ConfirmReplicaCheckpoint(std::move(record), *msg);
                    }
                    if (published.GetGeneration() <= generation) {
                        PendingRecord.emplace(std::move(record));
                        return ReplyWrite(msg->PDiskGuid, NPDisk::EPDiskMetadataOutcome::OK);
                    }
                }
                PendingRecord.emplace(std::move(record));
                return WritePendingRecord(std::move(msg->Metadata));
            }
            Forward = IEventHandle::CreateUnique(OriginalEv->Sender, SelfId(),
                NActors::NewEvent<TEvNodeWardenReadMetadataResult>(msg->PDiskGuid, msg->Outcome, std::move(record)),
                0, OriginalEv->Cookie);
            PassAway();
        }

        void WritePendingRecord(TRcBuf expected) {
            TString data;
            Y_ABORT_UNLESS(PendingRecord->SerializeToString(&data));
            Send(PDiskActorId, NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(std::move(data)), std::move(expected)),
                IEventHandle::FlagTrackDelivery);
        }

        void ConfirmReplicaCheckpoint(NKikimrBlobStorage::TPDiskMetadataRecord record, NPDisk::TEvReadMetadataResult& read) {
            const auto& write = *OriginalEv->Get<TEvNodeWardenWriteMetadata>();
            const auto& config = write.Record.GetCommittedStorageConfig();
            if (read.Outcome == NPDisk::EPDiskMetadataOutcome::NO_METADATA && IsVotingConfig(config)) {
                const auto voters = GetConfigVoters(config);
                for (const auto& disk : voters.GetDisks()) {
                    if (disk.GetNodeId().GetNodeId() == SelfId().NodeId() && disk.GetPath() == write.Path) {
                        if (Temporary || !read.PDiskGuid) {
                            return ReplyWrite(read.PDiskGuid, NPDisk::EPDiskMetadataOutcome::ERROR, false, ECheckpointRetry::TryNext);
                        }
                        if (ReadOnly || *read.PDiskGuid != disk.GetGuid() || !TDistributedConfigKeeper::CheckFingerprint(config)) {
                            return ReplyWrite(read.PDiskGuid, NPDisk::EPDiskMetadataOutcome::ERROR, true);
                        }
                        EmptyVoter = true;
                        *record.MutableCommittedStorageConfig() = config;
                        break;
                    }
                }
            }
            if (!EmptyVoter && !StageReplicaCheckpoint(record, config, SelfId().NodeId(), write.Path)) {
                return ReplyWrite(read.PDiskGuid, NPDisk::EPDiskMetadataOutcome::ERROR, true);
            }
            ConfirmCheckpoint(std::move(record), read);
        }

        void ConfirmCheckpoint(NKikimrBlobStorage::TPDiskMetadataRecord record, NPDisk::TEvReadMetadataResult& read) {
            // A delayed publication may predate a move or a disk replacement. Confirm it
            // after reading the disk and keep the CAS tied to this PDisk actor.
            PendingRecord.emplace(std::move(record));
            ReplicaExpectedMetadata.emplace(std::move(read.Metadata));
            auto query = std::make_unique<TEvNodeConfigInvokeOnRoot>();
            query->Record.MutableQueryConfig()->SetRequireFresh(true);
            Send(ParentId, query.release());
            Schedule(TDuration::Minutes(2), NActors::NewEvent<TEvents::TEvWakeup>(1));
        }

        void Handle(TEvNodeConfigInvokeOnRootResult::TPtr ev) {
            if (!ReplicaExpectedMetadata) {
                return;
            }
            const auto& result = ev->Get()->Record;
            if (Advancing) {
                return ReplyWrite({}, NPDisk::EPDiskMetadataOutcome::ERROR, false, ECheckpointRetry::TryNext);
            }
            const auto& query = result.GetQueryConfig();
            if (PDiskLifetime.expired() || result.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK
                    || !result.HasScepter() || !query.GetFresh()) {
                return ReplyWrite({}, NPDisk::EPDiskMetadataOutcome::ERROR, false, ECheckpointRetry::TryNext);
            }
            const auto& checkpoint = PendingRecord->GetCommittedStorageConfig();
            if (TStorageConfigMeta(query.GetConfig()) != TStorageConfigMeta(checkpoint)) {
                return ReplyWrite({}, NPDisk::EPDiskMetadataOutcome::ERROR,
                    query.GetConfig().GetGeneration() >= checkpoint.GetGeneration(), ECheckpointRetry::TryNext);
            }
            if (EmptyVoter) {
                if (!IsValidConfigBallot(query.GetBallot())) {
                    return ReplyWrite({}, NPDisk::EPDiskMetadataOutcome::ERROR, true);
                }
                if (VoterRecovery.PDiskActor != PDiskActorId || checkpoint.GetGeneration() <= VoterRecovery.Generation) {
                    // Only a generation chosen after this disk was found empty can restore its vote.
                    VoterRecovery = {PDiskActorId, checkpoint.GetGeneration()};
                    Advancing = true;
                    auto advance = std::make_unique<TEvNodeConfigInvokeOnRoot>();
                    *advance->Record.MutableAdvanceGeneration()->MutableRestoreVoterBase() = TStorageConfigMeta(checkpoint);
                    Send(ParentId, advance.release());
                    return;
                }
                *PendingRecord->MutablePromisedBallot() = query.GetBallot();
            }
            WritePendingRecord(std::move(*ReplicaExpectedMetadata));
            ReplicaExpectedMetadata.reset();
        }

        void Handle(NPDisk::TEvWriteMetadataResult::TPtr ev) {
            auto *msg = ev->Get();
            YDB_LOG_DEBUG("TEvWriteMetadataResult",
                {"marker", "NW60"},
                {"PDiskId", PDiskKey.PDiskId},
                {"outcome", msg->Outcome},
                {"PDiskGuid", msg->PDiskGuid});
            const auto& write = *OriginalEv->Get<TEvNodeWardenWriteMetadata>();
            if (msg->ConditionFailed && write.Vote && !std::exchange(VoteRetried, true)) {
                PendingRecord.reset();
                Send(PDiskActorId, NActors::NewEvent<NPDisk::TEvReadMetadata>(), IEventHandle::FlagTrackDelivery);
                return;
            }
            if (msg->ConditionFailed && write.IsCheckpoint && !PendingRecord) {
                Send(PDiskActorId, NActors::NewEvent<NPDisk::TEvReadMetadata>(), IEventHandle::FlagTrackDelivery);
                return;
            }
            ECheckpointRetry retry = ConfirmingAccepted ? ECheckpointRetry::RetryAccepted : ECheckpointRetry::Uncertain;
            if (write.IsCheckpoint && msg->CurrentOnCapacityError) {
                if (PendingRecord) {
                    return ReplyWrite(msg->PDiskGuid, msg->Outcome, false, ECheckpointRetry::TryNext);
                }
                TRope rope(*msg->CurrentOnCapacityError);
                TRopeStream stream(rope.begin(), rope.size());
                NKikimrBlobStorage::TPDiskMetadataRecord record;
                if (!rope.size() || record.ParseFromZeroCopyStream(&stream)) {
                    retry = GetCheckpointRetry(record, write.Record.GetCommittedStorageConfig());
                }
            }
            ReplyWrite(msg->PDiskGuid, msg->Outcome, msg->ConditionFailed && !write.IsCheckpoint, retry);
        }

        static ECheckpointRetry GetCheckpointRetry(const NKikimrBlobStorage::TPDiskMetadataRecord& record,
                const NKikimrBlobStorage::TStorageConfig& checkpoint) {
            const auto& base = record.GetCommittedStorageConfig();
            if (record.HasCommittedStorageConfig() && !TDistributedConfigKeeper::CheckFingerprint(base)) {
                return ECheckpointRetry::Uncertain;
            }
            if (base.GetGeneration() > checkpoint.GetGeneration()) {
                return ECheckpointRetry::Superseded;
            }
            if (base.GetGeneration() < checkpoint.GetGeneration() || TStorageConfigMeta(base) == TStorageConfigMeta(checkpoint)) {
                return ECheckpointRetry::TryNext;
            }
            return ECheckpointRetry::Uncertain;
        }

        void ReplyWrite(std::optional<ui64> guid, NPDisk::EPDiskMetadataOutcome outcome, bool rejected = false,
                ECheckpointRetry retry = ECheckpointRetry::Uncertain, ui64 higherRound = 0) {
            if (outcome != NPDisk::EPDiskMetadataOutcome::OK) {
                PendingRecord.reset();
            }
            const auto& request = *OriginalEv->Get<TEvNodeWardenWriteMetadata>();
            auto result = NActors::MakeEventUnique<TEvNodeWardenWriteMetadataResult>(request, guid, outcome, rejected, std::move(PendingRecord));
            result->CheckpointRetry = retry;
            result->EmptyVoter = EmptyVoter && request.Vote;
            result->HigherRound = higherRound;
            Forward = IEventHandle::CreateUnique(OriginalEv->Sender, SelfId(), result.release(), 0, OriginalEv->Cookie);
            PassAway();
        }

        void PassAway() override {
            auto done = NActors::MakeEventUnique<TEvPrivate::TEvDereferencePDisk>(PDiskKey, std::move(PDiskLifetime),
                std::move(ReadPath), std::move(Forward));
            if (Advancing) {
                done->VoterRecovery = VoterRecovery;
            }
            Send(ParentId, done.release());
            TActorBootstrapped::PassAway();
        }

        void HandleWakeup(TEvents::TEvWakeup::TPtr ev) {
            if (ev->Get()->Tag) {
                if (ReplicaExpectedMetadata) {
                    ReplyWrite({}, NPDisk::EPDiskMetadataOutcome::ERROR, false, ECheckpointRetry::TryNext);
                }
                return;
            }
            YDB_LOG_WARN("Still waiting for PDisk metadata request",
                {"marker", "NW61"},
                {"PDiskId", PDiskKey.PDiskId},
                {"eventType", EventType});
            // Keep the request and its PDisk reference alive: timing out is not
            // evidence that metadata is absent, or that startup cannot finish.
            // Releasing the last reference here would restart a slow disk's scan.
            Schedule(TDuration::Seconds(30), NActors::NewEvent<TEvents::TEvWakeup>());
        }

        STRICT_STFUNC(StateFunc,
            cFunc(TEvents::TEvUndelivered::EventType, ForwardOriginalRequest);
            cFunc(TEvents::TEvPoison::EventType, ForwardOriginalRequest);
            hFunc(NPDisk::TEvReadMetadataResult, Handle);
            hFunc(NPDisk::TEvWriteMetadataResult, Handle);
            hFunc(TEvNodeConfigInvokeOnRootResult, Handle);
            hFunc(TEvents::TEvWakeup, HandleWakeup);
        )
    };

    template<typename TEventPtr>
    bool TNodeWarden::DelayMetadataRequestOnReleasingPath(const TString& path, TEventPtr& ev) {
        const auto it = PDiskByPath.find(path);
        if (it == PDiskByPath.end() || !it->second.Releasing) {
            return false;
        }
        it->second.DelayedMetadataRequests.emplace_back(ev.Release());
        return true;
    }

    void TNodeWarden::Handle(TEvNodeWardenReadMetadata::TPtr ev) {
        const TString path = ev->Get()->Path;
        YDB_LOG_DEBUG("TEvNodeWardenReadMetadata",
            {"marker", "NW56"},
            {"path", path});
        if (DelayMetadataRequestOnReleasingPath(path, ev)) {
            return;
        }
        const auto key = MetadataReadsInFlight.contains(path)
            ? std::optional<TPDiskKey>() : GetPDiskForMetadata(path);
        if (!key) {
            Send(ev->Sender, NActors::NewEvent<TEvNodeWardenReadMetadataResult>(std::nullopt, NPDisk::EPDiskMetadataOutcome::ERROR, NKikimrBlobStorage::TPDiskMetadataRecord{}),
                0, ev->Cookie);
            return;
        }
        MetadataReadsInFlight.emplace(path,
            Register(new TPDiskMetadataInteractionActor(*key, LocalPDisks.at(*key), ev.Release(),
                NActors::MakeEventUnique<NPDisk::TEvReadMetadata>(), "TEvNodeWardenReadMetadata", path)));
    }

    void TNodeWarden::Handle(TEvNodeWardenWriteMetadata::TPtr ev) {
        auto *msg = ev->Get();
        const TString& path = msg->Path;
        YDB_LOG_DEBUG("TEvNodeWardenWriteMetadata",
            {"marker", "NW57"},
            {"path", path},
            {"metadataSize", msg->Record.ByteSizeLong()},
            {"vote", bool(msg->Vote)});
        const bool vote = bool(msg->Vote);
        if (!vote && DelayMetadataRequestOnReleasingPath(path, ev)) {
            return;
        }
        if (!msg->Vote && !msg->IsCheckpoint && HasConfigBallot(msg->Record)) {
            Send(ev->Sender, NActors::NewEvent<TEvNodeWardenWriteMetadataResult>(std::nullopt, NPDisk::EPDiskMetadataOutcome::ERROR, true),
                0, ev->Cookie);
            return;
        }
        const auto key = GetPDiskForMetadata(path, vote);
        if (!key) {
            Send(ev->Sender, NActors::NewEvent<TEvNodeWardenWriteMetadataResult>(*msg, std::nullopt, NPDisk::EPDiskMetadataOutcome::ERROR),
                0, ev->Cookie);
            return;
        }
        std::unique_ptr<IEventBase> request;
        if (msg->Vote || HasConfigBallot(msg->Record) || (msg->IsCheckpoint && IsVotingExit(msg->Record.GetCommittedStorageConfig()))
                || IsVotingConfig(msg->Record.GetCommittedStorageConfig())
                || IsVotingConfig(msg->Record.GetProposedStorageConfig())) {
            request = NActors::MakeEventUnique<NPDisk::TEvReadMetadata>();
        } else {
            TString data;
            Y_ABORT_UNLESS(msg->Record.SerializeToString(&data));
            request = NActors::MakeEventUnique<NPDisk::TEvWriteMetadata>(TRcBuf(std::move(data)), std::nullopt, AllowsLegacyConfigWrite);
        }
        auto& pdisk = LocalPDisks.at(*key);
        const auto actor = Register(new TPDiskMetadataInteractionActor(*key, pdisk, ev.Release(),
            std::move(request), "TEvNodeWardenWriteMetadata"));
        if (vote) {
            *std::ranges::find(pdisk.ConfigVoteActors, TActorId()) = actor;
        }
    }

    std::optional<TPDiskKey> TNodeWarden::GetPDiskForMetadata(const TString& path, bool vote) {
        TPDiskKey key(LocalNodeId, Max<ui32>());
        if (const auto it = PDiskByPath.find(path); it != PDiskByPath.end()) {
            if (it->second.Releasing) {
                return std::nullopt;
            }
            key = it->second.RunningPDiskId;
        } else {
            while (LocalPDisks.contains(key)) {
                --key.PDiskId;
            }

            NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk pdisk;
            pdisk.SetPath(path);
            pdisk.SetNodeID(key.NodeId);
            pdisk.SetPDiskID(key.PDiskId);
            StartLocalPDisk(pdisk, true);
        }

        const auto it = LocalPDisks.find(key);
        Y_ABORT_UNLESS(it != LocalPDisks.end());
        TPDiskRecord& pdisk = it->second;
        if (pdisk.StopCookie || (vote && std::ranges::find(pdisk.ConfigVoteActors, TActorId()) == pdisk.ConfigVoteActors.end())) {
            return std::nullopt;
        }
        ++pdisk.RefCount;

        return key;
    }

    void TNodeWarden::Handle(TEvPrivate::TEvDereferencePDisk::TPtr ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("TEvDereferencePDisk",
            {"marker", "NW58"},
            {"PDiskId", msg.PDiskKey.PDiskId});
        bool current = !msg.PDiskLifetime.expired();
        if (msg.ReadPath) {
            const auto it = MetadataReadsInFlight.find(*msg.ReadPath);
            const bool currentRead = it != MetadataReadsInFlight.end() && it->second == ev->Sender;
            if (currentRead) {
                MetadataReadsInFlight.erase(it);
            }
            current &= currentRead;
        }
        if (current) {
            const auto it = LocalPDisks.find(msg.PDiskKey);
            Y_ABORT_UNLESS(it != LocalPDisks.end());
            TPDiskRecord& pdisk = it->second;
            if (msg.VoterRecovery.PDiskActor) {
                pdisk.VoterRecovery = msg.VoterRecovery;
            }
            std::ranges::replace(pdisk.ConfigVoteActors, ev->Sender, TActorId());
            Y_ABORT_UNLESS(pdisk.RefCount);
            --pdisk.RefCount;
            if (!pdisk.RefCount && pdisk.Temporary) {
                bool metadataReady = false;
                if (msg.Forward) {
                    switch (msg.Forward->GetTypeRewrite()) {
                        case TEvNodeWardenReadMetadataResult::EventType:
                            metadataReady = msg.Forward->Get<TEvNodeWardenReadMetadataResult>()->Outcome
                                != NPDisk::EPDiskMetadataOutcome::ERROR;
                            break;
                        case TEvNodeWardenWriteMetadataResult::EventType: {
                            const auto& result = *msg.Forward->Get<TEvNodeWardenWriteMetadataResult>();
                            metadataReady = result.Outcome == NPDisk::EPDiskMetadataOutcome::OK || result.Rejected;
                            break;
                        }
                    }
                }
                if (!metadataReady || PDiskByPath.at(pdisk.Record.GetPath()).Pending) {
                    Y_ABORT_UNLESS(!pdisk.StopCookie && !pdisk.StopForward);
                    pdisk.StopForward = std::move(msg.Forward);
                    DestroyLocalPDisk(it->first.PDiskId);
                } else {
                    if (!pdisk.TemporaryIdleDeadline) {
                        Schedule(TemporaryPDiskIdleTimeout,
                            NActors::NewEvent<TEvPrivate::TEvCleanupTemporaryPDisk>(it->first, pdisk.LifetimeToken));
                    }
                    pdisk.TemporaryIdleDeadline = TActivationContext::Monotonic() + TemporaryPDiskIdleTimeout;
                }
            }
        } else if (msg.Forward) {
            switch (msg.Forward->GetTypeRewrite()) {
                case TEvNodeWardenReadMetadata::EventType:
                    msg.Forward = IEventHandle::CreateUnique(msg.Forward->Sender, SelfId(),
                        NActors::NewEvent<TEvNodeWardenReadMetadataResult>(std::nullopt, NPDisk::EPDiskMetadataOutcome::ERROR, NKikimrBlobStorage::TPDiskMetadataRecord{}),
                        0, msg.Forward->Cookie);
                    break;
                case TEvNodeWardenWriteMetadata::EventType:
                    msg.Forward = IEventHandle::CreateUnique(msg.Forward->Sender, SelfId(),
                        NActors::NewEvent<TEvNodeWardenWriteMetadataResult>(*msg.Forward->Get<TEvNodeWardenWriteMetadata>(), std::nullopt,
                            NPDisk::EPDiskMetadataOutcome::ERROR),
                        0, msg.Forward->Cookie);
                    break;
                case TEvNodeWardenReadMetadataResult::EventType: {
                    auto& result = *msg.Forward->Get<TEvNodeWardenReadMetadataResult>();
                    result.Guid.reset();
                    result.Outcome = NPDisk::EPDiskMetadataOutcome::ERROR;
                    result.Record.Clear();
                    break;
                }
                case TEvNodeWardenWriteMetadataResult::EventType: {
                    auto& result = *msg.Forward->Get<TEvNodeWardenWriteMetadataResult>();
                    result.Guid.reset();
                    result.Outcome = NPDisk::EPDiskMetadataOutcome::ERROR;
                    result.Rejected = false;
                    result.HigherRound = 0;
                    result.CheckpointRetry = ECheckpointRetry::Uncertain;
                    result.Record.reset();
                    break;
                }
                default:
                    Y_ABORT("unexpected metadata interaction result");
            }
        }
        if (msg.Forward) {
            TActivationContext::Send(msg.Forward.release());
        }
    }

    void TNodeWarden::Handle(TEvPrivate::TEvCleanupTemporaryPDisk::TPtr ev) {
        const auto& msg = *ev->Get();
        if (msg.PDiskLifetime.expired()) {
            return;
        }
        const auto it = LocalPDisks.find(msg.PDiskKey);
        Y_ABORT_UNLESS(it != LocalPDisks.end());
        TPDiskRecord& pdisk = it->second;
        Y_ABORT_UNLESS(pdisk.Temporary);
        const TMonotonic now = TActivationContext::Monotonic();
        if (pdisk.RefCount) {
            pdisk.TemporaryIdleDeadline = {};
        } else if (now < pdisk.TemporaryIdleDeadline) {
            Schedule(pdisk.TemporaryIdleDeadline - now, ev->Release().Release());
        } else {
            DestroyLocalPDisk(it->first.PDiskId);
        }
    }

} // NKikimr::NStorage
