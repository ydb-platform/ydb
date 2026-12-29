#include "node_warden.h"
#include "node_warden_events.h"
#include "node_warden_impl.h"

#include <ydb/core/blobstorage/crypto/default.h>
#include <ydb/library/pdisk_io/file_params.h>
#include <ydb/library/pdisk_io/wcache.h>

#include <util/string/split.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {
    static constexpr TDuration TemporaryPDiskIdleTimeout = TDuration::Minutes(1);

    static const std::unordered_map<NPDisk::EDeviceType, ui64> DefaultSpeedLimit{
        {NPDisk::DEVICE_TYPE_ROT, 100000000},
        {NPDisk::DEVICE_TYPE_SSD, 200000000},
        {NPDisk::DEVICE_TYPE_NVME, 300000000},
    };

    void TNodeWarden::InferPDiskSlotCount(TIntrusivePtr<TPDiskConfig> pdiskConfig, ui64 driveSize, ui64 unitSizeInBytes, ui32 maxSlots) {
        Y_ABORT_UNLESS(driveSize);
        Y_ABORT_UNLESS(unitSizeInBytes);

        const double slotCount = lround(double(driveSize) / unitSizeInBytes);
        ui32 slotSizeInUnits = 1u;

        maxSlots = maxSlots ? maxSlots : 16;
        while (lround(slotCount/slotSizeInUnits) > maxSlots) {
            slotSizeInUnits *= 2;
        }

        pdiskConfig->ExpectedSlotCount = Max(1u, (ui32)lround(slotCount/slotSizeInUnits));
        pdiskConfig->SlotSizeInUnits = slotSizeInUnits;
    }

    TIntrusivePtr<TPDiskConfig> TNodeWarden::CreatePDiskConfig(const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& pdisk)  {
        const TString& path = pdisk.GetPath();
        const ui64 pdiskGuid = pdisk.GetPDiskGuid();
        const ui32 pdiskID = pdisk.GetPDiskID();
        const ui64 pdiskCategory = pdisk.GetPDiskCategory();
        const NPDisk::EDeviceType deviceType = TPDiskCategory(pdiskCategory).Type();

        const ui64 inMemoryForTestsBufferBytes = pdisk.GetInMemoryForTestsBufferBytes();
        Y_VERIFY_S(!inMemoryForTestsBufferBytes, "InMemory PDisk is deprecated, use SectorMap instead");

        TIntrusivePtr<TPDiskConfig> pdiskConfig = new TPDiskConfig(path, pdiskGuid, pdiskID, pdiskCategory);
        pdiskConfig->StartOwnerRound = NextLocalPDiskInitOwnerRound();
        pdiskConfig->FeatureFlags = Cfg->FeatureFlags;
        if (pdisk.HasManagementStage()) {
            pdiskConfig->SerialManagementStage = pdisk.GetManagementStage();
        }
        if (pdisk.HasSpaceColorBorder()) {
            pdiskConfig->SpaceColorBorder = pdisk.GetSpaceColorBorder();
        }
        if (pdisk.HasPDiskConfig()) {
            pdiskConfig->Apply(&pdisk.GetPDiskConfig());
        }
        pdiskConfig->Apply(&Cfg->PDiskConfigOverlay);
        if (pdisk.HasExpectedSerial()) {
            pdiskConfig->ExpectedSerial = pdisk.GetExpectedSerial();
        }
        pdiskConfig->MaxCommonLogChunks = deviceType == NPDisk::DEVICE_TYPE_ROT ?
            MaxCommonLogChunksHDD : MaxCommonLogChunksSSD;
        pdiskConfig->CommonStaticLogChunks = CommonStaticLogChunks;

        if (pdisk.HasReadOnly()) {
            pdiskConfig->ReadOnly = pdisk.GetReadOnly();
        }

        // Path scheme: "SectorMap:unique_name[:3000]"
        // where '3000' is device size of in GiB.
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

                auto& maps = Cfg->SectorMaps;
                if (auto it = maps.find(path); it == maps.end()) {
                    maps[path] = new NPDisk::TSectorMap(size, diskMode);
                    maps[path]->ZeroInit(1000); // Format PDisk
                }

                const auto& map = maps[path];
                bool found = false;
                for (const auto& drive : MockDevicesConfig.GetDevices()) {
                    if (drive.GetPath() == path) {
                        map->Serial = drive.GetSerialNumber();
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

        auto inferSettings = TInferPDiskSlotCountSettingsForDriveType(InferPDiskSlotCountSettings, deviceType);
        if (!inferSettings) {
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
            ui64 driveSize = 0;
            TStringStream outDetails;
            if (pdiskConfig->SectorMap) {
                driveSize = pdiskConfig->SectorMap->DeviceSize;
                outDetails << "drive size obtained from SectorMap";
            } else if (std::optional<NPDisk::TDriveData> data = NPDisk::GetDriveData(path, &outDetails)) {
                driveSize = data->Size;
            }

            if (!driveSize) {
                YDB_LOG_ERROR("Unable to determine drive size for inferring PDisk slot count",
                    {"marker", "NW96"},
                    {"path", path},
                    {"details", outDetails.Str()});
            } else {
                InferPDiskSlotCount(pdiskConfig, driveSize, inferSettings.UnitSize, inferSettings.MaxSlots);
                YDB_LOG_DEBUG("Inferred PDisk slot count",
                    {"marker", "NW102"},
                    {"path", path},
                    {"slotCount", pdiskConfig->ExpectedSlotCount},
                    {"slotSizeInUnits", pdiskConfig->SlotSizeInUnits},
                    {"fromDriveSize", driveSize},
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
            const auto [_, inserted] = PDiskByPath.emplace(path, TPDiskByPathInfo{key, std::nullopt});
            Y_DEBUG_ABORT_UNLESS(inserted);
            record.Temporary = temporary;
        } else {
            Y_ABORT_UNLESS(record.Record.GetPDiskGuid() == pdisk.GetPDiskGuid());
            Y_ABORT_UNLESS(!record.Temporary);
            Y_ABORT_UNLESS(!temporary);
            return;
        }

        TPDiskCategory category(record.Record.GetPDiskCategory());
        std::optional<ui64> readBytesPerSecond, writeBytesPerSecond;
        for (const auto& item : Cfg->BlobStorageConfig.GetServiceSet().GetReplBrokerConfig().GetMediaTypeQuota()) {
            if (PDiskTypeToPDiskType(item.GetType()) == category.Type()) {
                if (item.HasReadBytesPerSecond()) {
                    readBytesPerSecond.emplace(item.GetReadBytesPerSecond());
                }
                if (item.HasWriteBytesPerSecond()) {
                    writeBytesPerSecond.emplace(item.GetWriteBytesPerSecond());
                }
            }
        }
        std::optional<ui64> def;
        if (const auto it = DefaultSpeedLimit.find(category.Type()); it != DefaultSpeedLimit.end()) {
            def = it->second;
        }
        readBytesPerSecond = readBytesPerSecond ? readBytesPerSecond : def;
        writeBytesPerSecond = writeBytesPerSecond ? writeBytesPerSecond : def;
        if (readBytesPerSecond) {
            record.ReplPDiskReadQuoter = std::make_shared<TReplQuoter>(*readBytesPerSecond);
        }
        if (writeBytesPerSecond) {
            record.ReplPDiskWriteQuoter = std::make_shared<TReplQuoter>(*writeBytesPerSecond);
        }

        auto pdiskConfig = CreatePDiskConfig(pdisk);
        if (temporary) {
            pdiskConfig->MetadataOnly = true;
        }
        record.ExpectedSlotCount = pdiskConfig->ExpectedSlotCount;
        record.SlotSizeInUnits = pdiskConfig->SlotSizeInUnits;

        YDB_LOG_DEBUG("StartLocalPDisk",
            {"marker", "NW04"},
            {"nodeId", key.NodeId},
            {"PDiskId", key.PDiskId},
            {"path", TString(TStringBuilder() << '"' << pdisk.GetPath() << '"')},
            {"PDiskCategory", TPDiskCategory(record.Record.GetPDiskCategory())},
            {"expectedSlotCount", record.ExpectedSlotCount},
            {"slotSizeInUnits", record.SlotSizeInUnits},
            {"temporary", temporary});

        const ui32 pdiskID = pdisk.GetPDiskID();
        const ui64 pdiskGuid = pdisk.GetPDiskGuid();
        const ui64 pdiskCategory = pdisk.GetPDiskCategory();
        Cfg->PDiskKey.Initialize();
        Cfg->PDiskServiceFactory->Create(ActorContext(), pdiskID, pdiskConfig, Cfg->PDiskKey, AppData()->SystemPoolId, LocalNodeId);
        if (!temporary) {
            Send(WhiteboardId, new NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateUpdate(pdiskID, path, pdiskGuid, pdiskCategory));
            Send(WhiteboardId, new NNodeWhiteboard::TEvWhiteboard::TEvSystemStateAddRole("Storage"));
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

    void TNodeWarden::FinishDestroyLocalPDisk(ui32 pdiskId) {
        std::optional<NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk> pending;

        YDB_LOG_INFO("DestroyLocalPDisk",
            {"marker", "NW36"},
            {"PDiskId", pdiskId});

        if (auto it = LocalPDisks.find({LocalNodeId, pdiskId}); it != LocalPDisks.end()) {
            if (!it->second.Temporary) {
                const TActorId actorId = MakeBlobStoragePDiskID(LocalNodeId, pdiskId);
                TActivationContext::Send(new IEventHandle(TEvents::TSystem::Poison, 0, actorId, {}, nullptr, 0));
            }
            Send(WhiteboardId, new NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateDelete(pdiskId));
            const auto jt = PDiskByPath.find(it->second.Record.GetPath());
            Y_ABORT_UNLESS(jt != PDiskByPath.end() && jt->second.RunningPDiskId == it->first);
            pending = std::move(jt->second.Pending);
            MetadataReadsInFlight.erase(jt->first);
            PDiskByPath.erase(jt);
            auto& cookies = it->second.ShredCookies;
            for (auto it = cookies.begin(); it != cookies.end(); ) {
                const auto& [cookie, generation] = *it++;
                ProcessShredStatus(cookie, generation, "pdisk has been restarted");
            }
            // Retire outstanding rounds, including slots already erased while
            // their DDisk was draining. A replacement must start unblocked.
            auto slay = SlayInFlight.lower_bound({LocalNodeId, pdiskId, 0});
            while (slay != SlayInFlight.end() && slay->first.NodeId == LocalNodeId && slay->first.PDiskId == pdiskId) {
                slay = SlayInFlight.erase(slay);
            }
            LocalPDisks.erase(it);
            PDiskRestartInFlight.erase(pdiskId);
            PDisksWaitingForDDisks.erase(pdiskId);

            // mark vdisks still living over this PDisk as destroyed ones
            for (auto it = LocalVDisks.lower_bound({LocalNodeId, pdiskId, 0}); it != LocalVDisks.end() &&
                    it->first.NodeId == LocalNodeId && it->first.PDiskId == pdiskId; ++it) {
                it->second.UnderlyingPDiskDestroyed = true;
            }
        }

        if (pending) {
            PDisksWaitingToStart.erase(pending->GetPDiskID());
            StartLocalPDisk(*pending, false);

            // start VDisks over this one waiting for their turn
            const ui32 actualPDiskId = pending->GetPDiskID();
            const TVSlotId from(LocalNodeId, actualPDiskId, 0);
            const TVSlotId to(LocalNodeId, actualPDiskId, Max<ui32>());
            for (auto it = LocalVDisks.lower_bound(from); it != LocalVDisks.end() && it->first <= to; ++it) {
                auto& [key, value] = *it;
                Y_ABORT_UNLESS(!value.RuntimeData); // they can't be working
                StartLocalVDiskActor(value);
            }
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
        if (it == PDiskRestartInFlight.end() || PDisksWaitingForDDisks.contains(pdiskId)) {
            // There was no restart in progress.
            return;
        }

        bool requiresAnotherRestart = it->second;

        PDiskRestartInFlight.erase(it);

        const TPDiskKey pdiskKey(LocalNodeId, pdiskId);

        // A successful restart replaces the actor behind the service. A
        // removed PDisk cannot carry these slays over to its replacement:
        // FinishDestroyLocalPDisk erases both the restart and the slays.
        // Invalidate old rounds even if another restart is already queued.
        if (status == NKikimrProto::OK) {
            const auto actorId = TActivationContext::ActorSystem()->LookupLocalService(
                MakeBlobStoragePDiskID(LocalNodeId, pdiskId));
            for (auto& [slot, slay] : SlayInFlight) {
                if (slot.PDiskId == pdiskId) {
                    slay.PDiskActorId = actorId;
                    slay.Round = 0;
                }
            }
        }

        if (requiresAnotherRestart) {
            auto it = LocalPDisks.find(pdiskKey);
            auto pdisk = it->second.Record;
            DoRestartLocalPDisk(pdisk);
            return;
        }

        // Replay even if a destroy already erased the local slot record.
        for (auto& [slot, slay] : SlayInFlight) {
            if (slot.PDiskId == pdiskId && !slay.Round) {
                IssueSlay(slot, slay);
            }
        }
        const TVSlotId from(pdiskKey.NodeId, pdiskKey.PDiskId, 0);
        const TVSlotId to(pdiskKey.NodeId, pdiskKey.PDiskId, Max<ui32>());

        if (status == NKikimrProto::EReplyStatus::OK) {
            TStringStream vdisks;
            bool first = true;
            vdisks << "{";
            for (auto it = LocalVDisks.lower_bound(from); it != LocalVDisks.end() && it->first <= to; ++it) {
                auto& [key, value] = *it;

                PoisonLocalVDisk(value);
                vdisks << (std::exchange(first, false) ? "" : ", ") << value.GetVDiskId().ToString();
                StartLocalVDiskActor(value);
            }

            vdisks << "}";
            YDB_LOG_NOTICE("RestartLocalPDisk has finished",
                {"marker", "NW74"},
                {"PDiskId", pdiskId},
                {"VDiskIds", vdisks.Str()});
        } else {
            for (auto it = LocalVDisks.lower_bound(from); it != LocalVDisks.end() && it->first <= to; ++it) {
                auto& [key, value] = *it;
                if (!value.RuntimeData) {
                    StartLocalVDiskActor(value);
                }
            }
        }

        SendPDiskReport(pdiskId, NKikimrBlobStorage::TEvControllerNodeReport::PD_RESTARTED);
    }

    void TNodeWarden::DoRestartLocalPDisk(const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& pdisk) {
        ui32 pdiskId = pdisk.GetPDiskID();

        YDB_LOG_NOTICE("DoRestartLocalPDisk",
            {"marker", "NW75"},
            {"PDiskId", pdiskId});

        const auto [restartIt, inserted] = PDiskRestartInFlight.try_emplace(pdiskId, false);

        if (!inserted) {
            YDB_LOG_NOTICE("Restart already in progress",
                {"marker", "NW76"},
                {"PDiskId", pdiskId});
            // Restart is already in progress, but we will need to make a new restart, as the configuration changed.
            restartIt->second = true;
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

        PDisksWaitingForDDisks.insert(pdiskId);
        for (const auto& [slot, actorId] : DDiskBySlot) {
            if (slot.PDiskId != pdiskId) {
                continue;
            }
            auto record = LocalVDisks.find(slot);
            if (record != LocalVDisks.end() && record->second.RuntimeData
                    && record->second.RuntimeData->ActorId == actorId) {
                PoisonLocalVDisk(record->second);
            }
        }
        TrySendPDiskRestart(pdiskId);
    }

    void TNodeWarden::TrySendPDiskRestart(ui32 pdiskId) {
        if (!PDisksWaitingForDDisks.contains(pdiskId)) {
            return;
        }
        const auto disk = DDiskBySlot.lower_bound(TVSlotId(LocalNodeId, pdiskId, 0));
        if (disk != DDiskBySlot.end() && disk->first.PDiskId == pdiskId) {
            return;
        }
        PDisksWaitingForDDisks.erase(pdiskId);
        auto it = LocalPDisks.find(TPDiskKey(LocalNodeId, pdiskId));
        if (it == LocalPDisks.end()) {
            PDiskRestartInFlight.erase(pdiskId);
            return;
        }
        const TActorId actorId = MakeBlobStoragePDiskID(LocalNodeId, pdiskId);

        TIntrusivePtr<TPDiskConfig> pdiskConfig = CreatePDiskConfig(it->second.Record);

        Cfg->PDiskKey.Initialize();
        Send(actorId, new TEvBlobStorage::TEvAskWardenRestartPDiskResult(pdiskId, Cfg->PDiskKey, true, pdiskConfig));
    }

    void TNodeWarden::OnUnableToRestartPDisk(ui32 pdiskId, TString error) {
        const TActorId actorId = MakeBlobStoragePDiskID(LocalNodeId, pdiskId);

        Cfg->PDiskKey.Initialize();
        Send(actorId, new TEvBlobStorage::TEvAskWardenRestartPDiskResult(pdiskId, Cfg->PDiskKey, false, nullptr, error));
    }

    void TNodeWarden::MergeServiceSetPDisks(NProtoBuf::RepeatedPtrField<TServiceSetPDisk> *to,
            const NProtoBuf::RepeatedPtrField<TServiceSetPDisk>& from) {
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
            if (localPdiskIt != LocalPDisks.end()) {
                auto& record = localPdiskIt->second;

                if (record.Record.GetReadOnly() != pdisk.GetReadOnly()) {
                    // Changing read-only flag requires restart.
                    entityStatus = NKikimrBlobStorage::RESTART;
                }
            }

            switch (entityStatus) {
                case NKikimrBlobStorage::RESTART:
                    if (localPdiskIt != LocalPDisks.end()) {
                        localPdiskIt->second.Record = pdisk;
                    }
                    DoRestartLocalPDisk(pdisk);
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

        auto processDisk = [&](const TServiceSetPDisk& pdisk) {
            const TPDiskKey key(pdisk);
            if (auto it = LocalPDisks.find(key); it != LocalPDisks.end()) {
                TPDiskRecord& localPDisk = it->second;
                TIntrusivePtr<TPDiskConfig> newPDiskConfig = CreatePDiskConfig(pdisk);
                ui32 newExpectedSlotCount = newPDiskConfig->ExpectedSlotCount;
                ui32 newSlotSizeInUnits = newPDiskConfig->SlotSizeInUnits;
                YDB_LOG_DEBUG("ApplyServiceSetPDisks",
                    {"marker", "NW110"},
                    {"PDiskId", key.PDiskId},
                    {"newExpectedSlotCount", newExpectedSlotCount},
                    {"oldExpectedSlotCount", localPDisk.ExpectedSlotCount},
                    {"newSlotSizeInUnits", newSlotSizeInUnits},
                    {"oldSlotSizeInUnits", localPDisk.SlotSizeInUnits});
                if (newExpectedSlotCount != localPDisk.ExpectedSlotCount ||
                        newSlotSizeInUnits != localPDisk.SlotSizeInUnits) {
                    YDB_LOG_DEBUG("SendChangeExpectedSlotCount",
                        {"marker", "NW107"},
                        {"PDiskId", key.PDiskId},
                        {"expectedSlotCount", newExpectedSlotCount},
                        {"slotSizeInUnits", newSlotSizeInUnits});

                    const TActorId pdiskActorId = MakeBlobStoragePDiskID(LocalNodeId, key.PDiskId);
                    Send(pdiskActorId, new NPDisk::TEvChangeExpectedSlotCount(newExpectedSlotCount, newSlotSizeInUnits));

                    localPDisk.ExpectedSlotCount = newExpectedSlotCount;
                    localPDisk.SlotSizeInUnits = newSlotSizeInUnits;
                }
            } else {
                StartLocalPDisk(pdisk, false);
            }
            pdiskToDelete.erase(key);
            pathsToResetPending.erase(pdisk.GetPath());

            if (pdisk.HasStop() && pdisk.GetStop()) {
                const TActorId actorId = MakeBlobStoragePDiskID(LocalNodeId, key.PDiskId);
                Send(actorId, new NPDisk::TEvYardControl(NPDisk::TEvYardControl::EAction::PDiskStop, nullptr));
            }
        };

        for (const auto& pdisk : StaticServices.GetPDisks()) {
            processDisk(pdisk);
        }
        for (const auto& pdisk : DynamicServices.GetPDisks()) {
            processDisk(pdisk);
        }

        for (const auto& [key, value] : LocalVDisks) {
            pdiskToDelete.erase({key.NodeId, key.PDiskId});
        }

        for (const TPDiskKey& key : pdiskToDelete) {
            DestroyLocalPDisk(key.PDiskId);
        }
        for (const TString& path : pathsToResetPending) {
            if (const auto it = PDiskByPath.find(path); it != PDiskByPath.end()) {
                PDisksWaitingToStart.erase(it->second.Pending->GetPDiskID());
                it->second.Pending.reset();
            }
        }
    }

    class TNodeWarden::TPDiskMetadataInteractionActor : public TActorBootstrapped<TPDiskMetadataInteractionActor> {
        const TPDiskKey PDiskKey;
        const TActorId PDiskActorId;
        std::weak_ptr<TPDiskRecord::TLifetimeToken> PDiskLifetime;
        std::unique_ptr<IEventHandle> OriginalEv;
        std::unique_ptr<IEventBase> ConvertedEv;
        TActorId ParentId;
        const char* const EventType;
        std::optional<TString> ReadPath;
        std::unique_ptr<IEventHandle> Forward;

    public:
        TPDiskMetadataInteractionActor(TPDiskKey pdiskKey, std::weak_ptr<TPDiskRecord::TLifetimeToken> pdiskLifetime,
                TAutoPtr<IEventHandle> originalEv,
                std::unique_ptr<IEventBase> convertedEv, const char *eventType,
                std::optional<TString> readPath = {})
            : PDiskKey(pdiskKey)
            , PDiskActorId(TActivationContext::ActorSystem()->LookupLocalService(
                MakeBlobStoragePDiskID(pdiskKey.NodeId, pdiskKey.PDiskId)))
            , PDiskLifetime(std::move(pdiskLifetime))
            , OriginalEv(originalEv.Release())
            , ConvertedEv(std::move(convertedEv))
            , EventType(eventType)
            , ReadPath(std::move(readPath))
        {}

        void Bootstrap(TActorId parentId) {
            ParentId = parentId;
            Y_ABORT_UNLESS(PDiskKey.NodeId == SelfId().NodeId());
            if (PDiskActorId) {
                Send(PDiskActorId, ConvertedEv.release(), IEventHandle::FlagTrackDelivery);
            } else {
                Send(SelfId(), new TEvents::TEvUndelivered(ConvertedEv->Type(), TEvents::TEvUndelivered::ReasonActorUnknown));
            }
            Become(&TThis::StateFunc, TDuration::Seconds(30), new TEvents::TEvWakeup);
        }

        void Handle(TEvents::TEvUndelivered::TPtr /*ev*/) {
            Forward = std::move(OriginalEv);
            PassAway();
        }

        void Handle(NPDisk::TEvReadMetadataResult::TPtr ev) {
            auto *msg = ev->Get();
            NKikimrBlobStorage::TPDiskMetadataRecord record;
            TRope rope(std::move(msg->Metadata));
            TRopeStream stream(rope.begin(), rope.size());
            YDB_LOG_DEBUG("TEvReadMetadataResult",
                {"marker", "NW59"},
                {"PDiskId", PDiskKey.PDiskId},
                {"outcome", msg->Outcome},
                {"PDiskGuid", msg->PDiskGuid},
                {"metadataSize", rope.size()});
            if (msg->Outcome == NPDisk::EPDiskMetadataOutcome::OK && !record.ParseFromZeroCopyStream(&stream)) {
                YDB_LOG_CRIT("ParseFromString failed for TPDiskMetadataRecord",
                    {"marker", "NW44"},
                    {"PDiskId", PDiskKey.PDiskId});
                msg->Outcome = NPDisk::EPDiskMetadataOutcome::ERROR;
            }
            Forward = std::make_unique<IEventHandle>(OriginalEv->Sender, SelfId(),
                new TEvNodeWardenReadMetadataResult(msg->PDiskGuid, msg->Outcome, std::move(record)),
                0, OriginalEv->Cookie);
            PassAway();
        }

        void Handle(NPDisk::TEvWriteMetadataResult::TPtr ev) {
            auto *msg = ev->Get();
            YDB_LOG_DEBUG("TEvWriteMetadataResult",
                {"marker", "NW60"},
                {"PDiskId", PDiskKey.PDiskId},
                {"outcome", msg->Outcome},
                {"PDiskGuid", msg->PDiskGuid});
            Forward = std::make_unique<IEventHandle>(OriginalEv->Sender, SelfId(),
                new TEvNodeWardenWriteMetadataResult(msg->PDiskGuid, msg->Outcome), 0, OriginalEv->Cookie);
            PassAway();
        }

        void PassAway() override {
            Send(ParentId, new TEvPrivate::TEvDereferencePDisk(PDiskKey, std::move(PDiskLifetime),
                std::move(ReadPath), std::move(Forward)));
            TActorBootstrapped::PassAway();
        }

        void HandleWakeup() {
            YDB_LOG_WARN("Still waiting for PDisk metadata request",
                {"marker", "NW61"},
                {"PDiskId", PDiskKey.PDiskId},
                {"eventType", EventType});
            // Keep the request and its PDisk reference alive: timing out is not
            // evidence that metadata is absent, or that startup cannot finish.
            // Releasing the last reference here would restart a slow disk's scan.
            Schedule(TDuration::Seconds(30), new TEvents::TEvWakeup);
        }

        STRICT_STFUNC(StateFunc,
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(NPDisk::TEvReadMetadataResult, Handle);
            hFunc(NPDisk::TEvWriteMetadataResult, Handle);
            cFunc(TEvents::TSystem::Wakeup, HandleWakeup);
        )
    };

    void TNodeWarden::Handle(TEvNodeWardenReadMetadata::TPtr ev) {
        const TString path = ev->Get()->Path;
        YDB_LOG_DEBUG("TEvNodeWardenReadMetadata",
            {"marker", "NW56"},
            {"path", path});
        const auto key = MetadataReadsInFlight.contains(path)
            ? std::optional<TPDiskKey>() : GetPDiskForMetadata(path);
        if (!key) {
            Send(ev->Sender, new TEvNodeWardenReadMetadataResult(std::nullopt, NPDisk::EPDiskMetadataOutcome::ERROR, {}),
                0, ev->Cookie);
            return;
        }
        MetadataReadsInFlight.emplace(path,
            Register(new TPDiskMetadataInteractionActor(*key, LocalPDisks.at(*key).LifetimeToken, ev.Release(),
                std::make_unique<NPDisk::TEvReadMetadata>(), "TEvNodeWardenReadMetadata", path)));
    }

    void TNodeWarden::Handle(TEvNodeWardenWriteMetadata::TPtr ev) {
        auto *msg = ev->Get();
        TString data;
        const bool success = msg->Record.SerializeToString(&data);
        Y_ABORT_UNLESS(success);
        const TString& path = msg->Path;
        YDB_LOG_DEBUG("TEvNodeWardenWriteMetadata",
            {"marker", "NW57"},
            {"path", path},
            {"metadataSize", data.size()});
        const auto key = GetPDiskForMetadata(path);
        if (!key) {
            Send(ev->Sender, new TEvNodeWardenWriteMetadataResult(std::nullopt, NPDisk::EPDiskMetadataOutcome::ERROR),
                0, ev->Cookie);
            return;
        }
        Register(new TPDiskMetadataInteractionActor(*key, LocalPDisks.at(*key).LifetimeToken, ev.Release(),
            std::make_unique<NPDisk::TEvWriteMetadata>(TRcBuf(std::move(data))), "TEvNodeWardenWriteMetadata"));
    }

    std::optional<TPDiskKey> TNodeWarden::GetPDiskForMetadata(const TString& path) {
        TPDiskKey key(LocalNodeId, Max<ui32>());
        if (const auto it = PDiskByPath.find(path); it != PDiskByPath.end()) {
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
        if (pdisk.StopCookie) {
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
                        case TEvNodeWardenWriteMetadataResult::EventType:
                            metadataReady = msg.Forward->Get<TEvNodeWardenWriteMetadataResult>()->Outcome
                                == NPDisk::EPDiskMetadataOutcome::OK;
                            break;
                    }
                }
                if (!metadataReady || PDiskByPath.at(pdisk.Record.GetPath()).Pending) {
                    Y_ABORT_UNLESS(!pdisk.StopCookie && !pdisk.StopForward);
                    pdisk.StopForward = std::move(msg.Forward);
                    DestroyLocalPDisk(it->first.PDiskId);
                } else {
                    if (!pdisk.TemporaryIdleDeadline) {
                        Schedule(TemporaryPDiskIdleTimeout,
                            new TEvPrivate::TEvCleanupTemporaryPDisk(it->first, pdisk.LifetimeToken));
                    }
                    pdisk.TemporaryIdleDeadline = TActivationContext::Monotonic() + TemporaryPDiskIdleTimeout;
                }
            }
        } else if (msg.Forward) {
            switch (msg.Forward->GetTypeRewrite()) {
                case TEvNodeWardenReadMetadata::EventType:
                    msg.Forward = std::make_unique<IEventHandle>(msg.Forward->Sender, SelfId(),
                        new TEvNodeWardenReadMetadataResult(std::nullopt, NPDisk::EPDiskMetadataOutcome::ERROR, {}),
                        0, msg.Forward->Cookie);
                    break;
                case TEvNodeWardenWriteMetadata::EventType:
                    msg.Forward = std::make_unique<IEventHandle>(msg.Forward->Sender, SelfId(),
                        new TEvNodeWardenWriteMetadataResult(std::nullopt, NPDisk::EPDiskMetadataOutcome::ERROR),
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
