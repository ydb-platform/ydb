#include <library/cpp/testing/unittest/registar.h>

#include <ydb/core/base/services/blobstorage_service_id.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/blobstorage/ddisk/ddisk.h>
#include <ydb/core/blobstorage/ddisk/ddisk_actor_test_peer.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_config.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_tools.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_config.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/library/actors/core/executor_pool_basic.h>
#include <ydb/library/pdisk_io/aio.h>
#include <ydb/library/pdisk_io/sector_map.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/folder/tempdir.h>
#include <util/generic/size_literals.h>
#include <util/generic/yexception.h>
#include <util/random/entropy.h>

#include <algorithm>
#include <cstring>
#include <numeric>
#include <random>
#include <set>

namespace NKikimr {
namespace {

using NKikimrBlobStorage::NDDisk::TReplyStatus;

constexpr ui32 MinBlockSize = 4096;
constexpr ui32 PDiskId = 1;
constexpr ui32 SlotId = 1;
constexpr ui32 ChunkSize = 16u << 20; // note that PDisk allocates slightly bigger chunk
constexpr ui32 ChunkCount = 1000;
constexpr ui64 DiskSize = (ui64)ChunkSize * ChunkCount;
constexpr ui64 DefaultPDiskSequence = 0x7e5700007e570000;

void FormatDisk(const TString& path, ui64 guid, std::optional<ui32> physicalChunkSize = std::nullopt) {
    NPDisk::TKey chunkKey;
    NPDisk::TKey logKey;
    NPDisk::TKey sysLogKey;
    EntropyPool().Read(&chunkKey, sizeof(chunkKey));
    EntropyPool().Read(&logKey, sizeof(logKey));
    EntropyPool().Read(&sysLogKey, sizeof(sysLogKey));

    TFormatOptions options;
    options.EnableSmallDiskOptimization = true;
    options.PhysicalChunkSizeBytes = physicalChunkSize;
    FormatPDisk(path, DiskSize, MinBlockSize, ChunkSize, guid,
        chunkKey, logKey, sysLogKey, DefaultPDiskSequence, "ddisk_pdisk_test", options);
}

struct TPDiskInfo {
    ui32 PDiskId;
    ui64 PDiskGuid;
};

struct TDiskInfo {
    TActorId DDiskServiceId;
    ui32 PDiskId;        // shorthand for PDisks[PDiskIdx].PDiskId
    ui32 SlotId;
    ui64 OwnerRound = 2;
    ui32 PDiskIdx = 0;   // index into TTestContext::PDisks
    ui32 GroupId = 0;    // unique per disk slot so PDisk treats them as distinct VDisks
};

struct TEvProbeReservations : TEventLocal<TEvProbeReservations, EventSpaceBegin(TEvents::ES_PRIVATE) + 100> {};
struct TEvReservationsSettled : TEventLocal<TEvReservationsSettled, EventSpaceBegin(TEvents::ES_PRIVATE) + 101> {
    bool Settled;
    explicit TEvReservationsSettled(bool settled) : Settled(settled) {}
};

struct TEvControlGate : TEventLocal<TEvControlGate, EventSpaceBegin(TEvents::ES_PRIVATE) + 102> {
    ui32 Type = 0;
    bool Release = false;
    bool Broken = false;
    NKikimrProto::EReplyStatus LogStatus = NKikimrProto::OK;
    TEvControlGate(ui32 type = 0, bool release = false, bool broken = false)
        : Type(type), Release(release), Broken(broken) {
        }
};
struct TEvGateState : TEventLocal<TEvGateState, EventSpaceBegin(TEvents::ES_PRIVATE) + 103> {
    size_t Held;
    ui64 IoCompletions;
    bool Router;
    size_t Reserved;
    ui64 LastLogLsn = 0;
    NKikimrProto::EReplyStatus LastLogStatus = NKikimrProto::OK;
    TEvGateState(size_t held, ui64 io, bool router, size_t reserved)
        : Held(held), IoCompletions(io), Router(router), Reserved(reserved) {
        }
};

// System resumes bypass a decorator's state function. This ordinary envelope lets
// the real-thread fixture inspect them before forwarding the untouched system event.
struct TEvProbeBatchResume : TEventLocal<TEvProbeBatchResume, EventSpaceBegin(TEvents::ES_PRIVATE) + 104> {
    TAutoPtr<IEventHandle> Original;

    explicit TEvProbeBatchResume(IEventHandle* original)
        : Original(original) {
    }
};

class TProbeBatchResumeExecutorPool : public TBasicExecutorPool {
    static void WrapBatchResume(std::unique_ptr<IEventHandle>& event) {
        if (event->GetTypeRewrite() == TEvents::TEvResumeRunnable::EventType) {
            const TActorId recipient = event->GetRecipientRewrite();
            const TActorId sender = event->Sender;
            const ui64 cookie = event->Cookie;
            auto envelope = NActors::MakeEventUnique<TEvProbeBatchResume>(event.release());
            event = IEventHandle::CreateUnique(recipient, sender, envelope.release(), 0, cookie);
        }
    }

public:
    TProbeBatchResumeExecutorPool()
        : TBasicExecutorPool(0, 2, 20, "System") {
    }

    bool Send(std::unique_ptr<IEventHandle>& event) override {
        WrapBatchResume(event);
        return TBasicExecutorPool::Send(event);
    }

    bool SpecificSend(std::unique_ptr<IEventHandle>& event) override {
        WrapBatchResume(event);
        return TBasicExecutorPool::SpecificSend(event);
    }
};

// A mailbox probe avoids racing test-thread reads of the actor's reservation state.
class TReservationProbeDecorator : public TDecorator {
    ui32 GateType = 0;
    NKikimrProto::EReplyStatus GateLogStatus = NKikimrProto::OK;
    ui64 LastLogLsn = 0;
    NKikimrProto::EReplyStatus LastLogStatus = NKikimrProto::OK;
    ui64 IoCompletions = 0;
    std::vector<TAutoPtr<IEventHandle>> Held;
    std::set<IEventHandle*> Released;
public:
    explicit TReservationProbeDecorator(IActor* actor)
        : TDecorator(THolder<IActor>(actor))
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
        if (ev->GetTypeRewrite() == TEvProbeBatchResume::EventType) {
            IEventHandle* original = ev->Get<TEvProbeBatchResume>()->Original.Release();
            ev.Reset(original);
        }
        const auto type = ev->GetTypeRewrite();
        if (type == TEvControlGate::EventType) {
            const auto& command = *ev->Get<TEvControlGate>();
            if (command.Type) {
                GateType = command.Type;
                GateLogStatus = command.LogStatus;
            }
            if (command.Broken) {
                NDDisk::TDDiskActorTestPeer::EnterBroken(*static_cast<NDDisk::TDDiskActor*>(Actor.Get()),
                    "native gated interruption");
            }
            if (command.Release) {
                GateType = command.Type;
                for (auto& event : Held) {
                    Released.insert(event.Get()); ctx.Send(event.Release());
                }
                Held.clear();
            }
            bool router = false;
#if defined(__linux__)
            router = NDDisk::TDDiskActorTestPeer::UsesRouter(*static_cast<NDDisk::TDDiskActor*>(Actor.Get()));
#endif
            auto state = NActors::MakeEventUnique<TEvGateState>(Held.size(), IoCompletions, router,
                NDDisk::TDDiskActorTestPeer::ReservedChunks(*static_cast<NDDisk::TDDiskActor*>(Actor.Get())));
            state->LastLogLsn = LastLogLsn;
            state->LastLogStatus = LastLogStatus;
            ctx.Send(ev->Sender, state.release());
            return false;
        }
        if (Released.erase(ev.Get())) {
            return true;
        }
        if (type == NPDisk::TEvLogResult::EventType) {
            const auto& log = *ev->Get<NPDisk::TEvLogResult>();
            if (!log.Results.empty()) {
                LastLogLsn = log.Results.back().Lsn;
                LastLogStatus = log.Status;
            }
        }
        const bool batchResume = type == TEvents::TEvResumeRunnable::EventType;
        if (batchResume) {
            ++IoCompletions;
        }
        if (type == GateType && (type != TEvents::TEvResumeRunnable::EventType || batchResume)
                && (type != NPDisk::TEvLogResult::EventType
                || ev->Get<NPDisk::TEvLogResult>()->Status == GateLogStatus)) {
            Held.emplace_back(ev.Release());
            return false;
        }
        if (ev->GetTypeRewrite() != TEvProbeReservations::EventType) {
            return true;
        }
        ctx.Send(ev->Sender, NActors::NewEvent<TEvReservationsSettled>(
            NDDisk::TDDiskActorTestPeer::ReservationsSettled(*static_cast<NDDisk::TDDiskActor*>(Actor.Get()))));
        return false;
    }
};

// Keep real PDisk reservations across DDisk-only restarts by losing best-effort
// shutdown requests. Tracked startup repair still reaches the real PDisk.
class TDropShutdownReleasesDecorator : public TDecorator {
public:
    explicit TDropShutdownReleasesDecorator(IActor* actor)
        : TDecorator(THolder<IActor>(actor))
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext&) override {
        return !(ev->GetTypeRewrite() == NPDisk::TEvChunkForget::EventType && ev->Cookie == 0);
    }
};

class TTestContext {
    THolder<NActors::TTestActorRuntime> Runtime;
    std::shared_ptr<NPDisk::IIoContextFactory> IoContext;
    TTempDir TempDir;
    TIntrusivePtr<::NMonitoring::TDynamicCounters> Counters;
    NDDisk::TDDiskConfig DDiskConfig;
    TIntrusivePtr<NPDisk::TSectorMap> SectorMap;
    std::optional<NDDisk::TPersistentBufferFormat> CustomPBFormat;
    bool ProbeReservations = false;
    bool AbandonReservations = false;
    NMonitoring::TDynamicCounters::TCounterPtr UncommittedChunkCount;
    NPDisk::TMainKey PDiskMainKey{.Keys = {DefaultPDiskSequence}, .IsInitialized = true};
    std::optional<ui32> PhysicalChunkSize;

public:
    TActorId Edge;
    TActorId DDiskServiceId;
    TVector<TPDiskInfo> PDisks;
    TVector<TDiskInfo> Disks;
    ui32 NodeId = 0;

    explicit TTestContext(NDDisk::TDDiskConfig ddiskConfig = {}, NLog::EPriority ddiskLogPriority = NLog::PRI_ERROR,
            ui32 numDisks = 1, std::optional<ui32> physicalChunkSize = std::nullopt,
            bool probeReservations = false, bool abandonReservations = false,
            TIntrusivePtr<NPDisk::TSectorMap> sectorMap = nullptr,
            std::optional<NDDisk::TPersistentBufferFormat> pbFormat = std::nullopt,
            bool separateLog = false)
        : SectorMap(std::move(sectorMap))
        , CustomPBFormat(std::move(pbFormat))
        , PhysicalChunkSize(physicalChunkSize)
    {
        Y_ENSURE(!SectorMap || numDisks == 1, "SectorMap supports exactly one PDisk");
        NActors::TTestActorRuntime::ResetFirstNodeId();
        Counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        Runtime.Reset(new NActors::TTestActorRuntime(1, 1, true));
        if (probeReservations) {
            Runtime->SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
                setup->Executors[0].Reset(new TProbeBatchResumeExecutorPool);
            };
        }

        auto appData = MakeHolder<TAppData>(0, 0, 0, 0, TMap<TString, ui32>(), nullptr, nullptr, nullptr, nullptr);
        IoContext = std::make_shared<NPDisk::TIoContextFactoryOSS>();
        appData->IoContextFactory = IoContext.get();

        Runtime->SetLogBackend(CreateStderrBackend());
        Runtime->Initialize(NActors::TTestActorRuntime::TEgg{appData.Release(), nullptr, {}, {}, {}});
        Runtime->SetLogPriority(NKikimrServices::BS_PDISK, NLog::PRI_ERROR);
        Runtime->SetLogPriority(NKikimrServices::BS_DDISK, ddiskLogPriority);

        Edge = Runtime->AllocateEdgeActor();
        NodeId = Runtime->GetNodeId(0);
        DDiskConfig = ddiskConfig;
        ProbeReservations = probeReservations;
        AbandonReservations = abandonReservations;

        for (ui32 d = 0; d < numDisks; ++d) {
            AddDDiskOnPDisk(AddPDisk(separateLog));
        }

        DDiskServiceId = Disks[0].DDiskServiceId;
    }

    // Formats a fresh on-disk file, registers a new PDisk actor for it, and returns its
    // index in PDisks. Does NOT attach a DDisk; use AddDDiskOnPDisk for that.
    ui32 AddPDisk(bool separateLog = false) {
        Y_ENSURE(!SectorMap || PDisks.empty(), "SectorMap supports exactly one PDisk");
        const ui32 p = static_cast<ui32>(PDisks.size());
        const ui32 pdiskId = PDiskId + p;
        const ui64 pdiskGuid = 12345 + p;

        TString path = TempDir() + "/pdisk_" + ToString(p) + ".dat";
        if (!SectorMap) {
            TFile file(path.c_str(), OpenAlways | RdWr);
            file.Resize(DiskSize);
            file.Close();
        }
        if (SectorMap) {
            TFormatOptions options;
            options.SectorMap = SectorMap;
            options.EnableSectorEncryption = false;
            options.PhysicalChunkSizeBytes = PhysicalChunkSize;
            FormatPDisk(path, SectorMap->GetDeviceSize(), MinBlockSize, ChunkSize, pdiskGuid,
                1, 2, 3, DefaultPDiskSequence, "pb_benchmark", options);
        } else {
            FormatDisk(path, pdiskGuid, PhysicalChunkSize);
        }

        TIntrusivePtr<TPDiskConfig> pdiskConfig = new TPDiskConfig(path, pdiskGuid, pdiskId, 0);
        pdiskConfig->SectorMap = SectorMap;
        if (SectorMap) {
            pdiskConfig->FeatureFlags.SetEnablePDiskDataEncryption(false);
        }
        pdiskConfig->ChunkSize = ChunkSize;
        pdiskConfig->PhysicalChunkSize = PhysicalChunkSize.value_or(0);
        pdiskConfig->GetDriveDataSwitch = NKikimrBlobStorage::TPDiskConfig::DoNotTouch;
        pdiskConfig->WriteCacheSwitch = NKikimrBlobStorage::TPDiskConfig::DoNotTouch;
        pdiskConfig->FeatureFlags.SetEnableSmallDiskOptimization(true);
        if (separateLog) {
            pdiskConfig->FeatureFlags.SetEnablePDiskLogForSmallDisks(true);
        }
        if (ProbeReservations && p == 0) {
            UncommittedChunkCount = GetServiceCounters(Counters, "pdisks")
                ->GetSubgroup("pdisk", Sprintf("%09u", pdiskId))
                ->GetSubgroup("media", to_lower(pdiskConfig->PDiskCategory.TypeStrShort()))
                ->GetSubgroup("subsystem", "chunks")->GetCounter("UncommitedDataChunks", false);
        }

        IActor* pdiskActor = CreatePDisk(pdiskConfig.Get(), PDiskMainKey, Counters);
        if (AbandonReservations) {
            pdiskActor = new TDropShutdownReleasesDecorator(pdiskActor);
        }
        TActorId pdiskActorId = Runtime->Register(pdiskActor);

        TActorId pdiskServiceId = MakeBlobStoragePDiskID(NodeId, pdiskId);
        Runtime->RegisterService(pdiskServiceId, pdiskActorId);

        PDisks.push_back(TPDiskInfo{pdiskId, pdiskGuid});
        return p;
    }

    // Attaches a new DDisk slot on the given PDisk. The slot id auto-increments per-PDisk
    // (1, 2, 3, ...) and the new slot uses a fresh group id so PDisk treats it as a
    // distinct VDisk owner. Returns the new disk's index in Disks.
    ui32 AddDDiskOnPDisk(ui32 pdiskIdx, EGroupConfigurationType type = EGroupConfigurationType::Static) {
        ui32 slotId = SlotId;
        for (const auto& d : Disks) {
            if (d.PDiskIdx == pdiskIdx) {
                slotId = std::max(slotId, d.SlotId + 1);
            }
        }
        const ui32 d = static_cast<ui32>(Disks.size());
        Disks.push_back(TDiskInfo{
            .DDiskServiceId = {},
            .PDiskId = PDisks[pdiskIdx].PDiskId,
            .SlotId = slotId,
            .OwnerRound = 2,
            .PDiskIdx = pdiskIdx,
            .GroupId = TGroupID(type, 0, d).GetRaw(), // unique per disk slot
        });
        StartDDisk(d);
        return d;
    }

    // Adds a new PDisk + DDisk pair (1:1) and returns the new disk's index.
    ui32 AddDisk() {
        const ui32 pdiskIdx = AddPDisk();
        return AddDDiskOnPDisk(pdiskIdx);
    }

    void StartDDisk(ui32 diskIdx) {
        const auto& info = Disks[diskIdx];
        const ui32 pdiskId = info.PDiskId;
        const ui64 pdiskGuid = PDisks[info.PDiskIdx].PDiskGuid;
        const ui32 slotId = info.SlotId;
        const ui64 ownerRound = Disks[diskIdx].OwnerRound++;
        TActorId pdiskServiceId = MakeBlobStoragePDiskID(NodeId, pdiskId);

        TVector<TActorId> actorIds = {
            MakeBlobStorageDDiskId(NodeId, pdiskId, slotId),
        };
        auto groupInfo = MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupType::ErasureNone, ui32(1), ui32(1),
            ui32(1), &actorIds, TBlobStorageGroupInfo::EEM_ENC_V1, TBlobStorageGroupInfo::ELCP_IN_USE,
            TCypherKey((const ui8*)"TestKey", 8), TGroupId::FromValue(info.GroupId));

        TVDiskConfig::TBaseInfo baseInfo(
            TVDiskIdShort(groupInfo->GetVDiskId(0)),
            pdiskServiceId,
            pdiskGuid,
            pdiskId,
            NPDisk::DEVICE_TYPE_NVME,
            slotId,
            NKikimrBlobStorage::TVDiskKind::Default,
            ownerRound,
            "ddisk_pool");

        NDDisk::TPersistentBufferFormat pbFormat = CustomPBFormat.value_or(
            NDDisk::TPersistentBufferFormat{256, 4, ChunkSize, 8});
        NDDisk::TDDiskConfig cfg = DDiskConfig;
        IActor* ddiskActor = NDDisk::CreateDDiskActor(std::move(baseInfo), groupInfo,
            std::move(pbFormat), std::move(cfg), Counters);
        if (ProbeReservations) {
            ddiskActor = new TReservationProbeDecorator(ddiskActor);
        }

        TActorId ddiskActorId = Runtime->Register(ddiskActor);
        TActorId ddiskServiceId = MakeBlobStorageDDiskId(NodeId, pdiskId, slotId);
        Runtime->RegisterService(ddiskServiceId, ddiskActorId);

        Disks[diskIdx].DDiskServiceId = ddiskServiceId;
    }

    void StopDDisk(ui32 diskIdx) {
        const auto wardenEdge = Runtime->AllocateEdgeActor();
        Runtime->RegisterService(MakeBlobStorageNodeWardenID(NodeId), wardenEdge);
        Runtime->Send(IEventHandle::Create(Disks[diskIdx].DDiskServiceId, Edge,
            new TEvents::TEvPoison()));
        // Router callbacks can keep the actor in Stopping after poison. Gone
        // marks completed shutdown without racing it with a client probe.
        auto gone = Runtime->GrabEdgeEventRethrow<TEvents::TEvGone>(wardenEdge, TDuration::Seconds(30));
        UNIT_ASSERT(gone);
    }

    void RestartDDisk(ui32 diskIdx) {
        StopDDisk(diskIdx);
        StartDDisk(diskIdx);
        DDiskServiceId = Disks[0].DDiskServiceId;
    }

    // Restart the underlying PDisk (identified by a disk slot) while keeping the DDisk
    // actor running. Mirrors RestartPDiskSync in blobstorage_pdisk_ut_env.h: the PDisk
    // actor stays the same (same ActorId, so DDisk's BaseInfo.PDiskActorID remains valid),
    // but PDisk re-reads from disk and any in-memory reservations / owner rounds are gone.
    void RestartPDisk(ui32 diskIdx) {
        RestartPDiskByPDiskIdx(Disks[diskIdx].PDiskIdx);
    }

    void RestartPDiskByPDiskIdx(ui32 pdiskIdx) {
        const ui32 pdiskId = PDisks[pdiskIdx].PDiskId;
        TActorId pdiskServiceId = MakeBlobStoragePDiskID(NodeId, pdiskId);

        Runtime->Send(IEventHandle::Create(pdiskServiceId, Edge,
            NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStop, nullptr)));
        auto stopRes = Grab<NPDisk::TEvYardControlResult>();
        UNIT_ASSERT_VALUES_EQUAL(stopRes->Get()->Status, NKikimrProto::OK);

        Runtime->Send(IEventHandle::Create(pdiskServiceId, Edge,
            NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStart,
                reinterpret_cast<void*>(&PDiskMainKey))));
        auto startRes = Grab<NPDisk::TEvYardControlResult>();
        UNIT_ASSERT_VALUES_EQUAL(startRes->Get()->Status, NKikimrProto::OK);
    }

    // Real-thread runtime: DDisk/PDisk complete trailing chunk-reserve refills and
    // chunk-map log replies asynchronously after write replies return to the edge.
    // Wait a quiet window so RestartPDisk does not deliver INVALID_ROUND for those
    // still-in-flight owner-stamped ops (which would stop the DDisk early).
    void QuiesceInFlightPDiskOps(TDuration quietWindow = TDuration::MilliSeconds(200)) {
        Sleep(quietWindow);
    }

    void WaitForReservationsSettled() {
        UNIT_ASSERT(ProbeReservations);
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        while (!SendAndGrab<TEvReservationsSettled>(NActors::NewEvent<TEvProbeReservations>())->Get()->Settled) {
            UNIT_ASSERT_C(TInstant::Now() < deadline, "DDisk reservations did not settle");
            Sleep(TDuration::MilliSeconds(10));
        }
    }

    ui64 UncommittedChunks() const {
        UNIT_ASSERT(UncommittedChunkCount);
        return UncommittedChunkCount->Val();
    }

    void WaitForReservationsReleased() {
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        while (UncommittedChunks()) {
            UNIT_ASSERT_C(TInstant::Now() < deadline, "PDisk reservations were not released");
            Sleep(TDuration::MilliSeconds(10));
        }
    }

    void ForceCutLog(ui32 diskIdx) {
        Runtime->Send(IEventHandle::Create(Disks[diskIdx].DDiskServiceId, Edge,
            NActors::NewEvent<NPDisk::TEvCutLog>(0, 0, Max<ui64>(), 0, 0, 0, 0)));
    }

    void Send(IEventBase* event, ui64 cookie = 0) {
        Runtime->Send(IEventHandle::Create(DDiskServiceId, Edge, event, 0, cookie));
    }

    void SendTo(ui32 diskIdx, IEventBase* event, ui64 cookie = 0) {
        Runtime->Send(IEventHandle::Create(Disks[diskIdx].DDiskServiceId, Edge, event, 0, cookie));
    }

    template<typename TEvent>
    typename TEvent::TPtr SendToPDiskAndGrab(IEventBase* event) {
        Runtime->Send(IEventHandle::Create(MakeBlobStoragePDiskID(NodeId, PDiskId), Edge, event));
        return Grab<TEvent>();
    }

    void DecreaseDispatchTimeout() {
        Runtime->SetDispatchTimeout(TDuration::Seconds(1));
    }

    template<typename TEvent>
    typename TEvent::TPtr Grab(TDuration timeout = TDuration::Seconds(30)) {
        return Runtime->GrabEdgeEventRethrow<TEvent>(Edge, timeout);
    }

    // Asserts that no event of the given type arrives at Edge within the timeout.
    // GrabEdgeEvent throws TEmptyEventQueueException when the event queue drains
    // before the timeout -- we treat that the same as "no matching event".
    template<typename TEvent>
    void ExpectNoReply(TDuration wait = TDuration::Seconds(1)) {
        try {
            auto reply = Runtime->GrabEdgeEvent<TEvent>(Edge, wait);
            UNIT_ASSERT_C(!reply, "Unexpected " << TypeName<TEvent>() << " reply");
        } catch (const NActors::TEmptyEventQueueException&) {
            // expected
        }
    }

    template<typename TEvent>
    typename TEvent::TPtr SendAndGrab(IEventBase* event, ui64 cookie = 0) {
        Send(event, cookie);
        return Grab<TEvent>();
    }

    template<typename TEvent>
    typename TEvent::TPtr SendToAndGrab(ui32 diskIdx, IEventBase* event, ui64 cookie = 0) {
        SendTo(diskIdx, event, cookie);
        return Grab<TEvent>();
    }
};

template<typename TResponseEvent>
void AssertStatus(const typename TResponseEvent::TPtr& ev, TReplyStatus::E status) {
    const auto& record = ev->Get()->Record;
    const auto actual = static_cast<TReplyStatus::E>(record.GetStatus());
    UNIT_ASSERT_C(actual == status, TStringBuilder()
        << "actual# " << NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(actual)
        << " expected# " << NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(status)
        << " errorReason# " << record.GetErrorReason());
}

TString MakeData(char ch, ui32 size) {
    TString data = TString::Uninitialized(size);
    memset(data.Detach(), ch, data.size());
    return data;
}

TRope MakeAlignedRope(const TString& data) {
    auto buf = TRcBuf::UninitializedPageAligned(data.size());
    std::memset(buf.GetDataMut(), 0, data.size());
    memcpy(buf.GetDataMut(), data.data(), data.size());
    return TRope(std::move(buf));
}

TString MakeDataWithIndex(ui32 idx, ui32 size) {
    TString data = TString::Uninitialized(size);
    ui32* ptr = reinterpret_cast<ui32*>(data.Detach());
    for (ui32 i = 0; i < size / sizeof(ui32); ++i) {
        ptr[i] = idx;
    }
    return data;
}

TString MakeDataWithTabletAndBlock(ui32 tabletId, ui32 blockIdx, ui32 size) {
    TString data = TString::Uninitialized(size);
    ui32* ptr = reinterpret_cast<ui32*>(data.Detach());
    for (ui32 i = 0; i < size / sizeof(ui32); i += 2) {
        ptr[i] = tabletId;
        ptr[i + 1] = blockIdx;
    }
    return data;
}

TString AssertReadResult(const NDDisk::TEvReadResult::TPtr& readResult, TStringBuf expected, bool checksums = true) {
    AssertStatus<NDDisk::TEvReadResult>(readResult, TReplyStatus::OK);

    const TString actual = readResult->Get()->GetPayload(0).ConvertToString();
    UNIT_ASSERT_VALUES_EQUAL(actual, expected);
    UNIT_ASSERT_VALUES_EQUAL(expected.size() % NDDisk::IntegrityUnitSize, 0u);

    const ui32 expectedChecksumCount = checksums ? expected.size() / NDDisk::IntegrityUnitSize : 0;
    UNIT_ASSERT_VALUES_EQUAL_C(
        static_cast<ui32>(readResult->Get()->Record.ChecksumsSize()), expectedChecksumCount,
        "checksum count mismatch");
    for (ui32 i = 0; i < expectedChecksumCount; ++i) {
        const ui64 expectedChecksum = NDDisk::CalculateRawChecksum(
            expected.data() + i * NDDisk::IntegrityUnitSize, NDDisk::IntegrityUnitSize);
        UNIT_ASSERT_VALUES_EQUAL_C(readResult->Get()->Record.GetChecksums(i), expectedChecksum,
            "checksum mismatch at block# " << i);
    }

    return actual;
}

NDDisk::TQueryCredentials Connect(TTestContext& ctx, ui64 tabletId, ui32 generation, ui32 group = 0) {
    NDDisk::TQueryCredentials creds;
    creds.DirectBlockGroupIndex = group;
    creds.TabletId = tabletId;
    creds.Generation = generation;

    auto connectResult = ctx.SendAndGrab<NDDisk::TEvConnectResult>(new NDDisk::TEvConnect(creds));
    AssertStatus<NDDisk::TEvConnectResult>(connectResult, TReplyStatus::OK);
    creds.DDiskInstanceGuid = connectResult->Get()->Record.GetDDiskInstanceGuid();
    creds.ConnectionToken.emplace(connectResult->Get()->Record.GetConnectionToken());

    return creds;
}

NDDisk::TQueryCredentials ConnectTo(TTestContext& ctx, ui32 diskIdx, ui64 tabletId, ui32 generation) {
    NDDisk::TQueryCredentials creds;
    creds.TabletId = tabletId;
    creds.Generation = generation;

    auto connectResult = ctx.SendToAndGrab<NDDisk::TEvConnectResult>(diskIdx, new NDDisk::TEvConnect(creds));
    AssertStatus<NDDisk::TEvConnectResult>(connectResult, TReplyStatus::OK);
    creds.DDiskInstanceGuid = connectResult->Get()->Record.GetDDiskInstanceGuid();
    creds.ConnectionToken.emplace(connectResult->Get()->Record.GetConnectionToken());

    return creds;
}

[[maybe_unused]] void TestWriteAndRead(NDDisk::TDDiskConfig ddiskConfig, ui32 blockSize) {
    TTestContext ctx(std::move(ddiskConfig));
    NDDisk::TQueryCredentials creds = Connect(ctx, 30, 1);

    const TString payload = MakeData('Q', 2 * blockSize);
    auto writeRange = [&](ui32 offset, const TString& data) {
        for (ui32 pos = 0; pos < data.size(); pos += 1u << 20) {
            const ui32 size = Min<ui32>(1u << 20, data.size() - pos);
            auto write = std::make_unique<NDDisk::TEvWrite>(creds,
                NDDisk::TBlockSelector(7, offset + pos, size), NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(MakeAlignedRope(data.substr(pos, size)));
            AssertStatus<NDDisk::TEvWriteResult>(ctx.SendAndGrab<NDDisk::TEvWriteResult>(write.release()), TReplyStatus::OK);
        }
    };
    writeRange(blockSize, payload);

    auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
        new NDDisk::TEvRead(creds, {7, blockSize, static_cast<ui32>(payload.size())}, {true}));
    AssertReadResult(readResult, payload);

    const TString payload2 = MakeData('R', 2 * blockSize);
    const ui32 secondOffset = blockSize + static_cast<ui32>(payload.size());
    writeRange(secondOffset, payload2);

    auto readResult2 = ctx.SendAndGrab<NDDisk::TEvReadResult>(
        new NDDisk::TEvRead(creds, {7, secondOffset, static_cast<ui32>(payload2.size())}, {true}));
    AssertReadResult(readResult2, payload2);
}

[[maybe_unused]] void TestWriteAndReadWithoutChecksums(
        NDDisk::TDDiskConfig ddiskConfig) {
    ddiskConfig.EnableChecksums = false;
    TTestContext ctx(std::move(ddiskConfig));
    NDDisk::TQueryCredentials creds = Connect(ctx, 31, 1);

    const TString payload = MakeData('N', MinBlockSize);
    auto write = std::make_unique<NDDisk::TEvWrite>(
        creds,
        NDDisk::TBlockSelector(8, MinBlockSize, MinBlockSize),
        NDDisk::TWriteInstruction(0));
    write->AddPayload(MakeAlignedRope(payload));
    auto writeResult =
        ctx.SendAndGrab<NDDisk::TEvWriteResult>(write.release());
    AssertStatus<NDDisk::TEvWriteResult>(writeResult, TReplyStatus::OK);

    auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
        new NDDisk::TEvRead(
            creds,
            {8, MinBlockSize, MinBlockSize},
            {true}));
    AssertStatus<NDDisk::TEvReadResult>(readResult, TReplyStatus::OK);
    UNIT_ASSERT_VALUES_EQUAL(
        readResult->Get()->GetPayload(0).ConvertToString(), payload);
    UNIT_ASSERT_VALUES_EQUAL(readResult->Get()->Record.ChecksumsSize(), 0u);

    auto zeroReadResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
        new NDDisk::TEvRead(
            creds,
            {8, 2 * MinBlockSize, MinBlockSize},
            {true}));
    AssertStatus<NDDisk::TEvReadResult>(zeroReadResult, TReplyStatus::OK);
    UNIT_ASSERT_VALUES_EQUAL(
        zeroReadResult->Get()->GetPayload(0).ConvertToString(),
        TString(MinBlockSize, '\0'));
    UNIT_ASSERT_VALUES_EQUAL(
        zeroReadResult->Get()->Record.ChecksumsSize(), 0u);
}

[[maybe_unused]] void TestCheckVChunksArePerTablet(NDDisk::TDDiskConfig ddiskConfig) {
    TTestContext ctx(std::move(ddiskConfig));

    const TString payload1 = MakeData('A', MinBlockSize);
    const TString payload2 = MakeData('B', MinBlockSize);

    NDDisk::TQueryCredentials creds1 = Connect(ctx, 101, 1);
    {
        auto w = std::make_unique<NDDisk::TEvWrite>(creds1, NDDisk::TBlockSelector(0, 0, MinBlockSize),
            NDDisk::TWriteInstruction(0));
        w->AddPayloadThenChecksum(MakeAlignedRope(payload1));
        auto wr = ctx.SendAndGrab<NDDisk::TEvWriteResult>(w.release());
        AssertStatus<NDDisk::TEvWriteResult>(wr, TReplyStatus::OK);
    }

    {
        auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds1, {0, 0, MinBlockSize}, {true}));
        AssertReadResult(readResult, payload1);
    }

    NDDisk::TQueryCredentials creds2 = Connect(ctx, 102, 1);

    {
        auto rr = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds2, {0, 0, MinBlockSize}, {true}));
        AssertReadResult(rr, TString(MinBlockSize, '\0'));
    }

    {
        auto w = std::make_unique<NDDisk::TEvWrite>(creds2, NDDisk::TBlockSelector(0, 0, MinBlockSize),
            NDDisk::TWriteInstruction(0));
        w->AddPayloadThenChecksum(MakeAlignedRope(payload2));
        auto wr = ctx.SendAndGrab<NDDisk::TEvWriteResult>(w.release());
        AssertStatus<NDDisk::TEvWriteResult>(wr, TReplyStatus::OK);
    }

    {
        auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds2, {0, 0, MinBlockSize}, {true}));
        AssertReadResult(readResult, payload2);
    }

    {
        auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds1, {0, 0, MinBlockSize}, {true}));
        AssertReadResult(readResult, payload1);
    }
}

// writeSeed=0 means sequential writes, readSeed=0 means sequential reads.
// Non-zero seeds shuffle the respective order with std::mt19937.
[[maybe_unused]] void TestBatchWriteThenRead(NDDisk::TDDiskConfig ddiskConfig, ui32 totalWrites,
        ui32 writeSeed, ui32 readSeed, NLog::EPriority ddiskLogPriority = NLog::PRI_INFO) {
    TTestContext ctx(std::move(ddiskConfig), ddiskLogPriority);
    NDDisk::TQueryCredentials creds = Connect(ctx, 30, 1);

    const ui32 blocksPerVChunk = ChunkSize / MinBlockSize;

    TVector<ui32> writeOrder(totalWrites);
    std::iota(writeOrder.begin(), writeOrder.end(), 0u);
    if (writeSeed) {
        std::mt19937 rng(writeSeed);
        std::shuffle(writeOrder.begin(), writeOrder.end(), rng);
    }

    for (ui32 idx : writeOrder) {
        ui64 vchunkIdx = idx / blocksPerVChunk;
        ui32 offset = (idx % blocksPerVChunk) * MinBlockSize;
        TString payload = MakeDataWithIndex(idx, MinBlockSize);
        auto write = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(vchunkIdx, offset, MinBlockSize), NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        ctx.Send(write.release());
    }

    for (ui32 i = 0; i < totalWrites; ++i) {
        auto writeResult = ctx.Grab<NDDisk::TEvWriteResult>();
        AssertStatus<NDDisk::TEvWriteResult>(writeResult, TReplyStatus::OK);
    }

    TVector<ui32> readOrder(totalWrites);
    std::iota(readOrder.begin(), readOrder.end(), 0u);
    if (readSeed) {
        std::mt19937 rng(readSeed);
        std::shuffle(readOrder.begin(), readOrder.end(), rng);
    }

    for (ui32 idx : readOrder) {
        ui64 vchunkIdx = idx / blocksPerVChunk;
        ui32 offset = (idx % blocksPerVChunk) * MinBlockSize;
        TString expected = MakeDataWithIndex(idx, MinBlockSize);

        auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds, {vchunkIdx, offset, MinBlockSize}, {true}));
        AssertReadResult(readResult, expected);
    }
}

[[maybe_unused]] void TestOverwrite(NDDisk::TDDiskConfig ddiskConfig) {
    TTestContext ctx(std::move(ddiskConfig));
    NDDisk::TQueryCredentials creds = Connect(ctx, 30, 1);

    const TString data1 = MakeData('A', MinBlockSize);
    auto w1 = std::make_unique<NDDisk::TEvWrite>(creds,
        NDDisk::TBlockSelector(0, 0, MinBlockSize), NDDisk::TWriteInstruction(0));
    w1->AddPayloadThenChecksum(MakeAlignedRope(data1));
    auto r1 = ctx.SendAndGrab<NDDisk::TEvWriteResult>(w1.release());
    AssertStatus<NDDisk::TEvWriteResult>(r1, TReplyStatus::OK);

    const TString data2 = MakeData('B', MinBlockSize);
    auto w2 = std::make_unique<NDDisk::TEvWrite>(creds,
        NDDisk::TBlockSelector(0, 0, MinBlockSize), NDDisk::TWriteInstruction(0));
    w2->AddPayloadThenChecksum(MakeAlignedRope(data2));
    auto r2 = ctx.SendAndGrab<NDDisk::TEvWriteResult>(w2.release());
    AssertStatus<NDDisk::TEvWriteResult>(r2, TReplyStatus::OK);

    auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
        new NDDisk::TEvRead(creds, {0, 0, MinBlockSize}, {true}));
    AssertReadResult(readResult, data2);
}

[[maybe_unused]] void TestReadUnallocatedChunk(NDDisk::TDDiskConfig ddiskConfig) {
    TTestContext ctx(std::move(ddiskConfig));
    NDDisk::TQueryCredentials creds = Connect(ctx, 30, 1);

    auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
        new NDDisk::TEvRead(creds, {42, 0, 2 * MinBlockSize}, {true}));
    AssertReadResult(readResult, TString(2 * MinBlockSize, '\0'));
}

[[maybe_unused]] void TestManyVChunks(NDDisk::TDDiskConfig ddiskConfig) {
    TTestContext ctx(std::move(ddiskConfig));
    NDDisk::TQueryCredentials creds = Connect(ctx, 30, 1);

    constexpr ui32 numVChunks = 50;

    for (ui32 i = 0; i < numVChunks; ++i) {
        TString payload = MakeDataWithIndex(i, MinBlockSize);
        auto write = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(i, 0, MinBlockSize), NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        auto writeResult = ctx.SendAndGrab<NDDisk::TEvWriteResult>(write.release());
        AssertStatus<NDDisk::TEvWriteResult>(writeResult, TReplyStatus::OK);
    }

    for (ui32 i = 0; i < numVChunks; ++i) {
        TString expected = MakeDataWithIndex(i, MinBlockSize);
        auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds, {i, 0, MinBlockSize}, {true}));
        AssertReadResult(readResult, expected);
    }
}

[[maybe_unused]] void TestMultiTabletInterleaved(NDDisk::TDDiskConfig ddiskConfig) {
    TTestContext ctx(std::move(ddiskConfig));
    NDDisk::TQueryCredentials creds1 = Connect(ctx, 201, 1);
    NDDisk::TQueryCredentials creds2 = Connect(ctx, 202, 1);

    constexpr ui32 numBlocks = 16;

    for (ui32 i = 0; i < numBlocks; ++i) {
        TString payload1 = MakeDataWithIndex(i, MinBlockSize);
        auto w1 = std::make_unique<NDDisk::TEvWrite>(creds1,
            NDDisk::TBlockSelector(0, i * MinBlockSize, MinBlockSize), NDDisk::TWriteInstruction(0));
        w1->AddPayloadThenChecksum(MakeAlignedRope(payload1));
        auto wr1 = ctx.SendAndGrab<NDDisk::TEvWriteResult>(w1.release());
        AssertStatus<NDDisk::TEvWriteResult>(wr1, TReplyStatus::OK);

        TString payload2 = MakeDataWithIndex(i + 1000, MinBlockSize);
        auto w2 = std::make_unique<NDDisk::TEvWrite>(creds2,
            NDDisk::TBlockSelector(0, i * MinBlockSize, MinBlockSize), NDDisk::TWriteInstruction(0));
        w2->AddPayloadThenChecksum(MakeAlignedRope(payload2));
        auto wr2 = ctx.SendAndGrab<NDDisk::TEvWriteResult>(w2.release());
        AssertStatus<NDDisk::TEvWriteResult>(wr2, TReplyStatus::OK);
    }

    for (ui32 i = 0; i < numBlocks; ++i) {
        TString expected1 = MakeDataWithIndex(i, MinBlockSize);
        auto rr1 = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds1, {0, i * MinBlockSize, MinBlockSize}, {true}));
        AssertReadResult(rr1, expected1);

        TString expected2 = MakeDataWithIndex(i + 1000, MinBlockSize);
        auto rr2 = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds2, {0, i * MinBlockSize, MinBlockSize}, {true}));
        AssertReadResult(rr2, expected2);
    }
}

// 10 tablets, each writing across 5 vchunks. Data encodes tablet id and block index.
// writeSeed=0 means sequential writes; non-zero seeds shuffle the write order.
// withRestarts: restart DDisk after first 10 writes, after next 10, then after every 100.
// After the final read verification, restart and verify reads once more.
[[maybe_unused]] void TestBatchWriteThenReadMultiTabletInterleaved(NDDisk::TDDiskConfig ddiskConfig,
        ui32 writeSeed, NLog::EPriority ddiskLogPriority = NLog::PRI_INFO, bool withRestarts = false) {
    constexpr ui32 numTablets = 10;
    constexpr ui32 numVChunks = 5;
    constexpr ui32 blocksPerVChunk = ChunkSize / MinBlockSize;
    constexpr ui32 totalWrites = numTablets * numVChunks * blocksPerVChunk;
    constexpr ui32 baseTabletId = 301;
    constexpr ui32 MaxWritesInFlight = 1000;

    TTestContext ctx(std::move(ddiskConfig), ddiskLogPriority);

    TVector<NDDisk::TQueryCredentials> creds(numTablets);
    for (ui32 t = 0; t < numTablets; ++t) {
        creds[t] = Connect(ctx, baseTabletId + t, 1);
    }

    struct WriteOp {
        ui32 tabletIdx;
        ui32 vchunkIdx;
        ui32 blockInChunk;
    };

    TVector<WriteOp> writeOps;
    writeOps.reserve(totalWrites);
    for (ui32 t = 0; t < numTablets; ++t) {
        for (ui32 v = 0; v < numVChunks; ++v) {
            for (ui32 b = 0; b < blocksPerVChunk; ++b) {
                writeOps.push_back({t, v, b});
            }
        }
    }

    if (writeSeed) {
        std::mt19937 rng(writeSeed);
        std::shuffle(writeOps.begin(), writeOps.end(), rng);
    }

    auto reconnect = [&]() {
        ctx.RestartDDisk(0);
        for (ui32 t = 0; t < numTablets; ++t) {
            creds[t] = Connect(ctx, baseTabletId + t, 1);
        }
    };

    auto sendWrite = [&](const WriteOp& op) {
        ui32 blockIdx = op.vchunkIdx * blocksPerVChunk + op.blockInChunk;
        TString payload = MakeDataWithTabletAndBlock(baseTabletId + op.tabletIdx, blockIdx, MinBlockSize);
        auto write = std::make_unique<NDDisk::TEvWrite>(creds[op.tabletIdx],
            NDDisk::TBlockSelector(op.vchunkIdx, op.blockInChunk * MinBlockSize, MinBlockSize),
            NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        ctx.Send(write.release());
    };

    auto collectWriteResults = [&](ui32 count) {
        for (ui32 i = 0; i < count; ++i) {
            auto writeResult = ctx.Grab<NDDisk::TEvWriteResult>();
            AssertStatus<NDDisk::TEvWriteResult>(writeResult, TReplyStatus::OK);
        }
    };

    ui32 inFlight = 0;

    if (withRestarts) {
        ui32 nextRestart = std::min(10u, totalWrites);

        for (ui32 i = 0; i < totalWrites; ++i) {
            if (inFlight >= MaxWritesInFlight) {
                collectWriteResults(1);
                --inFlight;
            }
            sendWrite(writeOps[i]);
            ++inFlight;

            if (i + 1 == nextRestart || i + 1 == totalWrites) {
                collectWriteResults(inFlight);
                inFlight = 0;

                if (i + 1 < totalWrites) {
                    reconnect();
                }

                if (nextRestart == 10) {
                    nextRestart = std::min(20u, totalWrites);
                } else {
                    nextRestart = std::min(nextRestart + 100, totalWrites);
                }
            }
        }
    } else {
        for (const auto& op : writeOps) {
            if (inFlight >= MaxWritesInFlight) {
                collectWriteResults(1);
                --inFlight;
            }
            sendWrite(op);
            ++inFlight;
        }
        collectWriteResults(inFlight);
    }

    auto verifyAllReads = [&]() {
        for (ui32 t = 0; t < numTablets; ++t) {
            ui32 tabletId = baseTabletId + t;
            for (ui32 v = 0; v < numVChunks; ++v) {
                for (ui32 b = 0; b < blocksPerVChunk; ++b) {
                    ui32 blockIdx = v * blocksPerVChunk + b;
                    TString expected = MakeDataWithTabletAndBlock(tabletId, blockIdx, MinBlockSize);

                    auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
                        new NDDisk::TEvRead(creds[t], {v, b * MinBlockSize, MinBlockSize}, {true}));
                    const TString actual = AssertReadResult(readResult, expected);
                    ui32 readTabletId = 0;
                    std::memcpy(&readTabletId, actual.data(), sizeof(readTabletId));
                    UNIT_ASSERT_VALUES_EQUAL_C(readTabletId, tabletId,
                        "tablet id mismatch at tablet=" << tabletId << " vchunk=" << v << " block=" << b);
                }
            }
        }
    };

    verifyAllReads();

    if (withRestarts) {
        reconnect();
        verifyAllReads();
    }
}

[[maybe_unused]] void TestMultiTabletInterleavedWritesWithDDiskRestart(NDDisk::TDDiskConfig ddiskConfig) {
    constexpr ui32 numTablets = 4;
    constexpr ui32 baseTabletId = 201;

    TTestContext ctx(std::move(ddiskConfig));

    auto writeBlock = [&](const NDDisk::TQueryCredentials& creds, ui32 tabletId, ui32 vchunkIdx, ui32 blockInChunk) {
        ui32 blockIdx = vchunkIdx * 2 + blockInChunk;
        TString payload = MakeDataWithTabletAndBlock(tabletId, blockIdx, MinBlockSize);
        auto write = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(vchunkIdx, blockInChunk * MinBlockSize, MinBlockSize),
            NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        auto writeResult = ctx.SendAndGrab<NDDisk::TEvWriteResult>(write.release());
        AssertStatus<NDDisk::TEvWriteResult>(writeResult, TReplyStatus::OK);
    };

    auto readAndVerify = [&](const NDDisk::TQueryCredentials& creds, ui32 tabletId, ui32 vchunkIdx, ui32 blockInChunk) {
        ui32 blockIdx = vchunkIdx * 2 + blockInChunk;
        TString expected = MakeDataWithTabletAndBlock(tabletId, blockIdx, MinBlockSize);

        auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds, {vchunkIdx, blockInChunk * MinBlockSize, MinBlockSize}, {true}));
        const TString actual = AssertReadResult(readResult, expected);
        ui32 readTabletId = 0;
        std::memcpy(&readTabletId, actual.data(), sizeof(readTabletId));
        UNIT_ASSERT_VALUES_EQUAL_C(readTabletId, tabletId,
            "tablet id mismatch at tablet=" << tabletId << " vchunk=" << vchunkIdx << " block=" << blockInChunk);
    };

    NDDisk::TQueryCredentials creds[numTablets];
    for (ui32 t = 0; t < numTablets; ++t) {
        creds[t] = Connect(ctx, baseTabletId + t, 1);
    }

    // Phase 1: each tablet writes block 0 of vchunk 0 (tablet1, tablet2 order)
    for (ui32 t = 0; t < numTablets; ++t) {
        writeBlock(creds[t], baseTabletId + t, 0, 0);
    }

    // Phase 2: restart DDisk, reconnect
    ctx.RestartDDisk(0);
    for (ui32 t = 0; t < numTablets; ++t) {
        creds[t] = Connect(ctx, baseTabletId + t, 1);
    }

    // Phase 3: each tablet writes block 1 of vchunk 0 in reverse order (tablet2, tablet1)
    for (ui32 t = numTablets; t-- > 0; ) {
        writeBlock(creds[t], baseTabletId + t, 0, 1);
    }

    // Phase 4: both tablets write block 0 of vchunks 1, 2, 3
    for (ui32 t = 0; t < numTablets; ++t) {
        for (ui32 v = 1; v <= 3; ++v) {
            writeBlock(creds[t], baseTabletId + t, v, 0);
        }
    }

    // Phase 5: read all written data and verify
    for (ui32 t = 0; t < numTablets; ++t) {
        ui32 tabletId = baseTabletId + t;
        readAndVerify(creds[t], tabletId, 0, 0);
        readAndVerify(creds[t], tabletId, 0, 1);
        for (ui32 v = 1; v <= 3; ++v) {
            readAndVerify(creds[t], tabletId, v, 0);
        }
    }
}

[[maybe_unused]] void TestMultipleRestarts(NDDisk::TDDiskConfig ddiskConfig) {
    constexpr ui32 numTablets = 2;
    constexpr ui32 baseTabletId = 501;
    constexpr ui32 numRestarts = 3;

    TTestContext ctx(std::move(ddiskConfig));

    auto writeBlock = [&](const NDDisk::TQueryCredentials& creds, ui32 tabletId, ui32 vchunkIdx, ui32 blockInChunk) {
        ui32 blockIdx = vchunkIdx * 2 + blockInChunk;
        TString payload = MakeDataWithTabletAndBlock(tabletId, blockIdx, MinBlockSize);
        auto write = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(vchunkIdx, blockInChunk * MinBlockSize, MinBlockSize),
            NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        auto writeResult = ctx.SendAndGrab<NDDisk::TEvWriteResult>(write.release());
        AssertStatus<NDDisk::TEvWriteResult>(writeResult, TReplyStatus::OK);
    };

    auto readAndVerify = [&](const NDDisk::TQueryCredentials& creds, ui32 tabletId, ui32 vchunkIdx, ui32 blockInChunk) {
        ui32 blockIdx = vchunkIdx * 2 + blockInChunk;
        TString expected = MakeDataWithTabletAndBlock(tabletId, blockIdx, MinBlockSize);

        auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds, {vchunkIdx, blockInChunk * MinBlockSize, MinBlockSize}, {true}));
        const TString actual = AssertReadResult(readResult, expected);
        ui32 readTabletId = 0;
        std::memcpy(&readTabletId, actual.data(), sizeof(readTabletId));
        UNIT_ASSERT_VALUES_EQUAL_C(readTabletId, tabletId,
            "tablet id mismatch at tablet=" << tabletId << " vchunk=" << vchunkIdx << " block=" << blockInChunk);
    };

    NDDisk::TQueryCredentials creds[numTablets];
    for (ui32 t = 0; t < numTablets; ++t) {
        creds[t] = Connect(ctx, baseTabletId + t, 1);
    }

    for (ui32 t = 0; t < numTablets; ++t) {
        writeBlock(creds[t], baseTabletId + t, 0, 0);
    }

    for (ui32 restart = 0; restart < numRestarts; ++restart) {
        ctx.RestartDDisk(0);
        for (ui32 t = 0; t < numTablets; ++t) {
            creds[t] = Connect(ctx, baseTabletId + t, 1);
        }
        ui32 vchunk = restart + 1;
        for (ui32 t = 0; t < numTablets; ++t) {
            writeBlock(creds[t], baseTabletId + t, vchunk, 0);
        }
    }

    for (ui32 t = 0; t < numTablets; ++t) {
        ui32 tabletId = baseTabletId + t;
        for (ui32 v = 0; v <= numRestarts; ++v) {
            readAndVerify(creds[t], tabletId, v, 0);
        }
    }
}

[[maybe_unused]] void TestOverwriteAfterRestart(NDDisk::TDDiskConfig ddiskConfig) {
    TTestContext ctx(std::move(ddiskConfig));
    NDDisk::TQueryCredentials creds = Connect(ctx, 601, 1);

    const TString dataA = MakeData('A', MinBlockSize);
    {
        auto w = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(0, 0, MinBlockSize), NDDisk::TWriteInstruction(0));
        w->AddPayloadThenChecksum(MakeAlignedRope(dataA));
        auto wr = ctx.SendAndGrab<NDDisk::TEvWriteResult>(w.release());
        AssertStatus<NDDisk::TEvWriteResult>(wr, TReplyStatus::OK);
    }

    ctx.RestartDDisk(0);
    creds = Connect(ctx, 601, 1);

    const TString dataB = MakeData('B', MinBlockSize);
    {
        auto w = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(0, 0, MinBlockSize), NDDisk::TWriteInstruction(0));
        w->AddPayloadThenChecksum(MakeAlignedRope(dataB));
        auto wr = ctx.SendAndGrab<NDDisk::TEvWriteResult>(w.release());
        AssertStatus<NDDisk::TEvWriteResult>(wr, TReplyStatus::OK);
    }

    {
        auto rr = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds, {0, 0, MinBlockSize}, {true}));
        AssertReadResult(rr, dataB);
    }

    const TString dataC = MakeData('C', MinBlockSize);
    {
        auto w = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(0, MinBlockSize, MinBlockSize), NDDisk::TWriteInstruction(0));
        w->AddPayloadThenChecksum(MakeAlignedRope(dataC));
        auto wr = ctx.SendAndGrab<NDDisk::TEvWriteResult>(w.release());
        AssertStatus<NDDisk::TEvWriteResult>(wr, TReplyStatus::OK);
    }
    {
        auto rr = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds, {0, MinBlockSize, MinBlockSize}, {true}));
        AssertReadResult(rr, dataC);
    }
}

[[maybe_unused]] void TestEmptyRestart(NDDisk::TDDiskConfig ddiskConfig) {
    TTestContext ctx(std::move(ddiskConfig));
    Connect(ctx, 701, 1);

    ctx.RestartDDisk(0);
    NDDisk::TQueryCredentials creds = Connect(ctx, 701, 1);

    const TString data = MakeData('X', MinBlockSize);
    {
        auto w = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(0, 0, MinBlockSize), NDDisk::TWriteInstruction(0));
        w->AddPayloadThenChecksum(MakeAlignedRope(data));
        auto wr = ctx.SendAndGrab<NDDisk::TEvWriteResult>(w.release());
        AssertStatus<NDDisk::TEvWriteResult>(wr, TReplyStatus::OK);
    }
    {
        auto rr = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds, {0, 0, MinBlockSize}, {true}));
        AssertReadResult(rr, data);
    }
}

[[maybe_unused]] void TestConnectionTokenAcrossRestart() {
    TTestContext ctx;
    NDDisk::TQueryCredentials creds = Connect(ctx, 702, 1);
    const ui64 oldDDiskInstanceGuid = *creds.DDiskInstanceGuid;
    const NDDisk::TConnectionToken oldToken = *creds.ConnectionToken;

    ctx.RestartDDisk(0);

    auto staleRead = ctx.SendAndGrab<NDDisk::TEvReadResult>(new NDDisk::TEvRead(creds, {0, 0, MinBlockSize}, {true}));
    AssertStatus<NDDisk::TEvReadResult>(staleRead, TReplyStatus::SESSION_MISMATCH);

    auto connectResult = ctx.SendAndGrab<NDDisk::TEvConnectResult>(new NDDisk::TEvConnect(creds));
    AssertStatus<NDDisk::TEvConnectResult>(connectResult, TReplyStatus::OK);

    creds.DDiskInstanceGuid = connectResult->Get()->Record.GetDDiskInstanceGuid();
    creds.ConnectionToken.emplace(connectResult->Get()->Record.GetConnectionToken());
    UNIT_ASSERT_VALUES_UNEQUAL(*creds.DDiskInstanceGuid, oldDDiskInstanceGuid);
    UNIT_ASSERT(*creds.ConnectionToken != oldToken);

    auto currentRead = ctx.SendAndGrab<NDDisk::TEvReadResult>(new NDDisk::TEvRead(creds, {0, 0, MinBlockSize}, {true}));
    AssertReadResult(currentRead, TString(MinBlockSize, '\0'));

    NDDisk::TQueryCredentials staleCreds = creds;
    staleCreds.ConnectionToken = oldToken;
    staleRead = ctx.SendAndGrab<NDDisk::TEvReadResult>(
        new NDDisk::TEvRead(staleCreds, {0, 0, MinBlockSize}, {true}));
    AssertStatus<NDDisk::TEvReadResult>(staleRead, TReplyStatus::SESSION_MISMATCH);
}

// https://github.com/ydb-platform/ydb/issues/60318
// A token of a previous DDisk instance must not resolve against the new instance. After a restart the
// connection index and the token sequence number start over, so the new generation of the same tablet,
// connecting in the same position, gets a token that differs from the token of the previous instance only
// in the random part. With the original 8 random bits the two tokens were equal once in 256 runs, and a
// deposed generation then passed the generation check; with 40 bits they are equal with a probability of 2^-40.
[[maybe_unused]] void TestConnectionTokenCollisionAcrossRestart() {
    TTestContext ctx;
    NDDisk::TQueryCredentials oldCreds = Connect(ctx, 703, 1);
    const NDDisk::TConnectionToken oldToken = *oldCreds.ConnectionToken;

    ctx.RestartDDisk(0);

    // The new generation of the tablet connects to the new instance and gets the same slot.
    NDDisk::TQueryCredentials newCreds = Connect(ctx, 703, 2);
    const NDDisk::TConnectionToken newToken = *newCreds.ConnectionToken;
    UNIT_ASSERT_VALUES_EQUAL(oldToken.GetConnectionIndex(), newToken.GetConnectionIndex());
    UNIT_ASSERT_VALUES_EQUAL(oldToken.GetSequenceNo(), newToken.GetSequenceNo());

    // The random part is wider than a byte: the tokens differ above the low random byte, which is all that
    // the original layout had.
    UNIT_ASSERT_VALUES_UNEQUAL(oldToken.GetRandom() >> 8, newToken.GetRandom() >> 8);

    auto staleWrite = std::make_unique<NDDisk::TEvWrite>(oldCreds,
        NDDisk::TBlockSelector(0, 0, MinBlockSize), NDDisk::TWriteInstruction(0));
    staleWrite->AddPayloadThenChecksum(MakeAlignedRope(MakeData('S', MinBlockSize)));
    auto staleWriteResult = ctx.SendAndGrab<NDDisk::TEvWriteResult>(staleWrite.release());
    AssertStatus<NDDisk::TEvWriteResult>(staleWriteResult, TReplyStatus::SESSION_MISMATCH);

    // The deposed generation did not reach the disk, and the new generation still works.
    auto currentRead = ctx.SendAndGrab<NDDisk::TEvReadResult>(
        new NDDisk::TEvRead(newCreds, {0, 0, MinBlockSize}, {true}));
    AssertReadResult(currentRead, TString(MinBlockSize, '\0'));
}

[[maybe_unused]] void TestRestartAfterCutLog(NDDisk::TDDiskConfig ddiskConfig) {
    constexpr ui32 numTablets = 3;
    constexpr ui32 baseTabletId = 801;

    TTestContext ctx(std::move(ddiskConfig));

    auto writeBlock = [&](const NDDisk::TQueryCredentials& creds, ui32 tabletId, ui32 vchunkIdx, ui32 blockInChunk) {
        ui32 blockIdx = vchunkIdx * 4 + blockInChunk;
        TString payload = MakeDataWithTabletAndBlock(tabletId, blockIdx, MinBlockSize);
        auto write = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(vchunkIdx, blockInChunk * MinBlockSize, MinBlockSize),
            NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        auto writeResult = ctx.SendAndGrab<NDDisk::TEvWriteResult>(write.release());
        AssertStatus<NDDisk::TEvWriteResult>(writeResult, TReplyStatus::OK);
    };

    auto readAndVerify = [&](const NDDisk::TQueryCredentials& creds, ui32 tabletId, ui32 vchunkIdx, ui32 blockInChunk) {
        ui32 blockIdx = vchunkIdx * 4 + blockInChunk;
        TString expected = MakeDataWithTabletAndBlock(tabletId, blockIdx, MinBlockSize);

        auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds, {vchunkIdx, blockInChunk * MinBlockSize, MinBlockSize}, {true}));
        const TString actual = AssertReadResult(readResult, expected);
        ui32 readTabletId = 0;
        std::memcpy(&readTabletId, actual.data(), sizeof(readTabletId));
        UNIT_ASSERT_VALUES_EQUAL_C(readTabletId, tabletId,
            "tablet id mismatch at tablet=" << tabletId << " vchunk=" << vchunkIdx << " block=" << blockInChunk);
    };

    NDDisk::TQueryCredentials creds[numTablets];
    for (ui32 t = 0; t < numTablets; ++t) {
        creds[t] = Connect(ctx, baseTabletId + t, 1);
    }

    // Phase 1: write to vchunks 0 and 1 for each tablet
    for (ui32 t = 0; t < numTablets; ++t) {
        for (ui32 v = 0; v < 2; ++v) {
            writeBlock(creds[t], baseTabletId + t, v, 0);
        }
    }

    // Phase 2: force CutLog to rewrite snapshot, then flush via a write
    ctx.ForceCutLog(0);
    writeBlock(creds[0], baseTabletId, 0, 1);

    // Phase 3: allocate more chunks after the rewritten snapshot
    for (ui32 t = 0; t < numTablets; ++t) {
        for (ui32 v = 2; v < 4; ++v) {
            writeBlock(creds[t], baseTabletId + t, v, 0);
        }
    }

    // Phase 4: restart and reconnect
    ctx.RestartDDisk(0);
    for (ui32 t = 0; t < numTablets; ++t) {
        creds[t] = Connect(ctx, baseTabletId + t, 1);
    }

    // Phase 5: read all data and verify
    for (ui32 t = 0; t < numTablets; ++t) {
        ui32 tabletId = baseTabletId + t;
        readAndVerify(creds[t], tabletId, 0, 0);
        for (ui32 v = 1; v < 4; ++v) {
            readAndVerify(creds[t], tabletId, v, 0);
        }
    }
    readAndVerify(creds[0], baseTabletId, 0, 1);
}

[[maybe_unused]] void TestReadWithoutConnect(NDDisk::TDDiskConfig ddiskConfig) {
    TTestContext ctx(std::move(ddiskConfig));

    NDDisk::TQueryCredentials creds;
    creds.TabletId = 30;
    creds.Generation = 1;

    auto readResult = ctx.SendAndGrab<NDDisk::TEvReadResult>(
        new NDDisk::TEvRead(creds, {0, 0, MinBlockSize}, {true}));
    AssertStatus<NDDisk::TEvReadResult>(readResult, TReplyStatus::SESSION_MISMATCH);
}

// Write data to DDisk0, sync to DDisk1 via TEvSync, then read and verify on DDisk1.
// segmentsPerSync controls how many non-overlapping segments each sync request carries.
[[maybe_unused]] void TestSync(ui32 numTablets, ui32 numVChunks, ui32 blocksPerVChunk,
        ui32 segmentsPerSync, NLog::EPriority ddiskLogPriority = NLog::PRI_ERROR) {
    TTestContext ctx({}, ddiskLogPriority, 2);
    const ui32 baseTabletId = 401;

    struct TabletCreds {
        NDDisk::TQueryCredentials Src;
        NDDisk::TQueryCredentials Dst;
    };
    TVector<TabletCreds> tablets(numTablets);
    for (ui32 t = 0; t < numTablets; ++t) {
        tablets[t].Src = ConnectTo(ctx, 0, baseTabletId + t, 1);
        tablets[t].Dst = ConnectTo(ctx, 1, baseTabletId + t, 1);
    }

    // Phase 1: batch-write to DDisk0
    ui32 totalWrites = numTablets * numVChunks * blocksPerVChunk;
    for (ui32 t = 0; t < numTablets; ++t) {
        for (ui32 v = 0; v < numVChunks; ++v) {
            for (ui32 b = 0; b < blocksPerVChunk; ++b) {
                ui32 blockIdx = v * blocksPerVChunk + b;
                TString payload = MakeDataWithTabletAndBlock(baseTabletId + t, blockIdx, MinBlockSize);
                auto write = std::make_unique<NDDisk::TEvWrite>(tablets[t].Src,
                    NDDisk::TBlockSelector(v, b * MinBlockSize, MinBlockSize), NDDisk::TWriteInstruction(0));
                write->AddPayloadThenChecksum(MakeAlignedRope(payload));
                ctx.SendTo(0, write.release());
            }
        }
    }
    for (ui32 i = 0; i < totalWrites; ++i) {
        auto wr = ctx.Grab<NDDisk::TEvWriteResult>();
        AssertStatus<NDDisk::TEvWriteResult>(wr, TReplyStatus::OK);
    }

    // Phase 2: sync DDisk0 -> DDisk1
    const auto srcDDiskId = std::make_tuple(ctx.NodeId, ctx.Disks[0].PDiskId, ctx.Disks[0].SlotId);
    for (ui32 t = 0; t < numTablets; ++t) {
        const ui64 srcGuid = *tablets[t].Src.DDiskInstanceGuid;
        for (ui32 v = 0; v < numVChunks; ++v) {
            const ui32 totalBlocks = blocksPerVChunk;
            const ui32 blocksPerSegment = (totalBlocks + segmentsPerSync - 1) / segmentsPerSync;

            auto syncEv = std::make_unique<NDDisk::TEvSync>(tablets[t].Dst);

            for (ui32 s = 0; s < segmentsPerSync; ++s) {
                ui32 startBlock = s * blocksPerSegment;
                ui32 endBlock = std::min(startBlock + blocksPerSegment, totalBlocks);
                if (startBlock >= endBlock) {
                    break;
                }
                syncEv->AddSegmentFromDDisk(srcDDiskId, srcGuid, NDDisk::TBlockSelector(v,
                    startBlock * MinBlockSize, (endBlock - startBlock) * MinBlockSize));
            }
            auto syncResult = ctx.SendToAndGrab<NDDisk::TEvSyncResult>(1, syncEv.release());
            AssertStatus<NDDisk::TEvSyncResult>(syncResult, TReplyStatus::OK);
        }
    }

    // Phase 3: read from DDisk1 and verify
    for (ui32 t = 0; t < numTablets; ++t) {
        ui32 tabletId = baseTabletId + t;
        for (ui32 v = 0; v < numVChunks; ++v) {
            for (ui32 b = 0; b < blocksPerVChunk; ++b) {
                ui32 blockIdx = v * blocksPerVChunk + b;
                TString expected = MakeDataWithTabletAndBlock(tabletId, blockIdx, MinBlockSize);

                auto readResult = ctx.SendToAndGrab<NDDisk::TEvReadResult>(1,
                    new NDDisk::TEvRead(tablets[t].Dst, {v, b * MinBlockSize, MinBlockSize}, {true}));
                const TString actual = AssertReadResult(readResult, expected);
                ui32 readValue = 0;
                std::memcpy(&readValue, actual.data(), sizeof(readValue));
                UNIT_ASSERT_VALUES_EQUAL_C(readValue, tabletId,
                    "tablet id mismatch at tablet=" << tabletId << " vchunk=" << v << " block=" << b);
            }
        }
    }
}

// Verifies behaviour after a PDisk restart -- both with and without restarting DDisk.
//
// Common setup: tablets 1 and 2 commit a chunk on DDisk slot 0 (which is on PDisk 0),
// then PDisk 0 is restarted in place. After that a fresh DDisk slot is added on the
// SAME PDisk 0 (different VDisk owner, different SlotId) and tablet 3 writes to it --
// this proves the restarted PDisk is functional through a fresh owner.
//
// Before RestartPDisk we quiesce trailing owner-stamped traffic. A requested
// production restart drains DDisks first; this fixture also exercises direct
// PDisk restart with a stale DDisk. Its next allocation must fail, and further
// requests must receive SESSION_MISMATCH instead of disappearing.
// With restartDDisk=true the new owner recovers committed data and continues I/O.
[[maybe_unused]] void TestPDiskRestartWithReservedChunks(NDDisk::TDDiskConfig ddiskConfig,
        bool restartDDisk) {
    constexpr ui32 baseTabletId = 901;

    TTestContext ctx(std::move(ddiskConfig));

    auto makeWrite = [&](const NDDisk::TQueryCredentials& creds, ui32 tabletId,
            ui32 vchunkIdx, ui32 blockInChunk) {
        ui32 blockIdx = vchunkIdx * 2 + blockInChunk;
        TString payload = MakeDataWithTabletAndBlock(tabletId, blockIdx, MinBlockSize);
        auto write = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(vchunkIdx, blockInChunk * MinBlockSize, MinBlockSize),
            NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        return write;
    };

    auto writeBlock = [&](ui32 diskIdx, const NDDisk::TQueryCredentials& creds, ui32 tabletId,
            ui32 vchunkIdx, ui32 blockInChunk) {
        auto writeResult = ctx.SendToAndGrab<NDDisk::TEvWriteResult>(diskIdx,
            makeWrite(creds, tabletId, vchunkIdx, blockInChunk).release());
        AssertStatus<NDDisk::TEvWriteResult>(writeResult, TReplyStatus::OK);
    };

    auto readAndVerify = [&](ui32 diskIdx, const NDDisk::TQueryCredentials& creds, ui32 tabletId,
            ui32 vchunkIdx, ui32 blockInChunk) {
        ui32 blockIdx = vchunkIdx * 2 + blockInChunk;
        TString expected = MakeDataWithTabletAndBlock(tabletId, blockIdx, MinBlockSize);

        auto readResult = ctx.SendToAndGrab<NDDisk::TEvReadResult>(diskIdx,
            new NDDisk::TEvRead(creds, {vchunkIdx, blockInChunk * MinBlockSize, MinBlockSize}, {true}));
        const TString actual = AssertReadResult(readResult, expected);
        ui32 readTabletId = 0;
        std::memcpy(&readTabletId, actual.data(), sizeof(readTabletId));
        UNIT_ASSERT_VALUES_EQUAL_C(readTabletId, tabletId,
            "tablet id mismatch at disk=" << diskIdx << " tablet=" << tabletId
            << " vchunk=" << vchunkIdx << " block=" << blockInChunk);
    };

    NDDisk::TQueryCredentials creds1 = ConnectTo(ctx, 0, baseTabletId + 0, 1);
    NDDisk::TQueryCredentials creds2 = ConnectTo(ctx, 0, baseTabletId + 1, 1);

    // Phase 1: tablet1 and tablet2 each write 1 page to vchunk 0 on DDisk slot 0
    // (commits a chunk on PDisk 0).
    writeBlock(0, creds1, baseTabletId + 0, 0, 0);
    writeBlock(0, creds2, baseTabletId + 1, 0, 0);

    // Finish trailing chunk-reserve refill / log replies from phase 1 before restarting
    // PDisk, so the zombie path has not begun stopping on INVALID_ROUND on those replies
    // before the page-1 writes below.
    ctx.QuiesceInFlightPDiskOps();

    // Phase 2: restart PDisk 0 in place. DDisk slot 0 is still alive but its owner
    // round and reserved chunks are stale relative to the freshly-rebuilt PDisk state.
    ctx.RestartPDisk(0);

    if (restartDDisk) {
        // Warden-style: replace the DDisk actor for slot 0. The new instance YardInits
        // with the next OwnerRound and recovers its chunk map from PDisk's log.
        ctx.RestartDDisk(0);
    }

    // Phase 3: add a fresh DDisk slot on the SAME PDisk 0 (new owner, different SlotId)
    // and have tablet 3 write to it -- this proves the restarted PDisk works through a
    // fresh owner regardless of what happened to DDisk slot 0.
    const ui32 disk2Idx = ctx.AddDDiskOnPDisk(0);
    NDDisk::TQueryCredentials creds3 = ConnectTo(ctx, disk2Idx, baseTabletId + 2, 1);
    writeBlock(disk2Idx, creds3, baseTabletId + 2, 0, 0);
    // Prove the restarted PDisk is usable through a fresh owner before any
    // zombie-slot I/O. Reserved chunks may already have been formatted
    // (invariant 3: PDisk is not restarted separately from DDisk), so later
    // zombie uring writes can land on those same physical offsets.
    readAndVerify(disk2Idx, creds3, baseTabletId + 2, 0, 0);

    if (restartDDisk) {
        // Reconnect tablets 1 and 2 to the new DDisk slot 0 actor (their old credentials
        // belonged to the previous instance that PassAway'd during RestartDDisk).
        creds1 = ConnectTo(ctx, 0, baseTabletId + 0, 1);
        creds2 = ConnectTo(ctx, 0, baseTabletId + 1, 1);

        // Tablets 1 and 2 write to a brand-new vchunk on slot 0 (forces fresh chunk
        // allocation through the post-restart PDisk + DDisk).
        writeBlock(0, creds1, baseTabletId + 0, 1, 0);
        writeBlock(0, creds2, baseTabletId + 1, 1, 0);

        // Read everything back: pre- and post-restart writes on both slots.
        readAndVerify(0, creds1, baseTabletId + 0, 0, 0);
        readAndVerify(0, creds2, baseTabletId + 1, 0, 0);
        readAndVerify(0, creds1, baseTabletId + 0, 1, 0);
        readAndVerify(0, creds2, baseTabletId + 1, 1, 0);
        readAndVerify(disk2Idx, creds3, baseTabletId + 2, 0, 0);
        return;
    }

    // Force an owner-stamped allocation through the restarted PDisk. A stale
    // router may reject its I/O first; either failure must stop the old actor.
    auto stale = ctx.SendToAndGrab<NDDisk::TEvWriteResult>(0,
        makeWrite(creds1, baseTabletId + 0, 1, 0).release());
    UNIT_ASSERT(stale->Get()->Record.GetStatus() == TReplyStatus::ERROR
        || stale->Get()->Record.GetStatus() == TReplyStatus::SESSION_MISMATCH);
    auto rejected = ctx.SendToAndGrab<NDDisk::TEvWriteResult>(0,
        makeWrite(creds2, baseTabletId + 1, 1, 0).release());
    AssertStatus<NDDisk::TEvWriteResult>(rejected, TReplyStatus::SESSION_MISMATCH);

}

// A PDisk formatted with an explicit physical chunk size gives DDisk exactly that much usable
// space per chunk: the last block of the chunk is writable and one block past it is out of bounds.
[[maybe_unused]] void TestPhysicalChunkSizeFullChunkIo(NDDisk::TDDiskConfig ddiskConfig) {
    TTestContext ctx(std::move(ddiskConfig), NLog::PRI_ERROR, 1, ChunkSize);
    NDDisk::TQueryCredentials creds = Connect(ctx, 1101, 1);

    const TString data = MakeData('P', MinBlockSize);
    const ui32 lastBlockOffset = ChunkSize - MinBlockSize;

    auto w = std::make_unique<NDDisk::TEvWrite>(creds,
        NDDisk::TBlockSelector(0, lastBlockOffset, MinBlockSize), NDDisk::TWriteInstruction(0));
    w->AddPayloadThenChecksum(MakeAlignedRope(data));
    AssertStatus<NDDisk::TEvWriteResult>(ctx.SendAndGrab<NDDisk::TEvWriteResult>(w.release()), TReplyStatus::OK);

    auto rr = ctx.SendAndGrab<NDDisk::TEvReadResult>(
        new NDDisk::TEvRead(creds, {0, lastBlockOffset, MinBlockSize}, {true}));
    AssertReadResult(rr, data);

    auto beyond = std::make_unique<NDDisk::TEvWrite>(creds,
        NDDisk::TBlockSelector(0, ChunkSize, MinBlockSize), NDDisk::TWriteInstruction(0));
    beyond->AddPayloadThenChecksum(MakeAlignedRope(data));
    AssertStatus<NDDisk::TEvWriteResult>(ctx.SendAndGrab<NDDisk::TEvWriteResult>(beyond.release()),
        TReplyStatus::INCORRECT_REQUEST);
}

// Write from 2 tablets to multiple VChunks, free all chunks of one tablet, verify the other
// tablet still reads its data while the freed tablet gets zeroes, then restart and re-verify.
[[maybe_unused]] void TestDeleteTabletChunks(NDDisk::TDDiskConfig ddiskConfig) {
    TTestContext ctx(std::move(ddiskConfig));
    const ui32 diskIdx = ctx.AddDisk();

    const ui64 tablet1Id = 1001;
    const ui64 tablet2Id = 1002;
    const TString data1 = MakeData('A', MinBlockSize);
    const TString data2 = MakeData('B', MinBlockSize);
    const TString zeroes(MinBlockSize, '\0');

    NDDisk::TQueryCredentials creds1 = ConnectTo(ctx, diskIdx, tablet1Id, 1);
    NDDisk::TQueryCredentials creds2 = ConnectTo(ctx, diskIdx, tablet2Id, 1);

    // Write tablet1 data to VChunks 0 and 1
    for (ui64 vchunk : {0u, 1u}) {
        auto w = std::make_unique<NDDisk::TEvWrite>(creds1,
            NDDisk::TBlockSelector(vchunk, 0, MinBlockSize), NDDisk::TWriteInstruction(0));
        w->AddPayloadThenChecksum(MakeAlignedRope(data1));
        auto wr = ctx.SendToAndGrab<NDDisk::TEvWriteResult>(diskIdx, w.release());
        AssertStatus<NDDisk::TEvWriteResult>(wr, TReplyStatus::OK);
    }

    // Write tablet2 data to VChunks 0 and 1
    for (ui64 vchunk : {0u, 1u}) {
        auto w = std::make_unique<NDDisk::TEvWrite>(creds2,
            NDDisk::TBlockSelector(vchunk, 0, MinBlockSize), NDDisk::TWriteInstruction(0));
        w->AddPayloadThenChecksum(MakeAlignedRope(data2));
        auto wr = ctx.SendToAndGrab<NDDisk::TEvWriteResult>(diskIdx, w.release());
        AssertStatus<NDDisk::TEvWriteResult>(wr, TReplyStatus::OK);
    }

    // Free all chunks belonging to tablet2
    auto freeResult = ctx.SendToAndGrab<NDDisk::TEvDeleteTabletChunksResult>(diskIdx,
        new NDDisk::TEvDeleteTabletChunks(creds2));
    AssertStatus<NDDisk::TEvDeleteTabletChunksResult>(freeResult, TReplyStatus::OK);
    // The successful deletion dropped tablet2's connection, so reconnect it.
    creds2 = ConnectTo(ctx, diskIdx, tablet2Id, 1);

    auto verifyAfterFree = [&](NDDisk::TQueryCredentials& c1, NDDisk::TQueryCredentials& c2) {
        // Tablet1 should still read its original data from both VChunks
        for (ui64 vchunk : {0u, 1u}) {
            auto rr = ctx.SendToAndGrab<NDDisk::TEvReadResult>(diskIdx,
                new NDDisk::TEvRead(c1, {vchunk, 0, MinBlockSize}, {true}));
            AssertReadResult(rr, data1);
        }
        // Tablet2 should read zeroes from both VChunks (chunks were freed)
        for (ui64 vchunk : {0u, 1u}) {
            auto rr = ctx.SendToAndGrab<NDDisk::TEvReadResult>(diskIdx,
                new NDDisk::TEvRead(c2, {vchunk, 0, MinBlockSize}, {true}));
            AssertReadResult(rr, zeroes);
        }
    };

    verifyAfterFree(creds1, creds2);

    // Restart DDisk and verify that both tablets read expected data post-recovery
    ctx.RestartDDisk(diskIdx);
    creds1 = ConnectTo(ctx, diskIdx, tablet1Id, 2);
    creds2 = ConnectTo(ctx, diskIdx, tablet2Id, 2);

    verifyAfterFree(creds1, creds2);
}

} // anonymous namespace
} // NKikimr
