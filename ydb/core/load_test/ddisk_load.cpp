#include "service_actor.h"
#include "util.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/ddisk/ddisk.h>
#include <ydb/core/control/lib/dynamic_control_board_impl.h>

#include <library/cpp/containers/absl/flat_hash_map.h>
#include <library/cpp/containers/absl/flat_hash_set.h>
#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/time_provider/time_provider.h>

#include <util/random/fast.h>
#include <util/random/shuffle.h>
#include <util/generic/queue.h>
#include <util/generic/ymath.h>

#include <algorithm>
#include <cstdlib>
#include <cstdint>
#include <cstring>
#include <memory>
#include <tuple>

namespace NKikimr {

namespace {

constexpr size_t SimulatedBufferSizeBytes = 128ull << 20; // 128 MiB
constexpr size_t SimulatedBufferAlignment = 4096;

using TAreaProto = NKikimr::TEvLoadTestRequest::TDDiskLoad::TArea;

TAreaProto::EAreaInit ResolveAreaInitType(bool isReadLoad, const TAreaProto& area) {
    if (!isReadLoad) {
        return area.GetInitType();
    }
    if (!area.HasInitType() || area.GetInitType() == TAreaProto::INIT_ZEROES_FULL) {
        return TAreaProto::INIT_ZEROES_FULL;
    }
    ythrow TLoadActorException()
        << "read load requires InitType INIT_ZEROES_FULL (omit InitType to use it); "
        << "INIT_NONE and INIT_ZEROES_FIRST_BLOCK leave unread slots as in-memory zeros";
}

class TAlignedPayloadChunk : public IContiguousChunk {
    std::unique_ptr<char, decltype(&free)> Owner;
    char* Ptr = nullptr;
    size_t Size = 0;

public:
    TAlignedPayloadChunk(std::unique_ptr<char, decltype(&free)>&& owner, char* ptr, size_t size)
        : Owner(std::move(owner))
        , Ptr(ptr)
        , Size(size)
    {}

    IContiguousChunk::TPtr Clone() override {
        auto storage = std::unique_ptr<char, decltype(&free)>(static_cast<char*>(std::malloc(Size)), &free);
        Y_ABORT_UNLESS(storage, "Failed to allocate payload clone");
        std::memcpy(storage.get(), Ptr, Size);
        return new TAlignedPayloadChunk(std::move(storage), storage.get(), Size);
    }

    TContiguousSpan GetData() const override {
        return {Ptr, Size};
    }

    TMutableContiguousSpan UnsafeGetDataMut() override {
        return {Ptr, Size};
    }

    size_t GetOccupiedMemorySize() const override {
        return Size;
    }

    size_t GetCapacity() const {
        return Size;
    }
};

class TSimulatedDDiskActor : public TActorBootstrapped<TSimulatedDDiskActor> {
    std::unique_ptr<char, decltype(&free)> Allocation{nullptr, &free};
    char* RawBuffer = nullptr;
    TReallyFastRng32 Rng{Now().GetValue()};

public:
    static constexpr size_t WriteAlignment = SimulatedBufferAlignment;
    static constexpr size_t BufferSize = SimulatedBufferSizeBytes;

    TSimulatedDDiskActor() {
        const size_t allocSize = SimulatedBufferSizeBytes + SimulatedBufferAlignment - 1;
        void* ptr = std::malloc(allocSize);
        Y_ABORT_UNLESS(ptr, "Failed to allocate simulated DDisk buffer");
        Allocation.reset(static_cast<char*>(ptr));
        const uintptr_t addr = reinterpret_cast<uintptr_t>(Allocation.get());
        const uintptr_t aligned = (addr + SimulatedBufferAlignment - 1) & ~(SimulatedBufferAlignment - 1);
        RawBuffer = reinterpret_cast<char*>(aligned);
        Y_ABORT_UNLESS(RawBuffer && aligned + SimulatedBufferSizeBytes <= addr + allocSize,
            "Failed to align simulated DDisk buffer");
        // Fault-in pages to ensure backing memory is committed.
        for (size_t offset = 0; offset < SimulatedBufferSizeBytes; offset += SimulatedBufferAlignment) {
            RawBuffer[offset] = 0;
        }
    }

    void Bootstrap(const TActorContext& /*ctx*/) {
        Become(&TSimulatedDDiskActor::StateFunc);
    }

    void Handle(NDDisk::TEvWrite::TPtr& ev, const TActorContext& ctx) {
        const TRope& payload = ev->Get()->GetPayload(0);
        const size_t payloadSize = payload.size();
        Y_ABORT_UNLESS(payloadSize <= BufferSize, "simulated DDisk write of %zu bytes exceeds the %zu-byte buffer",
            payloadSize, BufferSize);
        const size_t maxOffset = BufferSize - payloadSize;
        const size_t slots = maxOffset / WriteAlignment;
        const size_t offset = slots ? (Rng() % (slots + 1)) * WriteAlignment : 0;
        CopyPayload(payload, RawBuffer + offset);

        auto reply = std::make_unique<NDDisk::TEvWriteResult>(NKikimrBlobStorage::NDDisk::TReplyStatus::OK);
        ctx.Send(ev->Sender, reply.release(), 0, ev->Cookie);
    }

    void HandleRead(NDDisk::TEvRead::TPtr& ev, const TActorContext& ctx) {
        const auto& selector = ev->Get()->Record.GetSelector();
        const size_t size = selector.GetSize();
        Y_ABORT_UNLESS(size <= BufferSize, "simulated DDisk read of %zu bytes exceeds the %zu-byte buffer",
            size, BufferSize);
        const size_t maxOffset = BufferSize - size;
        const size_t slots = maxOffset / WriteAlignment;
        const size_t offset = slots ? (Rng() % (slots + 1)) * WriteAlignment : 0;

        TRope data(TRcBuf::Uninitialized(size));
        auto it = data.Begin();
        std::memcpy(const_cast<char*>(it.ContiguousData()), RawBuffer + offset, size);

        auto reply = std::make_unique<NDDisk::TEvReadResult>(NKikimrBlobStorage::NDDisk::TReplyStatus::OK,
            std::nullopt, std::move(data));
        ctx.Send(ev->Sender, reply.release(), 0, ev->Cookie);
    }

    void HandlePoison(const TActorContext& ctx) {
        Die(ctx);
    }

    STRICT_STFUNC(StateFunc,
        HFunc(NDDisk::TEvWrite, Handle)
        HFunc(NDDisk::TEvRead, HandleRead)
        CFunc(TEvents::TSystem::PoisonPill, HandlePoison)
    )

private:
    static void CopyPayload(const TRope& payload, char* dest) {
        auto it = payload.Begin();
        size_t remaining = payload.size();
        while (remaining) {
            const size_t chunkSize = std::min(remaining, it.ContiguousSize());
            std::memcpy(dest, it.ContiguousData(), chunkSize);
            dest += chunkSize;
            remaining -= chunkSize;
            it += chunkSize;
        }
    }
};

class TDDiskLoadTestActor : public TActorBootstrapped<TDDiskLoadTestActor> {
    struct TAreaInfo {
        // Request positions, with separate queues for measured I/O and background-write sizes.
        TDeque<ui32> IOQueue;
        TDeque<ui32> BackgroundWriteIOQueue;
        ui32 AreaSizeBytes = 0;
        ui32 Weight = 1;
        bool Sequential = true;

        NKikimr::TEvLoadTestRequest::TDDiskLoad::TArea::EAreaInit InitType =
            NKikimr::TEvLoadTestRequest::TDDiskLoad::TArea::INIT_NONE;

        ui64 BaseChunkIndex = 0; // index of the first area chunk
        ui32 NumChunks = 0;
        ui32 InitNextChunk = 0;
        ui32 InitNextPosition = 0;
    };
    struct TRequestInfo {
        TActorId Destination;
        ui64 VChunkIndex = 0;
        ui32 OffsetInChunk = 0;
        ui32 Size;
        bool IsWrite = false;
        TInstant StartTime;
        bool IsInit = false;
        bool IsBackground = false;
    };

    struct TRequestStat {
        ui64 BytesProcessedTotal;
        ui32 Size;
        TDuration Latency;
    };

    absl::flat_hash_map<ui64, TRequestInfo> RequestInfo;
    using TLocation = std::tuple<TActorId, ui64>;
    using TRequestCookies = absl::flat_hash_set<ui64>;
    using TLocationIndex = absl::flat_hash_map<TLocation, TRequestCookies, THash<TLocation>>;
    TLocationIndex ActiveByLocation;
    TLocationIndex WritesByLocation;
    ui64 NextRequestIdx = 0;

    const TActorId Parent;
    ui64 Tag;
    ui32 DurationSeconds = 0;
    TDuration DelayBeforeMeasurements;
    ui32 IntervalMsMin = 0;
    ui32 IntervalMsMax = 0;
    TControlWrapper MaxInFlight;
    ui32 InFlight = 0;
    TInstant LastRequest;
    ui32 IntervalMs = 0;

    ui32 DDiskNodeId = 0;
    ui32 DDiskPDiskId = 0;
    ui32 DDiskSlotId = 0;
    TActorId DDiskServiceId;
    NDDisk::TQueryCredentials Credentials;
    bool Simulate = false;
    ui32 SimulateActorsCount = 1;
    TVector<TActorId> SimulatedServiceIds;
    bool SimulatedServiceStopped = false;
    ui64 NextSimulatedServiceIdx = 0;
    bool Finished = false;
    bool Connected = false;
    bool DisconnectSent = false;
    bool StopAdmission = false;
    TString TerminalError;
    bool TestStarted = false;

    TVector<TAreaInfo> Areas;
    TWeightedIndices AreasByWeight;

    ui32 CurrentInitArea = 0;
    bool Initializing = false;
    ui32 InitInFlightMax = 0;

    TReallyFastRng32 Rng;
    TRope RandomData;
    TRope ZeroData;
    bool AlignSourceData = true;
    bool IsReadLoad = false;
    bool EnableChecksums = true;
    ui32 IoSizeBytes = 4096;
    float BackgroundWriteRatio = 0;
    ui32 BackgroundWriteSizeBytes = 4096;

    TString IOSizeInfo = ToString(IoSizeBytes);
    TString SequentialInfo = "unknown";

    ui64 ExpectedChunkSizeBytes = 0;

    TInstant TestStartTime;
    TInstant MeasurementStartTime;

    ui64 RequestsSent = 0;
    ui64 RequestsOK = 0;
    ui64 RequestsError = 0;
    ui64 MeasuredReadsSent = 0;
    ui64 BackgroundWritesSent = 0;

    // Monitoring
    TIntrusivePtr<::NMonitoring::TDynamicCounters> LoadCounters;
    ::NMonitoring::TDynamicCounters::TCounterPtr BytesProcessed;
    NMonitoring::TPercentileTrackerLg<6, 5, 15> ResponseTimes;

    TIntrusivePtr<TEvLoad::TLoadReport> Report;
    TMultiMap<TInstant, TRequestStat> TimeSeries;

public:
    static constexpr auto ActorActivityType() {
        return NKikimrServices::TActivity::BS_LOAD_DDISK_WRITE;
    }

    TDDiskLoadTestActor(const NKikimr::TEvLoadTestRequest::TDDiskLoad& cmd, const TActorId& parent,
            const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters, ui64 /*index*/, ui64 tag,
            bool enableChecksums)
        : Parent(parent)
        , Tag(tag)
        , MaxInFlight(4, 0, 65536)
        , Rng(Now().GetValue())
        , EnableChecksums(enableChecksums)
        , Report(new TEvLoad::TLoadReport())
    {
        VERIFY_PARAM(DurationSeconds);
        DurationSeconds = cmd.GetDurationSeconds();
        DelayBeforeMeasurements = TDuration::Seconds(cmd.GetDelayBeforeMeasurementsSeconds());
        Y_ASSERT(DurationSeconds > DelayBeforeMeasurements.Seconds());
        Report->Duration = TDuration::Seconds(DurationSeconds);

        IsReadLoad = cmd.GetIsReadLoad();
        Report->LoadType = IsReadLoad ? TEvLoad::TLoadReport::LOAD_READ : TEvLoad::TLoadReport::LOAD_WRITE;
        BackgroundWriteRatio = cmd.GetBackgroundWriteRatio();
        if (!IsValidFloat(BackgroundWriteRatio) || BackgroundWriteRatio < 0 || BackgroundWriteRatio > 1) {
            ythrow TLoadActorException()
                << "BackgroundWriteRatio must be a finite value in [0, 1] (writes per measured read)";
        }
        if (!IsReadLoad && BackgroundWriteRatio != 0) {
            ythrow TLoadActorException() << "BackgroundWriteRatio may only be used with IsReadLoad";
        }

        VERIFY_PARAM(InFlight);
        MaxInFlight = cmd.GetInFlight();
        Report->InFlight = MaxInFlight;

        VERIFY_PARAM(DDiskId);
        const auto& ddiskId = cmd.GetDDiskId();
        DDiskNodeId = ddiskId.GetNodeId();
        DDiskPDiskId = ddiskId.GetPDiskId();
        DDiskSlotId = ddiskId.GetDDiskSlotId();
        DDiskServiceId = MakeBlobStorageDDiskId(DDiskNodeId, DDiskPDiskId, DDiskSlotId);

        InitInFlightMax = cmd.GetInitInFlight()
            ? cmd.GetInitInFlight()
            : static_cast<ui32>(MaxInFlight);
        Y_ABORT_UNLESS(InitInFlightMax, "InitInFlight must be non-zero");

        IntervalMsMin = cmd.GetIntervalMsMin();
        IntervalMsMax = cmd.GetIntervalMsMax();

        Credentials.TabletId = Tag ? Tag : 1;
        Credentials.Generation = 1;

        IoSizeBytes = cmd.GetIoSizeBytes();
        Y_ABORT_UNLESS(IoSizeBytes, "IoSizeBytes must be non-zero");
        IOSizeInfo = ToString(IoSizeBytes);

        VERIFY_PARAM(ExpectedChunkSize);
        ExpectedChunkSizeBytes = cmd.GetExpectedChunkSize();
        Y_ABORT_UNLESS(ExpectedChunkSizeBytes, "ExpectedChunkSize must be non-zero");
        Y_ABORT_UNLESS(ExpectedChunkSizeBytes <= Max<ui32>(), "ExpectedChunkSize must fit into 32-bit offset");
        Y_ABORT_UNLESS(ExpectedChunkSizeBytes % IoSizeBytes == 0,
            "ExpectedChunkSize must be divisible by IoSizeBytes");
        if (BackgroundWriteRatio > 0) {
            const ui64 backgroundWriteSizeBytes = static_cast<ui64>(cmd.GetBackgroundWriteSizeKiB()) << 10;
            if (!(backgroundWriteSizeBytes >= 4096 && backgroundWriteSizeBytes <= Max<ui32>()
                    && (backgroundWriteSizeBytes & (backgroundWriteSizeBytes - 1)) == 0)) {
                ythrow TLoadActorException()
                    << "BackgroundWriteSizeKiB must specify a power-of-two size of at least 4 KiB";
            }
            BackgroundWriteSizeBytes = static_cast<ui32>(backgroundWriteSizeBytes);
            if (ExpectedChunkSizeBytes % BackgroundWriteSizeBytes != 0) {
                ythrow TLoadActorException() << "ExpectedChunkSize must be divisible by background write size";
            }
        }

        Simulate = cmd.HasSimulate() ? cmd.GetSimulate() : false;
        SimulateActorsCount = cmd.GetSimulateActorsCount();
        if (Simulate && SimulateActorsCount == 0) {
            SimulateActorsCount = 1;
        }
        if (Simulate) {
            // The simulator copies each request into or out of a fixed-size buffer.
            if (IoSizeBytes > SimulatedBufferSizeBytes) {
                ythrow TLoadActorException() << "IoSizeBytes must not exceed "
                    << SimulatedBufferSizeBytes << " bytes (simulated DDisk buffer size) when Simulate is set";
            }
            if (BackgroundWriteRatio > 0 && BackgroundWriteSizeBytes > SimulatedBufferSizeBytes) {
                ythrow TLoadActorException() << "BackgroundWriteSizeKiB must not exceed "
                    << (SimulatedBufferSizeBytes >> 10) << " KiB (simulated DDisk buffer size) when Simulate is set";
            }
        }
        AlignSourceData = !cmd.HasAlignSourceData() || cmd.GetAlignSourceData();

        ui64 nextBaseChunk = 0;
        for (const auto& area : cmd.GetAreas()) {
            const ui32 areaSize = area.GetAreaSize();
            if (!areaSize) {
                ythrow TLoadActorException() << "area.AreaSize field is missing or zero";
            }
            if (areaSize % IoSizeBytes != 0) {
                ythrow TLoadActorException() << "area.AreaSize must be divisible by IoSizeBytes";
            }
            if (BackgroundWriteRatio > 0 && areaSize % BackgroundWriteSizeBytes != 0) {
                ythrow TLoadActorException() << "area.AreaSize must be divisible by background write size";
            }
            Y_ABORT_UNLESS(area.GetWeight(), "area.Weight must be non-zero");
            const ui32 numChunks = (areaSize + ExpectedChunkSizeBytes - 1) / ExpectedChunkSizeBytes;
            Areas.push_back(TAreaInfo{
                {},
                {},
                areaSize,
                area.GetWeight(),
                area.GetSequential(),
                ResolveAreaInitType(IsReadLoad, area),
                nextBaseChunk,
                numChunks,
                0,
                0
            });
            AreasByWeight.AddWeight(area.GetWeight());
            nextBaseChunk += numChunks;
        }
        if (Areas.empty()) {
            ythrow TLoadActorException() << "Areas may not be empty";
        }

        const bool sequentialSample = Areas.front().Sequential;
        bool uniformSequential = true;
        for (const auto& area : Areas) {
            if (area.Sequential != sequentialSample) {
                uniformSequential = false;
                break;
            }
        }
        if (uniformSequential) {
            SequentialInfo = sequentialSample ? "true" : "false";
        } else {
            SequentialInfo = "varies";
        }

        // Monitoring initialization
        LoadCounters = counters->GetSubgroup("tag", Sprintf("%" PRIu64, tag))->
                GetSubgroup("ddisk", Sprintf("%" PRIu32 ":%" PRIu32 ":%" PRIu32,
                        DDiskNodeId, DDiskPDiskId, DDiskSlotId));
        BytesProcessed = LoadCounters->GetCounter("LoadActorBytesProcessed", true);
        TVector<float> percentiles {0.1f, 0.5f, 0.9f, 0.99f, 0.999f, 1.0f};
        ResponseTimes.Initialize(LoadCounters, "subsystem", "LoadActorDuration", "Time in microseconds", percentiles);
    }

    ~TDDiskLoadTestActor() {
        LoadCounters->ResetCounters();
    }

    void Bootstrap(const TActorContext& ctx) {
        Become(&TDDiskLoadTestActor::StateFunc);
        ctx.Schedule(TDuration::MilliSeconds(MonitoringUpdateCycleMs), new TEvUpdateMonitoring);
        AppData(ctx)->Dcb->RegisterLocalControl(MaxInFlight, Sprintf("DDiskLoadActor_MaxInFlight_%4" PRIu64, Tag).c_str());
        if (Simulate) {
            SimulatedServiceIds.reserve(SimulateActorsCount);
            for (ui32 i = 0; i < SimulateActorsCount; ++i) {
                SimulatedServiceIds.push_back(ctx.Register(new TSimulatedDDiskActor()));
            }
            DDiskServiceId = SimulatedServiceIds.front();
            Connected = true;
            PrepareDataAndStart(ctx);
        } else {
            SendRequest(ctx, std::make_unique<NDDisk::TEvConnect>(Credentials));
        }
    }

    void Handle(NDDisk::TEvConnectResult::TPtr& ev, const TActorContext& ctx) {
        const auto& msg = ev->Get()->Record;
        if (msg.GetStatus() != NKikimrBlobStorage::NDDisk::TReplyStatus::OK) {
            TStringStream str;
            str << "ddisk connect failed, Status# " << NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(msg.GetStatus());
            YDB_LOG_INFO_CTX_COMP(ctx, NKikimrServices::BS_LOAD_TEST, "Ddisk connect failed",
                {"status", NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(msg.GetStatus())});
            FinishAndDie(ctx, str.Str());
            return;
        }

        Connected = true;
        Credentials.DDiskInstanceGuid = msg.GetDDiskInstanceGuid();
        Credentials.ConnectionToken.emplace(msg.GetConnectionToken());

        PrepareDataAndStart(ctx);
    }

    void PrepareDataAndStart(const TActorContext& ctx) {
        if (!IsReadLoad || BackgroundWriteRatio > 0) {
            RandomData = BuildPayload(IsReadLoad ? BackgroundWriteSizeBytes : IoSizeBytes, false);
        }
        ZeroData = BuildPayload(IoSizeBytes, true);

        for (auto& area : Areas) {
            const ui32 positions = area.AreaSizeBytes / IoSizeBytes;
            Y_ABORT_UNLESS(positions, "IoSizeBytes must be smaller than AreaSizeBytes");
            if (area.InitType != NKikimr::TEvLoadTestRequest::TDDiskLoad::TArea::INIT_NONE) {
                Initializing = true;
            }
            FillPositions(area.IOQueue, positions, area.Sequential);
            if (BackgroundWriteRatio > 0) {
                FillPositions(area.BackgroundWriteIOQueue,
                    area.AreaSizeBytes / BackgroundWriteSizeBytes, area.Sequential);
            }
        }
        SendRequests(ctx);
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Rate management
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    void HandleWakeup(const TActorContext& ctx) {
        SendRequests(ctx);
    }

    void FillPositions(TDeque<ui32>& queue, ui32 positionsCount, bool sequential) {
        TVector<ui32> positions;
        positions.reserve(positionsCount);
        for (ui32 i = 0; i < positionsCount; ++i) {
            positions.push_back(i);
        }
        if (!sequential) {
            Shuffle(positions.begin(), positions.end());
        }
        for (ui32 pos : positions) {
            queue.push_back(pos);
        }
    }

    TRope BuildPayload(ui32 size, bool zeroFill) {
        const size_t allocSize = size + SimulatedBufferAlignment;
        auto storage = std::unique_ptr<char, decltype(&free)>(static_cast<char*>(std::malloc(allocSize)), &free);
        Y_ABORT_UNLESS(storage, "Failed to allocate payload buffer");
        char* base = storage.get();
        uintptr_t aligned = (reinterpret_cast<uintptr_t>(base) + SimulatedBufferAlignment - 1) & ~(SimulatedBufferAlignment - 1);
        if (!AlignSourceData) {
            // force misalignment
            ++aligned;
        }
        Y_ABORT_UNLESS(aligned + size <= reinterpret_cast<uintptr_t>(base) + allocSize);
        char* ptr = reinterpret_cast<char*>(aligned);
        if (zeroFill) {
            std::memset(ptr, 0, size);
        } else {
            for (size_t i = 0; i < size; ++i) {
                ptr[i] = Rng();
            }
        }
        IContiguousChunk::TPtr chunk = new TAlignedPayloadChunk(std::move(storage), ptr, size);
        return TRope(chunk);
    }

    bool HasPendingInit() const {
        for (const auto& area : Areas) {
            if (area.InitType == NKikimr::TEvLoadTestRequest::TDDiskLoad::TArea::INIT_ZEROES_FIRST_BLOCK) {
                if (area.InitNextChunk < area.NumChunks) {
                    return true;
                }
            } else if (area.InitType ==
                    NKikimr::TEvLoadTestRequest::TDDiskLoad::TArea::INIT_ZEROES_FULL) {
                const ui32 positions = area.AreaSizeBytes / IoSizeBytes;
                if (area.InitNextPosition < positions) {
                    return true;
                }
            }
        }
        return false;
    }

    TAreaInfo& PickAreaByWeight() {
        Y_DEBUG_ABORT_UNLESS(!AreasByWeight.Empty(), "AreasByWeight must be non-empty");
        const ui32 areaIdx = AreasByWeight.GetRandomIndex();
        Y_DEBUG_ABORT_UNLESS(areaIdx < Areas.size(), "Weighted index is out of bounds");
        return Areas[areaIdx];
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Death management
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    void HandlePoisonPill(const TActorContext& ctx) {
        StopAdmission = true;
        MaxInFlight = 0;
        CheckDie(ctx);
    }

    void FinishAndDie(const TActorContext& ctx, const TString& status = "OK") {
        if (Finished) {
            return;
        }
        Finished = true;
        Report->MeasuredReadsSent = MeasuredReadsSent;
        Report->BackgroundWritesSent = BackgroundWritesSent;
        ctx.Send(Parent, new TEvLoad::TEvLoadTestFinished(Tag, Report, status));
        Die(ctx);
    }

    void CheckDie(const TActorContext& ctx) {
        if ((StopAdmission || !MaxInFlight) && !InFlight) {
            if (Simulate) {
                if (!SimulatedServiceStopped) {
                    SimulatedServiceStopped = true;
                    for (auto& id : SimulatedServiceIds) {
                        ctx.Send(id, new TEvents::TEvPoisonPill);
                    }
                }
                FinishAndDie(ctx, TerminalError ? TerminalError : "OK");
                return;
            }
            if (Connected && !DisconnectSent) {
                DisconnectSent = true;
                auto ev = std::make_unique<NDDisk::TEvDisconnect>();
                Credentials.SerializeForRequest(ev->Record.MutableCredentials());
                SendRequest(ctx, std::move(ev));
            } else if (!Connected) {
                FinishAndDie(ctx, TerminalError ? TerminalError : "OK");
            }
        }
    }

    void Handle(NDDisk::TEvDisconnectResult::TPtr& /*ev*/, const TActorContext& ctx) {
        if (DisconnectSent) {
            FinishAndDie(ctx, TerminalError ? TerminalError : "OK");
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Monitoring
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    void Handle(TEvUpdateMonitoring::TPtr& ev, const TActorContext& ctx) {
        Y_UNUSED(ev);
        ctx.Schedule(TDuration::MilliSeconds(MonitoringUpdateCycleMs), new TEvUpdateMonitoring);
        ResponseTimes.Update();

        const TInstant now = TAppData::TimeProvider->Now();
        if (now > MeasurementStartTime) {
            auto begin = TimeSeries.lower_bound(now - TDuration::MilliSeconds(MonitoringUpdateCycleMs));
            if (begin != TimeSeries.end()) {
                auto end = std::prev(TimeSeries.lower_bound(now));
                if (end != begin) {
                    ui64 speedBps = (end->second.BytesProcessedTotal - begin->second.BytesProcessedTotal) /
                        TDuration::MilliSeconds(MonitoringUpdateCycleMs).SecondsFloat();
                    Report->RwSpeedBps.push_back(speedBps);
                } else {
                    Report->RwSpeedBps.push_back(0);
                }
            }
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // DDisk I/O
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    TActorId NextIoDestination() const {
        return Simulate && !SimulatedServiceIds.empty()
            ? SimulatedServiceIds[NextSimulatedServiceIdx % SimulatedServiceIds.size()]
            : DDiskServiceId;
    }

    bool Conflicts(const TActorId& destination, ui64 vChunkIndex, ui32 offset,
            ui32 size, bool isWrite) const
    {
        const auto& index = isWrite ? ActiveByLocation : WritesByLocation;
        const auto bucket = index.find({destination, vChunkIndex});
        if (bucket == index.end()) {
            return false;
        }
        const ui64 end = ui64(offset) + size;
        for (ui64 cookie : bucket->second) {
            const auto request = RequestInfo.find(cookie);
            Y_ABORT_UNLESS(request != RequestInfo.end());
            const auto& range = request->second;
            if (range.OffsetInChunk < end && ui64(range.OffsetInChunk) + range.Size > offset) {
                return true;
            }
        }
        return false;
    }

    static void RemoveFromIndex(TLocationIndex& index,
            const TRequestInfo& request, ui64 requestIdx)
    {
        const TLocation location{request.Destination, request.VChunkIndex};
        auto bucket = index.find(location);
        Y_ABORT_UNLESS(bucket != index.end());
        Y_ABORT_UNLESS(bucket->second.erase(requestIdx), "missing admitted DDisk range");
        if (bucket->second.empty()) {
            index.erase(bucket);
        }
    }

    template<typename TRequest>
    void SendIoRequest(const TActorContext& ctx, const TActorId& destination,
            std::unique_ptr<TRequest> request, ui64 cookie)
    {
        ctx.Send(destination, request.release(), 0, cookie);
        if (Simulate && !SimulatedServiceIds.empty()) {
            ++NextSimulatedServiceIdx;
        }
    }

    void SendRequests(const TActorContext& ctx) {
        if (!Connected) {
            return;
        }

        if (StopAdmission) {
            CheckDie(ctx);
            return;
        }

        if (Initializing) {
            SendInitRequests(ctx);
            CheckDie(ctx);
            return;
        }

        if (!TestStarted) {
            TestStarted = true;
            TestStartTime = TAppData::TimeProvider->Now();
            MeasurementStartTime = TestStartTime + DelayBeforeMeasurements;
            ctx.Schedule(TDuration::Seconds(DurationSeconds), new TEvents::TEvPoisonPill);
        }

        while (InFlight < MaxInFlight) {
            // Randomize interval (if required)
            if (!IntervalMs && IntervalMsMax && IntervalMsMin) {
                IntervalMs = IntervalMsMin;
                if (ui32 delta = (IntervalMsMax > IntervalMsMin ? IntervalMsMax - IntervalMsMin : 0)) {
                    IntervalMs += Rng() % delta;
                }
            }

            if (IntervalMs) {
                // Enforce intervals between requests
                TInstant now = TAppData::TimeProvider->Now();
                TInstant nextRequest = LastRequest + TDuration::MilliSeconds(IntervalMs);
                if (now < nextRequest) {
                    // Suspend sending until interval will elapse
                    ctx.Schedule(nextRequest - now, new TEvents::TEvWakeup);
                    break;
                }
            }

            const bool isBackgroundWrite = IsReadLoad
                && BackgroundWriteRatio > 0
                && MeasuredReadsSent > 0
                && static_cast<double>(BackgroundWritesSent)
                    < static_cast<double>(MeasuredReadsSent) * BackgroundWriteRatio;
            const ui32 size = isBackgroundWrite ? BackgroundWriteSizeBytes : IoSizeBytes;

            const TActorId destination = NextIoDestination();
            const ui32 startArea = &PickAreaByWeight() - Areas.data();
            TDeque<ui32>* selectedQueue = nullptr;
            size_t selectedPosition = 0;
            ui64 vChunkIndex = 0;
            ui32 offsetInChunk = 0;
            // Search each candidate at most once. A fully occupied range waits for a
            // completion to retry rather than spinning or reusing a submitted interval.
            for (ui32 areaStep = 0; areaStep < Areas.size() && !selectedQueue; ++areaStep) {
                auto& area = Areas[(startArea + areaStep) % Areas.size()];
                auto& queue = isBackgroundWrite ? area.BackgroundWriteIOQueue : area.IOQueue;
                if (queue.empty()) {
                    const ui32 positions = area.AreaSizeBytes / size;
                    Y_ABORT_UNLESS(positions, "request size must be smaller than AreaSizeBytes");
                    FillPositions(queue, positions, area.Sequential);
                }
                for (size_t pos = 0; pos < queue.size(); ++pos) {
                    const ui32 offset = queue[pos] * size;
                    const ui64 chunk = area.BaseChunkIndex + offset / ExpectedChunkSizeBytes;
                    const ui32 chunkOffset = offset % ExpectedChunkSizeBytes;
                    if (!Conflicts(destination, chunk, chunkOffset, size,
                            !IsReadLoad || isBackgroundWrite)) {
                        selectedQueue = &queue;
                        selectedPosition = pos;
                        vChunkIndex = chunk;
                        offsetInChunk = chunkOffset;
                        break;
                    }
                }
            }
            if (!selectedQueue) {
                break;
            }
            const ui32 selectedIndex = (*selectedQueue)[selectedPosition];
            selectedQueue->erase(selectedQueue->begin() + selectedPosition);
            selectedQueue->push_back(selectedIndex);
            if (!isBackgroundWrite) {
                Report->Size = size;
            }

            const TInstant now = TAppData::TimeProvider->Now();
            LastRequest = now;
            IntervalMs = 0;
            const ui64 requestIdx = NewTRequestInfo(destination, vChunkIndex,
                offsetInChunk, size, !IsReadLoad || isBackgroundWrite, now, false, isBackgroundWrite);

            if (IsReadLoad && !isBackgroundWrite) {
                auto ev = std::make_unique<NDDisk::TEvRead>(Credentials,
                    NDDisk::TBlockSelector(vChunkIndex, offsetInChunk, size), NDDisk::TReadInstruction(false));
                SendIoRequest(ctx, destination, std::move(ev), requestIdx);
            } else {
                auto ev = std::make_unique<NDDisk::TEvWrite>(Credentials,
                    NDDisk::TBlockSelector(vChunkIndex, offsetInChunk, size), NDDisk::TWriteInstruction(0));
                if (EnableChecksums) {
                    ev->AddPayloadThenChecksum(TRope(RandomData));
                } else {
                    ev->AddPayload(TRope(RandomData));
                }
                SendIoRequest(ctx, destination, std::move(ev), requestIdx);
            }
            if (isBackgroundWrite) {
                ++BackgroundWritesSent;
            } else {
                ++RequestsSent;
                if (IsReadLoad) {
                    ++MeasuredReadsSent;
                }
            }
            ++InFlight;
        }

        CheckDie(ctx);
    }

    void SendInitRequests(const TActorContext& ctx) {
        while (!StopAdmission && InFlight < InitInFlightMax) {
            bool sent = false;
            for (ui32 i = 0; i < Areas.size(); ++i) {
                const ui32 idx = (CurrentInitArea + i) % Areas.size();
                TAreaInfo& area = Areas[idx];
                if (area.InitType == NKikimr::TEvLoadTestRequest::TDDiskLoad::TArea::INIT_NONE) {
                    continue;
                }

                ui32 offset = 0;
                ui64 vChunkIndex = 0;
                ui32 offsetInChunk = 0;
                if (area.InitType ==
                        NKikimr::TEvLoadTestRequest::TDDiskLoad::TArea::INIT_ZEROES_FIRST_BLOCK) {
                    if (area.InitNextChunk >= area.NumChunks) {
                        continue;
                    }
                    vChunkIndex = area.BaseChunkIndex + area.InitNextChunk;
                    offsetInChunk = 0;
                } else {
                    const ui32 positions = area.AreaSizeBytes / IoSizeBytes;
                    if (area.InitNextPosition >= positions) {
                        continue;
                    }
                    offset = area.InitNextPosition * IoSizeBytes;
                    vChunkIndex = area.BaseChunkIndex + offset / ExpectedChunkSizeBytes;
                    offsetInChunk = offset % ExpectedChunkSizeBytes;
                }

                const ui32 size = IoSizeBytes;

                const TActorId destination = NextIoDestination();
                if (Conflicts(destination, vChunkIndex, offsetInChunk, size, true)) {
                    continue;
                }

                const TInstant now = TAppData::TimeProvider->Now();
                const ui64 requestIdx = NewTRequestInfo(destination, vChunkIndex,
                    offsetInChunk, size, true, now, true);
                auto ev = std::make_unique<NDDisk::TEvWrite>(Credentials,
                    NDDisk::TBlockSelector(vChunkIndex, offsetInChunk, size), NDDisk::TWriteInstruction(0));
                if (EnableChecksums) {
                    ev->AddPayloadThenChecksum(TRope(ZeroData));
                } else {
                    ev->AddPayload(TRope(ZeroData));
                }
                SendIoRequest(ctx, destination, std::move(ev), requestIdx);
                ++InFlight;

                if (area.InitType ==
                        NKikimr::TEvLoadTestRequest::TDDiskLoad::TArea::INIT_ZEROES_FIRST_BLOCK) {
                    ++area.InitNextChunk;
                } else {
                    ++area.InitNextPosition;
                }

                CurrentInitArea = (idx + 1) % Areas.size();
                sent = true;
                break;
            }
            if (!sent) {
                break;
            }
        }

        if (!StopAdmission && !HasPendingInit() && InFlight == 0) {
            Initializing = false;
            SendRequests(ctx);
        }
    }

    void Handle(NDDisk::TEvWriteResult::TPtr& ev, const TActorContext& ctx) {
        const ui64 requestIdx = ev->Cookie;
        const auto request = RequestInfo.find(requestIdx);
        if (request == RequestInfo.end() || !request->second.IsWrite) {
            return; // duplicate/stale cookie or response for a different I/O kind
        }
        const auto& msg = ev->Get()->Record;
        const bool ok = msg.GetStatus() == NKikimrBlobStorage::NDDisk::TReplyStatus::OK;
        if (!ok) {
            TStringStream str;
            str << "TEvWriteResult error, Status# "
                << NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(msg.GetStatus())
                << " ErrorReason# " << msg.GetErrorReason();
            YDB_LOG_ERROR_CTX_COMP(ctx, NKikimrServices::BS_LOAD_TEST, "TEvWriteResult",
                {"status", NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(msg.GetStatus())},
                {"errorReason", msg.GetErrorReason()});
            if (!TerminalError) {
                TerminalError = str.Str();
            }
            StopAdmission = true;
            MaxInFlight = 0;
        }
        FinishRequest(ctx, requestIdx, ok);
        CheckDie(ctx);
    }

    void Handle(NDDisk::TEvReadResult::TPtr& ev, const TActorContext& ctx) {
        const ui64 requestIdx = ev->Cookie;
        const auto request = RequestInfo.find(requestIdx);
        if (request == RequestInfo.end() || request->second.IsWrite) {
            return; // duplicate/stale cookie or response for a different I/O kind
        }
        const auto& msg = ev->Get()->Record;
        const bool ok = msg.GetStatus() == NKikimrBlobStorage::NDDisk::TReplyStatus::OK;
        if (!ok) {
            TStringStream str;
            str << "TEvReadResult error, Status# "
                << NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(msg.GetStatus())
                << " ErrorReason# " << msg.GetErrorReason();
            YDB_LOG_ERROR_CTX_COMP(ctx, NKikimrServices::BS_LOAD_TEST, "TEvReadResult error",
                {"status", NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(msg.GetStatus())},
                {"errorReason", msg.GetErrorReason()});
            if (!TerminalError) {
                TerminalError = str.Str();
            }
            StopAdmission = true;
            MaxInFlight = 0;
        }
        FinishRequest(ctx, requestIdx, ok);
        CheckDie(ctx);
    }

    ui64 NewTRequestInfo(TActorId destination, ui64 vChunkIndex, ui32 offsetInChunk,
            ui32 size, bool isWrite, TInstant startTime, bool isInit, bool isBackground = false)
    {
        const ui64 requestIdx = NextRequestIdx++;
        RequestInfo.emplace(requestIdx, TRequestInfo{destination, vChunkIndex, offsetInChunk,
            size, isWrite, startTime, isInit, isBackground});
        const TLocation location{destination, vChunkIndex};
        ActiveByLocation[location].insert(requestIdx);
        if (isWrite) {
            WritesByLocation[location].insert(requestIdx);
        }
        return requestIdx;
    }

    void FinishRequest(const TActorContext& ctx, ui64 requestIdx, bool ok) {
        const TInstant now = TAppData::TimeProvider->Now();
        auto it = RequestInfo.find(requestIdx);
        if (it == RequestInfo.end()) {
            return;
        }
        const TRequestInfo& request = it->second;

        if (!request.IsInit && !request.IsBackground) {
            if (ok) {
                ++RequestsOK;
            } else {
                ++RequestsError;
            }

            if (now > MeasurementStartTime) {
                Report->LatencyUs.Increment((now - request.StartTime).MicroSeconds());
            }

            *BytesProcessed += request.Size;
            TimeSeries.emplace(now, TRequestStat{
                    static_cast<ui64>(*BytesProcessed),
                    request.Size,
                    now - request.StartTime
                });
            ResponseTimes.Increment((now - request.StartTime).MicroSeconds());
            // cut time series to 60 seconds
            auto pos = TimeSeries.upper_bound(now - TDuration::Seconds(60));
            TimeSeries.erase(TimeSeries.begin(), pos);
        }
        --InFlight;
        RemoveFromIndex(ActiveByLocation, request, requestIdx);
        if (request.IsWrite) {
            RemoveFromIndex(WritesByLocation, request, requestIdx);
        }
        RequestInfo.erase(it);
        SendRequests(ctx);
    }

    template<typename TRequest>
    void SendRequest(const TActorContext& ctx, std::unique_ptr<TRequest>&& request, ui64 cookie = 0) {
        if (Simulate && !SimulatedServiceIds.empty()) {
            const ui64 idx = NextSimulatedServiceIdx++ % SimulatedServiceIds.size();
            ctx.Send(SimulatedServiceIds[idx], request.release(), 0, cookie);
        } else {
            ctx.Send(DDiskServiceId, request.release(), 0, cookie);
        }
    }

    void Handle(NMon::TEvHttpInfo::TPtr& ev, const TActorContext& ctx) {
        TStringStream str;
#define PARAM(NAME, VALUE) \
    TABLER() { \
        TABLED() { str << NAME; } \
        TABLED() { str << VALUE; } \
    }
        TMap<ui32, TVector<TDuration>> latmap;
        for (const auto& pair : TimeSeries) {
            const TRequestStat& stat = pair.second;
            latmap[stat.Size].push_back(stat.Latency);
        }
        HTML(str) {
            TABLE() {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() { str << "Parameter"; }
                        TABLEH() { str << "Value"; }
                    }
                }
                TABLEBODY() {
                    PARAM("Elapsed time / Duration", (TAppData::TimeProvider->Now() - TestStartTime).Seconds() << "s / "
                            << DurationSeconds << "s");
                    PARAM("Requests sent", RequestsSent);
                    PARAM("Requests OK", RequestsOK);
                    PARAM("Requests Error", RequestsError);
                    PARAM("Bytes processed", static_cast<ui64>(*BytesProcessed));
                    PARAM("DDiskId", Sprintf("%" PRIu32 ":%" PRIu32 ":%" PRIu32, DDiskNodeId, DDiskPDiskId, DDiskSlotId));
                    PARAM("I/O size", IOSizeInfo);
                    PARAM("Sequential", SequentialInfo);
                    if (BackgroundWriteRatio > 0) {
                        PARAM("Background write ratio", BackgroundWriteRatio);
                        PARAM("Background write size", BackgroundWriteSizeBytes);
                        PARAM("Measured reads sent", MeasuredReadsSent);
                        PARAM("Background writes sent", BackgroundWritesSent);
                    }

                    for (ui32 dt : {5, 10, 15, 20, 60}) {
                        TInstant now = TAppData::TimeProvider->Now();
                        auto it = TimeSeries.upper_bound(now - TDuration::Seconds(dt));
                        if (it != TimeSeries.begin()) {
                            --it;
                        }
                        if (it != TimeSeries.end()) {
                            auto end = std::prev(TimeSeries.end());
                            if (end != it) {
                                double seconds = (end->first - it->first).GetValue() * 1e-6;
                                double speed = (end->second.BytesProcessedTotal - it->second.BytesProcessedTotal) / seconds;
                                speed /= 1e6;
                                PARAM("Average speed at last " << dt << " seconds, MB/s", Sprintf("%.3f", speed));
                            }
                        }
                    }

                    for (auto& pair : latmap) {
                        str << "<br/>";
                        TVector<TDuration>& latencies = pair.second;
                        std::sort(latencies.begin(), latencies.end());
                        for (double percentile : {0.5, 0.9, 0.95, 0.99, 0.999, 1.0}) {
                            TDuration value = latencies[size_t(percentile * (latencies.size() - 1))];
                            PARAM(Sprintf("Size# %" PRIu32 " Percentile# %.3f", pair.first, percentile), value);
                        }
                    }
                    PARAM("Average speed since start, MB/s", Report->GetAverageSpeed() / 1e6);
                    PARAM("Speed standard deviation since start, MB/s", Report->GetSpeedDeviation() / 1e6);
                    for (double percentile : {0.5, 0.9, 0.95, 0.99, 0.999, 1.0}) {
                        size_t value = Report->LatencyUs.GetPercentile(percentile);
                        PARAM(Sprintf("percentile# %.3f since start, ms", percentile), value / 1000.0);
                    }
                }
            }
        }

        ctx.Send(ev->Sender, new NMon::TEvHttpInfoRes(str.Str(), ev->Get()->SubRequestId));
    }

    STRICT_STFUNC(StateFunc,
        CFunc(TEvents::TSystem::Wakeup, HandleWakeup)
        CFunc(TEvents::TSystem::PoisonPill, HandlePoisonPill)
        HFunc(NDDisk::TEvConnectResult, Handle)
        HFunc(NDDisk::TEvDisconnectResult, Handle)
        HFunc(NDDisk::TEvWriteResult, Handle)
        HFunc(NDDisk::TEvReadResult, Handle)
        HFunc(TEvUpdateMonitoring, Handle)
        HFunc(NMon::TEvHttpInfo, Handle)
    )
};

} // namespace

IActor *CreateDDiskLoadTest(const NKikimr::TEvLoadTestRequest::TDDiskLoad& cmd,
        const TActorId& parent, const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters, ui64 index, ui64 tag,
        bool enableChecksums) {
    return new TDDiskLoadTestActor(cmd, parent, counters, index, tag, enableChecksums);
}

} // NKikimr
