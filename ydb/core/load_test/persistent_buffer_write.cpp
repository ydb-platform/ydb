#include "service_actor.h"
#include "util.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/ddisk/ddisk.h>
#include <ydb/core/control/lib/dynamic_control_board_impl.h>

#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/time_provider/time_provider.h>

#include <util/random/fast.h>
#include <util/random/shuffle.h>
#include <util/generic/queue.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <map>
#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BS_LOAD_TEST

namespace NKikimr {

namespace {
static std::atomic<ui64> NextRequestIdx = 1;

class TPersistentBufferWriterLoadTestActor : public TActorBootstrapped<TPersistentBufferWriterLoadTestActor> {
    static constexpr ui32 SectorSize = 4096;

    struct TWriteInfo {
        ui32 Size;
        TRope Data;
    };

    struct TRequestInfo {
        enum EType {
            WRITE,
            READ,
            ERASE
        };

        ui32 Size;
        TInstant StartTime;
        EType Type;
    };

    struct TRequestStat {
        ui64 BytesWrittenTotal;
        ui32 Size;
        TDuration Latency;
    };

    THashMap<ui64, TRequestInfo> RequestInfo;

    const TActorId Parent;
    ui64 Tag;
    ui32 DurationSeconds = 0;
    TDuration DelayBeforeMeasurements;
    TControlWrapper MaxInFlight;
    ui32 InFlight = 0;
    TInstant LastRequest;
    ui32 FillRatio = 0;
    double ReadRatio = 0;
    double EraseRatio = 0;

    double ReadsCount = 0;
    double WritesCount = 0;
    double ErasesCount = 0;
    double FillCount = 0;

    NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::EMeasureType MeasureType;

    ui32 DDiskNodeId = 0;
    ui32 DDiskPDiskId = 0;
    ui32 DDiskSlotId = 0;
    TActorId PersistentBufferServiceId;
    NDDisk::TQueryCredentials Credentials;
    bool Finished = false;
    // Set once TEvConnect succeeds: a connection slot is held at the service and must be
    // released (via TEvDisconnect) before this actor dies, even if registration/probing
    // afterwards fails. Distinct from Connected, which additionally requires a successful
    // registration probe and gates whether load traffic may be sent.
    bool ConnectionEstablished = false;
    bool Connected = false;
    bool CleanupEraseSent = false;
    bool DisconnectSent = false;
    bool TestStarted = false;
    bool EnableChecksums = true;
    // Reason reported to the parent once the deferred disconnect (see FinishAndDie) completes.
    TString PendingFinishReason = "OK";

    std::vector<TWriteInfo> WriteInfos;
    TWeightedIndices WriteInfosByWeight;

    std::deque<std::pair<ui64, ui64>> Lsns;
    // Only expose a completed prefix to cumulative erases, even if writes finish out of order.
    std::map<ui64, std::optional<ui32>> PendingWrites;
    double FreeSpace = 1;


    TReallyFastRng32 Rng;

    TString SequentialInfo = "unknown";


    TInstant TestStartTime;
    TInstant MeasurementStartTime;

    ui64 Write_RequestsSent = 0;
    ui64 Erase_RequestsSent = 0;
    ui64 Read_RequestsSent = 0;
    ui64 Write_OK = 0;
    ui64 Write_Error = 0;
    ui64 Erase_OK = 0;
    ui64 Erase_Error = 0;
    ui64 Read_OK = 0;
    ui64 Read_Error = 0;

    // Monitoring
    TIntrusivePtr<::NMonitoring::TDynamicCounters> LoadCounters;
    ::NMonitoring::TDynamicCounters::TCounterPtr BytesWritten;
    NMonitoring::TPercentileTrackerLg<6, 5, 15> ResponseTimes;

    TIntrusivePtr<TEvLoad::TLoadReport> Report;
    TMultiMap<TInstant, TRequestStat> TimeSeries;


public:
    static constexpr auto ActorActivityType() {
        return NKikimrServices::TActivity::BS_LOAD_PERSISTENT_BUFFER_WRITE;
    }

    TPersistentBufferWriterLoadTestActor(const NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad& cmd, const TActorId& parent,
            const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters, ui64 /*index*/, ui64 tag,
            bool enableChecksums)
        : Parent(parent)
        , Tag(tag)
        , MaxInFlight(4, 0, 65536)
        , EnableChecksums(enableChecksums)
        , Rng(cmd.HasRandomSeed() ? cmd.GetRandomSeed() : Now().GetValue())
        , Report(new TEvLoad::TLoadReport())
    {
        VERIFY_PARAM(DurationSeconds);
        DurationSeconds = cmd.GetDurationSeconds();
        DelayBeforeMeasurements = TDuration::Seconds(cmd.GetDelayBeforeMeasurementsSeconds());
        Y_ASSERT(DurationSeconds > DelayBeforeMeasurements.Seconds());
        Report->Duration = TDuration::Seconds(DurationSeconds);

        MeasureType = cmd.GetMeasureType();
        switch(MeasureType) {
            case NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::WRITE:
                Report->LoadType = TEvLoad::TLoadReport::LOAD_WRITE;
                break;
            case NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::READ:
                Report->LoadType = TEvLoad::TLoadReport::LOAD_READ;
                break;
            case NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::ERASE:
                Report->LoadType = TEvLoad::TLoadReport::LOAD_ERASE;
                break;
        }
        VERIFY_PARAM(InFlightWrites);
        MaxInFlight = cmd.GetInFlightWrites();
        Report->InFlight = MaxInFlight;

        VERIFY_PARAM(DDiskId);
        const auto& ddiskId = cmd.GetDDiskId();
        DDiskNodeId = ddiskId.GetNodeId();
        DDiskPDiskId = ddiskId.GetPDiskId();
        DDiskSlotId = ddiskId.GetDDiskSlotId();
        PersistentBufferServiceId = MakeBlobStoragePersistentBufferId(DDiskNodeId, DDiskPDiskId, DDiskSlotId);

        Credentials = NDDisk::TQueryCredentials::ToPersistentBuffer(Tag ? Tag : 1, 1, std::nullopt, 0);

        FillRatio = cmd.GetFillRatio();
        Y_ABORT_UNLESS(FillRatio <= 100, "FillRatio percentage should be less than or equal to 100");

        ReadRatio = cmd.GetReadRatio();

        EraseRatio = cmd.GetEraseRatio();
        Y_ABORT_UNLESS(EraseRatio <= 100, "EraseRatio percentage should be less than or equal to 100");

        for (auto wi : cmd.GetWriteInfos()) {
            ui32 size = wi.GetSize();
            ui32 weight = wi.GetWeight();
            Y_ABORT_UNLESS(weight, "WriteInfo.Weight must be non-zero");
            if (!size) {
                ythrow TLoadActorException() << "WriteInfo.Size field is missing or zero";
            }
            if (size % SectorSize != 0) {
                ythrow TLoadActorException() << "WriteInfo.Size must be divisible by SectorSize";
            }

            WriteInfos.push_back(TWriteInfo{size, BuildPayload(size)});
            WriteInfosByWeight.AddWeight(weight);
        }
        if (WriteInfos.empty()) {
            ythrow TLoadActorException() << "WriteInfos may not be empty";
        }

        // Monitoring initialization
        LoadCounters = counters->GetSubgroup("tag", Sprintf("%" PRIu64, tag))->
                GetSubgroup("ddisk", Sprintf("%" PRIu32 ":%" PRIu32 ":%" PRIu32,
                        DDiskNodeId, DDiskPDiskId, DDiskSlotId));
        BytesWritten = LoadCounters->GetCounter("LoadActorBytesWritten", true);
        TVector<float> percentiles {0.1f, 0.5f, 0.9f, 0.99f, 0.999f, 1.0f};
        ResponseTimes.Initialize(LoadCounters, "subsystem", "LoadActorWriteDuration", "Time in microseconds", percentiles);
    }

    ~TPersistentBufferWriterLoadTestActor() {
        LoadCounters->ResetCounters();
    }

    void Bootstrap(const TActorContext& ctx) {
        Become(&TPersistentBufferWriterLoadTestActor::StateFunc);
        ctx.Schedule(TDuration::MilliSeconds(MonitoringUpdateCycleMs), new TEvUpdateMonitoring);
        AppData(ctx)->Dcb->RegisterLocalControl(MaxInFlight, Sprintf("PersistentBufferWriteLoadActor_MaxInFlight_%4" PRIu64, Tag).c_str());
        ctx.Send(PersistentBufferServiceId, new NDDisk::TEvConnect(Credentials));
    }

    void Handle(NDDisk::TEvConnectResult::TPtr& ev, const TActorContext& ctx) {
        const auto& msg = ev->Get()->Record;
        if (msg.GetStatus() != NKikimrBlobStorage::NDDisk::TReplyStatus::OK) {
            TStringStream str;
            str << "persistent buffer connect failed, Status# " << NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(msg.GetStatus());
            YDB_LOG_INFO_CTX(ctx, "Persistent buffer connect failed",
                {"status", NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(msg.GetStatus())});
            // No connection slot was acquired at the service, so there is nothing to disconnect.
            FinishAndDie(ctx, str.Str());
            return;
        }

        // A connection slot is now held at the service; every exit path from here on must
        // release it via TEvDisconnect before dying (see FailRegistrationAndDisconnect / CheckDie).
        ConnectionEstablished = true;
        Credentials.DDiskInstanceGuid = msg.GetDDiskInstanceGuid();
        Credentials.ConnectionToken.emplace(msg.GetConnectionToken());
        ctx.Send(PersistentBufferServiceId, new NDDisk::TEvGetPersistentBufferRegistrationToken(Credentials));
    }

    // A fatal error anywhere in the registration/probe sequence below must still release the
    // already-acquired connection slot (ConnectionEstablished == true at this point) instead of
    // dying immediately, otherwise repeated failed loads accumulate active connections at the
    // service. Route through CheckDie's disconnect step and report `reason` once it completes.
    void FailRegistrationAndDisconnect(const TActorContext& ctx, const TString& reason) {
        PendingFinishReason = reason;
        MaxInFlight = 0;
        CheckDie(ctx);
    }

    void Handle(NDDisk::TEvGetPersistentBufferRegistrationTokenResult::TPtr& ev, const TActorContext& ctx) {
        const auto& msg = ev->Get()->Record;
        if (msg.GetStatus() != NKikimrBlobStorage::NDDisk::TReplyStatus::OK) {
            FailRegistrationAndDisconnect(ctx, TStringBuilder() << "persistent buffer registration token failed: " << msg.GetErrorReason());
            return;
        }
        ctx.Send(PersistentBufferServiceId, new NDDisk::TEvRegisterPersistentBuffer(Credentials, msg.GetToken()));
    }

    void Handle(NDDisk::TEvRegisterPersistentBufferResult::TPtr& ev, const TActorContext& ctx) {
        using TStatus = NKikimrBlobStorage::NDDisk::TReplyStatus;
        const auto& msg = ev->Get()->Record;
        if (msg.GetStatus() != TStatus::OK && msg.GetStatus() != TStatus::INCORRECT_REQUEST) {
            FailRegistrationAndDisconnect(ctx, TStringBuilder() << "persistent buffer registration failed: " << msg.GetErrorReason());
            return;
        }
        // A repeated load may reuse an existing registration; verify that it is still served.
        ctx.Send(PersistentBufferServiceId, new NDDisk::TEvListPersistentBuffer(Credentials));
    }

    void Handle(NDDisk::TEvListPersistentBufferResult::TPtr& ev, const TActorContext& ctx) {
        const auto& msg = ev->Get()->Record;
        if (msg.GetStatus() != NKikimrBlobStorage::NDDisk::TReplyStatus::OK) {
            FailRegistrationAndDisconnect(ctx, TStringBuilder() << "persistent buffer registration probe failed: " << msg.GetErrorReason());
            return;
        }
        Connected = true;
        PrepareDataAndStart(ctx);
    }

    void PrepareDataAndStart(const TActorContext& ctx) {
        SendWriteRequests(ctx);
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Rate management
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    void HandleWakeup(const TActorContext& ctx) {
        SendWriteRequests(ctx);
    }

    TRope BuildPayload(ui32 size) {
        TRcBuf res = TRcBuf::Uninitialized(size);
        char* p = res.GetDataMut();
        for (size_t i = 0; i < size; ++i) {
            p[i] = Rng();
        }
        return TRope(res);
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Death management
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    void HandlePoisonPill(const TActorContext& ctx) {
        MaxInFlight = 0;
        CheckDie(ctx);
    }

    void FinishAndDie(const TActorContext& ctx, const TString& status = "OK") {
        if (Finished) {
            return;
        }
        Finished = true;
        switch(MeasureType) {
            case NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::WRITE:
                Report->Size /= Max<ui64>(1, Write_RequestsSent);
                break;
            case NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::READ:
                Report->Size /= Max<ui64>(1, Read_RequestsSent);
                break;
            case NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::ERASE:
                Report->Size /= Max<ui64>(1, Erase_RequestsSent);
                break;
        }
        const TString result = status == "OK" && (Write_Error || Read_Error || Erase_Error)
            ? "persistent buffer load completed with errors" : status;
        auto finished = std::make_unique<TEvLoad::TEvLoadTestFinished>(Tag, Report, result);
        if (TestStarted) {
            finished->LastHtmlPage = RenderHtml();
        }
        ctx.Send(Parent, finished.release());
        Die(ctx);
    }

    void CheckDie(const TActorContext& ctx) {
        if (MaxInFlight || InFlight) {
            return;
        }
        if (!ConnectionEstablished) {
            // TEvConnect itself never succeeded: no connection slot was acquired, so there is
            // nothing to release via TEvDisconnect.
            FinishAndDie(ctx, PendingFinishReason);
        } else if (!CleanupEraseSent && !Lsns.empty()) {
            CleanupEraseSent = true;
            auto eraseEv = std::make_unique<NDDisk::TEvErasePersistentBuffer>(Credentials, Lsns.back().first);
            SendRequest(ctx, std::move(eraseEv), NextRequestIdx++);
        } else if (!DisconnectSent) {
            DisconnectSent = true;
            auto ev = std::make_unique<NDDisk::TEvDisconnect>();
            Credentials.SerializeForRequest(ev->Record.MutableCredentials());
            ctx.Send(PersistentBufferServiceId, ev.release());
        }
    }

    void Handle(NDDisk::TEvDisconnectResult::TPtr& /*ev*/, const TActorContext& ctx) {
        FinishAndDie(ctx, PendingFinishReason);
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
                    ui64 speedBps = (end->second.BytesWrittenTotal - begin->second.BytesWrittenTotal) /
                        TDuration::MilliSeconds(MonitoringUpdateCycleMs).SecondsFloat();
                    Report->RwSpeedBps.push_back(speedBps);
                } else {
                    Report->RwSpeedBps.push_back(0);
                }
            }
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // PB writing
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    TWriteInfo& PickWriteByWeight() {
        Y_DEBUG_ABORT_UNLESS(!WriteInfosByWeight.Empty(), "WriteInfosByWeight must be non-empty");
        const ui32 writeIdx = WriteInfosByWeight.GetRandomIndex();
        Y_DEBUG_ABORT_UNLESS(writeIdx < WriteInfos.size(), "Weighted index is out of bounds");
        return WriteInfos[writeIdx];
    }

    void SendWriteRequests(const TActorContext& ctx) {
        if (!Connected) {
            return;
        }

        if (!TestStarted) {
            TestStarted = true;
            TestStartTime = TAppData::TimeProvider->Now();
            MeasurementStartTime = TestStartTime + DelayBeforeMeasurements;
            ctx.Schedule(TDuration::Seconds(DurationSeconds), new TEvents::TEvPoisonPill);
        }

        while (InFlight < MaxInFlight) {
            if (!Lsns.empty() && ReadRatio != 0 && WritesCount > 0 && ReadsCount / WritesCount < ReadRatio / 100.0) {
                ReadsCount++;
                auto it = Lsns.back();
                const ui64 requestIdx = NewTRequestInfo(it.second, TRequestInfo::READ);
                if (MeasureType == NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::READ) {
                    Report->Size += it.second;
                }
                auto msg = std::make_unique<NDDisk::TEvReadPersistentBuffer>();
                auto creds = NDDisk::TQueryCredentials::ForInternal(
                    Credentials.TabletId,
                    Credentials.Generation,
                    Credentials.DDiskInstanceGuid,
                    Credentials.DirectBlockGroupIndex);
                creds.SerializeForRequest(msg->Record.MutableCredentials());
                msg->Record.SetLsn(it.first);
                msg->Record.SetGeneration(Credentials.Generation);
                SendRequest(ctx, std::move(msg), requestIdx);
                ++Read_RequestsSent;
                ++InFlight;
                continue;
            }
            bool fillRatioReached = FillRatio < (1 - FreeSpace) * 100;
            if (FillCount == 0 && fillRatioReached) {
                FillCount = WritesCount;
            }
            if (!Lsns.empty() && EraseRatio > 0 && fillRatioReached
                && ErasesCount / (WritesCount - FillCount) < EraseRatio / 100.0) {
                ErasesCount++;
                ui64 lsn = Max<ui64>();
                ui64 eraseSize = 0;
                for (ui32 _ : xrange(Min<ui32>(Lsns.size(), 100.0 / EraseRatio))) {
                    Y_ABORT_UNLESS(!Lsns.empty());
                    lsn = Lsns.front().first;
                    if (MeasureType == NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::ERASE) {
                        eraseSize += Lsns.front().second;
                    }
                    Lsns.pop_front();
                }
                Y_ABORT_UNLESS(lsn != Max<ui64>());
                Report->Size += eraseSize;
                const ui64 requestIdx = NewTRequestInfo(eraseSize, TRequestInfo::ERASE);

                auto ev = std::make_unique<NDDisk::TEvErasePersistentBuffer>(Credentials, lsn);
                SendRequest(ctx, std::move(ev), requestIdx);

                ++Erase_RequestsSent;
                ++InFlight;
                continue;
            }
            WritesCount++;

            TWriteInfo& write = PickWriteByWeight();

            if (MeasureType == NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::WRITE) {
                Report->Size += write.Size;
            }
            const ui64 requestIdx = NewTRequestInfo(write.Size, TRequestInfo::WRITE);
            PendingWrites.emplace(requestIdx, std::nullopt);

            auto ev = std::make_unique<NDDisk::TEvWritePersistentBuffer>(Credentials,
                NDDisk::TBlockSelector(1, 0, write.Size),
                requestIdx, NDDisk::TWriteInstruction(0));
            if (EnableChecksums) {
                ev->AddPayloadThenChecksum(TRope(write.Data));
            } else {
                ev->AddPayload(TRope(write.Data));
            }
            ++Report->PBWriteRequestsSent;
            Report->PBChecksummedWriteRequestsSent += ev->Record.ChecksumsSize() != 0;
            Report->PBPayloadChecksumsSent += ev->Record.ChecksumsSize();
            SendRequest(ctx, std::move(ev), requestIdx);
            ++Write_RequestsSent;
            ++InFlight;
        }

        CheckDie(ctx);
    }

    void Handle(NDDisk::TEvWritePersistentBufferResult::TPtr& ev, const TActorContext& ctx) {
        const auto& msg = ev->Get()->Record;
        const bool ok = msg.GetStatus() == NKikimrBlobStorage::NDDisk::TReplyStatus::OK;
        if (!ok) {
            Cerr << "WriteError: " << (ui32)msg.GetStatus() << " "<< msg.GetErrorReason() << Endl;
        }
        const ui64 requestIdx = ev->Cookie;
        FreeSpace = msg.GetFreeSpace();
        FinishRequest(ctx, requestIdx, ok);
        CheckDie(ctx);

    }

    void Handle(NDDisk::TEvErasePersistentBufferResult::TPtr& ev, const TActorContext& ctx) {
        const auto& msg = ev->Get()->Record;
        const bool ok = msg.GetStatus() == NKikimrBlobStorage::NDDisk::TReplyStatus::OK;
        if (!ok) {
            Cerr << "EraseError: " << (ui32)msg.GetStatus() << " "<< msg.GetErrorReason() << Endl;
        }
        if (Finished) {
            return;
        }
        if (CleanupEraseSent) {
            CheckDie(ctx);
            return;
        }
        const ui64 requestIdx = ev->Cookie;
        FreeSpace = msg.GetFreeSpace();
        FinishRequest(ctx, requestIdx, ok);
        CheckDie(ctx);
    }

    void Handle(NDDisk::TEvReadPersistentBufferResult::TPtr& ev, const TActorContext& ctx) {
        const auto& msg = ev->Get()->Record;
        const bool ok = msg.GetStatus() == NKikimrBlobStorage::NDDisk::TReplyStatus::OK;
        if (!ok) {
            Cerr << "ReadError: " << (ui32)msg.GetStatus() << " "<< msg.GetErrorReason() << Endl;
        }
        const ui64 requestIdx = ev->Cookie;
        FinishRequest(ctx, requestIdx, ok);
        CheckDie(ctx);
    }

    ui64 NewTRequestInfo(ui32 size, TRequestInfo::EType type) {
        const ui64 requestIdx = NextRequestIdx++;
        RequestInfo.emplace(requestIdx, TRequestInfo{size, TAppData::TimeProvider->Now(), type});
        return requestIdx;
    }

    void FinishRequest(const TActorContext& ctx, ui64 requestIdx, bool ok) {
        const TInstant now = TAppData::TimeProvider->Now();
        auto it = RequestInfo.find(requestIdx);
        if (it == RequestInfo.end()) {
            return;
        }
        const TRequestInfo& request = it->second;

        switch (request.Type) {
        case TRequestInfo::ERASE:
            if (ok) {
                ++Erase_OK;
            } else {
                ++Erase_Error;
            }
            if (MeasureType == NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::ERASE) {
                *BytesWritten += request.Size;

                if (now > MeasurementStartTime) {
                    Report->LatencyUs.Increment((now - request.StartTime).MicroSeconds());
                }

                TimeSeries.emplace(now, TRequestStat{
                        static_cast<ui64>(*BytesWritten),
                        request.Size,
                        now - request.StartTime
                    });
                ResponseTimes.Increment((now - request.StartTime).MicroSeconds());
            }
            break;
        case TRequestInfo::WRITE: {
            if (ok) {
                ++Write_OK;
            } else {
                ++Write_Error;
            }
            PendingWrites.at(requestIdx) = ok ? request.Size : 0;
            while (!PendingWrites.empty() && PendingWrites.begin()->second.has_value()) {
                const auto& [lsn, size] = *PendingWrites.begin();
                if (*size) {
                    Lsns.emplace_back(lsn, *size);
                }
                PendingWrites.erase(PendingWrites.begin());
            }
            if (MeasureType == NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::WRITE) {
                *BytesWritten += request.Size;

                if (now > MeasurementStartTime) {
                    Report->LatencyUs.Increment((now - request.StartTime).MicroSeconds());
                }

                TimeSeries.emplace(now, TRequestStat{
                        static_cast<ui64>(*BytesWritten),
                        request.Size,
                        now - request.StartTime
                    });
                ResponseTimes.Increment((now - request.StartTime).MicroSeconds());
            }
            break;
        }
        case TRequestInfo::READ:
            if (ok) {
                ++Read_OK;
            } else {
                ++Read_Error;
            }
            if (MeasureType == NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad::READ) {
                *BytesWritten += request.Size;

                if (now > MeasurementStartTime) {
                    Report->LatencyUs.Increment((now - request.StartTime).MicroSeconds());
                }

                TimeSeries.emplace(now, TRequestStat{
                        static_cast<ui64>(*BytesWritten),
                        request.Size,
                        now - request.StartTime
                    });
                ResponseTimes.Increment((now - request.StartTime).MicroSeconds());
            }
            break;
        }
        // cut time series to 60 seconds
        auto pos = TimeSeries.upper_bound(now - TDuration::Seconds(60));
        TimeSeries.erase(TimeSeries.begin(), pos);
        --InFlight;
        RequestInfo.erase(it);

        SendWriteRequests(ctx);
    }

    template<typename TRequest>
    void SendRequest(const TActorContext& ctx, std::unique_ptr<TRequest>&& request, ui64 cookie = 0) {
        ctx.Send(PersistentBufferServiceId, request.release(), 0, cookie);
    }

    TString RenderHtml() {
        TStringStream str;
#define PARAM(NAME, VALUE) \
    TABLER() { \
        TABLED() { str << NAME; } \
        TABLED() { str << VALUE; } \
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
                    PARAM("TEvErasePersistentBuffer msgs sent", Erase_RequestsSent);
                    PARAM("TEvErasePersistentBufferResult msgs received, OK", Erase_OK);
                    PARAM("TEvErasePersistentBufferResult msgs received, not OK", Erase_Error);
                    PARAM("TEvReadPersistentBuffer msgs sent", Read_RequestsSent);
                    PARAM("TEvReadPersistentBufferResult msgs received, OK", Read_OK);
                    PARAM("TEvReadPersistentBufferResult msgs received, not OK", Read_Error);
                    PARAM("TEvWritePersistentBuffer msgs sent", Write_RequestsSent);
                    PARAM("TEvWritePersistentBufferResult msgs received, OK", Write_OK);
                    PARAM("TEvWritePersistentBufferResult msgs received, not OK", Write_Error);
                    PARAM("Bytes processed", static_cast<ui64>(*BytesWritten));
                    PARAM("DDiskId", Sprintf("%" PRIu32 ":%" PRIu32 ":%" PRIu32, DDiskNodeId, DDiskPDiskId, DDiskSlotId));
                    PARAM("Sequential", SequentialInfo);

                    // Only the live page needs the sliding window and its per-size latency sort.
                    if (!Finished) {
                        TMap<ui32, TVector<TDuration>> latmap;
                        for (const auto& pair : TimeSeries) {
                            const TRequestStat& stat = pair.second;
                            latmap[stat.Size].push_back(stat.Latency);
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
                                    double speed = (end->second.BytesWrittenTotal - it->second.BytesWrittenTotal) / seconds;
                                    speed /= 1e6;
                                    PARAM("Average write speed at last " << dt << " seconds, MB/s", Sprintf("%.3f", speed));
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

#undef PARAM
        return str.Str();
    }

    void Handle(NMon::TEvHttpInfo::TPtr& ev, const TActorContext& ctx) {
        ctx.Send(ev->Sender, new NMon::TEvHttpInfoRes(RenderHtml(), ev->Get()->SubRequestId));
    }

    STRICT_STFUNC(StateFunc,
        CFunc(TEvents::TSystem::Wakeup, HandleWakeup)
        CFunc(TEvents::TSystem::PoisonPill, HandlePoisonPill)
        HFunc(NDDisk::TEvConnectResult, Handle)
        HFunc(NDDisk::TEvGetPersistentBufferRegistrationTokenResult, Handle)
        HFunc(NDDisk::TEvRegisterPersistentBufferResult, Handle)
        HFunc(NDDisk::TEvListPersistentBufferResult, Handle)
        HFunc(NDDisk::TEvDisconnectResult, Handle)
        HFunc(NDDisk::TEvWritePersistentBufferResult, Handle)
        HFunc(NDDisk::TEvErasePersistentBufferResult, Handle)
        HFunc(NDDisk::TEvReadPersistentBufferResult, Handle)
        HFunc(TEvUpdateMonitoring, Handle)
        HFunc(NMon::TEvHttpInfo, Handle)
    )
};

} // namespace

IActor *CreatePersistentBufferWriterLoadTest(const NKikimr::TEvLoadTestRequest::TPersistentBufferWriteLoad& cmd,
        const TActorId& parent, const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters, ui64 index, ui64 tag,
        bool enableChecksums) {
    return new TPersistentBufferWriterLoadTestActor(cmd, parent, counters, index, tag, enableChecksums);
}

} // NKikimr
