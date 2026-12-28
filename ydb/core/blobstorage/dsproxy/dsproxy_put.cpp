#include "dsproxy.h"
#include "dsproxy_mon.h"
#include "root_cause.h"
#include "dsproxy_put_impl.h"
#include <ydb/core/blobstorage/dsproxy/dsproxy_request_reporting.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>

#include <ydb/core/blobstorage/lwtrace_probes/blobstorage_probes.h>
#include <ydb/library/actors/retro_tracing/collector/retro_collector.h>

#include <util/generic/ymath.h>
#include <util/system/datetime.h>
#include <util/system/hp_timer.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_PROXY_PUT

LWTRACE_USING(BLOBSTORAGE_PROVIDER);

namespace NKikimr {

struct TEvAccelerate : public TEventLocal<TEvAccelerate, TEvBlobStorage::EvAccelerate> {
    ui64 CauseIdx;

    TEvAccelerate(ui64 causeIdx)
        : CauseIdx(causeIdx)
    {}
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// PUT request
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

class TBlobStorageGroupPutRequest : public TBlobStorageGroupRequestActor {
    TPutImpl PutImpl;
    TRootCause RootCauseTrack;

    const TDuration MaxQuantumDuration = TDuration::MicroSeconds(500);
    const ui32 MaxBytesToEncryptAtOnce = 256_KB;
    const ui32 MaxBytesToSplitAtOnce = 256_KB;

    ui32 BlobsEncrypted = 0;
    ui32 CurrentEncryptionOffset = 0;
    ui32 BlobsSplit = 0;
    TErasureSplitContext ErasureSplitContext = TErasureSplitContext::Init(MaxBytesToSplitAtOnce);
    TBatchedVec<TStackVec<TRope, TypicalPartsInBlob>> PartSets;

    using TDeadlineMask = std::bitset<MaxBatchedPutRequests>;
    std::map<TInstant, TDeadlineMask> PutDeadlineMasks;
    TDeadlineMask DeadlineMask;

    TStackVec<ui64, TypicalDisksInGroup> WaitingVDiskResponseCount;
    ui64 WaitingVDiskCount = 0;

    bool IsManyPuts = false;

    ui64 RequestsSent = 0;
    ui64 ResponsesReceived = 0;
    ui32 RequestsPendingBeforeAcceleration = 0;
    ui64 MaxSaneRequests = 0;
    ui64 ResponsesSent = 0;

    ui32 StatusMsgsSent = 0;
    ui32 StatusResultMsgsReceived = 0;

    bool BootstrapInProgress = true;

    NKikimrBlobStorage::EPutHandleClass HandleClass;

    i64 ReportedBytes;

    TBlobStorageGroupProxyTimeStats TimeStats;
    bool TimeStatsEnabled;

    const TEvBlobStorage::TEvPut::ETactic Tactic;
    bool ReduceInterpileTraffic;
    std::deque<ui32> InterpileOptions;

    TDiskResponsivenessTracker::TPerDiskStatsPtr Stats;

    TAccelerationParams AccelerationParams;
    ui32 AccelerateRequestsSent = 0;
    bool IsAccelerateScheduled = false;

    bool Done = false;

    NLWTrace::TOrbit Orbit;

    struct TIncarnationRecord {
        ui64 IncarnationGuid = 0;
        TMonotonic ExpirationTimestamp = TMonotonic::Max();
        TMonotonic StatusIssueTimestamp = TMonotonic::Zero(); // zero means no message in flight
        ui32 StatusIssueMismatches = 0; // the number of recovery epoch mismatches received before sending the message
        ui32 ConfirmedMismatches = 0; // the same for the latest request whose reply has confirmed this incarnation

        bool IsConfirmed(ui32 numMismatches) const { // there is nothing to confirm in an empty record
            return ExpirationTimestamp == TMonotonic::Max() || ConfirmedMismatches == numMismatches;
        }
    };
    std::vector<TIncarnationRecord> IncarnationRecords;

    TBlobStorageGroupInfo::TGroupVDisks ExpiredVDiskSet;

    TDuration LongRequestThreshold;
    TDuration MaxTimeout;

    void SanityCheck() {
        if (RequestsSent <= MaxSaneRequests) {
            return;
        }
        TStringStream err;
        err << "Group# " << Info->GroupID
            << " sent over MaxSaneRequests# " << MaxSaneRequests
            << " requests, internal state# " << PutImpl.DumpFullState();
        ErrorReason = err.Str();
        DSP_LOG_CRIT_S("BPG21", ErrorReason);
        ReplyAndDie(NKikimrProto::ERROR);
    }

    void Handle(TEvAccelerate::TPtr &ev) {
        IsAccelerateScheduled = false;
        RootCauseTrack.OnAccelerate(ev->Get()->CauseIdx);
        Accelerate();
        SanityCheck(); // May Die
    }

    bool Action(bool accelerate = false) {
        UpdateExpiredVDiskSet();

        TPutImpl::TPutResultVec putResults;
        PutImpl.Step(LogCtx, putResults, ExpiredVDiskSet, accelerate);
        if (ReplyAndDieWithLastResponse(putResults)) {
            return true;
        }

        // Generate new VPut/VMultiPut events to disks.
        auto events = PutImpl.GeneratePutRequests();

        // Count them properly.
        UpdatePengingVDiskResponseCount(events);
        for (const auto& ev : events) {
            CountPut(std::visit([](const auto& item) { return item->GetBufferBytes(); }, ev));
        }

        // Update metrics for acceleration.
        if (accelerate) {
            for (const auto& ev : events) {
                auto getCounter = TOverloaded{
                    [&](const std::unique_ptr<TEvBlobStorage::TEvVPut>&) { return Mon->NodeMon->AccelerateEvVPutCount; },
                    [&](const std::unique_ptr<TEvBlobStorage::TEvVMultiPut>&) { return Mon->NodeMon->AccelerateEvVMultiPutCount; }
                };
                std::visit(getCounter, ev)->Inc();
            }
        }

        // Send to VDisks.
        auto cookie = PutImpl.History.AddAllWaiting(TActivationContext::Monotonic(), NumRecoveryEpochMismatches);
        for (auto& ev : events) {
            if (LWPROBE_ENABLED(DSProxyVPutSent) || Orbit.HasShuttles()) {
                auto vDiskId = std::visit([](const auto& item) { return VDiskIDFromVDiskID(item->Record.GetVDiskID()); }, ev);
                auto itemsCount = std::visit(overloaded{
                    [](const std::unique_ptr<TEvBlobStorage::TEvVPut>&) { return 1; },
                    [](const std::unique_ptr<TEvBlobStorage::TEvVMultiPut>& item) { return item->Record.GetItems().size(); }
                }, ev);
                LWTRACK(
                    DSProxyVPutSent, Orbit,
                    std::visit([](const auto& item) { return item->Type(); }, ev),
                    vDiskId.ToStringWOGeneration(),
                    Info->GetFailDomainOrderNumber(vDiskId),
                    itemsCount,
                    std::visit([](const auto& item) { return item->GetBufferBytes(); }, ev),
                    accelerate
                );
            }
            std::visit([&](auto& ev) { SendToQueue(std::move(ev), cookie++, TimeStatsEnabled); }, ev);
            ++RequestsSent;
            if (AccelerateRequestsSent == 0) {
                RequestsPendingBeforeAcceleration++;
            }
        }

        return false;
    }

    void Accelerate() {
        if (AccelerateRequestsSent == 2) {
            return;
        }
        PutImpl.History.AddAcceleration(true);
        ++AccelerateRequestsSent;
        Action(true);
        TryToScheduleNextAcceleration();
    }

    // The timestamp is the moment when the request was sent, as its reply may be delayed for longer than VDiskCooldownTimeout.
    void HandleIncarnation(TMonotonic timestamp, ui32 orderNumber, ui64 incarnationGuid, ui32 confirmedMismatches) {
        timestamp += VDiskCooldownTimeoutOnProxy;

        Y_ABORT_UNLESS(orderNumber < IncarnationRecords.size());
        auto& record = IncarnationRecords[orderNumber];

        if (record.IncarnationGuid == 0 && record.ExpirationTimestamp == TMonotonic::Max()) { // empty record
            record.ExpirationTimestamp = TMonotonic::Zero();
        } else if (record.IncarnationGuid != incarnationGuid) {
            PutImpl.InvalidatePartStates(orderNumber);
            ++*Mon->NodeMon->IncarnationChanges;
            record.ConfirmedMismatches = 0;
        }

        record.IncarnationGuid = incarnationGuid;
        record.ExpirationTimestamp = Max(timestamp, record.ExpirationTimestamp);
        record.ConfirmedMismatches = Max(confirmedMismatches, record.ConfirmedMismatches);
    }

    void UpdateExpiredVDiskSet() {
        const TMonotonic now = TActivationContext::Monotonic();

        TBlobStorageGroupInfo::TGroupVDisks expired(&Info->GetTopology());
        for (ui32 i = 0; i < IncarnationRecords.size(); ++i) {
            const auto& record = IncarnationRecords[i];
            if (record.ExpirationTimestamp < now || !record.IsConfirmed(NumRecoveryEpochMismatches)) {
                expired |= {&Info->GetTopology(), Info->GetVDiskId(i)};
            }
        }
        if (expired != ExpiredVDiskSet) { // expired set has changed
            PutImpl.ChangeAll();
        }
        ExpiredVDiskSet = expired;
    }

    void IssueStatusForExpiredDisks() {
        const TMonotonic now = TActivationContext::Monotonic();
        for (ui32 i = 0; i < IncarnationRecords.size(); ++i) {
            auto& record = IncarnationRecords[i];
            if (now + TDuration::Seconds(5) < record.ExpirationTimestamp && record.IsConfirmed(NumRecoveryEpochMismatches)) {
                continue; // not expired yet
            }
            if (record.StatusIssueTimestamp != TMonotonic()) {
                continue; // TEvVStatus is already in flight
            }

            const TVDiskID vdiskId = Info->GetVDiskId(i);
            DSP_LOG_INFO_S("BPP15", "sending TEvVStatus VDiskId# " << vdiskId);
            SendToQueue(std::make_unique<TEvBlobStorage::TEvVStatus>(vdiskId), i);
            ++StatusMsgsSent;
            record.StatusIssueTimestamp = now;
            record.StatusIssueMismatches = NumRecoveryEpochMismatches;

            ++*Mon->NodeMon->PutStatusQueries;
        }
    }

    void Handle(TEvBlobStorage::TEvVStatusResult::TPtr& ev) {
        DSP_LOG_INFO_S("BPP16", "received TEvVStatusResult " << ev->Get()->ToString());

        ProcessReplyFromQueue(ev->Get());
        ++StatusResultMsgsReceived;

        auto& record = ev->Get()->Record;
        const ui64 cookie = ev->Cookie;
        Y_ABORT_UNLESS(cookie < IncarnationRecords.size(),
            "unexpected TEvVStatusResult cookie# %" PRIu64 " IncarnationRecords.size# %zu",
            cookie, IncarnationRecords.size());
        const ui32 orderNumber = static_cast<ui32>(cookie);
        auto& incarnationRecord = IncarnationRecords[orderNumber];
        Y_ABORT_UNLESS(incarnationRecord.IncarnationGuid);
        Y_ABORT_UNLESS(incarnationRecord.ExpirationTimestamp != TMonotonic::Max());
        const TMonotonic issue = std::exchange(incarnationRecord.StatusIssueTimestamp, TMonotonic());
        Y_ABORT_UNLESS(issue != TMonotonic());

        if (record.HasIncarnationGuid()) {
            HandleIncarnation(issue, orderNumber, record.GetIncarnationGuid(), incarnationRecord.StatusIssueMismatches);
        } else if (record.GetStatus() != NKikimrProto::OK) { // we can't obtain status from the vdisk; assume it has not been written
            IncarnationRecords[orderNumber] = {};
            PutImpl.InvalidatePartStates(orderNumber);
            ++*Mon->NodeMon->IncarnationChanges;
        }

        Action();
    }

    void Handle(TEvBlobStorage::TEvVPutResult::TPtr &ev) {
        const auto* request = PutImpl.ValidateResponse(ev->Get()->Record, ev->Cookie);
        if (!request) {
            ErrorReason = "Unexpected TEvVPutResult";
            return ReplyAndDie(NKikimrProto::ERROR);
        }
        DSP_LOG_LOG_S(ev->Get()->Record.GetStatus() == NKikimrProto::OK ? NLog::PRI_DEBUG : NLog::PRI_INFO,
            "BPP01", "received " << ev->Get()->ToString() << " from# " << VDiskIDFromVDiskID(ev->Get()->Record.GetVDiskID()));

        ProcessReplyFromQueue(ev->Get());
        ResponsesReceived++;
        if (!AccelerateRequestsSent) {
            Y_DEBUG_ABORT_UNLESS(RequestsPendingBeforeAcceleration > 0);
            RequestsPendingBeforeAcceleration--;
        }

        const ui64 cyclesPerUs = NHPTimer::GetCyclesPerSecond() / 1000000;
        ev->Get()->Record.MutableTimestamps()->SetReceivedByDSProxyUs(GetCycleCountFast() / cyclesPerUs);
        const NKikimrBlobStorage::TEvVPutResult &record = ev->Get()->Record;
        const TLogoBlobID blobId = LogoBlobIDFromLogoBlobID(record.GetBlobID());
        Y_ABORT_UNLESS(record.HasVDiskID());
        TVDiskID vdiskId = VDiskIDFromVDiskID(record.GetVDiskID());
        const TVDiskIdShort shortId(vdiskId);
        const ui32 vdisk = PutImpl.GetOrderNumber(shortId);
        const NKikimrProto::EReplyStatus status = record.GetStatus();
        const size_t blobIdx = PutImpl.GetBlobIdx(blobId);

        Y_ABORT_UNLESS(vdisk < WaitingVDiskResponseCount.size(), "blobIdx# %zu vdisk# %" PRIu32, blobIdx, vdisk);
        if (WaitingVDiskResponseCount[vdisk] == 1) {
            WaitingVDiskCount--;
        }
        WaitingVDiskResponseCount[vdisk]--;

        if (TimeStatsEnabled && record.GetMsgQoS().HasExecTimeStats()) {
            TimeStats.ApplyPut(PutImpl.Blobs[blobIdx].BufferSize, record.GetMsgQoS().GetExecTimeStats());
        }

        if (record.HasIncarnationGuid()) {
            HandleIncarnation(request->SendTimestamp, vdisk, record.GetIncarnationGuid(), request->NumRecoveryEpochMismatches);
        }

        LWTRACK(DSProxyVDiskRequestDuration, Orbit, TEvBlobStorage::EvVPut, blobId.BlobSize(), blobId.TabletID(),
                Info->GroupID.GetRawId(), blobId.Channel(), Info->GetFailDomainOrderNumber(shortId),
                GetStartTime(record.GetTimestamps()),
                GetTotalTimeMs(record.GetTimestamps()),
                GetVDiskTimeMs(record.GetTimestamps()),
                GetTotalTimeMs(record.GetTimestamps()) - GetVDiskTimeMs(record.GetTimestamps()),
                NKikimrBlobStorage::EPutHandleClass_Name(PutImpl.GetPutHandleClass()),
                NKikimrProto::EReplyStatus_Name(status));
        if (RootCauseTrack.IsOn) {
            RootCauseTrack.OnReply(record.GetCookie(),
                GetTotalTimeMs(record.GetTimestamps()) - GetVDiskTimeMs(record.GetTimestamps()),
                GetVDiskTimeMs(record.GetTimestamps()));
        }

        if (CancelIfIrrelevant()) {
            return;
        }

        if (status == NKikimrProto::BLOCKED || status == NKikimrProto::DEADLINE) {
            TString error = TStringBuilder() << "Got VPutResult status# " << status << " from VDiskId# " << vdiskId;
            TPutImpl::TPutResultVec putResults;
            PutImpl.PrepareOneReply(status, blobIdx, LogCtx, std::move(error), putResults);
            ReplyAndDieWithLastResponse(putResults);
        } else {
            PutImpl.ProcessValidatedResponse(*ev->Get());
            if (Action()) {
                return;
            }
            TryToScheduleNextAcceleration();
            SanityCheck(); // May Die
        }
    }

    void Handle(TEvBlobStorage::TEvVMultiPutResult::TPtr &ev) {
        const auto* request = PutImpl.ValidateResponse(ev->Get()->Record, ev->Cookie);
        if (!request) {
            ErrorReason = "Unexpected TEvVMultiPutResult";
            return ReplyAndDie(NKikimrProto::ERROR);
        }
        ProcessReplyFromQueue(ev->Get());
        ResponsesReceived++;
        if (!AccelerateRequestsSent) {
            Y_DEBUG_ABORT_UNLESS(RequestsPendingBeforeAcceleration > 0);
            RequestsPendingBeforeAcceleration--;
        }

        const ui64 cyclesPerUs = NHPTimer::GetCyclesPerSecond() / 1000000;
        ev->Get()->Record.MutableTimestamps()->SetReceivedByDSProxyUs(GetCycleCountFast() / cyclesPerUs);
        const NKikimrBlobStorage::TEvVMultiPutResult &record = ev->Get()->Record;
        Y_ABORT_UNLESS(record.HasVDiskID());
        const TVDiskID vdiskId = VDiskIDFromVDiskID(record.GetVDiskID());
        const TVDiskIdShort shortId(vdiskId);
        const ui32 vdisk = PutImpl.GetOrderNumber(shortId);
        const NKikimrProto::EReplyStatus status = record.GetStatus();

        if (TimeStatsEnabled && record.GetMsgQoS().HasExecTimeStats()) {
            TimeStats.ApplyPut(RequestBytes, record.GetMsgQoS().GetExecTimeStats());
        }

        if (record.HasIncarnationGuid()) {
            HandleIncarnation(request->SendTimestamp, vdisk, record.GetIncarnationGuid(), request->NumRecoveryEpochMismatches);
        }

        auto prio = NLog::PRI_DEBUG;
        if (status != NKikimrProto::OK) {
            prio = NLog::PRI_INFO;
        } else {
            for (const auto& item : record.GetItems()) {
                if (item.GetStatus() != NKikimrProto::OK) {
                    prio = NLog::PRI_INFO;
                }
            }
        }
        DSP_LOG_LOG_S(prio, "BPP02", "received " << ev->Get()->ToString() << " from# " << vdiskId);

        Y_ABORT_UNLESS(vdisk < WaitingVDiskResponseCount.size(), " vdisk# %" PRIu32, vdisk);
        if (WaitingVDiskResponseCount[vdisk] == 1) {
            WaitingVDiskCount--;
        }
        WaitingVDiskResponseCount[vdisk]--;

        // Trace put request duration
        if (LWPROBE_ENABLED(DSProxyVDiskRequestDuration) || Orbit.HasShuttles()) {
            for (auto &item : record.GetItems()) {
                TLogoBlobID blobId = LogoBlobIDFromLogoBlobID(item.GetBlobID());
                NKikimrProto::EReplyStatus itemStatus = item.GetStatus();
                LWTRACK(DSProxyVDiskRequestDuration, Orbit,
                        TEvBlobStorage::EvVMultiPut, blobId.BlobSize(), blobId.TabletID(),
                        Info->GroupID.GetRawId(), blobId.Channel(), Info->GetFailDomainOrderNumber(shortId),
                        GetStartTime(record.GetTimestamps()),
                        GetTotalTimeMs(record.GetTimestamps()),
                        GetVDiskTimeMs(record.GetTimestamps()),
                        GetTotalTimeMs(record.GetTimestamps()) - GetVDiskTimeMs(record.GetTimestamps()),
                        NKikimrBlobStorage::EPutHandleClass_Name(PutImpl.GetPutHandleClass()),
                        NKikimrProto::EReplyStatus_Name(itemStatus));
            }
        }

        if (CancelIfIrrelevant()) {
            return;
        }

        // Handle put results
        bool isCauseRegistered = !RootCauseTrack.IsOn;
        TPutImpl::TPutResultVec putResults;
        for (auto &item : record.GetItems()) {
            if (!isCauseRegistered) {
                isCauseRegistered = RootCauseTrack.OnReply(record.GetCookie(),
                    GetTotalTimeMs(record.GetTimestamps()) - GetVDiskTimeMs(record.GetTimestamps()),
                    GetVDiskTimeMs(record.GetTimestamps()));
            }

            Y_ABORT_UNLESS(item.HasStatus());
            Y_ABORT_UNLESS(item.HasBlobID());
            const TLogoBlobID blobId = LogoBlobIDFromLogoBlobID(item.GetBlobID());
            size_t blobIdx = PutImpl.GetBlobIdx(blobId);
            const NKikimrProto::EReplyStatus itemStatus = item.GetStatus();
            Y_ABORT_UNLESS(itemStatus != NKikimrProto::RACE); // we should get RACE for the whole request and handle it in CheckForTermErrors
            if (itemStatus == NKikimrProto::BLOCKED || itemStatus == NKikimrProto::DEADLINE) {
                ErrorReason = TStringBuilder() << "Got VMultiPutResult itemStatus# " << itemStatus << " from VDiskId# " << vdiskId;
                PutImpl.PrepareOneReply(itemStatus, blobIdx, LogCtx, ErrorReason, putResults);
            }
        }
        if (ReplyAndDieWithLastResponse(putResults)) {
            return;
        }

        PutImpl.ProcessValidatedResponse(*ev->Get());
        if (Action()) {
            return;
        }
        TryToScheduleNextAcceleration();
        SanityCheck(); // May Die
    }

    void TryToScheduleNextAcceleration() {
        if (!IsAccelerateScheduled && AccelerateRequestsSent < AccelerationParams.MaxNumOfSlowDisks) {
            if (WaitingVDiskCount > 0 && WaitingVDiskCount <= AccelerationParams.MaxNumOfSlowDisks && RequestsSent > 1) {
                ui64 timeToAccelerateUs = Max<ui64>(1, PutImpl.GetTimeToAccelerateNs(LogCtx) / 1000);
                if (RequestsPendingBeforeAcceleration == 1 && AccelerateRequestsSent == 1) {
                    // if there is only one request pending, but first accelerate is unsuccessful, make a pause
                    timeToAccelerateUs *= 2;
                }
                TDuration timeToAccelerate = TDuration::MicroSeconds(timeToAccelerateUs);
                TMonotonic now = TActivationContext::Monotonic();
                TMonotonic nextAcceleration = RequestStartTime + timeToAccelerate;
                LWTRACK(DSProxyScheduleAccelerate, Orbit,  nextAcceleration > now ? (nextAcceleration - now).MicroSeconds() / 1000.0 : 0.0, "Put");
                if (nextAcceleration > now) {
                    ui64 causeIdx = RootCauseTrack.RegisterAccelerate("Put");
                    Schedule(nextAcceleration - now, NActors::NewEvent<TEvAccelerate>(causeIdx));
                    IsAccelerateScheduled = true;
                } else {
                    Accelerate();
                }
            }
        }
    }

    void ReplyAndDie(NKikimrProto::EReplyStatus status) override {
        TPutImpl::TPutResultVec putResults;
        PutImpl.PrepareReply(status, LogCtx, ErrorReason, putResults);
        const bool done = ReplyAndDieWithLastResponse(putResults);
        Y_ABORT_UNLESS(done);
    }

    bool ReplyAndDieWithLastResponse(TPutImpl::TPutResultVec& putResults) {
        for (auto& [blobIdx, result] : putResults) {
            Y_ABORT_UNLESS(ResponsesSent != PutImpl.Blobs.size());
            SendReply(std::move(result), blobIdx);
        }

        if (TActivationContext::Monotonic() - RequestStartTime >= LongRequestThreshold) {
            if (PopAllowToken(HandleClass)) {
                YDB_LOG_WARN("Long TEvPut request detected",
                    {"marker", "BPP71"},
                    {"longRequestThreshold", LongRequestThreshold},
                    {"groupId", Info->GroupID},
                    {"handleClass", NKikimrBlobStorage::EPutHandleClass_Name(HandleClass)},
                    {"tactic", TEvBlobStorage::TEvPut::TacticName(Tactic)},
                    {"restartCounter", RestartCounter},
                    {"history", PutImpl.PrintHistory()});
            }
            if (ResponsesSent == PutImpl.Blobs.size() && EnableStorageRetroTraceCollectionSlowRequests) {
                if (TNamedSpan* retroSpan = Span.GetRetroSpanPtr()) {
                    retroSpan->DemandTraceOnEnd();
                }
            }
        }

        if (ResponsesSent == PutImpl.Blobs.size() && IS_LOG_PRIORITY_ENABLED(PutImpl.ResultPriority, LogCtx.LogComponent) && PopAllowToken(HandleClass)) {
            YDB_LOG_COMP(PutImpl.ResultPriority, BS_PROXY_PUT, "Query history",
                {"marker", "BPP72"},
                {"groupId", Info->GroupID},
                {"handleClass", NKikimrBlobStorage::EPutHandleClass_Name(HandleClass)},
                {"tactic", TEvBlobStorage::TEvPut::TacticName(Tactic)},
                {"history", PutImpl.PrintHistory()});
        }

        if (ResponsesSent == PutImpl.Blobs.size()) {
            PassAway();
            Done = true;
            return true;
        }
        SendLatencyReport();
        return false;
    }

    void SendReply(std::unique_ptr<TEvBlobStorage::TEvPutResult> putResult, size_t blobIdx) {
        NKikimrProto::EReplyStatus status = putResult->Status;
        DSP_LOG_LOG_S(status == NKikimrProto::OK ? NLog::PRI_INFO : NLog::PRI_NOTICE, "BPP21",
            "SendReply putResult# " << putResult->ToString() << " ResponsesSent# " << ResponsesSent
            << " PutImpl.Blobs.size# " << PutImpl.Blobs.size()
            << " Last# " << (ResponsesSent + 1 == PutImpl.Blobs.size() ? "true" : "false"));
        const TDuration duration = TActivationContext::Monotonic() - RequestStartTime;
        TLogoBlobID blobId = putResult->Id;
        TLogoBlobID origBlobId = TLogoBlobID(blobId, 0);
        Mon->CountPutPesponseTime(Info->GetDeviceType(), HandleClass, PutImpl.Blobs[blobIdx].BufferSize, duration);
        *Mon->ActivePutCapacity -= ReportedBytes;
        Y_ABORT_UNLESS(PutImpl.GetHandoffPartsSent() <= Info->Type.TotalPartCount() * MaxHandoffNodes * PutImpl.Blobs.size());
        ++*Mon->HandoffPartsSent[Min(Mon->HandoffPartsSent.size() - 1, (size_t)PutImpl.GetHandoffPartsSent())];
        ReportedBytes = 0;
        const bool success = (status == NKikimrProto::OK);
        LWPROBE(DSProxyRequestDuration, TEvBlobStorage::EvPut,
                blobId.BlobSize(),
                duration.SecondsFloat() * 1000.0,
                blobId.TabletID(), Info->GroupID.GetRawId(), blobId.Channel(),
                NKikimrBlobStorage::EPutHandleClass_Name(HandleClass), success);
        ResponsesSent++;
        Y_ABORT_UNLESS(ResponsesSent <= PutImpl.Blobs.size());
        RootCauseTrack.RenderTrack(PutImpl.Blobs[blobIdx].Orbit);
        if (PutImpl.Blobs[blobIdx].Orbit.HasShuttles()) {
            LWTRACK(DSProxyPutReply, PutImpl.Blobs[blobIdx].Orbit, blobId.ToString(), NKikimrProto::EReplyStatus_Name(status), putResult->ErrorReason);
        }
        LWTRACK(DSProxyPutReply, Orbit, blobId.ToString(), NKikimrProto::EReplyStatus_Name(status), putResult->ErrorReason);
        putResult->Orbit = std::move(PutImpl.Blobs[blobIdx].Orbit);
        putResult->WrittenBeyondBarrier = PutImpl.WrittenBeyondBarrier[blobIdx];
        putResult->ExecutionRelay = std::move(PutImpl.Blobs[blobIdx].ExecutionRelay);
        if (!IsManyPuts) {
            SendResponse(std::move(putResult), TimeStatsEnabled ? &TimeStats : nullptr);
        } else {
            if (putResult->Status == NKikimrProto::OK) {
                PutImpl.Blobs[blobIdx].Span.EndOk();
            } else {
                PutImpl.Blobs[blobIdx].Span.EndError(putResult->ErrorReason);
            }
            TBlobStorageGroupProxyTimeStats* timeStats = nullptr;
            if (TimeStatsEnabled && ResponsesSent == PutImpl.Blobs.size()) {
                timeStats = &TimeStats;
            }
            SendResponse(std::move(putResult), timeStats,
                PutImpl.Blobs[blobIdx].Recipient, PutImpl.Blobs[blobIdx].Cookie, false);
            PutImpl.Blobs[blobIdx].Replied = true;
        }
    }

    TString BlobIdSequenceToString() const {
        TStringBuilder blobIdsStr;
        blobIdsStr << '[';
        for (size_t blobIdx = 0; blobIdx < PutImpl.Blobs.size(); ++blobIdx) {
            if (blobIdx) {
                blobIdsStr << ' ';
            }
            blobIdsStr << PutImpl.Blobs[blobIdx].BlobId.ToString();
        }
        return blobIdsStr << ']';
    }

    std::unique_ptr<IEventBase> RestartQuery(ui32 counter) override {
        ++*Mon->NodeMon->RestartPut;
        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvBunchOfEvents>();
        for (size_t blobIdx = 0; blobIdx < PutImpl.Blobs.size(); ++blobIdx) {
            auto& item = PutImpl.Blobs[blobIdx];
            if (item.Replied) {
                continue;
            }
            TEvBlobStorage::TEvPut *put;

            // VDisk requests are sent only after the whole buffer is encrypted, so it is restarted as it is, with
            // AlreadyEncrypted set, and the new request must not encrypt it again; groups without encryption never
            // set the flag
            Y_DEBUG_ABORT_UNLESS(item.AlreadyEncrypted || Info->GetEncryptionMode() == TBlobStorageGroupInfo::EEM_NONE);

            ev->Bunch.emplace_back(IEventHandle::Create(
                TActorId() /*recipient*/,
                item.Recipient,
                put = NActors::NewEvent<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
                    .BlobId = item.BlobId,
                    .Buffer = std::move(item.Buffer),
                    .Deadline = item.Deadline,
                    .HandleClass = HandleClass,
                    .Tactic = Tactic,
                    .WriteSource = item.WriteSource,
                    .DataKind = item.DataKind,
                    .IssueKeepFlag = item.IssueKeepFlag,
                    .IgnoreBlock = item.IgnoreBlock,
                    .AlreadyEncrypted = item.AlreadyEncrypted,
                    .ReduceInterpileTraffic = false /* this could not reach proxy */,
                    .IsZeroEntry = item.IsZeroEntry,
                    .ExternalRelevanceWatcher = std::move(item.ExternalRelevanceWatcher),
                }),
                0 /*flags*/,
                item.Cookie,
                nullptr /*forwardOnNondelivery*/,
                item.Span.GetTraceId()
            ));
            put->RestartCounter = counter;
            put->ExtraBlockChecks = item.ExtraBlockChecks;
            put->WrittenBeyondBarrier = PutImpl.WrittenBeyondBarrier[blobIdx];
            put->IsProxySubrequest = item.IsProxySubrequest;
            put->ExecutionRelay = std::move(item.ExecutionRelay);
        }
        return ev;
    }

public:
    ::NMonitoring::TDynamicCounters::TCounterPtr& GetActiveCounter() const override {
        return Mon->ActivePut;
    }

    ERequestType GetRequestType() const override {
        return ERequestType::Put;
    }

    TBlobStorageGroupPutRequest(TBlobStorageGroupPutParameters& params)
        : TBlobStorageGroupRequestActor(params)
        , PutImpl(Info, GroupQueues, params.Common.Event, Mon,
                params.Mirror3dcPutOptions, params.Common.Source,
                params.Common.Cookie, Span.GetTraceId(), params.AccelerationParams,
                params.Common.EnableChecksumCalcAndValidationOnDsProxy)
        , WaitingVDiskResponseCount(Info->GetTotalVDisksNum())
        , HandleClass(params.Common.Event->HandleClass)
        , ReportedBytes(0)
        , TimeStatsEnabled(params.TimeStatsEnabled)
        , Tactic(params.Common.Event->Tactic)
        , ReduceInterpileTraffic(params.Common.Event->ReduceInterpileTraffic)
        , Stats(std::move(params.Stats))
        , AccelerationParams(params.AccelerationParams)
        , IncarnationRecords(Info->GetTotalVDisksNum())
        , ExpiredVDiskSet(&Info->GetTopology())
        , LongRequestThreshold(params.LongRequestThreshold)
        , MaxTimeout(params.MaxTimeout)
    {
        if (params.Common.Event->Orbit.HasShuttles()) {
            RootCauseTrack.IsOn = true;
        }

        RequestBytes = 0;
        for (auto &item: PutImpl.Blobs) {
            ReportBytes(item.Buffer.capacity());
            RequestBytes += item.BufferSize;
        }
        ReportBytes(sizeof(*this));
        RequestHandleClass = HandleClassToHandleClass(HandleClass);
        MaxSaneRequests = Info->Type.TotalPartCount() * (1ull + Info->Type.Handoff()) * 2;
        TrackRecoveryEpochs = true;
    }

    TBlobStorageGroupPutRequest(TBlobStorageGroupMultiPutParameters& params)
        : TBlobStorageGroupRequestActor(params)
        , PutImpl(Info, GroupQueues, params.Events, Mon, params.HandleClass, params.Tactic,
                params.Mirror3dcPutOptions, params.AccelerationParams,
                params.Common.EnableChecksumCalcAndValidationOnDsProxy)
        , WaitingVDiskResponseCount(Info->GetTotalVDisksNum())
        , IsManyPuts(true)
        , HandleClass(params.HandleClass)
        , ReportedBytes(0)
        , TimeStatsEnabled(params.TimeStatsEnabled)
        , Tactic(params.Tactic)
        , ReduceInterpileTraffic(params.ReduceInterpileTraffic)
        , Stats(std::move(params.Stats))
        , AccelerationParams(params.AccelerationParams)
        , IncarnationRecords(Info->GetTotalVDisksNum())
        , ExpiredVDiskSet(&Info->GetTopology())
        , LongRequestThreshold(params.LongRequestThreshold)
        , MaxTimeout(params.MaxTimeout)
    {
        Y_DEBUG_ABORT_UNLESS(params.Events.size() <= MaxBatchedPutRequests);
        for (auto &ev : params.Events) {
            auto& msg = *ev->Get();
            if (msg.Orbit.HasShuttles()) {
                RootCauseTrack.IsOn = true;
            }
        }

        RequestBytes = 0;
        for (auto &item: PutImpl.Blobs) {
            ReportBytes(item.Buffer.capacity());
            RequestBytes += item.BufferSize;
        }
        ReportBytes(sizeof(*this));
        RequestHandleClass = HandleClassToHandleClass(HandleClass);
        MaxSaneRequests = Info->Type.TotalPartCount() * (1ull + Info->Type.Handoff()) * 2;
        TrackRecoveryEpochs = true;
    }

    void ReportBytes(i64 bytes) {
        *Mon->ActivePutCapacity += bytes;
        ReportedBytes += bytes;
    }

    void Bootstrap() override {
        DSP_LOG_INFO_S("BPP13", "bootstrap"
            << " ActorId# " << SelfId()
            << " Group# " << Info->GroupID
            << " BlobCount# " << PutImpl.Blobs.size()
            << " BlobIDs# " << BlobIdSequenceToString()
            << " HandleClass# " << NKikimrBlobStorage::EPutHandleClass_Name(HandleClass)
            << " Tactic# " << TEvBlobStorage::TEvPut::TacticName(Tactic)
            << " RestartCounter# " << RestartCounter
            << " ReduceInterpileTraffic# " << ReduceInterpileTraffic);

        Become(&TBlobStorageGroupPutRequest::StateWait);

        if (Info->GetEncryptionMode() == TBlobStorageGroupInfo::EEM_NONE) {
            BlobsEncrypted = PutImpl.Blobs.size();
        }

        TInstant now = TActivationContext::Now();

        for (size_t blobIdx = 0; blobIdx < PutImpl.Blobs.size(); ++blobIdx) {
            TInstant deadline = std::min(now + MaxTimeout, PutImpl.Blobs[blobIdx].Deadline);
            PutDeadlineMasks[deadline].set(blobIdx);
            LWTRACK(DSProxyPutBootstrapStart, PutImpl.Blobs[blobIdx].Orbit);
        }

        auto getTotalSize = [&]() {
            ui64 totalSize = 0;
            for (auto& blob : PutImpl.Blobs) {
                totalSize += blob.BufferSize;
            }
            return totalSize;
        };
        LWTRACK(
            DSProxyPutRequest, Orbit,
            Info->GroupID.GetRawId(),
            DeviceTypeStr(Info->GetDeviceType(), true),
            NKikimrBlobStorage::EPutHandleClass_Name(HandleClass),
            TEvBlobStorage::TEvPut::TacticName(Tactic),
            PutImpl.Blobs.size(),
            getTotalSize()
        );

        ScheduleNextWakeup(TInstant::Zero());
        StartPut();
    }

    void StartPut() {
        if (!ReduceInterpileTraffic) {
            PartSets.resize(PutImpl.Blobs.size());
            for (auto& partSet : PartSets) {
                partSet.resize(Info->Type.TotalPartCount());
            }
        }
        ResumeBootstrap();
        CheckRequests(TEvents::TSystem::Bootstrap);
    }

    void InterpileBootstrap() {
        std::deque<ui32> options;

        size_t orderNumber = 0;
        for (auto *vdisk : GroupQueues->DisksByOrderNumber) {
            const ui32 nodeId = Info->GetActorId(orderNumber).NodeId();
            Y_DEBUG_ABORT_UNLESS(nodeId != SelfId().NodeId());

            bool isConnected = false;
            vdisk->Queues.ForEachQueue([&](auto& queue) {
                isConnected |= queue.IsConnected.load(std::memory_order_acquire);
            });
            if (isConnected) {
                options.push_back(nodeId);
            }
            ++orderNumber;
        }

        std::random_shuffle(options.begin(), options.end());
        InterpileOptions = std::move(options);
        TryInterpileOption();
    }

    void TryInterpileOption() {
        if (InterpileOptions.empty()) {
            // fall back to ordinary algorithm
            ReduceInterpileTraffic = false;
            return StartPut(); // keep the original deadlines and timer when falling back
        }

        const ui32 nodeId = InterpileOptions.front();
        InterpileOptions.pop_front();

        auto ev = std::make_unique<TEvInterpilePut>();
        PutImpl.FillInterpilePut(*ev);
        Send(MakeBlobStorageNodeWardenID(nodeId), ev.release(), IEventHandle::FlagSubscribeOnSession);
        NodeSubscriptions.try_emplace(nodeId);
    }

    void Handle(TEvInterconnect::TEvNodeConnected::TPtr ev) {
        NodeSubscriptions[ev->Get()->NodeId] = ev->Sender;
    }

    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr ev) {
        NodeSubscriptions.erase(ev->Get()->NodeId);
        if (ReduceInterpileTraffic) {
            TryInterpileOption();
        }
    }

    void Handle(TEvInterpilePutResult::TPtr ev) {
        for (const auto& item : ev->Get()->Record.GetItems()) {
            AccountRacingGeneration(item.GetRacingGeneration());
        }
        TPutImpl::TPutResultVec putResults;
        PutImpl.ProcessInterpilePutResult(*ev->Get(), LogCtx, putResults);
        if (!ReplyAndDieWithLastResponse(putResults)) {
            ErrorReason = "unexpected behaviour in ProcessInterpilePutResult";
            Y_DEBUG_ABORT_S(ErrorReason);
            ReplyAndDie(NKikimrProto::ERROR);
        }
    }

    void EncryptNextChunk() {
        auto& blob = PutImpl.Blobs[BlobsEncrypted];
        if (blob.AlreadyEncrypted || blob.Buffer.empty()) {
            blob.AlreadyEncrypted = true;
            ++BlobsEncrypted;
            Y_ABORT_UNLESS(CurrentEncryptionOffset == 0);
            return;
        }

        const ui32 size = Min<ui32>(blob.Buffer.size() - CurrentEncryptionOffset, MaxBytesToEncryptAtOnce);
        EncryptInplace(blob.Buffer, CurrentEncryptionOffset, size, blob.BlobId, *Info);
        CurrentEncryptionOffset += size;
        if (CurrentEncryptionOffset == blob.Buffer.size()) {
            blob.AlreadyEncrypted = true;
            ++BlobsEncrypted;
            CurrentEncryptionOffset = 0;
        }
    }

    bool EncryptQuantum() {
        const ui64 endTime = GetCycleCountFast() + DurationToCycles(MaxQuantumDuration);
        bool firstIteration = true;
        while (BlobsEncrypted < PutImpl.Blobs.size()) {
            if (!firstIteration && endTime <= GetCycleCountFast()) {
                return false;
            }
            firstIteration = false;
            EncryptNextChunk();
        }
        return true;
    }

    bool EncodeQuantum() {
        const ui64 endTime = GetCycleCountFast() + DurationToCycles(MaxQuantumDuration);
        bool firstIteration = true;
        IRcBufAllocator* const allocator = TlsActivationContext->ActorSystem()->GetRcBufAllocator();
        while (Min(BlobsEncrypted, BlobsSplit) < PutImpl.Blobs.size()) {
            if (!firstIteration && endTime <= GetCycleCountFast()) {
                return false;
            }
            firstIteration = false;

            if (BlobsEncrypted <= BlobsSplit) { // first we encrypt the blob (if encryption is enabled)
                EncryptNextChunk();
            } else { // BlobsSplit < BlobsEncrypted -- then we split it
                auto& blob = PutImpl.Blobs[BlobsSplit];
                const auto crcMode = static_cast<TErasureType::ECrcMode>(blob.BlobId.CrcMode());
                if (ErasureSplit(crcMode, Info->Type, blob.Buffer, PartSets[BlobsSplit],
                        &ErasureSplitContext, allocator)) {
                    ++BlobsSplit;
                    ErasureSplitContext = TErasureSplitContext::Init(MaxBytesToSplitAtOnce);
                }
            }
        }

        return true;
    }

    void HandleWakeup() {
        DSP_LOG_WARN_S("BPP14", "Wakeup "
            << " ActorId# " << SelfId()
            << " Group# " << Info->GroupID
            << " BlobIDs# " << BlobIdSequenceToString()
            << " Not answered in "
            << (TActivationContext::Monotonic() - RequestStartTime) << " seconds");

        if (CancelIfIrrelevant()) {
            return;
        }

        const TInstant now = TActivationContext::Now();
        while (!PutDeadlineMasks.empty()) {
            auto [deadline, mask] = *PutDeadlineMasks.begin();
            if (deadline <= now) {
                DeadlineMask |= mask;
                PutDeadlineMasks.erase(PutDeadlineMasks.begin());
            } else {
                break;
            }
        }

        TPutImpl::TPutResultVec putResults;
        for (size_t blobIdx = 0; blobIdx < PutImpl.Blobs.size(); ++blobIdx) {
            if (!PutImpl.Blobs[blobIdx].Replied && DeadlineMask[blobIdx]) {
                TStringStream str;
                str << "Deadline timer hit";
                str << " GroupId# " << Info->GroupID;
                str << " BlobId# " << PutImpl.Blobs[blobIdx].BlobId.ToString();
                str << " Deadline# " << PutImpl.Blobs[blobIdx].Deadline.ToString();
                str << " RequestStartTime# " << RequestStartTime;
                PutImpl.PrepareOneReply(NKikimrProto::DEADLINE, blobIdx, LogCtx, str.Str(), putResults);
            }
        }
        if (!ReplyAndDieWithLastResponse(putResults)) {
            ScheduleNextWakeup(now);
        }
    }

    void UpdatePengingVDiskResponseCount(const TDeque<TPutImpl::TPutEvent>& putEvents) {
        for (auto& event : putEvents) {
            std::visit([&](auto& event) {
                ui64 causeIdx = RootCauseTrack.RegisterCause();
                if (!event->Record.HasCookie() && RootCauseTrack.IsOn) {
                    event->Record.SetCookie(causeIdx);
                }
                const ui32 orderNumber = Info->GetOrderNumber(VDiskIDFromVDiskID(event->Record.GetVDiskID()));
                Y_ABORT_UNLESS(orderNumber < WaitingVDiskResponseCount.size());
                WaitingVDiskCount += !WaitingVDiskResponseCount[orderNumber]++;
            }, event);
        }
    }

    void ResumeBootstrap() {
        const bool done = ReduceInterpileTraffic ? EncryptQuantum() : EncodeQuantum();
        if (!done) {
            TActivationContext::Send(IEventHandle::Create(TEvBlobStorage::EvResume, 0, SelfId(), {}, nullptr, 0));
        } else if (ReduceInterpileTraffic) {
            InterpileBootstrap();
        } else {
            PutImpl.GenerateInitialRequests(LogCtx, PartSets);
            Action();
            BootstrapInProgress = false;
        }
        SanityCheck();
    }

    void CheckRequests(ui32 type) {
        auto dumpIncarnationRecords = [&] {
            TStringStream s;
            s << '{';
            for (ui32 i = 0; i < IncarnationRecords.size(); ++i) {
                if (i) {
                    s << ' ';
                }
                s << i;
                auto& r = IncarnationRecords[i];
                s << '{' << r.IncarnationGuid
                    << ' ' << (r.ExpirationTimestamp != TMonotonic::Max() ? TStringBuilder() << r.ExpirationTimestamp : "-"_sb)
                    << ' ' << (r.StatusIssueTimestamp != TMonotonic::Zero() ? TStringBuilder() << r.StatusIssueTimestamp : "-"_sb)
                    << '}';
            }
            s << '}';
            return s.Str();
        };
        const TMonotonic now = TActivationContext::Monotonic();
        Y_VERIFY_S(ResponsesSent == PutImpl.Blobs.size()
            || BootstrapInProgress
            || RequestsSent > ResponsesReceived
            || StatusMsgsSent > StatusResultMsgsReceived,
            "query stuck"
            << " Type# 0x" << Sprintf("%08" PRIx32, type)
            << " ResponsesSent# " << ResponsesSent
            << " Blobs.size# " << PutImpl.Blobs.size()
            << " BootstrapInProgress# " << BootstrapInProgress
            << " RequestsSent# " << RequestsSent
            << " ResponsesReceived# " << ResponsesReceived
            << " StatusMsgsSent# " << StatusMsgsSent
            << " StatusResultMsgsReceived# " << StatusResultMsgsReceived
            << " Now# " << now
            << " Passed# " << (now - RequestStartTime)
            << " ExpiredVDiskSet# " << ExpiredVDiskSet.ToString()
            << " IncarnationRecords# " << dumpIncarnationRecords()
            << " State# " << PutImpl.DumpFullState());
    }

    void ScheduleNextWakeup(TInstant lastWakeup) {
        TInstant now = TActivationContext::Now();
        TInstant deadline = lastWakeup + DsMinimumDelayBetweenPutWakeups;

        // find first deadline after now
        for (auto it = PutDeadlineMasks.begin(); it != PutDeadlineMasks.end(); ++it) {
            deadline = std::max(deadline, it->first);
            if (it->first > now) {
                break;
            }
        }

        if (deadline != TInstant::Max()) {
            Schedule(std::min(now + DsMaximumDelayBetweenPutWakeups, deadline), NActors::NewEvent<TKikimrEvents::TEvWakeup>());
        }
    }

    STATEFN(StateWait) {
        if (ProcessEvent(ev, true)) {
            return;
        }
        const ui32 type = ev->GetTypeRewrite();
        switch (type) {
            hFunc(TEvBlobStorage::TEvVStatusResult, Handle);
            hFunc(TEvBlobStorage::TEvVPutResult, Handle);
            hFunc(TEvBlobStorage::TEvVMultiPutResult, Handle);
            hFunc(TEvAccelerate, Handle);
            cFunc(TEvBlobStorage::EvResume, ResumeBootstrap);
            cFunc(TEvents::TSystem::Wakeup, HandleWakeup);
            hFunc(TEvInterconnect::TEvNodeConnected, Handle);
            hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
            hFunc(TEvInterpilePutResult, Handle);

            default:
                Y_DEBUG_ABORT("unexpected event Type# 0x%08" PRIx32, type);
        }
        if (!Done) {
            IssueStatusForExpiredDisks();
        }
        CheckRequests(type);
    }
};

IActor* CreateBlobStorageGroupPutRequest(TBlobStorageGroupPutParameters params) {
    return new TBlobStorageGroupPutRequest(params);
}

IActor* CreateBlobStorageGroupPutRequest(TBlobStorageGroupMultiPutParameters params) {
    return new TBlobStorageGroupPutRequest(params);
}

}//NKikimr
