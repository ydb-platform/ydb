#include "dsproxy.h"
#include "dsproxy_mon.h"
#include "root_cause.h"
#include <ydb/core/blobstorage/base/vdisk_sync_common.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy_request_reporting.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/lwtrace_probes/blobstorage_probes.h>
#include <ydb/library/actors/retro_tracing/collector/retro_collector.h>
#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <library/cpp/digest/crc32c/crc32c.h>
#include <util/generic/set.h>
#include <util/system/datetime.h>
#include "dsproxy_get_impl.h"

#include <ydb/library/actors/core/event_bundle.h>

namespace NKikimr {

LWTRACE_USING(BLOBSTORAGE_PROVIDER);

struct TEvAccelerateGet : TEventLocal<TEvAccelerateGet, TEvBlobStorage::EvAccelerateGet> {
    ui64 CauseIdx;
    TEvAccelerateGet(ui64 causeIdx)
        : CauseIdx(causeIdx)
    {}
};

struct TEvAcceleratePut : public TEventLocal<TEvAcceleratePut, TEvBlobStorage::EvAcceleratePut> {
    ui64 CauseIdx;
    TEvAcceleratePut(ui64 causeIdx)
        : CauseIdx(causeIdx)
    {}
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// GET request
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

class TBlobStorageGroupGetRequest : public TBlobStorageGroupRequestActor {
    TGetImpl GetImpl;
    std::shared_ptr<NRepl::TProxyStat> ReplicationStat;
    TRootCause RootCauseTrack;
    NLWTrace::TOrbit Orbit;
    const TInstant Deadline;
    TMonotonic StartTimePut;
    ui32 RequestsSent = 0;
    ui32 ResponsesReceived = 0;
    ui32 GroupSize;
    i64 ReportedBytes;
    ui32 MaxSaneRequests = 0;
    bool IsPutStarted = false;

    struct TDiskCounters {
        ui32 Sent = 0;
        ui32 Received = 0;
    };

    TStackVec<TDiskCounters, TypicalDisksInGroup> DiskCounters;

    ui32 GetsAccelerated = 0;
    const bool StickyGetAcceleration;
    ui32 StickySlowDisksMask = 0; // disks that caused the acceleration and have not answered since then
    TMonotonic LastGetAcceleration;
    TSchedulerCookieHolder GetAccelerationCookie;
    ui32 PutsAccelerated = 0;
    bool IsPutAccelerateScheduled = false;

    TAccelerationParams AccelerationParams;
    TDuration LongRequestThreshold;

    ui32 StatusMsgsSent = 0;
    ui32 StatusResultMsgsReceived = 0;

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
    std::vector<TIncarnationRecord> IncarnationRecords; // empty unless the blobs have to be restored

    // A VDisk may lose its data and get back to work within the same group generation. Its replies can be relied on for
    // VDiskCooldownTimeoutOnProxy since the request was sent (this is the timestamp passed here), then it has to confirm that
    // the incarnation is still the same, as TEvPut does.
    void HandleIncarnation(TMonotonic timestamp, ui32 orderNumber, ui64 incarnationGuid, ui32 confirmedMismatches) {
        if (IncarnationRecords.empty()) {
            return;
        }

        Y_ABORT_UNLESS(orderNumber < IncarnationRecords.size());
        auto& record = IncarnationRecords[orderNumber];

        if (record.ExpirationTimestamp == TMonotonic::Max()) { // empty record
            record.ExpirationTimestamp = TMonotonic::Zero();
        } else if (record.IncarnationGuid != incarnationGuid) {
            GetImpl.InvalidatePartStates(orderNumber, TBlobState::ESituation::Lost);
            ++*Mon->NodeMon->IncarnationChanges;
            record.ConfirmedMismatches = 0;
        }

        record.IncarnationGuid = incarnationGuid;
        record.ExpirationTimestamp = Max(timestamp + VDiskCooldownTimeoutOnProxy, record.ExpirationTimestamp);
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
        GetImpl.SetExpiredVDiskSet(expired);
    }

    void IssueStatusForExpiredDisks() {
        const TMonotonic now = TActivationContext::Monotonic();
        for (ui32 i = 0; i < IncarnationRecords.size(); ++i) {
            auto& record = IncarnationRecords[i];
            if (now + TDuration::Seconds(5) < record.ExpirationTimestamp && record.IsConfirmed(NumRecoveryEpochMismatches)) {
                continue; // not expired yet
            }
            if (record.StatusIssueTimestamp != TMonotonic::Zero()) {
                continue; // TEvVStatus is already in flight
            }

            const TVDiskID vdiskId = Info->GetVDiskId(i);
            DSP_LOG_INFO_S("BPG74", "sending TEvVStatus VDiskId# " << vdiskId);
            SendToQueue(std::make_unique<TEvBlobStorage::TEvVStatus>(vdiskId), i);
            ++StatusMsgsSent;
            record.StatusIssueTimestamp = now;
            record.StatusIssueMismatches = NumRecoveryEpochMismatches;

            ++*Mon->NodeMon->PutStatusQueries;
        }
    }

    void Handle(TEvBlobStorage::TEvVStatusResult::TPtr &ev) {
        DSP_LOG_INFO_S("BPG75", "received TEvVStatusResult " << ev->Get()->ToString());

        ProcessReplyFromQueue(ev->Get());
        ++StatusResultMsgsReceived;

        const auto& record = ev->Get()->Record;
        Y_ABORT_UNLESS(ev->Cookie < IncarnationRecords.size());
        const ui32 orderNumber = static_cast<ui32>(ev->Cookie);
        auto& incarnationRecord = IncarnationRecords[orderNumber];
        const TMonotonic issue = std::exchange(incarnationRecord.StatusIssueTimestamp, TMonotonic::Zero());
        Y_ABORT_UNLESS(issue != TMonotonic::Zero());

        if (record.HasIncarnationGuid()) {
            HandleIncarnation(issue, orderNumber, record.GetIncarnationGuid(), incarnationRecord.StatusIssueMismatches);
        } else if (record.GetStatus() != NKikimrProto::OK) { // the VDisk can't confirm its parts, but it may still have them
            incarnationRecord = {};
            GetImpl.InvalidatePartStates(orderNumber, TBlobState::ESituation::Error);
            ++*Mon->NodeMon->IncarnationChanges;
        }
        UpdateExpiredVDiskSet();

        TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> vGets;
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> vPuts;
        TAutoPtr<TEvBlobStorage::TEvGetResult> getResult;
        GetImpl.Step(LogCtx, vGets, vPuts, getResult);
        SendVGetsAndVPuts(vGets, vPuts);
        if (getResult) {
            SendReplyAndDie(getResult);
            return;
        }

        IssueStatusForExpiredDisks();
        CheckRequestsInFlight();

        if (IsPutStarted) {
            TrySchedulePutAcceleration();
        }
        SanityCheck(); // May Die
    }

    void CheckRequestsInFlight() {
        Y_ABORT_UNLESS(RequestsSent > ResponsesReceived || StatusMsgsSent > StatusResultMsgsReceived,
            "RequestsSent# %" PRIu32 " ResponsesReceived# %" PRIu32 " StatusMsgsSent# %" PRIu32
            " StatusResultMsgsReceived# %" PRIu32 " GetImpl.DumpFullState# %s", RequestsSent, ResponsesReceived,
            StatusMsgsSent, StatusResultMsgsReceived, GetImpl.DumpFullState().c_str());
    }

    void Handle(TEvAccelerateGet::TPtr &ev) {
        GetAccelerationCookie.Detach();
        RootCauseTrack.OnAccelerate(ev->Get()->CauseIdx);
        AccelerateGet();
    }

    void Handle(TEvAcceleratePut::TPtr &ev) {
        IsPutAccelerateScheduled = false;
        RootCauseTrack.OnAccelerate(ev->Get()->CauseIdx);
        AcceleratePut();
    }

    void AccelerateGet() {
        if (!StickyGetAcceleration && GetsAccelerated == 2) {
            return;
        }
        GetsAccelerated++;

        GetImpl.History.AddAcceleration(false);
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> vGets;
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> vPuts;
        const ui32 slowDisksMask = GetUnresponsiveDisksMask();
        GetImpl.AccelerateGet(LogCtx, slowDisksMask, vGets, vPuts);
        *Mon->NodeMon->AccelerateEvVPutCount += vPuts.size();
        *Mon->NodeMon->AccelerateEvVGetCount += vGets.size();
        const bool progress = !vGets.empty() || !vPuts.empty();
        SendVGetsAndVPuts(vGets, vPuts);
        if (StickyGetAcceleration) {
            StickySlowDisksMask = slowDisksMask;
            LastGetAcceleration = TActivationContext::Monotonic();
            if (!progress) {
                return; // nothing else to read around these disks until some reply changes the picture
            }
        }
        TryScheduleGetAcceleration();
    }

    void AcceleratePut() {
        if (PutsAccelerated == 2) {
            return;
        }
        PutsAccelerated++;

        GetImpl.History.AddAcceleration(true);
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> vGets;
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> vPuts;
        GetImpl.AcceleratePut(LogCtx, GetUnresponsiveDisksMask(), vGets, vPuts);
        *Mon->NodeMon->AccelerateEvVPutCount += vPuts.size();
        *Mon->NodeMon->AccelerateEvVGetCount += vGets.size();
        SendVGetsAndVPuts(vGets, vPuts);
        TrySchedulePutAcceleration();
    }

    void SendVGetsAndVPuts(TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> &vGets,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> &vPuts) {
        ReportBytes(GetImpl.GrabBytesToReport());
        RequestsSent += vGets.size() + vPuts.size();
        for (const auto& vPut : vPuts) {
            CountPut(vPut->GetBufferBytes());
        }
        if (vPuts.size()) {
            if (!IsPutStarted) {
                IsPutStarted = true;
                StartTimePut = TActivationContext::Monotonic();
            }
        }
        for (size_t i = 0; i < vGets.size(); ++i) {
            if (RootCauseTrack.IsOn) {
                vGets[i]->Record.SetCookie(RootCauseTrack.RegisterCause());
            }
            Y_ABORT_UNLESS(vGets[i]->Record.HasVDiskID());
            TVDiskID vDiskId = VDiskIDFromVDiskID(vGets[i]->Record.GetVDiskID());
            const TVDiskIdShort shortId(vDiskId);
            ui32 orderNumber = Info->GetOrderNumber(shortId);
            if (DiskCounters.size() <= orderNumber) {
                DiskCounters.resize(orderNumber + 1);
            }
            DiskCounters[orderNumber].Sent++;

            LWTRACK(
                DSProxyVGetSent, Orbit,
                vDiskId.ToStringWOGeneration(),
                orderNumber,
                vGets.size()
            );
        }
        for (size_t i = 0; i < vPuts.size(); ++i) {
            if (RootCauseTrack.IsOn) {
                vPuts[i]->Record.SetCookie(RootCauseTrack.RegisterCause());
            }
            Y_ABORT_UNLESS(vPuts[i]->Record.HasVDiskID());
            TVDiskID vDiskId = VDiskIDFromVDiskID(vPuts[i]->Record.GetVDiskID());
            const TVDiskIdShort shortId(vDiskId);
            ui32 orderNumber = Info->GetOrderNumber(shortId);
            if (DiskCounters.size() <= orderNumber) {
                DiskCounters.resize(orderNumber + 1);
            }
            DiskCounters[orderNumber].Sent++;

            LWTRACK(
                DSProxyVPutSent, Orbit,
                vPuts[i]->Type(),
                vDiskId.ToStringWOGeneration(),
                Info->GetFailDomainOrderNumber(vDiskId),
                1,
                vPuts[i]->GetBufferBytes(),
                true
            );
        }
        auto cookie = GetImpl.History.AddAllWaiting(TActivationContext::Monotonic(), NumRecoveryEpochMismatches);
        for (auto& ev : vGets) {
            SendToQueue(std::move(ev), cookie++, false, GetImpl.ReplicationQueues.get());
        }
        for (auto& ev : vPuts) {
            SendToQueue(std::move(ev), cookie++);
        }
    }

    ui32 CountDisksWithActiveRequests() {
        ui32 activeCount = 0;
        for (size_t i = 0; i < DiskCounters.size(); ++i) {
            if (DiskCounters[i].Sent != DiskCounters[i].Received) {
                ++activeCount;
            }
        }
        return activeCount;
    }

    ui32 GetUnresponsiveDisksMask() {
        i32 unresponsiveDisksMask = 0;
        for (size_t i = 0; i < DiskCounters.size(); ++i) {
            if (DiskCounters[i].Sent != DiskCounters[i].Received) {
                unresponsiveDisksMask |= 1 << i;
            }
        }
        return unresponsiveDisksMask;
    }

    void Handle(TEvBlobStorage::TEvVGetResult::TPtr &ev) {
        ProcessReplyFromQueue(ev->Get());

        const ui64 cyclesPerUs = NHPTimer::GetCyclesPerSecond() / 1000000;
        ev->Get()->Record.MutableTimestamps()->SetReceivedByDSProxyUs(GetCycleCountFast() / cyclesPerUs);
        const NKikimrBlobStorage::TEvVGetResult &record = ev->Get()->Record;
        const auto* request = GetImpl.History.TakeRequest<THistory::TVGetEntry>(
            VDiskIDFromVDiskID(record.GetVDiskID()), ev->Cookie);
        if (!request) {
            ErrorReason = "Unexpected TEvVGetResult";
            return ReplyAndDie(NKikimrProto::ERROR);
        }

        ui64 totalSize = 0;
        ui64 tabletId = 0;
        ui32 channel = 0;
        for (ui32 i = 0; i < record.ResultSize(); ++i) {
            const NKikimrBlobStorage::TQueryResult &queryResult = record.GetResult(i);
            if (record.GetStatus() == NKikimrProto::OK) {
                totalSize += ev->Get()->GetBlobSize(queryResult);
            }
            const TLogoBlobID blob = LogoBlobIDFromLogoBlobID(queryResult.GetBlobID());
            tabletId = blob.TabletID();
            channel = blob.Channel();
        }
        ++GeneratedSubrequests;
        GeneratedSubrequestBytes += totalSize;

        Y_ABORT_UNLESS(record.HasVDiskID());
        const TVDiskID vdisk = VDiskIDFromVDiskID(record.GetVDiskID());
        const TVDiskIdShort shortId(vdisk);
        ui32 orderNumber = GetImpl.GetOrderNumber(shortId);

        LWTRACK(DSProxyVDiskRequestDuration, Orbit, TEvBlobStorage::EvVGet, totalSize, tabletId, vdisk.GroupID.GetRawId(), channel,
                Info->GetFailDomainOrderNumber(shortId),
                GetStartTime(record.GetTimestamps()),
                GetTotalTimeMs(record.GetTimestamps()),
                GetVDiskTimeMs(record.GetTimestamps()),
                GetTotalTimeMs(record.GetTimestamps()) - GetVDiskTimeMs(record.GetTimestamps()),
                NKikimrBlobStorage::EGetHandleClass_Name(GetImpl.GetHandleClass()),
                NKikimrProto::EReplyStatus_Name(record.GetStatus()));
        if (RootCauseTrack.IsOn && record.HasCookie()) {
            RootCauseTrack.OnReply(record.GetCookie(),
                    GetTotalTimeMs(record.GetTimestamps()) - GetVDiskTimeMs(record.GetTimestamps()),
                    GetVDiskTimeMs(record.GetTimestamps()));
        }

        if (DiskCounters.size() <= orderNumber) {
            DiskCounters.resize(orderNumber + 1);
        }
        DiskCounters[orderNumber].Received++;

        if (GetImpl.ReplicationQueues && CancelIfIrrelevant()) {
            return;
        }

        TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> vGets;
        TAutoPtr<TEvBlobStorage::TEvGetResult> getResult;
        ResponsesReceived++;
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> vPuts;
        if (record.HasIncarnationGuid()) {
            HandleIncarnation(request->SendTimestamp, orderNumber, record.GetIncarnationGuid(),
                request->NumRecoveryEpochMismatches);
        }
        UpdateExpiredVDiskSet();
        if (StickySlowDisksMask) {
            StickySlowDisksMask &= GetUnresponsiveDisksMask();
            GetImpl.SetStickySlowDisks(StickySlowDisksMask);
        }
        GetImpl.OnVGetResult(LogCtx, *ev->Get(), vGets, vPuts, getResult, request);
        SendVGetsAndVPuts(vGets, vPuts);

        if (getResult) {
            SendReplyAndDie(getResult);
            return;
        }
        IssueStatusForExpiredDisks();
        CheckRequestsInFlight();

        TryScheduleGetAcceleration();
        if (IsPutStarted) {
            TrySchedulePutAcceleration();
        }
        SanityCheck(); // May Die
    }

    void SanityCheck() {
        if (RequestsSent <= MaxSaneRequests) {
            return;
        }
        TStringStream err;
        err << "Group# " << Info->GroupID
            << " sent over MaxSaneRequests# " << MaxSaneRequests
            << " requests, internal state# " << GetImpl.DumpFullState();
        ErrorReason = err.Str();
        DSP_LOG_CRIT_S("BPG70", ErrorReason);
        ReplyAndDie(NKikimrProto::ERROR);
    }

    TLogoBlobID GetFirstBlobId(TEvBlobStorage::TEvVPutResult::TPtr &ev) {
        return LogoBlobIDFromLogoBlobID(ev->Get()->Record.GetBlobID());
    }

    ui64 SumBlobSize(TEvBlobStorage::TEvVPutResult::TPtr &ev) {
        return GetFirstBlobId(ev).BlobSize();
    }

    void Handle(TEvBlobStorage::TEvVPutResult::TPtr &ev) {
        ProcessReplyFromQueue(ev->Get());
        HandleVPutResult(ev);
    }

    void HandleVPutResult(TEvBlobStorage::TEvVPutResult::TPtr &ev) {
        const auto* request = GetImpl.History.TakeRequest<THistory::TVPutEntry>(
            VDiskIDFromVDiskID(ev->Get()->Record.GetVDiskID()), ev->Cookie);
        if (!request) {
            ErrorReason = "Unexpected TEvVPutResult";
            return ReplyAndDie(NKikimrProto::ERROR);
        }
        const ui64 cyclesPerUs = NHPTimer::GetCyclesPerSecond() / 1000000;
        ev->Get()->Record.MutableTimestamps()->SetReceivedByDSProxyUs(GetCycleCountFast() / cyclesPerUs);
        const auto &record = ev->Get()->Record;
        const TVDiskID vDiskId = VDiskIDFromVDiskID(record.GetVDiskID());
        TVDiskIdShort shortId(vDiskId);
        ui32 orderNumber = GetImpl.GetOrderNumber(shortId);
        const NKikimrProto::EReplyStatus status = record.GetStatus();
        NActors::NLog::EPriority priority = PriorityForStatusInbound(status);
        DSP_LOG_LOG_S(priority, "BPG30", "Handle VPuEventResult"
            << " status# " << NKikimrProto::EReplyStatus_Name(status).data()
            << " node# " << GetVDiskActorId(shortId).NodeId());

        const TLogoBlobID blob = GetFirstBlobId(ev);
        ui64 sumBlobSize = SumBlobSize(ev);
        LWTRACK(DSProxyVDiskRequestDuration, Orbit, TEvBlobStorage::EvVPut, sumBlobSize, blob.TabletID(),
                Info->GroupID.GetRawId(), blob.Channel(), Info->GetFailDomainOrderNumber(shortId),
                GetStartTime(record.GetTimestamps()),
                GetTotalTimeMs(record.GetTimestamps()),
                GetVDiskTimeMs(record.GetTimestamps()),
                GetTotalTimeMs(record.GetTimestamps()) - GetVDiskTimeMs(record.GetTimestamps()),
                NKikimrBlobStorage::EPutHandleClass_Name(GetImpl.GetPutHandleClass()),
                NKikimrProto::EReplyStatus_Name(status));

        if (RootCauseTrack.IsOn && record.HasCookie()) {
            RootCauseTrack.OnReply(record.GetCookie(),
                    GetTotalTimeMs(record.GetTimestamps()) - GetVDiskTimeMs(record.GetTimestamps()),
                    GetVDiskTimeMs(record.GetTimestamps()));
        }

        if (DiskCounters.size() <= orderNumber) {
            DiskCounters.resize(orderNumber + 1);
        }
        DiskCounters[orderNumber].Received++;

        TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> vGets;
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> vPuts;
        TAutoPtr<TEvBlobStorage::TEvGetResult> getResult;
        ResponsesReceived++;

        if (record.HasIncarnationGuid()) {
            HandleIncarnation(request->SendTimestamp, orderNumber, record.GetIncarnationGuid(),
                request->NumRecoveryEpochMismatches);
        }
        UpdateExpiredVDiskSet();
        GetImpl.OnVPutResult(LogCtx, *ev->Get(), vGets, vPuts, getResult, request);
        SendVGetsAndVPuts(vGets, vPuts);
        if (getResult) {
            SendReplyAndDie(getResult);
            return;
        }

        IssueStatusForExpiredDisks();
        CheckRequestsInFlight();

        TrySchedulePutAcceleration();
        SanityCheck(); // May Die
    }

    void TryScheduleGetAcceleration() {
        // Sticky acceleration needs no attempt limit: every part is requested from a disk only once. The first attempts are
        // made at the same time as without it, and each of the further ones is made only after the disks have been given the
        // predicted time to answer the previous one.
        if (!GetAccelerationCookie.Get()
                && (StickyGetAcceleration || GetsAccelerated < AccelerationParams.MaxNumOfSlowDisks)) {
            // Count VDisks with requests in flight, if there are <= the maximum number of slow VDisks, Accelerate
            if (CountDisksWithActiveRequests() <= AccelerationParams.MaxNumOfSlowDisks) {
                ui64 timeToAccelerateUs = GetImpl.GetTimeToAccelerateGetNs(LogCtx) / 1000;
                TDuration timeToAccelerate = TDuration::MicroSeconds(timeToAccelerateUs);
                TMonotonic now = TActivationContext::Monotonic();
                const bool extraAttempt = GetsAccelerated >= AccelerationParams.MaxNumOfSlowDisks;
                TMonotonic nextAcceleration = (extraAttempt ? LastGetAcceleration : RequestStartTime) + timeToAccelerate;
                LWTRACK(DSProxyScheduleAccelerate, Orbit, nextAcceleration > now ? (nextAcceleration - now).MicroSeconds() / 1000.0 : 0.0, "Get");
                if (nextAcceleration > now) {
                    ui64 causeIdx = RootCauseTrack.RegisterAccelerate("Get");
                    auto timer = MakeBundledWithCookie<TEvAccelerateGet>({.Recipient = SelfId()}, causeIdx);
                    TActivationContext::Schedule(nextAcceleration - now, std::move(timer.Event),
                        timer.SchedulerCookie.Release());
                    GetAccelerationCookie.Reset(timer.OwnerCookie.Release());
                } else {
                    AccelerateGet();
                }
            }
        }
    }

    void TrySchedulePutAcceleration() {
        if (!IsPutAccelerateScheduled && PutsAccelerated < AccelerationParams.MaxNumOfSlowDisks) {
            // Count VDisks with requests in flight, if there are <= the maximum number of slow VDisks, Accelerate
            if (CountDisksWithActiveRequests() <= AccelerationParams.MaxNumOfSlowDisks) {
                ui64 timeToAccelerateUs = GetImpl.GetTimeToAcceleratePutNs(LogCtx) / 1000;
                TDuration timeToAccelerate = TDuration::MicroSeconds(timeToAccelerateUs);
                TMonotonic now = TActivationContext::Monotonic();
                TMonotonic nextAcceleration = RequestStartTime + timeToAccelerate;
                LWTRACK(DSProxyScheduleAccelerate, Orbit, nextAcceleration > now ? (nextAcceleration - now).MicroSeconds() / 1000.0 : 0.0, "Put");
                if (nextAcceleration > now) {
                    ui64 causeIdx = RootCauseTrack.RegisterAccelerate("Put");
                    Schedule(nextAcceleration - now, NActors::NewEvent<TEvAcceleratePut>(causeIdx));
                    IsPutAccelerateScheduled = true;
                } else {
                    AcceleratePut();
                }
            }
        }
    }

    void SendReplyAndDie(TAutoPtr<TEvBlobStorage::TEvGetResult> &evResult) {
        const TMonotonic now = TActivationContext::Monotonic();
        const TDuration duration = now - RequestStartTime;
        NKikimrBlobStorage::EGetHandleClass handleClass = GetImpl.GetHandleClass();
        Mon->CountGetResponseTime(Info->GetDeviceType(), handleClass, evResult->PayloadSizeBytes(), duration);
        *Mon->ActiveGetCapacity -= ReportedBytes;
        ReportedBytes = 0;
        bool success = evResult->Status == NKikimrProto::OK;
        ui64 requestSize = 0;
        ui64 tabletId = 0;
        ui32 channel = 0;
        for (ui32 i = 0; i < evResult->ResponseSz; ++i) {
            tabletId = evResult->Responses[i].Id.TabletID();
            channel = evResult->Responses[i].Id.Channel();
            requestSize += evResult->Responses[i].RequestedSize;
        }
        RootCauseTrack.RenderTrack(Orbit);
        LWTRACK(DSProxyGetReply, Orbit);
        evResult->Orbit = std::move(Orbit);
        if (ReplicationStat) {
            ReplicationStat->VDiskReqs = RequestsSent;
            evResult->ReplicationStat = std::move(ReplicationStat);
        }
        LWPROBE(DSProxyRequestDuration, TEvBlobStorage::EvGet, requestSize, duration.SecondsFloat() * 1000.0, tabletId,
                evResult->GroupId, channel, NKikimrBlobStorage::EGetHandleClass_Name(handleClass),
                success);
        DSP_LOG_LOG_S(success ? NLog::PRI_INFO : NLog::PRI_NOTICE, "BPG68", "Result# " << evResult->Print(false) <<" GroupId# " << Info->GroupID);

        if ((TActivationContext::Monotonic() - RequestStartTime >= LongRequestThreshold)) {
            if (PopAllowToken(handleClass)) {
                YDB_LOG_WARN_COMP(BS_PROXY_GET, "Long TEvGet request detected",
                    {"marker", "BPG71"},
                    {"longRequestThreshold", LongRequestThreshold},
                    {"groupId", Info->GroupID},
                    {"subrequestsCount", evResult->ResponseSz},
                    {"requestTotalSize", requestSize},
                    {"handleClass", NKikimrBlobStorage::EGetHandleClass_Name(handleClass)},
                    {"restartCounter", RestartCounter},
                    {"history", GetImpl.PrintHistory()});
            }

            if (EnableStorageRetroTraceCollectionSlowRequests) {
                if (TNamedSpan* retroSpan = Span.GetRetroSpanPtr()) {
                    retroSpan->DemandTraceOnEnd();
                }
            }
        }

        auto resultStatusPriority = PriorityForStatusResult(evResult->Status);
        if (IS_LOG_PRIORITY_ENABLED(resultStatusPriority, LogCtx.LogComponent) && PopAllowToken(handleClass)) {
            YDB_LOG_COMP(resultStatusPriority, BS_PROXY_GET, "Query history",
                {"marker", "BPG72"},
                {"groupId", Info->GroupID},
                {"handleClass", NKikimrBlobStorage::EGetHandleClass_Name(handleClass)},
                {"history", GetImpl.PrintHistory()});
        }

        return SendResponseAndDie(std::unique_ptr<TEvBlobStorage::TEvGetResult>(evResult.Release()));
    }

    std::unique_ptr<IEventBase> RestartQuery(ui32 counter) override {
        ++*Mon->NodeMon->RestartIndexRestoreGet;
        return GetImpl.RestartQuery(counter);
    }

public:
    ::NMonitoring::TDynamicCounters::TCounterPtr& GetActiveCounter() const override {
        return Mon->ActiveGet;
    }

    ERequestType GetRequestType() const override {
        return ERequestType::Get;
    }


    TBlobStorageGroupGetRequest(TBlobStorageGroupGetParameters& params)
        : TBlobStorageGroupRequestActor(params)
        , GetImpl(Info, GroupQueues, params.Common.Event, std::move(params.NodeLayout),
                params.AccelerationParams, params.Common.EnableChecksumCalcAndValidationOnDsProxy, LogCtx.RequestPrefix)
        , Orbit(std::move(params.Common.Event->Orbit))
        , Deadline(params.Common.Event->Deadline)
        , StartTimePut(RequestStartTime)
        , GroupSize(Info->Type.BlobSubgroupSize())
        , ReportedBytes(0)
        , StickyGetAcceleration(GetImpl.IsStickyAccelerationEnabled())
        , AccelerationParams(params.AccelerationParams)
        , LongRequestThreshold(params.LongRequestThreshold)
    {
        if (GetImpl.ReplicationQueues) {
            ReplicationStat = std::make_shared<NRepl::TProxyStat>();
        }
        if (GetImpl.MustRestoreFirst) {
            IncarnationRecords.resize(Info->GetTotalVDisksNum());
            TrackRecoveryEpochs = true;
        }
        ReportBytes(sizeof(*this));
        MaxSaneRequests = params.Common.Event->QuerySize * Info->Type.TotalPartCount() *
                (1 + Info->Type.Handoff()) * 3;

        RequestBytes = GetImpl.CountRequestBytes();
        RequestHandleClass = HandleClassToHandleClass(params.Common.Event->GetHandleClass);
        if (Orbit.HasShuttles()) {
            RootCauseTrack.IsOn = true;
        }
    }

    void ReportBytes(i64 bytes) {
        ReportedBytes += bytes;
        *Mon->ActiveGetCapacity += bytes;
    }

    void Bootstrap() override {
        DSP_LOG_INFO_S("BPG01", "bootstrap"
            << " ActorId# " << SelfId()
            << " Group# " << Info->GroupID
            << " Query# " << GetImpl.DumpQuery()
            << " Deadline# " << Deadline
            << " RestartCounter# " << RestartCounter);

        LWTRACK(DSProxyGetBootstrap, Orbit);

        if (GetImpl.ReplicationQueues && CancelIfIrrelevant()) {
            return;
        }

        LWTRACK(
            DSProxyGetRequest, Orbit,
            Info->GroupID.GetRawId(),
            DeviceTypeStr(Info->GetDeviceType(), true),
            NKikimrBlobStorage::EGetHandleClass_Name(GetImpl.GetHandleClass())
        );

        TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> vGets;
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> vPuts;
        if (auto result = GetImpl.GenerateInitialRequests(LogCtx, vGets)) {
            SendReplyAndDie(result);
            return;
        }
        SendVGetsAndVPuts(vGets, vPuts);
        TryScheduleGetAcceleration();

        Y_ABORT_UNLESS(RequestsSent > ResponsesReceived);
        Become(&TBlobStorageGroupGetRequest::StateWait);
        SanityCheck(); // May Die
    }

    void ReplyAndDie(NKikimrProto::EReplyStatus status) override {
        TAutoPtr<TEvBlobStorage::TEvGetResult> getResult;
        // A slow source must not discard complete parts already recovered for this batch.
        if (status == NKikimrProto::DEADLINE && GetImpl.ReplicationQueues) {
            status = NKikimrProto::OK;
        }
        GetImpl.PrepareReply(status, ErrorReason, LogCtx, getResult);
        SendReplyAndDie(getResult);
        return;
    }

    void ProcessReplicationReply(TEvBlobStorage::TEvVGetResult& msg) {
        auto& stat = *ReplicationStat;
        auto& record = msg.Record;
        switch (record.GetStatus()) {
            case NKikimrProto::NOTREADY:
                ++stat.VDiskRespNOTREADY;
                // The scheduler has already waited for ready queues. Try another source immediately.
                record.SetStatus(NKikimrProto::ERROR);
                break;
            case NKikimrProto::OK:       ++stat.VDiskRespOK; break;
            case NKikimrProto::RACE:     ++stat.VDiskRespRACE; break;
            case NKikimrProto::ERROR:    ++stat.VDiskRespERROR; break;
            case NKikimrProto::DEADLINE: ++stat.VDiskRespDEADLINE; break;
            default:                     ++stat.VDiskRespOther; break;
        }
        for (const auto& result : record.GetResult()) {
            switch (result.GetStatus()) {
                case NKikimrProto::OK:
                    ++stat.LogoBlobGotIt;
                    if (msg.IsPayloadIdValid(result)) {
                        stat.LogoBlobDataSize += msg.GetBlobSize(result);
                    }
                    break;
                case NKikimrProto::OVERRUN: ++stat.OverflowedMsgs; break;
                case NKikimrProto::NODATA:  ++stat.LogoBlobNoData; break;
                default:                    ++stat.LogoBlobNotOK; break;
            }
        }
    }

    STATEFN(StateWait) {
        if (ReplicationStat && ev->GetTypeRewrite() == TEvBlobStorage::EvVGetResult) {
            ProcessReplicationReply(*ev->Get<TEvBlobStorage::TEvVGetResult>());
        }
        if (ProcessEvent(ev)) {
            return;
        }
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobStorage::TEvVGetResult, Handle);
            hFunc(TEvBlobStorage::TEvVPutResult, Handle);
            hFunc(TEvBlobStorage::TEvVStatusResult, Handle);
            hFunc(TEvAccelerateGet, Handle);
            hFunc(TEvAcceleratePut, Handle);
            case TEvents::TSystem::Undelivered:
                if (GetImpl.ReplicationQueues) {
                    ErrorReason = "replication queue terminated";
                    ReplyAndDie(NKikimrProto::ERROR);
                }
                break;
        }
    }
};

IActor* CreateBlobStorageGroupGetRequest(TBlobStorageGroupGetParameters params) {
    return new TBlobStorageGroupGetRequest(params);
}

}//NKikimr
