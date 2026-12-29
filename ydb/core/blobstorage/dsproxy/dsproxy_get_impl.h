#pragma once

#include "dsproxy.h"
#include "dsproxy_blackboard.h"
#include "dsproxy_mon.h"
#include "request_history.h"
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <util/generic/set.h>

namespace NKikimr {

namespace NDsProxyGetImpl {

bool ValidateVDiskGetResponseChecksum(NKikimrProto::EReplyStatus replyStatus, const NKikimrBlobStorage::TQueryResult& result,
        const TRope& resultBuffer);

} // namespace NDsProxyGetImpl

class TStrategyBase;

class TGetImpl {
    const TInstant Deadline;
    const TIntrusivePtr<TBlobStorageGroupInfo> Info;
    TArrayHolder<TEvBlobStorage::TEvGet::TQuery> Queries;
    const TNodeLayoutInfoPtr NodeLayout;
    const ui32 QuerySize;
    const bool IsInternal;
    const bool IsVerboseNoDataEnabled;
    const bool CollectDebugInfo;
    const bool MustRestoreFirst;
    const NKikimrBlobStorage::TDataKind::E DataKind;
    const bool ReportDetailedPartMap;
    const bool EnableChecksumCalcAndValidationOnDsProxy;
    std::optional<TEvBlobStorage::TEvGet::TForceBlockTabletData> ForceBlockTabletData;
    TBlobStorageGroupInfo::TGroupVDisks FailedReadDisks;
    TBlobStorageGroupInfo::TGroupVDisks ExpiredVDiskSet; // replies of these VDisks are too old to rely on when restoring

    ui64 ReplyBytes = 0;
    i64 BytesToReport = 0;
    ui64 TabletId = 0;

    ui32 BlockedGeneration = 0;
    ui32 VPutRequests = 0;
    ui32 VPutResponses = 0;

    bool IsNoData = false;
    bool IsReplied = false;
    bool AcquireBlockedGeneration = false;

    TBlackboard Blackboard;

    ui32 RequestIndex = 0;
    ui32 ResponseIndex = 0;

    const TString RequestPrefix;

    const bool PhantomCheck;
    const ui64 PhantomCheckUnfencedDisks;
    const std::optional<ui32> ReplicationTarget;
    const std::shared_ptr<const TReplicationQueues> ReplicationQueues;
    const bool Decommission;

    std::optional<TEvBlobStorage::TEvGet::TReaderTabletData> ReaderTabletData;

    std::unordered_map<TLogoBlobID, std::tuple<bool, bool>> BlobFlags; // keep, doNotKeep per blob

    TAccelerationParams AccelerationParams;
    ui32 StickySlowDisksMask = 0;

    THistory History;

    friend class TBlobStorageGroupGetRequest;
    friend class THistory;

public:
    TGetImpl(const TIntrusivePtr<TBlobStorageGroupInfo> &info, const TIntrusivePtr<TGroupQueues> &groupQueues,
            TEvBlobStorage::TEvGet *ev, TNodeLayoutInfoPtr&& nodeLayout,
            const TAccelerationParams& accelerationParams, bool enableChecksumCalcAndValidationOnDsProxy = false,
            const TString& requestPrefix = {})
        : Deadline(ev->Deadline)
        , Info(info)
        , Queries(ev->Queries.Release())
        , NodeLayout(std::move(nodeLayout))
        , QuerySize(ev->QuerySize)
        , IsInternal(ev->IsInternal)
        , IsVerboseNoDataEnabled(ev->IsVerboseNoDataEnabled)
        , CollectDebugInfo(ev->CollectDebugInfo)
        , MustRestoreFirst(ev->MustRestoreFirst)
        , DataKind(ev->DataKind)
        , ReportDetailedPartMap(ev->ReportDetailedPartMap)
        , EnableChecksumCalcAndValidationOnDsProxy(enableChecksumCalcAndValidationOnDsProxy)
        , ForceBlockTabletData(ev->ForceBlockTabletData)
        , FailedReadDisks(&Info->GetTopology())
        , ExpiredVDiskSet(&Info->GetTopology())
        , Blackboard(info, groupQueues, NKikimrBlobStorage::AsyncBlob, ev->GetHandleClass)
        , RequestPrefix(requestPrefix)
        , PhantomCheck(ev->PhantomCheck)
        , PhantomCheckUnfencedDisks(ev->PhantomCheckUnfencedDisks)
        , ReplicationTarget(ev->ReplicationTarget)
        , ReplicationQueues(std::move(ev->ReplicationQueues))
        , Decommission(ev->Decommission)
        , ReaderTabletData(ev->ReaderTabletData)
        , AccelerationParams(accelerationParams)
        , History(Info)
    {
        Y_ABORT_UNLESS(QuerySize > 0);
    }

    std::unique_ptr<IEventBase> RestartQuery(ui32 counter) {
        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(Queries, QuerySize, Deadline, GetHandleClass(), MustRestoreFirst,
            false /*isIndexOnly*/, ForceBlockTabletData, IsInternal, IsVerboseNoDataEnabled, CollectDebugInfo,
            ReportDetailedPartMap);
        ev->RestartCounter = counter;
        ev->PhantomCheck = PhantomCheck;
        ev->PhantomCheckUnfencedDisks = PhantomCheckUnfencedDisks;
        ev->ReplicationTarget = ReplicationTarget;
        ev->ReplicationQueues = ReplicationQueues;
        ev->Decommission = Decommission;
        ev->ReaderTabletData = ReaderTabletData;
        return ev;
    }

    ui32 CountRequestBytes() const {
        if (ReplicationTarget) {
            ui32 size = 0;
            for (ui32 i = 0; i < QuerySize; ++i) {
                size += Info->Type.PartSize(Queries[i].Id);
            }
            return size;
        }
        return TEvBlobStorage::TEvGet::CountRequestBytes({Queries.Get(), QuerySize});
    }

    ui64 GetReplyBytes() {
        return ReplyBytes;
    }

    NKikimrBlobStorage::EGetHandleClass GetHandleClass() const {
        return Blackboard.GetHandleClass;
    }

    NKikimrBlobStorage::EPutHandleClass GetPutHandleClass() const {
        return Blackboard.PutHandleClass;
    }

    void ReportBytes(i64 bytes) {
        BytesToReport += bytes;
    }

    i64 GrabBytesToReport() {
        i64 bytesToReport = BytesToReport;
        BytesToReport = 0;
        return bytesToReport;
    }

    TString DumpQuery() const {
        TStringStream str;
        str << '{';
        str << "MustRestoreFirst# " << MustRestoreFirst;
        for (ui32 i = 0; i < QuerySize; ++i) {
            str << ' '
                << Queries[i].Id
                << '@' << Queries[i].Shift
                << ':' << Queries[i].Size;
        }
        str << '}';
        return str.Str();
    }

    ui64 GetVPutRequests() const {
        return VPutRequests;
    }

    ui64 GetVPutResponses() const {
        return VPutResponses;
    }

    ui64 GetRequestIndex() const {
        return RequestIndex;
    }

    ui64 GetResponseIndex() const {
        return ResponseIndex;
    }

    ui32 GetOrderNumber(const TVDiskIdShort& vdiskId) const {
        Y_ABORT_UNLESS(Info->GetTopology().IsValidId(vdiskId), "incorrect VDiskId# %s", vdiskId.ToString().data());
        return Info->GetOrderNumber(vdiskId);
    }

    TAutoPtr<TEvBlobStorage::TEvGetResult> GenerateInitialRequests(TLogContext &logCtx, TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> &outVGets);

    void OnVGetResult(TLogContext &logCtx, TEvBlobStorage::TEvVGetResult &ev,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> &outVGets,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> &outVPuts,
            TAutoPtr<TEvBlobStorage::TEvGetResult> &outGetResult, const THistory::TVGetEntry* request = nullptr) {
        const auto& record = ev.Record;
        const auto vdisk = VDiskIDFromVDiskID(record.GetVDiskID());
        if (!request) {
            request = History.TakeRequest<THistory::TVGetEntry>(vdisk, std::nullopt);
        }
        if (!request) {
            return PrepareReply(NKikimrProto::ERROR, "Unexpected TEvVGetResult", logCtx, outGetResult);
        }
        const ui32 orderNumber = request->OrderNumber;
        ValidateVGetResult(logCtx, ev, *request);
        const auto status = record.GetStatus();
        {
            NActors::NLog::EPriority priority = PriorityForStatusInbound(record.GetStatus());
            DSP_LOG_LOG_SX(logCtx, priority, "BPG12", "Handle TEvVGetResult"
                << " status# " << NKikimrProto::EReplyStatus_Name(record.GetStatus()).data()
                << " From# " << vdisk.ToString()
                << " orderNumber# " << orderNumber
                << " ev " << ev.ToString());
        }

        BlockedGeneration = Max(BlockedGeneration, record.GetBlockedGeneration());

        auto vgetResult = History.CreateVGetResult(orderNumber, status, record.GetErrorReason());

        Y_ABORT_UNLESS(record.ResultSize() > 0, "ev# %s vdisk# %s", ev.ToString().data(), vdisk.ToString().data());
        for (ui32 i = 0, e = (ui32)record.ResultSize(); i != e; ++i) {
            const NKikimrBlobStorage::TQueryResult &result = record.GetResult(i);
            Y_ABORT_UNLESS(result.HasStatus());
            NKikimrProto::EReplyStatus replyStatus = result.GetStatus();
            Y_ABORT_UNLESS(result.HasBlobID());
            const TLogoBlobID blobId = LogoBlobIDFromLogoBlobID(result.GetBlobID());

            TRope resultBuffer = ev.GetBlobData(result);
            ui32 resultShift = result.HasShift() ? result.GetShift() : 0;
            TString errorReason = record.GetErrorReason();

            if (EnableChecksumCalcAndValidationOnDsProxy && !NDsProxyGetImpl::ValidateVDiskGetResponseChecksum(replyStatus, result, resultBuffer)) {
                DSP_LOG_ERROR_SX(logCtx, "BPG68", "Error in ValidateVDiskGetResponseChecksum on TEvVGetResult, blobId# " << blobId
                        << " resultShift# " << resultShift << " resultBuffer.Size()# " << resultBuffer.size()
                        << " checksumType# " << static_cast<ui32>(result.GetChecksumType()));
                NKikimrBlobStorage::TQueryResult *mutableResult = ev.Record.MutableResult(i);
                replyStatus = NKikimrProto::ERROR;
                errorReason = "buffer checksum mismatch";
                mutableResult->SetStatus(replyStatus);
            }

            if (ReplicationTarget && replyStatus == NKikimrProto::OK
                    && (resultShift || resultBuffer.size() != Info->Type.PartSize(blobId))) {
                replyStatus = NKikimrProto::ERROR;
                errorReason = "incomplete replication part";
                ev.Record.MutableResult(i)->SetStatus(replyStatus);
            }

            // Currently CRC can be checked only if blob part is fully read
            if (resultShift == 0 && resultBuffer.size() == Info->Type.PartSize(blobId)) {
                bool isCrcOk = CheckCrcAtTheEnd((TErasureType::ECrcMode)blobId.CrcMode(), resultBuffer);
                if (!isCrcOk) {
                    DSP_LOG_ERROR_SX(logCtx, "BPG66", "Error in CheckCrcAtTheEnd on TEvVGetResult, blobId# " << blobId
                            << " resultShift# " << resultShift << " resultBuffer.Size()# " << resultBuffer.size());
                    NKikimrBlobStorage::TQueryResult *mutableResult = ev.Record.MutableResult(i);
                    replyStatus = NKikimrProto::ERROR;
                    mutableResult->SetStatus(replyStatus);
                }
            }

            vgetResult.AddSubrequestResult(blobId, replyStatus, resultShift, resultBuffer.size());

            if (ReportDetailedPartMap) {
                Blackboard.ReportPartMapStatus(blobId, result.GetCookie(), ResponseIndex, replyStatus);
            }

            if (result.HasKeep() || result.HasDoNotKeep()) {
                auto& [a, b] = BlobFlags[blobId.FullID()];
                a |= result.GetKeep();
                b |= result.GetDoNotKeep();
            }

            if (replyStatus == NKikimrProto::OK) {
                DSP_LOG_DEBUG_SX(logCtx, "BPG58", "Got# OK orderNumber# " << orderNumber << " vDiskId# " << vdisk.ToString());
                if (resultBuffer.GetOccupiedMemorySize() > resultBuffer.size() * 2) {
                    resultBuffer.Compact();
                }
                Blackboard.AddResponseData(blobId, orderNumber, resultShift, std::move(resultBuffer));
            } else if (replyStatus == NKikimrProto::NODATA) {
                DSP_LOG_DEBUG_SX(logCtx, "BPG59", "Got# NODATA orderNumber# " << orderNumber
                        << " vDiskId# " << vdisk.ToString());
                Blackboard.AddNoDataResponse(blobId, orderNumber);
            } else if (replyStatus == NKikimrProto::ERROR
                    || replyStatus == NKikimrProto::VDISK_ERROR_STATE
                    || replyStatus == NKikimrProto::CORRUPTED) {
                DSP_LOG_DEBUG_SX(logCtx, "BPG60", "Got# " << NKikimrProto::EReplyStatus_Name(replyStatus).data()
                    << " orderNumber# " << orderNumber << " vDiskId# " << vdisk.ToString());
                Blackboard.AddErrorResponse(blobId, orderNumber, errorReason);
            } else if (replyStatus == NKikimrProto::NOT_YET) {
                DSP_LOG_DEBUG_SX(logCtx, "BPG67", "Got# NOT_YET orderNumber# " << orderNumber
                        << " vDiskId# " << vdisk.ToString());
                Blackboard.AddNotYetResponse(blobId, orderNumber);
            } else {
                Y_ABORT_UNLESS(false, "Unexpected reply status# %s", NKikimrProto::EReplyStatus_Name(replyStatus).data());
            }
        }

        ++ResponseIndex;

        if (status == NKikimrProto::ERROR || status == NKikimrProto::VDISK_ERROR_STATE) {
            FailedReadDisks |= TBlobStorageGroupInfo::TGroupVDisks(&Info->GetTopology(), vdisk);
        } else if (status == NKikimrProto::OK && FailedReadDisks) {
            FailedReadDisks -= TBlobStorageGroupInfo::TGroupVDisks(&Info->GetTopology(), vdisk);
        }
        if (StickySlowDisksMask) {
            StepAroundSlowDisks(logCtx, StickySlowDisksMask, outVGets, outVPuts, outGetResult);
        } else {
            Step(logCtx, outVGets, outVPuts, outGetResult);
        }
        History.AddVGetResult(std::move(vgetResult));
    }

    void OnVPutResult(TLogContext &logCtx, TEvBlobStorage::TEvVPutResult &ev,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> &outVGets,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> &outVPuts,
            TAutoPtr<TEvBlobStorage::TEvGetResult> &outGetResult, const THistory::TVPutEntry* request = nullptr);

    void ValidateVGetResult(TLogContext& logCtx, TEvBlobStorage::TEvVGetResult& ev, const THistory::TVGetEntry& request);

    void PrepareReply(NKikimrProto::EReplyStatus status, TString errorReason, TLogContext &logCtx,
            TAutoPtr<TEvBlobStorage::TEvGetResult> &outGetResult);

    void SetExpiredVDiskSet(const TBlobStorageGroupInfo::TGroupVDisks& expired) {
        if (expired != ExpiredVDiskSet) {
            ExpiredVDiskSet = expired;
            Blackboard.ChangeAll();
        }
    }

    // The parts the VDisk has confirmed before can't be relied on anymore: they are Lost when the VDisk doesn't have them,
    // and in Error when this is not known. They can't become Unknown here, as it means that the VDisk is still going to
    // answer the read request.
    void InvalidatePartStates(ui32 orderNumber, TBlobState::ESituation situation) {
        Blackboard.InvalidatePartStates(orderNumber, situation);
    }

    // Sticky acceleration changes only the choice of reads, so it is limited to the Gets that never write anything and
    // do not need an answer from every disk.
    bool IsStickyAccelerationEnabled() const {
        return AccelerationParams.EnableStickyGetAcceleration && !MustRestoreFirst && !PhantomCheck && !ReplicationTarget;
    }

    // VDisks (by order number) to plan the reads around while handling VDisk replies. Empty mask means the usual planning.
    void SetStickySlowDisks(ui32 slowDisksMask) {
        StickySlowDisksMask = slowDisksMask;
    }

    void AccelerateGet(TLogContext &logCtx, ui32 slowDisksMask,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> &outVGets,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> &outVPuts) {
        TAutoPtr<TEvBlobStorage::TEvGetResult> outGetResult;
        Blackboard.ChangeAll();
        StepAroundSlowDisks(logCtx, slowDisksMask, outVGets, outVPuts, outGetResult);
        Y_ABORT_UNLESS(!outGetResult, "%s Unexpected get result in AccelerateGet, outGetResult# %s, DumpFullState# %s",
            RequestPrefix.data(), outGetResult->Print(false).c_str(), DumpFullState().c_str());
    }

    void AcceleratePut(TLogContext &logCtx, ui32 slowDisksMask,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> &outVGets,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> &outVPuts) {
        AccelerateGet(logCtx, slowDisksMask, outVGets, outVPuts);
    }

    ui64 GetTimeToAccelerateGetNs(TLogContext &logCtx);
    ui64 GetTimeToAcceleratePutNs(TLogContext &logCtx);

    TString DumpFullState() const;

    TString PrintHistory() const {
        return History.Print();
    }

protected:
    EStrategyOutcome RunBoldStrategy(TLogContext &logCtx);
    EStrategyOutcome RunMirror3dcStrategy(TLogContext &logCtx);
    EStrategyOutcome RunMirror3of4Strategy(TLogContext &logCtx);
    EStrategyOutcome RunStrategies(TLogContext &logCtx);

    // Only the restoring Get reports the blob as the written one.
    const TBlobStorageGroupInfo::TGroupVDisks *GetExpiredVDiskSet() const {
        return MustRestoreFirst ? &ExpiredVDiskSet : nullptr;
    }

    // Returns true if there are additional requests to send
    bool Step(TLogContext &logCtx, TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> &outVGets,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> &outVPuts,
            TAutoPtr<TEvBlobStorage::TEvGetResult> &outGetResult) {
        switch (auto outcome = RunStrategies(logCtx)) {
            case EStrategyOutcome::IN_PROGRESS: {
                const ui32 numRequests = outVGets.size() + outVPuts.size();
                PrepareRequests(logCtx, outVGets);
                PrepareVPuts(logCtx, outVPuts);
                return outVGets.size() + outVPuts.size() > numRequests;
            }

            case EStrategyOutcome::ERROR:
                PrepareReply(NKikimrProto::ERROR, outcome.ErrorReason, logCtx, outGetResult);
                return false;

            case EStrategyOutcome::DONE:
                PrepareReply(NKikimrProto::OK, "", logCtx, outGetResult);
                return false;
        }
    }

    // The same as Step, but the plan excludes exactly the given disks instead of the ones predicted to be slow
    bool StepAroundSlowDisks(TLogContext &logCtx, ui32 slowDisksMask,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> &outVGets,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> &outVPuts,
            TAutoPtr<TEvBlobStorage::TEvGetResult> &outGetResult) {
        const TBlackboard::EAccelerationMode prevMode = Blackboard.AccelerationMode;
        Blackboard.AccelerationMode = TBlackboard::AccelerationModeSkipMarked;
        for (auto& [id, state] : Blackboard.BlobStates) {
            for (TBlobState::TDisk& disk : state.Disks) {
                disk.IsSlow = slowDisksMask & (1 << disk.OrderNumber);
            }
        }
        const bool res = Step(logCtx, outVGets, outVPuts, outGetResult);
        Blackboard.AccelerationMode = prevMode;
        return res;
    }

    void PrepareRequests(TLogContext &logCtx,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> &outVGets);
    void PrepareVPuts(TLogContext &logCtx,
            TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> &outVPuts);

    ui64 GetTimeToAccelerateNs(TLogContext &logCtx, NKikimrBlobStorage::EVDiskQueueId queueId);
}; //TGetImpl

}//NKikimr
