#include "dsproxy.h"
#include "dsproxy_mon.h"
#include "dsproxy_patch.h"
#include "root_cause.h"
#include <ydb/core/blobstorage/lwtrace_probes/blobstorage_probes.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_partlayout.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_state.h>

#include <bit>

#include <util/generic/ymath.h>
#include <util/system/datetime.h>
#include <util/system/hp_timer.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_PROXY_PATCH

LWTRACE_USING(BLOBSTORAGE_PROVIDER);

namespace NKikimr {

namespace NVPatch {

bool HasMirror3dcQuorum(const TBlobStorageGroupInfo& info, ui32 successfulSubgroupMask) {
    Y_ABORT_UNLESS(info.Type.GetErasure() == TErasureType::ErasureMirror3dc);
    const auto successful = TBlobStorageGroupInfo::TSubgroupVDisks::CreateFromMask(
        &info.GetTopology(), successfulSubgroupMask);
    return info.GetQuorumChecker().CheckQuorumForSubgroup(successful);
}

ui32 SelectMirror3dcQuorum(const TBlobStorageGroupInfo& info, ui32 availableSubgroupMask) {
    for (ui32 diskCount = 3; diskCount <= 4; ++diskCount) {
        for (ui32 candidate = availableSubgroupMask; candidate; candidate = (candidate - 1) & availableSubgroupMask) {
            if (static_cast<ui32>(std::popcount(candidate)) == diskCount && HasMirror3dcQuorum(info, candidate)) {
                return candidate;
            }
        }
    }
    return 0;
}

} // namespace NVPatch

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// PATCH request
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

class TBlobStorageGroupPatchRequest : public TBlobStorageGroupRequestActor {
    struct TPartPlacement {
        ui8 VDiskIdxInSubgroup = 0;
        ui8 PartId = 0;

        TString ToString() const {
            return TStringBuilder() << "{VDiskIdxInSubgroup# " << (ui32)VDiskIdxInSubgroup << " PartId# " << (ui32)PartId << "}";
        }
    };

    enum EWakeUpTag : ui64 {
        VPatchStartTag,
        VPatchDiffTag,
        MovedPatchTag,
        NeverTag,
    };

    static TString ToString(ui64 wakeUp) {
        switch (wakeUp) {
            case VPatchStartTag: return "VPatchStartTag";
            case VPatchDiffTag: return "VPatchDiffTag";
            case MovedPatchTag: return "MovedPatchTag";
            case NeverTag: return "NeverTag";
            default: return "unknown@" + ToString(wakeUp);
        }
    }

    static constexpr ui32 TypicalHandoffCount = 2;
    static constexpr ui32 TypicalPartPlacementCount = 1 + TypicalHandoffCount;
    static constexpr ui32 TypicalMaxPartsCount = TypicalPartPlacementCount * TypicalPartsInBlob;

    static constexpr ui32 VPatchStartWaitingMultiplier = 2;
    static constexpr ui32 VPatchDiffWaitingMultiplier = 6;
    static constexpr ui32 MovedPatchWaitingMultiplier = 4;

    static constexpr ui32 DefaultNsForChangeStrategy = 30'000'000; // 30 ms

    TString Buffer;

    TGroupId OriginalGroupId;
    TLogoBlobID OriginalId;
    TLogoBlobID PatchedId;
    ui32 MaskForCookieBruteForcing;

    ui32 DiffCount = 0;
    TArrayHolder<TEvBlobStorage::TEvPatch::TDiff> Diffs;

    TStorageStatusFlags StatusFlags = 0;
    float ApproximateFreeSpaceShare = 0;

    TInstant StageStart;
    TInstant Deadline;

    NLWTrace::TOrbit Orbit;
    TString ErrorReason;

    TVector<ui32> OkVDisksWithParts;

    ui32 SentStarts = 0;
    ui32 ReceivedFoundParts = 0;
    ui32 ErrorResponses = 0;
    ui32 SentVPatchDiff = 0;
    ui32 ReceivedResults = 0;
    ui32 SuccessfulVPatchResultsMask = 0;

    TStackVec<TPartPlacement, TypicalMaxPartsCount> FoundParts;
    TStackVec<bool, TypicalDisksInSubring> ReceivedResponseFlags;
    TStackVec<bool, TypicalDisksInSubring> EmptyResponseFlags;
    TStackVec<bool, TypicalDisksInSubring> ErrorResponseFlags;
    TStackVec<bool, TypicalDisksInSubring> ForceStopFlags;
    TStackVec<bool, TypicalDisksInSubring> SlowFlags;
    TBlobStorageGroupInfo::TVDiskIds VDisks;

    bool UseVPatch = false;
    bool EnableVPatchForTesting = false;
    bool IsGoodPatchedBlobId = false;
    bool IsAllowedErasure = false;
    bool IsSecured = false;
    bool HasSlowVDisk = false;
    bool IsContinuedVPatch = false;
    bool IsMovedPatch = false;

#define YDB_LOG_PATCH_LOG(priority, msg, ...)           \
    YDB_LOG(priority, msg,                              \
        {"ActorId", SelfId()},                          \
        {"Group", Info->GroupID},                       \
        {"DiffCount", DiffCount},                       \
        {"OriginalBlob", OriginalId},                   \
        {"PatchedBlob", PatchedId},                     \
        {"Deadline", Deadline},                         \
        {"RestartCounter", RestartCounter},             \
        __VA_ARGS__)                                    \
// YDB_LOG_PATCH_LOG

public:
    ::NMonitoring::TDynamicCounters::TCounterPtr& GetActiveCounter() const override {
        return Mon->ActivePatch;
    }

    void ScheduleWakeUp(TInstant startTime, EWakeUpTag tag) {
        TDuration duration = TActivationContext::Now() - startTime;
        Schedule(duration, new TEvents::TEvWakeup(tag));
    }

    void ScheduleWakeUp(EWakeUpTag tag) {
        ScheduleWakeUp(StageStart, tag);
    }

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::BS_PROXY_PATCH_ACTOR;
    }

    ERequestType GetRequestType() const override {
        return ERequestType::Patch;
    }

    TBlobStorageGroupPatchRequest(TBlobStorageGroupPatchParameters& params)
        : TBlobStorageGroupRequestActor(params)
        , OriginalGroupId(TGroupId::FromValue(params.Common.Event->OriginalGroupId))
        , OriginalId(params.Common.Event->OriginalId)
        , PatchedId(params.Common.Event->PatchedId)
        , MaskForCookieBruteForcing(params.Common.Event->MaskForCookieBruteForcing)
        , DiffCount(params.Common.Event->DiffCount)
        , Diffs(params.Common.Event->Diffs.Release())
        , Deadline(params.Common.Event->Deadline)
        , Orbit(std::move(params.Common.Event->Orbit))
        , UseVPatch(params.UseVPatch)
        , EnableVPatchForTesting(params.EnableVPatchForTesting)
    {}

    void ReplyAndDie(NKikimrProto::EReplyStatus status) override {
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "ReplyAndDie",
            {"marker", "BPPA02"},
            {"Status", status},
            {"ErrorReason", ErrorReason});

        std::unique_ptr<TEvBlobStorage::TEvPatchResult> result = std::make_unique<TEvBlobStorage::TEvPatchResult>(status, PatchedId,
                StatusFlags, Info->GroupID, ApproximateFreeSpaceShare);
        result->ErrorReason = ErrorReason;
        result->Orbit = std::move(Orbit);
        TDuration duration = TActivationContext::Monotonic() - RequestStartTime;
        Mon->CountPatchResponseTime(Info->GetDeviceType(), duration);
        SendResponseAndDie(std::move(result));
    }

    std::unique_ptr<IEventBase> RestartQuery(ui32 counter) override {
        ++*Mon->NodeMon->RestartPatch;
        TEvBlobStorage::TEvPatch *patch;
        std::unique_ptr<IEventBase> ev(patch = new TEvBlobStorage::TEvPatch(OriginalGroupId.GetRawId(), OriginalId, PatchedId,
                MaskForCookieBruteForcing, std::move(Diffs), DiffCount, Deadline));
        patch->RestartCounter = counter;
        patch->Orbit = std::move(Orbit);
        return std::move(ev);
    }

    void ApplyDiffs() {
        for (ui32 idx = 0; idx < DiffCount; ++idx) {
            const TEvBlobStorage::TEvPatch::TDiff &diff = Diffs[idx];
            Copy(diff.Buffer.begin(), diff.Buffer.end(), Buffer.begin() + diff.Offset);
        }
    }

    void Handle(TEvBlobStorage::TEvGetResult::TPtr &ev) {
        TEvBlobStorage::TEvGetResult *result = ev->Get();
        Orbit = std::move(result->Orbit);

        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Received TEvGetResult",
            {"marker", "BPPA30"},
            {"Status", result->Status},
            {"ErrorReason", result->ErrorReason});

        ui32 patchedIdHash = PatchedId.Hash();
        bool incorrectCookie = ev->Cookie != patchedIdHash;
        bool fail = incorrectCookie
                || result->Status != NKikimrProto::OK
                || result->ResponseSz != 1
                || result->Responses[0].Status != NKikimrProto::OK;
        if (fail) {
            if (ev->Cookie != patchedIdHash) {
                ErrorReason = "Couldn't get the original blob; Received TEvGetResult with wrong cookie";
            } else if (result->ResponseSz > 1) {
                ErrorReason = "Couldn't get the original blob; Received TEvGetResult with more responses than needed";
            } else {
                TString getResponseStatus;
                if (result->ResponseSz == 1) {
                    getResponseStatus = TStringBuilder() << " GetResponseStatus# "
                            << NKikimrProto::EReplyStatus_Name(result->Responses[0].Status);
                }
                ErrorReason = TStringBuilder() << "Couldn't get the original blob;"
                        << " GetStatus# " << NKikimrProto::EReplyStatus_Name(result->Status)
                        << getResponseStatus
                        << " GetErrorReason# " << result->ErrorReason;
            }
            ReplyAndDie(NKikimrProto::ERROR);
            return;
        }

        Buffer = result->Responses[0].Buffer.ConvertToString();
        ApplyDiffs();

        std::unique_ptr<TEvBlobStorage::TEvPut> put = std::make_unique<TEvBlobStorage::TEvPut>(
                TEvBlobStorage::TEvPut::TParameters{
                    .BlobId = PatchedId,
                    .Buffer = TRope(Buffer),
                    .Deadline = Deadline,
                    .HandleClass = NKikimrBlobStorage::AsyncBlob,
                    .Tactic = TEvBlobStorage::TEvPut::TacticDefault,
                    .WriteSource = TWriteSource::DSProxyPatch,
                });
        put->Orbit = std::move(Orbit);
        SendToProxy(std::move(put), OriginalId.Hash(), Span.GetTraceId());
    }

    void Handle(TEvBlobStorage::TEvPutResult::TPtr &ev) {
        TEvBlobStorage::TEvPutResult *result = ev->Get();
        Orbit = std::move(result->Orbit);

        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Received TEvPutResult",
            {"marker", "BPPA29"},
            {"Status", result->Status},
            {"ErrorReason", result->ErrorReason});

        StatusFlags = result->StatusFlags;
        ApproximateFreeSpaceShare = result->ApproximateFreeSpaceShare;

        ui32 originalIdHash = OriginalId.Hash();
        bool incorrectCookie = ev->Cookie != originalIdHash;
        bool fail = incorrectCookie
            || result->Status != NKikimrProto::OK;
        if (fail) {
            if (incorrectCookie) {
                ErrorReason = "Couldn't put the patched blob; Received TEvPutResult with wrong cookie";
            } else {
                ErrorReason = TStringBuilder() << "Couldn't put the patched blob;"
                        << " PutStatus# " << NKikimrProto::EReplyStatus_Name(result->Status)
                        << " PutErrorReason# " << result->ErrorReason;
            }
            ReplyAndDie(NKikimrProto::ERROR);
            return;
        }

        ReplyAndDie(NKikimrProto::OK);
    }

    template <typename TEventResultRecord>
    void PullOutStatusFlagsAndFressSpace(const TEventResultRecord &record){
        if (record.HasStatusFlags()) {
            StatusFlags.Merge(record.GetStatusFlags());
        }
        if (record.HasApproximateFreeSpaceShare()) {
            float share = record.GetApproximateFreeSpaceShare();
            if (ApproximateFreeSpaceShare == 0.0 || share < ApproximateFreeSpaceShare) {
                ApproximateFreeSpaceShare = share;
            }
        }
    }

    void Handle(TEvBlobStorage::TEvVMovedPatchResult::TPtr &ev) {
        TEvBlobStorage::TEvVMovedPatchResult *result = ev->Get();
        NKikimrBlobStorage::TEvVMovedPatchResult &record = result->Record;
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Received TEvVMovedPatchResult",
            {"marker", "BPPA28"},
            {"Status", record.GetStatus()},
            {"ErrorReason", record.GetErrorReason()},
            {"VDiskId", VDiskIDFromVDiskID(record.GetVDiskID())});
        PullOutStatusFlagsAndFressSpace(record);
        Orbit = std::move(result->Orbit);

        ui64 expectedCookie = ((ui64)OriginalId.Hash() << 32) | PatchedId.Hash();
        bool incorrectCookie = ev->Cookie != expectedCookie;
        bool missingStatus = !record.HasStatus();
        bool fail = incorrectCookie
            || missingStatus
            || record.GetStatus() != NKikimrProto::OK;
        if (fail) {
            if (incorrectCookie) {
                ErrorReason = "Couldn't put the patched blob; Received TEvVMovedPatchResult with wrong cookie";
            } else if (missingStatus) {
                ErrorReason = "Couldn't put the patched blob; Received TEvVMovedPatchResult without status";
            } else {
                TString subErrorReason;
                if (record.HasErrorReason()) {
                    subErrorReason = TStringBuilder() << " VMovedPatchErrorReason# " << record.GetErrorReason();
                }
                ErrorReason = TStringBuilder() << "Couldn't complete patch;"
                        << " VMovedPatchStatus# " << NKikimrProto::EReplyStatus_Name(record.GetStatus())
                        << subErrorReason;
            }
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Start Naive strategy from hadling TEvVMovedPatchResult",
                {"marker", "BPPA27"},
                {"Status", record.GetStatus()},
                {"ErrorReason", ErrorReason});
            StartNaivePatch();
            return;
        }

        ReplyAndDie(NKikimrProto::OK);
    }

    void Handle(TEvBlobStorage::TEvVPatchFoundParts::TPtr &ev) {
        NKikimrBlobStorage::TEvVPatchFoundParts &record = ev->Get()->Record;

        if (!record.HasCookie() || !record.HasStatus() || record.GetCookie() >= VDisks.size()) {
            YDB_LOG_PATCH_LOG(PRI_WARN, "Received malformed VPatchFoundParts, start fallback",
                {"marker", "BPPA44"},
                {"HasCookie", record.HasCookie()},
                {"Cookie", record.HasCookie() ? record.GetCookie() : 0},
                {"HasStatus", record.HasStatus()},
                {"VDisks", VDisks.size()});
            StopVPatch();
            StartFallback();
            return;
        }
        ui8 subgroupIdx = record.GetCookie();

        NKikimrProto::EReplyStatus status = record.GetStatus();

        TString errorReason;
        if (record.HasErrorReason()) {
            errorReason = record.GetErrorReason();
        }

        if (std::exchange(ReceivedResponseFlags[subgroupIdx], true)) {
            YDB_LOG_PATCH_LOG(PRI_WARN, "Received repeated VPatchFoundParts, start fallback",
                {"marker", "BPPA45"},
                {"SubgroupIdx", (ui32)subgroupIdx},
                {"VDiskId", VDisks[subgroupIdx]});
            StopVPatch();
            StartFallback();
            return;
        }

        for (auto &partId : record.GetOriginalParts()) {
            if (partId == 0 || partId > Info->Type.TotalPartCount()) {
                YDB_LOG_PATCH_LOG(PRI_WARN, "Received VPatchFoundParts with invalid part id, start fallback",
                    {"marker", "BPPA46"},
                    {"SubgroupIdx", (ui32)subgroupIdx},
                    {"VDiskId", VDisks[subgroupIdx]},
                    {"PartId", partId},
                    {"TotalPartCount", Info->Type.TotalPartCount()});
                StopVPatch();
                StartFallback();
                return;
            }
        }

        ReceivedFoundParts++;

        if (Info->Type.ErasureFamily() != TErasureType::ErasureMirror) {
            if (ReceivedFoundParts == SentStarts / 2 + SentStarts % 2) {
                ScheduleWakeUp(VPatchStartTag);
            }
        }

        if (status == NKikimrProto::ERROR) {
            ErrorResponses++;
            ErrorResponseFlags[subgroupIdx] = true;
        }

        EmptyResponseFlags[subgroupIdx] = !record.OriginalPartsSize();
        for (auto &partId : record.GetOriginalParts()) {
            FoundParts.push_back({subgroupIdx, (ui8)partId});
        }

        if (record.OriginalPartsSize()) {
            OkVDisksWithParts.push_back(subgroupIdx);
        }

        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Received VPatchFoundParts",
            {"marker", "BPPA26"},
            {"Status", status},
            {"SubgroupIdx", (ui32)subgroupIdx},
            {"VDiskId", VDisks[subgroupIdx]},
            {"ReceivedResults", static_cast<TString>(TStringBuilder() << ReceivedFoundParts << '/' << SentStarts)},
            {"ErrorReason", errorReason});

        if (ReceivedFoundParts == SentStarts) {
            bool continueVPatch = VerifyPartPlacement();
            if (continueVPatch) {
                continueVPatch = ContinueVPatch();
            } else {
                YDB_LOG_PATCH_LOG(PRI_DEBUG, "Failed VerifyPartPlacement",
                    {"marker", "BPPA32"});
                Mon->VPatchPartPlacementVerifyFailed->Inc();
            }
            if (!continueVPatch) {
                YDB_LOG_PATCH_LOG(PRI_DEBUG, "Start Fallback strategy from hadling TEvVPatchFoundParts",
                    {"marker", "BPPA33"});
                StopVPatch();
                StartFallback();
            }
        }
    }

    void Handle(TEvBlobStorage::TEvVPatchResult::TPtr &ev) {
        NKikimrBlobStorage::TEvVPatchResult &record = ev->Get()->Record;

        if (!record.HasCookie() || !record.HasStatus() || record.GetCookie() >= VDisks.size()) {
            YDB_LOG_PATCH_LOG(PRI_WARN, "Received malformed VPatchResult, start fallback",
                {"marker", "BPPA47"},
                {"HasCookie", record.HasCookie()},
                {"Cookie", record.HasCookie() ? record.GetCookie() : 0},
                {"HasStatus", record.HasStatus()},
                {"VDisks", VDisks.size()});
            StartFallback();
            return;
        }
        ui8 subgroupIdx = record.GetCookie();
        if (ForceStopFlags[subgroupIdx]) {
            return; // ignore force stop response
        }

        if (std::exchange(ReceivedResponseFlags[subgroupIdx], true)) {
            YDB_LOG_PATCH_LOG(PRI_WARN, "Received repeated VPatchResult, start fallback",
                {"marker", "BPPA48"},
                {"SubgroupIdx", (ui32)subgroupIdx},
                {"VDiskId", VDisks[subgroupIdx]});
            StartFallback();
            return;
        }

        ReceivedResults++;

        if (Info->Type.ErasureFamily() != TErasureType::ErasureMirror) {
            if (ReceivedResults == SentVPatchDiff / 2 + SentVPatchDiff % 2) {
                ScheduleWakeUp(VPatchDiffTag);
            }
        }

        PullOutStatusFlagsAndFressSpace(record);
        NKikimrProto::EReplyStatus status = record.GetStatus();
        TString errorReason;
        if (record.HasErrorReason()) {
            errorReason = record.GetErrorReason();
        }

        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Received VPatchResult",
            {"marker", "BPPA23"},
            {"Status", status},
            {"SubgroupIdx", (ui32)subgroupIdx},
            {"VDiskID", VDisks[subgroupIdx]},
            {"ReceivedResults", static_cast<TString>(TStringBuilder() << ReceivedResults << '/' << Info->Type.TotalPartCount())},
            {"ErrorReason", errorReason});

        if (status != NKikimrProto::OK) {
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Start Fallback strategy from handling VPatchResult",
                {"marker", "BPPA24"},
                {"ReceivedResults", TStringBuilder() << ReceivedResults << '/' << Info->Type.TotalPartCount()});
            StartFallback();
            return;
        }

        bool hasQuorum;
        if (Info->Type.GetErasure() == TErasureType::ErasureMirror3dc) {
            Y_ABORT_UNLESS(subgroupIdx < 32);
            SuccessfulVPatchResultsMask |= ui32{1} << subgroupIdx;
            hasQuorum = NVPatch::HasMirror3dcQuorum(*Info, SuccessfulVPatchResultsMask);
        } else {
            hasQuorum = ReceivedResults == Info->Type.TotalPartCount();
        }
        if (hasQuorum) {
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Got successful quorum, make own success response",
                {"marker", "BPPA25"});
            ReplyAndDie(NKikimrProto::OK);
        }
    }

    bool VerifyPartPlacementForMirror3dc() const {
        ui32 subgroupMask = 0;
        for (const TPartPlacement& placement : FoundParts) {
            Y_ABORT_UNLESS(placement.VDiskIdxInSubgroup < 32);
            subgroupMask |= ui32{1} << placement.VDiskIdxInSubgroup;
        }
        const bool hasQuorum = NVPatch::HasMirror3dcQuorum(*Info, subgroupMask);
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "VerifyPartPlacement {mirror-3-dc}",
            {"marker", "BPPA00"},
            {"SubgroupMask", subgroupMask},
            {"HasQuorum", hasQuorum});
        return hasQuorum;
    }

    bool VerifyPartPlacement() const {
        if (Info->Type.GetErasure() == TErasureType::ErasureMirror3dc) {
            return VerifyPartPlacementForMirror3dc();
        } else {
            TSubgroupPartLayout layout;
            for (auto &placement : FoundParts) {
                YDB_LOG_PATCH_LOG(PRI_TRACE, "Get part",
                    {"marker", "BPPA31"},
                    {"SubgroupIdx", (ui32)placement.VDiskIdxInSubgroup},
                    {"PartId", (ui32)placement.PartId});
                layout.AddItem(placement.VDiskIdxInSubgroup, placement.PartId - 1, Info->Type);
            }
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "VerifyPartPlacement",
                {"marker", "BPPA21"},
                {"EffectiveReplicas", layout.CountEffectiveReplicas(Info->Type)},
                {"TotalPartount", Info->Type.TotalPartCount()});
            return layout.CountEffectiveReplicas(Info->Type) == Info->Type.TotalPartCount();
        }
    }

    void SendStopDiffs() {
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Send stop diffs",
                {"marker", "BPPA18"});
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVPatchDiff>> events;
        for (ui32 subgroupIdx = 0; subgroupIdx < VDisks.size(); ++subgroupIdx) {
            if (!ErrorResponseFlags[subgroupIdx] && !EmptyResponseFlags[subgroupIdx] && ReceivedResponseFlags[subgroupIdx]) {
                std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> ev = std::make_unique<TEvBlobStorage::TEvVPatchDiff>(
                        OriginalId, PatchedId, VDisks[subgroupIdx], 0, Deadline, subgroupIdx);
                ev->SetForceEnd();
                ForceStopFlags[subgroupIdx] = true;
                events.emplace_back(std::move(ev));
                YDB_LOG_PATCH_LOG(PRI_DEBUG, "Send stop message",
                    {"marker", "BPPA19"},
                    {"VDiskIdxInSubgroup", subgroupIdx},
                    {"VDiskId", VDisks[subgroupIdx]});
            }
        }
        for (auto& ev : events) {
            const ui64 cookie = ev->Record.GetCookie();
            SendToQueue(std::move(ev), cookie);
        }
    }

    bool WithXorDiffs() const {
        return Info->Type.ErasureFamily() != TErasureType::ErasureMirror;
    }

    void SendDiffs(const TStackVec<TPartPlacement, TypicalPartsInBlob> &placement) {
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVPatchDiff>> events;

        TPartDiffSet diffSet;
        TVector<TDiff> diffs;
        diffs.reserve(DiffCount);
        for (ui32 diffIdx = 0; diffIdx < DiffCount; ++diffIdx) {
            diffs.emplace_back(Diffs[diffIdx].Buffer, Diffs[diffIdx].Offset, false, false);
        }
        Info->Type.SplitDiffs(TErasureType::CrcModeNone, OriginalId.BlobSize(), diffs, diffSet);

        ui32 dataParts = Info->Type.DataParts();
        ui32 dataPartCount = 0;
        TStackVec<TPartPlacement, TypicalPartsInBlob> parityPlacements;
        if (Info->Type.ErasureFamily() != TErasureType::ErasureMirror) {
            for (const TPartPlacement &partPlacement : placement) {
                if (partPlacement.PartId <= dataParts) {
                    dataPartCount++;
                } else {
                    parityPlacements.emplace_back(partPlacement);
                }
            }
        }

        for (const TPartPlacement &partPlacement : placement) {
            ui32 idxInSubgroup = partPlacement.VDiskIdxInSubgroup;
            // ui32 patchedPartId = partPlacement.PartId;
            Y_VERIFY_S(idxInSubgroup < VDisks.size(), "vdisidxInSubgroupkIdx# " << idxInSubgroup << "/" << VDisks.size());

            Y_ABORT_UNLESS(Info->GetIdxInSubgroup(VDisks[idxInSubgroup], OriginalId.Hash()) == idxInSubgroup);
            ui32 patchedIdxInSubgroup = Info->GetIdxInSubgroup(VDisks[idxInSubgroup], PatchedId.Hash());
            if (patchedIdxInSubgroup != idxInSubgroup) {
                // now only mirror3dc has this case (has 9 vdisks instead of 4 or 8)
                Y_ABORT_UNLESS(Info->Type.GetErasure() == TErasureType::ErasureMirror3dc);
                // patchedPartId = 1 + patchedIdxInSubgroup / 3;;
            }

            ReceivedResponseFlags[idxInSubgroup] = false;
            TLogoBlobID originalPartBlobId(OriginalId, partPlacement.PartId);
            TLogoBlobID partchedPartBlobId(PatchedId, partPlacement.PartId);

            ui32 waitedXorDiffs = (partPlacement.PartId > dataParts)  ? dataPartCount : 0;
            auto ev = std::make_unique<TEvBlobStorage::TEvVPatchDiff>(originalPartBlobId, partchedPartBlobId,
                VDisks[idxInSubgroup], waitedXorDiffs, Deadline, idxInSubgroup);

            ui32 diffForPartIdx = 0;
            if (Info->Type.ErasureFamily() != TErasureType::ErasureMirror) {
                diffForPartIdx = partPlacement.PartId - 1;
            }
            auto &diffsForPart = diffSet.PartDiffs[diffForPartIdx].Diffs;
            for (auto &diff : diffsForPart) {
                ev->AddDiff(diff.Offset, diff.Buffer);

                YDB_LOG_PATCH_LOG(PRI_TRACE, "Add Diff",
                    {"marker", "BPPA35"},
                    {"Offset", diff.Offset},
                    {"BufferSize", diff.Buffer.Size()});
            }

            for (const TPartPlacement &parity : parityPlacements) {
                ev->AddXorReceiver(VDisks[parity.VDiskIdxInSubgroup], parity.PartId);
            }
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Send TEvVPatchDiff",
                {"marker", "BPPA20"},
                {"VDiskIdxInSubgroup", idxInSubgroup},
                {"VDiskId", VDisks[idxInSubgroup]},
                {"PatchedVDiskIdxInSubgroup", patchedIdxInSubgroup},
                {"PartId", (ui64)partPlacement.PartId},
                {"DiffsForPart", diffsForPart.size()},
                {"ParityPlacements", parityPlacements.size()},
                {"WaitedXorDiffs", waitedXorDiffs});
            events.push_back(std::move(ev));
        }
        for (auto& ev : events) {
            const ui64 cookie = ev->Record.GetCookie();
            SendToQueue(std::move(ev), cookie);
        }
        SendStopDiffs();
        ReceivedResponseFlags.assign(VDisks.size(), false);
    }

    void SendDiffs(const TStackVec<bool, TypicalPartsInBlob> &inPrimary,
            const TStackVec<ui32, TypicalHandoffCount> &choosenHandoffForParts)
    {
        ui32 handoffPartIdx = 0;
        TStackVec<ui32, TypicalPartsInBlob> vdiskIdxForParts(Info->Type.TotalPartCount());
        for (ui32 partIdx = 0; partIdx < Info->Type.TotalPartCount(); ++partIdx) {
            vdiskIdxForParts[partIdx] = partIdx;
            if (!inPrimary[partIdx]) {
                vdiskIdxForParts[partIdx] = choosenHandoffForParts[handoffPartIdx];
                handoffPartIdx++;
            }
        }
        TStackVec<TPartPlacement, TypicalPartsInBlob> placements;
        ui32 dataParts = Info->Type.DataParts();
        for (ui32 partIdx = 0; partIdx < Info->Type.TotalPartCount(); ++partIdx) {
            ui32 vdiskIdx = vdiskIdxForParts[partIdx];
            Y_VERIFY_S(vdiskIdx == partIdx || vdiskIdx >= dataParts, "vdiskIdx# " << vdiskIdx << " partIdx# " << partIdx);
            placements.push_back(TPartPlacement{static_cast<ui8>(vdiskIdx), static_cast<ui8>(partIdx + 1)});
            SentVPatchDiff++;
        }
        SendDiffs(placements);
    }

    void StartMovedPatch() {
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Start Moved strategy",
            {"marker", "BPPA09"},
            {"SentStarts", SentStarts});
        // ScheduleWakeUp(StartTime, MovedPatchTag);
        Become(&TBlobStorageGroupPatchRequest::MovedPatchState);
        IsMovedPatch = true;
        std::optional<ui32> subgroupIdx = 0;
        ReceivedResponseFlags.resize(VDisks.size(), false);
        ErrorResponseFlags.resize(VDisks.size(), false);
        EmptyResponseFlags.resize(VDisks.size(), false);
        ForceStopFlags.resize(VDisks.size(), false);
        SlowFlags.resize(VDisks.size(), false);

        if (OkVDisksWithParts) {
            ui32 okVDiskIdx = RandomNumber<ui32>(OkVDisksWithParts.size());
            subgroupIdx = OkVDisksWithParts[okVDiskIdx];
        } else {
            ui64 worstNs = 0;
            ui64 nextToWorstNs = 0;
            i32 worstSubGroubIdx = -1;
            GetWorstPredictedDelaysNs(NKikimrBlobStorage::EVDiskQueueId::PutAsyncBlob, &worstNs, &nextToWorstNs, &worstSubGroubIdx);
            if (worstNs > nextToWorstNs * 2) {
                SlowFlags[worstSubGroubIdx] = true;
                HasSlowVDisk = true;
            }
            if (HasSlowVDisk) {
                TStackVec<ui32, TypicalDisksInSubring> goodDisks;
                for (ui32 idx = 0; idx < VDisks.size(); ++idx) {
                    if (!SlowFlags[idx] && !ErrorResponseFlags[idx]) {
                        goodDisks.push_back(idx);
                    }
                }
                if (goodDisks.size()) {
                    ui32 okVDiskIdx = RandomNumber<ui32>(goodDisks.size());
                    subgroupIdx = goodDisks[okVDiskIdx];
                }
            }
        }
        if (!subgroupIdx) {
            subgroupIdx = RandomNumber<ui32>(Info->Type.TotalPartCount());
        }
        TVDiskID vDisk = Info->GetVDiskInSubgroup(*subgroupIdx, OriginalId.Hash());
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVMovedPatch>> events;

        ui64 cookie = ((ui64)OriginalId.Hash() << 32) | PatchedId.Hash();
        events.emplace_back(new TEvBlobStorage::TEvVMovedPatch(OriginalGroupId.GetRawId(), Info->GroupID.GetRawId(),
                OriginalId, PatchedId, vDisk, false, cookie, Deadline));
        events.back()->Orbit = std::move(Orbit);
        for (ui64 diffIdx = 0; diffIdx < DiffCount; ++diffIdx) {
            auto &diff = Diffs[diffIdx];
            events.back()->AddDiff(diff.Offset, diff.Buffer);
        }
        for (auto& ev : events) {
            const ui64 cookie = ev->Record.GetCookie();
            SendToQueue(std::move(ev), cookie);
        }
    }

    void StartNaivePatch() {
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Start Naive strategy",
            {"marker", "BPPA07"});
        Become(&TBlobStorageGroupPatchRequest::NaiveState);
        auto get = std::make_unique<TEvBlobStorage::TEvGet>(OriginalId, 0, OriginalId.BlobSize(), Deadline,
            NKikimrBlobStorage::AsyncRead);
        get->Orbit = std::move(Orbit);
        if (OriginalGroupId == Info->GroupID) {
            SendToProxy(std::move(get), PatchedId.Hash(), Span.GetTraceId());
        } else {
            get->IsProxySubrequest = true;
            SendToBSProxy(SelfId(), OriginalGroupId, get.release(), PatchedId.Hash(), Span.GetTraceId());
        }
    }

    void StartFallback() {
        Mon->PatchesWithFallback->Inc();
        if (WithMovingPatchRequestToStaticNode && UseVPatch && !IsSecured && !IsMovedPatch) {
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Start Moved strategy from fallback",
                {"marker", "BPPA05"});
            StartMovedPatch();
        } else {
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Start Naive strategy from fallback",
                {"marker", "BPPA06"},
                {"WithMovingPatchRequestToStaticNode", WithMovingPatchRequestToStaticNode},
                {"UseVPatch", UseVPatch});
            StartNaivePatch();
        }
    }

    void StartVPatch() {
        StageStart = TActivationContext::Now();
        Become(&TBlobStorageGroupPatchRequest::VPatchState);
        ReceivedResponseFlags.assign(VDisks.size(), false);
        ErrorResponseFlags.assign(VDisks.size(), false);
        EmptyResponseFlags.assign(VDisks.size(), false);
        ForceStopFlags.assign(VDisks.size(), false);
        SlowFlags.assign(VDisks.size(), false);

        ui64 worstNs = 0;
        ui64 nextToWorstNs = 0;
        i32 worstSubGroubIdx = -1;
        GetWorstPredictedDelaysNs(NKikimrBlobStorage::EVDiskQueueId::GetFastRead, &worstNs, &nextToWorstNs, &worstSubGroubIdx);
        if (worstNs > nextToWorstNs * 2) {
            SlowFlags[worstSubGroubIdx] = true;
            HasSlowVDisk = true;
        }

        TDeque<std::unique_ptr<TEvBlobStorage::TEvVPatchStart>> events;
        for (ui32 idx = 0; idx < VDisks.size(); ++idx) {
            if (!SlowFlags[idx]) {
                std::unique_ptr<TEvBlobStorage::TEvVPatchStart> ev = std::make_unique<TEvBlobStorage::TEvVPatchStart>(
                        OriginalId, PatchedId, VDisks[idx], Deadline, idx, true);
                events.emplace_back(std::move(ev));
                SentStarts++;
            }
        }

        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Start VPatch strategy",
            {"marker", "BPPA08"},
            {"SentStarts", SentStarts});

        for (auto& ev : events) {
            const ui64 cookie = ev->Record.GetCookie();
            SendToQueue(std::move(ev), cookie);
        }
    }

    bool FindHandoffs(const TStackVec<TStackVec<ui32, TypicalHandoffCount>, TypicalPartsInBlob>& handoffForParts,
            const TStackVec<ui32, TypicalPartsInBlob> &handoffParts,
            TStackVec<ui32, TypicalHandoffCount> *choosenHandoffForParts, ui8 depth = 0)
    {
        auto &choosen = *choosenHandoffForParts;
        Y_DEBUG_ABORT_UNLESS(choosen.size() == handoffParts.size());
        if (depth >= handoffParts.size()) {
            return true;
        }
        ui32 partIdx = handoffParts[depth];
        for (ui32 idx = 0; idx < handoffForParts[partIdx].size(); ++idx) {
            Y_DEBUG_ABORT_UNLESS(depth < choosen.size());
            choosen[depth] = handoffForParts[partIdx][idx];
            bool isCorrect = true;
            for (ui32 prevDepth = 0; prevDepth < depth; ++prevDepth) {
                Y_DEBUG_ABORT_UNLESS(prevDepth < choosen.size());
                isCorrect &= (choosen[depth] != choosen[prevDepth]);
            }
            bool hasAnswer = false;
            if (isCorrect) {
                hasAnswer = FindHandoffs(handoffForParts, handoffParts, choosenHandoffForParts, depth + 1);
            }
            if (hasAnswer) {
                return true;
            }
        }
        return false;
    }

    TString ConvertFoundPartsToString() const {
        TStringBuilder str;
        str << "[";
        for (auto &a : FoundParts) {
            str << a.ToString() << ' ';
        }
        str << ']';
        return str;
    }

    bool ContinueVPatchForMirror3dc() {
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Continue VPatch {mirror-3-dc}",
            {"marker", "BPPA10"});
        TStackVec<TPartPlacement, TypicalPartsInBlob> placements;
        ui32 availableSubgroupMask = 0;
        for (const TPartPlacement& placement : FoundParts) {
            Y_ABORT_UNLESS(placement.VDiskIdxInSubgroup < 32);
            availableSubgroupMask |= ui32{1} << placement.VDiskIdxInSubgroup;
        }

        const ui32 selectedSubgroupMask = NVPatch::SelectMirror3dcQuorum(*Info, availableSubgroupMask);
        ui32 pendingSubgroupMask = selectedSubgroupMask;
        for (const TPartPlacement& placement : FoundParts) {
            const ui32 bit = ui32{1} << placement.VDiskIdxInSubgroup;
            if (pendingSubgroupMask & bit) {
                pendingSubgroupMask &= ~bit;
                placements.push_back(placement);
            }
        }
        if (selectedSubgroupMask) {
            Y_ABORT_UNLESS(!pendingSubgroupMask);
            SentVPatchDiff += placements.size();
            SendDiffs(placements);
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Found quorum {mirror-3-dc}",
                {"marker", "BPPA14"},
                {"AvailableSubgroupMask", availableSubgroupMask},
                {"SelectedSubgroupMask", selectedSubgroupMask},
                {"PlacementCount", placements.size()});
            return true;
        }
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Didn't find quorum {mirror-3-dc}",
            {"marker", "BPPA13"},
            {"AvailableSubgroupMask", availableSubgroupMask});
        return false;
    }

    bool ContinueVPatch() {
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Continue VPatch strategy",
            {"marker", "BPPA15"},
            {"FoundParts", ConvertFoundPartsToString()});
        StageStart = TActivationContext::Now();
        IsContinuedVPatch = true;

        ui64 worstNs = 0;
        ui64 nextToWorstNs = 0;
        i32 worstSubGroubIdx = -1;
        GetWorstPredictedDelaysNs(NKikimrBlobStorage::EVDiskQueueId::GetFastRead, &worstNs, &nextToWorstNs, &worstSubGroubIdx);
        if (worstNs > nextToWorstNs * 2) {
            SlowFlags[worstSubGroubIdx] = true;
            HasSlowVDisk = true;
        }

        if (Info->Type.GetErasure() == TErasureType::ErasureMirror3dc) {
            return ContinueVPatchForMirror3dc();
        }

        TStackVec<bool, TypicalPartsInBlob> inPrimary;
        TStackVec<TStackVec<ui32, TypicalHandoffCount>, TypicalPartsInBlob> handoffForParts;

        inPrimary.resize(Info->Type.TotalPartCount());
        handoffForParts.resize(inPrimary.size());

        for (auto &[subgroupIdx, partId] : FoundParts) {
            if (SlowFlags[subgroupIdx]) {
                continue;
            }
            if (subgroupIdx == partId - 1) {
                inPrimary[partId - 1] = true;
            } else {
                handoffForParts[partId - 1].push_back(subgroupIdx);
            }
        }

        TStackVec<ui32, TypicalPartsInBlob> handoffParts;
        for (ui32 idx = 0; idx < inPrimary.size(); ++idx) {
            if (!inPrimary[idx]) {
                handoffParts.push_back(idx);
            }
        }

        TStackVec<ui32, TypicalHandoffCount> choosenHandoffForParts(handoffParts.size());
        if (handoffParts.size()) {
            bool find = FindHandoffs(handoffForParts, handoffParts, &choosenHandoffForParts);
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Find handoff parts",
                {"marker", "BPPA16"},
                {"HandoffParts", FormatList(handoffParts)},
                {"FoundParts", ConvertFoundPartsToString()},
                {"choosenHandoffForParts", FormatList(choosenHandoffForParts)},
                {"IsPrimary", FormatList(inPrimary)});
            if (!find) {
                Mon->VPatchContinueFailed->Inc();
                return false;
            }
        }

        SendDiffs(inPrimary, choosenHandoffForParts);
        return true;
    }

    void StopVPatch() {
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Stop VPatch strategy",
            {"marker", "BPPA17"});
        SendStopDiffs();
        ReceivedResponseFlags.assign(VDisks.size(), false);
    }

    bool CheckDiffs() {
        for (ui32 diffIdx = 0; diffIdx < DiffCount; ++diffIdx) {
            bool ok = Diffs[diffIdx].Offset < OriginalId.BlobSize();
            ok &= Diffs[diffIdx].Offset + Diffs[diffIdx].Buffer.size() <= OriginalId.BlobSize();
            if (!ok) {
                TStringBuilder str;
                str << "Diff at index " << diffIdx << " went beyound the blob;"
                    << " BlobSize# " << OriginalId.BlobSize()
                    << " DiffStart# " << Diffs[diffIdx].Offset
                    << " DiffEnd# " << Diffs[diffIdx].Offset + Diffs[diffIdx].Buffer.size() << Endl;
                ErrorReason = str;
                return false;
            }
        }
        for (ui32 diffIdx = 1; diffIdx < DiffCount; ++diffIdx) {
            ui32 prevIdx = diffIdx - 1;
            bool ok = Diffs[prevIdx].Offset + Diffs[prevIdx].Buffer.size() <= Diffs[diffIdx].Offset;
            if (!ok) {
                TStringBuilder str;
                str << "the end of the diff at index " << prevIdx << " righter than"
                    << " the start of the diff at index " << prevIdx << ';'
                    << " PrevDiffEnd# " << Diffs[prevIdx].Offset + Diffs[prevIdx].Buffer.size()
                    << " DiffStart# " << Diffs[diffIdx].Offset << Endl;
                ErrorReason = str;
                return false;
            }
        }
        return true;
    }

    void Bootstrap() override {
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "Actor bootstrapped",
            {"marker", "BPPA01"});
        Schedule(TDuration::MicroSeconds(60'000'000), new TEvents::TEvWakeup(NeverTag));

        TLogoBlobID truePatchedBlobId = PatchedId;
        bool result = true;
        if (Info->Type.ErasureFamily() == TErasureType::ErasureParityBlock) {
            result = TEvBlobStorage::TEvPatch::GetBlobIdWithSamePlacement(OriginalId, &truePatchedBlobId,
                    MaskForCookieBruteForcing, OriginalGroupId.GetRawId(), Info->GroupID.GetRawId());
            if (result && PatchedId != truePatchedBlobId) {
                TStringBuilder str;
                str << "PatchedId wasn't from TEvBlobStorage::TEvPatch::GetBlobIdWithSamePlacement;";
                str << " OriginalId# " << OriginalId;
                str << " PatchedId# " << PatchedId;
                ErrorReason = str;
                ReplyAndDie(NKikimrProto::ERROR);
                return;
            }
        }

        if (!CheckDiffs()) {
            ReplyAndDie(NKikimrProto::ERROR);
            return;
        }

        Info->PickSubgroup(OriginalId.Hash(), &VDisks, nullptr);
        IsSecured = (Info->GetEncryptionMode() != TBlobStorageGroupInfo::EEM_NONE);

        if (Info->Type.GetErasure() == TErasureType::ErasureMirror3dc) {
            // Both VPatch and VMovedPatch require NORMAL; otherwise use ordinary Get/Put.
            UseVPatch &= Info->GetMirror3dcState().State == NKikimrBlobStorage::TGroupState::NORMAL;
        }

        IsGoodPatchedBlobId = result;
        IsAllowedErasure = (Info->Type.ErasureFamily() == TErasureType::ErasureParityBlock
                && Info->Type.GetErasure() != TErasureType::Erasure8Plus2Block)
                || Info->Type.GetErasure() == TErasureType::ErasureNone
                || Info->Type.GetErasure() == TErasureType::ErasureMirror3dc;
        if (EnableVPatchForTesting && IsGoodPatchedBlobId && IsAllowedErasure && UseVPatch
                && OriginalGroupId == Info->GroupID && !IsSecured) {
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Start VPatch strategy from bootstrap",
                {"marker", "BPPA03"});
            StartVPatch();
        } else {
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Start Fallback strategy from bootstrap",
                {"marker", "BPPA04"},
                {"IsGoodPatchedBlobId", IsGoodPatchedBlobId},
                {"IsAllowedErasure", IsAllowedErasure},
                {"UseVPatch", UseVPatch},
                {"IsSameGroup", OriginalGroupId == Info->GroupID},
                {"IsSecured", IsSecured});
            StartFallback();
        }
    }

    void GetWorstPredictedDelaysNs(NKikimrBlobStorage::EVDiskQueueId queueId,
            ui64 *outWorstNs, ui64 *outNextToWorstNs, i32 *outWorstSubgroupIdx) const
    {
        *outWorstSubgroupIdx = -1;
        *outWorstNs = 0;
        *outNextToWorstNs = 0;
        for (ui32 diskIdx = 0; diskIdx < VDisks.size(); ++diskIdx) {
            ui64 predictedNs = GroupQueues->GetPredictedDelayNsByOrderNumber(diskIdx, queueId);;
            if (predictedNs > *outWorstNs) {
                *outNextToWorstNs = *outWorstNs;
                *outWorstNs = predictedNs;
                *outWorstSubgroupIdx = diskIdx;
            } else if (predictedNs > *outNextToWorstNs) {
                *outNextToWorstNs = predictedNs;
            }
        }
    }

    void SetSlowDisks() {
        for (ui32 idx = 0; idx < SlowFlags.size(); ++idx) {
            SlowFlags[idx] = !ReceivedResponseFlags[idx] && !EmptyResponseFlags[idx] && !ErrorResponseFlags[idx];
            if (SlowFlags[idx]) {
                HasSlowVDisk = true;
            }
        }
    }

    template <ui64 ExpectedTag>
    void HandleWakeUp(TEvents::TEvWakeup::TPtr &ev) {
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "HandleWakeUp",
            {"marker", "BPPA36"},
            {"ExpectedTag", ToString(ExpectedTag)},
            {"ReceivedTag", ToString(ev->Get()->Tag)});
        if (ev->Get()->Tag == ExpectedTag) {
            SetSlowDisks();
            StartFallback();
        }
        if (ev->Get()->Tag == NeverTag) {
            SetSlowDisks();
            StartFallback();
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Found NeverTag wake up",
                {"marker", "BPPA40"},
                {"ExpectedTag", ToString(ExpectedTag)});
        }
    }

    void HandleVPatchWakeUp(TEvents::TEvWakeup::TPtr &ev) {
        ui64 expectedTag = (IsContinuedVPatch ? VPatchDiffTag : VPatchStartTag);
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "HandleWakeUp",
            {"marker", "BPPA37"},
            {"ExpectedTag", ToString(expectedTag)},
            {"ReceivedTag", ToString(ev->Get()->Tag)});
        if (ev->Get()->Tag == expectedTag) {
            SetSlowDisks();
            StartFallback();
        }
        if (ev->Get()->Tag == NeverTag) {
            SetSlowDisks();
            StartFallback();
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Found NeverTag wake up",
                {"marker", "BPPA41"},
                {"ExpectedTag", ToString(expectedTag)});
        }
    }

    void HandleNeverTagWakeUp(TEvents::TEvWakeup::TPtr &ev) {
        YDB_LOG_PATCH_LOG(PRI_DEBUG, "HandleWakeUp",
            {"marker", "BPPA42"},
            {"ExpectedTag", ToString(NeverTag)},
            {"ReceivedTag", ToString(ev->Get()->Tag)});
        if (ev->Get()->Tag == NeverTag) {
            YDB_LOG_PATCH_LOG(PRI_DEBUG, "Found NeverTag wake up in naive state",
                {"marker", "BPPA43"});
            ReplyAndDie(NKikimrProto::DEADLINE);
        }
    }

    STATEFN(NaiveState) {
        if (ProcessEvent(ev)) {
            return;
        }
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobStorage::TEvGetResult, Handle);
            hFunc(TEvBlobStorage::TEvPutResult, Handle);

            IgnoreFunc(TEvents::TEvWakeup);
            //hFunc(TEvents::TEvWakeup, HandleWakeUp<NeverTag>);
            IgnoreFunc(TEvBlobStorage::TEvVPatchResult);
            IgnoreFunc(TEvBlobStorage::TEvVPatchFoundParts);
            IgnoreFunc(TEvBlobStorage::TEvVMovedPatchResult);
        default:
            Y_FAIL_S("Received unknown event " << TypeName(*ev->GetBase()));
        };
    }

    STATEFN(MovedPatchState) {
        if (ProcessEvent(ev)) {
            return;
        }
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobStorage::TEvVMovedPatchResult, Handle);
            hFunc(TEvents::TEvWakeup, HandleWakeUp<MovedPatchTag>);
            IgnoreFunc(TEvBlobStorage::TEvVPatchResult);
            IgnoreFunc(TEvBlobStorage::TEvVPatchFoundParts);
        default:
            Y_FAIL_S("Received unknown event " << TypeName(*ev->GetBase()));
        };
    }

    STATEFN(VPatchState) {
        if (ProcessEvent(ev)) {
            return;
        }
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobStorage::TEvVPatchFoundParts, Handle);
            hFunc(TEvBlobStorage::TEvVPatchResult, Handle);
            hFunc(TEvents::TEvWakeup, HandleVPatchWakeUp);
        default:
            Y_FAIL_S("Received unknown event " << TypeName(*ev->GetBase()));
        };
    }
};

IActor* CreateBlobStorageGroupPatchRequest(TBlobStorageGroupPatchParameters params) {
    return new TBlobStorageGroupPatchRequest(params);
}

}//NKikimr
