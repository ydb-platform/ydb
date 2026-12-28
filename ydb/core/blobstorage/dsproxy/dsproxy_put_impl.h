#pragma once

#include "dsproxy.h"
#include "dsproxy_blackboard.h"
#include "dsproxy_mon.h"
#include "dsproxy_strategy_accelerate_put.h"
#include "dsproxy_strategy_accelerate_put_m3dc.h"
#include "dsproxy_strategy_restore.h"
#include "dsproxy_strategy_put_m3dc.h"
#include "dsproxy_strategy_put_m3of4.h"
#include "request_history.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <util/generic/set.h>

namespace NKikimr {

class TStrategyBase;

class TPutImpl {
public:
    using TPutResultVec = TBatchedVec<std::pair<ui64, std::unique_ptr<TEvBlobStorage::TEvPutResult>>>;

    using TPutEvent = std::variant<std::unique_ptr<TEvBlobStorage::TEvVPut>,
                                   std::unique_ptr<TEvBlobStorage::TEvVMultiPut>>;

private:
    TBlobStorageGroupInfo::TServiceIds VDisksSvc;
    TBlobStorageGroupInfo::TVDiskIds VDisksId;

    const TIntrusivePtr<TBlobStorageGroupInfo> Info;

    TBlackboard Blackboard;
    TBatchedVec<bool> IsDone;
    TBatchedVec<bool> WrittenBeyondBarrier;
    TStorageStatusFlags StatusFlags;
    float ApproximateFreeSpaceShare;
    TIntrusivePtr<TBlobStorageGroupProxyMon> Mon;
    ui32 HandoffPartsSent = 0;
    ui32 VPutRequests = 0;
    ui32 VPutResponses = 0;
    ui32 VMultiPutRequests = 0;
    ui32 VMultiPutResponses = 0;
    NActors::NLog::EPriority ResultPriority = NActors::NLog::PRI_DEBUG;
    const TMirror3dcPutOptions Mirror3dcPutOptions;
    bool EnableChecksumCalcAndValidation = false;

    const TEvBlobStorage::TEvPut::ETactic Tactic;

    const TAccelerationParams AccelerationParams;

    struct TBlobInfo {
        TLogoBlobID BlobId;
        TRope Buffer;
        ui64 BufferSize;
        TActorId Recipient;
        ui64 Cookie;
        NLWTrace::TOrbit Orbit;
        bool Replied = false;
        bool IssueKeepFlag = false;
        bool IgnoreBlock = false;
        bool AlreadyEncrypted = false;
        bool IsZeroEntry = false;
        bool IsProxySubrequest = false;
        std::vector<std::pair<ui64, ui32>> ExtraBlockChecks;
        TWriteSource WriteSource;
        NKikimrBlobStorage::TDataKind::E DataKind = NKikimrBlobStorage::TDataKind::USER;
        NWilson::TSpan Span;
        std::shared_ptr<TEvBlobStorage::TExecutionRelay> ExecutionRelay;
        TInstant Deadline;
        std::optional<TMessageRelevanceWatcher> ExternalRelevanceWatcher;

        TBlobInfo(TEvBlobStorage::TEvPut&& msg, TActorId recipient, ui64 cookie, NWilson::TTraceId traceId, bool single)
            : BlobId(msg.Id)
            , Buffer(std::move(msg.Buffer))
            , BufferSize(Buffer.size())
            , Recipient(recipient)
            , Cookie(cookie)
            , Orbit(std::move(msg.Orbit))
            , IssueKeepFlag(msg.IssueKeepFlag)
            , IgnoreBlock(msg.IgnoreBlock)
            , AlreadyEncrypted(msg.AlreadyEncrypted)
            , IsZeroEntry(msg.IsZeroEntry)
            , IsProxySubrequest(msg.IsProxySubrequest)
            , ExtraBlockChecks(std::move(msg.ExtraBlockChecks))
            , WriteSource(msg.WriteSource)
            , DataKind(msg.DataKind)
            , Span(single ? NWilson::TSpan() : NWilson::TSpan(TWilson::BlobStorage, std::move(traceId), "DSProxy.Put.Blob"))
            , ExecutionRelay(std::move(msg.ExecutionRelay))
            , Deadline(msg.Deadline)
            , ExternalRelevanceWatcher(std::move(msg.ExternalRelevanceWatcher))
        {}

        void Output(IOutputStream& s) const {
            s << BlobId;
            if (!ExtraBlockChecks.empty()) {
                s << "{";
                for (auto it = ExtraBlockChecks.begin(); it != ExtraBlockChecks.end(); ++it) {
                    if (it != ExtraBlockChecks.begin()) {
                        s << ", ";
                    }
                    s << it->first << ":" << it->second;
                }
                s << "}";
            }
        }

        TString ToString() const {
            TStringStream s;
            Output(s);
            return s.Str();
        }
    };

    THistory History;

    TBatchedVec<TBlobInfo> Blobs;
    std::unordered_map<TLogoBlobID, size_t> BlobMap;

    friend class TBlobStorageGroupPutRequest;

    friend void ::Out<TBlobInfo>(IOutputStream&, const TBlobInfo&);

public:
    TPutImpl(const TIntrusivePtr<TBlobStorageGroupInfo> &info, const TIntrusivePtr<TGroupQueues> &state,
            TEvBlobStorage::TEvPut *ev, const TIntrusivePtr<TBlobStorageGroupProxyMon> &mon,
            TMirror3dcPutOptions mirror3dcPutOptions, TActorId recipient, ui64 cookie, NWilson::TTraceId traceId,
            const TAccelerationParams& accelerationParams, bool enableChecksumCalcAndValidation)
        : Info(info)
        , Blackboard(info, state, ev->HandleClass, NKikimrBlobStorage::EGetHandleClass::AsyncRead)
        , IsDone(1)
        , WrittenBeyondBarrier(1)
        , StatusFlags(0)
        , ApproximateFreeSpaceShare(0.f)
        , Mon(mon)
        , Mirror3dcPutOptions(mirror3dcPutOptions)
        , EnableChecksumCalcAndValidation(enableChecksumCalcAndValidation)
        , Tactic(ev->Tactic)
        , AccelerationParams(accelerationParams)
        , History(Info)
    {
        WrittenBeyondBarrier[0] = ev->WrittenBeyondBarrier;
        BlobMap.emplace(ev->Id, Blobs.size());
        Blobs.emplace_back(std::move(*ev), recipient, cookie, std::move(traceId), /*single=*/ true);

        auto& blob = Blobs.back();
        LWPROBE(DSProxyBlobPutTactics, blob.BlobId.TabletID(), Info->GroupID.GetRawId(), blob.BlobId.ToString(), Tactic,
            NKikimrBlobStorage::EPutHandleClass_Name(GetPutHandleClass()));
    }

    TPutImpl(const TIntrusivePtr<TBlobStorageGroupInfo> &info, const TIntrusivePtr<TGroupQueues> &state,
            TBatchedVec<TEvBlobStorage::TEvPut::TPtr> &events, const TIntrusivePtr<TBlobStorageGroupProxyMon> &mon,
            NKikimrBlobStorage::EPutHandleClass putHandleClass, TEvBlobStorage::TEvPut::ETactic tactic,
            TMirror3dcPutOptions mirror3dcPutOptions, const TAccelerationParams& accelerationParams, bool enableChecksumCalcAndValidation)
        : Info(info)
        , Blackboard(info, state, putHandleClass, NKikimrBlobStorage::EGetHandleClass::AsyncRead)
        , IsDone(events.size())
        , WrittenBeyondBarrier(events.size())
        , StatusFlags(0)
        , ApproximateFreeSpaceShare(0.f)
        , Mon(mon)
        , Mirror3dcPutOptions(mirror3dcPutOptions)
        , EnableChecksumCalcAndValidation(enableChecksumCalcAndValidation)
        , Tactic(tactic)
        , AccelerationParams(accelerationParams)
        , History(Info)
    {
        Y_ABORT_UNLESS(events.size(), "TEvPut vector is empty");

        for (auto &ev : events) {
            auto& msg = *ev->Get();
            Y_ABORT_UNLESS(msg.HandleClass == putHandleClass);
            Y_ABORT_UNLESS(msg.Tactic == tactic);
            BlobMap.emplace(msg.Id, Blobs.size());
            WrittenBeyondBarrier[Blobs.size()] = msg.WrittenBeyondBarrier;
            Blobs.emplace_back(std::move(msg), ev->Sender, ev->Cookie, std::move(ev->TraceId), /*single=*/ false);

            auto& blob = Blobs.back();
            LWPROBE(DSProxyBlobPutTactics, blob.BlobId.TabletID(), Info->GroupID.GetRawId(), blob.BlobId.ToString(), Tactic,
                NKikimrBlobStorage::EPutHandleClass_Name(GetPutHandleClass()));
        }

        Y_ABORT_UNLESS(Blobs.size());
        Y_ABORT_UNLESS(Blobs.size() <= MaxBatchedPutRequests);
    }

    NKikimrBlobStorage::EPutHandleClass GetPutHandleClass() const {
        return Blackboard.PutHandleClass;
    }

    ui32 GetHandoffPartsSent() const {
        return HandoffPartsSent;
    }

    void GenerateInitialRequests(TLogContext &logCtx, TBatchedVec<TStackVec<TRope, TypicalPartsInBlob>>& partSets) {
        Y_UNUSED(logCtx);
        Y_VERIFY_S(partSets.size() == Blobs.size(), "partSets.size# " << partSets.size()
                << " Blobs.size# " << Blobs.size());
        const ui32 totalParts = Info->Type.TotalPartCount();
        for (size_t blobIdx = 0; blobIdx < Blobs.size(); ++blobIdx) {
            TBlobInfo& blob = Blobs[blobIdx];
            Blackboard.RegisterBlobForPut(blob.BlobId, blobIdx);
            for (ui32 i = 0; i < totalParts; ++i) {
                if (Info->Type.PartSize(TLogoBlobID(blob.BlobId, i + 1))) {
                    Blackboard.AddPartToPut(blob.BlobId, i, TRope(partSets[blobIdx][i]));
                }
            }
        }
    }

    void FillInterpilePut(TEvInterpilePut& ev);
    void ProcessInterpilePutResult(TEvInterpilePutResult& ev, TLogContext& logCtx, TPutResultVec& outPutResults);

    void PrepareReply(NKikimrProto::EReplyStatus status, TLogContext &logCtx, TString errorReason,
            TPutResultVec &outPutResults);
    void PrepareOneReply(NKikimrProto::EReplyStatus status, size_t blobIdx, TLogContext &logCtx,
            TString errorReason, TPutResultVec &outPutResults);

    ui64 GetTimeToAccelerateNs(TLogContext &logCtx);

    TString DumpFullState() const;

    TString ToString() const;

    TString PrintHistory() const {
        return History.Print();
    }

    void InvalidatePartStates(ui32 orderNumber) {
        Blackboard.InvalidatePartStates(orderNumber);
    }

    void ChangeAll() {
        Blackboard.ChangeAll();
    }

    void Step(TLogContext &logCtx, TPutResultVec& putResults, const TBlobStorageGroupInfo::TGroupVDisks& expired, bool accelerate) {
        RunStrategies(logCtx, putResults, expired, accelerate);
    }

    TDeque<TPutEvent> GeneratePutRequests() {
        TDeque<TPutEvent> events;
        // Group put requests together by VDiskID.
        std::unordered_multimap<ui32, TDiskPutRequest*> puts;
        for (auto& put : Blackboard.GroupDiskRequests.PutsPending) {
            puts.emplace(put.OrderNumber, &put);
        }

        // Generate queries to VDisks.
        for (auto it = puts.begin(); it != puts.end(); ) {
            auto [begin, end] = puts.equal_range(it->first);
            Y_ABORT_UNLESS(it == begin);

            const TVDiskID vdiskId = Info->GetVDiskId(it->first);
            const bool checksumming = EnableChecksumCalcAndValidation && Blackboard.GroupQueues->ChecksumExpected(Info->GetTopology(), vdiskId,
                TGroupQueues::TVDisk::TQueues::VDiskQueueId(Blackboard.PutHandleClass));

            if (std::next(it) == end) { // TEvVPut
                auto [orderNumber, ptr] = *it++;
                TBlobInfo& blob = Blobs[ptr->BlobIdx];
                auto ev = std::make_unique<TEvBlobStorage::TEvVPut>(ptr->Id, ptr->Buffer, vdiskId, false, nullptr,
                    blob.Deadline, Blackboard.PutHandleClass, checksumming, blob.WriteSource, blob.DataKind);

                auto& record = ev->Record;
                for (const auto& [tabletId, generation] : blob.ExtraBlockChecks) {
                    auto *p = record.AddExtraBlockChecks();
                    p->SetTabletId(tabletId);
                    p->SetGeneration(generation);
                }
                if (blob.IssueKeepFlag) {
                    record.SetIssueKeepFlag(true);
                }
                if (blob.IgnoreBlock) {
                    record.SetIgnoreBlock(true);
                }
                if (blob.IsZeroEntry) {
                    record.SetIsZeroEntry(true);
                }

                auto vput = History.CreateVPut(1, orderNumber);
                vput.AddSubrequest(ptr->Id);
                History.AddVPutToWaitingList(std::move(vput));
                events.emplace_back(std::move(ev));
                HandoffPartsSent += ptr->IsHandoff;
                ++VPutRequests;
            } else { // TEvVMultiPut
                ui32 itemsCount = 0;
                TInstant deadline;
                for (auto temp = it; temp != end; ++temp) {
                    auto [orderNumber, ptr] = *temp;
                    deadline = Max(deadline, Blobs[ptr->BlobIdx].Deadline);
                    ++itemsCount;
                }
                auto ev = std::make_unique<TEvBlobStorage::TEvVMultiPut>(vdiskId, deadline, Blackboard.PutHandleClass,
                    false);
                if (Blackboard.GroupQueues->UsesPerPoolHugeBlobSize.load(std::memory_order_relaxed)) {
                    ev->Record.SetUsesPerPoolHugeBlobSize(true);
                }

                ui8 orderNumber = it->first;
                auto vput = History.CreateVPut(itemsCount, orderNumber);
                while (it != end) {
                    auto [orderNumber, ptr] = *it++;
                    TBlobInfo& blob = Blobs[ptr->BlobIdx];
                    ev->AddVPut(ptr->Id, TRcBuf(ptr->Buffer), nullptr, blob.IssueKeepFlag, blob.IgnoreBlock,
                        blob.IsZeroEntry, &blob.ExtraBlockChecks, blob.Span.GetTraceId(), checksumming, blob.WriteSource,
                        blob.DataKind);
                    HandoffPartsSent += ptr->IsHandoff;
                    vput.AddSubrequest(ptr->Id);
                }
                History.AddVPutToWaitingList(std::move(vput));
                events.emplace_back(std::move(ev));
                ++VMultiPutRequests;
            }
        }

        Blackboard.GroupDiskRequests.PutsPending.clear();
        return events;
    }

    static bool IsValidPutStatus(NKikimrProto::EReplyStatus status) {
        return status == NKikimrProto::OK || status == NKikimrProto::ALREADY || status == NKikimrProto::ERROR ||
            status == NKikimrProto::VDISK_ERROR_STATE || status == NKikimrProto::OUT_OF_SPACE;
    }

    // Returns the request answered by this reply, or nullptr if there is no such request.
    template<class TRecord>
    const THistory::TVPutEntry* ValidateResponse(TRecord& record, std::optional<ui64> cookie) {
        const auto disk = VDiskIDFromVDiskID(record.GetVDiskID());
        const auto* request = History.TakeRequest<THistory::TVPutEntry>(disk, cookie);
        if (!request) {
            return nullptr;
        }
        const auto& queries = request->Subrequests;
        auto validate = [&](auto& item, ui32 idx, bool canSucceed) {
            const auto& id = queries[idx].BlobId;
            const auto status = item.GetStatus();
            if (!item.HasStatus() || !item.HasBlobID() || LogoBlobIDFromLogoBlobID(item.GetBlobID()) != id ||
                    (!canSucceed && (status == NKikimrProto::OK || status == NKikimrProto::ALREADY)) ||
                    (!IsValidPutStatus(status) && (!cookie || (status != NKikimrProto::BLOCKED && status != NKikimrProto::DEADLINE)))) {
                if (cookie) {
                    YDB_LOG_ERROR_COMP(NKikimrServices::BS_PROXY_PUT, "Invalid VDisk put reply",
                        {"vdisk", disk}, {"item", idx}, {"expected", id});
                }
                item.SetStatus(NKikimrProto::ERROR);
                item.SetErrorReason("Invalid VDisk put reply");
                LogoBlobIDFromLogoBlobID(id, item.MutableBlobID());
            }
        };
        if constexpr (std::is_same_v<TRecord, NKikimrBlobStorage::TEvVPutResult>) {
            if (queries.size() != 1) {
                return nullptr;
            }
            validate(record, 0, true);
        } else {
            if (queries.size() < 2) {
                return nullptr;
            }
            if (!record.HasStatus() || record.ItemsSize() != queries.size() ||
                    (!IsValidPutStatus(record.GetStatus()) && record.GetStatus() != NKikimrProto::BLOCKED &&
                    record.GetStatus() != NKikimrProto::DEADLINE)) {
                record.SetStatus(NKikimrProto::ERROR);
                record.ClearItems();
                for (size_t i = 0; i < queries.size(); ++i) {
                    record.AddItems();
                }
            }
            // An error of the whole batch applies to every item; mixed results come with OK.
            const bool canSucceed = record.GetStatus() == NKikimrProto::OK;
            for (ui32 i = 0; i < queries.size(); ++i) {
                validate(*record.MutableItems(i), i, canSucceed);
            }
        }
        return request;
    }

    template<class T>
    void ProcessResponse(T& msg) {
        if (ValidateResponse(msg.Record, std::nullopt)) {
            ProcessValidatedResponse(msg);
        }
    }

private:
    void ProcessValidatedResponse(TEvBlobStorage::TEvVPutResult& msg) {
        ++VPutResponses;
        const TVDiskID disk = VDiskIDFromVDiskID(msg.Record.GetVDiskID());
        ui32 orderNumber = GetOrderNumber(disk);
        ProcessResponseCommonPart(msg.Record, disk);
        ProcessResponseBlob(orderNumber, msg.Record);
        History.AddVPutResult(orderNumber, msg.Record.GetStatus(), msg.Record.GetErrorReason());
    }

    void ProcessValidatedResponse(TEvBlobStorage::TEvVMultiPutResult& msg) {
        ++VMultiPutResponses;
        const TVDiskID disk = VDiskIDFromVDiskID(msg.Record.GetVDiskID());
        ui32 orderNumber = GetOrderNumber(disk);
        ProcessResponseCommonPart(msg.Record, disk);
        auto vputResult = History.CreateVPutResult(orderNumber, msg.Record.GetStatus(), msg.Record.GetErrorReason());
        for (const auto& item : msg.Record.GetItems()) {
            ProcessResponseBlob(orderNumber, item);
            vputResult.AddSubrequestResult(LogoBlobIDFromLogoBlobID(item.GetBlobID()), item.GetStatus());
        }
        History.AddVPutResult(std::move(vputResult));
    }

    size_t GetBlobIdx(const TLogoBlobID& id) const {
        const auto it = BlobMap.find(id.FullID());
        Y_ABORT_UNLESS(it != BlobMap.end());
        return it->second;
    }

    ui32 GetOrderNumber(const TVDiskIdShort& vdiskId) const {
        Y_ABORT_UNLESS(Info->GetTopology().IsValidId(vdiskId), "incorrect VDiskId# %s", vdiskId.ToString().data());
        return Info->GetOrderNumber(vdiskId);
    }

    ui32 GetOrderNumber(const TVDiskID& vdiskId) const {
        Y_ABORT_UNLESS(vdiskId.GroupID == Info->GroupID, "incorrect VDiskId# %s expected GroupId# %u",
            vdiskId.ToString().data(), static_cast<unsigned>(Info->GroupID.GetRawId()));

        // Old-generation replies may legitimately reach this path during a generation race; only
        // the group identity and topology coordinates must match before mapping to an order number.
        const TVDiskIdShort shortId(vdiskId);
        Y_ABORT_UNLESS(Info->GetTopology().IsValidId(shortId), "incorrect VDiskId# %s", vdiskId.ToString().data());
        return Info->GetOrderNumber(shortId);
    }

protected:
    void RunStrategies(TLogContext &logCtx, TPutResultVec &outPutResults, const TBlobStorageGroupInfo::TGroupVDisks& expired,
        bool accelerate);
    void RunStrategy(TLogContext &logCtx, const IStrategy& strategy, TPutResultVec &outPutResults,
        const TBlobStorageGroupInfo::TGroupVDisks& expired);

    template<typename TProtobuf>
    void ProcessResponseBlob(ui32 orderNumber, TProtobuf& record) {
        Y_ABORT_UNLESS(record.HasStatus());
        Y_ABORT_UNLESS(record.HasBlobID());

        const NKikimrProto::EReplyStatus status = record.GetStatus();
        const TLogoBlobID blobId = LogoBlobIDFromLogoBlobID(record.GetBlobID());

        const size_t blobIdx = GetBlobIdx(blobId);

        if (IsDone[blobIdx]) {
            return;
        }

        switch (status) {
            case NKikimrProto::ERROR:
            case NKikimrProto::VDISK_ERROR_STATE:
            case NKikimrProto::OUT_OF_SPACE:
                Blackboard.AddErrorResponse(blobId, orderNumber, record.GetErrorReason());
                break;
            case NKikimrProto::OK:
            case NKikimrProto::ALREADY:
                Blackboard.AddPutOkResponse(blobId, orderNumber);
                WrittenBeyondBarrier[blobIdx] = WrittenBeyondBarrier[blobIdx] || record.GetWrittenBeyondBarrier();
                break;
            default:
                Y_ABORT("unexpected status# %s", NKikimrProto::EReplyStatus_Name(status).data());
        }
    }

    template<typename TProtobuf>
    void ProcessResponseCommonPart(const TProtobuf& record, const TVDiskID& disk) {
        Y_ABORT_UNLESS(record.HasStatus());
        const NKikimrProto::EReplyStatus status = record.GetStatus();
        Y_ABORT_UNLESS(status != NKikimrProto::RACE);
        const bool normal = Info->IsInNormalState();
        if (record.HasStatusFlags() && (normal || Info->IsFailRealmIncluded(disk.FailRealm))) {
            StatusFlags.Merge(record.GetStatusFlags());
        }
        if (record.HasApproximateFreeSpaceShare() && (normal || Info->IsWriteTargetRealm(disk.FailRealm))) {
            float share = record.GetApproximateFreeSpaceShare();
            if (ApproximateFreeSpaceShare == 0.f || share < ApproximateFreeSpaceShare) {
                ApproximateFreeSpaceShare = share;
            }
        }
    }

}; //TPutImpl

}//NKikimr
