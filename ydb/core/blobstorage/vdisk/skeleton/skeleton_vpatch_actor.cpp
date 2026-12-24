#include "skeleton_vpatch_actor.h"

#include <ydb/core/blobstorage/vdisk/common/vdisk_queues.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_response.h>

#include <util/generic/serialized_enum.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_VDISK_PATCH

namespace NKikimr::NPrivate {

    class TSkeletonVPatchActor : public TActorBootstrapped<TSkeletonVPatchActor> {
        friend TActorBootstrapped<TSkeletonVPatchActor>;
        // When the actor is created with VPatchStart(request)
        // Send VGet for finding parts
        // Go to StartState

        // When the actor in StartState
        // Receive VGetResult
        // if it has error then send Error in VPatchFoundParts(response VPatchStart) and die
        // if it doesn't find parts send Ok in VPatchFoundParts(response VPatchStart) without parts and die
        // otherwise it send Ok in VPatchFoundParts(response VPatchStart) and fo to WaitState

        // When the actor in WaitState
        // Receive VPatchDiff(request)
        // if it has a force end flag then send Ok in VPatchResult(response for VPatchDiff) and die
        // Send VGet for pulling part
        // if it has expected xor diffs then part is parity and actor go to ParityState
        // otherwise part is data and actor go to DataState

        // When the actor in DataState
        // Receive VGetResult
        // if it has some troubles send Error in VPatchResult(response for VPatchDiff) and die
        // Send VPatchXorDiffs to vdisk with parity parts in future ignore their responses(VPatchResult)
        // Apply the patch
        // Send VPut with the patched part
        // Receive VPutResult
        // Send VPatchResult(response VPatchDiff) and die

        // When the actor in ParityState
        // Receive VGetResult
        // if it has some troubles send Error in VPatchResult(response for VPatchDiff) and die
        // Receive VPatchXorDiffs from vdisk with data parts, apply them and send responses(VPatchXorDiffs)
        // Send VPut with the patched part
        // Receive VPutResult
        // Send VPatchResult(response VPatchDiff) and die

        struct TXorReceiver {
            TVDiskID VDiskId;
            ui8 PartId;

            TXorReceiver(const TVDiskID &vDiskId, ui8 partId)
                : VDiskId(vDiskId)
                , PartId(partId)
            {
            }
        };

        struct TXorDiffs {
            TVector<TDiff> Diffs;
            ui8 PartId;
            TActorId Sender;
            ui64 Cookie;


            TXorDiffs(TVector<TDiff> &&diffs, ui8 partId, const TActorId &sender, ui64 cookie)
                : Diffs(std::move(diffs))
                , PartId(partId)
                , Sender(sender)
                , Cookie(cookie)
            {
            }
        };

        static constexpr TDuration CommonLiveTime = TDuration::Seconds(57);
        // 60s is timeout in backpressure queue, try to be nearer to it

        TActorId ProxyId;

        TLogoBlobID OriginalBlobId;
        TLogoBlobID PatchedBlobId;
        ui8 OriginalPartId = 0;
        ui8 PatchedPartId = 0;
        TVDiskID VDiskId;

        TInstant Deadline;

        TActorId Sender;
        ui64 Cookie;
        TActorIDPtr SkeletonFrontIDPtr;
        ::NMonitoring::TDynamicCounters::TCounterPtr VPatchFoundPartsMsgsPtr;
        ::NMonitoring::TDynamicCounters::TCounterPtr VPatchResMsgsPtr;
        ::NMonitoring::TDynamicCounters::TCounterPtr VPatchXorDiffResMsgsPtr;
        const NVDiskMon::TLtcHistoPtr GetHistogram;
        const NVDiskMon::TLtcHistoPtr PutHistogram;
        const TIntrusivePtr<TVPatchCtx> VPatchCtx;
        TString VDiskLogPrefix;
        TIntrusivePtr<TVDiskContext> VCtx;

        TActorId LeaderId;

        const ui64 IncarnationGuid;

        TStackVec<ui32, 1> FoundOriginalParts;

        TStackVec<TXorReceiver, 2> XorReceivers;
        TRope Buffer;
        TVector<TDiff> Diffs;
        TVector<TXorDiffs> ReceivedXorDiffs;

        TString ErrorReason;

        std::unique_ptr<TEvBlobStorage::TEvVPatchFoundParts> FoundPartsEvent;
        std::unique_ptr<TEvBlobStorage::TEvVPatchResult> ResultEvent;

        TBlobStorageGroupType GType;

        ui64 ReceivedXorDiffCount = 0;
        ui64 WaitedXorDiffCount = 0;

#if VDISK_SKELETON_TRACE
        std::shared_ptr<TVDiskSkeletonTrace> PatchActorTrace;
        std::shared_ptr<TVDiskSkeletonTrace> CurrentEventTrace;

        void AddMark(const char * const mark) {
            PatchActorTrace->AddMark(mark);
            if (CurrentEventTrace) {
                CurrentEventTrace->AddMark(mark);
            }
        }
#else
        void AddMark(const char* /*mark*/) {}
#endif

    public:
        TSkeletonVPatchActor(TActorId leaderId, const TBlobStorageGroupType &gType,
                TEvBlobStorage::TEvVPatchStart::TPtr &ev, TInstant now, TActorIDPtr skeletonFrontIDPtr,
                const ::NMonitoring::TDynamicCounters::TCounterPtr &vPatchFoundPartsMsgsPtr,
                const ::NMonitoring::TDynamicCounters::TCounterPtr &vPatchResMsgsPtr,
                const ::NMonitoring::TDynamicCounters::TCounterPtr &vPatchXorDiffResMsgsPtr,
                const NVDiskMon::TLtcHistoPtr &getHistogram, const NVDiskMon::TLtcHistoPtr &putHistogram,
                const TIntrusivePtr<TVPatchCtx> &vPatchCtx, const TString &vDiskLogPrefix, ui64 incarnationGuid,
                const TIntrusivePtr<TVDiskContext>& vCtx)
            : TActorBootstrapped()
            , Sender(ev->Sender)
            , Cookie(ev->Cookie)
            , SkeletonFrontIDPtr(skeletonFrontIDPtr)
            , VPatchFoundPartsMsgsPtr(vPatchFoundPartsMsgsPtr)
            , VPatchResMsgsPtr(vPatchResMsgsPtr)
            , VPatchXorDiffResMsgsPtr(vPatchXorDiffResMsgsPtr)
            , GetHistogram(getHistogram)
            , PutHistogram(putHistogram)
            , VPatchCtx(vPatchCtx)
            , VDiskLogPrefix(vDiskLogPrefix)
            , VCtx(vCtx)
            , LeaderId(leaderId)
            , IncarnationGuid(incarnationGuid)
            , GType(gType)
#if VDISK_SKELETON_TRACE
            , PatchActorTrace(std::make_shared<TVDiskSkeletonTrace>())
            , CurrentEventTrace(std::move(ev->Get()->VDiskSkeletonTrace))
#endif
        {
            NKikimrBlobStorage::TEvVPatchStart &record = ev->Get()->Record;
            if (record.HasMsgQoS() && record.GetMsgQoS().HasDeadlineSeconds()) {
                Deadline = TInstant::Seconds(record.GetMsgQoS().GetDeadlineSeconds());
            }
            if (!Deadline) {
                Deadline = now + CommonLiveTime;
            }

            Y_VERIFY_S(record.HasOriginalBlobId(), VDiskLogPrefix);
            OriginalBlobId = LogoBlobIDFromLogoBlobID(record.GetOriginalBlobId());
            Y_VERIFY_S(record.HasPatchedBlobId(), VDiskLogPrefix);
            PatchedBlobId = LogoBlobIDFromLogoBlobID(record.GetPatchedBlobId());
            Y_VERIFY_S(record.HasVDiskID(), VDiskLogPrefix);
            VDiskId = VDiskIDFromVDiskID(record.GetVDiskID());
            Y_VERIFY_S(record.HasCookie(), VDiskLogPrefix);
            FoundPartsEvent = std::make_unique<TEvBlobStorage::TEvVPatchFoundParts>(
                    NKikimrProto::OK, OriginalBlobId, PatchedBlobId, VDiskId, record.GetCookie(), now, ErrorReason, &record,
                    SkeletonFrontIDPtr, VPatchFoundPartsMsgsPtr, getHistogram, IncarnationGuid);
#if VDISK_SKELETON_TRACE
            if (CurrentEventTrace) {
                CurrentEventTrace->AdditionalTrace = PatchActorTrace;
            }
#endif
            AddMark("TSkeletonVPatchActor created");
        }

        void Bootstrap() {
            YDB_LOG_INFO("TEvVPatch: bootstrapped;",
                {"marker", "BSVSP03"},
                {"VDiskLogPrefix", VDiskLogPrefix},
                {"originalBlobId", OriginalBlobId},
                {"deadline", Deadline});
            AddMark("TSkeletonVPatchActor bootstrapped");

            if (GType.GetErasure() == TErasureType::Erasure8Plus2Block) {
                ErrorReason = "Distributed VPatch is not supported for block-8-2";
                SendVPatchFoundParts(NKikimrProto::ERROR);
                NotifySkeletonAboutDying();
                Become(&TThis::ErrorState);
                return;
            }

            TInstant now = TActivationContext::Now();
            if (Deadline != TInstant::Zero() && Deadline < now) {
                ErrorReason = "DEADLINE";
                AddMark("Error: DEADLINE");
                SendVPatchFoundParts(NKikimrProto::ERROR);
                NotifySkeletonAboutDying();
                Become(&TThis::ErrorState);
                return;
            }

            Become(&TThis::StartState);

            TDuration liveDuration = Deadline - now;
            if (!Deadline || liveDuration > CommonLiveTime) {
                liveDuration = CommonLiveTime;
            }
            Schedule(liveDuration, NActors::NewEvent<TKikimrEvents::TEvWakeup>());

            ui32 cookie = 0;
            std::unique_ptr<TEvBlobStorage::TEvVGet> msg = TEvBlobStorage::TEvVGet::CreateRangeIndexQuery(VDiskId, Deadline,
                    NKikimrBlobStorage::EGetHandleClass::FastRead, TEvBlobStorage::TEvVGet::EFlags::None, cookie,
                    TLogoBlobID(OriginalBlobId, 0), TLogoBlobID(OriginalBlobId, TLogoBlobID::MaxPartId),
                    TLogoBlobID::MaxPartId);
            Send(LeaderId, msg.release());
            AddMark("Sent RangeIndexQuery");
        }

        void SendVPatchFoundParts(NKikimrProto::EReplyStatus status)
        {
            YDB_LOG_INFO("TEvVPatch: sended found parts;",
                {"marker", "BSVSP04"},
                {"VDiskLogPrefix", VDiskLogPrefix},
                {"originalBlobId", OriginalBlobId},
                {"foundParts", FormatList(FoundOriginalParts)},
                {"status", status});
            FoundPartsEvent->Record.SetErrorReason(ErrorReason);
            for (ui8 part : FoundOriginalParts) {
                FoundPartsEvent->AddPart(part);
            }
            FoundPartsEvent->SetStatus(status);
#if VDISK_SKELETON_TRACE
            if (CurrentEventTrace) {
                CurrentEventTrace->AdditionalTrace = nullptr;
            }
            AddMark((FoundOriginalParts.size() ? "Found parts" : "Parts were not found"));
            CurrentEventTrace = nullptr;
#endif
            SendVDiskResponse(TActivationContext::AsActorContext(), Sender, FoundPartsEvent.release(), Cookie, VCtx, {});
        }

        void PullOriginalPart(ui64 pullingPart) {
            YDB_LOG_INFO("TEvVPatch: send vGet for pulling part data;",
                {"marker", "BSVSP05"},
                {"VDiskLogPrefix", VDiskLogPrefix},
                {"originalBlobId", OriginalBlobId},
                {"pullingPart", pullingPart});
            AddMark("Pull original part");
            ui32 cookie = 0;
            std::unique_ptr<TEvBlobStorage::TEvVGet> msg = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(VDiskId, Deadline,
                    NKikimrBlobStorage::EGetHandleClass::FastRead, TEvBlobStorage::TEvVGet::EFlags::None, cookie,
                    {});
            TLogoBlobID id(OriginalBlobId, pullingPart);
            msg->AddExtremeQuery(id, 0, 0, &pullingPart);
            Send(LeaderId, msg.release());
        }

        void HandleVGetRangeResult(TEvBlobStorage::TEvVGetResult::TPtr &ev) {
            Become(&TThis::WaitState);
            NKikimrBlobStorage::TEvVGetResult &record = ev->Get()->Record;
            Y_VERIFY_S(record.HasStatus(), VCtx->VDiskLogPrefix);

            YDB_LOG_INFO("TEvVPatch: received parts index;",
                {"marker", "BSVSP06"},
                {"VDiskLogPrefix", VDiskLogPrefix},
                {"originalBlobId", OriginalBlobId},
                {"status", record.GetStatus()},
                {"resultSize", record.ResultSize()});
            AddMark("Receive parts index");
            if (record.GetStatus() != NKikimrProto::OK) {
                ErrorReason = TStringBuilder() << "Recieve not OK status from VGetRange,"
                        << " received status# " << NKikimrProto::EReplyStatus_Name(record.GetStatus());
                AddMark("Error: Recieve not OK status from VGetRange");
                SendVPatchFoundParts(NKikimrProto::ERROR);
                NotifySkeletonAboutDying();
                Become(&TThis::ErrorState);
                return;
            }
            if (record.ResultSize() > 1) {
                ErrorReason = TStringBuilder() << "Expected at most one result, but given " << record.ResultSize()
                        << " received status# " << NKikimrProto::EReplyStatus_Name(record.GetStatus());
                AddMark("Error: Expected at most one result");
                SendVPatchFoundParts(NKikimrProto::ERROR);
                NotifySkeletonAboutDying();
                Become(&TThis::ErrorState);
                return;
            }

            // A missing index entry is a successful lookup with no local parts.
            if (record.ResultSize() == 1) {
                const NKikimrBlobStorage::TQueryResult &item = record.GetResult(0);
                Y_VERIFY_S(item.HasStatus(), VDiskLogPrefix);
                if (item.GetStatus() == NKikimrProto::OK) {
                    FoundOriginalParts.reserve(item.PartsSize());
                    for (ui32 partId : item.GetParts()) {
                        FoundOriginalParts.push_back(partId);
                    }
                }
            }

            SendVPatchFoundParts(NKikimrProto::OK);
            if (FoundOriginalParts.empty()) {
                AddMark("Without parts actor is going to die");
                NotifySkeletonAboutDying();
                Become(&TThis::ErrorState);
                return;
            }
        }

        void SendVPatchResult(NKikimrProto::EReplyStatus status, bool forceEnd = false)
        {
            YDB_LOG_INFO("SendVPatchResult",
                {"marker", "BSVSP07"},
                {"VDiskLogPrefix", VDiskLogPrefix},
                {"TEvVPatch", (forceEnd ? "received force end;" : "send patch result;")},
                {"originalBlobId", OriginalBlobId},
                {"patchedBlobId", PatchedBlobId},
                {"originalPartId", (ui32)OriginalPartId},
                {"patchedPartId", (ui32)PatchedPartId},
                {"status", status},
                {"errorReason", ErrorReason});
            Y_VERIFY_S(ResultEvent, VDiskLogPrefix);
            ResultEvent->SetStatus(status, ErrorReason);
#if VDISK_SKELETON_TRACE
            if (CurrentEventTrace) {
                CurrentEventTrace->AdditionalTrace = nullptr;
            }
            AddMark((status == NKikimrProto::OK ? "Patch ends with OK" : "Patch ends witn NOT OK"));
            CurrentEventTrace = nullptr;
#endif
            if (forceEnd) {
                ResultEvent->SetForceEndResponse();
            }
            SendVDiskResponse(TActivationContext::AsActorContext(), Sender, ResultEvent.release(), Cookie, VCtx, {});
        }

        void HandleVGetResult(TEvBlobStorage::TEvVGetResult::TPtr &ev) {
            NKikimrBlobStorage::TEvVGetResult &record = ev->Get()->Record;
            AddMark("Recieve VGetResult");
            Y_VERIFY_S(record.HasStatus(), VDiskLogPrefix);
            if (record.GetStatus() != NKikimrProto::OK) {
                ErrorReason = TStringBuilder() << "Recieve not OK status from VGetResult,"
                        << " received status# " << NKikimrProto::EReplyStatus_Name(record.GetStatus());
                AddMark("Error: Recieve not OK status from VGetResult");
                SendVPatchResult(NKikimrProto::ERROR);
                NotifySkeletonAboutDying();
                Become(&TThis::ErrorState);
                return;
            }
            if (record.ResultSize() != 1) {
                ErrorReason = TStringBuilder() << "Recieve not correct result count from VGetResult,"
                        << " expetced 1 but given " << record.ResultSize();
                AddMark("Error: Recieve not correct result count from VGetResult");
                SendVPatchResult(NKikimrProto::ERROR);
                NotifySkeletonAboutDying();
                Become(&TThis::ErrorState);
                return;
            }

            auto &item = *record.MutableResult(0);
            Y_VERIFY_S(item.HasStatus(), VDiskLogPrefix);
            if (item.GetStatus() != NKikimrProto::OK) {
                ErrorReason = TStringBuilder() << "Recieve not OK status from VGetResult,"
                        << " received status# " << NKikimrProto::EReplyStatus_Name(record.GetStatus())
                        << " response status# " << NKikimrProto::EReplyStatus_Name(item.GetStatus());
                AddMark("Error: Recieve not OK status from VGetResult");
                SendVPatchResult(NKikimrProto::ERROR);
                NotifySkeletonAboutDying();
                Become(&TThis::ErrorState);
                return;
            }

            Y_VERIFY_S(item.HasBlobID(), VDiskLogPrefix);
            TLogoBlobID blobId = LogoBlobIDFromLogoBlobID(item.GetBlobID());

            Y_VERIFY_S(ev->Get()->HasBlob(item), VDiskLogPrefix);
            Buffer = ev->Get()->GetBlobData(item);

            YDB_LOG_INFO("TEvVPatch: received part data;",
                {"marker", "BSVSP08"},
                {"VDiskLogPrefix", VDiskLogPrefix},
                {"originalBlobId", OriginalBlobId},
                {"patchedBlobId", PatchedBlobId},
                {"originalPartId", (ui32)OriginalPartId},
                {"patchedPartId", (ui32)PatchedPartId},
                {"dataParts", (ui32)GType.DataParts()},
                {"receivedBlobId", blobId},
                {"status", record.GetStatus()},
                {"resultSize", record.ResultSize()},
                {"parityPart", (blobId.PartId() <= GType.DataParts() ? "no" : "yes")});

            ui8 *buffer = reinterpret_cast<ui8*>(Buffer.GetContiguousSpanMut().data());
            if (PatchedPartId <= GType.DataParts()) {
                AddMark("Data part");
                if (GType.ErasureFamily() != TErasureType::ErasureMirror) {
                    SendXorDiff();
                }
                AddMark("Apply diff");
                GType.ApplyDiff(TErasureType::CrcModeNone, buffer, Diffs);
                SendVPut();
            } else {
                AddMark("Parity part");
                ui8 toPart = blobId.PartId();
                ui32 dataSize = blobId.BlobSize();

                for (ui32 idx = ReceivedXorDiffs.size(); idx != 0; --idx) {
                    auto &[diffs, partId, sender, cookie] = ReceivedXorDiffs.back();
                    AddMark("Apply xor diff");
                    GType.ApplyXorDiff(TErasureType::CrcModeNone, dataSize, buffer, diffs, partId - 1, toPart - 1);
                    AddMark("Send xor diff result");
                    ReceivedXorDiffs.pop_back();
                }

                if (ReceivedXorDiffCount == WaitedXorDiffCount) {
                    SendVPut();
                }
            }
        }

        template <typename TDiffEvent>
        TVector<TDiff> PullDiff(const TDiffEvent &diffRecord, bool isXor) {
            TVector<TDiff> diffs;
            diffs.reserve(diffRecord.DiffsSize());
            for (auto &diff : diffRecord.GetDiffs()) {
                TString buffer = diff.GetBuffer();
                bool isAligned = (GType.ErasureFamily() != TErasureType::ErasureMirror);
                diffs.emplace_back(buffer, diff.GetOffset(), isXor, isAligned);
            }
            return std::move(diffs);
        }

        bool CheckDiff(const TVector<TDiff> &diffs, const TString &diffName) {
            for (ui32 diffIdx = 0; diffIdx < diffs.size(); ++diffIdx) {
                const TDiff &diff = diffs[diffIdx];
                bool ok = (diff.Offset < GType.PartSize(OriginalBlobId));
                ok &= (diff.Offset + diff.GetDiffLength() <= GType.PartSize(OriginalBlobId));
                if (!ok) {
                    ErrorReason = TStringBuilder() << "The diff at index " << diffIdx << " went beyound the blob part;"
                            << " DiffStart# " << diff.Offset
                            << " DiffEnd# " << diff.Offset + diff.GetDiffLength()
                            << " BlobPartSize# " << GType.PartSize(OriginalBlobId);
                    return false;
                }
            }
            for (ui32 diffIdx = 1; diffIdx < diffs.size(); ++diffIdx) {
                ui32 prevIdx = diffIdx - 1;
                bool ok = diffs[prevIdx].Offset < diffs[diffIdx].Offset;
                if (!ok) {
                    ErrorReason = TStringBuilder() << "[" << diffName << "]"
                            << " the start of the diff at index " << prevIdx << " righter than"
                            << " the start of the diff at index " << diffIdx << ';'
                            << " PrevDiffStart# " << diffs[prevIdx].Offset + diffs[prevIdx].GetDiffLength()
                            << " DiffStart# " << diffs[diffIdx].Offset;
                    return false;
                }
            }
            return true;
        }

        void SendXorDiff() {
            TVector<TDiff> xorDiffs;

            YDB_LOG_INFO("TEvVPatch: send xor diffs;",
                {"marker", "BSVSP14"},
                {"VDiskLogPrefix", VDiskLogPrefix},
                {"originalBlobId", OriginalBlobId},
                {"patchedBlobId", PatchedBlobId},
                {"originalPartId", (ui32)OriginalPartId},
                {"patchedPartId", (ui32)PatchedPartId},
                {"xorDiffCount", XorReceivers.size()});

            const ui8 *buffer = reinterpret_cast<const ui8*>(Buffer.GetContiguousSpan().data());
            GType.MakeXorDiff(TErasureType::CrcModeNone, OriginalBlobId.BlobSize(), buffer, Diffs, &xorDiffs);

            for (TXorReceiver &xorReceiver : XorReceivers) {
                std::unique_ptr<TEvBlobStorage::TEvVPatchXorDiff> xorDiff = std::make_unique<TEvBlobStorage::TEvVPatchXorDiff>(
                        TLogoBlobID(OriginalBlobId, xorReceiver.PartId),
                        TLogoBlobID(PatchedBlobId, xorReceiver.PartId),
                        xorReceiver.VDiskId, OriginalPartId, Deadline, 0);
                for (auto &diff : xorDiffs) {
                    Y_VERIFY_S(diff.Offset < GType.PartSize(PatchedBlobId), VDiskLogPrefix);
                    Y_VERIFY_S(diff.Offset + diff.GetDiffLength() <= GType.PartSize(PatchedBlobId), VDiskLogPrefix);
                    xorDiff->AddDiff(diff.Offset, diff.Buffer);
                }
                TVDiskIdShort shortId(xorReceiver.VDiskId);
                Y_VERIFY_S(VPatchCtx, VDiskLogPrefix);
                Y_VERIFY_S(VPatchCtx->AsyncBlobQueues, VDiskLogPrefix);
                auto it = VPatchCtx->AsyncBlobQueues.find(shortId);
                Y_VERIFY_S(it != VPatchCtx->AsyncBlobQueues.end(), VDiskLogPrefix);

                TInstant now = TActivationContext::Now();
                NKikimrBlobStorage::TEvVPatchXorDiff &record = xorDiff->Record;
                NKikimrBlobStorage::TMsgQoS &msgQoS = *record.MutableMsgQoS();
                NKikimrBlobStorage::TExecTimeStats &execTimeStats = *msgQoS.MutableExecTimeStats();
                execTimeStats.SetSubmitTimestamp(now.GetValue());

                AddMark("Send xor diff");
                Send(it->second, xorDiff.release());
            }
        }

        void SendVPut() {
            YDB_LOG_INFO("TEvVPatch: send vPut;",
                {"marker", "BSVSP15"},
                {"VDiskLogPrefix", VDiskLogPrefix},
                {"originalBlobId", OriginalBlobId},
                {"patchedBlobId", PatchedBlobId},
                {"originalPartId", (ui32)OriginalPartId},
                {"patchedPartId", (ui32)PatchedPartId},
                {"receivedXorDiffs", ReceivedXorDiffCount},
                {"expectedXorDiffs", WaitedXorDiffCount});
            ui64 cookie = OriginalBlobId.Hash();
            // TODO(alexvru): checksumming here
            std::unique_ptr<IEventBase> put = std::make_unique<TEvBlobStorage::TEvVPut>(TLogoBlobID(PatchedBlobId, PatchedPartId),
                    Buffer, VDiskId, false, &cookie, Deadline, NKikimrBlobStorage::AsyncBlob, false,
                    TWriteSource::SkeletonVPatch);
            AddMark("Send vPut");
            Send(LeaderId, put.release());
        }

        void HandleError(TEvBlobStorage::TEvVPatchDiff::TPtr &ev) {
            NKikimrBlobStorage::TEvVPatchDiff &record = ev->Get()->Record;
            TInstant now = TActivationContext::Now();
            ResultEvent = std::make_unique<TEvBlobStorage::TEvVPatchResult>(
                    NKikimrProto::OK, TLogoBlobID(OriginalBlobId, OriginalPartId),
                    TLogoBlobID(PatchedBlobId, PatchedPartId), VDiskId, record.GetCookie(), now,
                    &record, SkeletonFrontIDPtr, VPatchResMsgsPtr, PutHistogram, IncarnationGuid);
            Sender = ev->Sender;
            Cookie = ev->Cookie;
#if VDISK_SKELETON_TRACE
            CurrentEventTrace = std::move(ev->Get()->VDiskSkeletonTrace);
#endif
            AddMark("Error: HandleError TEvVPatchDiff");
            SendVPatchResult(NKikimrProto::ERROR, ev->Get()->IsForceEnd());
        }

        void HandleForceEnd(TEvBlobStorage::TEvVPatchDiff::TPtr &ev) {
            bool forceEnd = ev->Get()->IsForceEnd();
            SendVPatchFoundParts(NKikimrProto::ERROR);
            if (forceEnd) {
                AddMark("Force end");
                SendVPatchResult(NKikimrProto::OK, true);
            } else {
                AddMark("Force end by error");
                SendVPatchResult(NKikimrProto::ERROR);
            }
            NotifySkeletonAboutDying();
            Become(&TThis::ErrorState);
        }

        void Handle(TEvBlobStorage::TEvVPatchDiff::TPtr &ev) {
            NKikimrBlobStorage::TEvVPatchDiff &record = ev->Get()->Record;
#if VDISK_SKELETON_TRACE
            CurrentEventTrace = std::move(ev->Get()->VDiskSkeletonTrace);
            if (CurrentEventTrace) {
                CurrentEventTrace->AdditionalTrace = PatchActorTrace;
            }
#endif
            Y_VERIFY_S(record.HasCookie(), VDiskLogPrefix);
            AddMark("Receive TEvVPatchDiff");

            TLogoBlobID originalPartBlobId = LogoBlobIDFromLogoBlobID(record.GetOriginalPartBlobId());
            TLogoBlobID patchedPartBlobId = LogoBlobIDFromLogoBlobID(record.GetPatchedPartBlobId());
            OriginalPartId = originalPartBlobId.PartId();
            PatchedPartId = patchedPartBlobId.PartId();

            bool forceEnd = ev->Get()->IsForceEnd();

            bool isXorReceiver = ev->Get()->IsXorReceiver();
            WaitedXorDiffCount = ev->Get()->GetExpectedXorDiffs();

            if (isXorReceiver) {
                AddMark("Become parity part");
                Become(&TThis::ParityState);
            } else {
                AddMark("Become data part");
                Become(&TThis::DataState);
            }

            YDB_LOG_INFO("TEvVPatch: received diff;",
                {"marker", "BSVSP09"},
                {"VDiskLogPrefix", VDiskLogPrefix},
                {"originalBlobId", OriginalBlobId},
                {"patchedBlobId", PatchedBlobId},
                {"originalPartId", (ui32)OriginalPartId},
                {"patchedPartId", (ui32)PatchedPartId},
                {"xorReceiver", (isXorReceiver ? "yes" : "no")},
                {"parityPart", (PatchedPartId <= GType.DataParts() ? "no" : "yes")},
                {"forceEnd", (forceEnd ? "yes" : "no")});

            Y_VERIFY_S(!ResultEvent, VDiskLogPrefix);
            TInstant now = TActivationContext::Now();

            ResultEvent = std::make_unique<TEvBlobStorage::TEvVPatchResult>(
                    NKikimrProto::OK, originalPartBlobId, patchedPartBlobId, VDiskId, record.GetCookie(), now,
                    &record, SkeletonFrontIDPtr, VPatchResMsgsPtr, PutHistogram, IncarnationGuid);
            Sender = ev->Sender;
            Cookie = ev->Cookie;

            if (forceEnd) {
                AddMark("Force end");
                SendVPatchResult(NKikimrProto::OK, true);
                NotifySkeletonAboutDying();
                Become(&TThis::ErrorState);
                return;
            }

            for (auto &protoXorReceiver : record.GetXorReceivers()) {
                Y_VERIFY_S(protoXorReceiver.HasVDiskID(), VDiskLogPrefix);
                Y_VERIFY_S(protoXorReceiver.HasPartId(), VDiskLogPrefix);
                XorReceivers.emplace_back(
                        VDiskIDFromVDiskID(protoXorReceiver.GetVDiskID()),
                        protoXorReceiver.GetPartId());
            }

            Diffs = PullDiff(record, false);

            if (!CheckDiff(Diffs, "Diff from DSProxy")) {
                AddMark("Error: incorrect diff");
                SendVPatchResult(NKikimrProto::ERROR);
                NotifySkeletonAboutDying();
                Become(&TThis::ErrorState);
                return;
            }

            PullOriginalPart(OriginalPartId);
        }

        void Handle(TEvBlobStorage::TEvVPutResult::TPtr &ev) {
            NKikimrBlobStorage::TEvVPutResult &record = ev->Get()->Record;
            Y_VERIFY_S(record.HasStatus(), VDiskLogPrefix);

            YDB_LOG_INFO("TEvVPatch: received put result;",
                {"marker", "BSVSP10"},
                {"VDiskLogPrefix", VDiskLogPrefix},
                {"originalBlobId", OriginalBlobId},
                {"patchedBlobId", PatchedBlobId},
                {"originalPartId", (ui32)OriginalPartId},
                {"patchedPartId", (ui32)PatchedPartId},
                {"status", record.GetStatus()});
            AddMark("received put result");

            NKikimrProto::EReplyStatus status = NKikimrProto::OK;
            if (record.GetStatus() != NKikimrProto::OK) {
                ErrorReason = TStringBuilder() << "Recieve not OK status from VPutResult,"
                        << " received status# " << NKikimrProto::EReplyStatus_Name(record.GetStatus());
                AddMark("Error: Recieve not OK status from VPutResult");
                status = NKikimrProto::ERROR;
            }

            ResultEvent->SetStatusFlagsAndFreeSpace(record.GetStatusFlags(), record.GetApproximateFreeSpaceShare());

            SendVPatchResult(status);
            NotifySkeletonAboutDying();
            Become(&TThis::ErrorState);
        }

        void HandleError(TEvBlobStorage::TEvVPatchXorDiff::TPtr &ev) {
            NKikimrBlobStorage::TEvVPatchXorDiff &record = ev->Get()->Record;
            TInstant now = TActivationContext::Now();
            auto resultEvent = std::make_unique<TEvBlobStorage::TEvVPatchXorDiffResult>(
                    NKikimrProto::ERROR, now, &record, SkeletonFrontIDPtr, VPatchXorDiffResMsgsPtr, PutHistogram);
            AddMark("Error: HandleError TEvVPatchXorDiff");
#if VDISK_SKELETON_TRACE
            if (ev->Get()->VDiskSkeletonTrace) {
                ev->Get()->VDiskSkeletonTrace->AddMark("Error: HandleError TEvVPatchXorDiff");
            }
#endif
            SendVDiskResponse(TActivationContext::AsActorContext(), ev->Sender, resultEvent.release(), ev->Cookie, VCtx, ev->Get()->Record.GetHandleClass());
        }

        void Handle(TEvBlobStorage::TEvVPatchXorDiff::TPtr &ev) {
            NKikimrBlobStorage::TEvVPatchXorDiff &record = ev->Get()->Record;
            Y_VERIFY_S(record.HasFromPartId(), VDiskLogPrefix);
            ui8 fromPart = record.GetFromPartId();
            ui8 toPart = OriginalPartId;
            TVector<TDiff> xorDiffs = PullDiff(record, true);
            ReceivedXorDiffCount++;

            YDB_LOG_INFO("TEvVPatch: received xor diff;",
                {"marker", "BSVSP13"},
                {"VDiskLogPrefix", VDiskLogPrefix},
                {"originalBlobId", OriginalBlobId},
                {"patchedBlobId", PatchedBlobId},
                {"fromPart", (ui32)fromPart},
                {"toPart", (ui32)toPart},
                {"hasBuffer", (Buffer.GetSize() == 0 ? "no" : "yes")},
                {"receivedXorDiffCount", TStringBuilder() << ReceivedXorDiffCount << '/' << WaitedXorDiffCount});

            AddMark("received xor diff");
#if VDISK_SKELETON_TRACE
            if (ev->Get()->VDiskSkeletonTrace) {
                ev->Get()->VDiskSkeletonTrace->AddMark("received xor diff");
            }
#endif

            TInstant now = TActivationContext::Now();
            std::unique_ptr<TEvBlobStorage::TEvVPatchXorDiffResult> resultEvent = std::make_unique<TEvBlobStorage::TEvVPatchXorDiffResult>(
                    NKikimrProto::OK, now, &record, SkeletonFrontIDPtr, VPatchXorDiffResMsgsPtr, PutHistogram);

            AddMark("Send xor diff result");
#if VDISK_SKELETON_TRACE
            if (ev->Get()->VDiskSkeletonTrace) {
                ev->Get()->VDiskSkeletonTrace->AddMark("Send xor diff result");
            }
#endif

            SendVDiskResponse(TActivationContext::AsActorContext(), ev->Sender, resultEvent.release(), ev->Cookie, VCtx, ev->Get()->Record.GetHandleClass());

            if (!CheckDiff(xorDiffs, "XorDiff from datapart")) {
                AddMark("Error: Incorrect xor diff");
                if (ResultEvent) {
                    SendVPatchResult(NKikimrProto::ERROR);
                }
                AddMark("Error: go to error state");
                NotifySkeletonAboutDying();
                Become(&TThis::ErrorState);
                return;
            }

            if (Buffer) {
                ui8 *buffer = reinterpret_cast<ui8*>(Buffer.GetContiguousSpanMut().data());
                ui32 dataSize = OriginalBlobId.BlobSize();

                AddMark("Apply xor diff");
                GType.ApplyXorDiff(TErasureType::CrcModeNone, dataSize, buffer, xorDiffs, fromPart - 1, toPart - 1);

                if (ReceivedXorDiffCount == WaitedXorDiffCount) {
                    SendVPut();
                }

                xorDiffs.clear();
            } else {
                ReceivedXorDiffs.emplace_back(std::move(xorDiffs), fromPart,
                        ev->Sender, ev->Cookie);
            }
        }

        void NotifySkeletonAboutDying() {
            AddMark("Notify about dying");
            YDB_LOG_DEBUG("NotifySkeletonAboutDying;",
                {"marker", "BSVSP17"},
                {"VDiskLogPrefix", VDiskLogPrefix});
            Send(LeaderId, NActors::NewEvent<TEvVPatchDyingRequest>(PatchedBlobId));
        }

        void HandleInStartState(TKikimrEvents::TEvWakeup::TPtr &/*ev*/) {
            ErrorReason = "TEvVPatch: the vpatch actor died due to a deadline, before receiving diff";
            AddMark("Error: the vpatch actor died due to a deadline in start state");
            YDB_LOG_ERROR(ErrorReason,
                {"marker", "BSVSP11"},
                {"VDiskLogPrefix", VDiskLogPrefix});
            SendVPatchFoundParts(NKikimrProto::ERROR);
            NotifySkeletonAboutDying();
            Become(&TThis::ErrorState);
        }

        void HandleInWaitState(TKikimrEvents::TEvWakeup::TPtr &/*ev*/) {
            ErrorReason = "TEvVPatch: the vpatch actor died due to a deadline, before receiving diff";
            AddMark("Error: the vpatch actor died due to a deadline in wait state");
            YDB_LOG_ERROR(ErrorReason,
                {"marker", "BSVSP16"},
                {"VDiskLogPrefix", VDiskLogPrefix});
            NotifySkeletonAboutDying();
            Become(&TThis::ErrorState);
        }

        void HandleInDataStates(TKikimrEvents::TEvWakeup::TPtr &/*ev*/) {
            ErrorReason = "TEvVPatch: the vpatch actor died due to a deadline, after receiving diff";
            AddMark("Error: the vpatch actor died due to a deadline in data state");
            YDB_LOG_ERROR(ErrorReason,
                {"marker", "BSVSP12"},
                {"VDiskLogPrefix", VDiskLogPrefix});
            SendVPatchResult(NKikimrProto::ERROR);
            NotifySkeletonAboutDying();
            Become(&TThis::ErrorState);
        }

        void HandleInParityStates(TKikimrEvents::TEvWakeup::TPtr &/*ev*/) {
            ErrorReason = "TEvVPatch: the vpatch actor died due to a deadline, after receiving diff";
            AddMark("Error: the vpatch actor died due to a deadline in parity state");
            YDB_LOG_ERROR(ErrorReason,
                {"marker", "BSVSP20"},
                {"VDiskLogPrefix", VDiskLogPrefix});
            SendVPatchResult(NKikimrProto::ERROR);
            NotifySkeletonAboutDying();
            Become(&TThis::ErrorState);
        }

        STATEFN(StartState) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvBlobStorage::TEvVGetResult, HandleVGetRangeResult)
                hFunc(TEvBlobStorage::TEvVPatchXorDiff, Handle)
                hFunc(TEvBlobStorage::TEvVPatchDiff, HandleForceEnd)
                hFunc(TKikimrEvents::TEvWakeup, HandleInStartState)
                default: Y_FAIL_S(VDiskLogPrefix << " unexpected event " << ev->GetTypeName());
            }
        }

        STATEFN(WaitState) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvBlobStorage::TEvVPatchDiff, Handle)
                hFunc(TEvBlobStorage::TEvVPatchXorDiff, Handle)
                hFunc(TKikimrEvents::TEvWakeup, HandleInWaitState)
                default: Y_FAIL_S(VDiskLogPrefix << " unexpected event " << ev->GetTypeName());
            }
        }

        STATEFN(ErrorState) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvBlobStorage::TEvVPatchDiff, HandleError)
                hFunc(TEvBlobStorage::TEvVPatchXorDiff, HandleError)
                IgnoreFunc(TEvBlobStorage::TEvVPatchXorDiffResult)
                // The dying request is already in flight; only its confirmation finishes teardown.
                IgnoreFunc(TKikimrEvents::TEvWakeup)
                sFunc(TEvVPatchDyingConfirm, PassAway)
                IgnoreFunc(TEvBlobStorage::TEvVGetResult)
                IgnoreFunc(TEvBlobStorage::TEvVPutResult)
                default: Y_FAIL_S(VDiskLogPrefix << " unexpected event " << ev->GetTypeName());
            }
        }

        STATEFN(DataState) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvBlobStorage::TEvVGetResult, HandleVGetResult)
                hFunc(TEvBlobStorage::TEvVPutResult, Handle)
                IgnoreFunc(TEvBlobStorage::TEvVPatchXorDiffResult)
                hFunc(TKikimrEvents::TEvWakeup, HandleInDataStates)
                default: Y_FAIL_S(VDiskLogPrefix << " unexpected event " << ev->GetTypeName());
            }
        }

        STATEFN(ParityState) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvBlobStorage::TEvVGetResult, HandleVGetResult)
                hFunc(TEvBlobStorage::TEvVPutResult, Handle)
                hFunc(TEvBlobStorage::TEvVPatchXorDiff, Handle)
                hFunc(TKikimrEvents::TEvWakeup, HandleInParityStates)
                default: Y_FAIL_S(VDiskLogPrefix << " unexpected event " << ev->GetTypeName());
            }
        }
    };

} // NKikimr::NPrivate

namespace NKikimr {

    TOwnedVPatchCtx::TOwnedVPatchCtx(TActorId parent, const TIntrusivePtr<TBlobStorageGroupInfo>& info,
            const TVDiskContextPtr& vCtx, bool useActorSystemTimeInBSQueue) {
        TIntrusivePtr<::NMonitoring::TDynamicCounters> patchGroup = vCtx->VDiskCounters.Regular->GetSubgroup("subsystem", "patch");
        NBackpressure::TQueueClientId clientId(NBackpressure::EQueueClientType::VPatch,
                vCtx->Top->GetOrderNumber(vCtx->ShortSelfVDisk));
        CreateQueuesForVDisks(AsyncBlobQueues, parent, info, vCtx, info->GetVDisks(), patchGroup,
                clientId, NKikimrBlobStorage::EVDiskQueueId::PutAsyncBlob, "PeerVPatch",
                TInterconnectChannels::IC_BLOBSTORAGE_ASYNC_DATA, useActorSystemTimeInBSQueue);
    }

    TOwnedVPatchCtx::~TOwnedVPatchCtx() {
        // During actor system teardown there is no activation to send from.
        if (NActors::TlsActivationContext) {
            for (const auto& [vdisk, queue] : AsyncBlobQueues) {
                TActivationContext::Send(queue, std::make_unique<TEvents::TEvPoison>());
            }
        }
    }

    IActor* CreateSkeletonVPatchActor(TActorId leaderId, const TBlobStorageGroupType &gType,
            TEvBlobStorage::TEvVPatchStart::TPtr &ev, TInstant now, TActorIDPtr skeletonFrontIDPtr,
            const ::NMonitoring::TDynamicCounters::TCounterPtr &vPatchFoundPartsMsgsPtr,
            const ::NMonitoring::TDynamicCounters::TCounterPtr &vPatchResMsgsPtr,
            const ::NMonitoring::TDynamicCounters::TCounterPtr &vPatchXorDiffResMsgsPtr,
            const NVDiskMon::TLtcHistoPtr &getHistogram, const NVDiskMon::TLtcHistoPtr &putHistogram,
            const TIntrusivePtr<TVPatchCtx> &vPatchCtx, const TString &vDiskLogPrefix, ui64 incarnationGuid,
            const TIntrusivePtr<TVDiskContext>& vCtx)
    {
        return new NPrivate::TSkeletonVPatchActor(leaderId, gType, ev, now, skeletonFrontIDPtr,
                vPatchFoundPartsMsgsPtr, vPatchResMsgsPtr, vPatchXorDiffResMsgsPtr, getHistogram, putHistogram,
                vPatchCtx, vDiskLogPrefix, incarnationGuid, vCtx);
    }

} // NKikimr
