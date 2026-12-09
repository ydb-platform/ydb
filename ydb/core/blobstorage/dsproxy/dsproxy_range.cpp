#include "dsproxy.h"
#include "dsproxy_mon.h"
#include "dsproxy_quorum_tracker.h"
#include "dsproxy_blob_tracker.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>

namespace NKikimr {

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// RANGE request
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

class TBlobStorageGroupRangeRequest : public TBlobStorageGroupRequestActor {
    static constexpr ui32 MaxBlobsToQueryAtOnce = 8096;

    const ui64 TabletId;
    const TLogoBlobID From;
    const TLogoBlobID To;
    const TInstant Deadline;
    const bool MustRestoreFirst;
    const bool IsIndexOnly;
    const ui32 ForceBlockedGeneration;
    const bool Decommission;

    TMap<TLogoBlobID, TBlobStatusTracker> BlobStatus;
    TBlobStorageGroupInfo::TGroupVDisks IncompleteScanDisks;
    TBlobStorageGroupInfo::TGroupVDisks FailedVDisks;

    ui32 NumVGetsPending = 0;

    struct TBlobQueryItem {
        TLogoBlobID BlobId;
        bool RequiredToBePresent;

        TBlobQueryItem(const TLogoBlobID& blobId, bool requiredToBePresent)
            : BlobId(blobId)
            , RequiredToBePresent(requiredToBePresent)
        {}
    };
    TVector<TBlobQueryItem> BlobsToGet;

    bool CheckRangeQuorum() const {
        if (Info->Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc) {
            return Info->GetQuorumChecker().CheckFailModelForGroup(IncompleteScanDisks);
        }
        using Q = TMirror3dcWriteQuorumChecker;
        return Q::CheckFailModelForGroup(*Info, ForceBlockedGeneration ? IncompleteScanDisks : FailedVDisks)
            && Q::CheckReadFailModelForGroup(*Info, IncompleteScanDisks);
    }

    void SendReply(std::unique_ptr<TEvBlobStorage::TEvRangeResult> reply) {
        Mon->CountRangeResponseTime(TActivationContext::Monotonic() - RequestStartTime);
        SendResponseAndDie(std::move(reply));
    }

    void SendQueryToVDisk(const TVDiskID &vdisk, const TLogoBlobID &from, const TLogoBlobID &to) {
        // prepare new index query message
        auto msg = TEvBlobStorage::TEvVGet::CreateRangeIndexQuery(vdisk, Deadline, NKikimrBlobStorage::EGetHandleClass::FastRead,
                TEvBlobStorage::TEvVGet::EFlags::ShowInternals, {}, from, to, MaxBlobsToQueryAtOnce, nullptr,
                TEvBlobStorage::TEvVGet::TForceBlockTabletData(TabletId, ForceBlockedGeneration));

        // disable barrier checking
        msg->Record.SetSuppressBarrierCheck(true);

        // trace message and send it to queue
        SendToQueue(std::move(msg), 0);

        // add pending count
        ++NumVGetsPending;
    }

    void Handle(TEvBlobStorage::TEvVGetResult::TPtr &ev) {
        ProcessReplyFromQueue(ev->Get());

        const auto& record = ev->Get()->Record;
        Y_ABORT_UNLESS(record.HasStatus());
        NKikimrProto::EReplyStatus status = record.GetStatus();

        Y_ABORT_UNLESS(record.HasVDiskID());
        const TVDiskID vdisk = VDiskIDFromVDiskID(record.GetVDiskID());

        DSP_LOG_DEBUG_S("DSR01", "received"
            << " VDiskId# " << vdisk
            << " TEvVGetResult# " << ev->Get()->ToString());

        Y_ABORT_UNLESS(NumVGetsPending > 0);
        --NumVGetsPending;

        bool isOk = status == NKikimrProto::OK;
        switch (status) {
            default:
                // unexpected status from VDisk -- treat it as an error from this disk
            case NKikimrProto::ERROR:
            case NKikimrProto::VDISK_ERROR_STATE: {
                const TBlobStorageGroupInfo::TGroupVDisks failed(&Info->GetTopology(), vdisk);
                IncompleteScanDisks |= failed;
                FailedVDisks |= failed;
                if (!CheckRangeQuorum()) {
                    ErrorReason = "Failed disks check fails on non-OK event status";
                    return ReplyAndDie(NKikimrProto::ERROR);
                }
                break;
            }

            case NKikimrProto::OK:
                if (record.ResultSize() == 0 && record.GetIsRangeOverflow()) {
                    isOk = false;
                    DSP_LOG_CRIT_S("DSR09", "Don't know how to interpret an empty range with IsRangeOverflow set." <<
                            " TEvVGetResult# " << ev->Get()->ToString());
                    IncompleteScanDisks |= TBlobStorageGroupInfo::TGroupVDisks(&Info->GetTopology(), vdisk);
                    if (!CheckRangeQuorum()) {
                        ErrorReason = "Failed disks check fails on OK event status";
                        return ReplyAndDie(NKikimrProto::ERROR);
                    }
                }
                break;

        }

        if (isOk) {
            TLogoBlobID lastBlobId = From;
            for (const NKikimrBlobStorage::TQueryResult& blob : record.GetResult()) {
                if (!blob.HasBlobID()) {
                    ErrorReason = "TEvVGetResult item without BlobID";
                    return ReplyAndDie(NKikimrProto::ERROR);
                }
                const TLogoBlobID blobId(LogoBlobIDFromLogoBlobID(blob.GetBlobID()));
                const TLogoBlobID fullId(blobId.FullID());

                // as this is index only query, we operate only with full blob ids, not using parts
                if (blobId != fullId) {
                    ErrorReason = TStringBuilder() << "TEvVGetResult item is not a full blob id# " << blobId.ToString();
                    return ReplyAndDie(NKikimrProto::ERROR);
                }

                auto it = BlobStatus.find(fullId);
                if (it == BlobStatus.end()) {
                    it = BlobStatus.emplace(fullId, TBlobStatusTracker(fullId, Info.Get())).first;
                }
                if (!it->second.UpdateFromResponseData(blob, vdisk, Info.Get())) {
                    ErrorReason = TStringBuilder() << "malformed TEvVGetResult item# " << blob.ShortDebugString();
                    return ReplyAndDie(NKikimrProto::ERROR);
                }

                if (From <= To ? lastBlobId > fullId : lastBlobId < fullId) {
                    ErrorReason = "Blob IDs are out of order in TEvVGetResult";
                    return ReplyAndDie(NKikimrProto::ERROR);
                }
                // remember last processed blob id to resume query
                lastBlobId = fullId;
            }

            // check if the response was full -- this means that we (may) have to continue querying
            if (record.ResultSize() >= MaxBlobsToQueryAtOnce || record.GetIsRangeOverflow()) {
                TLogoBlobID from(From), to(To);
                bool send = true;

                ui32 cookie = lastBlobId.Cookie();
                ui32 step = lastBlobId.Step();
                ui32 generation = lastBlobId.Generation();
                ui8 channel = lastBlobId.Channel();

                if (from <= to) {
                    // forward query; we have to patch 'from' with successor of lastBlobId
                    if (cookie++ == TLogoBlobID::MaxCookie) {
                        cookie = 0; // overflow -- reset to zero
                        if (step++ == Max<ui32>()) { // if the step was maximum possible, it is reset to zero
                            if (generation++ == Max<ui32>()) {
                                if (channel++ == Max<ui8>()) {
                                    send = false;
                                }
                            }
                        }
                    }

                    from = TLogoBlobID(TabletId, generation, step, channel, 0 /* blobSize */, cookie);
                    send = send && from <= to;
                } else {
                    // backward query; we have to patch 'from' with predecessor of lastBlobId
                    if (!cookie--) {
                        cookie = TLogoBlobID::MaxCookie;
                        if (!step--) { // if the step was zero, it is set to Max<ui32> automatically and so for generation
                            if (!generation--) {
                                if (!channel--) {
                                    send = false;
                                }
                            }
                        }
                    }

                    // CrcMode sorts before BlobSize, so MaxBlobSize alone does not cover blobs with CRC.
                    from = TLogoBlobID::Make(TabletId, generation, step, channel,
                        TLogoBlobID::MaxBlobSize, cookie, TLogoBlobID::MaxCrcMode);
                    send = send && to < from;
                }

                if (send) {
                    SendQueryToVDisk(vdisk, from, to);
                }
            }
        }

        if (!NumVGetsPending) {
            std::unique_ptr<TEvBlobStorage::TEvRangeResult> result;
            if (IsIndexOnly && !MustRestoreFirst) {
                result.reset(new TEvBlobStorage::TEvRangeResult(NKikimrProto::OK, From, To, Info->GroupID));
            }

            for (const auto& [blobId, tracker] : BlobStatus) {
                bool lostByIngress = false;
                bool requiredToBePresent = false;
                switch (tracker.GetBlobState(Info.Get(), &lostByIngress, &IncompleteScanDisks)) {
                    case TBlobStorageGroupInfo::EBS_DISINTEGRATED:
                        DSP_LOG_ERROR_S("DSR02", "disintegrated");
                        ErrorReason = "BS disintegrated";
                        return ReplyAndDie(NKikimrProto::ERROR);

                    case TBlobStorageGroupInfo::EBS_UNRECOVERABLE_FRAGMENTARY:
                        // try to recover, but this try will fail; in case when we see that blob was confirmed, we
                        // issue an error to tablet
                        requiredToBePresent = lostByIngress && IngressAsAReasonForErrorEnabled;
                        break;

                    case TBlobStorageGroupInfo::EBS_RECOVERABLE_FRAGMENTARY:
                        // blob is recoverable so we recover it
                        requiredToBePresent = true;
                        break;

                    case TBlobStorageGroupInfo::EBS_RECOVERABLE_DOUBTED:
                        // there are doubts about blob's origin, we assume that it haven't been confirmed to writer
                        break;

                    case TBlobStorageGroupInfo::EBS_FULL:
                        // the blob is full so it should be successfully read
                        requiredToBePresent = true;
                        break;
                }

                if (result) {
                    const auto& [keep, doNotKeep] = tracker.GetKeepFlags();
                    result->Responses.emplace_back(blobId, TString(), keep, doNotKeep);
                } else {
                    BlobsToGet.emplace_back(blobId, requiredToBePresent);
                }
            }

            if (result) {
                if (To < From) { // BlobsToGet are kept in ascending order, but we are expected to reply in descending one
                    auto& r = result->Responses;
                    std::reverse(r.begin(), r.end());
                }
                DSP_LOG_LOG_S(NLog::PRI_INFO, "DSR00", "Result# " << result->Print(false));
                SendReply(std::move(result));
            } else if (BlobsToGet) {
                SendGetRequest();
            } else {
                // reply with empty set
                ReplyAndDie(NKikimrProto::OK);
            }
        }
    }

    void SendGetRequest() {
        // build array of queries to send to DS proxy
        const ui32 queryCount = BlobsToGet.size();
        TArrayHolder<TEvBlobStorage::TEvGet::TQuery> queries(new TEvBlobStorage::TEvGet::TQuery[queryCount]);
        TEvBlobStorage::TEvGet::TQuery *query = queries.Get();
        for (const TBlobQueryItem& item : BlobsToGet) {
            query->Set(item.BlobId, 0, 0);
            ++query;
        }
        Y_ABORT_UNLESS(query == queries.Get() + queryCount);

        // register query in wilson and send it to DS proxy
        auto get = std::make_unique<TEvBlobStorage::TEvGet>(queries, queryCount, Deadline,
                NKikimrBlobStorage::EGetHandleClass::FastRead, MustRestoreFirst, IsIndexOnly,
                TEvBlobStorage::TEvGet::TForceBlockTabletData(TabletId, ForceBlockedGeneration));
        get->IsInternal = true;
        get->Decommission = Decommission;

        DSP_LOG_DEBUG_S("DSR08", "sending TEvGet# " << get->ToString());

        SendToProxy(std::move(get), 0, Span.GetTraceId());

        // switch state
        Become(&TBlobStorageGroupRangeRequest::StateGet);
    }

    TString DumpBlobsToGet() const {
        TStringStream str("[");
        for (ui32 i = 0; i < BlobsToGet.size(); ++i) {
            str << (i ? " " : "")
                << BlobsToGet[i].BlobId.ToString() << "/"
                << (BlobsToGet[i].RequiredToBePresent ? "true" : "false");
        }
        str << "]";
        return str.Str();
    }

    void Handle(TEvBlobStorage::TEvGetResult::TPtr &ev) {
        TEvBlobStorage::TEvGetResult &getResult = *ev->Get();
        NKikimrProto::EReplyStatus status = getResult.Status;
        if (status != NKikimrProto::OK) {
            DSP_LOG_ERROR_S("DSR03", "Handle TEvGetResult status# " << NKikimrProto::EReplyStatus_Name(status).data());
            ErrorReason = getResult.ErrorReason;
            ReplyAndDie(status);
            return;
        }

        std::unique_ptr<TEvBlobStorage::TEvRangeResult> result(new TEvBlobStorage::TEvRangeResult(status, From, To, Info->GroupID));
        result->Responses.reserve(getResult.ResponseSz);
        if (getResult.ResponseSz != BlobsToGet.size()) {
            ErrorReason = TStringBuilder() << "TEvGetResult response count mismatch, expected# " << BlobsToGet.size()
                << " got# " << getResult.ResponseSz;
            return ReplyAndDie(NKikimrProto::ERROR);
        }
        for (ui32 i = 0; i < getResult.ResponseSz; ++i) {
            TEvBlobStorage::TEvGetResult::TResponse &response = getResult.Responses[i];
            if (response.Id != BlobsToGet[i].BlobId) {
                ErrorReason = TStringBuilder() << "TEvGetResult response id mismatch at index# " << i
                    << " expected# " << BlobsToGet[i].BlobId.ToString() << " got# " << response.Id.ToString();
                return ReplyAndDie(NKikimrProto::ERROR);
            }

            if (getResult.Responses[i].Status == NKikimrProto::OK) {
                result->Responses.emplace_back(response.Id, IsIndexOnly ? TString() : response.Buffer.ConvertToString(),
                    response.Keep, response.DoNotKeep);
            } else if (getResult.Responses[i].Status != NKikimrProto::NODATA || BlobsToGet[i].RequiredToBePresent) {
                // it's okay to get NODATA if blob wasn't confirmed -- this blob is simply thrown out of resulting
                // set; otherwise we return error about lost data
                DSP_LOG_ERROR_S("DSR04", "Handle TEvGetResult status# " << NKikimrProto::EReplyStatus_Name(status)
                    << " Response[" << i << "]# " << NKikimrProto::EReplyStatus_Name(response.Status)
                    << " BlobsToGet# " << DumpBlobsToGet()
                    << " TEvGetResult# " << ev->Get()->ToString());
                ErrorReason = getResult.ErrorReason;
                ReplyAndDie(NKikimrProto::ERROR);
                return;
            }
        }
        if (To < From) {
            std::reverse(result->Responses.begin(), result->Responses.end());
        }
        DSP_LOG_LOG_S(NLog::PRI_INFO, "DSR05", "Result# " << result->Print(false));
        SendReply(std::move(result));
    }

    void ReplyAndDie(NKikimrProto::EReplyStatus status) override {
        std::unique_ptr<TEvBlobStorage::TEvRangeResult> result(new TEvBlobStorage::TEvRangeResult(
                    status, From, To, Info->GroupID));
        result->ErrorReason = ErrorReason;
        DSP_LOG_LOG_S(NLog::PRI_NOTICE, "DSR06", "Result# " << result->Print(false));
        SendReply(std::move(result));
    }

    std::unique_ptr<IEventBase> RestartQuery(ui32 counter) override {
        ++*Mon->NodeMon->RestartRange;
        auto ev = std::make_unique<TEvBlobStorage::TEvRange>(TabletId, From, To, MustRestoreFirst, Deadline, IsIndexOnly,
            ForceBlockedGeneration);
        ev->RestartCounter = counter;
        ev->Decommission = Decommission;
        return ev;
    }

public:
    ::NMonitoring::TDynamicCounters::TCounterPtr& GetActiveCounter() const override {
        return Mon->ActiveRange;
    }

    ERequestType GetRequestType() const override {
        return ERequestType::Range;
    }

    TBlobStorageGroupRangeRequest(TBlobStorageGroupRangeParameters& params)
        : TBlobStorageGroupRequestActor(params)
        , TabletId(params.Common.Event->TabletId)
        , From(params.Common.Event->From)
        , To(params.Common.Event->To)
        , Deadline(params.Common.Event->Deadline)
        , MustRestoreFirst(params.Common.Event->MustRestoreFirst)
        , IsIndexOnly(params.Common.Event->IsIndexOnly)
        , ForceBlockedGeneration(params.Common.Event->ForceBlockedGeneration)
        , Decommission(params.Common.Event->Decommission)
        , IncompleteScanDisks(&Info->GetTopology())
        , FailedVDisks(&Info->GetTopology())
    {}

    void Bootstrap() override {
        DSP_LOG_INFO_S("DSR07", "bootstrap"
            << " ActorId# " << SelfId()
            << " Group# " << Info->GroupID
            << " From# " << From.ToString()
            << " To# " << To.ToString()
            << " Deadline# " << Deadline.ToString()
            << " MustRestoreFirst# " << (MustRestoreFirst ? "true" : "false")
            << " IsIndexOnly# " << (IsIndexOnly ? "true" : "false")
            << " ForceBlockedGeneration# " << ForceBlockedGeneration
            << " RestartCounter# " << RestartCounter);

        // ensure we are querying ranges for the same tablet
        Y_ABORT_UNLESS(TabletId == From.TabletID());
        Y_ABORT_UNLESS(TabletId == To.TabletID());

        if (!CheckRangeQuorum()) {
            ErrorReason = "Group state cannot establish range completeness";
            return ReplyAndDie(NKikimrProto::ERROR);
        }

        // issue queries to all VDisks
        for (const auto& vdisk : Info->GetVDisks()) {
            const auto id = Info->GetVDiskId(vdisk.OrderNumber);
            if (!Info->IsFailRealmReadable(id.FailRealm)) {
                continue;
            }
            SendQueryToVDisk(id, From, To);
        }

        Become(&TBlobStorageGroupRangeRequest::StateWait);
    }

    STATEFN(StateWait) {
        if (ProcessEvent(ev)) {
            return;
        }
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobStorage::TEvVGetResult, Handle);
        }
    }

    STATEFN(StateGet) {
        if (ProcessEvent(ev)) {
            return;
        }
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobStorage::TEvGetResult, Handle);
        }
    }
};

IActor* CreateBlobStorageGroupRangeRequest(TBlobStorageGroupRangeParameters params) {
    return new TBlobStorageGroupRangeRequest(params);
}

};//NKikimr
