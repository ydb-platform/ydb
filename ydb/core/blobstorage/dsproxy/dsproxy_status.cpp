#include "dsproxy.h"
#include "dsproxy_mon.h"
#include "dsproxy_quorum_tracker.h"
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>

namespace NKikimr {
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// STATUS request
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

class TBlobStorageGroupStatusRequest : public TBlobStorageGroupRequestActor {
    const TInstant Deadline;

    TStorageStatusFlags StatusFlags;
    ui64 Requests;
    ui64 Responses;
    TGroupQuorumTracker QuorumTracker;
    std::optional<float> ApproximateFreeSpaceShare;

    void Handle(TEvBlobStorage::TEvVStatusResult::TPtr &ev) {
        ProcessReplyFromQueue(ev->Get());
        const NKikimrBlobStorage::TEvVStatusResult& record = ev->Get()->Record;
        const NKikimrProto::EReplyStatus status = record.GetStatus();
        const TVDiskID vdisk = VDiskIDFromVDiskID(record.GetVDiskID());
        if (ev->Cookie != TVDiskIdShort(vdisk).GetRaw() || !TGroupQuorumTracker::IsValidStatus(status)) {
            ErrorReason = "Invalid TEvVStatusResult";
            return ReplyAndDie(NKikimrProto::ERROR);
        }

        DSP_LOG_LOG_S(PriorityForStatusInbound(status), "DSPS01", "Handle TEvVStatusResult"
            << " status# " << NKikimrProto::EReplyStatus_Name(status).data()
            << " From# " << vdisk.ToString()
            << " StatusFlags# " << (record.HasStatusFlags() ? Sprintf("%" PRIx32, record.GetStatusFlags()).data() : "NA")
            << " NodeId# " << Info->GetActorId(vdisk).NodeId());

        // A recovering realm can already take writes before it contributes to the group color.
        const bool normal = Info->IsInNormalState();
        if (record.HasStatusFlags() && (normal || Info->IsFailRealmIncluded(vdisk.FailRealm))) {
            StatusFlags.Merge(record.GetStatusFlags());
        }
        if (record.HasApproximateFreeSpaceShare() && (normal || Info->IsWriteTargetRealm(vdisk.FailRealm))) {
            const float value = record.GetApproximateFreeSpaceShare();
            ApproximateFreeSpaceShare = Min(ApproximateFreeSpaceShare.value_or(value), value);
        }
        ++Responses;

        switch (QuorumTracker.ProcessReply(vdisk, status)) {
            case NKikimrProto::OK:
                if (Responses == Requests) {
                    ReplyAndDie(NKikimrProto::OK);
                }
                break;

            case NKikimrProto::ERROR:
                ReplyAndDie(NKikimrProto::ERROR);
                break;

            default:
                break;
        }
    }

    void ReplyAndDie(NKikimrProto::EReplyStatus status) override {
        auto result = NActors::MakeEventUnique<TEvBlobStorage::TEvStatusResult>(status, StatusFlags.Raw);
        if (ApproximateFreeSpaceShare) {
            result->ApproximateFreeSpaceShare = *ApproximateFreeSpaceShare;
        }
        result->ErrorReason = ErrorReason;
        DSP_LOG_DEBUG_S("DSPS03", "ReplyAndDie Result# " << result->Print(false));
        SendResponseAndDie(std::move(result));
    }

    std::unique_ptr<IEventBase> RestartQuery(ui32 counter) override {
        ++*Mon->NodeMon->RestartStatus;
        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvStatus>(Deadline);
        ev->RestartCounter = counter;
        return ev;
    }

public:
    ::NMonitoring::TDynamicCounters::TCounterPtr& GetActiveCounter() const override {
        return Mon->ActiveStatus;
    }

    ERequestType GetRequestType() const override {
        return ERequestType::Status;
    }

    TBlobStorageGroupStatusRequest(TBlobStorageGroupStatusParameters& params)
        : TBlobStorageGroupRequestActor(params)
        , Deadline(params.Common.Event->Deadline)
        , Requests(0)
        , Responses(0)
        , QuorumTracker(Info.Get())
    {}

    void Bootstrap() override {
        DSP_LOG_INFO_S("DSPS05", "bootstrap"
            << " ActorId# " << SelfId()
            << " Group# " << Info->GroupID
            << " Deadline# " << Deadline
            << " RestartCounter# " << RestartCounter);

        for (const auto& vdisk : Info->GetVDisks()) {
            const ui64 cookie = TVDiskIdShort(Info->GetVDiskId(vdisk.OrderNumber)).GetRaw();

            auto vd = Info->GetVDiskId(vdisk.OrderNumber);
            if (Info->IsFailRealmExcluded(vd.FailRealm)) {
                continue;
            }
            DSP_LOG_DEBUG_S("DSPS04", "Sending TEvVStatus"
                << " vDiskId# " << vd
                << " node# " << Info->GetActorId(vd).NodeId());

            auto msg = std::make_unique<TEvBlobStorage::TEvVStatus>(vd);
            SendToQueue(std::move(msg), cookie);
            ++Requests;
        }

        Become(&TBlobStorageGroupStatusRequest::StateWait);

        if (Requests == 0) {
            ReplyAndDie(NKikimrProto::OK);
        }
    }

    STATEFN(StateWait) {
        if (ProcessEvent(ev)) {
            return;
        }
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobStorage::TEvVStatusResult, Handle);
        }
    }
};

IActor* CreateBlobStorageGroupStatusRequest(TBlobStorageGroupStatusParameters params) {
    return new TBlobStorageGroupStatusRequest(params);
}

} // NKikimr
