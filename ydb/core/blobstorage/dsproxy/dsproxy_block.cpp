#include "dsproxy.h"
#include "dsproxy_mon.h"
#include "dsproxy_quorum_tracker.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>

namespace NKikimr {
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// BLOCK request
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// TODO: Both block and get block must operate in terms of FailDomains, not VDisks
// TODO: Get response should wait for 2 copies on mirror, not 1
class TBlobStorageGroupBlockRequest : public TBlobStorageGroupRequestActor {
    const ui64 TabletId;
    const ui32 Generation;
    const std::optional<ui32> Version;
    const TInstant Deadline;
    const ui64 IssuerGuid;
    const TWriteSource WriteSource;
    const bool IsIdempotent;
    bool SeenAlready = false;
    bool SeenObsoleteVersion = false;
    ui32 ActualGeneration = 0;

    TGroupQuorumTracker QuorumTracker;

    void Handle(TEvBlobStorage::TEvVBlockResult::TPtr &ev) {
        ProcessReplyFromQueue(ev->Get());
        const NKikimrBlobStorage::TEvVBlockResult &record = ev->Get()->Record;
        const NKikimrProto::EReplyStatus status = record.GetStatus();
        const TVDiskID vdisk = VDiskIDFromVDiskID(record.GetVDiskID());
        if (ev->Cookie != TVDiskIdShort(vdisk).GetRaw()) {
            ErrorReason = "Invalid TEvVBlockResult";
            return ReplyAndDie(NKikimrProto::ERROR);
        }
        SeenObsoleteVersion |= record.GetIsTabletStorageInfoVersionObsolete();
        ActualGeneration = Max(ActualGeneration, record.GetGeneration());

        DSP_LOG_LOG_S(PriorityForStatusInbound(status), "DSPB01", "Handle TEvVBlockResult"
            << " status# " << NKikimrProto::EReplyStatus_Name(status).data()
            << " From# " << vdisk.ToString()
            << " NodeId# " << Info->GetActorId(vdisk).NodeId());

        Process(status, vdisk, record.HasIncarnationGuid() ? std::make_optional(record.GetIncarnationGuid()) : std::nullopt);
    }

    void Handle(TEvBlobStorage::TEvVStatusResult::TPtr &ev) {
        ProcessReplyFromQueue(ev->Get());
        const auto& record = ev->Get()->Record;
        const TVDiskID vdisk = VDiskIDFromVDiskID(record.GetVDiskID());
        if (ev->Cookie != TVDiskIdShort(vdisk).GetRaw()) {
            ErrorReason = "Invalid TEvVStatusResult";
            return ReplyAndDie(NKikimrProto::ERROR);
        }
        Process(record.GetStatus(), vdisk, record.HasIncarnationGuid()
            ? std::make_optional(record.GetIncarnationGuid()) : std::nullopt);
    }

    void Process(NKikimrProto::EReplyStatus status, const TVDiskID& vdisk, std::optional<ui64> incarnationGuid) {
        std::vector<TVDiskID> queryStatus, resend;
        if (status == NKikimrProto::ALREADY) {
            SeenAlready = !IsIdempotent;
            status = IsIdempotent ? NKikimrProto::OK : NKikimrProto::ERROR;
        }
        if (IsIdempotent && status == NKikimrProto::OK && !incarnationGuid) {
            status = NKikimrProto::ERROR;
        }
        if (!TGroupQuorumTracker::IsValidStatus(status)) {
            ErrorReason = TStringBuilder() << "Unexpected VDisk status " << status << " from " << vdisk;
            return ReplyAndDie(NKikimrProto::ERROR);
        }
        switch (NKikimrProto::EReplyStatus newStatus = incarnationGuid
                ? QuorumTracker.ProcessReplyWithCooldown(vdisk, status, TActivationContext::Monotonic(), *incarnationGuid, queryStatus,
                    resend, NumRecoveryEpochMismatches)
                : QuorumTracker.ProcessReply(vdisk, status)) {
            case NKikimrProto::OK:
                return ReplyAndDie(newStatus);

            case NKikimrProto::UNKNOWN:
                break;

            case NKikimrProto::ERROR: {
                TStringStream err;
                newStatus = SeenObsoleteVersion ? NKikimrProto::ERROR
                    : SeenAlready ? NKikimrProto::ALREADY : NKikimrProto::ERROR;
                err << "Status# " << NKikimrProto::EReplyStatus_Name(newStatus)
                    << " From# " << vdisk.ToString()
                    << " NodeId# " << Info->GetActorId(vdisk).NodeId()
                    << " QuorumTracker# ";
                QuorumTracker.Output(err);
                ErrorReason = err.Str();
                return ReplyAndDie(newStatus);
            }

            default:
                Y_ABORT("unexpected newStatus# %s", NKikimrProto::EReplyStatus_Name(newStatus).data());
        }
        for (const TVDiskID& vdiskId : queryStatus) {
            QuorumTracker.RequestSent(vdiskId, TActivationContext::Monotonic(), NumRecoveryEpochMismatches);
            SendToQueue(std::make_unique<TEvBlobStorage::TEvVStatus>(vdiskId), TVDiskIdShort(vdiskId).GetRaw());
        }
        for (const TVDiskID& vdiskId : resend) {
            SendBlockRequest(vdiskId);
        }
    }

    void ReplyAndDie(NKikimrProto::EReplyStatus status) override {
        auto result = NActors::MakeEventUnique<TEvBlobStorage::TEvBlockResult>(status);
        result->ErrorReason = ErrorReason;
        result->IsTabletStorageInfoVersionObsolete = status != NKikimrProto::OK && SeenObsoleteVersion;
        result->ActualGeneration = ActualGeneration;
        DSP_LOG_LOG_S(PriorityForStatusResult(status), "DSPB04", "Result# " << result->Print(false));
        Mon->CountBlockResponseTime(TActivationContext::Monotonic() - RequestStartTime);
        return SendResponseAndDie(std::move(result));
    }

    void SendBlockRequest(const TVDiskID& vdiskId) {
        const ui64 cookie = TVDiskIdShort(vdiskId).GetRaw();

        DSP_LOG_DEBUG_S("DSPB03", "Sending TEvVBlock Tablet# " << TabletId
            << " Generation# " << Generation
            << " vdiskId# " << vdiskId
            << " node# " << Info->GetActorId(vdiskId).NodeId());

        auto msg = std::make_unique<TEvBlobStorage::TEvVBlock>(TabletId, Generation, vdiskId, Deadline, WriteSource,
            IssuerGuid, Version);
        QuorumTracker.RequestSent(vdiskId, TActivationContext::Monotonic(), NumRecoveryEpochMismatches);
        SendToQueue(std::move(msg), cookie);
    }

    std::unique_ptr<IEventBase> RestartQuery(ui32 counter) override {
        ++*Mon->NodeMon->RestartBlock;
        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvBlock>(TabletId, Generation, Deadline, IssuerGuid, WriteSource,
            Version);
        ev->IsIdempotent = IsIdempotent;
        ev->RestartCounter = counter;
        return ev;
    }

public:

    ::NMonitoring::TDynamicCounters::TCounterPtr& GetActiveCounter() const override {
        return Mon->ActiveBlock;
    }

    ERequestType GetRequestType() const override {
        return ERequestType::Block;
    }

    TBlobStorageGroupBlockRequest(TBlobStorageGroupBlockParameters& params)
        : TBlobStorageGroupRequestActor(params)
        , TabletId(params.Common.Event->TabletId)
        , Generation(params.Common.Event->Generation)
        , Version(params.Common.Event->Version)
        , Deadline(params.Common.Event->Deadline)
        , IssuerGuid(params.Common.Event->IssuerGuid)
        , WriteSource(params.Common.Event->WriteSource)
        , IsIdempotent(params.Common.Event->IsIdempotent)
        , QuorumTracker(Info.Get())
    {
        TrackRecoveryEpochs = true;
    }

    void Bootstrap() override {
        DSP_LOG_DEBUG_S("DSPB05", "bootstrap"
            << " ActorId# " << SelfId()
            << " Group# " << Info->GroupID
            << " TabletId# " << TabletId
            << " Generation# " << Generation
            << " Deadline# " << Deadline
            << " RestartCounter# " << RestartCounter);

        for (const auto& vdisk : Info->GetVDisks()) {
            const auto vd = Info->GetVDiskId(vdisk.OrderNumber);
            if (!Info->IsWriteTargetRealm(vd.FailRealm)) {
                QuorumTracker.ExcludeDisk(vd);
                continue;
            }
            SendBlockRequest(vd);
        }

        Become(&TBlobStorageGroupBlockRequest::StateWait);
    }

    STATEFN(StateWait) {
        if (ProcessEvent(ev)) {
            return;
        }
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobStorage::TEvVBlockResult, Handle);
            hFunc(TEvBlobStorage::TEvVStatusResult, Handle);
        }
    }
};

IActor* CreateBlobStorageGroupBlockRequest(TBlobStorageGroupBlockParameters params) {
    return new TBlobStorageGroupBlockRequest(params);
}

} // NKikimr
