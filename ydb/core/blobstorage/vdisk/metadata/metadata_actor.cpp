#include "metadata_actor.h"

#include <ydb/core/blobstorage/vdisk/common/blobstorage_dblogcutter.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>

#include <deque>
#include <optional>
#include <utility>

namespace NKikimr {

class TMetadataActor : public TActor<TMetadataActor> {
    TIntrusivePtr<TVDiskLogContext> LogCtx;
    NKikimrVDiskData::TMetadataEntryPoint MetadataEntryPoint;

    struct TPendingCommit {
        TActorId Sender;
        ui64 Cookie;
        std::optional<NKikimrVDiskData::TElectionState> ElectionState;
    };

    ui64 CurEntryPointLsn = 0;
    ui64 DeferredCutLsn = 0;
    std::deque<TPendingCommit> PendingCommits;
    bool CommitInFlight = false;
    std::optional<TPendingCommit> InFlightCommit;

    void WriteEntryPoint() {
        if (CommitInFlight) {
            return;
        }

        if (!PendingCommits.empty()) {
            InFlightCommit = std::move(PendingCommits.front());
            PendingCommits.pop_front();
            if (InFlightCommit->ElectionState) {
                MetadataEntryPoint.MutableElection()->CopyFrom(*InFlightCommit->ElectionState);
            }
        }

        NPDisk::TCommitRecord commitRecord;
        commitRecord.IsStartingPoint = true;

        TRcBuf data(TRcBuf::Uninitialized(MetadataEntryPoint.ByteSizeLong()));
        const bool success = MetadataEntryPoint.SerializeToArray(
                reinterpret_cast<uint8_t*>(data.UnsafeGetDataMut()), data.GetSize());
        Y_VERIFY_S(success, LogCtx->VCtx->VDiskLogPrefix);

        TLsnSeg seg = LogCtx->LsnMngr->AllocLsnForLocalUse();

        auto msg = NActors::MakeEventUnique<NPDisk::TEvLog>(LogCtx->PDiskCtx->Dsk->Owner,
            LogCtx->PDiskCtx->Dsk->OwnerRound, TLogSignature::SignatureMetadata,
            commitRecord, data, seg, nullptr, TWriteSource::MetadataCommit,
            NPDisk::TEvLog::TCallback());

        Send(LogCtx->LoggerId, msg.release());

        CommitInFlight = true;
    }

    void Handle(TEvCommitVDiskMetadata::TPtr& ev) {
        if (!LogCtx->WriteMetadata) {
            const auto status = ev->Get()->ElectionState ? NKikimrProto::ERROR : NKikimrProto::OK;
            Send(ev->Sender, NActors::NewEvent<TEvCommitVDiskMetadataDone>(status), 0, ev->Cookie);
            return;
        }

        PendingCommits.push_back({ev->Sender, ev->Cookie, ev->Get()->ElectionState});
        WriteEntryPoint();
    }

    void Handle(NPDisk::TEvLogResult::TPtr& ev) {
        CHECK_PDISK_RESPONSE(LogCtx->VCtx, ev, TActivationContext::AsActorContext());

        CommitInFlight = false;
        auto inFlightCommit = std::exchange(InFlightCommit, std::nullopt);

        if (ev->Get()->Status == NKikimrProto::OK) {
            CurEntryPointLsn = ev->Get()->Results.back().Lsn;
            if (inFlightCommit) {
                Send(inFlightCommit->Sender, NActors::NewEvent<TEvCommitVDiskMetadataDone>(NKikimrProto::OK), 0,
                    inFlightCommit->Cookie);
            }
            Send(LogCtx->LogCutterId, NActors::NewEvent<TEvVDiskCutLog>(TEvVDiskCutLog::Metadata, CurEntryPointLsn));
            if (!PendingCommits.empty() || CurEntryPointLsn < DeferredCutLsn) {
                WriteEntryPoint();
            }
        }
    }

    void Handle(NPDisk::TEvCutLog::TPtr& ev) {
        const ui64 lsn = ev->Get()->FreeUpToLsn;
        if (!LogCtx->WriteMetadata || CurEntryPointLsn >= lsn) {
            return;
        }

        // An election write may already have its LSN when PDisk requests a later cut.
        // Keep the highest such request until a subsequent entry point covers it.
        if ((InFlightCommit && InFlightCommit->ElectionState) || CurEntryPointLsn < DeferredCutLsn) {
            DeferredCutLsn = Max(DeferredCutLsn, lsn);
        }
        WriteEntryPoint();
    }

    void HandlePoison(TEvents::TEvPoisonPill::TPtr& /*ev*/, const TActorContext& /*ctx*/) {
        PassAway();
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvCommitVDiskMetadata, Handle)
        hFunc(NPDisk::TEvLogResult, Handle)
        hFunc(NPDisk::TEvCutLog, Handle)
        HFunc(TEvents::TEvPoisonPill, HandlePoison)
    )

    PDISK_TERMINATE_STATE_FUNC_DEF;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::BS_VDISK_METADATA_ACTOR;
    }

    TMetadataActor(const TIntrusivePtr<TVDiskLogContext>& logCtx,
            NKikimrVDiskData::TMetadataEntryPoint metadataEntryPoint)
        : TActor(&TThis::StateFunc)
        , LogCtx(logCtx)
        , MetadataEntryPoint(metadataEntryPoint)
    {}
};

IActor *CreateMetadataActor(const TIntrusivePtr<TVDiskLogContext>& logCtx,
        NKikimrVDiskData::TMetadataEntryPoint metadataEntryPoint)
{
    return new TMetadataActor(logCtx, metadataEntryPoint);
}

} // NKikimr
