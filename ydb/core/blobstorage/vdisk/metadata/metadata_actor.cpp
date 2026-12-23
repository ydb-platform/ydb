#include "metadata_actor.h"

#include <google/protobuf/util/message_differencer.h>
#include <ydb/core/base/services/blobstorage_service_id.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>

#include <ydb/core/blobstorage/vdisk/common/blobstorage_dblogcutter.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>

#include <deque>
#include <optional>
#include <utility>

namespace NKikimr {

TVDiskGroupConfig MakeVDiskGroupConfig(const TBlobStorageGroupInfo& info, ui64 incarnationGuid,
        std::optional<ui32> metadataGeneration) {
    TVDiskGroupConfig config;
    config.SetIncarnationGuid(incarnationGuid);
    if (metadataGeneration) {
        config.SetMetadataGeneration(*metadataGeneration);
    }
    // Normalize implicit defaults. Pool settings and key rotation can change without
    // advancing the group generation and do not determine the metadata quorum.
    auto* group = config.MutableGroup();
    group->SetGroupID(info.GroupID.GetRawId());
    group->SetGroupGeneration(info.GroupGeneration);
    group->SetErasureSpecies(info.Type.GetErasure());
    group->SetMirror3dcState(info.GetMirror3dcState().State);
    const auto& realms = info.GetTopology().FailRealms;
    for (ui32 i = 0; i < realms.size(); ++i) {
        auto* ring = group->AddRings();
        ring->SetState(info.GetFailRealmState(i));
        for (const auto& domain : realms[i].FailDomains) {
            auto* target = ring->AddFailDomains();
            for (const auto& disk : domain.VDisks) {
                const auto [node, pdisk, slot] = DecomposeVDiskServiceId(info.GetActorId(disk.OrderNumber));
                auto* location = target->AddVDiskLocations();
                location->SetNodeID(node);
                location->SetPDiskID(pdisk);
                location->SetVDiskSlotID(slot);
            }
        }
    }
    return config;
}

bool CanStartWithGroupConfig(const TVDiskGroupConfig& stored, const TVDiskGroupConfig& current) {
    const auto& before = stored.GetGroup();
    const auto& after = current.GetGroup();
    return stored.HasGroup() && before.GetGroupID() == after.GetGroupID()
        && (before.GetGroupGeneration() < after.GetGroupGeneration()
            || google::protobuf::util::MessageDifferencer::Equals(before, after));
}

void PrepareMetadataSync(const TVDiskGroupConfig& stored, TVDiskGroupConfig& current,
        ui32 selfRealm, bool replicated) {
    using G = NKikimrBlobStorage::TGroupState;
    const auto& before = stored.GetGroup();
    const auto& after = current.GetGroup();
    const ui32 generation = after.GetGroupGeneration();
    const bool intact = stored.HasGroup() && stored.HasIncarnationGuid()
        && stored.GetIncarnationGuid() == current.GetIncarnationGuid() && before.GetGroupID() == after.GetGroupID();
    // Discard progress from versions which could certify the returning realm without
    // contacting the original one. Keep the placement for rollback checks.
    if (intact && stored.HasRequireTwoRealmSync() && stored.HasMetadataGeneration()
            && stored.GetMetadataGeneration() <= before.GetGroupGeneration()) {
        current.SetMetadataGeneration(stored.GetMetadataGeneration());
    }
    const bool same = intact && before.GetGroupGeneration() == generation;
    const bool adjacent = intact && generation && before.GetGroupGeneration() == generation - 1;
    const auto state = after.GetMirror3dcState();
    // Returning from Solo, skipping generations or starting with no history must
    // first cover both included realms. A normal first exclusion is already fenced
    // by the DC_FAILURE repair. INV2_PENDING must tolerate losing its second realm.
    const bool completed = same && current.HasMetadataGeneration() && current.GetMetadataGeneration() == generation
        && !stored.GetRequireTwoRealmSync();
    current.SetRequireTwoRealmSync(state == G::DC_FAILURE_INV1 && !completed
        && !(adjacent && before.GetMirror3dcState() == G::DC_FAILURE));

    const bool active = state == G::DC_SOLO_RECOVERY_INV1 || state == G::DC_SOLO_RECOVERY_INV2;
    if (active && current.HasMetadataGeneration() && before.RingsSize() == 3 && after.RingsSize() == 3
            && selfRealm < 3 && IsIncluded(after.GetRings(selfRealm).GetState())) {
        const bool widening = (state == G::DC_SOLO_RECOVERY_INV1 && before.GetMirror3dcState() == G::DC_SOLO_RECOVERY_INV1_PENDING)
            || (state == G::DC_SOLO_RECOVERY_INV2 && before.GetMirror3dcState() == G::DC_SOLO_RECOVERY_INV2_PENDING);
        if ((same && stored.GetReplicatedBeforeSoloRecovery()) || (adjacent && widening && replicated
                && current.GetMetadataGeneration() == generation - 1
                && IsIncluded(before.GetRings(selfRealm).GetState()))) {
            current.SetReplicatedBeforeSoloRecovery(true);
        }
    }
}

bool CanConfirmLocalFinal(const TVDiskGroupConfig& config) {
    using G = NKikimrBlobStorage::TGroupState;
    if (!config.HasRequireTwoRealmSync() || config.GetRequireTwoRealmSync() || !config.HasMetadataGeneration()) {
        return false;
    }
    const auto state = config.GetGroup().GetMirror3dcState();
    const ui32 generation = config.GetGroup().GetGroupGeneration();
    const ui32 synced = config.GetMetadataGeneration();
    const bool current = generation && synced == generation;
    const bool previous = synced && generation && synced == generation - 1;
    switch (state) {
        case G::DC_FAILURE_INV1:
            return current;
        case G::DC_FAILURE_INV2_PENDING:
        case G::DC_FAILURE_INV2:
            return current || previous;
        case G::DC_SOLO_RECOVERY_INV1:
        case G::DC_SOLO_RECOVERY_INV2:
            return (current || previous) && config.GetReplicatedBeforeSoloRecovery();
        default:
            return false;
    }
}

class TMetadataActor : public TActor<TMetadataActor> {
    TIntrusivePtr<TVDiskLogContext> LogCtx;
    NKikimrVDiskData::TMetadataEntryPoint MetadataEntryPoint;

    struct TPendingCommit {
        TActorId Sender;
        ui64 Cookie;
        std::optional<NKikimrVDiskData::TElectionState> ElectionState;
        std::optional<TVDiskGroupConfig> GroupConfig;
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
            if (InFlightCommit->GroupConfig) {
                *MetadataEntryPoint.MutableGroupConfig() = std::move(*InFlightCommit->GroupConfig);
            }
        }

        NPDisk::TCommitRecord commitRecord;
        commitRecord.IsStartingPoint = true;

        TRcBuf data(TRcBuf::Uninitialized(MetadataEntryPoint.ByteSizeLong()));
        const bool success = MetadataEntryPoint.SerializeToArray(
                reinterpret_cast<uint8_t*>(data.UnsafeGetDataMut()), data.GetSize());
        Y_VERIFY_S(success, LogCtx->VCtx->VDiskLogPrefix);

        TLsnSeg seg = LogCtx->LsnMngr->AllocLsnForLocalUse();

        Send(LogCtx->LoggerId, NActors::NewEvent<NPDisk::TEvLog>(LogCtx->PDiskCtx->Dsk->Owner,
            LogCtx->PDiskCtx->Dsk->OwnerRound, TLogSignature::SignatureMetadata,
            commitRecord, data, seg, nullptr, TWriteSource::MetadataCommit,
            NPDisk::TEvLog::TCallback()));

        CommitInFlight = true;
    }

    void Handle(TEvCommitVDiskMetadata::TPtr& ev) {
        if (!LogCtx->WriteMetadata) {
            const auto status = ev->Get()->ElectionState || ev->Get()->GroupConfig
                ? NKikimrProto::ERROR : NKikimrProto::OK;
            Send(ev->Sender, NActors::NewEvent<TEvCommitVDiskMetadataDone>(status), 0, ev->Cookie);
            return;
        }

        PendingCommits.push_back({ev->Sender, ev->Cookie, std::move(ev->Get()->ElectionState),
            std::move(ev->Get()->GroupConfig)});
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

        // A metadata write may already have its LSN when PDisk requests a later cut.
        // Keep the highest such request until a subsequent entry point covers it.
        if (InFlightCommit || CurEntryPointLsn < DeferredCutLsn) {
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
