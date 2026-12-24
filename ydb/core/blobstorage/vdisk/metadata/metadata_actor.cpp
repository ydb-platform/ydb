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

TVDiskGroupConfig MakeVDiskGroupConfig(const TBlobStorageGroupInfo& info, ui64 incarnationGuid) {
    TVDiskGroupConfig config;
    config.SetIncarnationGuid(incarnationGuid);
    // Normalize implicit defaults. Pool settings and key rotation can change without
    // advancing the group generation and do not determine the metadata quorum.
    auto* group = config.MutableCurrentGroup();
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
    if (info.GroupGeneration == 1) {
        config.SetMetadataSourceRealms(Mirror3dcIncludedRealms(info.GetMirror3dcState().FailRealmStates));
    }
    return config;
}

bool CanStartWithGroupConfig(const TVDiskGroupConfig& stored, const TVDiskGroupConfig& current) {
    const auto& before = stored.GetCurrentGroup();
    const auto& after = current.GetCurrentGroup();
    return stored.HasCurrentGroup() && before.GetGroupID() == after.GetGroupID()
        && (before.GetGroupGeneration() < after.GetGroupGeneration()
            || google::protobuf::util::MessageDifferencer::Equals(before, after));
}

static bool SamePlacement(const NKikimrBlobStorage::TGroupInfo& before,
        const NKikimrBlobStorage::TGroupInfo& after) {
    if (before.GetGroupID() != after.GetGroupID() || before.GetErasureSpecies() != after.GetErasureSpecies()
            || before.RingsSize() != after.RingsSize()) {
        return false;
    }
    for (ui32 i = 0; i < before.RingsSize(); ++i) {
        const auto& a = before.GetRings(i);
        const auto& b = after.GetRings(i);
        if (a.FailDomainsSize() != b.FailDomainsSize()) {
            return false;
        }
        for (ui32 j = 0; j < a.FailDomainsSize(); ++j) {
            if (!google::protobuf::util::MessageDifferencer::Equals(a.GetFailDomains(j), b.GetFailDomains(j))) {
                return false;
            }
        }
    }
    return true;
}

static TMirror3dcGroupConfiguration RealmConfiguration(const NKikimrBlobStorage::TGroupInfo& group) {
    return {group.GetMirror3dcState(),
        {group.GetRings(0).GetState(), group.GetRings(1).GetState(), group.GetRings(2).GetState()}};
}

void PrepareMetadataSync(const TVDiskGroupConfig& stored, TVDiskGroupConfig& current) {
    const auto& before = stored.GetCurrentGroup();
    const auto& after = current.GetCurrentGroup();
    if (!stored.GetIncarnationGuid() || stored.GetIncarnationGuid() != current.GetIncarnationGuid()
            || before.RingsSize() != 3 || after.RingsSize() != 3 || !SamePlacement(before, after)) {
        return;
    }
    const auto from = RealmConfiguration(before);
    const auto to = RealmConfiguration(after);
    const ui32 generation = after.GetGroupGeneration();
    const bool restart = before.GetGroupGeneration() == generation;
    // A gap invalidates the incremental sources, not a checkpoint of the
    // same physical Hull. Carry its actual age across restarts until FullSync.
    const ui32 synced = stored.GetMetadataGeneration();
    const bool gap = generation > before.GetGroupGeneration() && generation - before.GetGroupGeneration() > 1;
    if (synced && synced <= before.GetGroupGeneration() && (gap || !stored.HasMetadataSourceRealms())
            && generation >= before.GetGroupGeneration() && generation - synced > 1) {
        current.SetMetadataGeneration(synced);
        return;
    }
    if ((restart && from != to) || (!restart && (!generation || before.GetGroupGeneration() != generation - 1))
            || !IsAllowedMirror3dcGroupTransition(from, to)) {
        return;
    }

    const ui32 included = Mirror3dcIncludedRealms(to.Realms);
    if (from != to) {
        // An incremental sync after a transition can only rely on the
        // surviving Included realms. A complete snapshot has its own quorum.
        current.SetMetadataSourceRealms(Mirror3dcIncludedRealms(from.Realms) & included);
    } else if (stored.GetMetadataSourceRealms() && !(stored.GetMetadataSourceRealms() & ~included)) {
        // Restarts and settings-only generation changes do not prove inheritance.
        current.SetMetadataSourceRealms(stored.GetMetadataSourceRealms());
    }
    if (current.GetMetadataSourceRealms() && stored.GetMetadataGeneration()
            && stored.GetMetadataGeneration() <= before.GetGroupGeneration()) {
        current.SetMetadataGeneration(stored.GetMetadataGeneration());
    }
}

void MarkMetadataSynced(TVDiskGroupConfig& config) {
    const auto& group = config.GetCurrentGroup();
    config.SetMetadataGeneration(group.GetGroupGeneration());
    config.SetMetadataSourceRealms(Mirror3dcIncludedRealms(RealmConfiguration(group).Realms));
}

bool NeedsMetadataSnapshot(const TVDiskGroupConfig& config) {
    const ui32 generation = config.GetCurrentGroup().GetGroupGeneration();
    const ui32 synced = config.GetMetadataGeneration();
    return generation > 1 && (synced != generation && synced != generation - 1);
}

bool CanConfirmLocalFinal(const TVDiskGroupConfig& config, ui32 selfRealm) {
    // PrepareMetadataSync retains a checkpoint only for the same incarnation
    // and placement. Its age and incremental source mask do not constrain a
    // read of LocalFinal. The survey still needs matching Final replies from
    // a local read quorum. GenerationSync independently gates durability.
    const auto& group = config.GetCurrentGroup();
    return selfRealm < 3 && group.RingsSize() == 3 && IsIncluded(group.GetRings(selfRealm).GetState())
        && config.GetIncarnationGuid() && config.GetMetadataGeneration()
        && config.GetMetadataGeneration() <= group.GetGroupGeneration();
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
