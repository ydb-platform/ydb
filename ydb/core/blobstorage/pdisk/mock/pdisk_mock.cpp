#include "pdisk_mock.h"
#include <ydb/core/base/appdata.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/util/interval_set.h>

#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_compaction_arbiter.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_chunk_nonces.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_data.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_format_context.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_quota_record.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_util_space_color.h>

namespace NKikimr {

#ifdef _MSC_VER
#define YDB_LOG_PDISK_MOCK(...)
#else
#define YDB_LOG_PDISK_MOCK(PRI,  ...) YDB_LOG_COMP(PRI, BS_PDISK, __VA_ARGS__)
#endif

struct TPDiskMockState::TImpl {
    struct TChunkData {
        std::unordered_map<ui32, const TString*> Blocks;
        // The blob id a block's sector hash was salted with, as PDisk does for a write that carries one. Such a
        // sector checks out only when read with the same blob id; an unsalted one checks out with any.
        std::unordered_map<ui32, TLogoBlobID> Salts;

        bool SaltMatches(ui32 blockIdx, const TLogoBlobID& readBlobId) const {
            const auto it = Salts.find(blockIdx);
            return it == Salts.end() || it->second == readBlobId;
        }

        TLogoBlobID GetSalt(ui32 blockIdx) const {
            const auto it = Salts.find(blockIdx);
            return it == Salts.end() ? TLogoBlobID() : it->second;
        }

        void SetSalt(ui32 firstBlockIdx, ui32 count, const TLogoBlobID& blobId) {
            for (ui32 blockIdx = firstBlockIdx; blockIdx < firstBlockIdx + count; ++blockIdx) {
                if (blobId) {
                    Salts[blockIdx] = blobId;
                } else {
                    Salts.erase(blockIdx);
                }
            }
        }
    };
    struct TOwner {
        TVDiskID VDiskId;
        ui32 SlotId;
        std::set<ui32> ReservedChunks, CommittedChunks;
        std::map<ui32, TChunkData> ChunkData;
        NPDisk::TOwnerRound OwnerRound = 0;
        TActorId CutLogId;
        std::deque<NPDisk::TLogRecord> Log;
        TMap<TLogSignature, NPDisk::TLogRecord> StartingPoints;
        ui64 LogDataSize = 0;
        bool Slain = false;
        ui64 LastLsn = 0;
        ui32 Weight = 0;
        ui32 GroupSizeInUnits = 0;
    };

    const ui32 NodeId;
    const ui32 PDiskId;
    ui64 PDiskGuid;
    const ui64 Size;
    const ui32 SectorSize;
    // With sectorFormat: data chunks are encrypted sectors, as on a real PDisk. Null for plain data chunks.
    const NPDisk::TFormatContextPtr FormatContext;
    const ui32 AppendBlockSize;
    const ui32 ChunkSize; // payload bytes
    const ui32 RawChunkSize; // bytes on the disk
    const ui32 TotalChunks;
    ui64 SystemReserveChunks = 0;
    ui64 MaintenanceReserveChunks = 0;
    bool IsDiskReadOnly;
    std::map<ui8, TOwner> Owners;
    std::set<ui32> FreeChunks;
    ui32 NextFreeChunk = 1;
    std::unordered_map<TString, ui32> Blocks;
    TIntervalSet<ui64> Corrupted;
    NPDisk::TStatusFlags StatusFlags;
    THashSet<ui32> ReadOnlyVDisks;
    TString StateErrorReason;
    NPDisk::EDeviceType DeviceType;
    std::shared_ptr<TMetadata> Metadata = std::make_shared<TMetadata>();
    // With FormatContext: the nonce of each chunk, set when it is allocated, as TPDisk::AllocateChunkForOwner does.
    std::shared_ptr<NPDisk::TChunkNonces> ChunkNonces;
    ui64 NextChunkNonce = 1;
    // TEvChangeExpectedSlotCount
    ui32 ExpectedSlotCount = 0;
    ui32 SlotSizeInUnits = 0;
    // TEvChunkLock: free chunks taken out of use, by owner; 0 stands for the log, as OwnerSystem does in PDisk.
    std::map<ui8, std::set<ui32>> LockedChunks;
    ui64 PreformattedSectorWrites = 0;
    ui64 RawSectorReads = 0;

    ESpaceColorPolicy SpaceColorPolicy;
    std::shared_ptr<NPDisk::TQuotaRecord> ChunkSharedQuota;
    double Occupancy = 0;
    bool ReportVDiskMetrics = false;

    struct TShredState {
        enum class EPhase : ui8 {
            None = 0,
            PreShredCompaction,
            ShredVDisks,
        };

        TActorId Requester = TActorId{};
        ui64 Cookie = 0;
        ui32 Generation = 0;
        EPhase Phase = EPhase::None;
        std::set<ui8> Pending;
    };
    TShredState Shred;

    // The disk format handed to owners; Clear() leaves fixed keys, which is all a mock needs.
    static NPDisk::TDiskFormat MakeDiskFormat(bool sectorFormat, ui32 rawChunkSize) {
        NPDisk::TDiskFormat format = {};
        format.Clear(false);
        if (sectorFormat) {
            format.SectorSize = 4096;
            format.ChunkSize = rawChunkSize;
        }
        return format;
    }

    TImpl(ui32 nodeId, ui32 pdiskId, ui64 pdiskGuid, ui64 size, ui32 chunkSize, bool isDiskReadOnly, NPDisk::EDeviceType deviceType,
            ESpaceColorPolicy spaceColorPolicy, bool sectorFormat)
        : NodeId(nodeId)
        , PDiskId(pdiskId)
        , PDiskGuid(pdiskGuid)
        , Size(size)
        , SectorSize(4096)
        , FormatContext(sectorFormat
            ? std::make_shared<const NPDisk::TFormatContext>(MakeDiskFormat(true, chunkSize / SectorSize * SectorSize), true)
            : nullptr)
        , AppendBlockSize(FormatContext ? FormatContext->GetSectorPayloadSize() : SectorSize)
        , ChunkSize(chunkSize / SectorSize * AppendBlockSize)
        , RawChunkSize(chunkSize / SectorSize * SectorSize)
        , TotalChunks(Size / RawChunkSize)
        , IsDiskReadOnly(isDiskReadOnly)
        , NextFreeChunk(1)
        , StatusFlags(NPDisk::TStatusFlags{})
        , DeviceType(deviceType)
        , ChunkNonces(sectorFormat ? std::make_shared<NPDisk::TChunkNonces>(TotalChunks) : nullptr)
        , SpaceColorPolicy(spaceColorPolicy)
    {
        switch (SpaceColorPolicy) {
            case ESpaceColorPolicy::SharedQuota: {
                ChunkSharedQuota = std::make_shared<NPDisk::TQuotaRecord>();
                // 13% for CYAN is default value in prod
                ChunkSharedQuota->ForceHardLimit(TotalChunks, NPDisk::TColorLimits::MakeChunkLimits(130));
                break;
            }
            case ESpaceColorPolicy::None:
            default:
                break;
        }
    }

    TImpl(const TImpl&) = default;

    ui32 GetNumFreeChunks() const {
        return FreeChunks.size() + TotalChunks - NextFreeChunk;
    }

    void AdjustFreeChunks() {
        for (auto it = FreeChunks.end(); it != FreeChunks.begin() && *--it == NextFreeChunk - 1; it = FreeChunks.erase(it)) {
            --NextFreeChunk;
        }
    }

    void UpdateStatusFlags() {
        switch (SpaceColorPolicy) {
            case ESpaceColorPolicy::SharedQuota: {
                i64 before = ChunkSharedQuota->GetFree();
                i64 now = GetNumFreeChunks();
                if (before < now) {
                    ChunkSharedQuota->Release(now - before);
                } else if (before > now) {
                    ChunkSharedQuota->ForceAllocate(before - now);
                }

                NKikimrBlobStorage::TPDiskSpaceColor::E newColor =
                        ChunkSharedQuota->EstimateSpaceColor(0, &Occupancy);
                SetStatusFlags(SpaceColorToStatusFlag(newColor));
                break;
            }
            case ESpaceColorPolicy::None:
            default:
                break;
        }
    }

    ui32 AllocateChunk(TOwner& to) {
        ui32 chunkIdx = TotalChunks;

        if (FreeChunks.empty()) {
            chunkIdx = NextFreeChunk++;
            to.ReservedChunks.insert(chunkIdx);
        } else {
            auto it = FreeChunks.begin();
            chunkIdx = *it;
            to.ReservedChunks.insert(FreeChunks.extract(it));
        }

        Y_ABORT_UNLESS(chunkIdx != TotalChunks);

        if (FormatContext) { // a nonce for every sector of the chunk
            ChunkNonces->Set(chunkIdx, NextChunkNonce);
            NextChunkNonce += RawChunkSize / SectorSize;
        }

        return chunkIdx;
    }

    ui32 LockFreeChunk(ui8 lockOwner) {
        ui32 chunkIdx;
        if (FreeChunks.empty()) {
            chunkIdx = NextFreeChunk++;
        } else {
            chunkIdx = FreeChunks.extract(FreeChunks.begin()).value();
        }
        LockedChunks[lockOwner].insert(chunkIdx);
        return chunkIdx;
    }

    ui32 UnlockChunks(ui8 lockOwner) {
        std::map<ui8, std::set<ui32>>::node_type node = LockedChunks.extract(lockOwner);
        if (!node) {
            return 0;
        }
        const ui32 num = node.mapped().size();
        FreeChunks.merge(node.mapped());
        AdjustFreeChunks();
        return num;
    }

    ui32 GetNumLockedChunks() const {
        ui32 num = 0;
        for (const auto& [lockOwner, chunks] : LockedChunks) {
            num += chunks.size();
        }
        return num;
    }

    ui64 GetChunkNonce(TChunkIdx chunkIdx) const {
        const std::optional<ui64> nonce = ChunkNonces->Get(chunkIdx);
        Y_VERIFY_S(nonce, "ChunkIdx# " << chunkIdx);
        return *nonce;
    }

    void AdjustRefs() {
        for (auto& [ownerId, owner] : Owners) {
            for (auto& [chunkIdx, chunk] : owner.ChunkData) {
                for (auto& [blockIdx, ref] : chunk.Blocks) {
                    const auto it = Blocks.find(*ref);
                    Y_VERIFY(it != Blocks.end());
                    ref = &it->first;
                }
            }
        }
    }

    template<typename TQuery>
    std::variant<TOwner*, std::tuple<NKikimrProto::EReplyStatus, TString>> FindOwner(TQuery *msg) {
        if (const auto it = Owners.find(msg->Owner); it == Owners.end()) {
            Y_ABORT("invalid Owner");
        } else if (it->second.Slain) {
            return std::make_tuple(NKikimrProto::INVALID_OWNER, "VDisk is slain");
        } else if (msg->OwnerRound != it->second.OwnerRound) {
            return std::make_tuple(NKikimrProto::INVALID_ROUND, "invalid OwnerRound");
        } else {
            return &it->second;
        }
        return nullptr;
    }

    template<typename TQuery, typename TResult>
    TOwner *FindOwner(TQuery *msg, std::unique_ptr<TResult>& res) {
        auto owner = FindOwner(msg);
        if (std::holds_alternative<TOwner*>(owner)) {
            return std::get<0>(owner);
        }
        std::tie(res->Status, res->ErrorReason) = std::get<1>(owner);
        return nullptr;
    }

    template<typename TQuery>
    bool CheckIsReadOnlyOwner(TQuery *msg) {
        auto owner = FindOwner(msg);
        if (std::holds_alternative<TOwner*>(owner)) {
            if (auto o = std::get<0>(owner)) {
                return IsReadOnly(o->VDiskId);
            }
        }
        return false;
    }

    std::tuple<ui8, TOwner*> FindOrCreateOwner(const TVDiskID& vdiskId, ui32 slotId, bool *created) {
        bool slotIsValid = (slotId != Max<ui32>());
        for (auto& [ownerId, owner] : Owners) {
            if (slotIsValid) {
                if (slotId == owner.SlotId && owner.Slain && !owner.VDiskId.SameExceptGeneration(vdiskId)) {
                    // the slot of slain VDisk is given to another one, as real PDisk allows (it tells owners by VDisk id)
                    owner = TOwner();
                    owner.VDiskId = vdiskId;
                    owner.SlotId = slotId;
                    *created = true;
                    return std::make_tuple(ownerId, &owner);
                } else if (slotId == owner.SlotId) {
                    Y_VERIFY(owner.VDiskId.SameExceptGeneration(vdiskId));
                    *created = false;
                    return std::make_tuple(ownerId, &owner);
                }
            } else {
                if (owner.VDiskId.SameExceptGeneration(vdiskId)) {
                    *created = false;
                    return std::make_tuple(ownerId, &owner);
                }
            }
        }

        ui8 ownerId = 1;
        std::map<ui8, TOwner>::iterator it;
        for (it = Owners.begin(); it != Owners.end() && it->first == ownerId; ++it, ++ownerId)
        {}
        Y_VERIFY(ownerId);
        it = Owners.emplace_hint(it, ownerId, TOwner());
        it->second.VDiskId = vdiskId;
        it->second.SlotId = slotId;
        *created = true;
        return std::make_tuple(ownerId, &it->second);
    }

    void CopyChunkNoncesFrom(const TImpl& source) {
        if (ChunkNonces) {
            for (ui32 idx = 0; idx < TotalChunks; ++idx) {
                ChunkNonces->Set(idx, source.ChunkNonces->Get(idx).value_or(0));
            }
        }
    }

    void ReleaseChunks(std::set<ui32>& chunks) {
        if (ChunkNonces) {
            for (TChunkIdx idx : chunks) {
                ChunkNonces->Set(idx, 0);
            }
        }
        FreeChunks.merge(chunks);
    }

    void ResetOwnerReservedChunks(TOwner& owner) {
        for (const TChunkIdx chunkIdx : owner.ReservedChunks) {
            owner.ChunkData.erase(chunkIdx);
        }

        ReleaseChunks(owner.ReservedChunks);
        AdjustFreeChunks();
    }

    void CommitChunk(TOwner& owner, TChunkIdx chunkIdx) {
        const ui32 num = owner.ReservedChunks.erase(chunkIdx) + owner.CommittedChunks.erase(chunkIdx);
        Y_VERIFY(num);
        const bool inserted = owner.CommittedChunks.insert(chunkIdx).second;
        Y_VERIFY(inserted);
    }

    void DeleteChunk(TOwner& owner, TChunkIdx chunkIdx) {
        const ui32 num = owner.ReservedChunks.erase(chunkIdx) + owner.CommittedChunks.erase(chunkIdx);
        Y_VERIFY(num);
        owner.ChunkData.erase(chunkIdx);
        if (ChunkNonces) {
            ChunkNonces->Set(chunkIdx, 0);
        }
        const bool inserted = FreeChunks.insert(chunkIdx).second;
        Y_ABORT_UNLESS(inserted);

        AdjustFreeChunks();
    }

    void UncommitChunk(TOwner& owner, TChunkIdx chunkIdx) {
        if (owner.ReservedChunks.contains(chunkIdx)) {
        } else if (owner.CommittedChunks.erase(chunkIdx)) {
            owner.ReservedChunks.insert(chunkIdx);
        } else {
            Y_ABORT();
        }
    }

    void SetCorruptedArea(ui32 chunkIdx, ui32 begin, ui32 end, bool enabled) {
        const ui64 chunkBegin = ui64(chunkIdx) * ChunkSize;
        const ui64 diskBegin = chunkBegin + begin;
        const ui64 diskEnd = chunkBegin + end;
        if (enabled) {
            Corrupted |= {diskBegin, diskEnd};
        } else {
            Corrupted -= {diskBegin, diskEnd};
        }
    }

    bool HasCorruptedArea(ui32 chunkIdx, ui32 begin, ui32 end) {
        const ui64 chunkBegin = ui64(chunkIdx) * ChunkSize;
        return static_cast<bool>(Corrupted & TIntervalSet{chunkBegin + begin, chunkBegin + end});
    }

    std::set<ui32> GetChunks() {
        std::set<ui32> res;
        for (auto& [ownerId, owner] : Owners) {
            for (auto& [chunkIdx, data] : owner.ChunkData) {
                const bool inserted = res.insert(chunkIdx).second;
                Y_VERIFY(inserted);
            }
        }
        return res;
    }

    ui32 GetChunkSize() const {
        return ChunkSize;
    }

    TMaybe<TOwner> GetOwner(const TVDiskID& vDiskId) const {
        for (auto& [ownerId, owner] : Owners) {
            if (owner.VDiskId.GroupID == vDiskId.GroupID && owner.VDiskId.VDisk == vDiskId.VDisk) {
                return owner;
            }
        }
        return Nothing();
    }

    TIntervalSet<i64> GetWrittenAreas(ui32 chunkIdx) const {
        TIntervalSet<i64> res;
        for (auto& [ownerId, owner] : Owners) {
            if (const auto it = owner.ChunkData.find(chunkIdx); it != owner.ChunkData.end()) {
                for (const auto& [idx, data] : it->second.Blocks) {
                    const ui32 offset = idx * AppendBlockSize;
                    res |= TIntervalSet<i64>(offset, offset + AppendBlockSize);
                }
                break;
            }
        }
        return res;
    }

    void TrimQuery() {
        for (auto& [ownerId, owner] : Owners) {
            if (!owner.Log.empty()) {
                TActivationContext::Send(IEventHandle::Create(owner.CutLogId, {}, NActors::NewEvent<NPDisk::TEvCutLog>(ownerId,
                    owner.OwnerRound, owner.Log.back().Lsn + 1, 0, 0, 0, 0)));
            }
        }
    }

    void SetStatusFlags(NPDisk::TStatusFlags flags) {
        StatusFlags = flags;
    }

    void SetStatusFlags(NKikimrBlobStorage::TPDiskSpaceColor::E spaceColor) {
        StatusFlags = SpaceColorToStatusFlag(spaceColor);
    }

    void SetReportVDiskMetrics(bool reportVDiskMetrics) {
        ReportVDiskMetrics = reportVDiskMetrics;
    }

    void SetReadOnly(const TVDiskID& vDiskId, bool isReadOnly) {
        if (isReadOnly) {
            ReadOnlyVDisks.insert(vDiskId.GroupID.GetRawId());
        } else {
            ReadOnlyVDisks.erase(vDiskId.GroupID.GetRawId());
        }
    }

    bool IsReadOnly(const TVDiskID& vDiskId) const {
        return ReadOnlyVDisks.contains(vDiskId.GroupID.GetRawId());
    }
};

TPDiskMockState::TPDiskMockState(ui32 nodeId, ui32 pdiskId, ui64 pdiskGuid, ui64 size, ui32 chunkSize, bool isDiskReadOnly,
        NPDisk::EDeviceType deviceType, ESpaceColorPolicy spaceColorPolicy, std::shared_ptr<TMetadata> metadata,
        bool sectorFormat)
    : TPDiskMockState(std::make_unique<TImpl>(nodeId, pdiskId, pdiskGuid, size, chunkSize, isDiskReadOnly, deviceType,
            spaceColorPolicy, sectorFormat))
{
    if (metadata) {
        Impl->Metadata = std::move(metadata);
    }
}

TPDiskMockState::TPDiskMockState(std::unique_ptr<TImpl>&& impl)
    : Impl(std::move(impl))
{}

TPDiskMockState::~TPDiskMockState()
{}

void TPDiskMockState::SetCorruptedArea(ui32 chunkIdx, ui32 begin, ui32 end, bool enabled) {
    Impl->SetCorruptedArea(chunkIdx, begin, end, enabled);
}

bool TPDiskMockState::HasCorruptedArea(ui32 chunkIdx, ui32 begin, ui32 end) {
    return Impl->HasCorruptedArea(chunkIdx, begin, end);
}

std::set<ui32> TPDiskMockState::GetChunks() {
    return Impl->GetChunks();
}

ui32 TPDiskMockState::GetChunkSize() const {
    return Impl->GetChunkSize();
}

TIntervalSet<i64> TPDiskMockState::GetWrittenAreas(ui32 chunkIdx) const {
    return Impl->GetWrittenAreas(chunkIdx);
}

void TPDiskMockState::TrimQuery() {
    Impl->TrimQuery();
}

void TPDiskMockState::SetAllocationReserves(ui64 system, ui64 maintenance) {
    Impl->SystemReserveChunks = system;
    Impl->MaintenanceReserveChunks = maintenance;
}

void TPDiskMockState::SetStatusFlags(NKikimrBlobStorage::TPDiskSpaceColor::E spaceColor) {
    Impl->SetStatusFlags(spaceColor);
}

void TPDiskMockState::SetStatusFlags(NPDisk::TStatusFlags flags) {
    Impl->SetStatusFlags(flags);
}

void TPDiskMockState::SetReadOnly(const TVDiskID& vDiskId, bool isReadOnly) {
    Impl->SetReadOnly(vDiskId, isReadOnly);
}

void TPDiskMockState::SetReportVDiskMetrics(bool reportVDiskMetrics) {
    Impl->SetReportVDiskMetrics(reportVDiskMetrics);
}

bool TPDiskMockState::IsDiskReadOnly() const {
    return Impl->IsDiskReadOnly;
}

ui64 TPDiskMockState::GetPreformattedSectorWrites() const {
    return Impl->PreformattedSectorWrites;
}

ui64 TPDiskMockState::GetRawSectorReads() const {
    return Impl->RawSectorReads;
}

TString& TPDiskMockState::GetStateErrorReason() {
    return Impl->StateErrorReason;
}

ui32 TPDiskMockState::GetNumActiveSlots() const {
    size_t sum = 0;
    for (auto& [ownerId, owner] : Impl->Owners) {
        if (!owner.Slain) {
            sum += owner.Weight;
        }
    }
    return sum;
}

TPDiskMockState::TPtr TPDiskMockState::Snapshot() {
    auto res = MakeIntrusive<TPDiskMockState>(std::make_unique<TImpl>(*Impl));
    res->Impl->Metadata = std::make_shared<TMetadata>(*Impl->Metadata);
    if (Impl->ChunkNonces) {
        res->Impl->ChunkNonces = std::make_shared<NPDisk::TChunkNonces>(Impl->TotalChunks);
        res->Impl->CopyChunkNoncesFrom(*Impl);
    }
    res->Impl->AdjustRefs();
    return res;
}

TMaybe<NPDisk::TOwnerRound> TPDiskMockState::GetOwnerRound(const TVDiskID& vDiskId) const {
    if (auto owner = Impl->GetOwner(vDiskId)) {
        return owner->OwnerRound;
    }
    return Nothing();
}

class TPDiskMockActor : public TActorBootstrapped<TPDiskMockActor> {
    enum {
        EvResume = EventSpaceBegin(TEvents::ES_PRIVATE),
    };

    using TImpl = TPDiskMockState::TImpl;

    TPDiskMockState::TPtr State;
    TImpl& Impl;
    const TString Prefix;

    // Planned level compaction (EnableVDiskPlannedCompaction), exactly as a real PDisk arbitrates it.
    struct TArbiterSpace : NPDisk::TCompactionArbiter::ISpace {
        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;

        TPDiskMockActor& Self;

        explicit TArbiterSpace(TPDiskMockActor& self)
            : Self(self)
        {}

        TColor::E GetColor() const override {
            return StatusFlagToSpaceColor(Self.GetStatusFlags());
        }

        bool Fits(NPDisk::TOwner /*owner*/, ui32 chunks) const override {
            // the test Handle(TEvChunkReserve) applies
            return Self.Impl.GetNumFreeChunks() >= chunks
                && Self.EstimateAllocationColor(chunks) < TColor::BLACK;
        }
    };
    std::unique_ptr<NPDisk::TCompactionArbiter> Arbiter;
    ui32 ArbiterFreeChunks = Max<ui32>();
    NPDisk::TStatusFlags ArbiterStatusFlags = 0;

public:
    TPDiskMockActor(TPDiskMockState::TPtr state)
        : State(std::move(state)) // to keep ownership
        , Impl(*State->Impl)
        , Prefix(TStringBuilder() << "PDiskMock[" << Impl.NodeId << ":" << Impl.PDiskId << "] ")
    {
        for (auto& [ownerId, owner] : Impl.Owners) { // reset runtime parameters to default values
            owner.OwnerRound = 0;
            owner.CutLogId = TActorId();
            Impl.ResetOwnerReservedChunks(owner); // return reserved, but not committed chunks to free pool
        }
        while (!Impl.LockedChunks.empty()) { // locks live in memory only, as in PDisk
            Impl.UnlockChunks(Impl.LockedChunks.begin()->first);
        }
    }

    void Bootstrap() {
        if (HasAppData() && AppData()->FeatureFlags.GetEnableVDiskPlannedCompaction()) {
            Arbiter = std::make_unique<NPDisk::TCompactionArbiter>(NKikimrBlobStorage::TPDiskSpaceColor::YELLOW);
        }
        Become(&TThis::StateNormal);
        ReportMetrics();
    }

    void SendArbiterOutbox(NPDisk::TCompactionArbiter::TOutbox& out) {
        for (auto& msg : out) {
            Send(msg.Recipient, msg.Event.release(), IEventHandle::FlagTrackDelivery);
        }
        out.clear();
    }

    void Handle(NPDisk::TEvCompactionBidder::TPtr ev) {
        const auto *msg = ev->Get();
        const auto it = Impl.Owners.find(msg->Owner);
        if (!Arbiter || it == Impl.Owners.end() || it->second.Slain || it->second.OwnerRound != msg->OwnerRound) {
            return;
        }
        NPDisk::TCompactionArbiter::TOutbox out;
        Arbiter->Handle(*msg, ev->Sender, TArbiterSpace(*this), out);
        SendArbiterOutbox(out);
    }

    void Handle(TEvents::TEvUndelivered::TPtr ev) {
        if (Arbiter && ev->Get()->SourceType == NPDisk::TEvCompactionArbiter::EventType) {
            NPDisk::TCompactionArbiter::TOutbox out;
            Arbiter->DropActor(ev->Sender, TArbiterSpace(*this), out);
            SendArbiterOutbox(out);
        }
    }

    void DropCompactionBidders(ui8 ownerId) {
        if (Arbiter) {
            NPDisk::TCompactionArbiter::TOutbox out;
            Arbiter->DropOwner(ownerId, TArbiterSpace(*this), out);
            SendArbiterOutbox(out);
        }
    }

    // After every event: tell the arbiter when the space it sees has changed.
    void UpdateArbiter() {
        if (!Arbiter) {
            return;
        }
        const ui32 freeChunks = Impl.GetNumFreeChunks();
        const NPDisk::TStatusFlags flags = GetStatusFlags();
        if (freeChunks != ArbiterFreeChunks || flags != ArbiterStatusFlags) {
            ArbiterFreeChunks = freeChunks;
            ArbiterStatusFlags = flags;
            NPDisk::TCompactionArbiter::TOutbox out;
            Arbiter->OnSpaceChanged(TArbiterSpace(*this), out);
            SendArbiterOutbox(out);
        }
    }

    void ReportMetrics() {
        ui32 usedChunks = 0;
        for (const auto& [ownerId, owner] : Impl.Owners) {
            usedChunks += owner.CommittedChunks.size() + owner.ReservedChunks.size();
        }
        usedChunks += Impl.GetNumLockedChunks();
        Y_VERIFY(usedChunks <= Impl.TotalChunks);

        auto ev = std::make_unique<TEvBlobStorage::TEvControllerUpdateDiskStatus>();
        auto& record = ev->Record;
        auto *p = record.AddPDisksMetrics();
        p->SetPDiskId(Impl.PDiskId);
        p->SetAvailableSize((ui64)(Impl.TotalChunks - usedChunks) * Impl.ChunkSize);
        p->SetTotalSize((ui64)Impl.TotalChunks * Impl.ChunkSize);
        p->SetState(NKikimrBlobStorage::TPDiskState::Normal);

        // report a full performance metrics set (like a real PDisk does) so that BSC considers the PDisk complete
        p->SetMaxIOPS(1000);
        p->SetMaxReadThroughput(1'000'000'000);
        p->SetMaxWriteThroughput(1'000'000'000);
        if (Impl.ReportVDiskMetrics) {
            // report per-VDisk metrics with normalized occupancy; deliberately do not touch status flags
            for (const auto& [ownerId, owner] : Impl.Owners) {
                auto *m = record.AddVDisksMetrics();
                VDiskIDFromVDiskID(owner.VDiskId, m->MutableVDiskId());
                auto *vslotId = m->MutableVSlotId();
                vslotId->SetNodeId(Impl.NodeId);
                vslotId->SetPDiskId(Impl.PDiskId);
                vslotId->SetVSlotId(owner.SlotId);
                m->SetNormalizedOccupancy(GetOccupancy());
                m->SetAllocatedSize((ui64)owner.CommittedChunks.size() * Impl.ChunkSize);
                m->SetAvailableSize(p->GetAvailableSize());
            }
        }
        Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), ev.release());

        Schedule(TDuration::Seconds(5), NActors::NewEvent<TEvents::TEvWakeup>());
    }

    void Handle(NPDisk::TEvYardInit::TPtr ev) {
        // report message and validate PDisk guid
        auto *msg = ev->Get();
        YDB_LOG_PDISK_MOCK(PRI_NOTICE, "Received TEvYardInit",
            {"marker", "PDM01"},
            {"msg", msg->ToString()});
        Y_VERIFY(msg->PDiskGuid == Impl.PDiskGuid, "PDiskGuid mismatch");

        // find matching owner or create a new one
        ui8 ownerId;
        TImpl::TOwner *owner;
        bool created;
        std::tie(ownerId, owner) = Impl.FindOrCreateOwner(msg->VDisk, msg->SlotId, &created);
        std::unique_ptr<NPDisk::TEvYardInitResult> res;
        if (ev->Get()->OwnerRound > owner->OwnerRound) {
            // fill in runtime owner parameters
            owner->OwnerRound = ev->Get()->OwnerRound;
            owner->CutLogId = ev->Get()->CutLogID;
            owner->Slain = false;
            owner->GroupSizeInUnits = ev->Get()->GroupSizeInUnits;
            owner->Weight = TPDiskConfig::GetOwnerWeight(owner->GroupSizeInUnits, Impl.SlotSizeInUnits);

            // drop data from any reserved chunks and return them to free pool
            Impl.ResetOwnerReservedChunks(*owner);
            DropCompactionBidders(ownerId);

            // fill in the response
            TVector<TChunkIdx> ownedChunks(owner->CommittedChunks.begin(), owner->CommittedChunks.end());
            const auto& performanceParams = NPDisk::TDevicePerformanceParams::Get(Impl.DeviceType);
            const ui64 seekTimeUs = (performanceParams.SeekTimeNs + 1000) / 1000 - 1;
            const ui64 readSpeedBps = performanceParams.FirstSectorReadBytesPerSec;
            const ui64 writeSpeedBps = performanceParams.FirstSectorWriteBytesPerSec;
            const ui64 readBlockSize = 65536;
            const ui64 writeBlockSize = 65536;
            const ui64 bulkWriteBlockSize = 65536;
            res = NActors::MakeEventUnique<NPDisk::TEvYardInitResult>(NKikimrProto::OK, seekTimeUs, readSpeedBps, writeSpeedBps,
                readBlockSize, writeBlockSize, bulkWriteBlockSize, Impl.ChunkSize, Impl.AppendBlockSize, ownerId,
                owner->OwnerRound, 0u, GetStatusFlags(), std::move(ownedChunks), NPDisk::DEVICE_TYPE_NVME, false,
                Impl.AppendBlockSize, TString());
            res->StartingPoints = owner->StartingPoints;
            const NPDisk::TDiskFormat format = TImpl::MakeDiskFormat(bool(Impl.FormatContext), Impl.RawChunkSize);
            res->DiskFormat = NPDisk::MakeDiskFormatCopy(format);
            if (Impl.FormatContext) {
                res->FormatContext = Impl.FormatContext;
                res->ChunkNonces = Impl.ChunkNonces;
            }

        } else {
            res = NActors::MakeEventUnique<NPDisk::TEvYardInitResult>(NKikimrProto::INVALID_ROUND, "invalid owner round");
        }

        YDB_LOG_PDISK_MOCK(PRI_INFO, "Sending TEvYardInitResult",
            {"marker", "PDM02"},
            {"msg", res->ToString()},
            {"created", created});
        Send(ev->Sender, res.release());
    }

    void Handle(NPDisk::TEvYardResize::TPtr ev) {
        auto *msg = ev->Get();
        YDB_LOG_PDISK_MOCK(PRI_NOTICE, "Received TEvYardResize",
            {"marker", "PDM03"},
            {"msg", msg->ToString()});

        auto res = NActors::MakeEventUnique<NPDisk::TEvYardResizeResult>(NKikimrProto::OK, GetStatusFlags(), TString());
        if (TImpl::TOwner *owner = Impl.FindOwner(msg, res)) {
            owner->GroupSizeInUnits = msg->GroupSizeInUnits;
            owner->Weight = TPDiskConfig::GetOwnerWeight(owner->GroupSizeInUnits, Impl.SlotSizeInUnits);
        }
        Send(ev->Sender, res.release());
    }

    void Handle(NPDisk::TEvSlay::TPtr ev) {
        auto *msg = ev->Get();
        YDB_LOG_PDISK_MOCK(PRI_INFO, "Received TEvSlay",
            {"marker", "PDM17"},
            {"msg", msg->ToString()});

        auto res = NActors::MakeEventUnique<NPDisk::TEvSlayResult>(NKikimrProto::OK, GetStatusFlags(), msg->VDiskId,
                msg->SlayOwnerRound, msg->PDiskId, msg->VSlotId, TString());

        if (Impl.IsDiskReadOnly) {
            res->Status = NKikimrProto::NOTREADY;
            res->ErrorReason = "PDisk is in read-only mode";
            Send(ev->Sender, res.release());
            return;
        }

        bool found = false;
        for (auto& [ownerId, owner] : Impl.Owners) {
            if (!owner.VDiskId.SameExceptGeneration(msg->VDiskId)) {
                // not our disk
            } else if (owner.Slain) {
                res->Status = NKikimrProto::ALREADY; // already slain or not found
                res->ErrorReason = "already slain or not found";
                found = true;
                break;
            } else if (msg->SlayOwnerRound <= owner.OwnerRound) {
                res->Status = NKikimrProto::RACE;
                res->ErrorReason = TStringBuilder() << "SlayOwnerRound# " << msg->SlayOwnerRound << " actual OwnerRound# "
                    << owner.OwnerRound << " race detected";
                found = true;
                break;
            } else {
                owner.Slain = true;
                Impl.ReleaseChunks(owner.ReservedChunks);
                Impl.ReleaseChunks(owner.CommittedChunks);
                Impl.AdjustFreeChunks();
                owner.ChunkData.clear();
                owner.Log.clear();
                owner.LogDataSize = 0;
                owner.LastLsn = 0;
                owner.StartingPoints.clear();
                DropCompactionBidders(ownerId);
                found = true;
                break;
            }
        }
        if (!found) {
            // a race is possible
            res->Status = NKikimrProto::ALREADY;
            res->ErrorReason = "not found";
        }
        Send(ev->Sender, res.release());
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    std::deque<std::tuple<TActorId, std::unique_ptr<NPDisk::TEvLog>>> LogQ;

    void Handle(NPDisk::TEvLog::TPtr ev) {
        Y_VERIFY(Impl.IsDiskReadOnly || !Impl.CheckIsReadOnlyOwner(ev->Get()));
        if (LogQ.empty()) {
            TActivationContext::Send(IEventHandle::Create(EvResume, 0, SelfId(), TActorId(), nullptr, 0));
        }
        std::unique_ptr<NPDisk::TEvLog> log(ev->Release().Release());
        LogQ.emplace_back(ev->Sender, std::move(log));
    }

    void Handle(NPDisk::TEvMultiLog::TPtr ev) {
        if (LogQ.empty()) {
            TActivationContext::Send(IEventHandle::Create(EvResume, 0, SelfId(), TActorId(), nullptr, 0));
        }
        for (auto& [msg, _] : ev->Get()->Logs) {
            Y_VERIFY(Impl.IsDiskReadOnly || !Impl.CheckIsReadOnlyOwner(msg.get()));
            LogQ.emplace_back(ev->Sender, std::move(msg));
        }
    }

    void HandleLogQ() {
        auto logs = std::exchange(LogQ, {});
        if (Impl.IsDiskReadOnly) {
            for (const auto& [recipient, log] : logs) {
                auto result = NActors::MakeEventUnique<NPDisk::TEvLogResult>(NKikimrProto::CORRUPTED, 0,
                    "PDisk is in read-only mode", 0);
                result->Results.emplace_back(log->Lsn, log->Cookie);
                Send(recipient, result.release());
            }
            return;
        }

        std::deque<std::unique_ptr<IEventHandle>> results; // per sender actor
        std::deque<std::tuple<NPDisk::TEvLog::TCallback, NPDisk::TEvLogResult*>> callbacks; // just queue
        for (auto& item : logs) {
            auto& recipient = std::get<0>(item);
            auto& msg = std::get<1>(item);
            NPDisk::TEvLogResult *res = nullptr;
            auto addRes = [&](NKikimrProto::EReplyStatus status, const TString& errorReason = TString()) {
                auto p = NActors::MakeEventUnique<NPDisk::TEvLogResult>(status, GetStatusFlags(), errorReason, 0);
                res = p.get();
                results.emplace_back(IEventHandle::Create(recipient, SelfId(), p.release()));
            };
            if (const auto it = Impl.Owners.find(msg->Owner); it == Impl.Owners.end()) {
                Y_ABORT("invalid Owner");
            } else if (it->second.Slain) {
                addRes(NKikimrProto::INVALID_OWNER, "VDisk is slain");
            } else if (msg->OwnerRound != it->second.OwnerRound) {
                addRes(NKikimrProto::INVALID_ROUND, "invalid OwnerRound");
            } else {
                TImpl::TOwner& owner = it->second;
                YDB_LOG_PDISK_MOCK(PRI_DEBUG, "Received TEvLog",
                    {"marker", "PDM11"},
                    {"msg", msg->ToString()},
                    {"VDiskId", owner.VDiskId});

                Y_VERIFY(msg->Lsn > std::exchange(owner.LastLsn, msg->Lsn));

                // add successful result to the actor's result queue if there is no such last one
                if (!results.empty() && results.back()->Recipient == recipient) {
                    res = results.back()->CastAsLocal<NPDisk::TEvLogResult>();
                    if (res->Status != NKikimrProto::OK) {
                        res = nullptr;
                    }
                }
                if (!res) {
                    addRes(NKikimrProto::OK);
                }
                res->Results.emplace_back(msg->Lsn, msg->Cookie);

                // process the log entry
                bool isStartingPoint = false;
                if (msg->Signature.HasCommitRecord()) {
                    const auto& cr = msg->CommitRecord;
                    if (cr.FirstLsnToKeep) { // trim log
                        std::deque<NPDisk::TLogRecord>::iterator it;
                        for (it = owner.Log.begin(); it != owner.Log.end() && it->Lsn < cr.FirstLsnToKeep; ++it)
                        {}
                        size_t num = std::distance(owner.Log.begin(), it);
                        num = RandomNumber(num + 1);
                        for (size_t i = 0; i < num; ++i) {
                            owner.LogDataSize -= owner.Log.front().Data.size();
                            owner.Log.pop_front();
                        }
                    }
                    for (const TChunkIdx chunk : cr.CommitChunks) {
                        Impl.CommitChunk(owner, chunk);
                    }
                    for (const TChunkIdx chunk : cr.DeleteChunks) {
                        if (cr.DeleteToDecommitted) {
                            Impl.UncommitChunk(owner, chunk);
                        } else {
                            Impl.DeleteChunk(owner, chunk);
                        }
                    }
                    isStartingPoint = cr.IsStartingPoint;
                }
                owner.Log.emplace_back(msg->Signature.GetUnmasked(), TRcBuf(msg->Data), msg->Lsn);
                owner.LogDataSize += msg->Data.size();
                if (isStartingPoint) {
                    owner.StartingPoints[msg->Signature.GetUnmasked()] = owner.Log.back();
                }
            }
            Y_VERIFY(res);
            if (auto&& cb = std::move(msg->LogCallback)) { // register callback in the queue if there is one
                callbacks.emplace_back(std::move(cb), res);
            }
        }
        // invoke all accumulated callbacks with fully filled response messages
        for (auto& item : callbacks) {
            (*std::get<0>(item))(TActivationContext::ActorSystem(), *std::get<1>(item));
        }
        // send the results
        for (auto& msg : results) {
            auto *ev = msg->CastAsLocal<NPDisk::TEvLogResult>();
            // Filled in here rather than where the result was created: the whole queue
            // has been applied by now, so this describes the disk the VDisk is about to
            // be told about, not the one it was when the batch started.
            ev->Headroom = GetSpaceHeadroom();
            const TActorId& recipient = msg->Recipient;
            YDB_LOG_PDISK_MOCK(PRI_DEBUG, "Sending TEvLogResult",
                {"marker", "PDM12"},
                {"msg", ev->ToString()},
                {"recipient", recipient});
            TActivationContext::Send(msg.release());
        }
        // issue cut log events on log overflow
        for (auto& [ownerId, owner] : Impl.Owners) {
            const ui64 maxLogDataSize = 1048576;
            if (owner.LogDataSize >= maxLogDataSize) {
                ui64 temp = owner.LogDataSize;
                ui64 lsn = 0;
                for (auto it = owner.Log.begin(); it != owner.Log.end() && temp >= maxLogDataSize / 2; ++it) {
                    temp -= it->Data.size();
                    lsn = it->Lsn;
                }
                Send(owner.CutLogId, NActors::NewEvent<NPDisk::TEvCutLog>(ownerId, owner.OwnerRound, lsn, 0, 0, 0, 0));
            }
        }
    }

    void Handle(NPDisk::TEvChunkForget::TPtr ev) {
        auto *msg = ev->Get();
        NKikimrProto::EReplyStatus status = NKikimrProto::OK;
        TString errorReason;
        if (const auto it = Impl.Owners.find(msg->Owner); it == Impl.Owners.end()) {
            Y_ABORT("invalid Owner");
        } else if (it->second.Slain) {
            status = NKikimrProto::INVALID_OWNER;
            errorReason = "VDisk is slain";
        } else if (msg->OwnerRound != it->second.OwnerRound) {
            status = NKikimrProto::INVALID_ROUND;
            errorReason = "invalid OwnerRound";
        } else {
            TImpl::TOwner& owner = it->second;
            YDB_LOG_PDISK_MOCK(PRI_DEBUG, "Received TEvChunkForget",
                {"marker", "PDMxx"},
                {"msg", msg->ToString()},
                {"VDiskId", owner.VDiskId});
            for (const TChunkIdx chunkIdx : msg->ForgetChunks) {
                if (msg->IsDDisk && !owner.ReservedChunks.contains(chunkIdx)) {
                    status = NKikimrProto::ERROR;
                    errorReason = TStringBuilder() << "Can't forget chunkIdx# " << chunkIdx
                        << ": chunk is not reserved or decommitted by this owner";
                    break;
                }
            }
            if (status == NKikimrProto::OK) {
                for (const TChunkIdx chunkIdx : msg->ForgetChunks) {
                    Impl.DeleteChunk(owner, chunkIdx);
                }
            }
        }
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkForgetResult>(status, NPDisk::TStatusFlags{}, errorReason), 0, ev->Cookie);
    }

    void Handle(NPDisk::TEvReadLog::TPtr ev) {
        auto *msg = ev->Get();
        auto res = NActors::MakeEventUnique<NPDisk::TEvReadLogResult>(NKikimrProto::OK, msg->Position, msg->Position,
            true, GetStatusFlags(), TString(), msg->Owner);
        if (TImpl::TOwner *owner = Impl.FindOwner(msg, res)) {
            YDB_LOG_PDISK_MOCK(PRI_INFO, "Received TEvReadLog",
                {"marker", "PDM05"},
                {"msg", msg->ToString()},
                {"VDiskId", owner->VDiskId});
            ui64 size = 0;
            Y_VERIFY(msg->Position.OffsetInChunk <= owner->Log.size());
            for (auto it = owner->Log.begin() + msg->Position.OffsetInChunk; it != owner->Log.end(); ++it) {
                res->Results.push_back(*it);
                res->IsEndOfLog = ++res->NextPosition.OffsetInChunk == owner->Log.size();
                size += it->Data.size();
                if (size >= msg->SizeLimit) {
                    break;
                }
            }
            YDB_LOG_PDISK_MOCK(PRI_INFO, "Sending TEvReadLogResult",
                {"marker", "PDM06"},
                {"msg", res->ToString()});
        }
        Send(ev->Sender, res.release());
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    void Handle(NPDisk::TEvChunkReserve::TPtr ev) {
        auto *msg = ev->Get();
        Y_VERIFY(!Impl.CheckIsReadOnlyOwner(msg));
        auto res = NActors::MakeEventUnique<NPDisk::TEvChunkReserveResult>(NKikimrProto::OK, GetStatusFlags());
        if (TImpl::TOwner *owner = Impl.FindOwner(msg, res)) {
            const auto estimatedColor = EstimateAllocationColor(msg->SizeChunks);
            res->EstimatedColor = estimatedColor;
            const bool refusedByColor = estimatedColor >= msg->RefuseAtColor;
            const bool refusedByPurpose = msg->SizeChunks > GetAllocationHeadroom(msg->Purpose);
            if (Impl.GetNumFreeChunks() < msg->SizeChunks || refusedByColor || refusedByPurpose) {
                const char *error = refusedByColor ? "color bound exceeded"
                    : refusedByPurpose ? "allocation purpose headroom exceeded"
                    : "no free chunks";
                YDB_LOG_PDISK_MOCK(PRI_NOTICE, "Received TEvChunkReserve",
                    {"marker", "PDM09"},
                    {"msg", msg->ToString()},
                    {"error", error});
                res->Status = NKikimrProto::OUT_OF_SPACE;
                res->StatusFlags = GetStatusFlags() | ui32(NKikimrBlobStorage::StatusNotEnoughDiskSpaceForOperation);
                res->ErrorReason = error;
            } else {
                YDB_LOG_PDISK_MOCK(PRI_DEBUG, "Received TEvChunkReserve",
                    {"marker", "PDM07"},
                    {"msg", msg->ToString()},
                    {"VDiskId", owner->VDiskId});
                for (ui32 i = 0; i < msg->SizeChunks; ++i) {
                    res->ChunkIds.push_back(Impl.AllocateChunk(*owner));
                    if (Impl.FormatContext) {
                        res->ChunkNonces.push_back(Impl.GetChunkNonce(res->ChunkIds.back()));
                    }
                }
                res->StatusFlags = GetStatusFlags();
                YDB_LOG_PDISK_MOCK(PRI_DEBUG, "Sending TEvChunkReserveResult",
                    {"marker", "PDM10"},
                    {"msg", res->ToString()});
            }
            res->Headroom = GetSpaceHeadroom();
        }
        Send(ev->Sender, res.release(), 0, msg->IsDDisk ? ev->Cookie : 0);
    }

    void Handle(NPDisk::TEvChunkRead::TPtr ev) {
        auto *msg = ev->Get();
        auto res = NActors::MakeEventUnique<NPDisk::TEvChunkReadResult>(NKikimrProto::OK, msg->ChunkIdx, msg->Offset,
            msg->Cookie, GetStatusFlags(), TString());
        if (TImpl::TOwner *owner = Impl.FindOwner(msg, res)) {
            YDB_LOG_PDISK_MOCK(PRI_DEBUG, "Received TEvChunkRead",
                {"marker", "PDM13"},
                {"msg", msg->ToString()},
                {"VDiskId", owner->VDiskId});
            Y_VERIFY_S(owner->ReservedChunks.count(msg->ChunkIdx) || owner->CommittedChunks.count(msg->ChunkIdx),
                "VDiskId# " << owner->VDiskId << " ChunkIdx# " << msg->ChunkIdx);
            ui32 offset = msg->Offset;
            ui32 size = msg->Size;
            Y_VERIFY(offset < Impl.ChunkSize && offset + size <= Impl.ChunkSize && size);
            if (msg->RawSectors && Impl.FormatContext) { // ignored for plain data chunks, as by PDisk
                ReadRawSectors(*msg, *owner, *res);
                Send(ev->Sender, res.release());
                return;
            }
            auto data = TRcBuf::Uninitialized(size);

            const auto chunkIt = owner->ChunkData.find(msg->ChunkIdx);
            if (chunkIt == owner->ChunkData.end()) {
                res->Data.AddGap(offset, offset + size); // no data at all
                memset(data.GetDataMut(), '~', size);
            } else {
                TImpl::TChunkData& chunk = chunkIt->second;
                const ui64 chunkOffset = (ui64)msg->ChunkIdx * Impl.ChunkSize;
                const bool hasCorruptedParts = static_cast<bool>(Impl.Corrupted & TIntervalSet<ui64>(chunkOffset + offset,
                    chunkOffset + offset + size));
                if (hasCorruptedParts && RandomNumber(2u)) {
                    res->Status = NKikimrProto::CORRUPTED;
                } else {
                    size_t offsetInBuffer = 0;
                    ui32 blockIdx = offset / Impl.AppendBlockSize;
                    ui32 offsetInBlock = offset % Impl.AppendBlockSize;
                    while (size) {
                        const ui32 num = Min(size, Impl.AppendBlockSize - offsetInBlock);

                        const auto it = chunk.Blocks.find(blockIdx);

                        const bool corrupted = hasCorruptedParts && (Impl.Corrupted & TIntervalSet<ui64>(
                            chunkOffset + blockIdx * Impl.AppendBlockSize,
                            chunkOffset + (blockIdx + 1) * Impl.AppendBlockSize));

                        // with sectors, a salted one does not check out under another blob id, as in PDisk
                        bool ok = it != chunk.Blocks.end() && !corrupted
                            && (!Impl.FormatContext || chunk.SaltMatches(blockIdx, msg->BlobId));
                        if (ok && it->second->size() == Impl.AppendBlockSize) {
                            memcpy(data.GetDataMut() + offsetInBuffer, it->second->data() + offsetInBlock, num);
                        } else if (ok) { // a whole sector written by TEvChunkWriteRaw, read as PDisk would read it
                            ok = OpenRawSector(msg->ChunkIdx, blockIdx, *it->second, data.GetDataMut() + offsetInBuffer,
                                offsetInBlock, num, msg->BlobId);
                        }
                        if (!ok) {
                            res->Data.AddGap(offset, offset + num);
                            memset(data.GetDataMut() + offsetInBuffer, '~', num);
                        }

                        offset += num;
                        offsetInBuffer += num;
                        size -= num;

                        ++blockIdx;
                        offsetInBlock = 0;
                    }
                }
            }

            if (res->Status == NKikimrProto::OK) {
                res->Data.SetData(std::move(data));
                res->Data.Commit();
            }
            YDB_LOG_PDISK_MOCK(PRI_DEBUG, "Sending TEvChunkReadResult",
                {"marker", "PDM14"},
                {"msg", res->ToString()});
        }
        Send(ev->Sender, res.release());
    }

    bool OpenRawSector(TChunkIdx chunkIdx, ui32 sectorIdx, const TString& raw, char *dst, ui32 from, ui32 size,
            TLogoBlobID blobId) {
        Y_ABORT_UNLESS(Impl.FormatContext && raw.size() == Impl.SectorSize);
        TString sector = TString::Uninitialized(raw.size()); // opening decrypts in place
        memcpy(sector.Detach(), raw.data(), raw.size());
        return NPDisk::TFormatContext::TOpener(Impl.FormatContext, chunkIdx, Impl.GetChunkNonce(chunkIdx), blobId)
            .Open(reinterpret_cast<ui8*>(dst), reinterpret_cast<ui8*>(sector.Detach()), sectorIdx, from, size);
    }

    // TEvChunkRead::RawSectors: the whole sectors that hold the payload, sealed from the stored payload as PDisk
    // would have written them, salted as they were written (not as they are read). A sector never written or
    // corrupted comes back as zeroes, which do not open.
    void ReadRawSectors(const NPDisk::TEvChunkRead& msg, TImpl::TOwner& owner, NPDisk::TEvChunkReadResult& res) {
        const ui32 sectorSize = Impl.FormatContext->GetSectorSize();
        const ui32 firstSector = msg.Offset / Impl.AppendBlockSize;
        const ui32 lastSector = (msg.Offset + msg.Size - 1) / Impl.AppendBlockSize;
        const ui32 rawOffset = firstSector * sectorSize;
        const ui64 chunkNonce = Impl.GetChunkNonce(msg.ChunkIdx);
        res.Offset = rawOffset;
        res.RawSectors = true;
        res.ChunkNonce = chunkNonce;
        ++Impl.RawSectorReads;

        const auto chunkIt = owner.ChunkData.find(msg.ChunkIdx);
        const ui64 chunkOffset = (ui64)msg.ChunkIdx * Impl.ChunkSize;
        const bool hasCorruptedParts = static_cast<bool>(Impl.Corrupted & TIntervalSet<ui64>(chunkOffset + msg.Offset,
            chunkOffset + msg.Offset + msg.Size));
        if (chunkIt != owner.ChunkData.end() && hasCorruptedParts && RandomNumber(2u)) {
            res.Status = NKikimrProto::CORRUPTED;
            return;
        }

        TRcBuf data = TRcBuf::UninitializedPageAligned((ui64)(lastSector - firstSector + 1) * sectorSize);
        for (ui32 sectorIdx = firstSector; sectorIdx <= lastSector; ++sectorIdx) {
            ui8 *sector = reinterpret_cast<ui8*>(data.GetDataMut()) + (ui64)(sectorIdx - firstSector) * sectorSize;
            const TString *block = nullptr;
            if (chunkIt != owner.ChunkData.end()) {
                if (const auto it = chunkIt->second.Blocks.find(sectorIdx); it != chunkIt->second.Blocks.end()) {
                    block = it->second;
                }
            }
            const bool corrupted = hasCorruptedParts && (Impl.Corrupted & TIntervalSet<ui64>(
                chunkOffset + (ui64)sectorIdx * Impl.AppendBlockSize,
                chunkOffset + (ui64)(sectorIdx + 1) * Impl.AppendBlockSize));
            if (block && !corrupted && block->size() == sectorSize) { // written by TEvChunkWriteRaw
                memcpy(sector, block->data(), sectorSize);
            } else if (block && !corrupted) {
                NPDisk::TFormatContext::TSealer(Impl.FormatContext, msg.ChunkIdx, chunkNonce,
                    chunkIt->second.GetSalt(sectorIdx)).Seal(sector, block->data(), Impl.AppendBlockSize, sectorIdx);
            } else {
                memset(sector, 0, sectorSize);
            }
        }
        res.Data = TBufferWithGaps(rawOffset, std::move(data));
        res.Data.Commit();
    }

    // TEvChunkWrite::PreformattedSectors: checks the request as PDisk does, then opens the sectors and replaces
    // the parts with their payload, to be stored as any other write. Returns an error for a request PDisk refuses.
    TString OpenPreformattedSectors(NPDisk::TEvChunkWrite& msg) {
        if (!Impl.FormatContext) {
            return "plain data chunks have no sector footers";
        }
        const ui32 sectorSize = Impl.FormatContext->GetSectorSize();
        const NPDisk::TEvChunkWrite::IParts::TDataRef part = msg.PartsPtr && msg.PartsPtr->Size() == 1
            ? (*msg.PartsPtr)[0] : NPDisk::TEvChunkWrite::IParts::TDataRef(nullptr, 0);
        const ui32 firstSectorIdx = msg.Offset / Impl.AppendBlockSize;
        if (msg.Offset % Impl.AppendBlockSize) {
            return "offset does not start a sector";
        } else if (!part.first || !part.second) {
            return "expected exactly one non-empty data part";
        } else if (part.second % sectorSize) {
            return "size is not a whole number of sectors";
        } else if (reinterpret_cast<uintptr_t>(part.first) % 4096) {
            return "buffer is not page-aligned";
        } else if (firstSectorIdx + part.second / sectorSize > Impl.RawChunkSize / sectorSize) {
            return "write goes past the end of the chunk";
        } else if (msg.FirstSectorNonce != Impl.GetChunkNonce(msg.ChunkIdx) + firstSectorIdx) {
            return "first sector nonce does not match the chunk";
        }

        const ui32 sectors = part.second / sectorSize;
        TString payload = TString::Uninitialized((ui64)sectors * Impl.AppendBlockSize);
        TString sector = TString::Uninitialized(sectorSize); // opening decrypts in place; the sender's buffer stays
        // Whether the owner salted the hashes with the write's blob id is learned from the sectors themselves: an
        // unsalted one opens without a blob id. The write then stores the salt it really has, for reads to check.
        const ui64 chunkNonce = Impl.GetChunkNonce(msg.ChunkIdx);
        NPDisk::TFormatContext::TOpener unsalted(Impl.FormatContext, msg.ChunkIdx, chunkNonce, TLogoBlobID());
        NPDisk::TFormatContext::TOpener salted(Impl.FormatContext, msg.ChunkIdx, chunkNonce, msg.BlobId);
        std::optional<bool> isSalted;
        for (ui32 i = 0; i < sectors; ++i) {
            auto open = [&](NPDisk::TFormatContext::TOpener& opener) {
                memcpy(sector.Detach(), static_cast<const char*>(part.first) + (ui64)i * sectorSize, sectorSize);
                return opener.Open(reinterpret_cast<ui8*>(payload.Detach()) + (ui64)i * Impl.AppendBlockSize,
                    reinterpret_cast<ui8*>(sector.Detach()), firstSectorIdx + i, 0, Impl.AppendBlockSize);
            };
            bool opened = open(unsalted);
            const bool sectorSalted = !opened && msg.BlobId && (opened = open(salted));
            // PDisk would write such a sector and fail to read it back; here the owner's bug is caught at once.
            Y_VERIFY_S(opened, "preformatted sector does not open ChunkIdx# " << msg.ChunkIdx
                << " SectorIdx# " << firstSectorIdx + i);
            Y_VERIFY_S(!isSalted || *isSalted == sectorSalted, "preformatted sectors of one write salted differently"
                << " ChunkIdx# " << msg.ChunkIdx << " SectorIdx# " << firstSectorIdx + i);
            isSalted = sectorSalted;
        }
        if (!*isSalted) {
            msg.BlobId = TLogoBlobID();
        }
        msg.PartsPtr = NPDisk::TEvChunkWrite::TPartsPtr(new NPDisk::TEvChunkWrite::TAlignedParts(std::move(payload)));
        msg.PreformattedSectors = false;
        ++Impl.PreformattedSectorWrites;
        return {};
    }

    void Handle(NPDisk::TEvChunkWrite::TPtr ev) {
        Y_VERIFY(!Impl.CheckIsReadOnlyOwner(ev->Get()));
        auto *msg = ev->Get();
        auto res = NActors::MakeEventUnique<NPDisk::TEvChunkWriteResult>(NKikimrProto::OK, msg->ChunkIdx, msg->Cookie,
            GetStatusFlags(), TString());
        if (TImpl::TOwner *owner = Impl.FindOwner(msg, res)) {
            YDB_LOG_PDISK_MOCK(PRI_DEBUG, "Received TEvChunkWrite",
                {"marker", "PDM15"},
                {"msg", msg->ToString()},
                {"VDiskId", owner->VDiskId});
            if (!msg->ChunkIdx && msg->PreformattedSectors) {
                // as in PDisk: the owner can't know the nonce of a chunk the write itself allocates
                res->Status = NKikimrProto::ERROR;
                res->ErrorReason = "can't write preformatted sectors to a chunk allocated by the write";
            } else if (!msg->ChunkIdx) { // allocate chunk
                // as in PDisk: a chunk allocated by writing to it is VDisk metadata and may spend the system reserve
                if (!Impl.GetNumFreeChunks()) {
                    res->Status = NKikimrProto::OUT_OF_SPACE;
                    res->StatusFlags = GetStatusFlags() | ui32(NKikimrBlobStorage::StatusNotEnoughDiskSpaceForOperation);
                    res->ErrorReason = "no free chunks";
                } else {
                    msg->ChunkIdx = res->ChunkIdx = Impl.AllocateChunk(*owner);
                    res->StatusFlags = GetStatusFlags();
                }
            }
            if (msg->ChunkIdx && msg->PreformattedSectors) {
                Y_VERIFY(owner->ReservedChunks.count(msg->ChunkIdx) || owner->CommittedChunks.count(msg->ChunkIdx));
                if (const TString error = OpenPreformattedSectors(*msg); !error.empty()) {
                    res->Status = NKikimrProto::ERROR;
                    res->ErrorReason = TStringBuilder() << "Can't write preformatted sectors to ChunkIdx# "
                        << msg->ChunkIdx << ": " << error;
                }
            }
            if (msg->ChunkIdx && res->Status == NKikimrProto::OK) {
                // allow reads only from owned chunks
                Y_VERIFY(owner->ReservedChunks.count(msg->ChunkIdx) || owner->CommittedChunks.count(msg->ChunkIdx));
                // ensure offset and write sizes are granular
                Y_VERIFY(msg->Offset % Impl.AppendBlockSize == 0);
                Y_VERIFY(msg->PartsPtr);
                // As PDisk does, a write that does not end on an append block is padded with zeroes to the next one;
                // with sectors a block is the sector payload, so a 4096-byte write takes two blocks.
                const ui64 writtenBlocks = (msg->PartsPtr->ByteSize() + Impl.AppendBlockSize - 1) / Impl.AppendBlockSize;
                Y_VERIFY(msg->Offset + writtenBlocks * Impl.AppendBlockSize <= Impl.ChunkSize);
                // issue write
                const ui32 offset = msg->Offset;
                TImpl::TChunkData& chunk = owner->ChunkData[msg->ChunkIdx];
                if (msg->PartsPtr && Impl.Corrupted) {
                    const ui64 chunkOffset = (ui64)msg->ChunkIdx * Impl.ChunkSize;
                    Impl.Corrupted -= {chunkOffset + offset, chunkOffset + offset + writtenBlocks * Impl.AppendBlockSize};
                }
                // create queue of blocks to write
                ui32 blockIdx = offset / Impl.AppendBlockSize;
                TString currentBlock;
                char *ptr, *end;
                auto push = [&](const auto& kv) {
                    auto&& [data, len] = kv;
                    ui32 offset = 0;
                    while (offset != len) {
                        if (!currentBlock) {
                            currentBlock = TString::Uninitialized(Impl.AppendBlockSize);
                            ptr = currentBlock.Detach();
                            end = ptr + currentBlock.size();
                        }
                        const ui32 num = Min<ui32>(end - ptr, len - offset); // calculate number of bytes to move
                        if (data) {
                            memcpy(ptr, static_cast<const char*>(data) + offset, num);
                        } else {
                            memset(ptr, 0, num);
                        }
                        offset += num;
                        ptr += num;
                        if (ptr == end) { // commit full block
                            auto&& [it, inserted] = Impl.Blocks.try_emplace(std::move(currentBlock), 0);
                            ++it->second;
                            if (const TString *prev = std::exchange(chunk.Blocks[blockIdx++], &it->first)) {
                                const auto it = Impl.Blocks.find(*prev);
                                Y_VERIFY(it != Impl.Blocks.end());
                                if (!--it->second) {
                                    Impl.Blocks.erase(it);
                                }
                            }
                            currentBlock = {};
                        }
                    }
                };
                for (ui32 i = 0; i < msg->PartsPtr->Size(); ++i) {
                    push((*msg->PartsPtr)[i]);
                }
                if (currentBlock) { // pad the last block
                    push(NPDisk::TEvChunkWrite::IParts::TDataRef(nullptr, static_cast<ui32>(end - ptr)));
                }
                if (Impl.FormatContext) { // PDisk salts the sector hashes of a write that carries a blob id
                    chunk.SetSalt(offset / Impl.AppendBlockSize, writtenBlocks, msg->BlobId);
                }
            }
            YDB_LOG_PDISK_MOCK(PRI_DEBUG, "Received TEvChunkWriteResult",
                {"marker", "PDM16"},
                {"msg", res->ToString()});
        }
        // After the write, so that a chunk this request allocated is already counted.
        res->Headroom = GetSpaceHeadroom();
        Send(ev->Sender, res.release());
    }

    void Handle(NPDisk::TEvChunkReadRaw::TPtr ev) {
        auto *msg = ev->Get();
        auto res = NActors::MakeEventUnique<NPDisk::TEvChunkReadRawResult>(NKikimrProto::OK, TString());
        if (TImpl::TOwner *owner = Impl.FindOwner(msg, res)) {
            Y_VERIFY_S(owner->ReservedChunks.count(msg->ChunkIdx) || owner->CommittedChunks.count(msg->ChunkIdx),
                "VDiskId# " << owner->VDiskId << " ChunkIdx# " << msg->ChunkIdx);

            const ui32 offset = msg->Offset;
            ui32 size = msg->Size;

            Y_VERIFY(offset % Impl.SectorSize == 0);
            Y_VERIFY(size % Impl.SectorSize == 0);
            Y_VERIFY(offset < Impl.RawChunkSize && offset + size <= Impl.RawChunkSize && size);

            auto data = TRcBuf::Uninitialized(size);

            const auto chunkIt = owner->ChunkData.find(msg->ChunkIdx);
            if (chunkIt == owner->ChunkData.end()) {
                memset(data.GetDataMut(), 0, size); // no such chunk at all
            } else {
                TImpl::TChunkData& chunk = chunkIt->second;
                char *dest = data.GetDataMut();
                for (ui32 blockIdx = offset / Impl.SectorSize; size; size -= Impl.SectorSize, ++blockIdx, dest += Impl.SectorSize) {
                    const auto it = chunk.Blocks.find(blockIdx);
                    if (it == chunk.Blocks.end()) {
                        memset(dest, 0, Impl.SectorSize);
                    } else if (it->second->size() == Impl.SectorSize) {
                        memcpy(dest, it->second->data(), Impl.SectorSize);
                    } else { // the payload of a sector-format write, as PDisk would have written the sector
                        Y_ABORT_UNLESS(Impl.FormatContext && it->second->size() == Impl.AppendBlockSize);
                        NPDisk::TFormatContext::TSealer(Impl.FormatContext, msg->ChunkIdx,
                            Impl.GetChunkNonce(msg->ChunkIdx), chunk.GetSalt(blockIdx)).Seal(
                            reinterpret_cast<ui8*>(dest), it->second->data(), Impl.AppendBlockSize, blockIdx);
                    }
                }
            }

            res->Data = std::move(data);
        }
        Send(ev->Sender, res.release(), 0, ev->Cookie);
    }

    void Handle(NPDisk::TEvChunkWriteRaw::TPtr ev) {
        Y_VERIFY(!Impl.CheckIsReadOnlyOwner(ev->Get()));
        auto *msg = ev->Get();
        auto res = NActors::MakeEventUnique<NPDisk::TEvChunkWriteRawResult>(NKikimrProto::OK, TString());
        if (TImpl::TOwner *owner = Impl.FindOwner(msg, res)) {
            Y_ABORT_UNLESS(msg->ChunkIdx);
            Y_VERIFY(owner->ReservedChunks.count(msg->ChunkIdx) || owner->CommittedChunks.count(msg->ChunkIdx));
            Y_VERIFY(msg->Offset % Impl.SectorSize == 0);
            const TRope& data = msg->Data;
            Y_VERIFY(data.size() % Impl.SectorSize == 0);
            Y_VERIFY(msg->Offset + data.size() <= Impl.RawChunkSize);

            const ui32 offset = msg->Offset;
            TImpl::TChunkData& chunk = owner->ChunkData[msg->ChunkIdx];

            ui32 blockIdx = offset / Impl.SectorSize;
            TString currentBlock;
            char *ptr, *end;
            auto push = [&](const void *data, size_t len) {
                ui32 offset = 0;
                while (offset != len) {
                    if (!currentBlock) {
                        currentBlock = TString::Uninitialized(Impl.SectorSize);
                        ptr = currentBlock.Detach();
                        end = ptr + currentBlock.size();
                    }
                    const ui32 num = Min<ui32>(end - ptr, len - offset); // calculate number of bytes to move
                    if (data) {
                        memcpy(ptr, static_cast<const char*>(data) + offset, num);
                    } else {
                        memset(ptr, 0, num);
                    }
                    offset += num;
                    ptr += num;
                    if (ptr == end) { // commit full block
                        auto&& [it, inserted] = Impl.Blocks.try_emplace(std::move(currentBlock), 0);
                        ++it->second;
                        if (const TString *prev = std::exchange(chunk.Blocks[blockIdx++], &it->first)) {
                            Y_ABORT_UNLESS(prev->size() == Impl.SectorSize || prev->size() == Impl.AppendBlockSize);
                            const auto it = Impl.Blocks.find(*prev);
                            Y_VERIFY(it != Impl.Blocks.end());
                            if (!--it->second) {
                                Impl.Blocks.erase(it);
                            }
                        }
                        currentBlock = {};
                    }
                }
            };
            for (auto iter = data.Begin(); iter.Valid(); iter.AdvanceToNextContiguousBlock()) {
                push(iter.ContiguousData(), iter.ContiguousSize());
            }
            chunk.SetSalt(offset / Impl.SectorSize, data.size() / Impl.SectorSize, {}); // raw bytes, as written
        }

        Send(ev->Sender, res.release(), 0, ev->Cookie);
    }

    void Handle(NPDisk::TEvHarakiri::TPtr ev) {
        auto *msg = ev->Get();
        YDB_LOG_PDISK_MOCK(PRI_INFO, "Received TEvHarakiri",
            {"marker", "PDM18"},
            {"msg", msg->ToString()});

        TString errorReason = "";
        auto res = NActors::MakeEventUnique<NPDisk::TEvHarakiriResult>(NKikimrProto::OK, GetStatusFlags(), errorReason);
        auto it = Impl.Owners.find(msg->Owner);

        if (it == Impl.Owners.end()) {
            res->Status = NKikimrProto::ALREADY;
            res->ErrorReason = "not found";
        }

        auto owner = it->second;

        if (owner.Slain) {
            res->Status = NKikimrProto::ALREADY; // already slain or not found
            res->ErrorReason = "already slain or not found";
        } else if (msg->OwnerRound <= owner.OwnerRound) {
            res->Status = NKikimrProto::RACE;
            res->ErrorReason = TStringBuilder() << "Message OwnerRound# " << msg->OwnerRound << " actual OwnerRound# "
                << owner.OwnerRound << " race detected";
        } else {
            owner.Slain = true;
            Impl.ReleaseChunks(owner.ReservedChunks);
            Impl.ReleaseChunks(owner.CommittedChunks);
            Impl.AdjustFreeChunks();
            owner.ChunkData.clear();
            owner.Log.clear();
            owner.LogDataSize = 0;
            owner.LastLsn = 0;
            owner.StartingPoints.clear();
            DropCompactionBidders(msg->Owner);
        }

        Send(ev->Sender, res.release());
    }

    void Handle(NPDisk::TEvCheckSpace::TPtr ev) {
        auto *msg = ev->Get();
        auto res = NActors::MakeEventUnique<NPDisk::TEvCheckSpaceResult>(NKikimrProto::OK, GetStatusFlags(),
            Impl.GetNumFreeChunks(), Impl.TotalChunks, Impl.TotalChunks - Impl.GetNumFreeChunks(),
            Impl.Owners.size(), 0u, Impl.ExpectedSlotCount, TString());
        // TEvLogResult uses the same space flags as chunk operations in this mock.
        // The authoritative poll must also be able to clear a previously observed log RED.
        res->LogStatusFlags = res->StatusFlags;
        res->NormalizedOccupancy = GetOccupancy();
        res->Headroom = GetSpaceHeadroom();
        Impl.FindOwner(msg, res); // to ensure correct owner/round
        Send(ev->Sender, res.release());
    }

    void Handle(NPDisk::TEvChangeExpectedSlotCount::TPtr ev) {
        const NPDisk::TEvChangeExpectedSlotCount *msg = ev->Get();
        Impl.ExpectedSlotCount = msg->ExpectedSlotCount;
        Impl.SlotSizeInUnits = msg->SlotSizeInUnits;
        for (auto& [ownerId, owner] : Impl.Owners) { // as PDisk does: the owners' weights follow the slot size
            owner.Weight = TPDiskConfig::GetOwnerWeight(owner.GroupSizeInUnits, Impl.SlotSizeInUnits);
        }
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCountResult>(NKikimrProto::OK, TString()));
    }

    void Handle(NPDisk::TEvAskForCutLog::TPtr ev) {
        // As TPDisk::SendCutLog, a forced cut for a live owner; the mock has no log chunks, so the whole log goes.
        const NPDisk::TEvAskForCutLog *msg = ev->Get();
        if (const auto it = Impl.Owners.find(msg->Owner); it != Impl.Owners.end()) {
            const TImpl::TOwner& owner = it->second;
            if (!owner.Slain && owner.CutLogId && !owner.Log.empty()) {
                Send(owner.CutLogId, NActors::NewEvent<NPDisk::TEvCutLog>(msg->Owner, owner.OwnerRound, owner.Log.back().Lsn + 1,
                    0, 0, 0, 0));
            }
        }
    }

    // The owner a TEvChunkLock or TEvChunkUnlock is for, found as TPDisk::ChunkLock finds it; 0 for the log.
    template<typename TEvent>
    std::optional<ui8> FindLockOwner(const TEvent& msg, TString *error) {
        if (msg.LockFrom == NPDisk::TEvChunkLock::ELockFrom::LOG) {
            return 0;
        } else if (!msg.ByVDiskId) {
            return msg.Owner;
        } else if (msg.VDiskId == TVDiskID::InvalidId) {
            *error = "invalid VDiskId";
            return std::nullopt;
        }
        for (const auto& [ownerId, owner] : Impl.Owners) {
            if (!owner.Slain && (msg.IsGenerationSet
                    ? owner.VDiskId == msg.VDiskId
                    : owner.VDiskId.SameExceptGeneration(msg.VDiskId))) {
                return ownerId;
            }
        }
        *error = "didn't find owner by given VDisk Id";
        return std::nullopt;
    }

    void Handle(NPDisk::TEvChunkLock::TPtr ev) {
        const NPDisk::TEvChunkLock *msg = ev->Get();
        TString error = "incorrect LockFrom in query";
        const std::optional<ui8> lockOwner = msg->LockFrom != NPDisk::TEvChunkLock::ELockFrom::COUNT
            ? FindLockOwner(*msg, &error)
            : std::nullopt;
        if (!lockOwner) {
            Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkLockResult>(NKikimrProto::ERROR, TVector<NKikimr::TChunkIdx>{}, Impl.GetNumFreeChunks(),
                TStringBuilder() << "Can't lock " << msg->Count << " chunks: " << error));
            return;
        }
        const ui32 free = Impl.GetNumFreeChunks();
        ui32 count = msg->Count;
        if (!count && Impl.ChunkSharedQuota) {
            Impl.UpdateStatusFlags();
            const ui32 limit = Impl.ChunkSharedQuota->ColorFlagLimit(msg->Color);
            const i64 used = Impl.ChunkSharedQuota->GetUsed();
            if (limit > used) {
                count = limit - used;
            }
        }

        // ChunkLock replies OK with an empty list when LockChunksForOwner refuses the whole request.
        TVector<TChunkIdx> locked;
        if (count && free > 1 && count < free - 1
                && EstimateAllocationColor(count) != NKikimrBlobStorage::TPDiskSpaceColor::BLACK) {
            locked.reserve(count);
            for (ui32 i = 0; i < count; ++i) {
                locked.push_back(Impl.LockFreeChunk(*lockOwner));
            }
        }
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkLockResult>(NKikimrProto::OK, std::move(locked), Impl.GetNumFreeChunks()));
    }

    void Handle(NPDisk::TEvChunkUnlock::TPtr ev) {
        TString error;
        if (const std::optional<ui8> lockOwner = FindLockOwner(*ev->Get(), &error)) {
            Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkUnlockResult>(NKikimrProto::OK, Impl.UnlockChunks(*lockOwner)));
        } else {
            Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkUnlockResult>(NKikimrProto::ERROR, 0,
                TStringBuilder() << "Can't unlock chunks: " << error));
        }
    }

    void Handle(TEvBlobStorage::TEvAskWardenRestartPDiskResult::TPtr &ev) {
        bool restartAllowed = ev->Get()->RestartAllowed;

        if (restartAllowed) {
            if (Impl.IsDiskReadOnly && !ev->Get()->Config->ReadOnly) {
                // Reject pending writes before making the disk writable.
                HandleLogQ();
            }
            Become(&TThis::StateNormal);
            Impl.StateErrorReason = "";
            Impl.IsDiskReadOnly = ev->Get()->Config->ReadOnly;
            Send(ev->Sender, NActors::NewEvent<TEvBlobStorage::TEvNotifyWardenPDiskRestarted>(Impl.PDiskId));
        }
    }

    void Handle(NPDisk::TEvYardControl::TPtr &ev) {
        auto *msg = ev->Get();

        switch (msg->Action) {
            case NPDisk::TEvYardControl::PDiskStop:
                Impl.StateErrorReason = "Stopped by control message";
                Become(&TThis::StateError);
                break;
            default:
                break;
        }
    }

    void Handle(NPDisk::TEvConfigureScheduler::TPtr ev) {
        auto *msg = ev->Get();
        auto res = NActors::MakeEventUnique<NPDisk::TEvConfigureSchedulerResult>(NKikimrProto::OK, TString());
        Impl.FindOwner(msg, res); // to ensure correct owner/round
        Send(ev->Sender, res.release());
    }

    void Handle(const NPDisk::TEvShredPDisk::TPtr& ev) {
        if (ev->Get()->ShredGeneration <= Impl.Shred.Generation) {
            Y_FAIL("Reordering shredding generations is not yet implemented in PDisk mock");
        } 

        if (Impl.Shred.Phase != TImpl::TShredState::EPhase::None) {
            Y_FAIL("Multiple shreddings are not yet implemented in PDisk mock");
        }

        Impl.Shred.Phase = TImpl::TShredState::EPhase::PreShredCompaction;
        Impl.Shred.Generation = ev->Get()->ShredGeneration;
        for (const auto& [ownerId, ownerData] : Impl.Owners) {
            Send(ownerData.CutLogId, NActors::NewEvent<NPDisk::TEvPreShredCompactVDisk>(Impl.Shred.Generation));
            Impl.Shred.Pending.insert(ownerId);
        }
        Impl.Shred.Requester = ev->Sender;
        Impl.Shred.Cookie = ev->Cookie;

        if (Impl.Owners.empty()) {
            FinishShredding();
        }
    }

    void Handle(const NPDisk::TEvPreShredCompactVDiskResult::TPtr& ev) {
        if (ev->Get()->Status != NKikimrProto::OK) {
            Y_FAIL("Shredding failures handling is not yet supported in PDisk mock");
        }
        Y_VERIFY(Impl.Shred.Phase == TImpl::TShredState::EPhase::PreShredCompaction);
        Y_VERIFY(Impl.Shred.Generation == ev->Get()->ShredGeneration);
        bool erased = Impl.Shred.Pending.erase(ev->Get()->Owner);
        Y_VERIFY(erased);

        if (Impl.Shred.Pending.empty()) {
            Impl.Shred.Phase = TImpl::TShredState::EPhase::ShredVDisks;

            if (Impl.Owners.empty()) {
                FinishShredding();
                return;
            }
        
            for (const auto& [ownerId, ownerData] : Impl.Owners) {
                std::vector<ui32> chunks(ownerData.ReservedChunks.begin(), ownerData.ReservedChunks.end());
                chunks.insert(chunks.end(), ownerData.CommittedChunks.begin(), ownerData.CommittedChunks.end());
                Send(ownerData.CutLogId, NActors::NewEvent<NPDisk::TEvShredVDisk>(Impl.Shred.Generation, std::move(chunks)));
                Impl.Shred.Pending.insert(ownerId);
            }
        }
    }

    void Handle(NPDisk::TEvShredVDiskResult::TPtr& ev) {
        if (ev->Get()->Status != NKikimrProto::OK) {
            Y_FAIL("Shredding failures handling is not yet supported in PDisk mock");
        }
        Y_VERIFY(Impl.Shred.Phase == TImpl::TShredState::EPhase::ShredVDisks);
        Y_VERIFY(Impl.Shred.Generation == ev->Get()->ShredGeneration);
        bool erased = Impl.Shred.Pending.erase(ev->Get()->Owner);
        Y_VERIFY(erased);
        if (Impl.Shred.Pending.empty()) {
            FinishShredding();
        }
    }

    void FinishShredding() {
        Impl.Shred.Phase = TImpl::TShredState::EPhase::None;
        Send(IEventHandle::Create(Impl.Shred.Requester, SelfId(),
                NActors::NewEvent<NPDisk::TEvShredPDiskResult>(NKikimrProto::OK, Impl.Shred.Generation, ""), 0, Impl.Shred.Cookie));
    }

    NPDisk::TStatusFlags GetStatusFlags() {
        Impl.UpdateStatusFlags();
        return Impl.StatusFlags;
    }

    double GetOccupancy() {
        return (Impl.Occupancy == 0)
            ? ((double)(Impl.TotalChunks - Impl.GetNumFreeChunks()) / Impl.TotalChunks)
            : Impl.Occupancy;
    }

    // Colour the owner would be in once this many chunks are taken, mirroring
    // TPDisk::AllocateChunkForOwner. Without a quota model there are no colour
    // boundaries to run into, so nothing is ever refused on colour.
    NKikimrBlobStorage::TPDiskSpaceColor::E EstimateAllocationColor(ui32 count) {
        if (Impl.SpaceColorPolicy != TPDiskMockState::ESpaceColorPolicy::SharedQuota) {
            return NKikimrBlobStorage::TPDiskSpaceColor::GREEN;
        }
        GetStatusFlags(); // resyncs the shared quota with the free chunk count
        double occupancy;
        return Impl.ChunkSharedQuota->EstimateSpaceColor(count, &occupancy);
    }

    TSpaceHeadroom GetSpaceHeadroom() {
        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;
        if (Impl.SpaceColorPolicy != TPDiskMockState::ESpaceColorPolicy::SharedQuota) {
            // Without a quota model there are no color boundaries to run into, so
            // everything the disk physically has is headroom.
            const ui64 free = Impl.GetNumFreeChunks();
            return {true, free, free, free, free, free};
        }
        GetStatusFlags(); // resyncs the shared quota with the free chunk count
        TSpaceHeadroom headroom;
        headroom.Valid = true;
        headroom.ToPreOrange = Impl.ChunkSharedQuota->GetHeadroomBelow(TColor::PRE_ORANGE);
        headroom.ToOrange = Impl.ChunkSharedQuota->GetHeadroomBelow(TColor::ORANGE);
        headroom.ToRed = Impl.ChunkSharedQuota->GetHeadroomBelow(TColor::RED);
        headroom.ToBlack = Impl.ChunkSharedQuota->GetHeadroomBelow(TColor::BLACK);
        // The mock has no static group reserve to hold anything back, so housekeeping sees
        // exactly the same room as everything else. The allocation reserves do not hold it back either.
        headroom.AllocatableToBlack = headroom.ToBlack;
        return headroom;
    }

    // TChunkTracker::GetAllocationHeadroom() on the mock's single shared quota.
    ui64 GetAllocationHeadroom(NPDisk::EAllocationPurpose purpose) {
        if (!Impl.SystemReserveChunks || purpose == NPDisk::EAllocationPurpose::System
                || purpose == NPDisk::EAllocationPurpose::Maintenance) {
            return Max<ui64>();
        }
        GetStatusFlags();
        const ui64 room = Impl.ChunkSharedQuota
            ? ui64(Impl.ChunkSharedQuota->GetHeadroomBelow(NKikimrBlobStorage::TPDiskSpaceColor::RED))
            : Impl.GetNumFreeChunks();
        const ui64 reserve = Impl.SystemReserveChunks
            + (purpose == NPDisk::EAllocationPurpose::User ? Impl.MaintenanceReserveChunks : 0);
        return room > reserve ? room - reserve : 0;
    }

    void ErrorHandle(NPDisk::TEvYardInit::TPtr &ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvYardInitResult>(NKikimrProto::CORRUPTED, State->GetStateErrorReason()));
    }

    void ErrorHandle(NPDisk::TEvYardResize::TPtr &ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvYardResizeResult>(NKikimrProto::CORRUPTED, 0, State->GetStateErrorReason()));
    }

    void ErrorHandle(NPDisk::TEvCheckSpace::TPtr &ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvCheckSpaceResult>(NKikimrProto::CORRUPTED, 0, 0, 0, 0, 0, 0u, 0, State->GetStateErrorReason()));
    }

    void ErrorHandle(NPDisk::TEvLog::TPtr &ev) {
        const NPDisk::TEvLog &evLog = *ev->Get();
        auto result = NActors::MakeEventUnique<NPDisk::TEvLogResult>(NKikimrProto::CORRUPTED, 0, State->GetStateErrorReason(), 0);
        result->Results.push_back(NPDisk::TEvLogResult::TRecord(evLog.Lsn, evLog.Cookie));
        Send(ev->Sender, std::move(result));
    }

    void ErrorHandle(NPDisk::TEvMultiLog::TPtr &ev) {
        const NPDisk::TEvMultiLog &evMultiLog = *ev->Get();
        auto result = NActors::MakeEventUnique<NPDisk::TEvLogResult>(NKikimrProto::CORRUPTED, 0, State->GetStateErrorReason(), 0);
        for (auto &[log, _] : evMultiLog.Logs) {
            result->Results.push_back(NPDisk::TEvLogResult::TRecord(log->Lsn, log->Cookie));
        }
        Send(ev->Sender, std::move(result));
    }

    void ErrorHandle(NPDisk::TEvReadLog::TPtr &ev) {
        const NPDisk::TEvReadLog &evReadLog = *ev->Get();
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvReadLogResult>(
            NKikimrProto::CORRUPTED, evReadLog.Position, evReadLog.Position, true, 0, State->GetStateErrorReason(), evReadLog.Owner));
    }

    void ErrorHandle(NPDisk::TEvChunkWrite::TPtr &ev) {
        const NPDisk::TEvChunkWrite &evChunkWrite = *ev->Get();
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkWriteResult>(NKikimrProto::CORRUPTED,
            evChunkWrite.ChunkIdx, evChunkWrite.Cookie, 0, State->GetStateErrorReason()));
    }

    void ErrorHandle(NPDisk::TEvChunkRead::TPtr &ev) {
        const NPDisk::TEvChunkRead &evChunkRead = *ev->Get();
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkReadResult>(NKikimrProto::CORRUPTED,
            evChunkRead.ChunkIdx, evChunkRead.Offset, evChunkRead.Cookie, 0, "PDisk is in error state"));
    }

    void ErrorHandle(NPDisk::TEvChunkWriteRaw::TPtr ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkWriteRawResult>(NKikimrProto::CORRUPTED, State->GetStateErrorReason()), 0, ev->Cookie);
    }

    void ErrorHandle(NPDisk::TEvChunkReadRaw::TPtr ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkReadRawResult>(NKikimrProto::CORRUPTED, State->GetStateErrorReason()), 0, ev->Cookie);
    }

    void ErrorHandle(NPDisk::TEvHarakiri::TPtr &ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvHarakiriResult>(NKikimrProto::CORRUPTED, 0, State->GetStateErrorReason()));
    }

    void ErrorHandle(NPDisk::TEvSlay::TPtr &ev) {
        const NPDisk::TEvSlay &evSlay = *ev->Get();
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvSlayResult>(NKikimrProto::CORRUPTED, 0,
                    evSlay.VDiskId, evSlay.SlayOwnerRound, evSlay.PDiskId, evSlay.VSlotId, State->GetStateErrorReason()));
    }

    void ErrorHandle(NPDisk::TEvChunkReserve::TPtr &ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkReserveResult>(NKikimrProto::CORRUPTED, 0, State->GetStateErrorReason()),
            0, ev->Get()->IsDDisk ? ev->Cookie : 0);
    }

    void ErrorHandle(NPDisk::TEvChunkForget::TPtr &ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkForgetResult>(NKikimrProto::CORRUPTED, 0, State->GetStateErrorReason()),
            0, ev->Get()->IsDDisk ? ev->Cookie : 0);
    }

    void ErrorHandle(NPDisk::TEvYardControl::TPtr &ev) {
        const NPDisk::TEvYardControl &evControl = *ev->Get();
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvYardControlResult>(NKikimrProto::CORRUPTED, evControl.Cookie, State->GetStateErrorReason()));
    }

    void ErrorHandle(NPDisk::TEvChangeExpectedSlotCount::TPtr &ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCountResult>(NKikimrProto::CORRUPTED, State->GetStateErrorReason()));
    }

    void ErrorHandle(NPDisk::TEvChunkLock::TPtr &ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkLockResult>(NKikimrProto::CORRUPTED, TVector<NKikimr::TChunkIdx>{}, 0, State->GetStateErrorReason()));
    }

    void ErrorHandle(NPDisk::TEvChunkUnlock::TPtr &ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvChunkUnlockResult>(NKikimrProto::CORRUPTED, 0, State->GetStateErrorReason()));
    }

    void ErrorHandle(NPDisk::TEvAskForCutLog::TPtr &ev) {
        // Just ignore the event, can't send cut log in this state.
        Y_UNUSED(ev);
    }

    void ErrorHandle(NPDisk::TEvReadMetadata::TPtr& ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvReadMetadataResult>(NPDisk::EPDiskMetadataOutcome::ERROR, std::nullopt), 0, ev->Cookie);
    }

    void ErrorHandle(NPDisk::TEvWriteMetadata::TPtr& ev) {
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(NPDisk::EPDiskMetadataOutcome::ERROR, std::nullopt), 0, ev->Cookie);
    }

    std::optional<ui64> GetPDiskGuid() const {
        return Impl.PDiskGuid
            ? std::make_optional(Impl.PDiskGuid)
            : std::nullopt;
    }

    void Handle(NPDisk::TEvReadMetadata::TPtr& ev) {
        if (*Impl.Metadata) {
            Send(ev->Sender, NActors::NewEvent<NPDisk::TEvReadMetadataResult>(TRcBuf(**Impl.Metadata), GetPDiskGuid()), 0, ev->Cookie);
        } else {
            Send(ev->Sender, NActors::NewEvent<NPDisk::TEvReadMetadataResult>(NPDisk::EPDiskMetadataOutcome::NO_METADATA, GetPDiskGuid()), 0, ev->Cookie);
        }
    }

    void Handle(NPDisk::TEvWriteMetadata::TPtr& ev) {
        if (Impl.IsDiskReadOnly) {
            return ErrorHandle(ev);
        }
        auto* msg = ev->Get();
        auto& current = *Impl.Metadata;
        if (!NPDisk::CanWriteMetadata(current ? &*current : nullptr, msg->ExpectedMetadata, msg->Guard)) {
            Send(ev->Sender, NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(NPDisk::EPDiskMetadataOutcome::ERROR,
                GetPDiskGuid(), true), 0, ev->Cookie);
            return;
        }
        current.emplace(std::move(msg->Metadata));
        Send(ev->Sender, NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(NPDisk::EPDiskMetadataOutcome::OK, GetPDiskGuid()), 0, ev->Cookie);
    }

    void Handle(TEvMoveDrive::TPtr& ev) {
        State = ev->Get()->State;
        // the blocks are laid out by the format, so a drive moves only between mocks of the same kind
        Y_VERIFY(!State->Impl->FormatContext == !Impl.FormatContext);
        Impl.Blocks = State->Impl->Blocks;
        Impl.Owners = State->Impl->Owners;
        Impl.PDiskGuid = State->Impl->PDiskGuid;
        Impl.CopyChunkNoncesFrom(*State->Impl);
        Impl.NextChunkNonce = State->Impl->NextChunkNonce;
    }

    void HandleMoveToErrorState() {
        Impl.StateErrorReason = "Some error reason";
        Become(&TThis::StateError);
    }

    void HandleMoveToNormalState() {
        Impl.StateErrorReason = "";
        Become(&TThis::StateNormal);
    }

    void Ignore() {}

    void HandlePoison(TEvents::TEvPoison::TPtr& ev) {
        LogQ.clear();
        Arbiter.reset();
        if (ev->Sender && ev->Cookie) {
            Send(ev->Sender, NActors::NewEvent<TEvents::TEvPoisonTaken>(), 0, ev->Cookie);
        }
        PassAway();
    }

    STFUNC(StateNormal) {
        const bool poison = ev->GetTypeRewrite() == TEvents::TSystem::Poison;
        StateNormalImpl(ev);
        if (!poison) {
            UpdateArbiter();
        }
    }

    STRICT_STFUNC(StateNormalImpl,
        hFunc(NPDisk::TEvYardInit, Handle);
        hFunc(NPDisk::TEvCompactionBidder, Handle);
        hFunc(TEvents::TEvUndelivered, Handle);
        hFunc(NPDisk::TEvYardResize, Handle);
        hFunc(NPDisk::TEvLog, Handle);
        hFunc(NPDisk::TEvChunkForget, Handle);
        hFunc(NPDisk::TEvMultiLog, Handle);
        cFunc(EvResume, HandleLogQ);
        hFunc(NPDisk::TEvReadLog, Handle);
        hFunc(NPDisk::TEvChunkReserve, Handle);
        hFunc(NPDisk::TEvChunkRead, Handle);
        hFunc(NPDisk::TEvChunkWrite, Handle);
        hFunc(NPDisk::TEvChunkReadRaw, Handle);
        hFunc(NPDisk::TEvChunkWriteRaw, Handle);
        hFunc(NPDisk::TEvCheckSpace, Handle);
        hFunc(NPDisk::TEvChangeExpectedSlotCount, Handle);
        hFunc(NPDisk::TEvAskForCutLog, Handle);
        hFunc(NPDisk::TEvChunkLock, Handle);
        hFunc(NPDisk::TEvChunkUnlock, Handle);
        hFunc(NPDisk::TEvSlay, Handle);
        hFunc(NPDisk::TEvHarakiri, Handle);
        hFunc(NPDisk::TEvConfigureScheduler, Handle);
        hFunc(TEvBlobStorage::TEvAskWardenRestartPDiskResult, Handle);
        hFunc(NPDisk::TEvYardControl, Handle);
        cFunc(TEvents::TSystem::Wakeup, ReportMetrics);
        hFunc(NPDisk::TEvReadMetadata, Handle);
        hFunc(NPDisk::TEvWriteMetadata, Handle);
        hFunc(TEvMoveDrive, Handle);
        hFunc(NPDisk::TEvShredPDisk, Handle);
        hFunc(NPDisk::TEvPreShredCompactVDiskResult, Handle);
        hFunc(NPDisk::TEvShredVDiskResult, Handle);

        cFunc(EvBecomeError, HandleMoveToErrorState);

        cFunc(TEvBlobStorage::EvMarkDirty, Ignore);

        hFunc(TEvents::TEvPoison, HandlePoison);
    )

    STRICT_STFUNC(StateError,
        hFunc(NPDisk::TEvYardInit, ErrorHandle);
        IgnoreFunc(NPDisk::TEvCompactionBidder);
        IgnoreFunc(TEvents::TEvUndelivered);
        hFunc(NPDisk::TEvYardResize, ErrorHandle);
        hFunc(NPDisk::TEvCheckSpace, ErrorHandle);
        hFunc(NPDisk::TEvLog, ErrorHandle);
        hFunc(NPDisk::TEvMultiLog, ErrorHandle);
        hFunc(NPDisk::TEvReadLog, ErrorHandle);
        hFunc(NPDisk::TEvChunkWrite, ErrorHandle);
        hFunc(NPDisk::TEvChunkRead, ErrorHandle);
        hFunc(NPDisk::TEvChunkWriteRaw, ErrorHandle);
        hFunc(NPDisk::TEvChunkReadRaw, ErrorHandle);
        hFunc(NPDisk::TEvHarakiri, ErrorHandle);
        hFunc(NPDisk::TEvSlay, ErrorHandle);
        hFunc(NPDisk::TEvChunkReserve, ErrorHandle);
        hFunc(NPDisk::TEvChunkForget, ErrorHandle);
        hFunc(NPDisk::TEvChangeExpectedSlotCount, ErrorHandle);
        hFunc(NPDisk::TEvAskForCutLog, ErrorHandle);
        hFunc(NPDisk::TEvChunkLock, ErrorHandle);
        hFunc(NPDisk::TEvChunkUnlock, ErrorHandle);
        hFunc(NPDisk::TEvReadMetadata, ErrorHandle);
        hFunc(NPDisk::TEvWriteMetadata, ErrorHandle);
        hFunc(TEvBlobStorage::TEvAskWardenRestartPDiskResult, Handle);
        hFunc(NPDisk::TEvYardControl, Handle);
        hFunc(TEvMoveDrive, Handle);

        cFunc(TEvents::TSystem::Wakeup, ReportMetrics);
        cFunc(EvBecomeNormal, HandleMoveToNormalState);

        cFunc(TEvBlobStorage::EvMarkDirty, Ignore);

        hFunc(TEvents::TEvPoison, HandlePoison);
    )
};

IActor *CreatePDiskMockActor(TPDiskMockState::TPtr state) {
    return new TPDiskMockActor(std::move(state));
}

} // NKikimr
