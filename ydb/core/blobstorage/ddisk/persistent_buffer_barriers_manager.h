#pragma once

#include "defs.h"
#include "persistent_buffer.h"
#include "persistent_buffer_header.h"
#include "persistent_buffer_space_allocator.h"

namespace NKikimr::NDDisk {

    struct TEraseBarrier {
        ui32 ChunkIdx;
        ui32 SectorIdx;
        TPersistentBufferBarriers Header;
    };

    struct TFastErase {
        ui32 OldChunkIdx;
        ui32 OldSectorIdx;
        ui32 ChunkIdx;
        ui32 SectorIdx;
        TPersistentBufferFastErases Header;
    };

    // The persistent buffer key is (TabletId, DirectBlockGroupIndex): a direct block group number
    // that fits in a single byte (0-255). TPersistentBufferTabletKey packs that pair as the lookup
    // key for the barriers manager's Erases / PersistentBufferBarriersLocation maps.
    // DirectBlockGroupIndex defaults to 0 everywhere so existing single-argument (tabletId-only)
    // call sites keep addressing the same namespace as before this change. Declared at namespace
    // scope (rather than nested inside TPersistentBufferBarriersManager) so the std::hash
    // specialization below is visible before any unordered_map<TPersistentBufferTabletKey, ...>
    // member is instantiated.
    struct TPersistentBufferTabletKey {
        ui64 TabletId;
        ui8 DirectBlockGroupIndex = 0;

        friend constexpr std::strong_ordering operator <=>(const TPersistentBufferTabletKey& x, const TPersistentBufferTabletKey& y) = default;
    };
}

namespace std {
    template <>
    struct hash<NKikimr::NDDisk::TPersistentBufferTabletKey> {
        inline size_t operator()(const NKikimr::NDDisk::TPersistentBufferTabletKey& k) const {
            return MultiHash(k.TabletId, k.DirectBlockGroupIndex);
        }
    };
}

namespace NKikimr::NDDisk {

    struct TPersistentBufferBarriersManager {
        using TTabletKey = TPersistentBufferTabletKey;

        static constexpr ui64 MaxRegistrations(ui32 barriersLimit) {
            return ui64(barriersLimit) * TPersistentBufferBarriers::MaxBarriersPerHeader;
        }

        struct TErase {
            std::vector<ui64> Lsns;
            ui32 ChunkIdx = Max<ui32>();
            ui32 SectorIdx = Max<ui32>();
            ui64 HeaderLsn = 0;
            ui32 Generation = 0;
        };

        struct TBarrierLocation {
            ui32 BarrierIdx;
            ui32 Position;
        };

        // Copied into every empty table entry (MakeEmptyBarrierEntry), also by AddBarrier during restore,
        // so they must be defined even for a manager that was never initialized.
        ui64 PersistentBufferUniqueId = 0;
        ui32 NodeId = 0;
        ui32 PDiskId = 0;
        ui32 SlotId = 0;
        // MaxBarriersLimit of this buffer. It only gates new registrations: a new key takes a slot only in
        // a header whose index is below it. Zero until Initialize, so a manager that was never initialized
        // refuses every new registration.
        ui32 BarriersLimit = 0;

        std::unordered_map<TTabletKey, TErase> Erases;

        std::vector<TEraseBarrier> PersistentBufferBarriers;
        // Headers without a checksum whose RecordIdx is at or above MaxHeadersWithoutChecksum, by RecordIdx,
        // the newest copy of each. AddBarrier keeps them here; RestoreBarriers, which knows every header on
        // disk, places or skips them.
        std::map<ui32, TEraseBarrier> UncheckedBarriersBeyondBound;
        std::unordered_map<TTabletKey, TBarrierLocation> PersistentBufferBarriersLocation;

        std::vector<TBarrierLocation> PersistentBufferBarrierHoles;
        ui32 FreeBarrierPosition = 0;

        void Initialize(ui64 uniqueId, ui32 nodeId, ui32 pdiskId, ui32 slotId, ui32 barriersLimit);
        // An empty barrier table entry that has no sector on disk yet (ChunkIdx/SectorIdx are Max<ui32>()).
        TEraseBarrier MakeEmptyBarrierEntry(ui32 barrierIdx) const;
        // True when the key has a barrier, which can always be moved, or a new registration has a slot in
        // a header below BarriersLimit. MoveBarrier of a new key requires it.
        bool CanMoveBarrier(ui64 tabletId, ui8 directBlockGroupIndex = 0);
        bool HasBarrier(ui64 tabletId, ui8 directBlockGroupIndex = 0) const;
        TPersistentBufferBarrierRecord GetBarrier(ui64 tabletId, ui8 directBlockGroupIndex = 0) const;
        // Keyed by (TabletId, DirectBlockGroupIndex): a plain TabletId key would collapse barriers
        // belonging to different direct block groups of the same tablet into a single entry.
        std::map<std::pair<ui64, ui8>, ui64> GetBarriers() const;
        std::tuple<ui32, ui32, TEraseBarrier&> MoveBarrier(ui64 tabletId, ui32 generation, ui64 lsn, const TPersistentBufferSectorInfo& newSector, ui8 directBlockGroupIndex = 0);
        // Like MoveBarrier, returns replacement metadata that the caller must persist before
        // releasing the old sector. Keep the header (even if empty) to supersede older copies.
        std::tuple<ui32, ui32, TEraseBarrier&> RemoveBarrier(ui64 tabletId, const TPersistentBufferSectorInfo& newSector, ui8 directBlockGroupIndex = 0);
        void RestoreBarriers(std::map<TPersistentBufferId, TPersistentBuffer> &persistentBuffers, TPersistentBufferSpaceAllocator& allocator);
        // Returns true when the header is a barrier header, whether it was registered, kept for
        // RestoreBarriers to decide or rejected as corrupted; false when it is not a barrier header.
        bool AddBarrier(const TPersistentBufferHeader* header, ui32 chunkIdx, ui32 sectorIdx);

        bool Compact(std::vector<ui64>& oldLsns, std::vector<ui64>& newLsns, TPersistentBufferFastErases& header);
        // Returns nullopt when the encoding read from disk is malformed. Compact zero-fills the buffer after
        // the list, so with `zeroTailRequired` a nonzero byte after the end of the list makes the record
        // malformed: it means a damaged byte ended the list early.
        std::optional<std::vector<ui64>> Uncompact(const ui8* data, bool isCompact, bool zeroTailRequired = false);
        bool CanFastErase(ui64 tabletId, ui32 generation, ui8 directBlockGroupIndex = 0);
        ui32 GetErasesCount(ui64 tabletId, ui8 directBlockGroupIndex = 0);
        std::optional<TFastErase> Erase(ui64 tabletId, ui32 generation, std::vector<ui64>& lsns, TPersistentBufferSpaceAllocator& allocator, ui8 directBlockGroupIndex = 0);
        bool AddErase(const TPersistentBufferHeader* header, ui32 chunkIdx, ui32 sectorIdx);
        void RestoreErases(std::map<TPersistentBufferId, TPersistentBuffer> &persistentBuffers, TPersistentBufferSpaceAllocator& allocator);

    private:
        enum class ENewBarrierSlot {
            None,
            Hole,
            FreeTail,
            NewHeader,
        };

        // Lists a free slot for new registrations, unless its header is at or above BarriersLimit.
        void AddBarrierHole(TBarrierLocation location);

        // The slot a new key takes: a hole, the free tail of the last header or a new header, always in a
        // header whose index is below BarriersLimit. CanMoveBarrier and MoveBarrier share it, so a new key
        // is placed exactly where CanMoveBarrier found room.
        ENewBarrierSlot FindNewBarrierSlot() const;

        // Puts a header found on disk into the table unless the table has a newer copy of it. Entries
        // below it that have no header yet are created empty, without a sector.
        void PlaceBarrier(const TEraseBarrier& barrier);
        // Places the headers of UncheckedBarriersBeyondBound that pass the rule of MaxHeadersWithoutChecksum
        // and skips the others.
        void PlaceUncheckedBarriersBeyondBound();
    };
}
