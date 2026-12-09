#include "ddisk.h"
#include "persistent_buffer_barriers_manager.h"


#define YDB_LOG_THIS_FILE_COMPONENT BS_DDISK

namespace NKikimr::NDDisk {

    // Returns a new sorted vector containing all unique elements from sorted a and sorted b.
    static std::vector<ui64> MergeUnique(const std::vector<ui64>& a, const std::vector<ui64>& b) {
        std::vector<ui64> result;
        result.reserve(a.size() + b.size());
        auto ai = a.begin(), ae = a.end();
        auto bi = b.begin(), be = b.end();
        while (ai != ae && bi != be) {
            if (*ai < *bi) {
                if (result.empty() || result.back() != *ai) {
                    result.push_back(*ai);
                }
                ++ai;
            } else if (*bi < *ai) {
                if (result.empty() || result.back() != *bi) {
                    result.push_back(*bi);
                }
                ++bi;
            } else {
                if (result.empty() || result.back() != *ai) {
                    result.push_back(*ai);
                }
                ++ai;
                ++bi;
            }
        }
        for (; ai != ae; ++ai) {
            if (result.empty() || result.back() != *ai) {
                result.push_back(*ai);
            }
        }
        for (; bi != be; ++bi) {
            if (result.empty() || result.back() != *bi) {
                result.push_back(*bi);
            }
        }
        return result;
    }

    // Uncompact stops at a zero raw LSN / zero LEB128 delta, so unused CompactLsns
    // bytes have to be zeros rather than leftover / uninitialized padding.
    static void ZeroCompactLsnsTail(TPersistentBufferFastErases& header, size_t used) {
        if (used < TPersistentBufferFastErases::ErasesBufferSize) {
            memset(header.CompactLsns + used, 0, TPersistentBufferFastErases::ErasesBufferSize - used);
        }
    }

    void TPersistentBufferBarriersManager::Initialize(ui64 uniqueId, ui32 nodeId, ui32 pdiskId, ui32 slotId, ui32 barriersLimit) {
        PersistentBufferUniqueId = uniqueId;
        NodeId = nodeId;
        PDiskId = pdiskId;
        SlotId = slotId;
        BarriersLimit = barriersLimit;
    }

    TEraseBarrier TPersistentBufferBarriersManager::MakeEmptyBarrierEntry(ui32 barrierIdx) const {
        TEraseBarrier entry{Max<ui32>(), Max<ui32>(), {}};
        memset(&entry.Header, 0, sizeof(TPersistentBufferBarriers));
        memcpy(entry.Header.Header.Signature, TPersistentBufferHeader::PersistentBufferHeaderSignature, 16);
        entry.Header.Header.Flags = TPersistentBufferHeader::IS_BARRIER;
        entry.Header.Header.RecordLsn = 0;
        entry.Header.Header.PersistentBufferUniqueId = PersistentBufferUniqueId;
        entry.Header.Header.NodeId = NodeId;
        entry.Header.Header.PDiskId = PDiskId;
        entry.Header.Header.SlotId = SlotId;
        entry.Header.Header.RecordIdx = barrierIdx;
        entry.Header.Header.Version = 0;
        return entry;
    }

    bool TPersistentBufferBarriersManager::HasBarrier(ui64 tabletId, ui8 directBlockGroupIndex) const {
        return PersistentBufferBarriersLocation.contains({tabletId, directBlockGroupIndex});
    }

    TPersistentBufferBarrierRecord TPersistentBufferBarriersManager::GetBarrier(ui64 tabletId, ui8 directBlockGroupIndex) const {
        const TTabletKey key{tabletId, directBlockGroupIndex};
        auto it = PersistentBufferBarriersLocation.find(key);
        if (it == PersistentBufferBarriersLocation.end()) {
            return {tabletId, 0, 0, directBlockGroupIndex};
        }
        const auto barrierIdx = it->second.BarrierIdx;
        const auto hpos = it->second.Position;
        Y_ABORT_UNLESS(barrierIdx < PersistentBufferBarriers.size());
        Y_ABORT_UNLESS(hpos < TPersistentBufferBarriers::MaxBarriersPerHeader);
        return PersistentBufferBarriers[barrierIdx].Header.Barriers[hpos];
    }

    void TPersistentBufferBarriersManager::AddBarrierHole(TBarrierLocation location) {
        // A new registration can not take a slot in a header at or above BarriersLimit, so such a hole is
        // not listed. Every restore rebuilds the list under the limit of that start.
        if (location.BarrierIdx < BarriersLimit) {
            PersistentBufferBarrierHoles.push_back(location);
        }
    }

    TPersistentBufferBarriersManager::ENewBarrierSlot TPersistentBufferBarriersManager::FindNewBarrierSlot() const {
        if (!PersistentBufferBarrierHoles.empty()) {
            return ENewBarrierSlot::Hole;
        }
        // FreeBarrierPosition only refers to a slot of an existing last header; an empty table or a full
        // last header needs a new header.
        if (PersistentBufferBarriers.empty() || FreeBarrierPosition >= TPersistentBufferBarriers::MaxBarriersPerHeader) {
            if (PersistentBufferBarriers.size() < BarriersLimit) {
                return ENewBarrierSlot::NewHeader;
            }
        } else if (PersistentBufferBarriers.size() - 1 < BarriersLimit) {
            return ENewBarrierSlot::FreeTail;
        }
        return ENewBarrierSlot::None;
    }

    bool TPersistentBufferBarriersManager::CanMoveBarrier(ui64 tabletId, ui8 directBlockGroupIndex) {
        // A key that has a barrier moves it within its own slot; the limit only gates new registrations.
        return HasBarrier(tabletId, directBlockGroupIndex) || FindNewBarrierSlot() != ENewBarrierSlot::None;
    }

    std::map<std::pair<ui64, ui8>, ui64> TPersistentBufferBarriersManager::GetBarriers() const {
        std::map<std::pair<ui64, ui8>, ui64> res;
        for (auto& b : PersistentBufferBarriers) {
            for (auto& h : b.Header.Barriers) {
                if (h.TabletId != 0) {
                    const std::pair<ui64, ui8> key{h.TabletId, h.DirectBlockGroupIndex};
                    res[key] = Max(res[key], h.Lsn);
                }
            }
        }
        return res;
    }

    std::tuple<ui32, ui32, TEraseBarrier&> TPersistentBufferBarriersManager::MoveBarrier(ui64 tabletId, ui32 generation, ui64 lsn, const TPersistentBufferSectorInfo& newSector, ui8 directBlockGroupIndex) {
        const TTabletKey key{tabletId, directBlockGroupIndex};
        auto it = PersistentBufferBarriersLocation.find(key);
        ui32 barrierIdx = 0;
        ui32 pos = 0;
        if (it == PersistentBufferBarriersLocation.end()) {
            const ENewBarrierSlot slot = FindNewBarrierSlot();
            // Callers check CanMoveBarrier first, which approves a new key only when such a slot exists.
            Y_ABORT_UNLESS(slot != ENewBarrierSlot::None, "no slot for a new barrier below BarriersLimit");
            if (slot == ENewBarrierSlot::Hole) {
                barrierIdx = PersistentBufferBarrierHoles.back().BarrierIdx;
                pos = PersistentBufferBarrierHoles.back().Position;
                PersistentBufferBarrierHoles.pop_back();
            } else {
                if (slot == ENewBarrierSlot::NewHeader) {
                    FreeBarrierPosition = 0;
                    PersistentBufferBarriers.push_back(MakeEmptyBarrierEntry(PersistentBufferBarriers.size()));
                }
                barrierIdx = PersistentBufferBarriers.size() - 1;
                pos = FreeBarrierPosition;
                FreeBarrierPosition++;
            }
            PersistentBufferBarriersLocation[key] = {barrierIdx, pos};
        } else {
            barrierIdx = it->second.BarrierIdx;
            pos = it->second.Position;
        }
        auto& barrier = PersistentBufferBarriers[barrierIdx];

        ui32 oldChunkIdx = barrier.ChunkIdx;
        ui32 oldSectorIdx = barrier.SectorIdx;

        barrier.ChunkIdx = newSector.ChunkIdx;
        barrier.SectorIdx = newSector.SectorIdx;

        if (barrier.Header.Barriers[pos].TabletId && (barrier.Header.Barriers[pos].Generation > generation
            || (barrier.Header.Barriers[pos].Generation == generation && barrier.Header.Barriers[pos].Lsn >= lsn))) {
            YDB_LOG_ERROR("TPersistentBufferBarriersManager::MoveBarrier tablet new barrier lsn is not bigger than previous",
                {"marker", "BSDD29"},
                {"tabletId", tabletId},
                {"directBlockGroupIndex", directBlockGroupIndex},
                {"lsn", lsn},
                {"prevLsn", barrier.Header.Barriers[pos].Lsn});
        }
        barrier.Header.Barriers[pos] = {tabletId, generation, lsn, directBlockGroupIndex};
        barrier.Header.Header.RecordLsn++;

        auto erasesIt = Erases.find(key);
        if (erasesIt != Erases.end()) {
            if (erasesIt->second.Generation < generation) {
                erasesIt->second.Lsns.clear();
                erasesIt->second.Generation = generation;
            } else {
                auto it = std::upper_bound(erasesIt->second.Lsns.begin(), erasesIt->second.Lsns.end(), lsn);
                erasesIt->second.Lsns = std::vector<ui64>(it, erasesIt->second.Lsns.end());
            }
        }
        return {oldChunkIdx, oldSectorIdx, barrier};
    }

    std::tuple<ui32, ui32, TEraseBarrier&> TPersistentBufferBarriersManager::RemoveBarrier(
            ui64 tabletId, const TPersistentBufferSectorInfo& newSector, ui8 directBlockGroupIndex) {
        const auto it = PersistentBufferBarriersLocation.find({tabletId, directBlockGroupIndex});
        Y_ABORT_UNLESS(it != PersistentBufferBarriersLocation.end());
        const auto location = it->second;
        auto& barrier = PersistentBufferBarriers[location.BarrierIdx];
        const ui32 oldChunkIdx = barrier.ChunkIdx;
        const ui32 oldSectorIdx = barrier.SectorIdx;
        barrier.ChunkIdx = newSector.ChunkIdx;
        barrier.SectorIdx = newSector.SectorIdx;
        barrier.Header.Barriers[location.Position] = {};
        ++barrier.Header.Header.RecordLsn;
        AddBarrierHole(location);
        PersistentBufferBarriersLocation.erase(it);
        return {oldChunkIdx, oldSectorIdx, barrier};
    }

    void TPersistentBufferBarriersManager::RestoreBarriers(std::map<TPersistentBufferId, TPersistentBuffer> &persistentBuffers, TPersistentBufferSpaceAllocator& allocator) {
        PlaceUncheckedBarriersBeyondBound();
        for (ui32 pos = 0; pos < PersistentBufferBarriers.size(); pos++) {
            auto& b = PersistentBufferBarriers[pos];
            // An empty entry below an accepted RecordIdx has no header on disk yet, so it has no sector to
            // mark. Its slots are all free and are listed below; a new registration writes the header (and
            // gives it a sector) on first use.
            if (b.ChunkIdx != Max<ui32>()) {
                const TPersistentBufferSectorInfo barrierSector{.ChunkIdx = b.ChunkIdx, .SectorIdx = b.SectorIdx};
                allocator.MarkOccupied(std::span<const TPersistentBufferSectorInfo>(&barrierSector, 1));
            }
            ui32 endPosition = TPersistentBufferBarriers::MaxBarriersPerHeader;
            // The free tail of the last header is handed out through FreeBarrierPosition, so its scan stops
            // after the last registration. In any other header every free slot is a hole.
            if (pos + 1 == PersistentBufferBarriers.size()) {
                while (endPosition && !b.Header.Barriers[endPosition - 1].TabletId) {
                    --endPosition;
                }
            }
            for (FreeBarrierPosition = 0; FreeBarrierPosition < endPosition; FreeBarrierPosition++) {
                auto& barrier = b.Header.Barriers[FreeBarrierPosition];
                if (!barrier.TabletId) {
                    AddBarrierHole({pos, FreeBarrierPosition});
                    continue;
                }
                const TTabletKey key{barrier.TabletId, barrier.DirectBlockGroupIndex};
                // Persistent buffers for this (tabletId, directBlockGroupIndex) can be scattered
                // across the map (ordering is TabletId, then Generation, then
                // DirectBlockGroupIndex), so we scan every entry with a matching TabletId and
                // filter by DirectBlockGroupIndex rather than relying on a contiguous range.
                for (auto it = persistentBuffers.lower_bound({barrier.TabletId, 0});
                        it != persistentBuffers.end() && it->first.TabletId == barrier.TabletId; ) {
                    if (it->first.DirectBlockGroupIndex != barrier.DirectBlockGroupIndex) {
                        ++it;
                        continue;
                    }
                    if (it->first.Generation < barrier.Generation) {
                        it = persistentBuffers.erase(it);
                        continue;
                    }
                    TPersistentBuffer& buffer = it->second;
                    auto recordIt = buffer.Records.begin();
                    while (it->first.Generation == barrier.Generation
                            && recordIt != buffer.Records.end() && recordIt->first <= barrier.Lsn) {
                        auto eraseIt = recordIt++;
                        buffer.Records.erase(eraseIt);
                    }
                    if (buffer.Records.empty()) {
                        it = persistentBuffers.erase(it);
                    } else {
                        ++it;
                    }
                }
                // Barriers are durable state even when this namespace has no live records.
                auto locationIt = PersistentBufferBarriersLocation.find(key);
                if (locationIt == PersistentBufferBarriersLocation.end()) {
                    PersistentBufferBarriersLocation[key] = {pos, FreeBarrierPosition};
                } else {
                    auto oldBarrierLocation = PersistentBufferBarriersLocation[key];
                    auto oldBarrier = PersistentBufferBarriers[oldBarrierLocation.BarrierIdx].Header.Barriers[oldBarrierLocation.Position];
                    YDB_LOG_DEBUG("TPersistentBufferBarriersManager::RestoreBarriers duplicated barrier erase record found, bigger lsn used",
                        {"marker", "BSDD38"},
                        {"tabletId", barrier.TabletId},
                        {"directBlockGroupIndex", barrier.DirectBlockGroupIndex},
                        {"barrierGeneration", barrier.Generation},
                        {"oldBarrierGeneration", oldBarrier.Generation},
                        {"barrierLsn", barrier.Lsn},
                        {"oldBarrier.Lsn", oldBarrier.Lsn});
                    if (barrier.Generation > oldBarrier.Generation
                        || (barrier.Generation == oldBarrier.Generation && barrier.Lsn > oldBarrier.Lsn)) {
                        AddBarrierHole(locationIt->second);
                        locationIt->second = {pos, FreeBarrierPosition};
                    } else {
                        AddBarrierHole({pos, FreeBarrierPosition});
                    }
                }
            }
        }
    }

    bool TPersistentBufferBarriersManager::AddBarrier(const TPersistentBufferHeader* header, ui32 chunkIdx, ui32 sectorIdx) {
        if ((header->Flags & TPersistentBufferHeader::IS_BARRIER) == 0) {
            return false;
        }
        // Every barrier header that was written has a nonzero RecordLsn (it is incremented before the
        // write); a zero one cannot replace anything and must not grow the table, so that the table never
        // ends in an empty entry: the last entry is the header whose free tail FreeBarrierPosition hands out.
        // Such a header does not count as a header on disk for the rule of MaxHeadersWithoutChecksum either.
        if (header->RecordLsn == 0) {
            YDB_LOG_ERROR("TPersistentBufferBarriersManager::AddBarrier barrier header with zero RecordLsn is skipped",
                {"marker", "BSDD48"},
                {"recordIdx", header->RecordIdx},
                {"chunkIdx", chunkIdx},
                {"sectorIdx", sectorIdx});
            return true;
        }
        TPersistentBufferBarriers* barriersHeader = (TPersistentBufferBarriers*)header;
        const ui32 idx = header->RecordIdx;
        // RecordIdx is read from disk and, in a header without a checksum, is not verified by anything
        // else, so such a header is accepted only under the rule of MaxHeadersWithoutChecksum (see the
        // constant), which bounds the empty entries a damaged RecordIdx can create. Below the bound the
        // rule always holds and the header is placed at once. At or above it the rule depends on the
        // headers at lower indexes, which restore may find later, so the newest copy is kept until
        // RestoreBarriers decides. A header without CHECKSUMS_DISABLED had its checksum verified by the
        // caller and is trusted.
        if ((header->Flags & TPersistentBufferHeader::CHECKSUMS_DISABLED)
                && idx >= TPersistentBufferBarriers::MaxHeadersWithoutChecksum) {
            auto [it, inserted] = UncheckedBarriersBeyondBound.try_emplace(idx, TEraseBarrier{chunkIdx, sectorIdx, *barriersHeader});
            if (!inserted && it->second.Header.Header.RecordLsn < header->RecordLsn) {
                it->second = {chunkIdx, sectorIdx, *barriersHeader};
            }
            return true;
        }
        PlaceBarrier({chunkIdx, sectorIdx, *barriersHeader});
        return true;
    }

    void TPersistentBufferBarriersManager::PlaceBarrier(const TEraseBarrier& barrier) {
        const ui32 idx = barrier.Header.Header.RecordIdx;
        // Slots below idx that have no header on disk yet stay empty entries without a sector, so
        // they are neither marked occupied nor written with a bogus header later.
        while (PersistentBufferBarriers.size() <= idx) {
            PersistentBufferBarriers.push_back(MakeEmptyBarrierEntry(PersistentBufferBarriers.size()));
        }

        if (PersistentBufferBarriers[idx].Header.Header.RecordLsn < barrier.Header.Header.RecordLsn) {
            PersistentBufferBarriers[idx] = barrier;
        }
    }

    void TPersistentBufferBarriersManager::PlaceUncheckedBarriersBeyondBound() {
        // The indexes that have a barrier header on disk, computed before any header is placed, so that
        // placing one header does not change the count for the next.
        std::vector<ui32> present;
        present.reserve(PersistentBufferBarriers.size() + UncheckedBarriersBeyondBound.size());
        // The entry at position idx holds the header with RecordIdx idx.
        for (ui32 idx = 0; idx < PersistentBufferBarriers.size(); ++idx) {
            if (PersistentBufferBarriers[idx].ChunkIdx != Max<ui32>()) {
                present.push_back(idx);
            }
        }
        for (const auto& entry : UncheckedBarriersBeyondBound) {
            present.push_back(entry.first);
        }
        std::sort(present.begin(), present.end());
        present.erase(std::unique(present.begin(), present.end()), present.end());

        for (const auto& entry : UncheckedBarriersBeyondBound) {
            const ui32 idx = entry.first;
            const TEraseBarrier& barrier = entry.second;
            const ui64 presentBelow = ui64(std::lower_bound(present.begin(), present.end(), idx) - present.begin());
            const ui64 missingBelow = ui64(idx) - presentBelow;
            if (missingBelow < TPersistentBufferBarriers::MaxHeadersWithoutChecksum) {
                PlaceBarrier(barrier);
            } else {
                YDB_LOG_ERROR("TPersistentBufferBarriersManager::RestoreBarriers barrier header with invalid RecordIdx is skipped",
                    {"marker", "BSDD46"},
                    {"recordIdx", idx},
                    {"missingBelow", missingBelow},
                    {"maxHeadersWithoutChecksum", TPersistentBufferBarriers::MaxHeadersWithoutChecksum},
                    {"chunkIdx", barrier.ChunkIdx},
                    {"sectorIdx", barrier.SectorIdx});
            }
        }
        UncheckedBarriersBeyondBound.clear();
    }

    bool TPersistentBufferBarriersManager::Compact(std::vector<ui64>& oldLsns, std::vector<ui64>& newLsns, TPersistentBufferFastErases& header) {
        ui32 resPos = 0;
        ui32 cnt = oldLsns.size() + newLsns.size();
        if (cnt == 0 || cnt > TPersistentBufferFastErases::ErasesBufferLsnCount) {
            return false;
        }
        std::sort(newLsns.begin(), newLsns.end());

        if (cnt * sizeof(oldLsns[0]) <= TPersistentBufferFastErases::ErasesBufferSize) {
            oldLsns = MergeUnique(oldLsns, newLsns);
            const size_t used = oldLsns.size() * sizeof(oldLsns[0]);
            memcpy(header.CompactLsns, oldLsns.data(), used);
            ZeroCompactLsnsTail(header, used);
            return true;
        }

        std::vector<ui64> lsns = MergeUnique(oldLsns, newLsns);

        auto it = lsns.begin();
        ui64 first = *it;

        memcpy(header.CompactLsns, &first, sizeof(first));
        resPos += sizeof(lsns[0]);
        ui64 prev = first;
        ++it;
        for (; it != lsns.end(); ++it) {
            ui64 delta = *it - prev;
            if (delta == 0) {
                continue;
            }
            prev = *it;
            // Encode delta as variable-length (LEB128-style)
            while (delta >= 0x80) {
                if (resPos >= TPersistentBufferFastErases::ErasesBufferSize) {
                    return false;
                }
                header.CompactLsns[resPos++] = static_cast<char>((delta & 0x7F) | 0x80);
                delta >>= 7;
            }
            if (resPos >= TPersistentBufferFastErases::ErasesBufferSize) {
                return false;
            }
            header.CompactLsns[resPos++] = static_cast<char>(delta & 0x7F);
        }
        oldLsns = std::move(lsns);
        header.Header.Flags |= TPersistentBufferHeader::IS_ERASE_COMPACT;
        ZeroCompactLsnsTail(header, resPos);
        return true;
    }

    std::optional<std::vector<ui64>> TPersistentBufferBarriersManager::Uncompact(const ui8* data, bool isCompact,
        bool zeroTailRequired)
    {
        std::vector<ui64> res;
        constexpr size_t lsnSize = sizeof(ui64);
        // Returns the list that ends at `end` unless a zero tail is required and the bytes after it are not zero.
        const auto finish = [&](size_t end) -> std::optional<std::vector<ui64>> {
            if (zeroTailRequired) {
                for (size_t pos = end; pos < TPersistentBufferFastErases::ErasesBufferSize; ++pos) {
                    if (data[pos] != 0) {
                        return std::nullopt;
                    }
                }
            }
            return std::move(res);
        };
        ui64 first = 0;
        memcpy(&first, data, lsnSize);
        if (first == 0) {
            return finish(lsnSize);
        }
        res.push_back(first);

        if (!isCompact) {
            size_t pos = lsnSize;
            // ErasesBufferSize is not a multiple of 8; never memcpy a ui64 past the buffer.
            while (pos + lsnSize <= TPersistentBufferFastErases::ErasesBufferSize) {
                ui64 v = 0;
                memcpy(&v, data + pos, lsnSize);
                if (v == 0) {
                    return finish(pos + lsnSize);
                }
                res.push_back(v);
                pos += lsnSize;
            }
            return finish(pos);
        }
        ui64 prev = first;
        size_t pos = lsnSize;
        while (pos < TPersistentBufferFastErases::ErasesBufferSize) {
            // The deltas come from disk, so the encoding has to be validated: a delta that does not
            // fit in ui64, an unterminated delta or an LSN overflow means the record is corrupted.
            ui64 delta = 0;
            ui32 shift = 0;
            bool terminated = false;
            while (pos < TPersistentBufferFastErases::ErasesBufferSize) {
                const ui8 byte = static_cast<ui8>(data[pos++]);
                const ui64 payload = byte & 0x7F;
                if (shift >= 64 || (shift == 63 && payload > 1)) {
                    return std::nullopt;
                }
                delta |= payload << shift;
                shift += 7;
                if ((byte & 0x80) == 0) {
                    // Compact writes the shortest form, so only a single-byte delta may end in a byte
                    // without payload: the zero terminator. Otherwise a damaged last byte would read as
                    // the end of the list and silently truncate it.
                    if (payload == 0 && shift > 7) {
                        return std::nullopt;
                    }
                    terminated = true;
                    break;
                }
            }
            if (!terminated) {
                return std::nullopt;
            }
            if (delta == 0) {
                return finish(pos);
            }
            if (delta > Max<ui64>() - prev) {
                return std::nullopt;
            }
            prev += delta;
            res.push_back(prev);
        }

        return finish(pos);
    }

    std::optional<TFastErase> TPersistentBufferBarriersManager::Erase(ui64 tabletId, ui32 generation, std::vector<ui64>& lsns,
        TPersistentBufferSpaceAllocator& allocator, ui8 directBlockGroupIndex) {
        if (allocator.GetFreeSpace() < 2 || lsns.size() < 2) {
            return std::nullopt;
        }
        const TTabletKey key{tabletId, directBlockGroupIndex};
        auto& erase = Erases[key];

        if (erase.Generation < generation) {
            erase.Lsns.clear();
            erase.Generation = generation;
        }
        TPersistentBufferFastErases header;
        memset(&header, 0, sizeof(TPersistentBufferFastErases));
        if (!Compact(erase.Lsns, lsns, header)) {
            return std::nullopt;
        }
        header.Generation = generation;
        memcpy(header.Header.Signature, TPersistentBufferHeader::PersistentBufferHeaderSignature, 16);
        auto oldChunkIdx = erase.ChunkIdx;
        auto oldSectorIdx = erase.SectorIdx;
        auto space = allocator.Occupy(1);
        Y_ABORT_UNLESS(space.size() == 1);
        erase.ChunkIdx = space[0].ChunkIdx;
        erase.SectorIdx = space[0].SectorIdx;

        header.Header.Flags |= TPersistentBufferHeader::IS_ERASE;
        header.Header.RecordLsn = ++erase.HeaderLsn;
        header.Header.PersistentBufferUniqueId = PersistentBufferUniqueId;
        header.Header.NodeId = NodeId;
        header.Header.PDiskId = PDiskId;
        header.Header.SlotId = SlotId;
        header.TabletId = tabletId;
        header.DirectBlockGroupIndex = directBlockGroupIndex;
        header.Header.RecordIdx = 0;
        header.Header.Version = 0;
        header.Header.HeaderDataSize = sizeof(TPersistentBufferFastErases);

        return std::make_optional(TFastErase{oldChunkIdx, oldSectorIdx, erase.ChunkIdx, erase.SectorIdx, std::move(header)});
    }

    bool TPersistentBufferBarriersManager::AddErase(const TPersistentBufferHeader* header, ui32 chunkIdx, ui32 sectorIdx) {
        if ((header->Flags & TPersistentBufferHeader::IS_ERASE) == 0) {
            return false;
        }
        TPersistentBufferFastErases* erasesHeader = (TPersistentBufferFastErases*)header;
        auto tabletId = erasesHeader->TabletId;
        const TTabletKey key{tabletId, erasesHeader->DirectBlockGroupIndex};
        // A record older than the one already restored is dropped before its LSN list is decoded.
        if (const auto it = Erases.find(key); it != Erases.end() && it->second.HeaderLsn > header->RecordLsn) {
            YDB_LOG_DEBUG("TPersistentBufferBarriersManager::AddErase deprecated HeaderLsn found",
                {"marker", "BSDD30"},
                {"tabletId", tabletId},
                {"directBlockGroupIndex", erasesHeader->DirectBlockGroupIndex},
                {"headerLsn", it->second.HeaderLsn},
                {"recordLsn", header->RecordLsn});
            return false;
        }
        auto lsns = Uncompact(erasesHeader->CompactLsns, header->Flags & TPersistentBufferHeader::IS_ERASE_COMPACT,
            header->Flags & TPersistentBufferHeader::CHECKSUMS_DISABLED);
        if (!lsns) {
            YDB_LOG_ERROR("TPersistentBufferBarriersManager::AddErase malformed erase record is skipped",
                {"marker", "BSDD47"},
                {"tabletId", tabletId},
                {"directBlockGroupIndex", erasesHeader->DirectBlockGroupIndex},
                {"chunkIdx", chunkIdx},
                {"sectorIdx", sectorIdx});
            return false;
        }
        auto& erase = Erases[key];
        erase.ChunkIdx = chunkIdx;
        erase.SectorIdx = sectorIdx;
        erase.HeaderLsn = header->RecordLsn;
        erase.Generation = erasesHeader->Generation;
        erase.Lsns = std::move(*lsns);
        YDB_LOG_DEBUG("TPersistentBufferBarriersManager::AddErase",
            {"marker", "BSDD30"},
            {"tabletId", tabletId},
            {"directBlockGroupIndex", erasesHeader->DirectBlockGroupIndex},
            {"headerLsn", header->RecordLsn});
        return true;
    }

    void TPersistentBufferBarriersManager::RestoreErases(std::map<TPersistentBufferId, TPersistentBuffer> &persistentBuffers, TPersistentBufferSpaceAllocator& allocator) {
        for (auto it = Erases.begin(); it != Erases.end();) {
            auto& [key, erase] = *it;
            const auto tid = key.TabletId;
            const auto dbg = key.DirectBlockGroupIndex;

            const auto barrier = GetBarrier(tid, dbg);
            auto itErase = std::upper_bound(erase.Lsns.begin(), erase.Lsns.end(), barrier.Lsn);
            erase.Lsns = std::vector<ui64>(itErase, erase.Lsns.end());

            // Preserve the version and its on-disk sector even without live records.
            // Otherwise subsequent erases restart HeaderLsn, and an older header
            // still present on disk can win during the next recovery.
            const TPersistentBufferSectorInfo eraseSector{.ChunkIdx = erase.ChunkIdx, .SectorIdx = erase.SectorIdx};
            allocator.MarkOccupied(std::span<const TPersistentBufferSectorInfo>(&eraseSector, 1));

            auto pbIt = persistentBuffers.find({tid, erase.Generation, dbg});
            if (pbIt == persistentBuffers.end()) {
                ++it;
                continue;
            }

            TPersistentBuffer& buffer = pbIt->second;
            for (ui64 lsn : erase.Lsns) {
                YDB_LOG_DEBUG("TPersistentBufferBarriersManager::RestoreErases tablet erase record found",
                    {"marker", "BSDD30"},
                    {"tabletId", tid},
                    {"directBlockGroupIndex", dbg},
                    {"lsn", lsn});
                buffer.Records.erase(lsn);
            }
            if (buffer.Records.empty()) {
                auto eraseIt = pbIt++;
                persistentBuffers.erase(eraseIt);
            } else {
                ++pbIt;
            }
            ++it;
        }
    }

    ui32 TPersistentBufferBarriersManager::GetErasesCount(ui64 tabletId, ui8 directBlockGroupIndex) {
        const TTabletKey key{tabletId, directBlockGroupIndex};
        const auto& it = Erases.find(key);
        if (it == Erases.end()) {
            return 0;
        }
        return it->second.Lsns.size();
    }

    bool TPersistentBufferBarriersManager::CanFastErase(ui64 tabletId, ui32 generation, ui8 directBlockGroupIndex) {
        const auto barrier = GetBarrier(tabletId, directBlockGroupIndex);
        return barrier.Generation == generation;
    }

}
