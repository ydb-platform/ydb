#include "persistent_buffer_restore.h"

#include <library/cpp/containers/absl/flat_hash_map.h>
#include <library/cpp/containers/absl/flat_hash_set.h>

#include <algorithm>
#include <span>
#include <tuple>

namespace NKikimr::NDDisk {

    namespace {

        constexpr ui32 NoHeader = Max<ui32>();

        struct TSectorUsage {
            // The greatest sequence of the headers that use the sector.
            ui64 Sequence = 0;
            // The first candidate of the header that sits in the sector.
            ui32 Header = NoHeader;
            // A kept candidate has its data in the sector.
            bool Owned = false;
        };

        // Dense per chunk: restore of a full persistent buffer references millions of sectors.
        class TSectorUsageMap {
        public:
            // The reference is valid until the next call.
            TSectorUsage& operator[](const TPersistentBufferSectorInfo& sector) {
                auto& chunk = Chunks[sector.ChunkIdx];
                if (chunk.size() <= sector.SectorIdx) {
                    chunk.resize(sector.SectorIdx + 1);
                }
                return chunk[sector.SectorIdx];
            }

        private:
            absl::flat_hash_map<ui32, std::vector<TSectorUsage>> Chunks;
        };

        TPersistentBufferLocation Location(const TPersistentBufferSectorInfo& sector) {
            return {.ChunkIdx = static_cast<ui32>(sector.ChunkIdx), .SectorIdx = static_cast<ui32>(sector.SectorIdx)};
        }

        std::span<const TPersistentBufferSectorInfo> DataSectors(const TPersistentBufferRestoreCandidate& candidate) {
            return std::span(candidate.Record.Sectors).subspan(1);
        }

        // The end of the range of candidates that share the header of the candidate at begin.
        size_t HeaderEnd(const TPersistentBufferRestoreCandidates& candidates, size_t begin) {
            const auto header = Location(candidates[begin].Record.Sectors[0]);
            size_t end = begin + 1;
            while (end < candidates.size() && Location(candidates[end].Record.Sectors[0]) == header) {
                ++end;
            }
            return end;
        }

        // If a data sector of header X now holds header Y, then either X is older than Y, or the write of X
        // did not complete and was never acknowledged. Y took its sectors after their previous owner freed
        // them, so a record of X that shares a data sector with Y is dead even if its data looks intact. This
        // is proven by the disk itself and holds whatever sequences the headers have.
        std::vector<bool> FindLiveCandidates(
            const TPersistentBufferRestoreCandidates& candidates,
            TSectorUsageMap& sectors)
        {
            std::vector<bool> live(candidates.size());
            for (size_t begin = 0, end; begin < candidates.size(); begin = end) {
                end = HeaderEnd(candidates, begin);
                absl::flat_hash_set<TPersistentBufferLocation> reused;
                for (size_t i = begin; i < end; ++i) {
                    for (const auto& sector : DataSectors(candidates[i])) {
                        const ui32 header = sectors[sector].Header;
                        if (header == NoHeader) {
                            continue;
                        }
                        for (size_t j = header, headerEnd = HeaderEnd(candidates, header); j < headerEnd; ++j) {
                            for (const auto& reusedSector : DataSectors(candidates[j])) {
                                reused.insert(Location(reusedSector));
                            }
                        }
                    }
                }
                for (size_t i = begin; i < end; ++i) {
                    const auto data = DataSectors(candidates[i]);
                    live[i] = candidates[i].Valid && (reused.empty()
                        || std::none_of(data.begin(), data.end(), [&](const auto& sector) {
                            return reused.contains(Location(sector));
                        }));
                }
            }
            return live;
        }

        // What the order of candidates depends on, kept apart from the candidates to sort millions of them.
        struct TOrderItem {
            ui64 Sequence;
            ui64 Lsn;
            ui32 Generation;
            ui32 Index;

            bool operator<(const TOrderItem& other) const {
                return std::tie(other.Sequence, other.Generation, other.Lsn, Index)
                    < std::tie(Sequence, Generation, Lsn, other.Index);
            }
        };

    } // anonymous

    // Restore replays the data headers as a log, newest write first. A write to a key reaches the disk only
    // while the key has no live record, and a sector is allocated to a new header only after its previous
    // owner freed it. So a header with a greater sequence supersedes every older header that shares its key
    // or any of its sectors, whether or not the newer header's data is intact: an intact older copy is either
    // a failed attempt, an erased record, or a record whose freed sectors were reused.
    //
    // Headers written without a sequence (before it was introduced, or by an older binary after a rollback)
    // carry 0, so the sequence does not tell their place in the log. They lose only to a kept candidate: one
    // that shares the key or a data sector. Losing a data sector is a conflict, because such a record may be
    // the live one. The choice is then a guess. A header with a sequence wins: it is newer after an upgrade,
    // but may be older if the other one was written during a rollback. Of two headers without a sequence, the
    // one with the greater (Generation, Lsn) wins, which says nothing about records of different tablets.
    std::vector<EPersistentBufferRestoreVerdict> SelectRestoredPersistentBufferRecords(
        const TPersistentBufferRestoreCandidates& candidates)
    {
        Y_ABORT_UNLESS(candidates.size() < NoHeader);
        TSectorUsageMap sectors;
        for (size_t begin = 0; begin < candidates.size(); begin = HeaderEnd(candidates, begin)) {
            sectors[candidates[begin].Record.Sectors[0]].Header = begin;
        }
        const std::vector<bool> live = FindLiveCandidates(candidates, sectors);

        std::vector<TOrderItem> order;
        order.reserve(candidates.size());
        for (ui32 i = 0; i < candidates.size(); ++i) {
            const auto& candidate = candidates[i];
            order.push_back({
                .Sequence = candidate.Sequence,
                .Lsn = candidate.Id.Lsn,
                .Generation = candidate.Id.Generation,
                .Index = i,
            });
        }
        std::sort(order.begin(), order.end());

        // Key, given by the index of a candidate that has it -> whether a kept candidate claimed it.
        const auto hash = [&](ui32 i) {
            return absl::Hash<TPersistentBufferRecordId>()(candidates[i].Id);
        };
        const auto equal = [&](ui32 x, ui32 y) {
            return candidates[x].Id == candidates[y].Id;
        };
        absl::flat_hash_map<ui32, bool, decltype(hash), decltype(equal)> claimedKeys(candidates.size(), hash, equal);

        std::vector<EPersistentBufferRestoreVerdict> verdicts(candidates.size(), EPersistentBufferRestoreVerdict::Drop);
        for (const auto& item : order) {
            const ui32 i = item.Index;
            const auto& candidate = candidates[i];
            const bool legacy = candidate.Sequence == 0;
            bool superseded = false;
            bool conflict = false;
            for (const auto& sector : candidate.Record.Sectors) {
                auto& usage = sectors[sector];
                superseded |= !legacy && usage.Sequence > candidate.Sequence;
                conflict |= usage.Owned;
                usage.Sequence = Max(usage.Sequence, candidate.Sequence);
            }
            const auto [keyIt, inserted] = claimedKeys.try_emplace(i, false);
            superseded |= !inserted && (keyIt->second || !legacy);
            if (!live[i] || superseded) {
                continue;
            }
            if (conflict) {
                verdicts[i] = EPersistentBufferRestoreVerdict::Conflict;
                continue;
            }
            verdicts[i] = EPersistentBufferRestoreVerdict::Keep;
            keyIt->second = true;
            for (const auto& sector : DataSectors(candidate)) {
                sectors[sector].Owned = true;
            }
        }
        return verdicts;
    }

} // NKikimr::NDDisk
