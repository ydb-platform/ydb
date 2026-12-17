#include "persistent_buffer_restore.h"

#include <library/cpp/containers/absl/flat_hash_map.h>
#include <library/cpp/containers/absl/flat_hash_set.h>

#include <algorithm>
#include <numeric>
#include <span>

namespace NKikimr::NDDisk {

    namespace {

        using TCandidates = std::vector<TPersistentBufferRestoreCandidate>;

        constexpr ui32 NoCandidate = Max<ui32>();

        struct TSectorUsage {
            // The greatest sequence of the headers that use the sector.
            ui64 Sequence = 0;
            // The first candidate of the header that sits in the sector.
            ui32 Header = NoCandidate;
            // The kept candidate that has its data in the sector.
            ui32 Owner = NoCandidate;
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
        size_t HeaderEnd(const TCandidates& candidates, size_t begin) {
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
        std::vector<bool> FindLiveCandidates(const TCandidates& candidates, TSectorUsageMap& sectors) {
            std::vector<bool> live(candidates.size());
            for (size_t begin = 0, end; begin < candidates.size(); begin = end) {
                end = HeaderEnd(candidates, begin);
                absl::flat_hash_set<TPersistentBufferLocation> reused;
                for (size_t i = begin; i < end; ++i) {
                    for (const auto& sector : DataSectors(candidates[i])) {
                        const ui32 header = sectors[sector].Header;
                        if (header == NoCandidate) {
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

    } // anonymous

    // Restore replays the data headers as a log, newest write first. A write to a key reaches the disk only
    // while the key has no live record, and a sector is allocated to a new header only after its previous
    // owner freed it. So a header with a greater sequence supersedes every older header that shares its key
    // or any of its sectors, whether or not the newer header's data is intact: an intact older copy is either
    // a failed attempt, an erased record, or a record whose freed sectors were reused.
    //
    // Headers written without a sequence (before it was introduced, or by an older binary after a rollback)
    // carry 0, so the sequence does not tell their place in the log. They lose only to a kept candidate: one
    // that shares the key or a data sector. If that candidate has no greater sequence either, the choice
    // between the two is arbitrary.
    std::vector<EPersistentBufferRestoreVerdict> SelectRestoredPersistentBufferRecords(const TCandidates& candidates) {
        Y_ABORT_UNLESS(candidates.size() < NoCandidate);
        TSectorUsageMap sectors;
        for (size_t begin = 0; begin < candidates.size(); begin = HeaderEnd(candidates, begin)) {
            sectors[candidates[begin].Record.Sectors[0]].Header = begin;
        }
        const std::vector<bool> live = FindLiveCandidates(candidates, sectors);

        std::vector<ui32> order(candidates.size());
        std::iota(order.begin(), order.end(), 0);
        std::stable_sort(order.begin(), order.end(), [&](ui32 x, ui32 y) {
            if (candidates[x].Sequence != candidates[y].Sequence) {
                return candidates[x].Sequence > candidates[y].Sequence;
            }
            return live[x] && !live[y];
        });

        // Key -> whether a kept candidate claimed it.
        absl::flat_hash_map<TPersistentBufferRecordId, bool> claimedKeys;
        claimedKeys.reserve(candidates.size());

        std::vector<EPersistentBufferRestoreVerdict> verdicts(candidates.size(), EPersistentBufferRestoreVerdict::Drop);
        for (const ui32 i : order) {
            const auto& candidate = candidates[i];
            const bool legacy = candidate.Sequence == 0;
            bool superseded = false;
            bool conflict = false;
            for (const auto& sector : candidate.Record.Sectors) {
                auto& usage = sectors[sector];
                superseded |= !legacy && usage.Sequence > candidate.Sequence;
                usage.Sequence = Max(usage.Sequence, candidate.Sequence);
                if (usage.Owner != NoCandidate) {
                    const bool ownerNewer = candidates[usage.Owner].Sequence > candidate.Sequence;
                    superseded |= ownerNewer;
                    conflict |= !ownerNewer;
                }
            }
            const auto [keyIt, inserted] = claimedKeys.try_emplace(candidate.Id, false);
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
                sectors[sector].Owner = i;
            }
        }
        return verdicts;
    }

} // NKikimr::NDDisk
