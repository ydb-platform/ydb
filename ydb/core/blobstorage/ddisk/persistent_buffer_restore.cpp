#include "persistent_buffer_restore.h"

#include <library/cpp/containers/absl/flat_hash_map.h>
#include <library/cpp/containers/absl/flat_hash_set.h>

#include <algorithm>
#include <functional>
#include <span>

namespace NKikimr::NDDisk {

    namespace {

        struct THeader {
            ui64 Sequence;
            ui32 Begin;
            ui32 End;
        };

        struct TSectorUsage {
            // The greatest sequence of the headers that use the sector.
            ui64 Sequence = 0;
            // Candidate range of the header stored in this sector, empty for data sectors.
            ui32 HeaderBegin = 0;
            ui32 HeaderEnd = 0;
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

        // If an older header remains in a data sector of a newer batch, that batch was torn.
        // A sibling's data may still belong to the older write even if its checksum matches.
        // Check for this overlap before replay supersedes the older header.
        std::vector<bool> FindLiveCandidates(
            const TPersistentBufferRestoreCandidates& candidates,
            const std::vector<THeader>& headers,
            TSectorUsageMap& sectors)
        {
            std::vector<bool> live(candidates.size());
            for (const auto& header : headers) {
                absl::flat_hash_set<TPersistentBufferLocation> reused;
                for (ui32 i = header.Begin; i < header.End; ++i) {
                    for (const auto& sector : DataSectors(candidates[i])) {
                        const auto& usage = sectors[sector];
                        for (ui32 j = usage.HeaderBegin; j < usage.HeaderEnd; ++j) {
                            for (const auto& reusedSector : DataSectors(candidates[j])) {
                                reused.insert(Location(reusedSector));
                            }
                        }
                    }
                }
                for (ui32 i = header.Begin; i < header.End; ++i) {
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

    // A write can only take a free key and free sectors. Even a torn, erased or superseded
    // write therefore rules out every older record with that key or any of those sectors.
    std::vector<bool> SelectRestoredPersistentBufferRecords(
        const TPersistentBufferRestoreCandidates& candidates)
    {
        Y_ABORT_UNLESS(candidates.size() < Max<ui32>());
        TSectorUsageMap sectors;
        std::vector<THeader> headers;
        for (ui32 begin = 0, end; begin < candidates.size(); begin = end) {
            const auto& sector = candidates[begin].Record.Sectors[0];
            end = begin + 1;
            while (end < candidates.size() && Location(candidates[end].Record.Sectors[0]) == Location(sector)) {
                ++end;
            }
            sectors[sector] = {.HeaderBegin = begin, .HeaderEnd = end};
            headers.push_back({candidates[begin].Sequence, begin, end});
        }
        auto live = FindLiveCandidates(candidates, headers, sectors);
        std::ranges::sort(headers, std::greater{}, &THeader::Sequence);

        // Store indices to avoid copying millions of record IDs into the set.
        const auto hash = [&](ui32 i) {
            return absl::Hash<TPersistentBufferRecordId>()(candidates[i].Id);
        };
        const auto equal = [&](ui32 x, ui32 y) {
            return candidates[x].Id == candidates[y].Id;
        };
        absl::flat_hash_set<ui32, decltype(hash), decltype(equal)> seenKeys(candidates.size(), hash, equal);

        for (const auto& header : headers) {
            for (ui32 i = header.Begin; i < header.End; ++i) {
                bool superseded = !seenKeys.insert(i).second;
                for (const auto& sector : candidates[i].Record.Sectors) {
                    auto& sequence = sectors[sector].Sequence;
                    // Siblings share a header sector and sequence.
                    superseded |= sequence > header.Sequence;
                    sequence = Max(sequence, header.Sequence);
                }
                if (superseded) {
                    live[i] = false;
                }
            }
        }
        return live;
    }

} // NKikimr::NDDisk
