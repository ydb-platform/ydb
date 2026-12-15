#include "persistent_buffer_restore.h"

#include <library/cpp/containers/absl/flat_hash_map.h>

#include <algorithm>

namespace NKikimr::NDDisk {

    namespace {

        // The greatest sequences of the headers that use a sector: of any header, and of a kept one.
        struct TSectorClaim {
            ui64 Sequence = 0;
            ui64 KeptSequence = 0;
        };

    } // anonymous

    // Restore replays the data headers as a log, newest write first. A write to a key reaches the disk only
    // while the key has no live record, and a sector is allocated to a new header only after its previous
    // owner freed it. So a header with a greater sequence supersedes every older header that shares its key
    // or any of its sectors, whether or not the newer header's data is intact: an intact older copy is either
    // a failed attempt, an erased record, or a record whose freed sectors were reused.
    //
    // Headers written without a sequence (before it was introduced, or by an older binary after a rollback)
    // carry 0, so their place in the log is unknown. They lose only to a kept candidate: one with a greater
    // sequence that shares the key or a sector, or one earlier in scan order with the same key. Sectors are
    // not checked among equal sequences (batch siblings and legacy headers).
    std::vector<bool> SelectRestoredPersistentBufferRecords(const std::vector<TPersistentBufferRestoreCandidate>& candidates) {
        std::vector<size_t> order(candidates.size());
        for (size_t i = 0; i < order.size(); ++i) {
            order[i] = i;
        }
        std::stable_sort(order.begin(), order.end(), [&](size_t x, size_t y) {
            const auto& cx = candidates[x];
            const auto& cy = candidates[y];
            if (cx.Sequence != cy.Sequence) {
                return cx.Sequence > cy.Sequence;
            }
            return cx.Valid && !cy.Valid;
        });

        // Dense per-chunk claims: restore of a full persistent buffer references millions of sectors.
        absl::flat_hash_map<ui32, std::vector<TSectorClaim>> claimedSectors;
        // Key -> whether a kept candidate claimed it.
        absl::flat_hash_map<TPersistentBufferRecordId, bool> claimedKeys;
        claimedKeys.reserve(candidates.size());

        std::vector<bool> kept(candidates.size());
        for (const size_t i : order) {
            const auto& candidate = candidates[i];
            const bool legacy = candidate.Sequence == 0;
            bool superseded = false;
            for (const auto& sector : candidate.Record.Sectors) {
                auto& claims = claimedSectors[sector.ChunkIdx];
                if (claims.size() <= sector.SectorIdx) {
                    claims.resize(sector.SectorIdx + 1);
                }
                const auto& claim = claims[sector.SectorIdx];
                if ((legacy ? claim.KeptSequence : claim.Sequence) > candidate.Sequence) {
                    superseded = true;
                }
            }
            const auto [keyIt, inserted] = claimedKeys.try_emplace(candidate.Id, false);
            if (!inserted && (keyIt->second || !legacy)) {
                superseded = true;
            }
            kept[i] = !superseded && candidate.Valid;
            keyIt->second = keyIt->second || kept[i];
            for (const auto& sector : candidate.Record.Sectors) {
                auto& claim = claimedSectors[sector.ChunkIdx][sector.SectorIdx];
                claim.Sequence = Max(claim.Sequence, candidate.Sequence);
                if (kept[i]) {
                    claim.KeptSequence = Max(claim.KeptSequence, candidate.Sequence);
                }
            }
        }
        return kept;
    }

} // NKikimr::NDDisk
