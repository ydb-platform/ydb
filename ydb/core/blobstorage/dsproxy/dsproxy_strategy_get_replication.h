#pragma once

#include "dsproxy_blackboard.h"

#include <bit>

namespace NKikimr {

class TReplicationGetStrategy final : public IStrategy {
    const ui32 Target;

public:
    explicit TReplicationGetStrategy(ui32 target)
        : Target(target)
    {}

    EStrategyOutcome Process(TLogContext&, TBlobState& state, const TBlobStorageGroupInfo& info,
            TBlackboard&, TGroupDiskRequests& requests, const TAccelerationParams&) override {
        ui32 present = 0;
        for (ui32 i = 0; i < state.Parts.size(); ++i) {
            if (state.Parts[i].Data) {
                present |= 1u << i;
            }
        }

        const ui32 missing = state.NeededPartsMask & ~present;
        if (!missing) {
            return EStrategyOutcome::DONE;
        }
        const int required = info.Type.MinimalRestorablePartCount();
        if (std::popcount(present) >= required) {
            TStackVec<TRope, TypicalPartsInBlob> parts(state.Parts.size());
            for (ui32 i = 0; i < parts.size(); ++i) {
                if (present & (1u << i)) {
                    parts[i] = state.Parts[i].Data.Read(0, info.Type.PartSize(TLogoBlobID(state.Id, i + 1)));
                }
            }
            ErasureRestore(static_cast<TErasureType::ECrcMode>(state.Id.CrcMode()), info.Type,
                state.Id.BlobSize(), nullptr, parts, missing);
            for (ui32 i = 0; i < parts.size(); ++i) {
                if (missing & (1u << i)) {
                    state.Parts[i].Data.SetMonolith(std::move(parts[i]));
                }
            }
            return EStrategyOutcome::DONE;
        }

        // Find one untried source per part. On acceleration a slow request can still
        // succeed, but it does not count towards the restore threshold.
        TStackVec<TBlobState::TDisk*, TypicalPartsInBlob> sources(state.Parts.size(), nullptr);
        ui32 candidates = 0;
        ui32 main = 0;
        ui32 covered = present;
        bool inFlight = false;
        for (ui32 i = 0; i < state.Parts.size(); ++i) {
            const ui32 bit = 1u << i;
            if ((present & bit) || !info.Type.PartSize(TLogoBlobID(state.Id, i + 1))) {
                continue;
            }
            for (ui32 idx = 0; idx < state.Disks.size(); ++idx) {
                auto& disk = state.Disks[idx];
                const auto& part = disk.DiskParts[i];
                if (!part.Requested.IsEmpty()) {
                    inFlight = true;
                    if (!disk.IsSlow) {
                        covered |= bit;
                        break;
                    }
                } else if (!sources[i] && disk.OrderNumber != Target && info.Type.PartFits(i + 1, idx)
                        && part.Situation == TBlobState::ESituation::Unknown
                        && info.IsFailRealmReadable(info.GetVDiskId(disk.OrderNumber).FailRealm)) {
                    sources[i] = &disk;
                    candidates |= bit;
                    if (idx == i) {
                        main |= bit;
                    }
                }
            }
        }

        // Try exact copies first on main disks. Prefer other main parts for
        // reconstruction before probing handoffs that are normally empty.
        for (ui32 mask : {main & missing, main, candidates & missing, candidates}) {
            mask &= ~covered;
            while (mask && (missing & ~covered) && std::popcount(covered) < required) {
                const ui32 i = std::countr_zero(mask);
                auto& disk = *sources[i];
                const TLogoBlobID id(state.Id, i + 1);
                const ui32 size = info.Type.PartSize(id);
                requests.AddGet(disk.OrderNumber, id, 0, size);
                disk.DiskParts[i].Requested.Add(0, size);
                covered |= 1u << i;
                mask &= mask - 1;
                inFlight = true;
            }
        }

        // Exhaustion is local to this blob. Exact parts remain useful even below the restore threshold.
        return inFlight ? EStrategyOutcome::IN_PROGRESS : EStrategyOutcome::DONE;
    }
};

} // NKikimr
