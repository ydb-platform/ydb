#pragma once

#include <util/generic/hash.h>
#include <util/system/types.h>

namespace NKikimr::NKqp {

// KQP observation time, not shard execution time. Only StatusPlanned opens
// the measurement window. Results may arrive before that notification.
class TCommitResultWait {
public:
    enum class ERole { Unknown, Primary, SyncIndex };
    static constexpr size_t MaxParticipants = 32;

    void Add(ui64 shard, ERole role) {
        if (Pending.size() >= MaxParticipants || !Pending.emplace(shard, role).second) {
            Invalid = true;
        }
    }

    void Planned(ui64 now) {
        if (!Started) {
            Started = true;
            Previous = now;
        }
    }

    void Result(ui64 shard, ui64 now) {
        const auto it = Pending.find(shard);
        if (it == Pending.end()) {
            Invalid = true;
            return;
        }
        Last = it->second;
        if (Started) {
            bool primary = false;
            bool index = false;
            bool unknown = false;
            for (const auto& entry : Pending) {
                primary |= entry.second == ERole::Primary;
                index |= entry.second == ERole::SyncIndex;
                unknown |= entry.second == ERole::Unknown;
            }
            const ui64 interval = now - Previous;
            if (unknown) {
                UnknownUs += interval;
            } else if (primary && index) {
                SharedUs += interval;
            } else if (index) {
                IndexOnlyUs += interval;
            } else {
                PrimaryOnlyUs += interval;
            }
            Previous = now;
        }
        Pending.erase(it);
    }

    bool Complete() const {
        return Started && !Invalid && Pending.empty();
    }

    const char* LastRole() const {
        if (Complete() && Last == ERole::Primary) {
            return "primary";
        }
        if (Complete() && Last == ERole::SyncIndex) {
            return "sync_index";
        }
        return "unknown";
    }

    ui64 PrimaryOnlyUs = 0;
    ui64 IndexOnlyUs = 0;
    ui64 SharedUs = 0;
    ui64 UnknownUs = 0;

private:
    THashMap<ui64, ERole> Pending;
    ERole Last = ERole::Unknown;
    ui64 Previous = 0;
    bool Started = false;
    bool Invalid = false;
};

} // namespace NKikimr::NKqp
