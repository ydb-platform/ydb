#pragma once

#include <ydb/core/base/blobstorage_common.h>
#include <util/generic/maybe.h>

#include <algorithm>
#include <set>
#include <vector>

namespace NKikimr::NBsController {

    class TBackupPileConfigs {
        static constexpr size_t MaxInflight = 8;
        using TMembers = std::set<std::pair<ui64, TGroupId>>;

        TMembers Applied;
        TMembers Unapplied;
        size_t Reconfiguring = 0; // excludes initial provisioning
        size_t AwaitingConfig = 0; // includes group generation changes at the same revision

    public:
        struct TMemberState {
            ui64 Desired;
            TMaybe<ui64> Applied;
            bool AwaitingConfig;

            bool operator==(const TMemberState&) const = default;
        };

        void Add(TGroupId id, const TMemberState& state) {
            (state.Applied == state.Desired ? Applied : Unapplied).emplace(state.Desired, id);
            Reconfiguring += state.Applied && *state.Applied != state.Desired;
            AwaitingConfig += state.AwaitingConfig;
        }

        void Remove(TGroupId id, const TMemberState& state) {
            (state.Applied == state.Desired ? Applied : Unapplied).erase({state.Desired, id});
            Reconfiguring -= state.Applied && *state.Applied != state.Desired;
            AwaitingConfig -= state.AwaitingConfig;
        }

        bool Empty() const {
            return Applied.empty() && Unapplied.empty();
        }

        bool AllReady() const {
            return !AwaitingConfig;
        }

        bool HasUpdates(ui64 revision) const {
            return (!Unapplied.empty() && Unapplied.begin()->first < revision) ||
                (Reconfiguring < MaxInflight && !Applied.empty() && Applied.begin()->first < revision);
        }

        std::vector<TGroupId> Next(ui64 revision) const {
            std::vector<TGroupId> result;
            auto append = [&](const TMembers& members, size_t limit) {
                for (auto it = members.begin(); limit && it != members.end() && it->first < revision; ++it, --limit) {
                    result.push_back(it->second);
                }
            };
            // A new revision can repair existing attempts even when all rollout slots are occupied.
            append(Unapplied, MaxInflight);
            if (Reconfiguring < MaxInflight) {
                append(Applied, std::min(MaxInflight - result.size(), MaxInflight - Reconfiguring));
            }
            return result;
        }
    };

} // namespace NKikimr::NBsController
