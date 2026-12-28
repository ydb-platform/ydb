#include <ydb/core/blobstorage/dsproxy/dsproxy_quorum_tracker.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_state.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_partlayout.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_quorum.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/string/builder.h>

#include <algorithm>
#include <bit>
#include <iterator>
#include <optional>
#include <set>
#include <tuple>
#include <utility>
#include <vector>

namespace NKikimr {
namespace {

using G = NKikimrBlobStorage::TGroupState;
using TState = EMirror3dcGroupState;
using TConfig = TMirror3dcGroupConfiguration;
using TInfo = TBlobStorageGroupInfo;
using TDisks = TInfo::TGroupVDisks;
using TMask = ui32;

// Only 3x3 mirror-3-dc, one VDisk per FailDomain. Slot identities stay
// fixed across generations even as physical realms change roles.
constexpr ui32 NumFailRealms = 3;
constexpr ui32 DomainsPerRealm = 3;
static_assert(std::tuple_size_v<TMirror3dcFailRealmStates> == NumFailRealms);

constexpr TMask Realm(ui32 index) {
    return ((1u << DomainsPerRealm) - 1) << (index * DomainsPerRealm);
}

constexpr TMask A = Realm(0);
constexpr TMask B = Realm(1);
constexpr TMask C = Realm(2);
constexpr TMask All = A | B | C;

TMask Included(const TConfig& config) {
    TMask mask = 0;
    for (ui32 i = 0; i < config.Realms.size(); ++i) {
        if (IsIncluded(config.Realms[i])) {
            mask |= Realm(i);
        }
    }
    return mask;
}

TMask SourcesForTransition(const TConfig& before, const TConfig& after) {
    return Included(before) & Included(after);
}

TConfig Configuration(TState state) {
    return {state, *GetMirror3dcRealmStates(state)};
}

TInfo Group(const TConfig& config, ui32 generation) {
    TInfo::TDynamicInfo dynamic(TGroupId::Zero(), generation);
    dynamic.Mirror3dcState = {config.State, config.Realms};
    return TInfo(TInfo::TTopology(TBlobStorageGroupType::ErasureMirror3dc, NumFailRealms, DomainsPerRealm, 1),
        std::move(dynamic), "");
}

// Source selection is independent of the current Read predicate. An
// incremental sync after a transition uses only surviving Included realms.
bool CanSync(const TInfo& current, TMask sources, TMask synced) {
    ui32 realms = 0;
    for (ui32 i = 0; i < NumFailRealms; ++i) {
        if (sources & Realm(i)) {
            realms |= 1u << i;
        }
    }
    const auto* top = &current.GetTopology();
    const bool expected = current.CheckQuorumForGroup(TDisks::CreateFromMask(top, sources & synced), TInfo::EQuorum::Read);
    const bool actual = current.CheckMetadataQuorumForGroup(TDisks::CreateFromMask(top, synced), realms);
    UNIT_ASSERT_VALUES_EQUAL_C(actual, expected, "source mask=" << sources << " synced=" << synced);
    return actual;
}

// A complete snapshot from an intact disk does not need the previous role mask.
// Only completed snapshots with applied tails count. Peer M is not an input.
bool CanRecoverIntact(const TConfig& config, const TInfo& current, TMask snapshots) {
    return CanSync(current, Included(config), snapshots);
}

bool CanRecoverWithReadWrite(const TInfo& current, TMask peers, TMask lostHull = 0) {
    const auto disks = TDisks::CreateFromMask(&current.GetTopology(), peers);
    return NQuorum::CheckMirror3dcSnapshotQuorum(current, disks, TDisks::CreateFromMask(&current.GetTopology(), lostHull));
}

// Compare with the previous rule: contain E and intersect every E.
// In a 3x3 group the subgroup spans every domain, so we can test the
// voters and their complement with the same layout predicate.
bool HasLayoutVotes(const TConfig& target, const TInfo& info, TMask votes) {
    const auto confirmed = TDisks::CreateFromMask(&info.GetTopology(), votes & Included(target));
    return TInfo::CanHideMirror3dcEnsuredLayout(target, confirmed)
        && !TInfo::CanHideMirror3dcEnsuredLayout(target, ~confirmed);
}

bool HasPromotionVotes(const TConfig& target, const TInfo& info, TMask votes) {
    UNIT_ASSERT(info.GetMirror3dcState().State == target.State && info.GetMirror3dcState().FailRealmStates == target.Realms);
    return info.CheckQuorumForConfiguredGroup(TDisks::CreateFromMask(&info.GetTopology(), votes));
}

TString Describe(const TConfig& config) {
    return TStringBuilder() << G::EState_Name(config.State) << " included=" << Included(config);
}

bool IsMetadataAck(const TInfo& info, TMask replies) {
    TGroupQuorumTracker tracker(&info);
    for (const auto& disk : info.GetVDisks()) {
        const auto id = info.GetVDiskId(disk.OrderNumber);
        const bool ok = replies & (1u << disk.OrderNumber);
        if (!info.IsWriteTargetRealm(id.FailRealm)) {
            if (ok) {
                return false;
            }
            tracker.ExcludeDisk(id);
        } else {
            tracker.ProcessReply(id, ok ? NKikimrProto::OK : NKikimrProto::ERROR);
        }
    }
    return tracker.CalculateStatus() == NKikimrProto::OK;
}

void CheckTransition(const TConfig& before, const TConfig& after) {
    const auto previous = Group(before, 10);
    const auto current = Group(after, 11);
    const TMask sources = SourcesForTransition(before, after);
    UNIT_ASSERT_VALUES_EQUAL(current.GetTopology().GetTotalFailRealmsNum(), NumFailRealms);
    UNIT_ASSERT_VALUES_EQUAL(current.GetTotalVDisksNum(), NumFailRealms * DomainsPerRealm);
    const TString trace = TStringBuilder() << Describe(before)
        << " -> " << Describe(after) << " sources=" << sources;
    UNIT_ASSERT_C(CanSync(current, sources, All), trace);
    UNIT_ASSERT_C(!CanSync(current, sources, All ^ sources), trace);

    // A Keep written during the last generation is available through SyncLog
    // on its ACK recipients. Older inherited Keeps may exist only in the Hull
    // of the disks which completed sync before the controller published 'after'.
    // For either set, its complement is the largest disjoint set of sync peers.
    // After any number of missed configurations the disk has no source
    // mask. A full snapshot quorum must intersect both the last generation's
    // ACKs and the voters carrying Keep from all earlier generations.
    // This is an induction over state changes: a fresh vote requires a
    // completed sync through the preceding boundary. A settings-only bump
    // creates no new voters and preserves both the carriers and Read predicate.
    auto checkCarriers = [&](TMask carriers, const char* kind) {
        const TMask missing = All ^ carriers;
        const TString context = TStringBuilder() << trace << " disjoint " << kind << "=" << carriers;
        UNIT_ASSERT_C(!CanSync(current, sources, missing), context << " adjacent");
        UNIT_ASSERT_C(!current.CheckQuorumForConfiguredGroup(TDisks::CreateFromMask(&current.GetTopology(), missing)),
            context << " ReadWrite");
        UNIT_ASSERT_C(!CanRecoverIntact(after, current, missing), context << " FullSync Read");
        UNIT_ASSERT_C(!CanRecoverWithReadWrite(current, missing), context << " FullSync ReadWrite");
        // The local slot can complete ReadWrite without providing its former Hull.
        // Even with every non-carrier present, coverage must still reject this set.
        for (TMask self = 1; self <= All; self <<= 1) {
            if ((carriers & self) && !IsExcluded(after.Realms[std::countr_zero(self) / DomainsPerRealm])) {
                UNIT_ASSERT_C(!CanRecoverWithReadWrite(current, missing | self, self), context << " lost self=" << self);
            }
        }
    };
    UNIT_ASSERT_C(CanRecoverIntact(after, current, All), trace);
    bool sawAck = false;
    bool sawPromotion = false;
    for (TMask mask = 0; mask <= All; ++mask) {
        // For 3x3 every domain belongs to the subgroup. Independently check
        // coverage using E on the available sources and their complement.
        const auto peers = TDisks::CreateFromMask(&current.GetTopology(), mask);
        const bool covers = TInfo::CanHideMirror3dcEnsuredLayout(after, peers)
            || !TInfo::CanHideMirror3dcEnsuredLayout(after, ~peers);
        UNIT_ASSERT_VALUES_EQUAL_C(CanRecoverWithReadWrite(current, mask),
            current.CheckQuorumForConfiguredGroup(peers) && covers, trace << " peers=" << mask);
        // Cross both voter rules with incremental and full-snapshot recovery.
        if (HasLayoutVotes(after, current, mask)) {
            checkCarriers(mask & Included(after), "layout votes");
        }
        if (HasPromotionVotes(after, current, mask)) {
            sawPromotion = true;
            checkCarriers(mask, "ReadWrite votes");
        }
        if (IsMetadataAck(previous, mask)) {
            sawAck = true;
            checkCarriers(mask, "ACK");
        }
    }
    UNIT_ASSERT_C(sawAck && sawPromotion, trace);
}

void CheckAllPlacements(TState from, TState to) {
    auto before = Configuration(from);
    std::sort(before.Realms.begin(), before.Realms.end());
    bool visited = false;
    do {
        auto after = Configuration(to);
        std::sort(after.Realms.begin(), after.Realms.end());
        do {
            if (IsAllowedMirror3dcGroupTransition(before, after)) {
                visited = true;
                CheckTransition(before, after);
            }
        } while (std::next_permutation(after.Realms.begin(), after.Realms.end()));
    } while (std::next_permutation(before.Realms.begin(), before.Realms.end()));
    UNIT_ASSERT_C(visited, G::EState_Name(from) << " -> " << G::EState_Name(to));
}

// An unfinished generation carries the mask of valid incremental sources.
// A zero mask requires full snapshots, including after a missed configuration.
struct TCheckpoint {
    TConfig Config;
    ui32 Generation;
    std::optional<TMask> PendingSources;
    // PrepareMetadataSync clears the incarnation binding on any placement change.
    // The local Hull may still be intact, even when DbBirthLsn records a past recovery.
    TMask UnboundSelf = 0;
    bool HasDbBirthLsn = false;
    bool RecoveryPending = false;
};

enum class EDiskChange {
    None,
    PeerMoved,
    IncarnationChanged, // GUID recovery found an intact local database.
    Replaced,
    Wiped,
};

TCheckpoint Seed(TState state) {
    const auto config = Configuration(state);
    return {config, 10, std::nullopt};
}

struct TProgress {
    ui32 Generation;
    TMask Applied; // Local data or a peer's SyncLog applied through GenerationStartLsn.
    TMask Snapshots; // Intact local Hull or FullSync from the same peer incarnation and generation.

    TMask Invalidated = 0; // Snapshot or tail belongs to an obsolete peer incarnation.
    TMask LegacySnapshots = 0; // No GenerationStartLsn, eligible only for the ReadWrite fallback here.

    TMask Completed() const {
        return Applied & Snapshots & ~Invalidated;
    }

    // Independent data oracle for a single Keep. Receiving a record through
    // sync updates Hull but does not make the receiver a SyncLog writer.
    bool SeesKeep(TMask writers, TMask hull) const {
        return (Applied & ~Invalidated & writers) || (Completed() & hull);
    }
};

class TGenerationModel {
    TCheckpoint Disk;
    bool SoftBarriersSuspended = true;

    void ApplyDiskChange(TMask self, EDiskChange change) {
        if (change == EDiskChange::None) {
            return;
        }
        UNIT_ASSERT(std::has_single_bit(self) && (self & All));
        UNIT_ASSERT(!Disk.UnboundSelf || Disk.UnboundSelf == self);
        Disk.PendingSources = 0u;
        Disk.UnboundSelf = self;
        if (change == EDiskChange::Replaced || change == EDiskChange::Wiped) {
            Disk.RecoveryPending = true;
            Disk.HasDbBirthLsn = false;
        }
    }

public:
    explicit TGenerationModel(const TCheckpoint& disk)
        : Disk(disk)
    {}

    const TCheckpoint& Save() const {
        return Disk;
    }

    bool Accept(const TConfig& next, ui32 generation, TMask self = 0, EDiskChange change = EDiskChange::None) {
        if (generation == Disk.Generation) {
            return next == Disk.Config && change == EDiskChange::None;
        }
        if (generation != Disk.Generation + 1 || !IsAllowedMirror3dcGroupTransition(Disk.Config, next)) {
            return false;
        }
        Disk.PendingSources = Disk.PendingSources ? 0u : SourcesForTransition(Disk.Config, next);
        Disk.Config = next;
        Disk.Generation = generation;
        ApplyDiskChange(self, change);
        SoftBarriersSuspended = true;
        return true;
    }

    void ReturnAfterGap(const TConfig& current, ui32 generation, TMask self, EDiskChange change = EDiskChange::None) {
        UNIT_ASSERT(generation > Disk.Generation + 1);
        UNIT_ASSERT(std::has_single_bit(self) && (self & All));
        Disk.Config = current;
        Disk.Generation = generation;
        Disk.PendingSources = 0u;
        ApplyDiskChange(self, change);
        SoftBarriersSuspended = true;
    }

    // RecoverLostData gathers its own committed FullSync quorum before publishing LocalFinal.
    // A later GenerationSync may see a different set of snapshots.
    bool FinishLostDataRecovery(ui32 generation, TMask committed) {
        if (!Disk.RecoveryPending || generation != Disk.Generation) {
            return false;
        }
        const auto info = Group(Disk.Config, generation);
        const auto peers = TDisks::CreateFromMask(&info.GetTopology(), committed & ~Disk.UnboundSelf);
        if (!info.CheckQuorumForConfiguredGroup(peers)) {
            return false;
        }
        Disk.RecoveryPending = false;
        Disk.HasDbBirthLsn = true;
        return true;
    }

    bool Sync(const TProgress& progress) {
        if (progress.Generation != Disk.Generation || Disk.RecoveryPending) {
            return false;
        }
        const auto info = Group(Disk.Config, Disk.Generation);
        const auto snapshots = progress.Completed() | (progress.LegacySnapshots & ~progress.Invalidated);
        bool synced;
        if (Disk.UnboundSelf) {
            // TryFinishGenerationSync adds self to Peers for ReadWrite, but only
            // counts it towards inherited coverage if DbBirthLsn is zero.
            const TMask lostHull = Disk.HasDbBirthLsn ? Disk.UnboundSelf : 0u;
            synced = CanRecoverWithReadWrite(info, snapshots | Disk.UnboundSelf, lostHull);
        } else {
            const auto sources = Disk.PendingSources.value_or(Included(Disk.Config));
            const bool incremental = sources && CanSync(info, sources, progress.Applied & ~progress.Invalidated);
            synced = incremental || CanRecoverIntact(Disk.Config, info, progress.Completed())
                || (!sources && CanRecoverWithReadWrite(info, snapshots));
        }
        if (!synced) {
            return false;
        }
        Disk.UnboundSelf = 0;
        Disk.PendingSources.reset();
        SoftBarriersSuspended = false;
        return true;
    }

    bool CanApplySoftBarrier() const {
        return !SoftBarriersSuspended;
    }

    // Only the metadata condition is being changed. Replication, durability
    // and eligibility are fresh external inputs, including during cancellation.
    bool Vote(ui32 generation, bool replicated, bool writable = true, bool durabilityReplicated = true) const {
        return generation == Disk.Generation && CanApplySoftBarrier() && replicated && writable && durabilityReplicated;
    }
};

// The expected thresholds are independent of CheckQuorumForGroup. Losing
// the returning realm no longer requires a special case for cancellation.
struct TScenario {
    TState From;
    TState Current;
    TState Target;
    int NeedA;
    bool Rejoin = false;
};

constexpr TScenario Scenarios[] = {
    {G::DC_SOLO_RECOVERY_INV1_PENDING, G::DC_SOLO_RECOVERY_INV1, G::DC_SOLO_INV1, 3},
    {G::DC_SOLO_RECOVERY_INV2_PENDING, G::DC_SOLO_RECOVERY_INV2, G::DC_SOLO_INV2, 2},
    {G::DC_FAILURE, G::DC_FAILURE_INV1, G::DC_SOLO_INV1, 3},
    {G::DC_RECOVERY_INV1, G::DC_FAILURE_INV1, G::DC_SOLO_INV1, 3},
    {G::DC_SOLO_RECOVERY_INV1, G::DC_FAILURE_INV1, G::DC_SOLO_INV1, 3, true},
    {G::DC_SOLO_RECOVERY_INV2, G::DC_FAILURE_INV1, G::DC_SOLO_INV1, 3, true},
    {G::DC_FAILURE_INV1, G::DC_FAILURE_INV2_PENDING, G::DC_SOLO_INV2_PENDING, 3},
    {G::DC_FAILURE_INV2_PENDING, G::DC_FAILURE_INV2, G::DC_SOLO_INV2, 2},
};

void CheckHistory(const TScenario& scenario, const TGenerationModel& live, bool inherited, const TString& trace) {
    const auto g = live.Save().Generation;
    const auto target = Configuration(scenario.Target);
    const auto next = Group(target, g + 1);
    const bool bIncluded = IsIncluded(live.Save().Config.Realms[1]);
    // B cannot certify itself with logs alone before inheritance. Complete
    // snapshots must also work across settings-only generation changes.
    for (bool restart : {false, true}) {
        if (!restart && !live.Save().PendingSources) {
            // Loss of peers does not revoke a completed sync in a running process.
            UNIT_ASSERT_C(live.Vote(g, true), trace);
            continue;
        }
        const auto base = restart ? TGenerationModel(live.Save()) : live;
        UNIT_ASSERT_C(!base.Vote(g, true), trace);
        for (TMask peers = 0; peers <= A; ++peers) {
            const bool enough = std::popcount(peers) >= scenario.NeedA;
            auto disk = base;
            UNIT_ASSERT_VALUES_EQUAL_C(disk.Sync({g, peers, peers}), enough, trace << " A=" << peers);
            UNIT_ASSERT_C(!disk.Vote(g, false) && !disk.Vote(g, true, false) && !disk.Vote(g - 1, true), trace);
            // Other VDisks vote independently of the peers we have just synced with.
            // Vary the two other votes, even if the local disk is still blocked.
            for (TMask others = 0; others < 4; ++others) {
                const TMask votes = (others << 1) | ui32(disk.Vote(g, true));
                const bool expected = std::popcount(others) + int(enough) >= scenario.NeedA;
                UNIT_ASSERT_VALUES_EQUAL_C(HasPromotionVotes(target, next, votes), expected,
                    trace << " A=" << peers << " votes=" << votes << " restart=" << restart);
            }
        }
        auto b = base;
        auto incremental = base;
        const bool allowLog = bIncluded && (!scenario.Rejoin || inherited)
            && base.Save().PendingSources != 0u;
        UNIT_ASSERT_VALUES_EQUAL_C(incremental.Sync({g, B, 0}), allowLog, trace << " B log");
        UNIT_ASSERT_VALUES_EQUAL_C(b.Sync({g, B, B}), bIncluded, trace << " B snapshots");
        auto a = base;
        UNIT_ASSERT_C(a.Sync({g, A, A}) && a.Vote(g, true), trace);
        UNIT_ASSERT(a.Accept(target, g + 1));
        UNIT_ASSERT_C(!a.Vote(g + 1, true) && !a.Sync({g, A, A}), trace);
    }
}

void Explore(const TScenario& scenario, TGenerationModel disk, ui32 generation, bool inherited, TString trace) {
    const auto current = Configuration(scenario.Current);
    UNIT_ASSERT(IsAllowedMirror3dcGroupTransition(current, Configuration(scenario.Target)));
    UNIT_ASSERT(disk.Accept(current, generation));
    trace += TStringBuilder() << " -> G" << generation << ' ' << G::EState_Name(scenario.Current);
    UNIT_ASSERT_C(!disk.Vote(generation, true), trace);
    CheckHistory(scenario, disk, inherited, trace);
    // Branch before and after the metadata checkpoint at every generation.
    if (generation < 14) {
        Explore(scenario, disk, generation + 1, inherited, trace);
    }
    UNIT_ASSERT_C(disk.Sync({generation, A, A}), trace);
    trace += " M";
    CheckHistory(scenario, disk, true, trace);
    if (generation < 14) {
        Explore(scenario, disk, generation + 1, true, trace);
    }
}

Y_UNIT_TEST_SUITE(TMirror3dcGenerationModel) {
    Y_UNIT_TEST(EveryTransitionIntersectsAcknowledgedAndInheritedMetadata) {
        static_assert(std::size(Mirror3dcAllowedGroupTransitions) == 26);
        for (const auto& edge : Mirror3dcAllowedGroupTransitions) {
            CheckAllPlacements(edge.From, edge.To);
        }
    }

    Y_UNIT_TEST(RepeatedSyncIntersectsWritesInTheSameState) {
        // After the first checkpoint all current Included realms are eligible.
        std::set<TState> states;
        for (const auto& [from, to] : Mirror3dcAllowedGroupTransitions) {
            states.insert(from);
            states.insert(to);
        }
        for (const auto state : states) {
            CheckAllPlacements(state, state);
        }
    }

    Y_UNIT_TEST(IntersectingEveryEnsuredLayoutAloneDoesNotProtectInheritedKeep) {
        const auto target = Configuration(G::DC_FAILURE_INV1);
        const auto info = Group(target, 11);
        // All of A can approve a Read, yet a disk syncing from all of B
        // would miss a Keep held only by the voters. Require E on voters too.
        UNIT_ASSERT(!TInfo::CanHideMirror3dcEnsuredLayout(target, ~TDisks::CreateFromMask(&info.GetTopology(), A)));
        UNIT_ASSERT(CanSync(info, A | B, B));
        static_assert(!(A & B));
        UNIT_ASSERT(!HasPromotionVotes(target, info, A));
        UNIT_ASSERT(HasLayoutVotes(target, info, A | 0b001000));
        UNIT_ASSERT(!HasPromotionVotes(target, info, A | 0b001000));
        UNIT_ASSERT(!HasPromotionVotes(target, info, 0b011011));
        UNIT_ASSERT(HasPromotionVotes(target, info, A | 0b011000));
        UNIT_ASSERT(HasPromotionVotes(target, info, 0b011 | B));
    }

    Y_UNIT_TEST(EveryPathToSoloHasAnExpectation) {
        constexpr auto single = EMirror3dcLayout::LAYOUT_2;
        for (const auto& [current, target] : Mirror3dcAllowedGroupTransitions) {
            if (GetMirror3dcGroupLayouts(current)->Write == single || GetMirror3dcGroupLayouts(target)->Write != single) {
                continue;
            }
            for (const auto& [from, to] : Mirror3dcAllowedGroupTransitions) {
                if (to == current) {
                    const auto n = std::count_if(std::begin(Scenarios), std::end(Scenarios), [&](const TScenario& s) {
                        return s.From == from && s.Current == current && s.Target == target;
                    });
                    UNIT_ASSERT_VALUES_EQUAL_C(n, 1, G::EState_Name(from) << " -> "
                        << G::EState_Name(current) << " -> " << G::EState_Name(target));
                }
            }
        }
    }

    Y_UNIT_TEST(LossOfEitherRealmAtEveryCheckpoint) {
        for (const auto& scenario : Scenarios) {
            Explore(scenario, TGenerationModel(Seed(scenario.From)), 11, false, G::EState_Name(scenario.From));
        }
    }

    Y_UNIT_TEST(RejoinCannotForgetTheOriginalRealmOnRename) {
        for (auto state : {G::DC_SOLO_RECOVERY_INV1, G::DC_SOLO_RECOVERY_INV2}) {
            TGenerationModel disk(Seed(state));
            const auto joined = Configuration(G::DC_FAILURE_INV1);
            UNIT_ASSERT(disk.Accept(joined, 11));
            UNIT_ASSERT(disk.Accept(joined, 12));
            TGenerationModel restart(disk.Save());
            UNIT_ASSERT(!restart.Sync({11, A, A}));
            UNIT_ASSERT(!restart.Sync({12, B, 0}));
            UNIT_ASSERT(!restart.Sync({12, A, 0})); // missed M11
            UNIT_ASSERT(restart.Sync({12, A, A}));
            TGenerationModel again(restart.Save());
            UNIT_ASSERT(!again.Vote(12, true));
            UNIT_ASSERT(again.Sync({12, B, 0}));
            UNIT_ASSERT(again.Vote(12, true));
        }
    }

    Y_UNIT_TEST(OnlyDisksThatInheritedFromACanUseLogsAfterLosingIt) {
        const auto joined = Configuration(G::DC_FAILURE_INV1);
        auto soloB = Configuration(G::DC_SOLO_INV1);
        std::swap(soloB.Realms[0], soloB.Realms[1]);
        UNIT_ASSERT(IsAllowedMirror3dcGroupTransition(joined, soloB));
        const auto next = Group(soloB, 13);
        // Independently stop each B disk before or after its first checkpoint.
        for (TMask inherited = 0; inherited < 8; ++inherited) {
            TMask votes = 0;
            for (ui32 i = 0; i < 3; ++i) {
                TGenerationModel disk(Seed(G::DC_SOLO_RECOVERY_INV1));
                UNIT_ASSERT(disk.Accept(joined, 11));
                if (inherited & (1u << i)) {
                    UNIT_ASSERT(disk.Sync({11, A, A}));
                }
                UNIT_ASSERT(disk.Accept(joined, 12));
                TGenerationModel restart(disk.Save());
                if (restart.Sync({12, B, 0}) && restart.Vote(12, true)) {
                    votes |= 1u << (i + 3);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(votes, inherited << 3);
            UNIT_ASSERT_VALUES_EQUAL(HasPromotionVotes(soloB, next, votes), inherited == 7);
        }
    }

    Y_UNIT_TEST(LaggingDiskNeedsHullWhenTheOriginalWritersAreGone) {
        // G10: B3 misses a Keep ACKed by A1..3 and C1..2.
        const auto normal = Group(Configuration(G::NORMAL), 10);
        constexpr TMask writers = A | (C & (C >> 1));
        UNIT_ASSERT(normal.CheckQuorumForConfiguredGroup(TDisks::CreateFromMask(&normal.GetTopology(), writers)));
        TGenerationModel b3(Seed(G::NORMAL));
        // G11: B1 and B2 learn Keep through sync from A. It is in Hull
        // but was never in their local SyncLogs. B3 misses M11.
        const auto failure = Configuration(G::DC_FAILURE);
        UNIT_ASSERT(b3.Accept(failure, 11));
        const auto before = Group(failure, 11);
        constexpr TMask b1 = 1u << 3;
        constexpr TMask peers = A | b1 | (b1 << 1);
        UNIT_ASSERT(CanSync(before, A | B, peers));
        const TProgress b1Sync{11, peers, 0};
        UNIT_ASSERT(b1Sync.SeesKeep(writers, writers));
        const TMask hull = writers | b1 | (b1 << 1);
        const auto excluded = Configuration(G::DC_FAILURE_INV1);
        UNIT_ASSERT(HasPromotionVotes(excluded, Group(excluded, 12), peers));
        // G12: lose A. An incremental sync misses Keep and a partial
        // snapshot without B1 does not meet the local Read quorum.
        UNIT_ASSERT(b3.Accept(excluded, 12));
        const TProgress incremental{12, B, 0};
        UNIT_ASSERT(CanSync(Group(excluded, 12), Included(excluded), B));
        UNIT_ASSERT(b3.Save().PendingSources == 0u);
        UNIT_ASSERT(!incremental.SeesKeep(writers, hull));
        UNIT_ASSERT(!b3.Sync(incremental));
        UNIT_ASSERT(!b3.Sync({12, B, B ^ b1}));
        UNIT_ASSERT(!b3.Sync({12, B ^ b1, B}));
        UNIT_ASSERT(!b3.Vote(12, true));
        const TProgress full{12, B, B};
        UNIT_ASSERT(full.SeesKeep(writers, hull));
        UNIT_ASSERT(b3.Sync(full));
        UNIT_ASSERT(b3.Vote(12, true));
    }

    Y_UNIT_TEST(PromotionVotesCannotReplaceRepairOfAnOfflinePrimary) {
        const auto normal = Group(Configuration(G::NORMAL), 10);
        const auto failure = Group(Configuration(G::DC_FAILURE), 11);
        const auto target = Configuration(G::DC_FAILURE_INV1);
        const auto next = Group(target, 12);
        const auto solo = Configuration(G::DC_SOLO_INV1);
        constexpr ui32 hash = 42;
        const auto checker = failure.TryPrepareBlobQuorum(hash);
        UNIT_ASSERT(checker);
        TSubgroupPartLayout parts;
        TMask primary = 0;
        ui32 handoff = 0;
        for (ui32 i = 0; i < 6; ++i) {
            const auto disk = failure.GetVDiskInSubgroup(i, hash);
            if (disk.FailRealm != 0) {
                parts.AddItem(i, i % 3, failure.Type);
            } else if (i < 3) {
                primary = 1u << failure.GetOrderNumber(disk);
            } else {
                handoff = i;
            }
        }
        UNIT_ASSERT(primary && handoff);
        UNIT_ASSERT(normal.CheckQuorumForLayout(hash, parts));
        const auto requiredRepairs = [&] {
            TMask destinations = 0;
            for (ui32 i = 0; i < 9; ++i) {
                if (checker->GetPartsToResurrect(parts, i)) {
                    destinations |= 1u << failure.GetOrderNumber(failure.GetVDiskInSubgroup(i, hash));
                }
            }
            return destinations;
        };
        // B+C satisfy the old write quorum. A1,A2 and B can supply votes,
        // but the scan cannot complete a required restore on offline A3.
        const TMask live = (A ^ primary) | B;
        auto canAdvance = [&] {
            return !requiredRepairs() && HasPromotionVotes(target, next, live);
        };
        UNIT_ASSERT(HasPromotionVotes(target, next, live));
        UNIT_ASSERT_VALUES_EQUAL(requiredRepairs(), primary);
        UNIT_ASSERT(!canAdvance());
        // With an existing copy in A the same failure permits promotion.
        parts.AddItem(handoff, handoff % 3, failure.Type);
        UNIT_ASSERT_VALUES_EQUAL(requiredRepairs(), 0u);
        UNIT_ASSERT(canAdvance());

        // Assuming successful GUID recovery, only the candidate FullSync
        // rule can use A alone after the configuration gap.
        TGenerationModel disk(Seed(G::NORMAL));
        disk.ReturnAfterGap(target, 12, primary);
        UNIT_ASSERT(!next.CheckQuorumForConfiguredGroup(TDisks::CreateFromMask(&next.GetTopology(), A)));
        UNIT_ASSERT(!disk.Sync({12, A, primary}));
        UNIT_ASSERT(!disk.Vote(12, true));
        UNIT_ASSERT(!HasPromotionVotes(solo, Group(solo, 13), A ^ primary));
        UNIT_ASSERT(disk.Sync({12, A, A}));
        UNIT_ASSERT(disk.Vote(12, true));
        UNIT_ASSERT(HasPromotionVotes(solo, Group(solo, 13), A));
    }

    Y_UNIT_TEST(OfflineAcrossSoloAndRejoinWithIdenticalEndpointRoles) {
        // A3 goes offline in G10. G14 has two Included realms again, but
        // B was excluded when Keep was written. Endpoints cannot prove history.
        constexpr TMask a3 = 1u << 2;
        constexpr TMask live = (A ^ a3) | B;
        auto initial = Seed(G::DC_FAILURE_INV2);
        TGenerationModel disk(initial);
        auto prev = initial.Config;
        ui32 g = initial.Generation;
        for (auto state : {G::DC_SOLO_INV2, G::DC_SOLO_RECOVERY_INV2_PENDING,
                G::DC_SOLO_RECOVERY_INV2, G::DC_FAILURE_INV1}) {
            const auto next = Configuration(state);
            UNIT_ASSERT(IsAllowedMirror3dcGroupTransition(prev, next));
            ++g;
            UNIT_ASSERT(HasPromotionVotes(next, Group(next, g), live));
            prev = next;
        }
        UNIT_ASSERT_VALUES_EQUAL(Included(prev), Included(initial.Config));
        constexpr TMask writers = A ^ a3;
        const auto solo = Group(Configuration(G::DC_SOLO_INV2), 11);
        UNIT_ASSERT(solo.CheckQuorumForConfiguredGroup(TDisks::CreateFromMask(&solo.GetTopology(), writers)));
        UNIT_ASSERT(!disk.Accept(prev, g));
        disk.ReturnAfterGap(prev, g, a3);
        TGenerationModel restart(disk.Save());
        UNIT_ASSERT(!restart.Vote(g, true));
        UNIT_ASSERT(!restart.Sync({10, All, All}));
        UNIT_ASSERT(!restart.Sync({g, All, a3}));
        UNIT_ASSERT(!restart.Sync({g, B, 0}));
        UNIT_ASSERT(!restart.Sync({g, All, B ^ (1u << 3)}));
        UNIT_ASSERT(!restart.Vote(g, true));
        // With A3 offline, all three B disks voted. No writer is reachable.
        const TProgress full{g, B | a3, B | a3};
        UNIT_ASSERT(!full.SeesKeep(writers, writers));
        UNIT_ASSERT(full.SeesKeep(writers, writers | B));
        UNIT_ASSERT(restart.Sync(full));
        UNIT_ASSERT(restart.Vote(g, true));
        TGenerationModel again(restart.Save());
        UNIT_ASSERT(!again.Vote(g, true));
        UNIT_ASSERT(again.Sync({g, B, 0}));
    }

    Y_UNIT_TEST(FullSyncAfterGapCoversInheritedAndRecentKeeps) {
        const auto failure = Configuration(G::DC_FAILURE);
        const auto inv1 = Configuration(G::DC_FAILURE_INV1);
        constexpr TMask a1 = 1, a2 = 2, a3 = 4;
        constexpr TMask writers = B | C;
        constexpr TMask live = a1 | a2 | B;
        UNIT_ASSERT(IsMetadataAck(Group(Configuration(G::NORMAL), 10), writers));
        UNIT_ASSERT(IsMetadataAck(Group(failure, 11), live));
        UNIT_ASSERT(IsMetadataAck(Group(inv1, 12), live));

        // Both A1 and A2 must have inherited the G10 Keep before G12.
        TGenerationModel first(Seed(G::NORMAL));
        UNIT_ASSERT(first.Accept(failure, 11));
        const TProgress inherit{11, live, 0};
        UNIT_ASSERT(inherit.SeesKeep(writers, writers));
        UNIT_ASSERT(first.Sync(inherit) && first.Vote(11, true));
        UNIT_ASSERT(!HasPromotionVotes(inv1, Group(inv1, 12), a1 | B));
        UNIT_ASSERT(HasPromotionVotes(inv1, Group(inv1, 12), live));
        for (bool pending : {false, true}) {
            const auto state = pending ? Configuration(G::DC_FAILURE_INV2_PENDING) : inv1;
            const auto solo = Configuration(pending ? G::DC_SOLO_INV2_PENDING : G::DC_SOLO_INV1);
            if (pending) {
                UNIT_ASSERT(IsAllowedMirror3dcGroupTransition(inv1, state));
                UNIT_ASSERT(first.Accept(inv1, 12) && first.Sync({12, live, 0}));
                UNIT_ASSERT(first.Vote(12, true));
                UNIT_ASSERT(HasPromotionVotes(state, Group(state, 13), live));
            }
            const ui32 g = pending ? 13 : 12;
            // Lose B, then return A3. Interleave a restart and a later
            // settings-only generation: neither event supplies new votes.
            for (ui32 rename : {0u, 1u, 3u}) {
                TGenerationModel disk(Seed(G::NORMAL));
                disk.ReturnAfterGap(state, g, a3);
                const ui32 gen = g + rename;
                for (ui32 i = g + 1; i <= gen; ++i) {
                    UNIT_ASSERT(disk.Accept(state, i));
                }
                TGenerationModel restart(disk.Save());
                UNIT_ASSERT(restart.Save().PendingSources == 0u);
                const TProgress incremental{gen, A, a3};
                UNIT_ASSERT(!incremental.SeesKeep(writers, writers | a1 | a2));
                UNIT_ASSERT(!restart.Sync(incremental));
                UNIT_ASSERT(!restart.Sync({gen, A, A ^ a1}));
                UNIT_ASSERT(!restart.Sync({gen, A ^ a1, A}));
                UNIT_ASSERT(!restart.Sync({gen, A, A, a1}));
                UNIT_ASSERT(!restart.CanApplySoftBarrier() && !restart.Vote(gen, true));

                const TProgress full{gen, A, A};
                UNIT_ASSERT(full.SeesKeep(writers, writers | a1 | a2)); // inherited via Hull
                UNIT_ASSERT(full.SeesKeep(live, live)); // G11/G12 writers
                UNIT_ASSERT(restart.Sync(full) && restart.CanApplySoftBarrier());
                UNIT_ASSERT(!restart.Vote(gen, true, true, false));
                UNIT_ASSERT(!restart.Vote(gen, true, false));
                UNIT_ASSERT(!restart.Vote(gen - 1, true));
                UNIT_ASSERT(restart.Vote(gen, true));
                // Both disks voted for the preceding transition. They
                // still need fresh results after the last generation change.
                auto one = first;
                auto two = first;
                for (auto* peer : {&one, &two}) {
                    for (ui32 i = peer->Save().Generation + 1; i <= gen; ++i) {
                        UNIT_ASSERT(peer->Accept(state, i));
                    }
                    UNIT_ASSERT(!peer->Vote(gen, true));
                    UNIT_ASSERT(peer->Sync(full) && peer->Vote(gen, true));
                }
                UNIT_ASSERT(HasPromotionVotes(solo, Group(solo, gen + 1), A));

                // With a current checkpoint the disk must still resync
                // after a second outage. A lone peer cannot replace A1.
                TGenerationModel again(restart.Save());
                UNIT_ASSERT(!again.Vote(gen, true));
                UNIT_ASSERT(!again.Sync({gen, a2 | a3, 0}));
                UNIT_ASSERT(again.Sync({gen, A, 0}));
            }
        }
    }

    // Continue the all-gap branch after promotion to Solo, raise D, then
    // lose one of the original carriers in B. None of the writers survive.
    void CheckRepeatedLoss(std::vector<TGenerationModel> disks, TMask carrier, TMask writers, TMask inherited) {
        auto inB = [](TState state) {
            auto config = Configuration(state);
            std::swap(config.Realms[0], config.Realms[1]);
            return config;
        };
        const auto solo = inB(G::DC_SOLO_INV1);
        const auto raising = inB(G::DC_SOLO_INV2_PENDING);
        const auto stable = inB(G::DC_SOLO_INV2);
        for (auto& disk : disks) {
            UNIT_ASSERT(disk.Accept(solo, 16) && disk.Sync({16, B, 0}));
            UNIT_ASSERT(disk.Vote(16, true));
        }
        UNIT_ASSERT(HasPromotionVotes(raising, Group(raising, 17), B));
        for (auto& disk : disks) {
            UNIT_ASSERT(disk.Accept(raising, 17) && disk.Sync({17, B, 0}));
            UNIT_ASSERT(!disk.Vote(17, true, true, false));
            UNIT_ASSERT(disk.Vote(17, true));
        }
        UNIT_ASSERT(IsAllowedMirror3dcGroupTransition(raising, stable));
        UNIT_ASSERT(HasPromotionVotes(stable, Group(stable, 18), B));
        const TMask remaining = B ^ carrier;
        for (ui32 i = 0; i < 3; ++i) {
            const TMask self = 1u << (i + 3);
            if (self & remaining) {
                // Both miss G18 and return after a settings-only bump.
                auto& disk = disks.at(i);
                disk.ReturnAfterGap(stable, 19, self);
                const TProgress repeat{19, remaining, remaining};
                UNIT_ASSERT(!repeat.SeesKeep(writers, writers));
                UNIT_ASSERT(repeat.SeesKeep(writers, inherited));
                UNIT_ASSERT(disk.Sync(repeat) && disk.Vote(19, true));
            }
        }
    }

    Y_UNIT_TEST(ReturningRealmCannotBootstrapKeepFromEmptySnapshots) {
        const auto joined = Configuration(G::DC_FAILURE_INV1);
        auto soloB = Configuration(G::DC_SOLO_INV1);
        std::swap(soloB.Realms[0], soloB.Realms[1]);
        const auto next = Group(soloB, 16);
        for (const auto& [pending, active] : {std::pair{G::DC_SOLO_RECOVERY_INV1_PENDING, G::DC_SOLO_RECOVERY_INV1},
                std::pair{G::DC_SOLO_RECOVERY_INV2_PENDING, G::DC_SOLO_RECOVERY_INV2}}) {
            // Keep after the pending generation's sync is ACKed only on A.
            // Active recovery must inherit it before a fresh vote for rejoin.
            const bool inv1 = pending == G::DC_SOLO_RECOVERY_INV1_PENDING;
            const TMask writers = inv1 ? A : 0b011;
            const auto prior = Group(Configuration(pending), 10);
            UNIT_ASSERT_VALUES_EQUAL(IsMetadataAck(prior, 0b011), !inv1);
            UNIT_ASSERT(IsMetadataAck(prior, writers));
            const auto recovery = Configuration(active);
            UNIT_ASSERT(!IsMetadataAck(Group(recovery, 11), writers));
            const TProgress inherit{11, A, 0};
            UNIT_ASSERT(inherit.SeesKeep(writers, writers));
            const auto current = Group(joined, 12);
            UNIT_ASSERT(!HasPromotionVotes(joined, current, A));
            for (TMask lagging = 1u << 3; lagging & B; lagging <<= 1) {
                const TMask carriers = B ^ lagging;
                const TMask carrier = 1u << std::countr_zero(carriers);
                TGenerationModel voter(Seed(pending));
                UNIT_ASSERT(voter.Accept(recovery, 11) && voter.Sync(inherit));
                UNIT_ASSERT(voter.Vote(11, true));
                UNIT_ASSERT(!HasPromotionVotes(joined, current, A | carrier));
                UNIT_ASSERT(HasPromotionVotes(joined, current, A | carriers));
                // After successful repair and the vote, A is lost before
                // any B disk has synced G12. G13..15 are settings changes.
                // All B snapshots are taken BEFORE any of these disks syncs.
                const TMask hull = writers | carriers;
                TMask votes = 0;
                TMask inherited = 0;
                std::vector<TGenerationModel> disks;
                for (TMask self = 1u << 3; self & B; self <<= 1) {
                    TGenerationModel disk(Seed(pending));
                    UNIT_ASSERT(disk.Accept(recovery, 11)); // All returning disks observed G11.
                    if (self & carriers) {
                        disk = voter;
                    }
                    if (self == carrier) {
                        // This voter received all configurations without syncing G12.
                        for (ui32 i = 12; i <= 15; ++i) {
                            UNIT_ASSERT(disk.Accept(joined, i));
                        }
                    } else {
                        disk.ReturnAfterGap(joined, 14, self);
                        UNIT_ASSERT(disk.Accept(joined, 15));
                    }
                    UNIT_ASSERT(!disk.Sync({15, B, self}));
                    UNIT_ASSERT(!disk.Sync({14, B, B}));
                    for (TMask subset = 0; subset <= A; ++subset) {
                        auto attempt = disk;
                        const TMask snapshots = (subset << 3) | self;
                        const TProgress full{15, B, snapshots};
                        const bool success = attempt.Sync(full);
                        UNIT_ASSERT_VALUES_EQUAL(success, snapshots == B);
                        UNIT_ASSERT(!success || full.SeesKeep(writers, hull));
                        UNIT_ASSERT_VALUES_EQUAL(attempt.CanApplySoftBarrier(), success);
                    }
                    UNIT_ASSERT(!disk.Sync({15, B, B, carrier}));
                    UNIT_ASSERT(!disk.Vote(15, true));
                    const TProgress full{15, B, B};
                    if (full.SeesKeep(writers, hull)) {
                        inherited |= self;
                    }
                    UNIT_ASSERT(disk.Sync(full) && disk.Vote(15, true));
                    disks.push_back(disk);
                    votes |= self;
                }
                UNIT_ASSERT_VALUES_EQUAL(inherited, B);
                UNIT_ASSERT(HasPromotionVotes(soloB, next, votes));

                // A missing vote from the continuous disk would block Solo.
                UNIT_ASSERT(!HasPromotionVotes(soloB, next, votes ^ carrier));
                CheckRepeatedLoss(std::move(disks), carrier, writers, inherited);
            }
        }
    }

    Y_UNIT_TEST(UnknownSourcesAllowReadWriteWithLegacySnapshots) {
        const auto target = Configuration(G::DC_FAILURE_INV1);
        TGenerationModel disk(Seed(G::NORMAL));
        disk.ReturnAfterGap(target, 12, 1);
        // No tail boundary for A3 or B. Two modern snapshots cannot satisfy Read.
        constexpr TMask modern = 0b011;
        constexpr TMask legacy = 0b100 | 0b011000;
        UNIT_ASSERT(!CanRecoverIntact(target, Group(target, 12), modern));
        UNIT_ASSERT(!disk.Sync({12, modern, modern, 0b100, legacy}));
        UNIT_ASSERT(!disk.Sync({12, modern, modern, 0, legacy & B}));
        UNIT_ASSERT(!disk.Vote(12, true));
        UNIT_ASSERT(disk.Sync({12, modern, modern, 0, legacy}));
        UNIT_ASSERT(disk.Vote(12, true));
    }

    Y_UNIT_TEST(PlacementChangeNeedsFullSyncButCanCountIntactSelf) {
        const auto target = Configuration(G::DC_FAILURE_INV1);
        constexpr TMask a1 = 1, a2 = 2, b3 = 1u << 5;
        constexpr TMask peers = (A ^ a1) | (B ^ b3);
        for (const auto change : {EDiskChange::PeerMoved, EDiskChange::IncarnationChanged}) {
            for (const bool gap : {false, true}) {
                TGenerationModel disk(Seed(G::DC_FAILURE_INV1));
                const ui32 g = gap ? 13 : 11;
                if (gap) {
                    disk.ReturnAfterGap(target, g, a1, change);
                } else {
                    UNIT_ASSERT(disk.Accept(target, g, a1, change));
                }
                // B3 moved or ordinary GUID recovery confirmed an intact A1 with a new binding.
                // Neither a restart nor a settings change restores the binding before FullSync.
                TGenerationModel restart(disk.Save());
                UNIT_ASSERT(restart.Save().PendingSources == 0u);
                UNIT_ASSERT(!restart.Sync({g, All, 0}));
                UNIT_ASSERT(!restart.Sync({g, A, A}));
                UNIT_ASSERT(!restart.Sync({g, peers, peers, a2}));
                UNIT_ASSERT(!restart.CanApplySoftBarrier() && !restart.Vote(g, true));
                auto renamed = restart;
                UNIT_ASSERT(renamed.Accept(target, g + 1));
                TGenerationModel again(renamed.Save());
                UNIT_ASSERT(!again.Sync({g + 1, A, A}));
                // A2+A3+B1+B2 alone do not form ReadWrite. A1 is still a valid fifth disk.
                const TProgress full{g, peers, peers};
                UNIT_ASSERT(!CanRecoverWithReadWrite(Group(target, g), peers));
                const TMask carriers = (A ^ a1) | B;
                UNIT_ASSERT(HasPromotionVotes(target, Group(target, g), carriers));
                UNIT_ASSERT(full.SeesKeep(0, carriers & ~b3));
                UNIT_ASSERT(restart.Sync(full) && restart.Vote(g, true));
                UNIT_ASSERT(again.Sync({g + 1, peers, peers}));
                TGenerationModel rebound(restart.Save());
                UNIT_ASSERT(rebound.Sync({g, A, 0}));
            }
        }
    }

    Y_UNIT_TEST(PeerMoveAfterHistoricalWipe) {
        constexpr TMask a1 = 1, a2 = 2, others = A ^ a1;
        const auto solo = Configuration(G::DC_SOLO_INV2);
        for (bool historicalWipe : {false, true}) {
            TGenerationModel disk(Seed(G::DC_SOLO_INV2));
            if (historicalWipe) {
                disk.ReturnAfterGap(solo, 12, a1, EDiskChange::Wiped);
                UNIT_ASSERT(disk.FinishLostDataRecovery(12, others));
                UNIT_ASSERT(disk.Sync({12, others, others}));
            }
            const ui32 g = disk.Save().Generation + 1;
            UNIT_ASSERT(disk.Accept(solo, g, a1, EDiskChange::PeerMoved));
            TGenerationModel restart(disk.Save());
            UNIT_ASSERT(!restart.Save().RecoveryPending);
            UNIT_ASSERT_VALUES_EQUAL(restart.Save().HasDbBirthLsn, historicalWipe);
            // A1+A2 satisfy ReadWrite. With DbBirthLsn != 0 the coverage check
            // excludes A1, so a single remote snapshot is insufficient.
            auto partial = restart;
            UNIT_ASSERT_VALUES_EQUAL(partial.Sync({g, a2, a2}), !historicalWipe);
            UNIT_ASSERT_VALUES_EQUAL(partial.CanApplySoftBarrier(), !historicalWipe);
            UNIT_ASSERT(restart.Sync({g, others, others}) && restart.Vote(g, true));
        }
    }

    Y_UNIT_TEST(WipeAndReassignmentMustExcludeThePreviousHull) {
        const auto target = Configuration(G::DC_FAILURE_INV1);
        constexpr TMask a1 = 1, a2 = 2;
        // Replacing both original carriers in A invalidates their local Hull.
        // Neither replacement can be a snapshot source before recovery.
        UNIT_ASSERT(HasPromotionVotes(target, Group(target, 12), a1 | a2 | B));
        const TProgress stale{13, A, A};
        UNIT_ASSERT(!stale.SeesKeep(B | C, B | C));
        UNIT_ASSERT(CanRecoverIntact(target, Group(target, 13), A));
        for (const auto change : {EDiskChange::Wiped, EDiskChange::Replaced}) {
            // The former A1 voted in G11, missed G12 and was replaced
            // before a settings-only G13. A restart cannot undo the loss.
            TGenerationModel lost(Seed(G::DC_FAILURE));
            UNIT_ASSERT(lost.Accept(Configuration(G::DC_FAILURE), 11));
            UNIT_ASSERT(lost.Sync({11, A | B, 0}) && lost.Vote(11, true));
            lost.ReturnAfterGap(target, 13, a1, change);
            TGenerationModel restart(lost.Save());
            UNIT_ASSERT(!restart.Sync(stale));
            // ReadWrite using self is insufficient for the lost-data phase.
            UNIT_ASSERT(!restart.FinishLostDataRecovery(13, A | (B & (B >> 1))));
            UNIT_ASSERT(!restart.CanApplySoftBarrier() && !restart.Vote(13, true));
            const TProgress recovered{13, (A ^ a1) | B, (A ^ a1) | B};
            UNIT_ASSERT(recovered.SeesKeep(B | C, B | C));
            UNIT_ASSERT(!restart.Sync(recovered));
            UNIT_ASSERT(!restart.FinishLostDataRecovery(12, recovered.Completed()));
            UNIT_ASSERT(restart.FinishLostDataRecovery(13, recovered.Completed()));
            TGenerationModel afterRecovery(restart.Save());
            UNIT_ASSERT(!afterRecovery.CanApplySoftBarrier() && !afterRecovery.Vote(13, true));
            UNIT_ASSERT(!afterRecovery.Sync(stale));
            // B3 went offline after recovery. Four remote snapshots still cover
            // E=1+1, and the recovered slot can now complete ReadWrite.
            const TMask remaining = recovered.Completed() & ~(1u << 5);
            UNIT_ASSERT(!CanRecoverWithReadWrite(Group(target, 13), remaining));
            UNIT_ASSERT(afterRecovery.Sync({13, remaining, remaining}));
        }
    }

    Y_UNIT_TEST(ActiveRecoveryCanSyncWithoutExpandingTheWriteQuorum) {
        for (const auto& scenario : Scenarios) {
            if (scenario.Current != G::DC_SOLO_RECOVERY_INV1 && scenario.Current != G::DC_SOLO_RECOVERY_INV2) {
                continue;
            }
            const auto group = Group(Configuration(scenario.Current), 11);
            const auto onlyA = TDisks::CreateFromMask(&group.GetTopology(), A);
            UNIT_ASSERT(!group.CheckQuorumForConfiguredGroup(onlyA));
            TGenerationModel disk(Seed(scenario.From));
            UNIT_ASSERT(disk.Accept(Configuration(scenario.Current), 11));
            UNIT_ASSERT(disk.Sync({11, A, 0}));
            UNIT_ASSERT(!disk.Vote(11, false));
            UNIT_ASSERT(disk.Vote(11, true));
        }
    }

    Y_UNIT_TEST(InvalidHistoryCannotAuthorizeIncrementalSync) {
        TGenerationModel disk(Seed(G::DC_FAILURE));
        const auto next = Configuration(G::DC_FAILURE_INV1);
        UNIT_ASSERT(!disk.Accept(next, 9)); // rollback
        UNIT_ASSERT(!disk.Accept(next, 10)); // same-generation substitution
        UNIT_ASSERT(!disk.Accept(next, 12)); // skipped configuration
        UNIT_ASSERT(!disk.Accept(Configuration(G::DC_FAILURE), 10, 1, EDiskChange::PeerMoved));
        auto swapped = next;
        std::swap(swapped.Realms[0], swapped.Realms[2]);
        UNIT_ASSERT(!disk.Accept(swapped, 11));
        UNIT_ASSERT(disk.Accept(next, 11));
        UNIT_ASSERT(!disk.Sync({10, A, A}));
        UNIT_ASSERT(!disk.Vote(11, true));
        UNIT_ASSERT(disk.Sync({11, A, 0}));
        UNIT_ASSERT(disk.Vote(11, true));
    }
}

} // namespace
} // namespace NKikimr
