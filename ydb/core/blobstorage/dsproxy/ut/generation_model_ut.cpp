#include <ydb/core/blobstorage/dsproxy/dsproxy_quorum_tracker.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_state.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_partlayout.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/string/builder.h>

#include <algorithm>
#include <bit>
#include <iterator>
#include <set>
#include <tuple>
#include <utility>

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

// Candidate rule. Use the new E, but count only disks in the intersection of
// the old and new Included sets. A disk in a returning realm cannot count itself.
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

// Fresh promotion votes must both contain E and intersect every E.
// In a 3x3 group the subgroup spans every domain, so we can test the
// voters and their complement with the same layout predicate.
bool HasPromotionVotes(const TConfig& target, const TInfo& info, TMask votes) {
    const auto confirmed = TDisks::CreateFromMask(&info.GetTopology(), votes & Included(target));
    return TInfo::CanHideMirror3dcEnsuredLayout(target, confirmed)
        && !TInfo::CanHideMirror3dcEnsuredLayout(target, ~confirmed);
}

TString Describe(const TConfig& config) {
    return TStringBuilder() << G::EState_Name(config.State) << " included=" << Included(config);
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

    TGroupQuorumTracker initial(&previous);
    TMask targets = 0;
    for (const auto& disk : previous.GetVDisks()) {
        const auto id = previous.GetVDiskId(disk.OrderNumber);
        if (previous.IsWriteTargetRealm(id.FailRealm)) {
            targets |= 1u << disk.OrderNumber;
        } else {
            initial.ExcludeDisk(id);
        }
    }

    // A Keep written during the last generation is available through SyncLog
    // on its ACK recipients. Older inherited Keeps may exist only in the Hull
    // of the disks which completed sync before the controller published 'after'.
    // For either set, its complement is the largest disjoint set of sync peers.
    // After any number of missed configurations the disk has no source
    // mask. A full snapshot quorum must intersect both the last generation's
    // ACKs and the voters carrying Keep from all earlier generations.
    auto canRecoverWithoutHistory = [&](TMask peers) {
        return current.CheckQuorumForConfiguredGroup(TDisks::CreateFromMask(&current.GetTopology(), peers));
    };
    UNIT_ASSERT_C(canRecoverWithoutHistory(All), trace);
    bool sawAck = false;
    bool sawPromotion = false;
    for (TMask mask = 0; mask <= All; ++mask) {
        if (HasPromotionVotes(after, current, mask)) {
            sawPromotion = true;
            UNIT_ASSERT_C(!CanSync(current, sources, All ^ mask), trace << " disjoint votes=" << mask);
            UNIT_ASSERT_C(!canRecoverWithoutHistory(All ^ mask), trace << " gap disjoint votes=" << mask);
        }
        if (mask & ~targets) {
            continue;
        }
        auto tracker = initial;
        for (const auto& disk : previous.GetVDisks()) {
            const TMask bit = 1u << disk.OrderNumber;
            if (targets & bit) {
                tracker.ProcessReply(previous.GetVDiskId(disk.OrderNumber),
                    (mask & bit) ? NKikimrProto::OK : NKikimrProto::ERROR);
            }
        }
        if (tracker.CalculateStatus() == NKikimrProto::OK) {
            sawAck = true;
            UNIT_ASSERT_C(!CanSync(current, sources, All ^ mask), trace << " disjoint ACK=" << mask);
            UNIT_ASSERT_C(!canRecoverWithoutHistory(All ^ mask), trace << " gap disjoint ACK=" << mask);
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

// The history tests use three domains in each of A, B and C. A checkpoint
// remembers who could supply the last transition, even across a pool rename.
// An intact disk can miss entire configurations. In that case it starts
// recovery with neither a trusted source mask nor a metadata checkpoint.
struct TCheckpoint {
    TConfig Config;
    ui32 Generation;
    TMask Sources;
    ui32 MetadataGeneration;
    ui64 Incarnation = 123;
    ui32 Placement = 1;
};

TCheckpoint Seed(TState state) {
    const auto config = Configuration(state);
    return {config, 10, Included(config), 10};
}

struct TProgress {
    ui32 Generation;
    TMask Applied; // Local data or a peer's SyncLog applied through GenerationStartLsn.
    TMask Snapshots; // Intact local Hull or FullSync from the same peer incarnation and generation.

    // Independent data oracle for a single Keep. Receiving a record through
    // sync updates Hull but does not make the receiver a SyncLog writer.
    bool SeesKeep(TMask writers, TMask hull) const {
        return Applied & (writers | (Snapshots & hull));
    }
};

class TGenerationModel {
    TCheckpoint Disk;
    bool Ready = false;

public:
    explicit TGenerationModel(const TCheckpoint& disk)
        : Disk(disk)
    {}

    const TCheckpoint& Save() const {
        return Disk;
    }

    bool Accept(const TConfig& next, ui32 generation, ui64 incarnation = 123, ui32 placement = 1) {
        if (incarnation != Disk.Incarnation || placement != Disk.Placement) {
            return false;
        }
        if (generation == Disk.Generation) {
            return next == Disk.Config;
        }
        if (generation != Disk.Generation + 1 || !IsAllowedMirror3dcGroupTransition(Disk.Config, next)) {
            return false;
        }
        if (next != Disk.Config) {
            Disk.Sources = SourcesForTransition(Disk.Config, next);
        }
        Disk.Config = next;
        Disk.Generation = generation;
        Ready = false;
        return true;
    }

    void ReturnAfterGap(const TConfig& current, ui32 generation) {
        UNIT_ASSERT(generation > Disk.Generation + 1);
        Disk = {current, generation, 0, 0, Disk.Incarnation, Disk.Placement};
        Ready = false;
    }

    bool Sync(const TProgress& progress) {
        if (progress.Generation != Disk.Generation) {
            return false;
        }
        auto peers = progress.Applied;
        if (!Disk.MetadataGeneration || Disk.MetadataGeneration < Disk.Generation - 1) {
            peers &= progress.Snapshots;
        }
        const auto info = Group(Disk.Config, Disk.Generation);
        const bool synced = Disk.Sources
            ? CanSync(info, Disk.Sources, peers)
            : info.CheckQuorumForConfiguredGroup(TDisks::CreateFromMask(&info.GetTopology(), peers));
        if (!synced) {
            return false;
        }
        Disk.MetadataGeneration = Disk.Generation;
        Disk.Sources = Included(Disk.Config);
        Ready = true;
        return true;
    }

    // Only the metadata condition is being changed. A fresh replication
    // result remains an independent input, including during cancellation.
    bool Vote(ui32 generation, bool replicated, bool writable = true) const {
        return generation == Disk.Generation && Ready && replicated && writable;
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
    // Losing B must allow progress on A. Losing A before B inherits from it
    // must not let B certify itself, even after several settings-only bumps.
    for (bool restart : {false, true}) {
        if (!restart && live.Save().MetadataGeneration == g) {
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
        const bool allowB = bIncluded && (!scenario.Rejoin || inherited);
        UNIT_ASSERT_VALUES_EQUAL_C(b.Sync({g, B, B}), allowB, trace << " B alone");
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
        UNIT_ASSERT(HasPromotionVotes(target, info, A | 0b001000));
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
            UNIT_ASSERT(!restart.Sync({12, B, B}));
            UNIT_ASSERT(!restart.Sync({12, A, 0})); // missed M11
            UNIT_ASSERT(restart.Sync({12, A, A}));
            TGenerationModel again(restart.Save());
            UNIT_ASSERT(!again.Vote(12, true));
            UNIT_ASSERT(again.Sync({12, B, 0}));
            UNIT_ASSERT(again.Vote(12, true));
        }
    }

    Y_UNIT_TEST(OnlyDisksThatInheritedFromACanVoteAfterLosingIt) {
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
                if (restart.Sync({12, B, B}) && restart.Vote(12, true)) {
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
        // G11: B1 learns the Keep through sync from A. It now lives in
        // B1's Hull, but was never in B1's local SyncLog. B3 misses M11.
        const auto failure = Configuration(G::DC_FAILURE);
        UNIT_ASSERT(b3.Accept(failure, 11));
        const auto before = Group(failure, 11);
        constexpr TMask b1 = 1u << 3;
        constexpr TMask peers = A | b1 | (b1 << 1);
        UNIT_ASSERT(CanSync(before, A | B, peers));
        const TProgress b1Sync{11, peers, 0};
        UNIT_ASSERT(b1Sync.SeesKeep(writers, writers));
        const TMask hull = writers | b1;
        const auto excluded = Configuration(G::DC_FAILURE_INV1);
        UNIT_ASSERT(HasPromotionVotes(excluded, Group(excluded, 12), A | b1));
        // G12: lose A. Neither an incremental sync nor a partial snapshot
        // without B1 can attest to the inherited Keep.
        UNIT_ASSERT(b3.Accept(excluded, 12));
        const TProgress incremental{12, B, 0};
        UNIT_ASSERT(CanSync(Group(excluded, 12), b3.Save().Sources, B));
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
        UNIT_ASSERT(HasPromotionVotes(target, next, (A ^ primary) | B));
        UNIT_ASSERT_VALUES_EQUAL(requiredRepairs(), primary);
        // With an existing copy in A the same failure permits promotion.
        parts.AddItem(handoff, handoff % 3, failure.Type);
        UNIT_ASSERT_VALUES_EQUAL(requiredRepairs(), 0u);

        // A3 restarts after missing G11. Even assuming GUID recovery has
        // succeeded, a full snapshot of A alone cannot replace the lost history.
        TGenerationModel disk(Seed(G::NORMAL));
        disk.ReturnAfterGap(target, 12);
        UNIT_ASSERT(!disk.Sync({12, A, A}));
        UNIT_ASSERT(!disk.Vote(12, true));
        UNIT_ASSERT(!HasPromotionVotes(solo, Group(solo, 13), A ^ primary));
        UNIT_ASSERT(disk.Sync({12, A | B, A | B}));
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
        UNIT_ASSERT_VALUES_EQUAL(Included(prev), initial.Sources);
        constexpr TMask writers = A ^ a3;
        const auto solo = Group(Configuration(G::DC_SOLO_INV2), 11);
        UNIT_ASSERT(solo.CheckQuorumForConfiguredGroup(TDisks::CreateFromMask(&solo.GetTopology(), writers)));
        UNIT_ASSERT(!disk.Accept(prev, g));
        disk.ReturnAfterGap(prev, g);
        TGenerationModel restart(disk.Save());
        UNIT_ASSERT(!restart.Vote(g, true));
        UNIT_ASSERT(!restart.Sync({10, All, All}));
        UNIT_ASSERT(!restart.Sync({g, All, a3}));
        UNIT_ASSERT(!restart.Sync({g, B, B}));
        UNIT_ASSERT(!restart.Sync({g, All, B}));
        UNIT_ASSERT(!restart.Vote(g, true));
        const TProgress full{g, live, live};
        UNIT_ASSERT(full.SeesKeep(writers, writers));
        UNIT_ASSERT(restart.Sync(full));
        UNIT_ASSERT(restart.Vote(g, true));
        TGenerationModel again(restart.Save());
        UNIT_ASSERT(!again.Vote(g, true));
        UNIT_ASSERT(again.Sync({g, B, 0}));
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
        UNIT_ASSERT(!disk.Accept(next, 11, 456)); // wipe or new incarnation
        UNIT_ASSERT(!disk.Accept(next, 11, 123, 2)); // reassignment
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
