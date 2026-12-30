#include "sentinel_ut_helpers.h"
#include "cms_ut_common.h"
#include "sentinel.h"
#include "sentinel_impl.h"
#include "cms_impl.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/vector.h>
#include <util/generic/xrange.h>
#include <util/random/random.h>
#include <util/string/builder.h>
#include <util/string/join.h>

namespace NKikimr::NCmsTest {

Y_UNIT_TEST_SUITE(TSentinelBaseTests) {
    using namespace NCms;
    using namespace NCms::NSentinel;
    using TPDiskID = NCms::TPDiskID;

    void AddState(TPDiskStatus& st, const EPDiskState state) {
        st.AddState(state, false);
    }

    void AddStateNodeLocked(TPDiskStatus& st, const EPDiskState state) {
        st.AddState(state, true);
    }

    Y_UNIT_TEST(PDiskInitialStatus) {
        const EPDiskStatus AllStatuses[] = {
            EPDiskStatus::UNKNOWN,
            EPDiskStatus::ACTIVE,
            EPDiskStatus::INACTIVE,
            EPDiskStatus::BROKEN,
            EPDiskStatus::FAULTY,
            EPDiskStatus::TO_BE_REMOVED,
        };

        for (const EPDiskStatus status : AllStatuses) {
            TPDiskStatus st(status, DefaultStateLimit, GoodStateLimit, DefaultStateLimits, ZeroBootTimestamp, ZeroGracePeriod);

            UNIT_ASSERT(!st.IsChanged());
            UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), status);
        }
    }

    Y_UNIT_TEST(PDiskErrorState) {
        for (const EPDiskState state : ErrorStates) {
            const EPDiskStatus initialStatus = EPDiskStatus::ACTIVE;
            TPDiskStatus st(initialStatus, DefaultStateLimit, GoodStateLimit, DefaultStateLimits, ZeroBootTimestamp, ZeroGracePeriod);

            for (ui32 i = 1; i < DefaultStateLimits[state]; ++i) {
                AddState(st, state);

                UNIT_ASSERT(!st.IsChanged());
                UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), initialStatus);
            }
            AddState(st, state);
            UNIT_ASSERT(st.IsChanged());

            st.ApplyChanges();
            UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::FAULTY);
        }
    }

    Y_UNIT_TEST(PDiskInactiveAfterStateChange) {
        for (const EPDiskState state : ErrorStates) {
            const EPDiskStatus initialStatus = EPDiskStatus::ACTIVE;
            TPDiskStatus st(initialStatus, DefaultStateLimit, GoodStateLimit, DefaultStateLimits, ZeroBootTimestamp, ZeroGracePeriod);

            for (ui32 i = 1; i < DefaultStateLimits[state]; ++i) {
                AddState(st, state);

                UNIT_ASSERT(!st.IsChanged());
                UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), initialStatus);
            }
            AddState(st, state);
            UNIT_ASSERT(st.IsChanged());
            st.ApplyChanges();
            UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::FAULTY);

            auto it = DefaultStateLimits.find(NKikimrBlobStorage::TPDiskState::Normal);
            const ui32 stateLimit = (it != DefaultStateLimits.end()) ? it->second : DefaultStateLimit;
            for (ui32 i = 1; i < stateLimit; ++i) {
                AddState(st, NKikimrBlobStorage::TPDiskState::Normal);

                if (i == 1) {
                    UNIT_ASSERT(st.IsChanged());
                    st.ApplyChanges();
                } else {
                    UNIT_ASSERT(!st.IsChanged());
                }
                UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::INACTIVE);
            }
            AddState(st, NKikimrBlobStorage::TPDiskState::Normal);
            UNIT_ASSERT(st.IsChanged());
            st.ApplyChanges();
            UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::ACTIVE);
        }
    }

    Y_UNIT_TEST(PDiskFaultyState) {
        for (const EPDiskState state : FaultyStates) {
            const EPDiskStatus initialStatus = EPDiskStatus::ACTIVE;
            TPDiskStatus st(initialStatus, DefaultStateLimit, GoodStateLimit, DefaultStateLimits, ZeroBootTimestamp, ZeroGracePeriod);

            for (ui32 i = 1; i < DefaultStateLimit; ++i) {
                AddState(st, state);

                UNIT_ASSERT(!st.IsChanged());
                UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), initialStatus);
            }

            AddState(st, state);

            UNIT_ASSERT(st.IsChanged());

            st.ApplyChanges();
            UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::FAULTY);
        }
    }

    Y_UNIT_TEST(PDiskStateChangeNormalFlow) {
        // If disk has only been in good state, then change to Normal state within GoodStateLimit
        const EPDiskStatus initialStatus = EPDiskStatus::ACTIVE;
        const ui32 defaultStateLimit = 60;
        TPDiskStatus st(initialStatus, defaultStateLimit, GoodStateLimit, DefaultStateLimits, ZeroBootTimestamp, ZeroGracePeriod);

        AddState(st, NKikimrBlobStorage::TPDiskState::Initial);
        UNIT_ASSERT(!st.IsChanged());

        AddState(st, NKikimrBlobStorage::TPDiskState::InitialFormatRead);
        UNIT_ASSERT(st.IsChanged());
        st.ApplyChanges();
        UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::INACTIVE);

        AddState(st, NKikimrBlobStorage::TPDiskState::InitialSysLogRead);
        UNIT_ASSERT(!st.IsChanged());

        AddState(st, NKikimrBlobStorage::TPDiskState::InitialCommonLogRead);
        UNIT_ASSERT(!st.IsChanged());

        for (ui32 i = 0; i < GoodStateLimit - 1; ++i) {
            AddState(st, NKikimrBlobStorage::TPDiskState::Normal);
            UNIT_ASSERT(!st.IsChanged());
        }

        AddState(st, NKikimrBlobStorage::TPDiskState::Normal);

        UNIT_ASSERT(st.IsChanged());
        st.ApplyChanges();
        UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::ACTIVE);
    }

    Y_UNIT_TEST(PDiskStateChangeNodePermanentlyBad) {
        // If node is restarting all the time, then disk should never become ACTIVE
        const EPDiskStatus initialStatus = EPDiskStatus::INACTIVE;
        const ui32 defaultStateLimit = 60;
        TPDiskStatus st(initialStatus, defaultStateLimit, GoodStateLimit, DefaultStateLimits, ZeroBootTimestamp, ZeroGracePeriod);

        AddState(st, NKikimrBlobStorage::TPDiskState::Unknown);
        UNIT_ASSERT(!st.IsChanged());
        UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::INACTIVE);

        auto goodStates = {
            NKikimrBlobStorage::TPDiskState::InitialFormatRead,
            NKikimrBlobStorage::TPDiskState::InitialSysLogRead,
            NKikimrBlobStorage::TPDiskState::InitialCommonLogRead,
            NKikimrBlobStorage::TPDiskState::Normal,
        };

        for (ui32 i = 0; i < 10; ++i) {
            for (auto state : goodStates) {
                for (ui32 j = 0; j < 2; ++j) {
                    AddState(st, state);
                    UNIT_ASSERT(!st.IsChanged());
                }
            }

            AddState(st, NKikimrBlobStorage::TPDiskState::NodeDisconnected);
            UNIT_ASSERT(!st.IsChanged());
        }
    }

    Y_UNIT_TEST(PDiskStateChangeNodeNotExpectedRestart) {
        // Node restarts and it is not planned, so disk should become ACTIVE only after defaultStateLimit
        const EPDiskStatus initialStatus = EPDiskStatus::INACTIVE;
        const ui32 defaultStateLimit = 60;
        TPDiskStatus st(initialStatus, defaultStateLimit, GoodStateLimit, DefaultStateLimits, ZeroBootTimestamp, ZeroGracePeriod);

        auto nodeStartFn = [&st]() {
            AddState(st, NKikimrBlobStorage::TPDiskState::Unknown);
            UNIT_ASSERT(!st.IsChanged());
            UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::INACTIVE);

            AddState(st, NKikimrBlobStorage::TPDiskState::InitialFormatRead);
            UNIT_ASSERT(!st.IsChanged());

            AddState(st, NKikimrBlobStorage::TPDiskState::InitialSysLogRead);
            UNIT_ASSERT(!st.IsChanged());

            AddState(st, NKikimrBlobStorage::TPDiskState::InitialSysLogRead);
            UNIT_ASSERT(!st.IsChanged());

            for (ui32 i = 0; i < GoodStateLimit; ++i) {
                AddState(st, NKikimrBlobStorage::TPDiskState::Normal);
            }
            UNIT_ASSERT(!st.IsChanged());

            for (ui32 i = 0; i < defaultStateLimit - GoodStateLimit; ++i) {
                AddState(st, NKikimrBlobStorage::TPDiskState::Normal);
            }

            UNIT_ASSERT(st.IsChanged());
            st.ApplyChanges();
            UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::ACTIVE);
        };

        nodeStartFn();

        AddState(st, NKikimrBlobStorage::TPDiskState::NodeDisconnected);

        UNIT_ASSERT(st.IsChanged());
        st.ApplyChanges();
        UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::INACTIVE);

        nodeStartFn();
    }

    Y_UNIT_TEST(PDiskStateChangeNodeExpectedRestart) {
        // Node restarts, but it is planned (node is locked by CMS), so disk should become ACTIVE after GoodStateLimit
        const EPDiskStatus initialStatus = EPDiskStatus::INACTIVE;
        const ui32 defaultStateLimit = 60;
        TPDiskStatus st(initialStatus, defaultStateLimit, GoodStateLimit, DefaultStateLimits, ZeroBootTimestamp, ZeroGracePeriod);

        auto nodeStartFn = [&st]() {
            AddStateNodeLocked(st, NKikimrBlobStorage::TPDiskState::Unknown);
            UNIT_ASSERT(!st.IsChanged());
            UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::INACTIVE);

            AddStateNodeLocked(st, NKikimrBlobStorage::TPDiskState::InitialFormatRead);
            UNIT_ASSERT(!st.IsChanged());

            AddStateNodeLocked(st, NKikimrBlobStorage::TPDiskState::InitialSysLogRead);
            UNIT_ASSERT(!st.IsChanged());

            AddStateNodeLocked(st, NKikimrBlobStorage::TPDiskState::InitialSysLogRead);
            UNIT_ASSERT(!st.IsChanged());

            for (ui32 i = 0; i < GoodStateLimit; ++i) {
                AddStateNodeLocked(st, NKikimrBlobStorage::TPDiskState::Normal);
            }

            UNIT_ASSERT(st.IsChanged());
            st.ApplyChanges();
            UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::ACTIVE);
        };

        nodeStartFn();

        AddStateNodeLocked(st, NKikimrBlobStorage::TPDiskState::NodeDisconnected);

        UNIT_ASSERT(st.IsChanged());
        st.ApplyChanges();
        UNIT_ASSERT_VALUES_EQUAL(st.GetStatus(), EPDiskStatus::INACTIVE);

        nodeStartFn();
    }

    std::pair<TCmsStatePtr, TSentinelState::TPtr> MockCmsState(ui16 numDataCenter, ui16 racksPerDataCenter, ui16 nodesPerRack, ui16 pdisksPerNode, bool anyDC, bool anyRack) {
        TSentinelState::TPtr sentinelState = new TSentinelState;
        TCmsStatePtr state = new TCmsState;
        state->ClusterInfo = new TClusterInfo;

        for (ui64 dc : xrange(numDataCenter)) {
            for (ui64 rack : xrange(racksPerDataCenter)) {
                for (ui64 node : xrange(nodesPerRack)) {
                    const ui64 id = (dc << 32) | (rack << 16) | node;
                    const TString name = TStringBuilder() << "dc_" << dc << "-rack_" << rack << "-node_" << node;

                    NActorsInterconnect::TNodeLocation location;
                    if (!anyDC) {
                        location.SetDataCenter(ToString(dc + 1));
                    }
                    if (!anyRack) {
                        location.SetRack(ToString(rack + 1));
                    }
                    location.SetUnit(ToString(id));

                    state->ClusterInfo->AddNode(TEvInterconnect::TNodeInfo(id, name, name, name, 10000, TNodeLocation(location)), nullptr);
                    sentinelState->Nodes[id] = NSentinel::TNodeInfo{
                        .Host = name,
                        .Location = NActors::TNodeLocation(location),
                        .PileId = Nothing(),
                        .Markers = {},
                    };

                    for (ui64 npdisk : xrange(pdisksPerNode)) {
                        NKikimrBlobStorage::TBaseConfig::TPDisk pdisk;
                        pdisk.SetNodeId(id);
                        pdisk.SetPDiskId(npdisk);
                        pdisk.SetPath(TString("pdisk") + ToString(npdisk) + ".data");
                        state->ClusterInfo->AddPDisk(pdisk);
                    }
                }
            }
        }

        return {state, sentinelState};
    }

    THashSet<TPDiskID, TPDiskIDHash> MapKeys(TClusterMap::TPDiskIgnoredMap& map) {
        THashSet<TPDiskID, TPDiskIDHash> result;

        for (auto& [k, _] : map) {
            result.insert(k);
        }

        return result;
    };

    void GuardianDataCenterRatio(ui16 numDataCenter, const TVector<ui16>& nodesPerDataCenterVariants, bool anyDC = false) {
        UNIT_ASSERT(!anyDC || numDataCenter == 1);

        for (ui16 nodesPerDataCenter : nodesPerDataCenterVariants) {
            auto [state, sentinelState] = MockCmsState(numDataCenter, nodesPerDataCenter, 1, 1, anyDC, false);
            TGuardian all(sentinelState);
            TGuardian changed(sentinelState, 50);
            THashSet<TPDiskID, TPDiskIDHash> changedSet;

            const auto& nodes = state->ClusterInfo->AllNodes();

            TVector<ui32> changedCount(numDataCenter);
            for (const auto& node : nodes) {
                const ui64 nodeId = node.second->NodeId;
                const TPDiskID id(nodeId, 0);

                all.AddPDisk(id);
                if (changedCount[nodeId >> 32]++ < (nodesPerDataCenter / 2)) {
                    changed.AddPDisk(id);
                    changedSet.insert(id);
                }
            }

            TString issues;
            TClusterMap::TPDiskIgnoredMap disallowed;

            UNIT_ASSERT_VALUES_EQUAL(changed.GetAllowedPDisks(all, issues, disallowed), changedSet);
            UNIT_ASSERT(disallowed.empty());
            UNIT_ASSERT(issues.empty());

            changedCount.assign(numDataCenter, 0);
            for (const auto& node : nodes) {
                const ui64 nodeId = node.second->NodeId;
                const TPDiskID id(nodeId, 0);

                if (changedCount[nodeId >> 32]++ < ((nodesPerDataCenter / 2) + 1)) {
                    changed.AddPDisk(id);
                    changedSet.insert(id);
                }
            }

            disallowed.clear();
            if (!anyDC) {
                UNIT_ASSERT(changed.GetAllowedPDisks(all, issues, disallowed).empty());
                UNIT_ASSERT_VALUES_EQUAL(MapKeys(disallowed), changedSet);
                UNIT_ASSERT_STRING_CONTAINS(issues, "due to DataCenterRatio");
            } else {
                UNIT_ASSERT_VALUES_EQUAL(changed.GetAllowedPDisks(all, issues, disallowed), changedSet);
                UNIT_ASSERT(disallowed.empty());
                UNIT_ASSERT(issues.empty());
            }
        }
    }

    Y_UNIT_TEST(GuardianDataCenterRatio) {
        GuardianDataCenterRatio(1, {3, 4, 5});
        GuardianDataCenterRatio(3, {3, 4, 5});
        GuardianDataCenterRatio(1, {3, 4, 5}, true);
    }

    void GuardianBadPDisksByNode(ui32 shelvesPerNode, ui32 disksPerShelf, ui32 badDisks) {
        ui32 disksPerNode = shelvesPerNode * disksPerShelf;
        ui32 maxFaultyDisksPerNode = disksPerShelf - 1;

        auto [state, sentinelState] = MockCmsState(1, 8, 1, disksPerNode, true, false);
        TClusterMap all(sentinelState);

        TGuardian changed(sentinelState, 100, 100, 100, 100, maxFaultyDisksPerNode);

        const auto& nodes = state->ClusterInfo->AllNodes();

        for (const auto& node : nodes) {
            const ui64 nodeId = node.second->NodeId;

            for (ui32 i = 0; i < disksPerNode; i++) {
                const TPDiskID id(nodeId, i);

                if (i < badDisks) {
                    all.AddPDisk(id, false);
                    changed.AddPDisk(id, false);
                } else {
                    all.AddPDisk(id);
                }
            }
        }

        TString issues;
        TClusterMap::TPDiskIgnoredMap disallowed;

        auto allowed = changed.GetAllowedPDisks(all, issues, disallowed);

        THashMap<ui64, ui32> allowedDisksByNode;
        THashMap<ui64, ui32> disallowedDisksByNode;

        for (const auto& id : allowed) {
            allowedDisksByNode[id.NodeId]++;
        }

        for (const auto& kv : disallowed) {
            UNIT_ASSERT(kv.second == NKikimrCms::TPDiskInfo::TOO_MANY_FAULTY_PER_NODE);
            disallowedDisksByNode[kv.first.NodeId]++;
        }

        for (const auto& node : nodes) {
            const ui64 nodeId = node.second->NodeId;
            if (badDisks <= maxFaultyDisksPerNode) {
                UNIT_ASSERT_VALUES_EQUAL(allowedDisksByNode[nodeId], badDisks);
                UNIT_ASSERT_VALUES_EQUAL(disallowedDisksByNode[nodeId], 0);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(allowedDisksByNode[nodeId], 0);
                UNIT_ASSERT_VALUES_EQUAL(disallowedDisksByNode[nodeId], badDisks);
            }
        }
    }

    Y_UNIT_TEST(GuardianFaultyPDisks) {
        for (ui32 i = 0; i < 56; i++) {
            GuardianBadPDisksByNode(2, 28, i);
        }
    }

    void GuardianRackRatio(ui16 numRacks, const TVector<ui16>& nodesPerRackVariants, ui16 numPDisks, bool anyRack) {
        for (ui16 nodesPerRack : nodesPerRackVariants) {
            auto [state, sentinelState] = MockCmsState(1, numRacks, nodesPerRack, numPDisks, false, anyRack);

            TGuardian all(sentinelState);
            TGuardian changed(sentinelState, 100, 100, 50);
            THashSet<TPDiskID, TPDiskIDHash> changedSet;

            const auto& nodes = state->ClusterInfo->AllNodes();

            TVector<ui32> changedCount(numRacks);
            for (const auto& node : nodes) {
                const ui64 nodeId = node.second->NodeId;
                for (ui16 pdiskId : xrange(numPDisks)) {
                    const TPDiskID id(nodeId, pdiskId);

                    all.AddPDisk(id);
                    if (changedCount[nodeId >> 16]++ < nodesPerRack * numPDisks / 2) {
                        changed.AddPDisk(id);
                        changedSet.insert(id);
                    }
                }
            }

            TString issues;
            TClusterMap::TPDiskIgnoredMap disallowed;

            UNIT_ASSERT_VALUES_EQUAL(changed.GetAllowedPDisks(all, issues, disallowed), changedSet);
            UNIT_ASSERT(disallowed.empty());
            UNIT_ASSERT(issues.empty());

            changedCount.assign(numRacks, 0);
            for (const auto& node : nodes) {
                const ui64 nodeId = node.second->NodeId;
                for (ui16 pdiskId : xrange(numPDisks)) {
                    const TPDiskID id(nodeId, pdiskId);

                    if (changedCount[nodeId >> 16]++ < nodesPerRack * numPDisks / 2 + 1) {
                        changed.AddPDisk(id);
                        changedSet.insert(id);
                    }
                }
            }

            disallowed.clear();
            const auto& allowed = changed.GetAllowedPDisks(all, issues, disallowed);

            if (anyRack || nodesPerRack == 1) {
                UNIT_ASSERT_VALUES_EQUAL(allowed, changedSet);
                UNIT_ASSERT(disallowed.empty());
                UNIT_ASSERT(issues.empty());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(allowed, decltype(allowed){});
                UNIT_ASSERT_VALUES_EQUAL(MapKeys(disallowed), changedSet);
                UNIT_ASSERT_STRING_CONTAINS(issues, "due to RackRatio");
            }
        }
    }

    Y_UNIT_TEST(GuardianRackRatio) {
        for (int anyRack = 0; anyRack < 2; ++anyRack) {
            for (int numRacks = 1; numRacks < 5; ++numRacks) {
                for (int numPDisks = 1; numPDisks < 4; ++numPDisks) {
                    GuardianRackRatio(numRacks, {1, 2, 3, 4, 5}, numPDisks, anyRack);
                }
            }
        }
    }
} // TSentinelBaseTests

Y_UNIT_TEST_SUITE(TSentinelTests) {
    Y_UNIT_TEST(SelfHealStatePullReportsDisabledSentinel) {
        TCmsTestEnv env(TTestEnvOpts(8).WithoutSentinel());
        env.SendToCms(new NStorage::TEvNodeConfigGetSelfHealState);
        auto reply = env.GrabEdgeEventRethrow<NStorage::TEvNodeConfigInvokeOnRootResult>(env.GetSender());
        UNIT_ASSERT_C(reply->Get()->Record.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::ERROR,
            reply->Get()->Record.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(reply->Get()->Record.GetErrorReason(), "Sentinel is disabled");
    }

    void CheckSelfHealStatePull(bool enabled) {
        NKikimrCms::TCmsConfig config;
        auto *selfheal = config.MutableSentinelConfig()->MutableStateStorageSelfHealConfig();
        selfheal->SetEnable(enabled);
        selfheal->SetNodeGoodStateLimit(3);
        selfheal->SetNodePrettyGoodStateLimit(2);
        TTestEnv env(8, 4, config);
        const TActorId edge = env.AllocateEdgeActor();
        auto request = [&] {
            env.Send(new IEventHandle(env.GetSentinelActor(), edge, new NStorage::TEvNodeConfigGetSelfHealState));
            // A second request to the same actor is a barrier: the pull request
            // has been handled before this monitoring response is received.
            env.Send(new IEventHandle(env.GetSentinelActor(), edge, new TEvCms::TEvGetSentinelStateRequest));
            env.GrabEdgeEventRethrow<TEvCms::TEvGetSentinelStateResponse>(edge);
            return env.GrabEdgeEvent<NStorage::TEvNodeConfigInvokeOnRoot>(edge, TDuration::Zero());
        };

        UNIT_ASSERT(!request());
        NStorage::TEvNodeConfigInvokeOnRoot::TPtr update;
        for (ui32 attempt = 0; attempt < 3 && !update; ++attempt) {
            env.SetPDiskState({}, NKikimrBlobStorage::TPDiskState::Normal);
            update = request();
        }
        UNIT_ASSERT(update);
        const auto& state = update->Get()->Record.GetSelfHealNodesStateUpdate();
        UNIT_ASSERT_VALUES_EQUAL(state.GetEnableSelfHealStateStorage(), enabled);
        UNIT_ASSERT_VALUES_EQUAL(state.NodesStateSize(), 8);
        for (const auto& node : state.GetNodesState()) {
            UNIT_ASSERT_VALUES_EQUAL(node.GetState(), 0);
        }
        const TString previous = update->Get()->Record.SerializeAsString();
        update = request();
        UNIT_ASSERT(update);
        UNIT_ASSERT_VALUES_EQUAL(update->Get()->Record.SerializeAsString(), previous);
    }

    Y_UNIT_TEST(SelfHealStatePullWaitsForObservations) {
        CheckSelfHealStatePull(true);
    }

    Y_UNIT_TEST(SelfHealStatePullPreservesDisabledSetting) {
        CheckSelfHealStatePull(false);
    }

    enum class ESelfHealReply { Error, Lost, LegacyAck, Disconnected };

    void CheckSelfHealStateRetry(bool initiallyEnabled, ESelfHealReply response = ESelfHealReply::Error,
            ui32 stepSeconds = 60) {
        using TResult = NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult;
        const auto relaxTime = TDuration::Seconds(30);
        NKikimrCms::TCmsConfig config;
        auto* selfheal = config.MutableSentinelConfig()->MutableStateStorageSelfHealConfig();
        selfheal->SetEnable(initiallyEnabled);
        selfheal->SetWaitForConfigStep(TDuration::Seconds(stepSeconds).GetValue());
        selfheal->SetSelfHealStateRequestTimeout(TDuration::Seconds(5).GetValue());
        selfheal->SetNodeGoodStateLimit(3);
        selfheal->SetNodePrettyGoodStateLimit(2);
        selfheal->SetNodeBadStateLimit(3);
        selfheal->SetRelaxTime(relaxTime.GetValue());
        TTestEnv env(8, 4, config);
        const auto nodeId = env.GetFirstNodeId();
        const auto warden = MakeBlobStorageNodeWardenID(nodeId);
        const auto edge = env.AllocateEdgeActor();
        TVector<NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot> pushes;
        ui64 cookie = 0;
        auto prevObserver = env.SetObserverFunc(&TTestActorRuntimeBase::DefaultObserverFunc);
        env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRoot::EventType
                    && ev->Sender == env.GetSentinelActor() && ev->Recipient == warden) {
                cookie = ev->Cookie;
                pushes.push_back(ev->Get<NStorage::TEvNodeConfigInvokeOnRoot>()->Record);
                return TTestActorRuntime::EEventAction::DROP;
            }
            return prevObserver(ev);
        });
        auto sample = [&] {
            env.SetPDiskState({}, NKikimrBlobStorage::TPDiskState::Normal);
            env.Send(new IEventHandle(env.GetSentinelActor(), edge, new TEvCms::TEvGetSentinelStateRequest));
            env.GrabEdgeEventRethrow<TEvCms::TEvGetSentinelStateResponse>(edge);
        };
        auto reply = [&](bool success, ui64 requestCookie, const char* reason = "No scepter", bool completed = true) {
            auto* result = new NStorage::TEvNodeConfigInvokeOnRootResult;
            result->Record.SetStatus(success ? TResult::OK : TResult::ERROR);
            if (success && completed) {
                result->Record.SetSelfHealCompleted(true);
            } else if (!success) {
                result->Record.SetErrorReason(reason);
            }
            env.Send(new IEventHandle(env.GetSentinelActor(), warden, result, 0, requestCookie));
        };

        for (ui32 i = 0; i < 3; ++i) {
            sample();
        }
        env.AdvanceCurrentTime(relaxTime + TDuration::Seconds(1));
        sample();
        UNIT_ASSERT_VALUES_EQUAL(pushes.size(), 1);
        reply(true, cookie);
        pushes.clear();

        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            MockNodes.at(nodeId).Connected = false;
        }
        for (ui32 i = 0; i < 3; ++i) {
            sample();
        }
        env.AdvanceCurrentTime(relaxTime + TDuration::Seconds(1));
        sample();
        UNIT_ASSERT_VALUES_EQUAL(pushes.size(), 1);
        const auto& update = pushes.front().GetSelfHealNodesStateUpdate();
        UNIT_ASSERT_VALUES_EQUAL(update.GetEnableSelfHealStateStorage(), initiallyEnabled);
        UNIT_ASSERT(AnyOf(update.GetNodesState(), [&](const auto& node) {
            return node.GetNodeId() == nodeId && node.GetState() == ui32(ENodeState::BAD);
        }));
        const ui64 firstCookie = cookie;
        if (response == ESelfHealReply::Disconnected) {
            auto* result = new NStorage::TEvNodeConfigInvokeOnRootResult;
            result->Record.SetStatus(TResult::RACE);
            result->Record.SetErrorReason("Hop node disconnected");
            env.Send(new IEventHandle(env.GetSentinelActor(), warden, result, 0, cookie));
        } else if (response == ESelfHealReply::LegacyAck) {
            reply(true, cookie, "", false);
        } else if (response != ESelfHealReply::Lost) {
            reply(!initiallyEnabled, cookie);
        }
        if (!initiallyEnabled) {
            env.SetStateStorageSelfHealEnabled(true);
        }

        env.AdvanceCurrentTime(relaxTime - TDuration::Seconds(1));
        sample();
        UNIT_ASSERT_VALUES_EQUAL(pushes.size(), 1);
        env.AdvanceCurrentTime(TDuration::Seconds(2));
        sample();
        if (response != ESelfHealReply::Error) {
            UNIT_ASSERT_VALUES_EQUAL(pushes.size(), 1);
            // 31 seconds have elapsed. At 600 seconds the root falls back to a 60-second step.
            const auto budget = TDuration::Seconds(stepSeconds == 599 ? 599 * 10 + 5 : 180 * 5 + 5);
            env.AdvanceCurrentTime(budget - TDuration::Seconds(32));
            sample();
            UNIT_ASSERT_VALUES_EQUAL(pushes.size(), 1);
            env.AdvanceCurrentTime(TDuration::Seconds(2));
            sample();
        }
        UNIT_ASSERT_VALUES_EQUAL(pushes.size(), 2);
        UNIT_ASSERT_UNEQUAL(cookie, firstCookie);
        UNIT_ASSERT(pushes.back().GetSelfHealNodesStateUpdate().GetWaitForCompletion());
        UNIT_ASSERT(pushes.back().GetSelfHealNodesStateUpdate().GetEnableSelfHealStateStorage());
        reply(true, firstCookie); // A stale success must not acknowledge the current push.
        reply(false, cookie);
        env.AdvanceCurrentTime(relaxTime + TDuration::Seconds(1));
        sample();
        UNIT_ASSERT_VALUES_EQUAL(pushes.size(), 3);
        if (response == ESelfHealReply::Lost) {
            reply(false, cookie, "Current configuration is recommended. Nothing to self-heal.");
        } else {
            reply(true, cookie);
        }
        env.AdvanceCurrentTime(relaxTime + TDuration::Seconds(1));
        sample();
        UNIT_ASSERT_VALUES_EQUAL(pushes.size(), 3);
        env.SetObserverFunc(prevObserver);
    }

    Y_UNIT_TEST(SelfHealStateRetryAfterError) {
        CheckSelfHealStateRetry(true);
    }

    Y_UNIT_TEST(SelfHealStateRetryAfterEnable) {
        CheckSelfHealStateRetry(false);
    }

    Y_UNIT_TEST(SelfHealStateRetryAfterLostReply) {
        CheckSelfHealStateRetry(true, ESelfHealReply::Lost);
    }

    Y_UNIT_TEST(SelfHealStateRetryAfterLegacyAcknowledgement) {
        CheckSelfHealStateRetry(true, ESelfHealReply::LegacyAck);
    }

    Y_UNIT_TEST(SelfHealStateRetryAfterForwarderDisconnect) {
        CheckSelfHealStateRetry(true, ESelfHealReply::Disconnected);
    }

    Y_UNIT_TEST(SelfHealStateStepTimeoutBoundary) {
        CheckSelfHealStateRetry(true, ESelfHealReply::Lost, 599);
        CheckSelfHealStateRetry(true, ESelfHealReply::Lost, 600);
    }

    Y_UNIT_TEST(SelfHealStatePullPreservesPendingPush) {
        const auto relaxTime = TDuration::Seconds(30);
        NKikimrCms::TCmsConfig config;
        auto* selfheal = config.MutableSentinelConfig()->MutableStateStorageSelfHealConfig();
        selfheal->SetEnable(true);
        selfheal->SetNodeGoodStateLimit(3);
        selfheal->SetNodePrettyGoodStateLimit(2);
        selfheal->SetNodeBadStateLimit(3);
        selfheal->SetRelaxTime(relaxTime.GetValue());
        TTestEnv env(8, 4, config);
        const auto edge = env.AllocateEdgeActor();
        const auto nodeId = env.GetFirstNodeId();
        TVector<NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot> pushes;
        ui64 pushCookie = 0;
        auto prevObserver = env.SetObserverFunc(&TTestActorRuntimeBase::DefaultObserverFunc);
        env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRoot::EventType
                    && ev->Sender == env.GetSentinelActor()
                    && ev->Recipient == MakeBlobStorageNodeWardenID(nodeId)) {
                pushCookie = ev->Cookie;
                pushes.push_back(ev->Get<NStorage::TEvNodeConfigInvokeOnRoot>()->Record);
                return TTestActorRuntime::EEventAction::DROP;
            }
            return prevObserver(ev);
        });
        auto checkNodeState = [&](ui32 expected) {
            env.Send(new IEventHandle(env.GetSentinelActor(), edge, new TEvCms::TEvGetSentinelStateRequest));
            auto response = env.GrabEdgeEventRethrow<TEvCms::TEvGetSentinelStateResponse>(edge);
            const auto& states = response->Get()->Record.GetNodesState();
            UNIT_ASSERT_VALUES_EQUAL(states.size(), 8);
            for (const auto& node : states) {
                UNIT_ASSERT_VALUES_EQUAL(node.GetState(), node.GetNodeId() == nodeId ? expected : ui32(ENodeState::GOOD));
            }
        };
        auto sample = [&] {
            env.SetPDiskState({}, NKikimrBlobStorage::TPDiskState::Normal);
        };

        for (ui32 i = 0; i < 3; ++i) {
            sample();
        }
        checkNodeState(ENodeState::GOOD);
        env.AdvanceCurrentTime(relaxTime + TDuration::Seconds(1));
        sample();
        checkNodeState(ENodeState::GOOD);
        UNIT_ASSERT_VALUES_EQUAL(pushes.size(), 1);
        auto acknowledgePush = [&] {
            auto* result = new NStorage::TEvNodeConfigInvokeOnRootResult;
            result->Record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK);
            result->Record.SetSelfHealCompleted(true);
            env.Send(new IEventHandle(env.GetSentinelActor(), MakeBlobStorageNodeWardenID(nodeId), result, 0, pushCookie));
        };
        acknowledgePush();
        pushes.clear();

        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            MockNodes.at(nodeId).Connected = false;
        }
        for (ui32 i : xrange(3)) {
            sample();
            checkNodeState(i == 2 ? ENodeState::BAD : ENodeState::MAY_BE_BAD);
        }
        UNIT_ASSERT(pushes.empty());

        env.Send(new IEventHandle(env.GetSentinelActor(), edge, new NStorage::TEvNodeConfigGetSelfHealState));
        checkNodeState(ENodeState::BAD);
        auto response = env.GrabEdgeEventRethrow<NStorage::TEvNodeConfigInvokeOnRoot>(edge);
        const auto pulled = response->Get()->Record.SerializeAsString();
        response.Reset();
        env.AdvanceCurrentTime(relaxTime - TDuration::Seconds(1));
        sample();
        checkNodeState(ENodeState::BAD);
        UNIT_ASSERT(pushes.empty());
        env.AdvanceCurrentTime(TDuration::Seconds(2));
        sample();
        checkNodeState(ENodeState::BAD);
        UNIT_ASSERT_VALUES_EQUAL(pushes.size(), 1);
        pushes.front().MutableSelfHealNodesStateUpdate()->ClearWaitForCompletion();
        UNIT_ASSERT_VALUES_EQUAL(pushes.front().SerializeAsString(), pulled);
        acknowledgePush();
        env.AdvanceCurrentTime(relaxTime + TDuration::Seconds(1));
        sample();
        checkNodeState(ENodeState::BAD);
        UNIT_ASSERT_VALUES_EQUAL(pushes.size(), 1);
        env.SetObserverFunc(prevObserver);
    }

    Y_UNIT_TEST(Smoke) {
        TTestEnv env(8, 4);
    }

    void TestPDisksWithoutNodes(bool cmsFirst, bool removeAllNodes) {
        TTestEnv env(2, 2);
        // With no nodes to query, the state updater completes on timeout.
        auto prevScheduledFilter = env.SetScheduledEventFilter(&TTestActorRuntimeBase::NopFilterFunc);
        env.SetScheduledEventFilter([prevScheduledFilter](TTestActorRuntimeBase& runtime,
                TAutoPtr<IEventHandle>& ev, TDuration delay, TInstant& deadline) {
            if (ev->GetTypeRewrite() == TEvSentinel::TEvTimeout::EventType) {
                return false;
            }
            return prevScheduledFilter(runtime, ev, delay, deadline);
        });

        const auto originalPDisks = env.GetSentinelPDisks();
        UNIT_ASSERT_VALUES_EQUAL(originalPDisks.size(), 4);
        const ui32 removedNode = env.GetFirstNodeId();

        bool firstResponseReceived = false;
        TAutoPtr<IEventHandle> delayedResponse;
        auto prevObserver = env.SetObserverFunc(&TTestActorRuntimeBase::DefaultObserverFunc);
        env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            const auto action = prevObserver(ev);
            if (action != TTestActorRuntime::EEventAction::PROCESS) {
                return action;
            }

            const bool cmsResponse = ev->GetTypeRewrite() == TEvCms::TEvClusterStateResponse::EventType;
            const bool bscResponse = ev->GetTypeRewrite() == TEvBlobStorage::TEvControllerConfigResponse::EventType
                && ev->Get<TEvBlobStorage::TEvControllerConfigResponse>()->Record.GetResponse().StatusSize()
                && ev->Get<TEvBlobStorage::TEvControllerConfigResponse>()->Record.GetResponse().GetStatus(0).HasBaseConfig();
            if (!cmsResponse && !bscResponse) {
                return action;
            }

            if (cmsResponse) {
                auto* hosts = ev->Get<TEvCms::TEvClusterStateResponse>()->Record.MutableState()->MutableHosts();
                for (int i = hosts->size() - 1; i >= 0; --i) {
                    if (removeAllNodes || hosts->Get(i).GetNodeId() == removedNode) {
                        hosts->DeleteSubrange(i, 1);
                    }
                }
            }

            if (!firstResponseReceived) {
                if (cmsResponse != cmsFirst) {
                    delayedResponse = ev.Release();
                    return TTestActorRuntime::EEventAction::DROP;
                }
                firstResponseReceived = true;
                if (delayedResponse) {
                    env.Send(delayedResponse.Release(), 0, true);
                }
            }
            return action;
        });

        env.UpdateConfig();
        UNIT_ASSERT(firstResponseReceived);
        UNIT_ASSERT(!delayedResponse);
        env.SetObserverFunc(prevObserver);

        // BSC still lists the removed nodes' disks. The state update must not panic.
        env.SetPDiskState({}, NKikimrBlobStorage::TPDiskState::Normal);
        const auto remainingPDisks = env.GetSentinelPDisks();
        UNIT_ASSERT_VALUES_EQUAL(remainingPDisks.size(), removeAllNodes ? 0 : 2);
        for (const auto& id : remainingPDisks) {
            UNIT_ASSERT(id.NodeId != removedNode);
            UNIT_ASSERT(originalPDisks.contains(id));
        }

        // Once CMS reports the nodes again, Sentinel must resume tracking their disks.
        env.UpdateConfig();
        env.SetPDiskState({}, NKikimrBlobStorage::TPDiskState::Normal);
        UNIT_ASSERT(env.GetSentinelPDisks() == originalPDisks);
    }

    Y_UNIT_TEST(PDisksWithoutNodesCMSFirst) {
        TestPDisksWithoutNodes(true, false);
    }

    Y_UNIT_TEST(PDisksWithoutNodesBSCFirst) {
        TestPDisksWithoutNodes(false, false);
    }

    Y_UNIT_TEST(PDisksWithoutAnyNodesCMSFirst) {
        TestPDisksWithoutNodes(true, true);
    }

    Y_UNIT_TEST(PDisksWithoutAnyNodesBSCFirst) {
        TestPDisksWithoutNodes(false, true);
    }

    Y_UNIT_TEST(PDiskUnknownState) {
        TTestEnv env(8, 4);

        const auto reservedStates = TVector<EPDiskState>{
            NKikimrBlobStorage::TPDiskState::Reserved15,
            NKikimrBlobStorage::TPDiskState::Reserved16,
            NKikimrBlobStorage::TPDiskState::Reserved17,
        };

        for (const auto state : reservedStates) {
            const TPDiskID id = env.RandomPDiskID();
            env.SetPDiskState({id}, state);
        }
    }

    Y_UNIT_TEST(PDiskErrorState) {
        TTestEnv env(8, 4);

        for (const EPDiskState state : ErrorStates) {
            const TPDiskID id = env.RandomPDiskID();

            env.SetPDiskState({id}, state, EPDiskStatus::FAULTY);
            env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::ACTIVE);
        }
    }

    Y_UNIT_TEST(PDiskFaultyState) {
        TTestEnv env(8, 4);

        for (const EPDiskState state : FaultyStates) {
            const TPDiskID id = env.RandomPDiskID();

            for (ui32 i = 1; i < DefaultStateLimit; ++i) {
                env.SetPDiskState({id}, state);
            }

            env.SetPDiskState({id}, state, EPDiskStatus::FAULTY);
            env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::ACTIVE);
        }
    }

    Y_UNIT_TEST(PDiskRackGuardHalfRack) {
        TTestEnv env(16, 4); // 16 nodes are distributed into 8 racks, 2 per rack

        for (const EPDiskState state : ErrorStates) {
            auto pdisks = env.PDisksForRandomNode();

            // disks should become INACTIVE immediately after disk is broken
            env.SetPDiskState(pdisks, state, EPDiskStatus::INACTIVE);
            for (ui32 i = 1; i < DefaultErrorStateLimit - 1; ++i) {
                env.SetPDiskState(pdisks, state);
            }
            // for half of rack pdisks is expected to become FAULTY
            env.SetPDiskState(pdisks, state, EPDiskStatus::FAULTY);

            env.SetPDiskState(pdisks, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::INACTIVE);
            for (ui32 i = 1; i < DefaultStateLimit - 1; ++i) {
                env.SetPDiskState(pdisks, NKikimrBlobStorage::TPDiskState::Normal);
            }
            env.SetPDiskState(pdisks, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::ACTIVE);
        }
    }

    Y_UNIT_TEST(PDiskRackGuardFullRack) {
        TTestEnv env(16, 4); // 16 nodes are distributed into 8 racks, 2 per rack

        for (const EPDiskState state : ErrorStates) {
            auto pdisks = env.PDisksForRandomRack();

            // disks should become INACTIVE immediately after disk is broken
            env.SetPDiskState(pdisks, state, EPDiskStatus::INACTIVE);
            for (ui32 i = 1; i < DefaultErrorStateLimit; ++i) {
                env.SetPDiskState(pdisks, state);
            }

            // for full rack pdisks is not expected to become FAULTY, so they become ACTIVE immediatetly
            // after pdisk becomes Normal
            env.SetPDiskState(pdisks, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::ACTIVE);
        }
    }

    Y_UNIT_TEST(PDiskPileGuardHalfPile) {
        TTestEnv env(8, 4);
        env.MockBridgeModePiles(2);

        auto pdisks = env.PDisksForRandomPile();

        // erase exactly half of pile
        std::erase_if(pdisks, [&](TPDiskID id){ return id.NodeId - env.GetFirstNodeId() <= 4; });

        // disks should become INACTIVE immediately after disk is broken
        env.SetPDiskState(pdisks, ErrorStates[0], EPDiskStatus::INACTIVE);
        for (ui32 i = 1; i < DefaultErrorStateLimit - 1; ++i) {
            env.SetPDiskState(pdisks, ErrorStates[0]);
        }
        // for half of pile pdisks are expected to become FAULTY
        env.SetPDiskState(pdisks, ErrorStates[0], EPDiskStatus::FAULTY);

        env.SetPDiskState(pdisks, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::INACTIVE);
        for (ui32 i = 1; i < DefaultStateLimit - 1; ++i) {
            env.SetPDiskState(pdisks, NKikimrBlobStorage::TPDiskState::Normal);
        }
        env.SetPDiskState(pdisks, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::ACTIVE);
    }

    Y_UNIT_TEST(PDiskPileGuardFullPile) {
        TTestEnv env(8, 4);
        env.MockBridgeModePiles(2);

        auto pdisks = env.PDisksForRandomPile();

        // disks should become INACTIVE immediately after disk is broken
        env.SetPDiskState(pdisks, ErrorStates[0], EPDiskStatus::INACTIVE);
        for (ui32 i = 1; i < DefaultErrorStateLimit; ++i) {
            env.SetPDiskState(pdisks, ErrorStates[0]);
        }

        // for full pile pdisks are not expected to become FAULTY, so they become ACTIVE immediately
        // after pdisk becomes Normal
        env.SetPDiskState(pdisks, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::ACTIVE);
    }

    Y_UNIT_TEST(PDiskPileGuardConfig) {
        NKikimrCms::TCmsConfig config;
        config.MutableSentinelConfig()->SetPileRatio(30);
        TTestEnv env(8, 4, config);
        env.MockBridgeModePiles(2);

        auto pdisks = env.PDisksForRandomPile();

        // erase exactly half of pile
        std::erase_if(pdisks, [&](TPDiskID id){ return id.NodeId - env.GetFirstNodeId() <= 4; });

        // disks should become INACTIVE immediately after disk is broken
        env.SetPDiskState(pdisks, ErrorStates[0], EPDiskStatus::INACTIVE);
        for (ui32 i = 1; i < DefaultErrorStateLimit; ++i) {
            env.SetPDiskState(pdisks, ErrorStates[0]);
        }

        // for half of pile pdisks are not expected to become FAULTY because of config,
        // so they become ACTIVE immediatetly after pdisk becomes Normal
        env.SetPDiskState(pdisks, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::ACTIVE);
    }

    Y_UNIT_TEST(PDiskPileGuardWithoutBridgeMode) {
        NKikimrCms::TCmsConfig config;
        config.MutableSentinelConfig()->SetPileRatio(1); // very low ratio
        TTestEnv env(8, 4, config);

        auto pdisks = env.PDisksForRandomNode();

        // disks should become INACTIVE immediately after disk is broken
        env.SetPDiskState(pdisks, ErrorStates[0], EPDiskStatus::INACTIVE);
        for (ui32 i = 1; i < DefaultErrorStateLimit - 1; ++i) {
            env.SetPDiskState(pdisks, ErrorStates[0]);
        }
        // Without bridge mode pdisks are expected to become FAULTY
        env.SetPDiskState(pdisks, ErrorStates[0], EPDiskStatus::FAULTY);

        env.SetPDiskState(pdisks, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::INACTIVE);
        for (ui32 i = 1; i < DefaultStateLimit - 1; ++i) {
            env.SetPDiskState(pdisks, NKikimrBlobStorage::TPDiskState::Normal);
        }
        env.SetPDiskState(pdisks, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::ACTIVE);
    }

    Y_UNIT_TEST(PDiskOfCutOffPileUntouched) {
        TTestEnv env(8, 4);
        env.MockBridgeModePiles(2);

        const auto pdisks = env.PDisksForRandomPile();
        const ui32 pileIndex = pdisks.begin()->NodeId % 2;

        TSet<TPDiskID> requested;
        auto observerHolder = env.AddObserver<TEvBlobStorage::TEvControllerConfigRequest>([&](TEvBlobStorage::TEvControllerConfigRequest::TPtr& event) {
            for (const auto& command : event->Get()->Record.GetRequest().GetCommand()) {
                if (command.HasUpdateDriveStatus()) {
                    const auto& update = command.GetUpdateDriveStatus();
                    const TPDiskID id(update.GetHostKey().GetNodeId(), update.GetPDiskId());
                    if (pdisks.contains(id)) {
                        requested.insert(id);
                    }
                }
            }
        });

        // the pile is disconnected, then removed from the cluster: its drives look bad for longer than it takes to make
        // them FAULTY, but nobody can tell how they are
        for (const auto state : {NKikimrBridge::TClusterState::DISCONNECTED, NKikimrBridge::TClusterState::INACTIVE}) {
            std::vector<NKikimrBridge::TClusterState::EPileState> states(2, NKikimrBridge::TClusterState::SYNCHRONIZED);
            states[pileIndex] = state;
            env.MockBridgeInfo(2, states);
            for (ui32 i = 0; i < DefaultErrorStateLimit + 1; ++i) {
                env.SetPDiskState(pdisks, ErrorStates[0]);
            }
        }
        env.SimulateSleep(TDuration::Minutes(5));

        observerHolder.Remove();
        UNIT_ASSERT_C(requested.empty(), "status of drives of the cut off pile has been changed: " << JoinSeq(", ", requested));

        // once the pile connects back, its drives are judged anew
        env.MockBridgeInfo(2);
        env.SetPDiskState(pdisks, ErrorStates[0], EPDiskStatus::INACTIVE);
    }

    // the change judged while the pile was connected, but not confirmed by BSC, is not retried once the pile is cut off:
    // BSC may have made it already, then the pile may have been removed and its drives made ACTIVE again, and the retry
    // would make them INACTIVE, which keeps the pile from being added back
    Y_UNIT_TEST(PendingChangeOfCutOffPileDropped) {
        TTestEnv env(8, 4);
        env.MockBridgeModePiles(2);
        env.MockBridgeInfo(2);

        const auto pdisks = env.PDisksForRandomPile();
        const ui32 pileIndex = pdisks.begin()->NodeId % 2;
        for (const auto& id : pdisks) {
            env.AddBSCFailures(id, TVector<bool>(100, false)); // BSC never confirms the change
        }

        ui32 numRequested = 0;
        bool allSkipIfPileCutOff = true;
        auto observerHolder = env.AddObserver<TEvBlobStorage::TEvControllerConfigRequest>([&](TEvBlobStorage::TEvControllerConfigRequest::TPtr& event) {
            for (const auto& command : event->Get()->Record.GetRequest().GetCommand()) {
                if (command.HasUpdateDriveStatus()) {
                    const auto& update = command.GetUpdateDriveStatus();
                    if (pdisks.contains(TPDiskID(update.GetHostKey().GetNodeId(), update.GetPDiskId()))) {
                        ++numRequested;
                        allSkipIfPileCutOff &= update.GetSkipIfPileCutOff();
                    }
                }
            }
        });

        env.SetPDiskState(pdisks, ErrorStates[0]);
        env.SimulateSleep(TDuration::Seconds(5));
        UNIT_ASSERT(numRequested);
        UNIT_ASSERT(allSkipIfPileCutOff); // BSC keeps the status if it learns of the cut off first

        std::vector<NKikimrBridge::TClusterState::EPileState> states(2, NKikimrBridge::TClusterState::SYNCHRONIZED);
        states[pileIndex] = NKikimrBridge::TClusterState::DISCONNECTED;
        env.MockBridgeInfo(2, states);
        numRequested = 0;
        env.SimulateSleep(TDuration::Minutes(5));
        observerHolder.Remove();
        UNIT_ASSERT_VALUES_EQUAL(numRequested, 0);

        TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
        TFakeNodeWhiteboardService::BSControllerResponsePatterns.clear();
    }

    Y_UNIT_TEST(PDiskFaultyGuard) {
        ui32 nodes = 2;
        ui32 disksPerShelf = 5;
        ui32 disksPerNode = 2 * disksPerShelf;

        for (auto wholeShelfFailure : {true, false}) {
            NKikimrCms::TCmsConfig config;

            config.MutableSentinelConfig()->SetFaultyPDisksThresholdPerNode(disksPerShelf - 1);
            TTestEnv env(nodes, disksPerNode, config);
            env.SetLogPriority(NKikimrServices::CMS, NLog::PRI_ERROR);

            for (ui32 nodeIdx = 0; nodeIdx < nodes; ++nodeIdx) {
                ui32 badDisks = wholeShelfFailure ? disksPerShelf : disksPerShelf / 2;

                for (ui32 pdiskIdx = 0; pdiskIdx < badDisks - 1; ++pdiskIdx) {
                    const TPDiskID id = env.PDiskId(nodeIdx, pdiskIdx);

                    env.SetPDiskState({id}, FaultyStates[0]);
                }

                // Next disk (last badDisk)
                const TPDiskID id = env.PDiskId(nodeIdx, badDisks);

                bool targetSeenFaulty = false;

                auto observerHolder = env.AddObserver<TEvBlobStorage::TEvControllerConfigRequest>([&](TEvBlobStorage::TEvControllerConfigRequest::TPtr& event) {
                    const auto& request = event->Get()->Record;
                    for (const auto& command : request.GetRequest().GetCommand()) {
                        if (command.HasUpdateDriveStatus()) {
                            const auto& update = command.GetUpdateDriveStatus();
                            ui32 nodeId = update.GetHostKey().GetNodeId();
                            ui32 pdiskId = update.GetPDiskId();

                            if (id.NodeId == nodeId && id.DiskId == pdiskId) {
                                if (update.GetStatus() == NKikimrBlobStorage::EDriveStatus::FAULTY) {
                                    targetSeenFaulty = true;
                                }
                            }
                        }
                    }
                });

                for (ui32 i = 1; i < DefaultErrorStateLimit + 1; ++i) { // More than DefaultErrorStateLimit just to be sure
                    env.SetPDiskState({id}, FaultyStates[0]);
                }

                env.SimulateSleep(TDuration::Minutes(5));

                observerHolder.Remove();

                if (wholeShelfFailure) {
                    UNIT_ASSERT_C(!targetSeenFaulty, "Faulty state should not have been sent to BS controller because whole shelf failed");
                } else {
                    UNIT_ASSERT_C(targetSeenFaulty, "Faulty state should have been sent to BS controller");
                }
            }
        }
    }

    Y_UNIT_TEST(PDiskFaultyGuardWithForced) {
        ui32 nodes = 2;
        ui32 disksPerShelf = 5;
        ui32 disksPerNode = 2 * disksPerShelf;

        NKikimrCms::TCmsConfig config;

        config.MutableSentinelConfig()->SetFaultyPDisksThresholdPerNode(disksPerShelf - 1);
        TTestEnv env(nodes, disksPerNode, config);
        env.SetLogPriority(NKikimrServices::CMS, NLog::PRI_ERROR);

        std::map<ui32, std::set<ui32>> faultyDisks;

        auto observerHolder = env.AddObserver<TEvBlobStorage::TEvControllerConfigRequest>([&](TEvBlobStorage::TEvControllerConfigRequest::TPtr& event) {
            const auto& request = event->Get()->Record;
            for (const auto& command : request.GetRequest().GetCommand()) {
                if (command.HasUpdateDriveStatus()) {
                    const auto& update = command.GetUpdateDriveStatus();
                    ui32 nodeId = update.GetHostKey().GetNodeId();
                    ui32 pdiskId = update.GetPDiskId();

                    faultyDisks[nodeId].insert(pdiskId);
                }
            }
        });

        for (ui32 nodeIdx = 0; nodeIdx < nodes; ++nodeIdx) {
            env.SetNodeFaulty(env.GetNodeId(nodeIdx), true);

            env.SimulateSleep(TDuration::Minutes(5));
        }

        observerHolder.Remove();

        for (ui32 nodeIdx = 0; nodeIdx < nodes; ++nodeIdx) {
            ui32 nodeId = env.GetNodeId(nodeIdx);

            UNIT_ASSERT_VALUES_EQUAL(faultyDisks[nodeId].size(), disksPerNode);
        }
    }

    Y_UNIT_TEST(BSControllerUnresponsive) {
        TTestEnv env(8, 4);
        env.EnableNoisyBSCPipe();

        const TPDiskID id1 = env.RandomPDiskID();
        const TPDiskID id2 = env.RandomPDiskID();
        const TPDiskID id3 = env.RandomPDiskID();

        for (size_t i = 0; i < sizeof(ErrorStates) / sizeof(ErrorStates[0]); ++i) {
            env.AddBSCFailures(id1, {false, true});
            env.AddBSCFailures(id2, {false, false, false, false, false, false});
        }

        for (const EPDiskState state : ErrorStates) {
            env.SetPDiskState({id1, id2, id3}, state, EPDiskStatus::FAULTY);
            env.SetPDiskState({id1, id2, id3}, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::ACTIVE);
        }
    }

    Y_UNIT_TEST(NodeStatusComputer) {
        TNodeStatusComputer computer{
            .BadStateLimit = 5,
            .GoodStateLimit = 5,
            .PrettyGoodStateLimit = 3,
        };
        UNIT_ASSERT(computer.GetCurrentNodeState() == TNodeStatusComputer::ENodeState::GOOD);
        for (ui32 _ : xrange(2)) {
            computer.AddState(TNodeStatusComputer::ENodeState::GOOD);
            UNIT_ASSERT(!computer.Compute());
            UNIT_ASSERT(computer.GetCurrentNodeState() == TNodeStatusComputer::ENodeState::MAY_BE_GOOD);
        }
        for (ui32 _ : xrange(2)) {
            computer.AddState(TNodeStatusComputer::ENodeState::GOOD);
            UNIT_ASSERT(!computer.Compute());
            UNIT_ASSERT(computer.ActualState == TNodeStatusComputer::ENodeState::PRETTY_GOOD);
            UNIT_ASSERT(computer.GetCurrentNodeState() == TNodeStatusComputer::ENodeState::GOOD);
        }
        computer.AddState(TNodeStatusComputer::ENodeState::GOOD);

        UNIT_ASSERT(computer.Compute());
        for (ui32 _ : xrange(4)) {
            UNIT_ASSERT(computer.GetCurrentNodeState() == TNodeStatusComputer::ENodeState::GOOD);
            computer.AddState(TNodeStatusComputer::ENodeState::GOOD);
            UNIT_ASSERT(!computer.Compute());
        }
        for (ui32 _ : xrange(4)) {
            computer.AddState(TNodeStatusComputer::ENodeState::BAD);
            UNIT_ASSERT(!computer.Compute());
            UNIT_ASSERT(computer.GetCurrentNodeState() == TNodeStatusComputer::ENodeState::MAY_BE_BAD);
        }
        computer.AddState(TNodeStatusComputer::ENodeState::BAD);
        UNIT_ASSERT(computer.Compute());
        UNIT_ASSERT(computer.GetCurrentNodeState() == TNodeStatusComputer::ENodeState::BAD);
        for (ui32 _ : xrange(6)) {
            computer.AddState(TNodeStatusComputer::ENodeState::BAD);
            UNIT_ASSERT(!computer.Compute());
            UNIT_ASSERT(computer.GetCurrentNodeState() == TNodeStatusComputer::ENodeState::BAD);
        }
        for (ui32 _ : xrange(6)) {
            computer.AddState(TNodeStatusComputer::ENodeState::GOOD);
            UNIT_ASSERT(!computer.Compute());
            UNIT_ASSERT(computer.GetCurrentNodeState() == TNodeStatusComputer::ENodeState::MAY_BE_GOOD);
            computer.AddState(TNodeStatusComputer::ENodeState::BAD);
            UNIT_ASSERT(!computer.Compute());
            UNIT_ASSERT(computer.GetCurrentNodeState() == TNodeStatusComputer::ENodeState::MAY_BE_BAD);
        }
        for (ui32 _ : xrange(2)) {
            computer.AddState(TNodeStatusComputer::ENodeState::GOOD);
            UNIT_ASSERT(!computer.Compute());
            UNIT_ASSERT(computer.GetCurrentNodeState() == TNodeStatusComputer::ENodeState::MAY_BE_GOOD);
        }
        for (ui32 _ : xrange(2)) {
            computer.AddState(TNodeStatusComputer::ENodeState::GOOD);
            UNIT_ASSERT(!computer.Compute());
            UNIT_ASSERT(computer.ActualState == TNodeStatusComputer::ENodeState::PRETTY_GOOD);
            UNIT_ASSERT(computer.GetCurrentNodeState() == TNodeStatusComputer::ENodeState::GOOD);
        }
        computer.AddState(TNodeStatusComputer::ENodeState::GOOD);
        UNIT_ASSERT(computer.Compute());
        UNIT_ASSERT(computer.GetCurrentNodeState() == TNodeStatusComputer::ENodeState::GOOD);
    }

    Y_UNIT_TEST(InitialDeploymentGracePeriod) {
        NKikimrCms::TCmsConfig config;
        config.MutableSentinelConfig()->SetInitialDeploymentGracePeriod(TDuration::Minutes(10).GetValue());
        TTestEnv env(8, 4, config);

        const TPDiskID id = env.RandomPDiskID();

        Cerr << "...Initializing" << Endl;
        env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::Initial, NKikimrBlobStorage::INACTIVE);

        Cerr << "...Working normally" << Endl;
        env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::Normal, NKikimrBlobStorage::ACTIVE);

        Cerr << "...Disconnected" << Endl;
        env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::NodeDisconnected, NKikimrBlobStorage::INACTIVE);

        Cerr << "...Working normally again" << Endl;
        env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::Normal, NKikimrBlobStorage::ACTIVE);

        Cerr << "...Initial deployment grace period is over" << Endl;
        env.AdvanceCurrentTime(TDuration::Minutes(15));

        Cerr << "...Disconnected" << Endl;
        env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::NodeDisconnected, NKikimrBlobStorage::INACTIVE);

        Cerr << "...Working normally again, but no fast path to ACTIVE" << Endl;
        for (ui32 i = 1; i < DefaultStateLimit; ++i) {
            env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::Normal);
        }
        env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::Normal, EPDiskStatus::ACTIVE);
    }

    Y_UNIT_TEST(PDiskFaultyGuardWithMaintenanceStatusChange) {
        ui32 nodes = 1;
        ui32 disksPerShelf = 5;
        ui32 disksPerNode = disksPerShelf;

        NKikimrCms::TCmsConfig config;
        config.MutableSentinelConfig()->SetEvictVDisksStatus(NKikimrCms::TCmsConfig::TSentinelConfig::MAINTENANCE);
        config.MutableSentinelConfig()->SetFaultyPDisksThresholdPerNode(disksPerShelf - 1);
        config.MutableSentinelConfig()->SetDefaultStateLimit(1);
        TTestEnv env(nodes, disksPerNode, config);
        env.SetLogPriority(NKikimrServices::CMS, NLog::PRI_ERROR);

        const ui32 nodeIdx = 0;
        const ui32 nodeId = env.GetNodeId(nodeIdx);
        const TPDiskID targetId = env.PDiskId(nodeIdx, disksPerShelf - 1);

        env.SetNodeFaulty(nodeId, true);
        env.SimulateSleep(TDuration::Minutes(1));

        bool targetSeenFaulty = false;
        bool targetSeenMaintenanceNoRequest = false;
        auto observerHolder = env.AddObserver<TEvBlobStorage::TEvControllerConfigRequest>([&](TEvBlobStorage::TEvControllerConfigRequest::TPtr& event) {
            const auto& request = event->Get()->Record;
            for (const auto& command : request.GetRequest().GetCommand()) {
                if (command.HasUpdateDriveStatus()) {
                    const auto& update = command.GetUpdateDriveStatus();
                    if (update.GetHostKey().GetNodeId() == targetId.NodeId
                            && update.GetPDiskId() == targetId.DiskId) {
                        if (update.GetStatus() == NKikimrBlobStorage::EDriveStatus::FAULTY) {
                            targetSeenFaulty = true;
                        }
                        if (update.GetMaintenanceStatus() == NKikimrBlobStorage::TMaintenanceStatus::NO_REQUEST) {
                            targetSeenMaintenanceNoRequest = true;
                        }
                    }
                }
            }
        });

        for (ui32 pdiskIdx = 0; pdiskIdx < disksPerShelf; ++pdiskIdx) {
            env.SetPDiskState({env.PDiskId(nodeIdx, pdiskIdx)}, FaultyStates[0]);
        }
        env.SetNodeFaulty(nodeId, false);
        env.SimulateSleep(TDuration::Minutes(5));

        observerHolder.Remove();
        UNIT_ASSERT_C(!targetSeenFaulty,
            "FAULTY must not bypass guardian when maintenance status changes at the same time");
        UNIT_ASSERT_C(targetSeenMaintenanceNoRequest,
            "Maintenance status must still be updated independently when drive status is blocked");
    }

    Y_UNIT_TEST(MaintenanceStatus) {
        NKikimrCms::TCmsConfig cmsConfig;
        cmsConfig.MutableSentinelConfig()->SetEvictVDisksStatus(NKikimrCms::TCmsConfig::TSentinelConfig::MAINTENANCE);
        TTestEnv env(8, 4, cmsConfig);

        const TPDiskID id = env.RandomPDiskID();
        bool maintenanceOnlyReasonSeen = false;
        auto logObserverHolder = env.AddObserver<TCms::TEvPrivate::TEvLogAndSend>([&](TCms::TEvPrivate::TEvLogAndSend::TPtr& event) {
            const auto& logData = event->Get()->LogData;
            if (logData.GetRecordType() != NKikimrCms::TLogRecordData::PDISK_MONITOR_ACTION) {
                return;
            }

            const auto& action = logData.GetPDiskMonitorAction();
            if (action.GetPDiskId().GetNodeId() == id.NodeId
                    && action.GetPDiskId().GetDiskId() == id.DiskId
                    && action.GetCurrentMaintenanceStatus() != action.GetRequiredMaintenanceStatus()) {
                UNIT_ASSERT_VALUES_EQUAL(action.GetReason(), "maintenance only");
                maintenanceOnlyReasonSeen = true;
            }
        });

        bool maintenanceStatusSeen = false;
        auto observerHolder = env.AddObserver<TEvBlobStorage::TEvControllerConfigRequest>([&](TEvBlobStorage::TEvControllerConfigRequest::TPtr& event) {
            const auto& request = event->Get()->Record;
            for (const auto& command : request.GetRequest().GetCommand()) {
                if (command.HasUpdateDriveStatus()) {
                    const auto& update = command.GetUpdateDriveStatus();
                    ui32 nodeId = update.GetHostKey().GetNodeId();
                    ui32 pdiskId = update.GetPDiskId();

                    if (id.NodeId == nodeId && id.DiskId == pdiskId) {
                        if (update.GetMaintenanceStatus() == NKikimrBlobStorage::TMaintenanceStatus::LONG_TERM_MAINTENANCE_PLANNED) {
                            maintenanceStatusSeen = true;
                        }
                    }
                }
            }
        });

        // Set node as faulty which should trigger LONG_TERM_MAINTENANCE_PLANNED status
        env.SetNodeFaulty(id.NodeId, true);
        env.SimulateSleep(TDuration::Minutes(1));

        observerHolder.Remove();
        UNIT_ASSERT_C(maintenanceStatusSeen, "Maintenance status LONG_TERM_MAINTENANCE_PLANNED should have been sent");

        maintenanceStatusSeen = false;
        observerHolder = env.AddObserver<TEvBlobStorage::TEvControllerConfigRequest>([&](TEvBlobStorage::TEvControllerConfigRequest::TPtr& event) {
            const auto& request = event->Get()->Record;
            for (const auto& command : request.GetRequest().GetCommand()) {
                if (command.HasUpdateDriveStatus()) {
                    const auto& update = command.GetUpdateDriveStatus();
                    ui32 nodeId = update.GetHostKey().GetNodeId();
                    ui32 pdiskId = update.GetPDiskId();

                    if (id.NodeId == nodeId && id.DiskId == pdiskId) {
                        if (update.GetMaintenanceStatus() == NKikimrBlobStorage::TMaintenanceStatus::NO_REQUEST) {
                            maintenanceStatusSeen = true;
                        }
                    }
                }
            }
        });

        // Reset faulty marker on the node
        env.SetNodeFaulty(id.NodeId, false);
        env.SimulateSleep(TDuration::Minutes(1));

        observerHolder.Remove();
        UNIT_ASSERT_C(maintenanceStatusSeen, "Maintenance status NO_REQUEST should have been sent after removing faulty marker");
        logObserverHolder.Remove();
        UNIT_ASSERT_C(maintenanceOnlyReasonSeen, "Maintenance-only status changes must have a meaningful reason");
    }

    // CMS does not manage the maintenance status unless that is what VDisks are evicted with
    void CheckMaintenanceStatusIsNotManaged(NKikimrCms::TCmsConfig::TSentinelConfig::EEvictVDisksStatus evictVDisksStatus) {
        NKikimrCms::TCmsConfig cmsConfig;
        cmsConfig.MutableSentinelConfig()->SetEvictVDisksStatus(evictVDisksStatus);
        TTestEnv env(8, 4, cmsConfig);

        // maintenance is requested directly in BSC
        const TPDiskID id1 = env.PDiskId(0, 0);
        const TPDiskID id2 = env.PDiskId(1, 0);
        env.SetBscMaintenanceStatus(id1, EMaintenanceStatus::LONG_TERM_MAINTENANCE_PLANNED);
        env.SetBscMaintenanceStatus(id2, EMaintenanceStatus::NO_NEW_VDISKS);

        ui32 driveStatusUpdates = 0;
        auto observerHolder = env.AddObserver<TEvBlobStorage::TEvControllerConfigRequest>([&](TEvBlobStorage::TEvControllerConfigRequest::TPtr& event) {
            if (event->Sender != env.GetSentinelActor()) {
                return;
            }
            for (const auto& command : event->Get()->Record.GetRequest().GetCommand()) {
                if (!command.HasUpdateDriveStatus()) {
                    continue;
                }
                ++driveStatusUpdates;
                UNIT_ASSERT_VALUES_EQUAL_C(command.GetUpdateDriveStatus().GetMaintenanceStatus(), EMaintenanceStatus::NOT_SET,
                    "Sentinel must not touch the maintenance status it does not manage");
            }
        });

        // Sentinel learns the maintenance status of a PDisk upon discovering the PDisk; that was when it used to
        // reset the status
        env.RestartSentinel();
        env.SetPDiskState({id1}, NKikimrBlobStorage::TPDiskState::Normal);
        env.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(driveStatusUpdates, 0);

        // drive status is changed without touching the maintenance status
        env.SetPDiskState({id1}, ErrorStates[0], EPDiskStatus::INACTIVE);
        env.SetPDiskState({id2}, ErrorStates[0], EPDiskStatus::INACTIVE);
        UNIT_ASSERT(driveStatusUpdates > 0);

        // and so it is with the faulty marker
        env.SetNodeFaulty(id1.NodeId, true);
        env.SetNodeFaulty(id2.NodeId, true);
        env.SetPDiskState({id1}, ErrorStates[0]);
        env.SimulateSleep(TDuration::Seconds(1));

        observerHolder.Remove();
    }

    Y_UNIT_TEST(MaintenanceStatusNotManaged) {
        CheckMaintenanceStatusIsNotManaged(NKikimrCms::TCmsConfig::TSentinelConfig::FAULTY);
        CheckMaintenanceStatusIsNotManaged(NKikimrCms::TCmsConfig::TSentinelConfig::DISABLED);
    }

    // at least one request has been made, and all of them are for the status expected
    void CheckMaintenanceRequested(const TVector<EMaintenanceStatus::E>& requested, EMaintenanceStatus::E expected) {
        UNIT_ASSERT_C(!requested.empty(), "Maintenance status " << expected << " has not been requested");
        for (const auto status : requested) {
            UNIT_ASSERT_VALUES_EQUAL(status, expected);
        }
    }

    Y_UNIT_TEST(MaintenanceStatusResetAfterRestart) {
        NKikimrCms::TCmsConfig cmsConfig;
        cmsConfig.MutableSentinelConfig()->SetEvictVDisksStatus(NKikimrCms::TCmsConfig::TSentinelConfig::MAINTENANCE);
        TTestEnv env(8, 4, cmsConfig);

        const TPDiskID id = env.PDiskId(0, 0);

        TVector<EMaintenanceStatus::E> requested;
        auto observerHolder = env.ObserveMaintenanceRequests(id, requested);

        // BSC has the status while the node has no marker: either someone else has set it, or CMS was restarted before
        // it withdrew its own request. CMS manages the status when VDisks are evicted with it, so the status is reset
        // in both cases.
        env.SetBscMaintenanceStatus(id, EMaintenanceStatus::LONG_TERM_MAINTENANCE_PLANNED);
        env.RestartSentinel();
        env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::Normal);
        env.SimulateSleep(TDuration::Seconds(1));
        CheckMaintenanceRequested(requested, EMaintenanceStatus::NO_REQUEST);

        observerHolder.Remove();
    }

    Y_UNIT_TEST(MaintenanceStatusWithdrawnIfEvictionModeChanged) {
        NKikimrCms::TCmsConfig cmsConfig;
        cmsConfig.MutableSentinelConfig()->SetEvictVDisksStatus(NKikimrCms::TCmsConfig::TSentinelConfig::MAINTENANCE);
        TTestEnv env(8, 4, cmsConfig);

        const TPDiskID id = env.PDiskId(0, 0);

        TVector<EMaintenanceStatus::E> requested;
        auto observerHolder = env.ObserveMaintenanceRequests(id, requested);

        // CMS requests maintenance for the PDisks of the node with the faulty marker
        env.SetNodeFaulty(id.NodeId, true);
        env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::Normal);
        env.SimulateSleep(TDuration::Seconds(1));
        CheckMaintenanceRequested(requested, EMaintenanceStatus::LONG_TERM_MAINTENANCE_PLANNED);
        requested.clear();

        // VDisks are not evicted with the maintenance status anymore, so the request is withdrawn
        env.SetEvictVDisksStatus(EEvictVDisksStatus::Faulty);
        env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::Normal);
        env.SimulateSleep(TDuration::Seconds(1));
        CheckMaintenanceRequested(requested, EMaintenanceStatus::NO_REQUEST);

        // and nothing else is requested once the marker is gone
        env.SetNodeFaulty(id.NodeId, false);
        env.SetPDiskState({id}, NKikimrBlobStorage::TPDiskState::Normal);
        env.SimulateSleep(TDuration::Seconds(1));
        CheckMaintenanceRequested(requested, EMaintenanceStatus::NO_REQUEST);

        observerHolder.Remove();
    }
} // TSentinelTests

}
