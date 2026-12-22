#include "bridge_common.h"
#include "bridge_pile_ops.h"

#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/nodewarden/distconf.h>
#include <ydb/library/testlib/helpers.h>

#include <util/system/type_name.h>

#include <algorithm>
#include <array>

using namespace NBridgeTest;

namespace {

    // holds storage configs sent to BSC, keeping the latest one, so that BSC doesn't learn of cluster state changes (as
    // if it was restarting or slow) until they are released; parts of its groups in the piles that leave and get back
    // keep the SYNCED stage of their previous sync meanwhile
    class TBscConfigHold {
        TEnvironmentSetup& Env;
        bool Holding = false;
        std::unique_ptr<IEventHandle> Held;
        ui32 HeldNodeId = 0;

    public:
        explicit TBscConfigHold(TEnvironmentSetup& env)
            : Env(env)
        {}

        void Start() {
            Holding = true;
        }

        bool Filter(ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (Holding && ev->GetTypeRewrite() == TEvNodeWardenStorageConfig::EventType) {
                if (IActor *actor = Env.Runtime->GetActor(ev->GetRecipientRewrite()); actor &&
                        TypeName(*actor).Contains("TBlobStorageController")) {
                    Held = std::move(ev);
                    HeldNodeId = nodeId;
                    return false;
                }
            }
            return true;
        }

        void Release() {
            Holding = false;
            UNIT_ASSERT(Held);
            const TActorId recipient = Held->GetRecipientRewrite();
            Env.Runtime->Send(IEventHandle::Create(recipient, Held->Sender, Held->ReleaseBase().Release()), HeldNodeId);
            Held.reset();
        }
    };

    // the part of the bridged group in the pile, as BSC knows it
    NKikimrBridge::TGroupState::TPile GetPart(TEnvironmentSetup& env, ui32 groupId, ui32 pileIndex) {
        const auto info = GetGroupInfo(env, groupId);
        const auto *pile = NBridge::GetGroupPile(info.GetBridgeGroupState(), TBridgePileId::FromPileIndex(pileIndex));
        UNIT_ASSERT_C(pile, info.DebugString());
        return *pile;
    }

    // holds the commits finishing the sync of the static group parts of pile 1, so the pile stays NOT_SYNCHRONIZED_2
    // after BSC has synced the dynamic group parts and cleared UnsyncedBSC
    class TStaticSyncFinishHold {
        TEnvironmentSetup& Env;
        bool Holding = true;
        std::vector<std::pair<std::unique_ptr<IEventHandle>, ui32>> Held;

    public:
        explicit TStaticSyncFinishHold(TEnvironmentSetup& env)
            : Env(env)
        {}

        bool Filter(ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (Holding && ev->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRoot::EventType) {
                const auto& record = ev->Get<NStorage::TEvNodeConfigInvokeOnRoot>()->Record;
                if (record.HasUpdateBridgeGroupInfo()) {
                    const auto& cmd = record.GetUpdateBridgeGroupInfo();
                    const auto *pile = NBridge::GetGroupPile(cmd.GetBridgeGroupInfo().GetBridgeGroupState(),
                        TBridgePileId::FromPileIndex(1));
                    if (pile && pile->GetStage() == NKikimrBridge::TGroupState::SYNCED) {
                        Held.emplace_back(std::move(ev), nodeId);
                        return false;
                    }
                }
            }
            return true;
        }

        void Release() {
            UNIT_ASSERT(!Held.empty());
            Holding = false;
            for (auto& [ev, nodeId] : std::exchange(Held, {})) {
                Env.Runtime->Send(IEventHandle::Create(ev->GetRecipientRewrite(), ev->Sender, ev->ReleaseBase().Release(), 0,
                    ev->Cookie), nodeId);
            }
        }
    };

    // take pile 1 out, write, and rejoin it; returns when BSC has synced the dynamic group parts of the pile and
    // reported it, while the pile stays NOT_SYNCHRONIZED_2 waiting for its static group parts held by the filter
    void RejoinUntilDynamicPartsSynced(TEnvironmentSetup& env, TDataChecker& checker, ui32 groupId, ui32 nodeId) {
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(10));
        checker.Write(groupId, nodeId); // reaches pile 0 only

        SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1); // rejoin
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);
        checker.Write(groupId, nodeId); // reaches both piles, the part of pile 1 is resynced by BSC

        NKikimrBlobStorage::TStorageConfig config;
        WaitUntil(env, [&] {
            config = QueryStorageConfig(env);
            for (const auto& pss : config.GetClusterStateDetails().GetPileSyncState()) {
                if (TBridgePileId::FromProto(&pss,
                        &NKikimrBridge::TClusterStateDetails::TPileSyncState::GetBridgePileId) ==
                        TBridgePileId::FromPileIndex(1)) {
                    return !pss.GetUnsyncedBSC();
                }
            }
            return false;
        }, "BSC report of the pile sync", [&] { return config.GetClusterStateDetails().DebugString(); });
        UNIT_ASSERT_EQUAL(GetPileState(env, 1), NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);
        UNIT_ASSERT_EQUAL(GetPart(env, groupId, 1).GetStage(), NKikimrBridge::TGroupState::SYNCED);
    }

    // VDisks of the group, as BSC knows them
    std::vector<NKikimrBlobStorage::TBaseConfig::TVSlot> GetGroupVSlots(TEnvironmentSetup& env, ui32 groupId) {
        std::vector<NKikimrBlobStorage::TBaseConfig::TVSlot> res;
        const auto baseConfig = env.FetchBaseConfig();
        for (const auto& vslot : baseConfig.GetVSlot()) {
            if (vslot.GetGroupId() == groupId) {
                res.push_back(vslot);
            }
        }
        UNIT_ASSERT(!res.empty());
        return res;
    }

    // the request with the checks of the failure model off, like the viewer's evict with force=true makes
    NKikimrBlobStorage::TConfigRequest MakeForcedRequest() {
        NKikimrBlobStorage::TConfigRequest request;
        request.SetIgnoreDegradedGroupsChecks(true);
        request.SetIgnoreDisintegratedGroupsChecks(true);
        request.SetIgnoreGroupFailModelChecks(true);
        return request;
    }

    // the evict with donor mode suppressed, so the new VDisk is empty and has nothing to restore its data from but the
    // other VDisks of the group
    void AddForcedReassign(NKikimrBlobStorage::TConfigRequest& request,
            const NKikimrBlobStorage::TBaseConfig::TVSlot& vslot) {
        auto *reassign = request.AddCommand()->MutableReassignGroupDisk();
        reassign->SetGroupId(vslot.GetGroupId());
        reassign->SetGroupGeneration(vslot.GetGroupGeneration());
        reassign->SetFailRealmIdx(vslot.GetFailRealmIdx());
        reassign->SetFailDomainIdx(vslot.GetFailDomainIdx());
        reassign->SetVDiskIdx(vslot.GetVDiskIdx());
        reassign->SetSuppressDonorMode(true);
    }

    void CheckRefusedAsDataLoss(const NKikimrBlobStorage::TConfigResponse& response) {
        UNIT_ASSERT_C(!response.GetSuccess(), "the change losing the data of the part is accepted");
        UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(), "unable to restore its data from its pile");
    }

    TEnvironmentSetup::TSettings MakeTwoPileSettings(TBlobStorageGroupType::EErasureSpecies erasure =
            TBlobStorageGroupType::Erasure4Plus2Block) {
        return {
            .NodeCount = 16,
            .Erasure = erasure,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        };
    }

    void CheckAssimilateWithSuspendedSource(bool reverse, bool nonempty) {
        TEnvironmentSetup env(MakeTwoPileSettings());
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto pileGroups = GetPileGroups(env, groupId);
        const TString data = "acknowledged after source suspension";
        const TLogoBlobID missing(100500, 1, reverse ? 2 : 1, 0, data.size(), 0);
        const TLogoBlobID old(100500, 1, reverse ? 1 : 2, 0, data.size(), 0);
        auto put = [&](ui32 nodeId, const TLogoBlobID& id) {
            const auto edge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
            });
            UNIT_ASSERT_VALUES_EQUAL(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge)->Get()->Status,
                NKikimrProto::OK);
        };
        const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(missing, 0, 0, TInstant::Max(),
                NKikimrBlobStorage::FastRead));
        });
        UNIT_ASSERT_VALUES_EQUAL(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false)->Get()->Status,
            NKikimrProto::OK);
        if (nonempty) {
            put(1, old);
        }
        auto state = QueryStorageConfig(env).GetClusterState();
        TBridgePileId::FromPileIndex(1).CopyToProto(&state, &NKikimrBridge::TClusterState::SetPrimaryPile);
        TBridgePileId::FromPileIndex(1).CopyToProto(&state, &NKikimrBridge::TClusterState::SetPromotedPile);
        state.SetGeneration(state.GetGeneration() + 1);
        const auto promoted = InvokeDistconf(env, [&](auto& record) {
            record.MutableSwitchBridgeClusterState()->MutableNewClusterState()->CopyFrom(state);
        });
        UNIT_ASSERT_EQUAL_C(promoted.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            promoted.GetErrorReason());
        env.Sim(TDuration::Seconds(10));

        const auto proxy = env.Runtime->GetNode(1)->ActorSystem->LookupLocalService(MakeBlobStorageProxyID(groupId));
        TBscConfigHold bscHold(env);
        bscHold.Start();
        bool sourceAnswered = false;
        std::map<ui64, ui32> pilesByCookie;
        std::unique_ptr<IEventHandle> held;
        std::unique_ptr<IEventHandle> result;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvNodeWardenStorageConfig::EventType && ev->GetRecipientRewrite() == proxy) {
                return false; // this reader continues to consider both piles synchronized
            }
            if (ev->GetRecipientRewrite() == edge && ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilateResult) {
                UNIT_ASSERT(!result);
                result = std::move(ev);
                return false;
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilate && ev->Sender == proxy) {
                for (ui32 pile : {0, 1}) {
                    if (ev->Recipient == MakeBlobStorageProxyID(pileGroups[pile])) {
                        pilesByCookie.emplace(ev->Cookie, pile);
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilateResult &&
                    ev->GetRecipientRewrite() == proxy && pilesByCookie.contains(ev->Cookie)) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get<TEvBlobStorage::TEvAssimilateResult>()->Status, NKikimrProto::OK);
                if (pilesByCookie.at(ev->Cookie) == 0) {
                    sourceAnswered = true;
                } else {
                    UNIT_ASSERT(!held);
                    held = std::move(ev);
                    return false;
                }
            }
            return bscHold.Filter(nodeId, ev);
        };
        SwitchPileState(env, 0, NKikimrBridge::TClusterState::SUSPENDED);
        env.Sim(TDuration::Seconds(10));
        put(9, missing);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromPileGroup(env, pileGroups[0], 1, missing, data), NKikimrProto::NODATA);

        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvAssimilate>(
                std::nullopt, std::nullopt, std::nullopt, true, reverse));
        });
        WaitUntil(env, [&] { return sourceAnswered && held; }, "both inventory replies", TDuration::MilliSeconds(10), 100);
        UNIT_ASSERT_C(!result, "stale source completed the inventory before the participating pile answered");
        const auto cookie = held->Cookie;
        pilesByCookie.erase(cookie); // release the participating pile's actual response once
        env.Runtime->Send(held.release(), 1);
        WaitUntil(env, [&] { return bool(result); }, "merged inventory", TDuration::MilliSeconds(10), 100);
        const auto *msg = result->Get<TEvBlobStorage::TEvAssimilateResult>();
        UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
        UNIT_ASSERT_C(std::ranges::any_of(msg->Blobs, [&](const auto& blob) { return blob.Id == missing; }),
            "inventory omitted an acknowledged live blob");
        UNIT_ASSERT_VALUES_EQUAL(msg->Blobs.size(), nonempty ? 2 : 1);
        env.Runtime->FilterFunction = {};
    }

    void CheckNewGroupWaitsForClusterState(bool duringSync) {
        TEnvironmentSetup env(MakeTwoPileSettings());
        CreatePoolAndGetGroup(env);
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(30));

        constexpr ui32 staleNodeId = 3;
        TStaticSyncFinishHold staticHold(env);
        bool holdWriter = true;
        std::unique_ptr<IEventHandle> heldConfig;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (duringSync && !staticHold.Filter(nodeId, ev)) {
                return false;
            }
            if (holdWriter && nodeId == staleNodeId && ev->GetTypeRewrite() == TEvNodeWardenStorageConfig::EventType) {
                const auto *recipient = env.Runtime->GetActor(ev->GetRecipientRewrite());
                const auto *msg = ev->Get<TEvNodeWardenStorageConfig>();
                if (recipient && TypeName(*recipient).Contains("TNodeWarden") &&
                        msg->Config && msg->Config->HasClusterState() &&
                        NBridge::PileStateTraits(msg->Config->GetClusterState().GetPerPileState(1)).RequiresDataQuorum) {
                    heldConfig = std::move(ev);
                    return false;
                }
            }
            return true;
        };
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        WaitForPileState(env, 1, duringSync ? NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2
            : NKikimrBridge::TClusterState::SYNCHRONIZED);
        WaitUntil(env, [&] { return bool(heldConfig); }, "withheld writer cluster state", TDuration::Seconds(1), 60);

        CreateAnotherPool(env, 2);
        env.Sim(TDuration::Seconds(30));
        const auto baseConfig = env.FetchBaseConfig();
        std::optional<ui32> groupId;
        for (const auto *group : GetPoolGroups(baseConfig, 2)) {
            if (group->GetIsProxyGroup()) {
                groupId = group->GetGroupId();
            }
        }
        UNIT_ASSERT(groupId);
        const auto pileGroups = GetPileGroups(env, *groupId);
        UNIT_ASSERT_VALUES_EQUAL(pileGroups.size(), 2);
        const auto groupInfo = GetGroupInfo(env, *groupId);
        const TString data = "new group write from a node with stale cluster state";
        auto putAndCheck = [&](ui32 step, bool mustSucceed) {
            const TLogoBlobID id(100500, 1, step, 0, data.size(), 0);
            const auto edge = env.Runtime->AllocateEdgeActor(staleNodeId, __FILE__, __LINE__);
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, *groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data,
                    env.Runtime->GetClock() + TDuration::Seconds(30)));
            });
            auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false,
                env.Runtime->GetClock() + TDuration::Seconds(40));
            UNIT_ASSERT(result);
            if (mustSucceed) {
                UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
            }
            if (result->Get()->Status == NKikimrProto::OK) {
                for (ui32 pile : {0, 1}) {
                    UNIT_ASSERT_VALUES_EQUAL_C(ReadFromPileGroup(env, pileGroups[pile], 1 + 8 * pile, id, data),
                        NKikimrProto::OK, "acknowledged write skipped pile " << pile);
                }
            }
        };
        putAndCheck(1, false);
        UNIT_ASSERT_VALUES_EQUAL(groupInfo.GetBridgeGroupState().GetClusterStateGeneration(),
            QueryStorageConfig(env).GetClusterState().GetGeneration());

        holdWriter = false;
        env.Runtime->Send(heldConfig.release(), staleNodeId);
        env.Sim(TDuration::Seconds(1));
        putAndCheck(2, true);
        if (duringSync) {
            staticHold.Release();
            WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        }
        env.Runtime->FilterFunction = {};
    }

    // the nodes of pile 2 know the newest cluster state, but not the group states made since pile 1 started to get synced;
    // the only part to ask by the group state they have is the one of pile 2, which is still being synced and lacks the
    // last blob; the read must not take its answer, and has to wait for the newer group state
    template<typename TResult>
    void CheckReadWaitsForTrustedPile(const std::function<IEventBase*(const TLogoBlobID& last)>& makeRequest,
            const std::function<void(const TResult& result, const TLogoBlobID& last, const TString& data)>& check) {
        TEnvironmentSetup env({
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        });
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto pileGroups = GetPileGroups(env, groupId);
        UNIT_ASSERT_VALUES_EQUAL(pileGroups.size(), 3);
        constexpr ui32 nodeId = 17; // the first node of pile 2

        TDataChecker checker(env);
        checker.Write(groupId, nodeId); // reaches every pile
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        SwitchPileState(env, 2, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(10));
        checker.Write(groupId); // reaches pile 0 only
        const TLogoBlobID id = std::get<1>(checker.GetWritten().back());
        const TString data = std::get<2>(checker.GetWritten().back());

        TFilterChain chain(env);
        auto& copying = chain.AddHold([&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvBlobStorage::EvPut && ev.HasEvent() &&
                ev.Recipient == MakeBlobStorageProxyID(pileGroups[2]) &&
                ev.Get<TEvBlobStorage::TEvPut>()->WriteSource == TWriteSource::SyncerMergePut;
        });
        SwitchPileState(env, 2, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        copying.WaitForHeld();
        env.Sim(TDuration::Seconds(10)); // let the nodes know the group state
        UNIT_ASSERT_EQUAL(GetPart(env, groupId, 0).GetStage(), NKikimrBridge::TGroupState::SYNCED);
        UNIT_ASSERT_EQUAL(GetPart(env, groupId, 1).GetStage(), NKikimrBridge::TGroupState::BLOCKS);
        UNIT_ASSERT_EQUAL(GetPart(env, groupId, 2).GetStage(),
            NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA);

        // group states come both from BSC and from the cache of distconf
        auto& groupStates = chain.AddHold([](IEventHandle& ev) {
            return nodeId <= ev.Recipient.NodeId() &&
                (ev.GetTypeRewrite() == TEvBlobStorage::EvControllerNodeServiceSetUpdate ||
                    ev.GetTypeRewrite() == TEvBlobStorage::EvNodeWardenQueryCacheResult);
        });
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);

        // pile 0 fails over to pile 1
        auto clusterState = QueryStorageConfig(env).GetClusterState();
        TBridgePileId::FromPileIndex(1).CopyToProto(&clusterState, &NKikimrBridge::TClusterState::SetPrimaryPile);
        TBridgePileId::FromPileIndex(1).CopyToProto(&clusterState, &NKikimrBridge::TClusterState::SetPromotedPile);
        clusterState.SetPerPileState(0, NKikimrBridge::TClusterState::SUSPENDED);
        clusterState.SetGeneration(clusterState.GetGeneration() + 1);
        const auto switched = InvokeDistconf(env, [&](auto& record) {
            record.MutableSwitchBridgeClusterState()->MutableNewClusterState()->CopyFrom(clusterState);
        });
        UNIT_ASSERT_EQUAL_C(switched.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            switched.GetErrorReason());
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT(groupStates.HasHeld());
        UNIT_ASSERT_EQUAL(GetPileState(env, 2), NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);

        const TActorId edge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, makeRequest(id));
        });
        auto res = env.WaitForEdgeActorEvent<TResult>(edge, false, env.Runtime->GetClock() + TDuration::Seconds(1));
        UNIT_ASSERT_C(!res, "read answered by the part being synced: " << res->Get()->ToString());

        groupStates.Release();
        res = env.WaitForEdgeActorEvent<TResult>(edge, false);
        check(*res->Get(), id, data);
    }

} // anonymous

Y_UNIT_TEST_SUITE(BridgeStaleParts) {

    Y_UNIT_TEST(DiscoverWaitsForTrustedPile) {
        CheckReadWaitsForTrustedPile<TEvBlobStorage::TEvDiscoverResult>([](const TLogoBlobID& last) {
            return NActors::NewEvent<TEvBlobStorage::TEvDiscover>(last.TabletID(), 0, /*readBody=*/ true,
                /*discoverBlockedGeneration=*/ false, TInstant::Max(), 0, /*fromLeader=*/ true);
        }, [](const auto& result, const TLogoBlobID& last, const TString& data) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.Status, NKikimrProto::OK, result.ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.Id, last);
            UNIT_ASSERT_VALUES_EQUAL(result.Buffer, data);
        });
    }

    Y_UNIT_TEST(RangeWithRestoreWaitsForTrustedPile) {
        CheckReadWaitsForTrustedPile<TEvBlobStorage::TEvRangeResult>([](const TLogoBlobID& last) {
            return NActors::NewEvent<TEvBlobStorage::TEvRange>(last.TabletID(), TLogoBlobID(last.TabletID(), 0, 0, 0, 0, 0),
                last, /*mustRestoreFirst=*/ true, TInstant::Max());
        }, [](const auto& result, const TLogoBlobID& last, const TString& data) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.Status, NKikimrProto::OK, result.ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(result.Responses.size(), 2, result.ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.Responses.back().Id, last);
            UNIT_ASSERT_VALUES_EQUAL(result.Responses.back().Buffer, data);
        });
    }

    Y_UNIT_TEST(GetWithRestoreWaitsForTrustedPile) {
        CheckReadWaitsForTrustedPile<TEvBlobStorage::TEvGetResult>([](const TLogoBlobID& last) {
            return NActors::NewEvent<TEvBlobStorage::TEvGet>(last, 0, 0, TInstant::Max(), NKikimrBlobStorage::FastRead,
                /*mustRestoreFirst=*/ true);
        }, [](const auto& result, const TLogoBlobID& /*last*/, const TString& data) {
            CheckGetResult(result, data);
        });
    }

    Y_UNIT_TEST_TWIN(AssimilateWaitsForCompleteInventory, reverse) {
        CheckAssimilateWithSuspendedSource(reverse, false);
    }

    Y_UNIT_TEST_TWIN(AssimilateMergesNonemptyStaleInventory, reverse) {
        CheckAssimilateWithSuspendedSource(reverse, true);
    }

    Y_UNIT_TEST(ResyncRestartsWhenItsSourceIsSuspended) {
        TEnvironmentSetup env({
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        });
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto groups = GetPileGroups(env, groupId);
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(30));

        TBscConfigHold bscHold(env);
        enum { WAIT_BARRIER_SCAN, WAIT_BLOB_SCAN, HELD, RELEASED } scan = WAIT_BARRIER_SCAN;
        TActorId syncer;
        std::unique_ptr<IEventHandle> heldScan;
        ui32 scanNode = 0;
        bool sourceScanned = false;
        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (!bscHold.Filter(node, ev)) {
                return false;
            }
            if (scan == HELD && ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilateResult &&
                    ev->GetRecipientRewrite() == syncer) {
                sourceScanned = true;
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilate &&
                    ev->Recipient == MakeBlobStorageProxyID(groups[1])) {
                const auto *msg = ev->Get<TEvBlobStorage::TEvAssimilate>();
                if (scan == WAIT_BARRIER_SCAN && msg->SkipBlocksUpTo && !msg->SkipBarriersUpTo && msg->SkipBlobsUpTo) {
                    scan = WAIT_BLOB_SCAN;
                } else if (scan == WAIT_BLOB_SCAN && msg->SkipBlocksUpTo && msg->SkipBarriersUpTo && !msg->SkipBlobsUpTo) {
                    syncer = ev->Sender;
                    heldScan = std::move(ev);
                    scanNode = node;
                    scan = HELD;
                    return false;
                }
            }
            return true;
        };
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        WaitUntil(env, [&] { return sourceScanned; }, "old source metadata scanned", TDuration::Seconds(1), 600);
        bscHold.Start();
        auto state = QueryStorageConfig(env).GetClusterState();
        TBridgePileId::FromPileIndex(2).CopyToProto(&state, &NKikimrBridge::TClusterState::SetPrimaryPile);
        TBridgePileId::FromPileIndex(2).CopyToProto(&state, &NKikimrBridge::TClusterState::SetPromotedPile);
        state.SetGeneration(state.GetGeneration() + 1);
        const auto promoted = InvokeDistconf(env, [&](auto& record) {
            record.MutableSwitchBridgeClusterState()->MutableNewClusterState()->CopyFrom(state);
        });
        UNIT_ASSERT_EQUAL_C(promoted.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            promoted.GetErrorReason());
        SwitchPileState(env, 0, NKikimrBridge::TClusterState::SUSPENDED);
        env.Sim(TDuration::Seconds(10));

        // The pre-DATA target and the suspended source both miss this acknowledged write. No Keep is issued.
        TDataChecker checker(env);
        checker.Write(groupId, 17);
        CheckPileData(env, checker, 2, 17);
        scan = RELEASED;
        env.Runtime->Send(heldScan.release(), scanNode);
        WaitUntil(env, [&] { return GetPart(env, groupId, 1).GetStage() == NKikimrBridge::TGroupState::SYNCED; },
            "target completion using the old source");
        UNIT_ASSERT(GetPileState(env, 1) == NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);

        bscHold.Release();
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        env.Runtime->FilterFunction = {};
        CheckPileData(env, checker, 1, 9);
    }

    // the pile gets back while BSC doesn't know it has been out: the part of the pile is SYNCED by its previous sync, but
    // lacks the data written meanwhile; the bridge proxy must not take its reply as the answer
    Y_UNIT_TEST(StaleSyncedPartNotTrusted) {
        TEnvironmentSetup env(MakeLocalPileFirstSettings(false));
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto pileGroups = GetPileGroups(env, groupId);
        UNIT_ASSERT_VALUES_EQUAL(pileGroups.size(), 2);

        constexpr ui32 nodeId = 2; // node of the pile staying connected
        TBscConfigHold bscHold(env);
        bool holdPrimaryReads = false;
        std::vector<std::unique_ptr<IEventHandle>> heldReads;
        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (holdPrimaryReads && node == nodeId && ev->GetTypeRewrite() == TEvBlobStorage::TEvGet::EventType &&
                    ev->Recipient == MakeBlobStorageProxyID(pileGroups[0])) {
                heldReads.push_back(std::move(ev));
                return false;
            }
            return bscHold.Filter(node, ev);
        };

        TDataChecker checker(env);
        checker.Write(groupId, nodeId);

        bscHold.Start();
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(10));
        checker.Write(groupId, nodeId); // reaches pile 0 only
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);
        env.Sim(TDuration::Seconds(10)); // let the node know the cluster state
        UNIT_ASSERT_EQUAL(GetPart(env, groupId, 1).GetStage(), NKikimrBridge::TGroupState::SYNCED); // not reset by BSC

        // the synchronized pile answers late
        holdPrimaryReads = true;
        const auto& written = checker.GetWritten().back();
        UNIT_ASSERT_VALUES_EQUAL(std::get<0>(written), groupId);
        const TLogoBlobID id = std::get<1>(written);
        const TString data = std::get<2>(written);
        const TActorId edge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
                NKikimrBlobStorage::FastRead));
        });
        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false,
            env.Runtime->GetClock() + TDuration::Seconds(1));
        UNIT_ASSERT_C(!res, "read answered by the part of the pile that has been out: " << res->Get()->ToString());
        UNIT_ASSERT(!heldReads.empty());

        holdPrimaryReads = false;
        for (auto& ev : std::exchange(heldReads, {})) {
            env.Runtime->Send(ev.release(), nodeId);
        }
        res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false);
        CheckGetResult(*res->Get(), data);

        // BSC learns of the cluster state, the pile gets synced
        bscHold.Release();
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        checker.CheckAll(nodeId);
        CheckPileData(env, checker, 1, 9);
    }

    // the group created while the pile is out gets the part in the pile which misses writes; the part has to be synced
    // when the pile gets back, rather than be SYNCED from the very beginning
    Y_UNIT_TEST(GroupCreatedWhilePileOut) {
        TEnvironmentSetup env(MakeTwoPileSettings());
        CreatePoolAndGetGroup(env);

        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(30));
        CreateAnotherPool(env, 2);
        env.Sim(TDuration::Seconds(30));
        std::optional<ui32> groupId;
        const auto baseConfig = env.FetchBaseConfig(); // groups are referenced by pointers
        for (const auto *group : GetPoolGroups(baseConfig, 2)) {
            if (group->GetIsProxyGroup()) {
                groupId = group->GetGroupId();
            }
        }
        UNIT_ASSERT(groupId);

        const auto part = GetPart(env, *groupId, 1);
        UNIT_ASSERT_UNEQUAL_C(part.GetStage(), NKikimrBridge::TGroupState::SYNCED, part.DebugString());
        const auto config = QueryStorageConfig(env);
        std::optional<ui64> becameUnsyncedGeneration;
        for (const auto& pss : config.GetClusterStateDetails().GetPileSyncState()) {
            if (TBridgePileId::FromProto(&pss, &NKikimrBridge::TClusterStateDetails::TPileSyncState::GetBridgePileId) ==
                    TBridgePileId::FromPileIndex(1)) {
                becameUnsyncedGeneration = pss.GetBecameUnsyncedGeneration();
            }
        }
        UNIT_ASSERT(becameUnsyncedGeneration);
        UNIT_ASSERT_VALUES_EQUAL(part.GetBecameUnsyncedGeneration(), *becameUnsyncedGeneration);

        TDataChecker checker(env);
        checker.Write(*groupId); // reaches pile 0 only
        RejoinPile(env, 1);
        checker.Write(*groupId);
        checker.CheckAll();
        CheckPileData(env, checker, 1, 9);
    }

    // the pile goes out when no dynamic group has a part to sync in it, so BSC reports it synced right away; the group
    // created afterwards has a part there, which the pile must get synced before it is SYNCHRONIZED
    Y_UNIT_TEST(FirstGroupCreatedWhilePileOut) {
        TEnvironmentSetup env(MakeTwoPileSettings());

        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        NKikimrBlobStorage::TStorageConfig config;
        WaitUntil(env, [&] {
            config = QueryStorageConfig(env);
            for (const auto& pss : config.GetClusterStateDetails().GetPileSyncState()) {
                if (TBridgePileId::FromProto(&pss,
                        &NKikimrBridge::TClusterStateDetails::TPileSyncState::GetBridgePileId) ==
                        TBridgePileId::FromPileIndex(1)) {
                    return !pss.GetUnsyncedBSC();
                }
            }
            return false;
        }, "BSC report of the pile having nothing to sync", [&] { return config.GetClusterStateDetails().DebugString(); });

        const auto repeat = [&] {
            return InvokeDistconf(env, [&](auto& record) {
                auto *cmd = record.MutableNotifyBridgeSyncFinished();
                cmd->SetGeneration(config.GetClusterState().GetGeneration());
                TBridgePileId::FromPileIndex(1).CopyToProto(cmd, &std::decay_t<decltype(*cmd)>::SetBridgePileId);
                cmd->SetBSC(true);
            });
        };
        env.Runtime->FilterFunction = [](ui32, std::unique_ptr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() != NStorage::TEvNodeWardenReadMetadata::EventType;
        };
        using TResult = NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult;
        auto result = repeat();
        UNIT_ASSERT_EQUAL_C(result.GetStatus(), TResult::NO_QUORUM, result.DebugString());
        env.Runtime->FilterFunction = {};
        result = repeat();
        UNIT_ASSERT_EQUAL_C(result.GetStatus(), TResult::OK, result.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(QueryStorageConfig(env).GetGeneration(), config.GetGeneration());

        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto part = GetPart(env, groupId, 1);
        UNIT_ASSERT_UNEQUAL_C(part.GetStage(), NKikimrBridge::TGroupState::SYNCED, part.DebugString());

        TDataChecker checker(env);
        checker.Write(groupId); // reaches pile 0 only
        RejoinPile(env, 1);
        const auto synced = GetPart(env, groupId, 1);
        UNIT_ASSERT_EQUAL_C(synced.GetStage(), NKikimrBridge::TGroupState::SYNCED, synced.DebugString());
        checker.Write(groupId);
        checker.CheckAll();
        CheckPileData(env, checker, 1, 9);
    }

    // Inventory must include every part that could accept writes with a newer configuration, including a pile being
    // synced. Integrity checks currently retain their separate trusted-pile policy.
    Y_UNIT_TEST(AssimilateIncludesUnsyncedDataQuorumPile) {
        TEnvironmentSetup env(MakeTwoPileSettings());
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto pileGroups = GetPileGroups(env, groupId);
        UNIT_ASSERT_VALUES_EQUAL(pileGroups.size(), 2);

        constexpr ui32 nodeId = 2; // node of the pile staying connected
        TBscConfigHold bscHold(env);
        ui32 numAssimilatesToPile1 = 0;
        ui32 numIntegrityChecksToPile1 = 0;
        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if ((ev->GetTypeRewrite() == TEvBlobStorage::TEvAssimilate::EventType ||
                    ev->GetTypeRewrite() == TEvBlobStorage::TEvCheckIntegrity::EventType) &&
                    ev->Recipient == MakeBlobStorageProxyID(pileGroups[1])) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::TEvAssimilate::EventType) {
                    ++numAssimilatesToPile1;
                } else {
                    ++numIntegrityChecksToPile1;
                }
            }
            return bscHold.Filter(node, ev);
        };

        TDataChecker checker(env);
        checker.Write(groupId, nodeId);
        bscHold.Start();
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(10));
        checker.Write(groupId, nodeId);
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);
        env.Sim(TDuration::Seconds(10)); // let the node know the cluster state
        UNIT_ASSERT_EQUAL(GetPart(env, groupId, 1).GetStage(), NKikimrBridge::TGroupState::SYNCED); // not reset by BSC

        const TLogoBlobID id = std::get<1>(checker.GetWritten().back());
        auto query = [&] {
            const TActorId edge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
            env.Runtime->WrapInActorContext(edge, [&] {
                // not decommitted group is assimilated as BSC syncers do it
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvAssimilate>(std::nullopt, std::nullopt, std::nullopt,
                    true, false));
            });
            auto assimilate = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvAssimilateResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL_C(assimilate->Get()->Status, NKikimrProto::OK, assimilate->Get()->ErrorReason);
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvCheckIntegrity>(id, TInstant::Max(),
                    NKikimrBlobStorage::FastRead));
            });
            auto integrity = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCheckIntegrityResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL_C(integrity->Get()->Status, NKikimrProto::OK, integrity->Get()->ErrorReason);
        };
        query();
        UNIT_ASSERT(numAssimilatesToPile1);
        UNIT_ASSERT_VALUES_EQUAL(numIntegrityChecksToPile1, 0);

        // BSC learns of the cluster state, the pile gets synced and takes the requests then
        bscHold.Release();
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        env.Sim(TDuration::Seconds(10));
        query();
        UNIT_ASSERT(numIntegrityChecksToPile1);
    }

    // the re-run of rejoin while the pile still waits for its static groups leaves the parts of dynamic groups at the
    // SYNCED stage of their previous sync; the pile becomes SYNCHRONIZED, but the parts miss the writes made while it
    // was NOT_SYNCHRONIZED_1 the second time
    Y_UNIT_TEST(RejoinReRunDuringNotSynchronized2) {
        TEnvironmentSetup env(MakeTwoPileSettings());
        const ui32 groupId = CreatePoolAndGetGroup(env);

        constexpr ui32 nodeId = 2; // node of the pile staying connected

        TDataChecker checker(env);
        checker.Write(groupId, nodeId);

        TStaticSyncFinishHold staticHold(env);

        // when the proxy of the group on the writing node learns the NOT_SYNCHRONIZED_1 state of the pile, a write
        // is issued right away: the write lands between the rejoin re-run and the switch of the pile back to
        // NOT_SYNCHRONIZED_2, like a write made while the nodes of the pile are down, so it skips the pile; the proxy
        // is the only bridge proxy of the node, as nothing else uses the bridged groups from it
        const TActorId putEdge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
        std::unique_ptr<IEventHandle> gapWriteResult;
        bool gapWriteArmed = false;
        bool gapWriteIssued = false;

        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetRecipientRewrite() == putEdge && ev->GetTypeRewrite() == TEvBlobStorage::TEvPutResult::EventType) {
                gapWriteResult = std::move(ev);
                return false;
            }
            if (!staticHold.Filter(node, ev)) {
                return false;
            } else if (gapWriteArmed && !gapWriteIssued && node == nodeId &&
                    ev->GetTypeRewrite() == TEvNodeWardenStorageConfig::EventType) {
                const auto& msg = *ev->Get<TEvNodeWardenStorageConfig>();
                if (msg.Config && msg.Config->HasClusterState() &&
                        msg.Config->GetClusterState().GetPerPileState(1) ==
                            NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1) {
                    if (IActor *actor = env.Runtime->GetActor(ev->GetRecipientRewrite()); actor &&
                            TypeName(*actor).Contains("TBridgedBlobStorageProxyActor")) {
                        gapWriteIssued = true;
                        checker.SendPut(groupId, putEdge);
                    }
                }
            }
            return true;
        };

        RejoinUntilDynamicPartsSynced(env, checker, groupId, nodeId);

        // rejoin is re-run: the pile gets NOT_SYNCHRONIZED_1 and switches back to NOT_SYNCHRONIZED_2 right away;
        // the write issued while the proxy of the node knows the pile as NOT_SYNCHRONIZED_1 skips the pile, and its
        // data never reaches the part
        gapWriteArmed = true;
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1); // rejoin re-run
        WaitUntil(env, [&] { return bool(gapWriteResult); }, "write issued during rejoin", TDuration::Seconds(1));
        const auto *put = gapWriteResult->Get<TEvBlobStorage::TEvPutResult>();
        UNIT_ASSERT_VALUES_EQUAL_C(put->Status, NKikimrProto::OK, put->ToString());
        UNIT_ASSERT(gapWriteIssued);

        // release the held commits of the static group sync: the one of the current generation finishes it, and the
        // pile becomes SYNCHRONIZED
        staticHold.Release();
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        env.Runtime->FilterFunction = nullptr;

        // the part of the dynamic group in the pile must hold every acknowledged write when the pile reports
        // SYNCHRONIZED, including the one made while it was NOT_SYNCHRONIZED_1
        UNIT_ASSERT_EQUAL(GetPart(env, groupId, 1).GetStage(), NKikimrBridge::TGroupState::SYNCED);
        CheckPileData(env, checker, 1, 9);
    }

    // the forced evict of the VDisk of the erasure none group part puts an empty VDisk in its place; the part cannot
    // restore its data from its pile, but it would keep its SYNCED stage, and the pile its SYNCHRONIZED state, so the
    // evict is refused; taking the pile out lets it go, and the pile gets the data back on rejoin
    Y_UNIT_TEST(ForcedEvictWhileSynchronized) {
        TEnvironmentSetup env(MakeTwoPileSettings(TBlobStorageGroupType::ErasureNone));
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto pileGroups = GetPileGroups(env, groupId);
        UNIT_ASSERT_VALUES_EQUAL(pileGroups.size(), 2);

        TDataChecker checker(env);
        checker.Write(groupId, 2); // reaches both piles
        UNIT_ASSERT_EQUAL(GetPileState(env, 1), NKikimrBridge::TClusterState::SYNCHRONIZED);

        auto vslots = GetGroupVSlots(env, pileGroups[1]);
        UNIT_ASSERT_VALUES_EQUAL(vslots.size(), 1);
        auto request = MakeForcedRequest();
        AddForcedReassign(request, vslots.front());
        CheckRefusedAsDataLoss(env.Invoke(request));

        // the pile out of data quorum gets its parts reset and resynced when it gets back
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(10));
        checker.Write(groupId, 2); // reaches pile 0 only
        vslots = GetGroupVSlots(env, pileGroups[1]); // the reset of the part bumps the generation of its group
        request = MakeForcedRequest();
        AddForcedReassign(request, vslots.front());
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        env.Sim(TDuration::Minutes(1)); // let the new empty VDisk replace the old one

        RejoinPile(env, 1);
        checker.CheckAll(2);
        CheckPileData(env, checker, 1, 9);
    }

    // the same while the pile is NOT_SYNCHRONIZED_2 waiting for its static groups: the part already synced keeps its
    // SYNCED stage, and the pile gets SYNCHRONIZED without the data
    Y_UNIT_TEST(ForcedEvictWhileNotSynchronized2) {
        TEnvironmentSetup env(MakeTwoPileSettings(TBlobStorageGroupType::ErasureNone));
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto pileGroups = GetPileGroups(env, groupId);
        UNIT_ASSERT_VALUES_EQUAL(pileGroups.size(), 2);

        constexpr ui32 nodeId = 2; // node of the pile staying connected
        TDataChecker checker(env);
        checker.Write(groupId, nodeId);

        TStaticSyncFinishHold staticHold(env);
        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            return staticHold.Filter(node, ev);
        };
        RejoinUntilDynamicPartsSynced(env, checker, groupId, nodeId);

        const auto vslots = GetGroupVSlots(env, pileGroups[1]);
        UNIT_ASSERT_VALUES_EQUAL(vslots.size(), 1);
        auto request = MakeForcedRequest();
        AddForcedReassign(request, vslots.front());
        CheckRefusedAsDataLoss(env.Invoke(request));

        staticHold.Release();
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        env.Runtime->FilterFunction = nullptr;
        CheckPileData(env, checker, 1, 9);
    }

    // the wipe of the VDisk of the erasure none group part empties the part in place
    Y_UNIT_TEST(ForcedWipeWhileSynchronized) {
        TEnvironmentSetup env(MakeTwoPileSettings(TBlobStorageGroupType::ErasureNone));
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto pileGroups = GetPileGroups(env, groupId);
        UNIT_ASSERT_VALUES_EQUAL(pileGroups.size(), 2);

        TDataChecker checker(env);
        checker.Write(groupId, 2);

        const auto vslots = GetGroupVSlots(env, pileGroups[1]);
        UNIT_ASSERT_VALUES_EQUAL(vslots.size(), 1);
        const auto& vslot = vslots.front();
        auto request = MakeForcedRequest();
        auto *wipe = request.AddCommand()->MutableWipeVDisk();
        wipe->MutableVSlotId()->CopyFrom(vslot.GetVSlotId());
        VDiskIDFromVDiskID(TVDiskID(TGroupId::FromValue(vslot.GetGroupId()), vslot.GetGroupGeneration(),
            vslot.GetFailRealmIdx(), vslot.GetFailDomainIdx(), vslot.GetVDiskIdx()), wipe->MutableVDiskId());
        CheckRefusedAsDataLoss(env.Invoke(request));

        env.Sim(TDuration::Minutes(1));
        CheckPileData(env, checker, 1, 9);
    }

    // the BROKEN drive of the VDisk of the erasure none group part gets the VDisk replaced by an empty one
    Y_UNIT_TEST(ForcedBrokenDriveWhileSynchronized) {
        TEnvironmentSetup env(MakeTwoPileSettings(TBlobStorageGroupType::ErasureNone));
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto pileGroups = GetPileGroups(env, groupId);
        UNIT_ASSERT_VALUES_EQUAL(pileGroups.size(), 2);

        TDataChecker checker(env);
        checker.Write(groupId, 2);

        const auto vslots = GetGroupVSlots(env, pileGroups[1]);
        UNIT_ASSERT_VALUES_EQUAL(vslots.size(), 1);
        const auto& vslot = vslots.front();
        auto request = MakeForcedRequest();
        auto *ds = request.AddCommand()->MutableUpdateDriveStatus();
        ds->MutableHostKey()->SetNodeId(vslot.GetVSlotId().GetNodeId());
        ds->SetPDiskId(vslot.GetVSlotId().GetPDiskId());
        ds->SetStatus(NKikimrBlobStorage::EDriveStatus::BROKEN);
        CheckRefusedAsDataLoss(env.Invoke(request));

        env.Sim(TDuration::Minutes(1));
        CheckPileData(env, checker, 1, 9);
    }

    // the VDisks of the block-4-2 group part not ready count along with the evicted one: each evict alone is fine, but
    // the one made while two other VDisks are down leaves the part with less than its data needs
    Y_UNIT_TEST(ForcedEvictWithVDisksNotReadyWhileSynchronized) {
        TEnvironmentSetup env(MakeTwoPileSettings());
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto pileGroups = GetPileGroups(env, groupId);
        UNIT_ASSERT_VALUES_EQUAL(pileGroups.size(), 2);

        TDataChecker checker(env);
        checker.Write(groupId, 2);
        env.Sim(TDuration::Minutes(1)); // let all the VDisks be ready

        // the VDisks of the part, the one on the node reading the data of the pile in the end goes first
        constexpr ui32 readerNodeId = 9;
        auto vslots = GetGroupVSlots(env, pileGroups[1]);
        UNIT_ASSERT_VALUES_EQUAL(vslots.size(), 8);
        std::ranges::partition(vslots, [&](const auto& vslot) { return vslot.GetVSlotId().GetNodeId() == readerNodeId; });
        UNIT_ASSERT_VALUES_EQUAL(vslots.front().GetVSlotId().GetNodeId(), readerNodeId);

        // the single one is restored from the other VDisks of the part, so it passes; the part takes every node of the
        // pile with its only PDisk, so there is no place for the new VDisk though
        auto request = MakeForcedRequest();
        AddForcedReassign(request, vslots.front());
        auto response = env.Invoke(request);
        UNIT_ASSERT_C(!response.GetSuccess(), "the pile is expected to have no place for the new VDisk");
        UNIT_ASSERT_C(!response.GetErrorDescription().Contains("unable to restore its data from its pile"),
            response.GetErrorDescription());
        UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(), "failed to allocate group");

        // two other VDisks go down
        const std::array stoppedNodeIds{vslots[1].GetVSlotId().GetNodeId(), vslots[2].GetVSlotId().GetNodeId()};
        for (const ui32 nodeId : stoppedNodeIds) {
            env.StopNode(nodeId);
        }
        env.Sim(TDuration::Seconds(30)); // let BSC see them not ready

        request = MakeForcedRequest();
        AddForcedReassign(request, vslots.front());
        CheckRefusedAsDataLoss(env.Invoke(request));

        for (const ui32 nodeId : stoppedNodeIds) {
            env.StartNode(nodeId);
        }
        env.Sim(TDuration::Minutes(1));
        CheckPileData(env, checker, 1, readerNodeId);
    }

    // the pile back in the data quorum, but not synchronized yet, fails the read made to it; the read is answered by the
    // synchronized pile anyway, as the failed pile isn't the one to trust, even when its answer comes first
    Y_UNIT_TEST(UntrustedPileErrorDoesNotFailRead) {
        TEnvironmentSetup env(MakeLocalPileFirstSettings(false));
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto pileGroups = GetPileGroups(env, groupId);

        // pile 1 stays NOT_SYNCHRONIZED_2 with its part synced, as BSC can't tell distconf it is synced
        auto isBsc = [&](const TActorId& actorId) {
            IActor *actor = env.Runtime->GetActor(actorId);
            return actor && TypeName(*actor).Contains("TBlobStorageController");
        };
        std::vector<std::unique_ptr<IEventHandle>> heldNotifications;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRoot::EventType && isBsc(ev->Sender) &&
                    ev->Get<NStorage::TEvNodeConfigInvokeOnRoot>()->Record.HasNotifyBridgeSyncFinished()) {
                heldNotifications.push_back(std::move(ev));
                return false;
            }
            return true;
        };
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(10));
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        WaitUntil(env, [&] { return GetPart(env, groupId, 1).GetStage() == NKikimrBridge::TGroupState::SYNCED; },
            "part of pile 1 synced");
        UNIT_ASSERT(GetPileState(env, 1) == NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);

        const TString data = "blob in both piles";
        const TLogoBlobID id(100500, 1, 1, 0, data.size(), 0);
        const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
        });
        UNIT_ASSERT_VALUES_EQUAL(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false)->Get()->Status,
            NKikimrProto::OK);

        // pile 1 fails the read, and its answer comes before the one of pile 0
        std::unique_ptr<IEventHandle> held;
        ui32 heldNodeId = 0;
        bool pile1Answered = false;
        std::unique_ptr<IEventHandle> result;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetRecipientRewrite() == edge) {
                result = std::move(ev);
                return false;
            } else if (ev->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRoot::EventType && isBsc(ev->Sender) &&
                    ev->Get<NStorage::TEvNodeConfigInvokeOnRoot>()->Record.HasNotifyBridgeSyncFinished()) {
                heldNotifications.push_back(std::move(ev));
                return false;
            } else if (ev->GetTypeRewrite() != TEvBlobStorage::EvGetResult || !ev->HasEvent()) {
                return true;
            } else if (IActor *actor = env.Runtime->GetActor(ev->GetRecipientRewrite()); !actor ||
                    !TypeName(*actor).Contains("TBridgedBlobStorageProxyActor")) {
                return true;
            }
            auto *msg = ev->Get<TEvBlobStorage::TEvGetResult>();
            if (msg->GroupId == pileGroups[1]) {
                msg->Status = NKikimrProto::ERROR;
                pile1Answered = true;
            } else if (msg->GroupId == pileGroups[0] && !pile1Answered) {
                held = std::move(ev);
                heldNodeId = nodeId;
                return false;
            }
            return true;
        };
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
                NKikimrBlobStorage::FastRead));
        });
        WaitUntil(env, [&] { return held && pile1Answered; }, "answers of both piles", TDuration::MilliSeconds(100), 300);
        env.Runtime->Send(held.release(), heldNodeId);
        WaitUntil(env, [&] { return !!result; }, "result", TDuration::MilliSeconds(100), 300);
        env.Runtime->FilterFunction = {};

        auto *msg = result->Get<TEvBlobStorage::TEvGetResult>();
        UNIT_ASSERT_VALUES_EQUAL_C(msg->Status, NKikimrProto::OK, msg->ToString());
        UNIT_ASSERT_VALUES_EQUAL(msg->ResponseSz, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(msg->Responses[0].Status, NKikimrProto::OK, msg->ToString());
        UNIT_ASSERT_VALUES_EQUAL(msg->Responses[0].Buffer.ConvertToString(), data);
    }

    Y_UNIT_TEST(NewGroupWaitsForClusterStateAfterRejoin) {
        CheckNewGroupWaitsForClusterState(false);
    }

    Y_UNIT_TEST(NewGroupWaitsForClusterStateDuringSync) {
        CheckNewGroupWaitsForClusterState(true);
    }
}
