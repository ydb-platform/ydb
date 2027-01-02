#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/bridge/proxy/bridge_proxy.h>
#include <ydb/core/blobstorage/bridge/syncer/syncer.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>
#include <ydb/core/mind/bscontroller/bridge_sync.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>

namespace {

    TNodeLocation GetLocation(ui32 nodeId) {
        NActorsInterconnect::TNodeLocation location;
        if (1 <= nodeId && nodeId <= 8) {
            location.SetBridgePileName("pile_1");
        } else if (9 <= nodeId && nodeId <= 16) {
            location.SetBridgePileName("pile_2");
        } else if (17 <= nodeId && nodeId <= 24) {
            location.SetBridgePileName("pile_3");
        } else {
            Y_ABORT();
        }
        location.SetDataCenter("my_dc");
        location.SetRack(TStringBuilder() << "rack_" << nodeId);
        location.SetUnit(TStringBuilder() << "unit_" << nodeId);
        return TNodeLocation(location);
    }

    template<typename T>
    T *FillInGroupGeneration(T *ev) {
        ev->ForceGroupGeneration = 1;
        return ev;
    }

}

Y_UNIT_TEST_SUITE(BridgeGet) {

    Y_UNIT_TEST(WaitForClusterStateBeforeWriting) {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        env.CreateBoxAndPool(1, 1);
        const ui32 groupId = env.GetGroups().front();
        auto info = env.GetGroupInfo(groupId);
        auto *state = info->Group.emplace().MutableBridgeGroupState();
        state->SetClusterStateGeneration(8);
        for (ui32 i : {1u, 2u}) {
            auto *pile = state->AddPile();
            pile->SetGroupId(groupId + i);
            pile->SetGroupGeneration(3);
            pile->SetStage(NKikimrBridge::TGroupState::SYNCED);
        }

        auto& runtime = env.Runtime;
        const auto edge = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        // The runtime resolves services before filtering events. Without a destination,
        // undelivered requests are forwarded to the node warden instead.
        for (const auto& pile : state->GetPile()) {
            runtime->RegisterService(MakeBlobStorageProxyID(pile.GetGroupId()), edge);
        }
        const auto proxy = runtime->Register(CreateBridgeProxyActor(info), 1);
        std::map<std::pair<ui32, ui32>, ui32> sent;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Sender == proxy) {
                switch (ev->GetTypeRewrite()) {
                    case TEvNodeWardenQueryStorageConfig::EventType:
                        return false; // supply the two snapshots explicitly
                    case TEvBlobStorage::EvPut:
                    case TEvBlobStorage::EvBlock:
                    case TEvBlobStorage::EvCollectGarbage:
                        ++sent[{ev->GetTypeRewrite(), GroupIDFromBlobStorageProxyID(ev->Recipient)}];
                        return false;
                }
            }
            return true;
        };
        auto configure = [&](ui64 generation) {
            auto config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
            auto *cluster = config->MutableClusterState();
            cluster->SetGeneration(generation);
            auto bridge = std::make_shared<TBridgeInfo>();
            for (ui32 i : {0u, 1u}) {
                auto& pile = bridge->Piles.emplace_back();
                pile.BridgePileId = TBridgePileId::FromPileIndex(i);
                pile.State = i == 1 && generation < 8 ? NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1
                    : NKikimrBridge::TClusterState::SYNCHRONIZED;
                cluster->AddPerPileState(pile.State);
            }
            bridge->SelfNodePile = bridge->PrimaryPile = &bridge->Piles.front();
            runtime->Send(new IEventHandle(proxy, edge, new TEvNodeWardenStorageConfig(config, true, bridge)), 1);
            env.Sim(TDuration::MilliSeconds(10));
        };
        configure(6);
        runtime->Send(new IEventHandle(proxy, edge, new TEvBlobStorage::TEvPut(
            TLogoBlobID(1, 1, 1, 0, 1, 0), TString("x"), TInstant::Max())), 1);
        runtime->Send(new IEventHandle(proxy, edge, new TEvBlobStorage::TEvBlock(2, 1, TInstant::Max())), 1);
        runtime->Send(new IEventHandle(proxy, edge, new TEvBlobStorage::TEvCollectGarbage(
            3, 1, 1, 0, true, 1, 1, nullptr, nullptr, TInstant::Max(), true)), 1);
        configure(7);
        UNIT_ASSERT(sent.empty());
        configure(8);
        configure(8);
        runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(sent.size(), 6);
        for (ui32 type : {TEvBlobStorage::EvPut, TEvBlobStorage::EvBlock, TEvBlobStorage::EvCollectGarbage}) {
            for (ui32 i : {1u, 2u}) {
                UNIT_ASSERT_VALUES_EQUAL(sent.at({type, groupId + i}), 1);
            }
        }
    }

    Y_UNIT_TEST(RecoverPutFromSynchronizedPile) {
        using TCluster = NKikimrBridge::TClusterState;
        using TGroup = NKikimrBridge::TGroupState;
        TEnvironmentSetup env{{
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        env.CreatePool();
        auto& runtime = env.Runtime;
        const ui32 groupId = env.GetGroups().front();
        const auto edge = runtime->AllocateEdgeActor(9, __FILE__, __LINE__);
        auto request = std::make_unique<TEvBlobStorage::TEvControllerGetGroup>();
        request->Record.AddGroupIDs(groupId);
        runtime->SendToPipe(env.TabletId, edge, request.release(), Max<ui64>(),
            TTestActorSystem::GetPipeConfigWithRetries());
        auto response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(edge, false);
        NKikimrBlobStorage::TGroupInfo group;
        for (const auto& entry : response->Get()->Record.GetServiceSet().GetGroups()) {
            if (entry.GetGroupID() == groupId) {
                group.CopyFrom(entry);
                break;
            }
        }
        auto* state = group.MutableBridgeGroupState();
        UNIT_ASSERT_VALUES_EQUAL(state->PileSize(), 3);
        state->SetClusterStateGeneration(8);
        state->MutablePile(2)->SetStage(TGroup::BLOCKS);
        auto config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
        auto* cluster = config->MutableClusterState();
        cluster->SetGeneration(8);
        TBridgePileId::FromPileIndex(1).CopyToProto(cluster, &TCluster::SetPrimaryPile);
        TBridgePileId::FromPileIndex(1).CopyToProto(cluster, &TCluster::SetPromotedPile);
        auto bridge = std::make_shared<TBridgeInfo>();
        for (auto status : {TCluster::NOT_SYNCHRONIZED_1, TCluster::SYNCHRONIZED, TCluster::NOT_SYNCHRONIZED_2}) {
            auto& pile = bridge->Piles.emplace_back();
            pile.BridgePileId = TBridgePileId::FromPileIndex(bridge->Piles.size() - 1);
            pile.State = status;
            cluster->AddPerPileState(status);
        }
        bridge->Piles[1].IsPrimary = true;
        bridge->SelfNodePile = bridge->PrimaryPile = &bridge->Piles[1];

        // Supply a snapshot where only B accepts Put. A has no quorum and C is still in BLOCKS.
        auto info = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
        UNIT_ASSERT(info);
        const auto proxy = runtime->Register(CreateBridgeProxyActor(info), 9);
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            return ev->Sender != proxy || ev->GetTypeRewrite() != TEvNodeWardenQueryStorageConfig::EventType;
        };
        runtime->Send(new IEventHandle(proxy, edge, new TEvNodeWardenStorageConfig(config, true, bridge)), 9);
        env.Sim(TDuration::MilliSeconds(10));
        runtime->FilterFunction = {};
        const TString data = "during blocks";
        const TLogoBlobID id(100500, 1, 1, 0, data.size(), 0);
        runtime->Send(new IEventHandle(proxy, edge, new TEvBlobStorage::TEvPut(id, data, TInstant::Max())), 9);
        auto put = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false,
            runtime->GetClock() + TDuration::Seconds(30));
        UNIT_ASSERT(put);
        UNIT_ASSERT_VALUES_EQUAL(put->Get()->Status, NKikimrProto::OK);

        auto read = [&](ui32 index, NKikimrProto::EReplyStatus expected) {
            runtime->WrapInActorContext(edge, [&] {
                const auto& pile = state->GetPile(index);
                auto* get = new TEvBlobStorage::TEvGet(id, 0, 0, TInstant::Max(), NKikimrBlobStorage::FastRead);
                get->ForceGroupGeneration = pile.GetGroupGeneration();
                SendToBSProxy(edge, pile.GetGroupId(), get);
            });
            auto get = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false,
                runtime->GetClock() + TDuration::Seconds(30));
            UNIT_ASSERT(get);
            const auto& result = *get->Get();
            UNIT_ASSERT_VALUES_EQUAL(result.Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result.ResponseSz, 1);
            UNIT_ASSERT_VALUES_EQUAL(result.Responses[0].Status, expected);
            if (expected == NKikimrProto::OK) {
                UNIT_ASSERT_EQUAL(result.Responses[0].Buffer, data);
            }
        };
        read(0, NKikimrProto::NODATA);
        read(1, NKikimrProto::OK);
        read(2, NKikimrProto::NODATA);

        const auto target = env.GetGroupInfo(state->GetPile(2).GetGroupId());
        for (int stage = TGroup::BLOCKS; stage < TGroup::SYNCED; ++stage) {
            state->MutablePile(2)->SetStage(static_cast<TGroup::EStage>(stage));
            auto sourceId = NBsController::FindBridgeSyncSource(*state, *bridge);
            UNIT_ASSERT(sourceId);
            auto source = env.GetGroupInfo(sourceId->GetRawId());
            auto snapshot = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
            UNIT_ASSERT(snapshot);
            std::unique_ptr<IEventHandle> completion;
            const auto syncer = runtime->Register(NBridge::CreateSyncerActor(snapshot, *sourceId, target->GroupID,
                std::make_shared<NBridge::TSyncerDataStats>(), nullptr, source->Type), 9);
            runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->Sender == syncer && ev->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType) {
                    completion = std::move(ev);
                    return false;
                }
                return true;
            };
            const auto deadline = runtime->GetClock() + TDuration::Seconds(30);
            while (!completion && runtime->GetClock() < deadline) {
                env.Sim(TDuration::MilliSeconds(10));
            }
            runtime->FilterFunction = {};
            UNIT_ASSERT(completion);
            const auto& finished = *completion->Get<NStorage::TEvNodeWardenNotifySyncerFinished>();
            UNIT_ASSERT_C(!finished.ErrorReason, finished.ErrorReason.value_or(""));
        }
        read(2, NKikimrProto::OK);
    }

    Y_UNIT_TEST(PartRestorationAcrossBridge) {
        TEnvironmentSetup env{{
            .NodeCount = 8 * 3,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        auto& runtime = env.Runtime;
        env.CreatePool();
        const ui32 groupId = env.GetGroups().front();
        auto info = env.GetGroupInfo(groupId);

        ui32 step = 1;
        std::vector<ui32> groupIds{
            groupId + 1,
            groupId + 2,
            groupId + 3,
        };
        auto sender = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        for (size_t originalGroupIndex = 0; originalGroupIndex < groupIds.size(); ++originalGroupIndex) {
            for (bool indexOnly : {true, false}) {
                for (bool mustRestoreFirst : {true}) {
                    Cerr << "originalGroupIndex# " << originalGroupIndex
                        << " indexOnly# " << indexOnly
                        << " mustRestoreFirst# " << mustRestoreFirst
                        << Endl;

                    TString data = "hello";
                    TLogoBlobID id(100500, 1, step++, 0, data.size(), 0);
                    runtime->WrapInActorContext(sender, [&] {
                        SendToBSProxy(sender, groupIds[originalGroupIndex], FillInGroupGeneration(
                            new TEvBlobStorage::TEvPut(id, data, TInstant::Max())));
                    });
                    auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(sender, false);
                    UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);

                    for (size_t i = 0; i < groupIds.size(); ++i) {
                        Cerr << "*** reading from i# " << i << Endl;
                        runtime->WrapInActorContext(sender, [&] {
                            SendToBSProxy(sender, groupIds[i], FillInGroupGeneration(new TEvBlobStorage::TEvGet(id, 0, 0,
                                TInstant::Max(), NKikimrBlobStorage::FastRead)));
                        });
                        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(sender, false);
                        auto& m = *res->Get();
                        UNIT_ASSERT_VALUES_EQUAL(m.Status, NKikimrProto::OK);
                        UNIT_ASSERT_VALUES_EQUAL(m.ResponseSz, 1);
                        UNIT_ASSERT_VALUES_EQUAL(m.Responses[0].Status, i == originalGroupIndex ? NKikimrProto::OK : NKikimrProto::NODATA);
                    }

                    Cerr << "*** performing bridge get" << Endl;
                    runtime->WrapInActorContext(sender, [&] {
                        SendToBSProxy(sender, info->GroupID, new TEvBlobStorage::TEvGet(id, 0, 0, TInstant::Max(),
                            NKikimrBlobStorage::FastRead, mustRestoreFirst, indexOnly));
                    });
                    auto res1 = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(sender, false);
                    auto& m = *res1->Get();
                    UNIT_ASSERT_VALUES_EQUAL(m.Status, NKikimrProto::OK);
                    UNIT_ASSERT_VALUES_EQUAL(m.ResponseSz, 1);
                    UNIT_ASSERT_VALUES_EQUAL(m.Responses[0].Status, NKikimrProto::OK);
                    if (!indexOnly) {
                        UNIT_ASSERT_EQUAL(m.Responses[0].Buffer, data);
                    }

                    for (size_t i = 0; i < groupIds.size(); ++i) {
                        Cerr << "*** reading from i# " << i << Endl;
                        runtime->WrapInActorContext(sender, [&] {
                            SendToBSProxy(sender, groupIds[i], FillInGroupGeneration(new TEvBlobStorage::TEvGet(id, 0, 0,
                                TInstant::Max(), NKikimrBlobStorage::FastRead)));
                        });
                        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(sender, false);
                        auto& m = *res->Get();
                        UNIT_ASSERT_VALUES_EQUAL(m.Status, NKikimrProto::OK);
                        UNIT_ASSERT_VALUES_EQUAL(m.ResponseSz, 1);
                        UNIT_ASSERT_VALUES_EQUAL(m.Responses[0].Status, NKikimrProto::OK);
                        UNIT_ASSERT_EQUAL(m.Responses[0].Buffer, data);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(PartRestorationAcrossBridgeOnDiscover) {
        TEnvironmentSetup env{{
            .NodeCount = 8 * 3,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        auto& runtime = env.Runtime;
        env.CreatePool();
        const ui32 groupId = env.GetGroups().front();
        auto info = env.GetGroupInfo(groupId);

        std::vector<ui32> groupIds{
            groupId + 1,
            groupId + 2,
            groupId + 3,
        };
        auto sender = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        ui64 tabletId = 100500;
        for (bool readBody : {true, false})
        for (ui32 mask1 = 0; mask1 < 8; ++mask1)
        for (ui32 mask2 = 0; mask2 < 8; ++mask2)
        for (ui32 mask3 = 0; mask3 < 8; ++mask3) {
            Cerr << "readBody# " << readBody
                << " mask1# " << mask1
                << " mask2# " << mask2
                << " mask3# " << mask3
                << Endl;

            TLogoBlobID maxId;
            TString data = "hello";
            ui32 mask[] = {mask1, mask2, mask3};
            std::vector<TLogoBlobID> blobs;
            for (size_t i = 0; i < groupIds.size(); ++i) {
                for (int k = 0; k < 3; ++k) {
                    if (mask[i] & 1 << k) {
                        TLogoBlobID id(tabletId, k + 1, 1, 0, data.size(), 0);
                        runtime->WrapInActorContext(sender, [&] {
                            SendToBSProxy(sender, groupIds[i], FillInGroupGeneration(
                                new TEvBlobStorage::TEvPut(id, data, TInstant::Max())));
                        });
                        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(sender, false);
                        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
                        maxId = Max(maxId, id);
                    }
                }
            }

            Cerr << "*** performing bridge discover maxId#" << maxId << Endl;
            runtime->WrapInActorContext(sender, [&] {
                SendToBSProxy(sender, info->GroupID, new TEvBlobStorage::TEvDiscover(tabletId, 0, readBody, true,
                    TInstant::Max(), 0, true));
            });
            auto res1 = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvDiscoverResult>(sender, false);
            auto& m = *res1->Get();
            UNIT_ASSERT_VALUES_EQUAL(m.Status, maxId ? NKikimrProto::OK : NKikimrProto::NODATA);
            UNIT_ASSERT(m.Id == maxId);
            if (readBody && maxId) {
                UNIT_ASSERT_EQUAL(m.Buffer, data);
            }

            for (size_t i = 0; maxId && i < groupIds.size(); ++i) {
                Cerr << "*** reading from i# " << i << Endl;
                runtime->WrapInActorContext(sender, [&] {
                    SendToBSProxy(sender, groupIds[i], FillInGroupGeneration(new TEvBlobStorage::TEvGet(m.Id, 0, 0,
                        TInstant::Max(), NKikimrBlobStorage::FastRead)));
                });
                auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(sender, false);
                auto& m = *res->Get();
                UNIT_ASSERT_VALUES_EQUAL(m.Status, NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(m.ResponseSz, 1);
                UNIT_ASSERT_VALUES_EQUAL(m.Responses[0].Status, NKikimrProto::OK);
                UNIT_ASSERT_EQUAL(m.Responses[0].Buffer, data);
            }

            ++tabletId;
        }
    }

    Y_UNIT_TEST(PartRestorationAcrossBridgeOnRange) {
        TEnvironmentSetup env{{
            .NodeCount = 8 * 3,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        auto& runtime = env.Runtime;
        env.CreatePool();
        const ui32 groupId = env.GetGroups().front();
        auto info = env.GetGroupInfo(groupId);

        std::vector<ui32> groupIds{
            groupId + 1,
            groupId + 2,
            groupId + 3,
        };
        auto sender = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        ui64 tabletId = 100500;
        ui32 gen = 1;
        for (bool indexOnly : {true, false})
        for (bool reverse : {true, false})
        for (ui32 mask1 = 0; mask1 < 8; ++mask1)
        for (ui32 mask2 = 0; mask2 < 8; ++mask2)
        for (ui32 mask3 = 0; mask3 < 8; ++mask3) {
            Cerr << "indexOnly# " << indexOnly
                << " reverse# " << reverse
                << " mask1# " << mask1
                << " mask2# " << mask2
                << " mask3# " << mask3
                << Endl;

            TString data = "hello";
            ui32 mask[] = {mask1, mask2, mask3};
            std::vector<TLogoBlobID> blobs;
            for (size_t i = 0; i < groupIds.size(); ++i) {
                for (int k = 0; k < 3; ++k) {
                    if (mask[i] & 1 << k) {
                        TLogoBlobID id(tabletId, gen, k + 1, 0, data.size(), 0);
                        runtime->WrapInActorContext(sender, [&] {
                            SendToBSProxy(sender, groupIds[i], FillInGroupGeneration(new TEvBlobStorage::TEvPut(
                                id, data, TInstant::Max())));
                        });
                        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(sender, false);
                        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
                        blobs.push_back(id);
                    }
                }
            }

            std::ranges::sort(blobs);
            const auto [b, e] = std::ranges::unique(blobs);
            blobs.erase(b, e);
            if (reverse) {
                std::ranges::reverse(blobs);
            }

            Cerr << "*** performing bridge range" << Endl;
            const TLogoBlobID min = TLogoBlobID(tabletId, gen, 0, 0, 0, 0);
            const TLogoBlobID max = TLogoBlobID(tabletId, gen, Max<ui32>(), TLogoBlobID::MaxChannel,
                TLogoBlobID::MaxBlobSize, TLogoBlobID::MaxCookie);
            runtime->WrapInActorContext(sender, [&] {
                SendToBSProxy(sender, info->GroupID, new TEvBlobStorage::TEvRange(tabletId, reverse ? max : min,
                    reverse ? min : max, true, TInstant::Max(), indexOnly));
            });
            auto res1 = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvRangeResult>(sender, false);
            auto& m = *res1->Get();
            UNIT_ASSERT_VALUES_EQUAL(m.Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(m.Responses.size(), blobs.size());
            for (size_t i = 0; i < blobs.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(m.Responses[i].Id, blobs[i]);
                if (!indexOnly) {
                    UNIT_ASSERT_VALUES_EQUAL(m.Responses[i].Buffer, data);
                }
            }

            for (size_t i = 0; i < groupIds.size(); ++i) {
                Cerr << "*** reading from i# " << i << Endl;
                for (size_t j = 0; j < blobs.size(); ++j) {
                    runtime->WrapInActorContext(sender, [&] {
                        SendToBSProxy(sender, groupIds[i], FillInGroupGeneration(new TEvBlobStorage::TEvGet(blobs[j], 0, 0,
                            TInstant::Max(), NKikimrBlobStorage::FastRead)));
                    });
                    auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(sender, false);
                    auto& m = *res->Get();
                    UNIT_ASSERT_VALUES_EQUAL(m.Status, NKikimrProto::OK);
                    UNIT_ASSERT_VALUES_EQUAL(m.ResponseSz, 1);
                    UNIT_ASSERT_VALUES_EQUAL(m.Responses[0].Status, NKikimrProto::OK);
                    UNIT_ASSERT_EQUAL(m.Responses[0].Buffer, data);
                }
            }

            ++gen;
        }
    }

}
