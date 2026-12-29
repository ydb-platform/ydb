#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>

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

    enum class ERejoinCase { DelayedSync, DelayedAck, Restart };

    void RunRepeatedRejoin(ERejoinCase scenario) {
        using TCluster = NKikimrBridge::TClusterState;
        using TInvoke = NStorage::TEvNodeConfigInvokeOnRoot;
        using TReport = TEvBlobStorage::TEvControllerUpdateSyncerState;
        TEnvironmentSetup env{{
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        auto& runtime = env.Runtime;
        env.Sim(TDuration::Seconds(30));
        env.CreatePool();
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const auto dynamicId = groups.front();
        const auto deadline = runtime->GetClock() + TDuration::Minutes(5);
        auto invoke = [&](auto fill) {
            const auto edge = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
            auto request = std::make_unique<TInvoke>();
            fill(request->Record);
            runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(1), edge, request.release()), 1);
            auto reply = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(edge, true, deadline);
            UNIT_ASSERT(reply);
            const auto& record = reply->Get()->Record;
            UNIT_ASSERT_EQUAL_C(record.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
                record.GetErrorReason());
            return record;
        };
        auto query = [&] {
            return invoke([](auto& request) { request.MutableQueryConfig(); }).GetQueryConfig().GetConfig();
        };
        auto change = [&](TCluster::EPileState state) {
            auto next = query().GetClusterState();
            next.SetGeneration(next.GetGeneration() + 1);
            next.SetPerPileState(1, state);
            invoke([&](auto& request) {
                request.MutableSwitchBridgeClusterState()->MutableNewClusterState()->CopyFrom(next);
            });
        };

        change(TCluster::DISCONNECTED);
        env.Sim(TDuration::Seconds(10));
        if (scenario != ERejoinCase::DelayedSync) {
            // Keep the static group unfinished so that BSC can acknowledge the dynamic
            // group without letting the pile leave phase two.
            using TResult = NStorage::TEvNodeConfigInvokeOnRootResult;
            TActorId controller;
            ui64 cookie = 0;
            ui32 previousGeneration = 0;
            bool repeated = false;
            bool freshReport = false;
            std::unique_ptr<IEventHandle> ack;
            std::unique_ptr<IEventHandle> commit;
            runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TReport::EventType) {
                    for (const auto& item : ev->Get<TReport>()->Record.GetSyncers()) {
                        if (item.GetBridgeProxyGroupId() == dynamicId && item.GetFinished() && !item.HasErrorReason()) {
                            if (!repeated) {
                                previousGeneration = item.GetBridgeProxyGroupGeneration();
                            } else if (item.GetBridgeProxyGroupGeneration() > previousGeneration) {
                                freshReport = true;
                            }
                        }
                    }
                } else if (!repeated && ev->GetTypeRewrite() == TInvoke::EventType && ev->Cookie) {
                    const auto& request = ev->Get<TInvoke>()->Record;
                    if (request.HasUpdateBridgeGroupInfo() && !commit) {
                        commit = std::move(ev);
                        return false;
                    }
                    if (request.HasNotifyBridgeSyncFinished() && request.GetNotifyBridgeSyncFinished().GetBSC()) {
                        controller = ev->Sender;
                        cookie = ev->Cookie;
                    }
                } else if (!repeated && ev->GetTypeRewrite() == TResult::EventType && cookie &&
                        ev->Recipient == controller && ev->Cookie == cookie &&
                        ev->Get<TResult>()->Record.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK) {
                    ack = std::move(ev);
                    return false;
                }
                return true;
            };
            change(TCluster::NOT_SYNCHRONIZED_1);
            runtime->Sim([&] { return (!ack || !commit) && runtime->GetClock() < deadline; });
            UNIT_ASSERT(ack && commit && previousGeneration);
            UNIT_ASSERT(query().GetClusterState().GetPerPileState(1) == TCluster::NOT_SYNCHRONIZED_2);
            repeated = true;
            change(TCluster::NOT_SYNCHRONIZED_1);
            while (query().GetClusterState().GetPerPileState(1) != TCluster::NOT_SYNCHRONIZED_2) {
                UNIT_ASSERT(runtime->GetClock() < deadline);
                env.Sim(TDuration::Seconds(1));
            }
            if (scenario == ERejoinCase::Restart) {
                // The new controller only sees phase two and the old SYNCED database state.
                env.RestartNode(1);
                env.Sim(TDuration::Seconds(30));
            } else {
                for (auto *event : {ack.get(), commit.get()}) {
                    runtime->Send(new IEventHandle(event->GetRecipientRewrite(), event->Sender,
                        event->ReleaseBase().Release(), 0, event->Cookie), 1);
                }
            }
            while (query().GetClusterState().GetPerPileState(1) != TCluster::SYNCHRONIZED) {
                UNIT_ASSERT(runtime->GetClock() < deadline);
                env.Sim(TDuration::Seconds(1));
            }
            runtime->FilterFunction = {};
            UNIT_ASSERT(freshReport);
            return;
        }

        // Delay a completed BLOCKS report, then a stage commit on the next attempt.
        // Neither may advance the next generation or prevent it from making progress.
        ui32 oldGeneration = 0;
        ui32 heldNode = 0;
        ui32 heldGeneration = 0;
        std::unique_ptr<IEventHandle> held;
        enum class EStep { Report, Commit, Finish };
        EStep step = EStep::Report;
        bool sawFreshBlocks = false;
        std::optional<ui64> delayedCookie;
        std::unique_ptr<IEventHandle> delayedDynamic;
        ui32 dynamicNode = 0;
        ui32 oldDynamicGeneration = 0;
        bool sawFreshDynamic = false;
        runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TInvoke::EventType) {
                const auto& record = ev->Get<TInvoke>()->Record;
                if (record.HasUpdateBridgeGroupInfo()) {
                    const auto& update = record.GetUpdateBridgeGroupInfo();
                    // BSC starts cookies at one. Forwarding to a remote root creates
                    // a new envelope without a cookie. Check only controller attempts.
                    if (!ev->Cookie || (update.GetGroupGeneration() == oldGeneration && delayedCookie &&
                            ev->Cookie == *delayedCookie)) {
                        return true;
                    }
                    UNIT_ASSERT(update.GetGroupGeneration() > oldGeneration);
                    if (!held && !sawFreshBlocks) {
                        const auto& state = update.GetBridgeGroupInfo().GetBridgeGroupState();
                        UNIT_ASSERT(state.GetPile(1).GetStage() == NKikimrBridge::TGroupState::WRITE_KEEP);
                        if (step == EStep::Commit) {
                            delayedCookie = ev->Cookie;
                            heldGeneration = update.GetGroupGeneration();
                            heldNode = node;
                            held = std::move(ev);
                            return false;
                        }
                        UNIT_ASSERT(step == EStep::Finish);
                        sawFreshBlocks = true;
                    }
                }
            } else if (ev->GetTypeRewrite() == TReport::EventType) {
                for (const auto& item : ev->Get<TReport>()->Record.GetSyncers()) {
                    if (!item.GetFinished() || item.HasErrorReason()) {
                        continue;
                    }
                    if (item.GetBridgeProxyGroupId() == dynamicId) {
                        if (step == EStep::Report && !delayedDynamic) {
                            oldDynamicGeneration = item.GetBridgeProxyGroupGeneration();
                            dynamicNode = node;
                            delayedDynamic = std::move(ev);
                            return false;
                        }
                        if (step == EStep::Finish && item.GetBridgeProxyGroupGeneration() > oldDynamicGeneration) {
                            sawFreshDynamic = true;
                        }
                    } else if (step == EStep::Report && !held) {
                        heldGeneration = item.GetBridgeProxyGroupGeneration();
                        heldNode = node;
                        held = std::move(ev);
                        return false;
                    }
                }
            }
            return true;
        };
        change(TCluster::NOT_SYNCHRONIZED_1);
        for (auto next : {EStep::Commit, EStep::Finish}) {
            runtime->Sim([&] {
                return (!held || (step == EStep::Report && !delayedDynamic)) && runtime->GetClock() < deadline;
            });
            UNIT_ASSERT(held);
            if (step == EStep::Report) {
                UNIT_ASSERT(delayedDynamic);
            }
            UNIT_ASSERT(query().GetClusterState().GetPerPileState(1) == TCluster::NOT_SYNCHRONIZED_2);
            oldGeneration = heldGeneration;
            step = next;
            auto delayed = std::move(held);
            const auto node = heldNode;
            change(TCluster::NOT_SYNCHRONIZED_1);
            if (delayedDynamic) {
                runtime->Send(new IEventHandle(delayedDynamic->GetRecipientRewrite(), delayedDynamic->Sender,
                    delayedDynamic->ReleaseBase().Release(), 0, delayedDynamic->Cookie), dynamicNode);
                delayedDynamic.reset();
            }
            runtime->Send(new IEventHandle(delayed->GetRecipientRewrite(), delayed->Sender,
                delayed->ReleaseBase().Release(), 0, delayed->Cookie), node);
        }
        while (query().GetClusterState().GetPerPileState(1) != TCluster::SYNCHRONIZED) {
            UNIT_ASSERT(runtime->GetClock() < deadline);
            env.Sim(TDuration::Seconds(1));
        }
        runtime->FilterFunction = {};
        UNIT_ASSERT(sawFreshBlocks);
        UNIT_ASSERT(sawFreshDynamic);
    }

    Y_UNIT_TEST(RepeatedRejoinWithDelayedStaticSync) {
        RunRepeatedRejoin(ERejoinCase::DelayedSync);
    }

    Y_UNIT_TEST(RepeatedRejoinWithDelayedBscAck) {
        RunRepeatedRejoin(ERejoinCase::DelayedAck);
    }

    Y_UNIT_TEST(RepeatedRejoinWithControllerRestart) {
        RunRepeatedRejoin(ERejoinCase::Restart);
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
