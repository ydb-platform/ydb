#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/library/testlib/helpers.h>

#include <array>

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

    ui32 CreatePoolAndGetGroup(TEnvironmentSetup& env) {
        env.CreatePool(1);
        env.Sim(TDuration::Seconds(30));
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        return groups.front();
    }

    std::vector<ui32> GetPileGroups(TEnvironmentSetup& env, ui32 groupId) {
        const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        auto request = std::make_unique<TEvBlobStorage::TEvControllerGetGroup>();
        request->Record.AddGroupIDs(groupId);
        env.Runtime->SendToPipe(env.TabletId, edge, request.release(), Max<ui64>(),
            TTestActorSystem::GetPipeConfigWithRetries());
        auto response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(edge);
        for (const auto& group : response->Get()->Record.GetServiceSet().GetGroups()) {
            if (group.GetGroupID() == groupId) {
                const auto& state = group.GetBridgeGroupState();
                UNIT_ASSERT_VALUES_EQUAL(state.PileSize(), 2);
                return {state.GetPile(0).GetGroupId(), state.GetPile(1).GetGroupId()};
            }
        }
        UNIT_FAIL("bridged group not found");
        return {};
    }

    enum class ECondition { Healthy, Missing, Corrupt, Error };

    void CheckAllCopies(ECondition condition, bool healthyFirst) {
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto groups = GetPileGroups(env, groupId);
        const TLogoBlobID id(100500, 1, 1, 0, 100, 0);
        const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        std::array<std::unique_ptr<IEventHandle>, 2> requests;
        std::unique_ptr<IEventHandle> result;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetRecipientRewrite() == edge) {
                UNIT_ASSERT(!result);
                result = std::move(ev);
                return false;
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::TEvCheckIntegrity::EventType) {
                for (ui32 pile = 0; pile < 2; ++pile) {
                    if (ev->Recipient == MakeBlobStorageProxyID(groups[pile])) {
                        UNIT_ASSERT(!requests[pile]);
                        requests[pile] = std::move(ev);
                        return false;
                    }
                }
            }
            return true;
        };
        const auto relay = std::make_shared<TEvBlobStorage::TExecutionRelay>();
        env.Runtime->WrapInActorContext(edge, [&] {
            auto request = std::make_unique<TEvBlobStorage::TEvCheckIntegrity>(id, TInstant::Max(),
                NKikimrBlobStorage::FastRead, healthyFirst);
            request->ExecutionRelay = relay;
            SendToBSProxy(edge, groupId, request.release());
        });
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(requests[0] && requests[1]);
        using TResult = TEvBlobStorage::TEvCheckIntegrityResult;
        auto respond = [&](ui32 pile) {
            auto reply = std::make_unique<TResult>(pile && condition == ECondition::Error
                ? NKikimrProto::ERROR : NKikimrProto::OK);
            if (reply->Status == NKikimrProto::OK) {
                reply->Id = id;
            }
            reply->Erasure = pile ? TBlobStorageGroupType::ErasureMirror3dc : TBlobStorageGroupType::Erasure4Plus2Block;
            reply->DataInfo = pile ? "second copy diagnostics" : "first copy diagnostics";
            if (pile) {
                switch (condition) {
                    case ECondition::Healthy: break;
                    case ECondition::Missing: reply->PlacementStatus = TResult::PS_BLOB_IS_LOST; break;
                    case ECondition::Corrupt: reply->DataStatus = TResult::DS_ERROR; break;
                    case ECondition::Error: reply->ErrorReason = "check failed"; break;
                }
            }
            const auto& request = requests[pile];
            env.Runtime->Send(new IEventHandle(request->Sender, request->Recipient, reply.release(), 0,
                request->Cookie), request->Sender.NodeId());
            env.Sim(TDuration::MilliSeconds(100));
        };
        respond(healthyFirst ? 0 : 1);
        if (healthyFirst || condition != ECondition::Error) {
            UNIT_ASSERT_C(!result, "a successful check must wait for every synchronized pile");
        }
        respond(healthyFirst ? 1 : 0);
        UNIT_ASSERT(result);
        const auto *response = result->Get<TResult>();
        UNIT_ASSERT_VALUES_EQUAL(response->Id, id);
        UNIT_ASSERT(response->ExecutionRelay == relay);
        if (condition == ECondition::Error) {
            UNIT_ASSERT_VALUES_EQUAL(response->Status, NKikimrProto::ERROR);
            UNIT_ASSERT(response->PlacementStatus == TResult::PS_UNKNOWN);
            UNIT_ASSERT(response->DataStatus == TResult::DS_UNKNOWN);
            UNIT_ASSERT_STRING_CONTAINS(response->ErrorReason, "check failed");
            UNIT_ASSERT_STRING_CONTAINS(response->ErrorReason, "BridgePileId#");
        } else {
            UNIT_ASSERT_VALUES_EQUAL(response->Status, NKikimrProto::OK);
            UNIT_ASSERT(response->PlacementStatus ==
                (condition == ECondition::Missing ? TResult::PS_BLOB_IS_LOST : TResult::PS_OK));
            UNIT_ASSERT(response->DataStatus ==
                (condition == ECondition::Corrupt ? TResult::DS_ERROR : TResult::DS_OK));
            UNIT_ASSERT_VALUES_EQUAL(response->Erasure, TBlobStorageGroupType::Erasure4Plus2Block);
            UNIT_ASSERT_STRING_CONTAINS(response->DataInfo, "first copy diagnostics");
            UNIT_ASSERT_STRING_CONTAINS(response->DataInfo, "second copy diagnostics");
            UNIT_ASSERT_STRING_CONTAINS(response->DataInfo, "BridgePileId#");
            UNIT_ASSERT_VALUES_EQUAL(response->DataInfo.Contains('\n'), !healthyFirst);
        }
        env.Runtime->FilterFunction = {};
    }
}

Y_UNIT_TEST_SUITE(BridgeCheckIntegrity) {
    Y_UNIT_TEST(DirectErrorPreservesRequestContext) {
        using TResult = TEvBlobStorage::TEvCheckIntegrityResult;
        const TLogoBlobID id(100500, 1, 1, 0, 100, 0);
        TEvBlobStorage::TEvCheckIntegrity request(id, TInstant::Max(), NKikimrBlobStorage::FastRead, false);
        const auto relay = std::make_shared<TEvBlobStorage::TExecutionRelay>();
        request.ExecutionRelay = relay;
        auto result = request.MakeErrorResponse(NKikimrProto::ERROR, "timeout", TGroupId::FromValue(1));
        UNIT_ASSERT_VALUES_EQUAL(result->Id, id);
        UNIT_ASSERT(result->ExecutionRelay == relay);
        UNIT_ASSERT(result->PlacementStatus == TResult::PS_UNKNOWN);
        UNIT_ASSERT(result->DataStatus == TResult::DS_UNKNOWN);
    }

    Y_UNIT_TEST_TWIN(HealthyCopies, healthyFirst) { CheckAllCopies(ECondition::Healthy, healthyFirst); }
    Y_UNIT_TEST_TWIN(MissingCopy, healthyFirst) { CheckAllCopies(ECondition::Missing, healthyFirst); }
    Y_UNIT_TEST_TWIN(CorruptCopy, healthyFirst) { CheckAllCopies(ECondition::Corrupt, healthyFirst); }
    Y_UNIT_TEST_TWIN(FailedCheck, healthyFirst) { CheckAllCopies(ECondition::Error, healthyFirst); }
}

Y_UNIT_TEST_SUITE(BridgeAssimilationPages) {
    Y_UNIT_TEST_TWIN(CommonFrontierPreservesContinuationAndMetadata, reverse) {
        using TResult = TEvBlobStorage::TEvAssimilateResult;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto pileGroups = GetPileGroups(env, groupId);
        std::array<TResult, 2> inventory{TResult(NKikimrProto::OK), TResult(NKikimrProto::OK)};
        inventory[0].Blocks = {{10, 1}, {30, 2}};
        inventory[1].Blocks = {{20, 3}, {30, 4}};
        inventory[0].Barriers = {{40, 0, {1, 1, 1, 5}, {2, 1, 1, 8}}, {60, 1, {1, 1, 1, 6}, {}}};
        inventory[1].Barriers = {{40, 0, {1, 2, 2, 5}, {1, 4, 1, 9}}, {50, 0, {1, 1, 1, 7}, {}}};
        const auto id = [](ui32 step) { return TLogoBlobID(100500, 1, step, 0, 10, 0); };
        inventory[0].Blobs = {{id(1), true, false}, {id(3), true, false}};
        inventory[1].Blobs = {{id(2), false, true}, {id(3), false, true}};
        ui32 requests = 0;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvBlobStorage::EvAssimilate) {
                return true;
            }
            for (ui32 pile : {0, 1}) {
                if (ev->Recipient != MakeBlobStorageProxyID(pileGroups[pile])) {
                    continue;
                }
                const auto *request = ev->Get<TEvBlobStorage::TEvAssimilate>();
                auto response = std::make_unique<TResult>(NKikimrProto::OK);
                // Uneven pages cross category boundaries, so concatenating their contents skips unseen items.
                size_t remaining = pile ? 3 : 1;
                const auto append = [&](const auto& items, auto& out, const auto& skip, auto keyOf) {
                    for (size_t i = 0; i < items.size() && remaining; ++i) {
                        const auto& item = items[reverse ? items.size() - i - 1 : i];
                        const auto key = keyOf(item);
                        if (!skip || (reverse ? key < *skip : *skip < key)) {
                            out.push_back(item);
                            --remaining;
                        }
                    }
                };
                append(inventory[pile].Blocks, response->Blocks, request->SkipBlocksUpTo,
                    [](const auto& item) { return item.TabletId; });
                append(inventory[pile].Barriers, response->Barriers, request->SkipBarriersUpTo,
                    [](const auto& item) { return std::tuple(item.TabletId, item.Channel); });
                append(inventory[pile].Blobs, response->Blobs, request->SkipBlobsUpTo,
                    [](const auto& item) { return item.Id; });
                env.Runtime->Send(new IEventHandle(ev->Sender, ev->Recipient, response.release(), 0, ev->Cookie), nodeId);
                ++requests;
                return false;
            }
            return true;
        };
        std::optional<ui64> skipBlocks;
        std::optional<std::tuple<ui64, ui8>> skipBarriers;
        std::optional<TLogoBlobID> skipBlobs;
        std::vector<TResult::TBlock> blocks;
        std::vector<TResult::TBarrier> barriers;
        std::vector<TResult::TBlob> blobs;
        const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        bool finished = false;
        for (ui32 page = 0; page < 20 && !finished; ++page) {
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, new TEvBlobStorage::TEvAssimilate(skipBlocks, skipBarriers, skipBlobs,
                    true, reverse));
            });
            const auto result = env.WaitForEdgeActorEvent<TResult>(edge, false);
            const auto *msg = result->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            finished = msg->Blocks.empty() && msg->Barriers.empty() && msg->Blobs.empty();
            blocks.insert(blocks.end(), msg->Blocks.begin(), msg->Blocks.end());
            barriers.insert(barriers.end(), msg->Barriers.begin(), msg->Barriers.end());
            blobs.insert(blobs.end(), msg->Blobs.begin(), msg->Blobs.end());
            if (!msg->Blocks.empty()) {
                skipBlocks = msg->Blocks.back().TabletId;
            }
            if (!msg->Barriers.empty()) {
                skipBlocks = reverse ? 0 : Max<ui64>();
                skipBarriers = std::tuple(msg->Barriers.back().TabletId, msg->Barriers.back().Channel);
            }
            if (!msg->Blobs.empty()) {
                skipBlocks = reverse ? 0 : Max<ui64>();
                skipBarriers = reverse ? std::tuple<ui64, ui8>(0, 0) : std::tuple<ui64, ui8>(Max<ui64>(), Max<ui8>());
                skipBlobs = msg->Blobs.back().Id;
            }
        }
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT(finished);
        UNIT_ASSERT(requests > 2);
        if (reverse) {
            std::reverse(blocks.begin(), blocks.end());
            std::reverse(barriers.begin(), barriers.end());
            std::reverse(blobs.begin(), blobs.end());
        }
        UNIT_ASSERT_VALUES_EQUAL(blocks.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(barriers.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(blobs.size(), 3);
        for (size_t i = 0; i < 3; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(blocks[i].TabletId, 10 * (i + 1));
            UNIT_ASSERT_VALUES_EQUAL(blocks[i].BlockedGeneration, i ? i + 2 : 1);
            UNIT_ASSERT_VALUES_EQUAL(barriers[i].TabletId, 40 + 10 * i);
            UNIT_ASSERT_VALUES_EQUAL(blobs[i].Id, id(i + 1));
        }
        UNIT_ASSERT_VALUES_EQUAL(barriers[0].Soft.RecordGeneration, 1);
        UNIT_ASSERT_VALUES_EQUAL(barriers[0].Soft.PerGenerationCounter, 2);
        UNIT_ASSERT_VALUES_EQUAL(barriers[0].Soft.CollectGeneration, 2);
        UNIT_ASSERT_VALUES_EQUAL(barriers[0].Hard.RecordGeneration, 2);
        UNIT_ASSERT_VALUES_EQUAL(barriers[0].Hard.CollectStep, 8);
        UNIT_ASSERT(blobs[0].Keep && !blobs[0].DoNotKeep);
        UNIT_ASSERT(!blobs[1].Keep && blobs[1].DoNotKeep);
        UNIT_ASSERT(blobs[2].Keep && blobs[2].DoNotKeep);
    }
}
