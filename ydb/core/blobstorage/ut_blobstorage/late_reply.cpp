#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_barrier.h>
#include <ydb/library/testlib/helpers.h>

#include <util/system/type_name.h>

namespace {

// A VDisk executes its request, but then loses its data and recovers from the other VDisks, which haven't received their
// requests yet. DS proxy gets its reply only after that.
class TLateReplyTest {
public:
    TEnvironmentSetup Env;
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    bool OlderVDisks = false; // which don't send the incarnation GUID in ALREADY replies to CollectGarbage

    explicit TLateReplyTest(TBlobStorageGroupType type)
        : Env({
            .NodeCount = type.BlobSubgroupSize(),
            .VDiskReplPausedAtStart = true, // the wiped VDisk must not obtain the lost parts through the replication
            .Erasure = type,
            .ConfigPreprocessor = [](ui32, TNodeWardenConfig& config) { config.EnableVDiskCooldownTimeout = true; },
            .MaxNumOfSlowDisks = 1, // extra copies written by the acceleration may make up for the lost part
        })
    {
        Env.CreateBoxAndPool(1, 1);
        Env.Sim(TDuration::Minutes(1));
        Info = Env.GetGroupInfo(Env.GetGroups().front());
    }

    bool IsOnControllerNode(ui32 order) const {
        return Info->GetActorId(order).NodeId() == Env.Settings.ControllerNodeId;
    }

    static bool IsSyncRequest(ui32 type) { // the wiped VDisk must not learn about the request from the others
        return type == TEvBlobStorage::EvVSync || type == TEvBlobStorage::EvVSyncFull;
    }

    template <typename TResult>
    TAutoPtr<TEventHandle<TResult>> Query(std::unique_ptr<IEventBase> request) {
        const TActorId edge = Send(std::move(request));
        auto result = Env.WaitForEdgeActorEvent<TResult>(edge, true, Env.Now() + TDuration::Seconds(30));
        UNIT_ASSERT(result);
        return result;
    }

    // Wipes the VDisk after it has executed its request and delivers the requests to the others one by one after its recovery
    template <typename TVRequest, typename TVResult, typename TResult>
    void QueryWithLateReply(std::unique_ptr<IEventBase> request, TStringBuf requestActorType, ui32 wiped,
            const std::vector<ui32>& others, const std::function<void()>& onRecovery = {}) {
        using THeldEvent = std::pair<ui32, std::unique_ptr<IEventHandle>>;
        std::map<ui32, THeldEvent> requests;
        std::optional<THeldEvent> reply;
        bool hold = true;
        auto isRequestActor = [&](const TActorId& actorId) {
            const IActor *actor = Env.Runtime->GetActor(actorId);
            return actor && TypeName(*actor).Contains(requestActorType);
        };
        Env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            const ui32 type = ev->GetTypeRewrite();
            if (OlderVDisks && type == TEvBlobStorage::EvVCollectGarbageResult) {
                auto& record = ev->Get<TEvBlobStorage::TEvVCollectGarbageResult>()->Record;
                if (record.GetStatus() == NKikimrProto::ALREADY) {
                    record.ClearIncarnationGuid();
                }
            }
            if (!hold) {
                return !IsSyncRequest(type);
            } else if (type == TVRequest::EventType && isRequestActor(ev->Sender)) {
                const ui32 order = Info->GetOrderNumber(VDiskIDFromVDiskID(ev->Get<TVRequest>()->Record.GetVDiskID()));
                if (order != wiped) {
                    requests.try_emplace(order, nodeId, std::move(ev));
                    return false;
                }
            } else if (type == TVResult::EventType && isRequestActor(ev->GetRecipientRewrite())) {
                UNIT_ASSERT(!reply);
                reply.emplace(nodeId, std::move(ev));
                return false;
            }
            return true;
        };

        const TActorId edge = Send(std::move(request));
        Env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(reply);

        const auto [nodeId, pdiskId, vslotId] = DecomposeVDiskServiceId(Info->GetActorId(wiped));
        Env.Wipe(nodeId, pdiskId, vslotId, Info->GetVDiskId(wiped));
        Env.Sim(VDiskCooldownTimeout + TDuration::Seconds(15));
        // the wipe doesn't change the group generation, so the request is not going to be restarted
        UNIT_ASSERT_VALUES_EQUAL(Env.GetGroupInfo(Info->GroupID.GetRawId())->GroupGeneration, Info->GroupGeneration);

        hold = false;
        if (onRecovery) {
            onRecovery();
        }
        Env.Runtime->Send(reply->second.release(), reply->first);
        TAutoPtr<TEventHandle<TResult>> result;
        for (auto it = others.begin(); it != others.end() && !result; ++it) {
            auto& [nodeId, ev] = requests.at(*it);
            Env.Runtime->Send(ev.release(), nodeId);
            result = Env.WaitForEdgeActorEvent<TResult>(edge, false, Env.Now() + TDuration::Seconds(1));
        }
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
        Env.Runtime->FilterFunction = {};
    }

    void StopNodes(const std::vector<ui32>& orders) {
        for (const ui32 order : orders) {
            UNIT_ASSERT(!IsOnControllerNode(order));
            Env.StopNode(Info->GetActorId(order).NodeId());
        }
    }

private:
    TActorId Send(std::unique_ptr<IEventBase> request) {
        const TActorId edge = Env.Runtime->AllocateEdgeActor(Env.Settings.ControllerNodeId, __FILE__, __LINE__);
        Env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, Info->GroupID, request.release());
        });
        return edge;
    }
};

// Some of the VDisks have already executed the command by the time it is repeated, so they reply ALREADY.
void TestRepeatedCollectGarbage(bool executedByWiped, bool olderVDisks) {
    TLateReplyTest test(TBlobStorageGroupType::Erasure4Plus2Block);
    test.OlderVDisks = olderVDisks;
    const ui64 tabletId = 1;
    const ui32 wiped = 0;
    const std::vector<ui32> others{1, 2, 3, 4, 5}; // the minimal quorum together with the wiped VDisk

    auto executeEarlierAttempt = [&](ui32 order) {
        const TVDiskID vdiskId = test.Info->GetVDiskId(order);
        test.Env.WithQueueId(vdiskId, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
            const auto result = test.Env.SyncQuery<TEvBlobStorage::TEvVCollectGarbageResult, TEvBlobStorage::TEvVCollectGarbage>(
                queue, tabletId, 1, 1, 0, true, 1, 1, false, nullptr, nullptr, vdiskId, TInstant::Max());
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
        });
    };
    auto checkBarrierOnWiped = [&](bool expected) {
        const TVDiskID vdiskId = test.Info->GetVDiskId(wiped);
        const TKeyBarrier barrier(tabletId, 0, 1, 1, false);
        test.Env.WithQueueId(vdiskId, NKikimrBlobStorage::GetFastRead, [&](TActorId queue) {
            const auto result = test.Env.SyncQuery<TEvBlobStorage::TEvVGetBarrierResult, TEvBlobStorage::TEvVGetBarrier>(
                queue, vdiskId, barrier, barrier, nullptr, false);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.KeysSize(), expected);
        });
    };

    if (executedByWiped) {
        executeEarlierAttempt(wiped);
    }
    test.QueryWithLateReply<TEvBlobStorage::TEvVCollectGarbage, TEvBlobStorage::TEvVCollectGarbageResult,
            TEvBlobStorage::TEvCollectGarbageResult>(
        NActors::MakeEventUnique<TEvBlobStorage::TEvCollectGarbage>(tabletId, 1, 1, 0, true, 1, 1, nullptr, nullptr,
            TInstant::Max(), false), "TBlobStorageGroupCollectGarbageRequest", wiped, others, [&] {
                checkBarrierOnWiped(false);
                if (!executedByWiped) {
                    for (const ui32 order : others) {
                        executeEarlierAttempt(order);
                    }
                }
            });

    test.Env.Runtime->FilterFunction = [](ui32, std::unique_ptr<IEventHandle>& ev) {
        return !TLateReplyTest::IsSyncRequest(ev->GetTypeRewrite());
    };
    checkBarrierOnWiped(true);
    test.Env.Runtime->FilterFunction = {};
}

} // namespace

Y_UNIT_TEST_SUITE(LateReply) {
    Y_UNIT_TEST(PutBlock42) {
        const TBlobStorageGroupType type = TBlobStorageGroupType::Erasure4Plus2Block;
        TLateReplyTest test(type);
        const TString data(4096, 'x');
        TLogoBlobID id;
        auto getOrder = [&](ui32 idx) {
            return test.Info->GetOrderNumber(test.Info->GetVDiskInSubgroup(idx, id.Hash()));
        };
        ui32 step = 0;
        do { // the VDisks which are going to fail
            id = TLogoBlobID(1, 1, ++step, 0, data.size(), 0);
        } while (test.IsOnControllerNode(getOrder(1)) || test.IsOnControllerNode(getOrder(2)));

        std::vector<ui32> others;
        for (ui32 idx = 1; idx < type.TotalPartCount(); ++idx) {
            others.push_back(getOrder(idx));
        }
        test.QueryWithLateReply<TEvBlobStorage::TEvVPut, TEvBlobStorage::TEvVPutResult, TEvBlobStorage::TEvPutResult>(
            NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()), "TBlobStorageGroupPutRequest",
            getOrder(0), others);

        test.StopNodes({getOrder(1), getOrder(2)});
        const auto result = test.Query<TEvBlobStorage::TEvGetResult>(NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(id, 0, 0,
            TInstant::Max(), NKikimrBlobStorage::FastRead));
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ResponseSz, 1);
        const auto& response = result->Get()->Responses[0];
        UNIT_ASSERT_VALUES_EQUAL_C(response.Status, NKikimrProto::OK, result->Get()->ToString());
        UNIT_ASSERT_VALUES_EQUAL(response.Buffer.ConvertToString(), data);
    }

    Y_UNIT_TEST(BlockMirror3dc) {
        TLateReplyTest test(TBlobStorageGroupType::ErasureMirror3dc);
        const ui64 tabletId = 1;
        const ui32 generation = 10;
        ui32 controllerOrder = 0;
        while (!test.IsOnControllerNode(controllerOrder)) {
            ++controllerOrder;
        }
        auto getOrder = [&](ui32 realmOffset, ui32 domain) {
            const ui32 realm = (test.Info->GetVDiskId(controllerOrder).FailRealm + realmOffset) % 3;
            return test.Info->GetOrderNumber(TVDiskIdShort(realm, domain, 0));
        };

        // The wiped VDisk is the only one from the quorum of the Block that is left for the quorum of the GetBlock
        const std::vector<ui32> others{getOrder(1, 1), getOrder(2, 0), getOrder(2, 1), getOrder(2, 2)};
        test.QueryWithLateReply<TEvBlobStorage::TEvVBlock, TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvBlockResult>(
            NActors::MakeEventUnique<TEvBlobStorage::TEvBlock>(tabletId, generation, TInstant::Max()),
            "TBlobStorageGroupBlockRequest", getOrder(1, 0), others);

        test.StopNodes(others);
        const auto result = test.Query<TEvBlobStorage::TEvGetBlockResult>(
            NActors::MakeEventUnique<TEvBlobStorage::TEvGetBlock>(tabletId, TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->BlockedGeneration, generation);
    }

    Y_UNIT_TEST_TWIN(RepeatedCollectGarbageExecutedByWipedVDisk, OlderVDisks) {
        TestRepeatedCollectGarbage(true, OlderVDisks);
    }

    Y_UNIT_TEST_TWIN(RepeatedCollectGarbageExecutedByOtherVDisks, OlderVDisks) {
        TestRepeatedCollectGarbage(false, OlderVDisks);
    }
}
