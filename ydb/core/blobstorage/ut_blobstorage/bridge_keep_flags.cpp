#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>

#include <util/system/type_name.h>

namespace {
    // nodes of natively bridged cluster: 8 nodes per pile
    TNodeLocation GetBridgedLocation(ui32 nodeId) {
        NActorsInterconnect::TNodeLocation location;
        location.SetBridgePileName(TStringBuilder() << "pile_" << (nodeId - 1) / 8 + 1);
        location.SetDataCenter("my_dc");
        location.SetRack(TStringBuilder() << "rack_" << nodeId);
        location.SetUnit(TStringBuilder() << "unit_" << nodeId);
        return TNodeLocation(location);
    }

    NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult InvokeDistconf(TEnvironmentSetup& env,
            const std::function<void(NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot&)>& fill, ui32 nodeId = 1,
            TInstant deadline = TInstant::Max()) {
        const TActorId edge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
        auto ev = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
        fill(ev->Record);
        env.Runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(nodeId), edge, ev.release()), nodeId);
        auto res = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(edge, false, deadline);
        UNIT_ASSERT_C(res, "Timed out waiting for a bridge configuration command");
        return res->Get()->Record;
    }

    NKikimrBlobStorage::TStorageConfig QueryStorageConfig(TEnvironmentSetup& env, ui32 nodeId = 1,
            TInstant deadline = TInstant::Max()) {
        const auto res = InvokeDistconf(env, [](auto& record) { record.MutableQueryConfig(); }, nodeId, deadline);
        UNIT_ASSERT_EQUAL_C(res.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK, res.GetErrorReason());
        return res.GetQueryConfig().GetConfig();
    }

    void WaitUntil(TEnvironmentSetup& env, const std::function<bool()>& condition, const TString& what,
            TDuration step = TDuration::Seconds(10), ui32 numSteps = 60,
            const std::function<TString()>& describe = {}) {
        for (ui32 i = 0; i < numSteps; ++i) {
            if (condition()) {
                return;
            }
            env.Sim(step);
        }
        UNIT_ASSERT_C(condition(), what << " not reached" << (describe ? " " + describe() : TString()));
    }

    // request the change of the pile state in the next cluster state generation
    NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult TrySwitchPileState(TEnvironmentSetup& env, ui32 pileIndex,
            NKikimrBridge::TClusterState::EPileState state) {
        auto clusterState = QueryStorageConfig(env).GetClusterState();
        clusterState.SetPerPileState(pileIndex, state);
        clusterState.SetGeneration(clusterState.GetGeneration() + 1);
        return InvokeDistconf(env, [&](auto& record) {
            record.MutableSwitchBridgeClusterState()->MutableNewClusterState()->CopyFrom(clusterState);
        });
    }

    void SwitchPileState(TEnvironmentSetup& env, ui32 pileIndex, NKikimrBridge::TClusterState::EPileState state) {
        const auto res = TrySwitchPileState(env, pileIndex, state);
        UNIT_ASSERT_EQUAL_C(res.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK, res.GetErrorReason());
    }

    NKikimrBridge::TClusterState::EPileState GetPileState(TEnvironmentSetup& env, ui32 pileIndex) {
        return QueryStorageConfig(env).GetClusterState().GetPerPileState(pileIndex);
    }

    void WaitForPileState(TEnvironmentSetup& env, ui32 pileIndex, NKikimrBridge::TClusterState::EPileState state) {
        WaitUntil(env, [&] { return GetPileState(env, pileIndex) == state; },
            TStringBuilder() << "pile state " << NKikimrBridge::TClusterState::EPileState_Name(state));
    }

    // ids of the parts of the bridged group, indexed by pile
    std::vector<ui32> GetPileGroups(TEnvironmentSetup& env, ui32 groupId) {
        const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        auto request = std::make_unique<TEvBlobStorage::TEvControllerGetGroup>();
        request->Record.AddGroupIDs(groupId);
        env.Runtime->SendToPipe(env.TabletId, edge, request.release(), Max<ui64>(),
            TTestActorSystem::GetPipeConfigWithRetries());
        auto reply = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(edge, false);
        std::vector<ui32> res;
        for (const auto& group : reply->Get()->Record.GetServiceSet().GetGroups()) {
            if (group.GetGroupID() == groupId) {
                for (const auto& pile : group.GetBridgeGroupState().GetPile()) {
                    res.push_back(pile.GetGroupId());
                }
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(res.size(), env.Settings.NumPiles);
        return res;
    }

    // current generation of the group as the node knows it
    ui32 GetNodeGroupGeneration(TEnvironmentSetup& env, ui32 groupId, ui32 nodeId) {
        const TActorId edge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
        env.Runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(nodeId), edge,
            new TEvNodeWardenQueryGroupInfo(groupId)), nodeId);
        auto info = env.WaitForEdgeActorEvent<TEvNodeWardenGroupInfo>(edge, false);
        UNIT_ASSERT_C(info->Get()->Record.HasGroup(), info->Get()->Record.DebugString());
        return info->Get()->Record.GetGroup().GetGroupGeneration();
    }

    // send the request to the physical group of the pile directly, bypassing the bridge proxy, and wait for the result
    template<typename TResult, typename TRequest>
    std::unique_ptr<TResult> QueryPileGroup(TEnvironmentSetup& env, ui32 pileGroupId, ui32 nodeId,
            TRequest *request) {
        request->ForceGroupGeneration = GetNodeGroupGeneration(env, pileGroupId, nodeId);
        const TActorId edge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, pileGroupId, request);
        });
        auto res = env.WaitForEdgeActorEvent<TResult>(edge, false);
        return std::unique_ptr<TResult>(res->Release().Release());
    }

    // read the blob from the physical group of the pile, so that the bridge proxy can't restore it
    NKikimrProto::EReplyStatus ReadFromPileGroup(TEnvironmentSetup& env, ui32 pileGroupId, ui32 nodeId,
            const TLogoBlobID& id, const TString& data) {
        const auto res = QueryPileGroup<TEvBlobStorage::TEvGetResult>(env, pileGroupId, nodeId,
            new TEvBlobStorage::TEvGet(id, 0, 0, TInstant::Max(), NKikimrBlobStorage::FastRead));
        UNIT_ASSERT_VALUES_EQUAL_C(res->Status, NKikimrProto::OK, res->ToString());
        UNIT_ASSERT_VALUES_EQUAL(res->ResponseSz, 1);
        if (res->Responses[0].Status == NKikimrProto::OK) {
            UNIT_ASSERT_VALUES_EQUAL(res->Responses[0].Buffer.ConvertToString(), data);
        }
        return res->Responses[0].Status;
    }

    TEnvironmentSetup::TSettings MakeTwoPileSettings() {
        return {
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        };
    }

    TEnvironmentSetup::TSettings MakeThreePileSettings() {
        return {
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        };
    }

    void PutToPileGroup(TEnvironmentSetup& env, ui32 pileGroupId, ui32 nodeId, const TLogoBlobID& id, const TString& data,
            bool issueKeepFlag = false) {
        auto res = QueryPileGroup<TEvBlobStorage::TEvPutResult>(env, pileGroupId, nodeId,
            new TEvBlobStorage::TEvPut(TEvBlobStorage::TEvPut::TParameters{
                .BlobId = id,
                .Buffer = TRope(data),
                .Deadline = TInstant::Max(),
                .IssueKeepFlag = issueKeepFlag,
            }));
        UNIT_ASSERT_VALUES_EQUAL_C(res->Status, NKikimrProto::OK, res->ToString());
    }

    // VDisks apply the barrier once they know their quorum has it; the unkept blob behind it vanishes then
    void WaitForBarrierInEffect(TEnvironmentSetup& env, ui32 pileGroupId, ui32 nodeId, const TLogoBlobID& probe,
            const TString& data) {
        WaitUntil(env, [&] { return ReadFromPileGroup(env, pileGroupId, nodeId, probe, data) == NKikimrProto::NODATA; },
            TStringBuilder() << "barrier in effect in GroupId# " << pileGroupId, TDuration::Seconds(1), 300);
    }

    void CollectGarbage(TEnvironmentSetup& env, TEvBlobStorage::TEvCollectGarbage *request,
            std::optional<ui32> pileGroupId = std::nullopt, ui32 groupId = 0) {
        std::unique_ptr<TEvBlobStorage::TEvCollectGarbageResult> res;
        if (pileGroupId) {
            res = QueryPileGroup<TEvBlobStorage::TEvCollectGarbageResult>(env, *pileGroupId, 1, request);
        } else {
            const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, request);
            });
            res.reset(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(edge, false)->Release().Release());
        }
        UNIT_ASSERT_VALUES_EQUAL_C(res->Status, NKikimrProto::OK, res->ToString());
    }

    void CheckSyncerCollectsObsoleteKeptBlob(std::optional<NKikimrProto::EReplyStatus> confirmationError = {},
            bool threePiles = false) {
        TEnvironmentSetup env(threePiles ? MakeThreePileSettings() : MakeTwoPileSettings());
        env.CreatePool();
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();
        const auto pileGroups = GetPileGroups(env, groupId);
        const TString data = "blob collected while the target pile is disconnected";
        const TLogoBlobID id(100500, 1, 1, 0, data.size(), 0);
        for (ui32 pile = 0; pile < pileGroups.size(); ++pile) {
            PutToPileGroup(env, pileGroups[pile], 1 + 8 * pile, id, data, true);
        }

        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(30));
        CollectGarbage(env, new TEvBlobStorage::TEvCollectGarbage(id.TabletID(), 1, 0, 0, true, 1, 10,
            nullptr, new TVector<TLogoBlobID>{id}, TInstant::Max(), false), {}, groupId);
        WaitForBarrierInEffect(env, pileGroups[0], 1, id, data);
        if (threePiles) {
            WaitForBarrierInEffect(env, pileGroups[2], 17, id, data);
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadFromPileGroup(env, pileGroups[1], 9, id, data), NKikimrProto::OK);

        TActorId failedSyncer;
        bool failureReported = false;
        ui32 releases = 0;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (!ev->HasEvent()) {
                return true;
            }
            if (confirmationError && ev->GetTypeRewrite() == TEvBlobStorage::EvGet &&
                    ev->Recipient == MakeBlobStorageProxyID(pileGroups[0])) {
                auto *msg = ev->Get<TEvBlobStorage::TEvGet>();
                IActor *actor = env.Runtime->GetActor(ev->Sender);
                if (msg->IsIndexOnly && msg->QuerySize == 1 && msg->Queries[0].Id == id && actor &&
                        TypeName(*actor).Contains("TSyncerActor")) {
                    UNIT_ASSERT(msg->ForceGroupGeneration);
                    failedSyncer = ev->Sender;
                    auto result = msg->MakeErrorResponse(*confirmationError, "source confirmation failed",
                        TGroupId::FromValue(pileGroups[0]));
                    env.Runtime->Send(new IEventHandle(ev->Sender, ev->Recipient, result.release(), 0, ev->Cookie), nodeId);
                    return false;
                }
            }
            if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType && ev->Sender == failedSyncer) {
                UNIT_ASSERT(ev->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->ErrorReason);
                failureReported = true;
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvCollectGarbage) {
                const auto *msg = ev->Get<TEvBlobStorage::TEvCollectGarbage>();
                if (msg->WriteSource == TWriteSource::SyncerMergeGC && msg->DoNotKeep &&
                        std::ranges::find(*msg->DoNotKeep, id) != msg->DoNotKeep->end()) {
                    UNIT_ASSERT(msg->ForceGroupGeneration);
                    ++releases;
                }
            }
            return true;
        };
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        if (confirmationError) {
            WaitUntil(env, [&] { return failureReported; }, "failed source confirmation",
                TDuration::Seconds(1), 300);
            UNIT_ASSERT_VALUES_EQUAL(releases, 0);
            UNIT_ASSERT_VALUES_EQUAL(ReadFromPileGroup(env, pileGroups[1], 9, id, data), NKikimrProto::OK);
            confirmationError.reset();
        }
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_C(releases, "the syncer must release the obsolete target Keep");
        WaitForBarrierInEffect(env, pileGroups[1], 9, id, data);
    }

} // namespace

Y_UNIT_TEST_SUITE(BridgeKeepFlags) {
    Y_UNIT_TEST(SyncerCollectsObsoleteKeptBlob) {
        CheckSyncerCollectsObsoleteKeptBlob();
    }

    Y_UNIT_TEST(SyncerCollectsObsoleteKeptBlobAcrossSources) {
        CheckSyncerCollectsObsoleteKeptBlob({}, true);
    }

    Y_UNIT_TEST(SyncerRetriesFailedAbsenceCheck) {
        CheckSyncerCollectsObsoleteKeptBlob(NKikimrProto::ERROR);
    }

    Y_UNIT_TEST(SyncerRetriesRacingAbsenceCheck) {
        CheckSyncerCollectsObsoleteKeptBlob(NKikimrProto::RACE);
    }

    // Keep reaches the target during metadata synchronization while Put still goes only to the source. A target
    // scan seeing that new Keep must not interpret an earlier source scan's absence as a deletion.
    Y_UNIT_TEST(SyncerKeepsBlobWrittenBetweenScans) {
        TEnvironmentSetup env(MakeTwoPileSettings());
        env.CreatePool();
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();
        const auto pileGroups = GetPileGroups(env, groupId);

        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(30));

        enum { WAIT_BARRIER_SCAN, WAIT_BLOB_SCAN, HELD, RELEASED } state = WAIT_BARRIER_SCAN;
        std::unique_ptr<IEventHandle> held;
        ui32 heldNodeId = 0;
        bool sourceScanFinished = false;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (state == HELD && ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilateResult && ev->HasEvent() &&
                    ev->Recipient == held->Sender && ev->Get<TEvBlobStorage::TEvAssimilateResult>()->Status == NKikimrProto::OK) {
                sourceScanFinished = true;
            }
            if (ev->GetTypeRewrite() != TEvBlobStorage::EvAssimilate || !ev->HasEvent() ||
                    ev->Recipient != MakeBlobStorageProxyID(pileGroups[1])) {
                return true;
            }
            const auto *msg = ev->Get<TEvBlobStorage::TEvAssimilate>();
            const bool barrierScan = msg->SkipBlocksUpTo && !msg->SkipBarriersUpTo && msg->SkipBlobsUpTo;
            const bool blobScan = msg->SkipBlocksUpTo && msg->SkipBarriersUpTo && !msg->SkipBlobsUpTo;
            if (state == WAIT_BARRIER_SCAN && barrierScan) {
                state = WAIT_BLOB_SCAN;
            } else if (state == WAIT_BLOB_SCAN && blobScan) {
                held = std::move(ev);
                heldNodeId = nodeId;
                state = HELD;
                return false;
            }
            return true;
        };
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        WaitUntil(env, [&] { return sourceScanFinished; }, "source scan while target scan is held",
            TDuration::Seconds(1), 600);

        const TString data = "kept blob written between sync scans";
        const TLogoBlobID id(100500, 1, 5, 0, data.size(), 0);
        const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, new TEvBlobStorage::TEvPut(id, data, TInstant::Max()));
        });
        auto put = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL_C(put->Get()->Status, NKikimrProto::OK, put->Get()->ToString());
        CollectGarbage(env, new TEvBlobStorage::TEvCollectGarbage(id.TabletID(), 1, 0, 0, false, 0, 0,
            new TVector<TLogoBlobID>{id}, nullptr, TInstant::Max(), false), {}, groupId);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromPileGroup(env, pileGroups[1], 9, id, data), NKikimrProto::NODATA);

        state = RELEASED;
        env.Runtime->Send(held.release(), heldNodeId);
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        env.Runtime->FilterFunction = {};

        // First prove the barrier takes effect using an unkept probe, then check the kept blob in each physical group.
        const TLogoBlobID probe(100500, 1, 6, 0, data.size(), 0);
        for (ui32 pile : {0, 1}) {
            PutToPileGroup(env, pileGroups[pile], 1 + 8 * pile, probe, data);
        }
        CollectGarbage(env, new TEvBlobStorage::TEvCollectGarbage(id.TabletID(), 1, 1, 0, true, 1, 10,
            nullptr, nullptr, TInstant::Max(), false), {}, groupId);
        for (ui32 pile : {0, 1}) {
            WaitForBarrierInEffect(env, pileGroups[pile], 1 + 8 * pile, probe, data);
            UNIT_ASSERT_VALUES_EQUAL_C(ReadFromPileGroup(env, pileGroups[pile], 1 + 8 * pile, id, data),
                NKikimrProto::OK, "kept blob lost in pile " << pile);
        }
    }

}
