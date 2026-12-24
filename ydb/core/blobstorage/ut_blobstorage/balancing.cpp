#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/vdisk/balance/defs.h>
#include <ydb/core/blobstorage/vdisk/huge/blobstorage_hullhuge.h>
#include <ydb/core/blobstorage/vdisk/repl/blobstorage_replbroker.h>
#include <ydb/core/util/random.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/iterator/enumerate.h>

#include <array>
#include <map>
#include <set>


using TPartsLocations = TVector<TVector<ui8>>;

TString ToString(const TPartsLocations& partsLocations) {
    TStringBuilder b;
    b << "[";
    for (const auto& parts: partsLocations) {
        if (parts.size() == 0) {
            b << ". ";
        } else {
            for (auto x: parts) {
                b << ToString(x);
            }
            b << " ";
        }
    }
    b << "]";
    return b;
}


struct TTestEnv {
    TTestEnv(ui32 nodeCount, TBlobStorageGroupType erasure, ui32 minHugeBlobInBytes = 0, TFeatureFlags flags = {})
    : Env({
        .NodeCount = nodeCount,
        .VDiskReplPausedAtStart = false,
        .Erasure = erasure,
        .ConfigPreprocessor = [minHugeBlobInBytes](ui32, TNodeWardenConfig& conf) {
            auto* balancingConf = conf.BlobStorageConfig->MutableVDiskBalancingConfig();
            balancingConf->SetEnableSend(true);
            balancingConf->SetEnableDelete(true);
            balancingConf->SetBalanceOnlyHugeBlobs(false);
            balancingConf->SetSecondsToSleepIfNothingToDo(1);
            if (minHugeBlobInBytes) {
                auto* device = conf.BlobStorageConfig->MutableVDiskPerformanceSettings()->AddVDiskTypes();
                device->SetPDiskType(NKikimrBlobStorage::ROT);
                device->SetMinHugeBlobSizeInBytes(minHugeBlobInBytes);
            }
        },
        .FeatureFlags = flags,
    })
    {
        Env.CreateBoxAndPool(1, 1);
        Env.Sim(TDuration::Minutes(1));

        auto groups = Env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        GroupInfo = Env.GetGroupInfo(groups.front());

        for (ui32 i = 0; i < Env.Settings.NodeCount; ++i) {
            RunningNodes.insert(i);
        }
    }

    static TString PrepareData(const ui32 dataLen, const ui32 start) {
        TString data(Reserve(dataLen));
        for (ui32 i = 0; i < dataLen; ++i) {
            data.push_back('a' + (start + i) % 26);
        }
        return data;
    };

    NKikimrProto::EReplyStatus SendPut(ui32 step, const TString& data) {
        const TLogoBlobID id(1, 1, step, 0, data.size(), 0);
        Cerr << "SEND TEvPut with key " << id.ToString() << Endl;
        const TActorId sender = Env.Runtime->AllocateEdgeActor(GroupInfo->GetActorId(*RunningNodes.begin()).NodeId(), __FILE__, __LINE__);
        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(id, data, TInstant::Max());
        Env.Runtime->WrapInActorContext(sender, [&] {
            SendToBSProxy(sender, GroupInfo->GroupID, ev.release());
        });
        auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(sender, false);
        Cerr << "TEvPutResult: " << res->Get()->ToString() << Endl;
        return res->Get()->Status;
    };

    void SendPut(ui32 step, const TString& data, NKikimrProto::EReplyStatus expectedStatus) {
        UNIT_ASSERT_VALUES_EQUAL(SendPut(step, data), expectedStatus);
    };

    auto SendGet(ui32 step, ui32 dataSize, bool mustRestoreFirst=false) {
        const TLogoBlobID blobId(1, 1, step, 0, dataSize, 0);
        const TActorId sender = Env.Runtime->AllocateEdgeActor(GroupInfo->GetActorId(*RunningNodes.begin()).NodeId(), __FILE__, __LINE__);
        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(
            blobId,
            /* shift */ 0,
            /* size */ dataSize,
            TInstant::Max(),
            NKikimrBlobStorage::EGetHandleClass::FastRead,
            mustRestoreFirst
        );
        Env.Runtime->WrapInActorContext(sender, [&] () {
            SendToBSProxy(sender, GroupInfo->GroupID, ev.release());
        });
        TInstant getDeadline = Env.Now() + TDuration::Seconds(30);
        auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(sender, /* termOnCapture */ false, getDeadline);
        return res;
    };

    TActorId GetQueue(const TVDiskID& vDiskId) {
        if (!Queues.contains(vDiskId)) {
            Queues[vDiskId] = Env.CreateQueueActor(vDiskId, NKikimrBlobStorage::EVDiskQueueId::GetFastRead, 1000);
        }
        return Queues[vDiskId];
    }

    TVector<ui32> GetParts(ui32 position, const TLogoBlobID& blobId) {
        if (!RunningNodes.contains(position)) {
            return {};
        }
        auto vDiskId = GroupInfo->GetVDiskId(position);
        auto ev = TEvBlobStorage::TEvVGet::CreateExtremeIndexQuery(
            vDiskId, TInstant::Max(), NKikimrBlobStorage::EGetHandleClass::AsyncRead,
            TEvBlobStorage::TEvVGet::EFlags::None, 0,
            {{blobId, 0, 0}}
        );
        const TActorId sender = Env.Runtime->AllocateEdgeActor(GroupInfo->GetActorId(*RunningNodes.begin()).NodeId(), __FILE__, __LINE__);
        TVector<ui32> partsRes;

        auto queueId = GetQueue(vDiskId);
        Env.Runtime->WrapInActorContext(sender, [&] {
            Env.Runtime->Send(IEventHandle::Create(queueId, sender, ev.release()));
        });
        auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(sender, false);
        auto parts = res->Get()->Record.GetResult().at(0).GetParts();
        partsRes = TVector<ui32>(parts.begin(), parts.end());
        return partsRes;
    }

    TPartsLocations GetExpectedPartsLocations(const TLogoBlobID& blobId) {
        TPartsLocations result(GroupInfo->GetTopology().GType.BlobSubgroupSize());
        TBlobStorageGroupInfo::TOrderNums orderNums;
        GroupInfo->GetTopology().PickSubgroup(blobId.Hash(), orderNums);
        for (ui32 i = 0; i < GroupInfo->GetTopology().GType.TotalPartCount(); ++i) {
            result[orderNums[i]].push_back(i + 1);
        }
        return result;
    }

    TPartsLocations GetActualPartsLocations(const TLogoBlobID& blobId) {
        TPartsLocations result(GroupInfo->GetTopology().GType.BlobSubgroupSize());
        for (ui32 i = 0; i < result.size(); ++i) {
            for (ui32 part: GetParts(i, blobId)) {
                result[i].push_back(part);
            }
            Sort(result[i].begin(), result[i].end());
        }
        return result;
    }

    bool CheckPartsLocations(const TLogoBlobID& blobId) {
        auto expectedParts = GetExpectedPartsLocations(blobId);
        auto actualParts = GetActualPartsLocations(blobId);
        TString errMsg = ToString(expectedParts) + " != " + ToString(actualParts) + " Key: " + blobId.ToString();
        UNIT_ASSERT_VALUES_EQUAL_C(expectedParts.size(), actualParts.size(), errMsg);

        for (ui32 i = 0; i < expectedParts.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(expectedParts[i].size(), actualParts[i].size(), errMsg);
            for (ui32 j = 0; j < expectedParts[i].size(); ++j) {
                UNIT_ASSERT_VALUES_EQUAL_C(expectedParts[i][j], actualParts[i][j], errMsg);
            }
        }

        return true;
    }

    void StopNode(ui32 position) {
        if (!RunningNodes.contains(position)) {
            return;
        }
        Env.StopNode(GroupInfo->GetActorId(position).NodeId());
        RunningNodes.erase(position);
    }

    void StartNode(ui32 position) {
        if (RunningNodes.contains(position)) {
            return;
        }
        Env.StartNode(GroupInfo->GetActorId(position).NodeId());
        RunningNodes.insert(position);
        for (auto [_, queueId]: Queues) {
            Env.Runtime->Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, queueId, {}, nullptr, 0), queueId.NodeId());
        }
        Queues.clear();
    }

    void SetVDiskReadOnly(ui32 position, bool value) {
        const TVDiskID& someVDisk = GroupInfo->GetVDiskId(position);
        auto baseConfig = Env.FetchBaseConfig();

        const auto& somePDisk = baseConfig.GetPDisk(position);
        const auto& someVSlot = baseConfig.GetVSlot(position);
        Cerr << "Setting VDisk read-only to " << value << " for position " << position << Endl;
        if (!value) {
            Env.PDiskMockStates[{somePDisk.GetNodeId(), somePDisk.GetPDiskId()}]->SetReadOnly(someVDisk, value);
        }
        Env.SetVDiskReadOnly(somePDisk.GetNodeId(), somePDisk.GetPDiskId(), someVSlot.GetVSlotId().GetVSlotId(), someVDisk, value);
        Env.Sim(TDuration::Seconds(30));
        if (value) {
            Env.PDiskMockStates[{somePDisk.GetNodeId(), somePDisk.GetPDiskId()}]->SetReadOnly(someVDisk, value);
        }
    }

    TEnvironmentSetup* operator->() {
        return &Env;
    }

    TEnvironmentSetup Env;
    TIntrusivePtr<TBlobStorageGroupInfo> GroupInfo;
    THashSet<ui32> RunningNodes;
    THashMap<TVDiskID, TActorId> Queues;
};

TLogoBlobID MakeLogoBlobId(ui32 step, ui32 dataSize) {
    return TLogoBlobID(1, 1, step, 0, dataSize, 0);
}

struct TStopOneNodeTest {
    TTestEnv Env;
    TString data;

    void RunTest() {
        ui32 step = 0;

        { // Check just a normal put works
            Env.SendPut(++step, data, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(Env.SendGet(step, data.size())->Get()->Responses[0].Buffer.ConvertToString(), data);
            Env.CheckPartsLocations(MakeLogoBlobId(step, data.size()));
        }


        { // Stop one node that should have a part, make put, start it and check that blob would be moved from handoff on main
            auto blobId = MakeLogoBlobId(++step, data.size());
            auto locations = Env.GetExpectedPartsLocations(blobId);
            ui32 nodeIdWithBlob = 0;
            while (locations[nodeIdWithBlob].size() == 0) ++nodeIdWithBlob;

            Env.StopNode(nodeIdWithBlob);
            Env.SendPut(step, data, NKikimrProto::OK);
            Env->Sim(TDuration::Seconds(10));
            Env.StartNode(nodeIdWithBlob);
            Env->Sim(TDuration::Seconds(60));
            Cerr << "Start compaction" << Endl;
            for (ui32 pos = 0; pos < Env->Settings.NodeCount; ++pos) {
                Env->CompactVDisk(Env.GroupInfo->GetActorId(pos));
            }
            Env->Sim(TDuration::Seconds(30));
            Cerr << "Finish compaction" << Endl;

            Env.CheckPartsLocations(MakeLogoBlobId(step, data.size()));
            UNIT_ASSERT_VALUES_EQUAL(Env.SendGet(step, data.size())->Get()->Responses[0].Buffer.ConvertToString(), data);
        }
    }
};

struct TDontSendToReadOnlyTest {
    TTestEnv Env;
    TString data;

    void RunTest() {
        ui32 step = 0;

        { // Check just a normal put works
            Env.SendPut(++step, data, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(Env.SendGet(step, data.size())->Get()->Responses[0].Buffer.ConvertToString(), data);
            Env.CheckPartsLocations(MakeLogoBlobId(step, data.size()));
        }


        {
            auto blobId = MakeLogoBlobId(++step, data.size());
            auto locations = Env.GetExpectedPartsLocations(blobId);
            ui32 nodeIdWithBlob = 0;
            while (locations[nodeIdWithBlob].size() == 0) ++nodeIdWithBlob;

            Env.SetVDiskReadOnly(nodeIdWithBlob, true);
            Env.SendPut(step, data, NKikimrProto::OK);

            // Check that balancing does not send anything when vdisk in readonly mode
            Env.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvVPut || ev->GetTypeRewrite() == TEvBlobStorage::EvVMultiPut) {
                    UNIT_ASSERT(false);
                }
                return true;
            };
            Env->Sim(TDuration::Seconds(60));
            Env.Env.Runtime->FilterFunction = {};

            Env.SetVDiskReadOnly(nodeIdWithBlob, false);

            Env->Sim(TDuration::Seconds(60));

            Cerr << "Start compaction" << Endl;
            for (ui32 pos = 0; pos < Env->Settings.NodeCount; ++pos) {
                Env->CompactVDisk(Env.GroupInfo->GetActorId(pos));
            }
            Env->Sim(TDuration::Seconds(30));
            Cerr << "Finish compaction" << Endl;

            Env.CheckPartsLocations(MakeLogoBlobId(step, data.size()));
            UNIT_ASSERT_VALUES_EQUAL(Env.SendGet(step, data.size())->Get()->Responses[0].Buffer.ConvertToString(), data);
        }
    }
};

struct TRandomTest {
    TTestEnv Env;
    ui32 NumIters;
    ui32 MaxBlobSize;

    void RunTest() {
        srand(123456);
        TVector<TString> data(Reserve(NumIters));

        TVector<ui32> successfulSteps;

        for (ui32 step = 0; step < NumIters; ++step) {
            Cerr << "Step = " << step << Endl;
            data.push_back(GenRandomBuffer(16 + random() % MaxBlobSize));

            if (Env.SendPut(step, data.back()) == NKikimrProto::OK) {
                successfulSteps.push_back(step);
            }

            if (random() % 10 == 1 && Env.RunningNodes.size() + 2 > Env->Settings.NodeCount) {
                ui32 pos = random() % Env->Settings.NodeCount;
                Cerr << "Stop node " << pos << Endl;
                Env.StopNode(pos);
                Env->Sim(TDuration::Seconds(10));
            }

            if (random() % 10 == 1) {
                for (ui32 pos = 0; pos < Env->Settings.NodeCount; ++pos) {
                    if (!Env.RunningNodes.contains(pos)) {
                        Cerr << "Start node " << pos << Endl;
                        Env.StartNode(pos);
                        Env->Sim(TDuration::Seconds(10));
                        break;
                    }
                }
            }

            if (random() % 50 == 1) {
                ui32 pos = random() % Env->Settings.NodeCount;
                if (Env.RunningNodes.contains(pos)) {
                    Cerr << "Compact vdisk " << pos << Endl;
                    Env->CompactVDisk(Env.GroupInfo->GetActorId(pos));
                    Env->Sim(TDuration::Seconds(10));
                }
            }

            // Wipe random node
            if (random() % 100 == 1) {
                ui32 pos = random() % Env->Settings.NodeCount;
                if (Env.RunningNodes.contains(pos) && Env.RunningNodes.contains(0)) {
                    Cerr << "Wipe node " << pos << Endl;
                    auto baseConfig = Env->FetchBaseConfig();
                    const auto& someVSlot = baseConfig.GetVSlot(pos);
                    const auto& loc = someVSlot.GetVSlotId();
                    Env->Wipe(loc.GetNodeId(), loc.GetPDiskId(), loc.GetVSlotId(),
                        TVDiskID(someVSlot.GetGroupId(), someVSlot.GetGroupGeneration(), someVSlot.GetFailRealmIdx(),
                        someVSlot.GetFailDomainIdx(), someVSlot.GetVDiskIdx()));
                    Env->Sim(TDuration::Seconds(10));
                }
            }
        }

        UNIT_ASSERT(successfulSteps.size() > NumIters / 2);

        Cerr << "Starting nodes" << Endl;
        for (ui32 pos = 0; pos < Env->Settings.NodeCount; ++pos) {
            Env.StartNode(pos);
        }
        Env->Sim(TDuration::Seconds(60));

        Cerr << "Start compaction 1" << Endl;
        for (ui32 pos = 0; pos < Env->Settings.NodeCount; ++pos) {
            Env->CompactVDisk(Env.GroupInfo->GetActorId(pos));
        }
        Env->Sim(TDuration::Seconds(60));

        Cerr << "Start checking" << Endl;
        for (ui32 step: successfulSteps) {
            Env.CheckPartsLocations(MakeLogoBlobId(step, data[step].size()));
            UNIT_ASSERT_VALUES_EQUAL_C(Env.SendGet(step, data[step].size())->Get()->Responses[0].Buffer.ConvertToString(), data[step], MakeLogoBlobId(step, data[step].size()).ToString());
        }
    }
};


struct TTwoPartsOnOneNodeTest {
    TTestEnv Env;
    TString data;

    void RunTest() {
        ui32 step = 0;

        auto printActualBlobLocations = [&](const TLogoBlobID& blobId) {
            auto actualLocations = Env.GetActualPartsLocations(blobId);
            for (const auto& [pos, parts]: Enumerate(actualLocations)) {
                Cerr << "Node " << pos << ": ";
                for (ui32 part: parts) {
                    Cerr << part << " ";
                }
                Cerr << Endl;
            }
        };


        auto blobId = MakeLogoBlobId(++step, data.size());
        auto expectedLocations = Env.GetExpectedPartsLocations(blobId);
        TVector<ui32> partIdxToNodeId(6);
        TVector<ui32> handoffNodeIds;
        for (ui32 nodeId = 0; nodeId < expectedLocations.size(); ++nodeId) {
            if (expectedLocations[nodeId].empty()) {
                handoffNodeIds.push_back(nodeId);
            }

            for (ui32 partId: expectedLocations[nodeId]) {
                partIdxToNodeId[partId - 1] = nodeId;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(handoffNodeIds.size(), 2);

        // stop one main node and one handoff node, and send put, so that we have 1 part on handoff
        Env.StopNode(partIdxToNodeId[0]);
        Env.StopNode(handoffNodeIds[1]);
        Env.SendPut(step, data, NKikimrProto::OK);
        printActualBlobLocations(blobId);

        // start main node we stopped before, and stop another main node
        // so after get with restore we should have 2 parts on handoff
        Env.StartNode(partIdxToNodeId[0]);
        Env.StopNode(partIdxToNodeId[1]);
        Env->Sim(TDuration::Seconds(10));
        auto res = Env.SendGet(step, data.size(), true);
        printActualBlobLocations(blobId);

        UNIT_ASSERT_VALUES_EQUAL(Env.SendGet(step, data.size())->Get()->Responses[0].Buffer.ConvertToString(), data);
        auto actualLocations = Env.GetActualPartsLocations(blobId);
        // check that we really have 2 parts on handoff
        UNIT_ASSERT_VALUES_EQUAL(actualLocations[handoffNodeIds[0]].size(), 2);

        // start all stopped nodes
        Env.StartNode(partIdxToNodeId[1]);
        Env.StartNode(handoffNodeIds[1]);
        Env->Sim(TDuration::Seconds(30));

        // run compactions
        Cerr << "Start compaction 1" << Endl;
        for (ui32 pos = 0; pos < Env->Settings.NodeCount; ++pos) {
            Env->CompactVDisk(Env.GroupInfo->GetActorId(pos));
        }
        Env->Sim(TDuration::Seconds(30));
        Cerr << "Finish compaction 1" << Endl;

        Env.CheckPartsLocations(MakeLogoBlobId(step, data.size()));
        UNIT_ASSERT_VALUES_EQUAL(Env.SendGet(step, data.size())->Get()->Responses[0].Buffer.ConvertToString(), data);
    }
};



Y_UNIT_TEST_SUITE(VDiskBalancing) {

    TEnvironmentSetup::TSettings HandoffDeletionSettings(TFeatureFlags flags = {}) {
        return {
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .ConfigPreprocessor = [](ui32, TNodeWardenConfig& config) {
                auto* balancing = config.BlobStorageConfig->MutableVDiskBalancingConfig();
                balancing->SetEnableDelete(true);
                balancing->SetSecondsToSleepIfNothingToDo(1);
            },
            .FeatureFlags = flags,
        };
    }

    auto PutHandoffBlobs(TEnvironmentSetup& env, const TIntrusivePtr<TBlobStorageGroupInfo>& info, const TVDiskID& handoff) {
        std::array<TLogoBlobID, 3> ids;
        ui32 step = 0;
        for (auto& id : ids) {
            do {
                UNIT_ASSERT_LT(step, 1000);
                id = TLogoBlobID(1, 1, ++step, 0, 4_MB, 0);
            } while (info->GetVDiskInSubgroup(info->Type.TotalPartCount(), id.Hash()) != handoff ||
                    info->GetVDiskInSubgroup(0, id.Hash()) != info->GetVDiskInSubgroup(0, ids.front().Hash()));
        }
        std::map<TLogoBlobID, TString> handoffData;
        for (const auto& id : ids) {
            TDataPartSet parts;
            info->Type.SplitData(TErasureType::CrcModeNone, TString(id.BlobSize(), char(id.Step())), parts);
            for (ui32 i = 0; i < info->Type.TotalPartCount(); ++i) {
                const auto disk = i ? info->GetVDiskInSubgroup(i, id.Hash()) : handoff;
                env.PutBlob(disk, TLogoBlobID(id, i + 1), parts.Parts[i].OwnedString.ConvertToString());
            }
            handoffData.emplace(id, parts.Parts.front().OwnedString.ConvertToString());
        }
        return std::pair(std::move(ids), std::move(handoffData));
    }

    Y_UNIT_TEST_TWIN(DeleterIgnoresInvalidMainReplyItem, outOfRangeCookie) {
        TEnvironmentSetup env(HandoffDeletionSettings());
        env.CreateBoxAndPool(1, 1);
        const auto info = env.GetGroupInfo(env.GetGroups().front());
        const auto handoff = info->GetVDiskId(0);
        const auto actorId = info->GetActorId(handoff);
        const auto [ids, handoffData] = PutHandoffBlobs(env, info, handoff);
        const auto& [a, b, c] = ids;

        bool corrupted = false;
        bool deleted = false;
        TVector<TLogoBlobID> retry;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Recipient.NodeId() != actorId.NodeId()) {
                return true;
            }
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvVGetResult: {
                    auto& record = ev->Get<TEvBlobStorage::TEvVGetResult>()->Record;
                    if (!record.GetMsgQoS().HasBalancingVDiskId() || corrupted) {
                        break;
                    }
                    // A and C share a main VDisk. Only A's confirmation is invalid.
                    UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), 2);
                    auto* item = record.MutableResult(0);
                    UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(item->GetBlobID()), a);
                    UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(record.GetResult(1).GetBlobID()), c);
                    UNIT_ASSERT_VALUES_EQUAL(item->GetParts(0), 1);
                    if (outOfRangeCookie) {
                        item->SetCookie(ui64{1} << 32);
                    } else {
                        LogoBlobIDFromLogoBlobID(b, item->MutableBlobID());
                    }
                    corrupted = true;
                    break;
                }
                case TEvBlobStorage::EvBalancingSendPartsOnMain:
                    retry = ev->Get<NBalancing::TEvBalancingSendPartsOnMain>()->Ids;
                    break;
                case TEvBlobStorage::EvDelLogoBlobDataSyncLog:
                    UNIT_ASSERT_VALUES_EQUAL(ev->Get<TEvDelLogoBlobDataSyncLog>()->Id, c);
                    break;
                case TEvBlobStorage::EvDelLogoBlobDataSyncLogResult:
                    UNIT_ASSERT_VALUES_EQUAL(ev->Get<TEvDelLogoBlobDataSyncLogResult>()->Id, c);
                    deleted = true;
                    break;
            }
            return true;
        };
        for (const auto& id : {a, c}) {
            env.PutBlob(info->GetVDiskInSubgroup(0, id.Hash()), TLogoBlobID(id, 1), handoffData.at(id));
        }
        const auto deadline = env.Now() + TDuration::Minutes(5);
        env.Runtime->Sim([&] { return env.Now() < deadline && !deleted; });
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT(corrupted);
        UNIT_ASSERT(deleted);
        UNIT_ASSERT_VALUES_EQUAL(retry.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(retry.front(), TLogoBlobID(a, 1));
        for (const auto& id : {a, b}) {
            env.CheckBlob(actorId, handoff, TLogoBlobID(id, 1), handoffData.at(id));
        }
    }

    Y_UNIT_TEST_TWIN(CompactionKeepsHandoffDeletionWithItsKey, planned) {
        std::set<TLogoBlobID> confirmed;
        std::multiset<TDiskPart> releasedSlots;
        bool releasedLogoBlobsLease = false;
        TFeatureFlags flags;
        flags.SetEnableVDiskPlannedCompaction(planned);
        TEnvironmentSetup env(HandoffDeletionSettings(flags));
        env.CreateBoxAndPool(1, 1);
        const auto info = env.GetGroupInfo(env.GetGroups().front());
        const auto handoff = info->GetVDiskId(0);
        const auto actorId = info->GetActorId(handoff);
        const auto [ids, handoffData] = PutHandoffBlobs(env, info, handoff);
        const auto& [a, b, c] = ids;
        env.CompactVDisk(actorId, /*freshOnly=*/true);

        using TLayout = TEvBlobStorage::TEvCaptureVDiskLayoutResult;
        auto hugeRecords = [&] {
            std::map<TLogoBlobID, TLayout::TLayoutRecord> records;
            auto layout = env.SyncQuery<TLayout, TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
            for (const auto& item : layout->Layout) {
                if (item.RecordType == TLayout::ERecordType::HugeBlob && item.BlobId.TabletID() == a.TabletID()) {
                    UNIT_ASSERT(records.emplace(item.BlobId, item).second);
                }
            }
            return records;
        };
        UNIT_ASSERT_VALUES_EQUAL(hugeRecords().size(), ids.size());

        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Recipient.NodeId() == actorId.NodeId()) {
                switch (ev->GetTypeRewrite()) {
                    case TEvBlobStorage::EvDelLogoBlobDataSyncLogResult:
                        confirmed.insert(ev->Get<TEvDelLogoBlobDataSyncLogResult>()->Id);
                        break;
                    case TEvBlobStorage::EvHullFreeHugeSlots: {
                        const auto& parts = ev->Get<TEvHullFreeHugeSlots>()->HugeBlobs;
                        releasedSlots.insert(parts.begin(), parts.end());
                        break;
                    }
                    case TEvBlobStorage::EvCompactionBidder: {
                        const auto* msg = ev->Get<NPDisk::TEvCompactionBidder>();
                        if (msg->Kind == NPDisk::TEvCompactionBidder::EKind::Release &&
                                msg->BidderId == static_cast<ui32>(EHullDbType::LogoBlobs)) {
                            releasedLogoBlobsLease = true;
                        }
                        break;
                    }
                }
            }
            return true;
        };
        // Only A and C have a copy on the main VDisk that the balancer can confirm.
        for (const auto& id : {a, c}) {
            env.PutBlob(info->GetVDiskInSubgroup(0, id.Hash()), TLogoBlobID(id, 1), handoffData.at(id));
        }
        const auto markerDeadline = env.Now() + TDuration::Minutes(5);
        env.Runtime->Sim([&] { return env.Now() < markerDeadline && !(confirmed.contains(a) && confirmed.contains(c)); });
        UNIT_ASSERT(confirmed.contains(a) && confirmed.contains(c));
        UNIT_ASSERT(!confirmed.contains(b));
        env.CompactVDisk(actorId, /*freshOnly=*/true);

        const auto before = hugeRecords();
        const ui64 inputSst = before.at(a).SstId;
        UNIT_ASSERT(inputSst);
        std::set<TDiskPart> slots;
        for (const auto& id : ids) {
            const auto& record = before.at(id);
            UNIT_ASSERT_VALUES_EQUAL(record.SstId, inputSst);
            UNIT_ASSERT(slots.insert(record.Location).second);
            UNIT_ASSERT(!releasedSlots.contains(record.Location));
        }

        if (planned) {
            const auto [nodeId, pdiskId, slotId] = DecomposeVDiskServiceId(actorId);
            env.SetIcbControl(nodeId, "VDiskControls.HullCompEmergencyEnableAtColor", NKikimrBlobStorage::TPDiskSpaceColor::RED);
            env.PDiskMockStates.at({nodeId, pdiskId})->SetStatusFlags(NKikimrBlobStorage::TPDiskSpaceColor::YELLOW);
        }
        env.WithQueueId(handoff, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
            auto res = env.SyncQuery<TEvBlobStorage::TEvVCollectGarbageResult, TEvBlobStorage::TEvVCollectGarbage>(
                queue, a.TabletID(), a.Generation(), 1, a.Channel(), true, a.Generation(), a.Step(), /*hard=*/true,
                nullptr, nullptr, handoff, TInstant::Max());
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetStatus(), NKikimrProto::OK);
        });
        env.SyncQuery<TEvCompactVDiskResult, TEvCompactVDisk>(actorId, Mask(EHullDbType::LogoBlobs),
            TEvCompactVDisk::EMode::FULL, THashSet<ui64>{inputSst});

        env.CheckBlob(actorId, handoff, TLogoBlobID(b, 1), handoffData.at(b));
        const auto after = hugeRecords();
        UNIT_ASSERT_VALUES_EQUAL(after.size(), 1);
        UNIT_ASSERT_EQUAL(after.at(b).Location, before.at(b).Location);
        UNIT_ASSERT_UNEQUAL(after.at(b).SstId, inputSst);
        // The huge keeper receives the committed releases once earlier Hull snapshots are gone.
        const auto releaseDeadline = env.Now() + TDuration::Minutes(5);
        env.Runtime->Sim([&] { return env.Now() < releaseDeadline && !releasedSlots.contains(before.at(c).Location); });
        UNIT_ASSERT_VALUES_EQUAL(releasedSlots.count(before.at(a).Location), 1);
        UNIT_ASSERT_VALUES_EQUAL(releasedSlots.count(before.at(b).Location), 0);
        UNIT_ASSERT_VALUES_EQUAL(releasedSlots.count(before.at(c).Location), 1);
        UNIT_ASSERT_VALUES_EQUAL(releasedLogoBlobsLease, planned);
        env.Runtime->FilterFunction = {};
    }

    void EnterMirror3dcFailure(TTestEnv& env, ui32 leavingRealm) {
        using TRealm = NKikimrBlobStorage::TDataCenterState;
        const ui32 groupId = env.GroupInfo->GroupID.GetRawId();
        NKikimrBlobStorage::TConfigRequest request;
        auto* group = request.AddCommand()->MutableDefineGroupState()->AddGroups();
        group->SetGroupId(groupId);
        group->SetGroupState(NKikimrBlobStorage::TGroupState::DC_FAILURE);
        for (ui32 realm = 0; realm < 3; ++realm) {
            group->AddFailRealmStates(realm == leavingRealm ? TRealm::LEAVING : TRealm::INCLUDED);
        }
        const auto result = env->Invoke(request);
        UNIT_ASSERT_C(result.GetSuccess(), result.DebugString());
        env->Sim(TDuration::Seconds(1));
        env.GroupInfo = env->GetGroupInfo(groupId);
        UNIT_ASSERT(env.GroupInfo->GetMirror3dcState().State == NKikimrBlobStorage::TGroupState::DC_FAILURE);
    }

    Y_UNIT_TEST(Mirror3dcKeepsHandoffsWhileRealmIsLeaving) {
        TTestEnv env(9, TBlobStorageGroupType::ErasureMirror3dc);
        const TString data(1024, 'x');
        const auto id = MakeLogoBlobId(1, data.size());
        const auto disk = [&](ui32 index) { return env.GroupInfo->GetVDiskInSubgroup(index, id.Hash()); };
        const auto handoff = env.GroupInfo->GetActorId(disk(3));
        ui32 rounds = 0;
        ui32 deletions = 0;
        env->Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvRunMirror3dcRepair) {
                return false; // Keep the realm in LEAVING while balancing runs.
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvStartBalancing && ev->Recipient.NodeId() == handoff.NodeId()) {
                ++rounds;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvDelLogoBlobDataSyncLog
                    && ev->Get<TEvDelLogoBlobDataSyncLog>()->Id == id) {
                ++deletions;
            }
            return true;
        };
        EnterMirror3dcFailure(env, disk(2).FailRealm);
        // The proxy can only write to the two included realms, so each needs two copies.
        env->PutBlob(env.GroupInfo->GroupID.GetRawId(), id, data);
        auto checkCopies = [&] {
            for (ui32 index : {0u, 1u, 3u, 4u}) {
                const auto vdisk = disk(index);
                env->CheckBlob(env.GroupInfo->GetActorId(vdisk), vdisk, TLogoBlobID(id, index % 3 + 1), data);
            }
        };
        checkCopies();
        const auto deadline = env->Now() + TDuration::Minutes(2);
        env->Runtime->Sim([&] { return env->Now() < deadline && rounds < 6; });
        UNIT_ASSERT_VALUES_EQUAL(rounds, 6);
        env->CompactVDisk(handoff);
        env->CompactVDisk(env.GroupInfo->GetActorId(disk(4)));
        env->Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(deletions, 0);
        checkCopies();
    }

    Y_UNIT_TEST_TWIN(Mirror3dcCancelsInflightHandoffDeletion, holdDeleteRequest) {
        TTestEnv env(9, TBlobStorageGroupType::ErasureMirror3dc);
        const TString data(1024, 'x');
        const auto id = MakeLogoBlobId(1, data.size());
        const TLogoBlobID part(id, 1);
        const auto handoff = env.GroupInfo->GetVDiskInSubgroup(3, id.Hash());
        const auto actorId = env.GroupInfo->GetActorId(handoff);
        env->PutBlob(env.GroupInfo->GroupID.GetRawId(), id, data);
        env->PutBlob(handoff, part, data);

        // Pause either the main VDisk's confirmation to the deleter or the subsequent request to the skeleton.
        std::unique_ptr<IEventHandle> held;
        bool generationChanged = false;
        env->Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Recipient.NodeId() != actorId.NodeId()) {
                return true;
            }
            if (held) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGenerationChange && ev->Recipient == held->Recipient) {
                    generationChanged = !ev->Get<TEvVGenerationChange>()->NewInfo->IsInNormalState();
                }
                return true;
            }
            if (holdDeleteRequest) {
                if (ev->GetTypeRewrite() != TEvBlobStorage::EvDelLogoBlobDataSyncLog
                        || ev->Get<TEvDelLogoBlobDataSyncLog>()->Id != id) {
                    return true;
                }
            } else {
                if (ev->GetTypeRewrite() != TEvBlobStorage::EvVGetResult || ev->Sender.NodeId() != actorId.NodeId()) {
                    return true;
                }
                const auto& record = ev->Get<TEvBlobStorage::TEvVGetResult>()->Record;
                if (record.ResultSize() != 1 || LogoBlobIDFromLogoBlobID(record.GetResult(0).GetBlobID()) != id
                        || record.GetResult(0).PartsSize() != 1 || record.GetResult(0).GetParts(0) != part.PartId()) {
                    return true;
                }
            }
            held = std::move(ev);
            return false;
        };
        const auto deadline = env->Now() + TDuration::Minutes(2);
        env->Runtime->Sim([&] { return env->Now() < deadline && !held; });
        UNIT_ASSERT(held);
        EnterMirror3dcFailure(env, env.GroupInfo->GetVDiskInSubgroup(2, id.Hash()).FailRealm);
        UNIT_ASSERT(generationChanged);
        const auto deleter = holdDeleteRequest ? held->Sender : held->Recipient;
        bool completed = false;
        env->Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Sender == deleter) {
                UNIT_ASSERT(holdDeleteRequest || ev->GetTypeRewrite() != TEvBlobStorage::EvDelLogoBlobDataSyncLog);
                completed |= ev->GetTypeRewrite() == TEvents::TEvCompleted::EventType;
            }
            return true;
        };
        env->Runtime->Send(held.release(), actorId.NodeId());
        env->Sim(TDuration::Seconds(1));
        env->Runtime->FilterFunction = {};
        UNIT_ASSERT(completed);
        env->CompactVDisk(actorId);
        env->CheckBlob(actorId, env.GroupInfo->GetVDiskInSubgroup(3, id.Hash()), part, data);
    }

    Y_UNIT_TEST(WaitsForDurabilityReplication) {
        TEnvironmentSetup env({
            .NodeCount = 9,
            .VDiskReplPausedAtStart = false,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .ConfigPreprocessor = [](ui32, TNodeWardenConfig& config) {
                config.BlobStorageConfig->MutableVDiskBalancingConfig()->SetEnableSend(true);
                config.BlobStorageConfig->MutableVDiskBalancingConfig()->SetSecondsToSleepIfNothingToDo(3600);
            },
        });
        bool durabilityReplicated = false;
        THashSet<TActorId> balancingActors;
        THashSet<TActorId> statusRequesters;
        ui32 statusResponses = 0;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvVStatus) {
                statusRequesters.insert(event->Sender);
            } else if (event->GetTypeRewrite() == TEvBlobStorage::EvVStatusResult
                    && statusRequesters.contains(event->Recipient)) {
                NKikimrBlobStorage::TEvVStatusResult& record = event->Get<TEvBlobStorage::TEvVStatusResult>()->Record;
                record.SetReplicated(true);
                record.SetDurabilityReplicated(durabilityReplicated);
                balancingActors.insert(event->Recipient);
                ++statusResponses;
            }
            return true;
        };
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(60));
        UNIT_ASSERT(statusResponses);
        // Failed readiness checks retry after ten seconds; an empty successful pass sleeps for an hour.
        UNIT_ASSERT_C(balancingActors.size() > 9, balancingActors.size());
        durabilityReplicated = true;
        env.Sim(TDuration::Seconds(30));
        const ui32 completedActors = balancingActors.size();
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(balancingActors.size(), completedActors);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(SenderSkipsUnreadableHandoffPart) {
        // PDisk answers a read with bad sectors as OK with gaps. The balancing sender must not use such data:
        // TBufferWithGaps::ToString() aborts the process when the buffer has gaps.
        std::optional<TDiskPart> unreadable;
        ui32 unreadableNodeId = 0;
        ui32 unreadableReadsServed = 0;
        THashSet<TActorId> statusRequesters;

        TEnvironmentSetup env({
            .NodeCount = 9,
            .VDiskReplPausedAtStart = true, // only balancing may move the handoff part to its main replica
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .ConfigPreprocessor = [](ui32, TNodeWardenConfig& config) {
                auto* balancing = config.BlobStorageConfig->MutableVDiskBalancingConfig();
                balancing->SetEnableSend(true);
                balancing->SetSecondsToSleepIfNothingToDo(1);
            },
        });
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvVStatus) {
                statusRequesters.insert(event->Sender);
            } else if (event->GetTypeRewrite() == TEvBlobStorage::EvVStatusResult
                    && statusRequesters.contains(event->Recipient)) {
                // repl is paused, so report every VDisk as replicated to let balancing run
                NKikimrBlobStorage::TEvVStatusResult& record = event->Get<TEvBlobStorage::TEvVStatusResult>()->Record;
                record.SetReplicated(true);
                record.SetDurabilityReplicated(true);
            } else if (event->GetTypeRewrite() == NPDisk::TEvChunkReadResult::EventType && unreadable
                    && event->Recipient.NodeId() == unreadableNodeId) {
                auto *msg = event->Get<NPDisk::TEvChunkReadResult>();
                if (msg->Status == NKikimrProto::OK && msg->ChunkIdx == unreadable->ChunkIdx
                        && msg->Offset == unreadable->Offset) {
                    msg->Data.AddGap(msg->Offset, msg->Offset + msg->Data.Size());
                    ++unreadableReadsServed;
                }
            }
            return true;
        };

        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const auto info = env.GetGroupInfo(groups.front());

        // A huge blob whose first main replica is not on the node that writes it.
        const TString data = GenRandomBuffer(521_KB);
        TLogoBlobID id;
        TBlobStorageGroupInfo::TOrderNums orderNums;
        for (ui32 step = 1; !id; ++step) {
            const TLogoBlobID candidate(1, 1, step, 0, data.size(), 0);
            orderNums.clear();
            info->GetTopology().PickSubgroup(candidate.Hash(), orderNums);
            if (info->GetActorId(orderNums[0]).NodeId() != env.Settings.ControllerNodeId) {
                id = candidate;
            }
        }

        // Write the blob while the node of its first main replica is down, so that this part lands on a handoff.
        const ui32 mainNodeId = info->GetActorId(orderNums[0]).NodeId();
        env.StopNode(mainNodeId);
        env.PutBlob(info->GroupID.GetRawId(), id, data);
        env.Sim(TDuration::Seconds(10));

        for (ui32 i = info->Type.TotalPartCount(); i < orderNums.size(); ++i) {
            const TActorId actorId = info->GetActorId(orderNums[i]);
            if (actorId.NodeId() == mainNodeId) {
                continue;
            }
            const auto layout = env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult,
                TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
            for (const auto& item : layout->Layout) {
                if (item.BlobId == id
                        && item.RecordType == TEvBlobStorage::TEvCaptureVDiskLayoutResult::ERecordType::HugeBlob) {
                    UNIT_ASSERT(!unreadable);
                    unreadable = item.Location;
                    unreadableNodeId = actorId.NodeId();
                }
            }
        }
        UNIT_ASSERT_C(unreadable, "the part was not written to a handoff");

        // Bring the main replica back; balancing on the handoff reads the part to send it there.
        env.StartNode(mainNodeId);
        env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT_C(unreadableReadsServed, "balancing never read the handoff part");
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(TestStopOneNode_Block42) {
        TStopOneNodeTest{TTestEnv(8, TBlobStorageGroupType::Erasure4Plus2Block), GenRandomBuffer(100)}.RunTest();
    }
    Y_UNIT_TEST(TestStopOneNode_Mirror3dc) {
        TStopOneNodeTest{TTestEnv(9, TBlobStorageGroupType::ErasureMirror3dc), GenRandomBuffer(100)}.RunTest();
    }
    Y_UNIT_TEST(TestStopOneNode_Block42_HugeBlob) {
        TStopOneNodeTest{TTestEnv(8, TBlobStorageGroupType::Erasure4Plus2Block), GenRandomBuffer(521_KB * 6)}.RunTest();
    }
    Y_UNIT_TEST(TestStopOneNode_Mirror3dc_HugeBlob) {
        TStopOneNodeTest{TTestEnv(9, TBlobStorageGroupType::ErasureMirror3dc), GenRandomBuffer(521_KB)}.RunTest();
    }

    Y_UNIT_TEST(InheritedInlinePartBatching) {
        for (const bool enabled : {false, true}) {
            TFeatureFlags flags;
            flags.SetEnablePerPoolHugeBlobSize(enabled);
            TStopOneNodeTest test{TTestEnv(9, TBlobStorageGroupType::ErasureMirror3dc, 1_MB, flags), GenRandomBuffer(640_KB)};
            bool sawBatch = false, sawSingle = false;
            test.Env->Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvVMultiPut) {
                    const auto* batch = ev->Get<TEvBlobStorage::TEvVMultiPut>();
                    if (batch->Record.GetMsgQoS().HasBalancingVDiskId()) {
                        for (size_t i = 0; i < batch->Record.ItemsSize(); ++i) {
                            sawBatch |= batch->GetBufferBytes(i) == test.data.size();
                        }
                    }
                } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvVPut) {
                    const auto* put = ev->Get<TEvBlobStorage::TEvVPut>();
                    sawSingle |= put->Record.GetMsgQoS().HasBalancingVDiskId() && put->GetBufferBytes() == test.data.size();
                }
                return true;
            };
            test.RunTest();
            test.Env->Runtime->FilterFunction = {};
            UNIT_ASSERT_VALUES_EQUAL(sawBatch, !enabled);
            UNIT_ASSERT_VALUES_EQUAL(sawSingle, enabled);
        }
    }

    Y_UNIT_TEST(TestRandom_Block42) {
        TRandomTest{TTestEnv(8, TBlobStorageGroupType::Erasure4Plus2Block), 1000, 521_KB * 6}.RunTest();
    }
    Y_UNIT_TEST(TestRandom_Mirror3dc) {
        TRandomTest{TTestEnv(9, TBlobStorageGroupType::ErasureMirror3dc), 1000, 521_KB}.RunTest();
    }

    Y_UNIT_TEST(TwoPartsOnOneNodeTest_Block42) {
        TTwoPartsOnOneNodeTest{TTestEnv(8, TBlobStorageGroupType::Erasure4Plus2Block), GenRandomBuffer(100)}.RunTest();
    }
    Y_UNIT_TEST(TwoPartsOnOneNodeTest_Block42_HugeBlob) {
        TTwoPartsOnOneNodeTest{TTestEnv(8, TBlobStorageGroupType::Erasure4Plus2Block), GenRandomBuffer(521_KB * 6)}.RunTest();
    }

    Y_UNIT_TEST(TestDontSendToReadOnlyTest_Block42) {
        TDontSendToReadOnlyTest{TTestEnv(8, TBlobStorageGroupType::Erasure4Plus2Block), GenRandomBuffer(100)}.RunTest();
    }

    // Balancing holds the replication token of its PDisk for a batch or waits for it in the broker queue. A VDisk
    // stopped at that moment must return the token or withdraw the request, otherwise replication and balancing of all
    // VDisks on that PDisk wait for the token forever.
    void TestReplTokenReturnedWhenVDiskStops(bool requestPending) {
        std::optional<TDiskPart> handoffPart;
        ui32 handoffNodeId = 0;
        bool holdReads = true;
        ui32 heldReads = 0;
        ui32 tokenRequestsOnHandoffNode = 0;
        ui32 tokensGrantedOnHandoffNode = 0;
        TActorId probe;
        ui32 probeGrants = 0;
        THashSet<TActorId> statusRequesters;

        TEnvironmentSetup env({
            .NodeCount = 9,
            .VDiskReplPausedAtStart = true, // only balancing asks for replication tokens
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .ConfigPreprocessor = [](ui32, TNodeWardenConfig& config) {
                auto* balancing = config.BlobStorageConfig->MutableVDiskBalancingConfig();
                balancing->SetEnableSend(true);
                balancing->SetSecondsToSleepIfNothingToDo(1);
                // the batch, and with it the token, lasts as long as its read is held below
                balancing->SetReadBatchTimeoutMs(TDuration::Hours(1).MilliSeconds());
            },
        });
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvVStatus) {
                statusRequesters.insert(event->Sender);
            } else if (event->GetTypeRewrite() == TEvBlobStorage::EvVStatusResult
                    && statusRequesters.contains(event->Recipient)) {
                // repl is paused, so report every VDisk as replicated to let balancing run
                NKikimrBlobStorage::TEvVStatusResult& record = event->Get<TEvBlobStorage::TEvVStatusResult>()->Record;
                record.SetReplicated(true);
                record.SetDurabilityReplicated(true);
            } else if (event->GetTypeRewrite() == TEvBlobStorage::EvQueryReplToken) {
                if (event->Sender != probe && event->Sender.NodeId() == handoffNodeId) {
                    ++tokenRequestsOnHandoffNode;
                }
            } else if (event->GetTypeRewrite() == TEvBlobStorage::EvReplToken) {
                if (event->Recipient == probe) {
                    ++probeGrants;
                    return false; // the probe is an edge actor that does not wait for events
                } else if (event->Recipient.NodeId() == handoffNodeId) {
                    ++tokensGrantedOnHandoffNode;
                }
            } else if (event->GetTypeRewrite() == NPDisk::TEvChunkReadResult::EventType && handoffPart && holdReads
                    && event->Recipient.NodeId() == handoffNodeId) {
                auto *msg = event->Get<NPDisk::TEvChunkReadResult>();
                if (msg->ChunkIdx == handoffPart->ChunkIdx && msg->Offset == handoffPart->Offset) {
                    ++heldReads;
                    return false; // the balancing sender waits for this read, so its batch keeps the token
                }
            }
            return true;
        };

        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const auto info = env.GetGroupInfo(groups.front());

        // A huge blob whose first main replica is not on the node that writes it.
        const TString data = GenRandomBuffer(521_KB);
        TLogoBlobID id;
        TBlobStorageGroupInfo::TOrderNums orderNums;
        for (ui32 step = 1; !id; ++step) {
            const TLogoBlobID candidate(1, 1, step, 0, data.size(), 0);
            orderNums.clear();
            info->GetTopology().PickSubgroup(candidate.Hash(), orderNums);
            if (info->GetActorId(orderNums[0]).NodeId() != env.Settings.ControllerNodeId) {
                id = candidate;
            }
        }

        // Write the blob while the node of its first main replica is down, so that this part lands on a handoff.
        const ui32 mainNodeId = info->GetActorId(orderNums[0]).NodeId();
        env.StopNode(mainNodeId);
        env.PutBlob(info->GroupID.GetRawId(), id, data);
        env.Sim(TDuration::Seconds(10));

        TActorId handoffActorId;
        TVDiskID handoffVDiskId;
        for (ui32 i = info->Type.TotalPartCount(); i < orderNums.size(); ++i) {
            const TActorId actorId = info->GetActorId(orderNums[i]);
            if (actorId.NodeId() == mainNodeId) {
                continue;
            }
            const auto layout = env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult,
                TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
            for (const auto& item : layout->Layout) {
                if (item.BlobId == id
                        && item.RecordType == TEvBlobStorage::TEvCaptureVDiskLayoutResult::ERecordType::HugeBlob) {
                    UNIT_ASSERT(!handoffPart);
                    handoffPart = item.Location;
                    handoffActorId = actorId;
                    handoffVDiskId = info->GetVDiskId(orderNums[i]);
                }
            }
        }
        UNIT_ASSERT_C(handoffPart, "the part was not written to a handoff");
        const auto [nodeId, pdiskId, vslotId] = DecomposeVDiskServiceId(handoffActorId);
        handoffNodeId = nodeId;

        // The probe takes and returns the token of this PDisk the way a VDisk does.
        probe = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
        const auto sendToBroker = [&](IEventBase *ev) {
            env.Runtime->Send(IEventHandle::Create(MakeBlobStorageReplBrokerID(), probe, ev), handoffNodeId);
        };
        if (requestPending) {
            // hold the token, so that the request of balancing waits in the queue
            sendToBroker(NActors::NewEvent<TEvQueryReplToken>(pdiskId));
            env.Sim(TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(probeGrants, 1);
        }

        // Bring the main replica back; balancing on the handoff asks for the token to send the part there and, once
        // the token is granted, starts a batch whose read is held.
        env.StartNode(mainNodeId);
        const auto balancingWaits = [&] {
            return requestPending ? tokenRequestsOnHandoffNode > 0 : heldReads && tokensGrantedOnHandoffNode;
        };
        for (ui32 i = 0; i < 120 && !balancingWaits(); ++i) {
            env.Sim(TDuration::Seconds(1));
        }
        UNIT_ASSERT_C(balancingWaits(), "balancing of the handoff part did not start"
            << " tokenRequestsOnHandoffNode# " << tokenRequestsOnHandoffNode
            << " tokensGrantedOnHandoffNode# " << tokensGrantedOnHandoffNode << " heldReads# " << heldReads);

        // Stop the handoff VDisk while its balancing holds the token or waits for it. The held read is never delivered,
        // so the batch is still running; reads of the new incarnation are not held.
        holdReads = false;
        env.Wipe(nodeId, pdiskId, vslotId, handoffVDiskId);
        env.Sim(TDuration::Minutes(1));
        if (requestPending) {
            sendToBroker(NActors::NewEvent<TEvReleaseReplToken>());
        }

        // The token of this PDisk must be available again.
        const ui32 grantsBefore = probeGrants;
        sendToBroker(NActors::NewEvent<TEvQueryReplToken>(pdiskId));
        env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT_C(probeGrants > grantsBefore, "the replication token of PDisk " << pdiskId << " was not returned");
        sendToBroker(NActors::NewEvent<TEvReleaseReplToken>());
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(ReplTokenReturnedWhenVDiskStopsDuringBatch) {
        TestReplTokenReturnedWhenVDiskStops(false);
    }

    Y_UNIT_TEST(ReplTokenRequestWithdrawnWhenVDiskStops) {
        TestReplTokenReturnedWhenVDiskStops(true);
    }
}
