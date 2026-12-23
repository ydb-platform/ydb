#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/common.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_barrier.h>
#include <ydb/core/blobstorage/vdisk/repl/blobstorage_repl.h>

#include <util/system/info.h>
#include <util/stream/null.h>

#include <ydb/core/blobstorage/ut_blobstorage/lib/ut_helpers.h>
#include <ydb/core/base/feature_flags_service.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/sys_view/common/events.h>

#define SINGLE_THREAD 1

#define Ctest Cnull

enum class EState {
    OK,
    FORMAT,
    OFFLINE,
};

TString DoTestCase(TBlobStorageGroupType::EErasureSpecies erasure, const std::vector<EState>& states,
        bool detainReplication = false) {
    TStringStream s;
    IOutputStream& log = SINGLE_THREAD ? Cerr : s;

    log << "*** SETUP: " << TBlobStorageGroupType::ErasureSpeciesName(erasure);
    for (EState state : states) {
        log << " ";
        switch (state) {
            case EState::OK: log << "OK"; break;
            case EState::FORMAT: log << "FORMAT"; break;
            case EState::OFFLINE: log << "OFFLINE"; break;
        }
    }
    log << Endl;

    std::function<bool(ui32, std::unique_ptr<IEventHandle>&)> filterFunction;
    auto prepareRuntime = [&](TTestActorSystem& runtime) {
        runtime.FilterFunction = filterFunction;
        runtime.LogStream = &log;
    };

    ui32 cleanNodeId;
    ui32 nodeCount = states.size();
    for (cleanNodeId = 1; cleanNodeId <= nodeCount; ++cleanNodeId) {
        if (states[cleanNodeId - 1] != EState::OFFLINE) {
            break;
        }
    }
    TEnvironmentSetup env(TEnvironmentSetup::TSettings{
        .NodeCount = nodeCount,
        .Erasure = erasure,
        .PrepareRuntime = prepareRuntime,
        .ControllerNodeId = cleanNodeId,
    });
    env.CreateBoxAndPool(1, 1);
    env.Sim(TDuration::Minutes(1));

    auto baseConfig = env.FetchBaseConfig();
    Y_ABORT_UNLESS(baseConfig.GroupSize() == 1);
    ui32 groupId = baseConfig.GetGroup(0).GetGroupId();

    auto groupInfo = env.GetGroupInfo(groupId);
    const auto& topology = groupInfo->GetTopology();
    std::vector<ui32> pdiskLayout = MakePDiskLayout(baseConfig, topology, groupId);
    std::vector<TActorId> queues;
    for (ui32 i = 0; i < groupInfo->GetTotalVDisksNum(); ++i) {
        queues.push_back(env.CreateQueueActor(groupInfo->GetVDiskId(i), NKikimrBlobStorage::EVDiskQueueId::GetFastRead, 0));
    }

    TString data = "hello";
    TLogoBlobID id(1, 1, 1, 0, data.size(), 0);

    {
        TActorId edge = env.Runtime->AllocateEdgeActor(1);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max(),
                NKikimrBlobStorage::TabletLog, TEvBlobStorage::TEvPut::TacticMaxThroughput));
        });
        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge);
        Y_ABORT_UNLESS(res->Get()->Status == NKikimrProto::OK);
    }

    ui32 numDisksWithBlob = 0;
    ui32 numDisksNotOk = 0;

    std::set<TActorId> edges;
    for (ui32 i = 0; i < groupInfo->GetTotalVDisksNum(); ++i) {
        auto ev = TEvBlobStorage::TEvVGet::CreateExtremeIndexQuery(groupInfo->GetVDiskId(i), TInstant::Max(),
            NKikimrBlobStorage::EGetHandleClass::FastRead, TEvBlobStorage::TEvVGet::EFlags::None,
            groupInfo->GetActorId(i).NodeId());
        ev->AddExtremeQuery(id, 0, 0);
        const TActorId& queueId = queues[i];
        const TActorId& edge = env.Runtime->AllocateEdgeActor(queueId.NodeId());
        env.Runtime->Send(IEventHandle::Create(queueId, edge, ev.release()), queueId.NodeId());
        const bool inserted = edges.insert(edge).second;
        Y_ABORT_UNLESS(inserted);
    }
    while (!edges.empty()) {
        auto res = env.Runtime->WaitForEdgeActorEvent(edges);
        const size_t numErased = edges.erase(res->Recipient);
        Y_ABORT_UNLESS(numErased);
        env.Runtime->DestroyActor(res->Recipient);
        auto *msg = res->CastAsLocal<TEvBlobStorage::TEvVGetResult>();
        Y_ABORT_UNLESS(msg);
        const auto& record = msg->Record;
        Y_ABORT_UNLESS(record.GetStatus() == NKikimrProto::OK);
        Y_ABORT_UNLESS(record.ResultSize() == 1);
        const auto& result = record.GetResult(0);
        const ui32 nodeId = record.GetCookie();
        Y_ABORT_UNLESS(nodeId);
        Cerr << nodeId << " -> " << NKikimrProto::EReplyStatus_Name(result.GetStatus()) << Endl;
        if (result.GetStatus() == NKikimrProto::OK) {
            ++numDisksWithBlob;
            if (states[nodeId - 1] != EState::OK) {
                ++numDisksNotOk;
            }
        } else {
            Y_ABORT_UNLESS(result.GetStatus() == NKikimrProto::NODATA);
            if (states[nodeId - 1] == EState::FORMAT) {
                log << "early abort -- formatted disk did not contain any parts" << Endl;
                return s.Str();
            }
        }
    }

    log << "numDisksWithBlob# " << numDisksWithBlob << " numDisksNotOk# " << numDisksNotOk << Endl;

    {
        TActorId edge = env.Runtime->AllocateEdgeActor(1);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(id.TabletID(), 1, 0, id.Channel(),
                true, id.Generation(), Max<ui32>(), new TVector<TLogoBlobID>(1, id), nullptr, TInstant::Max(), false));
        });
        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(edge);
        Y_ABORT_UNLESS(res->Get()->Status == NKikimrProto::OK);
    }

    auto checkBlob = [&] {
        TActorId edge = env.Runtime->AllocateEdgeActor(cleanNodeId);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
                NKikimrBlobStorage::EGetHandleClass::FastRead));
        });
        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge);
        auto *msg = res->Get();
        Y_ABORT_UNLESS(msg->ResponseSz == 1);
        return msg->Responses[0].Status;
    };

    Y_ABORT_UNLESS(checkBlob() == NKikimrProto::OK);

    // wait some time for sync data to spread
    TInstant syncStartWall = Now();
    TInstant syncStartClock = env.Runtime->GetClock();
    for (;;) {
        std::set<ui32> ingress;
        ui32 num = 0;
        std::set<TActorId> edges;
        for (ui32 i = 0; i < groupInfo->GetTotalVDisksNum(); ++i) {
            const TActorId queueId = queues[i];
            auto query = std::make_unique<TEvBlobStorage::TEvVGetBarrier>(groupInfo->GetVDiskId(i), TKeyBarrier::First(),
                TKeyBarrier::Inf(), nullptr, true);
            const TActorId& edge = env.Runtime->AllocateEdgeActor(queueId.NodeId());
            env.Runtime->Send(IEventHandle::Create(queueId, edge, query.release()), edge.NodeId());
            const bool inserted = edges.insert(edge).second;
            Y_ABORT_UNLESS(inserted);
        }
        while (!edges.empty()) {
            auto res = env.Runtime->WaitForEdgeActorEvent(edges);
            const size_t numErased = edges.erase(res->Recipient);
            Y_ABORT_UNLESS(numErased);
            env.Runtime->DestroyActor(res->Recipient);
            auto *msg = res->CastAsLocal<TEvBlobStorage::TEvVGetBarrierResult>();
            Y_ABORT_UNLESS(msg);

            //log << "Result# " << msg->ToString() << Endl;
            const auto& record = msg->Record;
            Y_ABORT_UNLESS(record.GetStatus() == NKikimrProto::OK);
            if (record.KeysSize() == 0 && record.ValuesSize() == 0) {
                continue;
            }
            Y_ABORT_UNLESS(record.KeysSize() == 1);
            Y_ABORT_UNLESS(record.ValuesSize() == 1);
            auto& key = record.GetKeys(0);
            Y_ABORT_UNLESS(key.GetTabletId() == id.TabletID());
            Y_ABORT_UNLESS(key.GetChannel() == id.Channel());
            auto& value = record.GetValues(0);
            Y_ABORT_UNLESS(value.GetCollectGen() == id.Generation());
            Y_ABORT_UNLESS(value.GetCollectStep() == Max<ui32>());
            ingress.insert(value.GetIngress());
            ++num;
        }
        if (num == groupInfo->GetTotalVDisksNum() && ingress.size() == 1 && *ingress.begin()) {
            break;
        }
        env.Sim(TDuration::Seconds(5));
    }
    log << "syncTime wall# " << (Now() - syncStartWall) << " actor# " << (env.Runtime->GetClock() - syncStartClock) << Endl;

    env.Cleanup();

    TBlobStorageGroupInfo::TGroupVDisks err(&groupInfo->GetTopology());
    for (auto& [key, state] : env.PDiskMockStates) {
        switch (states[key.first - 1]) {
            case EState::FORMAT:
                log << "formatted pdisk " << key.first << ":" << key.second << Endl;
                state.Reset();
                [[fallthrough]];
            case EState::OFFLINE:
                for (ui32 i = 0; i < groupInfo->GetTotalVDisksNum(); ++i) {
                    if (groupInfo->GetActorId(i).NodeId() == key.first) {
                        err |= {&groupInfo->GetTopology(), groupInfo->GetVDiskId(i)};
                    }
                }
                break;

            case EState::OK:
                break;
        }
    }

    std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> detainedMsgs;

    filterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        if (ev->Type == TEvBlobStorage::EvVGet && states[ev->Recipient.NodeId() - 1] == EState::OFFLINE) {
            env.Runtime->Send(IEventHandle::ForwardOnNondelivery(std::move(ev), TEvents::TEvUndelivered::Disconnected).release(), nodeId);
            return false;
        }
        if (ev->Type == TEvBlobStorage::EvReplFinished && detainReplication) {
            detainedMsgs.emplace_back(nodeId, std::move(ev));
            return false;
        }
        return true;
    };

    env.Initialize();
    env.Sim(TDuration::Minutes(360));

    const NKikimrProto::EReplyStatus status = checkBlob();
    log << "checkBlob status# " << NKikimrProto::EReplyStatus_Name(status) << Endl;
    if (TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(err)) {
        Y_ABORT_UNLESS(status == NKikimrProto::OK);
    } else {
        Y_ABORT_UNLESS(status == NKikimrProto::ERROR || status == NKikimrProto::OK);
    }

    if (detainReplication) {
        ui64 vdisksWithStuckRepl = env.AggregateVDiskCounters(env.StoragePoolName, nodeCount, nodeCount,
                groupId, pdiskLayout, "repl", "ReplMadeNoProgress");
        UNIT_ASSERT_VALUES_UNEQUAL(vdisksWithStuckRepl, 0);
        env.Runtime->FilterFunction = {};
        for (auto& [nodeId, ev] : detainedMsgs) {
            env.Runtime->Send(ev.release(), nodeId);
        }
        checkBlob();
        env.Sim(TDuration::Minutes(360));
        vdisksWithStuckRepl = env.AggregateVDiskCounters(env.StoragePoolName, nodeCount, nodeCount,
                groupId, pdiskLayout, "repl", "ReplMadeNoProgress");
        UNIT_ASSERT_VALUES_EQUAL(vdisksWithStuckRepl, 0);
    }

    return s.Str();
}

void DoTest(TBlobStorageGroupType::EErasureSpecies erasure, std::optional<ui32> formattedNodeId = {}) {
    TMutex mutex, logMutex;
    std::vector<std::pair<TBlobStorageGroupType::EErasureSpecies, std::vector<EState>>> queue;
    size_t queueIndex = 0;
    std::deque<TString> logQueue;
    ui32 testCasesProcessed = 0, totalCases = 0;

    auto threadFunc = [&] {
        for (;;) {
            size_t index;
            with_lock (mutex) {
                if (queueIndex == queue.size()) {
                    break;
                }
                index = queueIndex++;
            }

            // run test case
            TString log = DoTestCase(queue[index].first, queue[index].second);

            with_lock (logMutex) {
                ++testCasesProcessed;
                logQueue.push_back(TStringBuilder() << testCasesProcessed << "/" << totalCases << " test case(s) processed so far" << Endl << Endl << log << Endl);
            }
        }
    };

    const TBlobStorageGroupType type(erasure);
//    for (ui32 numFmt = 1; numFmt < type.BlobSubgroupSize(); ++numFmt) { // number of disks to format
//        for (ui32 numBad = 0; numBad + numFmt < type.BlobSubgroupSize(); ++numBad) { // number of partitioned nodes
    for (ui32 numFmt : {1}) {
        for (ui32 numBad : {2}) {
            std::vector<EState> states;
            for (ui32 i = 0; i < numFmt; ++i) {
                states.push_back(EState::FORMAT);
            }
            for (ui32 i = 0; i < numBad; ++i) {
                states.push_back(EState::OFFLINE);
            }
            while (states.size() < type.BlobSubgroupSize()) {
                states.push_back(EState::OK);
            }
            Y_ABORT_UNLESS(states.size() == type.BlobSubgroupSize());
            std::sort(states.begin(), states.end());
            do {
                if (formattedNodeId && states[*formattedNodeId - 1] != EState::FORMAT) {
                    continue;
                }
#if SINGLE_THREAD
                DoTestCase(erasure, states);
#else
                queue.emplace_back(erasure, states);
#endif
                ++totalCases;
            } while (std::next_permutation(states.begin(), states.end()));
        }
    }

    std::list<TThread> pool;
    for (ui32 i = 0; i < NSystemInfo::NumberOfCpus(); ++i) {
        pool.emplace_back(threadFunc);
    }
    for (auto& thread : pool) {
        thread.Start();
    }
    for (ui32 n = totalCases; !SINGLE_THREAD && n; ) {
        std::deque<TString> items;
        with_lock (logMutex) {
            items.swap(logQueue);
        }
        if (logQueue.empty()) {
            Sleep(TDuration::MilliSeconds(100));
        }
        for (; !items.empty(); items.pop_front()) {
            Cerr << items.front();
            --n;
        }
    }
    for (auto& thread : pool) {
        thread.Join();
    }
}

// Actor ignoring all the events it receives; the interesting ones are inspected by the filter function
class TEventSink : public TActor<TEventSink> {
public:
    TEventSink()
        : TActor(&TThis::StateFunc)
    {}

    STFUNC(StateFunc) {
        Y_UNUSED(ev);
    }
};

enum class EPhantomScenario {
    Phantom, // blob was written only to the disk being formatted, so there is no data anywhere
    PartiallyWritten, // blob was written to the disk being formatted and to the offline data center only
    Committed, // blob was written to main replicas of all realms and two of them are formatted
};

// Mirror-3-dc group with whole data center offline and main replicas of the keep-flagged blob formatted. Phantom check
// can't confirm the phantom while the data center is offline, but formatted disk has to report that only phantom-like
// blobs remain when it doesn't form the write quorum together with offline data center.
void DoPhantomWithOfflineDataCenterTest(EPhantomScenario scenario) {
    constexpr ui32 offlineDataCenter = 2; // nodes 7, 8, 9
    auto dataCenterOf = [](ui32 nodeId) { return (nodeId - 1) / 3; };

    std::function<bool(ui32, std::unique_ptr<IEventHandle>&)> filterFunction;
    TEnvironmentSetup env(TEnvironmentSetup::TSettings{
        .NodeCount = 9,
        .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
        .PrepareRuntime = [&](TTestActorSystem& runtime) { runtime.FilterFunction = filterFunction; },
    });
    env.CreateBoxAndPool(1, 1);
    env.Sim(TDuration::Minutes(1));

    const auto base = env.FetchBaseConfig();
    UNIT_ASSERT_VALUES_EQUAL(base.GroupSize(), 1);
    const ui32 groupId = base.GetGroup(0).GetGroupId();
    const auto groupInfo = env.GetGroupInfo(groupId);
    const auto& topology = groupInfo->GetTopology();

    const TString data = "hello";
    const TLogoBlobID id(1, 1, 1, 0, data.size(), 0);

    // main replica of every realm (part) of the blob; formatted ones are picked outside of the offline data center
    const ui32 numFormatted = scenario == EPhantomScenario::Committed ? 2 : 1;
    std::vector<TVDiskID> written;
    std::set<ui32> formattedNodes;
    for (ui32 partIdx = 0; partIdx < topology.GType.TotalPartCount(); ++partIdx) {
        const TVDiskID vdiskId = groupInfo->GetVDiskInSubgroup(partIdx, id.Hash());
        const ui32 nodeId = groupInfo->GetActorId(vdiskId).NodeId();
        if (dataCenterOf(nodeId) == offlineDataCenter) {
            if (scenario != EPhantomScenario::Phantom) {
                written.push_back(vdiskId);
            }
        } else if (formattedNodes.size() < numFormatted) {
            formattedNodes.insert(nodeId);
            written.push_back(vdiskId);
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(formattedNodes.size(), numFormatted);

    ui32 readerNodeId = 1;
    while (formattedNodes.contains(readerNodeId)) {
        ++readerNodeId;
    }

    std::set<std::tuple<ui32, ui32, ui32>> formattedVSlots;
    for (const auto& vslot : base.GetVSlot()) {
        const auto& vslotId = vslot.GetVSlotId();
        if (vslot.GetGroupId() == groupId && formattedNodes.contains(vslotId.GetNodeId())) {
            formattedVSlots.emplace(vslotId.GetNodeId(), vslotId.GetPDiskId(), vslotId.GetVSlotId());
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(formattedVSlots.size(), numFormatted);

    // write parts of the blob directly to the chosen main replicas, as the proxy is free to choose other disks
    for (const TVDiskID& vdiskId : written) {
        const TActorId queueId = env.CreateQueueActor(vdiskId, NKikimrBlobStorage::EVDiskQueueId::PutTabletLog, 0);
        const TActorId edge = env.Runtime->AllocateEdgeActor(queueId.NodeId(), __FILE__, __LINE__);
        const ui32 partId = groupInfo->GetIdxInSubgroup(vdiskId, id.Hash()) + 1; // main replica stores its own part
        env.Runtime->Send(IEventHandle::Create(queueId, edge, new TEvBlobStorage::TEvVPut(TLogoBlobID(id, partId),
            TRope(data), vdiskId, false, nullptr, TInstant::Max(), NKikimrBlobStorage::TabletLog, false)),
            edge.NodeId());
        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Record.GetStatus(), NKikimrProto::OK);
    }

    // keep the blob under the barrier to make it phantom-like one
    {
        const TActorId edge = env.Runtime->AllocateEdgeActor(readerNodeId, __FILE__, __LINE__);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(id.TabletID(), 1, 0, id.Channel(),
                true, id.Generation(), Max<ui32>(), new TVector<TLogoBlobID>(1, id), nullptr, TInstant::Max(), false));
        });
        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
    }

    env.Sim(TDuration::Minutes(30)); // wait for ingress to spread over the group
    env.Cleanup();
    for (auto& [key, state] : env.PDiskMockStates) {
        if (formattedNodes.contains(key.first)) {
            state.Reset();
        }
    }

    bool dataCenterOffline = true;
    ui32 extraOfflineNodeId = 0;
    ui32 replicationEventToHold = 0;
    std::unique_ptr<IEventHandle> heldReplicationEvent;
    std::map<std::tuple<ui32, ui32, ui32>, std::tuple<NKikimrBlobStorage::EVDiskStatus, bool>> statuses;
    // nodeId -> (Replicated, DetailedReplicationStatus) as reported by formatted VDisks to Whiteboard
    std::map<ui32, std::tuple<bool, NKikimrWhiteboard::TVDiskDetailedReplicationStatus::E>> whiteboard;
    filterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        if (replicationEventToHold && ev->GetTypeRewrite() == replicationEventToHold && formattedNodes.contains(nodeId)) {
            UNIT_ASSERT(!heldReplicationEvent);
            heldReplicationEvent = std::move(ev);
            return false;
        }
        if (ev->GetTypeRewrite() == NNodeWhiteboard::TEvWhiteboard::EvVDiskStateUpdate) {
            const auto& record = ev->Get<NNodeWhiteboard::TEvWhiteboard::TEvVDiskStateUpdate>()->Record;
            if (record.GetVDiskId().GetGroupID() == groupId && formattedNodes.contains(ev->Recipient.NodeId())) {
                if (record.HasReplicated()) {
                    whiteboard[ev->Recipient.NodeId()] = {record.GetReplicated(), record.GetDetailedReplicationStatus()};
                }
                return false; // nobody else is interested in this event
            }
        }
        const ui32 recipientNodeId = ev->Recipient.NodeId();
        const bool offline = (dataCenterOffline && dataCenterOf(recipientNodeId) == offlineDataCenter) ||
            recipientNodeId == extraOfflineNodeId;
        if (offline && ev->Type == TEvBlobStorage::EvVGet) {
            env.Runtime->Send(IEventHandle::ForwardOnNondelivery(std::move(ev),
                TEvents::TEvUndelivered::Disconnected).release(), nodeId);
            return false;
        }
        if (ev->GetTypeRewrite() == TEvBlobStorage::EvStatusUpdate) {
            const auto *msg = ev->Get<TEvStatusUpdate>();
            statuses[{msg->NodeId, msg->PDiskId, msg->VSlotId}] = {msg->Status, msg->OnlyPhantomsRemain};
        }
        return true;
    };
    env.Initialize();

    // there is no Whiteboard in the test environment, so register a stub to make VDisks report to it
    for (ui32 nodeId : formattedNodes) {
        env.Runtime->RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId),
            env.Runtime->Register(new TEventSink, nodeId));
    }

    auto read = [&] {
        const TActorId edge = env.Runtime->AllocateEdgeActor(readerNodeId, __FILE__, __LINE__);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
                NKikimrBlobStorage::EGetHandleClass::FastRead));
        });
        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->ResponseSz, 1);
        return res->Get()->Responses[0].Status;
    };

    auto checkStatuses = [&](NKikimrBlobStorage::EVDiskStatus expectedStatus, bool expectedOnlyPhantomsRemain) {
        for (const auto& vslotId : formattedVSlots) {
            const auto it = statuses.find(vslotId);
            UNIT_ASSERT(it != statuses.end());
            const auto& [status, onlyPhantomsRemain] = it->second;
            UNIT_ASSERT_VALUES_EQUAL(NKikimrBlobStorage::EVDiskStatus_Name(status),
                NKikimrBlobStorage::EVDiskStatus_Name(expectedStatus));
            UNIT_ASSERT_VALUES_EQUAL(onlyPhantomsRemain, expectedOnlyPhantomsRemain);
        }
    };

    // phantom can't be confirmed while the data center is offline, but it looks like phantom unless formatted disks
    // together with offline data center form the write quorum
    env.Sim(TDuration::Minutes(360));
    checkStatuses(NKikimrBlobStorage::EVDiskStatus::REPLICATING, scenario != EPhantomScenario::Committed);
    UNIT_ASSERT_VALUES_EQUAL(NKikimrProto::EReplyStatus_Name(read()), NKikimrProto::EReplyStatus_Name(
        scenario == EPhantomScenario::Committed ? NKikimrProto::ERROR : NKikimrProto::NODATA));

    if (scenario == EPhantomScenario::Phantom) {
        // there is no feature flags service in the test environment, so BS_CONTROLLER is notified directly
        auto setReportAsReady = [&](bool value) {
            for (ui32 nodeId = 1; nodeId <= env.Settings.NodeCount; ++nodeId) {
                env.Runtime->GetNode(nodeId)->AppData->FeatureFlags.SetReportPhantomsOnlyVDisksAsReady(value);
            }
            // nothing is expected in response, so pipe notifications go to the sink
            const TActorId sink = env.Runtime->Register(new TEventSink, env.Settings.ControllerNodeId);
            env.Runtime->SendToPipe(env.TabletId, sink, NActors::NewEvent<TEvFeatureFlags::TEvChanged>(), 0,
                TTestActorSystem::GetPipeConfigWithRetries());
        };

        auto checkShownAsReady = [&](bool expected, bool expectedOnlyPhantoms = true) {
            const TActorId edge = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId, __FILE__, __LINE__);
            env.Runtime->SendToPipe(env.TabletId, edge, new NSysView::TEvSysView::TEvGetVSlotsRequest, 0,
                TTestActorSystem::GetPipeConfigWithRetries());
            auto response = env.WaitForEdgeActorEvent<NSysView::TEvSysView::TEvGetVSlotsResponse>(edge);
            ui32 numFound = 0;
            for (const auto& entry : response->Get()->Record.GetEntries()) {
                const auto& key = entry.GetKey();
                if (formattedVSlots.contains({key.GetNodeId(), key.GetPDiskId(), key.GetVSlotId()})) {
                    UNIT_ASSERT_VALUES_EQUAL(entry.GetInfo().GetStatusV2(), expected ? "READY" : "REPLICATING");
                    UNIT_ASSERT_VALUES_EQUAL(entry.GetInfo().GetPhantomOnly(), expectedOnlyPhantoms);
                    ++numFound;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(numFound, formattedVSlots.size());

            for (ui32 nodeId : formattedNodes) {
                const auto it = whiteboard.find(nodeId);
                UNIT_ASSERT(it != whiteboard.end());
                const auto& [replicated, replicationStatus] = it->second;
                UNIT_ASSERT_VALUES_EQUAL(replicated, expected);
                if (expectedOnlyPhantoms) {
                    UNIT_ASSERT_VALUES_EQUAL(NKikimrWhiteboard::TVDiskDetailedReplicationStatus::E_Name(replicationStatus),
                        NKikimrWhiteboard::TVDiskDetailedReplicationStatus::E_Name(
                            NKikimrWhiteboard::TVDiskDetailedReplicationStatus::PhantomsOnly));
                }
            }
        };

        // the feature flag affects only the way the VDisk is shown, but not its real status
        checkShownAsReady(false);
        setReportAsReady(true);
        env.Sim(TDuration::Minutes(1));
        checkShownAsReady(true);
        checkStatuses(NKikimrBlobStorage::EVDiskStatus::REPLICATING, true);

        // A retry alone does not invalidate the last verdict. Hold its plan before it can recheck the blob.
        replicationEventToHold = TEvBlobStorage::EvReplPlanFinished;
        env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT_C(heldReplicationEvent, "The next replication plan must start");
        checkStatuses(NKikimrBlobStorage::EVDiskStatus::REPLICATING, true);
        checkShownAsReady(true);

        // one more unavailable disk in the third data center may contain the blob, so it doesn't look like phantom
        // anymore. Keep the next job's completion pending after it has found non-phantom work: the new evidence
        // must clear the old verdict without waiting for the quantum or the whole pass to finish.
        const ui32 formattedDataCenter = dataCenterOf(*formattedNodes.begin());
        const ui32 thirdDataCenter = 3 - offlineDataCenter - formattedDataCenter;
        extraOfflineNodeId = thirdDataCenter * 3 + 1;
        replicationEventToHold = TEvBlobStorage::EvReplFinished;
        const ui32 replNodeId = heldReplicationEvent->Recipient.NodeId();
        env.Runtime->Send(heldReplicationEvent.release(), replNodeId);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_C(heldReplicationEvent, "The next replication job must finish");
        UNIT_ASSERT(heldReplicationEvent->Get<TEvReplFinished>()->Info->UnrecoveredNonphantomBlobs);
        checkStatuses(NKikimrBlobStorage::EVDiskStatus::REPLICATING, false);
        checkShownAsReady(false, false);

        replicationEventToHold = 0;
        env.Runtime->Send(heldReplicationEvent.release(), replNodeId);
        env.Sim(TDuration::Minutes(360));
        checkStatuses(NKikimrBlobStorage::EVDiskStatus::REPLICATING, false);
        UNIT_ASSERT_VALUES_EQUAL(NKikimrProto::EReplyStatus_Name(read()),
            NKikimrProto::EReplyStatus_Name(NKikimrProto::ERROR));

        // and it is set again when the disk is back
        extraOfflineNodeId = 0;
        env.Sim(TDuration::Minutes(360));
        checkStatuses(NKikimrBlobStorage::EVDiskStatus::REPLICATING, true);
        checkShownAsReady(true);
        setReportAsReady(false);
        env.Sim(TDuration::Minutes(1));
        checkShownAsReady(false);
    }

    // when the data center is back, phantom is confirmed and data is restored otherwise
    dataCenterOffline = false;
    env.Sim(TDuration::Minutes(360));
    checkStatuses(NKikimrBlobStorage::EVDiskStatus::READY, false);
    UNIT_ASSERT_VALUES_EQUAL(NKikimrProto::EReplyStatus_Name(read()), NKikimrProto::EReplyStatus_Name(
        scenario == EPhantomScenario::Phantom ? NKikimrProto::NODATA : NKikimrProto::OK));
}

Y_UNIT_TEST_SUITE(Replication) {
    Y_UNIT_TEST(Phantoms_mirror3dc) { DoTest(TBlobStorageGroupType::ErasureMirror3dc); }
    // Fork the 168 placements by formatted disk to keep each test below the timeout.
    Y_UNIT_TEST(Phantoms_block4_2_disk1) { DoTest(TBlobStorageGroupType::Erasure4Plus2Block, 1); }
    Y_UNIT_TEST(Phantoms_block4_2_disk2) { DoTest(TBlobStorageGroupType::Erasure4Plus2Block, 2); }
    Y_UNIT_TEST(Phantoms_block4_2_disk3) { DoTest(TBlobStorageGroupType::Erasure4Plus2Block, 3); }
    Y_UNIT_TEST(Phantoms_block4_2_disk4) { DoTest(TBlobStorageGroupType::Erasure4Plus2Block, 4); }
    Y_UNIT_TEST(Phantoms_block4_2_disk5) { DoTest(TBlobStorageGroupType::Erasure4Plus2Block, 5); }
    Y_UNIT_TEST(Phantoms_block4_2_disk6) { DoTest(TBlobStorageGroupType::Erasure4Plus2Block, 6); }
    Y_UNIT_TEST(Phantoms_block4_2_disk7) { DoTest(TBlobStorageGroupType::Erasure4Plus2Block, 7); }
    Y_UNIT_TEST(Phantoms_block4_2_disk8) { DoTest(TBlobStorageGroupType::Erasure4Plus2Block, 8); }
    Y_UNIT_TEST(Phantoms_mirror3of4) { DoTest(TBlobStorageGroupType::ErasureMirror3of4); }

    using E = EState;
    Y_UNIT_TEST(Phantoms_mirror3dc_special) {
        DoTestCase(TBlobStorageGroupType::ErasureMirror3dc, {E::OK, E::FORMAT, E::OK, E::OK, E::OFFLINE, E::OK, E::OK, E::OFFLINE, E::OK});
    }

    Y_UNIT_TEST(ReplStuck_mirror3dc) {
        DoTestCase(TBlobStorageGroupType::ErasureMirror3dc, {E::OK, E::FORMAT, E::OK, E::OK, E::OFFLINE, E::OK, E::OK, E::OFFLINE, E::OK}, true);
    }

    Y_UNIT_TEST(PhantomWithOfflineDataCenter_mirror3dc) {
        DoPhantomWithOfflineDataCenterTest(EPhantomScenario::Phantom);
    }

    Y_UNIT_TEST(PartiallyWrittenWithOfflineDataCenter_mirror3dc) {
        DoPhantomWithOfflineDataCenterTest(EPhantomScenario::PartiallyWritten);
    }

    Y_UNIT_TEST(CommittedWithOfflineDataCenter_mirror3dc) {
        DoPhantomWithOfflineDataCenterTest(EPhantomScenario::Committed);
    }
}

struct TTestCtx : public TTestCtxBase {
public:
    TTestCtx(TBlobStorageGroupType erasure, ui64 pdiskSize, ui32 groupsCount)
        : TTestCtxBase(TEnvironmentSetup::TSettings{
            .NodeCount = erasure.BlobSubgroupSize(),
            .Erasure = erasure,
            .PDiskSize = pdiskSize,
            .PDiskChunkSize = 32_MB,
            .TrackSharedQuotaInPDiskMock = true,
        })
        , PDiskSize(pdiskSize)
        , GroupsCount(groupsCount)
    {}

    void Initialize() override {
        Env->CreateBoxAndPool(GroupsCount, GroupsCount);
        Env->Sim(TDuration::Minutes(1));

        BaseConfig = Env->FetchBaseConfig();
        UNIT_ASSERT_VALUES_EQUAL(BaseConfig.GroupSize(), GroupsCount);
        for (const auto& group : BaseConfig.GetGroup()) {
            Groups.push_back(group.GetGroupId());
        }

        AllocateEdgeActor();
        for (const ui32 groupId : Groups) {
            GetGroupStatus(groupId);
        }
    }

public:
    ui64 PDiskSize;
    ui32 GroupsCount;
    std::vector<ui32> Groups;
};

Y_UNIT_TEST_SUITE(ReplicationSpace) {

    struct TVDiskStats {
        double Occupancy;
        bool IsReplicated;
    };

    TVDiskID VDiskIdFromVSlot(const NKikimrBlobStorage::TBaseConfig::TVSlot& vslot) {
        return TVDiskID(vslot.GetGroupId(), vslot.GetGroupGeneration(), vslot.GetFailRealmIdx(),
                vslot.GetFailDomainIdx(), vslot.GetVDiskIdx());;
    }

    void TestSpace(ui64 diskSize, ui64 blobSize, float usedSpaceFraction, bool donorMode) {
        TBlobStorageGroupType erasure = TBlobStorageGroupType::ErasureMirror3dc;
        TTestCtx ctx(erasure, diskSize, 2);
        ctx.Initialize();

        // disable self-heal
        ctx.Env->UpdateSettings(false, donorMode, false);

        ui64 perDiskDataSize = diskSize * usedSpaceFraction;
        ui64 dataSize = perDiskDataSize;

        // assure that all groups are green
        for (ui32 groupId : ctx.Groups) {
            auto status = ctx.GetGroupStatus(groupId);
            UNIT_ASSERT(status->Get()->Status == NKikimrProto::OK);
            Ctest << "Group# " << groupId << " Status# " << status->Get()->ToString() << Endl;
            UNIT_ASSERT(!status->Get()->StatusFlags.Check(NKikimrBlobStorage::StatusDiskSpaceCyan));
        }

        // write data
        for (ui32 groupId : ctx.Groups) {
            ctx.WriteCompressedData(TTestCtxBase::TDataProfile{
                .GroupId = groupId,
                .TotalSize = dataSize,
                .BlobSize = blobSize,
                .DelayBetweenBatches = TDuration::Seconds(1),
                .Erasure = erasure,
                .CookieStrategy = TTestCtxBase::TDataProfile::ECookieStrategy::WithSamePlacement,
            });
            Ctest << "Data written for group " << groupId << Endl;
        }

        // wait for compaction to finish
        ctx.Env->Sim(TDuration::Minutes(360));

        // assure that all groups are green
        for (ui32 groupId : ctx.Groups) {
            auto status = ctx.GetGroupStatus(groupId);
            UNIT_ASSERT(status->Get()->Status == NKikimrProto::OK);
            Ctest << "Group# " << groupId << " Status# " << status->Get()->ToString() << Endl;
            UNIT_ASSERT(!status->Get()->StatusFlags.Check(NKikimrBlobStorage::StatusDiskSpaceCyan));
        }

        auto getVDiskStats = [&](const TVDiskID& vdiskId) -> TVDiskStats {
            double occupancy;
            bool isReplicated;
            ctx.Env->WithQueueId(vdiskId, NKikimrBlobStorage::EVDiskQueueId::PutTabletLog, [&](TActorId queueId) {
                ctx.Env->Runtime->Send(IEventHandle::Create(queueId, ctx.Edge, new TEvBlobStorage::TEvVStatus()), queueId.NodeId());
                auto res = ctx.Env->WaitForEdgeActorEvent<TEvBlobStorage::TEvVStatusResult>(ctx.Edge, false, TInstant::Max());
                occupancy = 1 - res->Get()->Record.GetApproximateFreeSpaceShare();
                isReplicated = res->Get()->Record.GetReplicated();
            });

            return { occupancy, isReplicated };
        };

        TVDiskID chosenVDiskId;
        ui32 chosenPDiskId = 0;
        ui32 chosenNodeId = 0;

        // reassign vdisk
        {
            // choose pdisk with low space
            ctx.FetchBaseConfig();
            for (const auto& vslot : ctx.BaseConfig.GetVSlot()) {
                if (vslot.GetGroupId() == ctx.Groups[0]) {
                    TVDiskStats stats = getVDiskStats(VDiskIdFromVSlot(vslot));
                    Ctest << "VDisk# " << VDiskIdFromVSlot(vslot).ToString() << " " << stats.Occupancy << " " << stats.IsReplicated << Endl;
                    if (stats.Occupancy > 1 - usedSpaceFraction) {
                        chosenNodeId = vslot.GetVSlotId().GetNodeId();
                        chosenPDiskId = vslot.GetVSlotId().GetPDiskId();
                        break;
                    }
                }
            }
            UNIT_ASSERT(chosenNodeId != 0);

            NKikimrBlobStorage::TConfigRequest request;
            for (const auto& vslot : ctx.BaseConfig.GetVSlot()) {
                if (vslot.GetGroupId() == ctx.Groups[1]) {
                    TVDiskID vdiskId = VDiskIdFromVSlot(vslot);
                    TVDiskStats stats = getVDiskStats(vdiskId);
                    if (stats.Occupancy > 1 - usedSpaceFraction) {
                        chosenVDiskId = vdiskId;
                        NKikimrBlobStorage::TReassignGroupDisk* cmd = request.AddCommand()->MutableReassignGroupDisk();
                        cmd->SetGroupId(vslot.GetGroupId());
                        cmd->SetGroupGeneration(vslot.GetGroupGeneration());
                        cmd->SetFailRealmIdx(vslot.GetFailRealmIdx());
                        cmd->SetFailDomainIdx(vslot.GetFailDomainIdx());
                        cmd->SetVDiskIdx(vslot.GetVDiskIdx());
                        auto* target = cmd->MutableTargetPDiskId();
                        target->SetNodeId(chosenNodeId);
                        target->SetPDiskId(chosenPDiskId);
                        break;
                    }
                }
            }
            auto res = ctx.Env->Invoke(request);
            UNIT_ASSERT_C(res.GetSuccess(), res.GetErrorDescription());
            UNIT_ASSERT_C(res.GetStatus(0).GetSuccess(), res.GetStatus(0).GetErrorDescription());
        }

        Ctest << "Chosen PDisk# [" << chosenNodeId << ":" << chosenPDiskId <<
                "] chosen VDiskId# " << chosenVDiskId.ToString() << Endl;

        // wait for replication to stuck
        ctx.Env->Sim(TDuration::Minutes(360));

        // check that all groups are YELLOW at worst
        for (ui32 groupId : ctx.Groups) {
            auto status = ctx.GetGroupStatus(groupId);
            UNIT_ASSERT(status->Get()->Status == NKikimrProto::OK);
            Ctest << "Group# " << groupId << " Status# " << status->Get()->ToString() << Endl;
            UNIT_ASSERT(!status->Get()->StatusFlags.Check(NKikimrBlobStorage::StatusDiskSpacePreOrange));
        }

        // disable donor mode to free space immediately
        ctx.Env->UpdateSettings(false, false, false);

        // reassign second vdisk from chosen pdisk
        {
            NKikimrBlobStorage::TConfigRequest request;
            for (const auto& vslot : ctx.BaseConfig.GetVSlot()) {
                if (vslot.GetGroupId() == ctx.Groups[0]) {
                    if (vslot.GetVSlotId().GetNodeId() == chosenNodeId && vslot.GetVSlotId().GetPDiskId() == chosenPDiskId) {
                        NKikimrBlobStorage::TReassignGroupDisk* cmd = request.AddCommand()->MutableReassignGroupDisk();
                        cmd->SetGroupId(vslot.GetGroupId());
                        cmd->SetGroupGeneration(vslot.GetGroupGeneration());
                        cmd->SetFailRealmIdx(vslot.GetFailRealmIdx());
                        cmd->SetFailDomainIdx(vslot.GetFailDomainIdx());
                        cmd->SetVDiskIdx(vslot.GetVDiskIdx());
                        break;
                    }
                }
            }
            auto res = ctx.Env->Invoke(request);
            UNIT_ASSERT_C(res.GetSuccess(), res.GetErrorDescription());
            UNIT_ASSERT_C(res.GetStatus(0).GetSuccess(), res.GetStatus(0).GetErrorDescription());
        }

        Ctest << "Evicting second VDisk" << Endl;

        // wait for replication
        ctx.Env->Sim(TDuration::Hours(12));

        // check that chosen VDisk finished replication
        {
            ctx.FetchBaseConfig();
            for (const auto& vslot : ctx.BaseConfig.GetVSlot()) {
                if (vslot.GetGroupId() == ctx.Groups[1]) {
                    TVDiskID vdiskId = VDiskIdFromVSlot(vslot);
                    TVDiskStats stats = getVDiskStats(vdiskId);
                    UNIT_ASSERT_C(stats.IsReplicated, "Unreplicated VDiskId# " << vdiskId.ToString()
                            << " Occupancy# " << stats.Occupancy);
                }
            }
        }
    }

    Y_UNIT_TEST(HugeBlobsWithDonor) {
        TestSpace(4_GB, 8_MB, 0.5, true);
    }

    Y_UNIT_TEST(SmallBlobsWithDonor) {
        TestSpace(4_GB, 100_KB, 0.5, true);
    }

    Y_UNIT_TEST(HugeBlobsNoDonor) {
        TestSpace(4_GB, 8_MB, 0.5, false);
    }

    Y_UNIT_TEST(SmallBlobsNoDonor) {
        TestSpace(4_GB, 100_KB, 0.5, false);
    }
}
