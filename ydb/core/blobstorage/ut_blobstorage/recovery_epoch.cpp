#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_barrier.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgreader.h>

namespace {

struct TRecoveryEpochTest {
    TEnvironmentSetup Env;
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> HeldEvents;

    explicit TRecoveryEpochTest(bool replPausedAtStart = false)
        : Env({
            .NodeCount = 8,
            .VDiskReplPausedAtStart = replPausedAtStart,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .EnablePhantomFlagStorage = true,
        })
    {}

    void CreateGroup() {
        Env.CreateBoxAndPool(1, 1);
        Env.Sim(TDuration::Minutes(1));
        Info = Env.GetGroupInfo(Env.GetGroups().front());
    }

    // Delays the event from the filter function. A dropped one would hang its sender, which relies on the interconnect to report
    // the losses.
    bool Hold(ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        HeldEvents.emplace_back(nodeId, std::move(ev));
        return false;
    }

    void ReleaseHeldEvents() {
        for (auto& [nodeId, ev] : std::exchange(HeldEvents, {})) {
            Env.Runtime->Send(std::move(ev), nodeId);
        }
    }

    ui32 GetOrder(const NKikimrBlobStorage::TVDiskID& vdiskId) const {
        return Info->GetOrderNumber(TVDiskIdShort(VDiskIDFromVDiskID(vdiskId)));
    }

    // The order number of a disk that shares neither its node nor its PDisk with the system tablets.
    ui32 PickOrder(ui32 except = Max<ui32>()) const {
        for (ui32 order = 0;; ++order) {
            if (order != except && Info->GetActorId(order).NodeId() != Env.Settings.ControllerNodeId) {
                return order;
            }
        }
    }

    ui64 GetEpoch(ui32 order) {
        const TActorId service = Info->GetActorId(order);
        const TActorId edge = Env.Runtime->AllocateEdgeActor(service.NodeId(), __FILE__, __LINE__);
        Env.Runtime->Send(IEventHandle::Create(service, edge, new TEvBlobStorage::TEvVStatus(Info->GetVDiskId(order))),
            service.NodeId());
        const auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVStatusResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT(res->Get()->Record.GetRecoveryEpoch());
        return res->Get()->Record.GetRecoveryEpoch();
    }

    // Reads the whole database of the target without a session, as a peer of the previous version can do.
    TString RequestBaseline(ui32 source, ui32 target, std::optional<bool> lostDataRecovery) {
        const TActorId service = Info->GetActorId(target);
        const TActorId edge = Env.Runtime->AllocateEdgeActor(service.NodeId(), __FILE__, __LINE__);
        TSyncState state;
        TString data;
        for (const auto status : {NKikimrProto::NODATA, NKikimrProto::OK}) { // the first request obtains the GUID
            auto request = std::make_unique<TEvBlobStorage::TEvVSyncFull>(state, Info->GetVDiskId(source),
                Info->GetVDiskId(target), 0, NKikimrBlobStorage::LogoBlobs, TLogoBlobID(), 0, TKeyBarrier::First(),
                NKikimrBlobStorage::UnorderedData);
            if (lostDataRecovery) {
                request->Record.SetLostDataRecovery(*lostDataRecovery);
            }
            Env.Runtime->Send(IEventHandle::Create(service, edge, request.release()), service.NodeId());
            const auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVSyncFullResult>(edge, false);
            const auto& record = res->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), status);
            UNIT_ASSERT_VALUES_EQUAL(record.GetFinished(), status == NKikimrProto::OK);
            state = SyncStateFromSyncState(record.GetSyncState());
            data = record.GetData();
        }
        Env.Runtime->DestroyActor(edge);
        return data;
    }

    void Wipe(ui32 order) {
        const auto [nodeId, pdiskId, vslotId] = DecomposeVDiskServiceId(Info->GetActorId(order));
        Env.Wipe(nodeId, pdiskId, vslotId, Info->GetVDiskId(order));
        Env.Sim(TDuration::Minutes(2));
        Info = Env.GetGroupInfo(Info->GroupID.GetRawId());
    }
};

std::set<ui64> GetBlockedTablets(const TString& data) {
    std::set<ui64> tablets;
    auto ignore = [](const auto*) {};
    auto block = [&](const auto* record) { tablets.insert(record->TabletId); };
    NSyncLog::TFragmentReader(data).ForEach(ignore, block, ignore, block);
    return tablets;
}

void TestBaseline(std::optional<bool> lostDataRecovery) {
    TRecoveryEpochTest t;
    t.CreateGroup();
    const ui32 target = t.PickOrder();
    const ui32 source = t.PickOrder(target);
    const TVDiskID disk = t.Info->GetVDiskId(target);
    const ui32 nodeId = t.Info->GetActorId(target).NodeId();
    const TActorId queue = t.Env.CreateQueueActor(disk, NKikimrBlobStorage::PutTabletLog, 1000);
    const TActorId edge = t.Env.Runtime->AllocateEdgeActor(queue.NodeId(), __FILE__, __LINE__);
    auto sendBlock = [&](ui64 tabletId) {
        t.Env.Runtime->Send(IEventHandle::Create(queue, edge, new TEvBlobStorage::TEvVBlock(tabletId, 1, disk,
            TInstant::Max())), queue.NodeId());
    };
    auto getBlockEpoch = [&] {
        const auto res = t.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVBlockResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Record.GetStatus(), NKikimrProto::OK);
        return res->Get()->Record.GetRecoveryEpoch();
    };

    const ui64 before = t.GetEpoch(target);
    sendBlock(1);
    UNIT_ASSERT_VALUES_EQUAL(getBlockEpoch(), before);

    // The second block is already accepted, but it can't be applied until PDisk has written it.
    t.Env.Runtime->FilterFunction = [&](ui32 current, std::unique_ptr<IEventHandle>& ev) {
        return current != nodeId || ev->GetTypeRewrite() != TEvBlobStorage::EvLogResult || t.Hold(current, ev);
    };
    sendBlock(2);
    t.Env.Sim(TDuration::Seconds(1));
    UNIT_ASSERT(!t.HeldEvents.empty());

    const auto tablets = GetBlockedTablets(t.RequestBaseline(source, target, lostDataRecovery));
    UNIT_ASSERT(tablets.contains(1));
    UNIT_ASSERT(!tablets.contains(2));
    const ui64 after = t.GetEpoch(target);
    UNIT_ASSERT_VALUES_EQUAL(after != before, lostDataRecovery.value_or(true));

    t.Env.Runtime->FilterFunction = {};
    t.ReleaseHeldEvents();
    UNIT_ASSERT_VALUES_EQUAL_C(getBlockEpoch(), after, "The reply must show that the baseline lacks the block");

    // Another run of the VDisk may have missed the requests accepted by the previous one.
    t.Env.RestartNode(nodeId);
    t.Env.Sim(TDuration::Minutes(1));
    UNIT_ASSERT_UNEQUAL(t.GetEpoch(target), after);
}

enum class EUnfencedPeer {
    AppliesDelayedWrite,
    ChangesEpoch,
};

// Two disks lose the parts of a blob one after another, and both recover while a write of one more part is still on its way to
// the third disk, so that only three parts are readable.
void TestPhantomCheck(EUnfencedPeer scenario) {
    TRecoveryEpochTest t(true);
    t.CreateGroup();
    t.Env.CommenceReplication();
    auto& runtime = *t.Env.Runtime;
    const ui32 groupId = t.Info->GroupID.GetRawId();

    const TString data(1024, 'X');
    const TLogoBlobID id(1, 1, 1, 0, data.size(), 0);
    TBlobStorageGroupInfo::TOrderNums subgroup;
    t.Info->GetTopology().PickSubgroup(id.Hash(), subgroup);
    TDataPartSet parts;
    t.Info->Type.SplitData(static_cast<TErasureType::ECrcMode>(id.CrcMode()), data, parts);
    auto putPart = [&](ui32 partIdx) {
        t.Env.PutBlob(t.Info->GetVDiskId(subgroup[partIdx]), TLogoBlobID(id, partIdx + 1),
            parts.Parts[partIdx].OwnedString.ConvertToString());
    };

    const std::array<ui32, 2> wiped{subgroup[0], subgroup[2]};
    constexpr ui32 delayedPartIdx = 1;
    const ui32 unfenced = subgroup[delayedPartIdx];
    for (ui32 partIdx = 0; partIdx < t.Info->Type.TotalPartCount(); ++partIdx) {
        if (partIdx != delayedPartIdx) {
            putPart(partIdx);
        }
    }

    // Only the blobs below the barrier can be phantoms.
    const TActorId edge = runtime.AllocateEdgeActor(t.Env.Settings.ControllerNodeId, __FILE__, __LINE__);
    runtime.WrapInActorContext(edge, [&] {
        SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(id.TabletID(), 1, 0, id.Channel(),
            true, id.Generation(), Max<ui32>(), new TVector<TLogoBlobID>(1, id), nullptr, TInstant::Max(), false));
    });
    const auto collected = t.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(edge);
    UNIT_ASSERT_VALUES_EQUAL(collected->Get()->Status, NKikimrProto::OK);
    t.Env.Sim(TDuration::Minutes(5)); // let the ingress spread over the group

    bool syncBlocked = true;
    ui32 checks = 0;
    ui32 phantoms = 0;
    runtime.FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        auto isBlocked = [&](const auto& record) {
            return syncBlocked && record.GetTargetVDiskID().GetGroupID() == groupId &&
                t.GetOrder(record.GetTargetVDiskID()) == unfenced && Count(wiped, t.GetOrder(record.GetSourceVDiskID()));
        };
        switch (ev->GetTypeRewrite()) {
            case TEvBlobStorage::EvVSync:
                return !isBlocked(ev->Get<TEvBlobStorage::TEvVSync>()->Record) || t.Hold(nodeId, ev);
            case TEvBlobStorage::EvVSyncFull:
                return !isBlocked(ev->Get<TEvBlobStorage::TEvVSyncFull>()->Record) || t.Hold(nodeId, ev);
            case TEvBlobStorage::EvGet:
                checks += ev->Get<TEvBlobStorage::TEvGet>()->PhantomCheck;
                break;
            case TEvBlobStorage::EvDetectedPhantomBlob:
                ++phantoms;
                break;
        }
        return true;
    };

    const ui64 epoch = t.GetEpoch(unfenced);
    auto commenceReplication = [&](ui32 order) {
        const TActorId service = t.Info->GetActorId(order);
        runtime.Send(IEventHandle::Create(TEvBlobStorage::EvCommenceRepl, 0, service, {}, nullptr, 0), service.NodeId());
    };
    t.Wipe(wiped[0]);
    t.Wipe(wiped[1]);
    commenceReplication(wiped[0]);
    t.Env.Sim(TDuration::Minutes(5));
    UNIT_ASSERT(checks);
    UNIT_ASSERT_VALUES_EQUAL(phantoms, 0);
    UNIT_ASSERT_VALUES_EQUAL(t.GetEpoch(unfenced), epoch);

    if (scenario == EUnfencedPeer::AppliesDelayedWrite) {
        putPart(delayedPartIdx);
    }
    syncBlocked = false;
    t.ReleaseHeldEvents();
    t.Env.Sim(TDuration::Minutes(1));
    UNIT_ASSERT_UNEQUAL(t.GetEpoch(unfenced), epoch);
    commenceReplication(wiped[1]);
    for (const ui32 order : wiped) {
        t.Env.WaitForVDiskRepl(t.Info->GetActorId(order), t.Info->GetVDiskId(order));
    }
    UNIT_ASSERT_VALUES_EQUAL(phantoms != 0, scenario == EUnfencedPeer::ChangesEpoch);

    const TActorId reader = runtime.AllocateEdgeActor(t.Env.Settings.ControllerNodeId, __FILE__, __LINE__);
    runtime.WrapInActorContext(reader, [&] {
        SendToBSProxy(reader, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
            NKikimrBlobStorage::EGetHandleClass::FastRead));
    });
    const auto res = t.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(reader);
    UNIT_ASSERT_VALUES_EQUAL(res->Get()->ResponseSz, 1);
    const auto& response = res->Get()->Responses[0];
    if (scenario == EUnfencedPeer::AppliesDelayedWrite) {
        UNIT_ASSERT_VALUES_EQUAL(response.Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(response.Buffer.ConvertToString(), data);
    } else {
        UNIT_ASSERT_VALUES_EQUAL(response.Status, NKikimrProto::NODATA);
    }
}

} // namespace

Y_UNIT_TEST_SUITE(RecoveryEpoch) {
    Y_UNIT_TEST(ChangesBeforeBaselineForLostDataRecovery) {
        TestBaseline(true);
    }

    Y_UNIT_TEST(ChangesBeforeBaselineForOlderPeer) {
        TestBaseline(std::nullopt);
    }

    Y_UNIT_TEST(SurvivesOrdinaryFullSync) {
        TestBaseline(false);
    }

    Y_UNIT_TEST(PeersChangeEpochUntilTheirBaselinesAreCommitted) {
        TRecoveryEpochTest t;
        ui32 firstRunRequests = 0;
        t.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncFull) {
                UNIT_ASSERT(!ev->Get<TEvBlobStorage::TEvVSyncFull>()->Record.GetLostDataRecovery());
                ++firstRunRequests;
            }
            return true;
        };
        t.CreateGroup();
        UNIT_ASSERT(firstRunRequests);

        const ui32 wiped = t.PickOrder();
        const ui32 omitted = t.PickOrder(wiped);
        const ui32 numDisks = t.Info->GetTotalVDisksNum();
        bool block = true;
        bool resetCursor = false;
        std::map<ui32, std::vector<bool>> requests; // the flags sent by the wiped disk to each peer
        t.Env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            const ui32 type = ev->GetTypeRewrite();
            if (nodeId != ev->GetRecipientRewrite().NodeId()) {
                return true;
            } else if (type == TEvBlobStorage::EvVSync) {
                auto& record = ev->Get<TEvBlobStorage::TEvVSync>()->Record;
                if (t.GetOrder(record.GetSourceVDiskID()) == wiped && t.GetOrder(record.GetTargetVDiskID()) == omitted) {
                    if (std::exchange(resetCursor, false)) {
                        record.MutableSyncState()->SetGuid(0); // makes the peer ask for a full sync
                    }
                    return !block || t.Hold(nodeId, ev);
                }
            } else if (type == TEvBlobStorage::EvVSyncFull) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSyncFull>()->Record;
                const ui32 target = t.GetOrder(record.GetTargetVDiskID());
                if (t.GetOrder(record.GetSourceVDiskID()) != wiped) {
                    UNIT_ASSERT_C(!record.GetLostDataRecovery(), "Only the wiped disk recovers its data");
                } else if (block && target == omitted) {
                    return t.Hold(nodeId, ev);
                } else if (record.GetSessionAction() == NKikimrBlobStorage::FullSyncOpen) {
                    requests[target].push_back(record.GetLostDataRecovery());
                }
            }
            return true;
        };

        std::vector<ui64> epochs;
        for (ui32 order = 0; order < numDisks; ++order) {
            epochs.push_back(t.GetEpoch(order));
        }
        t.Wipe(wiped);
        for (ui32 order = 0; order < numDisks; ++order) {
            UNIT_ASSERT_VALUES_EQUAL_C(t.GetEpoch(order) != epochs[order], order != omitted, order);
            if (order != wiped && order != omitted) {
                UNIT_ASSERT_C(!requests[order].empty(), order);
                UNIT_ASSERT_VALUES_EQUAL_C(Count(requests[order], false), 0, order);
            }
        }

        // The restarted disk has all of its data, but it still has no baseline from the omitted peer.
        requests.clear();
        t.HeldEvents.clear(); // they are lost with the connection of the restarted node
        t.Env.RestartNode(t.Info->GetActorId(wiped).NodeId());
        t.Env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(requests.empty());
        UNIT_ASSERT_VALUES_EQUAL(t.GetEpoch(omitted), epochs[omitted]);
        block = false;
        t.ReleaseHeldEvents();
        t.Env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
        UNIT_ASSERT(!requests[omitted].empty());
        UNIT_ASSERT_VALUES_EQUAL(Count(requests[omitted], false), 0);
        const ui64 changed = t.GetEpoch(omitted);
        UNIT_ASSERT_UNEQUAL(changed, epochs[omitted]);

        requests.clear();
        resetCursor = true;
        t.Env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT(!requests[omitted].empty());
        UNIT_ASSERT_VALUES_EQUAL(Count(requests[omitted], true), 0);
        UNIT_ASSERT_VALUES_EQUAL(t.GetEpoch(omitted), changed);
    }

    Y_UNIT_TEST(PhantomCheckWaitsForDelayedWrite) {
        TestPhantomCheck(EUnfencedPeer::AppliesDelayedWrite);
    }

    Y_UNIT_TEST(PhantomIsDroppedAfterPeerChangesEpoch) {
        TestPhantomCheck(EUnfencedPeer::ChangesEpoch);
    }

    Y_UNIT_TEST(ProxyCountsMismatchWithoutFailingPut) {
        TRecoveryEpochTest t;
        t.CreateGroup();
        const ui32 groupId = t.Info->GroupID.GetRawId();
        const ui32 proxyNodeId = t.Env.Settings.ControllerNodeId;
        const auto counters = GetServiceCounters(t.Env.Runtime->GetNode(proxyNodeId)->AppData->Counters, "dsproxynode")
            ->GetSubgroup("subsystem", "wipemon");
        const auto mismatches = counters->GetCounter("RecoveryEpochMismatches", true);
        const auto unknown = counters->GetCounter("RecoveryEpochUnknown", true);
        const TString data(1024, 'X');
        ui32 cookie = 0;
        auto sendPut = [&] {
            const TActorId edge = t.Env.Runtime->AllocateEdgeActor(proxyNodeId, __FILE__, __LINE__);
            t.Env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(TLogoBlobID(1, 1, 1, 0, data.size(),
                    ++cookie), data, TInstant::Max()));
            });
            return edge;
        };
        auto waitPut = [&](const TActorId& edge) {
            const auto res = t.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
        };
        waitPut(sendPut());
        const i64 initialMismatches = mismatches->Val();
        const i64 initialUnknown = unknown->Val();

        t.Env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVPut && nodeId == ev->GetRecipientRewrite().NodeId() &&
                    ev->Get<TEvBlobStorage::TEvVPut>()->Record.GetVDiskID().GetGroupID() == groupId) {
                return t.Hold(nodeId, ev);
            }
            return true;
        };
        const TActorId edge = sendPut();
        t.Env.Sim(TDuration::MilliSeconds(10));
        UNIT_ASSERT(!t.HeldEvents.empty());
        const auto& [_, put] = t.HeldEvents.front();
        const ui32 changed = t.GetOrder(put->Get<TEvBlobStorage::TEvVPut>()->Record.GetVDiskID());
        t.RequestBaseline(changed ? 0 : 1, changed, true);
        t.Env.Runtime->FilterFunction = {};
        t.ReleaseHeldEvents();
        waitPut(edge);
        UNIT_ASSERT_VALUES_EQUAL(mismatches->Val() - initialMismatches, 1);

        // The reply has updated the epoch known to the queue.
        waitPut(sendPut());
        UNIT_ASSERT_VALUES_EQUAL(mismatches->Val() - initialMismatches, 1);
        UNIT_ASSERT_VALUES_EQUAL(unknown->Val(), initialUnknown);
    }
}
