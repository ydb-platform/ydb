#include <ydb/core/blobstorage/dsproxy/group_sessions.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_partlayout.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_barrier.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgreader.h>

#include <util/system/type_name.h>

namespace {

struct TRecoveryEpochTest {
    TEnvironmentSetup Env;
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> HeldEvents;

    explicit TRecoveryEpochTest(bool replPausedAtStart = false,
            TBlobStorageGroupType erasure = TBlobStorageGroupType::Erasure4Plus2Block, ui32 maxNumOfSlowDisks = 2)
        : Env({
            .NodeCount = erasure.BlobSubgroupSize(),
            .VDiskReplPausedAtStart = replPausedAtStart,
            .Erasure = erasure,
            .MaxNumOfSlowDisks = maxNumOfSlowDisks,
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

// A disk answers its request, then it loses its data and recovers from the other ones, which haven't received their requests
// yet. All of this takes less time than DS proxy relies on a reply for.
struct TWipeDuringRequestTest : TRecoveryEpochTest {
    const TBlobStorageGroupType Type;
    const ui64 TabletId = 1;
    const TString Data = TString(4096, 'X');
    ui32 Wiped = 0;
    TLogoBlobID BlobId;

    explicit TWipeDuringRequestTest(TBlobStorageGroupType type = TBlobStorageGroupType::Erasure4Plus2Block,
            ui32 maxNumOfSlowDisks = 2)
        // the wiped disk must not obtain the lost part through the replication
        : TRecoveryEpochTest(true, type, maxNumOfSlowDisks)
        , Type(type)
    {
        CreateGroup();
        Wiped = PickOrder();
        do { // the wiped disk has to store a part
            BlobId = TLogoBlobID(TabletId, 1, 1, 0, Data.size(), BlobId.Cookie() + 1);
        } while (Info->GetIdxInSubgroup(Info->GetVDiskId(Wiped), BlobId.Hash()) >= Type.TotalPartCount());
    }

    void PutAllParts() {
        TDataPartSet parts;
        Type.SplitData(static_cast<TErasureType::ECrcMode>(BlobId.CrcMode()), Data, parts);
        for (ui32 idx = 0; idx < Type.TotalPartCount(); ++idx) {
            Env.PutBlob(Info->GetVDiskInSubgroup(idx, BlobId.Hash()), TLogoBlobID(BlobId, idx + 1),
                parts.Parts[idx].OwnedString.ConvertToString());
        }
    }

    static bool IsSyncRequest(ui32 type) {
        return type == TEvBlobStorage::EvVSync || type == TEvBlobStorage::EvVSyncFull;
    }

    template <typename TRecord>
    bool IsRelevant(TStringBuf requestActorType, const TActorId& requestActorId, const TRecord& record) {
        const IActor *actor = Env.Runtime->GetActor(requestActorId);
        return actor && TypeName(*actor).Contains(requestActorType) &&
            record.GetVDiskID().GetGroupID() == Info->GroupID.GetRawId();
    }

    void WipeAndRecover() {
        const auto [nodeId, pdiskId, vslotId] = DecomposeVDiskServiceId(Info->GetActorId(Wiped));
        const ui64 epoch = GetEpoch(Wiped);
        Env.Wipe(nodeId, pdiskId, vslotId, Info->GetVDiskId(Wiped));
        Env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT_UNEQUAL(GetEpoch(Wiped), epoch);
        // the wipe doesn't change the group generation, so the request is not going to be restarted
        UNIT_ASSERT_VALUES_EQUAL(Env.GetGroupInfo(Info->GroupID.GetRawId())->GroupGeneration, Info->GroupGeneration);
    }

    // Without numLate disks there is no quorum unless the wiped one is counted. They get their requests only if DS proxy doesn't
    // reply without them.
    template <typename TVRequest, typename TVResult, typename TResult>
    TAutoPtr<TEventHandle<TResult>> Query(std::unique_ptr<IEventBase> request, TStringBuf requestActorType, ui32 numLate = 0) {
        ui32 numReplies = 0;
        Env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            const ui32 type = ev->GetTypeRewrite();
            if (type == TVRequest::EventType) {
                const auto& record = ev->Get<TVRequest>()->Record;
                return !IsRelevant(requestActorType, ev->Sender, record) || GetOrder(record.GetVDiskID()) == Wiped || Hold(nodeId, ev);
            } else if (type == TVResult::EventType) {
                numReplies += IsRelevant(requestActorType, ev->GetRecipientRewrite(), ev->Get<TVResult>()->Record);
            }
            return true;
        };

        const ui32 proxyNodeId = Env.Settings.ControllerNodeId;
        const TActorId edge = Env.Runtime->AllocateEdgeActor(proxyNodeId, __FILE__, __LINE__);
        const TInstant start = Env.Now();
        Env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, Info->GroupID, request.release());
        });
        Env.Sim(TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(numReplies, 1);
        UNIT_ASSERT(!HeldEvents.empty());

        WipeAndRecover();

        // the wiped disk must not learn about the request from the others after its recovery
        Env.Runtime->FilterFunction = [this](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            return !IsSyncRequest(ev->GetTypeRewrite()) || Hold(nodeId, ev);
        };
        const auto late = std::prev(HeldEvents.end(), numLate);
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> lateRequests(std::make_move_iterator(late),
            std::make_move_iterator(HeldEvents.end()));
        HeldEvents.erase(late, HeldEvents.end());
        ReleaseHeldEvents();
        auto waitForResult = [&] {
            return Env.WaitForEdgeActorEvent<TResult>(edge, false, Env.Now() + TDuration::MilliSeconds(500));
        };
        auto result = waitForResult();
        if (!result) {
            for (auto& [nodeId, ev] : lateRequests) {
                Env.Runtime->Send(ev.release(), nodeId);
            }
            result = waitForResult();
        }
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
        // DS proxy starts confirming the reply of the wiped disk 5 seconds before it expires
        UNIT_ASSERT_LT(Env.Now(), start + VDiskCooldownTimeoutOnProxy - TDuration::Seconds(5));
        return result;
    }

    void CheckWrittenQuorum(const TLogoBlobID& id) {
        TSubgroupPartLayout layout;
        for (ui32 idx = 0; idx < Type.BlobSubgroupSize(); ++idx) {
            const TVDiskID vdiskId = Info->GetVDiskInSubgroup(idx, id.Hash());
            Env.WithQueueId(vdiskId, NKikimrBlobStorage::GetFastRead, [&](TActorId queue) {
                using TVGet = TEvBlobStorage::TEvVGet;
                const auto index = Env.SyncQueryFactory<TEvBlobStorage::TEvVGetResult>(queue, [&] {
                    return TVGet::CreateExtremeIndexQuery(vdiskId, TInstant::Max(), NKikimrBlobStorage::FastRead,
                        TVGet::EFlags::ShowInternals, {}, {id});
                });
                UNIT_ASSERT_VALUES_EQUAL(index->Record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(index->Record.ResultSize(), 1);
                for (const ui32 partId : index->Record.GetResult(0).GetParts()) {
                    layout.AddItem(idx, partId - 1, Type);
                }
            });
        }
        UNIT_ASSERT_C(Info->CheckQuorumForLayout(id.Hash(), layout), "the blob is not fully written: "
            << layout.ToString(Type));
    }

    void CheckQuorum(const std::function<bool(TActorId, const TVDiskID&)>& isExecutedBy) {
        TBlobStorageGroupInfo::TGroupVDisks disks(&Info->GetTopology());
        for (ui32 order = 0; order < Info->GetTotalVDisksNum(); ++order) {
            const TVDiskID vdiskId = Info->GetVDiskId(order);
            Env.WithQueueId(vdiskId, NKikimrBlobStorage::GetFastRead, [&](TActorId queue) {
                if (isExecutedBy(queue, vdiskId)) {
                    disks |= {&Info->GetTopology(), vdiskId};
                }
            });
        }
        UNIT_ASSERT_C(Info->CheckQuorumForGroup(disks), "the command is executed only by " << disks.ToString());
    }

    void TestRestoringGet(bool isIndexOnly) {
        PutAllParts();
        const auto result = Query<TEvBlobStorage::TEvVGet, TEvBlobStorage::TEvVGetResult, TEvBlobStorage::TEvGetResult>(
            NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(BlobId, 0, 0, TInstant::Max(), NKikimrBlobStorage::FastRead,
                true /*mustRestoreFirst*/, isIndexOnly),
            isIndexOnly ? "TBlobStorageGroupIndexRestoreGetRequest" : "TBlobStorageGroupGetRequest");
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ResponseSz, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Responses[0].Status, NKikimrProto::OK, result->Get()->ToString());
        CheckWrittenQuorum(BlobId);
    }
};

// The write to one of the disks fails, and the one that takes its place was reconnecting when DS proxy started the request, so its
// epoch wasn't known. It is the only written disk that the wiped one has recovered from.
void TestPutToReconnectedDisk() {
    constexpr TStringBuf requestActorType = "TBlobStorageGroupPutRequest";
    TWipeDuringRequestTest t(TBlobStorageGroupType::ErasureMirror3dc, 1); // two held writes don't cause an acceleration
    auto& runtime = *t.Env.Runtime;
    const ui32 proxyNodeId = t.Env.Settings.ControllerNodeId;
    const TActorId edge = runtime.AllocateEdgeActor(proxyNodeId, __FILE__, __LINE__);
    auto sendToProxy = [&](std::unique_ptr<IEventBase> request) {
        runtime.WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, t.Info->GroupID, request.release());
        });
    };

    const ui32 wipedIdx = t.Info->GetIdxInSubgroup(t.Info->GetVDiskId(t.Wiped), t.BlobId.Hash());
    auto getOrder = [&](ui32 realmOffset, ui32 row) {
        const ui32 idx = (wipedIdx + realmOffset) % 3 + row * 3;
        return t.Info->GetOrderNumber(t.Info->GetVDiskInSubgroup(idx, t.BlobId.Hash()));
    };
    const ui32 failed = getOrder(1, 0);
    const ui32 replacement = getOrder(1, 1);
    const ui32 omitted = getOrder(2, 0); // its data center supplies no baselines to the wiped disk

    sendToProxy(NActors::MakeEventUnique<TEvBlobStorage::TEvStatus>(TInstant::Max()));
    t.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvStatusResult>(edge, false);
    t.Env.Sim(TDuration::Seconds(1)); // let all the queues connect
    sendToProxy(NActors::MakeEventUnique<TEvGetQueuesInfo>(NKikimrBlobStorage::PutTabletLog));
    const auto queues = t.Env.WaitForEdgeActorEvent<TEvQueuesInfo>(edge, false);
    auto getQueue = [&](ui32 order) {
        return queues->Get()->Queues[order]->ActorId;
    };
    auto resetQueue = [&](ui32 order) {
        runtime.Send(IEventHandle::Create(getQueue(order), edge, NActors::NewEvent<TEvBSQueueResetConnection>()), proxyNodeId);
    };

    std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> puts;
    ui32 numReplies = 0;
    runtime.FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        const ui32 type = ev->GetTypeRewrite();
        if (type == TEvBlobStorage::EvVCheckReadiness) {
            return ev->Sender != getQueue(replacement) || t.Hold(nodeId, ev);
        } else if (type == TEvBlobStorage::EvVPut) {
            const auto& record = ev->Get<TEvBlobStorage::TEvVPut>()->Record;
            if (t.IsRelevant(requestActorType, ev->Sender, record) && t.GetOrder(record.GetVDiskID()) != t.Wiped) {
                puts.emplace_back(nodeId, std::move(ev));
                return false;
            }
        } else if (type == TEvBlobStorage::EvVPutResult) {
            numReplies += t.IsRelevant(requestActorType, ev->GetRecipientRewrite(),
                ev->Get<TEvBlobStorage::TEvVPutResult>()->Record);
        }
        return true;
    };
    resetQueue(replacement);
    t.Env.Sim(TDuration::Seconds(5));
    UNIT_ASSERT_VALUES_EQUAL(t.HeldEvents.size(), 1);
    const TInstant start = t.Env.Now();
    sendToProxy(NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(t.BlobId, t.Data, TInstant::Max()));
    t.Env.Sim(TDuration::MilliSeconds(100));
    UNIT_ASSERT_VALUES_EQUAL(numReplies, 1);
    UNIT_ASSERT_VALUES_EQUAL(puts.size(), 2);

    runtime.FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        auto isOmitted = [&](const auto& record) {
            return record.GetTargetVDiskID().GetGroupID() == t.Info->GroupID.GetRawId() &&
                t.GetOrder(record.GetSourceVDiskID()) == t.Wiped &&
                VDiskIDFromVDiskID(record.GetTargetVDiskID()).FailRealm == t.Info->GetVDiskId(omitted).FailRealm;
        };
        switch (ev->GetTypeRewrite()) {
            case TEvBlobStorage::EvVSync:
                return !isOmitted(ev->Get<TEvBlobStorage::TEvVSync>()->Record) || t.Hold(nodeId, ev);
            case TEvBlobStorage::EvVSyncFull:
                return !isOmitted(ev->Get<TEvBlobStorage::TEvVSyncFull>()->Record) || t.Hold(nodeId, ev);
        }
        return true;
    };
    t.ReleaseHeldEvents(); // the replacement gets connected
    const ui64 replacementEpoch = t.GetEpoch(replacement);
    const ui64 omittedEpoch = t.GetEpoch(omitted);
    t.WipeAndRecover();
    UNIT_ASSERT_UNEQUAL(t.GetEpoch(replacement), replacementEpoch);
    UNIT_ASSERT_VALUES_EQUAL(t.GetEpoch(omitted), omittedEpoch);

    // the wiped disk must not learn about the blob from the others after its recovery
    runtime.FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        return !t.IsSyncRequest(ev->GetTypeRewrite()) || t.Hold(nodeId, ev);
    };
    resetQueue(failed);
    for (auto& [nodeId, ev] : puts) {
        runtime.Send(std::move(ev), nodeId);
    }
    const auto result = t.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false,
        t.Env.Now() + TDuration::MilliSeconds(500));
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
    // DS proxy starts confirming the reply of the wiped disk 5 seconds before it expires
    UNIT_ASSERT_LT(t.Env.Now(), start + VDiskCooldownTimeoutOnProxy - TDuration::Seconds(5));
    t.CheckWrittenQuorum(t.BlobId);
}

// The queues for the status requests are reconnecting, while the ones for the writes are working. The parts have to be written
// again after a mismatch, and these writes don't need one more confirmation.
void TestPutWithoutStatusReplies(TBlobStorageGroupType erasure, TEvBlobStorage::TEvPut::ETactic tactic) {
    TRecoveryEpochTest t(false, erasure);
    t.CreateGroup();
    const ui32 groupId = t.Info->GroupID.GetRawId();
    auto isRelevant = [&](const TActorId& requestActorId, const auto& record) {
        const IActor *actor = t.Env.Runtime->GetActor(requestActorId);
        return actor && TypeName(*actor).Contains("TBlobStorageGroupPutRequest") && record.GetVDiskID().GetGroupID() == groupId;
    };
    t.Env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        return ev->GetTypeRewrite() != TEvBlobStorage::EvVPut ||
            !isRelevant(ev->Sender, ev->Get<TEvBlobStorage::TEvVPut>()->Record) || t.Hold(nodeId, ev);
    };
    const TActorId edge = t.Env.Runtime->AllocateEdgeActor(t.Env.Settings.ControllerNodeId, __FILE__, __LINE__);
    const TString data(1024, 'X');
    t.Env.Runtime->WrapInActorContext(edge, [&] {
        SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(TLogoBlobID(1, 1, 1, 0, data.size(), 1), data,
            TInstant::Max(), NKikimrBlobStorage::TabletLog, tactic));
    });
    t.Env.Sim(TDuration::MilliSeconds(10));
    UNIT_ASSERT(!t.HeldEvents.empty());
    const ui32 changed = t.GetOrder(t.HeldEvents.front().second->Get<TEvBlobStorage::TEvVPut>()->Record.GetVDiskID());
    t.RequestBaseline(changed ? 0 : 1, changed, true);

    ui32 numStatusReplies = 0;
    t.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() == TEvBlobStorage::EvVStatusResult) {
            auto& record = ev->Get<TEvBlobStorage::TEvVStatusResult>()->Record;
            // the request actor sends the reply to itself with another status when there is nothing else to wait for
            if (isRelevant(ev->GetRecipientRewrite(), record) && record.GetStatus() == NKikimrProto::OK) {
                record.SetStatus(NKikimrProto::NOTREADY);
                record.ClearIncarnationGuid();
                ++numStatusReplies;
            }
        }
        return true;
    };
    t.ReleaseHeldEvents();
    const auto res = t.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge);
    t.Env.Runtime->FilterFunction = {};
    UNIT_ASSERT(numStatusReplies);
    UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ToString());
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
        const auto statusQueries = counters->GetCounter("StatusQueries", true);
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
        const ui32 numParts = t.HeldEvents.size();
        std::set<std::pair<ui32, TLogoBlobID>> written;
        t.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            const IActor *actor = t.Env.Runtime->GetActor(ev->GetRecipientRewrite());
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVPutResult && actor &&
                    TypeName(*actor).Contains("TBlobStorageGroupPutRequest")) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVPutResult>()->Record;
                const TLogoBlobID partId = LogoBlobIDFromLogoBlobID(record.GetBlobID());
                UNIT_ASSERT_C(written.emplace(t.GetOrder(record.GetVDiskID()), partId).second, "the part is written again");
            }
            return true;
        };
        const i64 initialStatusQueries = statusQueries->Val();
        t.ReleaseHeldEvents();
        waitPut(edge);
        t.Env.Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(mismatches->Val() - initialMismatches, 1);
        // No disk has lost its data, so it's enough to ask them about that.
        UNIT_ASSERT_GE(statusQueries->Val() - initialStatusQueries, numParts);

        // The reply has updated the epoch known to the queue.
        waitPut(sendPut());
        UNIT_ASSERT_VALUES_EQUAL(mismatches->Val() - initialMismatches, 1);
        UNIT_ASSERT_VALUES_EQUAL(unknown->Val(), initialUnknown);
    }

    Y_UNIT_TEST(PutWithoutStatusReplies_block42) {
        TestPutWithoutStatusReplies(TBlobStorageGroupType::Erasure4Plus2Block, TEvBlobStorage::TEvPut::TacticDefault);
    }

    Y_UNIT_TEST(PutWithoutStatusReplies_mirror3of4) {
        TestPutWithoutStatusReplies(TBlobStorageGroupType::ErasureMirror3of4, TEvBlobStorage::TEvPut::TacticMaxThroughput);
    }

    Y_UNIT_TEST(PutDoesNotCountLostPart) {
        TWipeDuringRequestTest t;
        t.Query<TEvBlobStorage::TEvVPut, TEvBlobStorage::TEvVPutResult, TEvBlobStorage::TEvPutResult>(
            NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(t.BlobId, t.Data, TInstant::Max()), "TBlobStorageGroupPutRequest");
        t.CheckWrittenQuorum(t.BlobId);
    }

    Y_UNIT_TEST(MultiPutDoesNotCountLostPart) {
        TWipeDuringRequestTest t;
        const TLogoBlobID first = t.BlobId;
        auto getIdx = [&](const TLogoBlobID& id) {
            return t.Info->GetIdxInSubgroup(t.Info->GetVDiskId(t.Wiped), id.Hash());
        };
        do { // the parts of both blobs have to be stored by the same disks
            t.BlobId = TLogoBlobID(t.TabletId, 1, 1, 0, t.Data.size(), t.BlobId.Cookie() + 1);
        } while (getIdx(t.BlobId) != getIdx(first));

        // DS proxy writes the blobs together, because they arrive at the same time
        const TActorId edge = t.Env.Runtime->AllocateEdgeActor(t.Env.Settings.ControllerNodeId, __FILE__, __LINE__);
        t.Env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, t.Info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvPut>(first, t.Data, TInstant::Max()));
        });
        t.Env.Runtime->DestroyActor(edge); // both blobs are written by one request, so it's enough to wait for the other result
        t.Query<TEvBlobStorage::TEvVMultiPut, TEvBlobStorage::TEvVMultiPutResult, TEvBlobStorage::TEvPutResult>(
            NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(t.BlobId, t.Data, TInstant::Max()), "TBlobStorageGroupPutRequest");
        t.CheckWrittenQuorum(first);
        t.CheckWrittenQuorum(t.BlobId);
    }

    Y_UNIT_TEST(PutToReconnectedDiskDoesNotCountLostPart) {
        TestPutToReconnectedDisk();
    }

    Y_UNIT_TEST(RestoringGetDoesNotCountLostPart) {
        TWipeDuringRequestTest().TestRestoringGet(false);
    }

    Y_UNIT_TEST(IndexRestoringGetDoesNotCountLostPart) {
        TWipeDuringRequestTest().TestRestoringGet(true);
    }

    Y_UNIT_TEST(BlockDoesNotCountWipedDisk) {
        TWipeDuringRequestTest t;
        const ui32 generation = 10;
        t.Query<TEvBlobStorage::TEvVBlock, TEvBlobStorage::TEvVBlockResult, TEvBlobStorage::TEvBlockResult>(
            NActors::MakeEventUnique<TEvBlobStorage::TEvBlock>(t.TabletId, generation, TInstant::Max()),
            "TBlobStorageGroupBlockRequest", t.Type.Handoff());
        t.CheckQuorum([&](TActorId queue, const TVDiskID& vdiskId) {
            const auto result = t.Env.SyncQuery<TEvBlobStorage::TEvVGetBlockResult, TEvBlobStorage::TEvVGetBlock>(queue,
                t.TabletId, vdiskId, TInstant::Max());
            return result->Record.GetStatus() == NKikimrProto::OK && result->Record.GetGeneration() == generation;
        });
    }

    Y_UNIT_TEST(CollectGarbageDoesNotCountWipedDisk) {
        TWipeDuringRequestTest t;
        t.Query<TEvBlobStorage::TEvVCollectGarbage, TEvBlobStorage::TEvVCollectGarbageResult,
            TEvBlobStorage::TEvCollectGarbageResult>(NActors::MakeEventUnique<TEvBlobStorage::TEvCollectGarbage>(t.TabletId, 1,
            1, 0, true, 1, 1, nullptr, nullptr, TInstant::Max(), false), "TBlobStorageGroupCollectGarbageRequest",
            t.Type.Handoff());
        const TKeyBarrier barrier(t.TabletId, 0, 1, 1, false);
        t.CheckQuorum([&](TActorId queue, const TVDiskID& vdiskId) {
            const auto result = t.Env.SyncQuery<TEvBlobStorage::TEvVGetBarrierResult, TEvBlobStorage::TEvVGetBarrier>(queue,
                vdiskId, barrier, barrier, nullptr, false);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
            return result->Record.KeysSize() == 1;
        });
    }
}
