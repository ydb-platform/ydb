#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_state.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy.h>
#include <ydb/core/blobstorage/vdisk/anubis_osiris/blobstorage_osiris.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_partlayout.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_data.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_localwriter.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgreader.h>
#include <ydb/library/testlib/helpers.h>
#include <util/generic/scope.h>
#include <util/system/condvar.h>
#include <util/system/info.h>

#include <bit>

#define SINGLE_THREAD 1

namespace {

bool DoTestCase(TBlobStorageGroupType::EErasureSpecies erasure, const std::set<std::pair<ui32, ui32>>& orderNumToPart,
        bool doNotNeedToRestore, const TLogoBlobID& id, const TString& data, IOutputStream *stream) {
    const TBlobStorageGroupType type(erasure);
    const ui32 numDisks = type.BlobSubgroupSize();

    TEnvironmentSetup env(TEnvironmentSetup::TSettings{
        .NodeCount = numDisks,
        .Erasure = erasure,
        .PrepareRuntime = [&](TTestActorSystem& runtime) {
            runtime.LogStream = stream;
        },
    });

    env.CreateBoxAndPool(1, 1);

    const auto& groups = env.GetGroups();
    Y_ABORT_UNLESS(groups.size() == 1);
    const auto& info = env.GetGroupInfo(groups.front());

    TBlobStorageGroupInfo::TOrderNums orderNums;
    info->GetTopology().PickSubgroup(id.Hash(), orderNums);

    TString temp = data;
    char *buffer = temp.Detach();
    Encrypt(buffer, buffer, 0, temp.size(), id, *info);
    TDataPartSet parts;
    info->Type.SplitData((TBlobStorageGroupType::ECrcMode)id.CrcMode(), temp, parts);

    TString error;

    // put parts to disks
    for (const auto& [orderNum, partIdx] : orderNumToPart) {
        const TActorId& queueId = env.CreateQueueActor(info->GetVDiskId(orderNum), NKikimrBlobStorage::PutTabletLog, 0);
        const TActorId& sender = env.Runtime->AllocateEdgeActor(queueId.NodeId());
        const TLogoBlobID blobId(id, partIdx + 1);
        TRope buffer = type.PartSize(blobId) ? parts.Parts[partIdx].OwnedString : TRope(TString());
        env.Runtime->Send(IEventHandle::New(queueId, sender, new TEvBlobStorage::TEvVPut(blobId, buffer,
            info->GetVDiskId(orderNum), false, nullptr, TInstant::Max(), NKikimrBlobStorage::TabletLog, false)),
            sender.NodeId());
        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(sender);
        Y_ABORT_UNLESS(res->Get()->Record.GetStatus() == NKikimrProto::OK);
    }

    // sync
    env.Sim(TDuration::Seconds(10));

    // obtain config
    NKikimrBlobStorage::TConfigRequest request;
    request.AddCommand()->MutableQueryBaseConfig();
    NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
    Y_ABORT_UNLESS(response.GetSuccess());
    for (const auto& vslot : response.GetStatus(0).GetBaseConfig().GetVSlot()) {
        const TVDiskID vdiskId(vslot.GetGroupId(), vslot.GetGroupGeneration(), vslot.GetFailRealmIdx(),
            vslot.GetFailDomainIdx(), vslot.GetVDiskIdx());
        const auto& v = vslot.GetVSlotId();
        env.Wipe(v.GetNodeId(), v.GetPDiskId(), v.GetVSlotId(), vdiskId);
        env.Sim(TDuration::Seconds(30));
    }

    // collect blob info from cluster
    TSubgroupPartLayout layout;
    std::vector<std::tuple<TVDiskID, TLogoBlobID, NKikimrProto::EReplyStatus>> v;
    for (ui32 i = 0; i < numDisks; ++i) {
        const TActorId& queueId = env.CreateQueueActor(info->GetVDiskId(i), NKikimrBlobStorage::GetFastRead, 0);
        const TActorId& sender = env.Runtime->AllocateEdgeActor(queueId.NodeId());
        auto query = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(info->GetVDiskId(i), TInstant::Max(),
            NKikimrBlobStorage::FastRead);
        query->AddExtremeQuery(id, 0, 0);
        env.Runtime->Send(IEventHandle::New(queueId, sender, query.release()), sender.NodeId());
        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(sender);
        const auto& record = res->Get()->Record;
        Y_ABORT_UNLESS(record.GetStatus() == NKikimrProto::OK);
        const TVDiskID& vdiskId = VDiskIDFromVDiskID(record.GetVDiskID());
        for (const auto& blob : record.GetResult()) {
            const auto& id = LogoBlobIDFromLogoBlobID(blob.GetBlobID());
            v.emplace_back(vdiskId, id, blob.GetStatus());
            if (blob.GetStatus() == NKikimrProto::OK || blob.GetStatus() == NKikimrProto::NOT_YET) {
                layout.AddItem(info->GetIdxInSubgroup(vdiskId, id.FullID().Hash()), id.PartId() - 1, info->Type);
            }
        }
    }

    std::sort(v.begin(), v.end());
    for (const auto& item : v) {
        const TVDiskID& vdiskId = std::get<0>(item);
        const TLogoBlobID& blobId = std::get<1>(item);
        const NKikimrProto::EReplyStatus status = std::get<2>(item);
        *stream << "VDiskId# " << vdiskId << " BlobId# " << blobId << " Status# " << NKikimrProto::EReplyStatus_Name(status) << Endl;
        if (doNotNeedToRestore && (status == NKikimrProto::OK || status == NKikimrProto::NOT_YET)) {
            const ui32 orderNum = info->GetOrderNumber(vdiskId);
            if (!orderNumToPart.count(std::make_pair(orderNum, blobId.PartId() - 1))) {
                error = "Excessive part written to disk";
            }
        }
    }

    if (error || doNotNeedToRestore) {
        // skip checking
    } else if (TBlobStorageGroupInfo::GetGeometryBlobState(layout, {&info->GetTopology()}) != TBlobStorageGroupInfo::EBS_FULL) {
        error = "Blob is not in EBS_FULL state";
    } else {
        switch (info->Type.GetErasure()) {
            case TBlobStorageGroupType::ErasureMirror3dc:
            case TBlobStorageGroupType::ErasureMirror3of4:
                break;

            default: {
                ui32 numDistinctParts = 0;
                for (ui32 i = 0; i < info->Type.TotalPartCount(); ++i) {
                    if (layout.GetDisksWithPart(i)) {
                        ++numDistinctParts;
                    }
                }
                if (numDistinctParts != info->Type.TotalPartCount()) {
                    error = "Not enough parts written";
                }
                break;
            }
        }
    }

    *stream << "[";
    bool first = true;
    for (const auto& [orderNum, part] : orderNumToPart) {
        const auto& vdiskId = info->GetVDiskId(orderNum);
        *stream << (std::exchange(first, false) ? "" : " ") << "[" << (int)vdiskId.FailRealm << ":"
            << (int)vdiskId.FailDomain << "]:" << part;
    }
    *stream << "] " << (error ? error : "Valid") << Endl;

    return !error;
}

template<typename F, typename G>
void RunInThreads(size_t numTasks, F&& func, G&& postprocess) {
    using TResult = std::invoke_result_t<F, size_t>;

    std::deque<TResult> output;
    TMutex outputMutex;
    TCondVar outputCV;
    size_t numRunning = 0;

    size_t index = 0;
    TMutex indexMutex;
    auto threadFunc = [&] {
        for (;;) {
            size_t taskIndex;
            with_lock (indexMutex) {
                if (index == numTasks) {
                    break;
                }
                taskIndex = index++;
            }

            TResult result = std::invoke(func, taskIndex);

            with_lock (outputMutex) {
                output.push_back(std::move(result));
            }
            outputCV.Signal();
        }
        with_lock (outputMutex) {
            if (!--numRunning) {
                outputCV.BroadCast();
            }
        }
    };

    std::list<TThread> threads;
    while (threads.size() < NSystemInfo::NumberOfCpus()) {
        threads.emplace_back(threadFunc);
        ++numRunning;
    }
    for (auto& thread : threads) {
        thread.Start();
    }
    for (;;) {
        std::deque<TResult> results;
        with_lock (outputMutex) {
            results.swap(output);
            if (results.empty()) {
                if (numRunning) {
                    outputCV.Wait(outputMutex);
                    continue;
                } else {
                    break;
                }
            }
        }
        for (TResult& item : results) {
            std::invoke(postprocess, item);
        }
    }
    for (auto& thread : threads) {
        thread.Join();
    }
}

void DoTest(TBlobStorageGroupType::EErasureSpecies erasure) {
    const TBlobStorageGroupType type(erasure);
    const ui32 numDisks = type.BlobSubgroupSize();

    const ui32 numRealms = erasure == TBlobStorageGroupType::ErasureMirror3dc ? 3 : 1;
    const ui32 numDomains = erasure == TBlobStorageGroupType::ErasureMirror3dc ? 3 : type.BlobSubgroupSize();
    TBlobStorageGroupInfo tempInfo(type, 1, numDomains, numRealms); // group with the same layout as ours
    const auto& topology = tempInfo.GetTopology();

    TString data = "Hello, World!\n";
    TLogoBlobID id(1, 1, 1, 0, data.size(), 0);

    TBlobStorageGroupInfo::TOrderNums orderNums;
    topology.PickSubgroup(id.Hash(), orderNums);

    std::vector<std::vector<ui32>> suitablePartsByOrderNum(numDisks);
    for (ui32 i = 0; i < type.BlobSubgroupSize(); ++i) {
        const ui32 orderNum = orderNums[i];
        auto& v = suitablePartsByOrderNum[orderNum];
        v.push_back(0); // no parts
        switch (erasure) {
            case TBlobStorageGroupType::ErasureMirror3dc:
                v.push_back(1 << (i % 3)); // per-dc part indexing
                break;

            case TBlobStorageGroupType::ErasureMirror3of4:
                v.push_back(1 << 2); // meta
                v.push_back(1 << (i & 1)); // data
                break;

            default:
                if (i < type.TotalPartCount()) {
                    v.push_back(1 << i); // main
                } else {
                    for (ui32 j = 1; j < (1 << type.TotalPartCount()); ++j) {
                        if (std::popcount(j) <= 1) {
                            v.push_back(j); // handoff
                        }
                    }
                }
                break;
        }
    }

    std::vector<std::tuple<std::set<std::pair<ui32, ui32>>, bool>> tasks;

    std::vector<size_t> indexes(numDisks, 0);
    for (;;) {
        TSubgroupPartLayout layout;
        std::set<std::pair<ui32, ui32>> orderNumToPart;
        for (ui32 i = 0; i < numDisks; ++i) {
            ui32 mask = suitablePartsByOrderNum[i][indexes[i]];
            while (mask) {
                const ui32 part = CountTrailingZeroBits(mask);
                orderNumToPart.emplace(i, part);
                layout.AddItem(topology.GetIdxInSubgroup(topology.GetVDiskId(i), id.Hash()), part, type);
                mask &= ~(1 << part);
            }
        }
        bool doNotNeedToRestore;
        switch (erasure) {
            case TBlobStorageGroupType::ErasureMirror3dc: {
                const bool hasPart0 = layout.GetDisksWithPart(0) != 0;
                const bool hasPart1 = layout.GetDisksWithPart(1) != 0;
                const bool hasPart2 = layout.GetDisksWithPart(2) != 0;
                // In the normal state D=1+1+1, even though W also accepts 2+2.
                const bool durabilitySatisfied = hasPart0 && hasPart1 && hasPart2;
                const bool hasRestoreSource = hasPart0 || hasPart1 || hasPart2;
                doNotNeedToRestore = durabilitySatisfied || !hasRestoreSource;
                break;
            }

            case TBlobStorageGroupType::ErasureMirror3of4: {
                auto [data, any] = layout.GetMirror3of4State();
                doNotNeedToRestore = !data || (data >= 3 && any >= 5);
                break;
            }

            default: {
                ui32 numDistinctParts = 0;
                for (ui32 i = 0; i < type.TotalPartCount(); ++i) {
                    if (layout.GetDisksWithPart(i)) {
                        ++numDistinctParts;
                    }
                }
                doNotNeedToRestore = numDistinctParts < type.MinimalRestorablePartCount() || (
                    numDistinctParts == type.TotalPartCount() &&
                    layout.GetInvolvedDisks(&topology).GetNumSetItems() >= type.DataParts() + type.ParityParts() &&
                    layout.CountEffectiveReplicas(type) == numDistinctParts
                );
                break;
            }
        }

        tasks.emplace_back(std::move(orderNumToPart), doNotNeedToRestore);

        bool carry = true;
        for (ui32 i = 0; carry && i < numDisks; ++i) {
            carry = ++indexes[i] == suitablePartsByOrderNum[i].size();
            if (carry) {
                indexes[i] = 0;
            }
        }
        if (carry) {
            break;
        }
    }

    Cerr << "total# " << tasks.size() << Endl;

    ui32 badCases = 0;

#if SINGLE_THREAD
    for (const auto& [orderNumToPart, doNotNeedToRestore] : tasks) {
        badCases += !DoTestCase(erasure, orderNumToPart, doNotNeedToRestore, id, data, &Cerr);
    }
#else
    ui32 done = 0;
    auto func = [&](size_t index) {
        const auto& [orderNumToPart, doNotNeedToRestore] = tasks[index];
        TStringStream stream;
        const bool res = !DoTestCase(erasure, orderNumToPart, doNotNeedToRestore, id, data, &stream);
        return std::make_tuple(stream.Str(), res);
    };
    auto post = [&](const std::tuple<TString, bool>& value) {
        const auto& [log, res] = value;
        Cerr << log;
        badCases += res;
        Cerr << "done " << ++done << " of " << tasks.size() << Endl;
    };
    RunInThreads(tasks.size(), func, post);
#endif

    UNIT_ASSERT_VALUES_EQUAL(badCases, 0);
}

enum class EMirror3dcDisconnectionScenario {
    Circular,
    SwitchToRestoredRealm,
    DelayedGenerationBoundary,
    LegacyGenerationBoundary,
    RestartBeforeGenerationBoundary,
    RestartWithoutPersistence,
    FailoverDuringPending,
    DelayedConfigCommit,
};

void DoMirror3dcRealmDisconnectionTest(EMirror3dcDisconnectionScenario scenario) {
    using TDataCenterState = NKikimrBlobStorage::TDataCenterState;
    TMirror3dcGroupState states;
    NKikimrBlobStorage::TGroupInfo originalGroup;
    ui32 revision = 0;
    std::map<ui32, ui32> nodeRealms;
    std::array<ui32, 3> startupSyncDone{};
    std::array<ui32, 3> fullSyncRequests{};
    const bool legacy = scenario == EMirror3dcDisconnectionScenario::LegacyGenerationBoundary;
    const bool delayBoundary = legacy || scenario == EMirror3dcDisconnectionScenario::DelayedGenerationBoundary
        || scenario == EMirror3dcDisconnectionScenario::RestartBeforeGenerationBoundary;
    TFeatureFlags flags;
    const bool persist = scenario != EMirror3dcDisconnectionScenario::RestartWithoutPersistence;
    flags.SetEnableVDiskGroupConfigPersistence(persist);
    TEnvironmentSetup env(TEnvironmentSetup::TSettings{
        .NodeCount = 9,
        .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
        .FeatureFlags = flags,
    });
    env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& event) {
        const ui32 type = event->GetTypeRewrite();
        if (type == TEvBlobStorage::EvControllerNodeServiceSetUpdate) {
            NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate* record = &event->Get<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>()->Record;
            for (NKikimrBlobStorage::TGroupInfo& group : *record->MutableServiceSet()->MutableGroups()) {
                if (!revision) {
                    originalGroup = group;
                } else if (group.GetGroupID() == originalGroup.GetGroupID()) {
                    group.SetGroupGeneration(originalGroup.GetGroupGeneration() + revision);
                    for (ui32 realm = 0; realm < 3; ++realm) {
                        group.MutableRings(realm)->SetState(states.FailRealmStates[realm]);
                        group.SetMirror3dcState(states.State);
                    }
                }
            }
        }
        if (type == TEvBlobStorage::EvStartupDataSyncDone && nodeRealms.contains(nodeId)) {
            ++startupSyncDone[nodeRealms.at(nodeId)];
        }
        if (type == TEvBlobStorage::EvVSyncFull && nodeRealms.contains(event->Sender.NodeId())) {
            ++fullSyncRequests[nodeRealms.at(event->Sender.NodeId())];
        }
        const bool peerRequest = type == TEvBlobStorage::EvVPut || type == TEvBlobStorage::EvVMultiPut
            || type == TEvBlobStorage::EvVGet || type == TEvBlobStorage::EvVSync
            || type == TEvBlobStorage::EvVSyncFull || type == TEvBlobStorage::EvVSyncGuid;
        const std::function<bool(ui32)> excluded = [&](ui32 node) {
            const auto it = nodeRealms.find(node);
            return it != nodeRealms.end() && states.FailRealmStates[it->second] == TDataCenterState::EXCLUDED;
        };
        if (peerRequest && (excluded(nodeId) || excluded(event->Sender.NodeId()))) {
            std::unique_ptr<IEventHandle> undelivered = IEventHandle::ForwardOnNondelivery(std::move(event),
                TEvents::TEvUndelivered::Disconnected);
            if (undelivered) {
                env.Runtime->Send(undelivered.release(), nodeId);
            }
            return false;
        }
        return true;
    };
    env.CreateBoxAndPool(1, 1);
    env.UpdateSettings(false, false);
    env.Sim(TDuration::Seconds(30));
    const ui32 groupId = env.GetGroups().front();
    const TIntrusivePtr<TBlobStorageGroupInfo> originalInfo = env.GetGroupInfo(groupId);
    UNIT_ASSERT_VALUES_EQUAL(originalGroup.RingsSize(), 3);
    for (ui32 disk = 0; disk < originalInfo->GetTotalVDisksNum(); ++disk) {
        nodeRealms.emplace(originalInfo->GetActorId(disk).NodeId(), originalInfo->GetVDiskId(disk).FailRealm);
    }
    std::set<ui32> stopped;
    std::function<void(TMirror3dcGroupState)> setStates = [&](TMirror3dcGroupState next) {
        states = next;
        // The pending failover needs an unbroken history to sync from one realm.
        revision += (delayBoundary || scenario == EMirror3dcDisconnectionScenario::FailoverDuringPending) ? 1 : 100;
        Cerr << "Applying realm states; revision# " << revision << Endl;
        for (ui32 node = 1; node <= 9; ++node) {
            if (stopped.contains(node)) {
                continue;
            }
            std::unique_ptr<TEvBlobStorage::TEvControllerNodeServiceSetUpdate> update = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(NKikimrProto::OK, node);
            *update->Record.MutableServiceSet()->AddGroups() = originalGroup;
            env.Runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(node), {}, update.release()), node);
        }
        env.Sim(TDuration::Seconds(5));
        Cerr << "Realm states applied; revision# " << revision << Endl;
    };
    const TString data(4096, 'O');
    const TLogoBlobID blobId(1, 1, 1, 0, data.size(), 0);
    auto checkBlob = [&](ui32 clientNode = 0) {
        for (const auto& [node, realm] : nodeRealms) {
            if (!clientNode && states.FailRealmStates[realm] == TDataCenterState::INCLUDED) {
                clientNode = node;
                break;
            }
        }
        UNIT_ASSERT(clientNode);
        const TActorId edge = env.Runtime->AllocateEdgeActor(clientNode);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(blobId, 0, 0,
                env.Runtime->GetClock() + TDuration::Seconds(10), NKikimrBlobStorage::FastRead));
        });
        const TAutoPtr<TEventHandle<TEvBlobStorage::TEvGetResult>> response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->ResponseSz, 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Responses[0].Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Responses[0].Buffer.ConvertToString(), data);
    };
    const std::function<void(ui32)> waitForReplication = [&](ui32 realm) {
        bool replicated = false;
        for (ui32 attempt = 0; attempt < 120 && !replicated; ++attempt) {
            replicated = true;
            for (ui32 disk = 0; disk < originalInfo->GetTotalVDisksNum(); ++disk) {
                TVDiskID vdiskId = originalInfo->GetVDiskId(disk);
                if (vdiskId.FailRealm != realm) {
                    continue;
                }
                vdiskId.GroupGeneration = originalGroup.GetGroupGeneration() + revision;
                const TActorId service = originalInfo->GetActorId(disk);
                const TActorId edge = env.Runtime->AllocateEdgeActor(service.NodeId());
                env.Runtime->Send(IEventHandle::New(service, edge,
                    new TEvBlobStorage::TEvVStatus(vdiskId)), service.NodeId());
                const TAutoPtr<TEventHandle<TEvBlobStorage::TEvVStatusResult>> response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVStatusResult>(edge);
                const NKikimrBlobStorage::TEvVStatusResult& record = response->Get()->Record;
                replicated &= record.GetStatus() == NKikimrProto::OK && record.GetReplicated()
                    && (persist ? record.GetDurabilityReplicated() : !record.HasDurabilityReplicated());
            }
            if (!replicated) {
                env.Sim(TDuration::Seconds(1));
            }
        }
        UNIT_ASSERT_C(replicated, "Realm must complete replication; realm# " << realm);
    };
    if (scenario == EMirror3dcDisconnectionScenario::DelayedConfigCommit) {
        using TEv = TEvBlobStorage;
        auto disk = originalInfo->GetVDiskInSubgroup(0, blobId.Hash());
        const auto service = originalInfo->GetActorId(originalInfo->GetOrderNumber(disk));
        const auto node = service.NodeId();
        const TLogoBlobID part(blobId, 1);
        auto groupFilter = env.Runtime->FilterFunction;
        std::vector<std::unique_ptr<IEventHandle>> commits;
        bool hold = true;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            if (hold && dst == node && event->GetTypeRewrite() == TEv::EvCommitVDiskMetadataDone
                    && event->Cookie == originalGroup.GetGroupGeneration() + revision) {
                commits.push_back(std::move(event));
                return false;
            }
            return groupFilter(dst, event);
        };
        auto readiness = [&] {
            auto edge = env.Runtime->AllocateEdgeActor(node);
            auto request = std::make_unique<TEv::TEvVCheckReadiness>(false);
            VDiskIDFromVDiskID(disk, request->Record.MutableVDiskID());
            env.Runtime->Send(IEventHandle::Create(service, edge, request.release()), node);
            auto result = env.WaitForEdgeActorEvent<TEv::TEvVCheckReadinessResult>(edge);
            return result->Get()->Record.GetStatus();
        };
        UNIT_ASSERT_VALUES_EQUAL(readiness(), NKikimrProto::OK);
        for (ui32 i = 1; i <= 2; ++i) {
            setStates({NKikimrBlobStorage::TGroupState::NORMAL,
                {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
            disk.GroupGeneration = originalGroup.GetGroupGeneration() + revision;
            UNIT_ASSERT_VALUES_EQUAL(commits.size(), i);
            UNIT_ASSERT_VALUES_EQUAL(readiness(), NKikimrProto::NOTREADY);
        }
        hold = false;
        env.Runtime->Send(std::move(commits[0]), node);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(readiness(), NKikimrProto::NOTREADY);
        // Existing queues can still have requests in flight during a generation change.
        auto edge = env.Runtime->AllocateEdgeActor(node);
        env.Runtime->Send(IEventHandle::Create(service, edge, new TEv::TEvVPut(part, TRope(data), disk,
            false, nullptr, TInstant::Max(), NKikimrBlobStorage::TabletLog, false)), node);
        auto put = env.WaitForEdgeActorEvent<TEv::TEvVPutResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL(put->Get()->Record.GetStatus(), NKikimrProto::NOTREADY);
        auto get = TEv::TEvVGet::CreateExtremeDataQuery(disk, TInstant::Max(), NKikimrBlobStorage::FastRead);
        get->AddExtremeQuery(part, 0, 0);
        env.Runtime->Send(IEventHandle::Create(service, edge, get.release()), node);
        auto result = env.WaitForEdgeActorEvent<TEv::TEvVGetResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::NOTREADY);
        env.Runtime->Send(std::move(commits[1]), node);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(readiness(), NKikimrProto::OK);
        env.PutBlob(disk, part, data);
        env.CheckBlob(service, disk, part, data);
        return;
    }
    if (scenario == EMirror3dcDisconnectionScenario::RestartWithoutPersistence) {
        const ui32 order = originalInfo->GetActorId(0).NodeId() == env.Settings.ControllerNodeId ? 1 : 0;
        const auto service = originalInfo->GetActorId(order);
        const auto [node, pdisk, slot] = DecomposeVDiskServiceId(service);
        auto disk = originalInfo->GetVDiskId(order);
        const ui32 realm = disk.FailRealm;
        // Leave a nonzero DbBirthLsn behind. Lost data must still trigger FullSync.
        fullSyncRequests.fill(0);
        env.Wipe(node, pdisk, slot, disk);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_GT(fullSyncRequests[realm], 0u);
        TMirror3dcGroupState solo{NKikimrBlobStorage::TGroupState::DC_SOLO_INV2,
            {TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}};
        solo.FailRealmStates[realm] = TDataCenterState::INCLUDED;
        setStates(solo);
        waitForReplication(realm);
        disk.GroupGeneration = originalGroup.GetGroupGeneration() + revision;
        env.StopNode(node);
        bool recovered = false;
        ui32 snapshots = 0;
        std::set<ui32> peers;
        auto groupFilter = env.Runtime->FilterFunction;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            if (dst == node && event->GetTypeRewrite() == TEvBlobStorage::EvSyncGuidRecoveryDone) {
                recovered = true;
            }
            if (event->Sender.NodeId() == node && event->GetTypeRewrite() == TEvBlobStorage::EvVSyncFull) {
                ++snapshots;
            }
            if (dst == node && event->GetTypeRewrite() == TEvBlobStorage::EvVSyncResult) {
                const auto& reply = event->Get<TEvBlobStorage::TEvVSyncResult>()->Record;
                const auto peer = VDiskIDFromVDiskID(reply.GetVDiskID());
                if (peer.FailRealm == realm && peer.GroupGeneration == disk.GroupGeneration) {
                    peers.insert(peer.FailDomain);
                    // Only one other disk answers SyncLog after GUID recovery.
                    if (peer.FailDomain == (disk.FailDomain + 1) % 3) {
                        return false;
                    }
                }
            }
            return groupFilter(dst, event);
        };
        env.StartNode(node);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(recovered);
        UNIT_ASSERT_VALUES_EQUAL(peers.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 0);
        waitForReplication(realm);
        return;
    }
    if (scenario == EMirror3dcDisconnectionScenario::FailoverDuringPending) {
        using G = NKikimrBlobStorage::TGroupState;
        const ui32 survivor = nodeRealms.at(env.Settings.ControllerNodeId);
        const ui32 failing = (survivor + 1) % 3;
        TMirror3dcGroupState next{G::DC_FAILURE_INV1,
            {TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}};
        next.FailRealmStates[survivor] = next.FailRealmStates[failing] = TDataCenterState::INCLUDED;
        auto leaving = next;
        leaving.State = G::DC_FAILURE;
        leaving.FailRealmStates[(survivor + 2) % 3] = TDataCenterState::LEAVING;
        setStates(leaving);
        waitForReplication(survivor);
        waitForReplication(failing);
        setStates(next);
        waitForReplication(survivor);
        waitForReplication(failing);
        // Seed E=1+1 so the next D=2+2 pass must actually restore a local copy.
        TString encrypted = data;
        char* buffer = encrypted.Detach();
        Encrypt(buffer, buffer, 0, encrypted.size(), blobId, *originalInfo);
        for (ui32 part = 0; part < 3; ++part) {
            auto disk = originalInfo->GetVDiskInSubgroup(part, blobId.Hash());
            if (next.FailRealmStates[disk.FailRealm] == TDataCenterState::INCLUDED) {
                disk.GroupGeneration = originalGroup.GetGroupGeneration() + revision;
                env.PutBlob(disk, TLogoBlobID(blobId, part + 1), encrypted);
            }
        }
        env.Sim(TDuration::Seconds(10));
        for (auto [node, realm] : nodeRealms) {
            if (realm != survivor) {
                stopped.insert(node);
                env.StopNode(node);
            }
        }
        auto groupFilter = env.Runtime->FilterFunction;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        std::set<ui32> osiris;
        ui32 restored = 0;
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvOsirisDone) {
                osiris.insert(dst);
            } else if (event->GetTypeRewrite() == TEvBlobStorage::EvAnubisOsirisPutResult) {
                restored += event->Get<TEvAnubisOsirisPutResult>()->Status == NKikimrProto::OK;
            }
            return groupFilter(dst, event);
        };
        next.State = G::DC_FAILURE_INV2_PENDING;
        setStates(next);
        waitForReplication(survivor);
        UNIT_ASSERT_VALUES_EQUAL(osiris.size(), 3);
        UNIT_ASSERT_GT(restored, 0u);
        next.State = G::DC_SOLO_INV2_PENDING;
        next.FailRealmStates[failing] = TDataCenterState::EXCLUDED;
        setStates(next);
        waitForReplication(survivor);
        checkBlob();
        return;
    }
    if (delayBoundary) {
        TBlobStorageGroupInfo::TOrderNums subgroup;
        originalInfo->GetTopology().PickSubgroup(blobId.Hash(), subgroup);
        TVDiskID source = originalInfo->GetVDiskId(subgroup[0]);
        ui32 sourceNode = originalInfo->GetActorId(subgroup[0]).NodeId();
        std::set<ui32> receivers{
            originalInfo->GetActorId(subgroup[3]).NodeId(), originalInfo->GetActorId(subgroup[6]).NodeId()};
        TMirror3dcGroupState next{NKikimrBlobStorage::TGroupState::DC_SOLO_INV1,
            {TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}};
        next.FailRealmStates[source.FailRealm] = TDataCenterState::INCLUDED;
        setStates(next);
        waitForReplication(source.FailRealm);
        source.GroupGeneration = originalGroup.GetGroupGeneration() + revision;

        // In SOLO_INV2_PENDING the two other disks in this realm each need the source for quorum.
        const ui32 legacyReceiver = *receivers.begin();
        bool delayedLegacyData = false;
        std::unique_ptr<IEventHandle> legacyConfirmation;
        std::map<ui32, std::unique_ptr<IEventHandle>> heldWrites;
        std::set<ui32> osirisDone, replDone;
        bool hold = true;
        auto groupFilter = env.Runtime->FilterFunction;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& event) {
            if (receivers.contains(node)) {
                if (legacy && node == legacyReceiver && event->GetTypeRewrite() == TEvBlobStorage::EvVSyncResult) {
                    auto& reply = event->Get<TEvBlobStorage::TEvVSyncResult>()->Record;
                    if (VDiskIDFromVDiskID(reply.GetVDiskID()).SameExceptGeneration(source)) {
                        reply.ClearGenerationStartLsn();
                        if (hold && !reply.GetData().empty()) {
                            delayedLegacyData = true;
                            reply.SetFinished(false);
                        }
                    }
                }
                if (legacy && hold && event->GetTypeRewrite() == TEvPeerSyncedForGeneration::EventType) {
                    const auto& peer = event->Get<TEvPeerSyncedForGeneration>()->Peer;
                    if (peer.SameExceptGeneration(source) && peer.GroupGeneration > source.GroupGeneration) {
                        // Only the legacy receiver may acknowledge the source before its write lands.
                        UNIT_ASSERT_VALUES_EQUAL(node, legacyReceiver);
                        UNIT_ASSERT(delayedLegacyData);
                        UNIT_ASSERT(!legacyConfirmation);
                        legacyConfirmation = std::move(event);
                        return false;
                    }
                }
                if (hold && event->GetTypeRewrite() == TEvLocalSyncData::EventType) {
                    TEvLocalSyncData& write = *event->Get<TEvLocalSyncData>();
                    if (write.VDiskID.SameExceptGeneration(source)) {
                        bool found = false;
                        auto logo = [&](const NSyncLog::TLogoBlobRec* rec) { found |= rec->LogoBlobID() == blobId; };
                        auto ignore = [](const auto*) {};
                        NSyncLog::TFragmentReader(write.Data).ForEach(logo, ignore, ignore, ignore);
                        if (found) {
                            UNIT_ASSERT_GT(write.VDiskID.GroupGeneration, source.GroupGeneration);
                            UNIT_ASSERT(heldWrites.emplace(node, std::move(event)).second);
                            return false;
                        }
                    }
                } else if (event->GetTypeRewrite() == TEvBlobStorage::EvOsirisDone) {
                    osirisDone.insert(node);
                } else if (event->GetTypeRewrite() == TEvBlobStorage::EvReplDone && !event->Cookie) {
                    replDone.insert(node);
                }
            }
            return groupFilter(node, event);
        };

        TString encrypted = data;
        char* buffer = encrypted.Detach();
        Encrypt(buffer, buffer, 0, encrypted.size(), blobId, *originalInfo);
        TActorId queue = env.CreateQueueActor(source, NKikimrBlobStorage::PutTabletLog, 0, sourceNode);
        std::unique_ptr<TEvBlobStorage::TEvVPutResult> put =
            env.SyncQuery<TEvBlobStorage::TEvVPutResult, TEvBlobStorage::TEvVPut>(queue, TLogoBlobID(blobId, 1),
                TRope(encrypted), source, false, nullptr, env.Runtime->GetClock() + TDuration::Seconds(10),
                NKikimrBlobStorage::TabletLog, false);
        UNIT_ASSERT_VALUES_EQUAL(put->Record.GetStatus(), NKikimrProto::OK);
        next.State = NKikimrBlobStorage::TGroupState::DC_SOLO_INV2_PENDING;
        setStates(next);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(heldWrites.size(), 2);
        if (legacy) {
            UNIT_ASSERT(delayedLegacyData);
            UNIT_ASSERT_C(legacyConfirmation, "Legacy synchronization waited for an empty terminal reply");
        }
        UNIT_ASSERT_C(osirisDone.empty(), "Osiris ran before the old LogoBlob record was applied");
        UNIT_ASSERT_C(replDone.empty(), "Replication finished before the old LogoBlob record was applied");

        if (scenario == EMirror3dcDisconnectionScenario::RestartBeforeGenerationBoundary) {
            ui32 node = originalInfo->GetActorId(subgroup[3]).NodeId();
            // The local write belonged to the old Skeleton. The restarted disk must fetch it again.
            TActorId oldSkeleton = heldWrites.at(node)->GetRecipientRewrite();
            env.StopNode(node);
            heldWrites.erase(node);
            env.StartNode(node);
            env.Sim(TDuration::Seconds(30));
            UNIT_ASSERT(heldWrites.contains(node));
            UNIT_ASSERT(heldWrites.at(node)->GetRecipientRewrite() != oldSkeleton);
            UNIT_ASSERT_C(!replDone.contains(node), "Restarted replication finished before the old record was applied");
            UNIT_ASSERT_C(!osirisDone.contains(node), "Restarted Osiris ran before the old record was applied");
        }

        hold = false;
        if (legacyConfirmation) {
            env.Runtime->Send(std::move(legacyConfirmation), legacyReceiver);
        }
        for (auto& [node, event] : heldWrites) {
            env.Runtime->Send(std::move(event), node);
        }
        waitForReplication(source.FailRealm);
        UNIT_ASSERT(osirisDone == receivers);
        UNIT_ASSERT(replDone == receivers);
        next.State = NKikimrBlobStorage::TGroupState::DC_SOLO_INV2;
        setStates(next);
        env.StopNode(sourceNode);
        checkBlob(*receivers.begin());
        return;
    }
    if (scenario == EMirror3dcDisconnectionScenario::SwitchToRestoredRealm) {
        // I/I/X: explicitly seed exactly two copies in each available realm.
        setStates({NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED}});
        TBlobStorageGroupInfo::TOrderNums subgroup;
        originalInfo->GetTopology().PickSubgroup(blobId.Hash(), subgroup);
        TString encryptedData = data;
        char* buffer = encryptedData.Detach();
        Encrypt(buffer, buffer, 0, encryptedData.size(), blobId, *originalInfo);
        std::array<ui32, 3> seededCopies{};
        for (ui32 idx = 0; idx < subgroup.size(); ++idx) {
            TVDiskID disk = originalInfo->GetVDiskId(subgroup[idx]);
            if (states.FailRealmStates[disk.FailRealm] == TDataCenterState::EXCLUDED || seededCopies[disk.FailRealm] == 2) {
                continue;
            }
            disk.GroupGeneration = originalGroup.GetGroupGeneration() + revision;
            const TActorId queue = env.CreateQueueActor(disk, NKikimrBlobStorage::PutTabletLog, 0);
            const TActorId edge = env.Runtime->AllocateEdgeActor(queue.NodeId());
            env.Runtime->Send(IEventHandle::New(queue, edge, new TEvBlobStorage::TEvVPut(
                TLogoBlobID(blobId, idx % 3 + 1), TRope(encryptedData), disk, false, nullptr,
                TInstant::Max(), NKikimrBlobStorage::TabletLog, false)), edge.NodeId());
            const TAutoPtr<TEventHandle<TEvBlobStorage::TEvVPutResult>> result =
                env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
            ++seededCopies[disk.FailRealm];
        }
        UNIT_ASSERT_VALUES_EQUAL(seededCopies[0], 2);
        UNIT_ASSERT_VALUES_EQUAL(seededCopies[1], 2);
        UNIT_ASSERT_VALUES_EQUAL(seededCopies[2], 0);
        env.Sim(TDuration::Seconds(10));

        // I/I/R -> I/I/I: bring back the previously empty realm and collect metadata.
        const ui32 startupDoneBefore = startupSyncDone[2];
        std::array<ui32, 3> requestsBefore = fullSyncRequests;
        setStates({NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::RECOVERING}});
        for (ui32 attempt = 0; attempt < 1200 && startupSyncDone[2] < startupDoneBefore + 3; ++attempt) {
            env.Sim(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_C(startupSyncDone[2] >= startupDoneBefore + 3, "Returning realm must finish full sync");
        UNIT_ASSERT_C(fullSyncRequests[2] > requestsBefore[2], "X->R must start full sync in the returning realm");
        // VDisks in INCLUDED realms may also send TEvVSyncFull if a returning peer replies RESTART to TEvVSync.
        // UNIT_ASSERT_VALUES_EQUAL(fullSyncRequests[0], requestsBefore[0]);
        // UNIT_ASSERT_VALUES_EQUAL(fullSyncRequests[1], requestsBefore[1]);
        setStates({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});

        // Establish D=2+2 before publishing the completed invariant. Completed
        // states do not schedule resurrection of missing copies.
        setStates({NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2_PENDING, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::INCLUDED}});
        waitForReplication(0);
        waitForReplication(2);
        setStates({NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2, {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::INCLUDED}});
        checkBlob();

        // X/X/I: the only readable realm had no copy when the blob was written.
        setStates({NKikimrBlobStorage::TGroupState::DC_SOLO_INV2, {TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::INCLUDED}});
        checkBlob();
        env.Runtime->FilterFunction = {};
        return;
    }
    // Seed the blob while every realm is online; the rolling test preserves disk contents.
    setStates({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
    env.PutBlob(groupId, blobId, data);
    env.Sim(TDuration::Seconds(5));
    checkBlob();

    ui32 survivor = 0;
    // Two rotations with intact disks: each realm becomes the sole source twice.
    for (ui32 round = 0; round < 6; ++round) {
        const ui32 returning = (survivor + 1) % 3;
        TMirror3dcGroupState next{NKikimrBlobStorage::TGroupState::DC_SOLO_INV1,
            {TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}};
        next.FailRealmStates[survivor] = TDataCenterState::INCLUDED;
        setStates(next);
        checkBlob();

        const ui32 startupDoneBefore = startupSyncDone[returning];
        const ui32 requestsBefore = fullSyncRequests[returning];
        next.State = NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1;
        next.FailRealmStates[returning] = TDataCenterState::RECOVERING;
        setStates(next);
        for (ui32 attempt = 0; attempt < 1200 && startupSyncDone[returning] < startupDoneBefore + 3; ++attempt) {
            env.Sim(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_C(startupSyncDone[returning] >= startupDoneBefore + 3,
            "Returning realm must finish startup full sync; round# " << round);
        UNIT_ASSERT_C(fullSyncRequests[returning] > requestsBefore,
            "F->R must trigger full sync without wiping disks; round# " << round);

        waitForReplication(returning);
        next.State = NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1;
        next.FailRealmStates[returning] = TDataCenterState::INCLUDED;
        setStates(next);
        next.State = NKikimrBlobStorage::TGroupState::DC_SOLO_INV1;
        next.FailRealmStates[survivor] = TDataCenterState::EXCLUDED;
        setStates(next);
        checkBlob();
        survivor = returning;
    }
    env.Runtime->FilterFunction = {};
}

}

Y_UNIT_TEST_SUITE(Osiris) {

    Y_UNIT_TEST(ExcludedRealmRepliesRace) {
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
        });
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();
        const TIntrusivePtr<TBlobStorageGroupInfo> previous = env.GetGroupInfo(groupId);
        NKikimrBlobStorage::TConfigRequest request;
        using TDefinition = NKikimrBlobStorage::TDefineGroupState::TGroupDefinition;
        TDefinition* definition = request.AddCommand()->MutableDefineGroupState()->AddGroups();
        definition->SetGroupId(groupId);
        request.SetIgnoreGroupFailModelChecks(true);
        definition->SetGroupState(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1);
        definition->AddFailRealmStates(NKikimrBlobStorage::TDataCenterState::INCLUDED);
        definition->AddFailRealmStates(NKikimrBlobStorage::TDataCenterState::INCLUDED);
        definition->AddFailRealmStates(NKikimrBlobStorage::TDataCenterState::EXCLUDED);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        env.Sim(TDuration::Seconds(30));
        const TIntrusivePtr<TBlobStorageGroupInfo> current = env.GetGroupInfo(groupId);
        for (ui32 order = 0; order < current->GetTotalVDisksNum(); ++order) {
            const TVDiskID disk = current->GetVDiskId(order);
            if (disk.FailRealm != 2) {
                continue;
            }
            const TActorId queue = env.CreateQueueActor(disk, NKikimrBlobStorage::PutTabletLog, order);
            const TActorId edge = env.Runtime->AllocateEdgeActor(queue.NodeId());
            for (const TVDiskID& target : {previous->GetVDiskId(order), disk}) {
                env.Runtime->Send(IEventHandle::New(current->GetActorId(order), edge, new TEvBlobStorage::TEvVPut(
                    TLogoBlobID(1, 1, 1, 0, 16, 0, 1), TRope(TString(16, 'x')), target, false, nullptr,
                    TInstant::Max(), NKikimrBlobStorage::TabletLog, false)), edge.NodeId());
                const TAutoPtr<TEventHandle<TEvBlobStorage::TEvVPutResult>> result =
                    env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(edge, false);
                const NKikimrProto::EReplyStatus expected = target.GroupGeneration == disk.GroupGeneration
                    ? NKikimrProto::ERROR : NKikimrProto::RACE;
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), expected);
                UNIT_ASSERT_VALUES_EQUAL(VDiskIDFromVDiskID(result->Get()->Record.GetVDiskID()), disk);
                if (target.GroupGeneration < disk.GroupGeneration) {
                    UNIT_ASSERT(result->Get()->Record.HasRecentGroup());
                }
                std::unique_ptr<TEvBlobStorage::TEvVGet> get = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(
                    target, TInstant::Max(), NKikimrBlobStorage::FastRead);
                get->AddExtremeQuery(TLogoBlobID(1, 1, 1, 0, 16, 0), 0, 0);
                env.Runtime->Send(IEventHandle::New(current->GetActorId(order), edge, get.release()), edge.NodeId());
                const TAutoPtr<TEventHandle<TEvBlobStorage::TEvVGetResult>> getResult =
                    env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(edge, false);
                UNIT_ASSERT_VALUES_EQUAL(getResult->Get()->Record.GetStatus(), expected);

                std::unique_ptr<TEvBlobStorage::TEvVSync> sync = std::make_unique<TEvBlobStorage::TEvVSync>();
                VDiskIDFromVDiskID(current->GetVDiskId(0), sync->Record.MutableSourceVDiskID());
                VDiskIDFromVDiskID(target, sync->Record.MutableTargetVDiskID());
                env.Runtime->Send(IEventHandle::New(current->GetActorId(order), edge, sync.release()), edge.NodeId());
                const TAutoPtr<TEventHandle<TEvBlobStorage::TEvVSyncResult>> syncResult =
                    env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVSyncResult>(edge, false);
                UNIT_ASSERT_VALUES_EQUAL(syncResult->Get()->Record.GetStatus(), expected);
            }
            env.Runtime->Send(IEventHandle::New(queue, edge, new TEvBlobStorage::TEvVPut(
                TLogoBlobID(1, 1, 1, 0, 16, 0, 1), TRope(TString(16, 'x')), disk, false, nullptr,
                TInstant::Max(), NKikimrBlobStorage::TabletLog, false)), edge.NodeId());
            const TAutoPtr<TEventHandle<TEvBlobStorage::TEvVPutResult>> result =
                env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::ERROR);
        }
    }

    Y_UNIT_TEST(Mirror3dcControllerFailsOverDuringPending) {
        using G = NKikimrBlobStorage::TGroupState;
        using DC = NKikimrBlobStorage::TDataCenterState;
        using TEv = TEvBlobStorage;
        TFeatureFlags flags;
        flags.SetEnableVDiskGroupConfigPersistence(true);
        TEnvironmentSetup env({.NodeCount = 9, .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .FeatureFlags = flags});
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();
        const auto initial = env.GetGroupInfo(groupId);
        std::map<ui32, ui32> realms;
        for (const auto& disk : initial->GetVDisks()) {
            realms.emplace(initial->GetActorId(disk.OrderNumber).NodeId(), disk.VDiskIdShort.FailRealm);
        }
        const ui32 lagging = env.Settings.ControllerNodeId;
        const ui32 survivor = realms.at(lagging);
        const ui32 failing = (survivor + 1) % 3;
        const auto config = env.FetchBaseConfig();
        auto exclude = [&](bool second) {
            NKikimrBlobStorage::TConfigRequest request;
            auto* policy = request.AddCommand()->MutableDefineDataCenterStates();
            for (const auto& group : config.GetGroup()) {
                if (group.GetGroupId() == groupId) {
                    for (ui32 realm = 0; realm < 3; ++realm) {
                        if (realm != survivor && (second || realm != failing)) {
                            auto* dc = policy->AddDataCenter();
                            dc->SetName(group.GetFailRealms(realm).GetDataCenter());
                            dc->SetState(DC::EXCLUDED);
                        }
                    }
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(policy->DataCenterSize(), second ? 2 : 1);
            const auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        };
        exclude(false);
        env.Sim(TDuration::Minutes(2));
        const auto inv1 = env.GetGroupInfo(groupId);
        UNIT_ASSERT_VALUES_EQUAL(ui32(inv1->GetMirror3dcState().State), ui32(G::DC_FAILURE_INV1));

        // Prevent promotion to INV2 before the failure: two survivors plus a
        // fully synchronized second realm would already suffice. Keep one
        // survivor behind the boundary until the new policy is in effect.
        const ui32 pending = inv1->GroupGeneration + 1;
        bool hold = true;
        std::set<ui32> confirmed;
        std::optional<ui32> soloPending;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            if (hold && event->GetTypeRewrite() == TEv::EvVSyncResult
                    && (dst == lagging || realms.at(dst) == failing)) {
                auto& reply = event->Get<TEv::TEvVSyncResult>()->Record;
                if (reply.GetVDiskID().GetGroupGeneration() == pending) {
                    reply.SetGenerationStartLsn(Max<ui64>());
                }
            } else if (event->GetTypeRewrite() == TEv::EvVStatusResult) {
                const auto& reply = event->Get<TEv::TEvVStatusResult>()->Record;
                const auto& disk = reply.GetVDiskID();
                if (disk.GetGroupGeneration() == pending && disk.GetRing() == survivor
                        && reply.GetStatus() == NKikimrProto::OK && reply.GetDurabilityReplicated()) {
                    confirmed.insert(disk.GetDomain());
                }
            } else if (event->GetTypeRewrite() == TEv::EvControllerNodeServiceSetUpdate) {
                const auto& update = event->Get<TEv::TEvControllerNodeServiceSetUpdate>()->Record;
                for (const auto& group : update.GetServiceSet().GetGroups()) {
                    if (group.GetGroupID() == groupId && group.GetMirror3dcState() == G::DC_SOLO_INV2_PENDING) {
                        UNIT_ASSERT(!hold);
                        UNIT_ASSERT_VALUES_EQUAL(confirmed.size(), 3);
                        soloPending = group.GetGroupGeneration();
                    }
                }
            }
            return true;
        };

        NKikimrBlobStorage::TConfigRequest request;
        auto* pool = request.AddCommand()->MutableUpdateStoragePoolSettings();
        pool->SetBoxId(1);
        pool->SetStoragePoolId(1);
        pool->MutableSettings()->SetTargetInvariant(G::INVARIANT_2);
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        env.Sim(TDuration::Minutes(1));
        const auto before = env.GetGroupInfo(groupId);
        UNIT_ASSERT_VALUES_EQUAL(before->GroupGeneration, pending);
        UNIT_ASSERT_VALUES_EQUAL(ui32(before->GetMirror3dcState().State), ui32(G::DC_FAILURE_INV2_PENDING));
        for (const auto& [node, realm] : realms) {
            if (realm == failing) {
                env.StopNode(node);
            }
        }
        confirmed.clear();
        exclude(true);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(confirmed.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(env.GetGroupInfo(groupId)->GroupGeneration, pending);
        hold = false;
        env.Sim(TDuration::Minutes(2));
        UNIT_ASSERT(soloPending);
        UNIT_ASSERT_VALUES_EQUAL(*soloPending, pending + 1);
        const auto solo = env.GetGroupInfo(groupId);
        UNIT_ASSERT_VALUES_EQUAL(ui32(solo->GetMirror3dcState().State), ui32(G::DC_SOLO_INV2));
        UNIT_ASSERT_VALUES_EQUAL(ui32(solo->GetFailRealmState(survivor)), ui32(DC::INCLUDED));
        UNIT_ASSERT_VALUES_EQUAL(solo->GroupGeneration, pending + 2);
    }

    Y_UNIT_TEST(Mirror3dcControllerPromotesReplicatedRealms) {
        using TDataCenterState = NKikimrBlobStorage::TDataCenterState;
        TFeatureFlags flags;
        flags.SetEnableVDiskGroupConfigPersistence(true);
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .FeatureFlags = flags,
        });
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();
        NKikimrBlobStorage::TConfigRequest request;
        NKikimrBlobStorage::TDefineGroupState::TGroupDefinition* definition =
            request.AddCommand()->MutableDefineGroupState()->AddGroups();
        definition->SetGroupId(groupId);
        definition->SetGroupState(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1);
        request.SetIgnoreGroupFailModelChecks(true);
        definition->AddFailRealmStates(NKikimrBlobStorage::TDataCenterState::INCLUDED);
        definition->AddFailRealmStates(NKikimrBlobStorage::TDataCenterState::INCLUDED);
        definition->AddFailRealmStates(NKikimrBlobStorage::TDataCenterState::EXCLUDED);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        env.Sim(TDuration::Seconds(30));
        const TIntrusivePtr<TBlobStorageGroupInfo> initialInfo = env.GetGroupInfo(groupId);
        const TString data(4096, 'S');
        const TLogoBlobID blobId(1, 1, 1, 0, data.size(), 0);
        TBlobStorageGroupInfo::TOrderNums subgroup;
        initialInfo->GetTopology().PickSubgroup(blobId.Hash(), subgroup);
        // Seed one copy in each included realm; INV2_PENDING must restore D=2+2.
        for (ui32 part = 0; part < 3; ++part) {
            const TVDiskID disk = initialInfo->GetVDiskId(subgroup[part]);
            if (disk.FailRealm == 2) {
                continue;
            }
            const TActorId queue = env.CreateQueueActor(disk, NKikimrBlobStorage::PutTabletLog, 0);
            const TActorId edge = env.Runtime->AllocateEdgeActor(queue.NodeId());
            env.Runtime->Send(IEventHandle::New(queue, edge, new TEvBlobStorage::TEvVPut(
                TLogoBlobID(blobId, part + 1), TRope(data), disk, false, nullptr, TInstant::Max(),
                NKikimrBlobStorage::TabletLog, false)), edge.NodeId());
            const TAutoPtr<TEventHandle<TEvBlobStorage::TEvVPutResult>> result =
                env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
        }
        env.Sim(TDuration::Seconds(30));
        definition->SetGroupState(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2_PENDING);
        env.Runtime->FilterFunction = [](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvVSyncResult) {
                event->Get<TEvBlobStorage::TEvVSyncResult>()->Record.SetGenerationStartLsn(Max<ui64>());
            }
            return true;
        };
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        env.Sim(TDuration::Seconds(60));
        UNIT_ASSERT_VALUES_EQUAL(env.GetGroupInfo(groupId)->GroupGeneration, initialInfo->GroupGeneration + 1);
        env.Runtime->FilterFunction = {};
        env.Sim(TDuration::Seconds(60));
        const TIntrusivePtr<TBlobStorageGroupInfo> finalInfo = env.GetGroupInfo(groupId);
        // GetGroupInfo reconstructs topology from BaseConfig, which omits realm states.
        // Read the published service set to check the actual persisted states.
        const TActorId stateEdge = env.Runtime->AllocateEdgeActor(1);
        std::unique_ptr<TEvBlobStorage::TEvControllerGetGroup> stateRequest =
            std::make_unique<TEvBlobStorage::TEvControllerGetGroup>(0, groupId);
        env.Runtime->SendToPipe(env.TabletId, stateEdge, stateRequest.release(), Max<ui64>(),
            TTestActorSystem::GetPipeConfigWithRetries());
        const TAutoPtr<TEventHandle<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>> stateResponse =
            env.WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(stateEdge);
        UNIT_ASSERT_VALUES_EQUAL(stateResponse->Get()->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(stateResponse->Get()->Record.GetServiceSet().GroupsSize(), 1);
        const NKikimrBlobStorage::TGroupInfo& finalGroup = stateResponse->Get()->Record.GetServiceSet().GetGroups(0);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(finalGroup.GetMirror3dcState()), static_cast<ui32>(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2));
        UNIT_ASSERT_VALUES_EQUAL(ui32(finalGroup.GetRings(0).GetState()), ui32(TDataCenterState::INCLUDED));
        UNIT_ASSERT_VALUES_EQUAL(ui32(finalGroup.GetRings(1).GetState()), ui32(TDataCenterState::INCLUDED));
        UNIT_ASSERT_VALUES_EQUAL(ui32(finalGroup.GetRings(2).GetState()), ui32(TDataCenterState::EXCLUDED));
        UNIT_ASSERT(finalInfo->GroupGeneration >= initialInfo->GroupGeneration + 2);
        std::array<ui32, 3> copies{};
        for (ui32 index = 0; index < subgroup.size(); ++index) {
            const TVDiskID disk = finalInfo->GetVDiskId(subgroup[index]);
            if (disk.FailRealm == 2) {
                continue;
            }
            const TActorId queue = env.CreateQueueActor(disk, NKikimrBlobStorage::GetFastRead, 0);
            const TActorId edge = env.Runtime->AllocateEdgeActor(queue.NodeId());
            std::unique_ptr<TEvBlobStorage::TEvVGet> query = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(
                disk, TInstant::Max(), NKikimrBlobStorage::FastRead);
            query->AddExtremeQuery(TLogoBlobID(blobId, index % 3 + 1), 0, 0);
            env.Runtime->Send(IEventHandle::New(queue, edge, query.release()), edge.NodeId());
            const TAutoPtr<TEventHandle<TEvBlobStorage::TEvVGetResult>> result =
                env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
            for (const NKikimrBlobStorage::TQueryResult& blob : result->Get()->Record.GetResult()) {
                if (blob.GetStatus() == NKikimrProto::OK) {
                    UNIT_ASSERT_VALUES_EQUAL(result->Get()->GetBlobData(blob).ConvertToString(), data);
                    ++copies[disk.FailRealm];
                }
            }
        }
        UNIT_ASSERT(copies[0] >= 2 && copies[1] >= 2);
    }

    Y_UNIT_TEST_TWIN(Mirror3dcIntactRestartWithLegacyPeers, persist) {
        TFeatureFlags flags;
        flags.SetEnableVDiskGroupConfigPersistence(persist);
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .FeatureFlags = flags,
        });
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        auto info = env.GetGroupInfo(env.GetGroups().front());
        ui32 order = info->GetActorId(0).NodeId() == env.Settings.ControllerNodeId ? 1 : 0;
        auto service = info->GetActorId(order);
        auto node = service.NodeId();
        auto replicated = [&] {
            auto edge = env.Runtime->AllocateEdgeActor(node);
            env.Runtime->Send(new IEventHandle(service, edge, new TEvBlobStorage::TEvVStatus(info->GetVDiskId(order))), node);
            auto reply = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVStatusResult>(edge);
            auto& record = reply->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(record.HasDurabilityReplicated(), persist);
            return record.GetReplicated() && (!persist || record.GetDurabilityReplicated());
        };
        UNIT_ASSERT(replicated());
        // The first upgraded VDisk only receives replies from peers without the new field.
        ui32 legacyReplies = 0;
        ui32 finished = 0;
        ui32 osiris = 0;
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            if (dst == node) {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvVSyncResult) {
                    auto& record = event->Get<TEvBlobStorage::TEvVSyncResult>()->Record;
                    legacyReplies += record.HasGenerationStartLsn();
                    record.ClearGenerationStartLsn();
                } else if (event->GetTypeRewrite() == TEvBlobStorage::EvReplDone && !event->Cookie) {
                    ++finished;
                } else if (event->GetTypeRewrite() == TEvBlobStorage::EvOsirisDone) {
                    ++osiris;
                }
            }
            return true;
        };
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.StopNode(node);
        env.StartNode(node);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_GT(legacyReplies, 0u);
        UNIT_ASSERT_VALUES_EQUAL(osiris, persist ? 1u : 0u);
        UNIT_ASSERT_GT(finished, 0u);
        UNIT_ASSERT(replicated());
    }

    Y_UNIT_TEST(Mirror3dcRepeatsRecoveryOnDurabilityChange) {
        using TDataCenterState = NKikimrBlobStorage::TDataCenterState;
        TMirror3dcGroupState states;
        NKikimrBlobStorage::TGroupInfo originalGroup;
        ui32 revision = 0;
        ui32 osirisDone = 0;
        ui32 replDone = 0;
        ui32 osirisWrites = 0;
        bool withholdQuorum = false;
        ui32 snapshotRequests = 0;
        bool holdOsirisDone = false;
        bool holdReplDone = false;
        TFeatureFlags flags;
        flags.SetEnableVDiskGroupConfigPersistence(true);
        std::vector<std::unique_ptr<IEventHandle>> heldOsirisDone;
        std::vector<std::unique_ptr<IEventHandle>> heldReplDone;
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .FeatureFlags = flags,
        });
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvControllerNodeServiceSetUpdate: {
                    NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate& record =
                        event->Get<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>()->Record;
                    for (NKikimrBlobStorage::TGroupInfo& group : *record.MutableServiceSet()->MutableGroups()) {
                        if (!revision) {
                            originalGroup = group;
                        } else if (group.GetGroupID() == originalGroup.GetGroupID()) {
                            group.SetGroupGeneration(originalGroup.GetGroupGeneration() + revision);
                            for (ui32 realm = 0; realm < 3; ++realm) {
                                group.MutableRings(realm)->SetState(states.FailRealmStates[realm]);
                                group.SetMirror3dcState(states.State);
                            }
                        }
                    }
                    break;
                }
                case TEvBlobStorage::EvVSyncFull:
                    snapshotRequests += event->Get<TEvBlobStorage::TEvVSyncFull>()->Record
                        .GetSourceVDiskID().GetGroupGeneration() == originalGroup.GetGroupGeneration() + revision;
                    break;
                case TEvBlobStorage::EvVSyncResult: {
                    NKikimrBlobStorage::TEvVSyncResult& reply = event->Get<TEvBlobStorage::TEvVSyncResult>()->Record;
                    if (reply.GetStatus() == NKikimrProto::OK || reply.GetStatus() == NKikimrProto::ALREADY) {
                        UNIT_ASSERT(reply.HasGenerationStartLsn());
                    }
                    TVDiskID peer = VDiskIDFromVDiskID(reply.GetVDiskID());
                    if (withholdQuorum) {
                        // One legacy peer must not waive the LSN check for the other peers.
                        if (peer.FailRealm == 1 && peer.FailDomain == 0) {
                            reply.ClearGenerationStartLsn();
                        } else {
                            reply.SetGenerationStartLsn(Max<ui64>());
                        }
                    } else if (states.State == NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1) {
                        // All peers still run the old protocol during this transition.
                        reply.ClearGenerationStartLsn();
                    }
                    break;
                }
                case TEvBlobStorage::EvOsirisDone:
                    ++osirisDone;
                    if (holdOsirisDone) {
                        heldOsirisDone.push_back(std::move(event));
                        return false;
                    }
                    break;
                case TEvBlobStorage::EvReplDone:
                    replDone += !event->Cookie;
                    if (holdReplDone && !event->Cookie) {
                        heldReplDone.push_back(std::move(event));
                        return false;
                    }
                    break;
                case TEvBlobStorage::EvAnubisOsirisPut:
                    osirisWrites += event->Get<TEvAnubisOsirisPut>()->IsOsiris();
                    break;
            }
            return true;
        };
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(env.GetGroups().front());
        const auto applyStates = [&](ui32 step = 100) {
            revision += step;
            for (ui32 node = 1; node <= 9; ++node) {
                std::unique_ptr<TEvBlobStorage::TEvControllerNodeServiceSetUpdate> update =
                    std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(NKikimrProto::OK, node);
                *update->Record.MutableServiceSet()->AddGroups() = originalGroup;
                env.Runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(node), {}, update.release()), node);
            }
            env.Sim(TDuration::Seconds(30));
        };
        const std::function<void(bool)> checkReplicationFlags = [&](bool durabilityReplicated) {
            for (ui32 order = 0; order < info->GetTotalVDisksNum(); ++order) {
                TVDiskID disk = info->GetVDiskId(order);
                if (states.FailRealmStates[disk.FailRealm] == TDataCenterState::EXCLUDED) {
                    continue;
                }
                disk.GroupGeneration = originalGroup.GetGroupGeneration() + revision;
                const TActorId service = info->GetActorId(order);
                const TActorId edge = env.Runtime->AllocateEdgeActor(service.NodeId());
                env.Runtime->Send(IEventHandle::New(service, edge, new TEvBlobStorage::TEvVStatus(disk)), service.NodeId());
                const TAutoPtr<TEventHandle<TEvBlobStorage::TEvVStatusResult>> result =
                    env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVStatusResult>(edge);
                const NKikimrBlobStorage::TEvVStatusResult& record = result->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT(record.GetReplicated());
                UNIT_ASSERT(record.HasDurabilityReplicated());
                // In stable INV2, self and the single unblocked legacy peer in the
                // same realm already intersect every previous 2+2 write.
                const bool legacyPair = withholdQuorum && states.State == NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2
                    && disk.FailRealm == 1 && disk.FailDomain != 0;
                UNIT_ASSERT_VALUES_EQUAL_C(record.GetDurabilityReplicated(), durabilityReplicated || legacyPair, disk);
            }
        };
        // NORMAL -> DC_FAILURE changes the metadata quorum, but keeps D=1+1+1.
        // A pending sync must follow a newer generation, even if its layout is unchanged.
        osirisDone = replDone = 0;
        states = {NKikimrBlobStorage::TGroupState::DC_FAILURE,
            {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::LEAVING}};
        withholdQuorum = true;
        applyStates();
        checkReplicationFlags(false);
        applyStates();
        checkReplicationFlags(false);
        withholdQuorum = false;
        env.Sim(TDuration::Seconds(30));
        checkReplicationFlags(true);
        // applyStates skips 100 generations. Equal endpoint layouts cannot prove
        // that no intermediate generation changed the metadata quorum.
        snapshotRequests = 0;
        withholdQuorum = true;
        applyStates();
        UNIT_ASSERT_GT(snapshotRequests, 0u);
        checkReplicationFlags(false);
        withholdQuorum = false;
        env.Sim(TDuration::Seconds(30));
        checkReplicationFlags(true);
        UNIT_ASSERT_VALUES_EQUAL(osirisDone, 0);
        UNIT_ASSERT_VALUES_EQUAL(replDone, 0);
        states = {NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1,
            {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED}};
        applyStates();
        checkReplicationFlags(true);
        const TString data(4096, 'U');
        const TLogoBlobID blobId(1, 1, 1, 0, data.size(), 0);
        TBlobStorageGroupInfo::TOrderNums subgroup;
        info->GetTopology().PickSubgroup(blobId.Hash(), subgroup);
        // One copy in each normal realm satisfies D=1+1, but not the later D=2+2.
        for (ui32 part = 0; part < 3; ++part) {
            TVDiskID disk = info->GetVDiskId(subgroup[part]);
            if (disk.FailRealm == 2) {
                continue;
            }
            disk.GroupGeneration = originalGroup.GetGroupGeneration() + revision;
            const TActorId queue = env.CreateQueueActor(disk, NKikimrBlobStorage::PutTabletLog, 0);
            const TActorId edge = env.Runtime->AllocateEdgeActor(queue.NodeId());
            env.Runtime->Send(IEventHandle::New(queue, edge, new TEvBlobStorage::TEvVPut(
                TLogoBlobID(blobId, part + 1), TRope(data), disk, false, nullptr, TInstant::Max(),
                NKikimrBlobStorage::TabletLog, false)), edge.NodeId());
            const TAutoPtr<TEventHandle<TEvBlobStorage::TEvVPutResult>> result =
                env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
        }
        env.Sim(TDuration::Seconds(30));
        osirisDone = replDone = osirisWrites = 0;
        states.State = NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2_PENDING;
        withholdQuorum = true;
        applyStates();
        UNIT_ASSERT_VALUES_EQUAL(osirisDone, 0);
        UNIT_ASSERT_VALUES_EQUAL(osirisWrites, 0);
        UNIT_ASSERT_VALUES_EQUAL(replDone, 0);
        checkReplicationFlags(false);
        withholdQuorum = false;
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(osirisDone, 6);
        UNIT_ASSERT_VALUES_EQUAL(replDone, 6);
        UNIT_ASSERT_C(osirisWrites, "Raising D to 2+2 must resurrect additional copies");
        checkReplicationFlags(true);
        // A generation-only update must not start another pass.
        applyStates();
        UNIT_ASSERT_VALUES_EQUAL(osirisDone, 6);
        UNIT_ASSERT_VALUES_EQUAL(replDone, 6);
        // Only a known, adjacent transition permits a metadata quorum of two
        // in one realm. With a gap the same pair cannot establish inheritance.
        states.State = NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2;
        withholdQuorum = true;
        applyStates(1);
        checkReplicationFlags(false);
        withholdQuorum = false;
        env.Sim(TDuration::Seconds(30));
        checkReplicationFlags(true);
        UNIT_ASSERT_VALUES_EQUAL(osirisDone, 6);
        UNIT_ASSERT_VALUES_EQUAL(replDone, 6);
        std::array<ui32, 3> copies{};
        for (ui32 idx = 0; idx < subgroup.size(); ++idx) {
            TVDiskID disk = info->GetVDiskId(subgroup[idx]);
            if (disk.FailRealm == 2) {
                continue;
            }
            disk.GroupGeneration = originalGroup.GetGroupGeneration() + revision;
            const TActorId queue = env.CreateQueueActor(disk, NKikimrBlobStorage::GetFastRead, 0);
            const TActorId edge = env.Runtime->AllocateEdgeActor(queue.NodeId());
            std::unique_ptr<TEvBlobStorage::TEvVGet> query = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(
                disk, TInstant::Max(), NKikimrBlobStorage::FastRead);
            query->AddExtremeQuery(TLogoBlobID(blobId, idx % 3 + 1), 0, 0);
            env.Runtime->Send(IEventHandle::New(queue, edge, query.release()), edge.NodeId());
            const TAutoPtr<TEventHandle<TEvBlobStorage::TEvVGetResult>> result =
                env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
            for (const NKikimrBlobStorage::TQueryResult& blob : result->Get()->Record.GetResult()) {
                if (blob.GetStatus() == NKikimrProto::OK) {
                    UNIT_ASSERT_VALUES_EQUAL(result->Get()->GetBlobData(blob).ConvertToString(), data);
                    ++copies[disk.FailRealm];
                }
            }
        }
        UNIT_ASSERT_C(copies[0] >= 2 && copies[1] >= 2, "Replication must materialize D=2+2 after the group-state upgrades");
        // A downgrade also changes D (2+2 -> 1+1) and starts a new pass.
        osirisDone = replDone = 0;
        states.State = NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1;
        applyStates();
        UNIT_ASSERT_VALUES_EQUAL(osirisDone, 6);
        UNIT_ASSERT_VALUES_EQUAL(replDone, 6);
        // Queue a second D change while the first Osiris completion is still in flight.
        osirisDone = replDone = 0;
        holdOsirisDone = true;
        states.State = NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2_PENDING;
        applyStates();
        UNIT_ASSERT_VALUES_EQUAL(heldOsirisDone.size(), 6);
        UNIT_ASSERT_VALUES_EQUAL(replDone, 0);
        checkReplicationFlags(false);
        states.State = NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1;
        withholdQuorum = true;
        applyStates();
        checkReplicationFlags(false);
        holdOsirisDone = false;
        holdReplDone = true;
        for (std::unique_ptr<IEventHandle>& event : heldOsirisDone) {
            const ui32 node = event->Sender.NodeId();
            env.Runtime->Send(event.release(), node);
        }
        heldOsirisDone.clear();
        env.Sim(TDuration::Seconds(30));
        // Releasing the old completions does not authorize a snapshot for the new generation.
        UNIT_ASSERT_VALUES_EQUAL(osirisDone, 12);
        UNIT_ASSERT_VALUES_EQUAL(replDone, 0);
        withholdQuorum = false;
        env.Sim(TDuration::Seconds(30));
        // Held completions are observed by the filter twice, then the newer pass finishes.
        UNIT_ASSERT_VALUES_EQUAL(osirisDone, 18);
        UNIT_ASSERT_VALUES_EQUAL(replDone, 6);
        UNIT_ASSERT_VALUES_EQUAL(heldReplDone.size(), 6);
        checkReplicationFlags(false);
        holdReplDone = false;
        for (std::unique_ptr<IEventHandle>& event : heldReplDone) {
            const ui32 node = event->Sender.NodeId();
            env.Runtime->Send(event.release(), node);
        }
        heldReplDone.clear();
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(replDone, 12);
        checkReplicationFlags(true);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(Mirror3dcCircularRealmDisconnection) {
        DoMirror3dcRealmDisconnectionTest(EMirror3dcDisconnectionScenario::Circular);
    }

    Y_UNIT_TEST(Mirror3dcReturningRealmRetriesFullSync) {
        using TDataCenterState = NKikimrBlobStorage::TDataCenterState;
        TFeatureFlags flags;
        flags.SetEnableVDiskGroupConfigPersistence(true);
        TEnvironmentSetup env({.NodeCount = 9, .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .FeatureFlags = flags});
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();
        const auto info = env.GetGroupInfo(groupId);
        const ui32 peerNode = info->GetActorId(0).NodeId();
        const ui32 returningNode = info->GetActorId(6).NodeId();
        // Establish a valid checkpoint beyond DbBirthLsn and let the peers trim SyncLog.
        env.PutBlob(info->GetVDiskId(0), TLogoBlobID(1, 1, 1, 0, 16, 0, 1), TString(16, 'S'));
        env.Sim(TDuration::Seconds(30));

        NKikimrBlobStorage::TConfigRequest request;
        request.SetIgnoreGroupFailModelChecks(true);
        auto* definition = request.AddCommand()->MutableDefineGroupState()->AddGroups();
        definition->SetGroupId(groupId);
        definition->SetGroupState(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1);
        for (auto state : {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED}) {
            definition->AddFailRealmStates(state);
        }
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        env.Sim(TDuration::Seconds(5));

        bool failed = false;
        bool synced = false;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& event) {
            if (nodeId == returningNode && event->Sender.NodeId() == peerNode
                    && event->GetTypeRewrite() == TEvBlobStorage::EvVSyncFullResult) {
                NKikimrBlobStorage::TEvVSyncFullResult& record =
                    event->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
                if (!failed && record.GetStatus() == NKikimrProto::NODATA) {
                    record.SetStatus(NKikimrProto::NOTREADY);
                    failed = true;
                } else if (failed && record.GetStatus() == NKikimrProto::OK && record.GetFinished()) {
                    synced = true;
                }
            }
            return true;
        };
        definition->SetGroupState(NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1);
        definition->MutableFailRealmStates()->Set(2, TDataCenterState::RECOVERING);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT(failed);
        UNIT_ASSERT_C(synced, "Returning VDisk must complete full sync after an early failure");
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(Mirror3dcWaitsForConfigCommitBeforeReadiness) {
        DoMirror3dcRealmDisconnectionTest(EMirror3dcDisconnectionScenario::DelayedConfigCommit);
    }

    Y_UNIT_TEST(Mirror3dcRestartWithoutPersistenceUsesSyncLog) {
        DoMirror3dcRealmDisconnectionTest(EMirror3dcDisconnectionScenario::RestartWithoutPersistence);
    }

    Y_UNIT_TEST(Mirror3dcFailoverDuringPending) {
        DoMirror3dcRealmDisconnectionTest(EMirror3dcDisconnectionScenario::FailoverDuringPending);
    }

    Y_UNIT_TEST(Mirror3dcWaitsForOldRecordBeforeOsiris) {
        DoMirror3dcRealmDisconnectionTest(EMirror3dcDisconnectionScenario::DelayedGenerationBoundary);
    }

    Y_UNIT_TEST(Mirror3dcLegacyPeerCanProgressWithDataInFlight) {
        DoMirror3dcRealmDisconnectionTest(EMirror3dcDisconnectionScenario::LegacyGenerationBoundary);
    }

    Y_UNIT_TEST(Mirror3dcWaitsForOldRecordAfterRestart) {
        DoMirror3dcRealmDisconnectionTest(EMirror3dcDisconnectionScenario::RestartBeforeGenerationBoundary);
    }

    Y_UNIT_TEST(Mirror3dcReadsFromRestoredRealmAfterSourceDisconnection) {
        DoMirror3dcRealmDisconnectionTest(EMirror3dcDisconnectionScenario::SwitchToRestoredRealm);
    }

    Y_UNIT_TEST(PeerSpaceRecoversAfterFullSyncError) {
        TEnvironmentSetup env({.NodeCount = 9, .Erasure = TBlobStorageGroupType::ErasureMirror3dc});
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const auto info = env.GetGroupInfo(env.GetGroups().front());
        const ui32 peerNode = info->GetActorId(0).NodeId();
        const ui32 receiverNode = info->GetActorId(6).NodeId();
        bool failedSync = false;
        bool reportedRed = false;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& event) {
            if (nodeId == receiverNode && event->Sender.NodeId() == peerNode
                    && event->GetTypeRewrite() == TEvBlobStorage::EvVSyncResult) {
                NKikimrBlobStorage::TEvVSyncResult& record = event->Get<TEvBlobStorage::TEvVSyncResult>()->Record;
                if (!failedSync && record.GetStatus() == NKikimrProto::OK && !record.GetData().empty()) {
                    record.SetStatus(NKikimrProto::ERROR);
                    failedSync = true;
                } else if (failedSync && !reportedRed && record.GetStatus() == NKikimrProto::NODATA) {
                    // The peer reports RED, then recovers before replying to full sync.
                    record.SetStatusFlags(NKikimrBlobStorage::StatusIsValid | NKikimrBlobStorage::StatusDiskSpaceRed);
                    reportedRed = true;
                }
            }
            return true;
        };
        env.PutBlob(info->GetVDiskId(0), TLogoBlobID(1, 1, 1, 0, 16, 0, 1), TString(16, 'S'));
        const TInstant deadline = env.Runtime->GetClock() + TDuration::Seconds(10);
        env.Runtime->Sim([&] { return !failedSync && env.Runtime->GetClock() < deadline; });
        UNIT_ASSERT(failedSync);

        // Trim the record missed by the failed sync, forcing the next attempt into full sync.
        const TActorId edge = env.Runtime->AllocateEdgeActor(peerNode);
        env.Runtime->Send(IEventHandle::New(info->GetActorId(0), edge,
            new TEvBlobStorage::TEvVBaldSyncLog(info->GetVDiskId(0), false)), peerNode);
        env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVBaldSyncLogResult>(edge);
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT(reportedRed);
        // A GREEN reply must clear the cached RED and allow USER writes.
        env.PutBlob(info->GetVDiskId(6), TLogoBlobID(1, 1, 2, 0, 16, 0, 3), TString(16, 'S'));
        env.Runtime->FilterFunction = {};
    }

    void CheckMirror3dcRetriesOsirisAfterPeerRed(bool wipe) {
        TFeatureFlags flags;
        flags.SetEnableVDiskGroupConfigPersistence(true);
        TEnvironmentSetup env({.NodeCount = 9, .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .FeatureFlags = flags});
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(env.GetGroups().front());
        TString data = "Osiris retry";
        TLogoBlobID blobId(1, 1, 1, 0, data.size(), 0);
        TBlobStorageGroupInfo::TOrderNums subgroup;
        info->GetTopology().PickSubgroup(blobId.Hash(), subgroup);
        // The write quorum is 2+2. The third realm's primary needs an Osiris write during recovery.
        for (ui32 disk : {0u, 3u, 1u, 4u}) {
            env.PutBlob(info->GetVDiskId(subgroup[disk]), TLogoBlobID(blobId, disk % 3 + 1), data);
        }
        env.Sim(TDuration::Seconds(30));
        TActorId service = info->GetActorId(subgroup[2]);
        const auto [node, pdisk, slot] = DecomposeVDiskServiceId(service);
        ui32 redPeer = 0;
        bool red = true;
        ui32 refused = 0;
        ui32 accepted = 0;
        ui32 done = 0;
        Y_DEFER { env.Runtime->FilterFunction = {}; };
        env.Runtime->FilterFunction = [&](ui32 dst, std::unique_ptr<IEventHandle>& event) {
            if (dst != node) {
                return true;
            }
            if (wipe && red && event->GetTypeRewrite() == TEvBlobStorage::EvVSyncFullResult) {
                // During lost-data recovery the last FullSync page can be the last space report before Osiris.
                auto& reply = event->Get<TEvBlobStorage::TEvVSyncFullResult>()->Record;
                if (!redPeer && reply.GetStatus() == NKikimrProto::OK && reply.GetFinished()) {
                    redPeer = event->Sender.NodeId();
                }
                if (redPeer && event->Sender.NodeId() == redPeer) {
                    reply.SetStatusFlags(NKikimrBlobStorage::StatusIsValid | NKikimrBlobStorage::StatusDiskSpaceRed);
                }
            } else if (event->GetTypeRewrite() == TEvBlobStorage::EvVSyncResult && red) {
                NKikimrBlobStorage::TEvVSyncResult& reply = event->Get<TEvBlobStorage::TEvVSyncResult>()->Record;
                if (!wipe && !redPeer && (reply.GetStatus() == NKikimrProto::OK || reply.GetStatus() == NKikimrProto::ALREADY)) {
                    redPeer = event->Sender.NodeId();
                }
                if (redPeer && event->Sender.NodeId() == redPeer) {
                    reply.SetStatusFlags(NKikimrBlobStorage::StatusIsValid | NKikimrBlobStorage::StatusDiskSpaceRed);
                }
            } else if (event->GetTypeRewrite() == TEvBlobStorage::EvAnubisOsirisPutResult) {
                NKikimrProto::EReplyStatus status = event->Get<TEvAnubisOsirisPutResult>()->Status;
                refused += status == NKikimrProto::OUT_OF_SPACE;
                accepted += status == NKikimrProto::OK;
            } else if (event->GetTypeRewrite() == TEvBlobStorage::EvOsirisDone) {
                ++done;
            }
            return true;
        };
        if (wipe) {
            env.Wipe(node, pdisk, slot, info->GetVDiskId(subgroup[2]));
        } else {
            env.StopNode(node);
            env.StartNode(node);
        }
        std::function<bool()> replicated = [&] {
            TActorId edge = env.Runtime->AllocateEdgeActor(node);
            env.Runtime->Send(new IEventHandle(service, edge,
                new TEvBlobStorage::TEvVStatus(info->GetVDiskId(subgroup[2]))), node);
            TEvBlobStorage::TEvVStatusResult::TPtr reply = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVStatusResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrProto::OK);
            return reply->Get()->Record.GetDurabilityReplicated();
        };
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT(redPeer);
        UNIT_ASSERT_VALUES_EQUAL(refused, 1);
        UNIT_ASSERT_VALUES_EQUAL(accepted, 0);
        UNIT_ASSERT_VALUES_EQUAL(done, 0);
        if (!wipe) {
            UNIT_ASSERT(!replicated());
        }
        red = false;
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL_C(done, 1, "Osiris did not resume after the peer recovered");
        UNIT_ASSERT_VALUES_EQUAL(accepted, 1);
        UNIT_ASSERT(replicated());
    }

    Y_UNIT_TEST(Mirror3dcRetriesOsirisAfterPeerRed) {
        CheckMirror3dcRetriesOsirisAfterPeerRed(false);
    }

    Y_UNIT_TEST(Mirror3dcRetriesOsirisAfterPeerRedDuringLostDataRecovery) {
        CheckMirror3dcRetriesOsirisAfterPeerRed(true);
    }

    void CheckMirror3dcOsirisWithTwoPlusTwo(bool allowNormalOsiris22) {
        TFeatureFlags flags;
        if (allowNormalOsiris22) {
            flags.SetEnableMirror3DCNormalOsirisLayout111Or22(true);
        }
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 9,
            .VDiskReplPausedAtStart = true,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .FeatureFlags = flags,
        });
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(env.GetGroups().front());
        const TString data = "Osiris durability recovery";
        const TLogoBlobID blobId(1, 1, 1, 0, data.size(), 0);
        TBlobStorageGroupInfo::TOrderNums subgroup;
        info->GetTopology().PickSubgroup(blobId.Hash(), subgroup);

        // Only the 1+1+1 policy requires ingress in the third realm for this 2+2 layout.
        TSubgroupPartLayout initialLayout;
        for (const ui32 disk : {0u, 3u, 1u, 4u}) {
            const TVDiskID vdiskId = info->GetVDiskId(subgroup[disk]);
            const TActorId queue = env.CreateQueueActor(vdiskId, NKikimrBlobStorage::PutTabletLog, 0);
            const TActorId sender = env.Runtime->AllocateEdgeActor(queue.NodeId());
            env.Runtime->Send(IEventHandle::New(queue, sender, new TEvBlobStorage::TEvVPut(
                TLogoBlobID(blobId, disk % 3 + 1), TRope(data), vdiskId, false, nullptr,
                TInstant::Max(), NKikimrBlobStorage::TabletLog, false)), sender.NodeId());
            const TAutoPtr<TEventHandle<TEvBlobStorage::TEvVPutResult>> result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
            initialLayout.AddItem(disk, disk % 3, info->Type);
        }
        UNIT_ASSERT(TBlobStorageGroupInfo::CheckGeometryQuorumForSubgroup(
            initialLayout.GetInvolvedDisks(&info->GetTopology())));
        env.Sim(TDuration::Seconds(30));

        const TVDiskID recoveringDisk = info->GetVDiskId(subgroup[2]);
        const ui32 recoveringNode = info->GetActorId(subgroup[2]).NodeId();
        ui32 osirisWrites = 0;
        bool osirisDone = false;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& event) {
            if (nodeId == recoveringNode && event->GetTypeRewrite() == TEvBlobStorage::EvAnubisOsirisPut) {
                const TEvAnubisOsirisPut* put = event->Get<TEvAnubisOsirisPut>();
                if (put->IsOsiris()) {
                    UNIT_ASSERT_VALUES_EQUAL(put->LogoBlobId, TLogoBlobID(blobId, 3));
                    ++osirisWrites;
                }
            }
            if (nodeId == recoveringNode && event->GetTypeRewrite() == TEvBlobStorage::EvOsirisDone) {
                osirisDone = true;
            }
            return true;
        };
        NKikimrBlobStorage::TConfigRequest request;
        request.AddCommand()->MutableQueryBaseConfig();
        const NKikimrBlobStorage::TConfigResponse config = env.Invoke(request);
        UNIT_ASSERT(config.GetSuccess());
        bool wiped = false;
        for (const NKikimrBlobStorage::TBaseConfig::TVSlot& slot : config.GetStatus(0).GetBaseConfig().GetVSlot()) {
            const TVDiskID vdiskId(slot.GetGroupId(), slot.GetGroupGeneration(), slot.GetFailRealmIdx(),
                slot.GetFailDomainIdx(), slot.GetVDiskIdx());
            if (vdiskId == recoveringDisk) {
                const NKikimrBlobStorage::TVSlotId& location = slot.GetVSlotId();
                env.Wipe(location.GetNodeId(), location.GetPDiskId(), location.GetVSlotId(), vdiskId);
                wiped = true;
                break;
            }
        }
        UNIT_ASSERT(wiped);
        for (ui32 attempt = 0; attempt < 600 && !osirisDone; ++attempt) {
            env.Sim(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_C(osirisDone, "Lost-data recovery must complete its Osiris pass");
        UNIT_ASSERT_VALUES_EQUAL(osirisWrites, allowNormalOsiris22 ? 0u : 1u);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(Mirror3dcRestoresDurabilityBeyondWriteQuorum) {
        CheckMirror3dcOsirisWithTwoPlusTwo(false);
    }

    Y_UNIT_TEST(Mirror3dcAcceptsTwoPlusTwoInNormal) {
        CheckMirror3dcOsirisWithTwoPlusTwo(true);
    }

    Y_UNIT_TEST(mirror3dc) { DoTest(TBlobStorageGroupType::ErasureMirror3dc); }
    Y_UNIT_TEST(mirror3of4) { DoTest(TBlobStorageGroupType::ErasureMirror3of4); }
    Y_UNIT_TEST(block42) { DoTest(TBlobStorageGroupType::Erasure4Plus2Block); }

}
