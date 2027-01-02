#include "bridge_common.h"
#include "bridge_pile_ops.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/syncer/syncer.h>
#include <ydb/core/blobstorage/nodewarden/distconf.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>
#include <ydb/core/protos/tablet_counters.pb.h>
#include <ydb/library/testlib/helpers.h>

#include <util/system/type_name.h>

#include <algorithm>
#include <map>
#include <numeric>
#include <set>

using NBridgeTest::GetBridgedLocation;

namespace {

::NMonitoring::TDynamicCounterPtr GetSyncNodeCounters(TEnvironmentSetup& env, ui32 nodeId) {
    return GetServiceCounters(env.Runtime->GetNode(nodeId)->AppData->Counters, "bridge|nodewarden");
}

i64 ReadWorkerGauge(const ::NMonitoring::TDynamicCounterPtr& counters, const TString& mode, const TString& name) {
    const auto group = counters->FindSubgroup("mode", mode);
    UNIT_ASSERT_C(group, mode);
    const auto gauge = group->FindCounter(name);
    UNIT_ASSERT_C(gauge, mode << "/" << name);
    return gauge->Val();
}

// a counter of the syncers copying data, for one side of the scan or for the whole stage
ui64 ReadDataStageCounter(TEnvironmentSetup& env, ui32 nodeId, const TString& name, const TString& side = {}) {
    auto counters = GetSyncNodeCounters(env, nodeId)->FindSubgroup("mode", "sync");
    UNIT_ASSERT(counters);
    counters = counters->FindSubgroup("stage", "WRITE_KEEP_BARRIER_DONOTKEEP_DATA");
    UNIT_ASSERT(counters);
    if (side) {
        counters = counters->FindSubgroup("side", side);
        UNIT_ASSERT_C(counters, side);
    }
    const auto counter = counters->FindCounter(name);
    UNIT_ASSERT_C(counter, name);
    return counter->Val();
}

enum class ECompletionRace {
    NewGeneration,
    ReplacedActor,
    ReregisterAfterCompletion,
};

void TestLateSyncerCompletion(ECompletionRace race) {
    TEnvironmentSetup env{{
        .NodeCount = 24,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        .LocationGenerator = GetBridgedLocation,
        .SelfManagementConfig = true,
        .NumPiles = 3,
        .AutomaticBootstrap = true,
    }};
    env.CreatePool();
    const ui32 groupId = env.GetGroups().front();
    auto& runtime = env.Runtime;
    const auto sender = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
    auto request = std::make_unique<TEvBlobStorage::TEvControllerGetGroup>();
    request->Record.AddGroupIDs(groupId);
    runtime->SendToPipe(env.TabletId, sender, request.release(), Max<ui64>(),
        TTestActorSystem::GetPipeConfigWithRetries());
    auto response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(sender, false,
        runtime->GetClock() + TDuration::Seconds(30));
    UNIT_ASSERT(response);
    auto serviceSet = response->Get()->Record.GetServiceSet();
    NKikimrBlobStorage::TGroupInfo *bridgeGroup = nullptr;
    for (auto& group : *serviceSet.MutableGroups()) {
        if (group.GetGroupID() == groupId) {
            bridgeGroup = &group;
        }
    }
    UNIT_ASSERT(bridgeGroup);
    const ui32 generation = bridgeGroup->GetGroupGeneration();
    const auto& piles = bridgeGroup->GetBridgeGroupState().GetPile();
    UNIT_ASSERT_VALUES_EQUAL(piles.size(), 3);
    const ui32 sourceGroupId = piles[0].GetGroupId();
    const ui32 targetGroupId = piles[1].GetGroupId();

    // The chosen NodeWarden need not host a source VDisk, and this test keeps BSC updates away from it. Supply the source
    // group explicitly.
    auto sourceRequest = std::make_unique<TEvBlobStorage::TEvControllerGetGroup>();
    sourceRequest->Record.AddGroupIDs(sourceGroupId);
    runtime->SendToPipe(env.TabletId, sender, sourceRequest.release(), Max<ui64>(),
        TTestActorSystem::GetPipeConfigWithRetries());
    auto sourceResponse = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(sender, false,
        runtime->GetClock() + TDuration::Seconds(30));
    UNIT_ASSERT(sourceResponse);
    bool sourceFound = false;
    for (const auto& group : sourceResponse->Get()->Record.GetServiceSet().GetGroups()) {
        if (group.GetGroupID() == sourceGroupId) {
            serviceSet.AddGroups()->CopyFrom(group);
            sourceFound = true;
        }
    }
    UNIT_ASSERT(sourceFound);

    std::vector<std::unique_ptr<IEventHandle>> completions;
    std::vector<NKikimrBlobStorage::TEvControllerUpdateSyncerState> reports;
    std::vector<NKikimrBlobStorage::TEvControllerUpdateSyncerState> registrations;
    const IEventHandle *replayEvent = nullptr;
    runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& event) {
        // This test supplies assignments and group configurations directly to
        // NodeWarden without changing BSC state. Background BSC updates must not
        // replace these assignments or restart an already completed syncer.
        if (nodeId == 1 && event->GetTypeRewrite() ==
                TEvBlobStorage::TEvControllerNodeServiceSetUpdate::EventType && event->Sender != sender) {
            return false;
        }
        if (event->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType &&
                event->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->BridgeProxyGroupId.GetRawId() == groupId) {
            if (event.get() == replayEvent) {
                replayEvent = nullptr;
            } else {
                completions.push_back(std::move(event));
                return false;
            }
        }
        if (event->GetTypeRewrite() == TEvBlobStorage::TEvControllerUpdateSyncerState::EventType) {
            const auto& record = event->Get<TEvBlobStorage::TEvControllerUpdateSyncerState>()->Record;
            for (const auto& syncer : record.GetSyncers()) {
                if (syncer.GetBridgeProxyGroupId() == groupId) {
                    reports.push_back(record);
                    // These assignments exercise NodeWarden directly, without advancing BSC state.
                    return false;
                }
            }
        }
        if (event->GetTypeRewrite() == TEvBlobStorage::TEvControllerRegisterNode::EventType) {
            const auto& record = event->Get<TEvBlobStorage::TEvControllerRegisterNode>()->Record;
            if (record.GetNodeID() == 1) {
                registrations.push_back(record.GetSyncerState());
            }
        }
        return true;
    };
    enum class EWorkers { None, Sync, SyncAndReconcile };
    auto assign = [&](ui32 nextGeneration, bool withConfig, EWorkers workers = EWorkers::Sync) {
        auto update = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>();
        auto& record = update->Record;
        if (withConfig) {
            record.MutableServiceSet()->CopyFrom(serviceSet);
        }
        record.SetUpdateSyncers(true);
        if (workers != EWorkers::None) {
            auto *syncer = record.AddSyncers();
            syncer->SetBridgeProxyGroupId(groupId);
            syncer->SetBridgeProxyGroupGeneration(nextGeneration);
            syncer->SetSourceGroupId(sourceGroupId);
            syncer->SetTargetGroupId(targetGroupId);
            if (workers == EWorkers::SyncAndReconcile) {
                auto *reconciler = record.AddSyncers();
                reconciler->CopyFrom(*syncer);
                reconciler->SetTargetGroupId(piles[2].GetGroupId());
                reconciler->SetReconcile(true);
            }
        }
        runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(1), sender, update.release()), 1);
        // A reply from this mailbox fences processing of the assignment above.
        runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(1), sender,
            new TEvNodeWardenQueryGroupInfo(groupId)), 1);
        UNIT_ASSERT(env.WaitForEdgeActorEvent<TEvNodeWardenGroupInfo>(sender, false,
            runtime->GetClock() + TDuration::Seconds(5)));
    };
    auto waitCompletion = [&] {
        const auto deadline = runtime->GetClock() + TDuration::Seconds(5);
        while (completions.empty() && runtime->GetClock() < deadline) {
            env.Sim(TDuration::MilliSeconds(1));
        }
        UNIT_ASSERT_C(!completions.empty(), "Syncer did not complete");
        auto event = std::move(completions.front());
        completions.erase(completions.begin());
        return event;
    };
    auto deliver = [&](std::unique_ptr<IEventHandle> event) {
        replayEvent = event.get();
        runtime->Send(event.release(), 1);
        env.Sim(TDuration::MilliSeconds(100));
        UNIT_ASSERT(!replayEvent);
    };

    const auto counters = GetSyncNodeCounters(env, 1);
    auto checkWorkers = [&](ui32 running, ui32 waiting, ui32 reconciling = 0) {
        UNIT_ASSERT_VALUES_EQUAL(ReadWorkerGauge(counters, "sync", "RunningSyncers"), running);
        UNIT_ASSERT_VALUES_EQUAL(ReadWorkerGauge(counters, "sync", "SyncersWaitingForConfig"), waiting);
        UNIT_ASSERT_VALUES_EQUAL(ReadWorkerGauge(counters, "sync", "SyncNodeActive"), running != 0);
        UNIT_ASSERT_VALUES_EQUAL(ReadWorkerGauge(counters, "reconcile", "RunningSyncers"), reconciling);
        UNIT_ASSERT_VALUES_EQUAL(ReadWorkerGauge(counters, "reconcile", "SyncNodeActive"), reconciling != 0);
        UNIT_ASSERT_VALUES_EQUAL(ReadWorkerGauge(counters, "any", "SyncNodeActive"), running || reconciling);
    };
    // A SYNCED target completes immediately; delay its notification to NodeWarden.
    assign(generation, true);
    auto oldCompletion = waitCompletion();
    checkWorkers(1, 0);
    if (race == ECompletionRace::ReregisterAfterCompletion) {
        deliver(std::move(oldCompletion));
        UNIT_ASSERT_VALUES_EQUAL(reports.size(), 1);
        UNIT_ASSERT(reports.front().GetSyncers(0).GetFinished());
        UNIT_ASSERT_VALUES_EQUAL(reports.front().GetSyncers(0).GetBridgeProxyGroupGeneration(), generation);
        assign(generation + 1, false);
        checkWorkers(0, 1);
        // Ignore background registrations captured before the reconnect being tested.
        registrations.clear();
        // Reconnect before the new group configuration arrives. Registration includes syncer state.
        runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(1), sender,
            NActors::NewEvent<TEvTabletPipe::TEvClientDestroyed>(env.TabletId, NActors::TActorId{}, NActors::TActorId{})), 1);
        const auto deadline = runtime->GetClock() + TDuration::Seconds(5);
        while (registrations.empty() && runtime->GetClock() < deadline) {
            env.Sim(TDuration::MilliSeconds(1));
        }
        UNIT_ASSERT_C(!registrations.empty(), "NodeWarden did not register after reconnect");
        bool found = false;
        for (const auto& syncer : registrations.front().GetSyncers()) {
            if (syncer.GetBridgeProxyGroupId() == groupId) {
                found = true;
                UNIT_ASSERT(syncer.GetFinished());
                UNIT_ASSERT_VALUES_EQUAL_C(syncer.GetBridgeProxyGroupGeneration(), generation,
                    "An old completion was reported for the pending generation");
            }
        }
        UNIT_ASSERT(found);
        runtime->FilterFunction = nullptr;
        return;
    }
    const bool changeGeneration = race == ECompletionRace::NewGeneration;
    const ui32 nextGeneration = generation + changeGeneration;
    if (changeGeneration) {
        // The assignment can arrive before the corresponding group configuration.
        assign(nextGeneration, false);
    } else {
        // Reassignment at the same generation still creates a different actor incarnation.
        assign(generation, false, EWorkers::None);
        assign(generation, false);
    }
    deliver(std::move(oldCompletion));
    checkWorkers(!changeGeneration, changeGeneration);
    for (const auto& report : reports) {
        for (const auto& syncer : report.GetSyncers()) {
            UNIT_ASSERT_C(!syncer.GetFinished(), "Obsolete actor completed a new assignment: " << report.DebugString());
        }
    }
    reports.clear();
    if (changeGeneration) {
        bridgeGroup->SetGroupGeneration(nextGeneration);
        assign(nextGeneration, true);
    }
    deliver(waitCompletion());
    UNIT_ASSERT_VALUES_EQUAL(reports.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(reports.front().SyncersSize(), 1);
    const auto& finished = reports.front().GetSyncers(0);
    UNIT_ASSERT(finished.GetFinished());
    UNIT_ASSERT_VALUES_EQUAL(finished.GetBridgeProxyGroupGeneration(), nextGeneration);
    checkWorkers(0, 0);
    if (race == ECompletionRace::ReplacedActor) {
        assign(nextGeneration, false, EWorkers::SyncAndReconcile);
        checkWorkers(1, 0, 1);
        assign(nextGeneration, false, EWorkers::None);
        checkWorkers(0, 0);
    }
    runtime->FilterFunction = nullptr;
}

enum class EDelayedCopy { Copy, Stop, SourceGone };

void TestSyncerQuotaDelay(EDelayedCopy outcome) {
    using namespace NBridgeTest;
    TEnvironmentSetup env{{
        .NodeCount = 16,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        .LocationGenerator = GetBridgedLocation,
        .SelfManagementConfig = true,
        .NumPiles = 2,
        .AutomaticBootstrap = true,
    }};
    const ui32 groupId = CreatePoolAndGetGroup(env);
    auto group = GetGroupInfo(env, groupId);
    auto *state = group.MutableBridgeGroupState();
    const auto source = env.GetGroupInfo(state->GetPile(0).GetGroupId());
    const auto target = env.GetGroupInfo(state->GetPile(1).GetGroupId());
    state->MutablePile(1)->SetStage(NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA);
    const auto info = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
    UNIT_ASSERT(info);
    const TString data = "quota-delayed copy";
    const TLogoBlobID id(100500, 1, 1, 0, data.size(), 0);
    auto put = QueryPileGroup<TEvBlobStorage::TEvPutResult>(env, source->GroupID.GetRawId(), 1,
        NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
    UNIT_ASSERT_VALUES_EQUAL(put->Status, NKikimrProto::OK);

    auto quoter = std::make_shared<TReplQuoter>(1000); // metadata has to take a small part of this
    const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
    env.Runtime->WrapInActorContext(edge, [&] {
        quoter->Take(TActivationContext::Monotonic(), 600'000); // reserve ten minutes before the syncer's read
    });
    TActorId syncer;
    bool targetChecked = false;
    ui32 sourceReads = 0;
    std::unique_ptr<IEventHandle> completion;
    const auto payload = GetSyncNodeCounters(env, 1)->GetSubgroup("mode", "sync")->GetCounter("SyncPayloadBytesWritten", true);
    const auto before = payload->Val();
    constexpr TDuration scanDelay = TDuration::Seconds(1); // of every request scanning the source
    const TActorId sourceProxy = MakeBlobStorageProxyID(source->GroupID.GetRawId());
    std::set<const void*> delayedScans; // on their way through the filter again, not to be delayed twice
    env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        if (ev->Sender == syncer && ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilate && ev->Recipient == sourceProxy) {
            const auto *msg = ev->Get<TEvBlobStorage::TEvAssimilate>();
            if (!delayedScans.erase(msg)) {
                delayedScans.insert(msg);
                env.Runtime->Schedule(scanDelay, ev.release(), nullptr, nodeId);
                return false;
            }
        }
        if (ev->Sender == syncer && ev->GetTypeRewrite() == TEvBlobStorage::EvGet) {
            if (ev->Get<TEvBlobStorage::TEvGet>()->IsIndexOnly) {
                targetChecked = true;
            } else {
                ++sourceReads;
            }
        }
        if (outcome == EDelayedCopy::SourceGone && ev->GetRecipientRewrite() == syncer &&
                ev->GetTypeRewrite() == TEvBlobStorage::EvGetResult) {
            auto& result = *ev->Get<TEvBlobStorage::TEvGetResult>();
            if (result.GroupId == source->GroupID.GetRawId()) {
                UNIT_ASSERT_VALUES_EQUAL(result.ResponseSz, 1);
                result.Responses[0].Status = NKikimrProto::NODATA;
                result.Responses[0].Buffer = TRope();
            }
        }
        if (ev->Sender == syncer && ev->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType) {
            UNIT_ASSERT(!completion);
            completion = std::move(ev);
            return false;
        }
        return true;
    };
    auto stats = std::make_shared<NGroupSyncer::TSyncerDataStats>();
    syncer = env.Runtime->Register(NGroupSyncer::CreateSyncerActor(info, source->GroupID, target->GroupID, stats, quoter), 1);
    WaitUntil(env, [&] { return targetChecked; }, "target index query before throttled read");
    env.Sim(TDuration::Minutes(6));
    UNIT_ASSERT(!completion);
    UNIT_ASSERT_VALUES_EQUAL_C(sourceReads, 0, "the read must wait for its quota");
    if (outcome == EDelayedCopy::Stop) {
        env.Runtime->Send(IEventHandle::New(syncer, edge, new TEvents::TEvPoison), 1);
        env.Sim(TDuration::Minutes(5));
        UNIT_ASSERT_VALUES_EQUAL_C(sourceReads, 0, "a stopped syncer must not dispatch its delayed request");
        UNIT_ASSERT(!completion);
    } else {
        WaitUntil(env, [&] { return bool(completion); }, "quota-delayed sync completion", TDuration::Seconds(1), 300);
        UNIT_ASSERT_VALUES_EQUAL(sourceReads, 1);
        UNIT_ASSERT(!completion->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->ErrorReason);
        UNIT_ASSERT_VALUES_EQUAL(stats->BytesCopied.load(), data.size());
        UNIT_ASSERT_VALUES_EQUAL(ReadFromPileGroup(env, target->GroupID.GetRawId(), 9, id, data),
            outcome == EDelayedCopy::Copy ? NKikimrProto::OK : NKikimrProto::NODATA);
    }
    UNIT_ASSERT_VALUES_EQUAL(payload->Val() - before, outcome == EDelayedCopy::Copy ? data.size() : 0);
    env.Runtime->FilterFunction = {};

    // the syncer has waited until the reserved quota was over, or until it was stopped, and this isn't counted as scan time
    const TDuration expected = TDuration::Minutes(outcome == EDelayedCopy::Stop ? 6 : 10);
    const TDuration quotaWait = TDuration::MicroSeconds(ReadDataStageCounter(env, 1, "SyncQuotaWaitMicrosec"));
    UNIT_ASSERT_C(expected * 0.9 <= quotaWait && quotaWait <= expected * 1.1, quotaWait);
    const ui64 sourcePages = ReadDataStageCounter(env, 1, "SyncScanPages", "source");
    UNIT_ASSERT_VALUES_EQUAL(sourcePages, outcome == EDelayedCopy::Stop ? 1 : 2); // the second one is empty
    UNIT_ASSERT_VALUES_EQUAL(ReadDataStageCounter(env, 1, "SyncScanMicrosec", "source"), sourcePages * scanDelay.MicroSeconds());
    UNIT_ASSERT_LT(ReadDataStageCounter(env, 1, "SyncScanMicrosec", "target"), scanDelay.MicroSeconds());
    UNIT_ASSERT_VALUES_EQUAL(ReadDataStageCounter(env, 1, "SyncScanItems", "source"), 1);
    UNIT_ASSERT_VALUES_EQUAL(ReadDataStageCounter(env, 1, "SyncScanItems", "target"), 0);
}

struct TSyncerRead {
    TInstant Time;
    ui32 NodeId;
};

// Disconnect the target piles, write blobs through the bridge proxy, bring the piles back and wait for them to get
// synchronized. Returns the reads of data from the source group of the first pile, ordered by time. The filter function
// set by the caller stays in effect.
std::vector<TSyncerRead> SyncBlobs(TEnvironmentSetup& env, ui32 groupId, const std::vector<ui32>& targetPiles,
        ui32 numBlobs, ui32 blobSize) {
    using namespace NBridgeTest;
    const ui32 sourceGroupId = GetGroupInfo(env, groupId).GetBridgeGroupState().GetPile(0).GetGroupId();
    for (ui32 pile : targetPiles) {
        SwitchBridgePileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
        WaitForPileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
    }
    env.Sim(TDuration::Seconds(10)); // let the bridge proxy learn the state

    const TString data(blobSize, 'x');
    const auto sender = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
    for (ui32 i = 0; i < numBlobs; ++i) {
        env.Runtime->WrapInActorContext(sender, [&] {
            SendToBSProxy(sender, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(TLogoBlobID(100500, 1, i + 1, 0, data.size(), 0),
                data, TInstant::Max()));
        });
        const auto put = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(sender, false);
        UNIT_ASSERT_VALUES_EQUAL(put->Get()->Status, NKikimrProto::OK);
    }

    std::vector<TSyncerRead> reads;
    const TActorId sourceProxyId = MakeBlobStorageProxyID(sourceGroupId);
    auto callerFilter = std::move(env.Runtime->FilterFunction);
    env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() == TEvBlobStorage::EvGet && ev->Recipient == sourceProxyId &&
                !ev->Get<TEvBlobStorage::TEvGet>()->IsIndexOnly) {
            reads.push_back({env.Runtime->GetClock(), nodeId});
        }
        return !callerFilter || callerFilter(nodeId, ev);
    };
    for (ui32 pile : targetPiles) {
        SwitchBridgePileState(env, pile, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
    }
    for (ui32 pile : targetPiles) {
        WaitForPileState(env, pile, NKikimrBridge::TClusterState::SYNCHRONIZED);
    }
    env.Runtime->FilterFunction = std::move(callerFilter);
    return reads;
}

// In bytes per second; with no limit all the reads may go at the same moment.
double GetReadRate(const std::vector<TSyncerRead>& reads, ui32 blobSize) {
    const TDuration span = reads.back().Time - reads.front().Time;
    return span ? (reads.size() - 1) * blobSize / span.SecondsFloat() : Max<double>();
}

// Checks that the node reads at the rate between the bounds, in bytes per second; both limits are applied before the sync.
void TestSyncRate(ui64 nodeLimit, ui64 totalRate, double minRate, double maxRate) {
    using namespace NBridgeTest;
    TEnvironmentSetup env{{
        .NodeCount = 16,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        .LocationGenerator = GetBridgedLocation,
        .SelfManagementConfig = true,
        .NumPiles = 2,
        .AutomaticBootstrap = true,
    }};
    const ui32 groupId = CreatePoolAndGetGroup(env);
    const auto replace = ReplaceMainConfig(env, [&](YAML::Node& config) {
        config["blob_storage_config"]["bridge_sync_rate_bytes_per_second"] = nodeLimit;
    });
    UNIT_ASSERT_EQUAL_C(replace.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK, replace.GetErrorReason());
    const auto limit = GetSyncNodeCounters(env, 1)->FindCounter("SyncRateLimitBytesPerSecond");
    UNIT_ASSERT(limit);
    WaitUntil(env, [&] { return limit->Val() == static_cast<i64>(nodeLimit); }, "updated node quota");
    SetBridgeSyncTotalRate(env, totalRate);

    constexpr ui32 numBlobs = 20;
    constexpr ui32 blobSize = 64_KB;
    const auto reads = SyncBlobs(env, groupId, {1}, numBlobs, blobSize);
    UNIT_ASSERT_GE(reads.size(), numBlobs);
    const double rate = GetReadRate(reads, blobSize);
    UNIT_ASSERT_C(minRate <= rate && rate <= maxRate, "rate# " << rate << " minRate# " << minRate << " maxRate# " << maxRate
        << " numReads# " << reads.size());
}

// Every node has a share got from a BSC that is gone, and registers at a BSC telling nothing about it. A BSC that keeps
// the share of the node doesn't know it yet, while any other one doesn't support shares at all.
void TestShareAfterRegistration(bool keepShare) {
    using namespace NBridgeTest;
    TEnvironmentSetup env{{
        .NodeCount = 16,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        .LocationGenerator = GetBridgedLocation,
        .SelfManagementConfig = true,
        .NumPiles = 2,
        .AutomaticBootstrap = true,
    }};
    const ui32 groupId = CreatePoolAndGetGroup(env);

    const TActorId sender = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
    std::set<ui32> registeredNodes;
    env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() == TEvBlobStorage::TEvControllerNodeServiceSetUpdate::EventType && ev->Sender != sender) {
            auto& record = ev->Get<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>()->Record;
            record.ClearBridgeSyncNodeRateBytesPerSecond();
            record.ClearKeepBridgeSyncNodeRate();
            if (record.GetComprehensive()) {
                registeredNodes.insert(nodeId);
                if (keepShare) {
                    record.SetKeepBridgeSyncNodeRate(true);
                }
            }
        }
        return true;
    };

    constexpr ui64 share = 100'000;
    const auto nodes = env.Runtime->GetNodes();
    for (ui32 nodeId : nodes) {
        auto update = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>();
        update->Record.SetBridgeSyncNodeRateBytesPerSecond(share);
        env.Runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(nodeId), sender, update.release()), nodeId);
        env.Runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(nodeId), sender,
            NActors::NewEvent<TEvTabletPipe::TEvClientDestroyed>(env.TabletId, NActors::TActorId{}, NActors::TActorId{})), nodeId);
    }
    WaitUntil(env, [&] { return registeredNodes.size() == nodes.size(); }, "registration of the nodes", TDuration::Seconds(1));

    constexpr ui32 numBlobs = 20;
    constexpr ui32 blobSize = 64_KB;
    const auto reads = SyncBlobs(env, groupId, {1}, numBlobs, blobSize);
    env.Runtime->FilterFunction = {};
    UNIT_ASSERT_GE(reads.size(), numBlobs);
    const double rate = GetReadRate(reads, blobSize);
    const double minRate = keepShare ? 0 : 10'000'000; // the default limit per node is 500 MB/s
    const double maxRate = keepShare ? share * 1.2 : Max<double>();
    UNIT_ASSERT_C(minRate <= rate && rate <= maxRate, "rate# " << rate << " numReads# " << reads.size());
}

// A cluster with syncers kept on their nodes by holding their completions, and with the rates sent by BSC recorded.
struct THeldSyncersEnv {
    static constexpr ui32 NumGroups = 8;
    static constexpr ui64 TotalRate = 160'000'000;

    TEnvironmentSetup Env{{
        .NodeCount = 16,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        .LocationGenerator = NBridgeTest::GetBridgedLocation,
        .SelfManagementConfig = true,
        .NumPiles = 2,
        .AutomaticBootstrap = true,
    }};
    std::map<ui32, ui64> Rates;
    std::map<ui32, ui32> NumNodeSyncers; // of all groups, as the last update from BSC says
    std::function<void(ui32, const NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate&)> OnUpdate;
    bool DropRates = false;
    bool HoldSyncers = false;
    std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> HeldSyncers;

    THeldSyncersEnv() {
        NBridgeTest::CreatePoolAndGetGroup(Env, NumGroups);
        Env.Runtime->FilterFunction = [this](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::TEvControllerNodeServiceSetUpdate::EventType) {
                const auto& record = ev->Get<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>()->Record;
                if (DropRates && !record.GetUpdateSyncers() && record.HasBridgeSyncNodeRateBytesPerSecond()) {
                    return false;
                }
                if (OnUpdate) {
                    OnUpdate(nodeId, record);
                }
                if (record.HasBridgeSyncNodeRateBytesPerSecond()) {
                    Rates[nodeId] = record.GetBridgeSyncNodeRateBytesPerSecond();
                }
                if (record.GetUpdateSyncers()) {
                    NumNodeSyncers[nodeId] = record.SyncersSize();
                }
            }
            if (HoldSyncers && ev->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType) {
                HeldSyncers.emplace_back(nodeId, std::move(ev));
                return false;
            }
            return true;
        };
        NBridgeTest::SetBridgeSyncTotalRate(Env, TotalRate);
        Env.Sim(TDuration::Seconds(5));
        NBridgeTest::SwitchBridgePileState(Env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        NBridgeTest::WaitForPileState(Env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        HoldSyncers = true;
        NBridgeTest::SwitchBridgePileState(Env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        NBridgeTest::WaitUntil(Env, [&] { return HeldSyncers.size() >= NumGroups; }, "syncers of all groups");
        Env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT_GT(GetNumHostingNodes(), 1);
        CheckRates(TotalRate);
    }

    ~THeldSyncersEnv() {
        Env.Runtime->FilterFunction = {};
    }

    // Lets the held completions go; the filter applies to them again, so it stops holding them first.
    void ReleaseHeldSyncers() {
        HoldSyncers = false;
        for (auto& [nodeId, ev] : HeldSyncers) {
            Env.Runtime->Send(ev.release(), nodeId);
        }
        HeldSyncers.clear();
    }

    ui64 GetNumHostingNodes() const {
        ui64 res = 0;
        for (const auto& [nodeId, numSyncers] : NumNodeSyncers) {
            res += numSyncers != 0;
        }
        return res;
    }

    void CheckRates(ui64 total) {
        UNIT_ASSERT(GetNumHostingNodes());
        const ui64 share = total / GetNumHostingNodes();
        for (const auto& [nodeId, numSyncers] : NumNodeSyncers) {
            UNIT_ASSERT_VALUES_EQUAL_C(Rates[nodeId], numSyncers ? share : 0, "nodeId# " << nodeId);
        }
    }
};

} // namespace

Y_UNIT_TEST_SUITE(BridgeSyncerQuota) {
    Y_UNIT_TEST(QuotaDelayedRequestCompletes) {
        TestSyncerQuotaDelay(EDelayedCopy::Copy);
    }

    Y_UNIT_TEST(StoppingSyncerCancelsQuotaDelayedRequest) {
        TestSyncerQuotaDelay(EDelayedCopy::Stop);
    }

    Y_UNIT_TEST(DisappearedSourceAdvancesProgressWithoutWritingPayload) {
        TestSyncerQuotaDelay(EDelayedCopy::SourceGone);
    }

    // Reads are charged by the size of the blob when they are sent, so the ones still waiting for an in-flight slot get
    // the rate that is current by then.
    Y_UNIT_TEST(QuotaTakenWhenReadIsSent) {
        using namespace NBridgeTest;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        auto group = GetGroupInfo(env, groupId);
        auto *state = group.MutableBridgeGroupState();
        const auto source = env.GetGroupInfo(state->GetPile(0).GetGroupId());
        const auto target = env.GetGroupInfo(state->GetPile(1).GetGroupId());
        state->MutablePile(1)->SetStage(NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA);
        const auto info = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
        UNIT_ASSERT(info);

        constexpr ui32 numBlobs = 20;
        const TString data(64_KB, 'x');
        for (ui32 i = 0; i < numBlobs; ++i) {
            const TLogoBlobID id(100500, 1, i + 1, 0, data.size(), 0);
            auto put = QueryPileGroup<TEvBlobStorage::TEvPutResult>(env, source->GroupID.GetRawId(), 1,
                NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
            UNIT_ASSERT_VALUES_EQUAL(put->Status, NKikimrProto::OK);
        }

        auto quoter = std::make_shared<TReplQuoter>(data.size() / 10); // ten seconds per blob, metadata takes a small part of this
        TActorId syncer;
        std::vector<TInstant> reads;
        std::unique_ptr<IEventHandle> completion;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Sender == syncer && ev->GetTypeRewrite() == TEvBlobStorage::EvGet &&
                    !ev->Get<TEvBlobStorage::TEvGet>()->IsIndexOnly) {
                reads.push_back(env.Runtime->GetClock());
            }
            if (ev->Sender == syncer && ev->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType) {
                completion = std::move(ev);
                return false;
            }
            return true;
        };
        syncer = env.Runtime->Register(NGroupSyncer::CreateSyncerActor(info, source->GroupID, target->GroupID,
            std::make_shared<NGroupSyncer::TSyncerDataStats>(), quoter), 1);

        // the first read goes at once and the second one waits for the time it has been charged; others hold no quota yet
        WaitUntil(env, [&] { return !reads.empty(); }, "first read", TDuration::Seconds(1), 60);
        quoter->UpdateBytesPerSecond(1'000'000);
        WaitUntil(env, [&] { return bool(completion); }, "sync completion", TDuration::Seconds(1), 300);
        env.Runtime->FilterFunction = {};

        UNIT_ASSERT(!completion->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->ErrorReason);
        UNIT_ASSERT_VALUES_EQUAL(reads.size(), numBlobs);
        const TDuration gap = reads[1] - reads[0];
        UNIT_ASSERT_C(TDuration::Seconds(9) <= gap && gap <= TDuration::Seconds(11), gap);
        // the time of two reads at the old rate, and the others take about 1 s at the new one; when charged for all the
        // reads having in-flight slots it would be 150 s
        const TDuration span = reads.back() - reads.front();
        UNIT_ASSERT_C(span <= TDuration::Seconds(25), span);
    }

    // The quota can't be returned, so what a stopped syncer has taken delays the next one. The syncer gets restarted whenever
    // another part of its group changes the stage.
    Y_UNIT_TEST(StoppedSyncerLeavesLittleQuotaTaken) {
        using namespace NBridgeTest;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        auto group = GetGroupInfo(env, groupId);
        auto *state = group.MutableBridgeGroupState();
        const auto source = env.GetGroupInfo(state->GetPile(0).GetGroupId());
        const auto target = env.GetGroupInfo(state->GetPile(1).GetGroupId());
        state->MutablePile(1)->SetStage(NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA);
        const auto info = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
        UNIT_ASSERT(info);

        constexpr ui32 numBlobs = 20;
        const TString data(64_KB, 'x');
        for (ui32 i = 0; i < numBlobs; ++i) {
            const TLogoBlobID id(100500, 1, i + 1, 0, data.size(), 0);
            auto put = QueryPileGroup<TEvBlobStorage::TEvPutResult>(env, source->GroupID.GetRawId(), 1,
                NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
            UNIT_ASSERT_VALUES_EQUAL(put->Status, NKikimrProto::OK);
        }

        auto quoter = std::make_shared<TReplQuoter>(data.size() / 10); // ten seconds per blob
        TActorId syncer;
        ui32 numReads = 0;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            numReads += ev->Sender == syncer && ev->GetTypeRewrite() == TEvBlobStorage::EvGet &&
                !ev->Get<TEvBlobStorage::TEvGet>()->IsIndexOnly;
            return true;
        };
        syncer = env.Runtime->Register(NGroupSyncer::CreateSyncerActor(info, source->GroupID, target->GroupID,
            std::make_shared<NGroupSyncer::TSyncerDataStats>(), quoter), 1);
        WaitUntil(env, [&] { return numReads != 0; }, "first read", TDuration::Seconds(1), 60);
        const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        env.Runtime->Send(IEventHandle::New(syncer, edge, new TEvents::TEvPoison), 1);
        env.Sim(TDuration::Seconds(1));
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(numReads, 1);

        TDuration wait;
        env.Runtime->WrapInActorContext(edge, [&] {
            wait = quoter->Take(TActivationContext::Monotonic(), 0);
        });
        // the read sent and the one waiting for its time; when charged for all the reads having in-flight slots it would be
        // 150 s
        UNIT_ASSERT_C(wait <= TDuration::Seconds(25), wait);
    }

    // All the blobs are in the target already, so nothing but metadata comes from the source pile.
    Y_UNIT_TEST(MetadataIsCharged) {
        using namespace NBridgeTest;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        auto group = GetGroupInfo(env, groupId);
        auto *state = group.MutableBridgeGroupState();
        const auto source = env.GetGroupInfo(state->GetPile(0).GetGroupId());
        const auto target = env.GetGroupInfo(state->GetPile(1).GetGroupId());
        state->MutablePile(1)->SetStage(NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA);
        const auto info = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
        UNIT_ASSERT(info);

        constexpr ui32 numBlobs = 200;
        const TString data(100, 'x');
        for (const auto& [pile, nodeId] : {std::make_pair(source, 1u), std::make_pair(target, 9u)}) {
            for (ui32 i = 0; i < numBlobs; ++i) {
                const TLogoBlobID id(100500, 1, i + 1, 0, data.size(), 0);
                auto put = QueryPileGroup<TEvBlobStorage::TEvPutResult>(env, pile->GroupID.GetRawId(), nodeId,
                    NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
                UNIT_ASSERT_VALUES_EQUAL(put->Status, NKikimrProto::OK);
            }
        }

        constexpr ui64 rate = 100;
        auto quoter = std::make_shared<TReplQuoter>(rate);
        const TActorId sourceProxy = MakeBlobStorageProxyID(source->GroupID.GetRawId());
        TActorId syncer;
        std::vector<ui64> sourcePageBytes; // as the node of the source pile has sent them, for each request to the group
        TInstant lastSourceRequest;
        std::multiset<ui64> resultBytes;
        ui32 sourceReads = 0;
        std::unique_ptr<IEventHandle> completion;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            const ui32 type = ev->GetTypeRewrite();
            if (type == TEvBlobStorage::EvAssimilate && ev->Sender == syncer && ev->Recipient == sourceProxy) {
                sourcePageBytes.push_back(0);
                lastSourceRequest = env.Runtime->GetClock();
            } else if (type == TEvBlobStorage::EvInterpileAssimilateResult && nodeId == 1) {
                UNIT_ASSERT(!sourcePageBytes.empty());
                sourcePageBytes.back() += ev->Get<TEvInterpileAssimilateResult>()->Record.ByteSizeLong();
            } else if (type == TEvBlobStorage::EvAssimilateResult && ev->Recipient == syncer) {
                resultBytes.insert(ev->Get<TEvBlobStorage::TEvAssimilateResult>()->ReplyBytes);
            } else if (type == TEvBlobStorage::EvGet && ev->Sender == syncer && ev->Recipient == sourceProxy) {
                ++sourceReads;
            } else if (type == NStorage::TEvNodeWardenNotifySyncerFinished::EventType && ev->Sender == syncer) {
                completion = std::move(ev);
                return false;
            }
            return true;
        };
        syncer = env.Runtime->Register(NGroupSyncer::CreateSyncerActor(info, source->GroupID, target->GroupID,
            std::make_shared<NGroupSyncer::TSyncerDataStats>(), quoter), 1);
        WaitUntil(env, [&] { return bool(completion); }, "sync completion", TDuration::MilliSeconds(100), 3000);
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT(!completion->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->ErrorReason);
        UNIT_ASSERT_VALUES_EQUAL(sourceReads, 0);

        UNIT_ASSERT_GE(sourcePageBytes.size(), 2);
        ui64 charged = 0;
        for (size_t i = 0; i + 1 < sourcePageBytes.size(); ++i) {
            UNIT_ASSERT_C(resultBytes.contains(sourcePageBytes[i]), "page# " << i << " bytes# " << sourcePageBytes[i]);
            charged += sourcePageBytes[i];
        }
        UNIT_ASSERT_GT(charged, numBlobs);

        UNIT_ASSERT_VALUES_EQUAL(ReadDataStageCounter(env, 1, "SyncScanPages", "source"), sourcePageBytes.size());
        UNIT_ASSERT_VALUES_EQUAL(ReadDataStageCounter(env, 1, "SyncScanReplyBytes", "source"),
            std::accumulate(sourcePageBytes.begin(), sourcePageBytes.end(), ui64(0)));
        for (const char *side : {"source", "target"}) {
            UNIT_ASSERT_VALUES_EQUAL_C(ReadDataStageCounter(env, 1, "SyncScanItems", side), numBlobs, side);
        }

        // a request doesn't wait for its own charge, so what is left to wait is the charge minus the unused capacity and
        // the time passed since the last request
        const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        TDuration wait;
        env.Runtime->WrapInActorContext(edge, [&] {
            wait = quoter->Take(TActivationContext::Monotonic(), 0);
        });
        const TDuration chargedTime = TDuration::MicroSeconds(charged * 1'000'000 / rate);
        const TDuration passed = env.Runtime->GetClock() - lastSourceRequest + TReplQuoter::GetCapacity();
        UNIT_ASSERT_C(passed + TDuration::Seconds(1) < chargedTime, "the test has to check the wait before it is over"
            << " passed# " << passed << " chargedTime# " << chargedTime);
        const TDuration expected = chargedTime - passed;
        UNIT_ASSERT_C(expected * 0.9 <= wait && wait <= expected * 1.1, "wait# " << wait << " expected# " << expected
            << " charged# " << charged);
    }

    Y_UNIT_TEST(DataUsesBackgroundClasses) {
        using namespace NBridgeTest;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto state = GetGroupInfo(env, groupId).GetBridgeGroupState();
        const TActorId sourceProxy = MakeBlobStorageProxyID(state.GetPile(0).GetGroupId());
        const TActorId targetProxy = MakeBlobStorageProxyID(state.GetPile(1).GetGroupId());
        constexpr ui32 numBlobs = 5;
        ui32 numReads = 0;
        ui32 numPuts = 0;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvGet && ev->Recipient == sourceProxy) {
                const auto *msg = ev->Get<TEvBlobStorage::TEvGet>();
                numReads += !msg->IsIndexOnly && msg->GetHandleClass == NKikimrBlobStorage::AsyncRead;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvPut && ev->Recipient == targetProxy) {
                numPuts += ev->Get<TEvBlobStorage::TEvPut>()->HandleClass == NKikimrBlobStorage::AsyncBlob;
            }
            return true;
        };
        const auto reads = SyncBlobs(env, groupId, {1}, numBlobs, 1000);
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(reads.size(), numBlobs);
        UNIT_ASSERT_VALUES_EQUAL(numReads, numBlobs);
        UNIT_ASSERT_VALUES_EQUAL(numPuts, numBlobs);
    }

    // Every read that has finished issues a put, so before the first put only the reads in flight may have been sent.
    Y_UNIT_TEST(PutsGoAheadOfQueuedReads) {
        using namespace NBridgeTest;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto state = GetGroupInfo(env, groupId).GetBridgeGroupState();
        const TActorId sourceProxy = MakeBlobStorageProxyID(state.GetPile(0).GetGroupId());
        const TActorId targetProxy = MakeBlobStorageProxyID(state.GetPile(1).GetGroupId());
        constexpr ui32 maxQueriesInFlight = 16;
        ui32 numReads = 0;
        std::optional<ui32> readsBeforeFirstPut;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvGet && ev->Recipient == sourceProxy) {
                numReads += !ev->Get<TEvBlobStorage::TEvGet>()->IsIndexOnly;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvPut && ev->Recipient == targetProxy && !readsBeforeFirstPut) {
                readsBeforeFirstPut = numReads;
            }
            return true;
        };
        constexpr ui32 numBlobs = 40;
        SyncBlobs(env, groupId, {1}, numBlobs, 1000);
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(numReads, numBlobs);
        UNIT_ASSERT(readsBeforeFirstPut);
        UNIT_ASSERT_GT(*readsBeforeFirstPut, 0);
        UNIT_ASSERT_LE(*readsBeforeFirstPut, maxQueriesInFlight);
    }

    Y_UNIT_TEST(TotalRateSharedBetweenHostingNodes) {
        using namespace NBridgeTest;
        THeldSyncersEnv test;
        auto& env = test.Env;
        ui32 numRateOnlyUpdates = 0;
        test.OnUpdate = [&](ui32, const auto& record) {
            numRateOnlyUpdates += record.HasBridgeSyncNodeRateBytesPerSecond() && !record.GetUpdateSyncers();
        };
        auto setTotalRate = [&](ui64 total) {
            SetBridgeSyncTotalRate(env, total);
            env.Sim(TDuration::Seconds(5));
        };

        // nothing gets sent while the placement and the limit stay the same
        constexpr ui64 total = THeldSyncersEnv::TotalRate;
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(numRateOnlyUpdates, 0);

        setTotalRate(total / 2);
        UNIT_ASSERT_GT(numRateOnlyUpdates, 0);
        test.CheckRates(total / 2);
        for (const auto& [nodeId, numSyncers] : test.NumNodeSyncers) {
            if (numSyncers) {
                const auto limit = GetSyncNodeCounters(env, nodeId)->FindCounter("SyncRateLimitBytesPerSecond");
                UNIT_ASSERT(limit);
                UNIT_ASSERT_VALUES_EQUAL(limit->Val(), test.Rates.at(nodeId));
            }
        }

        setTotalRate(0);
        test.CheckRates(0);

        // the nodes that have stopped hosting syncers have no share left
        setTotalRate(total);
        test.CheckRates(total);
        test.ReleaseHeldSyncers();
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        env.Sim(TDuration::Seconds(5));
        for (const auto& [nodeId, rate] : test.Rates) {
            UNIT_ASSERT_VALUES_EQUAL_C(rate, 0, "nodeId# " << nodeId);
        }
    }

    Y_UNIT_TEST(TotalRateLimitsReads) {
        using namespace NBridgeTest;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);

        constexpr ui64 total = 1'000'000;
        SetBridgeSyncTotalRate(env, total);

        constexpr ui32 numBlobs = 20;
        constexpr ui32 blobSize = 64_KB;
        const auto reads = SyncBlobs(env, groupId, {1}, numBlobs, blobSize);

        // with the limit per node only, 500 MB/s by default, these reads take much less; the node may get a smaller share
        // than the whole limit, which may only make it longer
        UNIT_ASSERT_GE(reads.size(), numBlobs);
        const TDuration expected = TDuration::MicroSeconds(ui64(numBlobs - 1) * blobSize * 1'000'000 / total)
            - TReplQuoter::GetCapacity();
        const TDuration span = reads.back().Time - reads.front().Time;
        UNIT_ASSERT_C(expected <= span, "span# " << span << " expected# " << expected);
    }

    // Target piles consist of different nodes, so each of them gets a share; both share the link leaving the source pile.
    Y_UNIT_TEST(TotalRateLimitsReadsForTwoTargetPiles) {
        using namespace NBridgeTest;
        TEnvironmentSetup env{{
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);

        constexpr ui64 total = 100'000;
        SetBridgeSyncTotalRate(env, total);

        constexpr ui32 numBlobs = 40;
        constexpr ui32 blobSize = 64_KB;
        const auto reads = SyncBlobs(env, groupId, {1, 2}, numBlobs, blobSize);

        std::map<ui32, std::vector<TInstant>> readsByPile;
        for (const auto& read : reads) {
            readsByPile[(read.NodeId - 1) / 8].push_back(read.Time);
        }
        UNIT_ASSERT_VALUES_EQUAL(readsByPile.size(), 2);
        const auto& first = readsByPile.at(1);
        const auto& second = readsByPile.at(2);
        UNIT_ASSERT_GE(first.size(), numBlobs);
        UNIT_ASSERT_GE(second.size(), numBlobs);

        // Only the time when both piles are reading tells anything about the division of the limit. A syncer gets restarted
        // when another part of its group changes the stage, so neither the number of reads nor the total time is exact.
        const TInstant overlapBegin = Max(first.front(), second.front());
        const TInstant overlapEnd = Min(first.back(), second.back());
        const TString times = TStringBuilder() << "first# " << first.front() << ".." << first.back()
            << " second# " << second.front() << ".." << second.back();
        UNIT_ASSERT_C(overlapBegin + TDuration::Seconds(10) <= overlapEnd, times);
        const size_t numReads = std::ranges::count_if(reads, [&](const auto& read) {
            return overlapBegin <= read.Time && read.Time <= overlapEnd;
        });
        const double rate = (numReads - 1) * blobSize / (overlapEnd - overlapBegin).SecondsFloat();
        UNIT_ASSERT_C(rate <= total * 1.25, "rate# " << rate << " numReads# " << numReads << " " << times);
    }

    Y_UNIT_TEST(RegisteringNodeGetsItsShare) {
        THeldSyncersEnv test;
        auto& env = test.Env;
        ui32 restarted = 0;
        for (const auto& [nodeId, numSyncers] : test.NumNodeSyncers) {
            if (numSyncers) {
                restarted = nodeId;
                break;
            }
        }
        UNIT_ASSERT(restarted);

        // the quoter of the started node knows nothing about the share, so it has to come with the node's first syncers
        std::optional<bool> rateWithFirstSyncers;
        test.OnUpdate = [&](ui32 nodeId, const auto& record) {
            if (nodeId == restarted && record.GetUpdateSyncers() && !rateWithFirstSyncers) {
                rateWithFirstSyncers = record.HasBridgeSyncNodeRateBytesPerSecond();
            }
        };
        env.RestartNode(restarted);
        NBridgeTest::WaitUntil(env, [&] { return rateWithFirstSyncers.has_value(); }, "registration of the node");
        UNIT_ASSERT(*rateWithFirstSyncers);
        env.Sim(TDuration::Seconds(30));
        test.CheckRates(THeldSyncersEnv::TotalRate);
    }

    Y_UNIT_TEST(TotalRateSurvivesControllerRestart) {
        THeldSyncersEnv test;
        auto& env = test.Env;
        const auto ratesBeforeRestart = std::exchange(test.Rates, {}); // the new instance has to send them again
        std::optional<ui32> nodeWithChangedRate;
        test.OnUpdate = [&](ui32 nodeId, const auto& record) {
            if (record.HasBridgeSyncNodeRateBytesPerSecond()) {
                const auto it = ratesBeforeRestart.find(nodeId);
                if (record.GetBridgeSyncNodeRateBytesPerSecond() != (it != ratesBeforeRestart.end() ? it->second : 0)) {
                    nodeWithChangedRate = nodeId;
                }
            }
        };

        env.RebootTablet(env.TabletId);

        const auto settings = NBridgeTest::ReadSettings(env);
        UNIT_ASSERT_VALUES_EQUAL(settings.BridgeSyncTotalRateBytesPerSecondSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.GetBridgeSyncTotalRateBytesPerSecond(0), THeldSyncersEnv::TotalRate);

        // the syncers stay where they were, so a different share would mean counting nodes that haven't reported them yet
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_C(!nodeWithChangedRate, "nodeId# " << *nodeWithChangedRate);
        test.CheckRates(THeldSyncersEnv::TotalRate);
    }

    // A finished syncer makes BSC update its node at once, while the other nodes may have not reported their syncers yet.
    Y_UNIT_TEST(NoShareWhileNodesReportSyncers) {
        constexpr TDuration reportingTime = TDuration::Seconds(10);
        THeldSyncersEnv test;
        auto& env = test.Env;
        std::optional<TInstant> startedAt; // when the first node has heard from the new instance
        bool rateSent = false;
        ui32 numRegistrations = 0;
        ui32 numRegistrationsKeepingShare = 0;
        test.OnUpdate = [&](ui32, const auto& record) {
            if (!startedAt) {
                startedAt = env.Runtime->GetClock();
            }
            rateSent |= record.HasBridgeSyncNodeRateBytesPerSecond();
            if (record.GetComprehensive()) {
                ++numRegistrations;
                numRegistrationsKeepingShare += record.GetKeepBridgeSyncNodeRate();
            }
        };
        env.RebootTablet(env.TabletId);
        NBridgeTest::WaitUntil(env, [&] { return startedAt.has_value(); }, "start of the new instance", TDuration::Seconds(1), 60);

        test.ReleaseHeldSyncers();
        env.Sim(TDuration::Seconds(2));
        UNIT_ASSERT_C(env.Runtime->GetClock() < *startedAt + reportingTime - TDuration::Seconds(1),
            "the test has to finish its check while BSC is waiting for the reports");
        UNIT_ASSERT(!rateSent);
        UNIT_ASSERT_GT(numRegistrations, 0);
        UNIT_ASSERT_VALUES_EQUAL(numRegistrationsKeepingShare, numRegistrations);
        NBridgeTest::WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
    }

    Y_UNIT_TEST(RegistrationDropsShareWithOldController) {
        TestShareAfterRegistration(false);
    }

    Y_UNIT_TEST(RegistrationKeepsShareWhileControllerIsStarting) {
        TestShareAfterRegistration(true);
    }

    // The share changes while the registration of a node is being committed. The reply must not bring the old one back, as
    // BSC wouldn't send the new one again.
    Y_UNIT_TEST(RegistrationReplyHasCurrentShare) {
        THeldSyncersEnv test;
        auto& env = test.Env;
        ui32 registering = 0;
        for (const auto& [nodeId, numSyncers] : test.NumNodeSyncers) {
            if (numSyncers) {
                registering = nodeId;
                break;
            }
        }
        UNIT_ASSERT(registering);
        const ui64 oldShare = test.Rates.at(registering);

        bool replied = false;
        test.OnUpdate = [&](ui32 nodeId, const auto& record) {
            replied |= nodeId == registering && record.GetComprehensive();
        };
        const TActorId sender = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId, __FILE__, __LINE__);
        std::optional<NKikimrBlobStorage::TConfigResponse> configResponse;
        bool holdCommits = false;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> heldCommits;
        auto fixtureFilter = env.Runtime->FilterFunction;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetRecipientRewrite() == sender) { // this edge actor can't wait for anything during the commit
                if (ev->GetTypeRewrite() == TEvBlobStorage::TEvControllerConfigResponse::EventType) {
                    configResponse = ev->Get<TEvBlobStorage::TEvControllerConfigResponse>()->Record.GetResponse();
                }
                return false;
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::TEvControllerRegisterNode::EventType &&
                    ev->Get<TEvBlobStorage::TEvControllerRegisterNode>()->Record.GetNodeID() == registering) {
                holdCommits = true;
            }
            if (holdCommits && ev->GetTypeRewrite() == TEvBlobStorage::EvPut &&
                    ev->Get<TEvBlobStorage::TEvPut>()->Id.TabletID() == env.TabletId) {
                heldCommits.emplace_back(nodeId, std::move(ev));
                return false;
            }
            return fixtureFilter(nodeId, ev);
        };

        env.Runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(registering), sender,
            NActors::NewEvent<TEvTabletPipe::TEvClientDestroyed>(env.TabletId, NActors::TActorId{}, NActors::TActorId{})), registering);
        NBridgeTest::WaitUntil(env, [&] { return !heldCommits.empty(); }, "commit of the registration", TDuration::MilliSeconds(100));
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(!replied);

        // the limit gets applied before its commit
        auto request = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
        request->Record.MutableRequest()->AddCommand()->MutableUpdateSettings()->AddBridgeSyncTotalRateBytesPerSecond(
            THeldSyncersEnv::TotalRate * 2);
        env.Runtime->SendToPipe(env.TabletId, sender, request.release(), 0, TTestActorSystem::GetPipeConfigWithRetries());
        NBridgeTest::WaitUntil(env, [&] { return test.Rates.at(registering) != oldShare; }, "update of the share", TDuration::Seconds(1));
        const ui64 newShare = test.Rates.at(registering);
        UNIT_ASSERT_GT(newShare, oldShare);
        UNIT_ASSERT(!replied);

        holdCommits = false;
        for (auto& [nodeId, ev] : heldCommits) {
            env.Runtime->Send(ev.release(), nodeId);
        }
        NBridgeTest::WaitUntil(env, [&] { return replied && configResponse; }, "replies to the registration and the command",
            TDuration::Seconds(1));
        UNIT_ASSERT_C(configResponse->GetSuccess(), configResponse->GetErrorDescription());
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(test.Rates.at(registering), newShare);
    }

    // A share of the previous BSC instance comes in the middle of a sync. The current instance has no reason to send the
    // share again, so the node would stay on the wrong one.
    Y_UNIT_TEST(LateShareFromPreviousController) {
        using namespace NBridgeTest;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const TActorId sourceProxy = MakeBlobStorageProxyID(GetGroupInfo(env, groupId).GetBridgeGroupState().GetPile(0).GetGroupId());
        const TActorId sender = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        constexpr ui64 share = 100'000;
        ui32 generation = 0;
        bool sent = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::TEvControllerNodeServiceSetUpdate::EventType) {
                generation = Max(generation, ev->Get<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>()->Record.GetControllerGeneration());
            } else if (!sent && ev->GetTypeRewrite() == TEvBlobStorage::EvGet && ev->Recipient == sourceProxy &&
                    !ev->Get<TEvBlobStorage::TEvGet>()->IsIndexOnly) {
                sent = true;
                UNIT_ASSERT(generation);
                for (ui32 nodeId : env.Runtime->GetNodes()) {
                    auto update = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>();
                    update->Record.SetControllerGeneration(generation - 1);
                    update->Record.SetBridgeSyncNodeRateBytesPerSecond(share);
                    env.Runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(nodeId), sender, update.release()), nodeId);
                }
            }
            return true;
        };

        constexpr ui32 numBlobs = 40;
        constexpr ui32 blobSize = 64_KB;
        const auto reads = SyncBlobs(env, groupId, {1}, numBlobs, blobSize);
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT(sent);
        UNIT_ASSERT_GE(reads.size(), numBlobs);
        const double rate = GetReadRate(reads, blobSize);
        UNIT_ASSERT_C(rate >= 10'000'000, "rate# " << rate << " numReads# " << reads.size()); // the default limit is 500 MB/s
    }

    // BSC restarts having persisted a new limit, but not having sent it to the nodes.
    Y_UNIT_TEST(ZeroTotalRateReachesNodesAfterControllerRestart) {
        THeldSyncersEnv test;
        auto& env = test.Env;
        test.DropRates = true;
        NBridgeTest::SetBridgeSyncTotalRate(env, 0);
        env.Sim(TDuration::Seconds(5));
        test.CheckRates(THeldSyncersEnv::TotalRate);

        test.DropRates = false;
        env.RebootTablet(env.TabletId);
        env.Sim(TDuration::Seconds(30));
        test.CheckRates(0);
    }

    Y_UNIT_TEST(NodeLimitLowerThanShare) {
        TestSyncRate(1'000'000, 100'000'000, 600'000, 1'200'000);
    }

    Y_UNIT_TEST(ShareLowerThanNodeLimit) {
        // the group may share the limit with the static one for a while
        TestSyncRate(100'000'000, 1'000'000, 300'000, 1'200'000);
    }

    Y_UNIT_TEST(ZeroNodeLimitMeansNoLimit) {
        TestSyncRate(0, 1'000'000, 300'000, 1'200'000);
    }

    Y_UNIT_TEST(ZeroTotalRateMeansNoLimit) {
        TestSyncRate(1'000'000, 0, 600'000, 1'200'000);
    }

    Y_UNIT_TEST(ZeroLimitsMeanNoLimit) {
        TestSyncRate(0, 0, 10'000'000, Max<double>());
    }
}

Y_UNIT_TEST_SUITE(BridgeSyncerPlacement) {
    // Each group has VDisks on all 8 nodes of the pile, so 8 syncers of dynamic groups and the one of the static group
    // fit 8 nodes with no more than 2 syncers on a node. Random placement would hardly ever do this.
    Y_UNIT_TEST(SyncersSpreadOverNodes) {
        THeldSyncersEnv test;
        size_t participating = 0;
        for (ui32 nodeId : test.Env.Runtime->GetNodes()) {
            const auto counters = GetSyncNodeCounters(test.Env, nodeId);
            const auto active = ReadWorkerGauge(counters, "any", "SyncNodeActive");
            const auto running = ReadWorkerGauge(counters, "sync", "RunningSyncers");
            UNIT_ASSERT_VALUES_EQUAL_C(running, test.NumNodeSyncers[nodeId], nodeId);
            UNIT_ASSERT_VALUES_EQUAL_C(active, running != 0, nodeId);
            participating += active;
        }
        UNIT_ASSERT_VALUES_EQUAL(participating, test.GetNumHostingNodes());
        std::map<ui32, ui32> numSyncers;
        for (const auto& [nodeId, syncers] : test.NumNodeSyncers) {
            if (syncers) {
                numSyncers.emplace(nodeId, syncers);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(numSyncers.size(), 8);
        for (const auto& [nodeId, syncers] : numSyncers) {
            UNIT_ASSERT_LE_C(syncers, 2, "nodeId# " << nodeId);
        }
    }
}

Y_UNIT_TEST_SUITE(BridgeSyncerLimit) {
    // Pile 1 gets back with the completions of the syncers of dynamic groups held.
    struct TLimitedSyncersEnv {
        static constexpr ui32 NumGroups = 8;

        TEnvironmentSetup Env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = NBridgeTest::GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        NBridgeTest::TSyncerTracker Tracker;

        // the number of syncers expected to run in the end is the limit, or all the groups if there is none
        explicit TLimitedSyncersEnv(std::optional<ui32> maxSyncers, ui32 verticalSlots = 0) {
            NBridgeTest::CreatePoolAndGetGroup(Env, NumGroups);
            Env.Runtime->FilterFunction = [this](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
                return Tracker.OnEvent(nodeId, ev);
            };
            if (maxSyncers) {
                NBridgeTest::SetBridgeSyncMaxSyncers(Env, *maxSyncers);
            }
            if (verticalSlots) {
                NBridgeTest::SetBridgeSyncVerticalSlots(Env, verticalSlots);
            }
            Env.Sim(TDuration::Seconds(5));
            NBridgeTest::SwitchBridgePileState(Env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
            NBridgeTest::WaitForPileState(Env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
            Tracker.Hold = true;
            NBridgeTest::SwitchBridgePileState(Env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
            const size_t expected = maxSyncers && *maxSyncers ? Min<size_t>(*maxSyncers, NumGroups) : NumGroups;
            NBridgeTest::WaitUntil(Env, [&] { return Tracker.GetNumRunning() >= expected; }, "syncers running");
            Env.Sim(TDuration::Seconds(5)); // the static group gets synced by now, so it takes no slots
            UNIT_ASSERT_VALUES_EQUAL(Tracker.GetNumRunning(), expected);
        }

        ~TLimitedSyncersEnv() {
            Env.Runtime->FilterFunction = {};
        }

        ui32 ReadLimit() {
            const auto settings = NBridgeTest::ReadSettings(Env);
            UNIT_ASSERT_VALUES_EQUAL(settings.BridgeSyncMaxSyncersSize(), 1);
            return settings.GetBridgeSyncMaxSyncers(0);
        }

        ui32 ReadVerticalSlots() {
            const auto settings = NBridgeTest::ReadSettings(Env);
            UNIT_ASSERT_VALUES_EQUAL(settings.BridgeSyncVerticalSlotsSize(), 1);
            return settings.GetBridgeSyncVerticalSlots(0);
        }

        std::set<ui32> GetRunning() const {
            std::set<ui32> res;
            for (const auto& [nodeId, targets] : Tracker.NodeSyncers) {
                res.insert(targets.begin(), targets.end());
            }
            return res;
        }

        // finishes the running syncer of the target, and returns the targets of the ones started after that
        std::vector<ui32> Finish(ui32 target, std::optional<TString> error = std::nullopt) {
            NBridgeTest::WaitUntil(Env, [&] { return Tracker.FindHeld(target); }, "syncer finished", TDuration::Seconds(1));
            if (error) {
                Tracker.FindHeld(target)->ErrorReason = error;
            }
            const size_t numStarted = Tracker.Started.size();
            Tracker.Release(Env, target);
            Env.Sim(TDuration::Seconds(5));
            std::vector<ui32> res;
            for (size_t i = numStarted; i < Tracker.Started.size(); ++i) {
                res.push_back(Tracker.Started[i].second);
            }
            return res;
        }

        void FinishSync(size_t maxRunning) {
            Tracker.RunUntil(Env, maxRunning, "pile synchronized", [&] {
                return NBridgeTest::GetPileState(Env, 1) == NKikimrBridge::TClusterState::SYNCHRONIZED;
            });
        }
    };

    Y_UNIT_TEST(RejoiningPileIsLimited) {
        TLimitedSyncersEnv test(2);
        test.Tracker.RunUntil(test.Env, 2, "pile synchronized", [&] {
            return NBridgeTest::GetPileState(test.Env, 1) == NKikimrBridge::TClusterState::SYNCHRONIZED;
        });
    }

    // A group that has finished a stage goes behind the waiting ones, so all of them soon get writes up to the last stage.
    Y_UNIT_TEST(GroupsTakeTurnsBetweenStages) {
        TLimitedSyncersEnv test(1);
        const ui32 numGroups = TLimitedSyncersEnv::NumGroups;
        test.Tracker.RunUntil(test.Env, 1, "syncers of all groups started", [&] { return test.Tracker.Started.size() >= numGroups; });
        std::set<ui32> targets;
        for (ui32 i = 0; i < numGroups; ++i) {
            targets.insert(test.Tracker.Started[i].second);
        }
        UNIT_ASSERT_VALUES_EQUAL(targets.size(), numGroups);
    }

    Y_UNIT_TEST(VerticalGroupGoesThroughAllStages) {
        constexpr ui32 numStages = 4;
        TLimitedSyncersEnv test(1, 1);
        test.FinishSync(1);
        const auto& started = test.Tracker.Started;
        UNIT_ASSERT_VALUES_EQUAL(started.size(), numStages * TLimitedSyncersEnv::NumGroups);
        std::set<ui32> targets;
        for (size_t i = 0; i < started.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(started[i].second, started[i - i % numStages].second);
            targets.insert(started[i].second);
        }
        UNIT_ASSERT_VALUES_EQUAL(targets.size(), TLimitedSyncersEnv::NumGroups);
    }

    Y_UNIT_TEST(OtherGroupsTakeTurnsBesideVerticalOne) {
        constexpr ui32 numGroups = TLimitedSyncersEnv::NumGroups;
        TLimitedSyncersEnv test(3, 1);
        auto& env = test.Env;
        auto& tracker = test.Tracker;
        const ui32 vertical = tracker.Started.front().second;
        for (ui32 i = 0; i < 3; ++i) {
            UNIT_ASSERT(test.Finish(vertical) == std::vector<ui32>{vertical});
        }

        // it copies data now, and the others get to this stage one after another
        std::vector<ui32> others;
        for (ui32 i = 0; i < 3 * (numGroups - 1); ++i) {
            const auto running = std::ranges::find_if(tracker.Held, [&](const auto& held) {
                return held.second->template Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->TargetGroupId.GetRawId() != vertical;
            });
            UNIT_ASSERT(running != tracker.Held.end());
            others.push_back(running->second->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->TargetGroupId.GetRawId());
            UNIT_ASSERT_VALUES_EQUAL(test.Finish(others.back()).size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(tracker.GetNumRunning(), 3);
            UNIT_ASSERT_VALUES_EQUAL(others[i], others[i % (numGroups - 1)]);
        }
        UNIT_ASSERT_VALUES_EQUAL(std::set<ui32>(others.begin(), others.end()).size(), numGroups - 1);
        for (ui32 groupId : env.GetGroups()) {
            UNIT_ASSERT_EQUAL(NBridgeTest::GetGroupInfo(env, groupId).GetBridgeGroupState().GetPile(1).GetStage(),
                NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA);
        }
        test.FinishSync(3);
    }

    // The waiting groups can't take the slot of the vertical one while its stage is being committed, unless the setting is
    // turned off meanwhile.
    Y_UNIT_TEST_TWIN(VerticalGroupKeepsSlotDuringCommit, turnedOff) {
        TLimitedSyncersEnv test(1, 1);
        auto& env = test.Env;
        auto& tracker = test.Tracker;
        const ui32 vertical = tracker.Started.front().second;
        NBridgeTest::TEventHold commits(env, [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvBlobStorage::EvPut &&
                ev.Get<TEvBlobStorage::TEvPut>()->Id.TabletID() == env.TabletId;
        });
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            return commits.Filter(nodeId, ev) && tracker.OnEvent(nodeId, ev);
        };
        UNIT_ASSERT(test.Finish(vertical).empty());
        UNIT_ASSERT(commits.HasHeld());
        UNIT_ASSERT_VALUES_EQUAL(tracker.GetNumRunning(), 0);

        const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        if (turnedOff) {
            auto request = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
            request->Record.MutableRequest()->AddCommand()->MutableUpdateSettings()->AddBridgeSyncVerticalSlots(0);
            env.Runtime->SendToPipe(env.TabletId, edge, request.release(), 0, TTestActorSystem::GetPipeConfigWithRetries());
            const auto response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerConfigResponse>(edge, false,
                env.Runtime->GetClock() + TDuration::Seconds(1));
            UNIT_ASSERT(!response); // it is being committed too
            UNIT_ASSERT_VALUES_EQUAL(tracker.GetNumRunning(), 1);
        }
        commits.Release();
        if (turnedOff) {
            const auto response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerConfigResponse>(edge, false);
            UNIT_ASSERT(response->Get()->Record.GetResponse().GetSuccess());
        }
        env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(tracker.Started.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(tracker.Started.back().second == vertical, !turnedOff);
        test.FinishSync(1);
    }

    // The slot kept has no syncer, so the ones running get the whole rate.
    Y_UNIT_TEST(KeptSlotTakesNoRate) {
        constexpr ui64 totalRate = 160'000'000;
        TLimitedSyncersEnv test(2, 1);
        auto& env = test.Env;
        auto& tracker = test.Tracker;
        std::map<ui32, ui64> rates;
        NBridgeTest::TEventHold commits(env, [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvBlobStorage::EvPut &&
                ev.Get<TEvBlobStorage::TEvPut>()->Id.TabletID() == env.TabletId;
        });
        bool committing = false;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerNodeServiceSetUpdate) {
                const auto& record = ev->Get<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>()->Record;
                if (record.HasBridgeSyncNodeRateBytesPerSecond()) {
                    rates[nodeId] = record.GetBridgeSyncNodeRateBytesPerSecond();
                }
            }
            return (!committing || commits.Filter(nodeId, ev)) && tracker.OnEvent(nodeId, ev);
        };
        auto checkRates = [&](size_t numRunning) {
            UNIT_ASSERT_VALUES_EQUAL(tracker.GetNumRunning(), numRunning);
            for (const auto& [nodeId, targets] : tracker.NodeSyncers) {
                if (!targets.empty()) {
                    UNIT_ASSERT_VALUES_EQUAL_C(rates[nodeId], totalRate / numRunning, "nodeId# " << nodeId);
                }
            }
        };
        NBridgeTest::SetBridgeSyncTotalRate(env, totalRate);
        env.Sim(TDuration::Seconds(5));
        checkRates(2);

        const ui32 vertical = tracker.Started.front().second;
        committing = true;
        UNIT_ASSERT(test.Finish(vertical).empty());
        UNIT_ASSERT(commits.HasHeld());
        checkRates(1);
        commits.Release();
        env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(tracker.Started.back().second, vertical);
        checkRates(2);
    }

    // There is nothing to keep the slot for after the last stage.
    Y_UNIT_TEST(SyncedVerticalGroupGivesSlotUpBeforeCommit) {
        TLimitedSyncersEnv test(1, 1);
        auto& env = test.Env;
        const ui32 vertical = test.Tracker.Started.front().second;
        for (ui32 i = 0; i < 3; ++i) {
            UNIT_ASSERT(test.Finish(vertical) == std::vector<ui32>{vertical});
        }
        NBridgeTest::TEventHold commits(env, [&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvBlobStorage::EvPut &&
                ev.Get<TEvBlobStorage::TEvPut>()->Id.TabletID() == env.TabletId;
        });
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            return commits.Filter(nodeId, ev) && test.Tracker.OnEvent(nodeId, ev);
        };
        const auto started = test.Finish(vertical);
        UNIT_ASSERT(commits.HasHeld());
        UNIT_ASSERT_VALUES_EQUAL(started.size(), 1);
        UNIT_ASSERT_VALUES_UNEQUAL(started.front(), vertical);
        commits.Release();
        test.FinishSync(1);
    }

    Y_UNIT_TEST(FailedVerticalGroupGivesSlotUp) {
        TLimitedSyncersEnv test(1, 1);
        const ui32 vertical = test.Tracker.Started.front().second;
        UNIT_ASSERT(test.Finish(vertical) == std::vector<ui32>{vertical});
        const auto started = test.Finish(vertical, "injected error");
        UNIT_ASSERT_VALUES_EQUAL(started.size(), 1);
        UNIT_ASSERT_VALUES_UNEQUAL(started.front(), vertical);
        UNIT_ASSERT(test.Finish(started.front()) == started); // it is the vertical one now
        test.FinishSync(1);
    }

    Y_UNIT_TEST(VerticalGroupOfLostNodeGivesSlotUp) {
        TLimitedSyncersEnv test(1, 1);
        auto& env = test.Env;
        auto& tracker = test.Tracker;
        const ui32 vertical = tracker.Started.front().second;
        UNIT_ASSERT(test.Finish(vertical) == std::vector<ui32>{vertical});
        const ui32 lostNode = tracker.Started.back().first;
        const size_t numStarted = tracker.Started.size();

        env.StopNode(lostNode);
        tracker.NodeSyncers.erase(lostNode); // BSC can't tell it to the node
        std::erase_if(tracker.Held, [&](const auto& held) { return held.first == lostNode; });
        NBridgeTest::WaitUntil(env, [&] { return tracker.Started.size() > numStarted; }, "syncer started instead of the lost one",
            TDuration::Seconds(1), 30);
        UNIT_ASSERT_VALUES_UNEQUAL(tracker.Started.back().second, vertical);
        test.FinishSync(1);
    }

    // The deleted group doesn't keep its slot.
    Y_UNIT_TEST(DeletedVerticalGroupGivesSlotUp) {
        TLimitedSyncersEnv test(1, 1);
        auto& env = test.Env;
        auto& tracker = test.Tracker;
        const ui32 vertical = tracker.Started.front().second;
        UNIT_ASSERT(test.Finish(vertical) == std::vector<ui32>{vertical});
        NBridgeTest::WaitUntil(env, [&] { return tracker.FindHeld(vertical); }, "syncer finished", TDuration::Seconds(1));

        const auto groups = env.GetGroups();
        const auto it = std::ranges::find_if(groups, [&](ui32 groupId) {
            return NBridgeTest::GetGroupInfo(env, groupId).GetBridgeGroupState().GetPile(1).GetGroupId() == vertical;
        });
        UNIT_ASSERT(it != groups.end());
        NKikimrBlobStorage::TConfigRequest request;
        request.AddCommand()->MutableDeleteSpecificGroups()->AddGroupIds(*it);
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        env.Sim(TDuration::Seconds(5));

        UNIT_ASSERT_VALUES_EQUAL(tracker.GetNumRunning(), 1);
        const ui32 next = tracker.Started.back().second;
        UNIT_ASSERT_VALUES_UNEQUAL(next, vertical);
        UNIT_ASSERT(test.Finish(next) == std::vector<ui32>{next});
        test.FinishSync(1);
    }

    // The syncer of the deleted group keeps its slot until BSC has committed the deletion and tells the node to stop it, even if
    // it finishes in the meantime. The deleted groups waiting for slots don't get them.
    Y_UNIT_TEST_TWIN(DeletedGroupKeepsSlotWhileCommitting, finishes) {
        constexpr ui32 limit = 2;
        TLimitedSyncersEnv test(limit);
        auto& env = test.Env;
        auto& tracker = test.Tracker;
        const auto running = test.GetRunning();
        const ui32 deleted = *running.begin();
        const ui32 other = *running.rbegin();
        NBridgeTest::WaitUntil(env, [&] { return tracker.FindHeld(deleted) && tracker.FindHeld(other); }, "syncers finished",
            TDuration::Seconds(1));

        // delete all the groups but the other running one and the last one in the queue, which is behind the deleted ones
        std::map<ui32, ui32> targets; // target -> group
        for (const ui32 groupId : env.GetGroups()) {
            targets.emplace(NBridgeTest::GetGroupInfo(env, groupId).GetBridgeGroupState().GetPile(1).GetGroupId(), groupId);
        }
        UNIT_ASSERT_VALUES_EQUAL(targets.size(), test.NumGroups);
        const ui32 last = targets.rbegin()->first;
        UNIT_ASSERT(!running.contains(last));
        NKikimrBlobStorage::TConfigRequest request;
        auto *cmd = request.AddCommand()->MutableDeleteSpecificGroups();
        for (const auto& [target, groupId] : targets) {
            if (target != other && target != last) {
                cmd->AddGroupIds(groupId);
            }
        }

        NBridgeTest::TFilterChain chain(env);
        chain.Add([&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) { return tracker.OnEvent(nodeId, ev); });
        std::optional<NKikimrBlobStorage::TConfigResponse> response;
        auto& commits = NBridgeTest::InvokeWithHeldCommit(env, chain, request, response);
        env.Sim(TDuration::MilliSeconds(100));
        UNIT_ASSERT(commits.HasHeld());
        const size_t numStarted = tracker.Started.size();
        if (finishes) {
            tracker.Release(env, deleted);
            env.Sim(TDuration::MilliSeconds(100));
            UNIT_ASSERT_VALUES_EQUAL(tracker.Started.size(), numStarted);
        }
        tracker.Release(env, other);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(!response);
        UNIT_ASSERT_VALUES_EQUAL(tracker.Started.size(), numStarted + 1); // the slot of the other group is taken only
        UNIT_ASSERT_VALUES_EQUAL(tracker.Started.back().second, last);
        UNIT_ASSERT_VALUES_EQUAL(test.GetRunning().contains(deleted), !finishes);

        commits.Release();
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(response);
        UNIT_ASSERT_C(response->GetSuccess(), response->GetErrorDescription());
        UNIT_ASSERT_VALUES_EQUAL(tracker.Started.size(), numStarted + 2); // the slot of the deleted group is taken too
        UNIT_ASSERT_VALUES_EQUAL(tracker.Started.back().second, other);
        UNIT_ASSERT(test.GetRunning() == (std::set<ui32>{other, last}));
        test.FinishSync(limit);
    }

    // The first group to finish a stage after the pile has got back anew is the vertical one, whatever it was before.
    Y_UNIT_TEST(NewSyncPicksVerticalGroupAnew) {
        TLimitedSyncersEnv test(2, 1);
        auto& env = test.Env;
        auto& tracker = test.Tracker;
        const ui32 before = tracker.Started[0].second;
        const ui32 after = tracker.Started[1].second;
        UNIT_ASSERT(test.Finish(before) == std::vector<ui32>{before});

        // the pile gets back before BSC takes its nodes for lost, so the syncers are restarted in the same slots
        for (auto state : {NKikimrBridge::TClusterState::DISCONNECTED, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1}) {
            NBridgeTest::SwitchBridgePileState(env, 1, state);
            env.Sim(TDuration::Seconds(3));
        }
        NBridgeTest::WaitForPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT(test.GetRunning() == (std::set<ui32>{before, after}));
        std::erase_if(tracker.Held, [&](const auto& held) { // the ones of the syncers stopped
            const auto *msg = held.second->template Get<NStorage::TEvNodeWardenNotifySyncerFinished>();
            return msg->BridgeProxyGroupGeneration !=
                NBridgeTest::GetGroupInfo(env, msg->BridgeProxyGroupId.GetRawId()).GetGroupGeneration();
        });

        UNIT_ASSERT(test.Finish(after) == std::vector<ui32>{after});
        const auto started = test.Finish(before);
        UNIT_ASSERT_VALUES_EQUAL(started.size(), 1);
        UNIT_ASSERT_VALUES_UNEQUAL(started.front(), before);
        test.FinishSync(2);
    }

    Y_UNIT_TEST(VerticalSlotsSurviveControllerRestart) {
        TLimitedSyncersEnv test(1, 1);
        const ui32 vertical = test.Tracker.Started.front().second;
        UNIT_ASSERT(test.Finish(vertical) == std::vector<ui32>{vertical});
        test.Env.RebootTablet(test.Env.TabletId);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadVerticalSlots(), 1);
        test.Env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(test.Tracker.GetNumRunning(), 1);
        UNIT_ASSERT(test.Finish(vertical) == std::vector<ui32>{vertical});
        test.FinishSync(1);
    }

    Y_UNIT_TEST(VerticalSlotsChangeDuringSync) {
        TLimitedSyncersEnv test(1);
        auto& env = test.Env;
        auto& tracker = test.Tracker;
        UNIT_ASSERT_VALUES_EQUAL(test.ReadVerticalSlots(), 0);
        const ui32 first = tracker.Started.front().second;

        NBridgeTest::SetBridgeSyncVerticalSlots(env, 1);
        UNIT_ASSERT(test.Finish(first) == std::vector<ui32>{first});

        NBridgeTest::SetBridgeSyncVerticalSlots(env, 0);
        const auto started = test.Finish(first);
        UNIT_ASSERT_VALUES_EQUAL(started.size(), 1);
        UNIT_ASSERT_VALUES_UNEQUAL(started.front(), first);

        // all three slots are for vertical groups, though more of them are allowed
        NBridgeTest::SetBridgeSyncVerticalSlots(env, 5);
        NBridgeTest::SetBridgeSyncMaxSyncers(env, 3);
        env.Sim(TDuration::Seconds(5));
        const auto running = test.GetRunning();
        UNIT_ASSERT_VALUES_EQUAL(running.size(), 3);
        for (ui32 target : running) {
            UNIT_ASSERT(test.Finish(target) == std::vector<ui32>{target});
        }

        // only one of them stays vertical, and it takes the only slot left when the others finish
        NBridgeTest::SetBridgeSyncMaxSyncers(env, 1);
        env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(tracker.GetNumRunning(), 3);
        for (ui32 target : running) {
            test.Finish(target);
        }
        UNIT_ASSERT_VALUES_EQUAL(tracker.GetNumRunning(), 1);
        const ui32 last = tracker.Started.back().second;
        UNIT_ASSERT(running.contains(last));
        UNIT_ASSERT(test.Finish(last) != std::vector<ui32>{});

        // no slots are kept without the limit
        NBridgeTest::SetBridgeSyncMaxSyncers(env, 0);
        env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT_GE(tracker.GetNumRunning(), TLimitedSyncersEnv::NumGroups - 1);
        test.FinishSync(TLimitedSyncersEnv::NumGroups);
    }

    // The group has been vertical before the limit was turned off, which doesn't matter when the limit is back.
    Y_UNIT_TEST(LimitTurnedOffAndBackPicksVerticalGroupAnew) {
        TLimitedSyncersEnv test(TLimitedSyncersEnv::NumGroups, 1); // no group waits, so BSC has no syncers to start
        auto& env = test.Env;
        const auto running = test.GetRunning();
        const ui32 before = *running.begin();
        const ui32 after = *running.rbegin();
        UNIT_ASSERT(test.Finish(before) == std::vector<ui32>{before});

        for (ui32 maxSyncers : {0, 1}) {
            NBridgeTest::SetBridgeSyncMaxSyncers(env, maxSyncers);
            env.Sim(TDuration::Seconds(5));
        }
        UNIT_ASSERT(test.GetRunning() == running);
        UNIT_ASSERT(test.Finish(after).empty());
        for (ui32 target : running) {
            if (target != after) {
                const auto started = test.Finish(target);
                UNIT_ASSERT(started.empty() || started == std::vector<ui32>{after});
            }
        }
        UNIT_ASSERT(test.GetRunning() == std::set<ui32>{after});
        test.FinishSync(1);
    }

    // The parts of a group finish their stages at once, and only one of the commits succeeds, as each of them changes the
    // group generation. The other part starts the stage anew in its turn.
    Y_UNIT_TEST(VerticalGroupLosingCommitGivesSlotUp) {
        NBridgeTest::TSyncerTracker tracker;
        TEnvironmentSetup env{{
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        NBridgeTest::CreatePoolAndGetGroup(env, 2);
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        const auto racing = NBridgeTest::GetPileGroups(env, groups[0]);
        const auto waiting = NBridgeTest::GetPileGroups(env, groups[1]);

        // the reports of both syncers get to BSC while another transaction waits for execution, so their commits are queued
        bool holdReports = false;
        std::vector<std::unique_ptr<IEventHandle>> reports;
        const ui32 controllerNodeId = env.Settings.ControllerNodeId;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (holdReports && nodeId == controllerNodeId) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerUpdateSyncerState) {
                    const auto& syncers = ev->Get<TEvBlobStorage::TEvControllerUpdateSyncerState>()->Record.GetSyncers();
                    if (std::ranges::any_of(syncers, [](const auto& syncer) { return syncer.GetFinished(); })) {
                        reports.push_back(std::move(ev));
                        return false;
                    }
                } else if (reports.size() == 2 && ev->GetTypeName().Contains("TEvActivateExecution")) {
                    holdReports = false;
                    for (auto& report : std::exchange(reports, {})) {
                        env.Runtime->Send(report.release(), nodeId);
                    }
                    env.Runtime->Send(ev.release(), nodeId);
                    return false;
                }
            }
            return tracker.OnEvent(nodeId, ev);
        };

        for (ui32 pile : {1, 2}) {
            NBridgeTest::SwitchBridgePileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
            NBridgeTest::WaitForPileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
        }
        tracker.Hold = true;
        for (ui32 pile : {1, 2}) {
            NBridgeTest::SwitchBridgePileState(env, pile, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
            NBridgeTest::WaitForPileState(env, pile, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);
        }
        NBridgeTest::WaitUntil(env, [&] { return tracker.GetNumRunning() == 4; }, "syncers of all parts running");
        env.Sim(TDuration::Seconds(10));

        // the completion of the syncer run with the current generation of the group
        auto finish = [&](ui32 groupId, ui32 target) {
            const ui32 generation = NBridgeTest::GetGroupInfo(env, groupId).GetGroupGeneration();
            NBridgeTest::WaitUntil(env, [&] {
                std::erase_if(tracker.Held, [&](const auto& held) {
                    const auto *msg = held.second->template Get<NStorage::TEvNodeWardenNotifySyncerFinished>();
                    return msg->TargetGroupId.GetRawId() == target && msg->BridgeProxyGroupGeneration != generation;
                });
                return tracker.FindHeld(target);
            }, "syncer finished", TDuration::Seconds(1));
            tracker.Release(env, target);
            env.Sim(TDuration::Seconds(5));
        };
        auto isRunning = [&](ui32 target) {
            return std::ranges::any_of(tracker.NodeSyncers, [&](const auto& item) { return item.second.contains(target); });
        };

        NBridgeTest::SetBridgeSyncMaxSyncers(env, 2);
        for (ui32 pile : {1, 2}) {
            finish(groups[1], waiting[pile]);
            UNIT_ASSERT(!isRunning(waiting[pile]));
        }
        NBridgeTest::SetBridgeSyncVerticalSlots(env, 2);
        const auto stagesBefore = NBridgeTest::GetGroupInfo(env, groups[0]).GetBridgeGroupState();
        holdReports = true;
        for (ui32 pile : {1, 2}) {
            finish(groups[0], racing[pile]);
        }
        UNIT_ASSERT_VALUES_EQUAL(reports.size(), 2);
        env.RestartNode(2); // its registration makes BSC start one transaction from another
        NBridgeTest::WaitUntil(env, [&] { return !holdReports; }, "reports delivered", TDuration::Seconds(1));
        env.Sim(TDuration::Seconds(5));

        const auto stagesAfter = NBridgeTest::GetGroupInfo(env, groups[0]).GetBridgeGroupState();
        UNIT_ASSERT_VALUES_EQUAL(ui32(stagesAfter.GetPile(1).GetStage()), ui32(stagesBefore.GetPile(1).GetStage()) + 1);
        UNIT_ASSERT_VALUES_EQUAL(ui32(stagesAfter.GetPile(2).GetStage()), ui32(stagesBefore.GetPile(2).GetStage()));
        UNIT_ASSERT_VALUES_EQUAL(tracker.GetNumRunning(), 2);
        UNIT_ASSERT(isRunning(racing[1]));
        UNIT_ASSERT(!isRunning(racing[2]));
        env.Runtime->FilterFunction = {};
    }

    // The nodes of the pile restart while the stage of its vertical group is being committed, and BSC has nowhere to start
    // the syncer until they register. The other pile must get the only slot, or it would wait for these nodes too.
    Y_UNIT_TEST(VerticalGroupWithoutNodesGivesSlotUp) {
        constexpr ui32 firstNodeOfPile1 = 9;
        constexpr ui32 firstNodeOfPile2 = 17;
        NBridgeTest::TSyncerTracker tracker;
        TEnvironmentSetup env{{
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        NBridgeTest::CreatePoolAndGetGroup(env, 4);
        NBridgeTest::SetBridgeSyncMaxSyncers(env, 1);
        NBridgeTest::SetBridgeSyncVerticalSlots(env, 1);
        for (ui32 pile : {1, 2}) {
            NBridgeTest::SwitchBridgePileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
            NBridgeTest::WaitForPileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
        }

        bool finishing = false;
        bool registering = true;
        NBridgeTest::TEventHold commits(env, [&](IEventHandle& ev) {
            return finishing && ev.GetTypeRewrite() == TEvBlobStorage::EvPut &&
                ev.Get<TEvBlobStorage::TEvPut>()->Id.TabletID() == env.TabletId;
        });
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (!registering && ev->GetTypeRewrite() == TEvBlobStorage::EvControllerRegisterNode) {
                return false;
            }
            return commits.Filter(nodeId, ev) && tracker.OnEvent(nodeId, ev);
        };
        tracker.Hold = true;
        for (ui32 pile : {1, 2}) {
            NBridgeTest::SwitchBridgePileState(env, pile, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
            NBridgeTest::WaitForPileState(env, pile, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);
            env.Sim(TDuration::Seconds(10));
        }
        UNIT_ASSERT_VALUES_EQUAL(tracker.GetNumRunning(), 1);
        UNIT_ASSERT_LT(tracker.Started.back().first, firstNodeOfPile2);

        finishing = true;
        tracker.RunUntil(env, 1, "stage finished", [&] { return !tracker.GetNumRunning(); });
        UNIT_ASSERT(commits.HasHeld());
        registering = false;
        for (ui32 nodeId = firstNodeOfPile1; nodeId < firstNodeOfPile2; ++nodeId) {
            env.RestartNode(nodeId);
        }
        env.Sim(TDuration::Seconds(1));
        commits.Release();
        NBridgeTest::WaitUntil(env, [&] { return tracker.Started.back().first >= firstNodeOfPile2; }, "syncer of pile 2 started",
            TDuration::Seconds(1), 30);
        env.Runtime->FilterFunction = {};
    }

    // The stage of a part changing makes the commit for the other part of the same group fail, if there is one going, and
    // its syncer start anew.
    Y_UNIT_TEST(TwoPilesGetDataWithVerticalSlots) {
        TEnvironmentSetup env{{
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        NBridgeTest::CreatePoolAndGetGroup(env, 4);
        NBridgeTest::SetBridgeSyncMaxSyncers(env, 3);
        NBridgeTest::SetBridgeSyncVerticalSlots(env, 2);
        for (ui32 pile : {1, 2}) {
            NBridgeTest::SwitchBridgePileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
            NBridgeTest::WaitForPileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
        }
        env.Sim(TDuration::Seconds(10));
        NBridgeTest::TDataChecker checker(env);
        for (ui32 groupId : env.GetGroups()) {
            for (ui32 i = 0; i < 5; ++i) {
                checker.Write(groupId);
            }
        }
        for (ui32 pile : {1, 2}) {
            NBridgeTest::SwitchBridgePileState(env, pile, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        }
        for (ui32 pile : {1, 2}) {
            NBridgeTest::WaitForPileState(env, pile, NKikimrBridge::TClusterState::SYNCHRONIZED);
        }
        checker.CheckAll();
        NBridgeTest::CheckPileData(env, checker, 1, 9);
        NBridgeTest::CheckPileData(env, checker, 2, 17);
    }

    // A group finishing a stage other than the last one can't make the pile synced, so BSC doesn't scan the groups then.
    // The scans made as groups get synced find nothing to reset, so they write nothing.
    Y_UNIT_TEST(PileIsCheckedWhenGroupsGetSynced) {
        TLimitedSyncersEnv test(1);
        auto& env = test.Env;
        auto& tracker = test.Tracker;

        struct TPileChecks {
            ui64 ReadOnly = 0;
            ui64 ReadWrite = 0;
        };
        auto getPileChecks = [&] {
            const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
            env.Runtime->SendToPipe(env.TabletId, edge, new TEvTablet::TEvGetCounters, 0,
                TTestActorSystem::GetPipeConfigWithRetries());
            const auto ev = env.WaitForEdgeActorEvent<TEvTablet::TEvGetCountersResponse>(edge);
            TPileChecks res;
            ui32 numFound = 0;
            for (const auto& counter : ev->Get()->Record.GetTabletCounters().GetAppCounters().GetCumulativeCounters()) {
                if (counter.GetName() == "BSController/TTxCheckUnsynced/RoCompleted") {
                    res.ReadOnly = counter.GetValue();
                    ++numFound;
                } else if (counter.GetName() == "BSController/TTxCheckUnsynced/RwCompleted") {
                    res.ReadWrite = counter.GetValue();
                    ++numFound;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(numFound, 2);
            return res;
        };
        auto waitForHeld = [&] {
            NBridgeTest::WaitUntil(env, [&] { return !tracker.Held.empty(); }, "syncer finished", TDuration::Seconds(1));
        };

        const TPileChecks start = getPileChecks();
        UNIT_ASSERT_GT(start.ReadWrite, 0); // the parts of the pile getting back have been reset

        // groups take turns, so all of them get to the last stage before any one finishes it
        for (ui32 i = 0; i < 3 * TLimitedSyncersEnv::NumGroups; ++i) {
            waitForHeld();
            tracker.ReleaseOne(env);
        }
        waitForHeld();
        for (ui32 groupId : env.GetGroups()) {
            UNIT_ASSERT_EQUAL(NBridgeTest::GetGroupInfo(env, groupId).GetBridgeGroupState().GetPile(1).GetStage(),
                NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA);
        }
        const TPileChecks lastStage = getPileChecks();
        UNIT_ASSERT_VALUES_EQUAL(lastStage.ReadOnly, start.ReadOnly);
        UNIT_ASSERT_VALUES_EQUAL(lastStage.ReadWrite, start.ReadWrite);

        tracker.RunUntil(env, 1, "pile synchronized", [&] {
            return NBridgeTest::GetPileState(env, 1) == NKikimrBridge::TClusterState::SYNCHRONIZED;
        });
        const TPileChecks finish = getPileChecks();
        UNIT_ASSERT_GT(finish.ReadOnly, lastStage.ReadOnly);
        UNIT_ASSERT_VALUES_EQUAL(finish.ReadWrite, lastStage.ReadWrite);
    }

    Y_UNIT_TEST(GetGroupDoesNotRetryBlockedSyncers) {
        TStringStream log;
        TLimitedSyncersEnv test(1);
        auto& env = test.Env;
        // Hold registrations of the returning pile until the new controller has tried to place its syncers.
        std::unique_ptr<IEventHandle> registration;
        ui32 registrationNodeId = 0;
        bool holdRegistration = true;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (holdRegistration && ev->GetTypeRewrite() == TEvBlobStorage::EvControllerRegisterNode) {
                const auto& record = ev->Get<TEvBlobStorage::TEvControllerRegisterNode>()->Record;
                if (record.GetNodeID() > 8) {
                    if (!record.GetSyncerState().SyncersSize()) {
                        registration = std::move(ev);
                        registrationNodeId = nodeId;
                    }
                    return false;
                }
            }
            return test.Tracker.OnEvent(nodeId, ev);
        };
        env.Runtime->LogStream = &log;
        env.Runtime->SetLogPriority(NKikimrServices::BS_CONTROLLER, NLog::PRI_DEBUG);
        env.RebootTablet(env.TabletId);
        auto triedPlacement = [&] { return log.Str().Contains("ProcessSyncers: no nodes to start syncer"); };
        NBridgeTest::WaitUntil(env, triedPlacement, "no registered target nodes", TDuration::Seconds(1), 60);
        UNIT_ASSERT(registration);

        log.Clear();
        NBridgeTest::GetGroupInfo(env, test.Tracker.Started.front().second);
        UNIT_ASSERT(!triedPlacement());

        const size_t numStarted = test.Tracker.Started.size();
        holdRegistration = false;
        env.Runtime->Send(registration.release(), registrationNodeId);
        NBridgeTest::WaitUntil(env, [&] { return test.Tracker.Started.size() > numStarted; },
            "syncer started on registration", TDuration::Seconds(1), 10);
    }

    Y_UNIT_TEST(RaisedLimitStartsWaitingSyncers) {
        TLimitedSyncersEnv test(2);
        NBridgeTest::SetBridgeSyncMaxSyncers(test.Env, 5);
        test.Env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(test.Tracker.GetNumRunning(), 5);
    }

    // Stopping a syncer would throw away its progress, so the number of them just comes down to the new limit.
    Y_UNIT_TEST(LoweredLimitKeepsRunningSyncers) {
        TLimitedSyncersEnv test(4);
        NBridgeTest::SetBridgeSyncMaxSyncers(test.Env, 1);
        test.Env.Sim(TDuration::Seconds(5));
        for (ui32 expected : {4, 3, 2, 1, 1}) {
            UNIT_ASSERT_VALUES_EQUAL(test.Tracker.GetNumRunning(), expected);
            test.Tracker.ReleaseOne(test.Env);
            test.Env.Sim(TDuration::Seconds(5));
        }
    }

    Y_UNIT_TEST(ZeroMeansNoLimit) {
        TLimitedSyncersEnv test(0);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadLimit(), 0);
    }

    Y_UNIT_TEST(DefaultLimit) {
        TLimitedSyncersEnv test(std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadLimit(), 64);
    }

    Y_UNIT_TEST(LimitSurvivesControllerRestart) {
        TLimitedSyncersEnv test(3);
        test.Env.RebootTablet(test.Env.TabletId);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadLimit(), 3);
        test.Env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(test.Tracker.GetNumRunning(), 3);
    }

    // The groups need the static one, so its syncer doesn't wait for the slots. It comes to that when another pile gets
    // back while the syncers of the first one take all the slots: alone, a pile gets its static part synced before them.
    Y_UNIT_TEST_TWIN(StaticGroupDoesNotWaitForSlot, vertical) {
        constexpr ui32 pileIndex = 2;
        constexpr ui32 firstNodeOfPile = 17;
        NBridgeTest::TSyncerTracker tracker;
        bool staticSyncerStarted = false;
        TEnvironmentSetup env{{
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        NBridgeTest::CreatePoolAndGetGroup(env, 4);
        NBridgeTest::TEventHold staticCompletions(env, [&](IEventHandle& ev) {
            return vertical && staticSyncerStarted &&
                ev.GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType &&
                !IsDynamicGroup(ev.Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->BridgeProxyGroupId);
        });
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerNodeServiceSetUpdate && nodeId >= firstNodeOfPile) {
                for (const auto& syncer : ev->Get<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>()->Record.GetSyncers()) {
                    staticSyncerStarted |= TGroupID(syncer.GetBridgeProxyGroupId()).ConfigurationType() ==
                        EGroupConfigurationType::Static;
                }
            }
            return staticCompletions.Filter(nodeId, ev) && tracker.OnEvent(nodeId, ev);
        };
        NBridgeTest::SetBridgeSyncMaxSyncers(env, 1);
        NBridgeTest::SetBridgeSyncVerticalSlots(env, vertical);
        env.Sim(TDuration::Seconds(5));
        for (ui32 pile : {1, 2}) {
            NBridgeTest::SwitchBridgePileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
            NBridgeTest::WaitForPileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
        }

        tracker.Hold = true;
        NBridgeTest::SwitchBridgePileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        NBridgeTest::WaitUntil(env, [&] { return tracker.GetNumRunning() >= 1; }, "syncer running");
        env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(tracker.GetNumRunning(), 1);
        size_t numStarted = tracker.Started.size();
        const ui32 running = tracker.Started.back().second;
        UNIT_ASSERT(!staticSyncerStarted);

        NBridgeTest::SwitchBridgePileState(env, pileIndex, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        if (vertical) {
            // the group that has finished its stage waits for the static one to do so, and nothing takes its turn
            staticCompletions.WaitForHeld();
            tracker.RunUntil(env, 1, "stage finished", [&] { return !tracker.GetNumRunning(); });
            env.Sim(TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(tracker.Started.size(), numStarted);
            staticCompletions.Release();
            env.Sim(TDuration::Seconds(5));
            ++numStarted;
            UNIT_ASSERT_VALUES_EQUAL(tracker.Started.size(), numStarted);
            UNIT_ASSERT_VALUES_EQUAL(tracker.Started.back().second, running);
        }
        NBridgeTest::WaitUntil(env, [&] {
            if (!staticSyncerStarted) {
                return false;
            }
            const auto config = NBridgeTest::QueryStorageConfig(env);
            for (const auto& group : config.GetBlobStorageConfig().GetServiceSet().GetGroups()) {
                if (group.HasBridgeGroupState()) {
                    const auto *pile = NBridge::GetGroupPile(group.GetBridgeGroupState(), TBridgePileId::FromPileIndex(pileIndex));
                    if (!pile || pile->GetStage() != NKikimrBridge::TGroupState::SYNCED) {
                        return false;
                    }
                }
            }
            return true;
        }, "static group synced");
        UNIT_ASSERT_VALUES_EQUAL(tracker.GetNumRunning(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tracker.Started.size(), numStarted);

        while (!tracker.Held.empty()) { // the syncer may have been restarted, then only its last completion counts
            tracker.ReleaseOne(env);
        }
        env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(tracker.Started.back().second == running, vertical);
        env.Runtime->FilterFunction = {};
    }

    // A finished syncer makes BSC go through the queue at once, while the running syncer of another node is not reported
    // yet: starting new ones would exceed the limit when it gets reported.
    Y_UNIT_TEST(NoSyncersStartWhileNodesReport) {
        constexpr TDuration reportingTime = TDuration::Seconds(10);
        TLimitedSyncersEnv test(2);
        auto& env = test.Env;
        UNIT_ASSERT_VALUES_EQUAL(test.Tracker.Held.size(), 2);
        const ui32 finishingNode = test.Tracker.Held.front().first;
        const ui32 silentNode = test.Tracker.Held.back().first;
        UNIT_ASSERT_UNEQUAL(finishingNode, silentNode);

        std::optional<TInstant> startedAt; // when the first node has heard from the new instance
        std::unique_ptr<IEventHandle> registration;
        ui32 registrationNodeId = 0;
        bool holdRegistration = true;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerNodeServiceSetUpdate && !startedAt) {
                startedAt = env.Runtime->GetClock();
            }
            if (holdRegistration && ev->GetTypeRewrite() == TEvBlobStorage::EvControllerRegisterNode &&
                    ev->Get<TEvBlobStorage::TEvControllerRegisterNode>()->Record.GetNodeID() == silentNode) {
                registration = std::move(ev);
                registrationNodeId = nodeId;
                return false;
            }
            return test.Tracker.OnEvent(nodeId, ev);
        };
        env.RebootTablet(env.TabletId);
        NBridgeTest::WaitUntil(env, [&] { return startedAt.has_value(); }, "start of the new instance", TDuration::Seconds(1), 60);
        UNIT_ASSERT(registration);

        const size_t numStarted = test.Tracker.Started.size();
        test.Tracker.ReleaseOne(env);
        env.Sim(TDuration::Seconds(2));
        UNIT_ASSERT_C(env.Runtime->GetClock() < *startedAt + reportingTime - TDuration::Seconds(1),
            "the test has to finish its check while BSC is waiting for the reports");
        UNIT_ASSERT_VALUES_EQUAL(test.Tracker.Started.size(), numStarted);

        env.Sim(reportingTime);
        holdRegistration = false;
        env.Runtime->Send(registration.release(), registrationNodeId);
        test.Tracker.Hold = false;
        while (!test.Tracker.Held.empty()) {
            test.Tracker.ReleaseOne(env);
        }
        NBridgeTest::WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
    }

    // The parts of a pile going out and getting back during its sync get reset and their syncers get restarted. They keep
    // their slots meanwhile, and no slot is left taken in the end.
    Y_UNIT_TEST(PileGoingOutAndBackDuringSync) {
        TLimitedSyncersEnv test(2);
        auto& env = test.Env;
        test.Tracker.RunUntil(env, 2, "sync going on", [&] { return test.Tracker.Started.size() >= 4; });

        NBridgeTest::SwitchBridgePileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        NBridgeTest::WaitForPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT_LE(test.Tracker.GetNumRunning(), 2);

        NBridgeTest::SwitchBridgePileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        test.Tracker.RunUntil(env, 2, "pile synchronized", [&] {
            return NBridgeTest::GetPileState(env, 1) == NKikimrBridge::TClusterState::SYNCHRONIZED;
        });
        env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(test.Tracker.GetNumRunning(), 0);
    }

    // The syncers of a lost node give their slots up, so that the waiting ones start, and the sync goes on without the node.
    Y_UNIT_TEST(LostNodeGivesSlotsUp) {
        TLimitedSyncersEnv test(2);
        auto& env = test.Env;
        auto& tracker = test.Tracker;
        const ui32 lostNode = tracker.Started.front().first;
        const size_t numStarted = tracker.Started.size();

        env.StopNode(lostNode);
        tracker.NodeSyncers.erase(lostNode); // BSC can't tell it to the node
        std::erase_if(tracker.Held, [&](const auto& held) { return held.first == lostNode; });

        NBridgeTest::WaitUntil(env, [&] { return tracker.Started.size() > numStarted; }, "syncer started instead of the lost one",
            TDuration::Seconds(1), 30);
        UNIT_ASSERT_UNEQUAL(tracker.Started.back().first, lostNode);
        UNIT_ASSERT_LE(tracker.GetNumRunning(), 2);

        tracker.RunUntil(env, 2, "pile synchronized", [&] {
            return NBridgeTest::GetPileState(env, 1) == NKikimrBridge::TClusterState::SYNCHRONIZED;
        });
    }

    Y_UNIT_TEST(LimitFromBscSettings) {
        constexpr ui32 limit = 5;
        constexpr ui32 verticalSlots = 2;
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .ConfigPreprocessor = [](ui32, TNodeWardenConfig& conf) {
                conf.BlobStorageConfig->MutableBscSettings()->SetBridgeSyncMaxSyncers(limit);
                conf.BlobStorageConfig->MutableBscSettings()->SetBridgeSyncVerticalSlots(verticalSlots);
            },
        }};
        env.Sim(TDuration::Seconds(5));
        const auto settings = NBridgeTest::ReadSettings(env);
        UNIT_ASSERT_VALUES_EQUAL(settings.BridgeSyncMaxSyncersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.GetBridgeSyncMaxSyncers(0), limit);
        UNIT_ASSERT_VALUES_EQUAL(settings.BridgeSyncVerticalSlotsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.GetBridgeSyncVerticalSlots(0), verticalSlots);
    }
}

Y_UNIT_TEST_SUITE(BridgeSyncerDataCheck) {
    // The scan of the target tells which blobs have all their parts there. Only the others are checked with index queries,
    // and flags are synced for all of them.
    void CheckOnlyIncompleteBlobsQueried(TBlobStorageGroupType::EErasureSpecies erasure, bool reconcile) {
        using namespace NBridgeTest;
        const bool mirror = erasure == TBlobStorageGroupType::ErasureMirror3dc;
        const ui32 nodesPerPile = mirror ? 9 : 8;
        TEnvironmentSetup env{{
            .NodeCount = 2 * nodesPerPile,
            .Erasure = erasure,
            .LocationGenerator = [=](ui32 nodeId) {
                if (!mirror) {
                    return GetBridgedLocation(nodeId);
                }
                NActorsInterconnect::TNodeLocation location;
                location.SetBridgePileName(TStringBuilder() << "pile_" << (nodeId - 1) / nodesPerPile + 1);
                location.SetDataCenter(TStringBuilder() << "dc_" << (nodeId - 1) / 3 + 1);
                location.SetRack(TStringBuilder() << "rack_" << nodeId);
                location.SetUnit(TStringBuilder() << "unit_" << nodeId);
                return TNodeLocation(location);
            },
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        auto group = GetGroupInfo(env, CreatePoolAndGetGroup(env));
        auto *state = group.MutableBridgeGroupState();
        const ui32 sourceGroup = state->GetPile(0).GetGroupId();
        const ui32 targetGroup = state->GetPile(1).GetGroupId();
        const ui32 targetNode = nodesPerPile + 1;
        if (!reconcile) {
            state->MutablePile(1)->SetStage(NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA);
        }
        const auto info = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
        UNIT_ASSERT(info);

        constexpr ui64 tabletId = 100500;
        const TString data(1000, 'x');
        auto makeId = [&](ui32 step) { return TLogoBlobID(tabletId, 1, step, 0, data.size(), 0); };
        const TLogoBlobID complete = makeId(1);
        const TLogoBlobID kept = makeId(2); // only the source has the Keep flag
        const TLogoBlobID released = makeId(3); // only the source has the DoNotKeep flag
        const TLogoBlobID incomplete = makeId(4); // the target lacks some parts
        const TLogoBlobID missing = makeId(5); // the source only has it
        const std::set<TLogoBlobID> all{complete, kept, released, incomplete, missing};
        for (const auto& id : all) {
            PutToPileGroup(env, sourceGroup, 1, id, data);
        }
        for (const auto& id : {complete, kept, released}) {
            PutToPileGroup(env, targetGroup, targetNode, id, data);
        }
        const auto target = env.GetGroupInfo(targetGroup);
        TDataPartSet parts;
        target->Type.SplitData(static_cast<TBlobStorageGroupType::ECrcMode>(incomplete.CrcMode()), data, parts);
        for (ui32 part = 0; part < target->Type.MinimalRestorablePartCount(); ++part) {
            env.PutBlob(target->GetVDiskInSubgroup(part, incomplete.Hash()), TLogoBlobID(incomplete, part + 1),
                parts.Parts[part].OwnedString.ConvertToString());
        }

        auto collect = [&](ui32 groupId, ui32 nodeId, ui32 counter, std::vector<TLogoBlobID> keep,
                std::vector<TLogoBlobID> doNotKeep) {
            const auto res = QueryPileGroup<TEvBlobStorage::TEvCollectGarbageResult>(env, groupId, nodeId,
                NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(tabletId, 1, counter, 0, false, 0, 0,
                    new TVector<TLogoBlobID>(keep.begin(), keep.end()),
                    new TVector<TLogoBlobID>(doNotKeep.begin(), doNotKeep.end()), TInstant::Max(), false));
            UNIT_ASSERT_VALUES_EQUAL_C(res->Status, NKikimrProto::OK, res->ErrorReason);
        };
        collect(sourceGroup, 1, 1, {kept, released}, {});
        collect(sourceGroup, 1, 2, {}, {released});
        collect(targetGroup, targetNode, 1, {released}, {});

        auto scanTarget = [&] {
            auto request = NActors::MakeEventUnique<TEvBlobStorage::TEvAssimilate>(ui64(0), std::make_tuple(ui64(0), ui8(0)),
                std::nullopt, true, true);
            request->IncludePartPlacement = true;
            const auto res = QueryPileGroup<TEvBlobStorage::TEvAssimilateResult>(env, targetGroup, targetNode, request.release());
            UNIT_ASSERT_VALUES_EQUAL_C(res->Status, NKikimrProto::OK, res->ErrorReason);
            std::map<TLogoBlobID, TEvBlobStorage::TEvAssimilateResult::TBlob> blobs;
            for (const auto& blob : res->Blobs) {
                blobs.emplace(blob.Id, blob);
            }
            return blobs;
        };
        const auto before = scanTarget();
        UNIT_ASSERT_VALUES_EQUAL(before.size(), 4);
        UNIT_ASSERT(before.at(incomplete).HasData);
        for (const auto& [id, blob] : before) {
            UNIT_ASSERT_VALUES_EQUAL_C(blob.Complete, id != incomplete, id);
        }
        UNIT_ASSERT(!before.at(kept).Keep);
        UNIT_ASSERT(!before.at(released).DoNotKeep);

        TActorId syncer;
        std::set<TLogoBlobID> queried;
        std::unique_ptr<IEventHandle> completion;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Sender == syncer && ev->GetTypeRewrite() == TEvBlobStorage::EvGet) {
                const auto *msg = ev->Get<TEvBlobStorage::TEvGet>();
                for (ui32 i = 0; msg->IsIndexOnly && i < msg->QuerySize; ++i) {
                    queried.insert(msg->Queries[i].Id);
                }
            } else if (ev->Sender == syncer && ev->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType) {
                completion = std::move(ev);
                return false;
            }
            return true;
        };
        const auto stats = std::make_shared<NGroupSyncer::TSyncerDataStats>();
        syncer = env.Runtime->Register(NGroupSyncer::CreateSyncerActor(info, TGroupId::FromValue(sourceGroup),
            TGroupId::FromValue(targetGroup), stats, nullptr, reconcile, /*thorough=*/ reconcile), targetNode);
        WaitUntil(env, [&] { return bool(completion); }, "sync completion", TDuration::Seconds(1), 60);
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT(!completion->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->ErrorReason);

        UNIT_ASSERT_VALUES_EQUAL(queried.size(), 2);
        UNIT_ASSERT(queried.contains(incomplete));
        UNIT_ASSERT(queried.contains(missing));
        UNIT_ASSERT_VALUES_EQUAL(stats->BlobsTotal.load(), all.size());
        UNIT_ASSERT_VALUES_EQUAL(stats->BlobsDone.load(), all.size());
        UNIT_ASSERT_VALUES_EQUAL(stats->BytesTotal.load(), stats->BytesDone.load());
        UNIT_ASSERT_VALUES_EQUAL(stats->BytesToCopy.load(), missing.BlobSize());
        UNIT_ASSERT_VALUES_EQUAL(stats->BytesCopied.load(), missing.BlobSize());

        const auto after = scanTarget();
        UNIT_ASSERT_VALUES_EQUAL(after.size(), all.size());
        for (const auto& [id, blob] : after) {
            UNIT_ASSERT_C(blob.Complete, id);
            UNIT_ASSERT_VALUES_EQUAL_C(blob.Keep, id == kept || id == released, id);
            UNIT_ASSERT_VALUES_EQUAL_C(blob.DoNotKeep, id == released, id);
            UNIT_ASSERT_VALUES_EQUAL(ReadFromPileGroup(env, targetGroup, targetNode, id, data), NKikimrProto::OK);
        }
    }

    Y_UNIT_TEST_TWIN(OnlyIncompleteBlobsQueried, mirror) {
        CheckOnlyIncompleteBlobsQueried(mirror ? TBlobStorageGroupType::ErasureMirror3dc
            : TBlobStorageGroupType::Erasure4Plus2Block, false);
    }

    Y_UNIT_TEST(OnlyIncompleteBlobsQueriedByThoroughReconciliation) {
        CheckOnlyIncompleteBlobsQueried(TBlobStorageGroupType::Erasure4Plus2Block, true);
    }
}

Y_UNIT_TEST_SUITE(BridgeSyncerReadAhead) {
    // A syncer comparing blobs that exist only in the pages the test answers its scan requests with. The blob ids differ in
    // steps only and go from the greatest one to 1, and the source has one blob more, which is the first of all.
    struct TScanEnv {
        static constexpr ui32 NumTargetBlobs = 30'000;
        static constexpr ui32 NumBlobs[2] = {NumTargetBlobs + 1, NumTargetBlobs}; // indexed by toTargetGroup
        static constexpr ui32 BlobSize = 100;

        const ui32 PageSize;
        TEnvironmentSetup Env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        std::shared_ptr<NGroupSyncer::TSyncerDataStats> Stats = std::make_shared<NGroupSyncer::TSyncerDataStats>();
        TActorId Syncer;
        std::unique_ptr<IEventHandle> Requests[2]; // the ones waiting for a page
        std::unique_ptr<IEventHandle> Completion;

        TScanEnv(ui32 pageSize)
            : PageSize(pageSize)
        {
            using namespace NBridgeTest;
            auto group = GetGroupInfo(Env, CreatePoolAndGetGroup(Env));
            auto *state = group.MutableBridgeGroupState();
            const TGroupId source = TGroupId::FromValue(state->GetPile(0).GetGroupId());
            const TGroupId target = TGroupId::FromValue(state->GetPile(1).GetGroupId());
            state->MutablePile(1)->SetStage(NKikimrBridge::TGroupState::WRITE_KEEP);
            const auto info = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
            UNIT_ASSERT(info);
            const TActorId sourceProxy = MakeBlobStorageProxyID(source);
            const TActorId targetProxy = MakeBlobStorageProxyID(target);
            Env.Runtime->FilterFunction = [this, sourceProxy, targetProxy](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (!Syncer || ev->Sender != Syncer) {
                    return true;
                }
                // a request to a proxy that hasn't started on this node yet comes to NodeWarden first
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilate &&
                        (ev->Recipient == sourceProxy || ev->Recipient == targetProxy)) {
                    auto& request = Requests[ev->Recipient == targetProxy];
                    UNIT_ASSERT(!request); // there is one request to a side at a time
                    request = std::move(ev);
                    return false;
                } else if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType) {
                    Completion = std::move(ev);
                    return false;
                }
                return true;
            };
            Syncer = Env.Runtime->Register(NGroupSyncer::CreateSyncerActor(info, source, target, Stats, nullptr), 1);
            WaitUntil(Env, [&] { return Requests[0] && Requests[1]; }, "the first requests");
        }

        ~TScanEnv() {
            Env.Runtime->FilterFunction = {};
        }

        void Wait() {
            Env.Sim(TDuration::Seconds(1));
        }

        // returns false when this page is the last one of the side
        bool Answer(bool toTargetGroup) {
            const auto request = std::exchange(Requests[toTargetGroup], nullptr);
            UNIT_ASSERT(request);
            const auto& skipUpTo = request->Get<TEvBlobStorage::TEvAssimilate>()->SkipBlobsUpTo;
            auto result = NActors::MakeEventUnique<TEvBlobStorage::TEvAssimilateResult>(NKikimrProto::OK);
            for (ui32 step = skipUpTo ? skipUpTo->Step() - 1 : NumBlobs[toTargetGroup];
                    step && result->Blobs.size() < PageSize; --step) {
                result->Blobs.push_back({.Id = TLogoBlobID(100500, 1, step, 0, BlobSize, 0)});
            }
            const bool more = !result->Blobs.empty();
            Env.Runtime->Send(IEventHandle::New(request->Sender, request->Recipient, result.release(), 0, request->Cookie), 1);
            return more;
        }

        void CheckCompletion() {
            UNIT_ASSERT(!Requests[0] && !Requests[1]);
            UNIT_ASSERT(Completion);
            UNIT_ASSERT(!Completion->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->ErrorReason);
            UNIT_ASSERT(Stats->ScanFinished.load());
            UNIT_ASSERT_VALUES_EQUAL(Stats->ScannedItems.load(), NumBlobs[0]);
            UNIT_ASSERT_VALUES_EQUAL(Stats->BytesToCopy.load(), BlobSize); // the only blob the target doesn't have
        }
    };

    // A blob missing in the target shifts its pages against the ones of the source, but both sides go on loading pages at
    // the same time.
    Y_UNIT_TEST(DifferentSidesReadTogether) {
        TScanEnv test(10'000);
        bool more[2] = {true, true};
        ui32 rounds = 0;
        for (; more[0] || more[1]; ++rounds) {
            for (const bool toTargetGroup : {false, true}) {
                UNIT_ASSERT_VALUES_EQUAL_C(bool(test.Requests[toTargetGroup]), more[toTargetGroup],
                    "round# " << rounds << " toTargetGroup# " << toTargetGroup);
            }
            for (const bool toTargetGroup : {false, true}) {
                if (more[toTargetGroup]) {
                    more[toTargetGroup] = test.Answer(toTargetGroup);
                }
            }
            test.Wait();
        }
        UNIT_ASSERT_VALUES_EQUAL(rounds, 5); // four pages of the source and the empty one
        test.CheckCompletion();
    }

    // The side that gets its pages faster waits for the other one having about two pages at most.
    void CheckFastSideWaits(bool fast, ui32 pageSize, ui32 numPagesAhead) {
        TScanEnv test(pageSize);
        bool more = true;
        auto answerFast = [&] {
            ui32 numPages = 0;
            for (; test.Requests[fast]; ++numPages) {
                UNIT_ASSERT(more);
                more = test.Answer(fast);
                test.Wait();
            }
            return numPages;
        };
        UNIT_ASSERT_VALUES_EQUAL(answerFast(), numPagesAhead);
        while (test.Requests[!fast]) {
            test.Answer(!fast);
            test.Wait();
            UNIT_ASSERT_LE(answerFast(), 2);
        }
        UNIT_ASSERT(!more);
        test.CheckCompletion();
    }

    Y_UNIT_TEST_TWIN(FastSideWaitsWithFullPages, fastTarget) {
        CheckFastSideWaits(fastTarget, 10'000, 1);
    }

    Y_UNIT_TEST_TWIN(FastSideWaitsWithSmallPages, fastTarget) {
        CheckFastSideWaits(fastTarget, 6'000, 2);
    }
}

Y_UNIT_TEST_SUITE(BridgeSyncerMergedScan) {
    enum class EFailure {
        None,
        OldNode, // NodeWarden doesn't know the request
        Disconnect, // the connection breaks before the page comes
        OtherGeneration, // the node has another generation of the group
    };

    struct TMergedScanEnv {
        static constexpr ui32 FirstTargetNode = 9;
        static constexpr ui64 TabletId = 100500;

        TEnvironmentSetup Env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 GroupId = NBridgeTest::CreatePoolAndGetGroup(Env);
        const NKikimrBridge::TGroupState State = NBridgeTest::GetGroupInfo(Env, GroupId).GetBridgeGroupState();
        const ui32 SourceGroup = State.GetPile(0).GetGroupId();
        const ui32 TargetGroup = State.GetPile(1).GetGroupId();
        const TString Data = TString(100, 'x');

        EFailure Failure = EFailure::None;
        ui32 MergedPages = 0; // the ones that have come to the target pile
        ui32 VDiskPages = 0; // the ones that have come to the target pile from VDisks of the source group
        std::set<ui32> ScanningNodes; // the ones asked for merged pages

        TMergedScanEnv() {
            Env.Runtime->FilterFunction = [this](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
                return Filter(nodeId, ev);
            };
        }

        ~TMergedScanEnv() {
            Env.Runtime->FilterFunction = {};
        }

        bool Filter(ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            const bool inTargetPile = nodeId >= FirstTargetNode;
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvInterpileAssimilate:
                    if (!inTargetPile) {
                        ScanningNodes.insert(nodeId);
                        if (Failure == EFailure::OldNode) {
                            ev->Rewrite(TEvBlobStorage::EvEnd, ev->GetRecipientRewrite());
                        } else if (Failure == EFailure::OtherGeneration) {
                            auto& record = ev->Get<TEvInterpileAssimilate>()->Record;
                            record.SetGroupGeneration(record.GetGroupGeneration() + 1);
                        }
                    }
                    break;

                case TEvBlobStorage::EvInterpileAssimilateResult:
                    if (inTargetPile && Failure == EFailure::Disconnect) {
                        Env.Runtime->Send(IEventHandle::New(TEvInterconnect::EvDisconnect, 0,
                            Env.Runtime->GetNode(nodeId)->ActorSystem->InterconnectProxy(ev->Sender.NodeId()), {}, nullptr, 0),
                            nodeId);
                        return false;
                    }
                    MergedPages += inTargetPile &&
                        ev->Get<TEvInterpileAssimilateResult>()->Record.GetStatus() == NKikimrProto::OK;
                    break;

                case TEvBlobStorage::EvVAssimilateResult:
                    VDiskPages += inTargetPile && ev->Get<TEvBlobStorage::TEvVAssimilateResult>()->Record.GetVDiskID()
                        .GetGroupID() == SourceGroup;
                    break;
            }
            return true;
        }

        TLogoBlobID MakeId(ui32 step) const {
            return TLogoBlobID(TabletId, 1, step, 0, Data.size(), 0);
        }

        void Collect(ui32 counter, bool hard, ui32 collectStep, TVector<TLogoBlobID> keep, TVector<TLogoBlobID> doNotKeep) {
            const auto res = NBridgeTest::QueryPileGroup<TEvBlobStorage::TEvCollectGarbageResult>(Env, SourceGroup, 1,
                NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(TabletId, 1, counter, 0, bool(collectStep), bool(collectStep),
                    collectStep, new TVector<TLogoBlobID>(std::move(keep)), new TVector<TLogoBlobID>(std::move(doNotKeep)),
                    TInstant::Max(), false, hard));
            UNIT_ASSERT_VALUES_EQUAL_C(res->Status, NKikimrProto::OK, res->ErrorReason);
        }

        std::unique_ptr<TEvBlobStorage::TEvAssimilateResult> Scan(bool merged, bool reverse,
                std::optional<ui64> skipBlocksUpTo = {}, std::optional<std::tuple<ui64, ui8>> skipBarriersUpTo = {},
                std::optional<TLogoBlobID> skipBlobsUpTo = {}) {
            auto request = NActors::MakeEventUnique<TEvBlobStorage::TEvAssimilate>(skipBlocksUpTo, skipBarriersUpTo,
                skipBlobsUpTo, true, reverse);
            request->ReduceInterpileTraffic = merged;
            // the target pile has nothing of the source group, so its nodes don't know the generation in advance
            request->ForceGroupGeneration = NBridgeTest::GetNodeGroupGeneration(Env, SourceGroup, 1);
            const TActorId edge = Env.Runtime->AllocateEdgeActor(FirstTargetNode, __FILE__, __LINE__);
            Env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, SourceGroup, request.release());
            });
            auto ev = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvAssimilateResult>(edge, true,
                Env.Runtime->GetClock() + TDuration::Minutes(1));
            UNIT_ASSERT(ev);
            std::unique_ptr<TEvBlobStorage::TEvAssimilateResult> res(ev->Release().Release());
            UNIT_ASSERT_VALUES_EQUAL_C(res->Status, NKikimrProto::OK, res->ErrorReason);
            return res;
        }
    };

    void CheckMergedPage(EFailure failure) {
        using namespace NBridgeTest;
        TMergedScanEnv test;
        for (ui32 step = 11; step <= 20; ++step) {
            PutToPileGroup(test.Env, test.SourceGroup, 1, test.MakeId(step), test.Data);
        }
        test.Collect(1, true, 5, {}, {});
        test.Collect(2, false, 10, {test.MakeId(12), test.MakeId(13), test.MakeId(21)}, {}); // the last one has no data
        test.Collect(3, false, 0, {}, {test.MakeId(13)});
        for (const ui64 tabletId : {test.TabletId, test.TabletId + 1}) {
            const auto res = QueryPileGroup<TEvBlobStorage::TEvBlockResult>(test.Env, test.SourceGroup, 1,
                NActors::NewEvent<TEvBlobStorage::TEvBlock>(tabletId, 5, TInstant::Max()));
            UNIT_ASSERT_VALUES_EQUAL_C(res->Status, NKikimrProto::OK, res->ErrorReason);
        }
        test.Env.Sim(TDuration::Seconds(10));

        const auto direct = test.Scan(false, true);
        UNIT_ASSERT_VALUES_EQUAL(direct->Blocks.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(direct->Barriers.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(direct->Blobs.size(), 11);
        UNIT_ASSERT(!direct->Blobs.front().HasData);
        UNIT_ASSERT_VALUES_EQUAL(test.MergedPages, 0);
        UNIT_ASSERT(test.ScanningNodes.empty());
        UNIT_ASSERT(test.VDiskPages);

        test.VDiskPages = 0;
        test.Failure = failure;
        const auto merged = test.Scan(true, true);
        UNIT_ASSERT_VALUES_EQUAL(merged->Print(true), direct->Print(true));
        UNIT_ASSERT_VALUES_EQUAL(test.ScanningNodes.size(), 1);
        if (failure != EFailure::None) {
            UNIT_ASSERT_VALUES_EQUAL(test.MergedPages, 0);
            UNIT_ASSERT(test.VDiskPages);
            return;
        }
        UNIT_ASSERT_VALUES_EQUAL(test.MergedPages, 1);
        UNIT_ASSERT_VALUES_EQUAL(test.VDiskPages, 0);
        UNIT_ASSERT_LT(merged->ReplyBytes * 4, direct->ReplyBytes);

        for (const bool reverse : {false, true}) {
            UNIT_ASSERT_VALUES_EQUAL(test.Scan(true, reverse)->Print(true), test.Scan(false, reverse)->Print(true));

            // continue from the middle of blocks
            const ui64 block = reverse ? test.TabletId + 1 : test.TabletId;
            const auto afterBlock = test.Scan(true, reverse, block);
            UNIT_ASSERT_VALUES_EQUAL(afterBlock->Print(true), test.Scan(false, reverse, block)->Print(true));
            UNIT_ASSERT_VALUES_EQUAL(afterBlock->Blocks.size(), 1);

            // continue from the middle of blobs
            const ui64 last = reverse ? 0 : Max<ui64>();
            const auto barrier = std::make_tuple(last, ui8(0));
            const auto afterBlob = test.Scan(true, reverse, last, barrier, test.MakeId(15));
            UNIT_ASSERT_VALUES_EQUAL(afterBlob->Print(true),
                test.Scan(false, reverse, last, barrier, test.MakeId(15))->Print(true));
            UNIT_ASSERT_VALUES_EQUAL(afterBlob->Blocks.size() + afterBlob->Barriers.size(), 0);
            UNIT_ASSERT_VALUES_EQUAL(afterBlob->Blobs.size(), reverse ? 4 : 6);
        }
        UNIT_ASSERT_VALUES_EQUAL(test.MergedPages, 7);
        UNIT_ASSERT_VALUES_EQUAL(test.ScanningNodes.size(), 1); // every page has come through the same node
    }

    Y_UNIT_TEST(MergedPageIsTheSame) {
        CheckMergedPage(EFailure::None);
    }

    Y_UNIT_TEST(OldNodeMakesProxyScanVDisks) {
        CheckMergedPage(EFailure::OldNode);
    }

    Y_UNIT_TEST(DisconnectMakesProxyScanVDisks) {
        CheckMergedPage(EFailure::Disconnect);
    }

    Y_UNIT_TEST(OtherGenerationMakesProxyScanVDisks) {
        CheckMergedPage(EFailure::OtherGeneration);
    }

    // The returning pile gets merged pages of its source only, unless nodes of the source run the old version.
    Y_UNIT_TEST_TWIN(ReturningPile, oldNodes) {
        using namespace NBridgeTest;
        TMergedScanEnv test;
        SwitchBridgePileState(test.Env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        WaitForPileState(test.Env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        for (ui32 step = 1; step <= 20; ++step) {
            PutToPileGroup(test.Env, test.SourceGroup, 1, test.MakeId(step), test.Data);
        }

        test.VDiskPages = 0;
        test.Failure = oldNodes ? EFailure::OldNode : EFailure::None;
        SwitchBridgePileState(test.Env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        WaitUntil(test.Env, [&] {
            return GetPileState(test.Env, 1) == NKikimrBridge::TClusterState::SYNCHRONIZED;
        }, "synchronized", TDuration::Seconds(1), 600);

        UNIT_ASSERT(!test.ScanningNodes.empty());
        UNIT_ASSERT_VALUES_EQUAL(bool(test.MergedPages), !oldNodes);
        UNIT_ASSERT_VALUES_EQUAL(bool(test.VDiskPages), oldNodes);
        for (ui32 step = 1; step <= 20; ++step) {
            UNIT_ASSERT_VALUES_EQUAL(ReadFromPileGroup(test.Env, test.TargetGroup, test.FirstTargetNode, test.MakeId(step),
                test.Data), NKikimrProto::OK);
        }
    }
}

Y_UNIT_TEST_SUITE(BridgeSyncerCopyEstimate) {
    Y_UNIT_TEST_TWIN(KeepWithoutDataDoesNotIncreaseEstimate, withBarriers) {
        using namespace NBridgeTest;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        auto group = GetGroupInfo(env, CreatePoolAndGetGroup(env));
        auto* state = group.MutableBridgeGroupState();
        const ui32 sourceGroup = state->GetPile(0).GetGroupId();
        const ui32 targetGroup = state->GetPile(1).GetGroupId();
        state->MutablePile(1)->SetStage(withBarriers ? NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP
            : NKikimrBridge::TGroupState::WRITE_KEEP);
        const auto info = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
        UNIT_ASSERT(info);

        constexpr ui64 tabletId = 100500;
        constexpr ui32 dataSize = 1024;
        const TLogoBlobID dataId(tabletId, 1, 1, 0, dataSize, 0);
        const TLogoBlobID keepOnlyId(tabletId, 1, 2, 0, 8192, 0);
        PutToPileGroup(env, sourceGroup, 1, dataId, TString(dataSize, 'x'));
        const auto kept = QueryPileGroup<TEvBlobStorage::TEvCollectGarbageResult>(env, sourceGroup, 1,
            NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(tabletId, 1, 1, 0, false, 0, 0,
                new TVector<TLogoBlobID>(1, keepOnlyId), nullptr, TInstant::Max(), false));
        UNIT_ASSERT_VALUES_EQUAL(kept->Status, NKikimrProto::OK);

        const auto index = QueryPileGroup<TEvBlobStorage::TEvAssimilateResult>(env, sourceGroup, 1,
            NActors::NewEvent<TEvBlobStorage::TEvAssimilate>(ui64(0), std::make_tuple(ui64(0), ui8(0)), std::nullopt, true, true));
        UNIT_ASSERT_VALUES_EQUAL(index->Status, NKikimrProto::OK);
        const auto flag = std::ranges::find(index->Blobs, keepOnlyId, &TEvBlobStorage::TEvAssimilateResult::TBlob::Id);
        UNIT_ASSERT(flag != index->Blobs.end());
        UNIT_ASSERT(flag->Keep);
        UNIT_ASSERT(!flag->HasData);

        auto stats = std::make_shared<NGroupSyncer::TSyncerDataStats>();
        TActorId syncer;
        std::unique_ptr<IEventHandle> completion;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Sender == syncer && ev->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType) {
                completion = std::move(ev);
                return false;
            }
            return true;
        };
        syncer = env.Runtime->Register(NGroupSyncer::CreateSyncerActor(info, TGroupId::FromValue(sourceGroup),
            TGroupId::FromValue(targetGroup), stats, nullptr), 1);
        WaitUntil(env, [&] { return bool(completion); }, "copy estimate scan");
        env.Runtime->FilterFunction = {};

        UNIT_ASSERT(!completion->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->ErrorReason);
        UNIT_ASSERT(stats->ScanFinished.load());
        UNIT_ASSERT_VALUES_EQUAL(stats->BytesToCopy.load(), dataId.BlobSize());
    }
}

Y_UNIT_TEST_SUITE(BridgeSyncerGeneration) {
    Y_UNIT_TEST_TWIN(InvalidSourceAssignmentFails, missingSource) {
        using namespace NBridgeTest;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        auto group = GetGroupInfo(env, CreatePoolAndGetGroup(env));
        if (!missingSource) {
            group.MutableBridgeGroupState()->MutablePile(0)->SetStage(NKikimrBridge::TGroupState::BLOCKS);
        }
        const auto info = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
        UNIT_ASSERT(info);
        const auto& state = group.GetBridgeGroupState();
        const TGroupId source = TGroupId::FromValue(missingSource ? 0 : state.GetPile(0).GetGroupId());
        const TGroupId target = TGroupId::FromValue(state.GetPile(1).GetGroupId());
        TActorId syncer;
        std::unique_ptr<IEventHandle> completion;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Sender == syncer && ev->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType) {
                completion = std::move(ev);
                return false;
            }
            return true;
        };
        syncer = env.Runtime->Register(NGroupSyncer::CreateSyncerActor(info, source, target,
            std::make_shared<NGroupSyncer::TSyncerDataStats>(), nullptr), 1);
        WaitUntil(env, [&] { return bool(completion); }, "invalid assignment completion");
        env.Runtime->FilterFunction = {};
        const auto& error = completion->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->ErrorReason;
        UNIT_ASSERT(error);
        UNIT_ASSERT_STRING_CONTAINS(*error, missingSource ? "source group not found" : "group is not synced");
    }

    Y_UNIT_TEST(LateCompletionWhileWaitingForNewConfiguration) {
        TestLateSyncerCompletion(ECompletionRace::NewGeneration);
    }

    Y_UNIT_TEST(LateCompletionFromReplacedActor) {
        TestLateSyncerCompletion(ECompletionRace::ReplacedActor);
    }

    Y_UNIT_TEST(RegistrationPreservesCompletedGeneration) {
        TestLateSyncerCompletion(ECompletionRace::ReregisterAfterCompletion);
    }

    Y_UNIT_TEST(ProgressAfterGroupGenerationChange) {
        using namespace NBridgeTest;
        TEnvironmentSetup env{{
            .NodeCount = 18,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = [](ui32 nodeId) { return GetConvertedClusterLocation(nodeId, true); },
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const auto initial = GetGroupInfo(env, groupId);
        const ui32 sourceGroupId = initial.GetBridgeGroupState().GetPile(0).GetGroupId();
        const ui32 targetGroupId = initial.GetBridgeGroupState().GetPile(1).GetGroupId();
        auto& runtime = env.Runtime;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> heldFinishes;
        THashSet<const IEventHandle*> released;
        std::optional<ui32> previousStageGeneration;
        const IEventHandle *injected = nullptr;
        TActorId progressSender;
        TActorId progressRecipient;
        runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (released.erase(ev.get()) || ev.get() == injected) {
                injected = nullptr;
                return true;
            }
            if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType &&
                    ev->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->TargetGroupId.GetRawId() == targetGroupId) {
                heldFinishes.emplace_back(nodeId, std::move(ev));
                return false;
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::TEvControllerUpdateSyncerState::EventType) {
                for (auto& syncer : *ev->Get<TEvBlobStorage::TEvControllerUpdateSyncerState>()->Record.MutableSyncers()) {
                    if (syncer.GetTargetGroupId() == targetGroupId) {
                        progressSender = ev->Sender;
                        progressRecipient = ev->GetRecipientRewrite();
                        if (previousStageGeneration == syncer.GetBridgeProxyGroupGeneration() && syncer.GetFinished()) {
                            syncer.SetBytesToCopy(100u << 20);
                            syncer.SetScanFinished(true);
                        }
                        return !previousStageGeneration || syncer.GetBridgeProxyGroupGeneration() <= *previousStageGeneration;
                    }
                }
            }
            return true;
        };
        SwitchBridgePileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        SwitchBridgePileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        for (;;) {
            WaitUntil(env, [&] { return !heldFinishes.empty(); }, "target syncer completion");
            const auto group = GetGroupInfo(env, groupId);
            const auto stage = group.GetBridgeGroupState().GetPile(1).GetStage();
            if (stage == NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA) {
                break;
            }
            if (stage == NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP) {
                previousStageGeneration = group.GetGroupGeneration();
            }
            for (auto& [nodeId, ev] : std::exchange(heldFinishes, {})) {
                released.insert(ev.get());
                runtime->Send(ev.release(), nodeId);
            }
        }
        env.Sim(TDuration::Seconds(11));
        UNIT_ASSERT(progressSender);
        const ui32 assignedNodeId = progressSender.NodeId();
        const auto before = GetGroupInfo(env, groupId);
        auto report = NKikimrBlobStorage::TEvControllerUpdateSyncerState::TSyncer();
        report.SetBridgeProxyGroupId(groupId);
        report.SetBridgeProxyGroupGeneration(before.GetGroupGeneration());
        report.SetSourceGroupId(sourceGroupId);
        report.SetTargetGroupId(targetGroupId);
        ui64 foundMiB = 90;
        auto sendProgress = [&](bool withCounters, ui64 copiedMiB = 0) {
            auto update = std::make_unique<TEvBlobStorage::TEvControllerUpdateSyncerState>();
            auto *item = update->Record.AddSyncers();
            item->CopyFrom(report);
            if (withCounters) {
                item->SetBlobsTotal(foundMiB);
                item->SetBytesToCopy(foundMiB << 20);
                item->SetScanFinished(false);
                item->SetBytesDone(copiedMiB << 20);
                item->SetBytesCopied(copiedMiB << 20);
                item->SetBlobsDone(copiedMiB);
                item->SetScannedItems(copiedMiB);
            }
            auto ev = IEventHandle::MakeUnique(progressRecipient, progressSender, update.release());
            injected = ev.get();
            runtime->Send(ev.release(), env.Settings.ControllerNodeId);
        };
        auto lastProgress = [&] {
            const auto info = QueryGroupSystemView(env, targetGroupId, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(info.GetBridgeSyncStage(), "WRITE_KEEP_BARRIER_DONOTKEEP_DATA");
            UNIT_ASSERT(info.HasBridgeSyncLastProgressTimestamp());
            return info.GetBridgeSyncLastProgressTimestamp();
        };
        auto checkEstimate = [&](ui64 remainingMiB, ui64 estimatedMiB, bool complete = false) {
            NKikimrBridge::TStorageQuery query;
            query.SetView(NKikimrBridge::TStorageQuery::DATABASES);
            query.SetGroupByStoragePool(true);
            query.SetStoragePool(env.StoragePoolName);
            query.SetPileName("pile_2");
            query.SetIncludeSyncMetrics(true);
            const auto result = QueryStorageDiagnostics(env, query);
            UNIT_ASSERT_C(result.GetStatus() == Ydb::StatusIds::SUCCESS, result.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetDatabases().databases_size(), 1, result.ShortDebugString());
            const auto& row = result.GetDatabases().databases(0);
            UNIT_ASSERT(row.has_remaining_bytes_complete());
            UNIT_ASSERT_VALUES_EQUAL(row.remaining_bytes_complete(), complete);
            UNIT_ASSERT_VALUES_EQUAL(row.remaining_bytes(), remainingMiB << 20);
            UNIT_ASSERT(row.has_copy_estimate());
            UNIT_ASSERT_VALUES_EQUAL(row.copy_estimate().remaining_bytes(), estimatedMiB << 20);
            const auto& nodes = row.copy_estimate().nodes();
            UNIT_ASSERT_VALUES_EQUAL(nodes.size(), 1);
            const auto node = nodes.find(assignedNodeId);
            UNIT_ASSERT(node != nodes.end());
            UNIT_ASSERT_VALUES_EQUAL(node->second.remaining_bytes(), estimatedMiB << 20);
        };
        checkEstimate(100, 100, true);
        sendProgress(true);
        const ui64 baselineProgress = lastProgress();
        sendProgress(true, 80);
        const ui64 oldProgress = lastProgress();
        UNIT_ASSERT_GT(oldProgress, baselineProgress);
        sendProgress(true, 80);
        checkEstimate(10, 20);
        const auto bytesCopied = GetServiceCounters(runtime->GetNode(env.Settings.ControllerNodeId)->AppData->Counters, "bridge")
            ->GetSubgroup("subsystem", "bsc")->GetSubgroup("pile", "pile_2")->GetSubgroup("database", env.StoragePoolName)
            ->GetSubgroup("storagePool", env.StoragePoolName)->GetCounter("SyncBytesCopied", true);
        const auto beforeRestart = bytesCopied->Val();

        ReassignOneDisk(env, targetGroupId);
        const auto after = GetGroupInfo(env, groupId);
        UNIT_ASSERT_GT(after.GetGroupGeneration(), before.GetGroupGeneration());
        const auto& oldPile = before.GetBridgeGroupState().GetPile(1);
        const auto& newPile = after.GetBridgeGroupState().GetPile(1);
        UNIT_ASSERT_VALUES_EQUAL(newPile.GetGroupId(), oldPile.GetGroupId());
        UNIT_ASSERT(newPile.GetStage() == oldPile.GetStage());
        UNIT_ASSERT_VALUES_EQUAL(newPile.GetBecameUnsyncedGeneration(), oldPile.GetBecameUnsyncedGeneration());
        WaitUntil(env, [&] {
            for (const auto& [nodeId, ev] : heldFinishes) {
                const auto *msg = ev->Get<NStorage::TEvNodeWardenNotifySyncerFinished>();
                if (msg->BridgeProxyGroupGeneration == after.GetGroupGeneration()) {
                    UNIT_ASSERT_VALUES_EQUAL(nodeId, assignedNodeId);
                    UNIT_ASSERT_VALUES_EQUAL(msg->SourceGroupId.GetRawId(), sourceGroupId);
                    return true;
                }
            }
            return false;
        }, "replacement syncer completion");
        report.SetBridgeProxyGroupGeneration(after.GetGroupGeneration());
        sendProgress(false);
        UNIT_ASSERT_VALUES_EQUAL(lastProgress(), oldProgress);
        foundMiB = 20;
        sendProgress(true, 10);
        UNIT_ASSERT_VALUES_EQUAL(lastProgress(), oldProgress);
        UNIT_ASSERT_VALUES_EQUAL(bytesCopied->Val(), beforeRestart + (10u << 20));
        checkEstimate(10, 10);
        sendProgress(true, 15);
        const ui64 newProgress = lastProgress();
        UNIT_ASSERT_GT(newProgress, oldProgress);
        for (ui64 copiedMiB : {15, 12, 15}) {
            sendProgress(true, copiedMiB);
            UNIT_ASSERT_VALUES_EQUAL(lastProgress(), newProgress);
        }
        checkEstimate(5, 5);
        sendProgress(true, 20);
        UNIT_ASSERT_GT(lastProgress(), newProgress);
        UNIT_ASSERT_VALUES_EQUAL(bytesCopied->Val(), beforeRestart + (20u << 20));
        runtime->FilterFunction = {};
    }

    // A stage change of one part bumps the generation of the whole group, and a syncer of another part can do nothing with
    // the old one. BSC has to tell its node without waiting for a report, which the syncer may have nothing to fill with.
    Y_UNIT_TEST(RunningSyncerLearnsNewGenerationAtOnce) {
        using namespace NBridgeTest;
        TEnvironmentSetup env{{
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const ui32 heldTarget = GetGroupInfo(env, groupId).GetBridgeGroupState().GetPile(2).GetGroupId();
        for (ui32 pile : {1, 2}) {
            SwitchBridgePileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
            WaitForPileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
        }
        env.Sim(TDuration::Seconds(10));

        // Syncers of the part in pile 2 never finish, and nodes of this pile don't report anything to BSC.
        constexpr ui32 firstNodeOfPile2 = 17;
        bool holding = true;
        ui32 firstAssigned = 0;
        ui32 lastFinished = 0;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> held;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (!holding) {
                return true;
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::TEvControllerNodeServiceSetUpdate::EventType) {
                for (const auto& syncer : ev->Get<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>()->Record.GetSyncers()) {
                    if (syncer.GetTargetGroupId() == heldTarget && !firstAssigned) {
                        firstAssigned = syncer.GetBridgeProxyGroupGeneration();
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::TEvControllerUpdateSyncerState::EventType &&
                    ev->Sender.NodeId() >= firstNodeOfPile2) {
                return false;
            } else if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType) {
                const auto *msg = ev->Get<NStorage::TEvNodeWardenNotifySyncerFinished>();
                if (msg->TargetGroupId.GetRawId() == heldTarget) {
                    lastFinished = msg->BridgeProxyGroupGeneration;
                    held.emplace_back(nodeId, std::move(ev));
                    return false;
                }
            }
            return true;
        };
        for (ui32 pile : {1, 2}) {
            SwitchBridgePileState(env, pile, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        }
        WaitUntil(env, [&] { return firstAssigned && lastFinished > firstAssigned; }, "syncer running with new generation",
            TDuration::Seconds(1), 120);

        holding = false;
        env.Runtime->FilterFunction = {};
        for (auto& [nodeId, ev] : held) {
            env.Runtime->Send(ev.release(), nodeId);
        }
        const TActorId sender = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        for (ui32 nodeId = firstNodeOfPile2; nodeId <= 24; ++nodeId) { // the nodes repeat what they couldn't report
            env.Runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(nodeId), sender,
                NActors::NewEvent<TEvTabletPipe::TEvClientDestroyed>(env.TabletId, NActors::TActorId{}, NActors::TActorId{})), nodeId);
        }
        for (ui32 pile : {1, 2}) {
            WaitForPileState(env, pile, NKikimrBridge::TClusterState::SYNCHRONIZED);
        }
    }

    // A list of syncers of the previous BSC instance comes when the node runs the syncers assigned by the current one.
    // The node would stop them and ignore their completions, while BSC would wait for those completions.
    Y_UNIT_TEST(LateSyncersFromPreviousController) {
        using namespace NBridgeTest;
        THeldSyncersEnv test;
        auto& env = test.Env;
        std::set<ui32> hostingNodes;
        for (const auto& [nodeId, numSyncers] : test.NumNodeSyncers) {
            if (numSyncers) {
                hostingNodes.insert(nodeId);
            }
        }
        std::set<ui32> registeredNodes;
        ui32 generation = 0;
        test.OnUpdate = [&](ui32 nodeId, const auto& record) {
            if (record.GetComprehensive()) { // only the new instance sends these from now on
                registeredNodes.insert(nodeId);
                generation = record.GetControllerGeneration();
            }
        };
        env.RebootTablet(env.TabletId);
        WaitUntil(env, [&] { return std::ranges::includes(registeredNodes, hostingNodes); }, "registration at the new instance",
            TDuration::Seconds(1));
        test.OnUpdate = {};
        UNIT_ASSERT(generation);

        const TActorId sender = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        for (ui32 nodeId : hostingNodes) {
            auto update = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>();
            update->Record.SetControllerGeneration(generation - 1);
            update->Record.SetUpdateSyncers(true);
            env.Runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(nodeId), sender, update.release()), nodeId);
        }
        env.Sim(TDuration::Seconds(1));

        test.ReleaseHeldSyncers();
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
    }

    // the reply to the commit of the static part as SYNCED comes by another path than configs do, so the config with the
    // part SYNCED and even the one resetting it again (the pile goes out) may come first; the reply then belongs to the
    // syncer entry that is gone and must not touch the new one
    Y_UNIT_TEST(StaticCommitReplyAfterReset) {
        using namespace NBridgeTest;

        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        TDataChecker checker(env);
        checker.Write(groupId);

        auto isBsc = [&](const TActorId& actorId) {
            IActor *actor = env.Runtime->GetActor(actorId);
            return actor && TypeName(*actor).Contains("TBlobStorageController");
        };
        bool holding = true;
        THashSet<ui64> syncedCommitCookies;
        std::vector<std::tuple<ui32, std::unique_ptr<IEventHandle>>> held;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRoot::EventType && isBsc(ev->Sender)) {
                const auto& record = ev->Get<NStorage::TEvNodeConfigInvokeOnRoot>()->Record;
                if (record.HasUpdateBridgeGroupInfo()) {
                    const auto& state = record.GetUpdateBridgeGroupInfo().GetBridgeGroupInfo().GetBridgeGroupState();
                    const auto *pile = NBridge::GetGroupPile(state, TBridgePileId::FromPileIndex(1));
                    if (pile && pile->GetStage() == NKikimrBridge::TGroupState::SYNCED) {
                        syncedCommitCookies.insert(ev->Cookie);
                    }
                }
            } else if (holding && ev->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRootResult::EventType &&
                    syncedCommitCookies.contains(ev->Cookie) && isBsc(ev->GetRecipientRewrite())) {
                held.emplace_back(nodeId, std::move(ev));
                return false;
            }
            return true;
        };

        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(10));
        checker.Write(groupId);
        RejoinPile(env, 1); // the static part gets SYNCED while BSC doesn't know its commit has finished
        UNIT_ASSERT(!held.empty());

        // the pile goes out again, its static part gets reset and BSC makes new syncer entry for it
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(10));

        holding = false;
        for (auto& [nodeId, ev] : std::exchange(held, {})) {
            env.Runtime->Send(ev.release(), nodeId);
        }
        env.Sim(TDuration::Seconds(10));

        checker.Write(groupId);
        RejoinPile(env, 1);
        checker.CheckAll();
        CheckPileData(env, checker, 1, 9);
    }

    // BSC doesn't check piles to sync while it notifies distconf of a synced pile, and the check requested meanwhile (here
    // by the other pile coming back) must run once the notification is answered: it is the check that resets the parts
    // of the pile coming back, and nothing else makes it run on a quiet cluster
    Y_UNIT_TEST(RecheckAfterSyncNotification) {
        using namespace NBridgeTest;

        TEnvironmentSetup env{{
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        TDataChecker checker(env);
        checker.Write(groupId);
        for (ui32 pile : {1, 2}) {
            SwitchPileState(env, pile, NKikimrBridge::TClusterState::DISCONNECTED);
        }
        env.Sim(TDuration::Seconds(10));
        checker.Write(groupId);

        auto isBsc = [&](const TActorId& actorId) {
            IActor *actor = env.Runtime->GetActor(actorId);
            return actor && TypeName(*actor).Contains("TBlobStorageController");
        };
        bool holding = true;
        THashSet<ui64> notifyCookies;
        std::vector<std::tuple<ui32, std::unique_ptr<IEventHandle>>> held;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRoot::EventType && isBsc(ev->Sender)) {
                const auto& record = ev->Get<NStorage::TEvNodeConfigInvokeOnRoot>()->Record;
                if (record.HasNotifyBridgeSyncFinished()) {
                    const auto& cmd = record.GetNotifyBridgeSyncFinished();
                    using T = std::decay_t<decltype(cmd)>;
                    if (cmd.GetBSC() && TBridgePileId::FromProto(&cmd, &T::GetBridgePileId) ==
                            TBridgePileId::FromPileIndex(1)) {
                        notifyCookies.insert(ev->Cookie);
                    }
                }
            } else if (holding && ev->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRootResult::EventType &&
                    notifyCookies.contains(ev->Cookie) && isBsc(ev->GetRecipientRewrite())) {
                held.emplace_back(nodeId, std::move(ev));
                return false;
            }
            return true;
        };

        SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        WaitUntil(env, [&] { return !held.empty(); }, "BSC notification of pile 1 synced", TDuration::Seconds(1), 300);

        // pile 2 comes back while BSC waits for the answer to the notification
        SwitchPileState(env, 2, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        WaitForPileState(env, 2, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);
        env.Sim(TDuration::Seconds(10));

        holding = false;
        for (auto& [nodeId, ev] : std::exchange(held, {})) {
            env.Runtime->Send(ev.release(), nodeId);
        }
        env.Runtime->FilterFunction = {};
        WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        WaitForPileState(env, 2, NKikimrBridge::TClusterState::SYNCHRONIZED);
        checker.CheckAll();
        CheckPileData(env, checker, 2, 17);
    }
}
