#include "hive_impl.h"
#include "hive_log.h"
#include <ydb/core/base/counters.h>
#include <ydb/core/base/mon_auth.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/protos/counters_hive.pb.h>
#include <ydb/core/protos/node_broker.pb.h>
#include <ydb/core/util/tuples.h>
#include <ydb/library/yverify_stream/yverify_stream.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <library/cpp/random_provider/random_provider.h>
#include <library/cpp/time_provider/time_provider.h>
#include <util/generic/array_ref.h>
#include <cmath>
#include <util/generic/strbuf.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

Y_DECLARE_OUT_SPEC(inline, TArrayRef<const NKikimrHive::TDataCentersGroup*>, out, vec) {
    out << '[';
    for (auto it = vec.begin(); it != vec.end(); ++it) {
        if (it != vec.begin())
            out << ';';
        out << (*it)->ShortDebugString();
    }
    out << ']';
}

Y_DECLARE_OUT_SPEC(inline, TArrayRef<const NKikimr::TSubDomainKey>, out, vec) {
    out << '[' << JoinSeq(',', vec) << ']';
}

namespace NKikimr {
namespace NHive {

void THive::Handle(TEvHive::TEvCreateTablet::TPtr& ev) {
    NKikimrHive::TEvCreateTablet& rec = ev->Get()->Record;
    if (rec.HasOwner() && rec.HasOwnerIdx() && rec.HasTabletType() && rec.BindedChannelsSize() != 0) {
        YDB_LOG_DEBUG("Handle TEvHive::TEvCreateTablet:",
            {"logPrefix", GetLogPrefix()},
            {"tabletType", rec.GetTabletType()},
            {"owner", rec.GetOwner()},
            {"ownerIdx", rec.GetOwnerIdx()});
        Execute(CreateCreateTablet(std::move(rec), ev->Sender, ev->Cookie));
    } else {
        YDB_LOG_ERROR("Handle TEvHive::TEvCreateTablet: invalid arguments",
            {"logPrefix", GetLogPrefix()},
            {"record", rec.DebugString()});
        THolder<TEvHive::TEvCreateTabletReply> reply = MakeHolder<TEvHive::TEvCreateTabletReply>();
        reply->Record.SetStatus(NKikimrProto::EReplyStatus::ERROR);
        reply->Record.SetErrorReason(NKikimrHive::EErrorReason::ERROR_REASON_INVALID_ARGUMENTS);
        if (rec.HasOwner()) {
            reply->Record.SetOwner(rec.GetOwner());
        }
        if (rec.HasOwnerIdx()) {
            reply->Record.SetOwnerIdx(rec.GetOwnerIdx());
        }
        Send(ev->Sender, reply.Release(), 0, ev->Cookie);
    }
}

void THive::Handle(TEvHive::TEvAdoptTablet::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvAdoptTablet:",
        {"logPrefix", GetLogPrefix()});
    NKikimrHive::TEvAdoptTablet& rec = ev->Get()->Record;
    Y_ABORT_UNLESS(rec.HasOwner() && rec.HasOwnerIdx() && rec.HasTabletType());
    Execute(CreateAdoptTablet(rec, ev->Sender, ev->Cookie));
}

void THive::Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
    TEvTabletPipe::TEvClientConnected *msg = ev->Get();
    if (msg->Status != NKikimrProto::OK) {
        Requests.FinishRequests(msg->ClientId);
    }
    if (msg->ClientId == BSControllerPipeClient && msg->Status != NKikimrProto::OK) {
        RestartBSControllerPipe();
        return;
    }
    if (msg->ClientId == RootHivePipeClient && msg->Status != NKikimrProto::OK) {
        RestartRootHivePipe();
        return;
    }
    if (msg->ClientId == ConsolePipeClient && msg->Status != NKikimrProto::OK) {
        ConsolePipeClient = TActorId();
        return;
    }
    if (msg->Status != NKikimrProto::OK) {
        for (auto& [_, domain] : Domains) {
            if (domain.HivePipeClient == msg->ClientId) {
                RetryTenantShrinks(domain);
                return;
            }
        }
    }
    if (!PipeClientCache->OnConnect(ev)) {
        YDB_LOG_ERROR("Handle TEvTabletPipe::TEvClientConnected: failed to connect to remote tablet",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", ev->Get()->TabletId},
            {"hiveTabletId", TabletID()});
        RestartPipeTx(ev->Get()->TabletId);
    } else {
        YDB_LOG_DEBUG("Handle TEvTabletPipe::TEvClientConnected: connected to remote tablet",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", ev->Get()->TabletId},
            {"hiveTabletId", TabletID()});
    }
}

void THive::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
    TEvTabletPipe::TEvClientDestroyed *msg = ev->Get();
    Requests.FinishRequests(msg->ClientId);
    if (msg->ClientId == BSControllerPipeClient) {
        RestartBSControllerPipe();
        return;
    }
    if (msg->ClientId == RootHivePipeClient) {
        RestartRootHivePipe();
        return;
    }
    if (msg->ClientId == ConsolePipeClient) {
        ConsolePipeClient = TActorId();
        return;
    }
    for (auto& [_, domain] : Domains) {
        if (domain.HivePipeClient == msg->ClientId) {
            RetryTenantShrinks(domain);
            return;
        }
    }
    YDB_LOG_DEBUG("Handle TEvTabletPipe::TEvClientDestroyed: client pipe to remote tablet reset",
        {"logPrefix", GetLogPrefix()},
        {"tabletId", ev->Get()->TabletId},
        {"hiveTabletId", TabletID()});
    PipeClientCache->OnDisconnect(ev);
    RestartPipeTx(ev->Get()->TabletId);
}

void THive::RestartPipeTx(ui64 tabletId) {
    for (auto txid : PipeTracker.FindTx(tabletId)) {
        YDB_LOG_DEBUG("RestartPipeTx: pipe reset caused transaction restart",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tabletId},
            {"txId", txid},
            {"hiveTabletId", TabletID()});
        // TODO: restart all the dependent transactions
    }
}

bool THive::TryToDeleteNode(TNodeInfo* node) {
    if (node->CanBeDeleted(TActivationContext::Now())) {
        RecordNodeEvent(*node, EHiveEventType::Deleted, EHiveEventReason::NodeExpired,
            TStringBuilder() << "lastAlive=" << TInstant::MilliSeconds(node->Statistics.GetLastAliveTimestamp())
                << " nodeDeletePeriod=" << GetNodeDeletePeriod());
        if (node->Down) {
            UpdateCounterNodesDown(-1);
        }
        DeleteNode(node->Id);
        return true;
    }
    if (!node->DeletionScheduled) {
        YDB_LOG_DEBUG("TryToDeleteNode: waiting to delete node",
            {"logPrefix", GetLogPrefix()},
            {"nodeId", node->Id},
            {"nodeDeletePeriod", GetNodeDeletePeriod()});
        if (LoadSideEffects) {
            LoadSideEffects->Schedule(GetNodeDeletePeriod(), NActors::NewEvent<TEvPrivate::TEvDeleteNode>(node->Id));
        } else {
            Schedule(GetNodeDeletePeriod(), NActors::NewEvent<TEvPrivate::TEvDeleteNode>(node->Id));
        }
        node->DeletionScheduled = true;
    }
    return false;
}

void THive::Handle(TEvTabletPipe::TEvServerConnected::TPtr& ev) {
    if (ev->Get()->TabletId == TabletID()) {
        YDB_LOG_TRACE("Handle TEvTabletPipe::TEvServerConnected:",
            {"logPrefix", GetLogPrefix()},
            {"clientId", ev->Get()->ClientId},
            {"serverId", ev->Get()->ServerId});
        TNodeInfo& node = GetNode(ev->Get()->ClientId.NodeId());
        node.PipeServers.emplace_back(ev->Get()->ServerId);
    }
}

void THive::Handle(TEvTabletPipe::TEvServerDisconnected::TPtr& ev) {
    if (ev->Get()->TabletId == TabletID()) {
        YDB_LOG_TRACE("Handle TEvTabletPipe::TEvServerDisconnected:",
            {"logPrefix", GetLogPrefix()},
            {"clientId", ev->Get()->ClientId},
            {"serverId", ev->Get()->ServerId});
        auto nodeId = ev->Get()->ClientId.NodeId();
        TNodeInfo* node = FindNode(nodeId);
        if (node != nullptr) {
            Erase(node->PipeServers, ev->Get()->ServerId);
            if (node->PipeServers.empty() && node->IsUnknown()) {
                ObjectDistributions.RemoveNode(*node);
                if (TryToDeleteNode(node)) {
                    Execute(CreateDeleteNode(nodeId));
                }
            }
        }
    }
}

void THive::Handle(TEvLocal::TEvRegisterNode::TPtr& ev) {
    NKikimrLocal::TEvRegisterNode& record = ev->Get()->Record;
    if (record.GetHiveId() == TabletID()) {
        const TActorId &local = ev->Sender;
        YDB_LOG_DEBUG("Handle TEvLocal::TEvRegisterNode:",
            {"logPrefix", GetLogPrefix()},
            {"senderId", ev->Sender},
            {"record", record.ShortDebugString()});
        Send(GetNameserviceActorId(), NActors::NewEvent<TEvInterconnect::TEvGetNode>(ev->Sender.NodeId()));
        Execute(CreateRegisterNode(local, std::move(record)));
    } else {
        YDB_LOG_WARN("Handle TEvLocal::TEvRegisterNode: incorrect hive id",
            {"logPrefix", GetLogPrefix()},
            {"senderId", ev->Sender},
            {"record", record.ShortDebugString()});
    }
}

bool THive::OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext& ctx) {
    if (!Executor() || !Executor()->GetStats().IsActive)
        return false;

    if (!ev)
        return true;

    if (!IsTabletDevUiAccessAllowed(
            AppData(ctx),
            ev->Get()->PathInfo(),
            ev->Get()->GetUserToken(),
            /*isMonitoringDevUiRequest=*/false))
    {
        ctx.Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes(NMonitoring::HTTPFORBIDDEN));
        return true;
    }

    CreateEvMonitoring(ev, ctx);
    return true;
}

void THive::Handle(TEvHive::TEvStopTablet::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvStopTablet:",
        {"logPrefix", GetLogPrefix()});
    NKikimrHive::TEvStopTablet& rec = ev->Get()->Record;
    const TActorId actorToNotify = rec.HasActorToNotify() ? ActorIdFromProto(rec.GetActorToNotify()) : ev->Sender;
    if (rec.HasTabletID()) {
        Execute(CreateStopTablet(rec.GetTabletID(), actorToNotify));
    } else {
        if (!(rec.HasTabletID())) {
            YDB_LOG_ERROR("Handle TEvHive::TEvStopTablet: tablet id not specified",
                {"logPrefix", GetLogPrefix()},
                {"record", rec.ShortDebugString()});
        }
        Send(actorToNotify, new TEvHive::TEvStopTabletResult(NKikimrProto::ERROR, 0), 0, ev->Cookie);
    }
}

void THive::Handle(TEvHive::TEvDeleteTablet::TPtr& ev) {
    Execute(CreateDeleteTablet(ev));
}

void THive::Handle(TEvHive::TEvDeleteOwnerTablets::TPtr& ev) {
    Execute(CreateDeleteOwnerTablets(ev));
}

void THive::DeleteTabletWithoutStorage(TLeaderTabletInfo* tablet) {
    if (!(tablet->IsDeleting())) {
        YDB_LOG_ERROR("DeleteTabletWithoutStorage: tablet is not in deleting state",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tablet->Id});
    }
    if (!(tablet->TabletStorageInfo->Channels.empty() || tablet->TabletStorageInfo->Channels[0].History.empty())) {
        YDB_LOG_ERROR("DeleteTabletWithoutStorage: tablet still has storage history",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tablet->Id});
    }

    // Tablet has no storage, so there's nothing to block or delete
    // Simulate a response from CreateTabletReqDelete as if all steps have been completed
    Send(SelfId(), NActors::NewEvent<TEvTabletBase::TEvDeleteTabletResult>(NKikimrProto::OK, tablet->Id));
}

void THive::DeleteTabletWithoutStorage(TLeaderTabletInfo* tablet, TSideEffects& sideEffects) {
    if (!(tablet->IsDeleting())) {
        YDB_LOG_ERROR("DeleteTabletWithoutStorage: tablet is not in deleting state",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tablet->Id});
    }
    if (!(tablet->TabletStorageInfo->Channels.empty() || tablet->TabletStorageInfo->Channels[0].History.empty())) {
        YDB_LOG_ERROR("DeleteTabletWithoutStorage: tablet still has storage history",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tablet->Id});
    }

    // Tablet has no storage, so there's nothing to block or delete
    // Simulate a response from CreateTabletReqDelete as if all steps have been completed
    sideEffects.Send(SelfId(), NActors::NewEvent<TEvTabletBase::TEvDeleteTabletResult>(NKikimrProto::OK, tablet->Id));
}

TInstant THive::GetAllowedBootingTime() {
    YDB_LOG_DEBUG("GetAllowedBootingTime: nodes connected vs expected",
        {"logPrefix", GetLogPrefix()},
        {"aliveNodes", AliveNodes},
        {"expectedNodes", ExpectedNodes});
    if (AliveNodes == 0) {
        return TInstant::Max();
    }
    TInstant result = LastConnect + MaxTimeBetweenConnects * std::max<i64>(static_cast<i64>(ExpectedNodes) - static_cast<i64>(AliveNodes), 1);
    if (AliveNodes < ExpectedNodes) {
        result = std::max(result, StartTime() + GetWarmUpBootWaitingPeriod());
    }
    result = std::min(result, StartTime() + GetMaxWarmUpPeriod());
    return result;
}

void THive::ExecuteProcessBootQueue(NIceDb::TNiceDb&, TSideEffects& sideEffects) {
    TInstant now = TActivationContext::Now();
    if (WarmUp) {
        TInstant allowed = GetAllowedBootingTime();
        if (now < allowed) {
            YDB_LOG_DEBUG("ProcessBootQueue: waiting for warmup period",
                {"logPrefix", GetLogPrefix()},
                {"allowedBootTime", allowed},
                {"now", now});
            ProcessBootQueueScheduled = false;
            PostponeProcessBootQueue(allowed - now);
            return;
        }
    }
    YDB_LOG_DEBUG("Handle TEvPrivate::TEvProcessBootQueue:",
        {"logPrefix", GetLogPrefix()},
        {"bootQueueSize", BootQueue.BootQueue.size()});
    THPTimer bootQueueProcessingTimer;
    if (ProcessWaitQueueScheduled) {
        YDB_LOG_DEBUG("ProcessBootQueue: processing wait queue",
            {"logPrefix", GetLogPrefix()},
            {"waitQueueSize", BootQueue.WaitQueue.size()});
        BootQueue.IncludeWaitQueue();
        ProcessWaitQueueScheduled = false;
    }
    ProcessBootQueueScheduled = false;
    ui64 processedItems = 0;
    ui64 tabletsStarted = 0;
    TInstant postponedStart;
    TStackVec<TBootQueue::TBootQueueRecord> delayedTablets;
    std::vector<TBootQueue::TBootQueueRecord> waitingTablets;
    waitingTablets.reserve(std::min<size_t>(BootQueue.Size(), GetMaxBootBatchSize()));
    while (!BootQueue.Empty() && processedItems < GetMaxBootBatchSize()) {
        TBootQueue::TBootQueueRecord record = BootQueue.PopFromBootQueue();
        YDB_LOG_TRACE("ProcessBootQueue: tablet has priority",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", record.TabletId},
            {"followerId", record.FollowerId},
            {"priority", record.Priority});
        ++processedItems;
        TTabletInfo* tablet = FindTablet(record.TabletId, record.FollowerId);
        if (tablet == nullptr) {
            continue;
        }
        tablet->InWaitQueue = false;
        if (tablet->IsAlive()) {
            YDB_LOG_DEBUG("ProcessBootQueue: tablet already alive, skipping",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", record.TabletId});
            continue;
        }
        if (tablet->IsReadyToStart(now)) {
            TBestNodeResult bestNodeResult = FindBestNode(*tablet, {.SuggestedNodeId = record.SuggestedNodeId});
            if (std::holds_alternative<TNodeInfo*>(bestNodeResult)) {
                if (tablet->InitiateStart(std::get<TNodeInfo*>(bestNodeResult))) {
                    ++tabletsStarted;
                    continue;
                }
            } else {
                if (std::holds_alternative<TTooManyTabletsStarting>(bestNodeResult)) {
                    delayedTablets.push_back(record);
                    break;
                } else {
                    if (std::holds_alternative<TNotEnoughResources>(bestNodeResult)) {
                        NotEnoughResources = true;
                    }
                    tablet->NotifyOnRestart("boot delay", sideEffects);
                    waitingTablets.push_back(record); // waiting for new node
                    tablet->InWaitQueue = true;
                    continue;
                }
            }
        } else {
            TInstant tabletPostponedStart = tablet->PostponedStart;
            YDB_LOG_DEBUG("ProcessBootQueue: tablet has postponed start",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", record.TabletId},
                {"tabletPostponedStart", tabletPostponedStart});
            if (tabletPostponedStart > now) {
                if (postponedStart) {
                    postponedStart = std::min(postponedStart, tabletPostponedStart);
                } else {
                    postponedStart = tabletPostponedStart;
                }
            }
        }
        if (tablet->IsBooting()) {
            record.Priority -= 1;
            delayedTablets.push_back(record);
        } else if (!(tablet->IsLeader() && tablet->AsLeader().IsBootingSuppressed())) {
            tablet->InitiateStop(sideEffects, EHiveEventReason::BootQueue);
        }
    }
    if (waitingTablets.size() == processedItems || BootQueue.WaitQueue.empty()) {
        BootQueue.ExcludeWaitQueue();
    }
    for (const auto& record : delayedTablets) {
        BootQueue.AddToBootQueue(record);
    }
    for (auto& record : waitingTablets) {
        BootQueue.AddToWaitQueue(record);
    }
    if (TabletCounters != nullptr) {
        UpdateCounterBootQueueSize(BootQueue.BootQueue.size());
        TabletCounters->Simple()[NHive::COUNTER_WAITQUEUE_SIZE].Set(BootQueue.WaitQueue.size());
        TabletCounters->Cumulative()[NHive::COUNTER_BOOTQUEUE_PROCESSED].Increment(1);
        TabletCounters->Cumulative()[NHive::COUNTER_BOOTQUEUE_TIME].Increment(ui64(1000000. * bootQueueProcessingTimer.PassedReset()));
    }
    if (BootQueue.BootQueue.empty()) {
        YDB_LOG_DEBUG("ProcessBootQueue: boot queue empty",
            {"logPrefix", GetLogPrefix()},
            {"waitQueueSize", BootQueue.WaitQueue.size()});
    }
    if (processedItems > 0) {
        if (tabletsStarted > 0) {
            WarmUp = false;
        }
        if (processedItems == delayedTablets.size() && postponedStart < now) {
            YDB_LOG_DEBUG("ProcessBootQueue: throttling boot queue",
                {"logPrefix", GetLogPrefix()},
                {"bootQueueSize", BootQueue.BootQueue.size()});
            return;
        }
        if (processedItems == GetMaxBootBatchSize() && !BootQueue.Empty()) {
            YDB_LOG_DEBUG("ProcessBootQueue: rescheduling",
                {"logPrefix", GetLogPrefix()});
            ProcessBootQueue();
        } else if (postponedStart > now) {
            YDB_LOG_DEBUG("ProcessBootQueue: postponing",
                {"logPrefix", GetLogPrefix()});
            PostponeProcessBootQueue(postponedStart - now);
        }
    }
}

void THive::HandleInit(TEvPrivate::TEvProcessBootQueue::TPtr&) {
    YDB_LOG_WARN("HandleInit TEvPrivate::TEvProcessBootQueue: received while in StateInit",
        {"logPrefix", GetLogPrefix()});
    Schedule(TDuration::Seconds(1), NActors::NewEvent<TEvPrivate::TEvProcessBootQueue>());
}

void THive::Handle(TEvPrivate::TEvProcessBootQueue::TPtr& ev) {
    YDB_LOG_TRACE("Handle TEvPrivate::TEvProcessBootQueue: executing",
        {"logPrefix", GetLogPrefix()});
    if (ev->Get()->ProcessWaitQueue) {
        ProcessWaitQueue();
    }
    Execute(CreateProcessBootQueue());
}

void THive::Handle(TEvPrivate::TEvPostponeProcessBootQueue::TPtr&) {
    YDB_LOG_DEBUG("Handle TEvPrivate::TEvPostponeProcessBootQueue:",
        {"logPrefix", GetLogPrefix()});
    ProcessBootQueuePostponed = false;
    ProcessBootQueue();
}

void THive::ProcessBootQueue() {
    YDB_LOG_DEBUG("ProcessBootQueue:",
        {"logPrefix", GetLogPrefix()},
        {"bootQueueSize", BootQueue.BootQueue.size()});
    if (!ProcessBootQueueScheduled) {
        YDB_LOG_TRACE("ProcessBootQueue: sending event",
            {"logPrefix", GetLogPrefix()});
        ProcessBootQueueScheduled = true;
        Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvProcessBootQueue>());
    }
}

void THive::PostponeProcessBootQueue(TDuration after) {
    TInstant postponeUntil = TActivationContext::Now() + after;
    if (!ProcessBootQueuePostponed || postponeUntil < ProcessBootQueuePostponedUntil) {
        YDB_LOG_DEBUG("PostponeProcessBootQueue:",
            {"logPrefix", GetLogPrefix()},
            {"duration", after});
        ProcessBootQueuePostponed = true;
        ProcessBootQueuePostponedUntil = postponeUntil;
        Schedule(after, NActors::NewEvent<TEvPrivate::TEvPostponeProcessBootQueue>());
    }
}

void THive::ProcessWaitQueue() {
    if (LoadSideEffects) {
        LoadSideEffects->WaitQueueRequested = true;
        return;
    }
    YDB_LOG_DEBUG("ProcessWaitQueue:",
        {"logPrefix", GetLogPrefix()},
        {"waitQueueSize", BootQueue.WaitQueue.size()});
    ProcessWaitQueueScheduled = true;
    ProcessBootQueue();
}

void THive::AddToBootQueue(TTabletInfo* tablet, TNodeId node) {
    tablet->UpdateWeight();
    tablet->BootState = BootStateBooting;
    BootQueue.AddToBootQueue(*tablet, node);
    UpdateCounterBootQueueSize(BootQueue.BootQueue.size());
}

void THive::Handle(TEvPrivate::TEvProcessPendingOperations::TPtr&) {
    YDB_LOG_DEBUG("Handle TEvPrivate::TEvProcessPendingOperations:",
        {"logPrefix", GetLogPrefix()});
}

void THive::Handle(TEvPrivate::TEvBalancerOut::TPtr&) {
    YDB_LOG_DEBUG("Handle TEvPrivate::TEvBalancerOut:",
        {"logPrefix", GetLogPrefix()});
}


void THive::Handle(TEvPrivate::TEvStartStorageBalancer::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvPrivate::TEvStartStorageBalancer:",
        {"logPrefix", GetLogPrefix()});
    StartHiveStorageBalancer(std::move(ev->Get()->Settings));
}

void THive::Handle(TEvHive::TEvBootTablet::TPtr& ev) {
    TTabletId tabletId = ev->Get()->Record.GetTabletID();
    TTabletInfo* tablet = FindTablet(tabletId);
    Y_ABORT_UNLESS(tablet != nullptr);
    if (tablet->IsReadyToBoot()) {
        tablet->InitiateBoot();
    }
}

static bool IsBackupPile(const TBridgeInfo::TPile& pile) {
    return !pile.IsFreeSlot && pile.Type == NKikimrBridge::BACKUP;
}

std::unordered_set<TTabletId> THive::UpdateStoragePool(TStoragePoolInfo& pool,
        const google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TGroupMetrics::TGroupParameters>& groups,
        ui64 replyRevision) {
    pool.RefreshRevision = replyRevision;
    pool.BackupPileAddedGeneration = 0;
    std::unordered_set<TStorageGroupId> removedGroups;
    for (const auto& [id, _] : pool.Groups) {
        removedGroups.insert(id);
    }
    for (const auto& group : groups) {
        removedGroups.erase(group.GetGroupID());
        pool.UpdateStorageGroup(group.GetGroupID(), group);
        if (BridgeInfo && !pool.BackupPileAddedGeneration) {
            const auto pileId = TBridgePileId::FromProto(&group, &NKikimrBlobStorage::TGroupMetrics::TGroupParameters::GetBackupPileId);
            if (const auto* pile = BridgeInfo->FindPile(pileId); pile && IsBackupPile(*pile)) {
                pool.BackupPileAddedGeneration = pile->AddedGeneration;
            }
        }
    }
    for (TStorageGroupId groupId : removedGroups) {
        pool.RemoveUnreportedGroup(groupId);
    }
    if (groups.empty()) {
        // Keep pending assignments and shrink requests waiting for a usable pool.
        pool.Invalidate();
        if (!pool.ResumeShrinkOnRefresh) {
            pool.GroupsToRemove.clear();
        }
        return {};
    }
    std::erase_if(pool.GroupsToRemove, [&](TStorageGroupId id) {
        const auto it = pool.Groups.find(id);
        return it == pool.Groups.end() || !it->second.IsReported();
    });
    pool.ConfigurationGeneration = ConfigurationGeneration;
    pool.SetAsFresh();
    auto tablets = pool.PullWaitingTablets();
    if (pool.ResumeShrinkOnRefresh) {
        StartShrinkPool(pool);
    }
    if (pool.ShrinkRequest) {
        Execute(CreateShrinkPool(std::move(pool.ShrinkRequest)));
    }
    return tablets;
}

void THive::Handle(TEvBlobStorage::TEvControllerSelectGroupsResult::TPtr& ev) {
    Requests.FinishRequest(ev->Cookie);
    const auto request = StoragePoolRequests.extract(ev->Cookie);
    if (request.empty() || request.mapped().BackupPileRevision != BackupPileRevision) {
        return;
    }
    NKikimrBlobStorage::TEvControllerSelectGroupsResult& rec = ev->Get()->Record;
    if (rec.GetStatus() == NKikimrProto::OK) {
        YDB_LOG_DEBUG("THive::Handle TEvControllerSelectGroupsResult: success",
            {"logPrefix", GetLogPrefix()},
            {"rec", rec.ShortDebugString()});
        if (rec.MatchingGroupsSize() == request.mapped().Pools.size()) {
            TVector<TTabletId> tablets;
            for (size_t index = 0; index < rec.MatchingGroupsSize(); ++index) {
                const auto& groups = rec.GetMatchingGroups(index).GetGroups();
                auto& pool = GetStoragePool(request.mapped().Pools[index]);
                auto waiting = UpdateStoragePool(pool, groups, request.mapped().ReplyRevision);
                tablets.insert(tablets.end(), waiting.begin(), waiting.end());
            }
            std::sort(tablets.begin(), tablets.end());
            tablets.erase(std::unique(tablets.begin(), tablets.end()), tablets.end());
            for (TTabletId tabletId : tablets) {
                TLeaderTabletInfo* tablet = FindTablet(tabletId);
                if (!tablet) {
                    YDB_LOG_ERROR("THive::Handle TEvControllerSelectGroupsResult: tablet not found",
                        {"logPrefix", GetLogPrefix()},
                        {"tabletId", tabletId});
                } else {
                    Execute(CreateUpdateTabletGroups(tabletId));
                }
            }
            if (tablets.empty()) {
                ProcessStorageBalancer();
            }
        } else {
            YDB_LOG_ERROR("THive::Handle TEvControllerSelectGroupsResult: obsolete BSC response",
                {"logPrefix", GetLogPrefix()});
        }
    } else {
        YDB_LOG_ERROR("THive::Handle TEvControllerSelectGroupsResult: request failed",
            {"logPrefix", GetLogPrefix()},
            {"status", rec.GetStatus()});
    }
}

void THive::Handle(TEvLocal::TEvTabletStatus::TPtr& ev) {
    TNodeId nodeId = ev->Sender.NodeId();
    TNodeInfo* node = FindNode(nodeId);
    if (node != nullptr) {
        if (node->IsDisconnected()) {
            YDB_LOG_WARN("Handle TEvLocal::TEvTabletStatus: node disconnected, reconnecting",
                {"logPrefix", GetLogPrefix()},
                {"nodeId", nodeId});
            node->SendReconnect(ev->Sender);
            return;
        }
    }
    TEvLocal::TEvTabletStatus* msg = ev->Get();
    NKikimrLocal::TEvTabletStatus& record = msg->Record;
    YDB_LOG_DEBUG("Handle TEvLocal::TEvTabletStatus:",
        {"logPrefix", GetLogPrefix()},
        {"tabletId", record.GetTabletID()},
        {"followerId", record.GetFollowerId()});
    if (FindTablet(record.GetTabletID(), record.GetFollowerId()) != nullptr) {
        Execute(CreateUpdateTabletStatus(
                    record.GetTabletID(),
                    ev->Sender,
                    record.GetGeneration(),
                    record.GetFollowerId(),
                    static_cast<TEvLocal::TEvTabletStatus::EStatus>(record.GetStatus()),
                    static_cast<TEvTablet::TEvTabletDead::EReason>(record.GetReason())
                ));
    } else {
        YDB_LOG_WARN("Handle TEvLocal::TEvTabletStatus: tablet not found",
            {"logPrefix", GetLogPrefix()},
            {"nodeId", nodeId},
            {"tabletId", record.GetTabletID()});
    }
}

void THive::Handle(TEvPrivate::TEvBootTablets::TPtr&) {
    YDB_LOG_DEBUG("Handle TEvPrivate::TEvBootTablets:",
        {"logPrefix", GetLogPrefix()});
    SignalTabletActive(DEPRECATED_CTX);
    ReadyForConnections = true;
    RequestPoolsInformation();
    Schedule(TDuration::Minutes(5), NActors::NewEvent<TEvPrivate::TEvLogHangingRequests>());
    std::vector<TNodeInfo*> unimportantNodes; // ping nodes with tablets first
    std::vector<std::pair<TNodeId, TActorId>> nodesToKill;
    unimportantNodes.reserve(Nodes.size());
    for (auto& [id, node] : Nodes) {
        if (node.IsUnknown() && node.Local) {
            const auto* pile = BridgeInfo ? BridgeInfo->FindPile(node.BridgePileId) : nullptr;
            if (pile && !NBridge::PileStateTraits(pile->State).AllowsConnection) {
                nodesToKill.emplace_back(id, node.Local);
            } else if (node.GetTabletsTotal() > 0) {
                node.Ping();
            } else {
                unimportantNodes.push_back(&node);
            }
        }
    }
    // KillNode may erase the node, so finish collecting nodes before calling it.
    for (const auto& [nodeId, local] : nodesToKill) {
        KillNode(nodeId, local, EHiveEventReason::PileUpdate);
    }
    for (auto* node : unimportantNodes) {
        node->Ping();
    }
    ProcessNodePingQueue();
    TVector<TTabletId> tabletsToReleaseFromParent(DeletedTabletsAwaitingParentRelease.begin(), DeletedTabletsAwaitingParentRelease.end());
    TSideEffects sideEffects;
    sideEffects.Reset(SelfId());
    std::vector<TReassignOperation> reassigns;
    for (auto& tab : Tablets) {
        TLeaderTabletInfo& tablet = tab.second;
        if (tablet.IsWaitingForParentRelease()) {
            if (tablet.ParentReleaseState == EParentReleaseState::AwaitingReply) {
                YDB_LOG_DEBUG("Handle TEvPrivate::TEvBootTablets: need to release tablet from parent",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletId", tablet.Id});
                tabletsToReleaseFromParent.push_back(tablet.Id);
            }
        } else if (tablet.IsReadyToBoot()) {
            tablet.InitiateBoot();
        } else if (tablet.IsReadyToAssignGroups()) {
            reassigns.emplace_back(tablet.Id);
        } else if (tablet.IsReadyToBlockStorage()) {
            reassigns.emplace_back(tablet.Id);
        } else if (tablet.IsDeleting()) {
            BlockStorageForDelete(tablet.Id, sideEffects);
        } else if (tablet.IsLockedToActor()) {
            // we are wating for a lock
        } else if (tablet.IsExternalBoot()) {
            // we are wating for external boot request
        } else if (tablet.IsStopped() && tablet.State == ETabletState::Stopped) {
            ReportStoppedToWhiteboard(tablet);
            YDB_LOG_DEBUG("Handle TEvPrivate::TEvBootTablets: report tablet as stopped to Whiteboard",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", tablet.Id});
        } else {
            YDB_LOG_WARN("Handle TEvPrivate::TEvBootTablets: tablet is not ready for any action",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", tablet.Id},
                {"state", ETabletStateName(tablet.State)},
                {"volatileState", TTabletInfo::EVolatileStateName(tablet.GetVolatileState())});
        }
        for (const auto& domain : tablet.NodeFilter.AllowedDomains) {
            SeenDomain(domain);
        }
        if (tablet.ObjectDomain) {
            SeenDomain(tablet.ObjectDomain);
        }
    }
    sideEffects.Complete(TActivationContext::AsActorContext(), Requests);
    if (!reassigns.empty()) {
        ContinueInterruptedReassigns(std::move(reassigns));
    }
    if (AreWeRootHive()) {
        YDB_LOG_DEBUG("Handle TEvPrivate::TEvBootTablets: root Hive is ready",
            {"logPrefix", GetLogPrefix()});
    } else {
        YDB_LOG_DEBUG("Handle TEvPrivate::TEvBootTablets: subdomain Hive is ready",
            {"logPrefix", GetLogPrefix()});

        if (!PrimaryDomainKey && Info()->TenantPathId) {
            //NOTE: Primary(Sub)DomainKey isn't set after loading everything from the local db --
            // -- this is first time boot or incomplete configuration.
            YDB_LOG_INFO("Handle TEvPrivate::TEvBootTablets: PrimaryDomainKey not set, setting from TenantPathId",
                {"logPrefix", GetLogPrefix()},
                {"tenantPathId", Info()->TenantPathId});

            auto msg = MakeHolder<TEvHive::TEvConfigureHive>(TSubDomainKey(Info()->TenantPathId.OwnerId, Info()->TenantPathId.LocalPathId));
            TEvHive::TEvConfigureHive::TPtr event((TEventHandle<TEvHive::TEvConfigureHive>*) new IEventHandle(
                TActorId(), TActorId(), msg.Release()
            ));
            Execute(CreateConfigureSubdomain(event));
        }

        if (!TabletOwnersSynced) {
            // this code should be removed later
            THolder<TEvHive::TEvRequestTabletOwners> request(new TEvHive::TEvRequestTabletOwners());
            request->Record.SetOwnerID(TabletID());
            YDB_LOG_DEBUG("Handle TEvPrivate::TEvBootTablets: requesting TabletOwners from root Hive",
                {"logPrefix", GetLogPrefix()});
            SendToRootHivePipe(request.Release(), true);
            // this code should be removed later
        }
    }
    if (!tabletsToReleaseFromParent.empty()) {
        THolder<TEvHive::TEvReleaseTablets> request(new TEvHive::TEvReleaseTablets());
        request->Record.SetNewOwnerID(TabletID());
        for (TTabletId tabletId : tabletsToReleaseFromParent) {
            request->Record.AddTabletIDs(tabletId);
        }
        SendToRootHivePipe(request.Release(), true);
    }
    UpdateCounterNodesConnected(+1); // self node
    Schedule(GetScaleRecommendationRefreshFrequency(), NActors::NewEvent<TEvPrivate::TEvRefreshScaleRecommendation>());
    Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvUpdateBalanceCounters>());
    ProcessPendingOperations();
}

void THive::Handle(TEvHive::TEvInitMigration::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvInitMigration:",
        {"logPrefix", GetLogPrefix()},
        {"record", ev->Get()->Record.ShortDebugString()});
    if (AreWeRootHive()) {
        Send(ev->Sender, new TEvHive::TEvInitMigrationReply(NKikimrProto::ERROR));
        return;
    }
    if (MigrationState == NKikimrHive::EMigrationState::MIGRATION_READY || MigrationState == NKikimrHive::EMigrationState::MIGRATION_COMPLETE) {
        if (ev->Get()->Record.GetMigrationFilter().GetFilterDomain().GetSchemeShard() == 0 && GetMySubDomainKey().GetSchemeShard() == 0) {
            YDB_LOG_ERROR("Handle TEvHive::TEvInitMigration: migration ignored, unknown domain",
                {"logPrefix", GetLogPrefix()});
            Send(ev->Sender, new TEvHive::TEvInitMigrationReply(NKikimrProto::ERROR));
            return;
        }
        MigrationFilter = ev->Get()->Record.GetMigrationFilter();
        if (!MigrationFilter.HasFilterDomain()) {
            MigrationFilter.MutableFilterDomain()->CopyFrom(GetMySubDomainKey());
        }
        MigrationState = NKikimrHive::EMigrationState::MIGRATION_ACTIVE;
        // MigrationProgress = 0;
        // ^ we want cumulative statistics
        if (MigrationFilter.GetMaxTabletsToSeize() == 0) {
            MigrationFilter.SetMaxTabletsToSeize(1);
        }
        MigrationFilter.SetNewOwnerID(TabletID());
        YDB_LOG_DEBUG("Handle TEvHive::TEvInitMigration: requesting migration",
            {"logPrefix", GetLogPrefix()},
            {"migrationFilter", MigrationFilter.ShortDebugString()});
        SendToRootHivePipe(new TEvHive::TEvSeizeTablets(MigrationFilter), true);
        Send(ev->Sender, new TEvHive::TEvInitMigrationReply(NKikimrProto::OK));
    } else {
        YDB_LOG_DEBUG("Handle TEvHive::TEvInitMigration: migration already in progress",
            {"logPrefix", GetLogPrefix()},
            {"migrationProgress", MigrationProgress});
        Send(ev->Sender, new TEvHive::TEvInitMigrationReply(NKikimrProto::ALREADY));
    }
}

void THive::Handle(TEvHive::TEvQueryMigration::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvQueryMigration:",
        {"logPrefix", GetLogPrefix()});
    Send(ev->Sender, new TEvHive::TEvQueryMigrationReply(MigrationState, MigrationProgress));
}

void THive::OnDetach(const TActorContext&) {
    YDB_LOG_DEBUG("THive::OnDetach:",
        {"logPrefix", GetLogPrefix()});
    Cleanup();
    PassAway();
}

void THive::OnTabletDead(TEvTablet::TEvTabletDead::TPtr&, const TActorContext&) {
    YDB_LOG_INFO("THive::OnTabletDead:",
        {"logPrefix", GetLogPrefix()},
        {"tabletId", TabletID()});
    Cleanup();
    return PassAway();
}

void THive::BuildLocalConfig() {
    LocalConfig.Clear();
    if (ResourceProfiles)
        ResourceProfiles->StoreProfiles(*LocalConfig.MutableResourceProfiles());
}

void THive::BuildCurrentConfig() {
    const bool previousLockedTabletsSendMetrics = CurrentConfig.GetLockedTabletsSendMetrics();
    const auto previousCountersExportMode = CurrentConfig.GetCountersExportMode();
    const bool previousTrackResourceBrokerUsage = CurrentConfig.GetTrackResourceBrokerUsage();
    const bool previousExcludeSharedCache = CurrentConfig.GetExcludeSharedCacheFromNodeMemoryUsage();
    CurrentConfig = ClusterConfig;
    CurrentConfig.MergeFrom(DatabaseConfig);
    CurrentConfig.SetTabletEventHistorySize(std::min(CurrentConfig.GetTabletEventHistorySize(), MAX_EVENT_HISTORY_SIZE));
    CurrentConfig.SetNodeEventHistorySize(std::min(CurrentConfig.GetNodeEventHistorySize(), MAX_EVENT_HISTORY_SIZE));
    bool broadcastLocalSettings = false;
    if (CurrentConfig.GetCountersExportMode() != previousCountersExportMode) {
        UpdateCountersExportMode();
        broadcastLocalSettings = true;
    }
    if (CurrentConfig.GetTrackResourceBrokerUsage() != previousTrackResourceBrokerUsage) {
        broadcastLocalSettings = true;
    }
    if (CurrentConfig.GetExcludeSharedCacheFromNodeMemoryUsage() != previousExcludeSharedCache) {
        broadcastLocalSettings = true;
    }
    TabletLimit.clear();
    for (const auto& tabletLimit : CurrentConfig.GetDefaultTabletLimit()) {
        TabletLimit.insert_or_assign(tabletLimit.GetType(), tabletLimit);
    }
    DefaultDataCentersPreference.clear();
    for (const NKikimrConfig::THiveTabletPreference& tabletPreference : CurrentConfig.GetDefaultTabletPreference()) {
        DefaultDataCentersPreference[tabletPreference.GetType()] = tabletPreference.GetDataCentersPreference();
    }
    TabletTypeAllowedMetricsDefaults.clear();
    auto setComputeMetric = [](TVector<i64>& metrics, i64 metricId, auto value) {
        if (value == NKikimrConfig::THiveConfig::THiveTabletAllowedMetrics::Default) {
            return;
        }
        auto it = Find(metrics, metricId);
        if (value == NKikimrConfig::THiveConfig::THiveTabletAllowedMetrics::Enabled && it == metrics.end()) {
            metrics.emplace_back(metricId);
        } else if (value == NKikimrConfig::THiveConfig::THiveTabletAllowedMetrics::Disabled && it != metrics.end()) {
            metrics.erase(it);
        }
    };
    for (const auto& allowedMetrics : CurrentConfig.GetDefaultTabletAllowedMetrics()) {
        for (auto t : allowedMetrics.GetTabletType()) {
            const TTabletTypes::EType tabletType = TTabletTypes::EType(t);
            if (!IsValidTabletType(tabletType)) {
                continue;
            }
            TVector<i64> metricIds = GetDefaultAllowedMetricIdsForType(tabletType);
            setComputeMetric(metricIds, NKikimrTabletBase::TMetrics::kCPUFieldNumber, allowedMetrics.GetCPU());
            setComputeMetric(metricIds, NKikimrTabletBase::TMetrics::kMemoryFieldNumber, allowedMetrics.GetMemory());
            setComputeMetric(metricIds, NKikimrTabletBase::TMetrics::kNetworkFieldNumber, allowedMetrics.GetNetwork());
            TabletTypeAllowedMetricsDefaults.insert_or_assign(tabletType, std::move(metricIds));
        }
    }
    NamedResourceRegistry.Configure(CurrentConfig.GetNamedResources());
    BalancerIgnoreTabletTypes.clear();
    for (auto i : CurrentConfig.GetBalancerIgnoreTabletTypes()) {
        const auto type = TTabletTypes::EType(i);
        if (IsValidTabletType(type)) {
            BalancerIgnoreTabletTypes.emplace_back(type);
        }
    }
    MakeTabletTypeSet(BalancerIgnoreTabletTypes);
    CutHistoryDenyList.clear();
    for (auto name : SplitString(CurrentConfig.GetCutHistoryDenyList(), ",")) {
        TTabletTypes::EType type = TTabletTypes::StrToType(Strip(name));
        if (IsValidTabletType(type)) {
            CutHistoryDenyList.emplace_back(type);
        }
    }
    MakeTabletTypeSet(CutHistoryDenyList);
    CutHistoryAllowList.clear();
    for (auto name : SplitString(CurrentConfig.GetCutHistoryAllowList(), ",")) {
        TTabletTypes::EType type = TTabletTypes::StrToType(Strip(name));
        if (IsValidTabletType(type)) {
            CutHistoryAllowList.emplace_back(type);
        }
    }
    MakeTabletTypeSet(CutHistoryAllowList);
    if (!CurrentConfig.GetSpreadNeighbours()) {
        // SpreadNeighbours can be turned off anytime, but
        // cannot be safely turned on without Hive restart
        // as the in-memory data on neighbours would not be accurate
        SpreadNeighbours = false;
        ObjectDistributions.Disable();
    }
    BootQueue.UpdateTabletBootQueuePriorities(CurrentConfig);

    const bool lockedTabletsSendMetrics = CurrentConfig.GetLockedTabletsSendMetrics();
    if (previousLockedTabletsSendMetrics != lockedTabletsSendMetrics) {
        for (auto& [_, node] : Nodes) {
            for (TLeaderTabletInfo* tablet : node.LockedTablets) {
                if (tablet->IsDeleting()) {
                    continue;
                }
                // Change accounting without stopping external execution or changing the lock.
                if (lockedTabletsSendMetrics) {
                    tablet->BecomeUnknown(&node);
                } else {
                    tablet->BecomeStopped(EHiveEventReason::ConfigChanged);
                }
            }
        }
    }

    if (broadcastLocalSettings) {
        if (LoadSideEffects) {
            LoadSideEffects->LocalSettingsChanged = true;
        } else {
            UpdateLocalSettings();
        }
    }
}

void THive::Cleanup() {
    YDB_LOG_DEBUG("THive::Cleanup:",
        {"logPrefix", GetLogPrefix()});

    Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
        NActors::NewEvent<NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest>());

    const TActorId wardenId = MakeBlobStorageNodeWardenID(SelfId().NodeId());
    Send(wardenId, NActors::NewEvent<TEvents::TEvUnsubscribe>());

    while (!SubActors.empty()) {
        SubActors.front()->Cleanup();
    }
    while (!DirectForcedReassigns.empty()) {
        (*DirectForcedReassigns.begin())->Cleanup();
    }

    PipeClientCache->Detach(DEPRECATED_CTX);

    if (BSControllerPipeClient) {
        NTabletPipe::CloseClient(SelfId(), BSControllerPipeClient);
        BSControllerPipeClient = TActorId();
    }

    if (RootHivePipeClient) {
        NTabletPipe::CloseClient(SelfId(), RootHivePipeClient);
        RootHivePipeClient = TActorId();
    }

    for (auto& [_, domain] : Domains) {
        domain.ClosePipeToHive(SelfId());
    }

    if (ResponsivenessPinger) {
        ResponsivenessPinger->Detach(TlsActivationContext->ActorContextFor(ResponsivenessActorID));
        ResponsivenessPinger = nullptr;
    }
}

void THive::MaybeLoadEverything() {
    if (!NodesInfo.empty() && (!IsBridgeMode(TActivationContext::AsActorContext()) || BridgeInfo)) {
        Execute(CreateLoadEverything());
    }
}

void THive::Handle(TEvLocal::TEvStatus::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvLocal::TEvStatus:",
        {"logPrefix", GetLogPrefix()},
        {"senderNodeId", ev->Sender.NodeId()},
        {"record", ev->Get()->Record.ShortDebugString()});
    RemoveFromPingInProgress(ev->Sender.NodeId());
    Execute(CreateStatus(ev->Sender, ev->Get()->Record));
}

void THive::Handle(TEvLocal::TEvSyncTablets::TPtr& ev) {
    YDB_LOG_DEBUG("THive::Handle TEvLocal::TEvSyncTablets:",
        {"logPrefix", GetLogPrefix()});
    RemoveFromPingInProgress(ev->Sender.NodeId());
    Execute(CreateSyncTablets(ev->Sender, ev->Get()->Record));
}

void THive::Handle(TEvPrivate::TEvProcessDisconnectNode::TPtr& ev) {
    TAutoPtr<TEvPrivate::TEvProcessDisconnectNode> event = ev->Release();
    TNodeInfo* node = FindNode(event->NodeId);
    if (!node || node->IsDisconnecting()) {
        auto itCategory = event->Tablets.begin();
        if (itCategory != event->Tablets.end()) {
            YDB_LOG_DEBUG("THive::Handle TEvPrivate::TEvProcessDisconnectNode: processing tablet category",
                {"logPrefix", GetLogPrefix()},
                {"nodeId", event->NodeId},
                {"category", itCategory->first});
            for (std::pair<TTabletId, TFollowerId> tabletId : itCategory->second) {
                TTabletInfo* tablet = FindTablet(tabletId);
                if (tablet != nullptr) {
                    if (tablet->IsAlive()) {
                        Execute(CreateRestartTablet(tabletId));
                    }
                }
            }
            event->Tablets.erase(itCategory);
        }
        ScheduleDisconnectNode(event);
    }
}

void THive::Handle(TEvHive::TEvTabletMetrics::TPtr& ev) {
    TNodeId nodeId = ev->Sender.NodeId();
    YDB_LOG_TRACE("THive::Handle TEvHive::TEvTabletMetrics:",
        {"logPrefix", GetLogPrefix()},
        {"nodeId", nodeId},
        {"record", ev->Get()->Record.ShortDebugString()});
    if (UpdateTabletMetricsInProgress < MAX_UPDATE_TABLET_METRICS_IN_PROGRESS) {
        UpdateTabletMetricsInProgress++;
        if (UpdateTabletMetricsInProgress > (MAX_UPDATE_TABLET_METRICS_IN_PROGRESS / 2)) {
            YDB_LOG_WARN("THive::Handle TEvHive::TEvTabletMetrics: update metrics in progress over 50% of limit",
                {"logPrefix", GetLogPrefix()},
                {"nodeId", nodeId},
                {"updateTabletMetricsInProgress", UpdateTabletMetricsInProgress});
        }
        Execute(CreateUpdateTabletMetrics(ev));
    } else {
        YDB_LOG_ERROR("THive::Handle TEvHive::TEvTabletMetrics: skipped due to max in-progress limit",
            {"logPrefix", GetLogPrefix()},
            {"nodeId", nodeId},
            {"updateTabletMetricsInProgress", UpdateTabletMetricsInProgress});
        Send(ev->Sender, new TEvLocal::TEvTabletMetricsAck, 0, ev->Cookie);
    }
}

void THive::Handle(TEvInterconnect::TEvNodeConnected::TPtr &ev) {
    TNodeId nodeId = ev->Get()->NodeId;
    if (ConnectedNodes.insert(nodeId).second) {
        YDB_LOG_WARN("Handle TEvInterconnect::TEvNodeConnected:",
            {"logPrefix", GetLogPrefix()},
            {"nodeId", nodeId},
            {"cookie", ev->Cookie});
        UpdateCounterNodesConnected(+1);
        Send(GetNameserviceActorId(), NActors::NewEvent<TEvInterconnect::TEvGetNode>(nodeId));
    } else {
        YDB_LOG_TRACE("Handle TEvInterconnect::TEvNodeConnected: duplicate connection",
            {"logPrefix", GetLogPrefix()},
            {"nodeId", nodeId},
            {"cookie", ev->Cookie});
    }
}

void THive::Handle(TEvInterconnect::TEvNodeDisconnected::TPtr &ev) {
    TNodeId nodeId = ev->Get()->NodeId;
    YDB_LOG_WARN("Handle TEvInterconnect::TEvNodeDisconnected:",
        {"logPrefix", GetLogPrefix()},
        {"nodeId", nodeId});
    RemoveFromPingInProgress(nodeId);
    if (ConnectedNodes.erase(nodeId)) {
       UpdateCounterNodesConnected(-1);
    }
    Execute(CreateDisconnectNode(THolder<TEvInterconnect::TEvNodeDisconnected>(ev->Release().Release())));
}

void THive::Handle(TEvInterconnect::TEvNodeInfo::TPtr &ev) {
    THolder<TEvInterconnect::TNodeInfo>& node = ev->Get()->Node;
    if (node) {
        TEvInterconnect::TNodeInfo& nodeInfo = *node;
        NodesInfo[node->NodeId] = nodeInfo;
        TNodeInfo* hiveNodeInfo = FindNode(nodeInfo.NodeId);
        if (hiveNodeInfo != nullptr) {
            hiveNodeInfo->SetLocation(nodeInfo.Location, EHiveEventReason::NameService);
            YDB_LOG_DEBUG("Handle TEvInterconnect::TEvNodeInfo: updated node location",
                {"logPrefix", GetLogPrefix()},
                {"nodeId", nodeInfo.NodeId},
                {"location", GetLocationString(hiveNodeInfo->Location)});
        }
    }
}

void THive::Handle(TEvInterconnect::TEvNodesInfo::TPtr &ev) {
    for (const TEvInterconnect::TNodeInfo& node : ev->Get()->Nodes) {
        NodesInfo[node.NodeId] = node;
    }
    MaybeLoadEverything();
}

void THive::ScheduleDisconnectNode(THolder<TEvPrivate::TEvProcessDisconnectNode> event) {
    auto itCategory = event->Tablets.begin();
    if (itCategory != event->Tablets.end()) {
        TTabletCategoryInfo& category = GetTabletCategory(itCategory->first);
        TDuration spentTime = TActivationContext::Now() - event->StartTime;
        TDuration disconnectTimeout = TDuration::MilliSeconds(category.MaxDisconnectTimeout);
        if (disconnectTimeout > spentTime) {
            Schedule(disconnectTimeout - spentTime, event.Release());
        } else {
            Send(SelfId(), event.Release());
        }
    } else {
        KillNode(event->NodeId, event->Local, EHiveEventReason::InterconnectDisconnected);
    }
}

void THive::Handle(TEvPrivate::TEvKickTablet::TPtr &ev) {
    TFullTabletId tabletId(ev->Get()->TabletId);
    TTabletInfo* tablet = FindTablet(tabletId);
    if (tablet == nullptr) {
        YDB_LOG_WARN("THive::Handle TEvPrivate::TEvKickTablet: tablet not found",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tabletId});
        return;
    }

    if (!tablet->IsAlive()) {
        YDB_LOG_DEBUG("THive::Handle TEvPrivate::TEvKickTablet: tablet is not alive",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tabletId});
        return;
    }

    YDB_LOG_DEBUG("THive::Handle TEvPrivate::TEvKickTablet:",
        {"logPrefix", GetLogPrefix()},
        {"tabletId", tabletId});
    TBestNodeResult result = FindBestNode(*tablet);
    if (std::holds_alternative<TTooManyTabletsStarting>(result)) {
        if (tablet->Node == nullptr || !tablet->Node->IsAllowedToRunTablet(*tablet)) {
            Execute(CreateRestartTablet(tabletId));
        }
    } else if (std::holds_alternative<TNodeInfo*>(result)) {
        TNodeInfo* node = std::get<TNodeInfo*>(result);
        if (node != tablet->Node && IsTabletMoveExpedient(*tablet, *node)) {
            Execute(CreateRestartTablet(tabletId));
        }
    } else {
        Execute(CreateForceRestartTablet(tabletId));
    }
}

void THive::Handle(TEvHive::TEvInitiateBlockStorage::TPtr& ev) {
    TTabletId tabletId = ev->Get()->TabletId;
    YDB_LOG_DEBUG("THive::Handle TEvHive::TEvInitiateBlockStorage:",
        {"logPrefix", GetLogPrefix()},
        {"tabletId", tabletId});
    TSideEffects sideEffects;
    sideEffects.Reset(SelfId());
    TLeaderTabletInfo* tablet = FindTabletEvenInDeleting(tabletId);
    if (tablet != nullptr) {
        if (tablet->IsDeleting()) {
            BlockStorageForDelete(tabletId, sideEffects);
        } else
        if (tablet->IsReadyToBlockStorage()) {
            tablet->InitiateBlockStorage(sideEffects);
        }
    }
    sideEffects.Complete(TActivationContext::AsActorContext(), Requests);
}

void THive::Handle(TEvHive::TEvInitiateDeleteStorage::TPtr &ev) {
    TTabletId tabletId = ev->Get()->TabletId;
    YDB_LOG_DEBUG("THive::Handle TEvHive::TEvInitiateDeleteStorage:",
        {"logPrefix", GetLogPrefix()},
        {"tabletId", tabletId});
    TSideEffects sideEffects;
    sideEffects.Reset(SelfId());
    TLeaderTabletInfo* tablet = FindTabletEvenInDeleting(tabletId);
    if (tablet != nullptr) {
        tablet->InitiateDeleteStorage(sideEffects);
    }
    sideEffects.Complete(TActivationContext::AsActorContext(), Requests);
}

void THive::Handle(TEvHive::TEvGetTabletStorageInfo::TPtr& ev) {
    TTabletId tabletId = ev->Get()->Record.GetTabletID();
    YDB_LOG_DEBUG("THive::Handle TEvHive::TEvGetTabletStorageInfo:",
        {"logPrefix", GetLogPrefix()},
        {"tabletId", tabletId});

    TLeaderTabletInfo* tablet = FindTabletEvenInDeleting(tabletId);
    if (tablet == nullptr) {
        // Tablet doesn't exist
        Send(
            ev->Sender,
            new TEvHive::TEvGetTabletStorageInfoResult(tabletId, NKikimrProto::ERROR, "Tablet doesn't exist"),
            0, ev->Cookie);
        return;
    }

    switch (tablet->State) {
    case ETabletState::Unknown:
    case ETabletState::StoppingInGroupAssignment:
        // Subscribing in these states doesn't make sense, as it will never complete
        YDB_LOG_ERROR("THive::Handle TEvHive::TEvGetTabletStorageInfo: tablet in unexpected state",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tabletId},
            {"state", ETabletStateName(tablet->State)});
        Send(
            ev->Sender,
            new TEvHive::TEvGetTabletStorageInfoResult(tabletId, NKikimrProto::ERROR, "Tablet is in an unexpected state"),
            0, ev->Cookie);
        break;
    case ETabletState::Deleting:
    case ETabletState::GroupAssignment:
    case ETabletState::BlockStorage:
        // We need to subscribe until group assignment or deletion is finished
        tablet->StorageInfoSubscribers.emplace_back(ev->Sender);
        Send(ev->Sender, new TEvHive::TEvGetTabletStorageInfoRegistered(tabletId), 0, ev->Cookie);
        break;
    default:
        // Return what we have right now
        Send(
            ev->Sender,
            new TEvHive::TEvGetTabletStorageInfoResult(tabletId, *tablet->TabletStorageInfo),
            0, ev->Cookie);
        break;
    }
}

void THive::Handle(TEvents::TEvUndelivered::TPtr &ev) {
    YDB_LOG_WARN("THive::Handle TEvents::TEvUndelivered:",
        {"logPrefix", GetLogPrefix()},
        {"senderId", ev->Sender},
        {"eventType", ev->Get()->SourceType});
    switch (ev->Get()->SourceType) {
    case TEvLocal::EvBootTablet: {
        auto it = BootAttempts.find(ev->Cookie);
        if (it != BootAttempts.end() && it->second.Local == ev->Sender) {
            Execute(CreateRestartTabletAfterBootUndelivered(it->second.TabletId, ev->Cookie));
        }
        break;
    }
    case TEvLocal::EvPing: {
        TNodeId nodeId = ev->Cookie;
        TNodeInfo* node = FindNode(nodeId);
        NodePingsInProgress.erase(nodeId);
        if (node != nullptr && ev->Sender == node->Local) {
            if (node->IsDisconnecting()) {
                // ping continiousily until we fully disconnected from the node
                node->Ping();
            } else {
                KillNode(node->Id, node->Local, EHiveEventReason::PingUndelivered);
            }
        }
        ProcessNodePingQueue();
        break;
    }
    };
}

void THive::Handle(TEvHive::TEvReassignTablet::TPtr &ev) {
    YDB_LOG_DEBUG("THive::Handle TEvHive::TEvReassignTablet:",
        {"logPrefix", GetLogPrefix()},
        {"record", ev->Get()->Record.ShortUtf8DebugString()});
    TLeaderTabletInfo* tablet = FindTablet(ev->Get()->Record.GetTabletID());
    if (tablet != nullptr) {
        // A batch request may have been queued before the tablet was stopped or seized.
        if (!tablet->CanParticipateInReassign()
                && Find(tablet->ActorsToNotifyOnRestart, ev->Sender) != tablet->ActorsToNotifyOnRestart.end())
        {
            Send(ev->Sender, new TEvPrivate::TEvRestartCancelled(tablet->GetFullTabletId()));
            return;
        }
        const auto& record(ev->Get()->Record);
        if (record.ForcedGroupIDsSize() && RequiresForcedReassignValidation(*tablet)) {
            return StartForcedReassign(*tablet, ev);
        }
        tablet->ChannelProfileReassignReason = ev->Get()->Record.GetReassignReason();
        std::bitset<MAX_TABLET_CHANNELS> channelProfileNewGroup;
        auto channels = tablet->GetChannelCount();
        for (ui32 channel : record.GetChannels()) {
            if (channel >= channels) {
                break;
            }
            channelProfileNewGroup.set(channel);
        }
        auto forcedGroupsSize = record.ForcedGroupIDsSize();
        if (forcedGroupsSize > 0) {
            TVector<NKikimrBlobStorage::TGroupMetrics::TGroupParameters> groups;
            tablet->ChannelProfileNewGroup = channelProfileNewGroup;
            groups.resize(forcedGroupsSize);
            for (ui32 i = 0; i < forcedGroupsSize; ++i) {
                ui32 channel = record.GetChannels(i);
                Y_ABORT_UNLESS(channel < channels);
                auto parameters = BuildGroupParametersForChannel(*tablet, channel);
                const auto& groupParameters = parameters->GroupParameters;
                if (groupParameters.HasStoragePoolSpecifier()) {
                    groups[i].SetStoragePoolName(groupParameters.GetStoragePoolSpecifier().GetName());
                }
                if (groupParameters.HasErasureSpecies()) {
                    groups[i].SetErasureSpecies(groupParameters.GetErasureSpecies());
                }
                groups[i].SetGroupID(record.GetForcedGroupIDs(i));
            }
            if (!std::exchange(tablet->IsMarkedForReassign, true)) {
                UpdateCounterTabletsReassigning(+1);
            }
            Execute(CreateUpdateTabletGroups(tablet->Id, std::move(groups)));
        } else {
            Execute(CreateReassignGroups(tablet->Id, ev.Get()->Sender, channelProfileNewGroup, ev->Get()->Record.GetAsync()));
        }
    }
}

void THive::OnActivateExecutor(const TActorContext&) {
    YDB_LOG_DEBUG("THive::OnActivateExecutor:",
        {"logPrefix", GetLogPrefix()});
    TDomainsInfo* domainsInfo = AppData()->DomainsInfo.Get();
    const TDomainsInfo::TDomain& domain = *domainsInfo->GetDomain();
    RootHiveId = domainsInfo->GetHive();
    HiveId = TabletID();
    HiveGeneration = Executor()->Generation();
    RootDomainKey = TSubDomainKey(domain.SchemeRoot, 1);
    RootDomainName = "/" + domain.Name;
    Executor()->RegisterExternalTabletCounters(TabletCountersPtr);
    ResourceProfiles = AppData()->ResourceProfiles ? AppData()->ResourceProfiles : new TResourceProfiles;
    BuildLocalConfig();
    ClusterConfig = AppData()->HiveConfig;
    SpreadNeighbours = ClusterConfig.GetSpreadNeighbours();
    NodeBrokerEpoch = TDuration::MicroSeconds(NKikimrNodeBroker::TConfig().GetEpochDuration());
    Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
        NActors::NewEvent<NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest>(std::initializer_list<ui32>{NKikimrConsole::TConfigItem::HiveConfigItem, NKikimrConsole::TConfigItem::NodeBrokerConfigItem}));
    Execute(CreateInitScheme());
    if (!ResponsivenessPinger) {
        ResponsivenessPinger = new TTabletResponsivenessPinger(TabletCounters->Simple()[NHive::COUNTER_RESPONSE_TIME_USEC], TDuration::Seconds(1));
        ResponsivenessActorID = RegisterWithSameMailbox(ResponsivenessPinger);
    }
}

void THive::DefaultSignalTabletActive(const TActorContext& ctx) {
    Y_UNUSED(ctx);
}


void THive::AssignTabletGroups(TLeaderTabletInfo& tablet) {
    ui32 channels = tablet.GetChannelCount();
    THashSet<TString> storagePoolsToRefresh;
    // was this method called for the first time for this tablet?
    bool firstInvocation = tablet.ChannelProfileNewGroup.none();

    for (ui32 channelId = 0; channelId < channels; ++channelId) {
        if (firstInvocation || tablet.ChannelProfileNewGroup.test(channelId)) {
            tablet.ChannelProfileNewGroup.set(channelId);
            TStoragePoolInfo& storagePool = tablet.GetStoragePool(channelId);
            if (!storagePool.IsFresh() || storagePool.ConfigurationGeneration != ConfigurationGeneration ||
                    (tablet.NodeFilter.BackupPileId &&
                        storagePool.BackupPileAddedGeneration != tablet.NodeFilter.BackupPileAddedGeneration)) {
                storagePoolsToRefresh.insert(storagePool.Name);
            }
        }
    }

    if (!storagePoolsToRefresh.empty()) {
        // we need to refresh storage pool state from BSC
        TVector<THolder<NKikimrBlobStorage::TEvControllerSelectGroups::TGroupParameters>> requests;
        for (TString storagePoolName : storagePoolsToRefresh) {
            TStoragePoolInfo& storagePool = GetStoragePool(storagePoolName);
            if (storagePool.AddTabletToWait(tablet.Id)) {
                THolder<NKikimrBlobStorage::TEvControllerSelectGroups::TGroupParameters> item = storagePool.BuildRefreshRequest();
                requests.emplace_back(std::move(item));
            }
        }
        if (!requests.empty()) {
            THolder<TEvBlobStorage::TEvControllerSelectGroups> ev = MakeHolder<TEvBlobStorage::TEvControllerSelectGroups>();
            NKikimrBlobStorage::TEvControllerSelectGroups& record = ev->Record;
            record.SetReturnAllMatchingGroups(true);
            for (auto& request : requests) {
                record.MutableGroupParameters()->AddAllocated(std::move(request).Release());
            }
            YDB_LOG_DEBUG("THive::AssignTabletGroups: requesting storage groups from BSC",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", tablet.Id},
                {"record", ev->Record.ShortDebugString()});
            SendToBSControllerPipe(ev.Release());
        } else {
            YDB_LOG_DEBUG("THive::AssignTabletGroups: waiting for BSC response",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", tablet.Id});
        }
    } else {
        // we ready to update tablet groups immediately
        YDB_LOG_DEBUG("THive::AssignTabletGroups: updating tablet groups",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tablet.Id});
        Execute(CreateUpdateTabletGroups(tablet.Id));
    }
}

void THive::SendToBSControllerPipe(TEvBlobStorage::TEvControllerSelectGroups* request) {
    if (!BSControllerPipeClient) {
        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        BSControllerPipeClient = Register(NTabletPipe::CreateClient(SelfId(), MakeBSControllerID(), pipeConfig));
    }
    const ui32 cookie = Requests.AddRequest(request, BSControllerPipeClient);
    TStoragePoolRequest selection;
    selection.BackupPileRevision = BackupPileRevision;
    selection.Pools.reserve(request->Record.GroupParametersSize());
    for (const auto& parameters : request->Record.GetGroupParameters()) {
        selection.Pools.push_back(parameters.GetStoragePoolSpecifier().GetName());
    }
    StoragePoolRequests.emplace(cookie, std::move(selection));
    NTabletPipe::SendData(SelfId(), BSControllerPipeClient, request, cookie);
}

TActorId THive::GetOrCreatePipe(TActorId& client, ui64 tabletId) {
    if (!client) {
        client = Register(NTabletPipe::CreateClient(SelfId(), tabletId, NTabletPipe::TClientRetryPolicy::WithRetries()));
    }
    return client;
}

void THive::SendToRootHivePipe(IEventBase* payload, bool track) {
    const auto pipe = GetOrCreatePipe(RootHivePipeClient, RootHiveId);
    const ui32 cookie = track ? Requests.AddRequest(payload, pipe) : 0;
    NTabletPipe::SendData(SelfId(), pipe, payload, cookie);
}

void THive::RestartBSControllerPipe() {
    YDB_LOG_DEBUG("THive::RestartBSControllerPipe:",
        {"logPrefix", GetLogPrefix()});
    if (BSControllerPipeClient) {
        NTabletPipe::CloseClient(SelfId(), BSControllerPipeClient);
        BSControllerPipeClient = TActorId();
    }
    StoragePoolRequests.clear();
    RequestPoolsInformation();
    for (auto it = Tablets.begin(); it != Tablets.end(); ++it) {
        TLeaderTabletInfo& tablet(it->second);
        if (tablet.IsReadyToAssignGroups()) {
            tablet.ResetTabletGroupsRequests();
            tablet.InitiateAssignTabletGroups();
        }
    }
}

void THive::RestartRootHivePipe() {
    YDB_LOG_DEBUG("THive::RestartRootHivePipe:",
        {"logPrefix", GetLogPrefix()});
    if (RootHivePipeClient) {
        NTabletPipe::CloseClient(SelfId(), RootHivePipeClient);
        RootHivePipeClient = TActorId();
    }
    // trying to retry for free sequence request
    if (RequestingSequenceNow) {
        RequestFreeSequence();
    }
    // trying to restart migration
    if (MigrationState == NKikimrHive::EMigrationState::MIGRATION_ACTIVE) {
        SendToRootHivePipe(new TEvHive::TEvSeizeTablets(MigrationFilter), true);
    }
}

void THive::Handle(TEvTabletBase::TEvBlockBlobStorageResult::TPtr &ev) {
    Requests.FinishRequests(ev->Sender);
    Execute(CreateBlockStorageResult(ev));
}

void THive::Handle(TEvTabletBase::TEvDeleteTabletResult::TPtr &ev) {
    Requests.FinishRequests(ev->Sender);
    Execute(CreateDeleteTabletResult(ev));
}

template <>
TNodeInfo* THive::SelectNode<NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_RANDOM>(const std::vector<THive::TSelectedNode>& selectedNodes) {
    if (selectedNodes.empty()) {
        return nullptr;
    }
    return selectedNodes[TAppData::RandomProvider->GenRand() % selectedNodes.size()].Node;
}

template <>
TNodeInfo* THive::SelectNode<NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_WEIGHTED_RANDOM>(const std::vector<THive::TSelectedNode>& selectedNodes) {
    if (selectedNodes.empty()) {
        return nullptr;
    }
    double sumUsage = 0;
    double maxUsage = 0;
    for (const TSelectedNode& selectedNode : selectedNodes) {
        double usage = selectedNode.Usage;
        sumUsage += usage;
        maxUsage = std::max(maxUsage, usage);
    }
    double sumAvail = maxUsage * selectedNodes.size() - sumUsage;
    if (sumAvail > 0) {
        double pos = TAppData::RandomProvider->GenRandReal2() * sumAvail;
        for (const TSelectedNode& selectedNode : selectedNodes) {
            double avail = maxUsage - selectedNode.Usage;
            if (pos < avail) {
                return selectedNode.Node;
            } else {
                pos -= avail;
            }
        }
    }
    return SelectNode<NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_RANDOM>(selectedNodes);
}

template <>
TNodeInfo* THive::SelectNode<NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_EXACT_MIN>(const std::vector<THive::TSelectedNode>& selectedNodes) {
    if (selectedNodes.empty()) {
        return nullptr;
    }
    auto itMin = std::min_element(selectedNodes.begin(), selectedNodes.end());
    return itMin->Node;
}

template <>
TNodeInfo* THive::SelectNode<NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_RANDOM_MIN_7P>(const std::vector<THive::TSelectedNode>& selectedNodes) {
    if (selectedNodes.empty()) {
        return nullptr;
    }
    std::vector<TSelectedNode> nodes(selectedNodes);
    auto itNode = nodes.begin();
    auto itPartition = itNode;
    size_t percent7 = std::max<size_t>(nodes.size() * 7 / 100, 1);
    std::advance(itPartition, percent7);
    std::nth_element(nodes.begin(), itPartition, nodes.end());
    std::advance(itNode, TAppData::RandomProvider->GenRand64() % percent7);
    return itNode->Node;
}

TVector<THive::TSelectedNode> THive::SelectMaxPriorityNodes(TVector<TSelectedNode> selectedNodes, const TTabletInfo& tablet, TDataCenterPriority& dcPriority) const
{
    const TInstant now = TActivationContext::Now();
    i32 priority = std::numeric_limits<i32>::min();
    for (const TSelectedNode& selectedNode : selectedNodes) {
        priority = std::max(priority, selectedNode.Node->GetPriorityForTablet(tablet, dcPriority, now));
    }

    auto it = std::partition(selectedNodes.begin(), selectedNodes.end(), [&] (const TSelectedNode& selectedNode) {
        return selectedNode.Node->GetPriorityForTablet(tablet, dcPriority, now) == priority;
    });

    selectedNodes.erase(it, selectedNodes.end());

    return selectedNodes;
}

THive::TBestNodeResult THive::FindBestNode(const TTabletInfo& tablet, const TFindBestNodeOptions& options) {
    using ETabletFit = TNodeInfo::ETabletFit;

    YDB_LOG_DEBUG("[FBN] finding best node for tablet",
        {"logPrefix", GetLogPrefix()},
        {"tablet", tablet});
    YDB_LOG_TRACE("[FBN] tablet family",
        {"logPrefix", GetLogPrefix()},
        {"tablet", tablet},
        {"familyString", tablet.FamilyString()});

    const TDomainInfo* domain = FindDomain(tablet.NodeFilter.ObjectDomain);
    if (domain && domain->Stopped) {
        return TNoNodeFound();
    }

    const bool allowOverloadFallback = options.OverloadPolicy == ENodeOverloadPolicy::AllowAsFallback;
    if (tablet.PreferredNodeId != 0) {
        TNodeInfo* node = FindNode(tablet.PreferredNodeId);
        if (node != nullptr) {
            const auto fit = node->IsAlive() && node->IsAllowedToRunTablet(tablet) && node->IsAbleToScheduleTablet()
                ? node->GetTabletFit(tablet) : ETabletFit::Rejected;
            if (fit == ETabletFit::Fits || (allowOverloadFallback && fit == ETabletFit::FitsAboveMoveThreshold)) {
                YDB_LOG_TRACE("[FBN] chose node because of preferred node",
                    {"logPrefix", GetLogPrefix()},
                    {"tablet", tablet},
                    {"nodeId", node->Id});
                return node;
            } else {
                YDB_LOG_TRACE("[FBN] preferred node unavailable",
                    {"logPrefix", GetLogPrefix()},
                    {"tablet", tablet},
                    {"nodeId", node->Id});
                tablet.BootState = TStringBuilder() << "Preferred unavailable node " << node->Id;
                RecordTabletBootFailure(tablet, EHiveEventReason::PreferredNodeUnavailable, TStringBuilder() << "node=" << node->Id);
                return TNoNodeFound();
            }
        }
    }

    if (options.SuggestedNodeId != 0) {
        TNodeInfo* node = FindNode(options.SuggestedNodeId);
        if (node && node->IsAlive() && node->IsAllowedToRunTablet(tablet) && node->IsAbleToScheduleTablet()
            && node->GetTabletFit(tablet) == ETabletFit::Fits) {
            YDB_LOG_TRACE("[FBN] chose node because of suggested node",
                {"logPrefix", GetLogPrefix()},
                {"tablet", tablet},
                {"nodeId", node->Id});
            return node;
        }
    }

    /*
    TNodeInfo* bestNodeInfo = nullptr;
    double bestUsage = 0;
    if (tablet.IsAlive() && tablet.Node->IsAllowedToRunTablet(tablet) && !tablet.Node->IsOverloaded()) {
        bestNodeInfo = &(Nodes.find(tablet.Node->Id)->second);
        bestUsage = tablet.Node->GetNodeUsageForTablet(tablet);
        YDB_LOG_TRACE("[FBN] Tablet starting with usage of node",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet},
            {"bestUsage", Sprintf("%.9f", bestUsage)},
            {"bestNodeId", bestNodeInfo->Id});
    }
    */

    TTabletDebugState debugState;
    std::vector<NKikimrHive::TDataCentersGroup> dataCentersGroupsHolder;
    std::vector<const NKikimrHive::TDataCentersGroup*> dataCentersGroupsPointers;
    TArrayRef<const NKikimrHive::TDataCentersGroup*> dataCentersGroups; // std::span

    if (tablet.IsLeader()) {
        const TLeaderTabletInfo& leader(tablet.GetLeader());
        dataCentersGroups = TArrayRef<const NKikimrHive::TDataCentersGroup*>(
                    const_cast<const NKikimrHive::TDataCentersGroup**>(leader.DataCentersPreference.GetDataCentersGroups().data()),
                    leader.DataCentersPreference.GetDataCentersGroups().size());
        if (dataCentersGroups.empty()) {
            dataCentersGroups = GetDefaultDataCentersPreference(leader.Type);
        }
        if (dataCentersGroups.empty()) {
            if (leader.Category && leader.Category->StickTogetherInDC) {
                std::unordered_map<TDataCenterId, ui32> dcTablets;
                for (TLeaderTabletInfo* tab : leader.Category->Tablets) {
                    if (tab->IsAlive()) {
                        TDataCenterId dc = tab->Node->GetDataCenter();
                        dcTablets[dc]++;
                    }
                }
                if (!dcTablets.empty()) {
                    dataCentersGroupsHolder.resize(dcTablets.size());
                    dataCentersGroupsPointers.resize(dcTablets.size());
                    std::vector<TDataCenterId> dcs;
                    for (const auto& [dc, count] : dcTablets) {
                        dcs.push_back(dc);
                    }
                    std::sort(dcs.begin(), dcs.end(), [&](TDataCenterId a, TDataCenterId b) -> bool {
                        return dcTablets[a] > dcTablets[b];
                    });
                    for (size_t i = 0; i < dcs.size(); ++i) {
                        dataCentersGroupsHolder[i].AddDataCenter(dcs[i]);
                        dataCentersGroupsHolder[i].AddDataCenterNum(DataCenterFromString(dcs[i]));
                        dataCentersGroupsPointers[i] = dataCentersGroupsHolder.data() + i;
                    }
                    dataCentersGroups = TArrayRef<const NKikimrHive::TDataCentersGroup*>(dataCentersGroupsPointers.data(), dcTablets.size());
                }
            }
        }
        if (!dataCentersGroups.empty()) {
            YDB_LOG_TRACE("[FBN] tablet using data center preference",
                {"logPrefix", GetLogPrefix()},
                {"tablet", tablet},
                {"preference", dataCentersGroups});
        }
    }

    TDataCenterPriority dcPriority;
    for (size_t numGroup = 0; numGroup < dataCentersGroups.size(); ++numGroup) {
        const NKikimrHive::TDataCentersGroup* dcGroup = dataCentersGroups[numGroup];
        for (TDataCenterId dc : dcGroup->GetDataCenter()) {
            // First group gets largest priority, last group gets +1 priority, dcs not in any groups get 0
            dcPriority[dc] = dataCentersGroups.size() - numGroup;
        }
    }

    TVector<TSelectedNode> selectedNodes;
    selectedNodes.reserve(Nodes.size());
    TVector<TSelectedNode> overloadFallbackNodes;
    bool thereAreNodesWithManyStarts = false;

    for (auto& [_, nodeInfo] : Nodes) {
        if (options.TargetNodeFilter != nullptr && !nodeInfo.MatchesFilter(*options.TargetNodeFilter)) {
            continue;
        }
        if (nodeInfo.IsAlive()) {
            if (nodeInfo.IsAllowedToRunTablet(tablet, &debugState)) {
                if (nodeInfo.IsAbleToScheduleTablet()) {
                    const auto fit = nodeInfo.GetTabletFit(tablet, &debugState);
                    if (fit == ETabletFit::Fits || (allowOverloadFallback && fit == ETabletFit::FitsAboveMoveThreshold)) {
                        auto& candidates = fit == ETabletFit::Fits ? selectedNodes : overloadFallbackNodes;
                        double usage = nodeInfo.GetNodeUsageForTablet(tablet, true, true);
                        candidates.emplace_back(usage, &nodeInfo);
                        YDB_LOG_TRACE("[FBN] selected node usage",
                            {"logPrefix", GetLogPrefix()},
                            {"tablet", tablet},
                            {"usage", Sprintf("%.9f", usage)},
                            {"nodeId", nodeInfo.Id});
                    } else {
                        YDB_LOG_TRACE("[FBN] node cannot run tablet",
                            {"logPrefix", GetLogPrefix()},
                            {"tablet", tablet},
                            {"nodeId", nodeInfo.Id});
                    }
                } else {
                    YDB_LOG_TRACE("[FBN] node cannot schedule tablet",
                        {"logPrefix", GetLogPrefix()},
                        {"tablet", tablet},
                        {"nodeId", nodeInfo.Id});
                    thereAreNodesWithManyStarts = true;
                    if (GetBootStrategy() == NKikimrConfig::THiveConfig::HIVE_BOOT_STRATEGY_BALANCED) {
                        tablet.BootState = BootStateTooManyStarting;
                        RecordTabletBootFailure(tablet, EHiveEventReason::TooManyStarting);
                        return TTooManyTabletsStarting();
                    }
                }
            } else {
                YDB_LOG_TRACE("[FBN] node is not allowed to run tablet",
                    {"logPrefix", GetLogPrefix()},
                    {"nodeId", nodeInfo.Id},
                    {"tablet", tablet},
                    {"servicedDomains", nodeInfo.ServicedDomains},
                    {"objectDomain", tablet.GetLeader().ObjectDomain},
                    {"allowedDomains", tablet.GetNodeFilter().AllowedDomains},
                    {"effectiveAllowedDomains", tablet.GetNodeFilter().GetEffectiveAllowedDomains()});
            }
        } else {
            YDB_LOG_TRACE("[FBN] node is not alive",
                {"logPrefix", GetLogPrefix()},
                {"tablet", tablet},
                {"nodeId", nodeInfo.Id});
            debugState.NodesDead++;
        }
    }

    if (selectedNodes.empty() && !overloadFallbackNodes.empty()) {
        selectedNodes = std::move(overloadFallbackNodes);
    }

    YDB_LOG_TRACE("[FBN] selected nodes count",
        {"logPrefix", GetLogPrefix()},
        {"tablet", tablet},
        {"selectedNodesCount", selectedNodes.size()});
    if (selectedNodes.empty() && thereAreNodesWithManyStarts) {
        YDB_LOG_TRACE("[FBN] all available nodes are booting too many tablets",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet});
        return TTooManyTabletsStarting();
    }

    TNodeInfo* selectedNode = nullptr;
    if (!selectedNodes.empty()) {
        selectedNodes = SelectMaxPriorityNodes(std::move(selectedNodes), tablet, dcPriority);
        YDB_LOG_TRACE("[FBN] selected max priority nodes count",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet},
            {"selectedNodesCount", selectedNodes.size()});

        switch (GetNodeSelectStrategy()) {
            case NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_WEIGHTED_RANDOM:
                selectedNode = SelectNode<NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_WEIGHTED_RANDOM>(selectedNodes);
                break;
            case NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_EXACT_MIN:
                selectedNode = SelectNode<NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_EXACT_MIN>(selectedNodes);
                break;
            case NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_RANDOM_MIN_7P:
                selectedNode = SelectNode<NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_RANDOM_MIN_7P>(selectedNodes);
                break;
            case NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_RANDOM:
            default:
                selectedNode = SelectNode<NKikimrConfig::THiveConfig::HIVE_NODE_SELECT_STRATEGY_RANDOM>(selectedNodes);
                break;
        }
    }
    if (selectedNode != nullptr) {
        YDB_LOG_TRACE("[FBN] selected node",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet},
            {"nodeId", selectedNode->Id});
        tablet.BootState = BootStateStarting;
        return selectedNode;
    } else {
        YDB_LOG_TRACE("[FBN] no node was selected",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet});

        ui32 nodesLeft = Nodes.size();

        if (tablet.IsFollower() && debugState.LeaderNotRunning) {
            tablet.BootState = BootStateLeaderNotRunning;
            RecordTabletBootFailure(tablet, EHiveEventReason::LeaderNotRunning);
            return TNoNodeFound();
        }
        if (debugState.NodesDead == nodesLeft) {
            tablet.BootState = BootStateAllNodesAreDead;
            RecordTabletBootFailure(tablet, EHiveEventReason::AllNodesDead);
            return TNoNodeFound();
        }
        nodesLeft -= debugState.NodesDead;
        if (debugState.NodesDown == nodesLeft) {
            tablet.BootState = BootStateAllNodesAreDeadOrDown;
            RecordTabletBootFailure(tablet, EHiveEventReason::AllNodesDeadOrDown);
            return TNoNodeFound();
        }
        nodesLeft -= debugState.NodesDown;
        if (debugState.NodesNotAllowed + debugState.NodesInDatacentersNotAllowed == nodesLeft) {
            tablet.BootState = BootStateNoNodesAllowedToRun;
            RecordTabletBootFailure(tablet, EHiveEventReason::NoNodesAllowedToRun);
            return TNoNodeFound();
        }
        nodesLeft -= debugState.NodesNotAllowed;
        nodesLeft -= debugState.NodesInDatacentersNotAllowed;
        if (debugState.NodesWithSomeoneFromOurFamily == nodesLeft) {
            tablet.BootState = BootStateWeFilledAllAvailableNodes;
            RecordTabletBootFailure(tablet, EHiveEventReason::FamilyFilledAllNodes);
            return TNoNodeFound();
        }
        nodesLeft -= debugState.NodesWithSomeoneFromOurFamily;
        if (debugState.NodesWithoutDomain == nodesLeft) {
            tablet.BootState = TStringBuilder() << "Can't find domain " << tablet.GetNodeFilter().GetEffectiveAllowedDomains();
            RecordTabletBootFailure(tablet, EHiveEventReason::DomainNotFound, TStringBuilder() << "domains=" << tablet.GetNodeFilter().GetEffectiveAllowedDomains());
            return TNoNodeFound();
        }
        nodesLeft -= debugState.NodesWithoutDomain;
        if (tablet.IsFollower() && debugState.NodesFilledWithDatacenterFollowers == nodesLeft) {
            tablet.BootState = BootStateNotEnoughDatacenters;
            RecordTabletBootFailure(tablet, EHiveEventReason::NotEnoughDatacenters);
            return TNoNodeFound();
        }
        if (debugState.NodesWithoutResources == nodesLeft) {
            tablet.BootState = BootStateNotEnoughResources;
            RecordTabletBootFailure(tablet, EHiveEventReason::NotEnoughResources);
            return TNotEnoughResources();
        }
        if (debugState.NodesWithoutLocation == nodesLeft) {
            tablet.BootState = BootStateNodesLocationUnknown;
            RecordTabletBootFailure(tablet, EHiveEventReason::NodesLocationUnknown);
            return TNoNodeFound();
        }

        TStringBuilder state;

        if (debugState.LeaderNotRunning) {
            state << "LeaderNotRunning;";
        }
        if (debugState.NodesDead) {
            state << "NodesDead:" << debugState.NodesDead << ";";
        }
        if (debugState.NodesDown) {
            state << "NodesDown:" << debugState.NodesDown << ";";
        }
        if (debugState.NodesNotAllowed) {
            state << "NodesNotAllowed:" << debugState.NodesNotAllowed << ";";
        }
        if (debugState.NodesInDatacentersNotAllowed) {
            state << "NodesInDatacentersNotAllowed:" << debugState.NodesInDatacentersNotAllowed << ";";
        }
        if (debugState.NodesWithLeaderNotLocal) {
            state << "NodesWithLeaderNotLocal:" << debugState.NodesWithLeaderNotLocal << ";";
        }
        if (debugState.NodesWithoutDomain) {
            state << "NodesWithoutDomain:" << debugState.NodesWithoutDomain << ";";
        }
        if (debugState.NodesFilledWithDatacenterFollowers) {
            state << "NodesFilledWithDatacenterFollowers:" << debugState.NodesFilledWithDatacenterFollowers << ";";
        }
        if (debugState.NodesWithoutResources) {
            state << "NodesWithoutResources:" << debugState.NodesWithoutResources << ";";
        }
        if (debugState.NodesWithSomeoneFromOurFamily) {
            state << "NodesWithSomeoneFromOurFamily:" << debugState.NodesWithSomeoneFromOurFamily << ";";
        }
        if (debugState.NodesWithoutLocation) {
            state << "NodesWithoutLocation:" << debugState.NodesWithoutLocation << ";";
        }
        tablet.BootState = state;

        return TNoNodeFound();
    }
}

const TNodeLocation& THive::GetNodeLocation(TNodeId nodeId) const {
    auto it = NodesInfo.find(nodeId);
    if (it != NodesInfo.end())
        return it->second.Location;
    static TNodeLocation defaultLocation;
    return defaultLocation;
}

TNodeInfo& THive::GetNode(TNodeId nodeId) {
    auto it = Nodes.find(nodeId);
    if (it == Nodes.end()) {
        it = Nodes.emplace(std::piecewise_construct, std::tuple<TNodeId>(nodeId), std::tuple<TNodeId, THive&>(nodeId, *this)).first;
        TabletCounters->Simple()[NHive::COUNTER_NODES_TOTAL].Add(1);
        UpdateNodeSegments(&it->second);
    }
    return it->second;
}

TNodeInfo* THive::FindNode(TNodeId nodeId) {
    auto it = Nodes.find(nodeId);
    if (it == Nodes.end())
        return nullptr;
    return &it->second;
}

TLeaderTabletInfo& THive::GetTablet(TTabletId tabletId) {
    auto it = Tablets.find(tabletId);
    if (it == Tablets.end()) {
        it = Tablets.emplace(std::piecewise_construct, std::tuple<TTabletId>(tabletId), std::tuple<TTabletId, THive&>(tabletId, *this)).first;
        UpdateCounterTabletsTotal(+1);
    }
    return it->second;
}

TLeaderTabletInfo* THive::FindTablet(TTabletId tabletId) {
    auto it = Tablets.find(tabletId);
    if (it == Tablets.end() || it->second.IsDeleting())
        return nullptr;
    return &it->second;
}

TLeaderTabletInfo* THive::FindTabletEvenInDeleting(TTabletId tabletId) {
    auto it = Tablets.find(tabletId);
    if (it == Tablets.end())
        return nullptr;
    return &it->second;
}

TTabletInfo& THive::GetTablet(TTabletId tabletId, TFollowerId followerId) {
    TLeaderTabletInfo& leader = GetTablet(tabletId);
    return leader.GetTablet(followerId);
}

TTabletInfo* THive::FindTablet(TTabletId tabletId, TFollowerId followerId) {
    TLeaderTabletInfo* leader = FindTablet(tabletId);
    if (leader == nullptr) {
        return nullptr;
    }
    return leader->FindTablet(followerId);
}

TTabletInfo* THive::FindTabletEvenInDeleting(TTabletId tabletId, TFollowerId followerId) {
    TLeaderTabletInfo* leader = FindTabletEvenInDeleting(tabletId);
    if (leader == nullptr) {
        return nullptr;
    }
    return leader->FindTablet(followerId);
}

TStoragePoolInfo& THive::GetStoragePool(const TString& name) {
    auto it = StoragePools.find(name);
    if (it == StoragePools.end()) {
        it = StoragePools.emplace(std::piecewise_construct, std::tuple<TString>(name), std::tuple<TString, THive*>(name, this)).first;
    }
    return it->second;
}

TStoragePoolInfo* THive::FindStoragePool(const TString& name) {
    auto it = StoragePools.find(name);
    if (it == StoragePools.end()) {
        return nullptr;
    }
    return &it->second;
}

TDomainInfo* THive::FindDomain(TSubDomainKey key) {
    auto it = Domains.find(key);
    if (it == Domains.end()) {
        return nullptr;
    }
    return &it->second;
}

const TDomainInfo* THive::FindDomain(TSubDomainKey key) const {
    auto it = Domains.find(key);
    if (it == Domains.end()) {
        return nullptr;
    }
    return &it->second;
}

void THive::DeleteTablet(TTabletId tabletId) {
    auto it = Tablets.find(tabletId);
    if (it != Tablets.end()) {
        TLeaderTabletInfo& tablet(it->second);
        tablet.BecomeStopped(EHiveEventReason::Deleting);
        for (TFollowerTabletInfo& follower : tablet.Followers) {
            follower.BecomeStopped(EHiveEventReason::Deleting);
        }
        ReportDeletedToWhiteboard(tablet);
        tablet.ReleaseAllocationUnits();
        OwnerToTablet.erase(tablet.Owner);
        if (tablet.Category) {
            tablet.Category->Tablets.erase(&tablet);
        }
        auto itObj = ObjectToTabletMetrics.find(tablet.ObjectId);
        if (itObj != ObjectToTabletMetrics.end()) {
            itObj->second.DecreaseCount();
            if (itObj->second.Counter == 0) {
                ObjectToTabletMetrics.erase(itObj);
            }
        }
        auto itType = TabletTypeToTabletMetrics.find(tablet.Type);
        if (itType != TabletTypeToTabletMetrics.end()) {
            itType->second.DecreaseCount();
            if (itType->second.Counter == 0) {
                TabletTypeToTabletMetrics.erase(itType);
            }
        }
        for (auto nt = Nodes.begin(); nt != Nodes.end(); ++nt) {
            for (auto st = nt->second.Tablets.begin(); st != nt->second.Tablets.end(); ++st) {
                if (!(st->second.count(&tablet) == 0)) {
                    YDB_LOG_ERROR("DeleteTablet: tablet still present on node",
                        {"logPrefix", GetLogPrefix()},
                        {"nodeId", nt->first},
                        {"volatileState", TTabletInfo::EVolatileStateName(st->first)});
                }
            }
            if (!(nt->second.LockedTablets.count(&tablet) == 0)) {
                YDB_LOG_ERROR("DeleteTablet: tablet still present in node locked set",
                    {"logPrefix", GetLogPrefix()},
                    {"nodeId", nt->first});
            }
        }
        for (const auto& followerGroup : tablet.FollowerGroups) {
            for (auto& [_, dataCenter] : DataCenters) {
                dataCenter.Followers.erase({tabletId, followerGroup.Id});
            }
        }
        const i64 tabletsTotalDiff = -1 - (tablet.Followers.size());
        UpdateCounterTabletsTotal(tabletsTotalDiff);
        UpdateDomainTabletsTotal(tablet.ObjectDomain, tabletsTotalDiff);
        Tablets.erase(it);
    }
}

void THive::DeleteNode(TNodeId nodeId) {
    TabletCounters->Simple()[NHive::COUNTER_NODES_TOTAL].Sub(1);
    RemoveNodeFromSegments(nodeId);
    if (TNodeInfo* node = FindNode(nodeId)) {
        node->DropCounters();
    }
    Nodes.erase(nodeId);
}

TTabletCategoryInfo& THive::GetTabletCategory(TTabletCategoryId tabletCategoryId) {
    auto it = TabletCategories.find(tabletCategoryId);
    if (it == TabletCategories.end())
        it = TabletCategories.emplace(tabletCategoryId, tabletCategoryId).first; // emplace()
    return it->second;
}

void THive::KillNode(TNodeId nodeId, const TActorId& local, EHiveEventReason reason, TString reasonDetails) {
    TNodeInfo* node = FindNode(nodeId);
    if (node != nullptr) {
        TVector<TTabletInfo*> tabletsToKill;
        for (const auto& t : node->Tablets) {
            for (TTabletInfo* tablet : t.second) {
                tabletsToKill.push_back(tablet);
            }
        }
        for (TTabletInfo* tablet : tabletsToKill) {
            Execute(CreateRestartTablet(tablet->GetFullTabletId()));
        }
    }
    Execute(CreateKillNode(nodeId, local, reason, std::move(reasonDetails)));
}

void THive::UpdateDomainTabletsTotal(const TSubDomainKey& objectDomain, i64 tabletsTotalDiff) {
    if (objectDomain) {
        Domains[objectDomain].TabletsTotal += tabletsTotalDiff;
    }
}

void THive::UpdateDomainTabletsAlive(const TSubDomainKey& objectDomain, i64 tabletsAliveDiff, const TSubDomainKey& tabletNodeDomain) {
    if (objectDomain) {
        Domains[objectDomain].TabletsAlive += tabletsAliveDiff;
        if (tabletNodeDomain == objectDomain) {
            Domains[objectDomain].TabletsAliveInObjectDomain += tabletsAliveDiff;
        }
    }
}

void THive::SetCounterTabletsTotal(ui64 tabletsTotal) {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_TABLETS_TOTAL];
        TabletsTotal = tabletsTotal;
        counter.Set(TabletsTotal);
        TabletCounters->Simple()[NHive::COUNTER_STATE_DONE].Set(TabletsTotal == TabletsAlive ? 1 : 0);
    }
}

void THive::UpdateCounterTabletsTotal(i64 tabletsTotalDiff) {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_TABLETS_TOTAL];
        TabletsTotal = counter.Get() + tabletsTotalDiff;
        counter.Set(TabletsTotal);
        TabletCounters->Simple()[NHive::COUNTER_STATE_DONE].Set(TabletsTotal == TabletsAlive ? 1 : 0);
    }
}

void THive::UpdateCounterTabletsAlive(i64 tabletsAliveDiff) {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_TABLETS_ALIVE];
        TabletsAlive = counter.Get() + tabletsAliveDiff;
        counter.Set(TabletsAlive);
        TabletCounters->Simple()[NHive::COUNTER_STATE_DONE].Set(TabletsTotal == TabletsAlive ? 1 : 0);
    }
}

void THive::UpdateCounterBootQueueSize(ui64 bootQueueSize) {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_BOOTQUEUE_SIZE];
        counter.Set(bootQueueSize);
    }
}
void THive::UpdateCounterEventQueueSize(i64 eventQueueSizeDiff) {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_EVENTQUEUE_SIZE];
        auto newValue = counter.Get() + eventQueueSizeDiff;
        counter.Set(newValue);
    }
}

void THive::UpdateCounterNodesConnected(i64 nodesConnectedDiff) {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_NODES_CONNECTED];
        auto newValue = counter.Get() + nodesConnectedDiff;
        counter.Set(newValue);
    }
}

void THive::UpdateCounterTabletsStarting(i64 tabletsStartingDiff) {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_TABLETS_STARTING];
        auto newValue = counter.Get() + tabletsStartingDiff;
        counter.Set(newValue);
    }
}

void THive::UpdateCounterPingQueueSize() {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_PINGQUEUE_SIZE];
        counter.Set(NodePingQueue.size());
    }
}

void THive::UpdateCounterTabletChannelHistorySize() {
    auto& histogram = TabletCounters->Percentile()[NHive::COUNTER_TABLET_CHANNEL_HISTORY_SIZE];
    histogram.Clear();
    for (const auto& [_, tablet] : Tablets) {
        for (const auto& channel : tablet.TabletStorageInfo->Channels) {
            histogram.IncrementFor(channel.History.size());
        }
    }
}

void THive::UpdateCounterNodesDown(i64 nodesDownDiff) {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_NODES_DOWN];
        auto newValue = counter.Get() + nodesDownDiff;
        counter.Set(newValue);
    }
}

void THive::UpdateCounterNodesFrozen(i64 nodesFrozenDiff) {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_NODES_FROZEN];
        auto newValue = counter.Get() + nodesFrozenDiff;
        counter.Set(newValue);
    }
}

void THive::UpdateCounterDeleteTabletQueueSize() {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_DELETE_TABLET_QUEUE_SIZE];
        counter.Set(DeleteTabletQueue.size());
    }
}

void THive::UpdateCounterTabletsDeleting() {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_TABLETS_DELETING];
        counter.Set(DeleteTabletInProgress);
    }
}

void THive::UpdateCounterTabletsReassigning(i64 tabletsReassigningDiff) {
    if (TabletCounters != nullptr) {
        auto& counter = TabletCounters->Simple()[NHive::COUNTER_TABLETS_REASSIGNING];
        auto newValue = counter.Get() + tabletsReassigningDiff;
        counter.Set(newValue);
    }
}

void THive::UpdateCounterShrinkRemainingHistory() {
    if (TabletCounters == nullptr) {
        return;
    }
    i64 pools = 0;
    i64 entries = 0;
    std::unordered_set<TTabletId> tablets;
    for (const auto& [name, pool] : StoragePools) {
        if (pool.RemainingHistory.empty()) {
            continue;
        }
        ++pools;
        entries += pool.RemainingHistory.size();
        for (const auto& entry : pool.RemainingHistory) {
            tablets.insert(entry.Tablet);
        }
    }
    TabletCounters->Simple()[NHive::COUNTER_SHRINK_POOLS].Set(pools);
    TabletCounters->Simple()[NHive::COUNTER_SHRINK_HISTORY_ENTRIES].Set(entries);
    TabletCounters->Simple()[NHive::COUNTER_SHRINK_HISTORY_TABLETS].Set(tablets.size());
}

void THive::UpdateShrinkMoveDataCounters(i64 inFlightDiff, i64 queuedDiff) {
    if (TabletCounters != nullptr) {
        TabletCounters->Simple()[NHive::COUNTER_SHRINK_MOVE_DATA_INFLIGHT].Add(inFlightDiff);
        TabletCounters->Simple()[NHive::COUNTER_SHRINK_MOVE_DATA_QUEUED].Add(queuedDiff);
    }
}

void THive::OnShrinkMoveDataSent() {
    if (TabletCounters != nullptr) {
        TabletCounters->Cumulative()[NHive::COUNTER_SHRINK_MOVE_DATA_SENT].Increment(1);
    }
}

void THive::OnShrinkMoveDataAnswered() {
    if (TabletCounters != nullptr) {
        TabletCounters->Cumulative()[NHive::COUNTER_SHRINK_MOVE_DATA_ANSWERED].Increment(1);
    }
}

void THive::OnShrinkMoveDataRetried() {
    if (TabletCounters != nullptr) {
        TabletCounters->Cumulative()[NHive::COUNTER_SHRINK_MOVE_DATA_RETRIED].Increment(1);
    }
}

void THive::RecordTabletMove(TInstant timestamp, const TTabletInfo& tablet, const TNodeInfo& from, const TNodeInfo& to, EHiveEventReason reason, TString details) {
    const TTabletMoveInfo moveInfo(timestamp, tablet, from.Id, to.Id);
    RecordTabletEvent(tablet, EHiveEventType::Moved, reason,
        TStringBuilder() << "from=" << moveInfo.From << " to=" << moveInfo.To << (details.empty() ? "" : " ") << details);
    TabletMoveHistory.PushBack(moveInfo);
    TabletCounters->Cumulative()[NHive::COUNTER_TABLETS_MOVED].Increment(1);
    if (from.Counters) {
        from.Counters->TabletsMovedFromNode->Inc();
    }
    if (to.Counters) {
        to.Counters->TabletsMovedToNode->Inc();
    }
    if (TabletMoveSamplesForLog.size() < MOVE_SAMPLES_PER_LOG_ENTRY) {
        TabletMoveSamplesForLog.push_back(moveInfo);
        std::push_heap(TabletMoveSamplesForLog.begin(), TabletMoveSamplesForLog.end(), std::greater<TTabletMoveInfo>{});
    } else if (moveInfo.Priority > TabletMoveSamplesForLog.front().Priority) {
        TabletMoveSamplesForLog.push_back(moveInfo);
        std::pop_heap(TabletMoveSamplesForLog.begin(), TabletMoveSamplesForLog.end(), std::greater<TTabletMoveInfo>{});
        TabletMoveSamplesForLog.pop_back();
    }
    TabletMovesByTypeForLog[moveInfo.TabletType]++;
    if (!LogTabletMovesScheduled) {
        LogTabletMovesScheduled = true;
        LogTabletMovesSchedulingTime = moveInfo.Timestamp;
        Schedule(TDuration::Minutes(5), NActors::NewEvent<TEvPrivate::TEvLogTabletMoves>());
    }
}

bool THive::DomainHasNodes(const TSubDomainKey &domainKey) const {
    return !DomainsView.IsEmpty(domainKey);
}

TResourceNormalizedValues THive::GetStDevResourceValues() const {
    TVector<TResourceNormalizedValues> values;
    values.reserve(Nodes.size());
    for (const auto& ni : Nodes) {
        if (ni.second.IsAlive() && !ni.second.Down) {
            values.push_back(NormalizeRawValues(ni.second.GetResourceCurrentValues(), ni.second.GetResourceMaximumValues()));
        }
    }
    return GetStDev(values);
}

THive::TMoveExpediency THive::CheckTabletMoveExpediency(const TTabletInfo& tablet, const TNodeInfo& node) const {
    if (!tablet.IsAlive()) {
        YDB_LOG_TRACE("[TME] move to node is expedient because tablet is not alive",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet},
            {"nodeId", node.Id});
        return {.Expedient = true, .Reason = EHiveEventReason::TabletNotAlive};
    }
    if (tablet.Node->Freeze) {
        YDB_LOG_TRACE("[TME] move is not expedient because source node is frozen",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet},
            {"tabletNodeId", tablet.NodeId},
            {"nodeId", node.Id});
        return {.Expedient = false};
    }
    if (node.Freeze) {
        YDB_LOG_TRACE("[TME] move is not expedient because target node is frozen",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet},
            {"tabletNodeId", tablet.NodeId},
            {"nodeId", node.Id});
        return {.Expedient = false};
    }
    if (tablet.Node->Down) {
        YDB_LOG_TRACE("[TME] move is expedient because source node is down",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet},
            {"tabletNodeId", tablet.NodeId},
            {"nodeId", node.Id});
        return {.Expedient = true, .Reason = EHiveEventReason::SourceNodeDown};
    }
    if (!tablet.Node->IsAllowedToRunTablet(tablet)) {
        YDB_LOG_TRACE("[TME] move is expedient because current node cannot run tablet",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet},
            {"tabletNodeId", tablet.NodeId},
            {"nodeId", node.Id});
        return {.Expedient = true, .Reason = EHiveEventReason::SourceNodeCannotRunTablet};
    }
    if (tablet.Node->Id == node.Id) {
        YDB_LOG_TRACE("[TME] move is not expedient because target node is the same",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet},
            {"tabletNodeId", tablet.NodeId},
            {"nodeId", node.Id});
        return {.Expedient = false};
    }
    if (tablet.Node->IsOverloaded() && !node.IsOverloaded()) {
        YDB_LOG_TRACE("[TME] move is forcefully expedient because source node is overloaded",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet},
            {"tabletNodeId", tablet.NodeId},
            {"nodeId", node.Id});
        return {.Expedient = true, .Reason = EHiveEventReason::SourceNodeOverloaded};
    }
    if (GetSpreadNeighbours() && tablet.Node->GetTabletNeighboursCount(tablet) > node.GetTabletNeighboursCount(tablet)) {
        YDB_LOG_TRACE("[TME] move is expedient because it spreads neighbours",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet},
            {"tabletNodeId", tablet.NodeId},
            {"nodeId", node.Id});
        return {.Expedient = true, .Reason = EHiveEventReason::SpreadNeighbours};
    }

    if (!GetCheckMoveExpediency()) {
        YDB_LOG_TRACE("[TME] move is forcefully expedient because CheckMoveExpediency is disabled",
            {"logPrefix", GetLogPrefix()},
            {"tablet", tablet},
            {"tabletNodeId", tablet.NodeId},
            {"nodeId", node.Id});
        return {.Expedient = true, .Reason = EHiveEventReason::ExpediencyCheckDisabled};
    }

    TVector<TResourceNormalizedValues> values;
    std::size_t oldNode = std::numeric_limits<std::size_t>::max();
    std::size_t newNode = std::numeric_limits<std::size_t>::max();
    values.reserve(Nodes.size());
    for (const auto& ni : Nodes) {
        if (ni.second.IsAlive() && !ni.second.Down) {
            if (ni.first == node.Id)
                newNode = values.size();
            if (ni.first == tablet.Node->Id)
                oldNode = values.size();
            values.push_back(NormalizeRawValues(ni.second.GetResourceCurrentValues(), ni.second.GetResourceMaximumValues()));
        }
    }

    if (oldNode == std::numeric_limits<std::size_t>::max()
            || newNode == std::numeric_limits<std::size_t>::max()) {
        return {.Expedient = false};
    }

    auto tabletResources = tablet.GetResourceCurrentValues();
//    NMetrics::TResourceMetrics::TResourceNormalizedValues oldValues = values[oldNode];
//    NMetrics::TResourceMetrics::TResourceNormalizedValues newValues = values[newNode] + NMetrics::TResourceMetrics::Normalize(tabletResources, node.GetResourceMaximumValues());
//    return sum(newValues) < sum(oldValues);

    TResourceNormalizedValues beforeStDev = GetStDev(values);
    values[oldNode] -= NormalizeRawValues(tabletResources, tablet.Node->GetResourceMaximumValues());
    values[newNode] += NormalizeRawValues(tabletResources, node.GetResourceMaximumValues());
    TResourceNormalizedValues afterStDev = GetStDev(values);
    tablet.FilterRawValues(beforeStDev);
    tablet.FilterRawValues(afterStDev);
    double before = max(beforeStDev);
    double after = max(afterStDev);
    const TNamedResourcesMoveEffect named = CheckNamedResourcesMoveEffect(tablet, node);
    const bool improved = after < before || named.Improved;
    // built-in stdev may shift by noise (e.g. default memory of a moved tablet), only a noticeable growth counts
    const bool worsened = after > before + BUILTIN_STDEV_WORSENING_TOLERANCE || named.Worsened;
    const bool result = improved && !worsened;
    YDB_LOG_TRACE("[TME] move expediency based on resource stdev and named resources",
        {"logPrefix", GetLogPrefix()},
        {"tablet", tablet},
        {"tabletNodeId", tablet.NodeId},
        {"nodeId", node.Id},
        {"beforeStDev", beforeStDev},
        {"afterStDev", afterStDev},
        {"namedResource", named.Resource},
        {"namedBefore", named.Before},
        {"namedAfter", named.After},
        {"namedImproved", named.Improved},
        {"namedWorsened", named.Worsened},
        {"expedient", result});
    return {
        .Expedient = result,
        .Reason = after < before ? EHiveEventReason::ResourceStDevImproved : EHiveEventReason::NamedResourceImproved,
        .StDevBefore = before,
        .StDevAfter = after,
        .NamedResource = named.Resource,
        .NamedBefore = named.Before,
        .NamedAfter = named.After,
    };
}

THive::TNamedResourcesMoveEffect THive::CheckNamedResourcesMoveEffect(const TTabletInfo& tablet, const TNodeInfo& node) const {
    TNamedResourcesMoveEffect effect;
    const TNodeInfo* source = tablet.Node;
    if (source == nullptr) {
        return effect;
    }

    auto overCapacity = [](ui64 value, ui64 maximum) -> ui64 {
        return value > maximum ? value - maximum : 0;
    };

    // usage stdev over the nodes which have the resource, with the tablet moved by delta between them
    auto usageStDev = [&](const TString& name, ui64 value, bool moved) -> double {
        double sum = 0;
        double sumSquares = 0;
        size_t count = 0;
        for (const auto& [nodeId, ni] : Nodes) {
            if (!ni.IsAlive() || ni.Down) {
                continue;
            }
            auto maximum = ni.GetNamedResourceMaximum(name);
            if (!maximum) {
                continue;
            }

            double nodeValue = ni.NamedResourceValues.GetValue(name);
            if (moved && nodeId == source->Id) {
                nodeValue -= std::min<double>(nodeValue, value);
            }
            if (moved && nodeId == node.Id) {
                nodeValue += value;
            }

            const double usage = nodeValue / std::max<ui64>(*maximum, 1);
            sum += usage;
            sumSquares += usage * usage;
            ++count;
        }
        if (count == 0) {
            return 0;
        }
        const double mean = sum / count;
        return std::sqrt(std::max(0.0, sumSquares / count - mean * mean));
    };

    for (const auto& v : tablet.GetResourceValues().NamedResources) {
        const auto& settings = GetNamedResourceSettings(v.Name);
        if (!settings.IsBalanced()) {
            continue;
        }

        const auto sourceMaximum = source->GetNamedResourceMaximum(v.Name);
        const auto targetMaximum = node.GetNamedResourceMaximum(v.Name);
        if (!sourceMaximum || !targetMaximum) {
            continue; // capacity unknown, the resource does not tell anything about the move
        }

        double before = 0;
        double after = 0;
        switch (settings.BalanceMode) {
            case NKikimrConfig::THiveConfig::TNamedResourceSettings::SATURATION: {
                const ui64 sourceValue = source->NamedResourceValues.GetValue(v.Name);
                const ui64 targetValue = node.NamedResourceValues.GetValue(v.Name);
                before = overCapacity(sourceValue, *sourceMaximum) + overCapacity(targetValue, *targetMaximum);
                after = overCapacity(sourceValue - std::min(sourceValue, v.Value), *sourceMaximum) + overCapacity(targetValue + v.Value, *targetMaximum);
                break;
            }
            case NKikimrConfig::THiveConfig::TNamedResourceSettings::SCATTER:
                before = usageStDev(v.Name, v.Value, false);
                after = usageStDev(v.Name, v.Value, true);
                break;
            default:
                continue;
        }

        if (after < before && !effect.Improved && !effect.Worsened) {
            effect.Resource = v.Name;
            effect.Before = before;
            effect.After = after;
        } else if (after > before && !effect.Worsened) {
            effect.Resource = v.Name;
            effect.Before = before;
            effect.After = after;
        }

        effect.Improved |= after < before;
        effect.Worsened |= after > before;
    }

    return effect;
}

template<std::forward_iterator TIter>
std::optional<TBalancerSettings> THive::CheckNamedResources(TIter begin, TIter end) {
    const auto& names = NamedResourceRegistry.GetKnownNames();
    struct TNodeUsage {
        TNodeId NodeId;
        double Usage;
        ui64 Transferable;
    };
    std::vector<TNodeUsage> usages;
    for (size_t i = 0; i < names.size(); ++i) {
        const size_t index = (NextNamedResourceToCheck + i) % names.size();
        const TString& name = names[index];
        const auto& settings = GetNamedResourceSettings(name);
        if (!settings.IsBalanced()) {
            continue;
        }
        usages.clear();
        for (auto it = begin; it != end; ++it) {
            const TNodeInfo& node = *it;
            if (!node.IsAlive() || node.Down) {
                continue;
            }
            auto usage = node.GetNamedResourceUsage(name);
            if (!usage) {
                continue; // capacity unknown
            }
            usages.push_back({node.Id, *usage, node.NamedResourceValues.GetTransferableValue(name)});
        }
        if (usages.size() < 2) {
            continue;
        }
        std::vector<TNodeId> sources;
        switch (settings.BalanceMode) {
            case NKikimrConfig::THiveConfig::TNamedResourceSettings::SATURATION: {
                bool hasSpareCapacity = false;
                for (const auto& usage : usages) {
                    hasSpareCapacity |= usage.Usage < 1;
                }
                if (!hasSpareCapacity) {
                    break;
                }
                for (const auto& usage : usages) {
                    if (usage.Usage > 1 && usage.Transferable > 0) {
                        sources.push_back(usage.NodeId);
                    }
                }
                break;
            }
            case NKikimrConfig::THiveConfig::TNamedResourceSettings::SCATTER: {
                const double minScatter = settings.MinScatterToBalance;
                if (!(minScatter >= 0.0 && minScatter < 1.0)) {
                    break;
                }
                auto [minIt, maxIt] = std::minmax_element(usages.begin(), usages.end(), [](const TNodeUsage& a, const TNodeUsage& b) {
                    return a.Usage < b.Usage;
                });
                if (maxIt->Usage <= 0 || (maxIt->Usage - minIt->Usage) / maxIt->Usage <= minScatter) {
                    break;
                }
                const double threshold = minIt->Usage / (1.0 - minScatter);
                for (const auto& usage : usages) {
                    if (usage.Usage > threshold && usage.Transferable > 0) {
                        sources.push_back(usage.NodeId);
                    }
                }
                break;
            }
            default:
                break;
        }
        if (sources.empty()) {
            continue;
        }
        YDB_LOG_DEBUG("ProcessTabletBalancer: named resource triggered balancer",
            {"logPrefix", GetLogPrefix()},
            {"resource", name},
            {"sourceNodes", sources});
        NextNamedResourceToCheck = (index + 1) % names.size();
        auto [minIt, maxIt] = std::minmax_element(usages.begin(), usages.end(), [](const TNodeUsage& a, const TNodeUsage& b) {
            return a.Usage < b.Usage;
        });
        const bool saturation = settings.BalanceMode == NKikimrConfig::THiveConfig::TNamedResourceSettings::SATURATION;
        TStringBuilder triggerDetails;
        triggerDetails << "resource=" << name
            << " maxUsage=" << Sprintf("%.3f", maxIt->Usage) << " maxUsageNode=" << maxIt->NodeId
            << " minUsage=" << Sprintf("%.3f", minIt->Usage) << " minUsageNode=" << minIt->NodeId;
        if (!saturation) {
            triggerDetails << " scatter=" << Sprintf("%.3f", (maxIt->Usage - minIt->Usage) / maxIt->Usage)
                << " minScatterToBalance=" << Sprintf("%.3f", settings.MinScatterToBalance);
        }
        triggerDetails << " sourceNodes=" << sources;
        return TBalancerSettings{
            .Type = EBalancerType::ScatterNamed,
            .MaxMovements = (int)CurrentConfig.GetMaxMovementsOnAutoBalancer(),
            .RecheckOnFinish = CurrentConfig.GetContinueAutoBalancer(),
            .MaxInFlight = GetBalancerInflight(),
            .FilterNodeIds = std::move(sources),
            .NamedResource = name,
            .Trigger = saturation ? "named resource saturation" : "named resource scatter",
            .TriggerDetails = triggerDetails,
        };
    }
    return std::nullopt;
}

void THive::FillTabletInfo(NKikimrHive::TEvResponseHiveInfo& response, ui64 tabletId, const TLeaderTabletInfo *info, const NKikimrHive::TEvRequestHiveInfo &req) {
    if (info) {
        TInstant now = TActivationContext::Now();
        TInstant restartsBarrierTime = now - GetTabletRestartWatchPeriod();
        auto& tabletInfo = *response.AddTablets();
        tabletInfo.SetTabletID(tabletId);
        tabletInfo.SetTabletType(info->Type);
        tabletInfo.SetObjectId(info->ObjectId.second);
        tabletInfo.SetState(static_cast<ui32>(info->State));
        tabletInfo.SetTabletBootMode(info->BootMode);
        tabletInfo.SetVolatileState(info->GetVolatileState());
        tabletInfo.SetNodeID(info->NodeId);
        tabletInfo.MutableTabletOwner()->SetOwner(info->Owner.first);
        tabletInfo.MutableTabletOwner()->SetOwnerIdx(info->Owner.second);
        tabletInfo.SetGeneration(info->KnownGeneration);
        tabletInfo.MutableObjectDomain()->CopyFrom(info->ObjectDomain);
        if (info->BalancerPolicy != NKikimrHive::EBalancerPolicy::POLICY_BALANCE) {
            tabletInfo.SetBalancerPolicy(info->BalancerPolicy);
        }
        if (info->IsBackup) {
            tabletInfo.SetIsBackup(true);
        }
        if (!info->IsRunning() && info->Statistics.HasLastAliveTimestamp()) {
            tabletInfo.SetLastAliveTimestamp(info->Statistics.GetLastAliveTimestamp());
        }
        tabletInfo.SetRestartsPerPeriod(info->GetRestartsPerPeriod(restartsBarrierTime));
        if (req.GetReturnMetrics()) {
            info->GetResourceValues().ToProto(tabletInfo.MutableMetrics());
        }
        if (info->InWaitQueue) {
            tabletInfo.SetInWaitQueue(true);
        }
        if (req.GetReturnChannelHistory()) {
            for (const auto& channel : info->TabletStorageInfo->Channels) {
                auto& tabletChannel = *tabletInfo.AddTabletChannels();
                for (const auto& history : channel.History) {
                    auto& tabletHistory = *tabletChannel.AddHistory();
                    tabletHistory.SetGroup(history.GroupID);
                    tabletHistory.SetGeneration(history.FromGeneration);
                    tabletHistory.SetTimestamp(history.Timestamp.MilliSeconds());
                }
            }
        }
        if (req.GetReturnFollowers()) {
            for (const auto& follower : info->Followers) {
                if (req.HasFollowerID() && req.GetFollowerID() != follower.Id)
                    continue;
                NKikimrHive::TTabletInfo& tabletInfo = *response.AddTablets();
                tabletInfo.SetTabletID(tabletId);
                tabletInfo.SetTabletType(info->Type);
                tabletInfo.SetFollowerID(follower.Id);
                tabletInfo.SetVolatileState(follower.GetVolatileState());
                tabletInfo.SetNodeID(follower.NodeId);
                tabletInfo.MutableTabletOwner()->SetOwner(info->Owner.first);
                tabletInfo.MutableTabletOwner()->SetOwnerIdx(info->Owner.second);
                tabletInfo.MutableObjectDomain()->CopyFrom(info->ObjectDomain);
                if (!follower.IsRunning()) {
                    tabletInfo.SetLastAliveTimestamp(follower.Statistics.GetLastAliveTimestamp());
                }
                tabletInfo.SetRestartsPerPeriod(follower.GetRestartsPerPeriod(restartsBarrierTime));
                if (req.GetReturnMetrics()) {
                    follower.GetResourceValues().ToProto(tabletInfo.MutableMetrics());
                }
            }
        }
        if (info->LockedToActor) {
            ActorIdToProto(info->LockedToActor, tabletInfo.MutableLockedToActor());
        }
    }
}

void THive::Handle(TEvHive::TEvRequestHiveInfo::TPtr& ev) {
    YDB_LOG_TRACE("Handle TEvHive::TEvRequestHiveInfo:",
        {"logPrefix", GetLogPrefix()});
    const auto& record = ev->Get()->Record;
    TAutoPtr<TEvHive::TEvResponseHiveInfo> response = new TEvHive::TEvResponseHiveInfo();
    if (record.HasTabletID()) {
        TTabletId tabletId = record.GetTabletID();
        NKikimrHive::TForwardRequest forwardRequest;
        if (CheckForForwardTabletRequest(tabletId, forwardRequest)) {
            response->Record.MutableForwardRequest()->CopyFrom(forwardRequest);
        }
        const TLeaderTabletInfo* tablet = FindTablet(tabletId);
        if (tablet) {
            FillTabletInfo(response->Record, record.GetTabletID(), tablet, record);
        } else {
            YDB_LOG_WARN("Handle TEvHive::TEvRequestHiveInfo: tablet not found",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", tabletId});
        }
    } else {
        std::optional<TSubDomainKey> filterObjectDomain;
        if (record.HasFilterTabletsByObjectDomain()) {
            filterObjectDomain = TSubDomainKey(record.GetFilterTabletsByObjectDomain());
        }
        response->Record.MutableTablets()->Reserve(Tablets.size());
        for (auto it = Tablets.begin(); it != Tablets.end(); ++it) {
            if (record.HasTabletType() && record.GetTabletType() != it->second.Type) {
                continue;
            }
            if (filterObjectDomain && it->second.NodeFilter.ObjectDomain != *filterObjectDomain) {
                continue;
            }
            if (it->second.IsDeleting()) {
                continue;
            }
            FillTabletInfo(response->Record, it->first, &it->second, record);
        }
        response->Record.set_starttimetimestamp(StartTime().MilliSeconds());
        response->Record.set_responsetimestamp(TAppData::TimeProvider->Now().MilliSeconds());
    }

    Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

NKikimrTabletBase::TMetrics& operator +=(NKikimrTabletBase::TMetrics& metrics, const NKikimrTabletBase::TMetrics& toAdd) {
    if (toAdd.HasCPU()) {
        metrics.SetCPU(metrics.GetCPU() + toAdd.GetCPU());
    }
    if (toAdd.HasMemory()) {
        metrics.SetMemory(metrics.GetMemory() + toAdd.GetMemory());
    }
    if (toAdd.HasNetwork()) {
        metrics.SetNetwork(metrics.GetNetwork() + toAdd.GetNetwork());
    }
    if (toAdd.HasStorage()) {
        metrics.SetStorage(metrics.GetStorage() + toAdd.GetStorage());
    }
    if (toAdd.HasReadThroughput()) {
        metrics.SetReadThroughput(metrics.GetReadThroughput() + toAdd.GetReadThroughput());
    }
    if (toAdd.HasWriteThroughput()) {
        metrics.SetWriteThroughput(metrics.GetWriteThroughput() + toAdd.GetWriteThroughput());
    }
    return metrics;
}

void THive::Handle(TEvHive::TEvRequestHiveDomainStats::TPtr& ev) {
    struct TSubDomainStats {
        THashMap<TTabletInfo::EVolatileState, ui32> StateCounter;
        THashSet<TNodeId> NodeIds;
        ui32 AliveNodes = 0;
        TMetrics Metrics;
    };

    THashMap<TSubDomainKey, TSubDomainStats> subDomainStats;

    for (auto it = Tablets.begin(); it != Tablets.end(); ++it) {
        const TLeaderTabletInfo& tablet = it->second;
        TSubDomainKey domain = tablet.ObjectDomain;
        TSubDomainStats& stats = subDomainStats[domain];
        stats.StateCounter[tablet.GetVolatileState()]++;
        if (ev->Get()->Record.GetReturnMetrics()) {
            stats.Metrics += tablet.GetResourceValues();
        }
    }

    for (auto it = Nodes.begin(); it != Nodes.end(); ++it) {
        const TNodeInfo& node = it->second;
        for (const TSubDomainKey& domain : node.ServicedDomains) {
            TSubDomainStats& stats = subDomainStats[domain];
            if (node.IsAlive()) {
                stats.AliveNodes++;
                stats.NodeIds.emplace(node.Id);
            }
        }
    }

    THolder<TEvHive::TEvResponseHiveDomainStats> response = MakeHolder<TEvHive::TEvResponseHiveDomainStats>();
    auto& record = response->Record;

    for (const auto& pr1 : subDomainStats) {
        auto& domainStats = *record.AddDomainStats();
        domainStats.SetShardId(pr1.first.first);
        domainStats.SetPathId(pr1.first.second);
        if (ev->Get()->Record.GetReturnMetrics()) {
            pr1.second.Metrics.ToProto(domainStats.MutableMetrics());
        }
        for (const auto& pr2 : pr1.second.StateCounter) {
            auto& stateStats = *domainStats.AddStateStats();
            stateStats.SetVolatileState(pr2.first);
            stateStats.SetCount(pr2.second);
        }
        for (const TNodeId nodeId : pr1.second.NodeIds) {
            domainStats.AddNodeIds(nodeId);
        }
        domainStats.SetAliveNodes(pr1.second.AliveNodes);
    }

    Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void THive::Handle(TEvHive::TEvRequestHiveNodeStats::TPtr& ev) {
    const auto& request(ev->Get()->Record);
    TInstant now = TActivationContext::Now();
    TInstant restartsBarrierTime = now - GetNodeRestartWatchPeriod();
    THolder<TEvHive::TEvResponseHiveNodeStats> response = MakeHolder<TEvHive::TEvResponseHiveNodeStats>();
    auto& record = response->Record;
    if (request.GetReturnExtendedTabletInfo()) {
        record.SetExtendedTabletInfo(true);
    }
    for (auto it = Nodes.begin(); it != Nodes.end(); ++it) {
        TNodeInfo& node = it->second;
        if (node.IsUnknown()) {
            continue;
        }
        auto& nodeStats = *record.AddNodeStats();
        nodeStats.SetNodeId(node.Id);
        if (const auto& domain = node.GetServicedDomain()) {
            nodeStats.MutableNodeDomain()->CopyFrom(domain);
        }
        if (!node.Name.empty()) {
            nodeStats.SetNodeName(node.Name);
        }
        if (node.BridgePileId) {
            node.BridgePileId.CopyToProto(&nodeStats, &NKikimrHive::THiveNodeStats::SetBridgePileId);
        }
        if (request.GetReturnExtendedTabletInfo()) {
            if (request.HasFilterTabletsByPathId()) {
                auto itTabletsOfObject = node.TabletsOfObject.find({request.GetFilterTabletsBySchemeShardId(), request.GetFilterTabletsByPathId()});
                if (itTabletsOfObject != node.TabletsOfObject.end()) {
                    std::vector<std::vector<ui32>> tabletStateToTypeToCount;
                    tabletStateToTypeToCount.resize(NKikimrHive::ETabletVolatileState_ARRAYSIZE);
                    for (const TTabletInfo* tablet : itTabletsOfObject->second) {
                        NKikimrHive::ETabletVolatileState state = tablet->GetVolatileState();
                        if (state > NKikimrHive::ETabletVolatileState_MAX) {
                            continue;
                        }
                        std::vector<ui32>& tabletTypeToCount(tabletStateToTypeToCount[state]);
                        TTabletTypes::EType type = tablet->GetTabletType();
                        if (static_cast<size_t>(type) >= tabletTypeToCount.size()) {
                            tabletTypeToCount.resize(type + 1);
                        }
                        tabletTypeToCount[type]++;
                    }
                    for (unsigned int state = 0; state < tabletStateToTypeToCount.size(); ++state) {
                        const std::vector<ui32>& tabletTypeToCount(tabletStateToTypeToCount[state]);
                        for (unsigned int type = 0; type < tabletTypeToCount.size(); ++type) {
                            if (tabletTypeToCount[type] > 0) {
                                auto* stateStats = nodeStats.AddStateStats();
                                stateStats->SetVolatileState(static_cast<NKikimrHive::ETabletVolatileState>(state));
                                stateStats->SetTabletType(static_cast<TTabletTypes::EType>(type));
                                stateStats->SetCount(tabletTypeToCount[type]);
                            }
                        }
                    }
                }
            } else {
                std::optional<TSubDomainKey> filterObjectDomain;
                if (request.HasFilterTabletsByObjectDomain()) {
                    filterObjectDomain = TSubDomainKey(request.GetFilterTabletsByObjectDomain());
                }
                for (const auto& [state, set] : node.Tablets) {
                    std::vector<ui32> tabletTypeToCount;
                    for (const TTabletInfo* tablet : set) {
                        if (filterObjectDomain) {
                            if (tablet->NodeFilter.ObjectDomain != *filterObjectDomain) {
                                continue;
                            }
                        }
                        TTabletTypes::EType type = tablet->GetTabletType();
                        if (static_cast<size_t>(type) >= tabletTypeToCount.size()) {
                            tabletTypeToCount.resize(type + 1);
                        }
                        tabletTypeToCount[type]++;
                    }
                    for (unsigned int type = 0; type < tabletTypeToCount.size(); ++type) {
                        if (tabletTypeToCount[type] > 0) {
                            auto* stateStats = nodeStats.AddStateStats();
                            stateStats->SetVolatileState(state);
                            stateStats->SetTabletType(static_cast<TTabletTypes::EType>(type));
                            stateStats->SetCount(tabletTypeToCount[type]);
                        }
                    }
                }
            }
        } else {
            for (const auto& [state, set] : node.Tablets) {
                if (!set.empty()) {
                    auto* stateStats = nodeStats.AddStateStats();
                    stateStats->SetVolatileState(state);
                    stateStats->SetCount(set.size());
                }
            }
        }
        if (request.GetReturnMetrics()) {
            nodeStats.MutableMetrics()->CopyFrom(MetricsFromResourceRawValues(node.GetResourceCurrentValues()));
        }
        if (!node.IsAlive()) {
            nodeStats.SetLastAliveTimestamp(node.Statistics.GetLastAliveTimestamp());
        }
        nodeStats.SetRestartsPerPeriod(node.GetRestartsPerPeriod(restartsBarrierTime));
    }
    Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void THive::Handle(TEvHive::TEvRequestHiveStorageStats::TPtr& ev) {
    THolder<TEvHive::TEvResponseHiveStorageStats> response = MakeHolder<TEvHive::TEvResponseHiveStorageStats>();
    auto& record = response->Record;
    const auto& request = ev->Get()->Record;
    if (request.HasConfirmShrinkPool()) {
        auto* pool = FindStoragePool(request.GetConfirmShrinkPool());
        record.SetShrinkReady(pool && pool->IsShrinkHistoryCommitted());
        if (record.GetShrinkReady()) {
            const auto& groups = request.GetGroupsToConfirm();
            THashSet<ui32> requested(groups.begin(), groups.end());
            for (auto group : pool->GroupsToRemove) {
                if (requested.contains(group) && pool->InactiveGroups.contains(group)) {
                    record.AddConfirmedGroups(group);
                }
            }
        }
        Send(ev->Sender, response.Release(), 0, ev->Cookie);
        return;
    }
    for (const auto& [name, pool] : StoragePools) {
        auto& pbPool = *record.AddPools();
        pbPool.SetName(name);
        for (const auto& [id, group] : pool.Groups) {
            auto& pbGroup = *pbPool.AddGroups();
            pbGroup.SetGroupID(id);
            pbGroup.SetAcquiredUnits(group.Units.size());
            pbGroup.SetAcquiredIOPS(group.AcquiredResources.IOPS);
            pbGroup.SetAcquiredThroughput(group.AcquiredResources.Throughput);
            pbGroup.SetAcquiredSize(group.AcquiredResources.Size);
            pbGroup.SetMaximumIOPS(group.MaximumResources.IOPS);
            pbGroup.SetMaximumThroughput(group.MaximumResources.Throughput);
            pbGroup.SetMaximumSize(group.MaximumResources.Size);
            pbGroup.SetAllocatedSize(group.GroupParameters.GetAllocatedSize());
            pbGroup.SetAvailableSize(group.GroupParameters.GetAvailableSize());
            pbGroup.SetGroupSizeInUnits(group.GroupParameters.GetGroupSizeInUnits());
        }
    }
    Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void THive::Handle(TEvHive::TEvLookupTablet::TPtr& ev) {
    const auto& request(ev->Get()->Record);
    TOwnerIdxType::TValueType ownerIdx(request.GetOwner(), request.GetOwnerIdx());
    auto itOwner = OwnerToTablet.find(ownerIdx);
    if (itOwner == OwnerToTablet.end()) {
        Send(ev->Sender, new TEvHive::TEvCreateTabletReply(NKikimrProto::NODATA, ownerIdx.first, ownerIdx.second), 0, ev->Cookie);
    } else {
        Send(ev->Sender, new TEvHive::TEvCreateTabletReply(NKikimrProto::OK, ownerIdx.first, ownerIdx.second, itOwner->second), 0, ev->Cookie);
    }
}

void THive::Handle(TEvHive::TEvLookupChannelInfo::TPtr& ev) {
    const auto& request(ev->Get()->Record);
    const TLeaderTabletInfo* tablet = FindTablet(request.GetTabletID());
    if (tablet == nullptr) {
        Send(ev->Sender, new TEvHive::TEvChannelInfo(NKikimrProto::ERROR, request.GetTabletID()));
        return;
    }
    TAutoPtr<TEvHive::TEvChannelInfo> response = new TEvHive::TEvChannelInfo(NKikimrProto::OK, tablet->Id);
    for (const TTabletChannelInfo& channelInfo : tablet->TabletStorageInfo->Channels) {
        if (request.ChannelsSize() > 0 ) {
            const auto& channels(request.GetChannels());
            if (std::find(channels.begin(), channels.end(), channelInfo.Channel) == channels.end())
                continue;
        }
        NKikimrHive::TChannelInfo* channel = response->Record.AddChannelInfo();
        channel->SetType(channelInfo.Type.GetErasure());
        for (const TTabletChannelInfo::THistoryEntry& historyInfo : channelInfo.History) {
            // TODO
            //if (request.HasForGeneration() && request.GetForGeneration() ? historyInfo.FromGeneration)
            //    continue;
            NKikimrHive::TChannelInfo_THistorySlot* history = channel->AddHistory();
            history->SetGroupID(historyInfo.GroupID);
            history->SetFromGeneration(historyInfo.FromGeneration);
            history->SetTimestamp(historyInfo.Timestamp.MilliSeconds());
        }
    }
    Send(ev->Sender, response.Release());
}

void THive::Handle(TEvHive::TEvCutTabletHistory::TPtr& ev) {
    Execute(CreateCutTabletHistory(ev));
}

void THive::Handle(TEvHive::TEvDrainNode::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvDrainNode:",
        {"logPrefix", GetLogPrefix()});
    NKikimrHive::EDrainDownPolicy policy;
    if (!ev->Get()->Record.HasDownPolicy() && ev->Get()->Record.HasKeepDown()) {
        if (ev->Get()->Record.GetKeepDown()) {
            policy = NKikimrHive::EDrainDownPolicy::DRAIN_POLICY_KEEP_DOWN;
        } else {
            policy = NKikimrHive::EDrainDownPolicy::DRAIN_POLICY_NO_DOWN;
        }
    } else {
        policy = ev->Get()->Record.GetDownPolicy();
    }
    Execute(CreateSwitchDrainOn(ev->Get()->Record.GetNodeID(),
    {
        .Persist = ev->Get()->Record.GetPersist(),
        .DownPolicy = policy,
        .DrainInFlight = ev->Get()->Record.GetDrainInFlight(),
    }, ev->Sender, ev->Get()->Record.GetSeqNo(), ev->Cookie));
}

void THive::Handle(TEvHive::TEvFillNode::TPtr& ev) {
    StartHiveFill(ev->Get()->Record.GetNodeID(), ev->Sender);
}

void THive::Handle(TEvHive::TEvInitiateTabletExternalBoot::TPtr& ev) {
    TTabletId tabletId = ev->Get()->Record.GetTabletID();
    TLeaderTabletInfo* tablet = FindTablet(tabletId);

    if (!tablet) {
        Send(ev->Sender, new TEvHive::TEvBootTabletReply(NKikimrProto::EReplyStatus::ERROR), 0, ev->Cookie);
        YDB_LOG_ERROR("Handle TEvHive::TEvInitiateTabletExternalBoot: tablet not found",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tabletId});
        return;
    }

    if (tablet->State == ETabletState::GroupAssignment ||
        tablet->State == ETabletState::BlockStorage)
    {
        Send(ev->Sender, new TEvHive::TEvBootTabletReply(NKikimrProto::EReplyStatus::TRYLATER), 0, ev->Cookie);
        YDB_LOG_WARN("Handle TEvHive::TEvInitiateTabletExternalBoot: tablet waiting for group assignment",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tabletId});
        return;
    }

    if (!tablet->IsBootingSuppressed()) {
        Send(ev->Sender, new TEvHive::TEvBootTabletReply(NKikimrProto::EReplyStatus::ERROR), 0, ev->Cookie);
        YDB_LOG_ERROR("Handle TEvHive::TEvInitiateTabletExternalBoot: tablet is not expected to boot externally",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tabletId});
        return;
    }

    Execute(CreateStartTablet(TFullTabletId(tabletId, 0), ev->Sender, ev->Cookie, /* external */ true));
}

void THive::Handle(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev) {
    const NKikimrConsole::TConfigNotificationRequest& record = ev->Get()->Record;
    ClusterConfig = record.GetConfig().GetHiveConfig();
    NodeBrokerEpoch = TDuration::MicroSeconds(record.GetConfig().GetNodeBrokerConfig().GetEpochDuration());
    const NKikimrConfig::THiveConfig previousConfig = CurrentConfig;
    BuildCurrentConfig();
    if (TString changes = GetHiveConfigDiffText(previousConfig, CurrentConfig)) {
        YDB_LOG_INFO("Handle TEvConsole::TEvConfigNotificationRequest: effective config changed",
            {"logPrefix", GetLogPrefix()},
            {"changes", changes});
    }
    YDB_LOG_DEBUG("Handle TEvConsole::TEvConfigNotificationRequest: merged config",
        {"logPrefix", GetLogPrefix()},
        {"config", CurrentConfig});
    OnBridgeTabletPlacementChanged(previousConfig.GetBridgeTabletPlacement());
    Send(ev->Sender, new NConsole::TEvConsole::TEvConfigNotificationResponse(record), 0, ev->Cookie);
}

void THive::OnBridgeTabletPlacementChanged(NKikimrConfig::THiveConfig::EBridgeTabletPlacement previous) {
    if (!BridgeInfo || previous == GetBridgeTabletPlacement()) {
        return;
    }
    // the tablets waiting for a node may fit in the piles that became allowed
    ProcessWaitQueue();
    // pending pile drains may now have targets to move tablets to, or nothing left to move
    ProcessPileDrains();
    // the tablets in the piles that are not allowed anymore are moved away by the pile drain;
    // switching to a wider placement needs nothing more: running tablets spread out lazily
    if (GetBridgeTabletPlacement() == NKikimrConfig::THiveConfig::PRIMARY_PILE_ONLY) {
        UpdatePiles();
    }
}

void THive::Handle(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::TPtr&) {
    // dummy
}

TResourceRawValues THive::GetDefaultResourceInitialMaximumValues() {
    TResourceRawValues values = {};
    std::get<NMetrics::EResource::Counter>(values) = 100000000; // MaximumTablets?
    std::get<NMetrics::EResource::CPU>(values) = 1000000 * 10; // 1 sec (per second) * 10 threads
    std::get<NMetrics::EResource::Memory>(values) = (ui64)512 << 30; // 512 GB
    std::get<NMetrics::EResource::Network>(values) = 1 << 30; // 10gbit network ~ 1gb/sec
    return values;
}

void THive::ProcessTabletBalancer() {
    if (!ProcessTabletBalancerScheduled && !ProcessTabletBalancerPostponed && BootQueue.Empty()) {
        Schedule(GetBalancerCooldown(LastBalancerTrigger), NActors::NewEvent<TEvPrivate::TEvProcessTabletBalancer>());
        ProcessTabletBalancerScheduled = true;
    }
}

void THive::ProcessStorageBalancer() {
    if (!ProcessStorageBalancerScheduled && BootQueue.Empty()) {
        Schedule(GetBalancerCooldown(EBalancerType::Storage), NActors::NewEvent<TEvPrivate::TEvProcessStorageBalancer>());
        ProcessStorageBalancerScheduled = true;
    }
}

template<std::forward_iterator TIter>
THive::THiveStats THive::GetStats(TIter begin, TIter end) const {
    THiveStats stats = {};
    stats.Values.reserve(std::distance(begin, end));
    for (auto it = begin; it != end; ++it) {
        const auto* node = &*it;
        if (node->IsAlive() && !node->Down) {
            auto nodeValues = NormalizeRawValues(node->ResourceValues, node->GetResourceMaximumValues());
            stats.Values.emplace_back(node->Id, node->GetNodeUsage(nodeValues), nodeValues);
        }
    }
    if (stats.Values.empty()) {
        return stats;
    }
    auto it = std::minmax_element(stats.Values.begin(), stats.Values.end(), [](const THiveStats::TNodeStat& a, const THiveStats::TNodeStat& b) -> bool {
        return a.Usage < b.Usage;
    });
    stats.MaxUsage = it.second->Usage;
    stats.MaxUsageNodeId = it.second->NodeId;
    stats.MinUsage = it.first->Usage;
    stats.MinUsageNodeId = it.first->NodeId;

    TResourceNormalizedValues minValues = stats.Values.front().ResourceNormValues;
    TResourceNormalizedValues maxValues = stats.Values.front().ResourceNormValues;
    for (size_t i = 1; i < stats.Values.size(); ++i) {
        minValues = piecewise_min(minValues, stats.Values[i].ResourceNormValues);
        maxValues = piecewise_max(maxValues, stats.Values[i].ResourceNormValues);
    }

    auto minValuesToBalance = GetMinNodeUsageToBalance();
    maxValues = piecewise_max(maxValues, minValuesToBalance);
    minValues = piecewise_max(minValues, minValuesToBalance);
    stats.MinResourceNormValues = minValues;
    stats.MaxResourceNormValues = maxValues;
    auto discrepancy = maxValues - minValues;
    auto& counterDiscrepancy = std::get<NMetrics::EResource::Counter>(discrepancy);
    if (counterDiscrepancy * CurrentConfig.GetMaxResourceCounter() <= 1.5) {
        // We should ignore counter discrepancy of one - it cannot be fixed by balancer
        // Value 1.5 is used to avoid rounding errors
        counterDiscrepancy = 0;
    }
    stats.ScatterByResource = safe_div(discrepancy, maxValues);
    stats.Scatter = max(stats.ScatterByResource);

    return stats;
}

THive::THiveStats THive::GetStats() const {
    auto getNode = [](const decltype(Nodes)::value_type& p) -> const TNodeInfo& { return p.second; };
    auto nodesRange = Nodes | std::views::transform(getNode);
    return GetStats(nodesRange.begin(), nodesRange.end());
}

double THive::GetScatter() const {
    THiveStats stats = GetStats();
    return stats.Scatter;
}

double THive::GetUsage() const {
    THiveStats stats = GetStats();
    return stats.MaxUsage;
}

double TDataCenterBalanceStats::GetImbalance(const TDataCenterId& from, const TDataCenterId& to, i64 moved) const {
    if (DataCenters.size() < 2) {
        return 0;
    }
    double maxPerNode = std::numeric_limits<double>::lowest();
    double minPerNode = std::numeric_limits<double>::max();
    for (const auto& [dataCenterId, stat] : DataCenters) {
        i64 tablets = stat.Tablets;
        if (dataCenterId == from) {
            tablets -= moved;
        }
        if (dataCenterId == to) {
            tablets += moved;
        }
        const double perNode = static_cast<double>(tablets) / stat.Nodes;
        maxPerNode = std::max(maxPerNode, perNode);
        minPerNode = std::min(minPerNode, perNode);
    }
    if (maxPerNode <= 0) {
        return 0;
    }
    return (maxPerNode - minPerNode) / maxPerNode;
}

std::pair<TDataCenterId, TDataCenterId> TDataCenterBalanceStats::GetHeaviestAndLightest() const {
    std::pair<TDataCenterId, TDataCenterId> result;
    double maxPerNode = std::numeric_limits<double>::lowest();
    double minPerNode = std::numeric_limits<double>::max();
    for (const auto& [dataCenterId, stat] : DataCenters) {
        const double perNode = static_cast<double>(stat.Tablets) / stat.Nodes;
        if (perNode > maxPerNode) {
            maxPerNode = perNode;
            result.first = dataCenterId;
        }
        if (perNode < minPerNode) {
            minPerNode = perNode;
            result.second = dataCenterId;
        }
    }
    return result;
}

int TDataCenterBalanceStats::GetMovementsToBalance(int maxMovements) const {
    if (DataCenters.size() < 2) {
        return 0;
    }
    const auto [heaviest, lightest] = GetHeaviestAndLightest();
    const TDataCenterStat& heavy = DataCenters.at(heaviest);
    const TDataCenterStat& light = DataCenters.at(lightest);
    const i64 numerator = heavy.Tablets * light.Nodes - light.Tablets * heavy.Nodes;
    const i64 denominator = heavy.Nodes + light.Nodes;
    const i64 wholeMovements = numerator / denominator;
    const i64 limit = maxMovements == 0 ? std::numeric_limits<int>::max() : maxMovements;
    const i64 roundedDown = std::min(wholeMovements, limit);
    const i64 roundedUp = std::min(wholeMovements + (numerator % denominator != 0), limit);

    const auto getPairImbalance = [&](i64 movements) {
        const double from = static_cast<double>(heavy.Tablets - movements) / heavy.Nodes;
        const double to = static_cast<double>(light.Tablets + movements) / light.Nodes;
        const double maxLoad = std::max(from, to);
        return maxLoad > 0 ? std::abs(from - to) / maxLoad : 0.0;
    };
    const double before = getPairImbalance(0);
    const double afterDown = getPairImbalance(roundedDown);
    const double afterUp = getPairImbalance(roundedUp);
    if (afterUp < afterDown && afterUp < before) {
        return static_cast<int>(roundedUp);
    }
    return afterDown < before ? static_cast<int>(roundedDown) : 0;
}

template<std::forward_iterator TIter>
TDataCenterBalanceStats THive::GetDataCenterBalanceStats(TIter begin, TIter end) const {
    TDataCenterBalanceStats stats;
    for (auto it = begin; it != end; ++it) {
        const TNodeInfo& node = *it;
        if (!node.IsAlive() || node.Down) {
            continue;
        }
        TDataCenterId dataCenterId = node.GetDataCenter();
        if (dataCenterId.empty()) {
            continue;
        }
        auto& stat = stats.DataCenters[dataCenterId];
        stat.Tablets += node.DataCenterBalanceTablets;
        ++stat.Nodes;
        stat.NodeIds.push_back(node.Id);
    }
    return stats;
}

bool THive::IsTabletCountedForDataCenterBalance(const TTabletInfo& tablet) const {
    if (!tablet.IsLeader() || !tablet.IsAllowedByBalancerPolicy()) {
        return false;
    }
    const TLeaderTabletInfo& leader = tablet.AsLeader();
    if (!leader.DataCentersPreference.GetDataCentersGroups().empty()) {
        return false;
    }
    if (auto it = DefaultDataCentersPreference.find(leader.Type);
            it != DefaultDataCentersPreference.end() && !it->second.GetDataCentersGroups().empty()) {
        return false;
    }
    if (leader.Category && leader.Category->StickTogetherInDC) {
        return false;
    }
    const TNodeFilter& filter = leader.GetNodeFilter();
    if (!filter.AllowedNodes.empty()
            || filter.AllowedDataCenters.DataCenterSize() != 0
            || filter.AllowedDataCenters.DataCenterNumSize() != 0) {
        return false;
    }
    return true;
}

void THive::UpdateTabletCountedForDataCenterBalance(TTabletInfo& tablet) {
    // only the tablets alive on a node are counted, see TNodeInfo::OnTabletChangeVolatileState
    if (tablet.Node == nullptr || !IsAliveState(tablet.GetVolatileState())) {
        return;
    }
    const bool counted = IsTabletCountedForDataCenterBalance(tablet);
    if (std::exchange(tablet.CountedForDataCenterBalance, counted) != counted) {
        if (counted) {
            ++tablet.Node->DataCenterBalanceTablets;
        } else {
            --tablet.Node->DataCenterBalanceTablets;
        }
    }
}

template<std::forward_iterator TIter>
std::optional<TBalancerSettings> THive::CheckDataCenterBalance(const TSegmentId& segmentId, TIter begin, TIter end) const {
    TDataCenterBalanceStats stats = GetDataCenterBalanceStats(begin, end);
    // with a single node in every data center the node balancers already do the job
    if (std::ranges::all_of(stats.DataCenters, [](const auto& item) { return item.second.Nodes <= 1; })) {
        return std::nullopt;
    }
    const double imbalance = stats.GetImbalance();
    const double threshold = GetDataCenterImbalanceToBalance();
    if (imbalance <= threshold) {
        return std::nullopt;
    }
    const auto heaviestAndLightest = stats.GetHeaviestAndLightest();
    const TDataCenterId& heaviest = heaviestAndLightest.first;
    const TDataCenterId& lightest = heaviestAndLightest.second;
    const auto& heavyStat = stats.DataCenters.at(heaviest);
    const auto& lightStat = stats.DataCenters.at(lightest);

    // Skip balancing unless the chosen moves improve the predicted imbalance.
    const int movements = stats.GetMovementsToBalance(GetMaxMovementsOnDataCenterBalancer());
    if (movements == 0) {
        return std::nullopt;
    }
    TNodeFilter targetNodeFilter(*this);
    targetNodeFilter.AllowedDomains = {std::get<TSubDomainKey>(segmentId)};
    for (const auto& [dataCenterId, stat] : stats.DataCenters) {
        if (stat.Tablets * lightStat.Nodes == lightStat.Tablets * stat.Nodes) {
            targetNodeFilter.AllowedDataCenters.AddDataCenter(dataCenterId);
        }
    }
    targetNodeFilter.MustBePrimaryPile = false; // the tablets' own filters decide on piles
    YDB_LOG_DEBUG("ProcessTabletBalancer: data center imbalance triggered balancer",
        {"logPrefix", GetLogPrefix()},
        {"segmentId", segmentId},
        {"imbalance", imbalance},
        {"threshold", threshold},
        {"heaviestDataCenter", heaviest},
        {"minTabletsPerNode", static_cast<double>(lightStat.Tablets) / lightStat.Nodes},
        {"movements", movements});
    return TBalancerSettings{
        .Type = EBalancerType::ScatterDataCenter,
        .MaxMovements = movements,
        .RecheckOnFinish = CurrentConfig.GetContinueAutoBalancer(),
        .MaxInFlight = GetBalancerInflight(),
        .FilterNodeIds = heavyStat.NodeIds,
        .ResourceToBalance = EResourceToBalance::ComputeResources,
        .TargetNodeFilter = std::move(targetNodeFilter),
        .Trigger = "data center imbalance",
        .TriggerDetails = TStringBuilder() << "segment=" << segmentId
            << " imbalance=" << Sprintf("%.3f", imbalance)
            << " threshold=" << Sprintf("%.3f", threshold)
            << " from=" << heaviest << " (" << heavyStat.Tablets << " tablets on " << heavyStat.Nodes << " nodes)"
            << " minTabletsPerNode=" << Sprintf("%.3f", static_cast<double>(lightStat.Tablets) / lightStat.Nodes),
    };
}

double THive::GetMaxDataCenterImbalance() const {
    double result = 0;
    for (const auto& [segmentId, nodes] : NodeSegments) {
        result = std::max(result, GetDataCenterBalanceStats(nodes.begin(), nodes.end()).GetImbalance());
    }
    return result;
}

void THive::RemoveNodeFromSegments(TNodeInfo* node) {
    auto it = NodeSegments.find(node->GetSegment());
    if (it == NodeSegments.end()) {
        return;
    }

    it->second.Remove(node);
    if (it->second.Empty()) {
        NodeSegments.erase(it);
    }
}

void THive::RemoveNodeFromSegments(TNodeId nodeId) {
    if (auto* node = FindNode(nodeId)) {
        RemoveNodeFromSegments(node);
    }
}

void THive::UpdateNodeSegments(TNodeInfo* node) {
    RemoveNodeFromSegments(node);
    NodeSegments[node->GetSegment()].PushBack(node);
}

std::optional<EResourceToBalance> THive::CheckScatter(const TResourceNormalizedValues& scatterByResource) const {
    auto minScatterToBalance = GetMinScatterToBalance();
    auto cmp = piecewise_compare(scatterByResource, minScatterToBalance);
    if (std::get<NMetrics::EResource::Counter>(cmp) == std::partial_ordering::greater) {
        return EResourceToBalance::Counter;
    }
    if (std::get<NMetrics::EResource::CPU>(cmp) == std::partial_ordering::greater) {
        return EResourceToBalance::CPU;
    }
    if (std::get<NMetrics::EResource::Memory>(cmp) == std::partial_ordering::greater) {
        return EResourceToBalance::Memory;
    }
    if (std::get<NMetrics::EResource::Network>(cmp) == std::partial_ordering::greater) {
        return EResourceToBalance::Network;
    }
    return std::nullopt;
}

void THive::EnqueueUpdateMetrics(TTabletInfo* tablet) {
    if (std::exchange(tablet->UpdateMetricsEnqueued, true)) {
        return;
    }
    ProcessTabletMetricsQueue.push(tablet->GetFullTabletId());
    if (!std::exchange(ProcessTabletMetricsScheduled, true)) {
        Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvProcessTabletMetrics>());
    }
}

void THive::ScheduleNamedResourceEstimatesCheck(TFullTabletId tabletId, TInstant deadline) {
    if (LoadSideEffects) {
        LoadSideEffects->Callback([this, tabletId, deadline] {
            ScheduleNamedResourceEstimatesCheck(tabletId, deadline);
        });
        return;
    }
    TInstant now = TActivationContext::Now();
    Schedule(deadline > now ? deadline - now : TDuration::Zero(), NActors::NewEvent<TEvPrivate::TEvCheckNamedResourceEstimates>(tabletId));
}

void THive::Handle(TEvPrivate::TEvCheckNamedResourceEstimates::TPtr& ev) {
    if (TTabletInfo* tablet = FindTablet(ev->Get()->TabletId)) {
        tablet->DropExpiredNamedResourceEstimates();
    }
}

void THive::HandleInit(TEvPrivate::TEvCheckNamedResourceEstimates::TPtr& ev) {
    Schedule(TDuration::Seconds(1), NActors::NewEvent<TEvPrivate::TEvCheckNamedResourceEstimates>(ev->Get()->TabletId));
}

void THive::HandleInit(TEvPrivate::TEvProcessTabletBalancer::TPtr&) {
    YDB_LOG_WARN("HandleInit TEvPrivate::TEvProcessTabletBalancer: received while in StateInit",
        {"logPrefix", GetLogPrefix()});
    Schedule(TDuration::Seconds(1), NActors::NewEvent<TEvPrivate::TEvProcessTabletBalancer>());
}

void THive::Handle(TEvPrivate::TEvProcessTabletBalancer::TPtr&) {
    ProcessTabletBalancerScheduled = false;
    if (!SubActors.empty()) {
        LogBalancerNotStarted({}, EBalancerSuppressReason::SubActorActivity);
        ProcessTabletBalancerPostponed = true;
        return;
    }

    std::optional<TBalancerSettings> settings;
    std::bitset<EBalancerTypeSize> balancersStarted;
    const auto maybeStartBalancer = [&settings, &balancersStarted, this]() -> bool {
        Y_DEBUG_ABORT_UNLESS(settings);
        size_t typeIndex = static_cast<size_t>(settings->Type);
        if (LastBalancerTrigger == settings->Type
            && BalancerStats[typeIndex].LastRunMovements == 0) {
            YDB_LOG_DEBUG("Balancer candidate deferred while considering alternatives",
                {"logPrefix", GetLogPrefix()},
                {"balancerType", EBalancerTypeName(settings->Type)},
                {"reason", EBalancerSuppressReasonName(EBalancerSuppressReason::PreviousRunNoMovements)});
            return false;
        }
        if (balancersStarted.test(typeIndex) && settings->Type != EBalancerType::Emergency) {
            return false;
        }
        StartHiveBalancer(std::move(*settings));
        balancersStarted.set(typeIndex);
        if (settings->Type == EBalancerType::SpreadNeighbours) {
            balancersStarted.set(static_cast<size_t>(EBalancerType::ScatterCounter));
        }
        settings = std::nullopt;
        return true;
    };

    if (ObjectDistributions.GetMaxImbalance() > GetObjectImbalanceToBalance()) {
        auto objectToBalance = ObjectDistributions.GetObjectToBalance();
        YDB_LOG_DEBUG("ProcessTabletBalancer: max object imbalance triggered balancer",
            {"logPrefix", GetLogPrefix()},
            {"maxImbalance", ObjectDistributions.GetMaxImbalance()},
            {"objectId", objectToBalance.ObjectId});
        settings.emplace(TBalancerSettings{
            .Type = EBalancerType::SpreadNeighbours,
            .MaxMovements = (int)CurrentConfig.GetMaxMovementsOnAutoBalancer(),
            .RecheckOnFinish = CurrentConfig.GetContinueAutoBalancer(),
            .MaxInFlight = GetBalancerInflight(),
            .FilterNodeIds = std::move(objectToBalance.Nodes),
            .ResourceToBalance = EResourceToBalance::Counter,
            .FilterObjectId = objectToBalance.ObjectId,
            .Trigger = "object imbalance",
            .TriggerDetails = TStringBuilder() << "objectId=" << objectToBalance.ObjectId
                << " imbalance=" << ObjectDistributions.GetMaxImbalance()
                << " threshold=" << GetObjectImbalanceToBalance(),
        });
    }

    for (const auto& [segmentId, nodes] : NodeSegments) {
        if (nodes.Empty()) {
            continue;
        }

        THiveStats stats = GetStats(nodes.begin(), nodes.end());
        YDB_LOG_DEBUG("ProcessTabletBalancer: segment stats",
            {"logPrefix", GetLogPrefix()},
            {"segmentId", segmentId},
            {"maxUsage", Sprintf("%.9f", stats.MaxUsage)},
            {"maxUsageNodeId", stats.MaxUsageNodeId},
            {"minUsage", Sprintf("%.9f", stats.MinUsage)},
            {"minUsageNodeId", stats.MinUsageNodeId},
            {"scatter", Sprintf("%.9f", stats.Scatter)});

        double minUsageToKick = GetMaxNodeUsageToKick() - GetNodeUsageRangeToKick();
        if (stats.MaxUsage >= GetMaxNodeUsageToKick() && stats.MinUsage < minUsageToKick) {
            std::vector<TNodeId> overloadedNodes;
            for (const auto& [nodeId, nodeInfo] : Nodes) {
                if (nodeInfo.IsAlive() && !nodeInfo.Down && nodeInfo.IsOverloaded()) {
                    overloadedNodes.emplace_back(nodeId);
                }
            }

            if (!overloadedNodes.empty()) {
                YDB_LOG_DEBUG("ProcessTabletBalancer: nodes over usage limit triggered emergency balancer",
                    {"logPrefix", GetLogPrefix()},
                    {"overloadedNodes", overloadedNodes},
                    {"maxNodeUsageToKick", GetMaxNodeUsageToKick()});
                TStringBuilder triggerDetails;
                triggerDetails << "segment=" << segmentId
                    << " maxUsage=" << Sprintf("%.3f", stats.MaxUsage) << " maxUsageNode=" << stats.MaxUsageNodeId
                    << " minUsage=" << Sprintf("%.3f", stats.MinUsage) << " minUsageNode=" << stats.MinUsageNodeId
                    << " maxNodeUsageToKick=" << Sprintf("%.3f", GetMaxNodeUsageToKick())
                    << " overloadedNodes=" << overloadedNodes;
                settings.emplace(TBalancerSettings{
                    .Type = EBalancerType::Emergency,
                    .MaxMovements = (int)CurrentConfig.GetMaxMovementsOnEmergencyBalancer(),
                    .RecheckOnFinish = CurrentConfig.GetContinueEmergencyBalancer(),
                    .MaxInFlight = GetEmergencyBalancerInflight(),
                    .FilterNodeIds = std::move(overloadedNodes),
                    .Trigger = "node overload",
                    .TriggerDetails = triggerDetails,
                });
                if (maybeStartBalancer()) {
                    continue;
                }
            }
        }

        if (settings && maybeStartBalancer()) {
            continue;
        }

        // Work waiting for a saturated resource on one node while other nodes have spare capacity
        // is a more concrete problem than general scatter, so it goes first.
        if (auto namedSettings = CheckNamedResources(nodes.begin(), nodes.end())) {
            settings.emplace(std::move(*namedSettings));
            if (maybeStartBalancer()) {
                continue;
            }
        }

        if (auto dataCenterSettings = CheckDataCenterBalance(segmentId, nodes.begin(), nodes.end())) {
            settings.emplace(std::move(*dataCenterSettings));
            if (maybeStartBalancer()) {
                continue;
            }
        }

        auto scatteredResource = CheckScatter(stats.ScatterByResource);
        if (scatteredResource) {
            EBalancerType balancerType = EBalancerType::Scatter;
            switch (*scatteredResource) {
                case EResourceToBalance::Counter:
                    balancerType = EBalancerType::ScatterCounter;
                    break;
                case EResourceToBalance::CPU:
                    balancerType = EBalancerType::ScatterCPU;
                    break;
                case EResourceToBalance::Memory:
                    balancerType = EBalancerType::ScatterMemory;
                    break;
                case EResourceToBalance::Network:
                    balancerType = EBalancerType::ScatterNetwork;
                    break;
                case EResourceToBalance::ComputeResources:
                    balancerType = EBalancerType::Scatter;
                    break;
            }
            const auto resource = *scatteredResource;
            const double minScatter = TTabletInfo::ExtractResourceUsage(GetMinScatterToBalance(), resource);
            if (!(minScatter >= 0.0 && minScatter < 1.0)) {
                continue;
            }
            const double minUsage = TTabletInfo::ExtractResourceUsage(stats.MinResourceNormValues, resource);
            const double usageThreshold = minUsage / (1.0 - minScatter);

            std::vector<TNodeId> nodeIds;
            nodeIds.reserve(stats.Values.size());
            for (const auto& node : stats.Values) {
                const double usage = TTabletInfo::ExtractResourceUsage(node.ResourceNormValues, resource);
                if (usage > usageThreshold) {
                    nodeIds.push_back(node.NodeId);
                }
            }
            // An empty filter means all nodes to the balancer.
            if (nodeIds.empty()) {
                continue;
            }
            YDB_LOG_TRACE("ProcessTabletBalancer: scatter over limit triggered balancer",
                {"logPrefix", GetLogPrefix()},
                {"scatterByResource", stats.ScatterByResource},
                {"minScatterToBalance", GetMinScatterToBalance()},
                {"balancerTypeName", EBalancerTypeName(balancerType)});
            TStringBuilder triggerDetails;
            triggerDetails << "segment=" << segmentId
                << " scatter=" << Sprintf("%.3f", TTabletInfo::ExtractResourceUsage(stats.ScatterByResource, resource))
                << " minScatterToBalance=" << Sprintf("%.3f", minScatter)
                << " scatterByResource=" << stats.ScatterByResource
                << " minUsage=" << Sprintf("%.3f", minUsage)
                << " usageThreshold=" << Sprintf("%.3f", usageThreshold)
                << " nodesOverThreshold=" << nodeIds.size();
            settings.emplace(TBalancerSettings{
                .Type = balancerType,
                .MaxMovements = (int)CurrentConfig.GetMaxMovementsOnAutoBalancer(),
                .RecheckOnFinish = CurrentConfig.GetContinueAutoBalancer(),
                .MaxInFlight = GetBalancerInflight(),
                .FilterNodeIds = std::move(nodeIds),
                .ResourceToBalance = *scatteredResource,
                .Trigger = "resource scatter",
                .TriggerDetails = triggerDetails,
            });
            if (maybeStartBalancer()) {
                continue;
            }
        }
    }

    if (balancersStarted.none()) {
        if (settings) {
            StartHiveBalancer(std::move(*settings));
        } else {
            Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvBalancerOut>());
        }
    }
}

void THive::Handle(TEvPrivate::TEvProcessStorageBalancer::TPtr&) {
    ProcessStorageBalancerScheduled = false;
    if (StoragePools.empty()) {
        return;
    }
    using TPoolStat = std::pair<TStoragePoolInfo::TStats, const TStoragePoolInfo&>;
    std::vector<TPoolStat> poolStats;
    poolStats.reserve(StoragePools.size());
    for (const auto& [name, pool] : StoragePools) {
        poolStats.emplace_back(pool.GetStats(), pool);
    }
    auto& [stats, pool] = *std::max_element(poolStats.begin(), poolStats.end(), [](const TPoolStat& lhs, const TPoolStat& rhs) {
        return lhs.first.Scatter < rhs.first.Scatter;
    });
    StorageScatter = stats.Scatter;
    TabletCounters->Simple()[NHive::COUNTER_STORAGE_SCATTER].Set(StorageScatter * 100);
    YDB_LOG_DEBUG("ProcessStorageBalancer: storage scatter vs threshold",
        {"logPrefix", GetLogPrefix()},
        {"storageScatter", StorageScatter},
        {"maxUsage", stats.MaxUsage},
        {"maxUsageGroupId", stats.MaxUsageGroupId},
        {"minUsage", stats.MinUsage},
        {"minUsageGroupId", stats.MinUsageGroupId});
    if (StorageScatter > GetMinStorageScatterToBalance()) {
        YDB_LOG_DEBUG("ProcessStorageBalancer: starting storage balancer",
            {"logPrefix", GetLogPrefix()});
        ui64 numReassigns = 1;
        auto it = pool.Groups.find(stats.MaxUsageGroupId);
        if (it != pool.Groups.end()) {
            // We want a ballpark estimate of how many reassigns it would take to balance the pool
            // Using the number of units in the most loaded group ensures we won't reassign the whole pool on a whim,
            // while also giving the balancer some room to work.
            // Note that the balancer is not actually required to do that many reassigns, but will never do more
            numReassigns = it->second.Units.size();
        }
        StartHiveStorageBalancer({
            .NumReassigns = numReassigns,
            .MaxInFlight = GetStorageBalancerInflight(),
            .StoragePool = pool.Name
        });
    }
}

void THive::UpdateTotalResourceValues(
        const TNodeInfo* node,
        const TTabletInfo* tablet,
        const TMetrics& before,
        const TMetrics& after,
        TResourceRawValues deltaRaw,
        TResourceNormalizedValues deltaNormalized) {
    TotalRawResourceValues = TotalRawResourceValues + deltaRaw;
    TotalNormalizedResourceValues = TotalNormalizedResourceValues + deltaNormalized;
    if (LoadSideEffects) {
        LoadSideEffects->ResourceReactionRequested = true;
    } else {
        ReactToResourceChange();
    }

    Y_UNUSED(node);

    if (tablet != nullptr) {
        auto& objectMetrics = ObjectToTabletMetrics[tablet->GetObjectId()];
        auto beforeMetrics = objectMetrics.Metrics;
        objectMetrics.AggregateDiff(before, after, tablet);
        auto& typeMetrics = TabletTypeToTabletMetrics[tablet->GetTabletType()];
        beforeMetrics = typeMetrics.Metrics;
        typeMetrics.AggregateDiff(before, after, tablet);
    }
    TabletCounters->Simple()[NHive::COUNTER_METRICS_COUNTER].Set(std::get<NMetrics::EResource::Counter>(TotalRawResourceValues));
    TabletCounters->Simple()[NHive::COUNTER_METRICS_CPU].Set(std::get<NMetrics::EResource::CPU>(TotalRawResourceValues));
    TabletCounters->Simple()[NHive::COUNTER_METRICS_MEMORY].Set(std::get<NMetrics::EResource::Memory>(TotalRawResourceValues));
    TabletCounters->Simple()[NHive::COUNTER_METRICS_NETWORK].Set(std::get<NMetrics::EResource::Network>(TotalRawResourceValues));
}

void THive::ReactToResourceChange() {
    const TInstant now = TInstant::Now();
    if (LastResourceChangeReaction + GetResourceChangeReactionPeriod() < now) {
        if (!BootQueue.Empty()) {
            ProcessBootQueue();
        }
        ProcessTabletBalancer();
        LastResourceChangeReaction = now;
    }
}

void THive::ResetTotalResourceValues() {
    TotalRawResourceValues = {};
    TotalNormalizedResourceValues = {};

    TabletCounters->Simple()[NHive::COUNTER_METRICS_COUNTER].Set(0);
    TabletCounters->Simple()[NHive::COUNTER_METRICS_CPU].Set(0);
    TabletCounters->Simple()[NHive::COUNTER_METRICS_MEMORY].Set(0);
    TabletCounters->Simple()[NHive::COUNTER_METRICS_NETWORK].Set(0);
}

void THive::RemoveSubActor(ISubActor* subActor) {
    auto it = std::find(SubActors.begin(), SubActors.end(), subActor);
    if (it != SubActors.end()) {
        SubActors.erase(it);
    }
    if (SubActors.empty() && ProcessTabletBalancerPostponed) {
        ProcessTabletBalancerPostponed = false;
        ProcessTabletBalancer();
    }
}

bool THive::StopSubActor(TSubActorId subActorId) {
    for (auto* subActor : SubActors) {
        if (subActor->GetId() == subActorId) {
            subActor->Cleanup();
            return true;
        }
    }
    return false;
}

void THive::WaitToMoveTablets(TActorId actor) {
    if (std::find(ActorsWaitingToMoveTablets.begin(), ActorsWaitingToMoveTablets.end(), actor) == ActorsWaitingToMoveTablets.end()) {
        ActorsWaitingToMoveTablets.push_back(actor);
    }
}

bool THive::IsValidMetrics(const TMetrics& metrics) {
    return IsValidMetricsCPU(metrics) || IsValidMetricsMemory(metrics) || IsValidMetricsNetwork(metrics);
}

bool THive::IsValidMetricsCPU(const TMetrics& metrics) {
    return metrics.CPU > 1'000/*1ms*/;
}

bool THive::IsValidMetricsMemory(const TMetrics& metrics) {
    return metrics.Memory > 128'000/*128KB*/;
}

bool THive::IsValidMetricsNetwork(const TMetrics& metrics) {
    return metrics.Network > 1024/*1KBps*/;
}

TString THive::DebugDomainsActiveNodes() const {
    return DomainsView.AsString();
}

void THive::AggregateMetricsMax(NKikimrTabletBase::TMetrics& aggregate, const NKikimrTabletBase::TMetrics& value) {
    aggregate.SetCPU(std::max(aggregate.GetCPU(), value.GetCPU()));
    aggregate.SetMemory(std::max(aggregate.GetMemory(), value.GetMemory()));
    aggregate.SetNetwork(std::max(aggregate.GetNetwork(), value.GetNetwork()));
    aggregate.SetCounter(std::max(aggregate.GetCounter(), value.GetCounter()));
    aggregate.SetStorage(std::max(aggregate.GetStorage(), value.GetStorage()));
    aggregate.SetReadThroughput(std::max(aggregate.GetReadThroughput(), value.GetReadThroughput()));
    aggregate.SetWriteThroughput(std::max(aggregate.GetWriteThroughput(), value.GetWriteThroughput()));
}

template <ui64 TMetrics::* field>
static void AggregateDiff(TMetrics& aggregate, const TMetrics& before, const TMetrics& after, TTabletId tabletId, TStringBuf name) {
    i64 oldValue = aggregate.*field;
    i64 delta = after.*field - before.*field;
    i64 newValue = oldValue + delta;
    if (!(newValue >= 0)) {
        YDB_LOG_ERROR("AggregateMetricsDiff: aggregated metric value became negative",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tabletId},
            {"metricName", TString(name)},
            {"oldValue", oldValue},
            {"delta", delta},
            {"newValue", newValue});
    }
    newValue = Max(newValue, (i64)0);
    aggregate.*field = newValue;
}

void THive::AggregateMetricsDiff(TMetrics& aggregate, const TMetrics& before, const TMetrics& after, const TTabletInfo* tablet) {
    AggregateDiff<&TMetrics::CPU>(aggregate, before, after, tablet->GetLeader().Id, "cpu");
    AggregateDiff<&TMetrics::Memory>(aggregate, before, after, tablet->GetLeader().Id, "memory");
    AggregateDiff<&TMetrics::Network>(aggregate, before, after, tablet->GetLeader().Id, "network");
    AggregateDiff<&TMetrics::Counter>(aggregate, before, after, tablet->GetLeader().Id, "counter");
    AggregateDiff<&TMetrics::Storage>(aggregate, before, after, tablet->GetLeader().Id, "storage");
    AggregateDiff<&TMetrics::ReadThroughput>(aggregate, before, after, tablet->GetLeader().Id, "read");
    AggregateDiff<&TMetrics::WriteThroughput>(aggregate, before, after, tablet->GetLeader().Id, "write");
    AggregateDiff<&TMetrics::ReadIops>(aggregate, before, after, tablet->GetLeader().Id, "readiops");
    AggregateDiff<&TMetrics::WriteIops>(aggregate, before, after, tablet->GetLeader().Id, "writeiops");
}

void THive::DivideMetrics(TMetrics& metrics, ui64 divider) {
    metrics.CPU /= divider;
    metrics.Memory /= divider;
    metrics.Network /= divider;
    metrics.Counter /= divider;
    metrics.Storage /= divider;
    metrics.ReadThroughput /= divider;
    metrics.WriteThroughput /= divider;
    metrics.ReadIops /= divider;
    metrics.WriteIops /= divider;
}

TMetrics THive::GetDefaultResourceValuesForObject(TFullObjectId objectId) {
    TMetrics metrics;
    auto itTablets = ObjectToTabletMetrics.find(objectId);
    if (itTablets != ObjectToTabletMetrics.end()) {
        metrics = itTablets->second.GetAverage();
        metrics.Counter = 0;
    }
    return metrics;
}

TMetrics THive::GetDefaultResourceValuesForTabletType(TTabletTypes::EType type) {
    TMetrics metrics;
    auto it = TabletTypeToTabletMetrics.find(type);
    if (it != TabletTypeToTabletMetrics.end()) {
        metrics = it->second.GetAverage();
        metrics.Counter = 0;
    }
    return metrics;
}

TMetrics THive::GetDefaultResourceValuesForProfile(TTabletTypes::EType type, const TString& resourceProfile) {
    TMetrics resourceValues;
    // copy default resource usage from resource profile
    if (ResourceProfiles) {
        // TODO: provide Hive with resource profile used by the tablet instead of default one.
        auto profile = ResourceProfiles->GetProfile(type, resourceProfile);
        resourceValues.Memory = profile->GetDefaultTabletMemoryUsage();
    }
    return resourceValues;
}

const TVector<i64>& THive::GetDefaultAllowedMetricIdsForType(TTabletTypes::EType type) {
    static const TVector<i64> defaultAllowedMetricIds = {
        NKikimrTabletBase::TMetrics::kCounterFieldNumber,
        NKikimrTabletBase::TMetrics::kCPUFieldNumber,
        NKikimrTabletBase::TMetrics::kMemoryFieldNumber,
        NKikimrTabletBase::TMetrics::kNetworkFieldNumber,
        NKikimrTabletBase::TMetrics::kStorageFieldNumber,
        NKikimrTabletBase::TMetrics::kGroupReadThroughputFieldNumber,
        NKikimrTabletBase::TMetrics::kGroupWriteThroughputFieldNumber
    };
    static const TVector<i64> onlyCounterAndStorage = {
        NKikimrTabletBase::TMetrics::kCounterFieldNumber,
        NKikimrTabletBase::TMetrics::kStorageFieldNumber,
        NKikimrTabletBase::TMetrics::kGroupReadThroughputFieldNumber,
        NKikimrTabletBase::TMetrics::kGroupWriteThroughputFieldNumber,
    };
    switch (type) {
        case TTabletTypes::ColumnShard:
            return onlyCounterAndStorage;
        default:
            return defaultAllowedMetricIds;
    }
}

const TVector<i64>& THive::GetTabletTypeAllowedMetricIds(TTabletTypes::EType type) const {
    auto it = TabletTypeAllowedMetrics.find(type);
    if (it != TabletTypeAllowedMetrics.end()) {
        return it->second;
    }
    it = TabletTypeAllowedMetricsDefaults.find(type);
    if (it != TabletTypeAllowedMetricsDefaults.end()) {
        return it->second;
    }
    return GetDefaultAllowedMetricIdsForType(type);
}

THolder<TGroupFilter> THive::BuildGroupParametersForChannel(const TLeaderTabletInfo& tablet, ui32 channelId) {
    auto filter = MakeHolder<TGroupFilter>();
    Y_ABORT_UNLESS(channelId < tablet.BoundChannels.size());
    const auto& binding = tablet.BoundChannels[channelId];
    filter->GroupParameters.MutableStoragePoolSpecifier()->SetName(binding.GetStoragePoolName());
    filter->BackupPileId = tablet.NodeFilter.BackupPileId;
    if (filter->BackupPileId) {
        filter->PhysicalGroupsOnly = true;
    } else if (binding.HasPhysicalGroupsOnly()) {
        filter->PhysicalGroupsOnly = binding.GetPhysicalGroupsOnly();
    } else {
        filter->PhysicalGroupsOnly = channelId < 2; // true for channels 0, 1 by default and false for the others
    }
    return filter;
}

ui64 THive::TrackBootAttempt(TTabletInfo& tablet, const TActorId& local) {
    ClearBootAttempt(tablet);
    tablet.BootAttemptId = ++LastBootAttemptId;
    BootAttempts.emplace(tablet.BootAttemptId, TBootAttempt{tablet.GetFullTabletId(), local});
    return tablet.BootAttemptId;
}

void THive::ClearBootAttempt(TTabletInfo& tablet) {
    if (tablet.BootAttemptId) {
        BootAttempts.erase(tablet.BootAttemptId);
        tablet.BootAttemptId = 0;
    }
}

TTabletInfo* THive::FindStartingBootAttempt(ui64 bootAttemptId) {
    auto it = BootAttempts.find(bootAttemptId);
    if (it == BootAttempts.end()) {
        return nullptr;
    }
    TTabletInfo* tablet = FindTablet(it->second.TabletId);
    if (tablet
            && tablet->BootAttemptId == bootAttemptId
            && tablet->IsStarting()
            && tablet->IsPresentOnLocal(it->second.Local))
    {
        return tablet;
    }
    return nullptr;
}

void THive::ExecuteStartTablet(TFullTabletId tabletId, const TActorId& local) {
    Execute(CreateStartTablet(tabletId, local, 0));
}

void THive::QueuePing(TNodePing ping) {
    NodePingQueue.push(std::move(ping));
}

void THive::ProcessNodePingQueue() {
    while (!NodePingQueue.empty() && NodePingsInProgress.size() < GetMaxPingsInFlight()) {
        TNodePing ping = NodePingQueue.front();
        NodePingQueue.pop();
        NodePingsInProgress.insert(ping.Local.NodeId());
        SendPing(ping);
    }
}

void THive::RemoveFromPingInProgress(TNodeId node) {
    NodePingsInProgress.erase(node);
    ProcessNodePingQueue();
}

void THive::FillLocalSettings(NKikimrLocal::THiveSettings* settings) const {
    settings->SetCountersExportMode(CurrentConfig.GetCountersExportMode());
    settings->SetTrackResourceBrokerUsage(CurrentConfig.GetTrackResourceBrokerUsage());
    settings->SetExcludeSharedCacheFromNodeMemoryUsage(CurrentConfig.GetExcludeSharedCacheFromNodeMemoryUsage());
}

void THive::SendPing(const TNodePing& nodePing) {
    auto ping = MakeHolder<TEvLocal::TEvPing>(HiveId, HiveGeneration, false, GetLocalConfig());
    if (nodePing.SendSettings) {
        FillLocalSettings(ping->Record.MutableHiveSettings());
    }
    if (nodePing.SendCapabilities) {
        ping->Record.MutableCapabilities();
    }
    Send(nodePing.Local,
         ping.Release(),
         IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession,
         nodePing.Local.NodeId());
}

void THive::UpdateLocalSettings() {
    for (auto& [nodeId, node] : Nodes) {
        // Include connecting nodes: their initial snapshot may already be in flight.
        if (node.IsRegistered() && node.Local) {
            node.Ping(true);
        }
    }
    ProcessNodePingQueue();
}

void THive::SendReconnect(const TActorId& local) {
    Send(local, new TEvLocal::TEvReconnect(HiveId, HiveGeneration));
}

ui32 THive::GetDataCenters() {
    return DataCenters.size() ? DataCenters.size() : 1;
}

void THive::AddRegisteredDataCentersNode(TDataCenterId dataCenterId, TNodeId nodeId) {
    YDB_LOG_DEBUG("AddRegisteredDataCentersNode:",
        {"logPrefix", GetLogPrefix()},
        {"dataCenterId", dataCenterId},
        {"nodeId", nodeId});
    if (dataCenterId) { // ignore default data center id if exists
        auto& dataCenter = DataCenters[dataCenterId];
        bool wasRegistered = dataCenter.IsRegistered();
        dataCenter.RegisteredNodes.insert(nodeId);
        if (!wasRegistered && !dataCenter.UpdateScheduled) {
            dataCenter.UpdateScheduled = true;
            if (LoadSideEffects) {
                LoadSideEffects->Schedule(GetDataCenterChangeReactionPeriod(), NActors::NewEvent<TEvPrivate::TEvUpdateDataCenterFollowers>(dataCenterId));
            } else {
                Schedule(GetDataCenterChangeReactionPeriod(), NActors::NewEvent<TEvPrivate::TEvUpdateDataCenterFollowers>(dataCenterId));
            }
        }
    }
}

void THive::RemoveRegisteredDataCentersNode(TDataCenterId dataCenterId, TNodeId nodeId) {
    YDB_LOG_DEBUG("RemoveRegisteredDataCentersNode:",
        {"logPrefix", GetLogPrefix()},
        {"dataCenterId", dataCenterId},
        {"nodeId", nodeId});
    if (dataCenterId) { // ignore default data center id if exists
        auto& dataCenter = DataCenters[dataCenterId];
        bool wasRegistered = dataCenter.IsRegistered();
        dataCenter.RegisteredNodes.erase(nodeId);
        if (wasRegistered && !dataCenter.IsRegistered() && !dataCenter.UpdateScheduled) {
            dataCenter.UpdateScheduled = true;
            Schedule(GetDataCenterChangeReactionPeriod(), NActors::NewEvent<TEvPrivate::TEvUpdateDataCenterFollowers>(dataCenterId));
        }
    }
}

void THive::CreateTabletFollowers(TLeaderTabletInfo& tablet, NIceDb::TNiceDb& db, TSideEffects& sideEffects) {
    YDB_LOG_DEBUG("CreateTabletFollowers:",
        {"logPrefix", GetLogPrefix()},
        {"tablet", tablet});

    // In case tablet already has followers (happens if tablet is modified through CreateTablet), delete them
    // But create new ones before deleting old ones, to avoid issues with reusing ids
    decltype(tablet.Followers)::iterator oldFollowersIt;
    if (tablet.Followers.empty()) {
        oldFollowersIt = tablet.Followers.end();
    } else {
        oldFollowersIt = std::prev(tablet.Followers.end());
    }

    for (TFollowerGroup& group : tablet.FollowerGroups) {
        if (group.FollowerCountPerDataCenter) {
            for (auto& [dataCenterId, dataCenter] : DataCenters) {
                if (!dataCenter.IsRegistered()) {
                    continue;
                }
                for (ui32 i = 0; i < group.GetFollowerCountForDataCenter(dataCenterId); ++i) {
                    TFollowerTabletInfo& follower = tablet.AddFollower(group);
                    follower.NodeFilter.AllowedDataCenters.Clear();
                    follower.NodeFilter.AllowedDataCenters.AddDataCenter(dataCenterId);
                    follower.Statistics.SetLastAliveTimestamp(TlsActivationContext->Now().MilliSeconds());
                    db.Table<Schema::TabletFollowerTablet>().Key(tablet.Id, follower.Id).Update(
                                NIceDb::TUpdate<Schema::TabletFollowerTablet::GroupID>(follower.FollowerGroup.Id),
                                NIceDb::TUpdate<Schema::TabletFollowerTablet::FollowerNode>(0),
                                NIceDb::TUpdate<Schema::TabletFollowerTablet::Statistics>(follower.Statistics),
                                NIceDb::TUpdate<Schema::TabletFollowerTablet::DataCenter>(dataCenterId));
                    follower.InitTabletMetrics();
                    follower.BecomeStopped(EHiveEventReason::InitialState);
                    dataCenter.Followers[{tablet.Id, group.Id}].push_back(std::prev(tablet.Followers.end()));
                    YDB_LOG_DEBUG("CreateTabletFollowers: created follower for data center",
                        {"logPrefix", GetLogPrefix()},
                        {"followerTabletId", follower.GetFullTabletId()},
                        {"dataCenterId", dataCenterId});
                }
            }
        } else {
            for (ui32 i = 0; i < group.GetRawFollowerCount(); ++i) {
                TFollowerTabletInfo& follower = tablet.AddFollower(group);
                follower.Statistics.SetLastAliveTimestamp(TlsActivationContext->Now().MilliSeconds());
                db.Table<Schema::TabletFollowerTablet>().Key(tablet.Id, follower.Id).Update(
                            NIceDb::TUpdate<Schema::TabletFollowerTablet::GroupID>(follower.FollowerGroup.Id),
                            NIceDb::TUpdate<Schema::TabletFollowerTablet::FollowerNode>(0),
                            NIceDb::TUpdate<Schema::TabletFollowerTablet::Statistics>(follower.Statistics));
                follower.InitTabletMetrics();
                follower.BecomeStopped(EHiveEventReason::InitialState);
                YDB_LOG_DEBUG("CreateTabletFollowers: created follower",
                    {"logPrefix", GetLogPrefix()},
                    {"followerTabletId", follower.GetFullTabletId()});
            }

        }
    }

    if (oldFollowersIt == tablet.Followers.end()) {
        return;
    }
    auto endIt = std::next(oldFollowersIt);
    for (auto followerIt = tablet.Followers.begin(); followerIt != endIt; ++followerIt) {
        TFollowerTabletInfo& follower = *followerIt;
        YDB_LOG_DEBUG("CreateTabletFollowers: deleting old follower",
            {"logPrefix", GetLogPrefix()},
            {"followerTabletId", follower.GetFullTabletId()});
        db.Table<Schema::TabletFollowerTablet>().Key(tablet.Id, follower.Id).Delete();
        db.Table<Schema::Metrics>().Key(tablet.Id, follower.Id).Delete();
        follower.InitiateStop(sideEffects, EHiveEventReason::FollowerRemoved);
        UpdateCounterTabletsTotal(-1);
    }
    tablet.Followers.erase(tablet.Followers.begin(), endIt);
}

TDuration THive::GetBalancerCooldown(EBalancerType balancerType) const {
    switch(balancerType) {
        case EBalancerType::Scatter:
        case EBalancerType::ScatterCounter:
        case EBalancerType::ScatterCPU:
        case EBalancerType::ScatterMemory:
        case EBalancerType::ScatterNetwork:
        case EBalancerType::SpreadNeighbours:
        case EBalancerType::Storage:
        case EBalancerType::ScatterNamed:
        case EBalancerType::ScatterDataCenter:
            return GetMinPeriodBetweenBalance();
        case EBalancerType::Emergency:
            return GetMinPeriodBetweenEmergencyBalance();
        case EBalancerType::Manual:
            return TDuration::Seconds(1);
    }
}

void THive::UpdateObjectCount(const TLeaderTabletInfo& tablet, const TNodeInfo& node, i64 diff) {
    if (!GetSpreadNeighbours()) {
        return;
    }
    ObjectDistributions.UpdateCountForTablet(tablet, node, diff);
    TabletCounters->Simple()[NHive::COUNTER_IMBALANCED_OBJECTS].Set(ObjectDistributions.GetImbalancedObjectsCount());
    TabletCounters->Simple()[NHive::COUNTER_WORST_OBJECT_VARIANCE].Set(ObjectDistributions.GetWorstObjectVariance());
    YDB_LOG_TRACE("UpdateObjectCount: updated object distribution on node",
        {"logPrefix", GetLogPrefix()},
        {"objectId", tablet.ObjectId},
        {"nodeId", node.Id},
        {"diff", diff},
        {"maxImbalance", ObjectDistributions.GetMaxImbalance()});
}

ui64 THive::GetObjectImbalance(TFullObjectId object) {
    auto it = ObjectDistributions.Distributions.find(object);
    if (it == ObjectDistributions.Distributions.end()) {
        return 0;
    }
    return it->second->second.GetImbalance();
}

void THive::BlockStorageForDelete(TTabletId tabletId, TSideEffects& sideEffects) {
    auto* tablet = FindTabletEvenInDeleting(tabletId);
    if (tablet == nullptr) {
        return;
    }
    Y_ENSURE(tablet->IsDeleting());
    if (DeleteTabletInProgress < GetMaxDeleteTabletInProgress()) {
        ++DeleteTabletInProgress;
        if (!tablet->InitiateBlockStorage(sideEffects, std::numeric_limits<ui32>::max())) {
            DeleteTabletWithoutStorage(tablet);
        }
    } else {
        DeleteTabletQueue.push(tabletId);
    }
    UpdateCounterDeleteTabletQueueSize();
    UpdateCounterTabletsDeleting();
}

void THive::ProcessPendingStopTablet() {
    if (!StopTenantTabletsQueue.empty()) {
        Execute(CreateStopTabletByTenant(StopTenantTabletsQueue.front()));
        StopTenantTabletsQueue.pop();
    }
}

void THive::ProcessPendingResumeTablet() {
    if (!ResumeTenantTabletsQueue.empty()) {
        Execute(CreateResumeTabletByTenant(ResumeTenantTabletsQueue.front()));
        ResumeTenantTabletsQueue.pop();
    }
}

bool THive::IsPrimaryPile(TBridgePileId pile) const {
    if (BridgeInfo->BeingPromotedPile) {
        return BridgeInfo->BeingPromotedPile->BridgePileId == pile;
    } else {
        return BridgeInfo->PrimaryPile->BridgePileId == pile;
    }
}

TBridgePileInfo& THive::GetPile(TBridgePileId pileId) {
    auto it = BridgePiles.emplace(pileId, pileId).first;
    return it->second;
}

bool THive::HasBackupPile() const {
    return BridgeInfo && std::ranges::any_of(BridgeInfo->Piles, IsBackupPile);
}

const TBridgeInfo::TPile* THive::FindBackupPile(TBridgePileId pileId, ui64 addedGeneration) const {
    const auto* pile = BridgeInfo ? BridgeInfo->FindPile(pileId) : nullptr;
    return pile && IsBackupPile(*pile) && pile->AddedGeneration == addedGeneration ? pile : nullptr;
}

const TBridgePileInfo* THive::FindPile(TBridgePileId pileId) const {
    auto it = BridgePiles.find(pileId);
    if (it == BridgePiles.end()) {
        return nullptr;
    }
    return &it->second;
}

void THive::UpdatePiles() {
    Execute(CreateUpdatePiles());
}

std::optional<TActorId> THive::GetPipeToTenantHive(TDomainInfo* domainInfo) {
    if (!domainInfo || domainInfo->HiveId == 0 || domainInfo->HiveId == TabletID()) {
        return std::nullopt;
    }
    return domainInfo->GetPipeToHive(this);
}

std::optional<TActorId> THive::GetPipeToTenantHive(const TNodeInfo* nodeInfo) {
    if (!nodeInfo) {
        return std::nullopt;
    }
    TDomainInfo* domainInfo = FindDomain(nodeInfo->GetServicedDomain());
    return GetPipeToTenantHive(domainInfo);
}

THive::THive(TTabletStorageInfo *info, const TActorId &tablet)
    : TTabletActor(&TThis::StateInit)
    , TTabletExecutedFlat(info, tablet, new NMiniKQL::TMiniKQLFactory)
    , RootHiveId()
    , HiveId(Max<ui64>())
    , HiveGeneration(0)
    , PipeClientCacheConfig(new NTabletPipe::TBoundedClientCacheConfig())
    , PipeClientCache(NTabletPipe::CreateBoundedClientCache(PipeClientCacheConfig))
    , PipeTracker(*PipeClientCache)
    , PipeRetryPolicy()
    , ObjectDistributions(Nodes)
    , ResponsivenessPinger(nullptr)
{
    TabletCountersPtr.Reset(new TProtobufTabletCounters<
        ESimpleCounters_descriptor,
        ECumulativeCounters_descriptor,
        EPercentileCounters_descriptor,
        ETxTypes_descriptor
    >());
    TabletCounters = TabletCountersPtr.Get();
}

void THive::Handle(TEvHive::TEvInvalidateStoragePools::TPtr& ev) {
    auto& record = ev->Get()->Record;
    if (record.StoragePoolNameSize()) {
        for (const auto& name : record.GetStoragePoolName()) {
            if (const auto it = StoragePools.find(name); it != StoragePools.end()) {
                it->second.Invalidate();
            }
        }
    } else {
        for (auto& [_, pool] : StoragePools) {
            pool.Invalidate();
        }
    }

    auto reply = std::make_unique<IEventHandle>(TEvHive::EvInvalidateStoragePoolsReply, 0, ev->Sender, SelfId(), nullptr, ev->Cookie);
    if (ev->InterconnectSession) {
        reply->Rewrite(TEvInterconnect::EvForward, ev->InterconnectSession);
    }
    TActivationContext::Send(reply.release());
}

void THive::Handle(TEvHive::TEvReassignOnDecommitGroup::TPtr& ev) {
    const ui32 groupId = ev->Get()->Record.GetGroupId();
    YDB_LOG_DEBUG("THive::Handle TEvHive::TEvReassignOnDecommitGroup:",
        {"logPrefix", GetLogPrefix()},
        {"groupId", groupId});
    auto reply = std::make_unique<IEventHandle>(TEvHive::EvReassignOnDecommitGroupReply, 0, ev->Sender, SelfId(), nullptr, ev->Cookie);
    if (ev->InterconnectSession) {
        reply->Rewrite(TEvInterconnect::EvForward, ev->InterconnectSession);
    }
    Execute(CreateReassignGroupsOnDecommit(groupId, std::move(reply)));
}

void THive::Handle(TEvPrivate::TEvProcessIncomingEvent::TPtr&) {
    UpdateCounterEventQueueSize(-1);
    EventQueue.ProcessIncomingEvent();
}

void THive::EnqueueForcedReassign(TForcedReassign reassign) {
    // Apply earlier pool replies before submitting the checked transaction.
    TAutoPtr<IEventHandle> ev = IEventHandle::Create(SelfId(), SelfId(), NActors::NewEvent<TEvApplyForcedReassign>(std::move(reassign)));
    EnqueueIncomingEvent(ev);
}

void THive::Handle(TEvApplyForcedReassign::TPtr& ev) {
    Execute(CreateUpdateTabletGroups(std::move(ev->Get()->Reassign)));
}

void THive::InitDefaultChannelBind(TChannelBind& bind) {
    if (!bind.HasIOPS()) {
        bind.SetIOPS(GetDefaultUnitIOPS());
    }
    if (!bind.HasSize()) {
        bind.SetSize(GetDefaultUnitSize());
    }
    if (!bind.HasThroughput()) {
        bind.SetThroughput(GetDefaultUnitThroughput());
    }
}

void THive::RequestPoolsInformation(bool onlyWaiting) {
    YDB_LOG_DEBUG("THive::RequestPoolsInformation:",
        {"logPrefix", GetLogPrefix()});
    auto ev = MakeHolder<TEvBlobStorage::TEvControllerSelectGroups>();
    auto& record = ev->Record;
    record.SetReturnAllMatchingGroups(true);
    record.SetBlockUntilAllResourcesAreComplete(!onlyWaiting);
    for (auto& [_, pool] : StoragePools) {
        if (!onlyWaiting || !pool.TabletsWaiting.empty() || pool.ShrinkRequest) {
            record.MutableGroupParameters()->AddAllocated(pool.BuildRefreshRequest().Release());
        }
    }
    if (record.GroupParametersSize()) {
        SendToBSControllerPipe(ev.Release());
    }
    if (!onlyWaiting) {
        Schedule(GetStorageInfoRefreshFrequency(), NActors::NewEvent<TEvPrivate::TEvRefreshStorageInfo>());
    }
}

ui32 THive::GetEventPriority(IEventHandle* ev) {
    // lower number = higher priority
    switch (ev->GetTypeRewrite()) {
        // requests from viewer/healthcheck - need to be answered fast so that hive is not reported as unresponsive
        case TEvHive::EvRequestHiveInfo:
        case TEvHive::EvRequestHiveDomainStats:
        case TEvHive::EvRequestHiveNodeStats:
        case TEvHive::EvRequestHiveStorageStats:
            return 10;
        default:
            return 50;
        // update metrics - there can be a lot of these, but they have no urgency
        case TEvHive::EvTabletMetrics:
            return 100;
    }
}

void THive::PushProcessIncomingEvent() {
    Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvProcessIncomingEvent>());
}

void THive::ProcessEvent(std::unique_ptr<IEventHandle> event) {
    TAutoPtr ev = event.release();
    switch (ev->GetTypeRewrite()) {
        hFunc(TEvHive::TEvCreateTablet, Handle);
        hFunc(TEvHive::TEvAdoptTablet, Handle);
        hFunc(TEvHive::TEvStopTablet, Handle);
        hFunc(TEvHive::TEvBootTablet, Handle);
        hFunc(TEvLocal::TEvStatus, Handle);
        hFunc(TEvLocal::TEvTabletStatus, Handle); // from bootqueue
        hFunc(TEvLocal::TEvRegisterNode, Handle); // from local
        hFunc(TEvBlobStorage::TEvControllerSelectGroupsResult, Handle);
        hFunc(TEvApplyForcedReassign, Handle);
        hFunc(TEvTabletPipe::TEvClientConnected, Handle);
        hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
        hFunc(TEvTabletPipe::TEvServerConnected, Handle);
        hFunc(TEvTabletPipe::TEvServerDisconnected, Handle);
        hFunc(TEvPrivate::TEvBootTablets, Handle);
        hFunc(TEvHive::TEvInitMigration, Handle);
        hFunc(TEvHive::TEvQueryMigration, Handle);
        hFunc(TEvInterconnect::TEvNodeConnected, Handle);
        hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
        hFunc(TEvInterconnect::TEvNodeInfo, Handle);
        hFunc(TEvInterconnect::TEvNodesInfo, Handle);
        hFunc(TEvents::TEvUndelivered, Handle);
        hFunc(TEvPrivate::TEvProcessBootQueue, Handle);
        hFunc(TEvPrivate::TEvProcessPileDrains, Handle);
        hFunc(TEvPrivate::TEvPostponeProcessBootQueue, Handle);
        hFunc(TEvPrivate::TEvProcessPendingOperations, Handle);
        hFunc(TEvPrivate::TEvProcessDisconnectNode, Handle);
        hFunc(TEvLocal::TEvSyncTablets, Handle);
        hFunc(TEvPrivate::TEvKickTablet, Handle);
        hFunc(TEvHive::TEvTabletMetrics, Handle);
        hFunc(TEvTabletBase::TEvBlockBlobStorageResult, Handle);
        hFunc(TEvTabletBase::TEvDeleteTabletResult, Handle);
        hFunc(TEvHive::TEvReassignTablet, Handle);
        hFunc(TEvReassignTablets::TEvCreateRequest, Handle);
        hFunc(TEvReassignTablets::TEvCancelRequest, Handle);
        hFunc(TEvReassignTablets::TEvGetRequest, Handle);
        hFunc(TEvHive::TEvInitiateBlockStorage, Handle);
        hFunc(TEvHive::TEvDeleteTablet, Handle);
        hFunc(TEvHive::TEvDeleteOwnerTablets, Handle);
        hFunc(TEvHive::TEvRequestHiveInfo, Handle);
        hFunc(TEvHive::TEvLookupTablet, Handle);
        hFunc(TEvHive::TEvLookupChannelInfo, Handle);
        hFunc(TEvHive::TEvCutTabletHistory, Handle);
        hFunc(TEvHive::TEvDrainNode, Handle);
        hFunc(TEvHive::TEvFillNode, Handle);
        hFunc(TEvHive::TEvInitiateDeleteStorage, Handle);
        hFunc(TEvHive::TEvGetTabletStorageInfo, Handle);
        hFunc(TEvHive::TEvLockTabletExecution, Handle);
        hFunc(TEvHive::TEvUnlockTabletExecution, Handle);
        hFunc(TEvPrivate::TEvProcessTabletBalancer, Handle);
        hFunc(TEvPrivate::TEvUnlockTabletReconnectTimeout, Handle);
        hFunc(TEvHive::TEvInitiateTabletExternalBoot, Handle);
        hFunc(TEvHive::TEvRequestHiveDomainStats, Handle);
        hFunc(TEvHive::TEvRequestHiveNodeStats, Handle);
        hFunc(TEvHive::TEvRequestHiveStorageStats, Handle);
        hFunc(TEvHive::TEvResponseHiveStorageStats, Handle);
        hFunc(TEvPrivate::TEvRetryShrinkConfirmation, Handle);
        hFunc(TEvHive::TEvInvalidateStoragePools, Handle);
        hFunc(TEvHive::TEvReassignOnDecommitGroup, Handle);
        hFunc(TEvHive::TEvRequestTabletIdSequence, Handle);
        hFunc(TEvHive::TEvResponseTabletIdSequence, Handle);
        hFunc(TEvHive::TEvSeizeTablets, Handle);
        hFunc(TEvHive::TEvSeizeTabletsReply, Handle);
        hFunc(TEvHive::TEvReleaseTablets, Handle);
        hFunc(TEvHive::TEvReleaseTabletsReply, Handle);
        hFunc(TEvSubDomain::TEvConfigure, Handle);
        hFunc(TEvHive::TEvConfigureHive, Handle);
        hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
        hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
        hFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, Handle);
        hFunc(NSysView::TEvSysView::TEvGetTabletIdsRequest, Handle);
        hFunc(NSysView::TEvSysView::TEvGetTabletsRequest, Handle);
        hFunc(TEvHive::TEvRequestTabletOwners, Handle);
        hFunc(TEvHive::TEvTabletOwnersReply, Handle);
        hFunc(TEvPrivate::TEvBalancerOut, Handle);
        hFunc(TEvHive::TEvUpdateTabletsObject, Handle);
        hFunc(TEvPrivate::TEvRefreshStorageInfo, Handle);
        hFunc(TEvPrivate::TEvLogTabletMoves, Handle);
        hFunc(TEvPrivate::TEvStartStorageBalancer, Handle);
        hFunc(TEvPrivate::TEvProcessStorageBalancer, Handle);
        hFunc(TEvHive::TEvUpdateDomain, Handle);
        hFunc(TEvPrivate::TEvDeleteNode, Handle);
        hFunc(TEvHive::TEvRequestTabletDistribution, Handle);
        hFunc(TEvPrivate::TEvUpdateDataCenterFollowers, Handle);
        hFunc(TEvHive::TEvRequestScaleRecommendation, Handle);
        hFunc(TEvPrivate::TEvGenerateTestData, Handle);
        hFunc(TEvPrivate::TEvRefreshScaleRecommendation, Handle);
        hFunc(TEvHive::TEvConfigureScaleRecommender, Handle);
        hFunc(TEvPrivate::TEvUpdateFollowers, Handle);
        hFunc(TEvNodeWardenStorageConfig, Handle);
        hFunc(TEvPrivate::TEvUpdateBalanceCounters, Handle);
        hFunc(TEvHive::TEvSetDown, Handle);
        hFunc(TEvHive::TEvRequestDrainInfo, Handle);
        hFunc(TEvPrivate::TEvProcessTabletMetrics, Handle);
        hFunc(TEvPrivate::TEvCheckNamedResourceEstimates, Handle);
        hFunc(TEvHive::TEvShrinkStoragePool, Handle);
        hFunc(TEvHive::TEvShrinkStoragePoolReply, Handle);
        hFunc(TEvHive::TEvShrinkStoragePoolDone, Handle);
        hFunc(TEvPrivate::TEvReassignInactiveGroupsComplete, Handle);
        hFunc(TEvPrivate::TEvMoveDataComplete, Handle);
        hFunc(TEvPrivate::TEvLogHangingRequests, Handle);
    }
}

void THive::EnqueueIncomingEvent(STATEFN_SIG) {
    EventQueue.EnqueueIncomingEvent(ev);
    UpdateCounterEventQueueSize(+1);
}

void THive::EnqueueStoragePoolResult(STATEFN_SIG) {
    // Order refreshes against forced selections when their replies reach the mailbox.
    if (auto request = StoragePoolRequests.find(ev->Cookie); request != StoragePoolRequests.end() && !request->second.ReplyRevision) {
        request->second.ReplyRevision = ++StoragePoolRefreshRevision;
    }
    EnqueueIncomingEvent(ev);
}

STFUNC(THive::StateInit) {
    switch (ev->GetTypeRewrite()) {
        hFunc(TEvInterconnect::TEvNodesInfo, Handle);
        hFunc(TEvPrivate::TEvProcessBootQueue, HandleInit);
        hFunc(TEvPrivate::TEvProcessPileDrains, HandleInit);
        hFunc(TEvPrivate::TEvProcessTabletBalancer, HandleInit);
        hFunc(TEvPrivate::TEvCheckNamedResourceEstimates, HandleInit);
        hFunc(TEvNodeWardenStorageConfig, HandleInit);
        hFunc(TEvPrivate::TEvUpdateDataCenterFollowers, HandleInit);
        // We subscribe to config updates before hive is fully loaded
        hFunc(TEvPrivate::TEvProcessIncomingEvent, Handle);
        fFunc(NConsole::TEvConsole::TEvConfigNotificationRequest::EventType, EnqueueIncomingEvent);
        fFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::EventType, EnqueueIncomingEvent);
    default:
        StateInitImpl(ev, SelfId());
    }
}

STFUNC(THive::StateWork) {
    if (ResponsivenessPinger)
        ResponsivenessPinger->OnAnyEvent();

    switch (ev->GetTypeRewrite()) {
        fFunc(TEvHive::TEvCreateTablet::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvAdoptTablet::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvStopTablet::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvBootTablet::EventType, EnqueueIncomingEvent);
        fFunc(TEvLocal::TEvStatus::EventType, EnqueueIncomingEvent);
        fFunc(TEvLocal::TEvTabletStatus::EventType, EnqueueIncomingEvent); // from bootqueue
        fFunc(TEvLocal::TEvRegisterNode::EventType, EnqueueIncomingEvent); // from local
        fFunc(TEvBlobStorage::TEvControllerSelectGroupsResult::EventType, EnqueueStoragePoolResult);
        fFunc(TEvTabletPipe::TEvClientConnected::EventType, EnqueueIncomingEvent);
        fFunc(TEvTabletPipe::TEvClientDestroyed::EventType, EnqueueIncomingEvent);
        fFunc(TEvTabletPipe::TEvServerConnected::EventType, EnqueueIncomingEvent);
        fFunc(TEvTabletPipe::TEvServerDisconnected::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvBootTablets::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvInitMigration::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvQueryMigration::EventType, EnqueueIncomingEvent);
        fFunc(TEvInterconnect::TEvNodeConnected::EventType, EnqueueIncomingEvent);
        fFunc(TEvInterconnect::TEvNodeDisconnected::EventType, EnqueueIncomingEvent);
        fFunc(TEvInterconnect::TEvNodeInfo::EventType, EnqueueIncomingEvent);
        fFunc(TEvInterconnect::TEvNodesInfo::EventType, EnqueueIncomingEvent);
        fFunc(TEvents::TEvUndelivered::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvProcessBootQueue::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvProcessPileDrains::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvPostponeProcessBootQueue::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvProcessPendingOperations::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvProcessDisconnectNode::EventType, EnqueueIncomingEvent);
        fFunc(TEvLocal::TEvSyncTablets::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvKickTablet::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvTabletMetrics::EventType, EnqueueIncomingEvent);
        fFunc(TEvTabletBase::TEvBlockBlobStorageResult::EventType, EnqueueIncomingEvent);
        fFunc(TEvTabletBase::TEvDeleteTabletResult::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvReassignTablet::EventType, EnqueueIncomingEvent);
        fFunc(TEvReassignTablets::TEvCreateRequest::EventType, EnqueueIncomingEvent);
        fFunc(TEvReassignTablets::TEvCancelRequest::EventType, EnqueueIncomingEvent);
        fFunc(TEvReassignTablets::TEvGetRequest::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvInitiateBlockStorage::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvDeleteTablet::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvDeleteOwnerTablets::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvRequestHiveInfo::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvLookupTablet::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvLookupChannelInfo::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvCutTabletHistory::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvDrainNode::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvFillNode::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvInitiateDeleteStorage::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvGetTabletStorageInfo::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvLockTabletExecution::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvUnlockTabletExecution::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvProcessTabletBalancer::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvUnlockTabletReconnectTimeout::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvInitiateTabletExternalBoot::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvRequestHiveDomainStats::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvRequestHiveNodeStats::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvRequestHiveStorageStats::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvResponseHiveStorageStats::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvRetryShrinkConfirmation::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvInvalidateStoragePools::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvReassignOnDecommitGroup::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvRequestTabletIdSequence::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvResponseTabletIdSequence::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvSeizeTablets::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvSeizeTabletsReply::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvReleaseTablets::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvReleaseTabletsReply::EventType, EnqueueIncomingEvent);
        fFunc(TEvSubDomain::TEvConfigure::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvConfigureHive::EventType, EnqueueIncomingEvent);
        fFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult::EventType, EnqueueIncomingEvent);
        fFunc(NConsole::TEvConsole::TEvConfigNotificationRequest::EventType, EnqueueIncomingEvent);
        fFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::EventType, EnqueueIncomingEvent);
        fFunc(NSysView::TEvSysView::TEvGetTabletIdsRequest::EventType, EnqueueIncomingEvent);
        fFunc(NSysView::TEvSysView::TEvGetTabletsRequest::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvRequestTabletOwners::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvTabletOwnersReply::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvBalancerOut::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvUpdateTabletsObject::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvRefreshStorageInfo::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvLogTabletMoves::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvStartStorageBalancer::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvUpdateDomain::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvProcessStorageBalancer::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvDeleteNode::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvRequestTabletDistribution::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvUpdateDataCenterFollowers::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvRequestScaleRecommendation::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvGenerateTestData::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvRefreshScaleRecommendation::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvConfigureScaleRecommender::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvUpdateFollowers::EventType, EnqueueIncomingEvent);
        fFunc(TEvNodeWardenStorageConfig::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvUpdateBalanceCounters::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvRequestDrainInfo::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvSetDown::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvProcessTabletMetrics::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvCheckNamedResourceEstimates::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvShrinkStoragePool::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvShrinkStoragePoolReply::EventType, EnqueueIncomingEvent);
        fFunc(TEvHive::TEvShrinkStoragePoolDone::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvReassignInactiveGroupsComplete::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvMoveDataComplete::EventType, EnqueueIncomingEvent);
        fFunc(TEvPrivate::TEvLogHangingRequests::EventType, EnqueueIncomingEvent);
        hFunc(TEvPrivate::TEvProcessIncomingEvent, Handle);
    default:
        if (!HandleDefaultEvents(ev, SelfId())) {
            YDB_LOG_WARN("THive::StateWork: unhandled event",
                {"logPrefix", GetLogPrefix()},
                {"eventType", ev->GetTypeRewrite()},
                {"event", ev->ToString()});
        }
        break;
    }
}

void THive::KickTablet(const TTabletInfo& tablet) {
    Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvKickTablet>(tablet));
}

void THive::Handle(TEvHive::TEvRequestTabletIdSequence::TPtr& ev) {
    Execute(CreateRequestTabletSequence(std::move(ev)));
}

void THive::Handle(TEvHive::TEvResponseTabletIdSequence::TPtr& ev) {
    Requests.FinishRequest(ev->Cookie);
    Execute(CreateResponseTabletSequence(std::move(ev)));
}

void THive::RequestFreeSequence() {
    TTabletId rootHiveId = AppData()->DomainsInfo->GetHive();
    if (rootHiveId != TabletID()) {
        size_t sequenceIndex = Sequencer.NextFreeSequenceIndex();
        size_t sequenceSize = GetRequestSequenceSize();

        if (PendingCreateTablets.size() > sequenceSize) {
            size_t newSequenceSize = ((PendingCreateTablets.size() / sequenceSize) + 1) * sequenceSize;
            YDB_LOG_WARN("RequestFreeSequence: increasing sequence size due to pending creates",
                {"logPrefix", GetLogPrefix()},
                {"sequenceSize", sequenceSize},
                {"newSequenceSize", newSequenceSize},
                {"pendingCreateTabletsCount", PendingCreateTablets.size()});
            sequenceSize = newSequenceSize;
        }

        YDB_LOG_DEBUG("RequestFreeSequence: requesting free tablet id sequence from root hive",
            {"logPrefix", GetLogPrefix()},
            {"sequence", sequenceIndex},
            {"sequenceSize", sequenceSize});
        SendToRootHivePipe(new TEvHive::TEvRequestTabletIdSequence(TabletID(), sequenceIndex, sequenceSize), true);
        RequestingSequenceNow = true;
        RequestingSequenceIndex = sequenceIndex;
    } else {
        YDB_LOG_ERROR("RequestFreeSequence: ran out of tablet ids",
            {"logPrefix", GetLogPrefix()});
    }
}

void THive::ProcessPendingOperations() {
    Execute(CreateProcessPendingOperations());
}

void THive::Handle(TEvSubDomain::TEvConfigure::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvSubDomain::TEvConfigure:",
        {"logPrefix", GetLogPrefix()},
        {"record", ev->Get()->Record.ShortDebugString()});
    Send(ev->Sender, new TEvSubDomain::TEvConfigureStatus(NKikimrTx::TEvSubDomainConfigurationAck::SUCCESS, TabletID()));
}

void THive::Handle(TEvHive::TEvConfigureHive::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvConfigureHive:",
        {"logPrefix", GetLogPrefix()},
        {"record", ev->Get()->Record.ShortDebugString()});
    Execute(CreateConfigureSubdomain(std::move(ev)));
}


void THive::Handle(NSysView::TEvSysView::TEvGetTabletIdsRequest::TPtr& ev) {
    const auto& request = ev->Get()->Record;
    auto fromId = request.GetFrom();
    auto toId = request.GetTo();

    auto response = MakeHolder<NSysView::TEvSysView::TEvGetTabletIdsResponse>();
    auto& record = response->Record;

    for (const auto& [tabletId, _] : Tablets) {
        if (tabletId >= fromId && tabletId <= toId) {
            record.AddTabletIds(tabletId);
        }
    }

    Send(ev->Sender, response.Release());
}

void THive::Handle(NSysView::TEvSysView::TEvGetTabletsRequest::TPtr& ev) {
    const auto& request = ev->Get()->Record;

    auto response = MakeHolder<NSysView::TEvSysView::TEvGetTabletsResponse>();
    auto& record = response->Record;

    auto limit = request.GetBatchSizeLimit();
    size_t count = 0;

    for (size_t i = 0; i < request.TabletIdsSize(); ++i) {
        auto tabletId = request.GetTabletIds(i);
        auto lookup = Tablets.find(tabletId);
        if (lookup == Tablets.end()) {
            continue;
        }

        auto* entry = record.AddEntries();
        ++count;

        const auto& tablet = lookup->second;
        auto tabletTypeName = TTabletTypes::TypeToStr(tablet.Type);

        entry->SetTabletId(tabletId);
        entry->SetFollowerId(0);

        entry->SetType(tabletTypeName);
        entry->SetState(ETabletStateName(tablet.State));
        entry->SetVolatileState(TTabletInfo::EVolatileStateName(tablet.GetVolatileState()));
        entry->SetBootState(tablet.BootState);
        entry->SetGeneration(tablet.KnownGeneration);
        entry->SetNodeId(tablet.NodeId);

        const auto& resourceValues = tablet.GetResourceValues();
        entry->SetCPU(resourceValues.CPU);
        entry->SetMemory(resourceValues.Memory);
        entry->SetNetwork(resourceValues.Network);

        for (const auto& follower : tablet.Followers) {
            auto* entry = record.AddEntries();
            ++count;

            entry->SetTabletId(tabletId);
            entry->SetFollowerId(follower.Id);

            entry->SetType(tabletTypeName);
            // state is null
            entry->SetVolatileState(TTabletInfo::EVolatileStateName(follower.GetVolatileState()));
            entry->SetBootState(follower.BootState);
            // generation is null
            entry->SetNodeId(follower.NodeId);

            const auto& resourceValues = follower.GetResourceValues();
            entry->SetCPU(resourceValues.CPU);
            entry->SetMemory(resourceValues.Memory);
            entry->SetNetwork(resourceValues.Network);
        }

        if (count >= limit && i < request.TabletIdsSize() - 1) {
            record.SetNextTabletId(request.GetTabletIds(i + 1));
            break;
        }
    }

    Send(ev->Sender, response.Release());
}

const TTabletMetricsAggregates& THive::GetDefaultResourceMetricsAggregates() const {
    return DefaultResourceMetricsAggregates;
}

bool THive::CheckForForwardTabletRequest(TTabletId tabletId, NKikimrHive::TForwardRequest& forwardRequest) {
    const TLeaderTabletInfo* tablet = FindTablet(tabletId);
    if (tablet == nullptr) {
        TOwnershipKeeper::TOwnerType owner = Keeper.GetOwner(UniqPartFromTabletID(tabletId));
        if (owner == TSequencer::NO_OWNER && AreWeSubDomainHive()) {
            owner = RootHiveId;
        }
        if (owner != TSequencer::NO_OWNER && owner != TabletID()) {
            YDB_LOG_NOTICE("CheckForForwardTabletRequest: forwarding tablet request to owner hive",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", tabletId},
                {"ownerHiveId", owner});
            forwardRequest.SetHiveTabletId(owner);
            return true;
        }
    }
    return false;
}

TSubDomainKey THive::GetRootDomainKey() const {
    return RootDomainKey;
}

TSubDomainKey THive::GetMySubDomainKey() const {
    if (AreWeRootHive()) {
        return GetRootDomainKey();
    }
    if (PrimaryDomainKey) {
        return PrimaryDomainKey;
    }
    if (Domains.size() == 1) {
        // not very straight way to get our domain key
        return Domains.begin()->first;
    }
    if (!Tablets.empty()) {
        std::unordered_set<TSubDomainKey> objectDomains;
        for (const auto& [id, tablet] : Tablets) {
            objectDomains.insert(tablet.ObjectDomain);
        }
        if (objectDomains.size() == 1) {
            YDB_LOG_WARN("GetMySubDomainKey: guessed PrimaryDomainKey from single object domain",
                {"logPrefix", GetLogPrefix()},
                {"objectDomain", *objectDomains.begin()});
            return *objectDomains.begin();
        } else {
            YDB_LOG_WARN("GetMySubDomainKey: could not guess PrimaryDomainKey, multiple object domains found",
                {"logPrefix", GetLogPrefix()},
                {"objectDomainCount", objectDomains.size()});
        }
    }
    return {};
}

void THive::Handle(TEvHive::TEvSeizeTablets::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvSeizeTablets:",
        {"logPrefix", GetLogPrefix()},
        {"record", ev->Get()->Record.ShortDebugString()});
    Execute(CreateSeizeTablets(ev));
}

void THive::Handle(TEvHive::TEvSeizeTabletsReply::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvSeizeTabletsReply:",
        {"logPrefix", GetLogPrefix()},
        {"record", ev->Get()->Record.ShortDebugString()});
    Requests.FinishRequest(ev->Cookie);
    Execute(CreateSeizeTabletsReply(ev));
}

void THive::Handle(TEvHive::TEvReleaseTablets::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvReleaseTablets:",
        {"logPrefix", GetLogPrefix()},
        {"record", ev->Get()->Record.ShortDebugString()});
    Execute(CreateReleaseTablets(ev));
}

void THive::Handle(TEvHive::TEvReleaseTabletsReply::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvReleaseTabletsReply:",
        {"logPrefix", GetLogPrefix()},
        {"record", ev->Get()->Record.ShortDebugString()});
    Requests.FinishRequest(ev->Cookie);
    Execute(CreateReleaseTabletsReply(ev));
}

void THive::Handle(TEvHive::TEvRequestTabletOwners::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvRequestTabletOwners:",
        {"logPrefix", GetLogPrefix()},
        {"record", ev->Get()->Record.ShortDebugString()});
    Execute(CreateRequestTabletOwners(std::move(ev)));
}

void THive::Handle(TEvHive::TEvTabletOwnersReply::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvTabletOwnersReply:",
        {"logPrefix", GetLogPrefix()});
    Requests.FinishRequest(ev->Cookie);
    Execute(CreateTabletOwnersReply(std::move(ev)));
}

void THive::Handle(TEvHive::TEvUpdateTabletsObject::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvUpdateTabletsObject:",
        {"logPrefix", GetLogPrefix()});
    Execute(CreateUpdateTabletsObject(std::move(ev)));
}

void THive::Handle(TEvPrivate::TEvRefreshStorageInfo::TPtr&) {
    RequestPoolsInformation();
}

void THive::Handle(TEvPrivate::TEvLogTabletMoves::TPtr&) {
    LogTabletMovesScheduled = false;
    if (TabletMovesByTypeForLog.empty()) {
        return;
    }
    std::sort(TabletMoveSamplesForLog.begin(), TabletMoveSamplesForLog.end(), [](const TTabletMoveInfo& lhs, const TTabletMoveInfo& rhs) {
        return lhs.Timestamp < rhs.Timestamp;
    });
    TStringBuilder movesByTypeString;
    ui64 movesCount = 0;
    for (const auto& [type, cnt] : TabletMovesByTypeForLog) {
        if (!movesByTypeString.empty()) {
            movesByTypeString << ", ";
        }
        movesByTypeString << cnt << "x " << TTabletTypes::TypeToStr(type);
        movesCount += cnt;
    }
    YDB_LOG_INFO("LogTabletMoves: made tablet moves since last log",
        {"logPrefix", GetLogPrefix()},
        {"movesCount", movesCount},
        {"movesByTypeString", movesByTypeString},
        {"logTabletMovesSchedulingTime", LogTabletMovesSchedulingTime});
    for (const auto& moveInfo : TabletMoveSamplesForLog) {
        auto tablet = FindTablet(moveInfo.Tablet);
        YDB_LOG_INFO("LogTabletMoves: tablet moved from node to node",
            {"logPrefix", GetLogPrefix()},
            {"tabletString", (tablet ? tablet->ToString() : ToString(moveInfo.Tablet))},
            {"moveFrom", moveInfo.From},
            {"moveTo", moveInfo.To},
            {"moveTimestamp", moveInfo.Timestamp});
    }
    TabletMoveSamplesForLog.clear();
    TabletMovesByTypeForLog.clear();
}

void THive::Handle(TEvPrivate::TEvDeleteNode::TPtr& ev) {
    auto nodeId = ev->Get()->NodeId;
    auto node = FindNode(nodeId);
    if (node == nullptr) {
        return;
    }
    node->DeletionScheduled = false;
    if (!node->IsAlive()) {
        if (TryToDeleteNode(node)) {
            Execute(CreateDeleteNode(nodeId));
        }
    }
}

void THive::Handle(TEvHive::TEvRequestTabletDistribution::TPtr& ev) {
    std::unordered_map<TNodeId, std::unordered_set<TTabletId>> distribution;
    auto& tabletIds = ev->Get()->Record.GetTabletIds();
    for (auto& tabletId : tabletIds) {
        TTabletInfo* tablet = FindTablet(tabletId);
        if (tablet == nullptr) {
            continue;
        }
        auto nodeId = tablet->NodeId;
        distribution[nodeId].insert(tabletId);
    }
    auto response = std::make_unique<TEvHive::TEvResponseTabletDistribution>();
    auto& record = response->Record;
    for (auto& [nodeId, tabletIds] : distribution) {
        auto* node = record.AddNodes();
        node->SetNodeId(nodeId);
        node->MutableTabletIds()->Reserve(tabletIds.size());
        for (auto& tabletId : tabletIds) {
            node->AddTabletIds(tabletId);
        }
    }
    Send(ev->Sender, response.release());
}

void THive::Handle(TEvPrivate::TEvUpdateDataCenterFollowers::TPtr& ev) {
    auto dataCenterId = ev->Get()->DataCenter;
    auto& dataCenter = DataCenters[dataCenterId];
    if (!dataCenter.UpdateScheduled) {
        return;
    }
    dataCenter.UpdateScheduled = false;
    if (dataCenter.IsRegistered()) {
        for (auto& [tabletId, tablet] : Tablets) {
            for (auto& group : tablet.FollowerGroups) {
                auto& followers = dataCenter.Followers[{tabletId, group.Id}];
                i64 neededCount = group.GetFollowerCountForDataCenter(dataCenterId);
                i64 delta = neededCount - std::ssize(followers);
                for (i64 i = 0; i < delta; ++i) {
                    YDB_LOG_TRACE("UpdateDataCenterFollowers: pending create follower",
                        {"logPrefix", GetLogPrefix()},
                        {"tabletId", tabletId});
                    PendingFollowerUpdates.Create(tablet.GetFullTabletId(), group.Id, dataCenterId);
                }
            }
        }
    } else {
        for (auto& [group, followers] : dataCenter.Followers) {
            for (auto follower : followers) {
                YDB_LOG_TRACE("UpdateDataCenterFollowers: pending delete follower",
                    {"logPrefix", GetLogPrefix()},
                    {"followerTabletId", follower->GetFullTabletId()});
                PendingFollowerUpdates.Delete(follower->GetFullTabletId(), group.second, dataCenterId);
            }
        }
    }
    if (!PendingFollowerUpdates.Empty() && !ProcessFollowerUpdatesScheduled) {
        Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvUpdateFollowers>());
        ProcessFollowerUpdatesScheduled = true;
    }
}

void THive::HandleInit(TEvPrivate::TEvUpdateDataCenterFollowers::TPtr& ev) {
    YDB_LOG_WARN("HandleInit TEvPrivate::TEvUpdateDataCenterFollowers: received while in StateInit",
        {"logPrefix", GetLogPrefix()});
    Schedule(TDuration::Seconds(1), ev->Release().Release());
}

void THive::Handle(TEvPrivate::TEvUpdateFollowers::TPtr&) {
    Execute(CreateProcessUpdateFollowers());
}

void THive::HandleInit(TEvNodeWardenStorageConfig::TPtr& ev) {
    YDB_LOG_DEBUG("HandleInit TEvNodeWardenStorageConfig:",
        {"logPrefix", GetLogPrefix()});
    BridgeInfo = ev->Get()->BridgeInfo;
    MaybeLoadEverything();
}

void THive::Handle(TEvNodeWardenStorageConfig::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvNodeWardenStorageConfig:",
        {"logPrefix", GetLogPrefix()});
    const auto previous = std::exchange(BridgeInfo, ev->Get()->BridgeInfo);
    const auto hasNewBackupPile = [](const TBridgeInfo::TPtr& current, const TBridgeInfo::TPtr& before) {
        return current && std::ranges::any_of(current->Piles, [&](const auto& pile) {
            if (!IsBackupPile(pile)) {
                return false;
            }
            const auto* old = before ? before->FindPile(pile.BridgePileId) : nullptr;
            return !old || !IsBackupPile(*old) || old->AddedGeneration != pile.AddedGeneration;
        });
    };
    if (hasNewBackupPile(BridgeInfo, previous) || hasNewBackupPile(previous, BridgeInfo)) {
        ++BackupPileRevision;
        RequestPoolsInformation(true);
    }
    if (BridgeInfo) {
        UpdatePiles();
    }
}

void THive::Handle(TEvPrivate::TEvUpdateBalanceCounters::TPtr&) {
    THiveStats stats = GetStats();
    TabletCounters->Simple()[NHive::COUNTER_BALANCE_SCATTER].Set(stats.Scatter * 100);
    TabletCounters->Simple()[NHive::COUNTER_BALANCE_USAGE_MIN].Set(stats.MinUsage * 100);
    TabletCounters->Simple()[NHive::COUNTER_BALANCE_USAGE_MAX].Set(stats.MaxUsage * 100);
    TabletCounters->Simple()[NHive::COUNTER_DATA_CENTER_IMBALANCE].Set(GetMaxDataCenterImbalance() * 100);

    if (BalanceCounters) {
        auto setPerResource = [&](auto resource) {
            auto& counters = BalanceCounters->ByResource[resource()];
            const double usageScale = resource() == NMetrics::EResource::Counter ? CurrentConfig.GetMaxResourceCounter() : 100;
            counters.Scatter->Set(std::get<resource>(stats.ScatterByResource) * 100);
            counters.UsageMin->Set(std::llround(std::get<resource>(stats.MinResourceNormValues) * usageScale));
            counters.UsageMax->Set(std::llround(std::get<resource>(stats.MaxResourceNormValues) * usageScale));
        };
        setPerResource(std::integral_constant<size_t, NMetrics::EResource::CPU>());
        setPerResource(std::integral_constant<size_t, NMetrics::EResource::Memory>());
        setPerResource(std::integral_constant<size_t, NMetrics::EResource::Network>());
        setPerResource(std::integral_constant<size_t, NMetrics::EResource::Counter>());

        // counted as Handle(TEvProcessTabletBalancer) counts it
        ui64 nodesOverloaded = 0;
        for (const auto& [nodeId, nodeInfo] : Nodes) {
            if (nodeInfo.IsAlive() && !nodeInfo.Down && nodeInfo.IsOverloaded()) {
                ++nodesOverloaded;
            }
        }
        BalanceCounters->NodesOverloaded->Set(nodesOverloaded);
    }

    auto& nodeUsageHistogram = TabletCounters->Percentile()[NHive::COUNTER_NODE_USAGE];
    nodeUsageHistogram.Clear();
    for (const auto& record : stats.Values) {
        nodeUsageHistogram.IncrementFor(record.Usage * 100);
    }

    if (stats.MaxUsage < CurrentConfig.GetMinNodeUsageToBalance()) {
        TabletCounters->Cumulative()[NHive::COUNTER_SUGGESTED_SCALE_DOWN].Increment(1);
    }

    Schedule(GetBalanceCountersRefreshFrequency(), NActors::NewEvent<TEvPrivate::TEvUpdateBalanceCounters>());
}

void THive::Handle(TEvHive::TEvSetDown::TPtr& ev) {
    Execute(CreateSetDown(ev));
}

void THive::Handle(TEvPrivate::TEvProcessTabletMetrics::TPtr&) {
    Execute(CreateProcessTabletMetrics());
}

void THive::Handle(TEvHive::TEvShrinkStoragePool::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvShrinkStoragePool:",
        {"logPrefix", GetLogPrefix()});
    const auto& record = ev->Get()->Record;
    auto& pool = GetStoragePool(record.GetStoragePool());
    if (pool.ConsoleVersion <= record.GetVersion()) {
        pool.ConsoleVersion = record.GetVersion();
    } else {
        YDB_LOG_WARN("Handle TEvHive::TEvShrinkStoragePool: outdated request",
            {"logPrefix", GetLogPrefix()});
        return;
    }
    ShrinkConfirmations.erase(pool.ConfirmationCookie);
    pool.ConfirmationCookie = 0;
    pool.ShrinkRequestPending = true;
    pool.PendingTenantDone.reset();
    if (AreWeRootHive()) {
        auto previous = ForwardedShrinks.find(pool.Name);
        if (previous != ForwardedShrinks.end()) {
            Requests.FinishRequest(previous->second.Cookie);
            ForwardedShrinks.erase(previous);
        }
        auto* domain = FindDomain(TSubDomainKey(record.GetSubDomain()));
        if (domain && domain->HiveId && domain->HiveId != TabletID()) {
            Execute(CreateShrinkPool(std::move(ev), true));
            return;
        }
    }

    if (pool.SetShrinkRequest(std::move(ev))) {
        THolder<NKikimrBlobStorage::TEvControllerSelectGroups::TGroupParameters> item = pool.BuildRefreshRequest();
        THolder<TEvBlobStorage::TEvControllerSelectGroups> request = MakeHolder<TEvBlobStorage::TEvControllerSelectGroups>();
        NKikimrBlobStorage::TEvControllerSelectGroups& selectRecord = request->Record;
        selectRecord.SetReturnAllMatchingGroups(true);
        selectRecord.MutableGroupParameters()->AddAllocated(std::move(item).Release());
        SendToBSControllerPipe(request.Release());
    }
}

void THive::ForwardShrinkToTenant(TEvHive::TEvShrinkStoragePool::TPtr ev) {
    const auto& record = ev->Get()->Record;
    auto pipe = GetPipeToTenantHive(FindDomain(TSubDomainKey(record.GetSubDomain())));
    if (!pipe) {
        Handle(ev); // The domain may now be served locally.
        return;
    }
    const ui32 cookie = Requests.AddRequest(ev->Get(), *pipe);
    auto request = std::make_unique<TEvHive::TEvShrinkStoragePool>();
    request->Record = record;
    auto& pending = ForwardedShrinks[record.GetStoragePool()];
    if (pending.Request) {
        Requests.FinishRequest(pending.Cookie);
    }
    pending = {std::move(ev), *pipe, cookie};
    NTabletPipe::SendData(SelfId(), *pipe, request.release(), cookie);
}

void THive::RetryTenantShrinks(TDomainInfo& domain) {
    const auto lostPipe = domain.HivePipeClient;
    domain.ClosePipeToHive(SelfId());
    TVector<TEvHive::TEvShrinkStoragePool::TPtr> retry;
    for (auto it = ForwardedShrinks.begin(); it != ForwardedShrinks.end();) {
        if (it->second.Pipe == lostPipe) {
            retry.push_back(std::move(it->second.Request));
            ForwardedShrinks.erase(it++);
        } else {
            ++it;
        }
    }
    for (auto& request : retry) {
        ForwardShrinkToTenant(std::move(request));
    }
}

void THive::Handle(TEvHive::TEvShrinkStoragePoolReply::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    auto it = ForwardedShrinks.find(record.GetStoragePool());
    if (it == ForwardedShrinks.end() || it->second.Cookie != ev->Cookie ||
            it->second.Request->Get()->Record.GetVersion() != record.GetVersion()) {
        return;
    }
    auto& request = it->second.Request;
    const auto source = request->Sender;
    const auto cookie = request->Cookie;
    Requests.FinishRequest(ev->Cookie);
    ForwardedShrinks.erase(it);
    Execute(CreateShrinkPoolReply(std::move(ev), source, cookie));
}

void THive::Handle(TEvPrivate::TEvReassignInactiveGroupsComplete::TPtr& ev) {
    auto& pool = GetStoragePool(ev->Get()->PoolName);
    if (pool.ShrinkRevision != ev->Get()->Revision) {
        return;
    }
    if (!MoveDataInactiveGroups(pool)) {
        CheckRemainingHistory(pool);
    }
}

void THive::Handle(TEvPrivate::TEvMoveDataComplete::TPtr& ev) {
    auto& pool = GetStoragePool(ev->Get()->PoolName);
    if (pool.ShrinkRevision != ev->Get()->Revision) {
        return;
    }
    if (ev->Get()->Success) {
        CheckRemainingHistory(pool);
    } else {
        if (!MoveDataInactiveGroups(pool)) {
            CheckRemainingHistory(pool);
        }
    }
}

void THive::Handle(TEvHive::TEvShrinkStoragePoolDone::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    auto& pool = GetStoragePool(record.GetStoragePool());
    const auto& groups = record.GetGroupsToRemove();
    if (pool.ShrinkRequestPending) {
        pool.PendingTenantDone.emplace(groups.begin(), groups.end());
        return;
    }
    if (!pool.NeedShrinkFromTenant) {
        return;
    }
    // Keep the hint for old tenants. A supporting tenant confirms the committed plan.
    pool.TenantGroupsToRemove.emplace(groups.begin(), groups.end());
    RequestShrinkConfirmation(pool);
}

void THive::ResumeShrinkAfterRejection(TStoragePoolInfo& pool) {
    if (!pool.ShrinkRequestPending) {
        return;
    }
    pool.ShrinkRequestPending = false;
    if (pool.NeedShrinkFromTenant && pool.PendingTenantDone) {
        pool.TenantGroupsToRemove = std::move(pool.PendingTenantDone);
    }
    pool.PendingTenantDone.reset();
    if (pool.NeedShrinkFromTenant) {
        RequestShrinkConfirmation(pool);
    } else {
        CheckRemainingHistory(pool);
    }
}

void THive::RequestShrinkConfirmation(TStoragePoolInfo& pool) {
    if (!pool.NeedShrinkFromTenant || !pool.IsShrinkHistoryCommitted()) {
        return;
    }
    if (!pool.ConfirmationCookie) {
        pool.ConfirmationCookie = ++NextShrinkConfirmationCookie;
        ShrinkConfirmations.emplace(pool.ConfirmationCookie, pool.Name);
        Schedule(TDuration::Seconds(30), new TEvPrivate::TEvRetryShrinkConfirmation(pool.ConfirmationCookie));
    }
    if (auto pipe = GetPipeToTenantHive(FindDomain(pool.ShrinkDomain))) {
        auto request = std::make_unique<TEvHive::TEvRequestHiveStorageStats>();
        request->Record.SetConfirmShrinkPool(pool.Name);
        request->Record.MutableGroupsToConfirm()->Assign(pool.GroupsToRemove.begin(), pool.GroupsToRemove.end());
        NTabletPipe::SendData(SelfId(), *pipe, request.release(), pool.ConfirmationCookie);
    }
}

void THive::Handle(TEvPrivate::TEvRetryShrinkConfirmation::TPtr& ev) {
    auto it = ShrinkConfirmations.find(ev->Get()->Cookie);
    if (it != ShrinkConfirmations.end()) {
        // Retry a lost notification or pipe response without invalidating a slow reply.
        RequestShrinkConfirmation(GetStoragePool(it->second));
        Schedule(TDuration::Seconds(30), new TEvPrivate::TEvRetryShrinkConfirmation(ev->Get()->Cookie));
    }
}

void THive::Handle(TEvHive::TEvResponseHiveStorageStats::TPtr& ev) {
    auto it = ShrinkConfirmations.find(ev->Cookie);
    if (it == ShrinkConfirmations.end()) {
        return;
    }
    auto& pool = GetStoragePool(it->second);
    const auto& record = ev->Get()->Record;
    if (record.HasShrinkReady()) {
        if (!record.GetShrinkReady()) {
            return; // A subsequent Done or the retry timer will check again.
        }
        const auto& groups = record.GetConfirmedGroups();
        pool.TenantGroupsToRemove.emplace(groups.begin(), groups.end());
    }
    ShrinkConfirmations.erase(it);
    pool.ConfirmationCookie = 0;
    // Older tenants return ordinary storage stats without ShrinkReady. For those
    // peers only, their separate Done supplies the group list and may arrive later.
    if (pool.TenantGroupsToRemove) {
        pool.NeedShrinkFromTenant = false;
        CheckRemainingHistory(pool);
    }
}

void THive::Handle(TEvPrivate::TEvLogHangingRequests::TPtr&) {
    for (const auto& request : Requests.GetHangingRequests(TDuration::Minutes(5))) {
        YDB_LOG_WARN("Request executing too long",
            {"logPrefix", GetLogPrefix()},
            {"startTime", request.StartTime},
            {"actorId", request.Recipient},
            {"request", request.Description});
    }
    Schedule(TDuration::Minutes(1), NActors::NewEvent<TEvPrivate::TEvLogHangingRequests>());
}

void THive::MakeScaleRecommendation() {
    YDB_LOG_DEBUG("[MSR] started",
        {"logPrefix", GetLogPrefix()});

    if (AreWeRootHive()) {
        return;
    }

    auto subdomainKey = GetMySubDomainKey();
    auto it = Domains.find(subdomainKey);
    if (it == Domains.end()) {
        YDB_LOG_ERROR("[MSR] domain not found",
            {"logPrefix", GetLogPrefix()},
            {"subdomainKey", subdomainKey});
        Schedule(GetScaleRecommendationRefreshFrequency(), NActors::NewEvent<TEvPrivate::TEvRefreshScaleRecommendation>());
        return;
    }
    auto& domain = it->second;

    if (domain.ScaleRecommenderPolicies.empty() && CurrentConfig.GetDryRunTargetTrackingCPU() == 0) {
        YDB_LOG_TRACE("[MSR] no scaling policies configured, rescheduled",
            {"logPrefix", GetLogPrefix()});
        Schedule(GetScaleRecommendationRefreshFrequency(), NActors::NewEvent<TEvPrivate::TEvRefreshScaleRecommendation>());
        return;
    }

    double cpuUsageSum = 0;
    ui32 readyNodesCount = 0;
    for (auto& [id, node] : Nodes) {
        if (!node.IsAlive()) {
            YDB_LOG_TRACE("[MSR] skip node, not alive",
                {"logPrefix", GetLogPrefix()},
                {"nodeId", id});
            continue;
        }

        if (!node.AveragedNodeTotalCpuUsage.IsValueReady()) {
            YDB_LOG_TRACE("[MSR] skip node, no CPU usage value",
                {"logPrefix", GetLogPrefix()},
                {"nodeId", id});
            continue;
        }

        if (node.GetServicedDomain() != subdomainKey) {
            YDB_LOG_TRACE("[MSR] skip node, serviced domain does not match",
                {"logPrefix", GetLogPrefix()},
                {"nodeId", id});
            continue;
        }

        double avgCpuUsage = node.AveragedNodeTotalCpuUsage.GetValue();
        YDB_LOG_TRACE("[MSR] node is ready, avg CPU usage",
            {"logPrefix", GetLogPrefix()},
            {"nodeId", id},
            {"avgCpuUsage", avgCpuUsage});
        ++readyNodesCount;

        cpuUsageSum += avgCpuUsage;
        node.AveragedNodeTotalCpuUsage.Clear();
    }

    double avgCpuUsage = readyNodesCount != 0 ? cpuUsageSum / readyNodesCount : 0;
    YDB_LOG_TRACE("[MSR] total avg CPU for ready nodes",
        {"logPrefix", GetLogPrefix()},
        {"avgCpuUsage", avgCpuUsage},
        {"readyNodesCount", readyNodesCount});
    TabletCounters->Simple()[NHive::COUNTER_AVG_CPU_UTILIZATION].Set(avgCpuUsage * 100);

    auto& avgCpuUsageHistory = domain.AvgCpuUsageHistory;
    avgCpuUsageHistory.push_back(avgCpuUsage);
    size_t maxHistorySize = std::max(CurrentConfig.GetScaleInWindowSize(), CurrentConfig.GetScaleOutWindowSize());
    while (avgCpuUsageHistory.size() > maxHistorySize) {
        avgCpuUsageHistory.pop_front();
    }
    YDB_LOG_TRACE("[MSR] avg CPU usage history",
        {"logPrefix", GetLogPrefix()},
        {"avgCpuUsageHistory", JoinSeq(", ", avgCpuUsageHistory)});

    if (!domain.ScaleRecommenderPolicies.empty()) {
        std::optional<ui32> recommendedNodes;
        for (auto& policy : domain.ScaleRecommenderPolicies) {
            recommendedNodes = std::max(recommendedNodes, policy->MakeScaleRecommendation(readyNodesCount, CurrentConfig));
        }

        if (recommendedNodes) {
            domain.LastScaleRecommendation = TScaleRecommendation{
                .Nodes = *recommendedNodes,
                .Timestamp = TActivationContext::Now()
            };
            TabletCounters->Simple()[NHive::COUNTER_NODES_RECOMMENDED].Set(*recommendedNodes);
            YDB_LOG_TRACE("[MSR] recommended node count",
                {"logPrefix", GetLogPrefix()},
                {"recommendedNodes", *recommendedNodes},
                {"readyNodesCount", readyNodesCount});
        } else {
            YDB_LOG_TRACE("[MSR] no scaling action recommended",
                {"logPrefix", GetLogPrefix()});
        }
    }

    if (CurrentConfig.GetDryRunTargetTrackingCPU() != 0) {
        TTargetTrackingPolicy dryRunPolicy(CurrentConfig.GetDryRunTargetTrackingCPU(), avgCpuUsageHistory, TabletID(), true);
        std::optional<ui32> dryRunRecommendedNodes = dryRunPolicy.MakeScaleRecommendation(readyNodesCount, CurrentConfig);

        if (dryRunRecommendedNodes) {
            TabletCounters->Simple()[NHive::COUNTER_NODES_RECOMMENDED_DRY_RUN].Set(*dryRunRecommendedNodes);
            YDB_LOG_TRACE("[MSR] dry run recommended node count",
                {"logPrefix", GetLogPrefix()},
                {"recommendedNodes", *dryRunRecommendedNodes},
                {"readyNodesCount", readyNodesCount});
        } else {
            YDB_LOG_TRACE("[MSR] no dry run scaling action recommended",
                {"logPrefix", GetLogPrefix()});
        }
    }

    Schedule(GetScaleRecommendationRefreshFrequency(), NActors::NewEvent<TEvPrivate::TEvRefreshScaleRecommendation>());
}

void THive::Handle(TEvPrivate::TEvRefreshScaleRecommendation::TPtr&) {
    MakeScaleRecommendation();
}

void THive::Handle(TEvHive::TEvRequestScaleRecommendation::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvRequestScaleRecommendation:",
        {"logPrefix", GetLogPrefix()},
        {"record", ev->Get()->Record.ShortDebugString()});
    auto response = std::make_unique<TEvHive::TEvResponseScaleRecommendation>();

    const auto& record = ev->Get()->Record;
    if (!record.HasDomainKey()) {
        response->Record.SetStatus(NKikimrProto::ERROR);
        Send(ev->Sender, response.release());
        return;
    }

    const TSubDomainKey domainKey(ev->Get()->Record.GetDomainKey());
    if (!Domains.contains(domainKey)) {
        response->Record.SetStatus(NKikimrProto::ERROR);
        Send(ev->Sender, response.release());
        return;
    }

    const TDomainInfo& domainInfo = Domains[domainKey];
    if (domainInfo.LastScaleRecommendation.Empty()) {
        response->Record.SetStatus(NKikimrProto::NOTREADY);
        Send(ev->Sender, response.release());
        return;
    }

    response->Record.SetStatus(NKikimrProto::OK);
    response->Record.SetRecommendedNodes(domainInfo.LastScaleRecommendation->Nodes);
    Send(ev->Sender, response.release());
}

void THive::StartShrinkPool(const TString& poolName, ui64 revision) {
    if (auto* pool = FindStoragePool(poolName); pool && pool->ShrinkRevision == revision) {
        StartShrinkPool(*pool);
    }
}

void THive::StartShrinkPool(TStoragePoolInfo& pool) {
    pool.ResumeShrinkOnRefresh = false;
    pool.RemainingHistory.clear();
    const bool reassigning = ReassignInactiveGroups(pool);
    pool.ShrinkHistoryInitialized = true;
    if (reassigning) {
        return;
    }
    if (MoveDataInactiveGroups(pool)) {
        return;
    }
    CheckRemainingHistory(pool);
}

bool THive::ReassignInactiveGroups(TStoragePoolInfo& pool, TArrayRef<const TTabletId> tabletIds) {
    if (pool.InactiveGroups.empty()) {
        return false;
    }

    struct TShrinkPoolReassignCallback : IReassignCallback {
        TString PoolName;
        ui64 Revision;

        virtual IEventBase* MakeEvent(ui64) override {
            return NActors::NewEvent<TEvPrivate::TEvReassignInactiveGroupsComplete>(PoolName, Revision);
        }

        TShrinkPoolReassignCallback(const TStoragePoolInfo& pool)
            : PoolName(pool.Name)
            , Revision(pool.ShrinkRevision)
        {}
    };

    std::vector<TReassignOperation> operations;
    auto collect = [&](const TLeaderTabletInfo& tablet) {
        TVector<ui32> channels;
        for (const auto& channel : tablet.TabletStorageInfo->Channels) {
            // Older entries can belong to this pool even after the channel is rebound.
            // Tenant completion can arrive while reassignment is running.
            for (const auto& entry : channel.History) {
                if (pool.InactiveGroups.contains(entry.GroupID)) {
                    pool.RemainingHistory.emplace(tablet.Id, channel.Channel, entry.FromGeneration);
                }
            }
            const auto* latest = channel.LatestEntry();
            if (!tablet.SeizedByChild && !tablet.IsWaitingForParentRelease() && latest && pool.InactiveGroups.contains(latest->GroupID)) {
                channels.push_back(channel.Channel);
            }
        }
        if (!channels.empty()) {
            operations.emplace_back(tablet.Id, channels);
        }
    };
    if (tabletIds.empty()) {
        for (const auto& [_, tablet] : Tablets) {
            collect(tablet);
        }
    } else {
        for (auto id : tabletIds) {
            if (const auto* tablet = FindTablet(id)) {
                collect(*tablet);
            }
        }
    }
    if (operations.empty()) {
        return false;
    } else {
        YDB_LOG_INFO("ShrinkPool: starting reassign for tablets",
            {"logPrefix", GetLogPrefix()},
            {"operationsCount", operations.size()});
        StartReassignActor(std::move(operations), SelfId(), 1, TStringBuilder() << "shrink pool " << pool.Name, std::make_unique<TShrinkPoolReassignCallback>(pool));
        return true;
    }
}

bool THive::MoveDataInactiveGroups(TStoragePoolInfo& pool, TArrayRef<const TTabletId> tabletIds) {
    if (pool.InactiveGroups.empty()) {
        return false;
    }

    struct TShrinkPoolMoveDataCallback : IMoveDataCallback {
        TString PoolName;
        ui64 Revision;

        virtual IEventBase* MakeEvent(bool success, ui64) override {
            return NActors::NewEvent<TEvPrivate::TEvMoveDataComplete>(PoolName, Revision, success);
        }

        TShrinkPoolMoveDataCallback(const TStoragePoolInfo& pool)
            : PoolName(pool.Name)
            , Revision(pool.ShrinkRevision)
        {}
    };

    std::vector<TTabletId> tabletsToMoveData;
    std::unordered_set<TStorageGroupId> groupsToMove;
    auto collect = [&](const TLeaderTabletInfo& tablet) {
        bool foundHistory = false;
        for (const auto& channel : tablet.TabletStorageInfo->Channels) {
            for (const auto& entry : channel.History) {
                if (pool.InactiveGroups.contains(entry.GroupID)) {
                    pool.RemainingHistory.emplace(tablet.Id, channel.Channel, entry.FromGeneration);
                    groupsToMove.insert(entry.GroupID);
                    foundHistory = true;
                }
            }
        }
        if (foundHistory && !tablet.SeizedByChild && !tablet.IsWaitingForParentRelease()) {
            tabletsToMoveData.push_back(tablet.Id);
        }
    };
    if (!tabletIds.empty()) {
        for (auto id : tabletIds) {
            if (const auto* tablet = FindTablet(id)) {
                collect(*tablet);
            }
        }
    } else if (pool.RemainingHistory.empty()) {
        for (const auto& [_, tablet] : Tablets) {
            collect(tablet);
        }
    } else {
        auto tabletsWithHistory = pool.RemainingHistory | std::views::transform(&TStoragePoolInfo::THistoryEntry::Tablet);
        std::unordered_set<TTabletId> uniqueTablets(tabletsWithHistory.begin(), tabletsWithHistory.end());
        for (TTabletId id : uniqueTablets) {
            if (const auto* tablet = FindTablet(id)) {
                collect(*tablet);
            }
        }
    }
    if (tabletsToMoveData.empty()) {
        return false;
    } else {
        YDB_LOG_INFO("ShrinkPool: starting move data for tablets",
            {"logPrefix", GetLogPrefix()},
            {"pool", pool.Name},
            {"tabletsToMoveDataCount", tabletsToMoveData.size()},
            {"remainingHistoryCount", pool.RemainingHistory.size()});
        UpdateCounterShrinkRemainingHistory();
        const std::vector<TStorageGroupId> groups(groupsToMove.begin(), groupsToMove.end());
        StartMoveDataActor(std::move(tabletsToMoveData), groups, SelfId(), 1, TStringBuilder() << "shrink pool " << pool.Name, std::make_unique<TShrinkPoolMoveDataCallback>(pool), true);
        return true;
    }
}

bool THive::SetStorageGroupState(TStoragePoolInfo& pool, TStorageGroupId group, EGroupState state) {
    if (state == EGroupState::Inactive) {
        if (!pool.InactiveGroups.insert(group).second) {
            return false;
        }
        InactiveGroupPools.emplace(group, pool.Name);
        pool.NumPendingHistoryRemovals += PendingHistoryRemovals.Value(group, 0);
    } else {
        if (!pool.InactiveGroups.erase(group)) {
            return false;
        }
        InactiveGroupPools.erase(group);
        pool.NumPendingHistoryRemovals -= PendingHistoryRemovals.Value(group, 0);
    }
    return true;
}

TStoragePoolInfo* THive::FindInactiveGroupPool(TStorageGroupId group) {
    const auto it = InactiveGroupPools.find(group);
    return it != InactiveGroupPools.end() ? FindStoragePool(it->second) : nullptr;
}

void THive::BeginHistoryRemoval(const TStoragePoolInfo::THistoryEntry& entry, TStorageGroupId group, TRemovedHistoryGroups* batch) {
    auto* pool = FindInactiveGroupPool(group);
    if (pool) {
        pool->RemainingHistory.erase(entry);
    }
    if (!batch || batch->insert(group).second) {
        ++PendingHistoryRemovals[group];
        if (pool) {
            ++pool->NumPendingHistoryRemovals;
        }
    }
}

TStoragePoolInfo* THive::FinishHistoryRemoval(TStorageGroupId group) {
    auto it = PendingHistoryRemovals.find(group);
    Y_ABORT_UNLESS(it != PendingHistoryRemovals.end());
    if (--it->second == 0) {
        PendingHistoryRemovals.erase(it);
    }
    auto* pool = FindInactiveGroupPool(group);
    if (pool && --pool->NumPendingHistoryRemovals == 0) {
        return pool;
    }
    return nullptr;
}

void THive::RemoveTabletChannelHistory(TLeaderTabletInfo& tablet, NIceDb::TNiceDb& db, TRemovedHistoryGroups& removed) {
    auto& histogram = TabletCounters->Percentile()[NHive::COUNTER_TABLET_CHANNEL_HISTORY_SIZE];
    for (const TTabletChannelInfo& channelInfo : tablet.TabletStorageInfo->Channels) {
        if (!channelInfo.History.empty()) {
            histogram.DecrementFor(channelInfo.History.size());
        }
        for (const TTabletChannelInfo::THistoryEntry& historyInfo : channelInfo.History) {
            const TStoragePoolInfo::THistoryEntry entry{tablet.Id, channelInfo.Channel, historyInfo.FromGeneration};
            BeginHistoryRemoval(entry, historyInfo.GroupID, &removed);
            db.Table<Schema::TabletChannelGen>().Key(tablet.Id, channelInfo.Channel, historyInfo.FromGeneration).Delete();
        }
        db.Table<Schema::TabletChannel>().Key(tablet.Id, channelInfo.Channel).Delete();
    }
}

void THive::CompleteHistoryRemovals(const TRemovedHistoryGroups& removed, TSideEffects& sideEffects) {
    for (auto group : removed) {
        if (auto* pool = FinishHistoryRemoval(group)) {
            CheckRemainingHistory(*pool, sideEffects);
        }
    }
}

void THive::CheckRemainingHistory(TStoragePoolInfo& pool) {
    TSideEffects sideEffects;
    sideEffects.Reset(SelfId());
    CheckRemainingHistory(pool, sideEffects);
    sideEffects.Complete(TActivationContext::AsActorContext(), Requests);
}

void THive::CheckRemainingHistory(TStoragePoolInfo& pool, TSideEffects& sideEffects) {
    UpdateCounterShrinkRemainingHistory();
    if (!pool.IsShrinkHistoryCommitted()) {
        YDB_LOG_DEBUG("ShrinkPool: history entries remaining",
            {"logPrefix", GetLogPrefix()},
            {"remainingHistoryCount", pool.RemainingHistory.size()});
        return;
    }
    if (pool.NeedShrinkFromTenant) {
        // The last local reference may have just moved to the tenant.
        RequestShrinkConfirmation(pool);
        return;
    }
    YDB_LOG_DEBUG("ShrinkPool: done",
        {"logPrefix", GetLogPrefix()});
    auto ev = std::make_unique<TEvHive::TEvShrinkStoragePoolDone>();
    ev->Record.SetStoragePool(pool.Name);
    for (auto group : pool.GroupsToRemove) {
        if (!pool.TenantGroupsToRemove || pool.TenantGroupsToRemove->contains(group)) {
            ev->Record.AddGroupsToRemove(group);
        }
    }
    const auto pipe = AreWeRootHive()
        ? GetOrCreatePipe(ConsolePipeClient, MakeConsoleID())
        : GetOrCreatePipe(RootHivePipeClient, RootHiveId);
    auto notification = MakeHolder<IEventHandle>(pipe, SelfId(), ev.release());
    notification->Rewrite(TEvTabletPipe::EvSend, pipe);
    sideEffects.Send(std::move(notification));
}

void THive::Handle(TEvPrivate::TEvGenerateTestData::TPtr&) {
    for (int i = 0; i < 4; ++i) {
        Execute(CreateGenerateTestData(i));
    }
}

void THive::Handle(TEvHive::TEvConfigureScaleRecommender::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvHive::TEvConfigureScaleRecommender:",
        {"logPrefix", GetLogPrefix()},
        {"record", ev->Get()->Record.ShortDebugString()});
    Execute(CreateConfigureScaleRecommender(ev));
}

TVector<TNodeId> THive::GetNodesForWhiteboardBroadcast(size_t maxNodesToReturn) {
    TVector<TNodeId> nodes;
    TNodeId selfNodeId = SelfId().NodeId();
    nodes.emplace_back(selfNodeId);
    for (const auto& [nodeId, nodeInfo] : Nodes) {
        if (nodes.size() >= maxNodesToReturn) {
            break;
        }
        if (nodeId != selfNodeId && nodeInfo.IsAlive()) {
            nodes.emplace_back(nodeId);
        }
    }
    return nodes;
}

void THive::ReportStoppedToWhiteboard(const TLeaderTabletInfo& tablet) {
    ReportTabletStateToWhiteboard(tablet, NKikimrWhiteboard::TTabletStateInfo::Stopped);
}

void THive::ReportDeletedToWhiteboard(const TLeaderTabletInfo& tablet) {
    ReportTabletStateToWhiteboard(tablet, NKikimrWhiteboard::TTabletStateInfo::Deleted);
}

void THive::ReportTabletStateToWhiteboard(const TLeaderTabletInfo& tablet, NKikimrWhiteboard::TTabletStateInfo::ETabletState state) {
    ui32 generation = state == NKikimrWhiteboard::TTabletStateInfo::Deleted ? std::numeric_limits<ui32>::max() : tablet.KnownGeneration;
    TPathId pathId = tablet.GetTenant();
    TSubDomainKey tenantId(pathId.OwnerId, pathId.LocalPathId);
    for (TNodeId nodeId : GetNodesForWhiteboardBroadcast()) {
        TActorId whiteboardId = NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId);
        THolder<NNodeWhiteboard::TEvWhiteboard::TEvTabletStateUpdate> event = MakeHolder<NNodeWhiteboard::TEvWhiteboard::TEvTabletStateUpdate>();
        event->Record.SetTabletId(tablet.Id);
        event->Record.SetType(tablet.Type);
        event->Record.SetLeader(true);
        event->Record.SetGeneration(generation);
        event->Record.SetState(state);
        event->Record.SetHiveId(TabletID());
        event->Record.MutableTenantId()->CopyFrom(tenantId);
        Send(whiteboardId, event.Release());
        for (const TFollowerTabletInfo& follower : tablet.Followers) {
            THolder<NNodeWhiteboard::TEvWhiteboard::TEvTabletStateUpdate> event = MakeHolder<NNodeWhiteboard::TEvWhiteboard::TEvTabletStateUpdate>();
            event->Record.SetTabletId(follower.LeaderTablet.Id);
            event->Record.SetFollowerId(follower.Id);
            event->Record.SetType(tablet.Type);
            event->Record.SetGeneration(generation);
            event->Record.SetState(state);
            event->Record.SetHiveId(TabletID());
            event->Record.MutableTenantId()->CopyFrom(tenantId);
            Send(whiteboardId, event.Release());
        }
    }
}

void THive::ActualizeRestartStatistics(google::protobuf::RepeatedField<google::protobuf::uint64>& array, ui64 barrier) {
    static constexpr decltype(array.size()) MAX_RESTARTS_PER_PERIOD = 128;
    auto begin = array.begin();
    auto end = array.end();
    auto it = begin;
    if (array.size() > MAX_RESTARTS_PER_PERIOD) {
        it = end - MAX_RESTARTS_PER_PERIOD;
    }
    while (it != end && *it < barrier) {
        ++it;
    }
    array.erase(begin, it);
}

ui64 THive::GetRestartsPerPeriod(const google::protobuf::RepeatedField<google::protobuf::uint64>& restartTimestamps, ui64 barrier) {
    auto it = std::lower_bound(restartTimestamps.begin(), restartTimestamps.end(), barrier);
    return restartTimestamps.end() - it;
}

bool THive::IsSystemTablet(TTabletTypes::EType type) {
    switch (type) {
        case TTabletTypes::Coordinator:
        case TTabletTypes::Mediator:
        case TTabletTypes::TxAllocator:
        //case TTabletTypes::SchemeShard:
            return true;
        default:
            return false;
    }
}

TString THive::GetLogPrefix() const {
    return TStringBuilder() << "HIVE#" << TabletID() << " ";
}

bool THive::IsItPossibleToStartBalancer(EBalancerType balancerType) {
    for (std::size_t balancer = 0; balancer < std::size(BalancerStats); ++balancer) {
        const auto& stats(BalancerStats[balancer]);
        if (stats.IsRunningNow) {
            EBalancerType type = static_cast<EBalancerType>(balancer);
            YDB_LOG_DEBUG("IsItPossibleToStartBalancer: balancer already running",
                {"logPrefix", GetLogPrefix()},
                {"requestedBalancerType", EBalancerTypeName(balancerType)},
                {"runningBalancerType", EBalancerTypeName(type)});
            LogBalancerNotStarted(EBalancerTypeName(balancerType), EBalancerSuppressReason::AnotherBalancerRunning);
            return false;
        }
    }
    return true;
}

void THive::UpdateNodeCounters(TNodeInfo& node) {
    if (!ExportHivePerNodeCounters()) {
        return;
    }
    if (!PerNodeCountersGroup) {
        PerNodeCountersGroup = GetServiceCounters(AppData()->Counters, "tablets")->GetSubgroup("type", "HIVE");
    }
    // nodes get their counters as they report, so switching the export on spreads the work over the metrics messages
    node.CreateCounters(PerNodeCountersGroup);
    node.UpdateCounters();
}

void THive::UpdateCountersExportMode() {
    if (!ExportPerResourceCounters()) {
        BalanceCounters.reset();
    } else if (!BalanceCounters) {
        BalanceCounters = std::make_unique<TBalanceCounters>(GetServiceCounters(AppData()->Counters, "tablets")->GetSubgroup("type", "HIVE"));
    }
    if (!ExportHivePerNodeCounters() && PerNodeCountersGroup) {
        for (auto& [_, node] : Nodes) {
            node.DropCounters();
        }
        PerNodeCountersGroup.Reset();
    }
}

namespace {

// metric name suffix per EBalancerType; Storage has none, see TBalanceCounters
consteval std::array<TStringBuf, EBalancerTypeSize> BalancerTypeCounterSuffixes() {
    std::array<TStringBuf, EBalancerTypeSize> suffixes = {};
    suffixes[static_cast<size_t>(EBalancerType::Manual)] = "Manual";
    suffixes[static_cast<size_t>(EBalancerType::Scatter)] = "Scatter";
    suffixes[static_cast<size_t>(EBalancerType::ScatterCounter)] = "ScatterCtr";
    suffixes[static_cast<size_t>(EBalancerType::ScatterCPU)] = "ScatterCpu";
    suffixes[static_cast<size_t>(EBalancerType::ScatterMemory)] = "ScatterMem";
    suffixes[static_cast<size_t>(EBalancerType::ScatterNetwork)] = "ScatterNet";
    suffixes[static_cast<size_t>(EBalancerType::Emergency)] = "Emergency";
    suffixes[static_cast<size_t>(EBalancerType::SpreadNeighbours)] = "Spread";
    suffixes[static_cast<size_t>(EBalancerType::ScatterNamed)] = "ScatterNamed";
    suffixes[static_cast<size_t>(EBalancerType::ScatterDataCenter)] = "ScatterDc";
    return suffixes;
}

consteval bool OnlyStorageHasNoSuffix(const std::array<TStringBuf, EBalancerTypeSize>& suffixes) {
    for (size_t i = 0; i < suffixes.size(); ++i) {
        if ((suffixes[i] == nullptr) != (i == static_cast<size_t>(EBalancerType::Storage))) {
            return false;
        }
    }
    return true;
}

static_assert(OnlyStorageHasNoSuffix(BalancerTypeCounterSuffixes()));

constexpr std::array<TStringBuf, NMetrics::EResource::Counter + 1> RESOURCE_COUNTER_SUFFIXES = {"Cpu", "Mem", "Net", "Ctr"};
static_assert(NMetrics::EResource::CPU == 0 && NMetrics::EResource::Memory == 1 && NMetrics::EResource::Network == 2 && NMetrics::EResource::Counter == 3);

} // anonymous namespace

THive::TBalanceCounters::TBalanceCounters(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& group) {
    for (size_t resource = 0; resource < ByResource.size(); ++resource) {
        TStringBuf suffix = RESOURCE_COUNTER_SUFFIXES[resource];
        ByResource[resource].Scatter = group->GetExpiringCounter(TStringBuilder() << "BalanceScatter" << suffix);
        ByResource[resource].UsageMin = group->GetExpiringCounter(TStringBuilder() << "BalanceUsageMin" << suffix);
        ByResource[resource].UsageMax = group->GetExpiringCounter(TStringBuilder() << "BalanceUsageMax" << suffix);
    }
    NodesOverloaded = group->GetExpiringCounter("NodesOverloaded");
    static constexpr auto typeSuffixes = BalancerTypeCounterSuffixes();
    for (size_t type = 0; type < typeSuffixes.size(); ++type) {
        if (TStringBuf suffix = typeSuffixes[type]) {
            BalancerExecuted[type] = group->GetExpiringCounter(TStringBuilder() << "BalancerExecuted" << suffix, true);
            BalancerFailed[type] = group->GetExpiringCounter(TStringBuilder() << "BalancerFailed" << suffix, true);
            TabletsMoved[type] = group->GetExpiringCounter(TStringBuilder() << "TabletsMoved" << suffix, true);
        }
    }
}

void THive::LogBalancerNotStarted(const TString& balancerType, EBalancerSuppressReason reason) {
    // the same suppression repeats on every balancer tick while the condition holds, so only a change
    // of (type, reason) is worth an INFO line; a balancer actually starting resets this
    const std::pair<TString, EBalancerSuppressReason> key(balancerType, reason);
    const auto priority = (LastBalancerSuppression != key) ? NActors::NLog::PRI_INFO : NActors::NLog::PRI_DEBUG;
    LastBalancerSuppression = key;
    YDB_LOG(priority, "Balancer not started",
        {"logPrefix", GetLogPrefix()},
        {"balancerType", balancerType},
        {"reason", EBalancerSuppressReasonName(reason)});
}

} // NHive

IActor* CreateDefaultHive(const TActorId &tablet, TTabletStorageInfo *info) {
    return new NHive::THive(info, tablet);
}

} // NKikimr
