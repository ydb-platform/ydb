#include "node_warden.h"
#include "node_warden_impl.h"
#include "node_warden_events.h"

#include <ydb/core/blobstorage/dsproxy/dsproxy.h>
#include <ydb/core/blobstorage/dsproxy/mock/dsproxy_mock.h>
#include <ydb/core/blobstorage/bridge/proxy/bridge_proxy.h>
#include <ydb/core/blob_depot/agent/agent.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

using namespace NKikimr;
using namespace NStorage;

TActorId TNodeWarden::StartEjectedProxy(ui32 groupId) {
    YDB_LOG_DEBUG("StartErrorProxy",
        {"marker", "NW10"},
        {"groupId", groupId});
    return Register(CreateBlobStorageGroupEjectedProxy(groupId, DsProxyNodeMon, DormantTimeoutMinutes),
        TMailboxType::ReadAsFilled, AppData()->SystemPoolId);
}

#define ADD_CONTROLS_FOR_DEVICE_TYPES(prefix)   \
    .prefix = prefix,                           \
    .prefix##HDD = prefix##HDD,                 \
    .prefix##SSD = prefix##SSD

TActorId TNodeWarden::StartLocalProxy(ui32 groupId, bool privateOnly) {
    std::unique_ptr<IActor> proxy;
    TActorSystem *as = TActivationContext::ActorSystem();

    TGroupRecord& group = Groups[groupId];

    auto getCounters = [&](const TIntrusivePtr<TBlobStorageGroupInfo>& info) {
        return DsProxyPerPoolCounters->GetPoolCounters(info->GetStoragePoolName(), info->GetDeviceType());
    };

    auto makeParameters = [&](TControlWrapper dormantTimeoutMinutes) {
        return TBlobStorageProxyParameters{
            .UseActorSystemTimeInBSQueue = Cfg->UseActorSystemTimeInBSQueue,
            .Controls = TBlobStorageProxyControlWrappers{
                .EnablePutBatching = EnablePutBatching,
                .EnableVPatch = EnableVPatch,
                .LongRequestThresholdMs = LongRequestThresholdMs,
                .MaxPutTimeoutSeconds = MaxPutTimeoutSeconds,
                .DormantTimeoutMinutes = dormantTimeoutMinutes,
                .EnableStorageRetroTraceGeneration = EnableStorageRetroTraceGeneration,
                .EnableStorageRetroTraceCollectionSlowRequests = EnableStorageRetroTraceCollectionSlowRequests,
                .EnableChecksumCalcAndValidationOnDsProxy = EnableChecksumCalcAndValidationOnDsProxy,
                ADD_CONTROLS_FOR_DEVICE_TYPES(SlowDiskThreshold),
                ADD_CONTROLS_FOR_DEVICE_TYPES(PredictedDelayMultiplier),
                ADD_CONTROLS_FOR_DEVICE_TYPES(MaxNumOfSlowDisks),
            }
        };
    };

    YDB_LOG_DEBUG("StartLocalProxy",
        {"marker", "NW12"},
        {"groupId", groupId},
        {"hasGroupInfo", static_cast<bool>(group.Info)},
        {"groupInfoGeneration", group.Info ? std::make_optional(group.Info->GroupGeneration) : std::nullopt});

    if (EnableProxyMock) {
        // create mock proxy
        proxy.reset(CreateBlobStorageGroupProxyMockActor(TGroupId::FromValue(groupId)));
    } else if (auto info = NeedGroupInfo(groupId)) {
        // create proxy serving physical part of the group
        auto createPhysicalProxy = [&](TControlWrapper dormantTimeoutMinutes) -> IActor* {
            if (info->IsInlinePile()) {
                // create proxy for the inline pile of the group and the bridge proxy in front of it
                const TActorId innerProxyId = as->Register(CreateBlobStorageGroupProxyConfigured(info->MakeInlinePileView(),
                    group.NodeLayoutInfo, false, DsProxyNodeMon, getCounters(info), makeParameters(dormantTimeoutMinutes)),
                    TMailboxType::ReadAsFilled, AppData()->SystemPoolId);
                group.InlinePileProxy = true;
                return CreateInlinePileBridgeProxyActor(info, innerProxyId);
            } else if (info->IsBridged()) {
                return CreateBridgeProxyActor(info);
            } else {
                // create proxy with configuration
                return CreateBlobStorageGroupProxyConfigured(TIntrusivePtr<TBlobStorageGroupInfo>(info),
                    group.NodeLayoutInfo, false, DsProxyNodeMon, getCounters(info), makeParameters(dormantTimeoutMinutes));
            }
        };

        if (info->BlobDepotId.value_or(0)) { // zero is reported when BlobDepot has failed to be created
            TActorId proxyActorId;

            switch (info->DecommitStatus) {
                case NKikimrBlobStorage::TGroupDecommitStatus::NONE:
                case NKikimrBlobStorage::TGroupDecommitStatus::PENDING:
                    Y_ABORT("unexpected DecommitStatus for dynamic group with bound BlobDepotId");

                case NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS:
                case NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING:
                    // create proxy that will be used by blob depot agent to fetch underlying data; for bridged group
                    // it is the bridge proxy, as the data resides in the piles
                    proxyActorId = as->Register(createPhysicalProxy(TControlWrapper(0, 0, 1'000'000)),
                        TMailboxType::ReadAsFilled, AppData()->SystemPoolId);
                    if (privateOnly) {
                        return proxyActorId;
                    }
                    [[fallthrough]];
                case NKikimrBlobStorage::TGroupDecommitStatus::DONE:
                    proxy.reset(NBlobDepot::CreateBlobDepotAgent(groupId, info, proxyActorId));
                    group.AgentTabletId = info->BlobDepotId;
                    group.AgentHasProxy = !!proxyActorId;
                    break;

                case NKikimrBlobStorage::TGroupDecommitStatus_E_TGroupDecommitStatus_E_INT_MIN_SENTINEL_DO_NOT_USE_:
                case NKikimrBlobStorage::TGroupDecommitStatus_E_TGroupDecommitStatus_E_INT_MAX_SENTINEL_DO_NOT_USE_:
                    Y_UNREACHABLE();
            }
        } else {
            proxy.reset(createPhysicalProxy(DormantTimeoutMinutes));
        }
    } else {
        // create proxy without configuration
        proxy.reset(CreateBlobStorageGroupProxyUnconfigured(groupId, DsProxyNodeMon,
            makeParameters(DormantTimeoutMinutes)));

        Y_DEBUG_ABORT_UNLESS(!EjectedGroups.contains(groupId));
    }

    Y_ABORT_UNLESS(!privateOnly);
    // subscribe for group information changes through distconf cache
    Send(SelfId(), NActors::NewEvent<TEvNodeWardenQueryCache>(Sprintf("G%08" PRIx32, groupId), true));

    auto id = as->Register(proxy.release(), TMailboxType::ReadAsFilled, AppData()->SystemPoolId);

    // determine if we want to inject BS errors
    if (Cfg->BlobStorageConfig->GetServiceSet().HasFailureInjectionConfig()) {
        auto const& fiConfig = Cfg->BlobStorageConfig->GetServiceSet().GetFailureInjectionConfig();
        if (fiConfig.GetFailureProbability() > 0) {
            const auto gid = TGroupId::FromValue(groupId);
            if (IsDynamicGroup(gid) || fiConfig.GetIncludeStaticGroups()) {
                id = as->Register(
                    CreateBlobStorageGroupFailureInjectingActor(id, gid, fiConfig),
                    TMailboxType::ReadAsFilled, AppData()->SystemPoolId);
            }
        }
    }

    group.ProxyId = id;
    as->RegisterLocalService(MakeBlobStorageProxyID(groupId), id);
    return id;
}

void TNodeWarden::StartVirtualGroupAgent(ui32 groupId) {
    YDB_LOG_DEBUG("StartVirtualGroupProxy",
        {"marker", "NW40"},
        {"groupId", groupId});

    TActorSystem *as = TActivationContext::ActorSystem();
    TGroupRecord& group = Groups[groupId];
    auto info = NeedGroupInfo(groupId);
    group.ProxyId = as->Register(NBlobDepot::CreateBlobDepotAgent(groupId, std::move(info), {}),
        TMailboxType::ReadAsFilled, AppData()->SystemPoolId);
    group.AgentTabletId = group.Info ? group.Info->BlobDepotId.value_or(0) : 0;
    as->RegisterLocalService(MakeBlobStorageProxyID(groupId), group.ProxyId);
}

void TNodeWarden::HandleForwarded(TAutoPtr<::NActors::IEventHandle> &ev) {
    const TGroupID groupId(GroupIDFromBlobStorageProxyID(ev->GetForwardOnNondeliveryRecipient()));
    const ui32 id = groupId.GetRaw();

    const bool noGroup = EjectedGroups.count(id);
    YDB_LOG_DEBUG("HandleForwarded",
        {"marker", "NW46"},
        {"groupId", id},
        {"enableProxyMock", EnableProxyMock},
        {"noGroup", noGroup});

    if (id == Max<ui32>()) {
        // invalid group; proxy for this group is created at start
    } else if (noGroup) {
        const TActorId errorProxy = StartEjectedProxy(id);
        TActivationContext::Forward(ev, errorProxy);
        TActivationContext::Send(IEventHandle::New(TEvents::TSystem::Poison, 0, errorProxy, {}, nullptr, 0));
        return;
    } else if (groupId.ConfigurationType() == EGroupConfigurationType::Static && !Groups.count(id)) {
        const auto [it, inserted] = GroupPendingQueue.try_emplace(id);
        auto& queue = it->second;
        TMonotonic expiration = TActivationContext::Monotonic() + TDuration::Seconds(5);
        if (queue.empty()) {
            TimeoutToQueue.emplace(expiration, &*it);
        }
        queue.emplace_back(expiration, std::unique_ptr<IEventHandle>(ev.Release()));
        return;
    } else if (TGroupRecord& group = Groups[id]; !group.ProxyId) {
        if (TGroupID(id).ConfigurationType() == EGroupConfigurationType::Virtual) {
            StartVirtualGroupAgent(id);
        } else {
            StartLocalProxy(id);
        }
    }
    TActivationContext::Forward(ev, ev->GetForwardOnNondeliveryRecipient());
}

void TNodeWarden::HandleGroupPendingQueueTick() {
    const TMonotonic now = TActivationContext::Monotonic();

    std::set<std::tuple<TMonotonic, TGroupPendingQueue::value_type*>>::iterator it;
    for (it = TimeoutToQueue.begin(); it != TimeoutToQueue.end(); ++it) {
        const auto& [timestamp, ptr] = *it;
        if (now < timestamp) {
            break;
        }

        auto& [groupId, queue] = *ptr;
        Y_ABORT_UNLESS(!queue.empty());

        const TActorId errorProxy = StartEjectedProxy(groupId);
        for (;;) {
            auto& [timestamp, ev] = queue.front();
            if (now < timestamp) {
                TimeoutToQueue.emplace(timestamp, ptr);
                break;
            } else {
                TActivationContext::Send(IEventHandle::Forward(std::move(ev), errorProxy));
                queue.pop_front();
                if (queue.empty()) {
                    GroupPendingQueue.erase(groupId);
                    break;
                }
            }
        }
        TActivationContext::Send(IEventHandle::New(TEvents::TSystem::Poison, 0, errorProxy, {}, nullptr, 0));
    }
    TimeoutToQueue.erase(TimeoutToQueue.begin(), it);

    TActivationContext::Schedule(TDuration::Seconds(1), IEventHandle::New(TEvPrivate::EvGroupPendingQueueTick, 0,
        SelfId(), {}, nullptr, 0));
}

void TNodeWarden::Handle(NNodeWhiteboard::TEvWhiteboard::TEvBSGroupStateUpdate::TPtr ev) {
    const auto& record = ev->Get()->Record;
    const ui32 groupId = record.GetGroupID();
    if (const auto it = Groups.find(groupId); it != Groups.end() && it->second.ProxyId) {
        TActivationContext::Send(ev->Forward(WhiteboardId));
    }
}

void TNodeWarden::Handle(TEvNodeWardenQueryCacheResult::TPtr ev) {
    auto& msg = *ev->Get();
    ui32 groupId;
    if (msg.Key.StartsWith("G") && TryIntFromString<16>(msg.Key.substr(1), groupId) && msg.GenerationValue) {
        auto& [generation, value] = *msg.GenerationValue;
        NKikimrBlobStorage::TGroupInfo groupInfo;
        const bool success = groupInfo.ParseFromString(value);
        Y_DEBUG_ABORT_UNLESS(success);
        if (success) {
            Y_DEBUG_ABORT_UNLESS(groupInfo.GetGroupGeneration() == generation);
            if (ApplyGroupInfo(groupId, generation, &groupInfo, false, false)) {
                UpdateSyncerCounters();
            }
        } else {
            Y_DEBUG_ABORT("failed to parse group configuration");
        }
    }
}

void TNodeWarden::Handle(TEvInterpilePut::TPtr ev) {
    auto common = std::make_shared<TInterpileRequest::TCommonPart>(*ev);
    auto& msg = *ev->Get();
    const auto groupId = TGroupId::FromProto(&msg.Record, &NKikimrBlobStorage::TEvInterpilePut::GetGroupId);
    const ui32 groupGeneration = msg.Record.GetGroupGeneration();
    for (size_t index = 0; index < msg.Record.ItemsSize(); ++index) {
        const ui64 cookie = NextInterpileRequestCookie++;
        InterpileRequests.try_emplace(cookie, common, index);

        auto& item = msg.Record.GetItems(index);
        auto traceId = item.HasTraceId()
            ? NWilson::TTraceId(item.GetTraceId())
            : NWilson::TTraceId();
        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
            .BlobId = LogoBlobIDFromLogoBlobID(item.GetBlobId()),
            .Buffer = TRope(msg.GetPayload(index)),
            .Deadline = item.HasDeadline() ? TInstant::FromValue(item.GetDeadline()) : TInstant::Max(),
            .HandleClass = msg.Record.GetHandleClass(),
            .Tactic = static_cast<TEvBlobStorage::TEvPut::ETactic>(msg.Record.GetTactic()),
            .WriteSource = WriteSourceFromProto(item.GetWriteSourceOp()),
            .DataKind = item.GetDataKind(),
            .IssueKeepFlag = item.GetIssueKeepFlag(),
            .IgnoreBlock = item.GetIgnoreBlock(),
            .AlreadyEncrypted = item.GetAlreadyEncrypted(),
            .ReduceInterpileTraffic = false,
            .IsZeroEntry = item.GetIsZeroEntry(),
        });
        for (const auto& check : item.GetExtraBlockChecks()) {
            ev->ExtraBlockChecks.emplace_back(check.GetTabletId(), check.GetGeneration());
        }
        ev->ForceGroupGeneration = groupGeneration;
        SendToBSProxy(SelfId(), groupId, ev.release(), cookie, std::move(traceId));
        ++common->RepliesRemaining;
    }
}

void TNodeWarden::Handle(TEvBlobStorage::TEvPutResult::TPtr ev) {
    auto it = InterpileRequests.find(ev->Cookie);
    Y_ABORT_UNLESS(it != InterpileRequests.end());
    auto& common = *it->second.CommonPart;
    auto *item = common.Result.MutableItems(it->second.Index);
    auto& msg = *ev->Get();
    item->SetStatus(msg.Status);
    if (msg.ErrorReason) {
        item->SetErrorReason(msg.ErrorReason);
    }
    if (msg.RacingGeneration) {
        item->SetRacingGeneration(msg.RacingGeneration);
    }
    if (msg.WrittenBeyondBarrier) {
        item->SetWrittenBeyondBarrier(true);
    }
    if (msg.StatusFlags.Raw) {
        item->SetStatusFlags(msg.StatusFlags.Raw);
    }
    if (msg.ApproximateFreeSpaceShare) {
        item->SetApproximateFreeSpaceShare(msg.ApproximateFreeSpaceShare);
    }
    if (!--common.RepliesRemaining) {
        auto ev = std::make_unique<TEvInterpilePutResult>();
        common.Result.Swap(&ev->Record);
        auto h = IEventHandle::MakeUnique(common.Sender, SelfId(), ev.release(), 0, common.Cookie);
        if (common.InterconnectSessionId) {
            h->Rewrite(TEvInterconnect::EvForward, common.InterconnectSessionId);
        }
        TActivationContext::Send(std::move(h));
    }
    InterpileRequests.erase(it);
}

namespace {

    class TInterpileAssimilateActor : public TActorBootstrapped<TInterpileAssimilateActor> {
        const TEvInterpileAssimilate::TPtr Ev;

    public:
        TInterpileAssimilateActor(TEvInterpileAssimilate::TPtr ev)
            : Ev(ev)
        {}

        void Bootstrap() {
            const auto& msg = *Ev->Get();
            SendToBSProxy(SelfId(), TGroupId::FromProto(&msg.Record, &NKikimrBlobStorage::TEvInterpileAssimilate::GetGroupId),
                msg.MakeRequest().release());
            Become(&TThis::StateFunc);
        }

        void Handle(TEvBlobStorage::TEvAssimilateResult::TPtr ev) {
            auto h = IEventHandle::MakeUnique(Ev->Sender, SelfId(),
                NActors::NewEvent<TEvInterpileAssimilateResult>(*ev->Get(), Ev->Get()->Record.GetReverse()),
                IEventHandle::MakeFlags(TInterconnectChannels::IC_BLOBSTORAGE_ASYNC_DATA, 0), Ev->Cookie);
            if (Ev->InterconnectSession) {
                h->Rewrite(TEvInterconnect::EvForward, Ev->InterconnectSession);
            }
            TActivationContext::Send(std::move(h));
            PassAway();
        }

        STRICT_STFUNC(StateFunc,
            hFunc(TEvBlobStorage::TEvAssimilateResult, Handle)
        )
    };

} // anonymous

void TNodeWarden::Handle(TEvInterpileAssimilate::TPtr ev) {
    Register(new TInterpileAssimilateActor(ev));
}

#undef ADD_CONTROLS_FOR_DEVICE_TYPES
