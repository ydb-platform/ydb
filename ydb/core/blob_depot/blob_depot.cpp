#include "blob_depot.h"
#include "blob_depot_tablet.h"
#include "config.h"
#include "blocks.h"
#include "garbage_collection.h"
#include "data.h"
#include "s3.h"
#include "data_uncertain.h"
#include "space_monitor.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT

namespace NKikimr::NBlobDepot {

    TBlobDepot::TBlobDepot(TActorId tablet, TTabletStorageInfo *info)
        : TTabletActor(&TThis::StateInit)
        , TTabletExecutedFlat(info, tablet, new NMiniKQL::TMiniKQLFactory)
        , TabletCountersPtr(new TProtobufTabletCounters<
                NKikimrBlobDepot::ESimpleCounters_descriptor,
                NKikimrBlobDepot::ECumulativeCounters_descriptor,
                NKikimrBlobDepot::EPercentileCounters_descriptor,
                NKikimrBlobDepot::ETxTypes_descriptor
            >())
        , TabletCounters(TabletCountersPtr.Get())
        , BlocksManager(new TBlocksManager(this))
        , BarrierServer(new TBarrierServer(this))
        , Data(new TData(this))
        , S3Manager(new TS3Manager(this))
        , SpaceMonitor(new TSpaceMonitor(this))
        , JsonHandler(std::bind(&TBlobDepot::RenderJson, this, std::placeholders::_1), TEvPrivate::EvJsonTimer, TEvPrivate::EvJsonUpdate)
    {}

    TBlobDepot::~TBlobDepot()
    {}

    bool TBlobDepot::ReadyForAgentQueries() const {
        return Configured && (!Config.GetIsDecommittingGroup() || DecommitState >= EDecommitState::BlocksFinished) &&
            (!Config.HasS3BackendSettings() || S3Manager->GetWrapperId());
    }

    void TBlobDepot::HandleFromAgent(STATEFN_SIG) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobDepot::TEvRegisterAgent, Handle);
            hFunc(TEvBlobDepot::TEvAllocateIds, Handle);
            hFunc(TEvBlobDepot::TEvCommitBlobSeq, Handle);
            hFunc(TEvBlobDepot::TEvDiscardSpoiledBlobSeq, Handle);
            hFunc(TEvBlobDepot::TEvResolve, Data->Handle);
            hFunc(TEvBlobDepot::TEvBridgeScan, Handle);
            hFunc(TEvBlobDepot::TEvBlock, BlocksManager->Handle);
            hFunc(TEvBlobDepot::TEvQueryBlocks, BlocksManager->Handle);
            hFunc(TEvBlobDepot::TEvCollectGarbage, BarrierServer->Handle);
            hFunc(TEvBlobDepot::TEvPushNotifyResult, Handle);
            hFunc(TEvBlobDepot::TEvPrepareWriteS3, Handle);
            hFunc(TEvBlobDepot::TEvHotWriteCredit, Handle);

            default:
                Y_ABORT();
        }
    }

    STFUNC(TBlobDepot::StateWork) {
        try {
            auto handleDelivery = [this](auto& ev) {
                const auto it = PipeServers.find(ev->Recipient);
                if (it == PipeServers.end()) {
                    YDB_LOG_DEBUG("HandleDelivery dropped",
                        {"marker", "BDT29"},
                        {"id", GetLogId()},
                        {"requestId", ev->Cookie},
                        {"sender", ev->Sender},
                        {"pipeServerId", ev->Recipient},
                        {"type", ev->Type});
                    return;
                }
                auto& info = it->second;

                Y_ABORT_UNLESS(info.InFlightDeliveries);
                --info.InFlightDeliveries;

                // return original event type
                ev->Rewrite(ev->Type, ev->GetRecipientRewrite());

                // ensure correct ordering of incoming messages
                Y_VERIFY_S(ev->Cookie == info.NextExpectedMsgId, "message reordering detected Cookie# " << ev->Cookie
                    << " NextExpectedMsgId# " << info.NextExpectedMsgId << " Type# " << Sprintf("%08" PRIx32,
                    ev->GetTypeRewrite()) << " Id# " << GetLogId());
                ++info.NextExpectedMsgId;

                // A newer pipe may have registered while this request was queued. Use the sender's node when the
                // initial registration has not yet recorded NodeId, and compare connection order rather than
                // registration delivery order. The last accepted sequence survives disconnect, so an old pipe
                // cannot become current again even after its replacement has disconnected.
                const ui32 nodeId = info.NodeId.value_or(ev->Sender.NodeId());
                const auto agentIt = Agents.find(nodeId);
                if (agentIt != Agents.end() && info.ConnectionSequence < agentIt->second.LastConnectionSequence) {
                    YDB_LOG_DEBUG("HandleDelivery dropped for superseded connection",
                        {"marker", "BDT94"},
                        {"id", GetLogId()},
                        {"requestId", ev->Cookie},
                        {"sender", ev->Sender},
                        {"pipeServerId", ev->Recipient},
                        {"type", ev->Type});
                    return;
                }

                HandleFromAgent(ev);
            };

            auto handleFromAgentPipe = [this](auto& ev) {
                const auto it = PipeServers.find(ev->Recipient);
                if (it == PipeServers.end()) {
                    YDB_LOG_DEBUG("HandleFromAgentPipe dropped",
                        {"marker", "BDT23"},
                        {"id", GetLogId()},
                        {"requestId", ev->Cookie},
                        {"sender", ev->Sender},
                        {"pipeServerId", ev->Recipient},
                        {"type", ev->Type});
                    return; // this may be a race with TEvServerDisconnected and postpone queue; it's okay to have this
                }
                auto& info = it->second;

                YDB_LOG_DEBUG("HandleFromAgentPipe",
                    {"marker", "BDT69"},
                    {"id", GetLogId()},
                    {"requestId", ev->Cookie},
                    {"sender", ev->Sender},
                    {"pipeServerId", ev->Recipient},
                    {"nextExpectedMsgId", info.NextExpectedMsgId},
                    {"PostponeQ.size", info.PostponeQ.size()},
                    {"inFlightDeliveries", info.InFlightDeliveries},
                    {"readyForAgentQueries", ReadyForAgentQueries()},
                    {"type", ev->Type});

                Y_ABORT_UNLESS(ev->Type == ev->GetTypeRewrite());
                ev->Rewrite(TEvPrivate::EvDeliver, ev->GetRecipientRewrite());

                if (!ReadyForAgentQueries()) { // we can't handle agent queries now -- enqueue this message
                    info.PostponeQ.emplace_back(ev.Release());
                } else if (!info.PostponeQ.empty()) {
                    Y_ABORT("PostponeQ can't be nonempty while agent is running");
                } else if (info.InFlightDeliveries++) {
                    TActivationContext::Send(ev.Release());
                } else { // handle event as delivery one
                    StateWork(ev);
                }
            };

            switch (const ui32 type = ev->GetTypeRewrite()) {
                hFunc(TEvBlobDepot::TEvApplyConfig, Handle);

                fFunc(TEvBlobDepot::EvRegisterAgent, handleFromAgentPipe);
                fFunc(TEvBlobDepot::EvBridgeScan, handleFromAgentPipe);
                fFunc(TEvBlobDepot::EvAllocateIds, handleFromAgentPipe);
                fFunc(TEvBlobDepot::EvCommitBlobSeq, handleFromAgentPipe);
                fFunc(TEvBlobDepot::EvDiscardSpoiledBlobSeq, handleFromAgentPipe);
                fFunc(TEvBlobDepot::EvResolve, handleFromAgentPipe);
                fFunc(TEvBlobDepot::EvBlock, handleFromAgentPipe);
                fFunc(TEvBlobDepot::EvQueryBlocks, handleFromAgentPipe);
                fFunc(TEvBlobDepot::EvPushNotifyResult, handleFromAgentPipe);
                fFunc(TEvBlobDepot::EvCollectGarbage, handleFromAgentPipe);
                fFunc(TEvBlobDepot::EvPrepareWriteS3, handleFromAgentPipe);
                fFunc(TEvBlobDepot::EvHotWriteCredit, handleFromAgentPipe);

                fFunc(TEvPrivate::EvDeliver, handleDelivery);

                hFunc(TEvBlobDepot::TEvPushMetrics, Handle);

                hFunc(TEvBlobStorage::TEvCollectGarbageResult, Data->Handle);
                hFunc(TEvBlobStorage::TEvGetResult, Data->UncertaintyResolver->Handle);

                hFunc(TEvBlobStorage::TEvStatusResult, SpaceMonitor->Handle);
                cFunc(TEvPrivate::EvKickSpaceMonitor, KickSpaceMonitor);

                hFunc(TEvTablet::TEvMoveData, Handle);
                fFunc(TEvPrivate::EvRecommissionLeasesExpired, OnRecommissionLeasesExpired);
                cFunc(TEvPrivate::EvMoveDataContinue, ContinueMoveData);
                hFunc(TEvMoveDataBlobCopied, Handle);

                hFunc(TEvTabletPipe::TEvServerConnected, Handle);
                hFunc(TEvTabletPipe::TEvServerDisconnected, Handle);
                cFunc(TEvPrivate::EvCheckExpiredAgents, HandleCheckExpiredAgents);
                cFunc(TEvPrivate::EvRunHotWriteAdmission, RunHotWriteAdmission);
                fFunc(TEvPrivate::EvWakeHotWriteAdmission, WakeHotWriteAdmission);

                cFunc(TEvPrivate::EvCommitCertainKeys, Data->HandleCommitCertainKeys);
                cFunc(TEvPrivate::EvDoGroupMetricsExchange, DoGroupMetricsExchange);
                hFunc(TEvBlobStorage::TEvControllerGroupMetricsExchange, Handle);
                cFunc(TEvPrivate::EvUpdateThroughputs, UpdateThroughputs);

                cFunc(TEvPrivate::EvJsonTimer, JsonHandler.HandleTimer);
                cFunc(TEvPrivate::EvJsonUpdate, JsonHandler.HandleUpdate);

                fFunc(TEvPrivate::EvUploadResult, S3Manager->Handle);
                fFunc(TEvPrivate::EvRunCooling, S3Manager->Handle);
                fFunc(TEvPrivate::EvCoolingTimer, S3Manager->Handle);
                fFunc(TEvPrivate::EvS3ProbeWakeup, S3Manager->Handle);
                fFunc(TEvPrivate::EvS3ProbeFinished, S3Manager->Handle);
                fFunc(TEvPrivate::EvDeleteResult, S3Manager->Handle);
                fFunc(TEvBlobStorage::EvNodeWardenBlobDepotS3RouterReady, S3Manager->Handle);
                fFunc(TEvPrivate::EvScanFound, S3Manager->Handle);
                fFunc(TEvPrivate::EvResumeS3Scan, S3Manager->Handle);
                fFunc(TEvPrivate::EvDeleteThrottleWakeup, S3Manager->Handle);
                fFunc(TEvPrivate::EvPutThrottleWakeup, S3Manager->Handle);

                default:
                    if (!HandleDefaultEvents(ev, SelfId())) {
                        Y_ABORT("unexpected event Type# 0x%08" PRIx32, type);
                    }
                    break;
            }
        } catch (...) {
            Y_FAIL_S("unexpected exception# " << CurrentExceptionMessage());
        }
    }

    void TBlobDepot::PassAway() {
        // An unlimited-deadline restore waiting for space can have no other event in flight.
        for (const auto& [key, waiter] : InternalHotWriteWaiters) {
            const TActorId actor = key.second;
            if (actor != SelfId() && actor != GroupAssimilatorId) {
                TActivationContext::Send(IEventHandle::Create(waiter.EventType, 0, actor, SelfId(), nullptr, 0));
            }
        }
        for (const TActorId& actorId : {GroupAssimilatorId, CopyBlobActorId, RecommissionerId}) {
            if (actorId) {
                TActivationContext::Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, actorId, SelfId(), nullptr, 0));
            }
        }

        // S3Manager owns the S3 router lifecycle via NodeWarden; releasing it happens
        // inside TerminateAllActors().
        S3Manager->TerminateAllActors();

        TActor::PassAway();
    }

    void TBlobDepot::InitDataCooling() {
        const auto& s3 = Config.GetS3BackendSettings();
        if (AppData()->FeatureFlags.GetEnableBlobDepotDataCooling() && s3.HasAsyncMode()) {
            if (const auto error = ValidateDataCooling(s3)) {
                YDB_LOG_WARN_COMP(BLOB_DEPOT, "Invalid stored data cooling settings",
                    {"id", GetLogId()}, {"error", *error});
            } else {
                const auto& async = s3.GetAsyncMode();
                ui64 hotTargetBytes = async.GetHotTargetBytes();
                if (async.HasThrottleStartBytes()) {
                    // Admission throttles at the threshold itself, so leave headroom below it.
                    const ui64 start = async.GetThrottleStartBytes();
                    hotTargetBytes = Min(hotTargetBytes, start ? start - 1 : 0);
                }
                CoolingIndex = std::make_unique<TCoolingIndex>(*Data, TabletID(), hotTargetBytes,
                    async.GetTargetObjectBytes(), async.GetRepackBelowLivePercent());
            }
        }
    }

    void TBlobDepot::InitChannelKinds() {
        YDB_LOG_DEBUG("InitChannelKinds",
            {"marker", "BDT07"},
            {"id", GetLogId()});

        TTabletStorageInfo *info = Info();
        const ui32 generation = Executor()->Generation();

        Y_ABORT_UNLESS(Channels.empty());

        ui32 channel = 0;
        for (const auto& profile : Config.GetChannelProfiles()) {
            for (ui32 i = 0, count = profile.GetCount(); i < count; ++i, ++channel) {
                const ui32 groupId = info->GroupFor(channel, generation);
                if (channel >= 2) {
                    const auto kind = profile.GetChannelKind();
                    auto& p = ChannelKinds[kind];
                    p.ChannelToIndex[channel] = p.ChannelGroups.size();
                    p.ChannelGroups.emplace_back(channel, groupId);
                    Channels.push_back({
                        ui8(channel),
                        groupId,
                        kind,
                        &p,
                        {},
                        TBlobSeqId{channel, generation, 1, 0}.ToSequentialNumber(),
                        {},
                        {},
                        {},
                    });
                    Groups[groupId].Channels[kind].push_back(channel);
                } else {
                    Channels.push_back({
                        ui8(channel),
                        groupId,
                        NKikimrBlobDepot::TChannelKind::System,
                        nullptr,
                        {},
                        0,
                        {},
                        {},
                        {},
                    });
                }
            }
        }
    }

    void TBlobDepot::InvalidateGroupForAllocation(ui32 groupId) {
        const auto groupIt = Groups.find(groupId);
        Y_ABORT_UNLESS(groupIt != Groups.end());
        const auto& group = groupIt->second;
        for (const auto& [kind, channels] : group.Channels) {
            const auto kindIt = ChannelKinds.find(kind);
            Y_ABORT_UNLESS(kindIt != ChannelKinds.end());
            auto& kindv = kindIt->second;
            kindv.GroupAccumWeights.clear(); // invalidate
        }
    }

    bool TBlobDepot::PickChannels(NKikimrBlobDepot::TChannelKind::E kind, std::vector<ui8>& channels) {
        const auto kindIt = ChannelKinds.find(kind);
        Y_ABORT_UNLESS(kindIt != ChannelKinds.end());
        auto& kindv = kindIt->second;

        if (kindv.GroupAccumWeights.empty()) {
            for (const bool stopOnLightYellow : {true, false}) {
                // recalculate group weights
                ui64 accum = 0;
                THashSet<ui32> seenGroups;
                for (const auto& [channel, groupId] : kindv.ChannelGroups) {
                    if (const auto& [_, inserted] = seenGroups.insert(groupId); inserted) {
                        if (const ui64 w = SpaceMonitor->GetGroupAllocationWeight(groupId, stopOnLightYellow)) {
                            accum += w;
                            kindv.GroupAccumWeights.emplace_back(groupId, accum);
                        }
                    }
                }
                if (!kindv.GroupAccumWeights.empty()) {
                    break;
                }
            }
            if (kindv.GroupAccumWeights.empty()) {
                TabletCounters->Cumulative()[NKikimrBlobDepot::COUNTER_PICK_CHANNELS_FAILURES] += 1;
                return false; // no allocation possible
            }
        }

        const auto [_, accum] = kindv.GroupAccumWeights.back();
        for (ui8& channel : channels) {
            const ui64 random = RandomNumber(accum);
            const auto comp = [](ui64 x, const auto& y) { return x < std::get<1>(y); };
            const auto it = std::upper_bound(kindv.GroupAccumWeights.begin(), kindv.GroupAccumWeights.end(), random, comp);
            Y_ABORT_UNLESS(it != kindv.GroupAccumWeights.end());
            const auto [groupId, _] = *it;

            const auto groupIt = Groups.find(groupId);
            Y_ABORT_UNLESS(groupIt != Groups.end());
            auto& group = groupIt->second;

            const auto channelsIt = group.Channels.find(kind);
            Y_ABORT_UNLESS(channelsIt != group.Channels.end());
            const auto& channels = channelsIt->second;

            const size_t channelIndex = RandomNumber(channels.size());
            channel = channels[channelIndex];
        }

        return true;
    }

    IActor *CreateBlobDepot(const TActorId& tablet, TTabletStorageInfo *info) {
        return new TBlobDepot(tablet, info);
    }

} // NKikimr::NBlobDepot
