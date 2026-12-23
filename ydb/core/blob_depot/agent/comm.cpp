#include "agent_impl.h"
#include "blob_mapping_cache.h"
#include "blocks.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT_AGENT

namespace NKikimr::NBlobDepot {

    void TBlobDepotAgent::Handle(TEvTabletPipe::TEvClientConnected::TPtr ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("TEvClientConnected",
            {"marker", "BDA03"},
            {"agentId", LogId},
            {"tabletId", msg.TabletId},
            {"status", msg.Status},
            {"clientId", msg.ClientId},
            {"serverId", msg.ServerId});
        Y_VERIFY_DEBUG_S(msg.Status == NKikimrProto::OK, "Status# " << NKikimrProto::EReplyStatus_Name(msg.Status));
        if (msg.Status != NKikimrProto::OK) {
            ConnectToBlobDepot();
        } else {
            PipeServerId = msg.ServerId;
            SwitchMode(EMode::Registering);
        }
    }

    void TBlobDepotAgent::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr ev) {
        auto& msg = *ev->Get();
        YDB_LOG_INFO("TEvClientDestroyed",
            {"marker", "BDA04"},
            {"agentId", LogId},
            {"clientId", msg.ClientId},
            {"serverId", msg.ServerId});
        PipeId = PipeServerId = {};
        OnDisconnect();
        ConnectToBlobDepot();
    }

    void TBlobDepotAgent::ConnectToBlobDepot() {
        Y_ABORT_UNLESS(!PipeId);
        PipeId = Register(NTabletPipe::CreateClient(SelfId(), TabletId, NTabletPipe::TClientRetryPolicy::WithRetries()));
        NextTabletRequestId = 1;
        const ui64 id = NextTabletRequestId++;
        YDB_LOG_DEBUG("ConnectToBlobDepot",
            {"marker", "BDA05"},
            {"agentId", LogId},
            {"pipeId", PipeId},
            {"requestId", id});
        auto registerEv = std::make_unique<TEvBlobDepot::TEvRegisterAgent>(VirtualGroupId, AgentInstanceId);
        registerEv->Record.SetSupportsIdRangeExpiry(true);
        NTabletPipe::SendData(SelfId(), PipeId, registerEv.release(), id);
        RegisterRequest(id, this, nullptr, {}, true);
        SwitchMode(EMode::ConnectPending);
    }

    void TBlobDepotAgent::Handle(TRequestContext::TPtr /*context*/, NKikimrBlobDepot::TEvRegisterAgentResult& msg) {
        YDB_LOG_DEBUG("TEvRegisterAgentResult",
            {"marker", "BDA06"},
            {"agentId", LogId},
            {"generation", msg.GetGeneration()},
            {"hasS3Backend", msg.HasS3BackendSettings()});
        if (!msg.HasS3BackendSettings()) {
            ReleaseS3Wrapper();
        }
        const bool generationChanged = BlobDepotGeneration != msg.GetGeneration();
        if (generationChanged) {
            // Expiry watermarks belong to one generation; the new tablet starts allocating from step 1 again.
            ExpiredSteps.clear();
        }
        if (generationChanged || (!Recommissioning && msg.GetRecommissioning())) {
            BlocksManager.RevokeLeases();
        }
        ManagedBridgeChild = msg.HasBridgeGroupGeneration();
        Recommissioning = msg.GetRecommissioning();
        RecommissionAdmission = msg.GetRecommissionAdmission();
        BlobDepotGeneration = msg.GetGeneration();
        HotWriteCreditEpoch = msg.GetHotWriteCreditEpoch();
        SupportsHotWriteCreditRefill = msg.GetSupportsHotWriteCreditRefill();
        DecommitGroupId = msg.HasDecommitGroupId() ? std::make_optional(msg.GetDecommitGroupId()) : std::nullopt;

        THashSet<NKikimrBlobDepot::TChannelKind::E> vanishedKinds;
        for (const auto& [kind, _] : ChannelKinds) {
            vanishedKinds.insert(kind);
        }

        ChannelToKind.clear();

        for (const auto& ch : msg.GetChannelKinds()) {
            const NKikimrBlobDepot::TChannelKind::E kind = ch.GetChannelKind();
            vanishedKinds.erase(kind);

            auto [it, inserted] = ChannelKinds.try_emplace(kind, kind);
            auto& v = it->second;

            v.ChannelToIndex.fill(0);
            v.ChannelGroups.clear();

            for (const auto& channelGroup : ch.GetChannelGroups()) {
                const ui8 channel = channelGroup.GetChannel();
                const ui32 groupId = channelGroup.GetGroupId();
                v.ChannelToIndex[channel] = v.ChannelGroups.size();
                v.ChannelGroups.emplace_back(channel, groupId);
                ChannelToKind[channel] = &v;
            }
        }

        for (const NKikimrBlobDepot::TChannelKind::E kind : vanishedKinds) {
            YDB_LOG_INFO("Kind vanished",
                {"marker", "BDA07"},
                {"agentId", LogId},
                {"kind", kind});
            ChannelKinds.erase(kind);
        }

        auto invalidateBlobSeqIds = [](TChannelKind& kind, ui8 channel, ui32 generation, ui32 step) {
            kind.Trim(channel, generation, step);

            auto& wif = kind.WritesInFlight;
            const TBlobSeqId min{channel, 0, 0, 0};
            const TBlobSeqId max{channel, generation, step, TBlobSeqId::MaxIndex};
            wif.erase(wif.lower_bound(min), wif.upper_bound(max));
        };

        for (const auto& [channel, kind] : ChannelToKind) {
            invalidateBlobSeqIds(*kind, channel, BlobDepotGeneration - 1, Max<ui32>());
        }

        // Blob sequence numbers the tablet reclaimed while we were away. Apply them here, before OnConnect() lets
        // queries run again: drop them from the free list and from WritesInFlight (they must never be reported back
        // as live), and remember the watermark so a put that is still writing one of those blobs fails instead of
        // committing a blob the tablet may already have collected.
        for (const auto& item : msg.GetInvalidatedSteps()) {
            Y_ABORT_UNLESS(item.GetGeneration() == BlobDepotGeneration);
            const ui8 channel = item.GetChannel();
            const ui32 step = item.GetInvalidatedStep();

            ui32& expired = ExpiredSteps[channel];
            expired = Max(expired, step);

            YDB_LOG_INFO("BlobSeqIds reclaimed by BlobDepot while disconnected",
                {"marker", "BDA66"},
                {"agentId", LogId},
                {"channel", int(channel)},
                {"invalidatedStep", step});

            if (const auto it = ChannelToKind.find(channel); it != ChannelToKind.end()) {
                invalidateBlobSeqIds(*it->second, channel, BlobDepotGeneration, step);
            }
        }

        for (auto& [_, kind] : ChannelKinds) {
            IssueAllocateIdsIfNeeded(kind);
        }

        SpaceColor = msg.GetSpaceColor();
        ApproximateFreeSpaceShare = msg.GetApproximateFreeSpaceShare();

        if (S3BackendSettings && (generationChanged || !msg.HasS3BackendSettings())) {
            // A disconnected agent may have missed removal and reassignment of the S3 namespace.
            BlobMappingCache.InvalidateS3Mappings();
        }
#ifndef KIKIMR_DISABLE_S3_OPS
        if (S3BackendSettings && !msg.HasS3BackendSettings()) {
            RetirePendingS3Reads();
        }
#endif
        S3BackendSettings = msg.HasS3BackendSettings()
            ? std::make_optional(msg.GetS3BackendSettings())
            : std::nullopt;

        IsConnected = true; // outstanding queries can now receive replies from this tablet pipe
        BlocksManager.OnConnect();
#ifndef KIKIMR_DISABLE_S3_OPS
        if (S3BackendSettings) {
            InitS3(msg.GetName());
            return;
        }
#endif

        OnConnect();
    }

    void TBlobDepotAgent::Handle(NStorage::TEvNodeWardenBlobDepotS3RouterReady::TPtr ev) {
        const auto& msg = *ev->Get();
        if (!IsWaitingForS3Router() || ev->Cookie != ConnectionInstance ||
                msg.TabletId != TabletId || msg.Generation != S3RouterGeneration) {
            return;
        }
        if (!msg.Router) {
            // The node already knows a newer tablet generation. Let the pipe reconnect to it.
            NTabletPipe::ShutdownClient(TActivationContext::AsActorContext(), PipeId);
            return;
        }
        S3WrapperId = msg.Router;
        OnConnect();
    }

    void TBlobDepotAgent::IssueAllocateIdsIfNeeded(TChannelKind& kind) {
        if (!kind.IdAllocInFlight && kind.GetNumAvailableItems() < 100 && IsConnected) {
            const ui64 id = NextTabletRequestId++;
            YDB_LOG_DEBUG("IssueAllocateIdsIfNeeded",
                {"marker", "BDA08"},
                {"agentId", LogId},
                {"channelKind", NKikimrBlobDepot::TChannelKind::E_Name(kind.Kind)},
                {"idAllocInFlight", kind.IdAllocInFlight},
                {"numAvailableItems", kind.GetNumAvailableItems()},
                {"requestId", id});
            NTabletPipe::SendData(SelfId(), PipeId, new TEvBlobDepot::TEvAllocateIds(kind.Kind, 100), id);
            RegisterRequest(id, this, std::make_shared<TAllocateIdsContext>(kind.Kind), {}, true);
            kind.IdAllocInFlight = true;
        }
    }

    void TBlobDepotAgent::Handle(TRequestContext::TPtr context, NKikimrBlobDepot::TEvAllocateIdsResult& msg) {
        auto& allocateIdsContext = context->Obtain<TAllocateIdsContext>();
        const auto it = ChannelKinds.find(allocateIdsContext.ChannelKind);
        Y_VERIFY_S(it != ChannelKinds.end(), "Kind# " << NKikimrBlobDepot::TChannelKind::E_Name(allocateIdsContext.ChannelKind)
            << " Msg# " << SingleLineProto(msg));
        auto& kind = it->second;

        Y_ABORT_UNLESS(kind.IdAllocInFlight);
        kind.IdAllocInFlight = false;

        Y_ABORT_UNLESS(msg.GetChannelKind() == allocateIdsContext.ChannelKind);
        Y_ABORT_UNLESS(msg.GetGeneration() == BlobDepotGeneration);

        if (msg.HasGivenIdRange()) {
            kind.IssueGivenIdRange(msg.GetGivenIdRange());
        } else {
            ++*AllocateIdFailures;
            kind.ProcessQueriesWaitingForId(false, "out of space");
        }

        YDB_LOG_DEBUG("TEvAllocateIdsResult",
            {"marker", "BDA09"},
            {"agentId", LogId},
            {"msg", msg},
            {"numAvailableItems", kind.GetNumAvailableItems()});
    }

    void TBlobDepotAgent::OnConnect() {
        SwitchMode(EMode::Connected);
#ifndef KIKIMR_DISABLE_S3_OPS
        if (S3WrapperId) {
            RunPendingS3ReadsIfPossible();
        }
#endif

        HandlePendingEvent();
    }

    bool TBlobDepotAgent::ReserveHotWriteCredit(TQuery *query, ui64 bytes, bool failOnSlowDown) {
        if (bytes <= HotWriteCreditAvailable) {
            RemoveHotWriteCreditWaiter(query);
            HotWriteCreditAvailable -= bytes;
            return true;
        }
        if (failOnSlowDown && (HotWriteCreditInFlight || !QueriesWaitingForHotWriteCredit.Empty())) {
            query->EndWithError(NKikimrProto::ERROR, "SlowDown");
            return false;
        }
        if (!query->HotWriteCreditNeeded) {
            query->LimitHotWriteCreditWait();
            query->HotWriteCreditNeeded = bytes;
            query->HotWriteCreditFailOnSlowDown = failOnSlowDown;
            QueriesWaitingForHotWriteCredit.PushBack(query);
        }
        ProcessHotWriteCreditQueue();
        return false;
    }

    bool TBlobDepotAgent::RemoveHotWriteCreditWaiter(TQuery *query) {
        if (!std::exchange(query->HotWriteCreditNeeded, 0)) {
            return false;
        }
        static_cast<TIntrusiveListItem<TQuery, TPendingHotWriteCredit>&>(*query).Unlink();
        return true;
    }

    void TBlobDepotAgent::ProcessHotWriteCreditQueue() {
        if (!IsConnected) {
            return;
        }
        while (!QueriesWaitingForHotWriteCredit.Empty()) {
            auto *query = QueriesWaitingForHotWriteCredit.Front();
            if (query->HotWriteCreditNeeded <= HotWriteCreditAvailable) {
                RemoveHotWriteCreditWaiter(query);
                query->OnHotWriteCredit();
            } else {
                if (!HotWriteCreditInFlight) {
                    auto ev = std::make_unique<TEvBlobDepot::TEvHotWriteCredit>();
                    ev->Record.SetEpoch(HotWriteCreditEpoch);
                    ev->Record.SetReturnBytes(std::exchange(HotWriteCreditAvailable, 0));
                    ev->Record.SetMinBytes(query->HotWriteCreditNeeded);
                    ev->Record.SetDeadlineUs(query->GetDeadline().MicroSeconds());
                    ev->Record.SetFailOnSlowDown(query->HotWriteCreditFailOnSlowDown);
                    HotWriteCreditInFlight = true;
                    Issue(std::move(ev), this, std::make_shared<THotWriteCreditContext>(query->GetQueryNumber()));
                }
                return;
            }
        }
        ScheduleReturnIdleHotWriteCredits();
    }

    void TBlobDepotAgent::Handle(TRequestContext::TPtr context, NKikimrBlobDepot::TEvHotWriteCreditResult& msg) {
        Y_ABORT_UNLESS(HotWriteCreditInFlight);
        HotWriteCreditInFlight = false;
        if (msg.GetStatus() == NKikimrProto::OK) {
            Y_ABORT_UNLESS(msg.GetEpoch() == HotWriteCreditEpoch);
            HotWriteCreditAvailable += msg.GetGrantedBytes();
        } else if (!QueriesWaitingForHotWriteCredit.Empty()) {
            auto *query = QueriesWaitingForHotWriteCredit.Front();
            if (query->GetQueryNumber() == context->Obtain<THotWriteCreditContext>().QueryId) {
                RemoveHotWriteCreditWaiter(query);
                const auto status = msg.GetStatus() == NKikimrProto::DEADLINE ? NKikimrProto::TIMEOUT : msg.GetStatus();
                query->EndWithError(status, msg.GetErrorReason());
            }
        }
        ProcessHotWriteCreditQueue();
    }

    void TBlobDepotAgent::ScheduleReturnIdleHotWriteCredits() {
        // Older tablets rate-limit recalls and rely on the agent returning idle credit.
        if (!SupportsHotWriteCreditRefill && HotWriteCreditAvailable && !std::exchange(HotWriteCreditReturnScheduled, true)) {
            TActivationContext::Schedule(TDuration::Seconds(1),
                new IEventHandle(TEvPrivate::EvReturnIdleHotWriteCredits, 0, SelfId(), {}, nullptr, 0));
        }
    }

    void TBlobDepotAgent::ReturnIdleHotWriteCredits() {
        HotWriteCreditReturnScheduled = false;
        if (!SupportsHotWriteCreditRefill) {
            ReturnHotWriteCredits();
        }
    }

    void TBlobDepotAgent::ReturnHotWriteCredits() {
        if (IsConnected && HotWriteCreditAvailable) {
            auto ev = std::make_unique<TEvBlobDepot::TEvHotWriteCredit>();
            ev->Record.SetEpoch(HotWriteCreditEpoch);
            ev->Record.SetReturnBytes(std::exchange(HotWriteCreditAvailable, 0));
            NTabletPipe::SendData(SelfId(), PipeId, ev.release(), NextTabletRequestId++);
        }
    }

    void TBlobDepotAgent::OnDisconnect() {
        ++ConnectionInstance;
        IsConnected = false;
        PendingRecommissionAck.reset();
        HotWriteCreditEpoch = 0;
        HotWriteCreditAvailable = 0;
        HotWriteCreditInFlight = false;

        while (!QueriesWaitingForHotWriteCredit.Empty()) {
            auto *query = QueriesWaitingForHotWriteCredit.Front();
            RemoveHotWriteCreditWaiter(query);
            query->EndWithError(NKikimrProto::ERROR, "BlobDepot tablet disconnected while waiting for hot write capacity");
        }

        while (!TabletRequestInFlight.empty()) {
            OnRequestComplete(TabletRequestInFlight.begin()->Id, TTabletDisconnected{}, TabletRequestInFlight);
        }

        for (auto& [_, kind] : ChannelKinds) {
            kind.IdAllocInFlight = false;
            // the allocation these queries wait for is lost along with the other tablet requests, which end with error
            kind.ProcessQueriesWaitingForId(false, "BlobDepot tablet disconnected while allocating BlobSeqId");
        }

        if (!IsRecommissioning()) {
            ClearPendingEventQueue("BlobDepot tablet disconnected");
        }

        SwitchMode(EMode::None);
    }

    void TBlobDepotAgent::TakeOverS3Preparation(ui64 requestId) {
        if (ExtractRequest(requestId, TabletRequestInFlight)) {
            // The tablet may have allocated a locator before the query timed out.
            RegisterRequest(requestId, this, nullptr, {}, true);
        }
    }

    void TBlobDepotAgent::ProcessResponse(ui64 /*id*/, TRequestContext::TPtr context, TResponse response) {
        std::visit([&](auto&& response) {
            using T = std::decay_t<decltype(response)>;
            if constexpr (std::is_same_v<T, TEvBlobDepot::TEvRegisterAgentResult*>
                    || std::is_same_v<T, TEvBlobDepot::TEvAllocateIdsResult*>
                    || std::is_same_v<T, TEvBlobDepot::TEvHotWriteCreditResult*>) {
                Handle(std::move(context), response->Record);
            } else if constexpr (std::is_same_v<T, TEvBlobDepot::TEvPrepareWriteS3Result*>) {
                auto discard = std::make_unique<TEvBlobDepot::TEvDiscardSpoiledBlobSeq>();
                for (const auto& item : response->Record.GetItems()) {
                    if (item.HasS3Locator()) {
                        discard->Record.AddS3Locators()->CopyFrom(item.GetS3Locator());
                    }
                }
                if (discard->Record.S3LocatorsSize()) {
                    discard->Record.SetS3PutMayArriveLate(false);
                    Issue(std::move(discard), nullptr, nullptr);
                }
            } else if constexpr (!std::is_same_v<T, TTabletDisconnected>) {
                Y_FAIL_S("unexpected response received Type# " << TypeName<T>());
            }
        }, response);
    }

    template<typename T, typename TEvent>
    ui64 TBlobDepotAgent::Issue(T msg, TRequestSender *sender, TRequestContext::TPtr context, NWilson::TTraceId traceId) {
        auto ev = std::make_unique<TEvent>();
        if constexpr (requires { msg.SetBridgeGroupGeneration(0); }) {
            if (auto *query = dynamic_cast<TQuery*>(sender)) {
                if (const auto generation = query->GetBridgeGroupGeneration()) {
                    msg.SetBridgeGroupGeneration(*generation);
                }
            }
        }
        msg.Swap(&ev->Record);
        return Issue(std::move(ev), sender, std::move(context), std::move(traceId));
    }

    template ui64 TBlobDepotAgent::Issue(NKikimrBlobDepot::TEvCollectGarbage msg, TRequestSender *sender, TRequestContext::TPtr context, NWilson::TTraceId traceId);
    template ui64 TBlobDepotAgent::Issue(NKikimrBlobDepot::TEvQueryBlocks msg, TRequestSender *sender, TRequestContext::TPtr context, NWilson::TTraceId traceId);
    template ui64 TBlobDepotAgent::Issue(NKikimrBlobDepot::TEvBridgeScan msg, TRequestSender *sender, TRequestContext::TPtr context, NWilson::TTraceId traceId);
    template ui64 TBlobDepotAgent::Issue(NKikimrBlobDepot::TEvBlock msg, TRequestSender *sender, TRequestContext::TPtr context, NWilson::TTraceId traceId);
    template ui64 TBlobDepotAgent::Issue(NKikimrBlobDepot::TEvResolve msg, TRequestSender *sender, TRequestContext::TPtr context, NWilson::TTraceId traceId);
    template ui64 TBlobDepotAgent::Issue(NKikimrBlobDepot::TEvCommitBlobSeq msg, TRequestSender *sender, TRequestContext::TPtr context, NWilson::TTraceId traceId);
    template ui64 TBlobDepotAgent::Issue(NKikimrBlobDepot::TEvDiscardSpoiledBlobSeq msg, TRequestSender *sender, TRequestContext::TPtr context, NWilson::TTraceId traceId);
    template ui64 TBlobDepotAgent::Issue(NKikimrBlobDepot::TEvPrepareWriteS3 msg, TRequestSender *sender, TRequestContext::TPtr context, NWilson::TTraceId traceId);

    ui64 TBlobDepotAgent::Issue(std::unique_ptr<IEventBase> ev, TRequestSender *sender, TRequestContext::TPtr context,
            NWilson::TTraceId traceId) {
        const ui64 id = NextTabletRequestId++;
        YDB_LOG_DEBUG("Issue",
            {"marker", "BDA10"},
            {"agentId", LogId},
            {"requestId", id},
            {"msg", ev->ToString()});
        NTabletPipe::SendData(SelfId(), PipeId, ev.release(), id, std::move(traceId));
        if (sender) {
            RegisterRequest(id, sender, std::move(context), {}, true);
        }
        return id;
    }

    void TBlobDepotAgent::Handle(TEvBlobDepot::TEvPushNotify::TPtr ev) {
        auto& msg = ev->Get()->Record;
        YDB_LOG_DEBUG("TEvPushNotify",
            {"marker", "BDA11"},
            {"agentId", LogId},
            {"msg", msg},
            {"id", ev->Cookie},
            {"sender", ev->Sender},
            {"pipeServerId", PipeServerId},
            {"match", ev->Sender == PipeServerId});
        if (ev->Sender != PipeServerId) {
            return; // race with previous connection
        }

        auto response = std::make_unique<TEvBlobDepot::TEvPushNotifyResult>();
        response->Record.SetId(ev->Cookie);

        if (msg.GetRevokeBlockLeases() && IsConnected) {
            Recommissioning = true;
            BlocksManager.RevokeLeases();
            response->Record.SetBlockLeasesRevoked(true);
        }
        BlocksManager.OnBlockedTablets(msg.GetBlockedTablets());

        for (const auto& item : msg.GetInvalidatedSteps()) {
            const ui8 channel = item.GetChannel();
            Y_ABORT_UNLESS(item.GetGeneration() == BlobDepotGeneration);
            const auto it = ChannelToKind.find(channel);
            Y_ABORT_UNLESS(it != ChannelToKind.end());
            TChannelKind& kind = *it->second;
            const ui32 numAvailableItemsBefore = kind.GetNumAvailableItems();
            kind.Trim(channel, item.GetGeneration(), item.GetInvalidatedStep());

            // report writes in flight that are trimmed
            const TBlobSeqId first{channel, item.GetGeneration(), 0, 0};
            const TBlobSeqId last{channel, item.GetGeneration(), item.GetInvalidatedStep(), Max<ui32>()};
            for (auto it = kind.WritesInFlight.lower_bound(first); it != kind.WritesInFlight.end() && *it <= last; ++it) {
                it->ToProto(response->Record.AddWritesInFlight());
            }

            YDB_LOG_DEBUG("TrimChannel",
                {"marker", "BDA12"},
                {"agentId", LogId},
                {"channel", int(channel)},
                {"numAvailableItemsBefore", numAvailableItemsBefore},
                {"numAvailableItemsAfter", kind.GetNumAvailableItems()});
        }

        if (msg.HasSpaceColor()) {
            SpaceColor = msg.GetSpaceColor();
        }
        if (msg.HasApproximateFreeSpaceShare()) {
            ApproximateFreeSpaceShare = msg.GetApproximateFreeSpaceShare();
        }

        // it is essential to send response through the pipe -- otherwise we can break order with, for example, commits:
        // this message can outrun previously sent commit and lead to data loss
        YDB_LOG_DEBUG("Sending TEvPushNotifyResult",
            {"marker", "BDA33"},
            {"agentId", LogId},
            {"requestId", NextTabletRequestId});
        if (msg.HasRecommissionAdmission()) {
            RecommissionAdmission = msg.GetRecommissionAdmission();
            if (PendingRecommissionAck) {
                NTabletPipe::SendData(SelfId(), PipeId, PendingRecommissionAck.release(), NextTabletRequestId++);
            }
            if (RecommissionAdmission != NKikimrBlobDepot::RECOMMISSION_OPEN && !ExecutingQueries.Empty()) {
                PendingRecommissionAck = std::move(response);
                return;
            }
        }
        NTabletPipe::SendData(SelfId(), PipeId, response.release(), NextTabletRequestId++);
        if (msg.HasRecommissionAdmission() && RecommissionAdmission == NKikimrBlobDepot::RECOMMISSION_OPEN &&
                Mode == EMode::Connected) {
            HandlePendingEvent();
        }
        if (msg.GetRecallHotWriteCredits()) {
            ReturnHotWriteCredits();
        }

        for (auto& [_, kind] : ChannelKinds) {
            IssueAllocateIdsIfNeeded(kind);
        }
    }

} // NKikimr::NBlobDepot
