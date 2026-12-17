#include "tablet_delivery.h"

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/base/hive.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/util/queue_inplace.h>
#include <library/cpp/random_provider/random_provider.h>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::PIPE_CLIENT


namespace NKikimr {

namespace NTabletPipe {

    namespace {
        class TPipeChunkWithPayloadOwner final : public IContiguousChunk {
        public:
            TPipeChunkWithPayloadOwner(TRcBuf buffer, TIntrusivePtr<TThrRefBase> payloadOwner)
                : PayloadOwner(std::move(payloadOwner))
                , Buffer(std::move(buffer))
            {}

            TContiguousSpan GetData() const override { return Buffer.GetContiguousSpan(); }
            TMutableContiguousSpan UnsafeGetDataMut() override { return {Buffer.UnsafeGetDataMut(), Buffer.GetSize()}; }
            bool IsPrivate() const override { return IContiguousChunk::IsPrivate() && Buffer.IsPrivate(); }
            size_t GetOccupiedMemorySize() const override { return Buffer.GetOccupiedMemorySize(); }
            TPtr Clone() override { return MakeIntrusive<TPipeChunkWithPayloadOwner>(TRcBuf::Copy(GetData()), PayloadOwner); }

        private:
            const TIntrusivePtr<TThrRefBase> PayloadOwner;
            TRcBuf Buffer;
        };

        TRope RetainPayloadOwner(const TRope& serialized, const TIntrusivePtr<TThrRefBase>& owner) {
            TRope retained;
            for (auto it = serialized.Begin(); it.Valid(); it.AdvanceToNextContiguousBlock()) {
                TRcBuf chunk(TRcBuf::Piece, it.ContiguousData(), it.ContiguousSize(), it.GetChunk());
                retained.Insert(retained.End(), TRope(MakeIntrusive<TPipeChunkWithPayloadOwner>(std::move(chunk), owner)));
            }
            return retained;
        }
    }

    bool TPushWithPayloadOwner::SerializeToArcadiaStream(NActors::TChunkSerializer* serializer) const {
        if (!dynamic_cast<NActors::TAllocChunkSerializer*>(serializer)) {
            return TEvPush::SerializeToArcadiaStream(serializer);
        }

        NActors::TAllocChunkSerializer buffer;
        if (!TEvPush::SerializeToArcadiaStream(&buffer)) {
            return false;
        }
        // Interconnect can destroy TEvPush immediately after preserializing it.
        const auto retained = RetainPayloadOwner(buffer.Release({})->GetRope(), PayloadOwner);
        return serializer->WriteRope(&retained);
    }

    std::optional<TRope> TPushWithPayloadOwner::SerializeToRope(IRcBufAllocator* allocator) const {
        if (auto serialized = TEvPush::SerializeToRope(allocator)) {
            return RetainPayloadOwner(*serialized, PayloadOwner);
        }
        return std::nullopt;
    }

    class TClient : public TActorBootstrapped<TClient> {
    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::TABLET_PIPE_CLIENT;
        }

        TClient(const TActorId& owner, ui64 tabletId, const TClientConfig& config)
            : Owner(owner)
            , TabletId(tabletId)
            , Config(config)
            , IsShutdown(false)
            , Leader(true)
        {
            Y_ABORT_UNLESS(tabletId != 0);
        }

        void Bootstrap(const TActorContext& ctx) {
            YDB_LOG_DEBUG_CTX(ctx, "Bootstrap",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});

            if (Config.ConnectToUserTablet ? Config.HintTabletActor : Config.HintTablet) {
                LastKnownLeaderTablet = Config.HintTabletActor;
                LastKnownLeader = Config.HintTablet;
                LastCacheEpoch = 0; // avoid unnecessary cache invalidation
                return Resolved(ctx);
            }

            Lookup(ctx);
        }

    private:
        void StateLookup(STFUNC_SIG) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvTabletPipe::TEvClientUpdateGeneration, Handle);
                FFunc(TEvTabletPipe::EvSend, HandleSendQueued);
                FFunc(TEvTabletPipe::EvMessage, HandleSendQueued);
                HFunc(TEvTabletPipe::TEvShutdown, HandleConnect);
                HFunc(TEvents::TEvPoisonPill, HandleConnect);
                HFunc(TEvTabletResolver::TEvForwardResult, HandleLookup);
                HFunc(TEvInterconnect::TEvNodeDisconnected, HandleRelaxed);
                HFunc(TEvTabletPipe::TEvConnectResult, HandleOutdated);
            }
        }

        void StateConnectNode(STFUNC_SIG) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvTabletPipe::TEvClientUpdateGeneration, Handle);
                FFunc(TEvTabletPipe::EvSend, HandleSendQueued);
                FFunc(TEvTabletPipe::EvMessage, HandleSendQueued);
                HFunc(TEvTabletPipe::TEvShutdown, HandleConnect);
                HFunc(TEvents::TEvPoisonPill, HandleConnect);
                HFunc(TEvInterconnect::TEvNodeConnected, HandleConnectNode);
                HFunc(TEvInterconnect::TEvNodeDisconnected, HandleConnect);
                HFunc(TEvTabletPipe::TEvConnectResult, HandleOutdated);
            }
        }

        void StateConnect(STFUNC_SIG) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvTabletPipe::TEvClientUpdateGeneration, Handle);
                FFunc(TEvTabletPipe::EvSend, HandleSendQueued);
                FFunc(TEvTabletPipe::EvMessage, HandleSendQueued);
                HFunc(TEvTabletPipe::TEvShutdown, HandleConnect);
                HFunc(TEvents::TEvPoisonPill, HandleConnect);
                HFunc(TEvents::TEvUndelivered, HandleConnect);
                HFunc(TEvTabletPipe::TEvPeerClosed, HandleConnect);
                HFunc(TEvTabletPipe::TEvConnectResult, HandleConnect);
                HFunc(TEvInterconnect::TEvNodeDisconnected, HandleConnect);
            }
        }

        void StateWait(STFUNC_SIG) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvTabletPipe::TEvClientUpdateGeneration, Handle);
                FFunc(TEvTabletPipe::EvSend, HandleSendQueued);
                FFunc(TEvTabletPipe::EvMessage, HandleSendQueued);
                HFunc(TEvTabletPipe::TEvShutdown, HandleConnect);
                HFunc(TEvents::TEvPoisonPill, HandleConnect);
                HFunc(TEvTabletPipe::TEvClientRetry, HandleWait);
                HFunc(TEvInterconnect::TEvNodeDisconnected, HandleRelaxed);
                HFunc(TEvTabletPipe::TEvConnectResult, HandleOutdated);
            }
        }

        void StateCheckDead(STFUNC_SIG) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvents::TEvPoisonPill, Handle);
                HFunc(TEvTabletPipe::TEvClientCheckDelay, Handle);
                HFunc(TEvTabletPipe::TEvClientConnected, Handle);
                HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
                HFunc(TEvHive::TEvResponseHiveInfo, Handle);
                HFunc(TEvInterconnect::TEvNodeDisconnected, HandleRelaxed);
                HFunc(TEvTabletPipe::TEvConnectResult, HandleOutdated);
                // ignore everything else
            }
        }

        void StateWork(STFUNC_SIG) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvTabletPipe::TEvClientUpdateGeneration, Handle);
                FFunc(TEvTabletPipe::EvSend, HandleSend);
                FFunc(TEvTabletPipe::EvMessage, HandleSend);
                HFunc(TEvTabletPipe::TEvShutdown, Handle);
                HFunc(TEvents::TEvPoisonPill, Handle);
                HFunc(TEvents::TEvUndelivered, Handle);
                HFunc(TEvTabletPipe::TEvPeerClosed, Handle);
                HFunc(TEvTabletPipe::TEvPeerShutdown, Handle);
                HFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
                HFunc(TEvTabletPipe::TEvConnectResult, HandleOutdated);
            }
        }

        bool IsLocalNode(const TActorContext&) const {
            auto leader = GetTabletLeader();
            return leader.NodeId() == 0 || SelfId().NodeId() == leader.NodeId();
        }

        TActorId GetTabletLeader() const {
            return Config.ConnectToUserTablet ? LastKnownLeaderTablet : LastKnownLeader;
        }

        void HandleSendQueued(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) {
            YDB_LOG_DEBUG_CTX(ctx, "Queue send",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            Y_ABORT_UNLESS(!IsShutdown);
            PayloadQueue.Push(std::move(ev));
        }

        void HandleSend(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) {
            YDB_LOG_DEBUG_CTX(ctx, "Send",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            Y_ABORT_UNLESS(!IsShutdown);
            Push(ctx, ev);
        }

        ui32 GenerateConnectFeatures() const {
            ui32 features = 0;
            // Note: we want to be notified on graceful shutdown for cache invalidation
            features |= NKikimrTabletPipe::FEATURE_GRACEFUL_SHUTDOWN;
            return features;
        }

        void HandleLookup(TEvTabletResolver::TEvForwardResult::TPtr& ev, const TActorContext &ctx) {
            Y_ABORT_UNLESS(ev->Get()->TabletID == TabletId);
            const auto hintedActor = std::exchange(PendingGenerationHintActor, TActorId{});

            if (ev->Get()->Status != NKikimrProto::OK) {
                YDB_LOG_DEBUG_CTX(ctx, "Forward result error, check reconnect",
                    {"tabletId", TabletId},
                    {"selfId", ctx.SelfID});
                return ReportTabletProblemAndRetry(ctx);
            }

            LastKnownLeaderTablet = ev->Get()->TabletActor;
            LastKnownLeader = ev->Get()->Tablet;
            LastCacheEpoch = ev->Get()->CacheEpoch;

            if (hintedActor && LastKnownLeaderTablet && LastKnownLeaderTablet != hintedActor) {
                // Discard one lookup that was already in flight when the owner
                // learned of another incarnation. Do not pin subsequent lookups:
                // an even newer generation may already have replaced that actor.
                return ReportTabletProblemAndRetry(ctx);
            }

            if (!GetTabletLeader()) {
                YDB_LOG_DEBUG_CTX(ctx, "Tablet actor unavailable, check reconnect",
                    {"tabletId", TabletId},
                    {"selfId", ctx.SelfID});
                return ReportTabletProblemAndRetry(ctx);
            }

            Resolved(ctx);
        }

        void Resolved(const TActorContext &ctx) {
            if (IsLocalNode(ctx)) {
                YDB_LOG_DEBUG_CTX(ctx, "Forward result local node, try to connect",
                    {"tabletId", TabletId},
                    {"selfId", ctx.SelfID});
                UnsubscribeNetworkSession(ctx);
                Connect(ctx);
            } else {
                const ui32 nodeId = GetTabletLeader().NodeId();
                YDB_LOG_DEBUG_CTX(ctx, "Forward result remote node",
                    {"tabletId", TabletId},
                    {"nodeId", nodeId},
                    {"selfId", ctx.SelfID});
                if (InterconnectNodeId == nodeId) {
                    // Already connected to correct remote node
                    Y_ABORT_UNLESS(InterconnectSessionId);
                    Connect(ctx);
                } else {
                    // Connect to a new remote node
                    ConnectNode(nodeId, ctx);
                }
            }
        }

        void ConnectNode(ui32 nodeId, const TActorContext &ctx) {
            UnsubscribeNetworkSession(ctx);

            TActorId proxy = TActivationContext::InterconnectProxy(nodeId);
            if (!proxy) {
                YDB_LOG_ERROR_CTX(ctx, "Remote node on broken proxy",
                    {"tabletId", TabletId},
                    {"nodeId", nodeId},
                    {"selfId", ctx.SelfID});
                NotifyNodeProblem(nodeId, ctx);
                return NotifyConnectFail(ctx);
            }

            InterconnectNodeId = nodeId;
            InterconnectProxyId = proxy;
            ctx.Send(proxy, new TEvInterconnect::TEvConnectNode(), 0, ++InterconnectCookie);
            Become(&TThis::StateConnectNode);
        }

        void HandleConnectNode(TEvInterconnect::TEvNodeConnected::TPtr& ev, const TActorContext &ctx) {
            if (ev->Cookie != InterconnectCookie) {
                YDB_LOG_DEBUG_CTX(ctx, "Ignored outdated TEvNodeConnected",
                    {"tabletId", TabletId},
                    {"selfId", ctx.SelfID});
                return;
            }

            YDB_LOG_DEBUG_CTX(ctx, "Remote node connected",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            Y_ABORT_UNLESS(!InterconnectSessionId);
            InterconnectSessionId = ev->Sender;
            Connect(ctx);
        }

        void HandleRelaxed(TEvInterconnect::TEvNodeDisconnected::TPtr& ev, const TActorContext &ctx) {
            if (ev->Cookie != InterconnectCookie) {
                YDB_LOG_DEBUG_CTX(ctx, "Ignored outdated TEvNodeDisconnected",
                    {"tabletId", TabletId},
                    {"selfId", ctx.SelfID});
                return;
            }

            YDB_LOG_DEBUG_CTX(ctx, "Remote node disconnected while connecting, check retry",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            if (InterconnectSessionId) {
                Y_ABORT_UNLESS(ev->Sender == InterconnectSessionId);
            }
            NotifyNodeProblem(ctx);
            ForgetNetworkSession();
        }

        void HandleConnect(TEvInterconnect::TEvNodeDisconnected::TPtr& ev, const TActorContext &ctx) {
            if (ev->Cookie != InterconnectCookie) {
                YDB_LOG_DEBUG_CTX(ctx, "Ignored outdated TEvNodeDisconnected",
                    {"tabletId", TabletId},
                    {"selfId", ctx.SelfID});
                return;
            }

            YDB_LOG_DEBUG_CTX(ctx, "Remote node disconnected while connecting, check retry",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            if (InterconnectSessionId) {
                Y_ABORT_UNLESS(ev->Sender == InterconnectSessionId);
            }
            NotifyNodeProblem(ctx);
            ForgetNetworkSession();
            if (LastCacheEpoch) {
                Retry(ctx);
            } else {
                ReportTabletProblemAndRetry(ctx);
            }
        }

        void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev, const TActorContext &ctx) {
            if (ev->Cookie != InterconnectCookie) {
                YDB_LOG_DEBUG_CTX(ctx, "Ignored outdated TEvNodeDisconnected",
                    {"tabletId", TabletId},
                    {"selfId", ctx.SelfID});
                return;
            }

            YDB_LOG_DEBUG_CTX(ctx, "Remote node disconnected while working, drop pipe",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            NotifyNodeProblem(ctx);
            ForgetNetworkSession();
            NotifyDisconnect(ctx);
        }

        void Connect(const TActorContext &ctx) {
            SendEvent(new IEventHandle(GetTabletLeader(), ctx.SelfID, new TEvTabletPipe::TEvConnect(TabletId, ctx.SelfID, GenerateConnectFeatures()),
                IEventHandle::FlagTrackDelivery, ++ConnectCookie), ctx);
            Become(&TThis::StateConnect);
        }

        void HandleConnect(TEvTabletPipe::TEvPeerClosed::TPtr& ev, const TActorContext &ctx) {
            if (ev->InterconnectSession != InterconnectSessionId) {
                // Ingnore TEvPeerClosed from an unexpected interconnect session
                YDB_LOG_DEBUG_CTX(ctx, "Ignore outdated peer closed",
                    {"tabletId", TabletId},
                    {"sender", ev->Sender},
                    {"selfId", ctx.SelfID});
                return;
            }

            YDB_LOG_DEBUG_CTX(ctx, "Peer closed while connecting, check reconnect",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            return ReportTabletProblemAndRetry(ctx);
        }

        void HandleConnect(TEvTabletPipe::TEvConnectResult::TPtr& ev, const TActorContext &ctx) {
            if (ev->InterconnectSession != InterconnectSessionId || ev->Cookie != 0 && ev->Cookie != ConnectCookie) {
                // Ignore TEvConnectResult from an unexpected interconnect session or retry attempt
                YDB_LOG_DEBUG_CTX(ctx, "Ignored outdated connection result",
                    {"tabletId", TabletId},
                    {"sender", ev->Sender},
                    {"selfId", ctx.SelfID});
                ctx.Send(ev->Sender, new TEvTabletPipe::TEvPeerClosed(TabletId, ctx.SelfID, ev->Sender));
                return;
            }

            auto &record = ev->Get()->Record;
            Y_ABORT_UNLESS(record.GetTabletId() == TabletId);

            ServerId = ActorIdFromProto(record.GetServerId());
            Leader = record.GetLeader();
            Generation = record.GetGeneration();
            SupportsDataInPayload = record.GetSupportsDataInPayload();

            Y_ABORT_UNLESS(!ServerId || record.GetStatus() == NKikimrProto::OK);
            YDB_LOG_DEBUG_CTX(ctx, "Connected with status",
                {"tabletId", TabletId},
                {"status", record.GetStatus()},
                {"role", (Leader ? "Leader" : "Follower")},
                {"selfId", ctx.SelfID});

            if (!ServerId) {
                return ReportTabletProblemAndRetry(ctx);
            }

            const bool followerOnly = Config.FollowerId ? *Config.FollowerId != 0 : Config.ForceFollower;
            const bool promoted = Leader && followerOnly;
            if (Generation < MinGeneration || promoted) {
                // The resolved follower may have been promoted before we connected.
                ctx.Send(ServerId, new TEvTabletPipe::TEvPeerClosed(TabletId, SelfId(), ServerId));
                ServerId = {};
                if (promoted) {
                    const auto actor = LastKnownLeader ? LastKnownLeader : GetTabletLeader();
                    ctx.Send(MakeTabletResolverID(), new TEvTabletResolver::TEvTabletProblem(TabletId, actor,
                        TEvTabletResolver::TEvTabletProblem::EReason::FollowerPromoted));
                    return Retry(ctx);
                }
                return ReportTabletProblemAndRetry(ctx);
            }

            Become(&TThis::StateWork);

            TString versionInfo;
            if (!record.GetVersionInfo().empty()) {
                versionInfo = std::move(*record.MutableVersionInfo());
            }
            ctx.Send(Owner, new TEvTabletPipe::TEvClientConnected(TabletId, NKikimrProto::OK, ctx.SelfID, ServerId,
                                                                  Leader, false, Generation, std::move(versionInfo)));

            YDB_LOG_DEBUG_CTX(ctx, "Send queued",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            while (TAutoPtr<IEventHandle> x = PayloadQueue.PopDefault())
                Push(ctx, x);

            // Free buffer memory
            PayloadQueue.Clear();

            if (IsShutdown) {
                YDB_LOG_DEBUG_CTX(ctx, "Shutdown pipe due to pending shutdown request",
                    {"tabletId", TabletId},
                    {"selfId", ctx.SelfID});
                return NotifyDisconnect(ctx);
            }
        }

        void HandleOutdated(TEvTabletPipe::TEvConnectResult::TPtr& ev, const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX(ctx, "Ignored outdated connection result",
                {"tabletId", TabletId},
                {"sender", ev->Sender},
                {"selfId", ctx.SelfID});
            ctx.Send(ev->Sender, new TEvTabletPipe::TEvPeerClosed(TabletId, ctx.SelfID, ev->Sender));
        }

        void HandleConnect(TEvents::TEvUndelivered::TPtr& ev, const TActorContext &ctx) {
            const auto* msg = ev->Get();
            if (msg->SourceType != TEvTabletPipe::TEvConnect::EventType || ev->Cookie != ConnectCookie) {
                YDB_LOG_DEBUG_CTX(ctx, "Ignored unexpected TEvUndelivered for event with cookie",
                    {"tabletId", TabletId},
                    {"sourceType", msg->SourceType},
                    {"cookie", ev->Cookie},
                    {"selfId", ctx.SelfID});
                return;
            }

            YDB_LOG_DEBUG_CTX(ctx, "Connect request undelivered",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            if (!Config.ConnectToUserTablet && ev->Sender == LastKnownLeader && IsTabletActorGone(*ev, ctx.SelfID.NodeId())) {
                ctx.Send(MakeTabletResolverID(), new TEvTabletResolver::TEvTabletProblem(TabletId, LastKnownLeader,
                    TEvTabletResolver::TEvTabletProblem::EReason::ActorGone));
                return Retry(ctx);
            }
            if (NotifyUndeliveredNodeProblem(*ev, ctx)) {
                UnsubscribeNetworkSession(ctx);
                return Retry(ctx);
            }
            ReportTabletProblemAndRetry(ctx);
        }

        void Handle(TEvents::TEvUndelivered::TPtr& ev, const TActorContext& ctx) {
            const auto* msg = ev->Get();
            if (msg->SourceType == TEvTabletPipe::TEvConnect::EventType) {
                // We have connected already, ignore undelivered notifications from older attempts
                YDB_LOG_DEBUG_CTX(ctx, "Ignored unexpected TEvUndelivered for event with cookie",
                    {"tabletId", TabletId},
                    {"sourceType", msg->SourceType},
                    {"cookie", ev->Cookie},
                    {"selfId", ctx.SelfID});
                return;
            }

            if (!NotifyUndeliveredNodeProblem(*ev, ctx)) {
                NotifyTabletProblem(ctx);
            }

            YDB_LOG_DEBUG_CTX(ctx, "Pipe event not delivered, drop pipe",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            return NotifyDisconnect(ctx);
        }

        void Handle(TEvTabletPipe::TEvPeerClosed::TPtr& ev, const TActorContext& ctx) {
            if (ev->InterconnectSession != InterconnectSessionId) {
                // Ingnore TEvPeerClosed from an unexpected interconnect session
                YDB_LOG_DEBUG_CTX(ctx, "Ignore outdated peer closed",
                    {"tabletId", TabletId},
                    {"sender", ev->Sender},
                    {"selfId", ctx.SelfID});
                return;
            }

            // Server usually closes pipes because there's a problem or a restart
            NotifyTabletProblem(ctx);

            Y_ABORT_UNLESS(ev->Get()->Record.GetTabletId() == TabletId);
            YDB_LOG_DEBUG_CTX(ctx, "Peer closed",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            return NotifyDisconnect(ctx);
        }

        void Handle(TEvTabletPipe::TEvPeerShutdown::TPtr& ev, const TActorContext& ctx) {
            Y_ABORT_UNLESS(ev->Get()->Record.GetTabletId() == TabletId);

            // Server usually closes pipes because there's a problem or a restart
            NotifyTabletProblem(ctx);

            YDB_LOG_DEBUG_CTX(ctx, "Peer shutdown",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            if (Y_LIKELY(Config.ExpectShutdown)) {
                ctx.Send(Owner, new TEvTabletPipe::TEvClientShuttingDown(
                        TabletId, ctx.SelfID, ServerId, ev->Get()->GetMaxForwardedSeqNo()));
            }
        }

        void HandleConnect(TEvents::TEvPoisonPill::TPtr& ev, const TActorContext& ctx) {
            YDB_LOG_DEBUG_CTX(ctx, "Poison pill while connecting",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            Y_UNUSED(ev);
            if (ServerId)
                ctx.Send(ServerId, new TEvTabletPipe::TEvPeerClosed(TabletId, ctx.SelfID, ServerId));

            return NotifyConnectFail(ctx);
        }

        void Handle(TEvents::TEvPoisonPill::TPtr& ev, const TActorContext& ctx) {
            Y_UNUSED(ev);
            YDB_LOG_DEBUG_CTX(ctx, "Received poison pill",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            ctx.Send(ServerId, new TEvTabletPipe::TEvPeerClosed(TabletId, ctx.SelfID, ServerId));
            return NotifyDisconnect(ctx);
        }

        void Handle(TEvTabletPipe::TEvShutdown::TPtr& ev, const TActorContext& ctx) {
            Y_UNUSED(ev);
            YDB_LOG_DEBUG_CTX(ctx, "Received shutdown",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            ctx.Send(ServerId, new TEvTabletPipe::TEvPeerClosed(TabletId, SelfId(), ServerId));
            return NotifyDisconnect(ctx);
        }

        void HandleConnect(TEvTabletPipe::TEvShutdown::TPtr& ev, const TActorContext& ctx) {
            Y_UNUSED(ev);
            YDB_LOG_DEBUG_CTX(ctx, "Received pending shutdown",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            IsShutdown = true;
        }

        void HandleWait(TEvTabletPipe::TEvClientRetry::TPtr& ev, const TActorContext& ctx) {
            if (ev->Get()->Cookie != RetryCookie) {
                return;
            }
            YDB_LOG_DEBUG_CTX(ctx, "Client retry",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});

            LastKnownLeaderTablet = TActorId();
            LastKnownLeader = TActorId();

            Lookup(ctx);
        }

        void Handle(TEvTabletPipe::TEvClientUpdateGeneration::TPtr& ev, const TActorContext& ctx) {
            const ui64 generation = ev->Get()->Generation;
            if (ev->Sender != Owner || !ev->Get()->TabletActor || generation <= MinGeneration) {
                return;
            }
            MinGeneration = generation;
            PendingGenerationHintActor = {};
            RetryState = {};
            const auto state = CurrentStateFunc();
            if (state == &TThis::StateLookup) {
                PendingGenerationHintActor = ev->Get()->TabletActor;
            } else if (state == &TThis::StateWait) {
                // The scheduled timer remains in the queue. It must not wake
                // a later retry after this lookup has already failed again.
                ++RetryCookie;
                Lookup(ctx);
            } else if ((state == &TThis::StateConnect || state == &TThis::StateConnectNode)
                    && LastKnownLeaderTablet && LastKnownLeaderTablet != ev->Get()->TabletActor) {
                // Resolve the new incarnation without waiting for an old
                // handshake or interconnect connection to fail.
                UnsubscribeNetworkSession(ctx);
                ReportTabletProblemAndRetry(ctx);
            } else if (state == &TThis::StateWork && Generation < MinGeneration) {
                ctx.Send(ServerId, new TEvTabletPipe::TEvPeerClosed(TabletId, SelfId(), ServerId));
                NotifyTabletProblem(ctx);
                NotifyDisconnect(ctx);
            }
        }

        void RequestHiveInfo(ui64 hiveTabletId) {
            static TClientConfig clientConfig{
                .RetryPolicy = {
                    .RetryLimitCount = 3,
                    .MinRetryTime = TDuration::MilliSeconds(300),
                },
            };
            HiveClient = Register(CreateClient(SelfId(), hiveTabletId, clientConfig));
            NTabletPipe::SendData(SelfId(), HiveClient, new TEvHive::TEvRequestHiveInfo(TabletId, false));
        }

        // check aliveness section
        void Handle(TEvHive::TEvResponseHiveInfo::TPtr &ev, const TActorContext &ctx) {
            const auto &record = ev->Get()->Record;
            if (record.HasForwardRequest() && (++CurrentHiveForwards < MAX_HIVE_FORWARDS)) {
                YDB_LOG_INFO_CTX(ctx, "Hive request forwarded",
                    {"tabletId", TabletId},
                    {"hiveTabletId", record.GetForwardRequest().GetHiveTabletId()},
                    {"selfId", ctx.SelfID});
                CloseClient(ctx, HiveClient);
                RequestHiveInfo(record.GetForwardRequest().GetHiveTabletId());
                return;
            }
            bool definitelyDead = false;
            if (record.GetTablets().empty()) {
                definitelyDead = true; // the tablet wasn't found in Hive
            } else {
                const auto &info = record.GetTablets(0);
                Y_ABORT_UNLESS(info.GetTabletID() == TabletId);
                if (!info.HasState() || info.GetState() == 202/*THive::ETabletState::Deleting*/) {
                    definitelyDead = true;
                }
            }

            ctx.Send(Owner, new TEvTabletPipe::TEvClientConnected(TabletId, NKikimrProto::ERROR, SelfId(), TActorId(), Leader, definitelyDead, Generation));
            return Die(ctx);
        }

        void Handle(TEvTabletPipe::TEvClientCheckDelay::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            Y_UNUSED(ctx);

            if (HiveUidFromTabletID(TabletId) == 0)
            YDB_LOG_ERROR_CTX(ctx, "Checking aliveness of hand-made tablet will fail",
                    {"tabletId", TabletId},
                    {"selfId", ctx.SelfID});

            const ui64 hiveTabletId = AppData()->DomainsInfo->GetHive();
            RequestHiveInfo(hiveTabletId);
        }

        void Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev, const TActorContext &ctx) {
            if (HiveClient != ev->Sender)
                return;
            auto *msg = ev->Get();
            if (msg->Status != NKikimrProto::OK) {
                ctx.Send(Owner, new TEvTabletPipe::TEvClientConnected(TabletId, NKikimrProto::ERROR, SelfId(), TActorId(), Leader, false, Generation));
                return Die(ctx);
            }
        }

        void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr &ev, const TActorContext &ctx) {
            if (HiveClient != ev->Sender)
                return;
            ctx.Send(Owner, new TEvTabletPipe::TEvClientConnected(TabletId, NKikimrProto::ERROR, SelfId(), TActorId(), Leader, false, Generation));
            return Die(ctx);
        }

        void NotifyConnectFail(const TActorContext &ctx) {
            UnsubscribeNetworkSession(ctx);
            if (Config.CheckAliveness && !IsReservedTabletId(TabletId)) {
                YDB_LOG_DEBUG_CTX(ctx, "Connect failed, check aliveness",
                    {"tabletId", TabletId},
                    {"selfId", ctx.SelfID});

                if (!Config.RetryPolicy)
                    YDB_LOG_ERROR_CTX(ctx, "Checking aliveness without retry policy, possible performance hit",
                        {"tabletId", TabletId},
                        {"selfId", ctx.SelfID});

                Become(&TThis::StateCheckDead, RetryState.MakeCheckDelay(), new TEvTabletPipe::TEvClientCheckDelay());
            } else {
                YDB_LOG_DEBUG_CTX(ctx, "Connect failed",
                    {"tabletId", TabletId},
                    {"selfId", ctx.SelfID});
                ctx.Send(Owner, new TEvTabletPipe::TEvClientConnected(TabletId, NKikimrProto::ERROR, SelfId(), TActorId(), Leader, false, Generation));
                return Die(ctx);
            }
        }

        void NotifyDisconnect(const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX(ctx, "Notify reset",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            ctx.Send(Owner, new TEvTabletPipe::TEvClientDestroyed(TabletId, ctx.SelfID, ServerId));
            return Die(ctx);
        }

        bool NotifyUndeliveredNodeProblem(IEventHandle& ev, const TActorContext& ctx) {
            if (InterconnectNodeId && LastCacheEpoch && !IsTabletActorGone(ev, ctx.SelfID.NodeId())) {
                NotifyNodeProblem(ctx);
                return true;
            }
            return false;
        }

        void NotifyNodeProblem(const TActorContext &ctx) {
            NotifyNodeProblem(InterconnectNodeId, ctx);
        }

        void NotifyNodeProblem(ui32 nodeId, const TActorContext &ctx) {
            ctx.Send(MakeTabletResolverID(), new TEvTabletResolver::TEvNodeProblem(nodeId, LastCacheEpoch));
        }

        void ForgetNetworkSession() {
            InterconnectSessionId = { };
            InterconnectProxyId = { };
            InterconnectNodeId = 0;
            ++InterconnectCookie;
        }

        void UnsubscribeNetworkSession(const TActorContext& ctx) {
            if (InterconnectNodeId) {
                ctx.Send(InterconnectSessionId ? InterconnectSessionId : InterconnectProxyId, new TEvents::TEvUnsubscribe());
                ForgetNetworkSession();
            }
        }

        void Lookup(const TActorContext& ctx) {
            YDB_LOG_DEBUG_CTX(ctx, "Lookup",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});
            TEvTabletResolver::TEvForward::TResolveFlags resolveFlags;

            if (Config.FollowerId) {
                resolveFlags.SetFollowerId(*Config.FollowerId);
            } else {
                resolveFlags.SetAllowFollower(Config.AllowFollower);
                resolveFlags.SetForceFollower(Config.ForceFollower);
            }

            resolveFlags.SetPreferLocal(Config.PreferLocal);
            resolveFlags.SetForceLocal(Config.ForceLocal);

            ctx.Send(MakeTabletResolverID(), new TEvTabletResolver::TEvForward(TabletId, nullptr, resolveFlags));
            Become(&TThis::StateLookup);
        }

        void ReportTabletProblemAndRetry(const TActorContext& ctx) {
            if (!NotifyTabletProblem(ctx) && LastKnownLeader) {
                // Connecting to user tablet that is not running yet
                // Invalidate current resolve cache so we can resolve again
                ctx.Send(MakeTabletResolverID(), new TEvTabletResolver::TEvTabletProblem(TabletId, LastKnownLeader));
            }

            Retry(ctx);
        }

        void Retry(const TActorContext& ctx) {
            LastKnownLeaderTablet = TActorId();
            LastKnownLeader = TActorId();

            TDuration waitDuration;
            if (Config.RetryPolicy && RetryState.IsAllowedToRetry(waitDuration, Config.RetryPolicy)) {
                if (waitDuration == TDuration::Zero()) {
                    YDB_LOG_DEBUG_CTX(ctx, "Immediate retry",
                        {"tabletId", TabletId},
                        {"selfId", ctx.SelfID});
                    Lookup(ctx);
                } else {
                    YDB_LOG_DEBUG_CTX(ctx, "Schedule retry",
                        {"tabletId", TabletId},
                        {"selfId", ctx.SelfID});
                    ctx.Schedule(waitDuration, new TEvTabletPipe::TEvClientRetry(++RetryCookie));
                    Become(&TThis::StateWait);
                }
            } else {
                return NotifyConnectFail(ctx);
            }
        }

        bool NotifyTabletProblem(const TActorContext& ctx) {
            if (auto actor = GetTabletLeader()) {
                ctx.Send(MakeTabletResolverID(), new TEvTabletResolver::TEvTabletProblem(TabletId, actor));
                return true;
            } else {
                return false;
            }
        }

        struct TEventParts {
            ui32 Type;
            TActorId Sender;
            THolder<IEventBase> Event;
            TIntrusivePtr<TEventSerializedData> Buffer;
            ui64 SeqNo;

            explicit TEventParts(TAutoPtr<IEventHandle>& ev) {
                switch (ev->GetTypeRewrite()) {
                    case TEvTabletPipe::EvSend: {
                        Type = ev->Type;
                        Sender = ev->Sender;
                        if (ev->HasEvent()) {
                            if (ev->HasBuffer()) {
                                // Grab both the buffer and the event
                                Buffer = ev->GetChainBuffer();
                            }
                            Event.Reset(ev->ReleaseBase().Release());
                        } else {
                            Buffer = ev->ReleaseChainBuffer();
                        }
                        SeqNo = 0;
                        break;
                    }
                    case TEvTabletPipe::EvMessage: {
                        auto* msg = ev->Get<TEvTabletPipe::TEvMessage>();
                        Type = msg->Type;
                        Sender = msg->Sender;
                        Event = msg->ReleaseEvent();
                        Buffer = msg->ReleaseBuffer();
                        SeqNo = msg->GetSeqNo();
                        break;
                    }
                    default:
                        Y_UNREACHABLE();
                }
            }

            THolder<TEvTabletPipe::TEvPush> ToRemotePush(ui64 tabletId, ui64 cookie, bool supportsDataInPayload) {
                if (!Buffer) {
                    Y_ABORT_UNLESS(Event, "Sending an empty event without a buffer");
                    TAllocChunkSerializer serializer;
                    Event->SerializeToArcadiaStream(&serializer);
                    Buffer = serializer.Release(Event->CreateSerializationInfo(false));
                }

                THolder<TEvTabletPipe::TEvPush> msg;
                if (const auto* owner = dynamic_cast<const TEventPayloadOwner*>(Event.Get()); owner && owner->PayloadOwner) {
                    auto payloadOwner = owner->PayloadOwner;
                    // The reserved request protobuf can be discarded once its inner buffer exists.
                    Event.Destroy();
                    msg = MakeHolder<TPushWithPayloadOwner>(tabletId, Type, Sender, Buffer, cookie,
                        supportsDataInPayload, std::move(payloadOwner));
                    Buffer.Reset();
                } else {
                    msg = MakeHolder<TEvTabletPipe::TEvPush>(tabletId, Type, Sender, Buffer, cookie,
                        Buffer->GetSerializationInfo(), supportsDataInPayload);
                }

                if (SeqNo) {
                    msg->SetSeqNo(SeqNo);
                }

                return msg;
            }
        };

        void Push(const TActorContext& ctx, TAutoPtr<IEventHandle>& ev) {
            YDB_LOG_DEBUG_CTX(ctx, "Push event to server",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});

            if (!InterconnectSessionId) {
                switch (ev->GetTypeRewrite()) {
                    case TEvTabletPipe::EvMessage: {
                        // Send local self -> server message without conversions
                        THolder<TEvTabletPipe::TEvMessage> msg(ev->Release<TEvTabletPipe::TEvMessage>().Release());
                        ctx.Send(new IEventHandle(ServerId, SelfId(), msg.Release(),
                                IEventHandle::FlagTrackDelivery, ev->Cookie, nullptr, std::move(ev->TraceId)));
                        break;
                    }
                    case TEvTabletPipe::EvSend: {
                        // Repackage event in a self -> sender form with an original type
                        THolder<IEventHandle> directEv;
                        if (ev->HasEvent()) {
                            directEv = MakeHolder<IEventHandle>(ev->Sender, SelfId(), ev->ReleaseBase().Release(),
                                    IEventHandle::FlagTrackDelivery, ev->Cookie, nullptr, std::move(ev->TraceId));
                        } else {
                            directEv = MakeHolder<IEventHandle>(ev->Type, IEventHandle::FlagTrackDelivery,
                                    ev->Sender, SelfId(), ev->ReleaseChainBuffer(), ev->Cookie, nullptr,
                                    std::move(ev->TraceId));
                        }
                        // Rewrite into EvSend and send to the server
                        directEv->Rewrite(TEvTabletPipe::EvSend, ServerId);
                        ctx.Send(directEv.Release());
                        break;
                    }
                    default:
                        Y_UNREACHABLE();
                }
            } else {
                THolder<TEvTabletPipe::TEvPush> msg = TEventParts(ev).ToRemotePush(TabletId, ev->Cookie,
                    SupportsDataInPayload);

                // Send a remote self -> server message
                SendEvent(new IEventHandle(ServerId, SelfId(), msg.Release(), IEventHandle::FlagTrackDelivery, 0,
                    nullptr, std::move(ev->TraceId)), ctx);
            }
        }

        void SendEvent(IEventHandle* ev, const TActorContext& ctx) {
            YDB_LOG_DEBUG_CTX(ctx, "Send event",
                {"tabletId", TabletId},
                {"selfId", ctx.SelfID});

            if (InterconnectSessionId) {
                Y_ABORT_UNLESS(ev->Recipient.NodeId() == InterconnectNodeId,
                    "Sending event to %s via remote node %" PRIu32, ev->Recipient.ToString().c_str(), InterconnectNodeId);
                ev->Rewrite(TEvInterconnect::EvForward, InterconnectSessionId);
            } else {
                Y_ABORT_UNLESS(ev->Recipient.NodeId() == ctx.SelfID.NodeId(),
                    "Sending event to %s via local node %" PRIu32, ev->Recipient.ToString().c_str(), ctx.SelfID.NodeId());
            }

            ctx.Send(ev);
        }

        void Die(const TActorContext& ctx) override {
            if (HiveClient)
                CloseClient(ctx, HiveClient);
            UnsubscribeNetworkSession(ctx);
            IActor::Die(ctx);
        }

    private:
        const TActorId Owner;
        const ui64 TabletId;
        const TClientConfig Config;
        bool IsShutdown;
        TActorId LastKnownLeader;
        TActorId LastKnownLeaderTablet;
        ui64 LastCacheEpoch = 0;
        ui32 InterconnectNodeId = 0;
        ui64 InterconnectCookie = 0;
        ui64 ConnectCookie = 0;
        TActorId InterconnectProxyId;
        TActorId InterconnectSessionId;
        TActorId ServerId;
        TQueueInplace<TAutoPtr<IEventHandle>, 32> PayloadQueue;
        TClientRetryState RetryState;
        ui64 RetryCookie = 0;
        ui64 MinGeneration = 0;
        TActorId PendingGenerationHintActor;
        bool Leader;
        ui64 Generation = 0;
        TActorId HiveClient;
        ui32 CurrentHiveForwards = 0;
        static constexpr ui32 MAX_HIVE_FORWARDS = 10;
        bool SupportsDataInPayload = false;
    };

    IActor* CreateClient(const TActorId& owner, ui64 tabletId, const TClientConfig& config) {
        return new TClient(owner, tabletId, config);
    }

    void SendData(TActorId self, TActorId clientId, IEventBase *payload, ui64 cookie, NWilson::TTraceId traceId) {
        auto ev = new IEventHandle(clientId, self, payload, 0, cookie, nullptr, std::move(traceId));
        ev->Rewrite(TEvTabletPipe::EvSend, clientId);
        TActivationContext::Send(ev);
    }

    void SendData(TActorId self, TActorId clientId, THolder<IEventBase>&& payload, ui64 cookie, NWilson::TTraceId traceId) {
        SendData(self, clientId, payload.Release(), cookie, std::move(traceId));
    }

    void SendDataWithSeqNo(TActorId self, TActorId clientId, IEventBase *payload, ui64 seqNo, ui64 cookie, NWilson::TTraceId traceId) {
        auto event = MakeHolder<TEvTabletPipe::TEvMessage>(self, THolder<IEventBase>(payload));
        event->SetSeqNo(seqNo);
        auto ev = MakeHolder<IEventHandle>(clientId, self, event.Release(), 0, cookie, nullptr, std::move(traceId));
        TActivationContext::Send(ev.Release());
    }

    void SendData(TActorId self, TActorId clientId, ui32 eventType, TIntrusivePtr<TEventSerializedData> buffer, ui64 cookie, NWilson::TTraceId traceId) {
        auto ev = new IEventHandle(eventType, 0, clientId, self, buffer, cookie, nullptr, std::move(traceId));
        ev->Rewrite(TEvTabletPipe::EvSend, clientId);
        TActivationContext::Send(ev);
    }

    void SendData(const TActorContext& ctx, const TActorId& clientId, IEventBase* payload, ui64 cookie, NWilson::TTraceId traceId) {
        auto ev = new IEventHandle(clientId, ctx.SelfID, payload, 0, cookie, nullptr, std::move(traceId));
        ev->Rewrite(TEvTabletPipe::EvSend, clientId);
        ctx.Send(ev);
    }

    void SendData(const TActorContext& ctx, const TActorId& clientId, ui32 eventType, TIntrusivePtr<TEventSerializedData> buffer, ui64 cookie, NWilson::TTraceId traceId) {
        auto ev = new IEventHandle(eventType, 0, clientId, ctx.SelfID, buffer, cookie, nullptr, std::move(traceId));
        ev->Rewrite(TEvTabletPipe::EvSend, clientId);
        ctx.Send(ev);
    }

    void ShutdownClient(const TActorContext& ctx, const TActorId& clientId) {
        ctx.Send(clientId, new TEvTabletPipe::TEvShutdown);
    }

    void CloseClient(const TActorContext& ctx, const TActorId& clientId) {
        ctx.Send(clientId, new TEvents::TEvPoisonPill);
    }

    void CloseClient(TActorIdentity self, TActorId clientId) {
        self.Send(clientId, new TEvents::TEvPoisonPill());
    }

    void CloseAndForgetClient(TActorIdentity self, TActorId &clientId) {
        if (clientId) {
            CloseClient(self, clientId);
            clientId = TActorId();
        }
    }

    bool TClientRetryState::IsAllowedToRetry(TDuration& wait, const TClientRetryPolicy& policy) {
        if (RetryNumber == 0) {
           wait = policy.DoFirstRetryInstantly ? TDuration::Zero() : policy.MinRetryTime;
        } else {
            const ui64 baseRetryDuration = RetryDuration.GetValue() * policy.BackoffMultiplier;
            const ui64 croppedRetryDuration = Min(policy.MaxRetryTime.GetValue(), baseRetryDuration);
            const ui64 randomizedRetryDuration = croppedRetryDuration * AppData()->RandomProvider->Uniform(100, 115) / 100;
            wait = TDuration::FromValue(randomizedRetryDuration);
            wait = Max(policy.MinRetryTime, wait);
        }
        ++RetryNumber;
        RetryDuration = wait;
        return !policy.RetryLimitCount || RetryNumber <= policy.RetryLimitCount;
    }

    TDuration TClientRetryState::MakeCheckDelay() {
        const ui64 randomizedRetryDuration = RetryDuration.GetValue() * AppData()->RandomProvider->Uniform(100, 133) / 100;
        return TDuration::FromValue(randomizedRetryDuration);
    }
}

}
