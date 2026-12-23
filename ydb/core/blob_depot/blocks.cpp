#include "blocks.h"
#include "data.h"
#include "garbage_collection.h"
#include "schema.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT

namespace NKikimr::NBlobDepot {

    class TBlobDepot::TBlocksManager::TTxUpdateBlock : public NTabletFlatExecutor::TTransactionBase<TBlobDepot> {
        const TBlockRequest Request;
        const TWriteSource WriteSource;
        const ui32 BridgeGeneration;
        const TInstant Timestamp;
        std::unique_ptr<IEventHandle> Response;
        bool ProcessBlock = false;
        bool TabletDeleted = false;

    public:
        TTxType GetTxType() const override { return NKikimrBlobDepot::TXTYPE_UPDATE_BLOCK; }

        TTxUpdateBlock(TBlobDepot *self, const TBlockRequest& request, TWriteSource writeSource,
                ui32 bridgeGeneration, TInstant timestamp, std::unique_ptr<IEventHandle> response)
            : TTransactionBase(self)
            , Request(request)
            , WriteSource(writeSource)
            , BridgeGeneration(bridgeGeneration)
            , Timestamp(timestamp)
            , Response(std::move(response))
        {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            auto& response = Response->Get<TEvBlobDepot::TEvBlockResult>()->Record;
            if (Self->RecommissionClosing) {
                response.SetStatus(NKikimrProto::ERROR);
                response.SetErrorReason("group is switching to physical service");
                return true;
            }
            if (!Self->CheckBridgeGeneration(BridgeGeneration)) {
                response.SetStatus(NKikimrProto::RACE);
                response.SetBridgeGroupGeneration(Self->Config.GetBridgeGroupGeneration());
                return true;
            }
            const bool raw = WriteSource == TWriteSource::SyncerMergeBlock;
            const bool versionRecord = raw && Request.TabletId >> 63;
            const ui64 tabletId = versionRecord ? ~Request.TabletId : Request.TabletId;
            const bool hasBlock = Self->BlocksManager->Blocks.contains(tabletId);
            auto& block = Self->BlocksManager->Blocks[tabletId];

            NIceDb::TNiceDb db(txc.DB);
            if (versionRecord) {
                if (Request.BlockedGeneration <= block.Version) {
                    response.SetStatus(NKikimrProto::ALREADY);
                } else {
                    block.Version = Request.BlockedGeneration;
                    db.Table<Schema::Blocks>().Key(tabletId).Update(
                        NIceDb::TUpdate<Schema::Blocks::Version>(block.Version));
                }
            } else if (raw) {
                if (hasBlock && !block.CanSetNewBlock(Request.BlockedGeneration, Request.IssuerGuid)) {
                    response.SetStatus(NKikimrProto::ALREADY);
                    response.SetActualGeneration(block.BlockedGeneration);
                } else {
                    TabletDeleted = !IsCompleteTabletDeletionBlock(block.BlockedGeneration) &&
                        IsCompleteTabletDeletionBlock(Request.BlockedGeneration);
                    block.BlockedGeneration = Request.BlockedGeneration;
                    block.IssuerGuid = Request.IssuerGuid;
                    ProcessBlock = true;
                    db.Table<Schema::Blocks>().Key(tabletId).Update(
                        NIceDb::TUpdate<Schema::Blocks::BlockedGeneration>(Request.BlockedGeneration),
                        NIceDb::TUpdate<Schema::Blocks::IssuerGuid>(Request.IssuerGuid),
                        NIceDb::TUpdate<Schema::Blocks::IssuedByNode>(Request.NodeId),
                        NIceDb::TUpdate<Schema::Blocks::IssueTimestamp>(Timestamp));
                }
            } else if (Request.Version && *Request.Version < block.Version) {
                response.SetStatus(NKikimrProto::ERROR);
                response.SetErrorReason("obsolete tablet storage info version");
                response.SetIsTabletStorageInfoVersionObsolete(true);
                response.SetActualGeneration(block.BlockedGeneration);
            } else if (hasBlock && !block.CanSetNewBlock(Request.BlockedGeneration, Request.IssuerGuid)) {
                response.SetStatus(!Request.Version || *Request.Version == block.Version
                    ? NKikimrProto::ALREADY : NKikimrProto::ERROR);
                response.SetActualGeneration(block.BlockedGeneration);
                if (Request.Version && *Request.Version > block.Version) {
                    response.SetErrorReason("generation check failed while increasing tablet storage info version");
                }
            } else {
                TabletDeleted = !IsCompleteTabletDeletionBlock(block.BlockedGeneration) &&
                    IsCompleteTabletDeletionBlock(Request.BlockedGeneration);
                block.BlockedGeneration = Request.BlockedGeneration;
                block.IssuerGuid = Request.IssuerGuid;
                ProcessBlock = true;
                db.Table<Schema::Blocks>().Key(tabletId).Update(
                    NIceDb::TUpdate<Schema::Blocks::BlockedGeneration>(Request.BlockedGeneration),
                    NIceDb::TUpdate<Schema::Blocks::IssuerGuid>(Request.IssuerGuid),
                    NIceDb::TUpdate<Schema::Blocks::IssuedByNode>(Request.NodeId),
                    NIceDb::TUpdate<Schema::Blocks::IssueTimestamp>(Timestamp)
                );
                if (Request.Version) {
                    block.Version = *Request.Version;
                    db.Table<Schema::Blocks>().Key(tabletId).Update(
                        NIceDb::TUpdate<Schema::Blocks::Version>(*Request.Version));
                }
            }
            Self->BlocksManager->IndexBridgeBlock(tabletId, block);
            Self->TrackRecommissionBlock(tabletId);
            return true;
        }

        void Complete(const TActorContext&) override {
            if (TabletDeleted) {
                Self->BlocksManager->OnTabletDeleted(Request.TabletId);
            }
            if (Response->Get<TEvBlobDepot::TEvBlockResult>()->Record.GetStatus() != NKikimrProto::OK) {
                TActivationContext::Send(Response.release());
            } else if (ProcessBlock) {
                Self->BlocksManager->OnBlockCommitted(Request, std::move(Response));
            } else {
                TActivationContext::Send(Response.release());
            }
        }
    };

    class TBlobDepot::TBlocksManager::TTxQueryBlocks : public NTabletFlatExecutor::TTransactionBase<TBlobDepot> {
        TEvBlobDepot::TEvQueryBlocks::TPtr Request;
        std::unique_ptr<IEventHandle> Response;

    public:
        TTxType GetTxType() const override { return NKikimrBlobDepot::TXTYPE_QUERY_BLOCKS; }

        TTxQueryBlocks(TBlobDepot *self, TEvBlobDepot::TEvQueryBlocks::TPtr request)
            : TTransactionBase(self, std::move(request->TraceId))
            , Request(std::move(request))
        {}

        bool Execute(TTransactionContext&, const TActorContext&) override {
            TAgent *agent = Self->FindAgent(Request->Recipient);
            if (!agent) {
                return true;
            }

            auto& connection = *agent->Connection;
            const auto now = TActivationContext::Monotonic();
            auto expirationTimestamp = now + BlockLeaseTime;
            if (!connection.GuardedReads) {
                if (Self->Config.GetPrepareRecommission()) {
                    // An old registration may still be racing the revoke or may ignore it altogether.
                    // Never extend its lease past the deadline already accounted for by preparation.
                    expirationTimestamp = connection.BlockLeaseUntil;
                    if (expirationTimestamp < now + TDuration::MilliSeconds(1)) {
                        NTabletPipe::CloseServer(Self->SelfId(), Request->Recipient);
                        return true;
                    }
                } else {
                    connection.BlockLeaseUntil = expirationTimestamp;
                }
            }
            auto [response, responseRecord] = TEvBlobDepot::MakeResponseFor(*Request);
            responseRecord->SetTimeToLiveMs((expirationTimestamp - now).MilliSeconds());

            for (const ui64 tabletId : Request->Get()->Record.GetTabletIds()) {
                auto& block = Self->BlocksManager->Blocks[tabletId];
                responseRecord->AddBlockedGenerations(block.BlockedGeneration);
                block.PerAgentInfo[connection.NodeId].ExpirationTimestamp = expirationTimestamp;
            }

            Response = std::move(response);
            return true;
        }

        void Complete(const TActorContext&) override {
            if (Response) {
                // A new leader may have already accepted newer blocks if this one has been superseded.
                Self->Executor()->ConfirmReadOnlyLease(
                        [response = std::make_shared<std::unique_ptr<IEventHandle>>(std::move(Response))] {
                    TActivationContext::Send(response->release());
                });
            }
        }
    };

    // Drops the data of a tablet that has been deleted for good (Max<ui32>() block). This is what the
    // hard barrier issued by Hive right after the block would have done, but that barrier may never
    // arrive -- in particular, a VDisk that has seen the block is allowed to drop the barrier records
    // for this tablet, so decommission may bring us the block without any barriers.
    class TBlobDepot::TBlocksManager::TTxDeleteTabletData : public NTabletFlatExecutor::TTransactionBase<TBlobDepot> {
        const ui64 TabletId;
        bool Finished = false;

    public:
        TTxType GetTxType() const override { return NKikimrBlobDepot::TXTYPE_DELETE_TABLET_DATA; }

        TTxDeleteTabletData(TBlobDepot *self, ui64 tabletId)
            : TTransactionBase(self)
            , TabletId(tabletId)
        {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            ui32 maxItems = 10'000;
            Finished = Self->Data->OnTabletDeleted(TabletId, maxItems, txc, this);
            if (Finished && Self->DropBarriersOnTabletDeletion) {
                Self->BarrierServer->OnTabletDeleted(TabletId, txc);
            }
            return true;
        }

        void Complete(const TActorContext&) override {
            Self->Data->CommitTrash(this);
            if (Finished) {
                Self->BlocksManager->DeleteTabletDataInFlight = false;
                Self->BlocksManager->ProcessTabletsToDelete();
            } else {
                Self->Execute(std::make_unique<TTxDeleteTabletData>(Self, TabletId));
            }
        }
    };

    class TBlobDepot::TBlocksManager::TBlockProcessorActor : public TActorBootstrapped<TBlockProcessorActor> {
        struct TEvPrivate {
            enum {
                EvCheckWaitingNode = EventSpaceBegin(TEvents::ES_PRIVATE),
            };
        };

        TBlobDepot* const Self;
        const TBlockRequest Request;
        std::unique_ptr<IEventHandle> Response;
        ui32 BlocksPending = 0;
        ui32 RetryCount = 0;
        ui32 ActualGeneration = 0;
        THashSet<ui32> NodesWaitingForPushResult;
        THashSet<ui32> NodesWithBlockToDeliver; // agents whose BlockToDeliver entry is (still) owned by this actor
        std::weak_ptr<TToken> Token;

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BLOB_DEPOT_BLOCKS_PROCESSOR_ACTOR;
        }

        TBlockProcessorActor(TBlobDepot *self, const TBlockRequest& request, std::unique_ptr<IEventHandle> response)
            : Self(self)
            , Request(request)
            , Response(std::move(response))
            , Token(Self->Token)
        {}

        bool CheckIfObsolete() {
            if (Token.expired()) {
                return true; // tablet is dead
            }
            auto& block = Self->BlocksManager->Blocks[Request.TabletId];
            if (block.BlockedGeneration == Request.BlockedGeneration && block.IssuerGuid == Request.IssuerGuid
                    && (!Request.Version || block.Version == *Request.Version)) {
                return false;
            } else {
                auto& r = Response->Get<TEvBlobDepot::TEvBlockResult>()->Record;
                r.SetStatus(NKikimrProto::ALREADY);
                r.SetActualGeneration(block.BlockedGeneration);
                Finish();
                return true;
            }
        }

        void Bootstrap() {
            if (CheckIfObsolete()) {
                return;
            }
            IssueNotificationsToAgents();
            Become(&TThis::StateFunc, AgentsWaitTime, NActors::NewEvent<TEvents::TEvWakeup>());
        }

        void IssueNotificationsToAgents() {
            const TMonotonic now = TActivationContext::Monotonic();
            auto& block = Self->BlocksManager->Blocks[Request.TabletId];
            for (const auto& [agentId, info] : block.PerAgentInfo) {
                if (agentId == Request.NodeId) {
                    // skip the origin agent
                    continue;
                }
                if (now < info.ExpirationTimestamp) { // includes case when agent is connected right now
                    TAgent& agent = Self->GetAgent(agentId);

                    // enqueue push notification
                    const auto [it, inserted] = agent.BlockToDeliver.try_emplace(Request.TabletId,
                        Request.BlockedGeneration, Request.IssuerGuid, SelfId());
                    if (!inserted) {
                        // an entry may be left over by a processor that stopped waiting when the agent's block lease
                        // expired; CanSetNewBlock also lets the very same block be reissued, hence <= and not <
                        const auto& [currentBlockedGeneration, _1, _2] = it->second;
                        Y_ABORT_UNLESS(currentBlockedGeneration <= Request.BlockedGeneration);
                        it->second = {Request.BlockedGeneration, Request.IssuerGuid, SelfId()};
                    }
                    NodesWithBlockToDeliver.insert(agentId);

                    // add node to wait list; also start timer to remove this node from the wait queue
                    NodesWaitingForPushResult.insert(agentId);
                    TActivationContext::Schedule(info.ExpirationTimestamp, new IEventHandle(TEvPrivate::EvCheckWaitingNode,
                        0, SelfId(), {}, nullptr, agentId));

                    // issue message to the connected node, if it is
                    if (const auto& connection = agent.Connection) {
                        auto ev = std::make_unique<TEvBlobDepot::TEvPushNotify>();
                        auto *item = ev->Record.AddBlockedTablets();
                        item->SetTabletId(Request.TabletId);
                        item->SetBlockedGeneration(Request.BlockedGeneration);
                        item->SetIssuerGuid(Request.IssuerGuid);

                        const ui64 id = ++agent.LastRequestId;
                        agent.PushCallbacks.emplace(id, [selfId = SelfId()](TEvBlobDepot::TEvPushNotifyResult::TPtr ev) {
                            TActivationContext::Send(ev->Forward(selfId));
                        });
                        TActivationContext::Send(new IEventHandle(connection->AgentId, connection->PipeServerId, ev.release(), 0, id));
                    }
                }
            }
        }

        void HandleCheckWaitingNode(TAutoPtr<IEventHandle> ev) {
            const ui32 agentId = ev->Cookie;
            if (NodesWaitingForPushResult.contains(agentId)) {
                const TMonotonic now = TActivationContext::Monotonic();
                const auto& info = Self->BlocksManager->Blocks[Request.TabletId].PerAgentInfo[agentId];
                if (now < info.ExpirationTimestamp) { // node still can write data for this tablet, reschedule timer
                    TActivationContext::Schedule(info.ExpirationTimestamp, new IEventHandle(TEvPrivate::EvCheckWaitingNode,
                        0, SelfId(), {}, nullptr, agentId));
                } else {
                    NodesWaitingForPushResult.erase(agentId);
                    if (NodesWaitingForPushResult.empty()) {
                        Finish();
                    }
                }
            }
        }

        void Handle(TEvBlobDepot::TEvPushNotifyResult::TPtr ev) {
            const ui32 agentId = ev->Sender.NodeId();
            if (NodesWaitingForPushResult.erase(agentId)) {
                // mark lease as successfully revoked one
                auto& block = Self->BlocksManager->Blocks[Request.TabletId];
                block.PerAgentInfo.erase(agentId);

                TAgent& agent = Self->GetAgent(agentId);
                NodesWithBlockToDeliver.erase(agentId);
                if (const auto it = agent.BlockToDeliver.find(Request.TabletId); it != agent.BlockToDeliver.end() &&
                        it->second == std::make_tuple(Request.BlockedGeneration, Request.IssuerGuid, SelfId())) {
                    agent.BlockToDeliver.erase(it);
                }

                if (NodesWaitingForPushResult.empty()) {
                    Finish();
                }
            }
        }

        void IssueBlocksToStorage() {
            THashSet<ui32> processedGroups;
            for (const auto& [_, kind] : Self->ChannelKinds) {
                for (const auto& [channel, groupId] : kind.ChannelGroups) {
                    // FIXME: consider previous group generations (because agent can write in obsolete tablet generation)
                    // !!!!!!!!!!!
                    if (const auto [it, inserted] = processedGroups.insert(groupId); inserted) {
                        SendBlock(groupId);
                        ++BlocksPending;
                        RetryCount += 2;
                    }
                }
            }
        }

        void SendBlock(ui32 groupId) {
            YDB_LOG_DEBUG("Issing TEvBlock",
                {"marker", "BDT08"},
                {"id", Self->GetLogId()},
                {"blockedTabletId", Request.TabletId},
                {"blockedGeneration", Request.BlockedGeneration},
                {"groupId", groupId},
                {"issuerGuid", Request.IssuerGuid});
            auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvBlock>(Request.TabletId, Request.BlockedGeneration,
                TInstant::Max(), Request.IssuerGuid, TWriteSource::BlobDepotBlock, Request.Version);
            ev->IsProxySubrequest = Request.SkipBridgeAccountingForSubrequests;
            SendToBSProxy(SelfId(), groupId, ev.release(), groupId);
        }

        void Handle(TEvBlobStorage::TEvBlockResult::TPtr ev) {
            YDB_LOG_DEBUG("TEvBlockResult",
                {"marker", "BDT09"},
                {"id", Self->GetLogId()},
                {"msg", ev->Get()->ToString()},
                {"blockedTabletId", Request.TabletId},
                {"blockedGeneration", Request.BlockedGeneration},
                {"groupId", ev->Cookie});
            ActualGeneration = Max(ActualGeneration, ev->Get()->ActualGeneration);
            switch (ev->Get()->Status) {
                case NKikimrProto::OK:
                    if (!--BlocksPending) {
                        Finish();
                    }
                    break;

                case NKikimrProto::ALREADY: {
                    auto& r = Response->Get<TEvBlobDepot::TEvBlockResult>()->Record;
                    r.SetStatus(NKikimrProto::ALREADY);
                    Finish();
                    break;
                }

                case NKikimrProto::ERROR:
                default:
                    if (ev->Get()->IsTabletStorageInfoVersionObsolete) {
                        auto& r = Response->Get<TEvBlobDepot::TEvBlockResult>()->Record;
                        r.SetStatus(NKikimrProto::ERROR);
                        r.SetErrorReason(ev->Get()->ErrorReason);
                        r.SetIsTabletStorageInfoVersionObsolete(true);
                        Finish();
                        break;
                    }
                    if (!--RetryCount) {
                        auto& r = Response->Get<TEvBlobDepot::TEvBlockResult>()->Record;
                        r.SetStatus(NKikimrProto::ERROR);
                        r.SetErrorReason(ev->Get()->ErrorReason);
                        Finish();
                    } else {
                        SendBlock(ev->Cookie);
                    }
                    break;
            }
        }

        // Entries we enqueued into agents that never answered (a disconnected agent, or one whose block lease has
        // expired) are owned by nobody once this actor is gone; drop them here, or they pile up in TAgent forever
        // and get pushed to the agent on every reconnect.
        void DropPendingBlockNotifications() {
            for (const ui32 agentId : std::exchange(NodesWithBlockToDeliver, {})) {
                TAgent& agent = Self->GetAgent(agentId);
                if (const auto it = agent.BlockToDeliver.find(Request.TabletId); it != agent.BlockToDeliver.end() &&
                        std::get<2>(it->second) == SelfId()) {
                    agent.BlockToDeliver.erase(it);
                }
            }
        }

        void Finish() {
            DropPendingBlockNotifications();
            auto& record = Response->Get<TEvBlobDepot::TEvBlockResult>()->Record;
            if (record.GetStatus() == NKikimrProto::OK) {
                // A successful BLOCK also populates the agent cache without a QueryBlocks request.
                auto* agent = Self->FindAgent(Response->Sender);
                if (agent && !agent->Connection->GuardedReads && !Self->Config.GetPrepareRecommission() &&
                        !Self->Config.HasBridgeGroupGeneration()) {
                    auto& block = Self->BlocksManager->Blocks.at(Request.TabletId);
                    const auto deadline = TActivationContext::Monotonic() + BlockLeaseTime;
                    block.PerAgentInfo[Request.NodeId].ExpirationTimestamp = deadline;
                    agent->Connection->BlockLeaseUntil = deadline;
                    record.SetTimeToLiveMs(BlockLeaseTime.MilliSeconds());
                }
            }
            record.SetActualGeneration(Max(ActualGeneration, record.GetActualGeneration()));
            TActivationContext::Send(Response.release());
            PassAway();
        }

        STATEFN(StateFunc) {
            if (CheckIfObsolete()) {
                return;
            }
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvBlobStorage::TEvBlockResult, Handle);
                hFunc(TEvBlobDepot::TEvPushNotifyResult, Handle);
                fFunc(TEvPrivate::EvCheckWaitingNode, HandleCheckWaitingNode);
                cFunc(TEvents::TSystem::Wakeup, IssueBlocksToStorage);
                cFunc(TEvents::TSystem::Poison, PassAway);
            }
        }
    };

    void TBlobDepot::TBlocksManager::IndexBridgeBlock(ui64 tabletId, const TBlock& block) {
        if (Self->Config.HasBridgeGroupGeneration()) {
            if (block.BlockedGeneration) {
                BridgeBlocks[tabletId] = block.BlockedGeneration;
            }
            if (block.Version) {
                BridgeBlocks[~tabletId] = block.Version;
            }
        }
    }

    void TBlobDepot::TBlocksManager::AddBlockOnLoad(ui64 tabletId, ui32 blockedGeneration, ui64 issuerGuid,
            ui32 version) {
        Blocks[tabletId] = {
            .BlockedGeneration = blockedGeneration,
            .IssuerGuid = issuerGuid,
            .Version = version,
        };
        IndexBridgeBlock(tabletId, Blocks.at(tabletId));
        if (IsCompleteTabletDeletionBlock(blockedGeneration)) {
            // data is not loaded yet, so this only enqueues the tablet; OnDataLoaded starts the purge
            OnTabletDeleted(tabletId);
        }
    }

    void TBlobDepot::TBlocksManager::OnTabletDeleted(ui64 tabletId) {
        if (!TabletsToDelete.insert(tabletId).second) {
            return; // already queued
        }
        YDB_LOG_DEBUG("Tablet deleted for good",
            {"marker", "BDT86"},
            {"id", Self->GetLogId()},
            {"blockedTabletId", tabletId});
        ProcessTabletsToDelete();
    }

    void TBlobDepot::TBlocksManager::ProcessTabletsToDelete() {
        if (DeleteTabletDataInFlight || TabletsToDelete.empty() || !Self->Data->IsLoaded()) {
            return;
        }
        const auto it = TabletsToDelete.begin();
        const ui64 tabletId = *it;
        TabletsToDelete.erase(it);
        DeleteTabletDataInFlight = true;
        Self->Execute(std::make_unique<TTxDeleteTabletData>(Self, tabletId));
    }

    void TBlobDepot::TBlocksManager::OnDataLoaded() {
        ProcessTabletsToDelete();
    }

    void TBlobDepot::TBlocksManager::AddBlockOnDecommit(const TEvBlobStorage::TEvAssimilateResult::TBlock& block,
            NTabletFlatExecutor::TTransactionContext& txc) {
        NIceDb::TNiceDb db(txc.DB);
        if (block.TabletId >> 63) {
            const ui64 tabletId = ~block.TabletId;
            auto& item = Blocks[tabletId];
            item.Version = Max(item.Version, block.BlockedGeneration);
            db.Table<Schema::Blocks>().Key(tabletId).Update(
                NIceDb::TUpdate<Schema::Blocks::Version>(item.Version));
        } else {
            auto& item = Blocks[block.TabletId];
            const bool wasDeleted = IsCompleteTabletDeletionBlock(item.BlockedGeneration);
            item.BlockedGeneration = Max(item.BlockedGeneration, block.BlockedGeneration);
            item.IssuerGuid = 0;
            db.Table<Schema::Blocks>().Key(block.TabletId).Update(
                NIceDb::TUpdate<Schema::Blocks::BlockedGeneration>(item.BlockedGeneration),
                NIceDb::TUpdate<Schema::Blocks::IssuerGuid>(0));
            if (!wasDeleted && IsCompleteTabletDeletionBlock(item.BlockedGeneration)) {
                // blocks are assimilated before any barrier or blob, so from now on the blobs of
                // this tablet are refused by GetBlobBarrierRelation and never even get here
                OnTabletDeleted(block.TabletId);
            }
        }

        YDB_LOG_DEBUG("Adding block through decommission",
            {"marker", "BDT44"},
            {"id", Self->GetLogId()},
            {"block", block});
    }

    void TBlobDepot::TBlocksManager::OnBlockCommitted(const TBlockRequest& request, std::unique_ptr<IEventHandle> response) {
        Self->RegisterWithSameMailbox(new TBlockProcessorActor(Self, request, std::move(response)));
    }

    void TBlobDepot::TBlocksManager::Handle(TEvBlobDepot::TEvBlock::TPtr ev) {
        const auto& record = ev->Get()->Record;
        auto [response, responseRecord] = TEvBlobDepot::MakeResponseFor(*ev, NKikimrProto::OK, std::nullopt, 0);

        const TWriteSource writeSource = WriteSourceFromProto(record.GetWriteSourceOp());
        const bool raw = writeSource == TWriteSource::SyncerMergeBlock;
        if (!record.HasTabletId() || !record.HasBlockedGeneration() || !record.GetTabletId()
                || (!raw && record.GetTabletId() >> 63)) {
            responseRecord->SetStatus(NKikimrProto::ERROR);
            responseRecord->SetErrorReason("incorrect protobuf");
        } else {
            TAgent& agent = Self->GetAgent(ev->Recipient);
            const TBlockRequest request{
                .TabletId = record.GetTabletId(),
                .BlockedGeneration = record.GetBlockedGeneration(),
                .NodeId = agent.Connection->NodeId,
                .IssuerGuid = record.GetIssuerGuid(),
                .Version = record.HasVersion() ? std::optional<ui32>(record.GetVersion()) : std::nullopt,
                .SkipBridgeAccountingForSubrequests = record.GetSkipBridgeAccountingForSubrequests(),
            };
            Self->Execute(std::make_unique<TTxUpdateBlock>(Self, request, writeSource, record.GetBridgeGroupGeneration(),
                TActivationContext::Now(), std::move(response)));
        }

        TActivationContext::Send(response.release()); // not sent if the request got processed and response now is nullptr
    }

    void TBlobDepot::TBlocksManager::Handle(TEvBlobDepot::TEvQueryBlocks::TPtr ev) {
        Self->Execute(std::make_unique<TTxQueryBlocks>(Self, std::move(ev)));
    }

    bool TBlobDepot::TBlocksManager::CheckBlock(ui64 tabletId, ui32 generation) const {
        const auto it = Blocks.find(tabletId);
        return it == Blocks.end() || it->second.BlockedGeneration < generation;
    }

} // NKikimr::NBlobDepot
