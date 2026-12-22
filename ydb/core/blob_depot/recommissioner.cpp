#include "blob_depot_tablet.h"
#include "blocks.h"
#include "coro_tx.h"
#include "data.h"
#include "garbage_collection.h"

#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>

namespace NKikimr::NBlobDepot {

    class TBlobDepot::TRecommissioner : public TActorBootstrapped<TRecommissioner> {
        TBlobDepot* const Self;
        const std::weak_ptr<TToken> Token;
        const std::shared_ptr<TToken> Worker = std::make_shared<TToken>();
        const ui32 GroupId;
        const ui32 Generation;

        struct TBlob {
            TLogoBlobID Id;
            NKikimrBlobDepot::EKeepState KeepState;
            bool HasData;
            bool Uncertain;
            ui64 Revision;
        };

        struct TBlock {
            ui64 TabletId;
            ui32 Generation;
            ui64 IssuerGuid;
        };

        struct TBarrier {
            ui64 TabletId;
            ui8 Channel;
            TGenStep Record;
            TGenStep Collect;
            bool Hard;
        };

        static constexpr size_t MaxBatch = 64;
        static constexpr ui64 MaxBytes = 16 << 20;
        static constexpr ui32 MaxCatchUpPasses = 3;
        std::deque<TBlock> Blocks;
        std::deque<TBarrier> Barriers;
        std::optional<TLogoBlobID> Cursor;
        std::optional<TLogoBlobID> Last;
        size_t ScanBudget = 0;
        std::vector<TBlob> Blobs;
        bool Bulk = true;
        bool Scanning = true;
        bool Starting = true;
        bool WaitingForGC = false;
        size_t NumBlocks = 0;
        size_t NumBarriers = 0;
        size_t Pending = 0;
        ui64 DrainAttempt = 0;
        size_t PendingAgents = 0;
        ui64 CopiedBytes = 0;
        TBackoffTimer Retry{50, 5000};

    public:
        enum {
            EvIssueBatch = EventSpaceBegin(TEvents::ES_PRIVATE),
            EvGcDrained,
            EvAgentDrained,
        };

        static constexpr auto ActorActivityType() {
            return NKikimrServices::TActivity::BLOB_DEPOT_ASSIMILATOR_ACTOR;
        }

        explicit TRecommissioner(TBlobDepot *self)
            : Self(self)
            , Token(self->Token)
            , GroupId(self->Config.GetVirtualGroupId())
            , Generation(self->Config.GetRecommissionGeneration())
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
            if (!Active()) {
                return PassAway();
            }
            NextBatch();
        }

        bool Active() const {
            return !Token.expired() && Self->RecommissionConfigGeneration == Generation &&
                Self->Config.GetRecommissionGeneration() == Generation &&
                !Self->Config.GetCancelRecommission() && !Self->Config.GetPrepareRecommission();
        }

        STATEFN(StateFunc) {
            if (!Active()) {
                return PassAway();
            }
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvBlobStorage::TEvGetResult, Handle);
                hFunc(TEvBlobStorage::TEvPutResult, Handle);
                hFunc(TEvBlobStorage::TEvBlockResult, Handle);
                hFunc(TEvBlobStorage::TEvCollectGarbageResult, Handle);
                hFunc(TEvents::TEvWakeup, Handle);
                fFunc(EvAgentDrained, OnAgentDrained);
                cFunc(EvIssueBatch, IssueBatch);
                cFunc(EvGcDrained, OnGcDrained);
                cFunc(TEvents::TSystem::Poison, PassAway);
            }
        }

    private:
        template<typename T>
        void Restore(std::unique_ptr<T> ev) {
            ev->ForceGroupGeneration = Generation;
            SendToBSProxy(SelfId(), GroupId, ev.release());
            ++Pending;
        }

        static TInstant Deadline() {
            return TActivationContext::Now() + TDuration::Minutes(1);
        }

        void WriteFlag(TLogoBlobID id, NKikimrBlobDepot::EKeepState state) {
            if (state == NKikimrBlobDepot::Default) {
                return;
            }
            auto flags = std::make_unique<TVector<TLogoBlobID>>();
            flags->push_back(id);
            const bool keep = state == NKikimrBlobDepot::Keep;
            Restore(std::make_unique<TEvBlobStorage::TEvCollectGarbage>(id.TabletID(), Max<ui32>(), 0u,
                id.Channel(), false, 0u, 0u, keep ? flags.release() : nullptr, keep ? nullptr : flags.release(),
                Deadline(), false, TWriteSource::BlobDepotRestore, false, true));
        }

        // Cursor and revisions are local to this worker. On recovery replay the complete
        // source, plus tombstones that no longer have an entry in the source index.
        void LoadChanges(TCoroTx::TContextBase& tx) {
            TString from;
            for (;;) {
                size_t processed = 0;
                auto loadPage = [&] {
                    NIceDb::TNiceDb db(tx.GetTxc()->DB);
                    auto table = db.Table<Schema::RecommissionChanges>().GreaterOrEqual(from);
                    if (!table.Precharge(10'000, 1'000'000)) {
                        return false;
                    }
                    auto rows = table.Select();
                    if (!rows.IsReady()) {
                        return false;
                    }
                    while (rows.IsValid()) {
                        if (auto key = rows.GetKey(); key != from) {
                            Self->RecommissionDirtyBlobs.try_emplace(TLogoBlobID::FromBinary(key), ++Self->RecommissionRevision);
                            from = std::move(key);
                            if (++processed == 10'000) {
                                return false;
                            }
                        }
                        if (!rows.Next()) {
                            return false;
                        }
                    }
                    return true;
                };
                if (loadPage()) {
                    return;
                } else if (processed) {
                    tx.FinishTx();
                    tx.RunSuccessorTx();
                } else {
                    tx.RestartTx();
                }
            }
        }

        void SnapshotBlock(ui64 tabletId, const TBlocksManager::TBlock& block) {
            if (block.BlockedGeneration) {
                Blocks.push_back({tabletId, block.BlockedGeneration, block.IssuerGuid});
            }
            // VDisks store the storage-info version as a second block.
            if (block.Version) {
                Blocks.push_back({~tabletId, block.Version, 0});
            }
        }

        void SnapshotBarrier(const std::tuple<ui64, ui8>& key, const TBarrierServer::TBarrier& barrier) {
            const auto& [tabletId, channel] = key;
            if (ui64(barrier.SoftGenCtr) || ui64(barrier.Soft)) {
                Barriers.push_back({tabletId, channel, barrier.SoftGenCtr, barrier.Soft, false});
            }
            if (ui64(barrier.HardGenCtr) || ui64(barrier.Hard)) {
                Barriers.push_back({tabletId, channel, barrier.HardGenCtr, barrier.Hard, true});
            }
        }

        bool ShouldClose() const {
            // Aim for one final batch. If writers keep pace with the copy, stop
            // admitting changes after a bounded number of passes and drain in batches.
            if (Self->RecommissionCatchUpPasses >= MaxCatchUpPasses) {
                return true;
            }
            const auto& dirty = Self->RecommissionDirtyBlobs;
            if (Self->GetRecommissionChanges() > MaxBatch) {
                return false;
            }
            ui64 bytes = 0;
            for (const auto& [id, _] : dirty) {
                bytes += id.BlobSize();
            }
            return bytes <= MaxBytes;
        }

        void BeginPass() {
            Cursor.reset();
            Last.reset();
            Scanning = true;
            const auto& blocks = Self->BlocksManager->Blocks;
            const auto& barriers = Self->BarrierServer->Barriers;
            const auto& dirty = Self->RecommissionDirtyBlobs;
            // A busy tablet can keep inserting keys ahead of the cursor and below Last.
            // If that doubles the scan, close admission and finish it before issuing its barriers.
            ScanBudget = 2 * (Bulk ? Self->Data->Data.size() : dirty.size()) + MaxBatch;
            if (Bulk) {
                const auto& data = Self->Data->Data;
                if (!data.empty()) {
                    Last = data.rbegin()->first.GetBlobId();
                }
                for (const auto& [tabletId, block] : blocks) {
                    SnapshotBlock(tabletId, block);
                }
                for (const auto& [key, barrier] : barriers) {
                    SnapshotBarrier(key, barrier);
                }
            } else {
                if (!dirty.empty()) {
                    Last = dirty.rbegin()->first;
                }
                for (ui64 tabletId : Self->RecommissionDirtyBlocks) {
                    SnapshotBlock(tabletId, blocks.at(tabletId));
                }
                for (const auto& key : Self->RecommissionDirtyBarriers) {
                    if (const auto it = barriers.find(key); it != barriers.end()) {
                        SnapshotBarrier(key, it->second);
                    }
                }
            }
            Self->RecommissionDirtyBlocks.clear();
            Self->RecommissionDirtyBarriers.clear();
        }

        void ReadBatch() {
            const auto& data = Self->Data->Data;
            const auto& dirty = Self->RecommissionDirtyBlobs;
            auto next = Cursor ? data.upper_bound(TData::TKey(*Cursor)) : data.begin();
            auto changed = Cursor ? dirty.upper_bound(*Cursor) : dirty.begin();
            while (Last && Blobs.size() < MaxBatch && (Bulk ? next != data.end() : changed != dirty.end())) {
                const auto id = Bulk ? next->first.GetBlobId() : changed->first;
                if (id > *Last || (!Blobs.empty() && Self->RecommissionBytesInFlight + id.BlobSize() > MaxBytes)) {
                    break;
                }
                const auto *value = Bulk ? &next->second : Self->Data->FindKey(TData::TKey(id));
                const auto revision = Bulk ? dirty.find(id) : changed;
                if (Bulk) {
                    ++next;
                } else {
                    ++changed;
                }
                // A DoNotKeep below a soft barrier deletes the entire source row.
                // Revoke any Keep already copied to the physical group.
                const bool hasData = value && !value->ValueChain.empty();
                Blobs.push_back({id, value ? value->KeepState : NKikimrBlobDepot::DoNotKeep, hasData,
                    value && value->IsWrittenUncertainly(), revision == dirty.end() ? 0 : revision->second});
                if (value && value->GoingToAssimilate) {
                    Self->RecommissionError = TStringBuilder() << "Incomplete assimilation of " << id;
                }
                if (hasData) {
                    Self->RecommissionBytesInFlight += id.BlobSize();
                }
            }
            Scanning = !Blobs.empty();
        }

        void AcknowledgeBatch(TCoroTx::TContextBase& tx) {
            NIceDb::TNiceDb db(tx.GetTxc()->DB);
            auto& dirty = Self->RecommissionDirtyBlobs;
            for (const auto& blob : Blobs) {
                if (auto it = dirty.find(blob.Id); it != dirty.end() && it->second == blob.Revision) {
                    db.Table<Schema::RecommissionChanges>().Key(blob.Id.AsBinaryString()).Delete();
                    dirty.erase(it);
                }
            }
            Cursor = Blobs.back().Id;
            ScanBudget -= Min(ScanBudget, Blobs.size());
            Blobs.clear();
        }

        void RequestClose(TCoroTx::TContextBase& tx) {
            tx.FinishTx();
            if (std::exchange(Self->RecommissionSealApproved, false)) {
                NotifyAgents(NKikimrBlobDepot::RECOMMISSION_DRAINING);
            } else {
                Self->RecommissionPhase = "waiting for slots";
                Self->RecommissionSealToken.emplace(0);
                Self->ReplyToRecommissionChecks();
            }
        }

        void NextBatch() {
            Self->Execute(std::make_unique<TCoroTx>(Self, TTokens{Token, Worker}, [this](TCoroTx::TContextBase& tx) {
                if (Starting) {
                    LoadChanges(tx);
                }
                if (!Active()) {
                    tx.FinishTx();
                    return;
                }
                if (Starting) {
                    Starting = false;
                    BeginPass();
                }
                if (!Blobs.empty()) {
                    AcknowledgeBatch(tx);
                }
                Self->RecommissionError.clear();
                if (Scanning) {
                    if (!ScanBudget && !Self->RecommissionClosing && Cursor && Last && *Cursor < *Last) {
                        return RequestClose(tx);
                    }
                    ReadBatch();
                }
                if (!Scanning && Blocks.empty() && Barriers.empty()) {
                    Bulk = false;
                    if (!Self->RecommissionClosing) {
                        // Keep taking writes until the controller confirms readiness. Re-evaluate the
                        // backlog after the round trip in case a disk took a long time to recover.
                        if (ShouldClose()) {
                            return RequestClose(tx);
                        }
                        Self->RecommissionSealApproved = false;
                        ++Self->RecommissionCatchUpPasses;
                    }
                    BeginPass();
                    ReadBatch();
                }
                // Do not export in-memory flags or blocks of uncommitted transactions.
                tx.FinishTx();
                TActivationContext::Send(IEventHandle::Create(EvIssueBatch, 0, SelfId(), {}, nullptr, 0));
            }));
        }

        // Quiesce mutations before closing admission, then reads before sealing. An agent can
        // disconnect or stall. The tablet's admission checks remain authoritative in that case.
        void NotifyAgents(NKikimrBlobDepot::ERecommissionAdmission admission) {
            Self->RecommissionAdmission = admission;
            ++DrainAttempt;
            for (auto& [_, agent] : Self->Agents) {
                if (const auto& connection = agent.Connection) {
                    const ui64 id = ++agent.LastRequestId;
                    auto ev = std::make_unique<TEvBlobDepot::TEvPushNotify>();
                    ev->Record.SetRecommissionAdmission(admission);
                    if (admission != NKikimrBlobDepot::RECOMMISSION_OPEN) {
                        ++PendingAgents;
                        agent.PushCallbacks.emplace(id, [worker = SelfId(), attempt = DrainAttempt](
                                TEvBlobDepot::TEvPushNotifyResult::TPtr) {
                            TActivationContext::Send(IEventHandle::Create(EvAgentDrained, 0, worker, {}, nullptr, attempt));
                        });
                    }
                    TActivationContext::Send(IEventHandle::Create(connection->AgentId, connection->PipeServerId, ev.release(), 0, id));
                }
            }
            if (PendingAgents) {
                Schedule(TDuration::Seconds(1), NActors::NewEvent<TEvents::TEvWakeup>(DrainAttempt));
            } else if (admission != NKikimrBlobDepot::RECOMMISSION_OPEN) {
                OnAgentsDrained();
            }
        }

        void Handle(TEvents::TEvWakeup::TPtr ev) {
            if (!ev->Get()->Tag) {
                NextBatch();
            } else if (PendingAgents && ev->Get()->Tag == DrainAttempt) {
                PendingAgents = 0;
                OnAgentsDrained();
            }
        }

        void OnAgentDrained(const TAutoPtr<IEventHandle>& ev) {
            if (PendingAgents && ev->Cookie == DrainAttempt && !--PendingAgents) {
                OnAgentsDrained();
            }
        }

        void OnAgentsDrained() {
            if (Self->RecommissionAdmission == NKikimrBlobDepot::RECOMMISSION_DRAINING) {
                Self->RecommissionClosing = true;
                NextBatch();
            } else {
                Self->RecommissionPhase = "copied";
                Self->RecommissionerId = {};
                Self->OnRecommissionCopyComplete();
                PassAway();
            }
        }

        void OnGcDrained() {
            if (std::exchange(WaitingForGC, false)) {
                NextBatch();
            }
        }

        void IssueBatch() {
            if (!Blobs.empty()) {
                Self->RecommissionPhase = Bulk ? "data" : "catch-up";
                for (size_t i = 0; i < Blobs.size(); ++i) {
                    const auto& blob = Blobs[i];
                    if (blob.HasData) {
                        // Resolve the logical ID through the agent, including uncertain writes and fragmented values.
                        auto ev = std::make_unique<TEvBlobStorage::TEvGet>(blob.Id, 0, 0, Deadline(), NKikimrBlobStorage::AsyncRead);
                        SendToBSProxy(SelfId(), GroupId, ev.release(), i);
                        ++Pending;
                    } else {
                        WriteFlag(blob.Id, blob.KeepState);
                    }
                }
            } else if (!Blocks.empty()) {
                Self->RecommissionPhase = "blocks";
                NumBlocks = Min(MaxBatch, Blocks.size());
                for (size_t i = 0; i < NumBlocks; ++i) {
                    const auto& block = Blocks[i];
                    auto ev = std::make_unique<TEvBlobStorage::TEvBlock>(block.TabletId, block.Generation, Deadline(),
                        block.IssuerGuid, TWriteSource::BlobDepotRestore);
                    ev->IsIdempotent = true;
                    Restore(std::move(ev));
                }
            } else if (!Barriers.empty()) {
                Self->RecommissionPhase = "barriers";
                NumBarriers = Min(MaxBatch, Barriers.size());
                for (size_t i = 0; i < NumBarriers; ++i) {
                    const auto& b = Barriers[i];
                    Restore(std::make_unique<TEvBlobStorage::TEvCollectGarbage>(b.TabletId, b.Record.Generation(),
                        b.Record.Step(), b.Channel, true, b.Collect.Generation(), b.Collect.Step(), nullptr, nullptr,
                        Deadline(), false, TWriteSource::BlobDepotRestore, b.Hard, true));
                }
            } else if (Self->RecommissionClosing && Self->RecommissionGcInFlight) {
                // Admitted GC continuations may still move barriers or revoke Keeps.
                WaitingForGC = true;
                Self->RecommissionPhase = "draining GC";
                return;
            } else if (!Self->RecommissionClosing || !Self->RecommissionDirtyBlobs.empty() ||
                    !Self->RecommissionDirtyBlocks.empty() || !Self->RecommissionDirtyBarriers.empty()) {
                return NextBatch();
            } else {
                return NotifyAgents(NKikimrBlobDepot::RECOMMISSION_SEALED);
            }
            CheckBatch();
        }

        void Handle(TEvBlobStorage::TEvGetResult::TPtr ev) {
            auto& msg = *ev->Get();
            const auto& blob = Blobs.at(ev->Cookie);
            const auto& id = blob.Id;
            const auto *value = Self->Data->FindKey(TData::TKey(id));
            if (msg.Status != NKikimrProto::OK || msg.ResponseSz != 1 || msg.Responses[0].Id != id) {
                Self->RecommissionError = TStringBuilder() << "GET failed for " << id << " " << msg.ErrorReason;
            } else if (value && !value->ValueChain.empty()) {
                auto& r = msg.Responses[0];
                if (r.Status == NKikimrProto::OK && r.Buffer.size() == id.BlobSize()) {
                    Restore(std::make_unique<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
                        .BlobId = id,
                        .Buffer = TRope(TRcBuf(r.Buffer)),
                        .Deadline = Deadline(),
                        .HandleClass = NKikimrBlobStorage::AsyncBlob,
                        .WriteSource = TWriteSource::BlobDepotRestore,
                        .IssueKeepFlag = blob.KeepState == NKikimrBlobDepot::Keep,
                        .IgnoreBlock = true,
                    }));
                    if (blob.KeepState == NKikimrBlobDepot::DoNotKeep) {
                        WriteFlag(id, blob.KeepState);
                    }
                } else if (r.Status == NKikimrProto::NODATA && blob.Uncertain) {
                    WriteFlag(id, blob.KeepState);
                } else {
                    Self->RecommissionError = TStringBuilder() << "Failed to read " << id << " "
                        << NKikimrProto::EReplyStatus_Name(r.Status);
                }
            }
            --Pending;
            CheckBatch();
        }

        void Handle(TEvBlobStorage::TEvPutResult::TPtr ev) {
            const auto& msg = *ev->Get();
            if (msg.Status != NKikimrProto::OK || msg.WrittenBeyondBarrier) {
                Self->RecommissionError = TStringBuilder() << "Failed to restore " << msg.Id << " "
                    << (msg.WrittenBeyondBarrier ? "written beyond barrier" : msg.ErrorReason.c_str());
            } else {
                CopiedBytes += msg.Id.BlobSize();
            }
            --Pending;
            CheckBatch();
        }

        void Handle(TEvBlobStorage::TEvBlockResult::TPtr ev) {
            if (ev->Get()->Status != NKikimrProto::OK) {
                Self->RecommissionError = ev->Get()->ToString();
            }
            --Pending;
            CheckBatch();
        }

        void Handle(TEvBlobStorage::TEvCollectGarbageResult::TPtr ev) {
            if (ev->Get()->Status != NKikimrProto::OK) {
                Self->RecommissionError = ev->Get()->ToString();
            }
            --Pending;
            CheckBatch();
        }

        void CheckBatch() {
            if (Pending) {
                return;
            }
            if (!Self->RecommissionError) {
                Blocks.erase(Blocks.begin(), Blocks.begin() + NumBlocks);
                Barriers.erase(Barriers.begin(), Barriers.begin() + NumBarriers);
                Self->RecommissionBytesCopied += CopiedBytes;
                Retry.Reset();
                Send(SelfId(), NActors::NewEvent<TEvents::TEvWakeup>());
            } else {
                if (std::exchange(Self->RecommissionClosing, false)) {
                    Self->RecommissionCatchUpPasses = 0;
                    ScanBudget = MaxBatch;
                    NotifyAgents(NKikimrBlobDepot::RECOMMISSION_OPEN);
                }
                Blobs.clear();
                Schedule(Retry.Next(), NActors::NewEvent<TEvents::TEvWakeup>());
            }
            Self->RecommissionBytesInFlight = 0;
            Self->JsonHandler.Invalidate();
            CopiedBytes = NumBlocks = NumBarriers = 0;
        }
    };

    void TBlobDepot::OnRecommissionGcDrained() {
        if (RecommissionClosing && RecommissionerId) {
            TActivationContext::Send(IEventHandle::Create(TRecommissioner::EvGcDrained, 0, RecommissionerId, {}, nullptr, 0));
        }
    }

    void TBlobDepot::TrackRecommissionBlock(ui64 tabletId) {
        if (RecommissionerId) {
            RecommissionDirtyBlocks.insert(tabletId);
        }
    }

    void TBlobDepot::TrackRecommissionBarrier(ui64 tabletId, ui8 channel) {
        if (RecommissionerId) {
            RecommissionDirtyBarriers.emplace(tabletId, channel);
        }
    }

    void TBlobDepot::StartRecommissioner() {
        if (!RecommissionerId && Config.HasRecommissionGeneration() && !Config.GetPrepareRecommission() &&
                !Config.GetCancelRecommission() && Data->IsLoaded() && DecommitState == EDecommitState::Done) {
            RecommissionerId = RegisterWithSameMailbox(new TRecommissioner(this));
        }
    }

} // NKikimr::NBlobDepot
