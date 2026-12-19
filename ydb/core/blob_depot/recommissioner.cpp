#include "blob_depot_tablet.h"
#include "blocks.h"
#include "data.h"
#include "garbage_collection.h"

#include <ydb/core/util/backoff.h>

namespace NKikimr::NBlobDepot {

    class TBlobDepot::TRecommissioner : public TActorBootstrapped<TRecommissioner> {
        TBlobDepot* const Self;
        const std::weak_ptr<TToken> Token;
        const ui32 GroupId;
        const ui32 Generation;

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
        std::deque<TBlock> Blocks;
        std::deque<TBarrier> Barriers;
        std::optional<TLogoBlobID> Cursor;
        std::vector<TLogoBlobID> Blobs;
        size_t NumBlocks = 0;
        size_t NumBarriers = 0;
        size_t Pending = 0;
        ui64 CopiedBytes = 0;
        TBackoffTimer Retry{50, 5000};

    public:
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
            if (Token.expired()) {
                return PassAway();
            }
            for (const auto& [tabletId, block] : Self->BlocksManager->Blocks) {
                if (block.BlockedGeneration) {
                    Blocks.push_back({tabletId, block.BlockedGeneration, block.IssuerGuid});
                }
                // VDisks store the storage-info version as a second block.
                if (block.Version) {
                    Blocks.push_back({~tabletId, block.Version, 0});
                }
            }
            for (const auto& [key, barrier] : Self->BarrierServer->Barriers) {
                const auto& [tabletId, channel] = key;
                if (ui64(barrier.SoftGenCtr) || ui64(barrier.Soft)) {
                    Barriers.push_back({tabletId, channel, barrier.SoftGenCtr, barrier.Soft, false});
                }
                if (ui64(barrier.HardGenCtr) || ui64(barrier.Hard)) {
                    Barriers.push_back({tabletId, channel, barrier.HardGenCtr, barrier.Hard, true});
                }
            }
            NextBatch();
        }

        STATEFN(StateFunc) {
            if (Token.expired() || Self->Config.GetRecommissionGeneration() != Generation ||
                    Self->Config.GetCancelRecommission() || Self->Config.GetPrepareRecommission()) {
                return PassAway();
            }
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvBlobStorage::TEvGetResult, Handle);
                hFunc(TEvBlobStorage::TEvPutResult, Handle);
                hFunc(TEvBlobStorage::TEvBlockResult, Handle);
                hFunc(TEvBlobStorage::TEvCollectGarbageResult, Handle);
                cFunc(TEvents::TSystem::Wakeup, NextBatch);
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

        void CopyBlob(TLogoBlobID id, const TData::TValue& value) {
            Blobs.push_back(id);
            if (value.GoingToAssimilate) {
                Self->RecommissionError = TStringBuilder() << "Incomplete assimilation of " << id;
            } else if (value.ValueChain.empty()) {
                // A flag can arrive before the first PUT.
                WriteFlag(id, value.KeepState);
            } else {
                // Resolve the logical ID through the agent, including uncertain writes and fragmented values.
                auto ev = std::make_unique<TEvBlobStorage::TEvGet>(id, 0, 0, Deadline(), NKikimrBlobStorage::AsyncRead);
                SendToBSProxy(SelfId(), GroupId, ev.release(), Blobs.size() - 1);
                Self->RecommissionBytesInFlight += id.BlobSize();
                ++Pending;
            }
        }

        void NextBatch() {
            Self->RecommissionError.clear();
            const auto& data = Self->Data->Data;
            auto it = Cursor ? data.upper_bound(TData::TKey(*Cursor)) : data.begin();
            while (it != data.end() && Blobs.size() < MaxBatch) {
                const auto& [key, value] = *it++;
                if (Self->RecommissionBytesInFlight + key.GetBlobId().BlobSize() > MaxBytes) {
                    break;
                }
                CopyBlob(key.GetBlobId(), value);
            }
            if (!Blobs.empty()) {
                Self->RecommissionPhase = "data";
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
            } else {
                Self->RecommissionPhase = "copied";
                Self->RecommissionerId = {};
                Self->OnRecommissionCopyComplete();
                return PassAway();
            }
            CheckBatch();
        }

        void Handle(TEvBlobStorage::TEvGetResult::TPtr ev) {
            auto& msg = *ev->Get();
            const auto id = Blobs.at(ev->Cookie);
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
                        .IssueKeepFlag = value->KeepState == NKikimrBlobDepot::Keep,
                        .IgnoreBlock = true,
                    }));
                    if (value->KeepState == NKikimrBlobDepot::DoNotKeep) {
                        WriteFlag(id, value->KeepState);
                    }
                } else if (r.Status == NKikimrProto::NODATA && value->IsWrittenUncertainly()) {
                    WriteFlag(id, value->KeepState);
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
                Self->RecommissionError = TStringBuilder() << "Failed to restore " << msg.Id << " " << msg.ErrorReason;
            } else {
                CopiedBytes += msg.Id.BlobSize();
            }
            --Pending;
            CheckBatch();
        }

        void Handle(TEvBlobStorage::TEvBlockResult::TPtr ev) {
            if (ev->Get()->Status != NKikimrProto::OK) {
                Self->RecommissionError = TStringBuilder() << "Block failed " << ev->Get()->ErrorReason;
            }
            --Pending;
            CheckBatch();
        }

        void Handle(TEvBlobStorage::TEvCollectGarbageResult::TPtr ev) {
            if (ev->Get()->Status != NKikimrProto::OK) {
                Self->RecommissionError = TStringBuilder() << "CollectGarbage failed " << ev->Get()->ErrorReason;
            }
            --Pending;
            CheckBatch();
        }

        void CheckBatch() {
            if (Pending) {
                return;
            }
            if (!Self->RecommissionError) {
                if (!Blobs.empty()) {
                    Cursor = Blobs.back();
                }
                Blocks.erase(Blocks.begin(), Blocks.begin() + NumBlocks);
                Barriers.erase(Barriers.begin(), Barriers.begin() + NumBarriers);
                Self->RecommissionBytesCopied += CopiedBytes;
                Retry.Reset();
                Send(SelfId(), new TEvents::TEvWakeup);
            } else {
                Schedule(Retry.Next(), new TEvents::TEvWakeup);
            }
            Self->RecommissionBytesInFlight = 0;
            CopiedBytes = NumBlocks = NumBarriers = 0;
            Blobs.clear();
        }
    };

    void TBlobDepot::StartRecommissioner() {
        if (!RecommissionerId && Config.HasRecommissionGeneration() && !Config.GetPrepareRecommission() &&
                !Config.GetCancelRecommission() && Data->IsLoaded() && DecommitState == EDecommitState::Done) {
            RecommissionerId = RegisterWithSameMailbox(new TRecommissioner(this));
        }
    }

} // NKikimr::NBlobDepot
