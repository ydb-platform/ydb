#include "datashard_repl_offsets_client.h"
#include "datashard_impl.h"

#include <ydb/core/base/tablet_pipecache.h>

namespace NKikimr::NDataShard {

    class TReplicationSourceOffsetsClient
        : public TActorBootstrapped<TReplicationSourceOffsetsClient>
    {
        using TEvPrivate = TDataShard::TEvPrivate;

    public:
        TReplicationSourceOffsetsClient(TActorId owner, ui64 srcTabletId, const TPathId& pathId,
                ui64 dstTabletId, const NKikimrTxDataShard::TSplitIndexCursor* cursor)
            : Owner(owner)
            , SrcTabletId(srcTabletId)
            , PathId(pathId)
            , PipeCache(MakePipePerNodeCacheID(false))
            , Result(new TEvPrivate::TEvReplicationSourceOffsets(srcTabletId, pathId))
        {
            if (cursor) {
                IndexRequest.emplace();
                IndexRequest->SetDstTabletId(dstTabletId);
                *IndexRequest->MutableFrom() = *cursor;
            }
        }

        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::TX_DATASHARD_SOURCE_OFFSETS_CLIENT;
        }

        void Bootstrap() {
            Become(&TThis::StateWork);
            StartNewRead();
        }

        void PassAway() override {
            if (CurrentReadId != 0) {
                CancelRead(CurrentReadId);
                CurrentReadId = 0;
            }
            Send(PipeCache, new TEvPipeCache::TEvUnlink(0));
            TActorBootstrapped::PassAway();
        }

    private:
        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                sFunc(TEvents::TEvPoison, PassAway);
                hFunc(TEvents::TEvWakeup, Handle);
                hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
                hFunc(TEvDataShard::TEvReplicationSourceOffsets, Handle);
                hFunc(TEvDataShard::TEvSplitIndexChanges, Handle);
            }
        }

        void StartNewRead() {
            if (IndexRequest) {
                auto req = MakeHolder<TEvDataShard::TEvGetSplitIndexChanges>();
                req->Record = *IndexRequest;
                req->Record.SetReadId(++CurrentReadId);
                Send(PipeCache, new TEvPipeCache::TEvForward(req.Release(), SrcTabletId, true));
                return;
            }
            auto req = MakeHolder<TEvDataShard::TEvGetReplicationSourceOffsets>(++CurrentReadId, PathId);
            req->Record.SetFromSourceId(NextSourceId);
            req->Record.SetFromSplitKeyId(NextSplitKeyId);
            Send(PipeCache, new TEvPipeCache::TEvForward(req.Release(), SrcTabletId, /* subscribe */ true));
            ExpectedSeqNo = 1;
        }

        void CancelRead(ui64 readId) {
            if (IndexRequest) {
                return;
            }
            auto req = MakeHolder<TEvDataShard::TEvReplicationSourceOffsetsCancel>(readId);
            Send(PipeCache, new TEvPipeCache::TEvForward(req.Release(), SrcTabletId, /* subscribe */ false));
        }

        void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
            auto* msg = ev->Get();
            if (!msg->NotDelivered) {
                CancelRead(CurrentReadId);
            }

            // TODO: add some exponential randomized delay between retries
            StartNewRead();
        }

        void Handle(TEvents::TEvWakeup::TPtr& ev) {
            if (IndexRequest && CurrentReadId == ev->Get()->Tag) {
                StartNewRead();
            }
        }

        bool IsValidPage(const NKikimrTxDataShard::TEvSplitIndexChanges& page) const {
            if (page.GetFinished()) {
                return !page.HasNext() && !page.ChangesSize();
            }
            const auto& from = IndexRequest->GetFrom();
            const auto& next = page.GetNext();
            if (next.GetLockId() < from.GetLockId() || !next.GetLockId() ||
                    (next.GetLockId() == from.GetLockId() && next.GetLockOffset() <= from.GetLockOffset())) {
                return false;
            }
            for (const auto& change : page.GetChanges()) {
                if (!change.GetWriteTxId() || change.GetWriteTxId() < from.GetLockId() ||
                        change.GetWriteTxId() > next.GetLockId() || change.GetBody().empty() ||
                        !change.GetIndexId().GetOwnerId() || !change.GetIndexId().GetLocalId()) {
                    return false;
                }
            }
            return true;
        }

        void Handle(TEvDataShard::TEvSplitIndexChanges::TPtr& ev) {
            auto& page = ev->Get()->Record;
            if (!IndexRequest || page.GetReadId() != CurrentReadId) {
                return;
            }
            if (!IsValidPage(page)) {
                Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup(CurrentReadId));
                return;
            }
            if (page.GetFinished()) {
                IndexRequest.reset();
                StartNewRead();
                return;
            }
            Result->IndexChanges.emplace(std::move(page));
            Send(Owner, Result.Release());
            CurrentReadId = 0;
            PassAway();
        }

        void Handle(TEvDataShard::TEvReplicationSourceOffsets::TPtr& ev) {
            auto* msg = ev->Get();

            if (msg->Record.GetReadId() != CurrentReadId) {
                // Ignore replies from unexpected reads
                CancelRead(msg->Record.GetReadId());
                return;
            }

            if (msg->Record.GetSeqNo() != ExpectedSeqNo) {
                // Ignore out-of-order messages
                // It should not be possible anyway
                return;
            }

            for (const auto& result : msg->Record.GetResult()) {
                const auto& source = result.GetSource();
                const auto& splitKey = result.GetSplitKey();
                auto& entry = Result->SourceOffsets[source].emplace_back();
                entry.SplitKey.Parse(splitKey);
                if (result.HasMaxOffset()) {
                    entry.MaxOffset = result.GetMaxOffset();
                }
                NextSourceId = result.GetSourceId();
                NextSplitKeyId = result.GetSplitKeyId();
                if (++NextSplitKeyId == 0) {
                    ++NextSourceId;
                }
            }

            Send(ev->Sender, new TEvDataShard::TEvReplicationSourceOffsetsAck(CurrentReadId, ExpectedSeqNo));
            ++ExpectedSeqNo;

            if (msg->Record.GetEndOfStream()) {
                Send(Owner, Result.Release());
                CurrentReadId = 0;
                PassAway();
            }
        }

    private:
        const TActorId Owner;
        const ui64 SrcTabletId;
        const TPathId PathId;
        const TActorId PipeCache;
        THolder<TEvPrivate::TEvReplicationSourceOffsets> Result;
        std::optional<NKikimrTxDataShard::TEvGetSplitIndexChanges> IndexRequest;
        ui64 NextSourceId = 0;
        ui64 NextSplitKeyId = 0;
        ui64 CurrentReadId = 0;
        ui64 ExpectedSeqNo = 0;
    };

    IActor* CreateReplicationSourceOffsetsClient(TActorId owner, ui64 srcTabletId, const TPathId& pathId,
            ui64 dstTabletId, const NKikimrTxDataShard::TSplitIndexCursor* cursor) {
        return new TReplicationSourceOffsetsClient(owner, srcTabletId, pathId, dstTabletId, cursor);
    }

} // namespace NKikimr::NDataShard
