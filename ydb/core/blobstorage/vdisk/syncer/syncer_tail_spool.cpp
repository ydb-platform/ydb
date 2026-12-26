#include "syncer_tail_spool.h"

#include <ydb/core/blobstorage/base/vdisk_priorities.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <util/generic/size_literals.h>

#include <deque>
#include <optional>

namespace NKikimr::NSyncer {
namespace {

    class TTailSpool : public TActorBootstrapped<TTailSpool> {
        struct THeader {
            ui64 Guid;
            ui64 EndLsn;
            ui64 Size;
        };
        struct TChunk {
            ui32 Id;
            ui32 Begin = 0;
            ui32 End = 0;
        };

        const TPDiskCtxPtr PDisk;
        const TActorId Owner;
        const ui32 Capacity;
        const ui32 BlockSize;

        // FIFO order is Head, unread portions of Chunks, then Tail. Only the two ends
        // and the current wire fragment stay in memory regardless of transfer duration.
        TRope Head;
        std::deque<TChunk> Chunks;
        TRope Tail;
        ui64 QueuedBytes = 0;
        std::optional<TSyncState> AppendEnd;
        bool Reading = false;
        bool InFlight = false;
        bool Stopping = false;
        ui32 IoSize = 0;

        void Fail(NKikimrProto::EReplyStatus status) {
            if (!Stopping) {
                Send(Owner, NActors::NewEvent<TEvTailSpoolError>(status));
            }
            Stop();
        }

        void Stop() {
            Stopping = true;
            if (!InFlight) {
                if (!Chunks.empty()) {
                    TVector<ui32> ids;
                    ids.reserve(Chunks.size());
                    for (const auto& chunk : Chunks) {
                        ids.push_back(chunk.Id);
                    }
                    Send(PDisk->PDiskId, NActors::NewEvent<NPDisk::TEvChunkForget>(PDisk->Dsk->Owner, PDisk->Dsk->OwnerRound,
                            std::move(ids)));
                }
                PassAway();
            }
        }

        void Append(TEvTailAppend::TPtr& ev) {
            if (Stopping) {
                return;
            }
            Y_ABORT_UNLESS(!AppendEnd);
            auto& msg = *ev->Get();
            AppendEnd = msg.End;
            const THeader header{msg.End.Guid.Guid, msg.End.SyncedLsn, msg.Data.size()};
            QueuedBytes += sizeof(header) + msg.Data.size();
            Tail.Insert(Tail.End(), TRope(TString(reinterpret_cast<const char*>(&header), sizeof(header))));
            Tail.Insert(Tail.End(), TRope(std::move(msg.Data)));
            Process();
        }

        void Read() {
            if (!Stopping) {
                Y_ABORT_UNLESS(!Reading);
                Reading = true;
                Process();
            }
        }

        void Process() {
            if (InFlight) {
                return;
            }
            if (Stopping) {
                return Stop();
            }
            const auto& dsk = *PDisk->Dsk;
            if (AppendEnd) {
                const bool needChunk = Chunks.empty() || Chunks.back().End == Capacity;
                const ui32 size = needChunk ? BlockSize : Min(BlockSize, Capacity - Chunks.back().End);
                if (Tail.size() >= size) {
                    InFlight = true;
                    if (needChunk) {
                        auto* reserve = NActors::NewEvent<NPDisk::TEvChunkReserve>(dsk.Owner, dsk.OwnerRound, 1, false,
                                NKikimrBlobStorage::TPDiskSpaceColor::PRE_ORANGE);
                        reserve->ReplyOnStop = true;
                        Send(PDisk->PDiskId, reserve, IEventHandle::FlagTrackDelivery);
                    } else {
                        TRope data;
                        Tail.ExtractFront(size, &data);
                        IoSize = size;
                        auto parts = MakeIntrusive<NPDisk::TEvChunkWrite::TRopeAlignedParts>(std::move(data), size);
                        Send(PDisk->PDiskId, NActors::NewEvent<NPDisk::TEvChunkWrite>(dsk.Owner, dsk.OwnerRound, Chunks.back().Id,
                                Chunks.back().End, parts, nullptr, false, NPriWrite::SyncLog, TWriteSource::SyncerTailSpill),
                                IEventHandle::FlagTrackDelivery);
                    }
                    return;
                }
                Send(Owner, NActors::NewEvent<TEvTailAppended>(*AppendEnd));
                AppendEnd.reset();
            }
            if (Reading) {
                THeader header;
                if (!FillHead(sizeof(header))) {
                    return;
                }
                Head.Begin().ExtractPlainDataAndAdvance(&header, sizeof(header));
                if (QueuedBytes < sizeof(header) || header.Size > QueuedBytes - sizeof(header) ||
                        header.Size > Max<ui32>()) {
                    return Fail(NKikimrProto::CORRUPTED);
                }
                if (!FillHead(sizeof(header) + header.Size)) {
                    return;
                }
                Head.EraseFront(sizeof(header));
                TString data = TString::Uninitialized(header.Size);
                Head.ExtractFrontPlain(data.Detach(), data.size());
                QueuedBytes -= sizeof(header) + data.size();
                Reading = false;
                Send(Owner, NActors::NewEvent<TEvTailFragment>(TSyncState(header.Guid, header.EndLsn), std::move(data)));
            }
        }

        bool FillHead(size_t size) {
            if (Head.size() >= size) {
                return true;
            }
            if (Chunks.empty()) {
                Head.Insert(Head.End(), std::move(Tail));
                if (Head.size() >= size) {
                    return true;
                }
                Fail(NKikimrProto::CORRUPTED);
                return false;
            }
            const auto& chunk = Chunks.front();
            IoSize = Min(BlockSize, chunk.End - chunk.Begin);
            Y_ABORT_UNLESS(IoSize);
            InFlight = true;
            Send(PDisk->PDiskId, NActors::NewEvent<NPDisk::TEvChunkRead>(PDisk->Dsk->Owner, PDisk->Dsk->OwnerRound,
                    chunk.Id, chunk.Begin, IoSize, NPriRead::SyncLog, nullptr), IEventHandle::FlagTrackDelivery);
            return false;
        }

        void Handle(NPDisk::TEvChunkReserveResult::TPtr& ev) {
            InFlight = false;
            const auto& msg = *ev->Get();
            if (msg.Status != NKikimrProto::OK) {
                return Fail(msg.Status);
            }
            Y_ABORT_UNLESS(msg.ChunkIds.size() == 1);
            Chunks.push_back({msg.ChunkIds.front()});
            Process();
        }

        void Handle(NPDisk::TEvChunkWriteResult::TPtr& ev) {
            InFlight = false;
            if (ev->Get()->Status != NKikimrProto::OK) {
                return Fail(ev->Get()->Status);
            }
            Chunks.back().End += IoSize;
            Process();
        }

        void Handle(NPDisk::TEvChunkReadResult::TPtr& ev) {
            InFlight = false;
            const auto& msg = *ev->Get();
            if (msg.Status != NKikimrProto::OK) {
                return Fail(msg.Status);
            }
            if (!msg.Data.IsReadable() || msg.Data.Size() != IoSize) {
                return Fail(NKikimrProto::CORRUPTED);
            }
            Head.Insert(Head.End(), TRope(msg.Data.ToString()));
            auto& chunk = Chunks.front();
            chunk.Begin += IoSize;
            if (chunk.Begin == chunk.End) {
                InFlight = true;
                auto* forget = NActors::NewEvent<NPDisk::TEvChunkForget>(PDisk->Dsk->Owner, PDisk->Dsk->OwnerRound, TVector<NKikimr::TChunkIdx>{chunk.Id});
                forget->ReplyOnStop = true;
                Send(PDisk->PDiskId, forget, IEventHandle::FlagTrackDelivery);
            } else {
                Process();
            }
        }

        void Handle(NPDisk::TEvChunkForgetResult::TPtr& ev) {
            InFlight = false;
            if (ev->Get()->Status != NKikimrProto::OK) {
                return Fail(ev->Get()->Status);
            }
            Chunks.pop_front();
            Process();
        }

        void Undelivered() {
            InFlight = false;
            Fail(NKikimrProto::ERROR);
        }

    public:
        TTailSpool(TPDiskCtxPtr pdisk, TActorId owner)
            : PDisk(std::move(pdisk))
            , Owner(owner)
            , Capacity(PDisk->Dsk->ChunkSize / PDisk->Dsk->AppendBlockSize * PDisk->Dsk->AppendBlockSize)
            , BlockSize(Min(Capacity, Max(ui32(1_MB) / PDisk->Dsk->AppendBlockSize, 1u) * PDisk->Dsk->AppendBlockSize))
        {
            Y_ABORT_UNLESS(BlockSize);
        }

        void Bootstrap() {
            Become(&TThis::State);
        }

        STRICT_STFUNC(State,
            hFunc(TEvTailAppend, Append)
            cFunc(TEvTailRead::EventType, Read)
            cFunc(TEvents::TEvPoisonPill::EventType, Stop)
            cFunc(TEvents::TEvUndelivered::EventType, Undelivered)
            hFunc(NPDisk::TEvChunkReserveResult, Handle)
            hFunc(NPDisk::TEvChunkWriteResult, Handle)
            hFunc(NPDisk::TEvChunkReadResult, Handle)
            hFunc(NPDisk::TEvChunkForgetResult, Handle)
        )
    };

} // namespace

IActor* CreateSyncerTailSpool(TPDiskCtxPtr pdiskCtx, TActorId owner) {
    return new TTailSpool(std::move(pdiskCtx), owner);
}

} // namespace NKikimr::NSyncer
