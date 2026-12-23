#include "blobstorage_synclogreader.h"
#include "blobstorage_synclogdata.h"
#include "blobstorage_synclogmsgwriter.h"
#include "blobstorage_synclogkeeper.h"
#include "blobstorage_synclogrecovery.h"
#include "blobstorage_syncloghttp.h"
#include "blobstorage_synclog_private_events.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_response.h>
#include <ydb/core/blobstorage/base/vdisk_priorities.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_SYNCLOG

using namespace NKikimrServices;
using namespace NKikimr::NSyncLog;

namespace NKikimr {
    namespace NSyncLog {

        ////////////////////////////////////////////////////////////////////////////
        // SYNC LOGIC
        ////////////////////////////////////////////////////////////////////////////
        const char *Name2Str(EReadWhatsNext w) {
            switch (w) {
                case EWnError:      return "Error";
                case EWnFullSync:   return "FullSync";
                case EWnDiskSynced: return "DiskSynced";
                case EWnMemRead:    return "MemRead";
                case EWnDiskRead:   return "DiskRead";
                default:            return "Unknown";
            }
        }

        TWhatsNextOutcome WhatsNext(const TString& logPrefix,
                                    ui64 syncedLsn,
                                    ui64 dbBirthLsn,
                                    const NSyncLog::TLogEssence *e,
                                    std::function<TString()> reportInternals,
                                    std::optional<ui64> confirmedLsnForReadAfter) {
            // Recovery establishes DbBirthLsn as the logical SyncLog base and persists it
            // through the keeper's entry point. Keep the explicit lower bound for older
            // entry points and snapshots taken before the keeper applies the recovered base.
            ui64 logStartLsn = Max(e->LogStartLsn, dbBirthLsn + 1);

            // check that syncedLsn is enough to sync from log
            if (syncedLsn + 1 < logStartLsn) {
                return TWhatsNextOutcome(EWnFullSync);
            } else if (confirmedLsnForReadAfter && syncedLsn <= *confirmedLsnForReadAfter &&
                    syncedLsn > Max(e->LastMemLsn, e->LastDiskLsn)) {
                // A captured Hull baseline can cover a gap at the end of SyncLog.
                return TWhatsNextOutcome(EWnDiskSynced);
            } else {
                if (e->MemLogEmpty && e->DiskLogEmpty) {
                    // SyncLog is empty, we can only compare LogStartLsn with syncedLsn
                    if ((syncedLsn + 1 == logStartLsn) || (syncedLsn == 0 && logStartLsn == 0)) {
                        return TWhatsNextOutcome(EWnDiskSynced);
                    } else {
                        return TWhatsNextOutcome::Error(1);
                    }
                } else {
                    // Log is not empty
                    ui64 lastLogLsn = (!e->MemLogEmpty ? e->LastMemLsn : e->LastDiskLsn);
                    ui64 firstLogLsn = 0;

                    if (!e->MemLogEmpty && !e->DiskLogEmpty) {
                        // In some weird cases DiskRecLog may be a subset of MemRecLog, so when
                        // deciding first known lsn, take minimum of two
                        firstLogLsn = std::min(e->FirstDiskLsn, e->FirstMemLsn);
                    } else if (e->MemLogEmpty) {
                        firstLogLsn = e->FirstDiskLsn;
                    } else if (e->DiskLogEmpty) {
                        firstLogLsn = e->FirstMemLsn;
                    }

                    Y_VERIFY_S(lastLogLsn != 0 && firstLogLsn <= lastLogLsn, logPrefix
                             << " firstLogLsn# " << firstLogLsn
                             << " lastLogLsn# " << lastLogLsn
                             << " " << reportInternals());

                    if (!(syncedLsn + 1 >= logStartLsn)) {
                        return TWhatsNextOutcome::Error(2);
                    }

                    if (lastLogLsn + 1 <= logStartLsn) {
                        if (syncedLsn + 1 == logStartLsn) {
                            return TWhatsNextOutcome(EWnDiskSynced);
                        } else {
                            return TWhatsNextOutcome::Error(3);
                        }
                    } else {
                        // lastLogLsn >= logStartLsn
                        if (syncedLsn == lastLogLsn) {
                            return TWhatsNextOutcome(EWnDiskSynced);
                        } else if (syncedLsn > lastLogLsn) {
                            return TWhatsNextOutcome::Error(4);
                        } else {
                            if (e->DiskLogEmpty) {
                                return TWhatsNextOutcome(EWnMemRead);
                            } else {
                                // DiskIndex is not empty
                                if (e->MemLogEmpty) {
                                    return TWhatsNextOutcome(EWnDiskRead);
                                } else {
                                    // both indexes are not empty
                                    if (syncedLsn >= Min(e->FirstMemLsn, e->LastDiskLsn)
                                        || e->FirstMemLsn == e->FirstDiskLsn) {
                                        return TWhatsNextOutcome(EWnMemRead);
                                    } else {
                                        return TWhatsNextOutcome(EWnDiskRead);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }


        ////////////////////////////////////////////////////////////////////////////
        // TSyncLogFilter
        ////////////////////////////////////////////////////////////////////////////
        struct TSyncLogFilter : private TLogoBlobFilter {
            TSyncLogFilter(const std::shared_ptr<TBlobStorageGroupInfo::TTopology> &top,
                           const TVDiskID &vdisk)
                : TLogoBlobFilter(top, vdisk)
            {}

            bool Check(const TRecordHdr *rec) const {
                return (rec->RecType != TRecordHdr::RecLogoBlob)
                    || TLogoBlobFilter::Check(rec->GetLogoBlob()->LogoBlobID());
            }
        };


        ////////////////////////////////////////////////////////////////////////////
        // TSyncLogReaderActor
        ////////////////////////////////////////////////////////////////////////////
        class TSyncLogReaderActor : public TActorBootstrapped<TSyncLogReaderActor> {
            TIntrusivePtr<TSyncLogCtx> SlCtx;
            const TVDiskIncarnationGuid VDiskIncarnationGuid;
            TEvBlobStorage::TEvVSync::TPtr Ev;
            const TActorId ParentId;
            const TActorId KeeperId;
            const TVDiskID SelfVDiskId;
            const TVDiskID SourceVDisk;
            TSyncLogSnapshotPtr SnapPtr;
            TLz4FragmentWriter FragmentWriter;
            TSyncLogFilter Filter;
            TDiskRecLogSnapshot::TIndexRecIterator DiskIt;
            ui64 LastLsn;
            ui32 DiskReads;
            const ui64 DbBirthLsn;
            ui64 GenerationStartLsn;
            const TInstant Now;

            friend class TActorBootstrapped<TSyncLogReaderActor>;

            void Bootstrap(const TActorContext &ctx) {
                Become(&TThis::StateInitFunc);
                const auto* request = Ev->Get();
                const ui32 orderNumber = SlCtx->VCtx->Top->GetOrderNumber(TVDiskIdShort(SourceVDisk));
                ctx.Send(KeeperId, NActors::NewEvent<TEvSyncLogSnapshot>(orderNumber, request->GetReadCursor().SyncedLsn,
                        request->Record.HasReadAfter()));
            }

            void Finish(const TActorContext &ctx,
                        NKikimrProto::EReplyStatus status,
                        ui64 lsn,
                        bool finished) {
                YDB_LOG_DEBUG_CTX(ctx, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "SYNCLOG REPLY: SourceVDisk# %s guid# %" PRIu64 " lsn# %" PRIu64, SourceVDisk.ToString().data(), static_cast<ui64>(VDiskIncarnationGuid), lsn));

                auto result = std::make_unique<TEvBlobStorage::TEvVSyncResult>(status, SelfVDiskId,
                    TSyncState(VDiskIncarnationGuid, lsn), finished, SlCtx->VCtx->GetOutOfSpaceState().GetLocalStatusFlags(),
                    Now, SlCtx->IFaceMonGroup.SyncReadResMsgsPtr(), nullptr, Ev->GetChannel());
                result->Record.SetGenerationStartLsn(GenerationStartLsn);
                if (const auto& record = Ev->Get()->Record; record.HasReadAfter()) {
                    *result->Record.MutableReadAfter() = record.GetReadAfter();
                }
                if (DiskReads) {
                    NKikimrBlobStorage::TEvVSyncResult::TStat *stat = nullptr;
                    stat = result->Record.MutableStat();
                    stat->SetDiskReads(DiskReads);
                }
                if (FragmentWriter.GetSize()) {
                    FragmentWriter.Finish(result->Record.MutableData());
                }

                // Queue the unlock before the peer can issue its next read.
                ctx.Send(ParentId, NActors::NewEvent<TEvSyncLogReadFinished>(SourceVDisk));
                SendVDiskResponse(ctx, Ev->Sender, result.release(), Ev->Cookie, SlCtx->VCtx, {});
                Die(ctx);
            }

            void Handle(TEvSyncLogSnapshotResult::TPtr &ev, const TActorContext &ctx) {
                SnapPtr = ev->Get()->SnapshotPtr;
                ProcessReadRequest(ctx);
            }

            static TString InternalsToString(const TEvBlobStorage::TEvVSync *ev,
                                            const TSyncLogSnapshot *slSnap,
                                            ui64 dbBirthLsn)
            {
                const NKikimrBlobStorage::TEvVSync &record = ev->Record;
                TStringStream str;
                str << "syncState# " << SyncStateFromSyncState(record.GetSyncState()).ToString();
                if (record.HasReadAfter()) {
                    str << " readAfter# " << ev->GetReadCursor().ToString();
                }
                str << " dbBirthLsn# " << dbBirthLsn
                    << " boundaries# " << slSnap->BoundariesToString()
                    << " sourceVDisk# " << VDiskIDFromVDiskID(record.GetSourceVDiskID())
                    << " targetVDisk# " << VDiskIDFromVDiskID(record.GetTargetVDiskID());
                return str.Str();
            }

            void ProcessErrorOutcome(const TActorContext &ctx, const TWhatsNextOutcome &wno) {
                ++SlCtx->CountersMonGroup.ReplyError();
                {
                    // verbose error notification
                    TStringStream str;
                    str << "SYNCLOG LOGIC ERROR: " << wno.Explanation
                        << " " << InternalsToString(Ev->Get(), SnapPtr.Get(), DbBirthLsn);
                    YDB_LOG_ERROR_CTX(ctx, str.Str());
                    // Y_ABORT("%s", str.Str().data()); // TODO(alexvru): fix logic
                }
                Finish(ctx, NKikimrProto::ERROR, 0, true);
            }

            void ProcessFullSyncOutcome(const TActorContext &ctx, const TWhatsNextOutcome &wno) {
                Y_UNUSED(wno);
                YDB_LOG_WARN_CTX(ctx, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "Handle(TEvSyncLogRead): FULL_RECOVER(no data); %s", InternalsToString(Ev->Get(), SnapPtr.Get(), DbBirthLsn).data()));
                ++SlCtx->CountersMonGroup.FullRecovery();
                Finish(ctx, NKikimrProto::NODATA, DbBirthLsn, true);
            }

            void ProcessGoodOutcome(const TActorContext &ctx,
                                    const TWhatsNextOutcome &wno,
                                    ui64 syncedLsn) {
                ++SlCtx->CountersMonGroup.NormalSync();
                YDB_LOG_DEBUG_CTX(ctx, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "Handle(TEvSyncLogRead): OK; whatsNext# %s %s", Name2Str(wno.WhatsNext), InternalsToString(Ev->Get(), SnapPtr.Get(), DbBirthLsn).data()));

                switch (wno.WhatsNext) {
                    case EWnDiskSynced:
                        Finish(ctx, NKikimrProto::ALREADY, syncedLsn, true);
                        break;
                    case EWnMemRead:
                        // get data from log
                        LastLsn = syncedLsn;
                        ReadFromMemory(ctx);
                        break;
                    case EWnDiskRead:
                        // get data from log
                        LastLsn = syncedLsn;
                        ReadFromDisk(ctx);
                        break;
                    default:
                        Y_ABORT("Unexpected value# %d", int(wno.WhatsNext));
                }
            }

            void ProcessReadRequest(const TActorContext &ctx) {
                const NKikimrBlobStorage::TEvVSync &record = Ev->Get()->Record;
                const ui64 syncedLsn = Ev->Get()->GetReadCursor().SyncedLsn;

                // logic (what to do next)
                TLogEssence e {};
                SnapPtr->FillInLogEssence(&e);
                const auto confirmedLsnForReadAfter = record.HasReadAfter()
                    ? std::optional(SlCtx->LsnMngr->GetConfirmedLsnForSyncLog()) : std::nullopt;
                auto ri = std::bind(InternalsToString, Ev->Get(), SnapPtr.Get(), DbBirthLsn);
                TWhatsNextOutcome wno = WhatsNext(SlCtx->VCtx->VDiskLogPrefix, syncedLsn, DbBirthLsn, &e, ri,
                        confirmedLsnForReadAfter);

                // process outcome
                if (wno.WhatsNext == EWnError) {
                    ProcessErrorOutcome(ctx, wno);
                } else if (wno.WhatsNext == EWnFullSync) {
                    ProcessFullSyncOutcome(ctx, wno);
                } else {
                    ProcessGoodOutcome(ctx, wno, syncedLsn);
                }
            }

            // returns true if continue, false otherwise
            bool ProcessRecord(const TRecordHdr *hdr) {
                if (hdr->Lsn > LastLsn) {
                    if (Filter.Check(hdr)) {
                        size_t hdrSize = hdr->GetSize();
                        if ((FragmentWriter.GetSize() + hdrSize) < SlCtx->MaxResponseSize)
                            FragmentWriter.Push(hdr, hdrSize);
                        else
                            return false;
                    }
                    LastLsn = hdr->Lsn;
                }
                return true;
            }

            void ReadFromMemory(const TActorContext &ctx) {
                // start from already synced lsn + 1
                TMemRecLogSnapshot::TIterator it(SnapPtr->MemSnapPtr);
                it.Seek(LastLsn + 1);

                bool cont = true;
                while (it.Valid() && cont) {
                    const TRecordHdr *hdr = it.Get();
                    cont = ProcessRecord(hdr);
                    it.Next();
                }
                bool finished = cont && !it.Valid();
                Finish(ctx, NKikimrProto::OK, LastLsn, finished);
            }

            void ReadFromDisk(const TActorContext &ctx) {
                // make iterator
                DiskIt = TDiskRecLogSnapshot::TIndexRecIterator(SnapPtr->DiskSnapPtr);
                DiskIt.Seek(LastLsn + 1);
                // start reading
                Become(&TThis::StateReadFunc);
                NextReadChunkOp(ctx);
            }

            void NextReadChunkOp(const TActorContext &ctx) {
                if (!DiskIt.Valid()) {
                    ReadFromMemory(ctx);
                } else {
                    std::pair<ui32, const TDiskIndexRecord *> p = DiskIt.Get();
                    ui32 chunkIdx = p.first;
                    const TDiskIndexRecord *idxRec = p.second;

                    const ui32 offs = idxRec->OffsetInPages * SnapPtr->AppendBlockSize;
                    const ui32 size = idxRec->PagesNum * SnapPtr->AppendBlockSize;
                    // monitoring
                    ++SlCtx->CountersMonGroup.ReadsFromDisk();
                    SlCtx->CountersMonGroup.ReadsFromDiskBytes() += size;
                    DiskReads++;
                    // send read request
                    ctx.Send(SlCtx->PDiskCtx->PDiskId,
                             NActors::NewEvent<NPDisk::TEvChunkRead>(SlCtx->PDiskCtx->Dsk->Owner, SlCtx->PDiskCtx->Dsk->OwnerRound,
                                                      chunkIdx, offs, size,
                                                      NPriRead::SyncLog, nullptr));
                }
            }

            void Handle(NPDisk::TEvChunkReadResult::TPtr &ev, const TActorContext &ctx) {
                // FIXME: optimize, batch reads; use Db->RecommendedReadSize
                CHECK_PDISK_RESPONSE_READABLE(SlCtx->VCtx, ev, ctx);

                Y_VERIFY_S(DiskIt.Valid(), SlCtx->VCtx->VDiskLogPrefix);
                std::pair<ui32, const TDiskIndexRecord *> p = DiskIt.Get();
                ui32 chunkIdx = p.first;
                const TDiskIndexRecord *idxRec = p.second;
                auto msg = ev->Get();
                const TBufferWithGaps &readData = ev->Get()->Data;
                Y_VERIFY_S(chunkIdx == msg->ChunkIdx &&
                         idxRec->OffsetInPages * SnapPtr->AppendBlockSize == msg->Offset &&
                         idxRec->PagesNum * SnapPtr->AppendBlockSize == readData.Size(),
                    SlCtx->VCtx->VDiskLogPrefix
                    << "SyncLog read command failed: chunkIdx# " << chunkIdx
                    <<" msgChunkIdx# " << msg->ChunkIdx << " OffsetInPages# " << idxRec->OffsetInPages
                    << " appendBlockSize# " << SnapPtr->AppendBlockSize << " msgOffset# " << msg->Offset
                    << " PagesNum# " << idxRec->PagesNum << " readDataSize# " << ui32(readData.Size()));

                // process all pages
                for (ui32 pi = 0; pi < idxRec->PagesNum; pi++) {
                    const TSyncLogPage *page = nullptr;
                    page = readData.DataPtr<const TSyncLogPage>(pi * SnapPtr->AppendBlockSize,
                                                                SnapPtr->AppendBlockSize);

                    // process through one page
                    TSyncLogPageROIterator hi(page);
                    hi.SeekToFirst();
                    bool cont = true;
                    while (hi.Valid() && cont) {
                        const TRecordHdr *hdr = hi.Get();
                        cont = ProcessRecord(hdr);
                        hi.Next();
                    }

                    if (!cont) {
                        // message is filled, terminate
                        Finish(ctx, NKikimrProto::OK, LastLsn, false);
                        return;
                    }
                }

                // all pages have been processed
                DiskIt.Next();
                NextReadChunkOp(ctx);
            }

            void HandlePoison(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
                Y_UNUSED(ev);
                Die(ctx);
            }

            STRICT_STFUNC(StateInitFunc,
                HFunc(TEvSyncLogSnapshotResult, Handle)
                HFunc(TEvents::TEvPoisonPill, HandlePoison)
            )

            STRICT_STFUNC(StateReadFunc,
                HFunc(NPDisk::TEvChunkReadResult, Handle)
                HFunc(TEvents::TEvPoisonPill, HandlePoison)
            )

            PDISK_TERMINATE_STATE_FUNC_DEF;

        public:
            static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
                return NKikimrServices::TActivity::BS_SYNCLOG_READER;
            }

            TSyncLogReaderActor(
                    const TIntrusivePtr<TSyncLogCtx> &slCtx,
                    const TVDiskIncarnationGuid vdiskIncarnationGuid,
                    TEvBlobStorage::TEvVSync::TPtr &ev,
                    const TActorId &parentId,
                    const TActorId &keeperId,
                    const TVDiskID &selfVDiskId,
                    const TVDiskID &sourceVDisk,
                    ui64 dbBirthLsn,
                    ui64 generationStartLsn,
                    TInstant now)
                : TActorBootstrapped<TSyncLogReaderActor>()
                , SlCtx(slCtx)
                , VDiskIncarnationGuid(vdiskIncarnationGuid)
                , Ev(ev)
                , ParentId(parentId)
                , KeeperId(keeperId)
                , SelfVDiskId(selfVDiskId)
                , SourceVDisk(sourceVDisk)
                , SnapPtr()
                , FragmentWriter()
                , Filter(SlCtx->VCtx->Top, sourceVDisk)
                , DiskIt()
                , LastLsn(0)
                , DiskReads(0)
                , DbBirthLsn(dbBirthLsn)
                , GenerationStartLsn(generationStartLsn)
                , Now(now)
            {}
        };

        ////////////////////////////////////////////////////////////////////////////
        // CreateSyncLogReaderActor
        ////////////////////////////////////////////////////////////////////////////
        IActor* CreateSyncLogReaderActor(
            const TIntrusivePtr<TSyncLogCtx> &slCtx,
            const TVDiskIncarnationGuid vdiskIncarnationGuid,
            TEvBlobStorage::TEvVSync::TPtr &ev,
            const TActorId &parentId,
            const TActorId &keeperId,
            const TVDiskID &selfVDiskId,
            const TVDiskID &sourceVDisk,
            ui64 dbBirthLsn,
            ui64 generationStartLsn,
            TInstant now)
        {
            return new TSyncLogReaderActor(slCtx, vdiskIncarnationGuid, ev, parentId, keeperId,
                selfVDiskId, sourceVDisk, dbBirthLsn, generationStartLsn, now);
        }


    } // NSyncLog
} // NKikimr
