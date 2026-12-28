#include "restore_corrupted_blob_actor.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_heap_it.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_VDISK_SCRUB

namespace NKikimr {

    class TRestoreCorruptedBlobActor : public TActorBootstrapped<TRestoreCorruptedBlobActor> {
        const TActorId SkeletonId;
        const TIntrusivePtr<TBlobStorageGroupInfo> Info;
        const TIntrusivePtr<TVDiskContext> VCtx;
        const TString& LogPrefix;
        const TPDiskCtxPtr PDiskCtx;
        const TIntrusivePtr<TVDiskConfig> VCfg;
        const TInstant Deadline;
        std::vector<TEvRecoverBlobResult::TItem> Items;
        const bool WriteRestoredParts;
        const bool ReportNonrestoredParts;
        const TActorId Sender;
        const ui64 Cookie;
        bool AllQueriesDone = false;
        ui32 ReadsPending = 0;
        ui32 WritesPending = 0;
        std::vector<ui32> WritesPendingPerItem;
        std::optional<THullDsSnap> Snap;

        enum {
            EvIssueQuery = EventSpaceBegin(TEvents::ES_PRIVATE),
        };
        struct TEvIssueQuery : TEventLocal<TEvIssueQuery, EvIssueQuery> {};

        struct TReadCmd {
            TDiskPart Location;
            TEvRestoreCorruptedBlobResult::TItem *Item;
            NMatrix::TVectorType Parts;
            TLogoBlobID HugeBlobId;
            bool IsRangeRetry = false;

            TReadCmd(TDiskPart location, TEvRestoreCorruptedBlobResult::TItem *item, NMatrix::TVectorType parts,
                    TLogoBlobID hugeBlobId, bool isRangeRetry = false)
                : Location(location)
                , Item(item)
                , Parts(parts)
                , HugeBlobId(hugeBlobId)
                , IsRangeRetry(isRangeRetry)
            {}
        };

        // PDisk cookies point to these commands, and range retries may append commands while reads are in flight.
        std::deque<TReadCmd> ReadQ;

        struct TDataExtractorMerger {
            std::deque<TReadCmd>& ReadQ;
            const TBlobStorageGroupType GType;
            TEvRestoreCorruptedBlobResult::TItem *Item = nullptr;

            static constexpr bool HaveToMergeData() { return true; }

            void Begin(TEvRestoreCorruptedBlobResult::TItem *item) {
                Item = item;
            }

            void AddFromSegment(const TMemRecLogoBlob& memRec, const TDiskPart *outbound, const TKeyLogoBlob& key,
                    ui64 /*circaLsn*/, const void* /*sst*/) {
                const NMatrix::TVectorType local = memRec.GetLocalParts(GType);
                if (local.Empty()) {
                    return;
                }
                // Metadata-only parts have no payload to read from PDisk.
                for (ui32 i = local.FirstPosition(); i != local.GetSize(); i = local.NextPosition(i)) {
                    const TLogoBlobID partId(key.LogoBlobID(), i + 1);
                    if (!GType.PartSize(partId)) {
                        Item->SetPartData(partId, TRope());
                    }
                }
                TDiskDataExtractor extr;
                memRec.GetDiskData(&extr, outbound);
                switch (extr.BlobType) {
                    case TBlobType::DiskBlob:
                        ReadQ.emplace_back(extr.SwearOne(), Item, local, TLogoBlobID());
                        break;

                    case TBlobType::HugeBlob:
                    case TBlobType::ManyHugeBlobs:
                        for (ui32 i = local.FirstPosition(); i != local.GetSize(); i = local.NextPosition(i), ++extr.Begin) {
                            const TLogoBlobID partId(key.LogoBlobID(), i + 1);
                            ReadQ.emplace_back(*extr.Begin, Item, NMatrix::TVectorType::MakeOneHot(i,
                                local.GetSize()), partId);
                        }
                        break;

                    case TBlobType::MemBlob:
                        Y_ABORT();
                }
            }

            void AddFromFresh(const TMemRecLogoBlob& memRec, const TRope *data, const TKeyLogoBlob& key, ui64 /*lsn*/) {
                if (data) {
                    const NMatrix::TVectorType local = memRec.GetLocalParts(GType);
                    TDiskBlob blob(data, local, GType, key.LogoBlobID());
                    for (auto it = blob.begin(); it != blob.end(); ++it) {
                        Item->SetPartData(TLogoBlobID(key.LogoBlobID(), it.GetPartId()), it.GetPart());
                    }
                } else {
                    // process possible on-disk huge blob stored in fresh segment
                    AddFromSegment(memRec, nullptr, key, Max<ui64>(), nullptr);
                }
            }
        };

    public:
        TRestoreCorruptedBlobActor(TActorId skeletonId, TEvRestoreCorruptedBlob::TPtr& ev,
                TIntrusivePtr<TBlobStorageGroupInfo> info, TIntrusivePtr<TVDiskContext> vctx,
                TPDiskCtxPtr pdiskCtx, TIntrusivePtr<TVDiskConfig> vcfg)
            : SkeletonId(skeletonId)
            , Info(std::move(info))
            , VCtx(std::move(vctx))
            , LogPrefix(VCtx->VDiskLogPrefix)
            , PDiskCtx(std::move(pdiskCtx))
            , VCfg(std::move(vcfg))
            , Deadline(ev->Get()->Deadline)
            , WriteRestoredParts(ev->Get()->WriteRestoredParts)
            , ReportNonrestoredParts(ev->Get()->ReportNonrestoredParts)
            , Sender(ev->Sender)
            , Cookie(ev->Cookie)
        {
            auto& items = ev->Get()->Items;
            Items.reserve(items.size());
            for (auto& item : items) {
                Items.push_back(std::move(item));
            }
            WritesPendingPerItem.resize(Items.size());
        }

        template<typename T>
        void VisitPartRanges(const TReadCmd& cmd, T&& callback) {
            const auto& item = *cmd.Item;
            ui32 dataSize = 0;
            for (ui8 partIdx : cmd.Parts) {
                dataSize += Info->Type.PartSize(TLogoBlobID(item.BlobId, partIdx + 1));
            }
            ui32 offset = 0;
            TDiskBlob::DeriveBlobHeaderMode(dataSize, cmd.Location.Size, &offset);
            for (ui8 partIdx : cmd.Parts) {
                const TLogoBlobID partId(item.BlobId, partIdx + 1);
                const ui32 partSize = Info->Type.PartSize(partId);
                callback(partId, partSize, offset);
                offset += partSize;
            }
        }

        void IssueRead(TReadCmd& cmd) {
            YDB_LOG_DEBUG(VDISKP(LogPrefix, "sending read to PDisk"),
                {"marker", "VDS18"},
                {"selfId", SelfId()},
                {"location", cmd.Location},
                {"blobId", cmd.Item->BlobId},
                {"parts", cmd.Parts});
            auto msg = NActors::MakeEventUnique<NPDisk::TEvChunkRead>(PDiskCtx->Dsk->Owner, PDiskCtx->Dsk->OwnerRound,
                cmd.Location.ChunkIdx, cmd.Location.Offset, cmd.Location.Size, NPriRead::HullLow, &cmd);
            msg->BlobId = cmd.HugeBlobId;
            Send(PDiskCtx->PDiskId, msg.release());
            ++ReadsPending;
        }

        void RetryReadParts(TReadCmd& cmd) {
            const auto available = cmd.Item->GetAvailableParts();
            VisitPartRanges(cmd, [&](const TLogoBlobID& partId, ui32 partSize, ui32 offset) {
                const ui32 partIdx = partId.PartId() - 1;
                if (partSize && !available.Get(partIdx)) {
                    const TDiskPart location(cmd.Location.ChunkIdx, cmd.Location.Offset + offset, partSize);
                    ReadQ.emplace_back(location, cmd.Item, NMatrix::TVectorType::MakeOneHot(partIdx, cmd.Parts.GetSize()),
                        TLogoBlobID(), true);
                    IssueRead(ReadQ.back());
                }
            });
        }

        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_RESTORE_CORRUPTED_BLOB_ACTOR;
        }

        void Bootstrap() {
            YDB_LOG_DEBUG(VDISKP(LogPrefix, "bootstrapping TRestoreCorruptedBlobActor"),
                {"marker", "VDS09"},
                {"selfId", SelfId()});
            Send(SkeletonId, NActors::NewEvent<TEvTakeHullSnapshot>(false));
            Become(&TThis::StateFunc, Deadline, NActors::NewEvent<TEvents::TEvWakeup>());
        }

        void Handle(TEvTakeHullSnapshotResult::TPtr ev) {
            Snap.emplace(std::move(ev->Get()->Snap));
            Snap->BlocksSnap.Destroy();
            Snap->BarriersSnap.Destroy();
            using TLevelIndexSnapshot = NKikimr::TLevelIndexSnapshot<TKeyLogoBlob, TMemRecLogoBlob>;
            TLevelIndexSnapshot::TForwardIterator iter(Snap->HullCtx, &Snap->LogoBlobsSnap);
            TDataExtractorMerger merger{ReadQ, Info->Type};
            for (auto& item : Items) {
                merger.Begin(&item);
                if (!iter.PutExactToMerger(item.BlobId, &merger)) {
                    item.Status = NKikimrProto::ERROR;
                }
            }

            // filter out commands with no new parts and known-corrupted huge parts; inline records may have healthy siblings
            auto remove = [](const TReadCmd& item) {
                return item.Item->GetAvailableParts().IsSupersetOf(item.Parts)
                    || (item.HugeBlobId && item.Location.Includes(item.Item->CorruptedPart));
            };
            ReadQ.erase(std::remove_if(ReadQ.begin(), ReadQ.end(), remove), ReadQ.end());

            if (ReadQ.empty()) { // nothing to read, issue restore queries
                Snap.reset();
                IssueQuery();
            } else { // some data to read, generate reads
                for (auto& cmd : ReadQ) {
                    IssueRead(cmd);
                }
            }
        }

        void Handle(NPDisk::TEvChunkReadResult::TPtr ev) {
            Y_VERIFY_S(ReadsPending, VCtx->VDiskLogPrefix);
            --ReadsPending;

            auto *msg = ev->Get();
            TReadCmd *cmd = static_cast<TReadCmd*>(msg->Cookie);
            auto& item = *cmd->Item;
            if (msg->Status == NKikimrProto::OK) {
                if (msg->Data.IsReadable()) {
                    TRope rope(msg->Data.ToString());
                    TDiskBlob blob(&rope, cmd->Parts, Info->Type, item.BlobId);
                    for (auto it = blob.begin(); it != blob.end(); ++it) {
                        item.SetPartData(TLogoBlobID(item.BlobId, it.GetPartId()), it.GetPart());
                    }
                } else if (!cmd->HugeBlobId) {
                    VisitPartRanges(*cmd, [&](const TLogoBlobID& partId, ui32 partSize, ui32 offset) {
                        if (partSize && msg->Data.IsReadable(offset, partSize)) {
                            item.SetPartData(partId, TRope(msg->Data.Substr(offset, partSize)));
                        }
                    });
                }
                const NMatrix::TVectorType& avail = item.GetAvailableParts();
                if (item.Status == NKikimrProto::UNKNOWN && avail.IsSupersetOf(item.Needed)) {
                    item.Status = NKikimrProto::OK; // item has been fully read from local sources
                    if (WriteRestoredParts && (cmd->IsRangeRetry || !msg->Data.IsReadable())) {
                        IssueWrite(item, cmd->Item - Items.data());
                    }
                }
            }
            if (msg->Status == NKikimrProto::CORRUPTED && !cmd->HugeBlobId && !cmd->IsRangeRetry) {
                RetryReadParts(*cmd);
            }
            if (msg->Status != NKikimrProto::OK || !msg->Data.IsReadable()) {
                YDB_LOG_WARN(VDISKP(LogPrefix, "failed to read data from PDisk"),
                    {"marker", "VDS26"},
                    {"selfId", SelfId()},
                    {"location", cmd->Location},
                    {"blobId", cmd->Item->BlobId},
                    {"parts", cmd->Parts},
                    {"status", msg->Status});
            }

            if (!ReadsPending) {
                Snap.reset();
                IssueQuery();
            }
        }

        void IssueQuery() {
            YDB_LOG_DEBUG(VDISKP(LogPrefix, "IssueQuery"),
                {"marker", "VDS00"},
                {"selfId", SelfId()});

            std::unique_ptr<TEvRecoverBlob> ev;
            for (size_t i = 0; i < Items.size(); ++i) {
                const auto& item = Items[i];
                if (item.Status == NKikimrProto::UNKNOWN) {
                    if (!ev) {
                        ev.reset(NActors::NewEvent<TEvRecoverBlob>());
                        ev->Deadline = Deadline;
                    }
                    ev->Items.emplace_back(item.BlobId, TStackVec<TRope, 8>(item.Parts), item.PartsMask, item.Needed, TDiskPart(), i);
                    YDB_LOG_DEBUG(VDISKP(LogPrefix, "IssueQuery item"),
                        {"marker", "VDS17"},
                        {"selfId", SelfId()},
                        {"blobId", item.BlobId},
                        {"partsMask", item.PartsMask},
                        {"needed", item.Needed});
                }
            }
            if (ev) {
                Send(SkeletonId, ev.release());
            } else {
                AllQueriesDone = true;
                TryToComplete();
            }
        }

        void TryToComplete() {
            if (AllQueriesDone && (!WriteRestoredParts || !WritesPending)) {
                PassAway();
            }
        }

        void Handle(TEvRecoverBlobResult::TPtr ev) {
            YDB_LOG_DEBUG(VDISKP(LogPrefix, "Handle(TEvRecoverBlobResult)"),
                {"marker", "VDS24"},
                {"selfId", SelfId()});

            for (auto& item : ev->Get()->Items) {
                auto& myItem = Items[item.Cookie];
                Y_VERIFY_S(myItem.Status == NKikimrProto::UNKNOWN, VCtx->VDiskLogPrefix);
                myItem.Parts = std::move(item.Parts);
                myItem.PartsMask = item.PartsMask;
                myItem.Keep |= item.Keep;
                myItem.DoNotKeep |= item.DoNotKeep;
                if (item.Status != NKikimrProto::NODATA) { // we keep trying to fetch NODATA's till deadline
                    myItem.Status = item.Status;
                    if (myItem.Status == NKikimrProto::OK && WriteRestoredParts) {
                        IssueWrite(myItem, item.Cookie);
                    }
                }
                YDB_LOG_DEBUG(VDISKP(LogPrefix, "Handle(TEvRecoverBlobResult) item"),
                    {"marker", "VDS43"},
                    {"selfId", SelfId()},
                    {"blobId", item.BlobId},
                    {"status", item.Status},
                    {"partsMask", item.PartsMask});
            }
            for (const auto& item : Items) {
                if (item.Status == NKikimrProto::UNKNOWN) {
                    return Schedule(TDuration::Seconds(5), NActors::NewEvent<TEvIssueQuery>());
                }
            }
            IssueQuery();
        }

        void IssueWrite(TEvRestoreCorruptedBlobResult::TItem& item, ui64 index) {
            const TVDiskID& vdiskId = Info->GetVDiskId(VCtx->ShortSelfVDisk);
            for (ui32 i = item.Needed.FirstPosition(); i != item.Needed.GetSize(); i = item.Needed.NextPosition(i)) {
                const TLogoBlobID blobId(item.BlobId, i + 1);
                const TRope& buffer = item.GetPartData(blobId);
                Y_VERIFY_S(buffer.size() == Info->Type.PartSize(blobId), VCtx->VDiskLogPrefix);
                Y_VERIFY_S(WriteRestoredParts, VCtx->VDiskLogPrefix);
                auto ev = std::make_unique<TEvBlobStorage::TEvVPut>(blobId, buffer, vdiskId, true, &index, Deadline,
                    NKikimrBlobStorage::EPutHandleClass::AsyncBlob, VCfg->BlobHeaderMode == EBlobHeaderMode::XXH3_64BIT_HEADER, TWriteSource::RestoredCorruptedBlob);
                ev->RewriteBlob = true;
                Send(SkeletonId, ev.release());
                ++WritesPending;
                ++WritesPendingPerItem[index];
            }
        }

        void Handle(TEvBlobStorage::TEvVPutResult::TPtr ev) {
            YDB_LOG_DEBUG(VDISKP(LogPrefix, "received TEvVPutResult"),
                {"marker", "VDS37"},
                {"selfId", SelfId()},
                {"msg", ev->Get()->ToString()});
            Y_VERIFY_S(WritesPending, VCtx->VDiskLogPrefix);
            --WritesPending;
            const auto& record = ev->Get()->Record;
            Y_VERIFY_S(WritesPendingPerItem[record.GetCookie()], VCtx->VDiskLogPrefix);
            --WritesPendingPerItem[record.GetCookie()];
            auto& item = Items[record.GetCookie()];
            switch (record.GetStatus()) {
                case NKikimrProto::RACE:
                case NKikimrProto::ERROR:
                case NKikimrProto::OUT_OF_SPACE:
                case NKikimrProto::VDISK_ERROR_STATE:
                    YDB_LOG_ERROR(VDISKP(LogPrefix, "failed to restore blob"),
                        {"marker", "VDS10"},
                        {"selfId", SelfId()},
                        {"msg", ev->Get()->ToString()});
                    if (item.Status == NKikimrProto::OK) {
                        item.Status = NKikimrProto::ERROR;
                    }
                    break;

                case NKikimrProto::DEADLINE:
                    item.Status = NKikimrProto::DEADLINE;
                    break;

                case NKikimrProto::OK: // keep item status untouched
                    break;

                default:
                    Y_FAIL_S("unexpected TEvVPutResult status TEvVPutResult# " << ev->Get()->ToString());
            }
            TryToComplete();
        }

        void PassAway() override {
            YDB_LOG_DEBUG(VDISKP(LogPrefix, "TRestoreCorruptedBlobActor terminating"),
                {"marker", "VDS15"},
                {"selfId", SelfId()});
            ReduceStatus(NKikimrProto::ERROR);

            if (ReportNonrestoredParts) {
                std::vector<TEvNonrestoredCorruptedBlobNotify::TItem> nonrestoredItems;
                for (const auto& item : Items) {
                    if (item.Status != NKikimrProto::OK) {
                        nonrestoredItems.emplace_back(item.BlobId, item.Needed, item.CorruptedPart);
                    }
                }
                if (!nonrestoredItems.empty()) {
                    Send(SkeletonId, NActors::NewEvent<TEvNonrestoredCorruptedBlobNotify>(std::move(nonrestoredItems)));
                }
            }

            Send(Sender, NActors::NewEvent<TEvRestoreCorruptedBlobResult>(std::move(Items)), 0, Cookie);
            TActorBootstrapped::PassAway();
        }

        void HandleWakeup() {
            ReduceStatus(NKikimrProto::DEADLINE);
            PassAway();
        }

        void ReduceStatus(NKikimrProto::EReplyStatus status) {
            for (size_t i = 0; i < Items.size(); ++i) {
                auto& item = Items[i];
                // an item is not restored until all its parts are written, and an overloaded VDisk may postpone the writes
                if (item.Status == NKikimrProto::UNKNOWN || (item.Status == NKikimrProto::OK && WritesPendingPerItem[i])) {
                    item.Status = status;
                }
            }
        }

        STRICT_STFUNC(StateFunc,
            hFunc(TEvTakeHullSnapshotResult, Handle);
            hFunc(NPDisk::TEvChunkReadResult, Handle);
            hFunc(TEvRecoverBlobResult, Handle);
            cFunc(EvIssueQuery, IssueQuery);
            hFunc(TEvBlobStorage::TEvVPutResult, Handle);
            cFunc(TEvents::TSystem::Poison, PassAway);
            cFunc(TEvents::TSystem::Wakeup, HandleWakeup);
        )
    };

    IActor *CreateRestoreCorruptedBlobActor(TActorId skeletonId, TEvRestoreCorruptedBlob::TPtr& ev,
            TIntrusivePtr<TBlobStorageGroupInfo> info, TIntrusivePtr<TVDiskContext> vctx,
            TPDiskCtxPtr pdiskCtx, TIntrusivePtr<TVDiskConfig> vcfg) {
        return new TRestoreCorruptedBlobActor(skeletonId, ev, std::move(info), std::move(vctx), std::move(pdiskCtx),
            std::move(vcfg));
    }

} // NKikimr
