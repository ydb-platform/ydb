#include "blobstorage_syncer_localwriter.h"
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgreader.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgwriter.h>

#include <deque>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BS_SYNCER

namespace NKikimr {

    TEvLocalSyncData::TEvLocalSyncData(const TVDiskID &vdisk, const TSyncState &syncState, const TString &data)
        : VDiskID(vdisk)
        , SyncState(syncState)
        , Data(data)
    {}

    TString TEvLocalSyncData::Serialize() const {
        TStringStream str;
        Serialize(str);
        return str.Str();
    }

    void TEvLocalSyncData::Serialize(IOutputStream &s) const {
        VDiskID.Serialize(s);
        SyncState.Serialize(s);
        ui32 size = Data.size();
        s.Write(&size, sizeof(size));
        s.Write(Data.data(), size);
    }

    bool TEvLocalSyncData::Deserialize(IInputStream &s) {
        if (!VDiskID.Deserialize(s))
            return false;
        if (!SyncState.Deserialize(s))
            return false;
        ui32 size = 0;
        if (s.Load(&size, sizeof(size)) != sizeof(size))
            return false;
        TVector<char> array;
        array.resize(size);
        if (s.Load(&array[0], size) != size)
            return false;
        Data.assign(&array[0], size);
        return true;
    }

    template <class TKey, class TMemRec>
    void SqueezeAppendixVec(typename TFreshAppendix<TKey, TMemRec>::TVec &vec) {
        if (!vec)
            return;

        std::sort(vec.begin(), vec.end());
        TKey key = vec[0].GetKey();
        size_t uniqueKeys = 1;
        // count uniq tablets
        for (size_t i = 0; i < vec.size(); ++i) {
            const auto &rec = vec[i];
            if (!(key == rec.GetKey())) {
                key = rec.GetKey();
                ++uniqueKeys;
            }
        }
        // reserve
        typename TFreshAppendix<TKey, TMemRec>::TVec squeezed;
        squeezed.reserve(uniqueKeys);
        // squeeze
        key = vec[0].GetKey();
        TMemRec memRec = vec[0].GetMemRec();
        for (size_t i = 0; i < vec.size(); ++i) {
            const auto &rec = vec[i];
            if (!(key == rec.GetKey())) {
                squeezed.emplace_back(key, memRec);
                key = rec.GetKey();
                memRec = rec.GetMemRec();
            } else {
                memRec.Merge(rec.GetMemRec(), key, false, {});
            }
        }
        squeezed.emplace_back(key, memRec);
        vec.swap(squeezed);
    }

    void TEvLocalSyncData::Squeeze(TFreshAppendixLogoBlobs::TVec &vec) {
        SqueezeAppendixVec<TKeyLogoBlob, TMemRecLogoBlob>(vec);
    }

    void TEvLocalSyncData::Squeeze(TFreshAppendixBlocks::TVec &vec) {
        SqueezeAppendixVec<TKeyBlock, TMemRecBlock>(vec);
    }

    void TEvLocalSyncData::Squeeze(TFreshAppendixBarriers::TVec &vec) {
        SqueezeAppendixVec<TKeyBarrier, TMemRecBarrier>(vec);
    }

    void TEvLocalSyncData::UnpackData(const TIntrusivePtr<TVDiskContext> &vctx) {
        Extracted.Clear();

        TFreshAppendixLogoBlobs::TVec logoBlobs;
        TFreshAppendixBlocks::TVec blocks;
        TFreshAppendixBarriers::TVec barriers;

        // record handlers
        auto blobHandler = [&] (const NSyncLog::TLogoBlobRec *rec) {
            Y_DEBUG_ABORT_UNLESS(TIngress::MustKnowAboutLogoBlob(vctx->Top.get(), vctx->ShortSelfVDisk, rec->LogoBlobID()),
                    "logoBlobID# %s ShortSelfVDisk# %s top# %s", rec->LogoBlobID().ToString().data(),
                    vctx->ShortSelfVDisk.ToString().data(), vctx->Top->ToString().data());

            TLogoBlobID id(rec->LogoBlobID(), 0); // TODO: add verify for logoBlob.PartId() == 0 after migration
            logoBlobs.emplace_back(TKeyLogoBlob(id), TMemRecLogoBlob(rec->Ingress));
        };
        auto blockHandler = [&] (const NSyncLog::TBlockRec *rec) {
            blocks.emplace_back(TKeyBlock(rec->TabletId), TMemRecBlock(rec->Generation));
        };
        auto barrierHandler = [&] (const NSyncLog::TBarrierRec *rec) {
            TKeyBarrier keyBarrier(rec->TabletId, rec->Channel, rec->Gen, rec->GenCounter, rec->Hard);
            TMemRecBarrier memRecBarrier(rec->CollectGeneration, rec->CollectStep, rec->Ingress);
            barriers.emplace_back(keyBarrier, memRecBarrier);
        };
        auto blockHandlerV2 = [&](const NSyncLog::TBlockRecV2 *rec) {
            blocks.emplace_back(TKeyBlock(rec->TabletId), TMemRecBlock(rec->Generation));
        };

        // process synclog data
        NSyncLog::TFragmentReader fragment(Data);
        fragment.ForEach(blobHandler, blockHandler, barrierHandler, blockHandlerV2);

        if (logoBlobs) {
            Squeeze(logoBlobs);
            Extracted.LogoBlobs =
                std::make_shared<TFreshAppendixLogoBlobs>(std::move(logoBlobs), vctx->FreshIndex, true);
            LogoBlobsSize = Extracted.LogoBlobs->SizeApproximation();
        }
        if (blocks) {
            Squeeze(blocks);
            // blocks are already sorted
            Extracted.Blocks =
                std::make_shared<TFreshAppendixBlocks>(std::move(blocks), vctx->FreshIndex, true);
            BlocksSize = Extracted.Blocks->SizeApproximation();
        }
        if (barriers) {
            Squeeze(barriers);
            Extracted.Barriers =
                std::make_shared<TFreshAppendixBarriers>(std::move(barriers), vctx->FreshIndex, true);
            BarriersSize = Extracted.Barriers->SizeApproximation();
        }
        Y_ABORT_UNLESS(Extracted.IsReady());
    }

    ///////////////////////////////////////////////////////////////////////////////////////////////
    // TFreshSyncBatchBuilder -- decodes records of a sync log fragment into TFreshSyncBatch
    ///////////////////////////////////////////////////////////////////////////////////////////////
    class TFreshSyncBatchBuilder {
        const TIntrusivePtr<TVDiskContext> VCtx;
        TFreshAppendixLogoBlobs::TVec LogoBlobs;
        TFreshSyncBatch Batch;

    public:
        explicit TFreshSyncBatchBuilder(const TIntrusivePtr<TVDiskContext>& vctx)
            : VCtx(vctx)
        {}

        void Add(const NSyncLog::TRecordHdr* rec) {
            NSyncLog::HandleRecordHdr(rec,
                [&](const NSyncLog::TLogoBlobRec* rec) {
                    Y_DEBUG_ABORT_UNLESS(TIngress::MustKnowAboutLogoBlob(VCtx->Top.get(), VCtx->ShortSelfVDisk,
                        rec->LogoBlobID()));
                    LogoBlobs.emplace_back(TKeyLogoBlob(TLogoBlobID(rec->LogoBlobID(), 0)), TMemRecLogoBlob(rec->Ingress));
                },
                [&](const NSyncLog::TBlockRec* rec) {
                    AddBlock({rec->TabletId, rec->Generation, 0});
                },
                [&](const NSyncLog::TBarrierRec* rec) {
                    ++Batch.Barriers;
                    Batch.Others.push_back({Batch.Records, TFreshSyncBatch::TBarrier{
                        TKeyBarrier(rec->TabletId, rec->Channel, rec->Gen, rec->GenCounter, rec->Hard),
                        TMemRecBarrier(rec->CollectGeneration, rec->CollectStep, rec->Ingress)}});
                },
                [&](const NSyncLog::TBlockRecV2* rec) {
                    AddBlock({rec->TabletId, rec->Generation, rec->IssuerGuid});
                });
            ++Batch.Records;
        }

        TFreshSyncBatch Finish() {
            if (LogoBlobs) {
                SqueezeAppendixVec<TKeyLogoBlob, TMemRecLogoBlob>(LogoBlobs);
                Batch.LogoBlobs = std::make_shared<TFreshAppendixLogoBlobs>(std::exchange(LogoBlobs, {}),
                    VCtx->FreshIndex, true);
            }
            return std::exchange(Batch, {});
        }

    private:
        void AddBlock(TFreshSyncBatch::TBlock block) {
            ++Batch.Blocks;
            Batch.Others.push_back({Batch.Records, block});
        }
    };

    void TEvLocalSyncData::Prepare(const TIntrusivePtr<TVDiskContext> &vctx) {
        TFreshSyncBatchBuilder builder(vctx);
        NSyncLog::TFragmentReader fragment(Data);
        for (const NSyncLog::TRecordHdr* rec : fragment.ListRecords()) {
            builder.Add(rec);
        }
        SetPrepared(builder.Finish());
    }

    void TEvLocalSyncData::SetPrepared(TFreshSyncBatch&& batch) {
        LogoBlobsSize = batch.LogoBlobs ? batch.LogoBlobs->SizeApproximation() : 0;
        BlocksSize = batch.Blocks * (sizeof(TKeyBlock) + sizeof(TMemRecBlock));
        BarriersSize = batch.Barriers * (sizeof(TKeyBarrier) + sizeof(TMemRecBarrier));
        Prepared.emplace(std::move(batch));
    }

    void TEvLocalSyncData::CalculateSizesFromData() {
        LogoBlobsSize = 0;
        BlocksSize = 0;
        BarriersSize = 0;

        auto blobHandler = [&] (const NSyncLog::TLogoBlobRec*) {
            LogoBlobsSize += sizeof(TKeyLogoBlob) + sizeof(TMemRecLogoBlob);
        };
        auto blockHandler = [&] (const NSyncLog::TBlockRec*) {
            BlocksSize += sizeof(TKeyBlock) + sizeof(TMemRecBlock);
        };
        auto barrierHandler = [&] (const NSyncLog::TBarrierRec*) {
            BarriersSize += sizeof(TKeyBarrier) + sizeof(TMemRecBarrier);
        };
        auto blockHandlerV2 = [&] (const NSyncLog::TBlockRecV2*) {
            BlocksSize += sizeof(TKeyBlock) + sizeof(TMemRecBlock);
        };

        NSyncLog::TFragmentReader fragment(Data);
        fragment.ForEach(blobHandler, blockHandler, barrierHandler, blockHandlerV2);
    }
    ///////////////////////////////////////////////////////////////////////////////////////////////
    // TLocalSyncDataExtractorActor -- actor extracts data from TEvLocalSyncData
    ///////////////////////////////////////////////////////////////////////////////////////////////
    class TLocalSyncDataExtractorActor : public TActorBootstrapped<TLocalSyncDataExtractorActor> {
    protected:
        friend class TActorBootstrapped<TLocalSyncDataExtractorActor>;

        TIntrusivePtr<TVDiskContext> VCtx;
        TActorId TargetId;
        TActorId ParentId;
        std::unique_ptr<TEvLocalSyncData> Ev;

        void Bootstrap(const TActorContext &ctx) {
            auto startTime = TAppData::TimeProvider->Now();
            Ev->Prepare(VCtx);
            auto finishTime = TAppData::TimeProvider->Now();
            YDB_LOG_DEBUG_CTX(ctx, "TLocalSyncDataExtractorActor: %s",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"VDiskId", Ev->VDiskID},
                {"dataSize", Ev->Data.size()},
                {"duration", (finishTime - startTime)});

            ctx.Send(IEventHandle::Create(TargetId, ParentId, Ev.release()));
            PassAway();
        }

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::VDISK_LOCALSYNCDATA_EXTRACTOR;
        }

        TLocalSyncDataExtractorActor(
                const TIntrusivePtr<TVDiskContext> &vctx,
                const TActorId &targetId,
                const TActorId &parentId,
                std::unique_ptr<TEvLocalSyncData> ev)
            : VCtx(vctx)
            , TargetId(targetId)
            , ParentId(parentId)
            , Ev(std::move(ev))
        {}
    };

    IActor *CreateLocalSyncDataExtractor(const TIntrusivePtr<TVDiskContext> &vctx, const TActorId &skeletonId,
        const TActorId &parentId, std::unique_ptr<TEvLocalSyncData> ev) {
        return new TLocalSyncDataExtractorActor(vctx, skeletonId, parentId, std::move(ev));
    }

    ///////////////////////////////////////////////////////////////////////////////////////////////
    // TLocalSyncDataCutterActor -- actor extracts data from TEvLocalSyncData, cuts it into
    //    smaller chunks and sends in multiple messages to Skeleton
    ///////////////////////////////////////////////////////////////////////////////////////////////
    class TLocalSyncDataCutterActor : public TActorBootstrapped<TLocalSyncDataCutterActor> {
        TIntrusivePtr<TVDiskConfig> VConfig;
        TIntrusivePtr<TVDiskContext> VCtx;
        TActorId SkeletonId;
        TActorId ParentId;
        std::unique_ptr<TEvLocalSyncData> Ev;
        struct TChunk {
            TString Data;
            std::optional<TFreshSyncBatch> Prepared;
        };
        std::deque<TChunk> Chunks;
        TSyncState OldSyncState;

        ui32 ChunksInFlight = 0;
        NKikimrProto::EReplyStatus Status = NKikimrProto::OK;
        bool CompressChunks;
        const bool PrepareChunks;
        ui32 MaxChunksInFlight;
        ui32 MaxChunksSize;

    public:
        void Bootstrap(const TActorContext&) {
            THPTimer timer;
            std::unique_ptr<NSyncLog::TNaiveFragmentWriter> fragmentWriter;

            if (CompressChunks) {
                fragmentWriter.reset(new NSyncLog::TLz4FragmentWriter);
            } else {
                fragmentWriter.reset(new NSyncLog::TNaiveFragmentWriter);
            }

            TFreshSyncBatchBuilder batchBuilder(VCtx);

            auto addChunk = [&]() {
                if (fragmentWriter->GetSize()) {
                    TChunk& chunk = Chunks.emplace_back();
                    fragmentWriter->Finish(&chunk.Data);
                    if (PrepareChunks) {
                        chunk.Prepared.emplace(batchBuilder.Finish());
                    }
                    fragmentWriter->Clear();
                }
            };

            NSyncLog::TFragmentReader fragmentReader(Ev->Data);
            std::vector<const NSyncLog::TRecordHdr*> records = fragmentReader.ListRecords();
            for (const NSyncLog::TRecordHdr* rec : records) {
                if (fragmentWriter->GetSize() + rec->GetSize() > MaxChunksSize) {
                    addChunk();
                }
                fragmentWriter->Push(rec, rec->GetSize());
                if (PrepareChunks) {
                    batchBuilder.Add(rec);
                }
            }
            addChunk();

            YDB_LOG_DEBUG("TLocalSyncDataCutterActor",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"VDiskId", Ev->VDiskID},
                {"dataSize", Ev->Data.size()},
                {"duration", TDuration::Seconds(timer.Passed())});

            Become(&TThis::StateFunc);
            SendChunks();
        }

        void Finish(const NKikimrProto::EReplyStatus& status) {
            Send(ParentId, NActors::NewEvent<TEvLocalSyncDataResult>(status, TAppData::TimeProvider->Now(), nullptr, nullptr));
            PassAway();
        }

        void Handle(const TEvLocalSyncDataResult::TPtr& ev) {
            --ChunksInFlight;
            if (Status == NKikimrProto::OK && ev->Get()->Status != NKikimrProto::OK) {
                Status = ev->Get()->Status;
                Chunks.clear();
            }
            if (Chunks.empty() && !ChunksInFlight) {
                Finish(Status);
            } else if (Status == NKikimrProto::OK) {
                SendChunks();
            }
        }

        void SendChunks() {
            while (ChunksInFlight < MaxChunksInFlight && !Chunks.empty()) {
                // The last chunk carries the new SyncState, which advances the peer's
                // SyncedLsn cursor during recovery. It must only be sent (and thus logged)
                // after all previous chunks have been confirmed durable; otherwise a crash
                // that persists only the last chunk could advance the cursor past data that
                // was never written, leading to a permanent local gap. All preceding chunks
                // carry OldSyncState, which does not advance the cursor.
                const bool isLastChunk = (Chunks.size() == 1);
                if (isLastChunk && ChunksInFlight > 0) {
                    break;
                }
                const TSyncState& syncState = isLastChunk ? Ev->SyncState : OldSyncState;
                TChunk& chunk = Chunks.front();
                auto ev = NActors::MakeEventUnique<TEvLocalSyncData>(Ev->VDiskID, syncState, std::move(chunk.Data));
                if (chunk.Prepared) {
                    ev->SetPrepared(std::move(*chunk.Prepared));
                }
                Send(SkeletonId, ev.release());
                Chunks.pop_front();
                ++ChunksInFlight;
            }
        }

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::VDISK_LOCALSYNCDATA_CUTTER;
        }

        TLocalSyncDataCutterActor(
                const TIntrusivePtr<TVDiskConfig>& vconfig,
                const TIntrusivePtr<TVDiskContext>& vctx,
                const TActorId& skeletonId,
                const TActorId& parentId,
                std::unique_ptr<TEvLocalSyncData> ev,
                const TSyncState& oldSyncState, ui32 maxChunksInFlight)
            : VCtx(vctx)
            , SkeletonId(skeletonId)
            , ParentId(parentId)
            , Ev(std::move(ev))
            , OldSyncState(oldSyncState)
            , CompressChunks(vconfig->EnableSyncLogChunkCompression)
            , PrepareChunks(vconfig->EnableFreshSyncDataAppendix)
            , MaxChunksInFlight(maxChunksInFlight)
            , MaxChunksSize(vconfig->MaxSyncDataCutterChunkSize)
        {}

    STRICT_STFUNC(StateFunc, {
        hFunc(TEvLocalSyncDataResult, Handle);
    })

    };

    IActor* CreateLocalSyncDataCutter(const TIntrusivePtr<TVDiskConfig>& vconfig, const TIntrusivePtr<TVDiskContext>& vctx,
        const TActorId& skeletonId, const TActorId& parentId, std::unique_ptr<TEvLocalSyncData> ev,
        const TSyncState& oldSyncState, ui32 maxChunksInFlight) {
        return new TLocalSyncDataCutterActor(vconfig, vctx, skeletonId, parentId, std::move(ev), oldSyncState, maxChunksInFlight);
    }


} // NKikimr
