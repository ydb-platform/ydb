#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/vdisk/hulldb/generic/hullds_idx.h>
#include <ydb/core/blobstorage/vdisk/hulldb/barriers/barriers_public.h>
#include "hull_ds_all_snap.h"

#include <variant>
#include <vector>

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // NOTES: include this file if you want to change VDisk Local DB (Hull)
    //        datastructures; for read-only scenarios include hull_ds_all_snap.h
    //        only
    ////////////////////////////////////////////////////////////////////////////

    ////////////////////////////////////////////////////////////////////////////
    // Sst (string sorted table) types for LogoBlobs, Blocks, Barriers
    ////////////////////////////////////////////////////////////////////////////
    using TLogoBlobsSst = TLevelSegment<TKeyLogoBlob, TMemRecLogoBlob>;
    using TBlocksSst = TLevelSegment<TKeyBlock, TMemRecBlock>;
    using TBarriersSst = NBarriers::TBarriersSst;

    using TLogoBlobsSstPtr = TIntrusivePtr<TLogoBlobsSst>;
    using TBlocksSstPtr = TIntrusivePtr<TBlocksSst>;
    using TBarriersSstPtr = TIntrusivePtr<TBarriersSst>;

    ////////////////////////////////////////////////////////////////////////////
    // DS (data structure) types for LogoBlobs, Blocks, Barriers
    ////////////////////////////////////////////////////////////////////////////
    using TLogoBlobsDs = TLevelIndex<TKeyLogoBlob, TMemRecLogoBlob>;
    using TBlocksDs = TLevelIndex<TKeyBlock, TMemRecBlock>;
    using TBarriersDs = NBarriers::TBarriersDs;

    ////////////////////////////////////////////////////////////////////////////
    // Batch update for fresh DS
    ////////////////////////////////////////////////////////////////////////////
    using TFreshAppendixLogoBlobs = TFreshAppendix<TKeyLogoBlob, TMemRecLogoBlob>;
    using TFreshAppendixBlocks = TFreshAppendix<TKeyBlock, TMemRecBlock>;
    using TFreshAppendixBarriers = TFreshAppendix<TKeyBarrier, TMemRecBarrier>;

    struct TFreshBatch {
        std::shared_ptr<TFreshAppendixLogoBlobs> LogoBlobs;
        std::shared_ptr<TFreshAppendixBlocks> Blocks;
        std::shared_ptr<TFreshAppendixBarriers> Barriers;

        bool IsReady() const { return LogoBlobs || Blocks || Barriers; }
        void Clear() {
            LogoBlobs.reset();
            Blocks.reset();
            Barriers.reset();
        }
    };

    ////////////////////////////////////////////////////////////////////////////
    // Incremental sync data decoded and sorted ahead of Skeleton.
    // Only LogoBlobs make up an appendix: there is a record per peer for every blob written. Blocks and
    // barriers are rare and have in-memory state updated record by record, so they are still applied one by one.
    ////////////////////////////////////////////////////////////////////////////
    struct TFreshSyncBatch {
        struct TBlock {
            ui64 TabletId;
            ui32 Generation;
            ui64 IssuerGuid;
        };
        struct TBarrier {
            TKeyBarrier Key;
            TMemRecBarrier MemRec;
        };
        struct TOther {
            ui32 Index; // position in the source fragment, i.e. offset of the record's LSN in the batch's LSN segment
            std::variant<TBlock, TBarrier> Record;
        };

        std::shared_ptr<TFreshAppendixLogoBlobs> LogoBlobs; // sorted, one record per key
        std::vector<TOther> Others; // in the source order
        // Number of records in the source fragment. Every one of them takes an LSN, even if it has been merged with
        // another one: recovery replays the fragment record by record and derives their LSNs from this number.
        ui32 Records = 0;
        ui32 Blocks = 0;
        ui32 Barriers = 0;
    };

    ////////////////////////////////////////////////////////////////////////////
    // THullDs
    // Union of all data structure types
    ////////////////////////////////////////////////////////////////////////////
    struct THullDs : public TThrRefBase {
        TIntrusivePtr<THullCtx> HullCtx;
        TIntrusivePtr<TLogoBlobsDs> LogoBlobs;
        TIntrusivePtr<TBlocksDs> Blocks;
        TIntrusivePtr<TBarriersDs> Barriers;

        THullDs(TIntrusivePtr<THullCtx> hullCtx)
            : HullCtx(std::move(hullCtx))
        {}

        ui64 GetFirstLsnToKeep() const {
            ui64 logoBlobLsn = LogoBlobs->GetFirstLsnToKeep();
            ui64 blocksLsn = Blocks->GetFirstLsnToKeep();
            ui64 barriersLsn = Barriers->GetFirstLsnToKeep();
            return Min(logoBlobLsn, Min(blocksLsn, barriersLsn));
        }

        inline TSatisfactionRank GetSatisfactionRank(EHullDbType t, ESatisfactionRankType s) const {
            switch (t) {
                case EHullDbType::LogoBlobs:    return LogoBlobs->GetSatisfactionRank(s);
                case EHullDbType::Blocks:       return Blocks->GetSatisfactionRank(s);
                case EHullDbType::Barriers:     return Barriers->GetSatisfactionRank(s);
                default:                        Y_ABORT("Unexpected t=%d", int(t));
            }
        }

        THullDsSnap GetSnapshot(TActorSystem *as) const {
            return THullDsSnap {
                HullCtx,
                LogoBlobs->GetSnapshot(as),
                Blocks->GetSnapshot(as),
                Barriers->GetSnapshot(as)
            };
        }

        THullQuerySnap GetQuerySnapshot(TActorSystem* as) const {
            return {LogoBlobs->GetSnapshot(as), Barriers->GetMemViewSnapshot()};
        }

        THullDsSnap GetIndexSnapshot() const {
            return THullDsSnap {
                HullCtx,
                LogoBlobs->GetIndexSnapshot(),
                Blocks->GetIndexSnapshot(),
                Barriers->GetIndexSnapshot()
            };
        }
    };

} // NKikimr

