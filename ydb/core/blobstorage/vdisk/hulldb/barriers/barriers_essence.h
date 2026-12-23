#pragma once

#include "defs.h"
#include "hullds_gcessence_defs.h"
#include "barriers_tree.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_logoblob.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_block.h>

namespace NKikimr {
namespace NGcOpt {

    struct TKeepFlagStat {
        bool Needed = false;

        TKeepFlagStat() = default;

        TKeepFlagStat(ui32 subsKeep, ui32 subsDoNotKeep, ui32 wholeKeep, ui32 wholeDoNotKeep)
            : Needed(subsDoNotKeep == wholeDoNotKeep && // DoNotKeep flag only in this record
                     subsKeep < wholeKeep) // and Keep flag somewhere else
        {
            // Needed is set to true when we are going to compact this record, but this is the only metadata record that
            // contains DoNotKeep flag for the blob; in this case we have to keep the record without any data to prevent
            // DoNotKeep from vanishing; this flag is used only when the blob is deletable (i.e. has no flags at all, or
            // has both Keep and DoNotKeep, and also it is beyond the soft barrier)
        }
    };

    //////////////////////////////////////////////////////////////////////////////////////////
    // TBarriersEssence
    //////////////////////////////////////////////////////////////////////////////////////////
    class TBarriersEssence : public TThrRefBase, TNonCopyable {
    public: // public for unit tests, actually private
        TBarriersEssence(NBarriers::TMemViewSnap memViewSnap, TBlobStorageGroupType gtype);

        // Builds the essence from a captured barriers view and can run asynchronously.
        static TIntrusivePtr<TBarriersEssence> Create(const THullCtxPtr &hullCtx,
                NBarriers::TMemViewSnap snapshot);

        NGc::TKeepStatus Keep(const TKeyLogoBlob &key,
                              const TMemRecLogoBlob &memRec,
                              TKeepFlagStat keepFlagStat,
                              bool allowKeepFlags,
                              bool allowGarbageCollection) const {
            return KeepLogoBlob(key.LogoBlobID(), memRec.GetIngress(), keepFlagStat, allowKeepFlags, allowGarbageCollection);
        }

        NGc::TKeepStatus Keep(const TKeyBlock& /*key*/,
                              const TMemRecBlock& /*memRec*/,
                              TKeepFlagStat /*keepFlagStat*/,
                              bool /*allowKeepFlags*/,
                              bool /*allowGarbageCollection*/) const {
            // We never delete block records, we only merge them (last block wins). After
            // a full merge there is one record per tablet. A Max<ui32>() generation block
            // is the complete-tablet-deletion tombstone: compaction may drop every barrier
            // for that tablet, but this block itself must be kept.
            return NGc::TKeepStatus(true);
        }

        NGc::TKeepStatus Keep(const TKeyBarrier& key,
                              const TMemRecBarrier& /*memRec*/,
                              TKeepFlagStat /*keepFlagStat*/,
                              bool /*allowKeepFlags*/,
                              bool /*allowGarbageCollection*/) const {
            return KeepBarrier(key);
        }

        void Output(IOutputStream &str) const;
        TString ToString() const;
    private:
        NBarriers::TMemViewSnap MemViewSnap;
        std::unique_ptr<NGc::TBuildStat> BuildStat;
        const TIngress::EMode IngressMode;

        NGc::TKeepStatus KeepBarrier(const TKeyBarrier &key) const;
        NGc::TKeepStatus KeepLogoBlob(const TLogoBlobID &id,
                                      const TIngress &ingress,
                                      TKeepFlagStat keepFlagStat,
                                      const bool allowKeepFlags,
                                      bool allowGarbageCollection) const;
    };

} // NGcOpt
} // NKikimr
