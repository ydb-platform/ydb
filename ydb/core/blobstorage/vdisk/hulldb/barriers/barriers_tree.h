#pragma once

#include "defs.h"
#include "barriers_chain.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_barrier.h>
#include <ydb/core/blobstorage/vdisk/ingress/blobstorage_ingress.h>
#include <util/generic/noncopyable.h>
#include <util/system/sanitizers.h>

#include <array>
#include <functional>

namespace NKikimr {
    namespace NBarriers {

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TTreeEntry -- entry of the index tree for key [TabletId, Channel]
        ////////////////////////////////////////////////////////////////////////////////////////////
        class TTreeEntry {
            friend class TMemView;
        private:
            TBarrierChain SoftBarrier;
            TBarrierChain HardBarrier;

        public:
            void Update(
                    const TBlobStorageGroupInfo& info,
                    bool gcOnlySynced,
                    const TKeyBarrier &key,
                    const TMemRecBarrier &memRec);
            TMaybe<TCurrentBarrier> GetSoftBarrier() const {
                return SoftBarrier.GetBarrier();
            }
            TMaybe<TCurrentBarrier> GetHardBarrier() const {
                return HardBarrier.GetBarrier();
            }
            void Output(IOutputStream &str, const TIngressCache *ingrCache) const;
        };

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TIndexKey
        // Index key for Barriers Database Tree
        ////////////////////////////////////////////////////////////////////////////////////////////
        class TIndexKey {
        private:
            ui64 TabletId = 0;
            ui8 Channel = 0;

        public:
            TIndexKey() = default;
            explicit TIndexKey(ui64 tabletId, ui8 channel);
            ui64 GetTabletId() const { return TabletId; }
            ui8 GetChannel() const { return Channel; }
            size_t Hash() const;
            bool operator ==(const TIndexKey &v) const;
            void Output(IOutputStream &str) const;
            TString ToString() const;
        };

    } // NBarriers
} // NKikimr

template <>
struct THash<NKikimr::NBarriers::TIndexKey> {
inline size_t operator()(const NKikimr::NBarriers::TIndexKey& k) const {
        return k.Hash();
    }
};

namespace NKikimr {
    namespace NBarriers {

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TTree
        // Barriers Database Tree
        // Index tree is built of these structures: [TabletId, Channel] -> [Entry]
        ////////////////////////////////////////////////////////////////////////////////////////////
        class TTree final : public TAtomicRefCount<TTree> {
            friend class TMemView;

            // Main index for TabletId, Channel
            using TIndex = THashMap<TIndexKey, TTreeEntry>;
            // Deleted keys (data structure below is better in terms of memory consumption)
            using TDeadChannels = THashSet<TIndexKey>;
            using TDeadTablets = THashSet<ui64>;

            TIntrusivePtr<TIngressCache> IngressCache;
            const bool DropBarriersOnTabletDeletion;
            TIndex Index;
            TCowPtr<TAtomicSharedPtr<TDeadChannels>> Dead{new TDeadChannels};
            TCowPtr<TAtomicSharedPtr<TDeadTablets>> DeadTablets{new TDeadTablets};

            // The writer filters ignored barriers and duplicate deletions before detaching a shard.
            bool IgnoresBarrier(const TKeyBarrier &key) const;
            void Update(
                    const TBlobStorageGroupInfo& info,
                    bool gcOnlySynced,
                    const TKeyBarrier &key,
                    const TMemRecBarrier &memRec);
            void MarkTabletDeleted(ui64 tabletId);
            // Bulk version for marking many tablets at once (VDisk start); it makes a single
            // pass over the index instead of probing all 256 channels of every tablet.
            void MarkTabletsDeleted(const TVector<ui64> &tabletIds);

        public:
            TTree(TIntrusivePtr<TIngressCache> ingressCache, bool dropBarriersOnTabletDeletion);
            TTree(const TTree &other);
            bool IsTabletDeleted(ui64 tabletId) const;
            bool CanDropBarriers(ui64 tabletId) const {
                return DropBarriersOnTabletDeletion && IsTabletDeleted(tabletId);
            }
            void GetBarrier(
                    ui64 tabletId,
                    ui8 channel,
                    TMaybe<TCurrentBarrier> &soft,
                    TMaybe<TCurrentBarrier> &hard) const;
            void Output(IOutputStream &str) const;

        private:
            mutable std::atomic_intptr_t Lock{0};

            void LockWrite() {
                if constexpr (NSan::TSanIsOn()) {
                    const intptr_t x = Lock.exchange(-1);
                    Y_ABORT_UNLESS(x == 0);
                }
            }

            void UnlockWrite() {
                if constexpr (NSan::TSanIsOn()) {
                    const intptr_t x = Lock.exchange(0);
                    Y_ABORT_UNLESS(x == -1);
                }
            }

            void LockRead() const {
                if constexpr (NSan::TSanIsOn()) {
                    const intptr_t x = Lock++;
                    Y_ABORT_UNLESS(x >= 0);
                }
            }

            void UnlockRead() const {
                if constexpr (NSan::TSanIsOn()) {
                    const intptr_t x = --Lock;
                    Y_ABORT_UNLESS(x >= 0);
                }
            }
        };

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TMemViewSnap
        // Barriers Database Memory View Snapshot
        ////////////////////////////////////////////////////////////////////////////////////////////
        class TMemViewSnap {
            friend class TMemView;

            struct TDirectory final : TAtomicRefCount<TDirectory> {
                TIntrusivePtr<TBlobStorageGroupInfo> GroupInfo;
                static constexpr size_t ShardCount = 256;
                std::array<TCowPtr<TIntrusivePtr<TTree>>, ShardCount> Shards;

                static size_t GetShardIndex(ui64 tabletId);
            };

            using TDirectoryPtr = TCowPtr<TIntrusivePtr<TDirectory>>;
            TDirectoryPtr Directory;

            explicit TMemViewSnap(TDirectoryPtr directory)
                : Directory(std::move(directory))
            {}

            const TTree *FindShard(ui64 tabletId) const;

        public:
            const TBlobStorageGroupInfo& GetGroupInfo() const { return *Directory->GroupInfo; }
            TMemViewSnap(const TMemViewSnap &) = default;
            TMemViewSnap(TMemViewSnap &&) = default;
            TMemViewSnap &operator=(const TMemViewSnap &) = default;
            TMemViewSnap &operator=(TMemViewSnap &&) = default;
            void GetBarrier(ui64 tabletId, ui8 channel, TMaybe<TCurrentBarrier> &soft,
                    TMaybe<TCurrentBarrier> &hard) const;
            bool IsTabletDeleted(ui64 tabletId) const;
            bool CanDropBarriers(ui64 tabletId) const;
            void Output(IOutputStream &str) const;
        };

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TMemView
        // Barriers Database Memory View
        ////////////////////////////////////////////////////////////////////////////////////////////
        class TMemView : private TMoveOnly {
            using TDirectory = TMemViewSnap::TDirectory;

            TIntrusivePtr<TIngressCache> IngressCache;
            const bool GCOnlySynced;
            const bool DropBarriersOnTabletDeletion;
            TMemViewSnap::TDirectoryPtr Directory;

            TTree &GetWritableShard(size_t shardIndex);

        public:
            TMemView(TIntrusivePtr<TIngressCache> ingressCache, TIntrusivePtr<TBlobStorageGroupInfo> info,
                    bool gcOnlySynced, bool dropBarriersOnTabletDeletion);
            const TBlobStorageGroupInfo& GetGroupInfo() const { return *Directory->GroupInfo; }
            using TOnAdvance = std::function<void(ui64, ui8, const TCurrentBarrier&)>;
            void UpdateGroupInfo(const TIntrusivePtr<TBlobStorageGroupInfo>& info, const TOnAdvance& onAdvance);
            void Update(const TKeyBarrier &key, const TMemRecBarrier &memRec);
            void MarkTabletDeleted(ui64 tabletId);
            void MarkTabletsDeleted(const THashSet<ui64> &tabletIds);
            TMemViewSnap GetSnapshot();
        };

    } // NBarriers
} // NKikimr

