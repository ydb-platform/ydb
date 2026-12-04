#include "barriers_tree.h"

#include <util/digest/numeric.h>
#include <util/generic/algorithm.h>

namespace NKikimr {
    namespace NBarriers {

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TTreeEntry -- entry of the index tree for key [TabletId, Channel]
        ////////////////////////////////////////////////////////////////////////////////////////////
        void TTreeEntry::Update(
                const TIngressCache *ingrCache,
                bool gcOnlySynced,
                const TKeyBarrier &key,
                const TMemRecBarrier &memRec)
        {
            if (key.Hard) {
                HardBarrier.Update(ingrCache, gcOnlySynced, key, memRec);
            } else {
                SoftBarrier.Update(ingrCache, gcOnlySynced, key, memRec);
            }
        }

        void TTreeEntry::Output(IOutputStream &str, const TIngressCache *ingrCache) const {
            str << "{soft# ";
            SoftBarrier.Output(str, ingrCache);
            str << " hard# ";
            HardBarrier.Output(str, ingrCache);
            str << "}";
        }

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TIndexKey
        ////////////////////////////////////////////////////////////////////////////////////////////
        TIndexKey::TIndexKey(ui64 tabletId, ui8 channel)
            : TabletId(tabletId)
              , Channel(channel)
        {}

        size_t TIndexKey::Hash() const {
            return CombineHashes(IntHash<size_t>(TabletId), IntHash<size_t>(Channel));
        }

        bool TIndexKey::operator ==(const TIndexKey &v) const {
            return TabletId == v.TabletId && Channel == v.Channel;
        }

        void TIndexKey::Output(IOutputStream &str) const {
            str << "[TabletId# " << TabletId << " Channel# " << ui32(Channel) << "]";
        }

        TString TIndexKey::ToString() const {
            TStringStream str;
            Output(str);
            return str.Str();
        }

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TTree
        ////////////////////////////////////////////////////////////////////////////////////////////
        TTree::TTree(TIntrusivePtr<TIngressCache> ingressCache, bool dropBarriersOnTabletDeletion)
            : IngressCache(std::move(ingressCache))
            , DropBarriersOnTabletDeletion(dropBarriersOnTabletDeletion)
        {}

        TTree::TTree(const TTree &other)
            : TAtomicRefCount<TTree>(other)
            , IngressCache(other.IngressCache)
            , DropBarriersOnTabletDeletion(other.DropBarriersOnTabletDeletion)
            , Index(other.Index)
            , Dead(other.Dead)
            , DeadTablets(other.DeadTablets)
        {}

        void TTree::Update(
                bool gcOnlySynced,
                const TKeyBarrier &key,
                const TMemRecBarrier &memRec)
        {
            if (CanDropBarriers(key.TabletId)) {
                return;
            }

            LockWrite();
            TIndexKey indexKey(key.TabletId, key.Channel);
            auto deadIt = Dead.find(indexKey);
            if (deadIt != Dead.end()) {
                // already dead table, ignore
                UnlockWrite();
                return;
            }

            auto it = Index.find(indexKey);
            if (it == Index.end()) {
                // inserts are rare
                auto res = Index.insert(TIndex::value_type(indexKey, {}));
                Y_ABORT_UNLESS(res.second);
                it = res.first;
            }

            // update entry
            it->second.Update(IngressCache.Get(), gcOnlySynced, key, memRec);

            auto hardBarrierOpt = it->second.GetHardBarrier();
            if (hardBarrierOpt && hardBarrierOpt->IsDead()) {
                Dead.insert(indexKey);
                Index.erase(it);
            }

            UnlockWrite();
        }

        void TTree::MarkTabletDeleted(ui64 tabletId) {
            LockWrite();

            if (DeadTablets.insert(tabletId).second && DropBarriersOnTabletDeletion) {
                for (ui32 channel = 0; channel < 256; ++channel) {
                    TIndexKey indexKey(tabletId, static_cast<ui8>(channel));
                    Index.erase(indexKey);
                    Dead.erase(indexKey);
                }
            }

            UnlockWrite();
        }

        void TTree::MarkTabletsDeleted(const TVector<ui64> &tabletIds) {
            LockWrite();

            THashSet<ui64> added;
            for (ui64 tabletId : tabletIds) {
                if (DeadTablets.insert(tabletId).second && DropBarriersOnTabletDeletion) {
                    added.insert(tabletId);
                }
            }

            if (!added.empty()) {
                // Recovery can pass every tablet ever deleted on this group. Sweep the shard
                // once instead of probing all channels for each tablet.
                EraseNodesIf(Index, [&added](const auto &item) {
                    return added.contains(item.first.GetTabletId());
                });
                EraseNodesIf(Dead, [&added](const TIndexKey &key) {
                    return added.contains(key.GetTabletId());
                });
            }

            UnlockWrite();
        }

        bool TTree::IsTabletDeleted(ui64 tabletId) const {
            LockRead();
            const bool deleted = DeadTablets.contains(tabletId);
            UnlockRead();
            return deleted;
        }

        void TTree::GetBarrier(ui64 tabletId,
                ui8 channel,
                TMaybe<TCurrentBarrier> &soft,
                TMaybe<TCurrentBarrier> &hard) const
        {
            LockRead();

            TIndexKey indexKey(tabletId, channel);
            auto deadIt = Dead.find(indexKey);
            if (deadIt != Dead.end()) {
                // already dead table, ignore
                soft = TCurrentBarrier(Max<ui32>(), Max<ui32>(), Max<ui32>(), Max<ui32>());
                hard = TCurrentBarrier(Max<ui32>(), Max<ui32>(), Max<ui32>(), Max<ui32>());
                UnlockRead();
                return;
            }

            auto it = Index.find(indexKey);
            if (it == Index.end()) {
                soft = TMaybe<TCurrentBarrier>();
                hard = TMaybe<TCurrentBarrier>();
            } else {
                soft = it->second.GetSoftBarrier();
                hard = it->second.GetHardBarrier();
            }

            UnlockRead();
        }

        void TTree::Output(IOutputStream &str) const {
            str << "{Index# [";
            for (const auto &x : Index) {
                str << "{key# " << x.first.ToString() << " entry# ";
                x.second.Output(str, IngressCache.Get());
                str << "} ";
            }
            str << "] Dead# [";
            for (const auto &x : Dead) {
                str << "{key#" << x.ToString() << "} ";
            }
            str << "] DeadTablets# [";
            for (const auto &x : DeadTablets) {
                str << x << " ";
            }
            str << "]}";
        }

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TMemViewSnap
        ////////////////////////////////////////////////////////////////////////////////////////////
        size_t TMemViewSnap::TDirectory::GetShardIndex(ui64 tabletId) {
            return IntHash(tabletId) % ShardCount;
        }

        const TTree *TMemViewSnap::FindShard(ui64 tabletId) const {
            return Directory->Shards[TDirectory::GetShardIndex(tabletId)].Get();
        }

        void TMemViewSnap::GetBarrier(ui64 tabletId, ui8 channel, TMaybe<TCurrentBarrier> &soft,
                TMaybe<TCurrentBarrier> &hard) const
        {
            if (const TTree *shard = FindShard(tabletId)) {
                shard->GetBarrier(tabletId, channel, soft, hard);
            } else {
                soft.Clear();
                hard.Clear();
            }
        }

        bool TMemViewSnap::IsTabletDeleted(ui64 tabletId) const {
            const TTree *shard = FindShard(tabletId);
            return shard && shard->IsTabletDeleted(tabletId);
        }

        bool TMemViewSnap::CanDropBarriers(ui64 tabletId) const {
            const TTree *shard = FindShard(tabletId);
            return shard && shard->CanDropBarriers(tabletId);
        }

        void TMemViewSnap::Output(IOutputStream &str) const {
            str << "{Shards# [";
            for (const auto &shardPtr : Directory->Shards) {
                if (const TTree *shard = shardPtr.Get()) {
                    shard->Output(str);
                    str << ' ';
                }
            }
            str << "]}";
        }

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TMemView
        ////////////////////////////////////////////////////////////////////////////////////////////
        TMemView::TMemView(TIntrusivePtr<TIngressCache> ingressCache, bool gcOnlySynced,
                bool dropBarriersOnTabletDeletion)
            : IngressCache(std::move(ingressCache))
            , GCOnlySynced(gcOnlySynced)
            , DropBarriersOnTabletDeletion(dropBarriersOnTabletDeletion)
            , Directory(MakeIntrusive<TDirectory>())
        {}

        TTree &TMemView::GetWritableShard(size_t shardIndex) {
            // Only the writer captures and detaches the current directory. Detach it first so
            // shards referenced by a reader's directory are counted as shared.
            // RefCount also synchronizes in-place writes with the last reader's release.
            if (Directory.RefCount() > 1) {
                Directory = MakeIntrusive<TDirectory>(*Directory);
            }
            auto &shard = Directory->Shards[shardIndex];
            if (!shard) {
                shard = MakeIntrusive<TTree>(IngressCache, DropBarriersOnTabletDeletion);
            } else if (shard.RefCount() > 1) {
                shard = MakeIntrusive<TTree>(*shard);
            }
            return *shard;
        }

        void TMemView::Update(const TKeyBarrier &key, const TMemRecBarrier &memRec) {
            GetWritableShard(TDirectory::GetShardIndex(key.TabletId)).Update(GCOnlySynced, key, memRec);
        }

        void TMemView::MarkTabletDeleted(ui64 tabletId) {
            GetWritableShard(TDirectory::GetShardIndex(tabletId)).MarkTabletDeleted(tabletId);
        }

        void TMemView::MarkTabletsDeleted(const THashSet<ui64> &tabletIds) {
            std::array<TVector<ui64>, TDirectory::ShardCount> tabletsByShard;
            for (ui64 tabletId : tabletIds) {
                tabletsByShard[TDirectory::GetShardIndex(tabletId)].push_back(tabletId);
            }
            for (size_t i = 0; i < tabletsByShard.size(); ++i) {
                if (!tabletsByShard[i].empty()) {
                    GetWritableShard(i).MarkTabletsDeleted(tabletsByShard[i]);
                }
            }
        }

        TMemViewSnap TMemView::GetSnapshot() {
            return TMemViewSnap(Directory);
        }

    } // NBarriers
} // NKikimr
