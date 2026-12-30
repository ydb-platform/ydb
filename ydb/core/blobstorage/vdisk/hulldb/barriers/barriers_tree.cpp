#include "barriers_tree.h"

#include <util/digest/numeric.h>
#include <util/generic/algorithm.h>

namespace NKikimr {
    namespace NBarriers {

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TTreeEntry -- entry of the index tree for key [TabletId, Channel]
        ////////////////////////////////////////////////////////////////////////////////////////////
        void TTreeEntry::Update(
                const TBlobStorageGroupInfo& info,
                bool gcOnlySynced,
                const TKeyBarrier &key,
                const TMemRecBarrier &memRec)
        {
            if (key.Hard) {
                HardBarrier.Update(info, gcOnlySynced, key, memRec);
            } else {
                SoftBarrier.Update(info, gcOnlySynced, key, memRec);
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

        bool TTree::IgnoresBarrier(const TKeyBarrier &key) const {
            return CanDropBarriers(key.TabletId) || Dead->contains(TIndexKey(key.TabletId, key.Channel));
        }

        void TTree::Update(
                const TBlobStorageGroupInfo& info,
                bool gcOnlySynced,
                const TKeyBarrier &key,
                const TMemRecBarrier &memRec)
        {
            LockWrite();
            TIndexKey indexKey(key.TabletId, key.Channel);
            auto it = Index.find(indexKey);
            if (it == Index.end()) {
                // inserts are rare
                auto res = Index.insert(TIndex::value_type(indexKey, {}));
                Y_ABORT_UNLESS(res.second);
                it = res.first;
            }

            // update entry
            it->second.Update(info, gcOnlySynced, key, memRec);

            auto hardBarrierOpt = it->second.GetHardBarrier();
            if (hardBarrierOpt && hardBarrierOpt->IsDead()) {
                Dead.Mutable()->insert(indexKey);
                Index.erase(it);
            }

            UnlockWrite();
        }

        void TTree::MarkTabletDeleted(ui64 tabletId) {
            LockWrite();

            DeadTablets.Mutable()->insert(tabletId);
            if (DropBarriersOnTabletDeletion) {
                for (ui32 channel = 0; channel < 256; ++channel) {
                    TIndexKey indexKey(tabletId, static_cast<ui8>(channel));
                    Index.erase(indexKey);
                    if (Dead->contains(indexKey)) {
                        Dead.Mutable()->erase(indexKey);
                    }
                }
            }

            UnlockWrite();
        }

        void TTree::MarkTabletsDeleted(const TVector<ui64> &tabletIds) {
            LockWrite();

            DeadTablets.Mutable()->insert(tabletIds.begin(), tabletIds.end());
            if (DropBarriersOnTabletDeletion) {
                const auto tabletDeleted = [this](const TIndexKey &key) {
                    return DeadTablets->contains(key.GetTabletId());
                };
                // Recovery can pass every tablet ever deleted on this group. Sweep the index
                // instead of probing all channels for each tablet.
                EraseNodesIf(Index, [&tabletDeleted](const auto &item) {
                    return tabletDeleted(item.first);
                });
                // A purge with no matching markers can keep the shared set.
                if (!Dead.Shared() || AnyOf(*Dead, tabletDeleted)) {
                    EraseNodesIf(*Dead.Mutable(), tabletDeleted);
                }
            }

            UnlockWrite();
        }

        bool TTree::IsTabletDeleted(ui64 tabletId) const {
            LockRead();
            const bool deleted = DeadTablets->contains(tabletId);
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
            if (Dead->contains(indexKey)) {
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
            for (const auto &x : *Dead) {
                str << "{key#" << x.ToString() << "} ";
            }
            str << "] DeadTablets# [";
            for (const auto &x : *DeadTablets) {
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
        TMemView::TMemView(TIntrusivePtr<TIngressCache> ingressCache, TIntrusivePtr<TBlobStorageGroupInfo> info,
                bool gcOnlySynced, bool dropBarriersOnTabletDeletion)
            : IngressCache(std::move(ingressCache))
            , GCOnlySynced(gcOnlySynced)
            , DropBarriersOnTabletDeletion(dropBarriersOnTabletDeletion)
            , Directory(new TDirectory)
        {
            Directory.Mutable()->GroupInfo = std::move(info);
        }

        void TMemView::UpdateGroupInfo(const TIntrusivePtr<TBlobStorageGroupInfo>& info, const TOnAdvance& onAdvance) {
            if (Directory->GroupInfo == info) {
                return;
            }
            bool recheck = GCOnlySynced && info->Type.GetErasure() == TBlobStorageGroupType::ErasureMirror3dc
                && GetGroupInfo().GetMirror3dcState() != info->GetMirror3dcState();
            Directory.Mutable()->GroupInfo = info;
            if (!recheck) {
                return;
            }

            // Detach only shards with newly confirmed barriers. Existing snapshots
            // keep both their original quorum rules and their original cutoffs.
            TVector<std::pair<TIndexKey, TCurrentBarrier>> ready;
            for (size_t i = 0; i < TDirectory::ShardCount; ++i) {
                const TTree* shard = Directory->Shards[i].Get();
                if (!shard) {
                    continue;
                }
                for (const auto& [key, entry] : shard->Index) {
                    if (TMaybe<TCurrentBarrier> barrier = entry.SoftBarrier.FindNewQuorum(*info)) {
                        ready.emplace_back(key, *barrier);
                    }
                }
                if (ready.empty()) {
                    continue;
                }
                TTree& writable = GetWritableShard(i);
                for (const auto& [key, barrier] : ready) {
                    writable.Index.at(key).SoftBarrier.Advance(barrier);
                    onAdvance(key.GetTabletId(), key.GetChannel(), barrier);
                }
                ready.clear();
            }
        }

        TTree &TMemView::GetWritableShard(size_t shardIndex) {
            // Only the writer captures and detaches the current directory. Detach it first so
            // shards referenced by a reader's directory are counted as shared.
            // RefCount also synchronizes in-place writes with the last reader's release.
            auto &shard = Directory.Mutable()->Shards[shardIndex];
            if (!shard) {
                shard.Reset(new TTree(IngressCache, DropBarriersOnTabletDeletion));
            }
            return *shard.Mutable();
        }

        void TMemView::Update(const TKeyBarrier &key, const TMemRecBarrier &memRec) {
            const size_t shardIndex = TDirectory::GetShardIndex(key.TabletId);
            const auto &shard = Directory->Shards[shardIndex];
            if (!shard || !shard->IgnoresBarrier(key)) {
                GetWritableShard(shardIndex).Update(GetGroupInfo(), GCOnlySynced, key, memRec);
            }
        }

        void TMemView::MarkTabletDeleted(ui64 tabletId) {
            const size_t shardIndex = TDirectory::GetShardIndex(tabletId);
            const auto &shard = Directory->Shards[shardIndex];
            if (!shard || !shard->IsTabletDeleted(tabletId)) {
                GetWritableShard(shardIndex).MarkTabletDeleted(tabletId);
            }
        }

        void TMemView::MarkTabletsDeleted(const THashSet<ui64> &tabletIds) {
            std::array<TVector<ui64>, TDirectory::ShardCount> tabletsByShard;
            for (ui64 tabletId : tabletIds) {
                const size_t shardIndex = TDirectory::GetShardIndex(tabletId);
                const auto &shard = Directory->Shards[shardIndex];
                if (!shard || !shard->IsTabletDeleted(tabletId)) {
                    tabletsByShard[shardIndex].push_back(tabletId);
                }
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
