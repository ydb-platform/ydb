#pragma once

#include "flat_fwd_iface.h"
#include "flat_fwd_misc.h"
#include "flat_fwd_cache.h"
#include "flat_fwd_blobs.h"
#include "flat_fwd_conf.h"
#include "flat_fwd_sieve.h"
#include "flat_fwd_warmed.h"
#include "flat_table_subset.h"
#include "flat_part_iface.h"
#include "flat_part_store.h"
#include "flat_sausage_fetch.h"
#include "util_fmt_abort.h"
#include <util/generic/deque.h>
#include <util/random/random.h>
#include <util/generic/intrlist.h>

namespace NKikimr {
namespace NTable {
namespace NFwd {

    using NPage::IsIndexPage;

    using TPageOffset = NPage::TPageOffset;
    using IPageCollection = NPageCollection::IPageCollection;
    using TGroupId = NPage::TGroupId;

    class TPartGroupLoadingQueue : public IPageLoadingQueue, public TIntrusiveListItem<TPartGroupLoadingQueue> {
    public:
        TPartGroupLoadingQueue(ui32 partIndex, ui64 cookie,
                TIntrusiveConstPtr<IPageCollection> indexPageCollection, TIntrusiveConstPtr<IPageCollection> groupPageCollection,
                THolder<IPageLoadingLogic> pageLoadingLogic)
            : PartIndex(partIndex)
            , Cookie(cookie)
            , IndexPageCollection(std::move(indexPageCollection))
            , GroupPageCollection(std::move(groupPageCollection))
            , PageLoadingLogic(std::move(pageLoadingLogic))
        {
        }

        IPageLoadingLogic* operator->() const
        {
            return PageLoadingLogic.Get();
        }

        ui64 AddToQueue(TPageOffset offset, EPage type, ui64 size, ui32 crc32) override
        {
            if (IsIndexPage(type)) {
                return AddToQueue(offset, type, size, crc32, IndexPageCollection, IndexFetch);
            } else {
                return AddToQueue(offset, type, size, crc32, GroupPageCollection, GroupFetch);
            }
        }

    private:
        ui64 AddToQueue(TPageOffset offset, EPage type, ui64 size, ui32 crc32, const TIntrusiveConstPtr<IPageCollection>& pageCollection, TFetch& fetch) {
            if (!fetch) {
                fetch.PageCollection = pageCollection;
                fetch.Pages.reserve(16);
                fetch.Cookie = Cookie;
            }

            if (size == 0 || (offset.IsPageIndex() && EPage(pageCollection->Page(offset.AsPageIndex()).Type) != type)) {
                Y_TABLET_ERROR("Got an invalid page");
            }

            fetch.Pages.emplace_back(offset, size, type, crc32);

            return size;
        }

    public:
        const ui32 PartIndex;
        const ui64 Cookie;
        const TIntrusiveConstPtr<IPageCollection> IndexPageCollection;
        const TIntrusiveConstPtr<IPageCollection> GroupPageCollection;
        const THolder<IPageLoadingLogic> PageLoadingLogic;
        bool Grow = false;  /* Should call Forward(...) for preloading */
        bool RowActive = false;
        TFetch GroupFetch;
        TFetch IndexFetch;
    };

    struct TEnv : public IEnv {
        struct TGroupPages {
            THolder<IPageLoadingLogic> PageLoadingLogic;
            TIntrusiveConstPtr<IPageCollection> IndexPageCollection;
            TIntrusiveConstPtr<IPageCollection> GroupPageCollection;
        };

    public:
        TEnv(const TConf &conf, const TSubset &subset)
            : Salt(RandomNumber<ui32>())
            , Conf(conf)
            , Subset(subset)
            , Keys(Subset.Scheme->Tags(true))
            , MemTable(new TMemTableHandler(Keys, Conf.Edge,
                                        Conf.Trace ? &subset.Frozen : nullptr, Conf.ForceMaterializeGroups,
                                        Conf.PreviouslyRetainedBlobs))
        {
            Y_ENSURE(Conf.AheadHi >= Conf.AheadLo);
            Y_ENSURE(std::is_sorted(Keys.begin(), Keys.end()));

            for (auto &one: Subset.Flatten)
                AddPartView(one);
        }

        const NTabletFlatExecutor::IPageCacheProtocol& Protocol() const noexcept override;
        THolder<NActors::IEventBase> MakeRequest(
            NTabletFlatExecutor::NBlockIO::EPriority priority, TFetch fetch) const override;
        THolder<IPartLoaderEnv> MakeLoaderEnvironment() const override;

        void Save(NActors::IEventBase& event) override {
            auto& result = *CheckedCast<NSharedCache::TEvResult*>(&event);
            SavePages(result.PageCollection, result.Cookie, std::move(result.Pages));
        }

        void AddCold(const TPartView& partView) override
        {
            auto r = ColdParts.insert(partView.Part.Get());
            Y_ENSURE(r.second, "Cannot add a duplicate cold part");

            AddPartView(partView);
        }

        bool MayProgress() const override
        {
            return Pending == 0;
        }

        void ReleaseRowHistory() override
        {
            for (auto* queue : RowBlobQueues) {
                static_cast<TBlobs&>(*queue->PageLoadingLogic).ReleaseRowHistory();
                queue->RowActive = false;
            }
            RowBlobQueues.clear();
        }

        const TSharedData* TryGetPage(const TPart* part, const TPageLocation& location, TGroupId groupId) override
        {
            Y_ENSURE(!IsIndexPage(location.Type), "Index page " << location << " is requested as a data page");
            return Get(GetQueue(part, groupId), location.Offset, location.Type).Page;
        }

        const TSharedData* TryGetIndexPage(const TPart* part, const TPageLocation& location, TGroupId groupId) override
        {
            Y_ENSURE(location.Type == EPage::Undef || IsIndexPage(location.Type),
                "Page " << location << " is requested as an index page");
            // the group queue loads both index and data pages of the group
            return Get(GetQueue(part, groupId), location.Offset, location.Type).Page;
        }

        TResult Locate(const TMemTable *memTable, ui64 ref, ui32 tag) override
        {
            return MemTable->Locate(memTable, ref, tag);
        }

        TResult Locate(const TPart *part, ui64 ref, ELargeObj lob) override
        {
            if ((lob != ELargeObj::Extern && lob != ELargeObj::Outer) || (ref >> 32)) {
                Y_TABLET_ERROR("Invalid ref ELargeObj{" << int(lob) << ", " << ref << "}");
            }

            ui32 room = part->GroupsCount + (lob == ELargeObj::Extern ? 1 : 0);

            auto& queue = GetQueue(part, room);
            if (!std::exchange(queue.RowActive, true)) {
                RowBlobQueues.push_back(&queue);
            }

            // Blob fwd cache is keyed by page-index; TMeta::Bounds handles it as page-index too with the condition
            const auto pageId = static_cast<ui32>(ref);
            auto result = Get(queue, TPageOffset::FromPageIndex(pageId), EPage::Opaque);
            if (result.Page && lob == ELargeObj::Extern && Conf.ForceMaterializeGroups) {
                result.Relocation = static_cast<const TBlobs&>(*queue.PageLoadingLogic).GetRelocation(pageId);
            }
            return result;
        }

    private:
        void SavePages(TIntrusiveConstPtr<IPageCollection> pageCollection, ui64 cookie, TVector<NSharedCache::TEvResult::TLoaded> pages)
        {
            const ui32 epoch = ui32(cookie) - Salt;
            if (epoch < Epoch) {
                return; // ignore pages requested before Reset
            }
            Y_ENSURE(epoch == Epoch, "Got an invalid part cookie on pages absorption");

            const ui32 groupQueueIndex = cookie >> 32;
            Y_ENSURE(groupQueueIndex < GroupQueues.size(), "Got save request for unknown TPart cookie index");
            auto& queue = GroupQueues.at(groupQueueIndex);

            Y_ENSURE(pages.size() <= Pending, "Page fwd cache got more pages than was requested");
            Pending -= pages.size();

            for (auto& page : pages) {
                auto type = page.Page.GetType();
                auto data = NSharedCache::TPinnedPageRef(page.Page).GetData();
                NPageCollection::TLoadedPage loadedPage{ TPageLocation(page.Offset, data.size(), type), std::move(data) };
                if (IsIndexPage(type)) {
                    Y_ENSURE(queue.IndexPageCollection->Label() == pageCollection->Label(), "TPart head storage doesn't match with fetch result");
                    queue->Fill(loadedPage, std::move(page.Page), type);
                } else {
                    Y_ENSURE(queue.GroupPageCollection->Label() == pageCollection->Label(), "TPart head storage doesn't match with fetch result");
                    queue->Fill(loadedPage, std::move(page.Page), type);
                }
            }
        }

    public:
        IPages* Reset() override
        {
            /* Current version of cache works only on forward iterations over
                parts and cannot handle backward jumps. This call is temporary
                workaround for clients that wants to go back. */

            Y_ENSURE(!Conf.Trace, "Cannot reset NFwd in blobs tracing state");

            // Ignore all pages fetched before Reset
            Pending = 0;
            ++Epoch;

            Total = Stats();
            RowBlobQueues.clear();
            PartGroupQueues.clear();
            PartIndexPageLocators.clear();
            GroupQueues.clear();
            ColdParts.clear();

            for (auto &one : Subset.Flatten)
                AddPartView(one);

            return this;
        }

        TStat Stats() const override
        {
            auto aggr = [](auto &&stat, const TPartGroupLoadingQueue &q) {
                return stat += q->Stat;
            };

            return std::accumulate(GroupQueues.begin(), GroupQueues.end(), Total, aggr);
        }

        TFetch GetFetch() override
        {
            while (FetchingQueues) {
                auto queue = FetchingQueues.Front();

                if (std::exchange(queue->Grow, false)) {
                    (*queue)->Forward(queue, Max(ui64(1), Conf.AheadHi));
                }

                if (auto request = std::move(queue->IndexFetch)) {
                    Pending += request.Pages.size();
                    return request;
                }
                if (auto request = std::move(queue->GroupFetch)) {
                    Pending += request.Pages.size();
                    return request;
                }

                FetchingQueues.PopFront();
            }

            return {};
        }

        TAutoPtr<TSeen> GrabTraces() override
        {
            TDeque<TSieve> sieves(PartGroupQueues.size() - ColdParts.size() + 1);

            sieves.back() = MemTable->Traced(); /* blobs of memtable */

            ui64 total = sieves.back().Total();
            ui64 seen = sieves.back().Removed();

            for (auto &it: PartGroupQueues) {
                const auto *part = it.first;
                if (ColdParts.contains(part)) {
                    continue; // we don't trace cold parts
                }
                if (auto &blobs = part->Blobs) {
                    auto &q = GetQueue(part, part->GroupsCount + 1);
                    auto &line = dynamic_cast<TBlobs&>(*q.PageLoadingLogic);

                    Y_ENSURE(q.PartIndex < (sieves.size() - 1));
                    sieves.at(q.PartIndex) = {
                        blobs,
                        line.GetFrames(),
                        line.GetSlices(),
                        line.Traced()
                    };

                    total += sieves[q.PartIndex].Total();
                    seen += sieves[q.PartIndex].Removed();
                }
            }

            return new TSeen{total, seen, std::move(sieves)};
        }

    private:
        TResult Get(TPartGroupLoadingQueue &queue, TPageOffset offset, EPage type)
        {
            auto got = queue->Get(&queue, offset, type, Conf.AheadLo);

            // Note: different levels of B-Tree may have different grow mindset
            queue.Grow |= got.Grow;

            if (queue.Grow || queue.IndexFetch || queue.GroupFetch) {
                FetchingQueues.PushBack(&queue);
            } else {
                Y_ENSURE(!(got.Need && got.Page == nullptr), "Cache line head don't want to do fetch but should");
            }

            return { got.Need, got.Page };
        }

        void AddPartView(const TPartView& partView)
        {
            const auto *part = partView.Part.Get();

            auto it = PartGroupQueues.find(part);
            Y_ENSURE(it == PartGroupQueues.end(), "Cannot handle multiple part references in the same subset");

            ui32 partIndex = PartGroupQueues.size();

            auto& partGroupQueues = PartGroupQueues[part];
            partGroupQueues.reserve(part->GroupsCount + 2 + part->HistoricGroupsCount);

            for (ui32 groupIndex : xrange(ui32(part->GroupsCount))) {
                partGroupQueues.push_back(Settle(MakeCache(part, NPage::TGroupId(groupIndex), partView.Slices), partIndex));
            }
            partGroupQueues.push_back(Settle(MakeOuter(part, partView.Slices), partIndex));
            partGroupQueues.push_back(Settle(MakeExtern(part, partView.Slices), partIndex));
            for (ui32 groupIndex : xrange(ui32(part->HistoricGroupsCount))) {
                partGroupQueues.push_back(Settle(MakeCache(part, NPage::TGroupId(groupIndex, true), nullptr), partIndex));
            }
        }

        TPartGroupLoadingQueue& GetQueue(const TPart *part, TGroupId groupId)
        {
            ui16 room = (groupId.Historic ? part->GroupsCount + 2 : 0) + groupId.Index;
            return GetQueue(part, room);
        }

        TPartGroupLoadingQueue& GetQueue(const TPart *part, ui16 room)
        {
            auto it = PartGroupQueues.FindPtr(part);
            Y_ENSURE(it, "NFwd cache trying to access part outside of subset");
            Y_ENSURE(room < it->size(), "NFwd cache trying to access room out of bounds");
            
            auto queue = it->at(room);
            Y_ENSURE(queue, "NFwd cache trying to access room that is not assigned");

            return *queue;
        }

        TPartGroupLoadingQueue* Settle(TGroupPages pages, ui32 partIndex)
        {
            if (pages.PageLoadingLogic || pages.IndexPageCollection || pages.GroupPageCollection) {
                const ui64 cookie = (ui64(GroupQueues.size()) << 32) | ui32(Salt + Epoch);

                GroupQueues.emplace_back(partIndex, cookie, 
                    std::move(pages.IndexPageCollection), std::move(pages.GroupPageCollection), 
                    std::move(pages.PageLoadingLogic));
                
                return &GroupQueues.back();
            } else {
                return nullptr; /* Will fail on access in GetQueue(...) */
            }
        }

        TGroupPages MakeCache(const TPart *part, NPage::TGroupId groupId, TIntrusiveConstPtr<TSlices> slices)
        {
            auto *partStore = CheckedCast<const TPartStore*>(part);

            const ui32 dataSlot = part->DataSlot(groupId);
            const ui32 indexSlot = part->IndexSlot(groupId);
            Y_ENSURE(Max(dataSlot, indexSlot) < partStore->GetPageCollectionCount(),
                "Got part without enough page collections");

            return {CreateCache(part, PartIndexPageLocators[part][groupId], groupId, slices,
                    partStore->GetPageCollectionRef(dataSlot),
                    partStore->GetPageCollectionRef(indexSlot)),
                partStore->GetPageCollectionRef(indexSlot),
                partStore->GetPageCollectionRef(dataSlot)};
        }

        TGroupPages MakeExtern(const TPart *part, TIntrusiveConstPtr<TSlices> bounds) const
        {
            if (auto blobs = part->Blobs) {
                /* Should always materialize key columns to values since
                    current impl cannot handle outlined blobs in keys cells.
                    And have to materialize blobs of alien tablets in some
                    cases, this behaviour is ruled by Conf.Tablet value.
                 */

                const auto tablet = part->Label.TabletID();

                TVector<ui32> edge(part->Large->Stats().Tags.size(), Conf.Edge);

                for (auto& col : part->Scheme->AllColumns) {
                    if (TRowScheme::HasTag(Keys, col.Tag)) {
                        edge.at(col.Pos) = Max<ui32>();
                    } else if (Conf.Tablet && Conf.Tablet != tablet) {
                        edge.at(col.Pos) = Max<ui32>();
                    }
                }

                bool trace = Conf.Trace && !ColdParts.contains(part);

                return {MakeHolder<TBlobs>(part->Large, std::move(bounds), edge, trace, blobs,
                    Conf.ForceMaterializeGroups, Conf.PreviouslyRetainedBlobs), nullptr, blobs};
            } else {
                return {nullptr, nullptr, nullptr};
            }
        }

        TGroupPages MakeOuter(const TPart *part, TIntrusiveConstPtr<TSlices> bounds) const
        {
            if (auto small = part->Small) {
                auto *partStore = CheckedCast<const TPartStore*>(part);

                TVector<ui32> edge(small->Stats().Tags.size(), Max<ui32>());

                auto pageCollection = partStore->GetPageCollectionRef(partStore->OuterSlot());

                return {MakeHolder<TBlobs>(small, std::move(bounds), edge, false, pageCollection), nullptr, pageCollection};
            } else {
                return {nullptr, nullptr, nullptr};
            }
        }

    private:
        const ui32 Salt;
        ui32 Epoch = 0;
        const TConf Conf;
        const TSubset &Subset;
        const TVector<ui32> Keys; /* Tags to expand ELargeObj references */

        TDeque<TPartGroupLoadingQueue> GroupQueues;
        TVector<TPartGroupLoadingQueue*> RowBlobQueues;
        THashMap<const TPart*, TVector<TPartGroupLoadingQueue*>> PartGroupQueues;
        // Index pages of different groups may share offsets in different page collections
        THashMap<const TPart*, TMap<TGroupId, TIndexPageLocator>> PartIndexPageLocators;
        THashSet<const TPart*> ColdParts;
        // Wrapper for memtable blobs
        TAutoPtr<TMemTableHandler> MemTable;
        TIntrusiveList<TPartGroupLoadingQueue> FetchingQueues;
        // Pending pages to load
        ui64 Pending = 0;
        // Accumulated stats on resets
        TStat Total;
    };
}
}
}
