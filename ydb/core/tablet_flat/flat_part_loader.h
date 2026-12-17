#pragma once
#include "defs.h"
#include "flat_part_store.h"
#include "flat_sausagecache.h"
#include "shared_cache_events.h"
#include "util_fmt_abort.h"
#include <ydb/core/tablet_flat/protos/flat_table_part.pb.h>
#include <ydb/core/util/pb.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/stream/mem.h>

namespace NKikimr {
namespace NTable {

    class TLoader {
    public:
        enum class EStage : ui8 {
            Root,
            Collections,
            PartView,
            Slice,
            Deltas,
            PreloadData,
            Result,
        };

        using TPageCollection = NTabletFlatExecutor::TPrivatePageCache::TPageCollection;

        struct TFetch : TMoveOnly {
            TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
            TVector<TPageId> Pages;
            TVector<TIntrusiveConstPtr<NPageCollection::IPageCollection>> MetadataCollections;

            explicit operator bool() const {
                return !Pages.empty() || !MetadataCollections.empty();
            }

            THolder<NSharedCache::TEvRequest> MakeRequest(
                NSharedCache::EPriority priority,
                ui64 cookie) &&
            {
                if (MetadataCollections) {
                    return MakeHolder<NSharedCache::TEvRequest>(
                        priority, std::move(MetadataCollections), cookie);
                }
                return MakeHolder<NSharedCache::TEvRequest>(
                    priority, std::move(PageCollection), std::move(Pages), cookie);
            }
        };

        struct TLoaderEnv : public IPages {
            TLoaderEnv(TIntrusivePtr<TPageCollection> pageCollection)
                : PageCollection(std::move(pageCollection))
            {
            }

            TResult Locate(const TMemTable*, ui64, ui32) override
            {
                Y_TABLET_ERROR("IPages::Locate(TMemTable*, ...) shouldn't be used here");
            }

            TResult Locate(const TPart*, ui64, ELargeObj) override
            {
                Y_TABLET_ERROR("IPages::Locate(TPart*, ...) shouldn't be used here");
            }

            void ProvidePart(const TPart* part)
            {
                Y_ENSURE(!Part);
                Part = part;
            }

            const TSharedData* TryGetPage(const TPart* part, TPageId pageId, TGroupId groupId) override
            {
                Y_ENSURE(part == Part, "Unsupported part");
                Y_ENSURE(groupId.IsMain(), "Unsupported column group");

                auto savedPage = SavedPages.find(pageId);
                
                if (savedPage == SavedPages.end()) {
                    if (auto cachedPage = PageCollection->FindPage(pageId); cachedPage) {
                        if (auto sharedPageRef = cachedPage->SharedBody; sharedPageRef && sharedPageRef.Use()) {
                            // Save page in case it's evicted on the next iteration
                            AddSavedPage(pageId, std::move(sharedPageRef));
                            savedPage = SavedPages.find(pageId);
                        }
                    }
                }

                if (savedPage != SavedPages.end()) {
                    return &savedPage->second;
                } else {
                    NeedPages.insert(pageId);
                    return nullptr;
                }
            }

            void EnsureNoNeedPages() const
            {
                Y_ENSURE(!NeedPages);
            }

            TFetch GetFetch()
            {
                if (NeedPages) {
                    TVector<TPageId> pages(NeedPages.begin(), NeedPages.end());
                    std::sort(pages.begin(), pages.end());
                    return {
                        .PageCollection = PageCollection->PageCollection,
                        .Pages = std::move(pages)
                    };
                } else {
                    return {};
                }
            }

            void Save(NSharedCache::TEvResult::TLoaded&& loaded)
            {
                auto pageType = PageCollection->GetPageType(loaded.PageId);

                auto needed = NeedPages.erase(loaded.PageId);
                Y_ENSURE(needed, "Got uknown " << pageType << " page " << loaded.PageId);

                bool sticky =
                    (NeedIn(pageType) && pageType != EPage::Globs) || pageType == EPage::FlatIndex;
                AddSavedPage(loaded.PageId, loaded.Page);
                if (sticky) {
                    PageCollection->AddStickyPage(loaded.PageId, std::move(loaded.Page));
                } else {
                    PageCollection->AddPage(loaded.PageId, std::move(loaded.Page));
                }
            }

            void ReleaseGlobs(TPageId pageId) {
                SavedPages.erase(pageId);
                SavedGlobsPageRef = {};
                PageCollection->DropStickyPage(pageId);
            }

        private:
            void AddSavedPage(TPageId pageId, NSharedCache::TSharedPageRef page)
            {
                SavedPages[pageId] = NSharedCache::TPinnedPageRef(page).GetData();
                if (PageCollection->GetPageType(pageId) == EPage::Globs) {
                    SavedGlobsPageRef = std::move(page);
                } else {
                    SavedPagesRefs.emplace_back(std::move(page));
                }
            }

            const TPart* Part = nullptr;
            TIntrusivePtr<TPageCollection> PageCollection;
            THashMap<TPageId, TSharedData> SavedPages;
            TVector<NSharedCache::TSharedPageRef> SavedPagesRefs;
            NSharedCache::TSharedPageRef SavedGlobsPageRef;
            THashSet<TPageId> NeedPages;
        };

        struct TRunOptions {
            // Marks that optional index pages should be loaded
            //
            // Effects only b-tree index as flat index is kept as sticky
            bool PreloadIndex = true;

            // Marks that all data pages from the main group should be loaded
            bool PreloadData = false;

            bool ShareMetadata = false;
        };

        explicit TLoader(
            TPartComponents components,
            TVector<TIntrusivePtr<TPageCollection>> prebuilt = {});

        TLoader(TVector<TIntrusivePtr<TPageCollection>> pageCollections, TString legacy, TString opaque,
                TVector<TString> deltas = { },
                TEpoch epoch = NTable::TEpoch::Max());
        ~TLoader();

        TFetch Run(TRunOptions options)
        {
            while (Stage < EStage::Result) {
                TFetch fetch;

                switch (Stage) {
                    case EStage::Root:
                        fetch = PrepareMetadata(0, 1, options.ShareMetadata);
                        if (!fetch) {
                            StageParseMeta();
                        }
                        break;
                    case EStage::Collections:
                        fetch = PrepareMetadata(1, PageCollections.size(), options.ShareMetadata);
                        break;
                    case EStage::PartView:
                        fetch = StageCreatePartView(options);
                        break;
                    case EStage::Slice:
                        fetch = StageSliceBounds();
                        break;
                    case EStage::Deltas:
                        StageDeltas();
                        break;
                    case EStage::PreloadData:
                        if (options.PreloadData) {
                            fetch = StagePreloadData();
                        }
                        break;
                    default:
                        break;
                }

                if (fetch) {
                    return fetch;
                }

                Stage = EStage(ui8(Stage) + 1);
            }

            return { };
        }

        void Save(TVector<NSharedCache::TEvResult::TLoaded>&& pages);
        void Save(NSharedCache::TEvResult& result);

        constexpr static bool NeedIn(EPage page) noexcept
        {
            return
                page == EPage::Scheme
                || page == EPage::Frames || page == EPage::Globs
                || page == EPage::Schem2 || page == EPage::Bloom
                || page == EPage::GarbageStats
                || page == EPage::TxIdStats;
        }

        TPartView Result()
        {
            Y_ENSURE(Stage == EStage::Result);
            Y_ENSURE(PartView, "Result may only be grabbed once");
            Y_ENSURE(PartView.Slices, "Missing slices in Result stage");
            
            return std::move(PartView);
        }

        static TEpoch GrabEpoch(const TPartComponents &pc)
        {
            Y_ENSURE(pc.PageCollectionComponents, "PartComponents should have at least one pageCollectionComponent");
            const auto& collection = pc.PageCollectionComponents[0];
            Y_ENSURE(
                collection.RawMeta,
                "PartComponents should have a raw meta pageCollectionComponent");
            const NPageCollection::TMeta meta(collection.RawMeta, collection.LargeGlobId.Group);

            for (ui32 page = meta.TotalPages(); page--;) {
                if (meta.GetPageType(page) == ui32(EPage::Schem2)
                    || meta.GetPageType(page) == ui32(EPage::Scheme))
                {
                    TProtoBox<NProto::TRoot> root(meta.GetPageInplaceData(page));

                    Y_ENSURE(root.HasEpoch());

                    return TEpoch(root.GetEpoch());
                }
            }

            Y_TABLET_ERROR("Cannot locate part metadata in page collections of PartComponents");
        }

    private:
        bool HasBasics() const noexcept
        {
            return SchemeId != Max<TPageId>() && 
                (FlatGroupIndexes || BTreeGroupIndexes);
        }

        void ParseMeta(TArrayRef<const char> plain)
        {
            TMemoryInput stream(plain.data(), plain.size());
            bool parsed = Root.ParseFromArcadiaStream(&stream);
            Y_ENSURE(parsed && stream.Skip(1) == 0, "Cannot parse TPart meta");
            Y_ENSURE(Root.HasEpoch(), "TPart meta has no epoch info");
        }

        TFetch PrepareMetadata(size_t begin, size_t end, bool share);
        void StageParseMeta();
        TFetch StageCreatePartView(const TRunOptions& options);
        TFetch StageSliceBounds();
        void StageDeltas();
        TFetch StagePreloadData();

    private:
        TVector<TIntrusivePtr<TPageCollection>> PageCollections;
        TVector<TPageCollectionComponents> Metadata;
        const TString Legacy;
        const TString Opaque;
        const TVector<TString> Deltas;
        const TEpoch Epoch;
        EStage Stage = EStage::Root;
        bool Rooted = false; /* Has full topology metablob */
        TPageId SchemeId = Max<TPageId>();
        TPageId GlobsId = Max<TPageId>();
        TPageId LargeId = Max<TPageId>();
        TPageId SmallId = Max<TPageId>();
        TPageId ByKeyId = Max<TPageId>();
        struct TByKeyPrefixMeta {
            TPageId PageId = Max<TPageId>();
            ui32 PrefixColumns = 0;
        };
        TVector<TByKeyPrefixMeta> ByKeyPrefixMetas;
        TPageId GarbageStatsId = Max<TPageId>();
        TPageId TxIdStatsId = Max<TPageId>();
        TVector<TPageId> FlatGroupIndexes;
        TVector<TPageId> FlatHistoricIndexes;
        TVector<NPage::TBtreeIndexMeta> BTreeGroupIndexes;
        TVector<NPage::TBtreeIndexMeta> BTreeHistoricIndexes;
        TRowVersion MinRowVersion;
        TRowVersion MaxRowVersion;
        NProto::TRoot Root;
        TPartView PartView;
        TIntrusiveConstPtr<NPage::TExtBlobs> Blobs;
        THolder<TLoaderEnv> LoaderEnv;
    };
}}
