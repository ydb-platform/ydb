#pragma once
#include "defs.h"
#include "flat_part_store.h"
#include "flat_part_walker.h"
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
            Meta,
            PartView,
            Slice,
            Deltas,
            PreloadData,
            Result,
        };

        using TPageCollection = NTabletFlatExecutor::TPrivatePageCache::TPageCollection;

        struct TFetch : TMoveOnly {
            TIntrusiveConstPtr<NPageCollection::IPageCollection> PageCollection;
            TVector<TPageLocation> Pages;
            TVector<TIntrusiveConstPtr<NPageCollection::IPageCollection>> MetadataCollections;

            explicit operator bool() const {
                return !Pages.empty() || !MetadataCollections.empty();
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

            const TSharedData* TryGetPage(const TPart* part, const TPageLocation& location, TGroupId groupId) override
            {
                Y_ENSURE(part == Part, "Unsupported part");
                Y_ENSURE(groupId.Index == 0, "Unsupported column group");

                auto savedPage = SavedPages.find(location.Offset);

                if (savedPage == SavedPages.end()) {
                    if (auto cachedPage = PageCollection->FindPage(location.Offset); cachedPage) {
                        if (auto sharedPageRef = cachedPage->SharedBody; sharedPageRef && sharedPageRef.Use()) {
                            // Save page in case it's evicted on the next iteration
                            SavePage(location.Offset, location.Type, std::move(sharedPageRef));
                            savedPage = SavedPages.find(location.Offset);
                        }
                    }
                }

                if (savedPage != SavedPages.end()) {
                    return &savedPage->second;
                } else {
                    auto [it, inserted] = NeedPages.emplace(location);
                    Y_DEBUG_ABORT_UNLESS(inserted || *it == location);
                    return nullptr;
                }
            }

            void ReleaseGlobs(TPageOffset offset) {
                SavedPages.erase(offset);
                GlobsPageRef.Drop();
            }

            void EnsureNoNeedPages() const
            {
                Y_ENSURE(!NeedPages);
            }

            TFetch GetFetch()
            {
                if (NeedPages) {
                    TVector<TPageLocation> pages(NeedPages.begin(), NeedPages.end());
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
                auto it = NeedPages.find(TPageLocation(loaded.Offset));
                Y_ENSURE(it != NeedPages.end(), "Got unknown page at " << loaded.Offset);
                EPage pageType = it->Type;
                NeedPages.erase(it);

                if (pageType == EPage::Globs) {
                    SavePage(loaded.Offset, pageType, std::move(loaded.Page));
                    return;
                }
                const bool sticky = NeedIn(pageType) || pageType == EPage::FlatIndex;
                SavePage(loaded.Offset, pageType, loaded.Page);
                if (sticky) {
                    PageCollection->AddStickyPage(loaded.Offset, loaded.Size, std::move(loaded.Page));
                } else {
                    PageCollection->AddPage(loaded.Offset, loaded.Size, std::move(loaded.Page));
                }
            }

        private:
            void SavePage(TPageOffset offset, EPage type, NSharedCache::TSharedPageRef page) {
                SavedPages[offset] = NSharedCache::TPinnedPageRef(page).GetData();
                if (type == EPage::Globs) {
                    GlobsPageRef = std::move(page);
                } else {
                    SavedPagesRefs.emplace_back(std::move(page));
                }
            }

            struct TPageLocationByOffsetEq {
                bool operator()(const TPageLocation& a, const TPageLocation& b) const noexcept {
                    return a.Offset == b.Offset;
                }
            };

            const TPart* Part = nullptr;
            TIntrusivePtr<TPageCollection> PageCollection;
            THashMap<TPageOffset, TSharedData> SavedPages;
            TVector<NSharedCache::TSharedPageRef> SavedPagesRefs;
            NSharedCache::TSharedPageRef GlobsPageRef;
            // Dedup by offset — keep Size/Type for the fetch request
            THashSet<TPageLocation, NPage::TPageLocationByOffsetHash, TPageLocationByOffsetEq> NeedPages;
        };

        struct TRunOptions {
            // Marks that optional index pages should be loaded
            //
            // Effects only b-tree index as flat index is kept as sticky
            bool PreloadIndex = true;

            // Marks that all data pages from the main group should be loaded
            bool PreloadData = false;
        };

        TLoader(
            TPartComponents components,
            TVector<TIntrusivePtr<TPageCollection>> prebuiltPageCollections = {},
            bool shareMetadata = false);
        ~TLoader();

        TFetch Run(TRunOptions options)
        {
            while (Stage < EStage::Result) {
                TFetch fetch;

                switch (Stage) {
                    case EStage::Root:
                        if (auto metadata = ShareMetadata(0, 1)) {
                            return metadata;
                        }
                        StageParseRoot();
                        break;
                    case EStage::Meta:
                        if (auto metadata = ShareMetadata(1, PageCollections.size())) {
                            return metadata;
                        }
                        StageParseMeta();
                        break;
                    case EStage::PartView:
                        fetch = StageCreatePartView(options.PreloadIndex);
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

        void Save(NSharedCache::TEvResult& result);
        void Save(TVector<NSharedCache::TEvResult::TLoaded>&& pages);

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
            Y_ENSURE(
                pc.PageCollectionComponents[0].GetRawMeta(),
                "PartComponents should have raw meta data");

            const auto &comp = pc.PageCollectionComponents[0];
            NPageCollection::TMeta meta(comp.GetRawMeta(), comp.LargeGlobId.Group);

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

        static TLogoBlobID BlobsLabelFor(const TLogoBlobID &base) noexcept
        {
            /* By convention IPageCollection blobs label for page collection has the same logo
                as the meta logo but Cookie + 1. Blocks writer always make a
                gap between two subsequent meta TLargeGlobIds thus this value does
                not overlap any real TLargeGlobId leader blob.
             */

            return
                TLogoBlobID(
                    base.TabletID(), base.Generation(), base.Step(),
                    base.Channel(), 0 /* size */, base.Cookie() + 1);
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

        void PrepareCollection(ui32 slot, bool outer);
        TFetch ShareMetadata(ui32 begin, ui32 end);
        void StageParseRoot();
        void StageParseMeta();
        TFetch StageCreatePartView(bool preloadIndex);
        TFetch StageSliceBounds();
        void StageDeltas();
        TFetch StagePreloadData();

    private:
        TVector<TIntrusivePtr<TPageCollection>> PageCollections;
        TPartComponents Components;
        const TString Legacy;
        const TString Opaque;
        const TVector<TString> Deltas;
        const TEpoch Epoch;
        const bool ShareMetadataEnabled;
        EStage Stage = EStage::Root;

        struct TMetadataLookup {
            ui32 Slot;
            TIntrusiveConstPtr<NPageCollection::IPageCollection> Candidate;
        };

        TVector<TMetadataLookup> MetadataLookups;
        TIntrusiveConstPtr<NPage::TExtBlobs> Blobs;
        TIntrusiveConstPtr<NPage::TExtBlobs> BlobsRequest;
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
        THolder<TLoaderEnv> LoaderEnv;
        struct TPreloadBTreeWalker {
            THolder<TBTreePartWalker> Walker;
            NPage::TGroupId GroupId;
            bool SkipDataPages = false;
        };
        TVector<TPreloadBTreeWalker> PreloadBTreeWalkers;
    };
}}
